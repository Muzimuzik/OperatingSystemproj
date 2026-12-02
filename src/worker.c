#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "net.h"
#include "protocol.h"

typedef enum {
    KILL_NONE = 0,
    KILL_TIMEOUT,
    KILL_CANCEL,
    KILL_SIGTERM
} KillReason;

typedef struct {
    int        in_use;
    char       id[MAX_ID_LEN];
    pid_t      pid;
    int        pipe_fd;
    int64_t    deadline_ms;
    KillReason kill_reason;
    int        kill_sent;
    int        exited;
    int        wait_status;
    char      *out_buf;
    size_t     out_len;
} WorkerJob;

static volatile sig_atomic_t g_stop = 0;
static volatile sig_atomic_t g_chld = 0;

static void handle_sigterm(int sig) {
    (void)sig;
    g_stop = 1;
}

static void handle_sigchld(int sig) {
    (void)sig;
    g_chld = 1;
}

static int64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000LL);
}

/* Best-effort timed write for non-blocking server_fd so worker never hangs on shutdown. */
static int send_all_timed(int fd, const void *buf, size_t len, int timeout_ms) {
    const char *p = (const char *)buf;
    size_t sent = 0;
    int64_t deadline = now_ms() + timeout_ms;

    while (sent < len) {
        ssize_t n = send(fd, p + sent, len - sent, MSG_NOSIGNAL);
        if (n > 0) {
            sent += (size_t)n;
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            int64_t left = deadline - now_ms();
            if (left <= 0) return -1;
            struct pollfd pfd;
            pfd.fd = fd;
            pfd.events = POLLOUT;
            int pr = poll(&pfd, 1, (int)left);
            if (pr <= 0) return -1;
            continue;
        }
        return -1;
    }
    return 0;
}

/*
 * Design Rule #3 (§7):
 * The worker starts every job through this single function; nothing else calls fork().
 */
static int run_job(WorkerJob *slot, const char *id, int timeout_sec, const char *cmd) {
    int pfd[2];
    if (pipe(pfd) == -1) {
        perror("pipe");
        return -1;
    }
    set_cloexec(pfd[0]);
    set_cloexec(pfd[1]);

    pid_t pid = fork();
    if (pid < 0) {
        perror("fork");
        close(pfd[0]);
        close(pfd[1]);
        return -1;
    }

    if (pid == 0) {
        /* Child process: own process group so kill(-pid, SIGKILL) kills entire subtree */
        setpgid(0, 0);

        /* Restore default signal actions */
        signal(SIGTERM, SIG_DFL);
        signal(SIGINT,  SIG_DFL);
        signal(SIGCHLD, SIG_DFL);
        signal(SIGPIPE, SIG_DFL);

        /* Merge stdout and stderr into the same pipe in chronological order */
        dup2(pfd[1], STDOUT_FILENO);
        dup2(pfd[1], STDERR_FILENO);
        close(pfd[0]);
        close(pfd[1]);

        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
        _exit(127);
    }

    /* Parent: also setpgid to avoid race condition before child calls setpgid */
    setpgid(pid, pid);
    close(pfd[1]);
    set_nonblocking(pfd[0]);

    slot->in_use      = 1;
    snprintf(slot->id, sizeof(slot->id), "%s", id);
    slot->pid         = pid;
    slot->pipe_fd     = pfd[0];
    slot->deadline_ms = now_ms() + (int64_t)timeout_sec * 1000LL;
    slot->kill_reason = KILL_NONE;
    slot->kill_sent   = 0;
    slot->exited      = 0;
    slot->wait_status = 0;
    slot->out_len     = 0;
    return 0;
}

/* Drain available bytes from a job's pipe without blocking.
   Caps captured output at MAX_OUTPUT_SIZE while continuing to drain so child never gets SIGPIPE. */
static void drain_job_pipe(WorkerJob *job) {
    if (job->pipe_fd < 0) return;

    char discard[4096];
    for (;;) {
        ssize_t n;
        if (job->out_len < MAX_OUTPUT_SIZE) {
            size_t space = MAX_OUTPUT_SIZE - job->out_len;
            n = read(job->pipe_fd, job->out_buf + job->out_len, space);
            if (n > 0) {
                job->out_len += (size_t)n;
                continue;
            }
        } else {
            n = read(job->pipe_fd, discard, sizeof(discard));
            if (n > 0) continue;
        }

        if (n == 0) {
            /* EOF: all write ends closed */
            close(job->pipe_fd);
            job->pipe_fd = -1;
            break;
        }
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) break;

        /* Any other read error: close pipe cleanly */
        close(job->pipe_fd);
        job->pipe_fd = -1;
        break;
    }
}

/* Send REPORT header + exact raw output bytes to server, then free slot. */
static void report_and_release(int server_fd, WorkerJob *job, int send_timeout_ms) {
    if (job->pipe_fd >= 0) {
        drain_job_pipe(job);
        if (job->pipe_fd >= 0) {
            close(job->pipe_fd);
            job->pipe_fd = -1;
        }
    }

    char status_str[64];
    if (job->kill_reason == KILL_CANCEL) {
        snprintf(status_str, sizeof(status_str), "CANCELLED");
    } else if (job->kill_reason == KILL_TIMEOUT) {
        snprintf(status_str, sizeof(status_str), "KILLED TIMEOUT");
    } else if (job->kill_reason == KILL_SIGTERM) {
        snprintf(status_str, sizeof(status_str), "KILLED SIGNAL 9");
    } else if (WIFEXITED(job->wait_status)) {
        snprintf(status_str, sizeof(status_str), "DONE %d", WEXITSTATUS(job->wait_status));
    } else if (WIFSIGNALED(job->wait_status)) {
        snprintf(status_str, sizeof(status_str), "KILLED SIGNAL %d", WTERMSIG(job->wait_status));
    } else {
        snprintf(status_str, sizeof(status_str), "KILLED SIGNAL 0");
    }

    char header[256];
    int hlen = snprintf(header, sizeof(header), "REPORT %s %s %zu\n",
                        job->id, status_str, job->out_len);

    if (server_fd >= 0 && hlen > 0) {
        if (send_all_timed(server_fd, header, (size_t)hlen, send_timeout_ms) == 0 && job->out_len > 0) {
            send_all_timed(server_fd, job->out_buf, job->out_len, send_timeout_ms);
        }
    }

    job->in_use = 0;
    job->pid    = -1;
    job->out_len = 0;
}

static void reap_children(WorkerJob *jobs, int k) {
    int status;
    pid_t pid;
    while ((pid = waitpid(-1, &status, WNOHANG)) > 0) {
        for (int i = 0; i < k; i++) {
            if (jobs[i].in_use && jobs[i].pid == pid) {
                jobs[i].exited = 1;
                jobs[i].wait_status = status;
                break;
            }
        }
    }
}

static void handle_server_line(int server_fd, WorkerJob *jobs, int k, const char *line) {
    if (strncmp(line, "RUN ", 4) == 0) {
        /* Format: RUN <id> <timeout> <cmd> */
        const char *p = line + 4;
        const char *sp1 = strchr(p, ' ');
        if (!sp1) return;
        size_t id_len = (size_t)(sp1 - p);
        if (id_len == 0 || id_len >= MAX_ID_LEN) return;

        char id[MAX_ID_LEN];
        memcpy(id, p, id_len);
        id[id_len] = '\0';

        const char *p2 = sp1 + 1;
        const char *sp2 = strchr(p2, ' ');
        if (!sp2) return;
        int timeout = atoi(p2);
        if (timeout < 1) timeout = 1;
        const char *cmd = sp2 + 1;

        int slot_idx = -1;
        for (int i = 0; i < k; i++) {
            if (!jobs[i].in_use) {
                slot_idx = i;
                break;
            }
        }
        if (slot_idx < 0) {
            fprintf(stderr, "worker: no free slot for %s\n", id);
            return;
        }

        if (run_job(&jobs[slot_idx], id, timeout, cmd) < 0) {
            char hdr[128];
            int n = snprintf(hdr, sizeof(hdr), "REPORT %s KILLED SIGNAL 9 0\n", id);
            send_all_timed(server_fd, hdr, (size_t)n, 500);
        }
    } else if (strncmp(line, "CANCEL ", 7) == 0) {
        const char *id = line + 7;
        for (int i = 0; i < k; i++) {
            if (jobs[i].in_use && strcmp(jobs[i].id, id) == 0) {
                if (jobs[i].kill_reason == KILL_NONE) {
                    jobs[i].kill_reason = KILL_CANCEL;
                }
                if (!jobs[i].exited) {
                    kill(-jobs[i].pid, SIGKILL);
                    jobs[i].kill_sent = 1;
                }
                break;
            }
        }
    }
}

int main(int argc, char **argv) {
    if (argc < 3) {
        fprintf(stderr, "Usage: ./worker <server-host> <server-port> [K]\n");
        return 1;
    }

    const char *host = argv[1];
    int port = atoi(argv[2]);
    int k = (argc >= 4) ? atoi(argv[3]) : 1;

    if (port <= 0 || port > 65535 || k < 1 || k > MAX_SLOTS) {
        fprintf(stderr, "worker: invalid arguments (port=%d, K=%d)\n", port, k);
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);

    struct sigaction sa_term;
    memset(&sa_term, 0, sizeof(sa_term));
    sa_term.sa_handler = handle_sigterm;
    sigemptyset(&sa_term.sa_mask);
    sa_term.sa_flags = 0; /* Do NOT set SA_RESTART so poll() wakes immediately */
    sigaction(SIGTERM, &sa_term, NULL);
    sigaction(SIGINT,  &sa_term, NULL);

    struct sigaction sa_chld;
    memset(&sa_chld, 0, sizeof(sa_chld));
    sa_chld.sa_handler = handle_sigchld;
    sigemptyset(&sa_chld.sa_mask);
    sa_chld.sa_flags = 0;
    sigaction(SIGCHLD, &sa_chld, NULL);

    int server_fd = client_connect(host, port);
    if (server_fd < 0) {
        fprintf(stderr, "worker: cannot connect to %s:%d\n", host, port);
        return 1;
    }

    /* Announce K to server */
    char hello[64];
    int hlen = snprintf(hello, sizeof(hello), "WORKER %d\n", k);
    if (write_all(server_fd, hello, (size_t)hlen) < 0) {
        fprintf(stderr, "worker: failed to register with server\n");
        close(server_fd);
        return 1;
    }

    char ack[64];
    if (read_line(server_fd, ack, sizeof(ack)) <= 0 || strcmp(ack, "OK") != 0) {
        fprintf(stderr, "worker: server rejected registration\n");
        close(server_fd);
        return 1;
    }

    printf("worker: connected to %s:%d, K=%d\n", host, port, k);
    fflush(stdout);

    set_nonblocking(server_fd);

    WorkerJob *jobs = calloc((size_t)k, sizeof(WorkerJob));
    if (!jobs) {
        perror("calloc");
        close(server_fd);
        return 1;
    }
    for (int i = 0; i < k; i++) {
        jobs[i].pipe_fd = -1;
        jobs[i].pid = -1;
        jobs[i].out_buf = malloc(MAX_OUTPUT_SIZE);
        if (!jobs[i].out_buf) {
            perror("malloc");
            close(server_fd);
            return 1;
        }
    }

    char srv_buf[MAX_LINE_LEN];
    size_t srv_len = 0;
    int server_alive = 1;

    while (!g_stop && server_alive) {
        /* 1. Reap any children that already exited */
        g_chld = 0;
        reap_children(jobs, k);

        /* 2. Check timeouts and finalize exited jobs */
        int64_t now = now_ms();
        int poll_timeout = 100; /* wake at least every 100ms */

        for (int i = 0; i < k; i++) {
            if (!jobs[i].in_use) continue;

            if (jobs[i].exited) {
                report_and_release(server_fd, &jobs[i], 2000);
                continue;
            }

            if (!jobs[i].kill_sent && now >= jobs[i].deadline_ms) {
                jobs[i].kill_reason = KILL_TIMEOUT;
                jobs[i].kill_sent = 1;
                kill(-jobs[i].pid, SIGKILL);
            }

            if (!jobs[i].kill_sent) {
                int64_t left = jobs[i].deadline_ms - now;
                if (left < 0) left = 0;
                if (left < poll_timeout) poll_timeout = (int)left;
            } else {
                poll_timeout = 10;
            }
        }

        if (g_stop) break;

        /* 3. Build pollfd list: server_fd + all active job pipes */
        struct pollfd pfds[1 + MAX_SLOTS];
        int map_slot[1 + MAX_SLOTS];
        int nfds = 0;

        pfds[nfds].fd = server_fd;
        pfds[nfds].events = POLLIN;
        map_slot[nfds] = -1;
        nfds++;

        for (int i = 0; i < k; i++) {
            if (jobs[i].in_use && jobs[i].pipe_fd >= 0) {
                pfds[nfds].fd = jobs[i].pipe_fd;
                pfds[nfds].events = POLLIN;
                map_slot[nfds] = i;
                nfds++;
            }
        }

        int ret = poll(pfds, (nfds_t)nfds, poll_timeout);
        if (ret < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            break;
        }
        if (ret == 0) continue;

        /* 4. Handle server commands */
        if (pfds[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            for (;;) {
                ssize_t n = read(server_fd, srv_buf + srv_len, sizeof(srv_buf) - 1 - srv_len);
                if (n > 0) {
                    srv_len += (size_t)n;
                    srv_buf[srv_len] = '\0';

                    char *nl;
                    while ((nl = memchr(srv_buf, '\n', srv_len)) != NULL) {
                        size_t line_len = (size_t)(nl - srv_buf);
                        char line[MAX_LINE_LEN];
                        memcpy(line, srv_buf, line_len);
                        if (line_len > 0 && line[line_len - 1] == '\r') line_len--;
                        line[line_len] = '\0';

                        size_t consumed = (size_t)(nl - srv_buf) + 1;
                        memmove(srv_buf, srv_buf + consumed, srv_len - consumed);
                        srv_len -= consumed;
                        srv_buf[srv_len] = '\0';

                        if (line_len > 0) {
                            handle_server_line(server_fd, jobs, k, line);
                        }
                    }

                    if (srv_len >= sizeof(srv_buf) - 1) {
                        /* Line exceeded buffer: drop safely */
                        srv_len = 0;
                    }
                    continue;
                }
                if (n == 0) {
                    server_alive = 0;
                    break;
                }
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                server_alive = 0;
                break;
            }
        }

        /* 5. Drain active job pipes */
        for (int p = 1; p < nfds; p++) {
            if (pfds[p].revents & (POLLIN | POLLHUP | POLLERR)) {
                int slot_idx = map_slot[p];
                if (slot_idx >= 0 && jobs[slot_idx].in_use) {
                    drain_job_pipe(&jobs[slot_idx]);
                }
            }
        }
    }

    /* Clean shutdown on SIGTERM or server disconnect (§4.4, Test #12):
       kill all running jobs, reap them, report KILLED SIGNAL 9 (best effort), exit < 2s. */
    for (int i = 0; i < k; i++) {
        if (jobs[i].in_use && !jobs[i].exited) {
            jobs[i].kill_reason = KILL_SIGTERM;
            kill(-jobs[i].pid, SIGKILL);
        }
    }

    for (int i = 0; i < k; i++) {
        if (!jobs[i].in_use) continue;
        if (!jobs[i].exited) {
            waitpid(jobs[i].pid, &jobs[i].wait_status, 0);
            jobs[i].exited = 1;
        }
        report_and_release(server_alive ? server_fd : -1, &jobs[i], 300);
    }

    /* Reap any stray children just in case */
    while (waitpid(-1, NULL, WNOHANG) > 0) {}

    close(server_fd);
    for (int i = 0; i < k; i++) {
        free(jobs[i].out_buf);
    }
    free(jobs);

    printf("worker: shutting down cleanly\n");
    fflush(stdout);
    return 0;
}

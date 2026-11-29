/* worker.c — Execution node.

   Connects to the server, announces "WORKER <slots>", then runs up to
   <slots> jobs at the same time. One poll() loop watches:
     - the server socket      (JOB / KILL messages)
     - a SIGCHLD self-pipe     (child exited -> reap it, no zombies)
     - one output pipe per job (child's stdout+stderr)
   Each job runs as `/bin/sh -c <cmd>` in its own process group, so a
   timeout or cancel kills the whole group (including grandchildren) with
   SIGKILL.                                                                */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>
#include "net.h"
#include "protocol.h"

#define EXIT_GRACE_MS 500   /* after the shell exits, wait this long for the pipe to close */

typedef struct {
    int       used;
    int       id;
    pid_t     pid;          /* also the process group id */
    int       pipefd;       /* read end, -1 once closed  */
    long long deadline;     /* ms, monotonic             */
    int       exited;
    int       status;
    long long exited_at;
    int       killed;       /* we sent SIGKILL (timeout or KILL) */
    char     *out;
    size_t    out_len;
} job_t;

static job_t  jobs[MAX_SLOTS];
static int    nslots = 2;
static int    server_fd = -1;
static int    sig_pipe[2];
static volatile sig_atomic_t stop_flag;

static long long now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void on_sigchld(int sig) {
    (void)sig;
    int saved = errno;
    if (write(sig_pipe[1], "x", 1) < 0) { /* pipe full: a wakeup is already pending */ }
    errno = saved;
}

static void on_term(int sig) { (void)sig; stop_flag = 1; }

static void write_all(int fd, const char *buf, size_t len) {
    while (len) {
        ssize_t n = write(fd, buf, len);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) { perror("[worker] write to server"); exit(EXIT_FAILURE); }
        buf += n; len -= n;
    }
}

static void kill_job(job_t *j) {
    if (!j->killed && !j->exited) {
        kill(-j->pid, SIGKILL);
        j->killed = 1;
    }
}

static void send_result(job_t *j) {
    char hdr[128];
    int n;
    if (j->killed)
        n = snprintf(hdr, sizeof hdr, "RESULT %d KILLED %d %zu\n", j->id, SIGKILL, j->out_len);
    else if (WIFEXITED(j->status))
        n = snprintf(hdr, sizeof hdr, "RESULT %d DONE %d %zu\n", j->id, WEXITSTATUS(j->status), j->out_len);
    else    /* killed by a signal we did not send: report like a shell does */
        n = snprintf(hdr, sizeof hdr, "RESULT %d DONE %d %zu\n", j->id, 128 + WTERMSIG(j->status), j->out_len);
    write_all(server_fd, hdr, n);
    if (j->out_len) write_all(server_fd, j->out, j->out_len);
    printf("[worker] job %d finished: %s", j->id, hdr);
    fflush(stdout);

    if (j->pipefd >= 0) close(j->pipefd);
    free(j->out);
    memset(j, 0, sizeof *j);
}

static void report_error(int id, const char *msg) {
    char hdr[64];
    int n = snprintf(hdr, sizeof hdr, "RESULT %d DONE 127 %zu\n", id, strlen(msg));
    write_all(server_fd, hdr, n);
    write_all(server_fd, msg, strlen(msg));
}

static void start_job(int id, int timeout, const char *cmd) {
    job_t *j = NULL;
    for (int i = 0; i < nslots; i++) if (!jobs[i].used) { j = &jobs[i]; break; }
    if (!j) { report_error(id, "worker: no free slot\n"); return; }

    int p[2];
    if (pipe2(p, O_CLOEXEC) < 0) { report_error(id, "worker: pipe failed\n"); return; }

    pid_t pid = fork();
    if (pid < 0) {
        close(p[0]); close(p[1]);
        report_error(id, "worker: fork failed\n");
        return;
    }
    if (pid == 0) {
        setpgid(0, 0);                       /* own process group */
        signal(SIGPIPE, SIG_DFL);
        signal(SIGCHLD, SIG_DFL);
        sigset_t none; sigemptyset(&none);
        sigprocmask(SIG_SETMASK, &none, NULL);
        int devnull = open("/dev/null", O_RDONLY);
        if (devnull >= 0) { dup2(devnull, STDIN_FILENO); close(devnull); }
        dup2(p[1], STDOUT_FILENO);           /* dup2 clears O_CLOEXEC */
        dup2(p[1], STDERR_FILENO);
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
        perror("execl");
        _exit(127);
    }
    setpgid(pid, pid);                       /* also from parent: no race with kill(-pid) */
    close(p[1]);
    fcntl(p[0], F_SETFL, fcntl(p[0], F_GETFL) | O_NONBLOCK);

    memset(j, 0, sizeof *j);
    j->used = 1;
    j->id = id;
    j->pid = pid;
    j->pipefd = p[0];
    j->deadline = now_ms() + (long long)timeout * 1000;
    printf("[worker] job %d started (pid %d, timeout %ds): %s\n", id, pid, timeout, cmd);
    fflush(stdout);
}

static void read_job_output(job_t *j) {
    char buf[8192];
    for (;;) {
        ssize_t n = read(j->pipefd, buf, sizeof buf);
        if (n > 0) {
            size_t room = MAX_OUTPUT - j->out_len;     /* beyond the cap: drain and drop */
            size_t take = (size_t)n < room ? (size_t)n : room;
            if (take) {
                char *nb = realloc(j->out, j->out_len + take);
                if (nb) { memcpy(nb + j->out_len, buf, take); j->out = nb; j->out_len += take; }
            }
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
        close(j->pipefd);                               /* EOF */
        j->pipefd = -1;
        return;
    }
}

static void reap_children(void) {
    int st;
    pid_t pid;
    while ((pid = waitpid(-1, &st, WNOHANG)) > 0) {
        for (int i = 0; i < nslots; i++) {
            job_t *j = &jobs[i];
            if (!j->used || j->pid != pid) continue;
            j->exited = 1;
            j->status = st;
            j->exited_at = now_ms();
            kill(-pid, SIGKILL);      /* clean up leftover background processes of the job */
        }
    }
}

static void handle_server_line(char *line) {
    int id, timeout, off = 0;
    if (sscanf(line, "JOB %d %d %n", &id, &timeout, &off) == 2 && off > 0) {
        start_job(id, timeout, line + off);
    } else if (sscanf(line, "KILL %d", &id) == 1) {
        for (int i = 0; i < nslots; i++)
            if (jobs[i].used && jobs[i].id == id) kill_job(&jobs[i]);
    } else if (strncmp(line, "OK", 2) == 0) {
        printf("[worker] server: %s\n", line);
        fflush(stdout);
    } else {
        fprintf(stderr, "[worker] unexpected message from server: %s\n", line);
    }
}

static void usage(const char *p) {
    fprintf(stderr, "usage: %s [--host H] [--port N] [--slots K]\n", p);
    exit(EXIT_FAILURE);
}

int main(int argc, char **argv) {
    const char *host = "127.0.0.1";
    int port = DEFAULT_PORT;
    for (int i = 1; i < argc; i++) {
        if      (strcmp(argv[i], "--host")  == 0 && i + 1 < argc) host = argv[++i];
        else if (strcmp(argv[i], "--port")  == 0 && i + 1 < argc) port = atoi(argv[++i]);
        else if (strcmp(argv[i], "--slots") == 0 && i + 1 < argc) nslots = atoi(argv[++i]);
        else usage(argv[0]);
    }
    if (port <= 0 || port > 65535 || nslots < 1 || nslots > MAX_SLOTS) usage(argv[0]);

    if (pipe2(sig_pipe, O_CLOEXEC | O_NONBLOCK) < 0) { perror("pipe"); return 1; }
    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_sigchld;
    sa.sa_flags = SA_RESTART | SA_NOCLDSTOP;
    sigaction(SIGCHLD, &sa, NULL);
    sa.sa_handler = on_term;
    sa.sa_flags = 0;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    server_fd = client_connect(host, port);
    fcntl(server_fd, F_SETFD, FD_CLOEXEC);
    printf("[worker] connected to %s:%d with %d slots\n", host, port, nslots);
    fflush(stdout);
    char hello[32];
    int hn = snprintf(hello, sizeof hello, "WORKER %d\n", nslots);
    write_all(server_fd, hello, hn);

    char   inbuf[MAX_LINE * 2];
    size_t in_len = 0;
    int    server_open = 1;

    while (!stop_flag && server_open) {
        struct pollfd pfds[2 + MAX_SLOTS];
        job_t *pjob[2 + MAX_SLOTS];
        int n = 0;
        pfds[n].fd = server_fd;   pfds[n].events = POLLIN; pjob[n++] = NULL;
        pfds[n].fd = sig_pipe[0]; pfds[n].events = POLLIN; pjob[n++] = NULL;

        long long now = now_ms(), wake = -1;
        for (int i = 0; i < nslots; i++) {
            job_t *j = &jobs[i];
            if (!j->used) continue;
            if (j->pipefd >= 0) { pfds[n].fd = j->pipefd; pfds[n].events = POLLIN; pjob[n++] = j; }
            long long t = j->exited ? j->exited_at + EXIT_GRACE_MS
                        : (!j->killed ? j->deadline : -1);
            if (t >= 0 && (wake < 0 || t < wake)) wake = t;
        }
        int timeout = wake < 0 ? -1 : (wake > now ? (int)(wake - now) : 0);

        if (poll(pfds, n, timeout) < 0 && errno != EINTR) { perror("poll"); break; }

        if (pfds[1].revents & POLLIN) { char b[64]; while (read(sig_pipe[0], b, sizeof b) > 0) {} }
        reap_children();

        for (int k = 2; k < n; k++)
            if (pfds[k].revents && pjob[k]->pipefd == pfds[k].fd) read_job_output(pjob[k]);

        now = now_ms();
        for (int i = 0; i < nslots; i++) {
            job_t *j = &jobs[i];
            if (!j->used) continue;
            if (!j->exited && !j->killed && now >= j->deadline) {
                printf("[worker] job %d timed out, killing process group %d\n", j->id, j->pid);
                fflush(stdout);
                kill_job(j);
            }
            /* finished = shell reaped and its output fully read
               (or a stray process escaped the group and keeps the pipe open) */
            if (j->exited && (j->pipefd < 0 || now >= j->exited_at + EXIT_GRACE_MS))
                send_result(j);
        }

        if (pfds[0].revents & (POLLIN | POLLHUP | POLLERR)) {
            ssize_t r = read(server_fd, inbuf + in_len, sizeof inbuf - in_len);
            if (r <= 0 && !(r < 0 && errno == EINTR)) { server_open = 0; continue; }
            if (r > 0) in_len += r;
            char *start = inbuf, *nl;
            while ((nl = memchr(start, '\n', inbuf + in_len - start))) {
                *nl = '\0';
                handle_server_line(start);
                start = nl + 1;
            }
            in_len -= start - inbuf;
            memmove(inbuf, start, in_len);
            if (in_len == sizeof inbuf) { fprintf(stderr, "[worker] line too long\n"); in_len = 0; }
        }
    }

    printf("[worker] %s, killing running jobs\n", server_open ? "terminated" : "server disconnected");
    for (int i = 0; i < nslots; i++) if (jobs[i].used) kill(-jobs[i].pid, SIGKILL);
    while (waitpid(-1, NULL, 0) > 0) {}
    close(server_fd);
    return 0;
}

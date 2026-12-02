#define _POSIX_C_SOURCE 200809L

#include <errno.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#include "net.h"
#include "protocol.h"

#define MAX_CONNS 256

typedef enum {
    STATE_QUEUED = 0,
    STATE_RUNNING,
    STATE_DONE,
    STATE_KILLED_TIMEOUT,
    STATE_KILLED_SIGNAL,
    STATE_CANCELLED
} JobState;

typedef struct {
    int      num_id;
    char     id[MAX_ID_LEN];
    char    *cmd;
    int      timeout;
    int      priority;
    time_t   submitted_at;
    JobState state;        /* ONLY modified inside job_set_state() */
    int      exit_or_sig;  /* exit code (DONE) or signal number (KILLED_SIGNAL) */
    int      worker_conn_idx;
    int      cancel_requested;
    int      cancel_waiter_idx;
    int64_t  cancel_deadline_ms;
    char    *output;
    size_t   output_len;
} Job;

typedef enum {
    ROLE_UNKNOWN = 0,
    ROLE_CLIENT,
    ROLE_WORKER
} ConnRole;

typedef struct {
    int      fd;
    ConnRole role;
    int      worker_id;
    int      max_slots;
    int      running_jobs;

    /* Inbound line & binary payload framing */
    char     in_buf[MAX_LINE_LEN];
    size_t   in_len;
    int      reading_payload;
    int      payload_job_idx;
    size_t   payload_expected;
    size_t   payload_received;
    JobState payload_target_state;
    int      payload_target_code;

    /* Outbound non-blocking write queue */
    char    *out_buf;
    size_t   out_len;
    size_t   out_sent;
    size_t   out_cap;
    int      close_after_write;
} Conn;

static volatile sig_atomic_t g_stop = 0;

static Job  *g_jobs      = NULL;
static int   g_job_count = 0;
static int   g_job_cap   = 0;
static int   g_next_worker_id = 1;
static Conn  g_conns[MAX_CONNS];

static void handle_sigterm(int sig) {
    (void)sig;
    g_stop = 1;
}

static int64_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (int64_t)ts.tv_sec * 1000LL + (int64_t)(ts.tv_nsec / 1000000LL);
}

/*
 * Design Rule #1 (§7):
 * Every state transition goes through this single function.
 * Nowhere else in the codebase writes job->state = ...
 */
static void job_set_state(Job *j, JobState new_state, int code) {
    j->state = new_state;
    j->exit_or_sig = code;
}

static const char *state_name(JobState st) {
    switch (st) {
        case STATE_QUEUED:         return "QUEUED";
        case STATE_RUNNING:        return "RUNNING";
        case STATE_DONE:           return "DONE";
        case STATE_KILLED_TIMEOUT: return "KILLED_TIMEOUT";
        case STATE_KILLED_SIGNAL:  return "KILLED_SIGNAL";
        case STATE_CANCELLED:      return "CANCELLED";
    }
    return "UNKNOWN";
}

/*
 * Design Rule #2 (§7):
 * Serialize a job record to one line of text and deserialize it back (ready for Phase 2 WAL).
 */
static int job_serialize(const Job *j, char *buf, size_t sz) {
    return snprintf(buf, sz, "%s|%d|%d|%d|%d|%ld|%s\n",
                    j->id, (int)j->state, j->exit_or_sig,
                    j->timeout, j->priority, (long)j->submitted_at,
                    j->cmd ? j->cmd : "");
}

static int job_deserialize(const char *line, Job *j) {
    char id[MAX_ID_LEN];
    int st = 0, code = 0, timeout = 0, prio = 0;
    long sub_at = 0;
    int offset = 0;
    if (sscanf(line, "%31[^|]|%d|%d|%d|%d|%ld|%n",
               id, &st, &code, &timeout, &prio, &sub_at, &offset) != 6) {
        return -1;
    }
    memset(j, 0, sizeof(*j));
    snprintf(j->id, sizeof(j->id), "%s", id);
    job_set_state(j, (JobState)st, code);
    j->timeout = timeout;
    j->priority = prio;
    j->submitted_at = (time_t)sub_at;
    j->worker_conn_idx = -1;
    j->cancel_waiter_idx = -1;
    const char *cmd_start = line + offset;
    size_t clen = strcspn(cmd_start, "\r\n");
    j->cmd = malloc(clen + 1);
    if (!j->cmd) return -1;
    memcpy(j->cmd, cmd_start, clen);
    j->cmd[clen] = '\0';
    return 0;
}

static int find_job_by_id(const char *id) {
    for (int i = 0; i < g_job_count; i++) {
        if (strcmp(g_jobs[i].id, id) == 0) {
            return i;
        }
    }
    return -1;
}

static int create_job(const char *cmd, int timeout, int priority) {
    if (g_job_count >= g_job_cap) {
        int new_cap = (g_job_cap == 0) ? 256 : g_job_cap * 2;
        Job *grown = realloc(g_jobs, (size_t)new_cap * sizeof(Job));
        if (!grown) return -1;
        g_jobs = grown;
        g_job_cap = new_cap;
    }

    int idx = g_job_count++;
    Job *j = &g_jobs[idx];
    memset(j, 0, sizeof(*j));
    j->num_id = idx + 1;
    snprintf(j->id, sizeof(j->id), "%s-%d", TEAM_PREFIX, j->num_id);
    j->cmd = strdup(cmd);
    j->timeout = timeout;
    j->priority = priority;
    j->submitted_at = time(NULL);
    j->worker_conn_idx = -1;
    j->cancel_waiter_idx = -1;
    job_set_state(j, STATE_QUEUED, 0);
    return idx;
}

static void format_status_line(const Job *j, char *buf, size_t sz) {
    switch (j->state) {
        case STATE_QUEUED:
            snprintf(buf, sz, "%s QUEUED\n", j->id);
            break;
        case STATE_RUNNING:
            snprintf(buf, sz, "%s RUNNING\n", j->id);
            break;
        case STATE_DONE:
            snprintf(buf, sz, "%s DONE %d\n", j->id, j->exit_or_sig);
            break;
        case STATE_KILLED_TIMEOUT:
            snprintf(buf, sz, "%s KILLED TIMEOUT\n", j->id);
            break;
        case STATE_KILLED_SIGNAL:
            snprintf(buf, sz, "%s KILLED SIGNAL %d\n", j->id, j->exit_or_sig);
            break;
        case STATE_CANCELLED:
            snprintf(buf, sz, "%s CANCELLED\n", j->id);
            break;
    }
}

/* Queue outbound bytes for non-blocking delivery on connection c. */
static int conn_queue_bytes(Conn *c, const void *data, size_t len) {
    if (len == 0) return 0;
    if (c->out_len - c->out_sent == 0) {
        c->out_len = 0;
        c->out_sent = 0;
    }
    if (c->out_len + len > c->out_cap) {
        size_t needed = c->out_len + len;
        size_t new_cap = (c->out_cap == 0) ? 4096 : c->out_cap * 2;
        while (new_cap < needed) new_cap *= 2;
        char *nb = realloc(c->out_buf, new_cap);
        if (!nb) return -1;
        c->out_buf = nb;
        c->out_cap = new_cap;
    }
    memcpy(c->out_buf + c->out_len, data, len);
    c->out_len += len;
    return 0;
}

static int conn_queue_str(Conn *c, const char *s) {
    return conn_queue_bytes(c, s, strlen(s));
}

static void conn_close(int idx);

/* Flush pending outbound bytes without blocking. Closes connection if close_after_write is set. */
static void conn_flush(int idx) {
    Conn *c = &g_conns[idx];
    if (c->fd < 0) return;

    while (c->out_sent < c->out_len) {
        ssize_t n = send(c->fd, c->out_buf + c->out_sent, c->out_len - c->out_sent, MSG_NOSIGNAL);
        if (n > 0) {
            c->out_sent += (size_t)n;
            continue;
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
        conn_close(idx);
        return;
    }

    if (c->out_sent == c->out_len) {
        c->out_len = 0;
        c->out_sent = 0;
        if (c->close_after_write) {
            conn_close(idx);
        }
    }
}

/*
 * Scheduling Policy (§4.3): Priority with Aging.
 * Priority is 0..9 (9 highest, 0 default).
 * Every AGING_INTERVAL_SEC seconds spent waiting adds +1 effective priority to prevent starvation.
 * Ties are broken in FIFO order (lowest job num_id first).
 */
static int pick_next_job(time_t now, int *out_eff_prio) {
    int best_idx = -1;
    int best_eff = -1;

    for (int i = 0; i < g_job_count; i++) {
        Job *j = &g_jobs[i];
        if (j->state != STATE_QUEUED) continue;

        int waited = (int)(now - j->submitted_at);
        if (waited < 0) waited = 0;
        int eff = j->priority + (waited / AGING_INTERVAL_SEC);

        if (best_idx < 0 || eff > best_eff) {
            best_idx = i;
            best_eff = eff;
        }
    }

    if (out_eff_prio) *out_eff_prio = best_eff;
    return best_idx;
}

static int pick_free_worker(void) {
    int best_w = -1;
    int best_free = 0;

    for (int i = 0; i < MAX_CONNS; i++) {
        if (g_conns[i].fd >= 0 && g_conns[i].role == ROLE_WORKER) {
            int free_slots = g_conns[i].max_slots - g_conns[i].running_jobs;
            if (free_slots > best_free) {
                best_free = free_slots;
                best_w = i;
            }
        }
    }
    return best_w;
}

static void dispatch_jobs(void) {
    time_t now = time(NULL);
    for (;;) {
        int w_idx = pick_free_worker();
        if (w_idx < 0) break;

        int eff_prio = 0;
        int j_idx = pick_next_job(now, &eff_prio);
        if (j_idx < 0) break;

        Job *j = &g_jobs[j_idx];
        Conn *w = &g_conns[w_idx];

        job_set_state(j, STATE_RUNNING, 0);
        j->worker_conn_idx = w_idx;
        w->running_jobs++;

        char msg[MAX_LINE_LEN];
        snprintf(msg, sizeof(msg), "RUN %s %d %s\n", j->id, j->timeout, j->cmd);
        conn_queue_str(w, msg);
        conn_flush(w_idx);

        printf("server: job %s sent to worker #%d (prio=%d, eff=%d, slots=%d/%d)\n",
               j->id, w->worker_id, j->priority, eff_prio, w->running_jobs, w->max_slots);
        fflush(stdout);
    }
}

static void notify_cancel_waiter(Job *j) {
    if (j->cancel_waiter_idx < 0) return;
    int c_idx = j->cancel_waiter_idx;
    j->cancel_waiter_idx = -1;

    if (c_idx >= 0 && c_idx < MAX_CONNS && g_conns[c_idx].fd >= 0) {
        char reply[64];
        snprintf(reply, sizeof(reply), "%s CANCELLED\n", j->id);
        conn_queue_str(&g_conns[c_idx], reply);
        g_conns[c_idx].close_after_write = 1;
        conn_flush(c_idx);
    }
}

static void conn_close(int idx) {
    Conn *c = &g_conns[idx];
    if (c->fd < 0) return;

    int was_worker = (c->role == ROLE_WORKER);
    int wid = c->worker_id;

    close(c->fd);
    c->fd = -1;
    free(c->out_buf);
    c->out_buf = NULL;
    c->out_len = c->out_sent = c->out_cap = 0;
    c->in_len = 0;
    c->reading_payload = 0;
    c->close_after_write = 0;
    c->role = ROLE_UNKNOWN;
    c->running_jobs = 0;
    c->max_slots = 0;

    /* Detach any job whose cancel waiter was this client */
    for (int i = 0; i < g_job_count; i++) {
        if (g_jobs[i].cancel_waiter_idx == idx) {
            g_jobs[i].cancel_waiter_idx = -1;
        }
    }

    /* Durability & recovery: if a worker disconnects with running jobs, mark them killed */
    if (was_worker) {
        printf("server: worker #%d disconnected\n", wid);
        fflush(stdout);
        for (int i = 0; i < g_job_count; i++) {
            Job *j = &g_jobs[i];
            if (j->worker_conn_idx == idx && j->state == STATE_RUNNING) {
                j->worker_conn_idx = -1;
                if (j->cancel_requested) {
                    job_set_state(j, STATE_CANCELLED, 0);
                    notify_cancel_waiter(j);
                } else {
                    job_set_state(j, STATE_KILLED_SIGNAL, 9);
                }
                printf("server: job %s marked %s (worker #%d gone)\n",
                       j->id, state_name(j->state), wid);
                fflush(stdout);
            }
        }
    }
}

static void complete_job_report(int c_idx) {
    Conn *c = &g_conns[c_idx];
    int j_idx = c->payload_job_idx;
    JobState target_st = c->payload_target_state;
    int target_code = c->payload_target_code;

    c->reading_payload = 0;
    c->payload_job_idx = -1;
    c->payload_expected = 0;
    c->payload_received = 0;

    if (j_idx >= 0 && j_idx < g_job_count) {
        Job *j = &g_jobs[j_idx];
        if (j->worker_conn_idx == c_idx) {
            j->worker_conn_idx = -1;
            if (c->running_jobs > 0) c->running_jobs--;
        }

        if (j->cancel_requested || target_st == STATE_CANCELLED) {
            job_set_state(j, STATE_CANCELLED, 0);
        } else {
            job_set_state(j, target_st, target_code);
        }

        printf("server: job %s finished (%s %d, %zu bytes)\n",
               j->id, state_name(j->state), j->exit_or_sig, j->output_len);
        fflush(stdout);

        notify_cancel_waiter(j);
    }

    dispatch_jobs();
}

static void handle_line(int c_idx, const char *line) {
    Conn *c = &g_conns[c_idx];

    /* 1. Worker registration: WORKER <K> */
    if (strncmp(line, "WORKER ", 7) == 0) {
        int k = atoi(line + 7);
        if (k < 1) k = 1;
        if (k > MAX_SLOTS) k = MAX_SLOTS;

        c->role = ROLE_WORKER;
        c->worker_id = g_next_worker_id++;
        c->max_slots = k;
        c->running_jobs = 0;

        conn_queue_str(c, "OK\n");
        conn_flush(c_idx);

        printf("server: worker #%d connected (K=%d)\n", c->worker_id, k);
        fflush(stdout);

        dispatch_jobs();
        return;
    }

    /* 2. Worker report: REPORT <id> <DONE <code> | KILLED TIMEOUT | KILLED SIGNAL <sig> | CANCELLED> <len> */
    if (strncmp(line, "REPORT ", 7) == 0 && c->role == ROLE_WORKER) {
        char id[MAX_ID_LEN];
        char tok1[32], tok2[32];
        int code = 0;
        unsigned long out_len = 0;
        JobState st = STATE_KILLED_SIGNAL;

        if (sscanf(line + 7, "%31s %31s %31s %d %lu", id, tok1, tok2, &code, &out_len) == 5 &&
            strcmp(tok1, "KILLED") == 0 && strcmp(tok2, "SIGNAL") == 0) {
            st = STATE_KILLED_SIGNAL;
        } else if (sscanf(line + 7, "%31s %31s %31s %lu", id, tok1, tok2, &out_len) == 4 &&
                   strcmp(tok1, "KILLED") == 0 && strcmp(tok2, "TIMEOUT") == 0) {
            st = STATE_KILLED_TIMEOUT;
            code = 0;
        } else if (sscanf(line + 7, "%31s %31s %d %lu", id, tok1, &code, &out_len) == 4 &&
                   strcmp(tok1, "DONE") == 0) {
            st = STATE_DONE;
        } else if (sscanf(line + 7, "%31s %31s %lu", id, tok1, &out_len) == 3 &&
                   strcmp(tok1, "CANCELLED") == 0) {
            st = STATE_CANCELLED;
            code = 0;
        } else {
            fprintf(stderr, "server: malformed REPORT: %s\n", line);
            return;
        }

        if (out_len > MAX_OUTPUT_SIZE) out_len = MAX_OUTPUT_SIZE;

        int j_idx = find_job_by_id(id);
        c->payload_job_idx = j_idx;
        c->payload_expected = (size_t)out_len;
        c->payload_received = 0;
        c->payload_target_state = st;
        c->payload_target_code = code;

        if (j_idx >= 0) {
            Job *j = &g_jobs[j_idx];
            free(j->output);
            j->output = (out_len > 0) ? malloc(out_len) : NULL;
            j->output_len = (j->output != NULL) ? (size_t)out_len : 0;
        }

        if (out_len == 0) {
            complete_job_report(c_idx);
        } else {
            c->reading_payload = 1;
        }
        return;
    }

    /* 3. Client requests */
    c->role = ROLE_CLIENT;

    if (strncmp(line, "SUBMIT ", 7) == 0) {
        /* Format: SUBMIT <timeout> <priority> <cmd> */
        const char *p = line + 7;
        char *end1 = NULL, *end2 = NULL;
        long timeout = strtol(p, &end1, 10);
        if (!end1 || *end1 != ' ') {
            conn_queue_str(c, "ERROR\n");
            c->close_after_write = 1;
            conn_flush(c_idx);
            return;
        }
        long prio = strtol(end1 + 1, &end2, 10);
        if (!end2 || *end2 != ' ') {
            conn_queue_str(c, "ERROR\n");
            c->close_after_write = 1;
            conn_flush(c_idx);
            return;
        }
        const char *cmd = end2 + 1;
        if (timeout < 1) timeout = 1;
        if (prio < 0) prio = 0;
        if (prio > 9) prio = 9;

        int j_idx = create_job(cmd, (int)timeout, (int)prio);
        if (j_idx < 0) {
            conn_queue_str(c, "ERROR\n");
            c->close_after_write = 1;
            conn_flush(c_idx);
            return;
        }

        Job *j = &g_jobs[j_idx];
        printf("server: job accepted %s (timeout=%ds, prio=%d, cmd=\"%s\")\n",
               j->id, j->timeout, j->priority, j->cmd);
        fflush(stdout);

        char reply[64];
        snprintf(reply, sizeof(reply), "%s\n", j->id);
        conn_queue_str(c, reply);
        c->close_after_write = 1;
        conn_flush(c_idx);

        dispatch_jobs();
        return;
    }

    if (strncmp(line, "STATUS ", 7) == 0) {
        const char *id = line + 7;
        int j_idx = find_job_by_id(id);
        char reply[128];
        if (j_idx < 0) {
            snprintf(reply, sizeof(reply), "%.63s UNKNOWN\n", id);
        } else {
            format_status_line(&g_jobs[j_idx], reply, sizeof(reply));
        }
        conn_queue_str(c, reply);
        c->close_after_write = 1;
        conn_flush(c_idx);
        return;
    }

    if (strncmp(line, "CANCEL ", 7) == 0) {
        const char *id = line + 7;
        int j_idx = find_job_by_id(id);
        char reply[128];

        if (j_idx < 0) {
            snprintf(reply, sizeof(reply), "%.63s UNKNOWN\n", id);
            conn_queue_str(c, reply);
            c->close_after_write = 1;
            conn_flush(c_idx);
            return;
        }

        Job *j = &g_jobs[j_idx];
        if (j->state == STATE_QUEUED) {
            job_set_state(j, STATE_CANCELLED, 0);
            printf("server: job %s cancelled (was QUEUED)\n", j->id);
            fflush(stdout);
            snprintf(reply, sizeof(reply), "%s CANCELLED\n", j->id);
            conn_queue_str(c, reply);
            c->close_after_write = 1;
            conn_flush(c_idx);
            return;
        }

        if (j->state == STATE_RUNNING) {
            int w_idx = j->worker_conn_idx;
            if (!j->cancel_requested && w_idx >= 0 && g_conns[w_idx].fd >= 0) {
                j->cancel_requested = 1;
                char wmsg[64];
                snprintf(wmsg, sizeof(wmsg), "CANCEL %s\n", j->id);
                conn_queue_str(&g_conns[w_idx], wmsg);
                conn_flush(w_idx);
                printf("server: cancel forwarded for %s to worker #%d\n",
                       j->id, g_conns[w_idx].worker_id);
                fflush(stdout);
            }
            /* Wait briefly for worker to kill & reap process group before replying to client */
            if (j->cancel_waiter_idx < 0) {
                j->cancel_waiter_idx = c_idx;
                j->cancel_deadline_ms = now_ms() + 1500;
            } else {
                snprintf(reply, sizeof(reply), "%s CANCELLED\n", j->id);
                conn_queue_str(c, reply);
                c->close_after_write = 1;
                conn_flush(c_idx);
            }
            return;
        }

        snprintf(reply, sizeof(reply), "%s ALREADY FINISHED\n", j->id);
        conn_queue_str(c, reply);
        c->close_after_write = 1;
        conn_flush(c_idx);
        return;
    }

    if (strncmp(line, "FETCH ", 6) == 0) {
        const char *id = line + 6;
        int j_idx = find_job_by_id(id);
        if (j_idx < 0) {
            conn_queue_str(c, "UNKNOWN\n");
            c->close_after_write = 1;
            conn_flush(c_idx);
            return;
        }

        Job *j = &g_jobs[j_idx];
        if (j->state == STATE_QUEUED || j->state == STATE_RUNNING) {
            conn_queue_str(c, "NOT_FINISHED\n");
            c->close_after_write = 1;
            conn_flush(c_idx);
            return;
        }

        char hdr[64];
        snprintf(hdr, sizeof(hdr), "OK %zu\n", j->output_len);
        conn_queue_str(c, hdr);
        if (j->output_len > 0 && j->output != NULL) {
            conn_queue_bytes(c, j->output, j->output_len);
        }
        c->close_after_write = 1;
        conn_flush(c_idx);
        return;
    }

    conn_queue_str(c, "ERROR\n");
    c->close_after_write = 1;
    conn_flush(c_idx);
}

/* Process all complete lines and/or binary payload bytes currently buffered in c->in_buf. */
static void process_conn_buffer(int c_idx) {
    Conn *c = &g_conns[c_idx];

    while (c->fd >= 0 && c->in_len > 0) {
        if (c->reading_payload) {
            size_t need = c->payload_expected - c->payload_received;
            size_t take = (c->in_len < need) ? c->in_len : need;

            if (c->payload_job_idx >= 0 && c->payload_job_idx < g_job_count) {
                Job *j = &g_jobs[c->payload_job_idx];
                if (j->output && c->payload_received + take <= j->output_len) {
                    memcpy(j->output + c->payload_received, c->in_buf, take);
                }
            }

            c->payload_received += take;
            memmove(c->in_buf, c->in_buf + take, c->in_len - take);
            c->in_len -= take;

            if (c->payload_received >= c->payload_expected) {
                complete_job_report(c_idx);
            }
            continue;
        }

        char *nl = memchr(c->in_buf, '\n', c->in_len);
        if (!nl) {
            if (c->in_len >= sizeof(c->in_buf) - 1) {
                /* Overlong garbage line: close connection safely */
                conn_close(c_idx);
            }
            break;
        }

        size_t line_len = (size_t)(nl - c->in_buf);
        char line[MAX_LINE_LEN];
        memcpy(line, c->in_buf, line_len);
        if (line_len > 0 && line[line_len - 1] == '\r') line_len--;
        line[line_len] = '\0';

        size_t consumed = (size_t)(nl - c->in_buf) + 1;
        memmove(c->in_buf, c->in_buf + consumed, c->in_len - consumed);
        c->in_len -= consumed;

        if (line_len > 0) {
            handle_line(c_idx, line);
        }
    }
}

/* Read available bytes from a non-blocking connection. Handles partial reads & sudden EOF cleanly. */
static void handle_conn_read(int c_idx) {
    Conn *c = &g_conns[c_idx];
    for (;;) {
        if (c->fd < 0) return;
        size_t space = sizeof(c->in_buf) - c->in_len;
        if (space == 0) {
            process_conn_buffer(c_idx);
            if (c->fd < 0) return;
            space = sizeof(c->in_buf) - c->in_len;
            if (space == 0) {
                conn_close(c_idx);
                return;
            }
        }

        ssize_t n = read(c->fd, c->in_buf + c->in_len, space);
        if (n > 0) {
            c->in_len += (size_t)n;
            process_conn_buffer(c_idx);
            continue;
        }
        if (n == 0) {
            /* Clean EOF (or client died mid-request): discard incomplete line and close */
            conn_close(c_idx);
            return;
        }
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) return;
        conn_close(c_idx);
        return;
    }
}

int main(int argc, char **argv) {
    /* Reference serialize/deserialize so compiler keeps them linked without unused warnings */
    (void)job_serialize;
    (void)job_deserialize;

    if (argc < 2) {
        fprintf(stderr, "Usage: ./server <port>\n");
        return 1;
    }

    int port = atoi(argv[1]);
    if (port <= 0 || port > 65535) {
        fprintf(stderr, "server: invalid port %s\n", argv[1]);
        return 1;
    }

    signal(SIGPIPE, SIG_IGN);

    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = handle_sigterm;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0; /* Wake poll() immediately on SIGTERM */
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT,  &sa, NULL);

    for (int i = 0; i < MAX_CONNS; i++) {
        g_conns[i].fd = -1;
    }

    int listen_fd = server_listen(port);
    if (listen_fd < 0) {
        return 1;
    }
    set_nonblocking(listen_fd);

    printf("server: listening on port %d\n", port);
    fflush(stdout);

    while (!g_stop) {
        struct pollfd pfds[1 + MAX_CONNS];
        int map_idx[1 + MAX_CONNS];
        int nfds = 0;

        pfds[nfds].fd = listen_fd;
        pfds[nfds].events = POLLIN;
        map_idx[nfds] = -1;
        nfds++;

        for (int i = 0; i < MAX_CONNS; i++) {
            if (g_conns[i].fd >= 0) {
                pfds[nfds].fd = g_conns[i].fd;
                pfds[nfds].events = POLLIN;
                if (g_conns[i].out_sent < g_conns[i].out_len) {
                    pfds[nfds].events |= POLLOUT;
                }
                map_idx[nfds] = i;
                nfds++;
            }
        }

        int ret = poll(pfds, (nfds_t)nfds, 100);
        if (ret < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            break;
        }

        /* Accept new connections (non-blocking loop) */
        if (ret > 0 && (pfds[0].revents & POLLIN)) {
            for (;;) {
                int cfd = server_accept(listen_fd);
                if (cfd < 0) {
                    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) break;
                    break;
                }
                set_nonblocking(cfd);

                int slot = -1;
                for (int i = 0; i < MAX_CONNS; i++) {
                    if (g_conns[i].fd < 0) {
                        slot = i;
                        break;
                    }
                }
                if (slot < 0) {
                    close(cfd);
                    continue;
                }

                memset(&g_conns[slot], 0, sizeof(Conn));
                g_conns[slot].fd = cfd;
                g_conns[slot].role = ROLE_UNKNOWN;
                g_conns[slot].payload_job_idx = -1;
                printf("server: client connected (fd=%d)\n", cfd);
                fflush(stdout);
            }
        }

        /* Service active connections */
        if (ret > 0) {
            for (int p = 1; p < nfds; p++) {
                int c_idx = map_idx[p];
                if (g_conns[c_idx].fd < 0) continue;

                if (pfds[p].revents & (POLLIN | POLLHUP | POLLERR)) {
                    handle_conn_read(c_idx);
                }
                if (g_conns[c_idx].fd >= 0 && (pfds[p].revents & POLLOUT)) {
                    conn_flush(c_idx);
                }
            }
        }

        /* Safety check for any cancel waiter whose worker stalled */
        int64_t now = now_ms();
        for (int i = 0; i < g_job_count; i++) {
            if (g_jobs[i].cancel_waiter_idx >= 0 && now >= g_jobs[i].cancel_deadline_ms) {
                job_set_state(&g_jobs[i], STATE_CANCELLED, 0);
                notify_cancel_waiter(&g_jobs[i]);
            }
        }
    }

    printf("server: shutting down cleanly on SIGTERM\n");
    fflush(stdout);

    close(listen_fd);
    for (int i = 0; i < MAX_CONNS; i++) {
        if (g_conns[i].fd >= 0) {
            close(g_conns[i].fd);
            free(g_conns[i].out_buf);
        }
    }
    for (int i = 0; i < g_job_count; i++) {
        free(g_jobs[i].cmd);
        free(g_jobs[i].output);
    }
    free(g_jobs);
    return 0;
}

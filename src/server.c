/* server.c — Dispatch center.

   One thread, one poll() loop, non-blocking sockets. Every connection has
   its own input and output buffer, so a slow or half-sent client never
   blocks anyone else.

   Data structures:
     tasks[]      global task state table (task id n lives at tasks[n-1])
     queue        FIFO of QUEUED tasks, linked through task.next
     conns[]      every connected client / worker

   Policy: whenever a task is queued or a worker slot frees up, dispatch()
   pops tasks in FIFO order and gives each one to the least-loaded worker
   that still has a free slot.                                              */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "net.h"
#include "protocol.h"

#define MAX_CONNS 1024

/* ------------------------------------------------------------------ */
/* Task state table                                                    */
/* ------------------------------------------------------------------ */

typedef enum { ST_QUEUED, ST_RUNNING, ST_DONE, ST_KILLED, ST_CANCELLED } state_t;
static const char *state_name[] = { "QUEUED", "RUNNING", "DONE", "KILLED", "CANCELLED" };

typedef struct {
    state_t state;
    int     timeout;
    char   *cmd;
    int     exit_code;      /* DONE: exit code, KILLED: signal       */
    char   *output;
    size_t  out_len;
    int     worker;         /* conn index while RUNNING, else -1     */
    int     next;           /* next task index in the queue, or -1   */
} task_t;

static task_t *tasks;
static int ntasks, tasks_cap;
static int q_head = -1, q_tail = -1;

static int is_finished(const task_t *t) { return t->state >= ST_DONE; }

static void q_push_back(int ti) {
    tasks[ti].next = -1;
    if (q_tail < 0) q_head = ti; else tasks[q_tail].next = ti;
    q_tail = ti;
}

static void q_push_front(int ti) {
    tasks[ti].next = q_head;
    q_head = ti;
    if (q_tail < 0) q_tail = ti;
}

static int q_pop(void) {
    int ti = q_head;
    if (ti < 0) return -1;
    q_head = tasks[ti].next;
    if (q_head < 0) q_tail = -1;
    tasks[ti].next = -1;
    return ti;
}

static void q_remove(int ti) {
    int prev = -1;
    for (int cur = q_head; cur >= 0; prev = cur, cur = tasks[cur].next) {
        if (cur != ti) continue;
        if (prev < 0) q_head = tasks[cur].next; else tasks[prev].next = tasks[cur].next;
        if (q_tail == cur) q_tail = prev;
        tasks[cur].next = -1;
        return;
    }
}

static int task_new(int timeout, const char *cmd) {
    if (ntasks == tasks_cap) {
        int ncap = tasks_cap ? tasks_cap * 2 : 64;
        task_t *n = realloc(tasks, ncap * sizeof *n);
        if (!n) return -1;
        tasks = n; tasks_cap = ncap;
    }
    char *c = strdup(cmd);
    if (!c) return -1;
    task_t *t = &tasks[ntasks];
    memset(t, 0, sizeof *t);
    t->state = ST_QUEUED; t->timeout = timeout; t->cmd = c;
    t->worker = -1; t->next = -1;
    return ntasks++;
}

/* "T04-7" or "7" -> task index 6, or -1 */
static int parse_task_id(const char *s) {
    if (!s) return -1;
    if (strncmp(s, TASK_PREFIX, strlen(TASK_PREFIX)) == 0) s += strlen(TASK_PREFIX);
    char *end;
    errno = 0;
    long n = strtol(s, &end, 10);
    if (errno || end == s || *end || n < 1 || n > ntasks) return -1;
    return (int)n - 1;
}

/* ------------------------------------------------------------------ */
/* Connections                                                         */
/* ------------------------------------------------------------------ */

enum { ROLE_NEW, ROLE_CLIENT, ROLE_WORKER };

typedef struct {
    int    fd;              /* -1 = free entry                       */
    int    role;
    char  *in;  size_t in_len,  in_cap;
    char  *out; size_t out_len, out_cap;
    int    closing;         /* close once the output is flushed      */
    /* worker only */
    int    slots, busy;
    int    pend_task;       /* task whose RESULT payload we await    */
    size_t pend_len;
    int    pend_killed, pend_code;
    int    pend_active;
} conn_t;

static conn_t conns[MAX_CONNS];
static int    nconns_hi;    /* highest used index + 1 */
static volatile sig_atomic_t stop_flag;

static void logmsg(const char *fmt, ...) {
    va_list ap;
    va_start(ap, fmt);
    fprintf(stderr, "[server] ");
    vfprintf(stderr, fmt, ap);
    fputc('\n', stderr);
    va_end(ap);
}

static int buf_reserve(char **buf, size_t *cap, size_t need) {
    if (need <= *cap) return 0;
    size_t ncap = *cap ? *cap : 1024;
    while (ncap < need) ncap *= 2;
    char *n = realloc(*buf, ncap);
    if (!n) return -1;
    *buf = n; *cap = ncap;
    return 0;
}

static void conn_flush(conn_t *c) {
    size_t off = 0;
    while (off < c->out_len) {
        ssize_t n = write(c->fd, c->out + off, c->out_len - off);
        if (n > 0) { off += n; continue; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) break;
        c->closing = 1; c->out_len = 0; off = 0;   /* peer gone */
        break;
    }
    memmove(c->out, c->out + off, c->out_len - off);
    c->out_len -= off;
}

static void send_raw(conn_t *c, const char *data, size_t len) {
    if (c->fd < 0 || buf_reserve(&c->out, &c->out_cap, c->out_len + len) < 0) return;
    memcpy(c->out + c->out_len, data, len);
    c->out_len += len;
    conn_flush(c);
}

static void sendf(conn_t *c, const char *fmt, ...) {
    char line[MAX_LINE + 64];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(line, sizeof line, fmt, ap);
    va_end(ap);
    if (n < 0) return;
    if ((size_t)n >= sizeof line) n = sizeof line - 1;
    send_raw(c, line, n);
}

/* ------------------------------------------------------------------ */
/* Scheduling policy: FIFO queue, least-loaded worker                  */
/* ------------------------------------------------------------------ */

static int pick_worker(void) {
    int best = -1;
    for (int i = 0; i < nconns_hi; i++) {
        conn_t *c = &conns[i];
        if (c->fd < 0 || c->role != ROLE_WORKER || c->closing || c->busy >= c->slots) continue;
        /* lower busy/slots ratio wins:  busy_i/slots_i < busy_b/slots_b */
        if (best < 0 || c->busy * conns[best].slots < conns[best].busy * c->slots) best = i;
    }
    return best;
}

static void dispatch(void) {
    while (q_head >= 0) {
        int w = pick_worker();
        if (w < 0) return;
        int ti = q_pop();
        task_t *t = &tasks[ti];
        t->state = ST_RUNNING;
        t->worker = w;
        conns[w].busy++;
        sendf(&conns[w], "JOB %d %d %s\n", ti + 1, t->timeout, t->cmd);
        logmsg("dispatch %s%d -> worker %d (%d/%d busy)",
               TASK_PREFIX, ti + 1, w, conns[w].busy, conns[w].slots);
    }
}

/* ------------------------------------------------------------------ */
/* Client commands                                                     */
/* ------------------------------------------------------------------ */

static void cmd_submit(conn_t *c, char *args) {
    if (!args) { sendf(c, "ERR usage: SUBMIT <timeout_sec> <command>\n"); return; }
    char *end;
    errno = 0;
    long timeout = strtol(args, &end, 10);
    if (errno || end == args || *end != ' ') {
        sendf(c, "ERR usage: SUBMIT <timeout_sec> <command>\n"); return;
    }
    if (timeout < 1 || timeout > MAX_TIMEOUT) {
        sendf(c, "ERR timeout must be 1..%d seconds\n", MAX_TIMEOUT); return;
    }
    char *cmd = end;
    while (*cmd == ' ') cmd++;
    if (!*cmd) { sendf(c, "ERR empty command\n"); return; }
    if (strlen(cmd) > MAX_CMD) { sendf(c, "ERR command longer than %d bytes\n", MAX_CMD); return; }

    int ti = task_new((int)timeout, cmd);
    if (ti < 0) { sendf(c, "ERR out of memory\n"); return; }
    q_push_back(ti);
    logmsg("queued %s%d (timeout %lds): %s", TASK_PREFIX, ti + 1, timeout, cmd);
    sendf(c, "OK %s%d\n", TASK_PREFIX, ti + 1);
    dispatch();
}

static void cmd_status(conn_t *c, char *args) {
    int ti = parse_task_id(args);
    if (ti < 0) { sendf(c, "ERR unknown task\n"); return; }
    task_t *t = &tasks[ti];
    if (t->state == ST_DONE)
        sendf(c, "OK %s%d DONE %d\n", TASK_PREFIX, ti + 1, t->exit_code);
    else
        sendf(c, "OK %s%d %s\n", TASK_PREFIX, ti + 1, state_name[t->state]);
}

static void cmd_fetch(conn_t *c, char *args) {
    int ti = parse_task_id(args);
    if (ti < 0) { sendf(c, "ERR unknown task\n"); return; }
    task_t *t = &tasks[ti];
    if (!is_finished(t)) {
        sendf(c, "ERR %s%d not finished (%s)\n", TASK_PREFIX, ti + 1, state_name[t->state]);
        return;
    }
    sendf(c, "OK %s%d %zu\n", TASK_PREFIX, ti + 1, t->out_len);
    if (t->out_len) send_raw(c, t->output, t->out_len);
}

static void cmd_cancel(conn_t *c, char *args) {
    int ti = parse_task_id(args);
    if (ti < 0) { sendf(c, "ERR unknown task\n"); return; }
    task_t *t = &tasks[ti];
    if (t->state == ST_QUEUED) {
        q_remove(ti);
    } else if (t->state == ST_RUNNING) {
        /* the worker keeps the slot until it reports the job's RESULT */
        sendf(&conns[t->worker], "KILL %d\n", ti + 1);
    } else {
        sendf(c, "ERR %s%d already %s\n", TASK_PREFIX, ti + 1, state_name[t->state]);
        return;
    }
    t->state = ST_CANCELLED;
    logmsg("cancelled %s%d", TASK_PREFIX, ti + 1);
    sendf(c, "OK %s%d CANCELLED\n", TASK_PREFIX, ti + 1);
}

/* ------------------------------------------------------------------ */
/* Worker reports                                                      */
/* ------------------------------------------------------------------ */

static void worker_result(int wi, const char *payload) {
    conn_t *w = &conns[wi];
    w->pend_active = 0;
    int ti = w->pend_task;
    if (ti < 0 || ti >= ntasks || tasks[ti].worker != wi) {
        logmsg("worker %d: RESULT for task %d it does not own, ignored", wi, ti + 1);
        return;
    }
    task_t *t = &tasks[ti];
    t->worker = -1;
    w->busy--;
    free(t->output);
    t->output = NULL;
    t->out_len = 0;
    if (w->pend_len) {
        t->output = malloc(w->pend_len);
        if (t->output) { memcpy(t->output, payload, w->pend_len); t->out_len = w->pend_len; }
    }
    t->exit_code = w->pend_code;
    if (t->state == ST_RUNNING)             /* CANCELLED stays CANCELLED */
        t->state = w->pend_killed ? ST_KILLED : ST_DONE;
    logmsg("%s%d -> %s (code %d, %zu bytes output)", TASK_PREFIX, ti + 1,
           state_name[t->state], t->exit_code, t->out_len);
    dispatch();
}

static void worker_line(int wi, char *line) {
    conn_t *w = &conns[wi];
    int id, code;
    char st[16];
    size_t len;
    if (sscanf(line, "RESULT %d %15s %d %zu", &id, st, &code, &len) == 4 &&
        (strcmp(st, "DONE") == 0 || strcmp(st, "KILLED") == 0) && len <= MAX_OUTPUT) {
        w->pend_task = id - 1;
        w->pend_killed = (strcmp(st, "KILLED") == 0);
        w->pend_code = code;
        w->pend_len = len;
        w->pend_active = 1;
        return;
    }
    logmsg("worker %d: bad message '%s', disconnecting", wi, line);
    w->closing = 1;
}

/* ------------------------------------------------------------------ */
/* Line dispatch                                                       */
/* ------------------------------------------------------------------ */

static void handle_line(int ci, char *line) {
    conn_t *c = &conns[ci];
    size_t L = strlen(line);
    if (L && line[L - 1] == '\r') line[--L] = '\0';

    if (c->role == ROLE_WORKER) { worker_line(ci, line); return; }
    if (L == 0) return;

    char *args = strchr(line, ' ');
    if (args) { *args++ = '\0'; while (*args == ' ') args++; if (!*args) args = NULL; }

    if (c->role == ROLE_NEW && strcmp(line, "WORKER") == 0) {
        long slots = args ? strtol(args, NULL, 10) : 0;
        if (slots < 1 || slots > MAX_SLOTS) { sendf(c, "ERR slots must be 1..%d\n", MAX_SLOTS); return; }
        c->role = ROLE_WORKER;
        c->slots = (int)slots;
        c->busy = 0;
        logmsg("worker %d registered with %ld slots", ci, slots);
        sendf(c, "OK WORKER %d\n", ci);
        dispatch();
        return;
    }
    c->role = ROLE_CLIENT;
    if      (strcmp(line, "SUBMIT") == 0) cmd_submit(c, args);
    else if (strcmp(line, "STATUS") == 0) cmd_status(c, args);
    else if (strcmp(line, "FETCH")  == 0) cmd_fetch(c, args);
    else if (strcmp(line, "CANCEL") == 0) cmd_cancel(c, args);
    else if (strcmp(line, "QUIT")   == 0) { sendf(c, "OK BYE\n"); c->closing = 1; }
    else sendf(c, "ERR unknown command '%s'\n", line);
}

/* Consume every complete line (and worker payload) in the input buffer. */
static void process_input(int ci) {
    conn_t *c = &conns[ci];
    size_t off = 0;
    while (!c->closing) {
        if (c->pend_active) {           /* may be a 0-byte payload */
            if (c->in_len - off < c->pend_len) break;
            size_t len = c->pend_len;
            worker_result(ci, c->in + off);
            off += len;
            continue;
        }
        if (off >= c->in_len) break;
        char *nl = memchr(c->in + off, '\n', c->in_len - off);
        if (!nl) break;
        *nl = '\0';
        handle_line(ci, c->in + off);
        off = (size_t)(nl - c->in) + 1;
    }
    memmove(c->in, c->in + off, c->in_len - off);
    c->in_len -= off;
    if (!c->pend_active && c->in_len > MAX_LINE) {
        sendf(c, "ERR line longer than %d bytes\n", MAX_LINE);
        c->closing = 1;
    }
}

/* ------------------------------------------------------------------ */
/* Connection lifecycle                                                */
/* ------------------------------------------------------------------ */

static void set_nonblock(int fd) {
    int fl = fcntl(fd, F_GETFL);
    fcntl(fd, F_SETFL, fl | O_NONBLOCK);
    fcntl(fd, F_SETFD, FD_CLOEXEC);
}

static void conn_close(int ci) {
    conn_t *c = &conns[ci];
    if (c->role == ROLE_WORKER) {
        /* put its RUNNING tasks back at the head of the queue, keeping FIFO order */
        for (int ti = ntasks - 1; ti >= 0; ti--) {
            if (tasks[ti].worker != ci) continue;
            tasks[ti].worker = -1;
            if (tasks[ti].state == ST_RUNNING) {
                tasks[ti].state = ST_QUEUED;
                q_push_front(ti);
                logmsg("requeued %s%d (worker %d gone)", TASK_PREFIX, ti + 1, ci);
            }
        }
        logmsg("worker %d disconnected", ci);
    }
    close(c->fd);
    free(c->in);
    free(c->out);
    memset(c, 0, sizeof *c);
    c->fd = -1;
    while (nconns_hi > 0 && conns[nconns_hi - 1].fd < 0) nconns_hi--;
    dispatch();
}

static void accept_new(int lfd) {
    for (;;) {
        int fd = accept(lfd, NULL, NULL);
        if (fd < 0) {
            if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)
                perror("accept");
            return;
        }
        int slot = -1;
        for (int i = 0; i < MAX_CONNS; i++) if (conns[i].fd < 0) { slot = i; break; }
        if (slot < 0) {
            const char *msg = "ERR server full\n";
            if (write(fd, msg, strlen(msg)) < 0) { /* ignore */ }
            close(fd);
            continue;
        }
        set_nonblock(fd);
        conn_t *c = &conns[slot];
        memset(c, 0, sizeof *c);
        c->fd = fd;
        c->role = ROLE_NEW;
        if (slot >= nconns_hi) nconns_hi = slot + 1;
    }
}

static void conn_read(int ci) {
    conn_t *c = &conns[ci];
    for (;;) {
        if (buf_reserve(&c->in, &c->in_cap, c->in_len + 65536) < 0) { c->closing = 1; return; }
        ssize_t n = read(c->fd, c->in + c->in_len, c->in_cap - c->in_len);
        if (n > 0) { c->in_len += n; process_input(ci); if (c->closing) return; continue; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return;
        /* EOF (or error): answer what was already sent, then close */
        process_input(ci);
        c->closing = 1;
        return;
    }
}

static void on_signal(int sig) { (void)sig; stop_flag = 1; }

static void usage(const char *p) {
    fprintf(stderr, "usage: %s [--port N]\n", p);
    exit(EXIT_FAILURE);
}

int main(int argc, char **argv) {
    int port = DEFAULT_PORT;
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--port") == 0 && i + 1 < argc) port = atoi(argv[++i]);
        else usage(argv[0]);
    }
    if (port <= 0 || port > 65535) usage(argv[0]);

    signal(SIGPIPE, SIG_IGN);
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = on_signal;          /* no SA_RESTART: poll() returns EINTR */
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);

    for (int i = 0; i < MAX_CONNS; i++) conns[i].fd = -1;

    int lfd = server_listen(port);
    set_nonblock(lfd);
    logmsg("listening on port %d", port);

    static struct pollfd pfds[MAX_CONNS + 1];
    static int           pidx[MAX_CONNS + 1];

    while (!stop_flag) {
        int n = 0;
        pfds[n].fd = lfd; pfds[n].events = POLLIN; pidx[n++] = -1;
        for (int i = 0; i < nconns_hi; i++) {
            conn_t *c = &conns[i];
            if (c->fd < 0) continue;
            if (c->closing && c->out_len == 0) { conn_close(i); continue; }
            pfds[n].fd = c->fd;
            pfds[n].events = (c->closing ? 0 : POLLIN) | (c->out_len ? POLLOUT : 0);
            pidx[n++] = i;
        }
        if (poll(pfds, n, -1) < 0) {
            if (errno == EINTR) continue;
            perror("poll");
            break;
        }
        if (pfds[0].revents & POLLIN) accept_new(lfd);
        for (int k = 1; k < n; k++) {
            int i = pidx[k];
            conn_t *c = &conns[i];
            short re = pfds[k].revents;
            if (c->fd != pfds[k].fd || !re) continue;
            if (re & POLLOUT) conn_flush(c);
            if (re & (POLLIN | POLLHUP | POLLERR)) {
                if (c->closing) { c->out_len = 0; continue; }   /* peer gone while flushing */
                conn_read(i);
            }
        }
    }

    logmsg("shutting down");
    for (int i = 0; i < nconns_hi; i++) if (conns[i].fd >= 0) close(conns[i].fd);
    close(lfd);
    return 0;
}

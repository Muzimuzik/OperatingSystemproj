#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "net.h"
#include "protocol.h"

static void print_usage(void) {
    fprintf(stderr,
        "Usage:\n"
        "  ./client <host> <port> submit \"<command>\" <timeout> [priority]\n"
        "  ./client <host> <port> status <id>\n"
        "  ./client <host> <port> cancel <id>\n"
        "  ./client <host> <port> fetch <id>\n");
}

static int ends_with(const char *str, const char *suffix) {
    size_t slen = strlen(str);
    size_t suflen = strlen(suffix);
    if (slen < suflen) return 0;
    return strcmp(str + slen - suflen, suffix) == 0;
}

int main(int argc, char **argv) {
    signal(SIGPIPE, SIG_IGN);

    if (argc < 5) {
        print_usage();
        return 1;
    }

    const char *host = argv[1];
    int port = atoi(argv[2]);
    const char *verb = argv[3];

    if (port <= 0 || port > 65535) {
        fprintf(stderr, "client: invalid port %s\n", argv[2]);
        return 1;
    }

    /* Validate verb arguments before connecting */
    char req[MAX_LINE_LEN];
    int mode = 0; /* 1=submit, 2=status, 3=cancel, 4=fetch */
    const char *job_id = NULL;

    if (strcmp(verb, "submit") == 0) {
        if (argc < 6) {
            print_usage();
            return 1;
        }
        const char *raw_cmd = argv[4];
        int timeout = atoi(argv[5]);
        int priority = (argc >= 7) ? atoi(argv[6]) : 0;

        if (timeout < 1) {
            fprintf(stderr, "client: timeout must be >= 1\n");
            return 1;
        }
        if (priority < 0 || priority > 9) {
            fprintf(stderr, "client: priority must be 0..9\n");
            return 1;
        }

        /* Sanitize any embedded newlines in command so protocol stays single-line */
        char clean_cmd[MAX_CMD_LEN];
        size_t clen = strlen(raw_cmd);
        if (clen >= sizeof(clean_cmd)) clen = sizeof(clean_cmd) - 1;
        for (size_t i = 0; i < clen; i++) {
            clean_cmd[i] = (raw_cmd[i] == '\n' || raw_cmd[i] == '\r') ? ' ' : raw_cmd[i];
        }
        clean_cmd[clen] = '\0';

        snprintf(req, sizeof(req), "SUBMIT %d %d %s\n", timeout, priority, clean_cmd);
        mode = 1;
    } else if (strcmp(verb, "status") == 0) {
        job_id = argv[4];
        snprintf(req, sizeof(req), "STATUS %s\n", job_id);
        mode = 2;
    } else if (strcmp(verb, "cancel") == 0) {
        job_id = argv[4];
        snprintf(req, sizeof(req), "CANCEL %s\n", job_id);
        mode = 3;
    } else if (strcmp(verb, "fetch") == 0) {
        job_id = argv[4];
        snprintf(req, sizeof(req), "FETCH %s\n", job_id);
        mode = 4;
    } else {
        fprintf(stderr, "client: unknown verb '%s'\n", verb);
        print_usage();
        return 1;
    }

    int fd = client_connect(host, port);
    if (fd < 0) {
        fprintf(stderr, "client: cannot connect to %s:%d\n", host, port);
        return 3;
    }

    if (write_all(fd, req, strlen(req)) < 0) {
        fprintf(stderr, "client: failed to send request\n");
        close(fd);
        return 3;
    }

    char resp[MAX_LINE_LEN];
    int r = read_line(fd, resp, sizeof(resp));
    if (r <= 0) {
        fprintf(stderr, "client: server closed connection\n");
        close(fd);
        return 1;
    }

    if (mode == 1) {
        /* submit */
        printf("%s\n", resp);
        close(fd);
        return 0;
    } else if (mode == 2) {
        /* status */
        printf("%s\n", resp);
        close(fd);
        return ends_with(resp, " UNKNOWN") ? 2 : 0;
    } else if (mode == 3) {
        /* cancel */
        printf("%s\n", resp);
        close(fd);
        if (ends_with(resp, " UNKNOWN")) return 2;
        if (ends_with(resp, " ALREADY FINISHED")) return 1;
        return 0;
    } else {
        /* fetch */
        if (strcmp(resp, "UNKNOWN") == 0) {
            printf("%s UNKNOWN\n", job_id);
            close(fd);
            return 2;
        }
        if (strcmp(resp, "NOT_FINISHED") == 0) {
            fprintf(stderr, "%s NOT FINISHED\n", job_id);
            close(fd);
            return 1;
        }
        if (strncmp(resp, "OK ", 3) == 0) {
            unsigned long len = strtoul(resp + 3, NULL, 10);
            char chunk[4096];
            unsigned long remaining = len;
            while (remaining > 0) {
                size_t to_read = remaining < sizeof(chunk) ? (size_t)remaining : sizeof(chunk);
                if (read_exact(fd, chunk, to_read) < 0) {
                    close(fd);
                    return 1;
                }
                if (write_all(STDOUT_FILENO, chunk, to_read) < 0) {
                    close(fd);
                    return 1;
                }
                remaining -= to_read;
            }
            close(fd);
            return 0;
        }
        fprintf(stderr, "client: unexpected response: %s\n", resp);
        close(fd);
        return 1;
    }
}

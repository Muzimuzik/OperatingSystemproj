CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -g -pthread -MMD -MP
LDFLAGS = -pthread


SERVER_SRCS = src/server.c src/journal_store.c
WORKER_SRCS = src/worker.c
CLIENT_SRCS = src/client.c

SERVER_OBJS = $(SERVER_SRCS:.c=.o)
WORKER_OBJS = $(WORKER_SRCS:.c=.o)
CLIENT_OBJS = $(CLIENT_SRCS:.c=.o)
DEPS        = $(SERVER_OBJS:.o=.d) $(WORKER_OBJS:.o=.d) $(CLIENT_OBJS:.o=.d)

all: server worker client

server: $(SERVER_OBJS)
	$(CC) $(LDFLAGS) -o $@ $^

worker: $(WORKER_OBJS)
	$(CC) $(LDFLAGS) -o $@ $^

client: $(CLIENT_OBJS)
	$(CC) $(LDFLAGS) -o $@ $^

src/%.o: src/%.c
	$(CC) $(CFLAGS) -c -o $@ $<

check: all
	bash tests/self_check.sh

clean:
	rm -f server worker client src/*.o src/*.d
	rm -rf out jobs.log

-include $(DEPS)

.PHONY: all check clean
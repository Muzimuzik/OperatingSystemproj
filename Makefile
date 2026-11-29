CC     = gcc
CFLAGS = -Wall -Wextra -g
LDLIBS = -pthread

HEADERS = src/net.h src/protocol.h

all: server worker client

server: src/server.c src/jobs.c src/jobs.h $(HEADERS)
	$(CC) $(CFLAGS) -o $@ src/server.c src/jobs.c $(LDLIBS)

worker: src/worker.c $(HEADERS)
	$(CC) $(CFLAGS) -o $@ src/worker.c $(LDLIBS)

client: src/client.c $(HEADERS)
	$(CC) $(CFLAGS) -o $@ src/client.c $(LDLIBS)

tests/test_jobs: tests/test_jobs.c src/jobs.c src/jobs.h
	$(CC) $(CFLAGS) -Isrc -o $@ tests/test_jobs.c src/jobs.c $(LDLIBS)

# unit tests for the job table, then end-to-end server/worker tests
test: all tests/test_jobs
	./tests/test_jobs
	bash tests/run_tests.sh

check:
	./tests/selfcheck.sh

clean:
	rm -f server worker client tests/test_jobs

.PHONY: all test check clean

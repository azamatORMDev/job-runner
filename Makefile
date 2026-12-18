CC = gcc
CFLAGS = -Wall -Wextra -Wpedantic -O2 -pthread

.PHONY: all clean test test-client test-protocol test-worker
all: server worker client

server: src/server.c src/protocol.c src/protocol.h src/journal.h
	$(CC) $(CFLAGS) -o $@ src/server.c src/protocol.c

worker: src/worker.c src/protocol.c src/protocol.h
	$(CC) $(CFLAGS) -o $@ src/worker.c src/protocol.c

client: src/client.c src/protocol.c src/protocol.h
	$(CC) $(CFLAGS) -o $@ src/client.c src/protocol.c

tests/test_protocol: tests/test_protocol.c src/protocol.c src/protocol.h
	$(CC) $(CFLAGS) -Wl,--wrap=send -Wl,--wrap=recv -o $@ tests/test_protocol.c src/protocol.c

test: test-protocol test-client test-worker

test-protocol: tests/test_protocol
	./tests/test_protocol

test-client: client
	python3 tests/test_client.py

test-worker: worker
	python3 tests/test_worker.py

clean:
	rm -f server worker client tests/test_protocol *.o src/*.o tests/*.o

CC=gcc
CFLAGS=-O2 -Wall -Wextra -pthread
LDFLAGS=-pthread

all: servidor cliente

servidor: server.c common.h
	$(CC) $(CFLAGS) -o servidor server.c $(LDFLAGS)

cliente: client.c common.h
	$(CC) $(CFLAGS) -o cliente client.c $(LDFLAGS)

clean:
	rm -f servidor cliente *.o

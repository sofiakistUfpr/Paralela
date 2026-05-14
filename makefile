CC=gcc
CFLAGS=-O3 -Wall
LIBS=-lpthread

all: parallel-histo

parallel-histo: parallel-histo.c chrono.c
	$(CC) $(CFLAGS) -o parallel-histo parallel-histo.c $(LIBS)

clean:
	rm -f parallel-histo
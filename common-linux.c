#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/ip.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <time.h>

#include "config.h"
#include "common.h"
#include "memcached.h"

#define BUFSIZE 2048

struct payload {
	uint64_t work_iterations;
	uint64_t index;
	uint64_t randomness;
};

static inline uint64_t rdtsc(void)
{
        uint32_t a, d;
        asm volatile("rdtsc" : "=a" (a), "=d" (d));
        return ((uint64_t)a) | (((uint64_t)d) << 32);
}

enum spin_conn_state {
	STATE_RECEIVE = 1,
	STATE_SPIN,
	STATE_SEND,
};

struct conn {
#if CONFIG_REGISTER_FD_TO_ALL_EPOLLS
	volatile int lock;
#endif
	int fd;
	enum spin_conn_state state;
	struct payload payload;
	int buf_head;
	int buf_tail;
	unsigned char buf[BUFSIZE];
};

#define BACKLOG 8192
#define MAX_THREADS 64
#ifndef EPOLLEXCLUSIVE
#define EPOLLEXCLUSIVE (1 << 28)
#endif

static int epollfd[MAX_THREADS];
__thread int thread_no;
int nr_cpu;
int listen_port;

static int avail_bytes(struct conn *conn)
{
	return conn->buf_tail - conn->buf_head;
}

static int recv_exactly(struct conn *conn, void *buf, size_t size)
{
	ssize_t ret;
	if (avail_bytes(conn) < size) {
		if (conn->buf_head) {
			memmove(conn->buf, &conn->buf[conn->buf_head], avail_bytes(conn));
			conn->buf_tail -= conn->buf_head;
			conn->buf_head = 0;
		}
		while (conn->buf_tail < size) {
			assert(BUFSIZE - conn->buf_tail > 0);
			ret = recv(conn->fd, &conn->buf[conn->buf_tail], BUFSIZE - conn->buf_tail, 0);
			if (ret <= 0)
				return ret;
			conn->buf_tail += ret;
		}
	}
	memcpy(buf, &conn->buf[conn->buf_head], size);
	conn->buf_head += size;

	return 1;
}

static int send_exactly(struct conn *conn, void *buf, size_t size)
{
	ssize_t ret;
	char *cbuf = (char *) buf;
	size_t partial = 0;

	while (partial < size) {
		ret = send(conn->fd, &cbuf[partial], size - partial, MSG_NOSIGNAL);
		if (ret <= 0)
			return ret;
		partial += ret;
	}

	return 1;
}

/*static int drain_exactly(struct conn *conn, size_t size)
{
	ssize_t ret;
	char buf[2048];
	size_t left;

	if (avail_bytes(conn) < size) {
		left = size;
		left -= avail_bytes(conn);
		conn->buf_head = 0;
		conn->buf_tail = 0;
		assert(left < sizeof(buf));
		while (left) {
			assert(left > 0);
			ret = recv(conn->fd, buf, left, 0);
			if (ret <= 0)
				return ret;
			left -= ret;
		}
	} else {
		conn->buf_head += size;
	}

	return 1;
	}*/

static int handle_ret(struct conn *conn, ssize_t ret, int line)
{
	if (ret == 0) {
		close(conn->fd);
		/* TODO: should also free conn */
		return 1;
	} else if (ret == -1) {
		switch (errno) {
		case EAGAIN:
		case EBADF:
			return 1;
		case EPIPE:
		case ECONNRESET:
			close(conn->fd);
			/* TODO: should also free conn */
			return 1;
		default:
			fprintf(stderr, "Unexpected errno %d at line %d\n", errno, line);
		}
	}

	assert(ret == 1);

	return 0;
}

uint64_t ntohll(uint64_t value)
{
	/* really lazy, assumes a specific endianness */

	const uint32_t high_part = ntohl((uint32_t) (value >> 32));
	const uint32_t low_part = ntohl((uint32_t) (value & 0xFFFFFFFFLL));

	return (((uint64_t) low_part) << 32) | high_part;
}

extern void silotpcc_exec_gc(void);

/*
 * lc-app abort counters: each serving thread reports its own counters
 * (silotpcc_stats_report() in silotpcc-linux.c) after a request once at least
 * stats_tsc_interval (one second of TSC ticks, calibrated at startup) has
 * passed since its last report. The check reuses the rdtsc() the request
 * path already does; an idle thread reports nothing.
 */
extern void silotpcc_stats_report(void);
static uint64_t stats_tsc_interval = ~0ULL;
static __thread uint64_t stats_next_tsc = ~0ULL;
static uint64_t stats_cal_tsc, stats_cal_ns;

static uint64_t stats_now_ns(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (uint64_t)ts.tv_sec * 1000000000ULL + ts.tv_nsec;
}

static void drive_machine(struct conn *conn)
{
	ssize_t ret;
	uint64_t tsc = 0;

	switch (conn->state) {
	case STATE_RECEIVE:
next_request:
		ret = recv_exactly(conn, &conn->payload, sizeof(conn->payload));
		if (handle_ret(conn, ret, __LINE__))
			return;
		conn->state = STATE_SPIN;
		/* fallthrough */
	case STATE_SPIN:
		process_request();
		tsc = rdtsc();
		conn->payload.randomness = htobe64(tsc);
		conn->state = STATE_SEND;
		/* fallthrough */
	case STATE_SEND:
		ret = send_exactly(conn, &conn->payload, sizeof(conn->payload));
		if (handle_ret(conn, ret, __LINE__))
			return;
		conn->state = STATE_RECEIVE;
		/* tsc is 0 when the send was resumed after EAGAIN: report next time */
		if (__builtin_expect(tsc >= stats_next_tsc, 0)) {
			silotpcc_stats_report();
			stats_next_tsc = tsc + stats_tsc_interval;
		}
		if (avail_bytes(conn) >= sizeof(conn->payload))
			goto next_request;
		break;
	default:
		assert(0);
	}
}

static void epoll_ctl_add(int fd, void *arg)
{
	struct epoll_event ev;

	ev.events = EPOLLIN | EPOLLERR;
#if CONFIG_USE_EPOLLEXCLUSIVE
	ev.events |= EPOLLEXCLUSIVE;
#endif
	ev.data.fd = fd;
	ev.data.ptr = arg;
#if CONFIG_REGISTER_FD_TO_ALL_EPOLLS
	for (int i = 0; i < nr_cpu; i++) {
		if (epoll_ctl(epollfd[i], EPOLL_CTL_ADD, fd, &ev) == -1) {
			perror("epoll_ctl: EPOLL_CTL_ADD");
			exit(EXIT_FAILURE);
		}
	}
#else
	if (epoll_ctl(epollfd[thread_no], EPOLL_CTL_ADD, fd, &ev) == -1) {
		perror("epoll_ctl: EPOLL_CTL_ADD");
		exit(EXIT_FAILURE);
	}
#endif
}

static void setnonblocking(int fd)
{
	int flags;

	flags = fcntl(fd, F_GETFL, 0);
	assert(flags >= 0);
	flags = fcntl(fd, F_SETFL, flags | O_NONBLOCK);
	assert(flags >= 0);
}

static int try_lock(struct conn *conn)
{
#if CONFIG_REGISTER_FD_TO_ALL_EPOLLS
	asm volatile("" : : : "memory");
	int ret = __sync_bool_compare_and_swap(&conn->lock, 0, 1);
	asm volatile("" : : : "memory");
	return ret;
#else
	return 1;
#endif
}

static void unlock(struct conn *conn)
{
#if CONFIG_REGISTER_FD_TO_ALL_EPOLLS
	asm volatile("" : : : "memory");
	conn->lock = 0;
	asm volatile("" : : : "memory");
#endif
}

static void *tcp_thread_main(void *arg)
{
	struct sockaddr_in sin;
	int sock;
	int one;
	int ret, i, nfds, conn_sock;
	struct epoll_event ev, events[CONFIG_MAX_EVENTS];
	struct conn *conn;

	sock = socket(AF_INET, SOCK_STREAM, 0);
	if (!sock) {
		perror("socket");
		exit(1);
	}

	setnonblocking(sock);

	one = 1;
	if (setsockopt(sock, SOL_SOCKET, SO_REUSEPORT, (void *) &one, sizeof(one))) {
		perror("setsockopt(SO_REUSEPORT)");
		exit(1);
	}

	one = 1;
	if (setsockopt(sock, SOL_SOCKET, SO_REUSEADDR, (void *) &one, sizeof(one))) {
		perror("setsockopt(SO_REUSEADDR)");
		exit(1);
	}

	memset(&sin, 0, sizeof(sin));
	sin.sin_family = AF_INET;
	sin.sin_addr.s_addr = htonl(0);
	sin.sin_port = htons(listen_port);

	if (bind(sock, (struct sockaddr*)&sin, sizeof(sin))) {
		perror("bind");
		exit(1);
	}

	if (listen(sock, BACKLOG)) {
		perror("listen");
		exit(1);
	}

	thread_no = (long) arg;

	init_thread();
	stats_next_tsc = rdtsc() + stats_tsc_interval;

	epollfd[thread_no] = epoll_create1(0);
	ev.events = EPOLLIN;
	ev.data.u32 = 0;
	ret = epoll_ctl(epollfd[thread_no], EPOLL_CTL_ADD, sock, &ev);
	assert(!ret);

	while (1) {
		nfds = epoll_wait(epollfd[thread_no], events, CONFIG_MAX_EVENTS, -1);
		/* lc-app: under Junction epoll_wait can return early (EINTR / no events). */
		if (nfds <= 0)
			continue;
		for (i = 0; i < nfds; i++) {
			if (events[i].data.u32 == 0) {
				conn_sock = accept(sock, NULL, NULL);
				if (conn_sock == -1) {
					perror("accept");
					exit(EXIT_FAILURE);
				}
				setnonblocking(conn_sock);
				if (setsockopt(conn_sock, IPPROTO_TCP, TCP_NODELAY, (void *) &one, sizeof(one))) {
					/* lc-app: Junction rejects TCP_NODELAY (its stack never delays); carry on. */
					perror("setsockopt(TCP_NODELAY)");
				}
				conn = malloc(sizeof *conn);
#if CONFIG_REGISTER_FD_TO_ALL_EPOLLS
				conn->lock = 0;
#endif
				conn->fd = conn_sock;
				conn->state = STATE_RECEIVE;
				conn->buf_head = 0;
				conn->buf_tail = 0;
				epoll_ctl_add(conn_sock, conn);
			} else {
				conn = events[i].data.ptr;
				if (events[i].events & (EPOLLHUP | EPOLLERR)) {
					close(conn->fd);
					/* TODO: should also free conn */
				} else {
					if (try_lock(conn)) {
						drive_machine(conn);
						unlock(conn);
						silotpcc_exec_gc();
					}
				}
			}
		}
	}

	return NULL;
}

void init_linux(int n_cpu, int port)
{
	srand48(mytime());

	/*	cpu_set_t cpuset;
	CPU_ZERO(&cpuset);
	pthread_getaffinity_np(pthread_self(), sizeof(cpu_set_t), &cpuset);
	nr_cpu = CPU_COUNT(&cpuset);*/
	nr_cpu = n_cpu;

	listen_port = port;

	/* first TSC calibration point; the second is in start_linux_server() */
	stats_cal_ns = stats_now_ns();
	stats_cal_tsc = rdtsc();
}

void start_linux_server(void)
{
	int i;
	pthread_t tid;
	uint64_t ns, tsc;

	/* TSC ticks per second, measured across application init (>= 10 ms) */
	while ((ns = stats_now_ns()) - stats_cal_ns < 10000000ULL)
		usleep(1000);
	tsc = rdtsc();
	stats_tsc_interval = (uint64_t)((double)(tsc - stats_cal_tsc) * 1e9 / (double)(ns - stats_cal_ns));

	printf("starting linux server with %d threads, port %d\n", nr_cpu, listen_port);
	fflush(stdout); /* lc-app: the harness waits for this line */
	fflush(stdout);
	for (i = 1; i < nr_cpu; i++) {
		if (pthread_create(&tid, NULL, tcp_thread_main, (void *) (long) i)) {
			fprintf(stderr, "failed to spawn thread %d\n", i);
			exit(-1);
		}
	}

	tcp_thread_main(0);
}

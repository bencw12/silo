#include "common.h"
#include "silotpcc.h"
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

size_t memory;

#ifndef likely
#define likely(x) __builtin_expect(!!(x), 1)
#define unlikely(x) __builtin_expect(!!(x), 0)
#endif

/*
 * lc-app: the artifact's silotpcc_exec_one() is a stub that abort()s; only the
 * Caladan build was kept working. Do here what silotpcc-shenango.c does, with
 * one Silo worker per server thread: the worker's home warehouse is
 * (thread_no % warehouses) + 1, and each request runs one transaction drawn
 * from the configured mix.
 */
static __thread void *worker;

/*
 * lc-app abort counters. Per serving thread, cumulative since start, plain
 * thread-local words (no shared writes on the request path).
 *
 * The index is the one worker_exec_one() picks, i.e. the position in the
 * worker's workload descriptor (tpcc_worker::get_workload()), which with the
 * default mix (all five types enabled) is
 *     0=NewOrder 1=Payment 2=Delivery 3=OrderStatus 4=StockLevel
 * The mapping actually in use is printed once as a "silo-stats-map" line.
 *
 * Each thread prints, at most once a second and only while it is serving
 * requests (common-linux.c calls silotpcc_stats_report()), one line:
 *   silo-stats thread=<n> home_wh=<w> t_us=<monotonic us> \
 *       commit=<c0>,..,<c4> abort=<a0>,..,<a4> reasons=<name>:<count>,...
 * reasons= lists the engine abort reasons (transaction_base::abort_reason
 * names without the ABORT_REASON_ prefix) with a non-zero count, summed over
 * the transaction types, or "-" when the thread has seen no abort.
 */
#define STATS_NTXN 5
#define STATS_MAX_REASONS 16

/* silotpcc.cc */
extern int silotpcc_last_abort_reason(void);
extern int silotpcc_num_abort_reasons(void);
extern const char *silotpcc_abort_reason_name(int reason);
extern int silotpcc_txn_names(void *w, char *buf, size_t len);
extern unsigned int silotpcc_home_warehouse(unsigned int thread_hint);

static __thread struct {
	uint64_t commit[STATS_NTXN];
	uint64_t abort[STATS_NTXN];
	uint64_t reason[STATS_MAX_REASONS];
} stats;

static void stats_print_map_once(void)
{
	static int printed;
	char names[256], buf[320];
	int n;

	if (!__sync_bool_compare_and_swap(&printed, 0, 1))
		return;
	silotpcc_txn_names(worker, names, sizeof(names));
	n = snprintf(buf, sizeof(buf), "silo-stats-map %s\n", names);
	if (n > (int)sizeof(buf) - 1)
		n = sizeof(buf) - 1;
	if (write(2, buf, n) < 0) {
	}
}

void silotpcc_stats_report(void)
{
	char buf[1024];
	struct timespec ts;
	size_t n = 0, max = sizeof(buf) - 1; /* room for the newline */
	int i, nreasons, first = 1;

	clock_gettime(CLOCK_MONOTONIC, &ts);
#define APPEND(...) do { \
		if (n < max) \
			n += snprintf(buf + n, max - n, __VA_ARGS__); \
	} while (0)
	APPEND("silo-stats thread=%d home_wh=%u t_us=%" PRIu64, thread_no,
	       silotpcc_home_warehouse(thread_no),
	       (uint64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000);
	for (i = 0; i < STATS_NTXN; i++)
		APPEND("%s%" PRIu64, i ? "," : " commit=", stats.commit[i]);
	for (i = 0; i < STATS_NTXN; i++)
		APPEND("%s%" PRIu64, i ? "," : " abort=", stats.abort[i]);
	APPEND(" reasons=");
	nreasons = silotpcc_num_abort_reasons();
	for (i = 0; i < STATS_MAX_REASONS; i++) {
		if (!stats.reason[i])
			continue;
		APPEND("%s%s:%" PRIu64, first ? "" : ",",
		       i < nreasons ? silotpcc_abort_reason_name(i) : "UNKNOWN",
		       stats.reason[i]);
		first = 0;
	}
	if (first)
		APPEND("-");
#undef APPEND
	if (n > max)
		n = max;
	buf[n++] = '\n';
	/* one write() per line so that lines of different threads do not interleave */
	if (write(2, buf, n) < 0) {
	}
}

bool process_request(void)
{
	size_t idx;
	bool ok;

	if (unlikely(!worker)) {
		worker = new_worker(thread_no);
		stats_print_map_once();
	}
	ok = worker_exec_one(worker, &idx);
	if (likely(idx < STATS_NTXN)) {
		if (likely(ok)) {
			stats.commit[idx]++;
		} else {
			unsigned int r = silotpcc_last_abort_reason();

			stats.abort[idx]++;
			stats.reason[r < STATS_MAX_REASONS ? r : STATS_MAX_REASONS - 1]++;
		}
	}
	return ok;
}

void init_thread(void)
{
	silotpcc_init_thread(thread_no);
}


static void help(const char *prgname)
{
	printf("Usage: %s n_cpu port memory\n", prgname);
}

int main(int argc, char *argv[])
{
	int n_cpu, port;
	if (argc < 4) {
		help(argv[0]);
		return -1;
	}

	n_cpu = atoi(argv[1]);
	port = atoi(argv[2]);
	memory = atoll(argv[3]);
	init_linux(n_cpu, port);
	silotpcc_init(n_cpu, memory);
	start_linux_server();

	return 0;
}

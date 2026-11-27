#define CONFIG_H "config/config-perf.h"
#define NDB_MASSTREE 1
#define NO_MYSQL 1
#define USE_JEMALLOC 1
#include <masstree/config.h>

#include <map>
#include <vector>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wunused-variable"
#include <benchmarks/bench.h>
#include <benchmarks/ndb_wrapper.h>
#include <benchmarks/ndb_wrapper_impl.h>
#pragma GCC diagnostic pop

#include "silotpcc.h"

using namespace std;

static double override_txn_mix[5];


// These are hacks to access protected members of classes defined in silo
class tpcc_bench_runner : public bench_runner
{
public:
	tpcc_bench_runner(abstract_db *db);
	vector<bench_loader*> make_loaders(void);
	vector<bench_worker*> make_workers(void);
	bench_worker *mkworker(unsigned int);
	map<string, vector<abstract_ordered_index *>> partitions;
};

class my_bench_runner : public tpcc_bench_runner
{
public:
	my_bench_runner(abstract_db *db) : tpcc_bench_runner(db) { }
	vector<bench_loader*> call_make_loaders(void)
	{
		return make_loaders();
	}
	vector<bench_worker*> call_make_workers(void)
	{
		return make_workers();
	}
};

class my_bench_worker : public bench_worker
{
public:
	unsigned int get_worker_id(void)
	{
		return worker_id;
	}

	util::fast_random *get_r(void)
	{
		return &r;
	}

	void call_on_run_setup(void)
	{
		on_run_setup();
	}
};

static abstract_db *db;
static my_bench_runner *runner;
// static vector<my_bench_worker *> workers;

extern "C" {

void silotpcc_exec_gc(void)
{
	transaction_proto2_static::PurgeThreadOutstandingGCTasks();
}


void *new_worker(unsigned int thread_hint) {
	static std::mutex mtx;
	mtx.lock();
	void *out = (void *)runner->mkworker(thread_hint);
	mtx.unlock();
	return out;
}

bool worker_exec_one(void *w, uint64_t *widx)
{
	my_bench_worker *worker = (my_bench_worker *)w;
	auto workload = worker->get_workload();
	double d = worker->get_r()->next_uniform();
	size_t i, last = -1;

	for (i = 0; i < workload.size(); i++) {
		if (d < override_txn_mix[i])
			break;

		if (override_txn_mix[i] > 0.0)
			last = i;

		if (i + 1 == workload.size()) {
			i = last;
			break;
		}

		d -= override_txn_mix[i];
	}

	*widx = i;
	bool ret =  workload[i].fn(worker).first;

	return ret;



}

/*
 * lc-app abort counters: helpers for the per-thread statistics kept in
 * silotpcc-linux.c. None of these is called on the commit path.
 */

/* Abort reason (transaction_base::abort_reason) of the txn that just aborted
 * on this thread; reads and clears it. */
int silotpcc_last_abort_reason(void)
{
	int &r = ndb_last_abort_reason();
	int ret = r;
	r = transaction_base::ABORT_REASON_NONE;
	return ret;
}

int silotpcc_num_abort_reasons(void)
{
	return transaction_base::ABORT_REASON_READ_ABSENCE_INTEREFERENCE + 1;
}

/* Engine name of an abort reason without the ABORT_REASON_ prefix. */
const char *silotpcc_abort_reason_name(int reason)
{
	if (reason < 0 || reason >= silotpcc_num_abort_reasons())
		return "UNKNOWN";
	const char *s = transaction_base::AbortReasonStr((transaction_base::abort_reason)reason);
	const char *prefix = "ABORT_REASON_";
	if (!strncmp(s, prefix, strlen(prefix)))
		s += strlen(prefix);
	return s;
}

/* Writes "0=<name>,1=<name>,..." for the worker's workload descriptor: the
 * index is the one worker_exec_one() reports through *widx. */
int silotpcc_txn_names(void *w, char *buf, size_t len)
{
	my_bench_worker *worker = (my_bench_worker *)w;
	auto workload = worker->get_workload();
	size_t n = 0;

	if (!len)
		return 0;
	buf[0] = 0;
	for (size_t i = 0; i < workload.size() && n < len; i++)
		n += snprintf(buf + n, len - n, "%s%zu=%s", i ? "," : "", i, workload[i].name.c_str());
	return workload.size();
}

/* Home warehouse of the worker made by new_worker(thread_hint); same formula
 * as tpcc_bench_runner::mkworker() in benchmarks/tpcc.cc. */
unsigned int silotpcc_home_warehouse(unsigned int thread_hint)
{
	return (thread_hint % (unsigned int)scale_factor) + 1;
}

bool silotpcc_exec_one(int thread_id)
{
	abort();
	// auto worker = workers[thread_id];
	// auto workload = worker->get_workload();

	// double d = worker->get_r()->next_uniform();
	// for (size_t i = 0; i < workload.size(); i++) {
	// 	if ((i + 1) == workload.size() || d < workload[i].frequency) {
	// 		return workload[i].fn(worker).first;
	// 		break;
	// 	}
	// 	d -= workload[i].frequency;
	// }
	return false;
}

static void silotpcc_load()
{
	const vector<bench_loader *> loaders = runner->call_make_loaders();
	spin_barrier b(loaders.size());
	std::vector<std::thread> ths;
	for (vector<bench_loader *>::const_iterator it = loaders.begin(); it != loaders.end(); ++it) {
		ths.emplace_back([=, &b] {
			(*it)->set_barrier(b);
			(*it)->start();
			(*it)->join();
		});
	}

	for (auto &w: ths)
		w.join();

	db->do_txn_epoch_sync();
	auto persisted_info = db->get_ntxn_persisted();
	assert(get<0>(persisted_info) == get<1>(persisted_info));
	db->reset_ntxn_persisted();
	persisted_info = db->get_ntxn_persisted();
	ALWAYS_ASSERT(get<0>(persisted_info) == 0 && get<1>(persisted_info) == 0 && get<2>(persisted_info) == 0.0);
}

extern const unsigned g_txn_workload_mix[5];
char *txn_desc;

std::vector<std::string> split(const std::string &text, char sep) {
  std::vector<std::string> tokens;
  std::string::size_type start = 0, end = 0;
  while ((end = text.find(sep, start)) != std::string::npos) {
    tokens.push_back(text.substr(start, end - start));
    start = end + 1;
  }
  tokens.push_back(text.substr(start));
  return tokens;
}

int silotpcc_init(int number_threads, long numa_memory_)
{
	enable_parallel_loading = 1;
	nthreads = number_threads;
	scale_factor = number_threads;
	pin_cpus = 1;
	verbose = 1;
	long numa_memory = numa_memory_;
	size_t maxpercpu = util::iceil(numa_memory / nthreads, ::allocator::GetHugepageSize());
	::allocator::Initialize(nthreads, maxpercpu);

	vector<string> logfiles;
	vector<vector<unsigned>> assignments;
	int nofsync = 0;
	int do_compress = 0;
	int fake_writes = 0;

	db = new ndb_wrapper<transaction_proto2>(logfiles, assignments, !nofsync, do_compress, fake_writes);
	ALWAYS_ASSERT(!transaction_proto2_static::get_hack_status());

	runner = new my_bench_runner(db);

	silotpcc_load();

	// This is a hack to access protected members of classes defined in silo
	// for (auto w: runner->call_make_workers())
	// 	workers.push_back((my_bench_worker *) w);

	unsigned mix[5];

	memcpy(mix, g_txn_workload_mix, sizeof(mix));
	if (txn_desc) {
		auto tokens = split(std::string(txn_desc), ',');
		if (tokens.size() != 5)
			return -1;
		for (int i = 0; i < 5; i++) {
			mix[i] = std::stoul(tokens[i], nullptr, 0);
		}
	}

	for (int i = 0; i < 5; i++)  {
		override_txn_mix[i] = ((double)mix[i])/100.0;
		fprintf(stderr, "%d: %.3f %u %u\n", i, override_txn_mix[i], mix[i], g_txn_workload_mix[i]);
	}

	return 0;
}

// Hack to access private field coreid::tl_core_id
// extern __thread int _ZN6coreid10tl_core_idE;

void silotpcc_init_thread(int thread_id)
{
	// auto worker = workers[thread_id];

	// Hack because the first thread of the program becomes a worker
	// _ZN6coreid10tl_core_idE = -1;

	// Copy-paste from benchmarks/bench.cc:112
	// coreid::set_core_id(worker->get_worker_id());
	// {
	// 	scoped_rcu_region r;
	// }
	// worker->call_on_run_setup();
}

}

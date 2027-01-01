/*-------------------------------------------------------------------------
 *
 * pg_xtc_carrier.c
 *	  Run postmaster children as fibers on libxtc.
 *
 * Every postmaster child except the syslogger and the process-fallback
 * backends is an xtc_proc: a fiber, scheduled cooperatively on one of a fixed
 * number of loops, each of which is one OS thread.  A fiber stays on the loop
 * it was started on.  Each fiber runs backend_thread_entry() from
 * launch_backend.c.
 *
 * A fiber gives up its loop only where it waits: xtc_pg_wait_fd() for latches
 * and sockets, xtc_pg_notify_wait() for LWLocks, the xtc_aio calls in fd.c and
 * method_xtc.c for I/O, and xtc_pg_yield_if_due() in a long computation.
 * Another backend may run on the thread meanwhile, so each of these saves the
 * current-work pointers (see PgCurrentWorkSnapshot) and restores them after.
 *
 * Each loop has an xtc_orc supervisor, whose children are the fibers on that
 * loop, and a spawner fiber that adds them.  A crash in any fiber stops the
 * whole server.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *	  src/backend/postmaster/pg_xtc_carrier.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"


#include <fcntl.h>
#include <limits.h>
#include <poll.h>
#include <pthread.h>
#include <sched.h>
#include <stdatomic.h>
#include <sys/resource.h>
#include <sys/time.h>
#include <unistd.h>

#include "libpq/pqsignal.h"
#include "miscadmin.h"
#include "postmaster/pg_xtc_carrier.h"
#include "postmaster/postmaster.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/waiteventset.h"
#include "utils/backend_runtime.h"
#include "utils/timeout.h"

#include "xtc.h"
#include "xtc_app.h"
#include "xtc_async.h"
#include "xtc_exec.h"
#include "xtc_io.h"
#include "xtc_loop.h"
#include "xtc_orc.h"
#include "xtc_proc.h"
#include "xtc_runtime.h"
#include "xtc_sync.h"
#include "xtc_version.h"

/* How long a fiber may compute before it yields its loop, in nanoseconds */
#define XTC_PG_YIELD_BUDGET_NS	(10 * 1000 * 1000)

/* See xtc_pg_register_tick_callback(). */
#define XTC_MAX_TICK_CALLBACKS 8
static void (*xtc_tick_callbacks[XTC_MAX_TICK_CALLBACKS]) (void);
static atomic_int xtc_n_tick_callbacks;

/* See miscadmin.h. */
pg_atomic_uint32 xtc_pg_tick;
PG_THREAD_LOCAL uint32 xtc_pg_tick_seen;

/* Meson and configure check this too; it is the ABI level, not a release. */
#if !defined(XTC_VERSION_MAJOR) || XTC_VERSION_MAJOR < 3
#error "PostgreSQL requires libxtc 3.0 or later"
#endif

/*
 * Write a diagnostic where elog() cannot be used: on a fiber of the carrier
 * itself, or a backend fiber without an error stack.  The result is consumed
 * because glibc warns about an ignored write().
 */
static inline void
xtc_diag_write(int fd, const void *buf, size_t n)
{
	ssize_t		w = write(fd, buf, n);

	(void) w;
}

static xtc_app_t *g_xtc_app;
static xtc_loop_t *g_xtc_loop;	/* loop 0 (single-loop mode, or the sup loop) */
static xtc_exec_t *g_xtc_exec;	/* the N-loop executor when n_loops > 1, else NULL */
static int	g_xtc_n_loops = 1;
static _Atomic unsigned g_xtc_next_loop;	/* round-robin cursor */
static pthread_t g_xtc_thread;
static volatile bool g_xtc_ready;
static pthread_mutex_t g_xtc_start_lock = PTHREAD_MUTEX_INITIALIZER;

/*
 * Supervision.  Each loop runs two procs of ours:
 *
 *   - an xtc_orc supervisor (g_xtc_orc_sup[i]) whose children are the
 *     backend fibers placed on that loop.  Every child is TEMPORARY: the
 *     postmaster, not the supervisor, decides whether a child type is
 *     restarted.  The supervisor's on_child_down hook classifies each exit,
 *     and a contained fault (XTC_DOWN_KIND_SIGNAL) fail-stops the server.
 *   - a spawner fiber (g_xtc_spawner_pid[i]).  xtc_sup_add_child must be
 *     called from a proc, and the postmaster thread is not one, so the
 *     postmaster sends the spawner a request and the spawner adds the child.
 *     The spawner also pins its loop thread to a CPU at startup.
 *
 * Nothing restarts a backend fiber here and nothing reaps a PMChild slot:
 * exactly-once reaping and the restart policy stay with the postmaster.
 */
#define XTC_PG_MAX_LOOPS 1024
static xtc_supervisor_t *g_xtc_orc_sup[XTC_PG_MAX_LOOPS];
static xtc_pid_t g_xtc_spawner_pid[XTC_PG_MAX_LOOPS];

/* For each loop, held by the fiber that makes it poll; see xtc_carrier_poll(). */
static xtc_amutex_t *g_xtc_poll_mutex[XTC_PG_MAX_LOOPS];

/*
 * Set (and the postmaster latch kicked) when a supervisor observes a genuine
 * crash: a backend fiber that died of a contained fault.  The postmaster polls
 * it in ServerLoop.
 */
static _Atomic uint32_t g_xtc_genuine_crash;

/*
 * The postmaster's process latch, captured at carrier start on the postmaster
 * thread.  on_child_down sets it after flagging a crash, so the postmaster
 * escalates at once instead of waiting out DetermineSleepTime().
 */
static Latch *_Atomic g_xtc_postmaster_latch;

/*
 * A spawn request from the postmaster thread to a loop's spawner fiber.  The
 * leading magic tells it apart from anything else in the spawner's mailbox.
 */
#define XTC_SPAWN_MAGIC 0x58545343u		/* 'XTSC' */
typedef struct xtc_spawn_msg
{
	uint32_t	magic;
	xtc_carrier_entry_fn entry;
	void	   *entry_arg;
} xtc_spawn_msg;

/*
 * The backend fiber entry function.  It is the same for every fiber (the
 * tree's backend_thread_entry), so it is stored once and each fiber is spawned
 * with only its BackendThreadStart * as the argument.  This keeps the spawner
 * allocation-free: it runs on a bare fiber before any memory context exists.
 */
static xtc_carrier_entry_fn g_xtc_backend_entry;

/*
 * pg_usleep_hook: on a backend fiber, park the fiber for the delay instead of
 * sleeping the carrier thread.  A thread sleep would stall every other fiber
 * on the loop, including the one the sleeper is often waiting for: the
 * checkpointer polls with 10 ms sleeps for WAL senders to reach STOPPING,
 * and a WAL sender on the same loop cannot get there while the loop sleeps.
 * The wait seam saves and restores this fiber's current work around the park.
 */
static bool
xtc_pg_usleep(long microsec)
{
	if (!xtc_pg_in_backend_fiber())
		return false;
	(void) xtc_pg_wait_fd(-1, 0, (microsec + 999) / 1000);
	return true;
}

/*
 * Number of carrier loops, one OS thread each, fixed for the life of the
 * server.  carrier_loops = 0 (the default) means one loop per CPU the process
 * may run on, which is also the most it can use once every loop is pinned to
 * its own CPU.
 */
int
xtc_pg_carrier_loop_count(void)
{
	int			ncpus = 0;

#ifdef __linux__
	cpu_set_t	allowed;

	if (sched_getaffinity(0, sizeof(allowed), &allowed) == 0)
		ncpus = CPU_COUNT(&allowed);
#endif
	if (carrier_loops > 0)
		return carrier_loops;
	if (ncpus < 1)
		ncpus = (int) sysconf(_SC_NPROCESSORS_ONLN);
	if (ncpus < 1)
		ncpus = 1;
	return Min(ncpus, XTC_PG_MAX_LOOPS);
}

/*
 * Pin the calling loop thread to the loop_idx-th CPU of the process's allowed
 * set (wrapping when there are more loops than CPUs).  The allowed set is the
 * one the postmaster started with, captured before any loop pinned itself, so
 * every loop sees the same set.  libxtc exports no affinity call, so this uses
 * pthread_setaffinity_np directly.  Failure only costs locality, so it is
 * reported and otherwise ignored.
 */
#ifdef __linux__
static cpu_set_t g_xtc_allowed_cpus;
static int	g_xtc_n_allowed_cpus;
#endif

static void
xtc_carrier_pin_loop_thread(int loop_idx)
{
#ifdef __linux__
	cpu_set_t	one;
	int			nth;
	int			cpu = -1;
	char		buf[96];
	int			n;

	if (!carrier_cpu_pinning || g_xtc_n_allowed_cpus < 1)
		return;
	nth = loop_idx % g_xtc_n_allowed_cpus;
	for (int c = 0; c < CPU_SETSIZE; c++)
	{
		if (CPU_ISSET(c, &g_xtc_allowed_cpus) && nth-- == 0)
		{
			cpu = c;
			break;
		}
	}
	if (cpu < 0)
		return;
	CPU_ZERO(&one);
	CPU_SET(cpu, &one);
	if (pthread_setaffinity_np(pthread_self(), sizeof(one), &one) == 0)
		n = snprintf(buf, sizeof(buf), "xtc: loop %d pinned to CPU %d\n",
					 loop_idx, cpu);
	else
		n = snprintf(buf, sizeof(buf), "xtc: could not pin loop %d to CPU %d\n",
					 loop_idx, cpu);
	if (n > 0)
		xtc_diag_write(STDERR_FILENO, buf, Min((size_t) n, sizeof(buf) - 1));
#else
	(void) loop_idx;
#endif
}

/*
 * Is the caller running on a backend's fiber?  Only those set the proc's
 * userdata, to their PgCarrier; the supervisor and spawner fibers do not.
 */
bool
xtc_pg_in_backend_fiber(void)
{
	return xtc_proc_userdata() != NULL;
}

#ifdef USE_ASSERT_CHECKING
/*
 * Check that the current-work pointers are this fiber's own.  Every place that
 * parks a fiber restores them afterwards; one that failed to would leave this
 * backend using the state of whichever backend ran on the thread last.
 */
void
xtc_pg_verify_current_work_is_self(void)
{
	PgCarrier  *self_carrier;

	self_carrier = (PgCarrier *) xtc_proc_userdata();
	if (self_carrier == NULL)
		return;					/* not a backend fiber */

	Assert(CurrentPgCarrier == self_carrier);
}

/* The same check for a snapshot that is about to be kept across a park. */
void
xtc_pg_verify_snapshot_is_self(const PgCurrentWorkSnapshot *snap)
{
	PgCarrier  *self_carrier;

	if (snap == NULL)
		return;

	self_carrier = (PgCarrier *) xtc_proc_userdata();
	if (self_carrier == NULL)
		return;					/* not a backend fiber */

	Assert(snap->carrier == self_carrier);
}
#endif							/* USE_ASSERT_CHECKING */

/* Scheduler thread: run the xtc app loop forever. */
static void *
xtc_carrier_sched_thread(void *arg)
{
	xtc_app_t  *app = arg;

	g_xtc_ready = true;
	xtc_app_run(app);			/* blocks until the app is stopped */
	return NULL;
}

/* The backend fiber body, added to a loop's supervisor by its spawner. */
static void xtc_carrier_proc(void *arg);

/*
 * on_child_down hook of the per-loop xtc_orc supervisors.
 *
 * Runs on the supervisor's fiber once per DOWN of a backend fiber it owns,
 * before its (TEMPORARY, so empty) restart decision.  A contained fault
 * (XTC_DOWN_KIND_SIGNAL) is a genuine crash that may have damaged the shared
 * address space, so flag it and wake the postmaster, which fail-stops the
 * server.  A clean or non-zero application exit is a normal end the postmaster
 * reaps, and KILLED or NOCONNECTION is a deliberate teardown; none escalate.
 * The supervisor only passes on a DOWN the library sent (XTC_MSG_SYS), so a
 * forged message cannot reach this hook.
 *
 * NB: the hook must not park.  An atomic store, SetLatch, and a raw write are
 * all it does; elog is unsafe on this bare fiber.  libxtc's xtc_dump takes
 * per-loop inspection locks, so it cannot run here either.
 */
static void
xtc_carrier_child_down(xtc_supervisor_t *sup, const xtc_child_spec_t *spec,
					   const xtc_down_info_t *info, void *user)
{
	Latch	   *pml;
	char		buf[160];
	int			n;

	(void) sup;
	(void) spec;
	(void) user;

	if (info == NULL || info->kind != XTC_DOWN_KIND_SIGNAL)
		return;

	n = snprintf(buf, sizeof(buf),
				 "xtc: supervisor observed GENUINE-CRASH backend fiber DOWN "
				 "pid=(loop=%u,local=%u,gen=" UINT64_FORMAT ") signal=%d\n",
				 info->pid.loop_id, info->pid.local_id,
				 (uint64) info->pid.gen, info->signal);
	if (n > 0)
		xtc_diag_write(STDERR_FILENO, buf, Min((size_t) n, sizeof(buf) - 1));

	atomic_store(&g_xtc_genuine_crash, 1);
	pml = atomic_load(&g_xtc_postmaster_latch);
	if (pml != NULL)
		SetLatch(pml);
}

/*
 * Per-loop spawner fiber.  It pins its loop thread to a CPU, installs
 * libxtc's fault guard on that thread, and then serves spawn requests from
 * the postmaster by adding each backend fiber to this loop's supervisor.
 *
 * An add that fails leaves the fiber unstarted.  Its PMChild never registers,
 * so the postmaster's launch-registration wait times out and the connection
 * fails as for any failed spawn; the failure is logged here.
 */
static void
xtc_carrier_spawner_proc(void *arg)
{
	int			my_loop_idx = (int) (intptr_t) arg;

	xtc_carrier_pin_loop_thread(my_loop_idx);

	/*
	 * Bound how long one fiber may run before a CHECK_FOR_INTERRUPTS() yields
	 * the loop (see xtc_pg_yield_if_due()).  10 ms is long enough that a
	 * normal query never yields mid-statement, and short enough that a runaway
	 * compute loop cannot hold the loop against a cancel.
	 */
	xtc_loop_set_yield_budget(xtc_proc_loop(), XTC_PG_YIELD_BUDGET_NS);

	/*
	 * The fault guard handles SIGSEGV, SIGBUS, SIGFPE, and SIGILL on an
	 * alternate stack, so a fault in one backend fiber ends that fiber with a
	 * SIGNAL DOWN instead of taking the thread down unobserved.  It is per OS
	 * thread, and this fiber is the one proc of ours that runs on every loop.
	 */
	(void) xtc_fault_guard_install();

	for (;;)
	{
		void	   *msg = NULL;
		size_t		len = 0;
		xtc_spawn_msg sp;
		xtc_child_spec_t spec = XTC_CHILD_SPEC_INIT;
		xtc_pid_t	bpid = XTC_PID_NONE;
		int			rc;
		char		buf[128];
		int			n;

		if (xtc_recv(&msg, &len, -1) != XTC_OK || msg == NULL)
			continue;
		if (len != sizeof(sp) ||
			((const xtc_spawn_msg *) msg)->magic != XTC_SPAWN_MAGIC)
		{
			xtc_free(msg);
			continue;
		}
		memcpy(&sp, msg, sizeof(sp));
		xtc_free(msg);

		g_xtc_backend_entry = sp.entry;
		spec.name = "pg-backend";
		spec.fn = xtc_carrier_proc;
		spec.arg = sp.entry_arg;
		spec.policy = XTC_RESTART_TEMPORARY;
		spec.stack_size = XTC_PG_FIBER_STACK;

		rc = xtc_sup_add_child(g_xtc_orc_sup[my_loop_idx], &spec, &bpid);
		if (rc == XTC_OK)
			n = snprintf(buf, sizeof(buf),
						 "xtc: spawned backend fiber pid=(loop=%u,local=%u,gen=" UINT64_FORMAT ")\n",
						 bpid.loop_id, bpid.local_id, (uint64) bpid.gen);
		else
			n = snprintf(buf, sizeof(buf),
						 "xtc: could not add backend fiber on loop %d: rc=%d\n",
						 my_loop_idx, rc);
		if (n > 0)
			xtc_diag_write(STDERR_FILENO, buf, Min((size_t) n, sizeof(buf) - 1));
	}
}

/*
 * Start one xtc_orc supervisor and one spawner fiber on every loop.  Called
 * once from xtc_pg_carrier_start, after the loops run.  Without both on every
 * loop the server cannot place or supervise fibers there, so any failure is
 * fatal to the carrier start.
 */
static int
xtc_carrier_start_supervision(void)
{
	for (int i = 0; i < g_xtc_n_loops; i++)
	{
		xtc_loop_t *loop = (g_xtc_exec != NULL)
			? xtc_exec_loop(g_xtc_exec, i) : g_xtc_loop;
		xtc_sup_opts_t opts = XTC_SUP_OPTS_INIT;
		xtc_proc_opts_t po = XTC_PROC_OPTS_INIT;

		if (xtc_amutex_create(&g_xtc_poll_mutex[i]) != XTC_OK)
		{
			elog(LOG, "xtc: could not create the poll mutex of loop %d", i);
			return -1;
		}

		opts.strategy = XTC_SUP_ONE_FOR_ONE;
		opts.on_child_down = xtc_carrier_child_down;
		if (xtc_sup_start(loop, &opts, NULL, 0, &g_xtc_orc_sup[i]) != XTC_OK)
		{
			elog(LOG, "xtc: could not start the supervisor on loop %d", i);
			return -1;
		}

		po.name = "pg-xtc-spawner";
		if (xtc_proc_spawn(loop, xtc_carrier_spawner_proc,
						   (void *) (intptr_t) i, &po,
						   &g_xtc_spawner_pid[i]) != XTC_OK)
		{
			elog(LOG, "xtc: could not start the spawner on loop %d", i);
			return -1;
		}
	}
	return 0;
}

/*
 * Advance xtc_pg_tick, so that CHECK_FOR_INTERRUPTS() considers yielding.
 * This needs a thread of its own, because every loop can be busy.
 */
static void *
xtc_carrier_ticker_thread(void *arg)
{
	const struct timespec interval = {0, XTC_PG_YIELD_BUDGET_NS};

	for (;;)
	{
		(void) nanosleep(&interval, NULL);
		pg_atomic_fetch_add_u32(&xtc_pg_tick, 1);
		for (int i = 0; i < atomic_load(&xtc_n_tick_callbacks); i++)
			xtc_tick_callbacks[i] ();
	}
	return NULL;
}

/*
 * Arrange for a function to be called every 10 ms, for the life of the server.
 *
 * It is called on a thread of its own, without any backend's state, and must
 * neither wait nor report errors.  Registering a function again does nothing.
 * The caller must hold the lock for loading libraries, as _PG_init() does.
 */
void
xtc_pg_register_tick_callback(void (*callback) (void))
{
	int			n = atomic_load(&xtc_n_tick_callbacks);

	for (int i = 0; i < n; i++)
	{
		if (xtc_tick_callbacks[i] == callback)
			return;
	}
	if (n >= XTC_MAX_TICK_CALLBACKS)
		elog(ERROR, "too many tick callbacks");
	xtc_tick_callbacks[n] = callback;
	atomic_store(&xtc_n_tick_callbacks, n + 1);
}

/* Main function of a backend fiber.  arg is its BackendThreadStart. */
static void
xtc_carrier_proc(void *arg)
{
	g_xtc_backend_entry(arg);

	/* Backends leave through xtc_pg_backend_fiber_exit(), but be safe. */
	(void) xtc_proc_set_userdata(NULL);
	xtc_exit_self(0);
}

/*
 * Mark the calling fiber as a backend's, which makes xtc_pg_in_backend_fiber()
 * true.  A backend calls this first of all.  There is no error stack or memory
 * context yet, so this may not elog().
 */
void
xtc_pg_backend_fiber_begin(PgCarrier *carrier)
{
	if (xtc_proc_set_userdata(carrier) != XTC_OK)
	{
		const char	msg[] = "xtc: could not install backend fiber identity\n";

		xtc_diag_write(STDERR_FILENO, msg, sizeof(msg) - 1);
		_exit(2);
	}
}

/*
 * Start the xtc scheduler on a dedicated thread inside the postmaster.
 * Idempotent; called from PostmasterMain before the first child launch.
 * Returns 0 on success, -1 on failure.
 */
int
xtc_pg_carrier_start(void)
{
	int			rc = 0;
	sigset_t	save_mask;
	bool		masked = false;
	pthread_t	ticker;

	/* This runs on the postmaster's thread, so MyLatch is its latch. */
	if (atomic_load(&g_xtc_postmaster_latch) == NULL && MyLatch != NULL)
		atomic_store(&g_xtc_postmaster_latch, MyLatch);

	pthread_mutex_lock(&g_xtc_start_lock);
	if (g_xtc_app != NULL)
	{
		pthread_mutex_unlock(&g_xtc_start_lock);
		return 0;				/* already started */
	}

	{
		xtc_app_opts_t opts = XTC_APP_OPTS_INIT;

		/*
		 * Block signals while threads are created, so that they start with all
		 * of them blocked.  Process-directed signals must go to the
		 * postmaster's own thread, whose handlers depend on its state.
		 *
		 * Once there are threads, use pthread_sigmask(), not sigprocmask(),
		 * which on macOS changes the mask of every thread in the process.
		 */
		pthread_sigmask(SIG_SETMASK, &BlockSig, &save_mask);
		masked = true;

		xtc_runtime_set_stack_size(XTC_PG_FIBER_STACK);

		/*
		 * A crash stops the server.  Dumping core first can take a minute with
		 * this many stacks mapped, during which clients see a hung server, so
		 * don't, unless PG_XTC_ALLOW_CORE is set for debugging.
		 */
		if (getenv("PG_XTC_ALLOW_CORE") == NULL)
		{
			struct rlimit rl;

			if (getrlimit(RLIMIT_CORE, &rl) == 0)
			{
				rl.rlim_cur = 0;
				(void) setrlimit(RLIMIT_CORE, &rl);
			}
		}

		g_xtc_n_loops = xtc_pg_carrier_loop_count();
#ifdef __linux__
		if (sched_getaffinity(0, sizeof(g_xtc_allowed_cpus),
							  &g_xtc_allowed_cpus) == 0)
			g_xtc_n_allowed_cpus = CPU_COUNT(&g_xtc_allowed_cpus);
#endif

		opts.name = "pg-xtc-carrier";
		opts.n_loops = g_xtc_n_loops;
		if (xtc_app_create(&opts, &g_xtc_app) != XTC_OK)
		{
			elog(LOG, "xtc: xtc_app_create failed");
			rc = -1;
			goto out;
		}
		g_xtc_loop = xtc_app_loop(g_xtc_app);
		/* NULL in single-loop mode; the N-loop executor otherwise. */
		g_xtc_exec = xtc_app_exec(g_xtc_app);
		if (g_xtc_exec != NULL)
			g_xtc_n_loops = xtc_exec_n_loops(g_xtc_exec);
		else
			g_xtc_n_loops = 1;

		if (xtc_app_start(g_xtc_app, NULL, 0) != XTC_OK)
		{
			elog(LOG, "xtc: xtc_app_start failed");
			rc = -1;
			goto out;
		}

		if (pthread_create(&g_xtc_thread, NULL, xtc_carrier_sched_thread,
						   g_xtc_app) != 0)
		{
			elog(LOG, "xtc: pthread_create for carrier scheduler failed");
			rc = -1;
			goto out;
		}
		while (!g_xtc_ready)
			pg_usleep(1000);

		if (xtc_carrier_start_supervision() != 0)
		{
			rc = -1;
			goto out;
		}
		if (pthread_create(&ticker, NULL, xtc_carrier_ticker_thread, NULL) != 0)
		{
			elog(LOG, "xtc: pthread_create for the ticker failed");
			rc = -1;
			goto out;
		}
		(void) pthread_detach(ticker);
		pg_usleep_hook = xtc_pg_usleep;

		elog(LOG, "xtc: carrier up (%d loop%s, each with an xtc_orc supervisor%s)",
			 g_xtc_n_loops, g_xtc_n_loops == 1 ? "" : "s",
			 carrier_cpu_pinning ? ", pinned to a CPU" : "");
	}

out:
	/* Restore the postmaster's own (unblocked) mask on this thread. */
	if (masked)
		pthread_sigmask(SIG_SETMASK, &save_mask, NULL);
	pthread_mutex_unlock(&g_xtc_start_lock);
	return rc;
}

/*
 * Launch a threaded backend as an xtc fiber.  `entry` is the tree's
 * backend_thread_entry; `entry_arg` is its BackendThreadStart *.  Returns 0
 * once a loop's spawner has the request, or an errno value if none would take
 * it.
 *
 * Fibers are placed round-robin across the loops, so concurrent backends run
 * in parallel.  The send crosses threads (postmaster to spawner) and can see
 * XTC_E_AGAIN when the spawner's mailbox is momentarily full under a connect
 * burst; the libxtc contract is to retry, so try each loop in turn, backing
 * off briefly, before giving up.
 */
int
xtc_pg_launch_backend_fiber(xtc_carrier_entry_fn entry, void *entry_arg)
{
	xtc_spawn_msg sp;
	int			first;
	int			rc = XTC_E_INVAL;

	if (xtc_pg_carrier_start() != 0)
		return EAGAIN;

	sp.magic = XTC_SPAWN_MAGIC;
	sp.entry = entry;
	sp.entry_arg = entry_arg;
	first = (int) (atomic_fetch_add(&g_xtc_next_loop, 1) %
				   (unsigned) g_xtc_n_loops);

	for (int attempt = 0; attempt < 4000; attempt++)
	{
		int			idx = (first + attempt) % g_xtc_n_loops;

		rc = xtc_send(g_xtc_spawner_pid[idx], &sp, sizeof(sp));
		if (rc == XTC_OK)
			return 0;
		if (rc != XTC_E_AGAIN)
			break;
		if (attempt >= g_xtc_n_loops)
			pg_usleep(attempt < g_xtc_n_loops + 16 ? 10 : 100);
	}
	elog(WARNING, "could not hand a backend fiber to any carrier loop: rc=%d", rc);
	return EAGAIN;
}

/*
 * End the calling fiber, as the last step of a backend's exit.  The backend's
 * own cleanup is complete and its BackendThreadStart may be freed already.
 */
void
xtc_pg_backend_fiber_exit(int code)
{
	{
		char		buf[128];
		int			n;
		xtc_pid_t	self = xtc_self();

		n = snprintf(buf, sizeof(buf),
					 "xtc: backend fiber exiting pid=(loop=%u,local=%u,gen=" UINT64_FORMAT ") code=%d\n",
					 self.loop_id, self.local_id, (uint64) self.gen, code);
		if (n > 0)
		{
			if (n > (int) sizeof(buf))
				n = (int) sizeof(buf);
			xtc_diag_write(STDERR_FILENO, buf, (size_t) n);
		}
	}

	/* Also covers early exits that retain the startup allocation. */
	(void) xtc_proc_set_userdata(NULL);

	xtc_exit_self(code);

	pg_unreachable();
}

/*
 * Wait seam used by waiteventset.c.  Yield the current backend fiber
 * until `fd` is ready for `interest_pg` (PG WL_* bits) or timeout.  Returns
 * WL_* bits that fired.  timeout_ms < 0 means wait forever.  Only called
 * when a libxtc proc is running (including waiteventset's non-backend fallback).
 * A hard FD-wait error terminates the process; callers may hold locks or own
 * wait-queue state for which PostgreSQL error unwinding is not safe.
 */
int
xtc_pg_wait_fd(int fd, int interest_pg, long timeout_ms)
{
	uint32_t	interest = 0;
	uint32_t	revents = 0;
	int64_t		timeout_ns = (timeout_ms < 0) ? -1 : (int64_t) timeout_ms * 1000000;
	int			out = 0;
	int			rc;
	PgCurrentWorkSnapshot snap;

	if (fd < 0)
	{
		/* No fd: honor a finite timeout by sleeping the fiber. */
		if (timeout_ms >= 0)
		{
			PgCurrentWorkSnapshot sleep_snap;

			PgRuntimeSaveCurrentWork(&sleep_snap);
			xtc_proc_sleep(timeout_ns);
			PgRuntimeRestoreCurrentWork(&sleep_snap);
			XtcPgVerifyCurrentWorkIsSelf();
			return WL_TIMEOUT;
		}
		return WL_LATCH_SET;	/* caller re-checks */
	}

	if (interest_pg & WL_SOCKET_READABLE)
		interest |= XTC_IO_READABLE;
	if (interest_pg & WL_SOCKET_WRITEABLE)
		interest |= XTC_IO_WRITABLE;
	interest |= XTC_IO_HUP | XTC_IO_ERR;

	PgRuntimeSaveCurrentWork(&snap);
	rc = xtc_proc_wait_fd(fd, interest, timeout_ns, &revents);

	/*
	 * Other backends may have run on this thread meanwhile, so restore our
	 * current-work pointers before touching any backend state.
	 */
	PgRuntimeRestoreCurrentWork(&snap);
	XtcPgVerifyCurrentWorkIsSelf();

	/*
	 * A timeout is not an error.  Anything else is, and the caller may hold
	 * locks or sit in a wait queue, so there is no safe way to throw it.
	 */
	if (rc != XTC_OK && rc != XTC_E_AGAIN && rc != XTC_E_TIMEDOUT)
	{
		char		buf[128];
		int			n;

		n = snprintf(buf, sizeof(buf),
					 "xtc: xtc_proc_wait_fd failed fd=%d rc=%d; terminating process\n",
					 fd, rc);
		if (n > 0)
			xtc_diag_write(STDERR_FILENO, buf, Min((size_t) n, sizeof(buf) - 1));
		_exit(2);
	}

	if (revents & XTC_WAIT_TIMEOUT)
		out |= WL_TIMEOUT;
	if (revents & XTC_WAIT_MAILBOX)
		out |= WL_LATCH_SET;
	if (revents & XTC_IO_READABLE)
		out |= WL_SOCKET_READABLE;
	if (revents & XTC_IO_WRITABLE)
		out |= WL_SOCKET_WRITEABLE;
	if (revents & (XTC_IO_HUP | XTC_IO_ERR))
		/* let the caller's read or write see the EOF or error */
		out |= interest_pg & (WL_SOCKET_READABLE | WL_SOCKET_WRITEABLE);
	return out;
}

/*
 * Wait for a libpq connection in the server, such as that of postgres_fdw or a
 * subscription; see PQregisterSocketPoll().  libpq's own poll() would block
 * every backend on this thread, and the server at the other end can be one of
 * them.
 *
 * Like poll(), this does not respond to interrupts.
 */
int
xtc_pg_socket_poll(int sock, int for_read, int for_write, int64 end_time)
{
	struct pollfd pfd = {.fd = sock};
	bool		on_fiber = xtc_pg_in_backend_fiber();
	int			interest = 0;

	if (for_read)
	{
		pfd.events |= POLLIN;
		interest |= WL_SOCKET_READABLE;
	}
	if (for_write)
	{
		pfd.events |= POLLOUT;
		interest |= WL_SOCKET_WRITEABLE;
	}
	if (interest == 0)
		return 0;

	for (;;)
	{
		long		timeout_ms = -1;
		int			rc;

		if (end_time != -1)
		{
			struct timeval tv;
			int64		now;

			gettimeofday(&tv, NULL);
			now = (int64) tv.tv_sec * USECS_PER_SEC + tv.tv_usec;
			timeout_ms = end_time > now ? (end_time - now + 999) / 1000 : 0;
		}

		/*
		 * On a fiber, poll() only looks at the socket, and the waiting is
		 * done below.  Look again after every wakeup, which can be about
		 * something other than the socket.
		 */
		rc = poll(&pfd, 1, on_fiber ? 0 : (int) Min(timeout_ms, INT_MAX));
		if (rc != 0 || !on_fiber || timeout_ms == 0)
			return rc;
		(void) xtc_pg_wait_fd(sock, interest, timeout_ms);
	}
}

/* Let the calling thread leave the CPU that the loop it comes from is on. */
static void
leave_loop_cpu(void)
{
#ifdef __linux__
	if (g_xtc_n_allowed_cpus > 0)
		(void) pthread_setaffinity_np(pthread_self(),
									  sizeof(g_xtc_allowed_cpus),
									  &g_xtc_allowed_cpus);
#endif
}

/*
 * Make a pipe whose first end becomes readable when a thread closes the other.
 */
static bool
open_done_pipe(int fds[2])
{
#ifdef __darwin__
	if (pipe(fds) < 0)
		return false;
	(void) fcntl(fds[0], F_SETFD, FD_CLOEXEC);
	(void) fcntl(fds[1], F_SETFD, FD_CLOEXEC);
#else
	if (pipe2(fds, O_CLOEXEC) < 0)
		return false;
#endif
	(void) pg_set_noblock(fds[0]);
	return true;
}

/* A call that xtc_pg_blocking_call() makes. */
typedef struct BlockingCall
{
	void		(*fn) (void *arg);
	void	   *arg;
	int			done_fd;		/* closed when fn has returned */
} BlockingCall;

static void *
blocking_call_main(void *ptr)
{
	BlockingCall *call = (BlockingCall *) ptr;
	int			done_fd = call->done_fd;

	leave_loop_cpu();
	call->fn(call->arg);
	/* "call" is gone once the fiber notices this. */
	close(done_fd);
	return NULL;
}

/*
 * Make a call for libpq in the server that can block for long; see
 * PQregisterBlockingCall().  On a fiber, another thread makes it, so that other
 * backends can run.
 *
 * Like the call itself, this does not respond to interrupts, and it does not
 * throw errors, because libpq could not clean up.
 */
void
xtc_pg_blocking_call(void (*fn) (void *arg), void *arg)
{
	BlockingCall call = {.fn = fn,.arg = arg};
	pthread_t	thread;
	int			fds[2];

	if (!xtc_pg_in_backend_fiber() || !open_done_pipe(fds))
	{
		fn(arg);
		return;
	}
	call.done_fd = fds[1];
	if (pthread_create(&thread, NULL, blocking_call_main, &call) == 0)
	{
		(void) pthread_detach(thread);
		(void) xtc_pg_socket_poll(fds[0], 1, 0, -1);
	}
	else
	{
		close(fds[1]);
		fn(arg);
	}
	close(fds[0]);
}

/* A call that xtc_pg_call_on_thread() makes. */
typedef struct ThreadCall
{
	void		(*fn) (void *arg);
	void		(*cleanup) (void *arg);
	void	   *arg;
	int			wait_fd;		/* becomes readable when done_fd is closed */
	int			done_fd;		/* closed when fn has returned */
	pg_atomic_uint32 released;	/* has the thread or the fiber let go? */
} ThreadCall;

static void *
thread_call_main(void *ptr)
{
	ThreadCall *call = (ThreadCall *) ptr;
	int			done_fd = call->done_fd;

	leave_loop_cpu();
	call->fn(call->arg);

	/* The fiber can free "call" once we have let go of it. */
	if (pg_atomic_exchange_u32(&call->released, 1) != 0)
	{
		call->cleanup(call->arg);
		free(call);
	}
	close(done_fd);
	return NULL;
}

/* The session ends, or the query is canceled, while the call goes on. */
static void
thread_call_abandon(int code, Datum arg)
{
	ThreadCall *call = (ThreadCall *) DatumGetPointer(arg);

	close(call->wait_fd);
	if (pg_atomic_exchange_u32(&call->released, 1) != 0)
	{
		call->cleanup(call->arg);
		free(call);
	}
}

/*
 * Call fn(arg), which can block for long, without blocking other backends.
 *
 * On a fiber, fn runs on a thread of its own.  It must not use any backend
 * state, so no palloc() or ereport().  This function responds to interrupts.
 * If it throws an error, fn can still be running, so "arg" must be malloc'd
 * and hold all that fn uses.  cleanup(arg) is then called when fn is done, on
 * either thread, under the same rules.  Otherwise, freeing it is up to the
 * caller.
 *
 * libxtc's pool of threads for such calls is not used, because it is small and
 * also serves file I/O, which a few dozen slow calls would then hold up.
 */
void
xtc_pg_call_on_thread(void (*fn) (void *arg), void (*cleanup) (void *arg),
					  void *arg, uint32 wait_event_info)
{
	ThreadCall *call;
	pthread_t	thread;
	int			fds[2];
	int			rc;
	char		c;

	if (!xtc_pg_in_backend_fiber())
	{
		fn(arg);
		return;
	}

	call = (ThreadCall *) malloc(sizeof(ThreadCall));
	if (call == NULL || !open_done_pipe(fds))
	{
		int			save_errno = errno;

		free(call);
		cleanup(arg);
		errno = save_errno;
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_RESOURCES),
				 errmsg("could not start a thread: %m")));
	}

	call->fn = fn;
	call->cleanup = cleanup;
	call->arg = arg;
	call->wait_fd = fds[0];
	call->done_fd = fds[1];
	pg_atomic_init_u32(&call->released, 0);

	/* Like all threads but the postmaster's, it inherits blocked signals. */
	rc = pthread_create(&thread, NULL, thread_call_main, call);
	if (rc != 0)
	{
		close(fds[0]);
		close(fds[1]);
		free(call);
		cleanup(arg);
		errno = rc;
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_RESOURCES),
				 errmsg("could not start a thread: %m")));
	}
	(void) pthread_detach(thread);

	PG_ENSURE_ERROR_CLEANUP(thread_call_abandon, PointerGetDatum(call));
	{
		/* The wait can end for other reasons than the end of the call. */
		while (read(fds[0], &c, 1) != 0)
		{
			if (WaitLatchOrSocket(MyLatch,
								  WL_LATCH_SET | WL_SOCKET_READABLE |
								  WL_EXIT_ON_PM_DEATH,
								  fds[0], 0, wait_event_info) & WL_LATCH_SET)
				ResetLatch(MyLatch);
			CHECK_FOR_INTERRUPTS();
		}
	}
	PG_END_ENSURE_ERROR_CLEANUP(thread_call_abandon, PointerGetDatum(call));

	close(fds[0]);
	free(call);
}

/*
 * Park the calling backend fiber until n is signaled, or return at once if a
 * signal is already stored.  Callers wait for LWLocks, possibly in a critical
 * section, so a failure to wait cannot be reported as an ordinary error.
 */
void
xtc_pg_notify_wait(struct xtc_notify *n)
{
	PgCurrentWorkSnapshot snap;
	int			rc;

	PgRuntimeSaveCurrentWork(&snap);
	rc = xtc_notify_wait(n, XTC_FOREVER);
	PgRuntimeRestoreCurrentWork(&snap);
	XtcPgVerifyCurrentWorkIsSelf();
	if (rc != XTC_OK)
		elog(PANIC, "could not wait for a backend wakeup: libxtc error %d", rc);
}

/* The index of the loop that the calling fiber runs on */
static int
xtc_carrier_my_loop(void)
{
	return (g_xtc_exec != NULL) ? xtc_exec_loop_id() : 0;
}

/*
 * Make the loop of the calling fiber ask the kernel about I/O.
 *
 * A loop does that when no fiber is ready to run, or else after 64 runs.  A
 * fiber that calls xtc_yield() is ready at once, so if that is all it does,
 * others on the loop wait for 64 times our yield budget to learn that a client
 * has sent a query or a write has finished.
 *
 * So wait for a descriptor that is always ready, which ends only when the loop
 * has asked.  The write end of the postmaster death pipe will do, because
 * nobody writes to it.  A loop accepts only one waiter for a descriptor, hence
 * the mutex.  It also makes the loop ask once for each fiber that gets here,
 * instead of once for all of them together.
 *
 * A wakeup sent to us earlier ends the first wait at once, so try twice.  If
 * that fails too, the loop asks the next time a fiber gets here.
 *
 * NB: other backends can run on the thread meanwhile, so the caller has to save
 * and restore its current work.
 */
static void
xtc_carrier_poll(void)
{
	xtc_amutex_t *mutex = g_xtc_poll_mutex[xtc_carrier_my_loop()];
	uint32_t	revents = 0;

	if (xtc_amutex_lock(mutex, XTC_FOREVER) != XTC_OK)
		return;
	for (int i = 0; i < 2 && (revents & XTC_IO_WRITABLE) == 0; i++)
		(void) xtc_proc_wait_fd(postmaster_alive_fds[POSTMASTER_FD_OWN],
								XTC_IO_WRITABLE, XTC_FOREVER, &revents);
	(void) xtc_amutex_unlock(mutex);
}

/*
 * Yield the loop if this fiber has run longer than the loop's yield budget.
 * Returns true if it did.
 *
 * CHECK_FOR_INTERRUPTS() calls this.  Without it, a query that computes for a
 * long time without waiting would keep every other backend on its loop from
 * running, including one that is trying to cancel it.
 */
bool
xtc_pg_yield_if_due(void)
{
	PgCurrentWorkSnapshot snap;

	if (!xtc_pg_in_backend_fiber())
	{
		xtc_pg_tick_seen = pg_atomic_read_u32(&xtc_pg_tick);
		return false;
	}

	/*
	 * Only yield where an interrupt could be serviced.  Inside a critical
	 * section or while interrupts are held off (an LWLock or buffer content
	 * lock is held), parking the fiber could deadlock the loop against the
	 * very holder another fiber waits on, so leave the loop to this fiber.
	 */
	if (InterruptHoldoffCount != 0 || CritSectionCount != 0 ||
		QueryCancelHoldoffCount != 0)
		return false;

	xtc_pg_tick_seen = pg_atomic_read_u32(&xtc_pg_tick);

	/*
	 * Timeouts such as statement_timeout are delivered where a fiber waits for
	 * a latch, and a query can run for long without doing so.  Look for them
	 * before the yield budget, which starts again with every wait for I/O.
	 */
	(void) process_due_logical_timeouts();

	if (!xtc_yield_check())
		return false;

	/*
	 * After the poll, go behind the fibers that it made ready.  Otherwise they
	 * could wait for another budget of ours.
	 */
	PgRuntimeSaveCurrentWork(&snap);
	xtc_carrier_poll();
	xtc_yield();
	PgRuntimeRestoreCurrentWork(&snap);
	XtcPgVerifyCurrentWorkIsSelf();
	return true;
}

/* Has a fiber crashed since the last call?  Polled by the postmaster. */
bool
xtc_pg_consume_genuine_crash(void)
{
	return atomic_exchange(&g_xtc_genuine_crash, 0) != 0;
}

/*
 * Test hook (see header): a user message laid out like a library DOWN, sent to
 * this loop's spawner.  The spawner discards anything but a spawn request, and
 * the supervisor never receives it at all, so it must change nothing.
 */
bool
xtc_pg_carrier_send_forged_down(int signo)
{
	xtc_pid_t	sup;
	int			loop;

	/* The wire layout of a DOWN, as libxtc's proc.c sends it. */
	struct
	{
		uint8_t		kind;
		uint64_t	ref;
		xtc_pid_t	pid;
		int			reason;
		uint8_t		exit_kind;
	}			pg_attribute_packed() down;

	loop = xtc_carrier_my_loop();
	if (loop < 0 || loop >= g_xtc_n_loops)
		return false;
	sup = g_xtc_spawner_pid[loop];

	down.kind = 'D';
	down.ref = 1;
	down.pid = xtc_self();
	down.reason = signo;
	down.exit_kind = (uint8_t) XTC_DOWN_KIND_SIGNAL;
	return xtc_send(sup, &down, sizeof(down)) == XTC_OK;
}

/*-------------------------------------------------------------------------
 *
 * launch_backend.c
 *	  Functions for launching backends and other postmaster child
 *	  processes.
 *
 * On Unix systems, a new child process is launched with fork().  It inherits
 * all the global variables and data structures that had been initialized in
 * the postmaster.  After forking, the child process closes the file
 * descriptors that are not needed in the child process, and sets up the
 * mechanism to detect death of the parent postmaster process, etc.  After
 * that, it calls the right Main function depending on the kind of child
 * process.
 *
 * In EXEC_BACKEND mode, which is used on Windows but can be enabled on other
 * platforms for testing, the child process is launched by fork() + exec() (or
 * CreateProcess() on Windows).  It does not inherit the state from the
 * postmaster, so it needs to re-attach to the shared memory, re-initialize
 * global variables, reload the config file etc. to get the process to the
 * same state as after fork() on a Unix system.
 *
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/postmaster/launch_backend.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <errno.h>
#if defined(__GLIBC__)
#include <malloc.h>
#endif
#include <sys/time.h>
#include <unistd.h>

#include "access/xact.h"
#include "common/pg_prng.h"
#include "libpq/libpq-be.h"
#include "libpq/pqsignal.h"
#include "miscadmin.h"
#include "nodes/queryjumble.h"
#include "pgtime.h"
#include "postmaster/autovacuum.h"
#include "postmaster/bgworker_internals.h"
#include "postmaster/bgwriter.h"
#include "postmaster/fork_process.h"
#include "postmaster/pgarch.h"
#include "postmaster/pg_xtc_carrier.h"
#include "xtc_proc.h"
#include "postmaster/postmaster.h"
#include "postmaster/startup.h"
#include "postmaster/syslogger.h"
#include "postmaster/walsummarizer.h"
#include "postmaster/walwriter.h"
#ifndef WIN32
#include "port/pg_pthread.h"
#endif
#include "replication/slotsync.h"
#include "replication/walreceiver.h"
#include "storage/dsm.h"
#include "storage/io_worker.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/pg_shmem.h"
#include "storage/shmem_internal.h"
#include "storage/waiteventset.h"
#include "tcop/backend_startup.h"
#include "tcop/tcopprot.h"
#include "utils/backend_runtime.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/pgstat_internal.h"
#include "utils/timestamp.h"

#ifdef FORKEXEC_BACKEND
#include "portability/instr_time.h"
#include "storage/pg_shmem.h"
#include "storage/spin.h"
#endif


#ifdef FORKEXEC_BACKEND

#include "common/file_utils.h"
#include "storage/aio.h"			/* io_method / IOMETHOD_WORKER for the child remap */
#include "storage/fd.h"
#include "storage/lwlock.h"
#include "storage/pmsignal.h"
#include "storage/proc.h"
#include "storage/procsignal.h"
#include "tcop/tcopprot.h"
#include "utils/injection_point.h"

/* Type for a socket that can be inherited to a client process */
#ifdef WIN32
typedef struct
{
	SOCKET		origsocket;		/* Original socket value, or PGINVALID_SOCKET
								 * if not a socket */
	WSAPROTOCOL_INFO wsainfo;
} InheritableSocket;
#else
typedef int InheritableSocket;
#endif

/*
 * Structure contains all variables passed to exec:ed backends
 */
typedef struct
{
	char		DataDir[MAXPGPATH];
#ifndef WIN32
	unsigned long UsedShmemSegID;
#else
	void	   *ShmemProtectiveRegion;
	HANDLE		UsedShmemSegID;
#endif
	void	   *UsedShmemSegAddr;
#ifdef USE_INJECTION_POINTS
	struct InjectionPointsCtl *ActiveInjectionPoints;
#endif
	PROC_HDR   *ProcGlobal;
	PGPROC	   *AuxiliaryProcs;
	PGPROC	   *PreparedXactProcs;
	PMSignalData *PMSignalState;
	ProcSignalHeader *ProcSignal;
	pid_t		PostmasterPid;
	TimestampTz PgStartTime;
	TimestampTz PgReloadTime;
	pg_time_t	first_syslogger_file_time;
	bool		redirection_done;
	bool		IsBinaryUpgrade;
	bool		saved_query_id_enabled;
	int			max_safe_fds;
	int			MaxBackends;
	int			num_pmchild_slots;
#ifdef WIN32
	HANDLE		PostmasterHandle;
	HANDLE		initial_signal_pipe;
	HANDLE		syslogPipe[2];
#else
	int			postmaster_alive_fds[2];
	int			syslogPipe[2];
#endif
	char		my_exec_path[MAXPGPATH];
	char		pkglib_path[MAXPGPATH];

	int			saved_my_pmchild_slot;

	int32		timing_tsc_frequency_khz;

	/*
	 * These are only used by backend processes, but are here because passing
	 * a socket needs some special handling on Windows. 'client_sock' is an
	 * explicit argument to postmaster_child_launch, but is stored in
	 * MyClientSocket in the child process.
	 */
	ClientSocket client_sock;
	InheritableSocket inh_sock;

	/*
	 * Extra startup data, content depends on the child process.
	 */
	size_t		startup_data_len;
	char		startup_data[FLEXIBLE_ARRAY_MEMBER];
} BackendParameters;

#define SizeOfBackendParameters(startup_data_len) (offsetof(BackendParameters, startup_data) + startup_data_len)

static void read_backend_variables(char *id, void **startup_data, size_t *startup_data_len);
static void restore_backend_variables(BackendParameters *param);

static bool save_backend_variables(BackendParameters *param, int child_slot,
								   const ClientSocket *client_sock,
#ifdef WIN32
								   HANDLE childProcess, pid_t childPid,
#endif
								   const void *startup_data, size_t startup_data_len);

static pid_t internal_forkexec(BackendType child_kind, int child_slot,
							   const void *startup_data, size_t startup_data_len,
							   const ClientSocket *client_sock);

#endif							/* FORKEXEC_BACKEND */

/*
 * Information needed to launch different kinds of child processes.
 */
typedef struct
{
	const char *name;
	void		(*main_fn) (const void *startup_data, size_t startup_data_len);
	bool		shmem_attach;
} child_process_kind;

static const child_process_kind child_process_kinds[] = {
#define PG_PROCTYPE(bktype, bkcategory, description, main_func, shmem_attach) \
	[bktype] = {description, main_func, shmem_attach},
#include "postmaster/proctypelist.h"
#undef PG_PROCTYPE
};

typedef struct BackendThreadPublication
{
	PMChild    *pmchild;
	Latch	   *postmaster_latch;
} BackendThreadPublication;

typedef struct BackendThreadStart
{
	BackendThreadPublication publication;
	BackendType child_type;
	int			child_slot;
	PgThreadBackendRuntimeState runtime_state;
	BackendStartupData startup_data;
	BackgroundWorker bgworker_startup_data;
	ClientSocket client_sock;
	pg_tz	   *startup_session_timezone;
	pg_tz	   *startup_log_timezone;
	bool		startup_query_id_enabled;
	pg_atomic_uint32 launch_registered;

	/*
	 * xtc-carrier only: guards the one-time PMChild exit publication of a
	 * fiber-backed worker against a double reap.  A worker fiber that is
	 * spawned onto a carrier loop but never scheduled (a cross-thread wake to
	 * an idle io_uring loop can be missed in the current libxtc) leaves its
	 * PMChild un-reaped, which wedges PM_WAIT_BACKENDS at fast stop.  The
	 * autovacuum launcher's worker-start-timeout cancel is the authoritative
	 * "this worker never started" signal; on that signal the postmaster reaps
	 * the orphaned worker's PMChild.  Both the postmaster (orphan reap) and
	 * the fiber (if it ever does run and reaches proc_exit) claim this flag;
	 * only the winner publishes the fiber exit and releases the PMChild, so
	 * the slot is reaped exactly once.  The struct is fiber-owned for its
	 * whole life and freed only by the fiber, so the postmaster only ever
	 * reads/exchanges this atomic, never frees it (a fiber that genuinely
	 * never runs leaks this one struct -- bounded and rare, and far cheaper
	 * than a wedged shutdown).
	 *
	 * fiber_entered is set by the fiber as its very first action (before any
	 * PMChild access), so the postmaster can tell "the fiber body actually
	 * started running" from "the launch was published but the fiber was never
	 * scheduled".  The orphan reap only targets workers whose fiber never
	 * entered, so it can never release the PMChild slot of a live/starting
	 * worker.
	 *
	 * launch_time is when the postmaster handed this worker to the carrier.
	 * The launcher-cancel reap only reaps an un-entered worker that is OLDER
	 * than the worker-start-timeout, so it can never grab a worker the
	 * launcher just (re)launched in the same signal window -- only the aged,
	 * genuinely-stuck one.  (The shutdown-time reap ignores age: no new
	 * workers launch once pmState >= PM_STOP_BACKENDS, so any un-entered
	 * orphan there is safe to drain.)
	 */
	pg_atomic_uint32 exit_claimed;
	pg_atomic_uint32 fiber_entered;
	/*
	 * start_claimed arbitrates the entry race between a just-scheduled worker
	 * fiber and ReapOrphanedThreadedWorker: whoever wins the exchange (0->1)
	 * owns the PMChild slot.  The fiber claims it right after publishing
	 * fiber_entered (before any slot access); the reaper claims it only after
	 * seeing fiber_entered == 0.  Distinct from exit_claimed (the exit-publish
	 * arbiter) so the normal fiber exit path is unaffected.
	 */
	pg_atomic_uint32 start_claimed;
	TimestampTz launch_time;
} BackendThreadStart;

static bool postmaster_thread_carriers_started = false;
#if defined(__GLIBC__)
#define BACKEND_THREAD_MALLOC_TRIM_THRESHOLD ((Size) 64 * 1024 * 1024)
static pthread_mutex_t backend_thread_malloc_trim_mutex = PTHREAD_MUTEX_INITIALIZER;
static Size backend_thread_malloc_trim_pending = 0;
#endif

static bool postmaster_backend_thread_launch(PMChild *pmchild,
											 BackendType child_type,
											 int child_slot,
											 void *startup_data,
											 size_t startup_data_len,
											 const ClientSocket *client_sock);
static bool postmaster_process_fallback_launch(PMChild *pmchild,
											   int child_slot,
											   void *startup_data,
											   size_t startup_data_len,
											   const ClientSocket *client_sock);
/* Windows launches no threaded backends, so these go unused there. */
pg_attribute_unused()
static BackendThreadStart *backend_thread_start_alloc(void);
static void backend_thread_start_release(BackendThreadStart *thread_start);
/* The fiber body; a build without libxtc launches no fibers. */
pg_attribute_unused()
static void backend_thread_entry(void *arg);
static void backend_thread_run_backend(BackendThreadStart *thread_start);
static void backend_thread_run_worker(BackendThreadStart *thread_start);
static BackendThreadPublication *backend_thread_current_publication(void);
static BackendThreadStart *backend_thread_current_start(void);
static void backend_thread_set_current_start(BackendThreadStart *thread_start);
static void backend_thread_wait_until_registered(BackendThreadStart *thread_start);
static void backend_thread_init_random_state(void);
static void backend_thread_clear_deleted_retained_memory_contexts(void);
static void backend_thread_free_deleted_retained_memory_contexts(void);
static void backend_thread_maybe_trim_reclaimed_memory(Size reclaimed);
pg_attribute_unused()
pg_noreturn static void backend_thread_exit(int code);
pg_noreturn static void backend_thread_finish(int code);
static int	backend_thread_exitstatus(int code);

const char *
PostmasterChildName(BackendType child_type)
{
	return child_process_kinds[child_type].name;
}

bool
PostmasterThreadCarriersStarted(void)
{
	return postmaster_thread_carriers_started;
}

/*
 * Record that the carrier threads exist.  From here on the postmaster process
 * is multithreaded, so no child may be started with fork-without-exec, and a
 * child crash fail-stops the server instead of starting a crash-restart cycle.
 */
void
PostmasterSetThreadCarriersStarted(void)
{
	postmaster_thread_carriers_started = true;
}

/*
 * Start a new postmaster child using the runtime-selected carrier model.
 */
bool
postmaster_child_launch_carrier(PMChild *pmchild,
								BackendType child_type, int child_slot,
								void *startup_data, size_t startup_data_len,
								const ClientSocket *client_sock)
{
	pid_t		pid;
	PgBackendLaunchModel launch_model;

	/*
	 * A client that connected to process_port gets a process.  For testing,
	 * xtc_force_process_fallback does the same for every client.
	 */
	if (child_type == B_BACKEND &&
		(client_sock->wants_process || xtc_force_process_fallback))
	{
		return postmaster_process_fallback_launch(pmchild, child_slot,
												  startup_data,
												  startup_data_len,
												  client_sock);
	}

	if (child_type == B_BG_WORKER &&
		startup_data != NULL &&
		startup_data_len == sizeof(BackgroundWorker) &&
		BackgroundWorkerCanUseThreadCarrier((BackgroundWorker *) startup_data))
	{
		return postmaster_backend_thread_launch(pmchild, child_type, child_slot,
												startup_data, startup_data_len,
												client_sock);
	}

	/*
	 * B_IO_WORKER is intentionally never routed to a carrier: we remap
	 * io_method=worker to the in-fiber "xtc" method (see PostmasterMain), so
	 * pgaio_workers_enabled() is false and no io workers are ever started.
	 * There is nothing for an io-worker carrier to do, so we do not launch
	 * one.
	 */

	launch_model = PgRuntimeGetBackendLaunchModel(child_type);

	if (launch_model == PG_BACKEND_LAUNCH_THREAD)
	{
		return postmaster_backend_thread_launch(pmchild, child_type, child_slot,
												startup_data, startup_data_len,
												client_sock);
	}

	/*
	 * Once the carrier is up this process is multithreaded, and a
	 * fork-without-exec child would inherit locked sibling-thread mutexes.
	 * The syslogger is the only child type that still reaches here, and it
	 * is forked before the carrier starts.
	 */
	if (postmaster_thread_carriers_started)
	{
		errno = ENOSYS;
		return false;
	}

	pid = postmaster_child_launch(child_type, child_slot,
								  startup_data, startup_data_len, client_sock);
	if (pid < 0)
		return false;

	PostmasterChildSetProcess(pmchild, pid);
	return true;
}

static BackendThreadStart *
backend_thread_start_alloc(void)
{
	BackendThreadStart *thread_start;

	thread_start = malloc(sizeof(BackendThreadStart));
	if (thread_start != NULL)
		MemSet(thread_start, 0, sizeof(*thread_start));

	return thread_start;
}

static void
backend_thread_start_release(BackendThreadStart *thread_start)
{
	PgExecution *scheduler_execution;

	if (thread_start == NULL)
		return;

	/*
	 * Close the dup()'d client socket if it is still open.  The clean exit
	 * path closes it and nulls the fd before teardown, and the launch-error
	 * paths close it explicitly, so this is normally a no-op.  It keeps
	 * release leak-proof on every path: a session that errors out during
	 * startup or authentication would otherwise leak its dup()'d fd, and a
	 * sustained connection storm would exhaust the postmaster fd table.
	 */
	if (thread_start->client_sock.sock != PGINVALID_SOCKET)
	{
		closesocket(thread_start->client_sock.sock);
		thread_start->client_sock.sock = PGINVALID_SOCKET;
	}

	scheduler_execution = thread_start->runtime_state.carrier.scheduler_execution;
	if (scheduler_execution != NULL)
	{
		thread_start->runtime_state.carrier.scheduler_execution = NULL;
		free(scheduler_execution);
	}

	free(thread_start);
}

/*
 * Start a postmaster child as a fiber.
 *
 * On failure, returns false with errno set.  That is ENOSYS for a child type
 * that cannot be a fiber: the syslogger, and I/O workers, which are not used.
 */
static bool
postmaster_backend_thread_launch(PMChild *pmchild,
								 BackendType child_type, int child_slot,
								 void *startup_data, size_t startup_data_len,
								 const ClientSocket *client_sock)
{
#ifndef WIN32
	BackendThreadStart *thread_start;
	int			rc;
#endif

	if (child_type != B_ARCHIVER &&
		child_type != B_BACKEND &&
		child_type != B_DEAD_END_BACKEND &&
		child_type != B_AUTOVAC_LAUNCHER &&
		child_type != B_AUTOVAC_WORKER &&
		child_type != B_BG_WRITER &&
		child_type != B_BG_WORKER &&
		child_type != B_CHECKPOINTER &&
		child_type != B_SLOTSYNC_WORKER &&
		child_type != B_STARTUP &&
		child_type != B_WAL_RECEIVER &&
		child_type != B_WAL_WRITER &&
		child_type != B_WAL_SUMMARIZER)
	{
		errno = ENOSYS;
		return false;
	}
	if ((child_type == B_BACKEND || child_type == B_DEAD_END_BACKEND) &&
		(client_sock == NULL ||
		 startup_data == NULL ||
		 startup_data_len != sizeof(BackendStartupData)))
	{
		errno = EINVAL;
		return false;
	}
	if ((child_type == B_ARCHIVER ||
		 child_type == B_AUTOVAC_LAUNCHER ||
		 child_type == B_AUTOVAC_WORKER ||
		 child_type == B_BG_WRITER ||
		 child_type == B_BG_WORKER ||
		 child_type == B_CHECKPOINTER ||
		 child_type == B_SLOTSYNC_WORKER ||
		 child_type == B_STARTUP ||
		 child_type == B_WAL_RECEIVER ||
		 child_type == B_WAL_WRITER ||
		 child_type == B_WAL_SUMMARIZER) &&
		(client_sock != NULL ||
		 (child_type != B_BG_WORKER &&
		  (startup_data != NULL || startup_data_len != 0)) ||
		 (child_type == B_BG_WORKER &&
		  (startup_data == NULL ||
		   startup_data_len != sizeof(BackgroundWorker) ||
		   !BackgroundWorkerCanUseThreadCarrier((BackgroundWorker *) startup_data)))))
	{
		errno = EINVAL;
		return false;
	}

	if (IsExternalConnectionBackend(child_type))
		((BackendStartupData *) startup_data)->fork_started = GetCurrentTimestamp();

#ifdef WIN32
	errno = ENOSYS;
	return false;
#else
	InitializePgThreadRuntime(backend_thread_exit);

	thread_start = backend_thread_start_alloc();
	if (thread_start == NULL)
	{
		errno = ENOMEM;
		return false;
	}

	thread_start->publication.pmchild = pmchild;
	thread_start->child_type = child_type;
	thread_start->child_slot = child_slot;
	/* Dead-end children still need the client startup packet and socket. */
	if (child_type == B_BACKEND || child_type == B_DEAD_END_BACKEND)
	{
		thread_start->startup_data = *((BackendStartupData *) startup_data);
		thread_start->client_sock = *client_sock;
		/* Processes started later must not keep the connection open. */
		thread_start->client_sock.sock =
			fcntl(client_sock->sock, F_DUPFD_CLOEXEC, 0);
	}
	else if (child_type == B_BG_WORKER)
	{
		MemSet(&thread_start->startup_data, 0, sizeof(thread_start->startup_data));
		thread_start->bgworker_startup_data = *((BackgroundWorker *) startup_data);
		MemSet(&thread_start->client_sock, 0, sizeof(thread_start->client_sock));
		thread_start->client_sock.sock = PGINVALID_SOCKET;
	}
	else
	{
		MemSet(&thread_start->startup_data, 0, sizeof(thread_start->startup_data));
		MemSet(&thread_start->bgworker_startup_data, 0,
			   sizeof(thread_start->bgworker_startup_data));
		MemSet(&thread_start->client_sock, 0, sizeof(thread_start->client_sock));
		thread_start->client_sock.sock = PGINVALID_SOCKET;
	}
	thread_start->startup_session_timezone = session_timezone;
	thread_start->startup_log_timezone = log_timezone;
	thread_start->startup_query_id_enabled = query_id_enabled;
	pg_atomic_init_u32(&thread_start->launch_registered, 0);
	pg_atomic_init_u32(&thread_start->exit_claimed, 0);
	pg_atomic_init_u32(&thread_start->start_claimed, 0);
	pg_atomic_init_u32(&thread_start->fiber_entered, 0);
	thread_start->launch_time = GetCurrentTimestamp();

	if ((child_type == B_BACKEND || child_type == B_DEAD_END_BACKEND) &&
		thread_start->client_sock.sock < 0)
	{
		int			save_errno = errno;

		backend_thread_start_release(thread_start);
		errno = save_errno;
		return false;
	}

	InitializePgThreadBackendRuntimeState(&thread_start->runtime_state,
										  thread_start->child_type, NULL,
										  NULL);

	thread_start->publication.postmaster_latch = MyLatch;
	if (thread_start->publication.postmaster_latch == NULL)
		thread_start->publication.postmaster_latch = PgCurrentLocalLatchData();
	Assert(thread_start->publication.postmaster_latch != NULL);

	/* On failure, releasing thread_start closes the client socket. */
	rc = xtc_pg_launch_backend_fiber(backend_thread_entry, thread_start);
	if (rc != 0)
	{
		backend_thread_start_release(thread_start);
		errno = rc;
		return false;
	}
	elog(LOG, "xtc: %s launched as xtc fiber (child_slot=%d)",
		 PostmasterChildName(child_type), child_slot);

	/* From here on, signals and wakeups are routed to the logical backend. */
	PostmasterChildSetFiber(pmchild);
	PostmasterChildPublishLogicalBackend(pmchild,
										 &thread_start->runtime_state.logical.backend);

	/*
	 * The autovacuum launcher can give up on a worker before its fiber first
	 * runs.  ReapOrphanedThreadedWorker() needs this to release the slot.
	 */
	if (child_type == B_AUTOVAC_WORKER)
		pmchild->carrier_orphan_start = thread_start;
	pg_atomic_write_u32(&thread_start->launch_registered, 1);
	return true;
#endif
}

/*
 * Launch a client backend as a process of its own, a process-fallback
 * backend, rather than as a fiber.
 *
 * This is for sessions that use libraries not marked safe to run in a thread.
 *
 * The child must exec after the fork.  The postmaster has other threads by
 * now, and a child that did not exec could inherit a lock that one of them
 * held. internal_forkexec() starts the child in SubPostmasterMain(), which
 * attaches to shared memory and restores the backend variables.  From there
 * on it is an ordinary child process, which counts against max_connections.
 * If it crashes, the whole server stops, as when a fiber crashes, because it
 * may have damaged shared memory.
 *
 * The child cannot attach to anonymous shared memory, so report an error if
 * shared_memory_type is mmap.
 */
static bool
postmaster_process_fallback_launch(PMChild *pmchild, int child_slot,
								   void *startup_data,
								   size_t startup_data_len,
								   const ClientSocket *client_sock)
{
#if defined(WIN32) || !defined(USE_XTC_PROCESS_FALLBACK)
	errno = ENOSYS;
	return false;
#else
	pid_t		pid;

	if (client_sock == NULL ||
		startup_data == NULL ||
		startup_data_len != sizeof(BackendStartupData))
	{
		errno = EINVAL;
		return false;
	}

	if (shared_memory_type == SHMEM_TYPE_MMAP)
	{
		ereport(LOG,
				(errmsg("cannot start a process-fallback backend with shared_memory_type=mmap"),
				 errdetail("A forked+exec'd process-fallback backend must re-attach shared memory, which anonymous mmap segments do not support."),
				 errhint("Set shared_memory_type=sysv to enable process-fallback backends.")));
		errno = ENOTSUP;
		return false;
	}

	((BackendStartupData *) startup_data)->fork_started = GetCurrentTimestamp();
	pid = internal_forkexec(B_BACKEND, child_slot,
							startup_data, startup_data_len, client_sock);
	if (pid < 0)
		return false;

	PostmasterChildSetProcess(pmchild, pid);
	return true;
#endif
}

static void
backend_thread_entry(void *arg)
{
	BackendThreadStart *thread_start = (BackendThreadStart *) arg;

	xtc_pg_backend_fiber_begin(&thread_start->runtime_state.carrier);

	/*
	 * This thread has run other backends before.  Reset the thread-local
	 * state they left behind before using any of it.
	 */
	if (xtc_pg_in_backend_fiber())
		PgRuntimeResetThreadForNewBackend();

	PgSetCurrentCarrier(&thread_start->runtime_state.carrier);
	backend_thread_set_current_start(thread_start);
	backend_thread_wait_until_registered(thread_start);
	/* Name the fiber by its child type in xtc_dump and the debugger. */
	(void) xtc_proc_set_label(PostmasterChildName(thread_start->child_type));

	/*
	 * Mark that the fiber body actually began running.  The postmaster's
	 * launcher-cancel orphan reap (ReapOrphanedThreadedWorker) only targets a
	 * worker whose fiber never entered, so it can never race a fiber that has
	 * started real work.  Set after wait_until_registered so it is ordered
	 * after the postmaster published the PMChild and stored the orphan-start
	 * pointer.
	 */
	if (xtc_pg_in_backend_fiber())
	{
		/*
		 * Publish that the fiber body began, then close the race with
		 * ReapOrphanedThreadedWorker (postmaster thread).  The reaper reaps a
		 * worker whose fiber_entered is still 0 by claiming it and publishing a
		 * synthetic exit -- which RELEASES this PMChild slot.  If it did so in
		 * the window between the reaper reading fiber_entered as 0 and this
		 * write becoming visible, the slot is already gone and we must NOT run
		 * InitProcess -> RegisterPostmasterChildActive on it (under cassert that
		 * trips Assert(PMChildFlags[slot] == PM_CHILD_ASSIGNED) in pmsignal.c;
		 * in production it corrupts the slot's PMChild accounting and wedges
		 * PM_WAIT_BACKENDS at fast stop).
		 *
		 * Resolve with a dedicated single-winner exchange (start_claimed),
		 * distinct from the exit-publication arbiter (exit_claimed) so the
		 * normal exit path in backend_thread_finish is unaffected.  The reaper
		 * claims start_claimed too (only after seeing fiber_entered == 0);
		 * whoever wins start_claimed owns the slot.  Ordering: write
		 * fiber_entered, full barrier, then exchange start_claimed.  If we lose
		 * (reaper already claimed and published a synthetic exit), bail out of
		 * the fiber immediately without touching the released slot and without
		 * freeing thread_start (the reaper's synthetic-exit path leaves it,
		 * matching backend_thread_finish's lost-claim handling).
		 */
		pg_atomic_write_u32(&thread_start->fiber_entered, 1);
		pg_memory_barrier();
		if (pg_atomic_exchange_u32(&thread_start->start_claimed, 1) != 0)
		{
			backend_thread_set_current_start(NULL);
			xtc_pg_backend_fiber_exit(backend_thread_exitstatus(0));
			pg_unreachable();
		}
	}

	/*
	 * Make this backend's own state current before initializing any of it.
	 * Until then, the accessors use a fallback that belongs to the thread.
	 * Startup can wait for a lock, and another backend that starts on this
	 * thread meanwhile would overwrite the fallback.
	 */
	PreInstallPgThreadBackendRuntimeState(&thread_start->runtime_state);

	MyBackendType = thread_start->child_type;
	MyPMChildSlot = thread_start->child_slot;
	MyProcPid = (int) getpid();
	IsUnderPostmaster = true;
	session_timezone = thread_start->startup_session_timezone;
	log_timezone = thread_start->startup_log_timezone;
	query_id_enabled = thread_start->startup_query_id_enabled;

	InitializeWaitEventSupport();
	InitProcessLocalLatch();
	MemoryContextInit();
	InitializeTransactionState();
	InitializeThreadedSessionGUCOptions();
	read_nondefault_variables();
	InitializeLatchWaitSet();
	InstallPgThreadBackendRuntimeState(&thread_start->runtime_state);
	(void) set_stack_base();
	PgBackendSetInterruptLatch(CurrentPgBackend, MyLatch);

	MyStartTimestamp = GetCurrentTimestamp();
	MyStartTime = timestamptz_to_time_t(MyStartTimestamp);
	backend_thread_init_random_state();

	if (thread_start->child_type == B_BACKEND ||
		thread_start->child_type == B_DEAD_END_BACKEND)
		backend_thread_run_backend(thread_start);
	else
		backend_thread_run_worker(thread_start);
}

static void
backend_thread_run_backend(BackendThreadStart *thread_start)
{
	/* Temporary until real backend startup owns the copied ClientSocket. */
	MyClientSocket = &thread_start->client_sock;

	conn_timing.socket_create = thread_start->startup_data.socket_created;
	conn_timing.fork_start = thread_start->startup_data.fork_started;
	conn_timing.fork_end = GetCurrentTimestamp();

	BackendMainWithStartupData(&thread_start->startup_data,
							   &thread_start->client_sock,
							   BACKEND_STARTUP_THREAD);
	pg_unreachable();
}

static void
backend_thread_run_worker(BackendThreadStart *thread_start)
{
	ereport(DEBUG1,
			(errmsg_internal("starting %s thread carrier",
							 PostmasterChildName(thread_start->child_type))));

	/*
	 * Thread-compatible background workers publish their postmaster-visible
	 * startup only after
	 * ThreadedBackendStartupComplete(), so dynamic waiters cannot terminate
	 * them while InitProcess(), BaseInit(), or function lookup are still in
	 * progress.  The autovacuum launcher performs backend initialization
	 * before entering its no-database launcher loop, while autovacuum workers
	 * publish their worker slot before connecting to the selected database and
	 * running table work.  The slot sync worker publishes startup completion
	 * after connecting to the local database and before connecting to the
	 * primary.  The startup process,
	 * archiver, WAL receiver, and WAL summarizer follow the auxiliary-process
	 * common startup path, publish their wakeup/progress state in shared
	 * memory, and keep their per-loop work state backend-local, so they can
	 * start without a serialized startup section.
	 */
	if (thread_start->child_type == B_BG_WORKER)
		child_process_kinds[thread_start->child_type].main_fn(&thread_start->bgworker_startup_data,
															  sizeof(BackgroundWorker));
	else
		child_process_kinds[thread_start->child_type].main_fn(NULL, 0);
	pg_unreachable();
}

static BackendThreadStart *
backend_thread_current_start(void)
{
	return (BackendThreadStart *) backend_thread_current_publication();
}

static BackendThreadPublication *
backend_thread_current_publication(void)
{
	return (BackendThreadPublication *) *PgCurrentBackendThreadStartRef();
}

static void
backend_thread_set_current_start(BackendThreadStart *thread_start)
{
	*PgCurrentBackendThreadStartRef() = thread_start;
}

static void
backend_thread_wait_until_registered(BackendThreadStart *thread_start)
{
	while (pg_atomic_read_u32(&thread_start->launch_registered) == 0)
		pg_usleep(1000L);
}

static void
backend_thread_init_random_state(void)
{
	if (unlikely(!pg_prng_strong_seed(&pg_global_prng_state)))
	{
		uint64		rseed;

		rseed = ((uint64) MyProcPid) ^
			((uint64) MyStartTimestamp << 12) ^
			((uint64) MyStartTimestamp >> 20) ^
			((uint64) PgCurrentBackendId() << 32);

		pg_prng_seed(&pg_global_prng_state, rseed);
	}
}

static void
backend_thread_clear_deleted_retained_memory_contexts(void)
{
	if (CurrentPgExecution == NULL)
		return;

	CurrentPgExecution->memory_contexts.error_context = NULL;
	CurrentPgExecution->memory_contexts.current_context = NULL;
}

static void
backend_thread_free_deleted_retained_memory_contexts(void)
{
	if (CurrentPgBackend != NULL)
		AllocSetFreeContextFreelists(CurrentPgBackend->memory_manager.context_freelists,
									 PG_BACKEND_ALLOCSET_NUM_FREELISTS);
}

static void
backend_thread_maybe_trim_reclaimed_memory(Size reclaimed)
{
#if defined(__GLIBC__)
	bool		trim_now = false;
	int			rc;

	if (reclaimed == 0)
		return;

	rc = pthread_mutex_lock(&backend_thread_malloc_trim_mutex);
	if (rc != 0)
	{
		errno = rc;
		elog(FATAL, "could not lock backend malloc trim state: %m");
	}

	backend_thread_malloc_trim_pending += reclaimed;
	if (backend_thread_malloc_trim_pending < reclaimed)
		backend_thread_malloc_trim_pending =
			BACKEND_THREAD_MALLOC_TRIM_THRESHOLD;

	if (backend_thread_malloc_trim_pending >=
		BACKEND_THREAD_MALLOC_TRIM_THRESHOLD)
	{
		backend_thread_malloc_trim_pending = 0;
		trim_now = true;
	}

	rc = pthread_mutex_unlock(&backend_thread_malloc_trim_mutex);
	if (rc != 0)
	{
		errno = rc;
		elog(FATAL, "could not unlock backend malloc trim state: %m");
	}

	if (trim_now)
		(void) malloc_trim(0);
#else
	(void) reclaimed;
#endif
}

void
ThreadedBackendStartupComplete(void)
{
	BackendThreadPublication *publication = backend_thread_current_publication();

	if (publication == NULL)
		return;

	PostmasterChildPublishLogicalStartupComplete(publication->pmchild,
												 publication->postmaster_latch);
}

/*
 * Reap a fiber-backed worker that was launched but whose fiber was never
 * scheduled to run.  Called from the postmaster when the autovacuum launcher
 * cancels a worker whose start it timed out on (its worker-start-timeout).
 *
 * The postmaster optimistically publishes a fiber PMChild the moment
 * it hands a worker to the carrier, on the assumption -- true for a forked
 * process, which the OS always eventually schedules -- that the child will run
 * and reap itself.  A fiber can break that assumption: a cross-thread wake to
 * an idle io_uring carrier loop can be missed in the current libxtc, so a
 * worker fiber can sit un-scheduled indefinitely.  If the launcher's
 * start-timeout then cancels the worker (reclaiming its shmem WorkerInfo), the
 * orphaned PMChild is never reconciled with a published exit and
 * PM_WAIT_BACKENDS wedges at fast stop.
 *
 * The launcher-cancel is the authoritative "this worker never started" signal:
 * it fires only while the worker still holds av_startingWorker under
 * AutovacuumLock, i.e. the worker fiber has not reached the point where it
 * claims its WorkerInfo (which is well after it would have set fiber_entered).
 * So a worker whose fiber_entered is still 0 genuinely never ran; publishing a
 * synthetic clean exit for it lets process_pm_fiber_exit() reap the
 * slot exactly as a self-exiting fiber would.  The exit_claimed exchange makes
 * the publish exactly-once: if the fiber does eventually run and reach
 * backend_thread_finish, it loses the claim and skips its own publish, so the
 * slot is never reaped twice.
 *
 * min_age_ms guards against reaping a worker the launcher just (re)launched:
 * after canceling a stuck worker the launcher immediately requests a fresh
 * one, so by the time this runs there can be TWO un-entered workers -- the
 * aged, genuinely-stuck one and a brand-new one.  The launcher-cancel caller
 * passes the worker-start-timeout so only the aged orphan is reaped; the
 * shutdown caller passes 0 because no new worker can launch once shutting
 * down.  Reaps at most one orphan per call; the caller loops if it wants to
 * drain several.
 *
 * Returns true if it reaped an orphan (the caller should re-run the postmaster
 * state machine).  Runs in the postmaster main thread only.
 */
bool
ReapOrphanedThreadedWorker(BackendType child_type, int min_age_ms)
{
	dlist_iter	iter;
	TimestampTz now = GetCurrentTimestamp();

	dlist_foreach(iter, &ActiveChildList)
	{
		PMChild    *pmchild = dlist_container(PMChild, elem, iter.cur);
		BackendThreadStart *thread_start;
		Latch	   *postmaster_latch;

		if (pmchild->bkend_type != child_type)
			continue;
		if (!PostmasterChildIsFiber(pmchild))
			continue;

		/*
		 * A fiber that runs to its end frees thread_start, so read it only
		 * under the PMChild lock, under which the fiber first forgets it
		 * (backend_thread_finish()).
		 */
		PostmasterChildLockPublication();
		thread_start = (BackendThreadStart *) pmchild->carrier_orphan_start;
		if (thread_start == NULL)
		{
			PostmasterChildUnlockPublication();
			continue;
		}

		/*
		 * Only an un-entered fiber is a genuine orphan.  A fiber that has
		 * started running owns its own exit publication; never touch its slot.
		 *
		 * Skip a worker that has not yet aged past min_age_ms -- it may be a
		 * healthy worker the launcher just launched whose fiber is about to
		 * run, not the stuck one we were told about.
		 *
		 * Finally claim the one-time slot ownership for this launch; if the
		 * fiber won the start race, it owns the slot.
		 */
		if (pg_atomic_read_u32(&thread_start->fiber_entered) != 0 ||
			(min_age_ms > 0 &&
			 !TimestampDifferenceExceeds(thread_start->launch_time, now,
										 min_age_ms)) ||
			pg_atomic_exchange_u32(&thread_start->start_claimed, 1) != 0)
		{
			PostmasterChildUnlockPublication();
			continue;
		}
		postmaster_latch = thread_start->publication.postmaster_latch;
		pmchild->carrier_orphan_start = NULL;
		PostmasterChildUnlockPublication();

		/*
		 * Publish a synthetic clean exit.  A fiber that lost the start claim
		 * leaves without freeing thread_start, so it leaks (an un-scheduled
		 * fiber leaks this one struct -- bounded and rare).
		 */
		ereport(DEBUG1,
				(errmsg_internal("reaping orphaned %s fiber (never scheduled) at child slot %d",
								 PostmasterChildName(child_type),
								 pmchild->child_slot)));
		PostmasterChildUnpublishLogicalBackend(pmchild);
		PostmasterChildPublishFiberExit(pmchild, 0, 0, 0, 0, postmaster_latch);
		return true;
	}

	return false;
}

static void
backend_thread_exit(int code)
{
	BackendThreadPublication *publication = backend_thread_current_publication();

	if (publication == NULL)
	{
		xtc_pg_backend_fiber_exit(backend_thread_exitstatus(code));
	}

	backend_thread_finish(code);
}

static void
backend_thread_finish(int code)
{
	BackendThreadStart *thread_start = backend_thread_current_start();
	PgBackendExitState *exit_state;
	MemoryContext retained_top_context;
	int			exitstatus;
	pid_t		exit_signal_pid;
	Size		top_memory_allocated = 0;
	Size		top_memory_accounted = 0;
	Size		top_memory_reclaimed = 0;

	Assert(thread_start != NULL);
	Assert(PostmasterChildIsFiber(thread_start->publication.pmchild));

	exit_state = PgCurrentBackendExitStateRef();
	retained_top_context = exit_state->retained_top_memory_context;
	top_memory_accounted = PgBackendConsumeRetainedTopMemoryAllocated();
	exitstatus = backend_thread_exitstatus(code);
	MyClientSocket = NULL;
	if (thread_start->client_sock.sock != PGINVALID_SOCKET)
	{
		closesocket(thread_start->client_sock.sock);
		thread_start->client_sock.sock = PGINVALID_SOCKET;
	}

	/*
	 * Claim the exclusive right to publish this fiber's PMChild exit.  The
	 * entry race with the launcher-cancel orphan reap
	 * (ReapOrphanedThreadedWorker) is already resolved earlier via start_claimed
	 * (backend_thread_run_worker): a fiber that reaches here WON that race and
	 * owns the slot, so this exit_claimed exchange always succeeds on the normal
	 * path.  It remains as a hard exactly-once guard.  A lost claim means the
	 * postmaster owns the reap: skip every PMChild access and do NOT free
	 * thread_start (the postmaster may still be mid-reap reading it); just leave
	 * the fiber.
	 */
	if (pg_atomic_exchange_u32(&thread_start->exit_claimed, 1) != 0)
	{
		ShutdownWaitEventSupport();
		backend_thread_set_current_start(NULL);
		xtc_pg_backend_fiber_exit(exitstatus);
		pg_unreachable();
	}

	/*
	 * Stop publishing the logical backend before the final exit handoff.  This
	 * keeps later signal routing from observing a backend pointer after the
	 * carrier has committed to teardown.  Retained TopMemoryContext accounting
	 * is kept as a postmaster-side regression probe; normal thread teardown
	 * must delete the saved root before publishing PMChild exit.  Remember the
	 * backend's signal id first: the postmaster reports and cleans up after
	 * the child under that id.
	 */
	exit_signal_pid = PostmasterChildSignalPid(thread_start->publication.pmchild);
	PostmasterChildUnpublishLogicalBackend(thread_start->publication.pmchild);
	if (retained_top_context != NULL)
	{
		/*
		 * PgBackendExitCleanup() has run the closed connection/session/backend
		 * and execution reset paths, including clearing the live execution
		 * memory-context slots.  At this point the exiting carrier owns the
		 * saved root context exclusively and can release it before publishing
		 * PMChild exit.  If this is wrong, teardown stress should expose a
		 * remaining cross-backend owner as a crash or corruption signature.
		 */
		top_memory_reclaimed = MemoryContextMemAllocated(retained_top_context,
														 true);
		MemoryContextDelete(retained_top_context);
		backend_thread_free_deleted_retained_memory_contexts();
		backend_thread_clear_deleted_retained_memory_contexts();
		if (top_memory_accounted < top_memory_reclaimed)
			top_memory_accounted = top_memory_reclaimed;
		backend_thread_maybe_trim_reclaimed_memory(top_memory_accounted);
		exit_state->retained_top_memory_context = NULL;
		top_memory_allocated = 0;
	}
	/*
	 * The postmaster's orphan reap reads thread_start, which this fiber is
	 * about to free, so take the pointer back under the lock the reap holds
	 * while it reads.
	 */
	PostmasterChildLockPublication();
	thread_start->publication.pmchild->carrier_orphan_start = NULL;
	PostmasterChildUnlockPublication();
	PostmasterChildPublishFiberExit(thread_start->publication.pmchild,
									exitstatus, exit_signal_pid,
									top_memory_allocated,
									top_memory_reclaimed,
									thread_start->publication.postmaster_latch);

	ShutdownWaitEventSupport();
	backend_thread_set_current_start(NULL);
	/* userdata borrows the carrier embedded in thread_start. */
	(void) xtc_proc_set_userdata(NULL);
	backend_thread_start_release(thread_start);
	xtc_pg_backend_fiber_exit(exitstatus);
}

static int
backend_thread_exitstatus(int code)
{
	if (code == 0)
		return 0;

#ifdef WIN32
	return code;
#else
	return code << 8;
#endif
}

/*
 * Start a new postmaster child process.
 *
 * The child process will be restored to roughly the same state whether
 * EXEC_BACKEND is used or not: it will be attached to shared memory if
 * appropriate, and fds and other resources that we've inherited from
 * postmaster that are not needed in a child process have been closed.
 *
 * 'child_slot' is the PMChildFlags array index reserved for the child
 * process.  'startup_data' is an optional contiguous chunk of data that is
 * passed to the child process.
 */
pid_t
postmaster_child_launch(BackendType child_type, int child_slot,
						void *startup_data, size_t startup_data_len,
						const ClientSocket *client_sock)
{
	pid_t		pid;

	Assert(IsPostmasterEnvironment && !IsUnderPostmaster);

	/* Capture time Postmaster initiates process creation for logging */
	if (IsExternalConnectionBackend(child_type))
		((BackendStartupData *) startup_data)->fork_started = GetCurrentTimestamp();

#ifdef EXEC_BACKEND
	pid = internal_forkexec(child_type, child_slot,
							startup_data, startup_data_len, client_sock);
	/* the child process will arrive in SubPostmasterMain */
#else							/* !EXEC_BACKEND */
	pid = fork_process();
	if (pid == 0)				/* child */
	{
		MyBackendType = child_type;

		/* Capture and transfer timings that may be needed for logging */
		if (IsExternalConnectionBackend(child_type))
		{
			conn_timing.socket_create =
				((BackendStartupData *) startup_data)->socket_created;
			conn_timing.fork_start =
				((BackendStartupData *) startup_data)->fork_started;
			conn_timing.fork_end = GetCurrentTimestamp();
		}

		/* Close the postmaster's sockets */
		ClosePostmasterPorts(child_type == B_LOGGER);

		/* Detangle from postmaster */
		InitPostmasterChild();

		/* Detach shared memory if not needed. */
		if (!child_process_kinds[child_type].shmem_attach)
		{
			dsm_detach_all();
			PGSharedMemoryDetach();
		}

		/*
		 * Enter the Main function with TopMemoryContext.  The startup data is
		 * allocated in PostmasterContext, so we cannot release it here yet.
		 * The Main function will do it after it's done handling the startup
		 * data.
		 */
		MemoryContextSwitchTo(TopMemoryContext);

		MyPMChildSlot = child_slot;
		if (client_sock)
		{
			MyClientSocket = palloc_object(ClientSocket);
			memcpy(MyClientSocket, client_sock, sizeof(ClientSocket));
		}

		/*
		 * Run the appropriate Main function
		 */
		child_process_kinds[child_type].main_fn(startup_data, startup_data_len);
		pg_unreachable();		/* main_fn never returns */
	}
#endif							/* EXEC_BACKEND */
	return pid;
}

#ifdef FORKEXEC_BACKEND
#ifndef WIN32

/*
 * internal_forkexec non-win32 implementation
 *
 * - writes out backend variables to the parameter file
 * - fork():s, and then exec():s the child process
 */
static pid_t
internal_forkexec(BackendType child_kind, int child_slot,
				  const void *startup_data, size_t startup_data_len, const ClientSocket *client_sock)
{
	static unsigned long tmpBackendFileNum = 0;
	pid_t		pid;
	char		tmpfilename[MAXPGPATH];
	size_t		paramsz;
	BackendParameters *param;
	FILE	   *fp;
	char	   *argv[4];
	char		forkav[MAXPGPATH];

	/*
	 * Use palloc0 to make sure padding bytes are initialized, to prevent
	 * Valgrind from complaining about writing uninitialized bytes to the
	 * file.  This isn't performance critical, and the win32 implementation
	 * initializes the padding bytes to zeros, so do it even when not using
	 * Valgrind.
	 */
	paramsz = SizeOfBackendParameters(startup_data_len);
	param = palloc0(paramsz);
	if (!save_backend_variables(param, child_slot, client_sock, startup_data, startup_data_len))
	{
		pfree(param);
		return -1;				/* log made by save_backend_variables */
	}

	/* Calculate name for temp file */
	snprintf(tmpfilename, MAXPGPATH, "%s/%s.backend_var.%d.%lu",
			 PG_TEMP_FILES_DIR, PG_TEMP_FILE_PREFIX,
			 MyProcPid, ++tmpBackendFileNum);

	/* Open file */
	fp = AllocateFile(tmpfilename, PG_BINARY_W);
	if (!fp)
	{
		/*
		 * As in OpenTemporaryFileInTablespace, try to make the temp-file
		 * directory, ignoring errors.
		 */
		(void) MakePGDirectory(PG_TEMP_FILES_DIR);

		fp = AllocateFile(tmpfilename, PG_BINARY_W);
		if (!fp)
		{
			ereport(LOG,
					(errcode_for_file_access(),
					 errmsg("could not create file \"%s\": %m",
							tmpfilename)));
			pfree(param);
			return -1;
		}
	}

	if (fwrite(param, paramsz, 1, fp) != 1)
	{
		ereport(LOG,
				(errcode_for_file_access(),
				 errmsg("could not write to file \"%s\": %m", tmpfilename)));
		FreeFile(fp);
		pfree(param);
		return -1;
	}
	pfree(param);

	/* Release file */
	if (FreeFile(fp))
	{
		ereport(LOG,
				(errcode_for_file_access(),
				 errmsg("could not write to file \"%s\": %m", tmpfilename)));
		return -1;
	}

	/* set up argv properly */
	argv[0] = "postgres";
	snprintf(forkav, MAXPGPATH, "--forkchild=%d", (int) child_kind);
	argv[1] = forkav;
	/* Insert temp file name after --forkchild argument */
	argv[2] = tmpfilename;
	argv[3] = NULL;

	/* Fire off execv in child */
	if ((pid = fork_process()) == 0)
	{
		if (execv(postgres_exec_path, argv) < 0)
		{
			ereport(LOG,
					(errmsg("could not execute server process \"%s\": %m",
							postgres_exec_path)));
			/*
			 * We're already in the child process here, can't return.  Do not
			 * flush copies of other sessions' streams, as exit() would.
			 */
			_exit(1);
		}
	}

	return pid;					/* Parent returns pid, or -1 on fork failure */
}
#else							/* WIN32 */

/*
 * internal_forkexec win32 implementation
 *
 * - starts backend using CreateProcess(), in suspended state
 * - writes out backend variables to the parameter file
 *	- during this, duplicates handles and sockets required for
 *	  inheritance into the new process
 * - resumes execution of the new process once the backend parameter
 *	 file is complete.
 */
static pid_t
internal_forkexec(BackendType child_kind, int child_slot,
				  const void *startup_data, size_t startup_data_len, const ClientSocket *client_sock)
{
	int			retry_count = 0;
	STARTUPINFO si;
	PROCESS_INFORMATION pi;
	char		cmdLine[MAXPGPATH * 2];
	HANDLE		paramHandle;
	BackendParameters *param;
	SECURITY_ATTRIBUTES sa;
	size_t		paramsz;
	char		paramHandleStr[32];
	int			l;

	paramsz = SizeOfBackendParameters(startup_data_len);

	/* Resume here if we need to retry */
retry:

	/* Set up shared memory for parameter passing */
	ZeroMemory(&sa, sizeof(sa));
	sa.nLength = sizeof(sa);
	sa.bInheritHandle = TRUE;
	paramHandle = CreateFileMapping(INVALID_HANDLE_VALUE,
									&sa,
									PAGE_READWRITE,
									0,
									paramsz,
									NULL);
	if (paramHandle == INVALID_HANDLE_VALUE)
	{
		ereport(LOG,
				(errmsg("could not create backend parameter file mapping: error code %lu",
						GetLastError())));
		return -1;
	}
	param = MapViewOfFile(paramHandle, FILE_MAP_WRITE, 0, 0, paramsz);
	if (!param)
	{
		ereport(LOG,
				(errmsg("could not map backend parameter memory: error code %lu",
						GetLastError())));
		CloseHandle(paramHandle);
		return -1;
	}

	/* Format the cmd line */
#ifdef _WIN64
	sprintf(paramHandleStr, "%llu", (LONG_PTR) paramHandle);
#else
	sprintf(paramHandleStr, "%lu", (DWORD) paramHandle);
#endif
	l = snprintf(cmdLine, sizeof(cmdLine) - 1, "\"%s\" --forkchild=%d %s",
				 postgres_exec_path, (int) child_kind, paramHandleStr);
	if (l >= sizeof(cmdLine))
	{
		ereport(LOG,
				(errmsg("subprocess command line too long")));
		UnmapViewOfFile(param);
		CloseHandle(paramHandle);
		return -1;
	}

	memset(&pi, 0, sizeof(pi));
	memset(&si, 0, sizeof(si));
	si.cb = sizeof(si);

	/*
	 * Create the subprocess in a suspended state. This will be resumed later,
	 * once we have written out the parameter file.
	 */
	if (!CreateProcess(NULL, cmdLine, NULL, NULL, TRUE, CREATE_SUSPENDED,
					   NULL, NULL, &si, &pi))
	{
		ereport(LOG,
				(errmsg("CreateProcess() call failed: %m (error code %lu)",
						GetLastError())));
		UnmapViewOfFile(param);
		CloseHandle(paramHandle);
		return -1;
	}

	if (!save_backend_variables(param, child_slot, client_sock,
								pi.hProcess, pi.dwProcessId,
								startup_data, startup_data_len))
	{
		/*
		 * log made by save_backend_variables, but we have to clean up the
		 * mess with the half-started process
		 */
		if (!TerminateProcess(pi.hProcess, 255))
			ereport(LOG,
					(errmsg_internal("could not terminate unstarted process: error code %lu",
									 GetLastError())));
		CloseHandle(pi.hProcess);
		CloseHandle(pi.hThread);
		UnmapViewOfFile(param);
		CloseHandle(paramHandle);
		return -1;				/* log made by save_backend_variables */
	}

	/* Drop the parameter shared memory that is now inherited to the backend */
	if (!UnmapViewOfFile(param))
		ereport(LOG,
				(errmsg("could not unmap view of backend parameter file: error code %lu",
						GetLastError())));
	if (!CloseHandle(paramHandle))
		ereport(LOG,
				(errmsg("could not close handle to backend parameter file: error code %lu",
						GetLastError())));

	/*
	 * Reserve the memory region used by our main shared memory segment before
	 * we resume the child process.  Normally this should succeed, but if ASLR
	 * is active then it might sometimes fail due to the stack or heap having
	 * gotten mapped into that range.  In that case, just terminate the
	 * process and retry.
	 */
	if (!pgwin32_ReserveSharedMemoryRegion(pi.hProcess))
	{
		/* pgwin32_ReserveSharedMemoryRegion already made a log entry */
		if (!TerminateProcess(pi.hProcess, 255))
			ereport(LOG,
					(errmsg_internal("could not terminate process that failed to reserve memory: error code %lu",
									 GetLastError())));
		CloseHandle(pi.hProcess);
		CloseHandle(pi.hThread);
		if (++retry_count < 100)
			goto retry;
		ereport(LOG,
				(errmsg("giving up after too many tries to reserve shared memory"),
				 errhint("This might be caused by ASLR or antivirus software.")));
		return -1;
	}

	/*
	 * Now that the backend variables are written out, we start the child
	 * thread so it can start initializing while we set up the rest of the
	 * parent state.
	 */
	if (ResumeThread(pi.hThread) == -1)
	{
		if (!TerminateProcess(pi.hProcess, 255))
		{
			ereport(LOG,
					(errmsg_internal("could not terminate unstartable process: error code %lu",
									 GetLastError())));
			CloseHandle(pi.hProcess);
			CloseHandle(pi.hThread);
			return -1;
		}
		CloseHandle(pi.hProcess);
		CloseHandle(pi.hThread);
		ereport(LOG,
				(errmsg_internal("could not resume thread of unstarted process: error code %lu",
								 GetLastError())));
		return -1;
	}

	/* Set up notification when the child process dies */
	pgwin32_register_deadchild_callback(pi.hProcess, pi.dwProcessId);

	/* Don't close pi.hProcess, it's owned by the deadchild callback now */

	CloseHandle(pi.hThread);

	return pi.dwProcessId;
}
#endif							/* WIN32 */

/*
 * SubPostmasterMain -- Get the fork/exec'd process into a state equivalent
 *			to what it would be if we'd simply forked on Unix, and then
 *			dispatch to the appropriate place.
 *
 * The first two command line arguments are expected to be "--forkchild=<kind>",
 * where <kind> indicates which process type we are to become, and
 * the name of a variables file that we can read to load data that would
 * have been inherited by fork() on Unix.
 */
void
SubPostmasterMain(int argc, char *argv[])
{
	void	   *startup_data;
	size_t		startup_data_len;
	char	   *child_kind;
	BackendType child_type;
	TimestampTz fork_end;

	/* In EXEC_BACKEND case we will not have inherited these settings */
	IsPostmasterEnvironment = true;
	whereToSendOutput = DestNone;

	/*
	 * This backend was started via fork()+exec(): it did not inherit the
	 * postmaster's address space and must re-attach shared memory / re-derive
	 * backend-local state.  Under a plain EXEC_BACKEND build every child is
	 * exec'd so this is redundant with PG_BACKEND_WAS_FORKEXECED being a
	 * constant true, but under USE_XTC_PROCESS_FALLBACK this flag is what
	 * distinguishes the exec'd process-fallback backend from normally-forked
	 * children.
	 */
	pg_backend_was_forkexeced = true;

	/*
	 * Capture the end of process creation for logging. We don't include the
	 * time spent copying data from shared memory and setting up the backend.
	 */
	fork_end = GetCurrentTimestamp();

	/* Setup essential subsystems (to ensure elog() behaves sanely) */
	InitializeGUCOptions();

	/* Check we got appropriate args */
	if (argc != 3)
		elog(FATAL, "invalid subpostmaster invocation");

	/*
	 * Parse the --forkchild argument to find our process type.  We rely with
	 * malice aforethought on atoi returning 0 (B_INVALID) on error.
	 */
	if (strncmp(argv[1], "--forkchild=", 12) != 0)
		elog(FATAL, "invalid subpostmaster invocation (--forkchild argument missing)");
	child_kind = argv[1] + 12;
	child_type = (BackendType) atoi(child_kind);
	if (child_type <= B_INVALID || child_type > BACKEND_NUM_TYPES - 1)
		elog(ERROR, "unknown child kind %s", child_kind);
	MyBackendType = child_type;

	/* Read in the variables file */
	read_backend_variables(argv[2], &startup_data, &startup_data_len);

	/* Close the postmaster's sockets (as soon as we know them) */
	ClosePostmasterPorts(child_type == B_LOGGER);

	/* Setup as postmaster child */
	InitPostmasterChild();

	/*
	 * If appropriate, physically re-attach to shared memory segment. We want
	 * to do this before going any further to ensure that we can attach at the
	 * same address the postmaster used.  On the other hand, if we choose not
	 * to re-attach, we may have other cleanup to do.
	 *
	 * If testing EXEC_BACKEND on Linux, you should run this as root before
	 * starting the postmaster:
	 *
	 * sysctl -w kernel.randomize_va_space=0
	 *
	 * This prevents using randomized stack and code addresses that cause the
	 * child process's memory map to be different from the parent's, making it
	 * sometimes impossible to attach to shared memory at the desired address.
	 * Return the setting to its old value (usually '1' or '2') when finished.
	 */
	if (child_process_kinds[child_type].shmem_attach)
		PGSharedMemoryReAttach();
	else
		PGSharedMemoryNoReAttach();

	/* Read in remaining GUC variables */
	read_nondefault_variables();

	/*
	 * A fork+exec'd child does not run SelectConfigFiles(), which is where the
	 * postmaster derives the absolute hba_file / ident_file paths (defaulting
	 * them to <configdir>/pg_hba.conf and pg_ident.conf) and installs them as
	 * PGC_S_OVERRIDE.  Those derived overrides are not reliably carried across
	 * the GUC-serialization boundary, so an exec'd child can arrive with
	 * hba_file/ident_file NULL and then fail in load_hba()/load_ident() trying
	 * to open "(null)".  Re-derive them here from the config directory the same
	 * way SelectConfigFiles() does.  (Under EXEC_BACKEND proper this is
	 * redundant but harmless: the values are already set, so the NULL checks
	 * below skip.)
	 */
	if (HbaFileName == NULL || IdentFileName == NULL)
	{
		char	   *configdir;

		configdir = make_absolute_path(ConfigFileName);
		if (configdir != NULL)
		{
			char	   *sep = last_dir_separator(configdir);

			if (sep != NULL)
				*sep = '\0';	/* strip the file name, keep the directory */
		}
		if (configdir == NULL || configdir[0] == '\0')
			configdir = DataDir;

		if (configdir != NULL)
		{
			if (HbaFileName == NULL)
			{
				char	   *fname = psprintf("%s/%s", configdir, "pg_hba.conf");

				SetConfigOption("hba_file", fname, PGC_POSTMASTER, PGC_S_OVERRIDE);
				pfree(fname);
			}
			if (IdentFileName == NULL)
			{
				char	   *fname = psprintf("%s/%s", configdir, "pg_ident.conf");

				SetConfigOption("ident_file", fname, PGC_POSTMASTER, PGC_S_OVERRIDE);
				pfree(fname);
			}
		}
	}

	/* Capture and transfer timings that may be needed for log_connections */
	if (IsExternalConnectionBackend(child_type))
	{
		conn_timing.socket_create =
			((BackendStartupData *) startup_data)->socket_created;
		conn_timing.fork_start =
			((BackendStartupData *) startup_data)->fork_started;
		conn_timing.fork_end = fork_end;
	}

	/*
	 * Check that the data directory looks valid, which will also check the
	 * privileges on the data directory and update our umask and file/group
	 * variables for creating files later.  Note: this should really be done
	 * before we create any files or directories.
	 */
	checkDataDir();

	/*
	 * (re-)read control file, as it contains config. The postmaster will
	 * already have read this, but this process doesn't know about that.
	 */
	LocalProcessControlFile(false);

	RegisterBuiltinShmemCallbacks();

	/*
	 * Reload any libraries that were preloaded by the postmaster.  Since we
	 * exec'd this process, those libraries didn't come along with us; but we
	 * should load them into all child processes to be consistent with the
	 * non-EXEC_BACKEND behavior.
	 */
	process_shared_preload_libraries();

	/* Restore basic shared memory pointers */
	if (UsedShmemSegAddr != NULL)
	{
		InitShmemAllocator(UsedShmemSegAddr);

		/*
		 * Re-apply the io_method remap in the exec'd child.
		 *
		 * The postmaster routes io_method=worker to the in-fiber "xtc" method
		 * (see PostmasterMain), and sizes/attaches shared memory as xtc (which
		 * has no worker submission queue).  That remap is a PGC_S_OVERRIDE
		 * runtime setting that does not survive serialization into a
		 * fork+exec'd child: the child's read_nondefault_variables() restores
		 * io_method=worker, so pgaio_method_ops would be the worker method and
		 * ShmemCallRequestCallbacks() would try to attach the AioWorkerSubmission
		 * Queue the parent never created.  Re-assert the remap here so the child's
		 * AIO method matches the parent's before any shmem attach.
		 */
		if (io_method == IOMETHOD_WORKER)
			SetConfigOption("io_method", "xtc", PGC_POSTMASTER, PGC_S_OVERRIDE);

		ShmemCallRequestCallbacks();
	}

	/*
	 * Run the appropriate Main function
	 */
	child_process_kinds[child_type].main_fn(startup_data, startup_data_len);
	pg_unreachable();			/* main_fn never returns */
}

#ifndef WIN32
#define write_inheritable_socket(dest, src, childpid) ((*(dest) = (src)), true)
#define read_inheritable_socket(dest, src) (*(dest) = *(src))
#else
static bool write_duplicated_handle(HANDLE *dest, HANDLE src, HANDLE child);
static bool write_inheritable_socket(InheritableSocket *dest, SOCKET src,
									 pid_t childPid);
static void read_inheritable_socket(SOCKET *dest, InheritableSocket *src);
#endif


/* Save critical backend variables into the BackendParameters struct */
static bool
save_backend_variables(BackendParameters *param,
					   int child_slot, const ClientSocket *client_sock,
#ifdef WIN32
					   HANDLE childProcess, pid_t childPid,
#endif
					   const void *startup_data, size_t startup_data_len)
{
	if (client_sock)
		memcpy(&param->client_sock, client_sock, sizeof(ClientSocket));
	else
		memset(&param->client_sock, 0, sizeof(ClientSocket));
	if (!write_inheritable_socket(&param->inh_sock,
								  client_sock ? client_sock->sock : PGINVALID_SOCKET,
								  childPid))
		return false;

	strlcpy(param->DataDir, DataDir, MAXPGPATH);

	param->saved_my_pmchild_slot = child_slot;

#ifdef WIN32
	param->ShmemProtectiveRegion = ShmemProtectiveRegion;
#endif
	param->UsedShmemSegID = UsedShmemSegID;
	param->UsedShmemSegAddr = UsedShmemSegAddr;

#ifdef USE_INJECTION_POINTS
	param->ActiveInjectionPoints = ActiveInjectionPoints;
#endif

	param->ProcGlobal = ProcGlobal;
	param->AuxiliaryProcs = AuxiliaryProcs;
	param->PreparedXactProcs = PreparedXactProcs;
	param->PMSignalState = PMSignalState;
	param->ProcSignal = ProcSignal;

	param->PostmasterPid = PostmasterPid;
	param->PgStartTime = PgStartTime;
	param->PgReloadTime = PgReloadTime;
	param->first_syslogger_file_time = first_syslogger_file_time;

	param->redirection_done = redirection_done;
	param->IsBinaryUpgrade = IsBinaryUpgrade;
	param->saved_query_id_enabled = query_id_enabled;
	param->max_safe_fds = max_safe_fds;

	param->MaxBackends = MaxBackends;
	param->num_pmchild_slots = num_pmchild_slots;

	param->timing_tsc_frequency_khz = timing_tsc_frequency_khz;

#ifdef WIN32
	param->PostmasterHandle = PostmasterHandle;
	if (!write_duplicated_handle(&param->initial_signal_pipe,
								 pgwin32_create_signal_listener(childPid),
								 childProcess))
		return false;
#else
	memcpy(&param->postmaster_alive_fds, &postmaster_alive_fds,
		   sizeof(postmaster_alive_fds));
#endif

	memcpy(&param->syslogPipe, &syslogPipe, sizeof(syslogPipe));

	strlcpy(param->my_exec_path, my_exec_path, MAXPGPATH);

	strlcpy(param->pkglib_path, pkglib_path, MAXPGPATH);

	param->startup_data_len = startup_data_len;
	if (startup_data_len > 0)
		memcpy(param->startup_data, startup_data, startup_data_len);

	return true;
}

#ifdef WIN32
/*
 * Duplicate a handle for usage in a child process, and write the child
 * process instance of the handle to the parameter file.
 */
static bool
write_duplicated_handle(HANDLE *dest, HANDLE src, HANDLE childProcess)
{
	HANDLE		hChild = INVALID_HANDLE_VALUE;

	if (!DuplicateHandle(GetCurrentProcess(),
						 src,
						 childProcess,
						 &hChild,
						 0,
						 TRUE,
						 DUPLICATE_CLOSE_SOURCE | DUPLICATE_SAME_ACCESS))
	{
		ereport(LOG,
				(errmsg_internal("could not duplicate handle to be written to backend parameter file: error code %lu",
								 GetLastError())));
		return false;
	}

	*dest = hChild;
	return true;
}

/*
 * Duplicate a socket for usage in a child process, and write the resulting
 * structure to the parameter file.
 * This is required because a number of LSPs (Layered Service Providers) very
 * common on Windows (antivirus, firewalls, download managers etc) break
 * straight socket inheritance.
 */
static bool
write_inheritable_socket(InheritableSocket *dest, SOCKET src, pid_t childpid)
{
	dest->origsocket = src;
	if (src != 0 && src != PGINVALID_SOCKET)
	{
		/* Actual socket */
		if (WSADuplicateSocket(src, childpid, &dest->wsainfo) != 0)
		{
			ereport(LOG,
					(errmsg("could not duplicate socket %d for use in backend: error code %d",
							(int) src, WSAGetLastError())));
			return false;
		}
	}
	return true;
}

/*
 * Read a duplicate socket structure back, and get the socket descriptor.
 */
static void
read_inheritable_socket(SOCKET *dest, InheritableSocket *src)
{
	SOCKET		s;

	if (src->origsocket == PGINVALID_SOCKET || src->origsocket == 0)
	{
		/* Not a real socket! */
		*dest = src->origsocket;
	}
	else
	{
		/* Actual socket, so create from structure */
		s = WSASocket(FROM_PROTOCOL_INFO,
					  FROM_PROTOCOL_INFO,
					  FROM_PROTOCOL_INFO,
					  &src->wsainfo,
					  0,
					  0);
		if (s == INVALID_SOCKET)
		{
			write_stderr("could not create inherited socket: error code %d\n",
						 WSAGetLastError());
			exit(1);
		}
		*dest = s;

		/*
		 * To make sure we don't get two references to the same socket, close
		 * the original one. (This would happen when inheritance actually
		 * works..
		 */
		closesocket(src->origsocket);
	}
}
#endif

static void
read_backend_variables(char *id, void **startup_data, size_t *startup_data_len)
{
	BackendParameters param;

#ifndef WIN32
	/* Non-win32 implementation reads from file */
	FILE	   *fp;

	/* Open file */
	fp = AllocateFile(id, PG_BINARY_R);
	if (!fp)
	{
		write_stderr("could not open backend variables file \"%s\": %m\n", id);
		exit(1);
	}

	if (fread(&param, sizeof(param), 1, fp) != 1)
	{
		write_stderr("could not read from backend variables file \"%s\": %m\n", id);
		exit(1);
	}

	/* read startup data */
	*startup_data_len = param.startup_data_len;
	if (param.startup_data_len > 0)
	{
		*startup_data = palloc(*startup_data_len);
		if (fread(*startup_data, *startup_data_len, 1, fp) != 1)
		{
			write_stderr("could not read startup data from backend variables file \"%s\": %m\n",
						 id);
			exit(1);
		}
	}
	else
		*startup_data = NULL;

	/* Release file */
	FreeFile(fp);
	if (unlink(id) != 0)
	{
		write_stderr("could not remove file \"%s\": %m\n", id);
		exit(1);
	}
#else
	/* Win32 version uses mapped file */
	HANDLE		paramHandle;
	BackendParameters *paramp;

#ifdef _WIN64
	paramHandle = (HANDLE) _atoi64(id);
#else
	paramHandle = (HANDLE) atol(id);
#endif
	paramp = MapViewOfFile(paramHandle, FILE_MAP_READ, 0, 0, 0);
	if (!paramp)
	{
		write_stderr("could not map view of backend variables: error code %lu\n",
					 GetLastError());
		exit(1);
	}

	memcpy(&param, paramp, sizeof(BackendParameters));

	/* read startup data */
	*startup_data_len = param.startup_data_len;
	if (param.startup_data_len > 0)
	{
		*startup_data = palloc(paramp->startup_data_len);
		memcpy(*startup_data, paramp->startup_data, param.startup_data_len);
	}
	else
		*startup_data = NULL;

	if (!UnmapViewOfFile(paramp))
	{
		write_stderr("could not unmap view of backend variables: error code %lu\n",
					 GetLastError());
		exit(1);
	}

	if (!CloseHandle(paramHandle))
	{
		write_stderr("could not close handle to backend parameter variables: error code %lu\n",
					 GetLastError());
		exit(1);
	}
#endif

	restore_backend_variables(&param);
}

/* Restore critical backend variables from the BackendParameters struct */
static void
restore_backend_variables(BackendParameters *param)
{
	if (param->client_sock.sock != PGINVALID_SOCKET)
	{
		MyClientSocket = MemoryContextAlloc(TopMemoryContext, sizeof(ClientSocket));
		memcpy(MyClientSocket, &param->client_sock, sizeof(ClientSocket));
		read_inheritable_socket(&MyClientSocket->sock, &param->inh_sock);
	}

	SetDataDir(param->DataDir);

	MyPMChildSlot = param->saved_my_pmchild_slot;

#ifdef WIN32
	ShmemProtectiveRegion = param->ShmemProtectiveRegion;
#endif
	UsedShmemSegID = param->UsedShmemSegID;
	UsedShmemSegAddr = param->UsedShmemSegAddr;

#ifdef USE_INJECTION_POINTS
	ActiveInjectionPoints = param->ActiveInjectionPoints;
#endif

	ProcGlobal = param->ProcGlobal;
	AuxiliaryProcs = param->AuxiliaryProcs;
	PreparedXactProcs = param->PreparedXactProcs;
	PMSignalState = param->PMSignalState;
	ProcSignal = param->ProcSignal;

	PostmasterPid = param->PostmasterPid;
	PgStartTime = param->PgStartTime;
	PgReloadTime = param->PgReloadTime;
	first_syslogger_file_time = param->first_syslogger_file_time;

	redirection_done = param->redirection_done;
	IsBinaryUpgrade = param->IsBinaryUpgrade;
	query_id_enabled = param->saved_query_id_enabled;
	max_safe_fds = param->max_safe_fds;

	MaxBackends = param->MaxBackends;
	num_pmchild_slots = param->num_pmchild_slots;

	timing_tsc_frequency_khz = param->timing_tsc_frequency_khz;

	/* Re-run logic usually done by assign_timing_clock_source */
	pg_initialize_timing();
	pg_set_timing_clock_source(timing_clock_source);

#ifdef WIN32
	PostmasterHandle = param->PostmasterHandle;
	pgwin32_initial_signal_pipe = param->initial_signal_pipe;
#else
	memcpy(&postmaster_alive_fds, &param->postmaster_alive_fds,
		   sizeof(postmaster_alive_fds));
#endif

	memcpy(&syslogPipe, &param->syslogPipe, sizeof(syslogPipe));

	strlcpy(my_exec_path, param->my_exec_path, MAXPGPATH);

	strlcpy(pkglib_path, param->pkglib_path, MAXPGPATH);

	/*
	 * We need to restore fd.c's counts of externally-opened FDs; to avoid
	 * confusion, be sure to do this after restoring max_safe_fds.  (Note:
	 * BackendInitialize will handle this for (*client_sock)->sock.)
	 */
#ifndef WIN32
	if (postmaster_alive_fds[0] >= 0)
		ReserveExternalFD();
	if (postmaster_alive_fds[1] >= 0)
		ReserveExternalFD();
#endif
}

#endif							/* FORKEXEC_BACKEND */

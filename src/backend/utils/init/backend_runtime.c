/*-------------------------------------------------------------------------
 *
 * backend_runtime.c
 *	  The objects that hold the state of a backend, and pointers to the
 *	  current ones.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * src/backend/utils/init/backend_runtime.c
 *
 *-------------------------------------------------------------------------
 */
#define BACKEND_RUNTIME_NO_INLINE_BUCKET_ACCESSORS
#include "postgres.h"

#if defined(__GLIBC__)
#include <malloc.h>
#endif
#include <unistd.h>

#include "access/gin.h"
#include "access/parallel.h"
#include "access/session.h"
#include "access/syncscan.h"
#include "access/tableam.h"
#include "access/toast_compression.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xlogreader.h"
#include "archive/archive_module.h"
#include "catalog/binary_upgrade.h"
#include "catalog/storage.h"
#include "commands/async.h"
#include "commands/event_trigger.h"
#include "commands/extension.h"
#include "commands/explain_state.h"
#include "commands/prepare.h"
#include "commands/repack.h"
#include "commands/tablespace.h"
#include "commands/trigger.h"
#include "commands/vacuum.h"
#include "executor/spi.h"
#include "jit/jit.h"
#include "lib/dshash.h"
#include "libpq/libpq.h"
#include "libpq/crypt.h"
#include "miscadmin.h"
#include "nodes/queryjumble.h"
#include "optimizer/cost.h"
#include "optimizer/geqo.h"
#include "optimizer/optimizer.h"
#include "optimizer/paths.h"
#include "optimizer/planmain.h"
#include "parser/parser.h"
#include "parser/parse_expr.h"
#include "postmaster/pgarch.h"
#include "postmaster/interrupt.h"
#include "postmaster/pg_xtc_carrier.h"
#include "regex/regex.h"
#include "replication/logical.h"
#include "replication/reorderbuffer.h"
#include "replication/logicalworker.h"
#include "replication/slotsync.h"
#include "replication/walreceiver.h"
#include "storage/bufmgr.h"
#include "storage/buf_internals.h"
#include "storage/buffile.h"
#include "storage/copydir.h"
#include "storage/dsm.h"
#include "storage/fd.h"
#include "storage/latch.h"
#include "storage/large_object.h"
#include "storage/lock.h"
#include "storage/proc.h"
#include "storage/procsignal.h"
#include "storage/sinval.h"
#include "tsearch/ts_cache.h"
#include "utils/backend_runtime.h"
#include "backend_runtime_internal.h"
#include "utils/builtins.h"
#include "utils/bytea.h"
#include "utils/dsa.h"
#include "utils/elog.h"
#include "utils/float.h"
#include "utils/funccache.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/pgstat_internal.h"
#include "utils/plancache.h"
#include "utils/pg_locale.h"
#include "utils/ps_status.h"
#include "utils/resowner.h"
#include "utils/rls.h"
#include "utils/typcache.h"
#include "utils/xml.h"

PG_THREAD_LOCAL PgRuntimeCurrentBridge
			PgRuntimeCurrentBridgeState = {0};

#ifdef WIN32
PgRuntimeCurrentBridge *
PgRuntimeCurrentBridgeRef(void)
{
	return &PgRuntimeCurrentBridgeState;
}
#endif

static PgRuntime process_runtime;
static PgRuntime thread_runtime;
static bool thread_runtime_initialized = false;
static MemoryContext thread_runtime_server_guc_context = NULL;
static PgCarrier process_carrier = {
	.wait_event_signal_fd = -1,
	.wait_event_selfpipe_readfd = -1,
	.wait_event_selfpipe_writefd = -1
};
static PgBackend process_backend;
static PgSession process_session;
static PgConnection process_connection;
static PgExecution process_execution;

static MemoryContext PgRuntimeThreadServerGUCContext(void);
static char *PgRuntimeCopyThreadServerGUCString(char *current,
												const char *source);
static bool PgRuntimeThreadServerGUCStringIsOwned(char *value);
static void PgRuntimeCopyThreadServerGUCState(const PgRuntimeServerGUCState *source);
static void PgRuntimeRefreshThreadServerGUCState(void);
static void PgRuntimeConfigureThreadedAllocator(void);

PgBackendPgStatPendingState *PgCurrentBackendPgStatPendingState(void);
PgBackendInstrumentationState *PgCurrentBackendInstrumentationState(void);
PgBackendTransactionState *PgCurrentBackendTransactionState(void);
PgBackendPendingInterruptState *PgCurrentPendingInterrupts(void);
PgBackendInterruptHoldoffState *PgCurrentInterruptHoldoffs(void);

static void
PgRuntimeClearHotBucketPointers(void)
{
#define PG_RUNTIME_HOT_BUCKET(variable, type, owner, field) \
	do { \
		PgRuntimeCurrentBridgeState.variable##Slot = NULL; \
	} while (0);
#include "utils/backend_runtime_hot_buckets.def"
#undef PG_RUNTIME_HOT_BUCKET
}

static void
PgRuntimeLoadHotCurrentCells(void)
{
#define PG_RUNTIME_HOT_CELL(variable, owner, owner_type, type, field) \
	do { \
		PgRuntimeCurrentBridgeState.variable = \
			PgRuntimeCurrentBridgeState.owner != NULL ? \
			&PgRuntimeCurrentBridgeState.owner->field : NULL; \
	} while (0);
#include "utils/backend_runtime_hot_cells.def"
#undef PG_RUNTIME_HOT_CELL
}

static void
PgRuntimeClearHotCurrentCells(void)
{
#define PG_RUNTIME_HOT_CELL(variable, owner, owner_type, type, field) \
	do { \
		PgRuntimeCurrentBridgeState.variable = NULL; \
	} while (0);
#include "utils/backend_runtime_hot_cells.def"
#undef PG_RUNTIME_HOT_CELL
}

void
PgRuntimeReloadCurrentHotCells(void)
{
	PgRuntimeLoadHotCurrentCells();
}

static void
PgRuntimeClearHotFieldPointers(void)
{
#define PG_RUNTIME_HOT_FIELD(variable, owner, type, expr) \
	do { \
		PgRuntimeCurrentBridgeState.variable = NULL; \
	} while (0);
#include "utils/backend_runtime_hot_fields.def"
#undef PG_RUNTIME_HOT_FIELD
}

static void
PgRuntimeInstallHotBucketPointers(PgBackend *backend, PgSession *session,
								  PgConnection *connection,
								  PgExecution *execution)
{
	/*
	 * These pointers are only a cache of the current runtime work.  Anything
	 * that switches carrier work must call this again.
	 */
#define PG_RUNTIME_HOT_BUCKET(variable, type, owner, field) \
	do { \
		type	   *bucket = (owner != NULL) ? &owner->field : NULL; \
 \
		PgRuntimeCurrentBridgeState.variable##Slot = bucket; \
	} while (0);
#include "utils/backend_runtime_hot_buckets.def"
#undef PG_RUNTIME_HOT_BUCKET
}

static void
PgRuntimeInstallHotFieldPointers(void)
{
	/*
	 * Users of a slot do not check that it belongs to the current work, so
	 * anything that changes a CurrentPg* pointer must call this.
	 */
#define PG_RUNTIME_HOT_FIELD(variable, owner, type, expr) \
	do { \
		PgRuntimeCurrentBridgeState.variable = (expr); \
	} while (0);
#include "utils/backend_runtime_hot_fields.def"
#undef PG_RUNTIME_HOT_FIELD
}

static void
PgRuntimeRefreshCurrentWork(bool rebind_session_gucs)
{
	PgRuntimeLoadHotCurrentCells();
	PgRuntimeInstallHotBucketPointers(CurrentPgBackend, CurrentPgSession,
									  CurrentPgConnection,
									  CurrentPgExecution);
	PgRuntimeInstallHotFieldPointers();
	if (rebind_session_gucs && CurrentPgSession != NULL)
		RebindSessionGUCVariablePointers();
}

void
PgRuntimeAfterProcessingModeChange(ProcessingMode mode)
{
	/*
	 * Processing mode is part of the current-work contract.  In particular,
	 * bootstrap must not keep process-fast compatibility slots that were
	 * installed before Mode became BootstrapProcessing.
	 */
	PgRuntimeRefreshCurrentWork(false);
}

void
PgRuntimeSetCurrentWork(PgRuntime *runtime, PgCarrier *carrier,
						PgBackend *backend, PgSession *session,
						PgConnection *connection, PgExecution *execution,
						bool rebind_session_gucs)
{
	CurrentPgRuntime = runtime;
	CurrentPgCarrier = carrier;
	CurrentPgBackend = backend;
	CurrentPgSession = session;
	CurrentPgConnection = connection;
	CurrentPgExecution = execution;
	PgRuntimeRefreshCurrentWork(rebind_session_gucs);
}

/* See PgRuntimeRegisterWaitHooks(). */
#define MAX_WAIT_HOOKS 8
static struct
{
	PgRuntimeParkHook park;
	PgRuntimeResumeHook resume;
}			wait_hooks[MAX_WAIT_HOOKS];
static pg_atomic_uint32 num_wait_hooks;

/*
 * Save and restore the pointers to the current backend's state.
 *
 * The pointers are thread-local, and other backends run on the thread while a
 * fiber waits.  So code that parks a fiber saves them before the wait and
 * restores them after it.
 */
void
PgRuntimeSaveCurrentWork(PgCurrentWorkSnapshot *snap)
{
	Assert(snap != NULL);
	snap->runtime = CurrentPgRuntime;
	snap->carrier = CurrentPgCarrier;
	snap->backend = CurrentPgBackend;
	snap->session = CurrentPgSession;
	snap->connection = CurrentPgConnection;
	snap->execution = CurrentPgExecution;
	snap->resume = false;
	for (uint32 i = 0; i < pg_atomic_read_u32(&num_wait_hooks); i++)
	{
		if (wait_hooks[i].park != NULL && wait_hooks[i].park())
			snap->resume = true;
	}
}

/*
 * Restore what PgRuntimeSaveCurrentWork() saved.
 *
 * guc.c's pointers to the variables behind the settings need no attention
 * here, because the tables that hold them belong to the session as well.
 */
void
PgRuntimeRestoreCurrentWork(const PgCurrentWorkSnapshot *snap)
{
	Assert(snap != NULL);

	/*
	 * If no other backend ran on the thread meanwhile, which is usual with
	 * fewer backends than loops, everything is still in place.
	 */
	if (CurrentPgBackend == snap->backend &&
		CurrentPgSession == snap->session &&
		CurrentPgConnection == snap->connection &&
		CurrentPgExecution == snap->execution &&
		CurrentPgCarrier == snap->carrier &&
		CurrentPgRuntime == snap->runtime)
	{
		if (!snap->resume)
			return;
	}
	else
	{
		PgRuntimeSetCurrentWork(snap->runtime, snap->carrier, snap->backend,
								snap->session, snap->connection,
								snap->execution, false);
		pg_thread_locale_install();
	}

	for (uint32 i = 0; i < pg_atomic_read_u32(&num_wait_hooks); i++)
		wait_hooks[i].resume();
}

/*
 * Register hooks for the life of the process.  Registering a pair again does
 * nothing, and backends on different threads can do so at once.
 */
void
PgRuntimeRegisterWaitHooks(PgRuntimeParkHook park, PgRuntimeResumeHook resume)
{
	static pthread_mutex_t lock = PTHREAD_MUTEX_INITIALIZER;
	uint32		n;
	bool		found = false;

	pthread_mutex_lock(&lock);
	n = pg_atomic_read_u32(&num_wait_hooks);
	for (uint32 i = 0; i < n; i++)
	{
		if (wait_hooks[i].resume == resume)
			found = true;
	}
	if (!found && n < MAX_WAIT_HOOKS)
	{
		wait_hooks[n].park = park;
		wait_hooks[n].resume = resume;
		pg_write_barrier();
		pg_atomic_write_u32(&num_wait_hooks, n + 1);
	}
	pthread_mutex_unlock(&lock);

	if (!found && n >= MAX_WAIT_HOOKS)
		elog(ERROR, "too many wait hooks");
}

static void
PgRuntimeInitializeRuntimeObject(PgRuntime *runtime)
{
	Assert(runtime != NULL);

#define PG_RUNTIME_BUCKET(field, init, adopt, reset) \
	do { init; } while (0);
#include "backend_runtime_runtime_buckets.def"
#undef PG_RUNTIME_BUCKET
}



static void
PgCarrierInitializeRuntimeObject(PgCarrier *carrier)
{
	bool		is_under_postmaster;

	is_under_postmaster = carrier->is_under_postmaster;
	MemSet(carrier, 0, sizeof(*carrier));
	carrier->is_under_postmaster = is_under_postmaster;

#define PG_CARRIER_BUCKET(field, init, adopt, reset) \
	do { init; } while (0);
#include "backend_runtime_carrier_buckets.def"
#undef PG_CARRIER_BUCKET
}

void
PgRuntimeResetAfterFork(void)
{
	PgBackendResetDsmStateAfterFork();

	PgRuntimeSetCurrentWork(NULL, NULL, NULL, NULL, NULL, NULL, false);
	PgRuntimeClearHotBucketPointers();
	PgRuntimeClearHotCurrentCells();
	PgRuntimeClearHotFieldPointers();

	MemSet(&process_runtime, 0, sizeof(process_runtime));
	PgRuntimeInitializeRuntimeObject(&process_runtime);
	PgCarrierInitializeRuntimeObject(&process_carrier);
	PgBackendInitializeRuntimeObject(&process_backend, NULL, NULL, NULL,
									 NULL, NULL, B_INVALID, NULL);
	PgSessionInitializeRuntimeObject(&process_session, NULL, NULL, NULL);
	PgConnectionInitializeRuntimeObject(&process_connection, NULL, NULL,
										NULL);
	PgExecutionInitializeRuntimeObject(&process_execution, NULL, NULL, NULL);

	PgBackendResetEarlyFallbackAfterFork((int) getpid());
}

/*
 * Reset ONLY this OS thread's runtime thread-locals to the clean state a
 * freshly-spawned carrier pthread starts in, WITHOUT touching the process
 * singletons (process_runtime/backend/session/...) or MyProcPid, which are
 * shared with the postmaster thread and must not be disturbed.
 *
 * The dedicated backend_thread_entry() path assumes a brand-new thread: hot
 * current-cells in FALLBACK mode, no current work bound, and the early/
 * process fallback objects usable for the pre-MemoryContextInit timezone and
 * GUC accesses.  A pthread satisfies that by dying after one backend.  The
 * xtc carrier reuses one thread for many backend fibers, so the previous
 * fiber's thread-locals leak into the next one and its session-timezone /
 * GUC accesses fault (GUCMemoryContext resolved through a torn-down session).
 * Call this between fibers to restore the fresh-thread invariant.
 */
void
PgRuntimeResetThreadForNewBackend(void)
{
	PgRuntimeSetCurrentWork(NULL, NULL, NULL, NULL, NULL, NULL, false);
	PgRuntimeClearHotBucketPointers();
	PgRuntimeClearHotCurrentCells();
	PgRuntimeClearHotFieldPointers();
	PgSessionResetEarlyFallbackForNewBackend();
	/* Drop the locale of the fiber that last ran on this thread. */
	pg_thread_locale_install();
}

void
InitializePgProcessRuntime(void)
{
	BackendType backend_type = MyBackendType;

	/*
	 * Bootstrap and standalone startup can call InitProcess() before BaseInit()
	 * installs the process runtime.  Preserve the PGPROC/latch/wait-event
	 * storage that InitProcess() already made current.
	 */
	PGPROC	   *my_proc = MyProc;
	ProcNumber	my_proc_number = MyProcNumber;
	struct Latch *my_latch = MyLatch;
	uint32	   *my_wait_event_info = *PgCurrentMyWaitEventInfoRef();
	int			wait_event_signal_fd = process_carrier.wait_event_signal_fd;
	int			wait_event_selfpipe_readfd =
		process_carrier.wait_event_selfpipe_readfd;
	int			wait_event_selfpipe_writefd =
		process_carrier.wait_event_selfpipe_writefd;
	int			wait_event_selfpipe_owner_pid =
		process_carrier.wait_event_selfpipe_owner_pid;

	MemSet(&process_runtime, 0, sizeof(process_runtime));
	PgRuntimeInitializeRuntimeObject(&process_runtime);
	PgCarrierInitializeRuntimeObject(&process_carrier);

	/*
	 * InitPostmasterChild() and InitStandaloneProcess() initialize wait-event
	 * support before BaseInit() installs the process runtime.  Preserve those
	 * child-local descriptors here; PgRuntimeResetAfterFork() still clears any
	 * inherited postmaster descriptors before wait-event support is recreated.
	 */
	process_carrier.wait_event_signal_fd = wait_event_signal_fd;
	process_carrier.wait_event_selfpipe_readfd = wait_event_selfpipe_readfd;
	process_carrier.wait_event_selfpipe_writefd = wait_event_selfpipe_writefd;
	process_carrier.wait_event_selfpipe_owner_pid = wait_event_selfpipe_owner_pid;

	MemSet(&process_backend, 0, sizeof(process_backend));
	MemSet(&process_session, 0, sizeof(process_session));
	MemSet(&process_connection, 0, sizeof(process_connection));
	MemSet(&process_execution, 0, sizeof(process_execution));

	process_runtime.kind = PG_RUNTIME_PROCESS;
	process_runtime.extension_backend_model = PG_BACKEND_MODEL_PROCESS;
	PgRuntimeAdoptEarlyServerGUCState(&process_runtime);
	PgRuntimeAdoptEarlyExtensionModuleState(&process_runtime);

	process_carrier.kind = PG_CARRIER_PROCESS;
	process_carrier.runtime = &process_runtime;

	PgBackendInitializeRuntimeObject(&process_backend, &process_runtime,
									 &process_carrier, &process_session,
									 &process_connection, &process_execution,
									 backend_type, NULL);
	PgBackendAdoptEarlyState(&process_backend);
	process_backend.my_proc = my_proc;
	process_backend.my_proc_number = my_proc_number;
	process_backend.core.latch = my_latch;
	process_backend.wait_state.wait_event_info_ptr = my_wait_event_info;
	PgBackendSetInterruptLatch(&process_backend, process_backend.core.latch);
	PgBackendAdoptEarlyExitState(&process_backend.exit_state);

	PgSessionInitializeRuntimeObject(&process_session, &process_backend,
									 &process_connection, &process_execution);
	PgSessionAdoptEarlyState(&process_session);

	PgConnectionInitializeRuntimeObject(&process_connection, &process_backend,
										&process_session, NULL);
	PgConnectionAdoptEarlyState(&process_connection, NULL);

	PgExecutionInitializeRuntimeObject(&process_execution, &process_backend,
									   &process_session, &process_carrier);
	PgExecutionAdoptEarlyState(&process_execution);

	PgRuntimeSetCurrentWork(&process_runtime, &process_carrier,
							&process_backend, &process_session,
							&process_connection, &process_execution, true);

	if (MyProc != NULL && MyProc->backendId == 0)
		MyProc->backendId = process_backend.id;
}

static MemoryContext
PgRuntimeThreadServerGUCContext(void)
{
	MemoryContext parent;

	if (thread_runtime_server_guc_context != NULL)
		return thread_runtime_server_guc_context;

	parent = TopMemoryContext;
	Assert(parent != NULL);
	thread_runtime_server_guc_context =
		AllocSetContextCreate(parent,
							  "thread runtime server GUC state",
							  ALLOCSET_DEFAULT_SIZES);
	return thread_runtime_server_guc_context;
}

/*
 * The thread runtime is shared by many logical sessions.  Server GUC strings
 * must therefore live in address-space runtime memory, not in the
 * per-session GUC contexts that sessions repeatedly create and delete.
 */
static bool
PgRuntimeThreadServerGUCStringIsOwned(char *value)
{
	return value != NULL &&
		thread_runtime_server_guc_context != NULL &&
		GetMemoryChunkContext(value) == thread_runtime_server_guc_context;
}

static char *
PgRuntimeCopyThreadServerGUCString(char *current, const char *source)
{
	if (current != NULL && source != NULL && strcmp(current, source) == 0)
		return current;

	if (PgRuntimeThreadServerGUCStringIsOwned(current))
		pfree(current);

	if (source == NULL)
		return NULL;

	return MemoryContextStrdup(PgRuntimeThreadServerGUCContext(), source);
}

static void
PgRuntimeCopyThreadServerGUCState(const PgRuntimeServerGUCState *source)
{
	PgRuntimeServerGUCState *dest = &thread_runtime.server_guc;

	Assert(source != NULL);
	Assert(source->initialized);

	dest->initialized = true;
	dest->cluster_name_value =
		PgRuntimeCopyThreadServerGUCString(dest->cluster_name_value,
										   source->cluster_name_value);
	dest->config_file_name =
		PgRuntimeCopyThreadServerGUCString(dest->config_file_name,
										   source->config_file_name);
	dest->hba_file_name =
		PgRuntimeCopyThreadServerGUCString(dest->hba_file_name,
										   source->hba_file_name);
	dest->ident_file_name =
		PgRuntimeCopyThreadServerGUCString(dest->ident_file_name,
										   source->ident_file_name);
	dest->hosts_file_name =
		PgRuntimeCopyThreadServerGUCString(dest->hosts_file_name,
										   source->hosts_file_name);
	dest->external_pid_file_value =
		PgRuntimeCopyThreadServerGUCString(dest->external_pid_file_value,
										   source->external_pid_file_value);
}

static void
PgRuntimeRefreshThreadServerGUCState(void)
{
	PgRuntimeServerGUCState *early_server_guc;

	/*
	 * File-location server GUCs are postmaster-only.  Once the shared thread
	 * runtime has copied them into durable address-space memory, do not
	 * refresh them from early bootstrap fallback state that auxiliary threads
	 * may temporarily rebind while startup is still unwinding.
	 */
	if (PgRuntimeServerGUCStateHasConfigPaths(&thread_runtime.server_guc))
		return;

	early_server_guc = PgEarlyRuntimeServerGUCState();
	if (PgRuntimeServerGUCStateHasConfigPaths(early_server_guc))
		PgRuntimeCopyThreadServerGUCState(early_server_guc);
	else if (PgRuntimeServerGUCStateHasConfigPaths(&process_runtime.server_guc))
		PgRuntimeCopyThreadServerGUCState(&process_runtime.server_guc);
	else if (early_server_guc->initialized)
		PgRuntimeCopyThreadServerGUCState(early_server_guc);
	else if (process_runtime.server_guc.initialized)
		PgRuntimeCopyThreadServerGUCState(&process_runtime.server_guc);
	else if (!thread_runtime.server_guc.initialized)
		PgRuntimeInitializeServerGUCState(&thread_runtime.server_guc);
}

static void
PgRuntimeConfigureThreadedAllocator(void)
{
#if defined(__GLIBC__)
	/*
	 * Limit the number of malloc arenas to one per loop.  glibc's default of
	 * eight per CPU keeps too much freed memory, while with fewer than one
	 * per loop, the threads wait for each other's arena lock.  (With 8 loops,
	 * one arena gave 197k tps and 64 gave 265k.)
	 * backend_thread_maybe_trim_reclaimed_memory() returns freed memory when
	 * a backend exits.  A setting in the environment takes precedence.
	 */
	if (getenv("MALLOC_ARENA_MAX") == NULL)
	{
		int			arena_max = 4;

		arena_max = Max(arena_max, xtc_pg_carrier_loop_count());
		(void) mallopt(M_ARENA_MAX, arena_max);
	}

	/*
	 * Do not let glibc use mmap for large allocations, and let it keep up to
	 * 64 MB of freed memory.  By default, it maps and unmaps memory for every
	 * large block, and in a process with many threads those calls wait for
	 * each other.  (On 192 cores, that made a CPU-bound query 18 times
	 * slower.)  Settings in the environment take precedence.
	 */
	if (getenv("MALLOC_MMAP_MAX_") == NULL)
		(void) mallopt(M_MMAP_MAX, 0);
	if (getenv("MALLOC_TRIM_THRESHOLD_") == NULL)
		(void) mallopt(M_TRIM_THRESHOLD, 64 * 1024 * 1024);
	if (getenv("MALLOC_TOP_PAD_") == NULL)
		(void) mallopt(M_TOP_PAD, 0);
#endif
}

void
InitializePgThreadRuntime(PgBackendExitContinuation exit_backend)
{
	if (!thread_runtime_initialized)
	{
		PgRuntimeConfigureThreadedAllocator();

		MemSet(&thread_runtime, 0, sizeof(thread_runtime));
		PgRuntimeInitializeRuntimeObject(&thread_runtime);

		thread_runtime.kind = PG_RUNTIME_THREAD_PER_SESSION;
		thread_runtime.extension_backend_model =
			PG_BACKEND_MODEL_THREAD_SAFE;
		/*
		 * Carry the early-runtime extension-module state into thread_runtime.
		 * shared_preload_libraries modules registered runtime-scoped private
		 * state (e.g. pg_stat_statements' shmem pointers) under CurrentPgRuntime
		 * == NULL, so it landed in early_runtime_extension_modules; the
		 * postmaster never ran InitializePgProcessRuntime, so
		 * process_runtime.extension_modules is empty here.  Copy from early (not
		 * from the empty process_runtime, and not a move -- a forked
		 * process-fallback backend rebuilds its own early state after fork+exec
		 * (it does not COW-inherit this postmaster's), so copy-vs-move here has
		 * no effect on it; we copy because it is idempotent and nothing else in
		 * the postmaster consumes early).  Without this, such state is stranded in early and invisible to
		 * carrier sessions under mt=on.
		 */
		PgRuntimeCopyEarlyExtensionModuleState(&thread_runtime);
		PgRuntimeEnsureExtensionModuleMemoryContext(&thread_runtime.extension_modules);
		PgBackendInitializeIdCounter();
		thread_runtime_initialized = true;
	}

	PgRuntimeRefreshThreadServerGUCState();
	thread_runtime.exit_backend = exit_backend;
}

void
InitializePgThreadBackendRuntimeState(PgThreadBackendRuntimeState *state,
									  BackendType backend_type,
									  struct Port *port,
									  struct Latch *interrupt_latch)
{
	PgThreadBackendLogicalState *logical;
	PgExecution *scheduler_execution;
	bool		static_guc_defaults;

	Assert(state != NULL);
	Assert(thread_runtime_initialized);

	MemSet(state, 0, sizeof(*state));
	logical = &state->logical;

	PgCarrierInitializeRuntimeObject(&state->carrier);
	scheduler_execution = malloc(sizeof(PgExecution));
	if (scheduler_execution == NULL)
		elog(FATAL, "out of memory allocating carrier scheduler execution state");
	MemSet(scheduler_execution, 0, sizeof(PgExecution));
	PgExecutionInitializeRuntimeObject(scheduler_execution, NULL, NULL,
									   &state->carrier);
	state->carrier.kind = PG_CARRIER_THREAD;
	state->carrier.runtime = &thread_runtime;
	state->carrier.scheduler_execution = scheduler_execution;

	PgBackendInitializeRuntimeObject(&logical->backend, &thread_runtime,
									 &state->carrier, &logical->session,
									 &logical->connection, &logical->execution,
									 backend_type, interrupt_latch);
	static_guc_defaults =
		PgSessionSetStaticGUCDefaultsForInitialization(true);
	PgSessionInitializeRuntimeObject(&logical->session, &logical->backend,
									 &logical->connection, &logical->execution);
	(void) PgSessionSetStaticGUCDefaultsForInitialization(static_guc_defaults);
	PgConnectionInitializeRuntimeObject(&logical->connection, &logical->backend,
										&logical->session, port);
	PgExecutionInitializeRuntimeObject(&logical->execution, &logical->backend,
									   &logical->session, &state->carrier);
}

/*
 * Make a new backend's own state current, before it initializes any of it.
 *
 * Until a backend's state is current, the accessors use a fallback that
 * belongs to the thread.  Startup can wait for a lock, and another backend
 * that starts on the thread meanwhile would overwrite the fallback.
 *
 * InstallPgThreadBackendRuntimeState() notices that this has been done, and
 * then does not copy the fallback into the backend's state.
 */
void
PreInstallPgThreadBackendRuntimeState(PgThreadBackendRuntimeState *state)
{
	PgThreadBackendLogicalState *logical;

	Assert(state != NULL);

	logical = &state->logical;
	PgRuntimeSetCurrentWork(&thread_runtime, &state->carrier,
							&logical->backend, &logical->session,
							&logical->connection, &logical->execution, true);
}

void
InstallPgThreadBackendRuntimeState(PgThreadBackendRuntimeState *state)
{
	PgThreadBackendLogicalState *logical;
	PgExecution *scheduler_execution;
	bool		pre_installed;

	Assert(state != NULL);

	logical = &state->logical;

	/*
	 * If PreInstallPgThreadBackendRuntimeState() already made these logical
	 * roots current, the startup window populated them directly (per-fiber),
	 * not the shared thread-local fallback.  Re-running the adopt copy would
	 * overwrite that live state with the unused fallback, so skip it; the
	 * roots are already current.  Otherwise fall through to the original
	 * populate-fallback-then-adopt path.
	 */
	pre_installed = (CurrentPgExecution == &logical->execution &&
					 CurrentPgSession == &logical->session &&
					 CurrentPgBackend == &logical->backend);

	if (!pre_installed)
	{
		PgBackendAdoptEarlyState(&logical->backend);
		PgSessionAdoptEarlyState(&logical->session);
		PgConnectionAdoptEarlyState(&logical->connection,
									logical->connection.identity.port);
		PgExecutionAdoptEarlyState(&logical->execution);
		PgRuntimeSetCurrentWork(&thread_runtime, &state->carrier,
								&logical->backend, &logical->session,
								&logical->connection, &logical->execution, true);
	}
	scheduler_execution = state->carrier.scheduler_execution;
	if (scheduler_execution != NULL &&
		scheduler_execution->memory_contexts.top_context == NULL)
	{
		scheduler_execution->memory_contexts.top_context =
			logical->execution.memory_contexts.top_context;
		scheduler_execution->memory_contexts.current_context =
			logical->execution.memory_contexts.current_context != NULL ?
			logical->execution.memory_contexts.current_context :
			logical->execution.memory_contexts.top_context;
		scheduler_execution->memory_contexts.error_context =
			logical->execution.memory_contexts.error_context;
		scheduler_execution->resource_owners.current_owner =
			logical->execution.resource_owners.current_owner;
		scheduler_execution->resource_owners.resource_owner_context =
			logical->execution.resource_owners.resource_owner_context;
	}
	InitializeThreadedSessionRequiredGUCOptions();
}

void
PgSetCurrentCarrier(PgCarrier *carrier)
{
	CurrentPgCarrier = carrier;
	PgRuntimeRefreshCurrentWork(false);
}

void
PgSetCurrentSession(PgSession *session)
{
	CurrentPgSession = session;
	PgRuntimeRefreshCurrentWork(false);
}

PgSession *
PgProcessSessionState(void)
{
	return &process_session;
}


void **
PgCurrentBackendThreadStartRef(void)
{
	if (CurrentPgCarrier != NULL)
		return &CurrentPgCarrier->backend_thread_start;

	return &process_carrier.backend_thread_start;
}

bool *
PgCurrentIsUnderPostmasterRef(void)
{
	return &PgCurrentCarrierState()->is_under_postmaster;
}

PgCarrier *
PgCurrentCarrierState(void)
{
	if (CurrentPgCarrier == NULL)
		return &process_carrier;

	return CurrentPgCarrier;
}

bool
PgRuntimeKindIsThreadBacked(PgRuntimeKind kind)
{
	return kind == PG_RUNTIME_THREAD_PER_SESSION;
}

bool
PgRuntimeIsThreadBacked(PgRuntime *runtime)
{
	return runtime != NULL &&
		PgRuntimeKindIsThreadBacked(runtime->kind);
}

PgBackendLaunchModel
PgRuntimeGetBackendLaunchModel(BackendType backend_type)
{
	if (PgRuntimeShouldThreadBackend(backend_type))
		return PG_BACKEND_LAUNCH_THREAD;

	return PG_BACKEND_LAUNCH_PROCESS;
}

bool
PgRuntimeShouldThreadBackend(BackendType backend_type)
{
	/*
	 * Every child type the threaded postmaster starts runs on the carrier,
	 * except the syslogger, which stays a process so it outlives a crash.
	 */
	return backend_type == B_BACKEND ||

	/*
	 * A dead-end backend must be threadable too, or the postmaster cannot
	 * refuse a connection at all once any carrier exists: AllocDeadEndChild()
	 * produces a B_DEAD_END_BACKEND, postmaster_child_launch_carrier() finds no
	 * carrier for it, falls through to the fork-without-exec path, and that path
	 * is (correctly) refused with ENOSYS -- so the client gets "could not fork
	 * new process for connection" instead of "sorry, too many clients already",
	 * and EVERY subsequent connection fails the same way while the server stays
	 * up.  Observed on a 32-core box under pgbench -c 64.
	 *
	 * It is trivially safe as a fiber: a dead-end child only reports its
	 * canAcceptConnections reason and exits.  It ereport(FATAL)s inside
	 * BackendInitialize(), i.e. BEFORE InitProcess(), so it never creates a
	 * PGPROC, never attaches shared memory, and never takes an LWLock.
	 */
		backend_type == B_DEAD_END_BACKEND ||
		backend_type == B_ARCHIVER ||
		backend_type == B_AUTOVAC_LAUNCHER ||
		backend_type == B_AUTOVAC_WORKER ||
		backend_type == B_BG_WRITER ||
		backend_type == B_CHECKPOINTER ||
		backend_type == B_STARTUP ||
		backend_type == B_WAL_RECEIVER ||
		backend_type == B_SLOTSYNC_WORKER ||
		backend_type == B_WAL_WRITER ||
		backend_type == B_WAL_SUMMARIZER;
}

PgBackendModel
PgRuntimeGetExtensionBackendModel(void)
{
	if (CurrentPgRuntime == NULL)
		return PG_BACKEND_MODEL_PROCESS;

	return CurrentPgRuntime->extension_backend_model;
}

void
PgRuntimeSetExtensionBackendModel(PgBackendModel backend_model)
{
	if (backend_model < PG_BACKEND_MODEL_PROCESS ||
		backend_model > PG_BACKEND_MODEL_THREAD_SAFE)
		elog(ERROR, "invalid backend model: %d", backend_model);

	if (CurrentPgRuntime == NULL)
		return;

	check_loaded_modules_backend_model(backend_model);
	CurrentPgRuntime->extension_backend_model = backend_model;
}

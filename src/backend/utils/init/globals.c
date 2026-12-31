/*-------------------------------------------------------------------------
 *
 * globals.c
 *	  global variable declarations
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/utils/init/globals.c
 *
 * NOTES
 *	  Globals used all over the place should be declared here and not
 *	  in other modules.
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "common/file_perm.h"
#include "libpq/libpq-be.h"
#include "libpq/pqcomm.h"
#include "miscadmin.h"
#include "postmaster/postmaster.h"
#include "storage/procnumber.h"
#include "storage/procsignal.h"

/*
 * DataDir is the absolute path to the top level of the PGDATA directory tree.
 * Except during early startup, this is also the server's working directory;
 * most code therefore can simply use relative paths and not reference DataDir
 * explicitly.
 */
char	   *DataDir = NULL;

/*
 * Mode of the data directory.  The default is 0700 but it may be changed in
 * checkDataDir() to 0750 if the data directory actually has that mode.
 */
int			data_directory_mode = PG_DIR_MODE_OWNER;

char		my_exec_path[MAXPGPATH];	/* full path to my executable */
char		pkglib_path[MAXPGPATH]; /* full path to lib directory */

#ifdef FORKEXEC_BACKEND
char		postgres_exec_path[MAXPGPATH];	/* full path to backend */

/* note: currently this is not valid in backend processes */
#endif

pid_t		PostmasterPid = 0;

/*
 * IsPostmasterEnvironment is true in a postmaster process and any postmaster
 * child process; it is false in a standalone process (bootstrap or
 * standalone backend).  IsUnderPostmaster is true in postmaster child
 * processes.  Note that "child process" includes all children, not only
 * regular backends.  These should be set correctly as early as possible
 * in the execution of a process, so that error handling will do the right
 * things if an error should occur during process initialization.
 *
 * These are initialized for the bootstrap/standalone case.
 */
bool		IsPostmasterEnvironment = false;
bool		IsBinaryUpgrade = false;

bool		enableFsync = true;

/*
 * Primary determinants of sizes of shared-memory structures.
 *
 * MaxBackends is computed by PostmasterMain after modules have had a chance to
 * register background workers.
 */
int			NBuffers = 16384;
int			MaxConnections = 100;
int			max_worker_processes = 8;
int			autovacuum_max_parallel_workers = 0;
int			MaxBackends = 0;
bool multithreaded = true;
bool xtc_force_process_fallback = false;

/* Carrier loop count (0 = one per allowed CPU) and per-loop CPU pinning. */
int carrier_loops = 0;
bool carrier_cpu_pinning = true;

/*
 * True in a backend that was started via fork()+exec() (arriving through
 * SubPostmasterMain) and therefore did NOT inherit the postmaster's address
 * space -- it must re-attach shared memory / re-derive backend-local state.
 * Under a plain EXEC_BACKEND build every child is exec'd, so this is always
 * true there (see the PG_BACKEND_WAS_FORKEXECED macro in miscadmin.h).  Under
 * USE_XTC_PROCESS_FALLBACK only the process-fallback backend is exec'd, so the
 * flag distinguishes it from normally-forked children (aux procs, carriers'
 * host), which DO inherit and must NOT re-attach.
 */
bool pg_backend_was_forkexeced = false;

/* configurable SLRU buffer sizes */
int			commit_timestamp_buffers = 0;
int			multixact_member_buffers = 32;
int			multixact_offset_buffers = 16;
int			notify_buffers = 16;
int			serializable_buffers = 32;
int			subtransaction_buffers = 0;
int			transaction_buffers = 0;

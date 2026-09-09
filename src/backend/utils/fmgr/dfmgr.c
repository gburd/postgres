/*-------------------------------------------------------------------------
 *
 * dfmgr.c
 *	  Dynamic function manager code.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/utils/fmgr/dfmgr.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <sys/stat.h>

#ifndef WIN32
#include <dlfcn.h>
#include <pthread.h>
#ifdef USE_XTC_CARRIER
#include "xtc_sync.h"			/* xtc_amutex_* -- fiber-aware dfmgr critical section */
#include "postmaster/pg_xtc_carrier.h"	/* XtcPgVerifyCurrentWorkIsSelf */
#endif
#endif							/* !WIN32 */

#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "storage/shmem.h"
#include "utils/backend_runtime.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"


/* signature for PostgreSQL-specific library init function */
typedef void (*PG_init_t) (void);

/* hashtable entry for rendezvous variables */
typedef struct
{
	char		varName[NAMEDATALEN];	/* hash key (must be first) */
	void	   *varValue;
} rendezvousHashEntry;

/*
 * List of dynamically loaded files (kept in malloc'd memory).
 *
 * Note: "typedef struct DynamicFileList DynamicFileList" appears in fmgr.h.
 */
struct DynamicFileList
{
	DynamicFileList *next;		/* List link */
	dev_t		device;			/* Device file is on */
#ifndef WIN32					/* ensures we never again depend on this under
								 * win32 */
	ino_t		inode;			/* Inode number of file */
#endif
	void	   *handle;			/* a handle for pg_dl* functions */
	const Pg_magic_struct *magic;	/* Location of module's magic block */
	bool		preloaded;		/* loaded by shared_preload_libraries */
	char		filename[FLEXIBLE_ARRAY_MEMBER];	/* Full pathname of file */
};

static PG_GLOBAL_RUNTIME DynamicFileList *file_list = NULL;
static PG_GLOBAL_RUNTIME DynamicFileList *file_tail = NULL;

/*
 * dfmgr's write path (internal_load_library(): file_list/file_tail link-in,
 * plus find_rendezvous_variable()'s lazy hash creation and hash_search(...,
 * HASH_ENTER) below) mutates runtime-global state with no other locking.  In
 * process mode this is safe (one process, one caller).  Under multithreaded
 * carriers, several carrier OS threads share ONE address space and can each
 * call load_external_function()/load_file() concurrently (e.g. two sessions
 * on separate carriers independently first-referencing the same C function or
 * LOADing the same library) -- a genuine data race on the file_list linked
 * list and the rendezvous hash's dynahash internals (hash_create() is not
 * safe for concurrent first-creation into the same HTAB* slot; hash_search()
 * HASH_ENTER on a non-partitioned, non-shared HTAB has no internal locking at
 * all, see dynahash.c).
 *
 * Serialize with the same fiber-aware critical section pattern already used
 * for the threaded GUC and reloptions critical sections (guc.c, reloptions.c).
 * This MUST be fiber-aware, not a raw pthread_mutex_lock: internal_load_library
 * calls call_module_init_function(), which runs the loaded module's arbitrary
 * _PG_init(), and essentially every real extension's _PG_init() calls
 * DefineCustomXXXVariable()/MarkGUCPrefixReserved(), which take the threaded
 * GUC critical section.  Under USE_XTC_CARRIER that GUC lock is a fiber-aware
 * xtc_amutex that PARKS (yields the carrier loop) on contention rather than
 * blocking the OS thread.  If dfmgr's own lock were a raw pthread mutex held
 * across that nested park, another fiber scheduled onto the same carrier OS
 * thread while the first is parked could try to enter dfmgr's critical section
 * and deadlock the carrier (the pthread mutex never blocks the *loop*, only
 * the current fiber's OS thread -- but the parked owner cannot make progress
 * to release it because the scheduler cannot resume it off-loop).  Use
 * xtc_amutex here for exactly the same reason guc.c does; without
 * USE_XTC_CARRIER (no threaded runtime build) keep the plain pthread mutex,
 * matching reloptions.c's non-carrier fallback.
 */
#ifndef WIN32
#ifdef USE_XTC_CARRIER
#define THREADED_DFMGR_AMUTEX_SLOT 1u	/* GUC owns slot 0; see guc.c */
#else
static PG_GLOBAL_RUNTIME pthread_mutex_t ThreadedDfmgrMutex = PTHREAD_MUTEX_INITIALIZER;
#endif
#define ThreadedDfmgrMutexDepth (*PgCurrentThreadedDfmgrMutexDepthRef())
#endif

/* stat() call under Win32 returns an st_ino field, but it has no meaning */
#ifndef WIN32
#define SAME_INODE(A,B) ((A).st_ino == (B).inode && (A).st_dev == (B).device)
#else
#define SAME_INODE(A,B) false
#endif

static bool ThreadedDfmgrLock(void);
static void ThreadedDfmgrUnlock(bool locked);
static void *internal_load_library(const char *libname);
static void *internal_load_library_locked(const char *libname);
static void call_module_init_function(DynamicFileList *file_scanner);
static bool module_needs_session_init(DynamicFileList *file_scanner);
static void remember_module_session_init(DynamicFileList *file_scanner);
pg_noreturn static void incompatible_module_error(const char *libname,
												  const Pg_abi_values *module_magic_data);
static bool module_backend_model_is_valid(PgBackendModel backend_model);
static bool module_backend_model_is_compatible(PgBackendModel module_backend_model,
											   PgBackendModel required_backend_model);
static const char *module_backend_model_name(PgBackendModel backend_model);
static void check_module_backend_model(const char *libname,
									   const Pg_magic_struct *magic,
									   PgBackendModel required_backend_model);
pg_noreturn static void incompatible_module_backend_model_error(const char *libname,
																PgBackendModel module_backend_model,
																PgBackendModel required_backend_model);
static DynamicFileList *find_loaded_module_by_handle(void *handle);
static char *expand_dynamic_library_name(const char *name);
static void check_restricted_library_name(const char *name);
static HTAB *create_rendezvous_hash(void);

/* ABI values that module needs to match to be accepted */
static const Pg_abi_values magic_data = PG_MODULE_ABI_DATA;


/*
 * Load the specified dynamic-link library file, and look for a function
 * named funcname in it.
 *
 * If the function is not found, we raise an error if signalNotFound is true,
 * else return NULL.  Note that errors in loading the library
 * will provoke ereport() regardless of signalNotFound.
 *
 * If filehandle is not NULL, then *filehandle will be set to a handle
 * identifying the library file.  The filehandle can be used with
 * lookup_external_function to lookup additional functions in the same file
 * at less cost than repeating load_external_function.
 */
void *
load_external_function(const char *filename, const char *funcname,
					   bool signalNotFound, void **filehandle)
{
	char	   *fullname;
	void	   *lib_handle;
	void	   *retval;

	/*
	 * For extensions with hardcoded '$libdir/' library names, we strip the
	 * prefix to allow the library search path to be used. This is done only
	 * for simple names (e.g., "$libdir/foo"), not for nested paths (e.g.,
	 * "$libdir/foo/bar").
	 *
	 * For nested paths, 'expand_dynamic_library_name' directly expands the
	 * '$libdir' macro, so we leave them untouched.
	 */
	if (strncmp(filename, "$libdir/", 8) == 0)
	{
		if (first_dir_separator(filename + 8) == NULL)
			filename += 8;
	}

	/* Expand the possibly-abbreviated filename to an exact path name */
	fullname = expand_dynamic_library_name(filename);

	/* Load the shared library, unless we already did */
	lib_handle = internal_load_library(fullname);

	/* Return handle if caller wants it */
	if (filehandle)
		*filehandle = lib_handle;

	/* Look up the function within the library. */
	retval = dlsym(lib_handle, funcname);

	if (retval == NULL && signalNotFound)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_FUNCTION),
				 errmsg("could not find function \"%s\" in file \"%s\"",
						funcname, fullname)));

	pfree(fullname);
	return retval;
}

/*
 * This function loads a shlib file without looking up any particular
 * function in it.  If the same shlib has previously been loaded,
 * we do not load it again.
 *
 * When 'restricted' is true, only libraries in the presumed-secure
 * directory $libdir/plugins may be referenced.
 */
void
load_file(const char *filename, bool restricted)
{
	char	   *fullname;

	/* Apply security restriction if requested */
	if (restricted)
		check_restricted_library_name(filename);

	/* Expand the possibly-abbreviated filename to an exact path name */
	fullname = expand_dynamic_library_name(filename);

	/* Load the shared library, unless we already did */
	(void) internal_load_library(fullname);

	pfree(fullname);
}

/*
 * Lookup a function whose library file is already loaded.
 * Return NULL if not found.
 */
void *
lookup_external_function(void *filehandle, const char *funcname)
{
	DynamicFileList *file_scanner;

	file_scanner = find_loaded_module_by_handle(filehandle);
	if (file_scanner != NULL)
		check_module_backend_model(file_scanner->filename,
								   file_scanner->magic,
								   PgRuntimeGetExtensionBackendModel());

	return dlsym(filehandle, funcname);
}


static bool
ThreadedDfmgrLock(void)
{
#ifndef WIN32
	int			rc;

	if (!multithreaded)
		return false;
	if (ThreadedDfmgrMutexDepth++ > 0)
		return false;

	/*
	 * A die interrupt while this process-wide critical section is held can
	 * strand other carriers in dlopen()/_PG_init() or the rendezvous hash.
	 * Match the GUC/reloptions critical sections by deferring interrupts
	 * until the outermost unlock.
	 */
	HOLD_INTERRUPTS();
#ifdef USE_XTC_CARRIER

	/*
	 * SEAM the amutex park, exactly as ThreadedGUCLock() does (guc.c) and for
	 * the same reason: xtc_amutex_lock() can xtc_yield() the carrier loop on
	 * contention, and libxtc preserves only __current_proc across that park,
	 * not PG's six current-work roots.  A migratable fiber resumed on a
	 * different carrier thread would otherwise run dfmgr code (or the nested
	 * _PG_init()/GUC critical section it calls into) against the wrong
	 * session.  Snapshot/restore the six roots around the lock call.
	 */
	{
		PgCurrentWorkSnapshot snap;

		PgRuntimeSaveCurrentWork(&snap);
		XtcPgVerifySnapshotIsSelf(&snap);
		rc = xtc_amutex_lock(xtc_amutex_static(THREADED_DFMGR_AMUTEX_SLOT), -1);
		PgRuntimeRestoreCurrentWork(&snap);
		XtcPgVerifyCurrentWorkIsSelf();
	}
#else
	rc = pthread_mutex_lock(&ThreadedDfmgrMutex);
#endif
	if (rc != 0)
	{
		ThreadedDfmgrMutexDepth--;
		RESUME_INTERRUPTS();
		errno = rc;
		ereport(FATAL,
				(errmsg("could not enter threaded dfmgr critical section: %m")));
	}

	return true;
#else
	return false;
#endif
}

static void
ThreadedDfmgrUnlock(bool locked)
{
#ifndef WIN32
	int			rc;

	/*
	 * Drive everything off the per-carrier depth counter, not off a fresh read
	 * of `multithreaded`; see the matching comment in ThreadedGUCUnlock()
	 * (guc.c) for why (the GUC that flips it can itself be the call being
	 * unlocked).
	 */
	if (ThreadedDfmgrMutexDepth == 0)
	{
		Assert(!locked);
		return;
	}

	if (--ThreadedDfmgrMutexDepth > 0)
	{
		Assert(!locked);
		return;
	}

	/* outermost release */
	Assert(locked);
#ifdef USE_XTC_CARRIER
	rc = xtc_amutex_unlock(xtc_amutex_static(THREADED_DFMGR_AMUTEX_SLOT));
#else
	rc = pthread_mutex_unlock(&ThreadedDfmgrMutex);
#endif

	/*
	 * Normally the matching call here would be RESUME_INTERRUPTS(), undoing
	 * the HOLD_INTERRUPTS() above.  But unlike guc.c/reloptions.c's locked
	 * regions, this one (internal_load_library_locked() / the body of
	 * find_rendezvous_variable()) routinely calls ereport(ERROR) under
	 * completely ordinary conditions -- a bad library path, an incompatible
	 * magic block, a backend-model mismatch, or a loaded module's own
	 * _PG_init() erroring out.  errfinish() unconditionally resets
	 * InterruptHoldoffCount to 0 while unwinding ANY error (elog.c), and that
	 * reset can run before this PG_FINALLY block does (e.g. CREATE FUNCTION
	 * against a bad C library, which src/test/regress/sql/create_function*
	 * and create_procedure exercise as ordinary, expected-to-ERROR cases). A
	 * plain RESUME_INTERRUPTS() would then hit its own
	 * Assert(InterruptHoldoffCount > 0) even though the unlock itself is
	 * entirely legitimate. Tolerate a count already reset to 0 by an
	 * intervening error unwind; only decrement if there is something to
	 * undo.  (Confirmed live: gmake check-threaded on EC2 tripped exactly
	 * this assert on create_operator/create_schema error-path regression
	 * cases before this guard was added.)
	 */
	if (InterruptHoldoffCount > 0)
		InterruptHoldoffCount--;

	if (rc != 0)
	{
		errno = rc;
		elog(FATAL, "could not leave threaded dfmgr critical section: %m");
	}
#else
	(void) locked;
#endif
}


/*
 * Load the specified dynamic-link library file, unless it already is
 * loaded.  Return the pg_dl* handle for the file.
 *
 * Note: libname is expected to be an exact name for the library file.
 *
 * NB: There is presently no way to unload a dynamically loaded file.  We might
 * add one someday if we can convince ourselves we have safe protocols for un-
 * hooking from hook function pointers, releasing custom GUC variables, and
 * perhaps other things that are definitely unsafe currently.
 */
static void *
internal_load_library(const char *libname)
{
	void	   *result;
	bool		locked;

	locked = ThreadedDfmgrLock();
	PG_TRY();
	{
		result = internal_load_library_locked(libname);
	}
	PG_FINALLY();
	{
		ThreadedDfmgrUnlock(locked);
	}
	PG_END_TRY();

	return result;
}

/*
 * Actual work for internal_load_library(), called with the threaded dfmgr
 * critical section held (a no-op lock in process mode).  Split out purely so
 * the lock/unlock wrapper above has one clean PG_TRY/PG_FINALLY boundary
 * around the whole scan-load-link sequence; see the ThreadedDfmgrLock comment
 * near the top of this file for why the lock exists and why it must be
 * fiber-aware under USE_XTC_CARRIER.
 */
static void *
internal_load_library_locked(const char *libname)
{
	DynamicFileList *file_scanner;
	PGModuleMagicFunction magic_func;
	char	   *load_error;
	struct stat stat_buf;

	/*
	 * Scan the list of loaded FILES to see if the file has been loaded.
	 */
	for (file_scanner = file_list;
		 file_scanner != NULL &&
		 strcmp(libname, file_scanner->filename) != 0;
		 file_scanner = file_scanner->next)
		;

	if (file_scanner == NULL)
	{
		/*
		 * Check for same files - different paths (ie, symlink or link)
		 */
		if (stat(libname, &stat_buf) == -1)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not access file \"%s\": %m",
							libname)));

		for (file_scanner = file_list;
			 file_scanner != NULL &&
			 !SAME_INODE(stat_buf, *file_scanner);
			 file_scanner = file_scanner->next)
			;
	}

	if (file_scanner == NULL)
	{
		/*
		 * File not loaded yet.
		 */
		file_scanner = (DynamicFileList *)
			malloc(offsetof(DynamicFileList, filename) + strlen(libname) + 1);
		if (file_scanner == NULL)
			ereport(ERROR,
					(errcode(ERRCODE_OUT_OF_MEMORY),
					 errmsg("out of memory")));

		MemSet(file_scanner, 0, offsetof(DynamicFileList, filename));
		strcpy(file_scanner->filename, libname);
		file_scanner->device = stat_buf.st_dev;
#ifndef WIN32
		file_scanner->inode = stat_buf.st_ino;
#endif
		file_scanner->next = NULL;

		file_scanner->handle = dlopen(file_scanner->filename, RTLD_NOW | RTLD_GLOBAL);
		if (file_scanner->handle == NULL)
		{
			load_error = dlerror();
			free(file_scanner);
			/* errcode_for_file_access might not be appropriate here? */
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("could not load library \"%s\": %s",
							libname, load_error)));
		}

		/* Check the magic function to determine compatibility */
		magic_func = (PGModuleMagicFunction)
			dlsym(file_scanner->handle, PG_MAGIC_FUNCTION_NAME_STRING);
		if (magic_func)
		{
			const Pg_magic_struct *magic_data_ptr = (*magic_func) ();
			PgBackendModel required_backend_model;

			/* Check ABI compatibility fields */
			if (magic_data_ptr->len != sizeof(Pg_magic_struct) ||
				memcmp(&magic_data_ptr->abi_fields, &magic_data,
					   sizeof(Pg_abi_values)) != 0)
			{
				Pg_abi_values module_abi_data;
				Size		abi_offset = offsetof(Pg_magic_struct, abi_fields);

				/*
				 * Copy only the ABI fields before unlinking the library.  A
				 * stale module may have a shorter magic block than this build's
				 * Pg_magic_struct, so copying the whole current struct can read
				 * past the module's static object.
				 */
				MemSet(&module_abi_data, 0, sizeof(module_abi_data));
				if (magic_data_ptr->len > 0 &&
					(Size) magic_data_ptr->len > abi_offset)
				{
					Size		copylen;

					copylen = Min(sizeof(Pg_abi_values),
								  (Size) magic_data_ptr->len - abi_offset);
					memcpy(&module_abi_data, &magic_data_ptr->abi_fields,
						   copylen);
				}

				/* try to close library */
				dlclose(file_scanner->handle);
				free(file_scanner);

				/* issue suitable complaint */
				incompatible_module_error(libname, &module_abi_data);
			}

			required_backend_model = PgRuntimeGetExtensionBackendModel();
			if (!module_backend_model_is_valid(magic_data_ptr->backend_model) ||
				!module_backend_model_is_compatible(magic_data_ptr->backend_model,
													required_backend_model))
			{
				PgBackendModel module_backend_model = magic_data_ptr->backend_model;

				/* try to close library */
				dlclose(file_scanner->handle);
				free(file_scanner);

				incompatible_module_backend_model_error(libname,
														module_backend_model,
														required_backend_model);
			}

			/* Remember the magic block's location for future use */
			file_scanner->magic = magic_data_ptr;
		}
		else
		{
			/* try to close library */
			dlclose(file_scanner->handle);
			free(file_scanner);
			/* complain */
			ereport(ERROR,
					(errmsg("incompatible library \"%s\": missing magic block",
							libname),
					 errhint("Extension libraries are required to use the PG_MODULE_MAGIC macro.")));
		}

		file_scanner->preloaded = process_shared_preload_libraries_in_progress;
		call_module_init_function(file_scanner);

		/* OK to link it into list */
		if (file_list == NULL)
			file_list = file_scanner;
		else
			file_tail->next = file_scanner;
		file_tail = file_scanner;
	}
	else
	{
		check_module_backend_model(libname,
								   file_scanner->magic,
								   PgRuntimeGetExtensionBackendModel());
		if (module_needs_session_init(file_scanner))
			call_module_init_function(file_scanner);
	}

	return file_scanner->handle;
}

static void
call_module_init_function(DynamicFileList *file_scanner)
{
	PG_init_t	PG_init;

	/*
	 * If the library has a _PG_init() function, call it.
	 */
	PG_init = (PG_init_t) dlsym(file_scanner->handle, "_PG_init");
	if (PG_init)
		(*PG_init) ();

	remember_module_session_init(file_scanner);
}

static bool
module_needs_session_init(DynamicFileList *file_scanner)
{
	List	  **dynamic_library_inits;

	if (!PgRuntimeIsThreadBacked(CurrentPgRuntime) ||
		CurrentPgSession == NULL)
		return false;

	/*
	 * A preloaded module's _PG_init ran once, in the postmaster, and every
	 * threaded session already has its custom GUCs (SeedPreloadCustomGUCs).
	 * Running it again would try to define them a second time.
	 */
	if (file_scanner->preloaded)
		return false;

	dynamic_library_inits = PgCurrentSessionDynamicLibraryInitsRef();
	return !list_member_ptr(*dynamic_library_inits, file_scanner);
}

static void
remember_module_session_init(DynamicFileList *file_scanner)
{
	List	  **dynamic_library_inits;
	MemoryContext oldcontext;

	if (!PgRuntimeIsThreadBacked(CurrentPgRuntime) ||
		CurrentPgSession == NULL)
		return;

	dynamic_library_inits = PgCurrentSessionDynamicLibraryInitsRef();
	if (list_member_ptr(*dynamic_library_inits, file_scanner))
		return;

	oldcontext = MemoryContextSwitchTo(
		PgSessionGetDynamicLibraryMemoryContext(CurrentPgSession));
	*dynamic_library_inits = lappend(*dynamic_library_inits, file_scanner);
	MemoryContextSwitchTo(oldcontext);
}

/*
 * Verify all libraries already loaded in this backend can run under the
 * required backend model.
 */
void
check_loaded_modules_backend_model(PgBackendModel required_backend_model)
{
	DynamicFileList *file_scanner;

	if (!module_backend_model_is_valid(required_backend_model))
		elog(ERROR, "invalid required backend model: %d",
			 required_backend_model);

	for (file_scanner = file_list;
		 file_scanner != NULL;
		 file_scanner = file_scanner->next)
		check_module_backend_model(file_scanner->filename,
								   file_scanner->magic,
								   required_backend_model);
}

/*
 * Report a suitable error for an incompatible magic block.
 */
static void
incompatible_module_error(const char *libname,
						  const Pg_abi_values *module_magic_data)
{
	StringInfoData details;

	/*
	 * If the version doesn't match, just report that, because the rest of the
	 * block might not even have the fields we expect.
	 */
	if (magic_data.version != module_magic_data->version)
	{
		char		library_version[32];

		if (module_magic_data->version >= 1000)
			snprintf(library_version, sizeof(library_version), "%d",
					 module_magic_data->version / 100);
		else
			snprintf(library_version, sizeof(library_version), "%d.%d",
					 module_magic_data->version / 100,
					 module_magic_data->version % 100);
		ereport(ERROR,
				(errmsg("incompatible library \"%s\": version mismatch",
						libname),
				 errdetail("Server is version %d, library is version %s.",
						   magic_data.version / 100, library_version)));
	}

	/*
	 * Similarly, if the ABI extra field doesn't match, error out.  Other
	 * fields below might also mismatch, but that isn't useful information if
	 * you're using the wrong product altogether.
	 */
	if (strcmp(module_magic_data->abi_extra, magic_data.abi_extra) != 0)
	{
		ereport(ERROR,
				(errmsg("incompatible library \"%s\": ABI mismatch",
						libname),
				 errdetail("Server has ABI \"%s\", library has \"%s\".",
						   magic_data.abi_extra,
						   module_magic_data->abi_extra)));
	}

	/*
	 * Otherwise, spell out which fields don't agree.
	 *
	 * XXX this code has to be adjusted any time the set of fields in a magic
	 * block change!
	 */
	initStringInfo(&details);

	if (module_magic_data->funcmaxargs != magic_data.funcmaxargs)
	{
		if (details.len)
			appendStringInfoChar(&details, '\n');
		appendStringInfo(&details,
		/* translator: %s is a variable name and %d its values */
						 _("Server has %s = %d, library has %d."),
						 "FUNC_MAX_ARGS", magic_data.funcmaxargs,
						 module_magic_data->funcmaxargs);
	}
	if (module_magic_data->indexmaxkeys != magic_data.indexmaxkeys)
	{
		if (details.len)
			appendStringInfoChar(&details, '\n');
		appendStringInfo(&details,
		/* translator: %s is a variable name and %d its values */
						 _("Server has %s = %d, library has %d."),
						 "INDEX_MAX_KEYS", magic_data.indexmaxkeys,
						 module_magic_data->indexmaxkeys);
	}
	if (module_magic_data->namedatalen != magic_data.namedatalen)
	{
		if (details.len)
			appendStringInfoChar(&details, '\n');
		appendStringInfo(&details,
		/* translator: %s is a variable name and %d its values */
						 _("Server has %s = %d, library has %d."),
						 "NAMEDATALEN", magic_data.namedatalen,
						 module_magic_data->namedatalen);
	}
	if (module_magic_data->float8byval != magic_data.float8byval)
	{
		if (details.len)
			appendStringInfoChar(&details, '\n');
		appendStringInfo(&details,
		/* translator: %s is a variable name and %d its values */
						 _("Server has %s = %s, library has %s."),
						 "FLOAT8PASSBYVAL", magic_data.float8byval ? "true" : "false",
						 module_magic_data->float8byval ? "true" : "false");
	}

	if (details.len == 0)
		appendStringInfoString(&details,
							   _("Magic block has unexpected length or padding difference."));

	ereport(ERROR,
			(errmsg("incompatible library \"%s\": magic block mismatch",
					libname),
			 errdetail_internal("%s", details.data)));
}

static bool
module_backend_model_is_valid(PgBackendModel backend_model)
{
	return backend_model >= PG_BACKEND_MODEL_PROCESS &&
		backend_model <= PG_BACKEND_MODEL_TASK_REENTRANT;
}

static bool
module_backend_model_is_compatible(PgBackendModel module_backend_model,
								   PgBackendModel required_backend_model)
{
	if (!module_backend_model_is_valid(module_backend_model) ||
		!module_backend_model_is_valid(required_backend_model))
		return false;

	/*
	 * This ordinal rule predates the protocol-boundary scheduler split.  Do not
	 * use PG_BACKEND_MODEL_POOLED_SCHEDULER as the Phase 14/15 runtime
	 * requirement; it cannot distinguish protocol-affine from migratable
	 * sessions.
	 */
	return module_backend_model >= required_backend_model;
}

static const char *
module_backend_model_name(PgBackendModel backend_model)
{
	switch (backend_model)
	{
		case PG_BACKEND_MODEL_PROCESS:
			return "process";
		case PG_BACKEND_MODEL_THREAD_PER_SESSION:
			return "thread-per-session";
		case PG_BACKEND_MODEL_POOLED_SCHEDULER:
			return "pooled-scheduler";
		case PG_BACKEND_MODEL_POOLED_PROTOCOL_AFFINE:
			return "pooled-protocol-affine";
		case PG_BACKEND_MODEL_POOLED_PROTOCOL_MIGRATABLE:
			return "pooled-protocol-migratable";
		case PG_BACKEND_MODEL_TASK_REENTRANT:
			return "task-reentrant";
	}

	return "unknown";
}

static void
check_module_backend_model(const char *libname, const Pg_magic_struct *magic,
						   PgBackendModel required_backend_model)
{
	PgBackendModel module_backend_model;

	Assert(magic != NULL);

	module_backend_model = magic->backend_model;
	if (!module_backend_model_is_valid(module_backend_model) ||
		!module_backend_model_is_compatible(module_backend_model,
											required_backend_model))
		incompatible_module_backend_model_error(libname,
												module_backend_model,
												required_backend_model);
}

/*
 * Report an error for a module that cannot run under the active backend model.
 */
static void
incompatible_module_backend_model_error(const char *libname,
										PgBackendModel module_backend_model,
										PgBackendModel required_backend_model)
{
	if (!module_backend_model_is_valid(module_backend_model))
		ereport(ERROR,
				(errmsg("incompatible library \"%s\": invalid backend model",
						libname),
				 errdetail("Library declares backend model %d.",
						   module_backend_model)));

	/*
	 * Distinguish the two ways a module can be incompatible with the active
	 * threaded/pooled runtime, because they call for different operator action
	 * (and, in a future release, different routing -- see Phase 19,
	 * process-fallback backend, in plan_docs/MULTITHREADED_PLAN.md):
	 *
	 *  - process-only module (the default for unmarked/legacy third-party
	 *    extensions): not a mis-declaration, the module simply has not been
	 *    audited/adapted for a shared-address-space carrier.  It can still be
	 *    used by running the server in process mode, or (Phase 19) by routing
	 *    the session that needs it to an isolated process-fallback backend.
	 *
	 *  - a module that declares SOME threaded model but weaker than this
	 *    runtime demands (e.g. thread-per-session-only in a pooled backend): a
	 *    genuine capability gap the module author must close.
	 *
	 * In both cases we still refuse to dlopen the module into the carrier
	 * address space -- the gate stays fail-closed; only the guidance differs.
	 */
	if (module_backend_model == PG_BACKEND_MODEL_PROCESS)
		ereport(ERROR,
				(errmsg("library \"%s\" is not supported in the threaded backend runtime",
						libname),
				 errdetail("The active backend model is \"%s\", but the library is process-only.",
						   module_backend_model_name(required_backend_model)),
				 errhint("Run the server with multithreaded=off to use this extension, "
						 "or adapt the module for the threaded runtime and mark it with "
						 "threaded backend model metadata after auditing it.")));

	ereport(ERROR,
			(errmsg("incompatible library \"%s\": backend model mismatch",
					libname),
			 errdetail("Active backend model is \"%s\", but library supports \"%s\".",
					   module_backend_model_name(required_backend_model),
					   module_backend_model_name(module_backend_model)),
			 errhint("Audit the module before marking it with a stronger threaded backend model.")));
}

static DynamicFileList *
find_loaded_module_by_handle(void *handle)
{
	DynamicFileList *file_scanner;

	for (file_scanner = file_list;
		 file_scanner != NULL;
		 file_scanner = file_scanner->next)
	{
		if (file_scanner->handle == handle)
			return file_scanner;
	}

	return NULL;
}


/*
 * Iterator functions to allow callers to scan the list of loaded modules.
 *
 * Note: currently, there is no special provision for dealing with changes
 * in the list while a scan is happening.  Current callers don't need it.
 */
DynamicFileList *
get_first_loaded_module(void)
{
	return file_list;
}

DynamicFileList *
get_next_loaded_module(DynamicFileList *dfptr)
{
	return dfptr->next;
}

/*
 * Return some details about the specified module.
 *
 * Note that module_name and module_version could be returned as NULL.
 *
 * We could dispense with this function by exposing struct DynamicFileList
 * globally, but this way seems preferable.
 */
void
get_loaded_module_details(DynamicFileList *dfptr,
						  const char **library_path,
						  const char **module_name,
						  const char **module_version)
{
	*library_path = dfptr->filename;
	*module_name = dfptr->magic->name;
	*module_version = dfptr->magic->version;
}


/*
 * If name contains a slash, check if the file exists, if so return
 * the name.  Else (no slash) try to expand using search path (see
 * find_in_path below); if that works, return the fully
 * expanded file name.  If the previous failed, append DLSUFFIX and
 * try again.  If all fails, just return the original name.
 *
 * The result will always be freshly palloc'd.
 */
static char *
expand_dynamic_library_name(const char *name)
{
	bool		have_slash;
	char	   *new;
	char	   *full;

	Assert(name);

	have_slash = (first_dir_separator(name) != NULL);

	if (!have_slash)
	{
		full = find_in_path(name, Dynamic_library_path, "dynamic_library_path", "$libdir", pkglib_path);
		if (full)
			return full;
	}
	else
	{
		full = substitute_path_macro(name, "$libdir", pkglib_path);
		if (pg_file_exists(full))
			return full;
		pfree(full);
	}

	new = psprintf("%s%s", name, DLSUFFIX);

	if (!have_slash)
	{
		full = find_in_path(new, Dynamic_library_path, "dynamic_library_path", "$libdir", pkglib_path);
		pfree(new);
		if (full)
			return full;
	}
	else
	{
		full = substitute_path_macro(new, "$libdir", pkglib_path);
		pfree(new);
		if (pg_file_exists(full))
			return full;
		pfree(full);
	}

	/*
	 * If we can't find the file, just return the string as-is. The ensuing
	 * load attempt will fail and report a suitable message.
	 */
	return pstrdup(name);
}

/*
 * Check a restricted library name.  It must begin with "$libdir/plugins/"
 * and there must not be any directory separators after that (this is
 * sufficient to prevent ".." style attacks).
 */
static void
check_restricted_library_name(const char *name)
{
	if (strncmp(name, "$libdir/plugins/", 16) != 0 ||
		first_dir_separator(name + 16) != NULL)
		ereport(ERROR,
				(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
				 errmsg("access to library \"%s\" is not allowed",
						name)));
}

/*
 * Substitute for any macros appearing in the given string.
 * Result is always freshly palloc'd.
 */
char *
substitute_path_macro(const char *str, const char *macro, const char *value)
{
	const char *sep_ptr;

	Assert(str != NULL);
	Assert(macro[0] == '$');

	/* Currently, we only recognize $macro at the start of the string */
	if (str[0] != '$')
		return pstrdup(str);

	if ((sep_ptr = first_dir_separator(str)) == NULL)
		sep_ptr = str + strlen(str);

	if (strlen(macro) != sep_ptr - str ||
		strncmp(str, macro, strlen(macro)) != 0)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_NAME),
				 errmsg("invalid macro name in path: %s",
						str)));

	return psprintf("%s%s", value, sep_ptr);
}


/*
 * Search for a file called 'basename' in the colon-separated search
 * path given.  If the file is found, the full file name
 * is returned in freshly palloc'd memory.  If the file is not found,
 * return NULL.
 *
 * path_param is the name of the parameter that path came from, for error
 * messages.
 *
 * macro and macro_val allow substituting a macro; see
 * substitute_path_macro().
 */
char *
find_in_path(const char *basename, const char *path, const char *path_param,
			 const char *macro, const char *macro_val)
{
	const char *p;
	size_t		baselen;

	Assert(basename != NULL);
	Assert(first_dir_separator(basename) == NULL);
	Assert(path != NULL);
	Assert(path_param != NULL);

	p = path;

	/*
	 * If the path variable is empty, don't do a path search.
	 */
	if (strlen(p) == 0)
		return NULL;

	baselen = strlen(basename);

	for (;;)
	{
		size_t		len;
		char	   *piece;
		char	   *mangled;
		char	   *full;

		piece = first_path_var_separator(p);
		if (piece == p)
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_NAME),
					 errmsg("zero-length component in parameter \"%s\"", path_param)));

		if (piece == NULL)
			len = strlen(p);
		else
			len = piece - p;

		piece = palloc(len + 1);
		strlcpy(piece, p, len + 1);

		mangled = substitute_path_macro(piece, macro, macro_val);
		pfree(piece);

		canonicalize_path(mangled);

		/* only absolute paths */
		if (!is_absolute_path(mangled))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_NAME),
					 errmsg("component in parameter \"%s\" is not an absolute path", path_param)));

		full = palloc(strlen(mangled) + 1 + baselen + 1);
		sprintf(full, "%s/%s", mangled, basename);
		pfree(mangled);

		elog(DEBUG3, "%s: trying \"%s\"", __func__, full);

		if (pg_file_exists(full))
			return full;

		pfree(full);

		if (p[len] == '\0')
			break;
		else
			p += len + 1;
	}

	return NULL;
}


/*
 * Find (or create) a rendezvous variable that one dynamically
 * loaded library can use to meet up with another.
 *
 * On the first call of this function for a particular varName,
 * a "rendezvous variable" is created with the given name.
 * The value of the variable is a void pointer (initially set to NULL).
 * Subsequent calls with the same varName just return the address of
 * the existing variable.  Once created, a rendezvous variable lasts
 * for the life of the process.
 *
 * Dynamically loaded libraries can use rendezvous variables
 * to find each other and share information: they just need to agree
 * on the variable name and the data it will point to.
 */
void	  **
find_rendezvous_variable(const char *varName)
{
	HTAB	  **rendezvous_hash;
	rendezvousHashEntry *hentry;
	bool		found;
	bool		locked;

	/*
	 * The hash pointer's lazy creation (create_rendezvous_hash()) and every
	 * hash_search() call below race across carrier OS threads exactly like
	 * internal_load_library()'s file_list -- see the ThreadedDfmgrLock
	 * comment near the top of this file.  hash_search()'s stable-entry-
	 * pointer guarantee (dynahash.c) means it is safe to return &hentry->
	 * varValue and let the caller keep using it after this function (and its
	 * lock) returns; only the lazy-create + insert must be serialized.
	 */
	locked = ThreadedDfmgrLock();
	PG_TRY();
	{
		/* Create a hashtable if we haven't already done so in this process */
		rendezvous_hash = PgCurrentRendezvousHashRef();
		if (*rendezvous_hash == NULL)
			*rendezvous_hash = create_rendezvous_hash();

		/* Find or create the hashtable entry for this varName */
		hentry = (rendezvousHashEntry *) hash_search(*rendezvous_hash,
													 varName,
													 HASH_ENTER,
													 &found);

		/* Initialize to NULL if first time */
		if (!found)
			hentry->varValue = NULL;
	}
	PG_FINALLY();
	{
		ThreadedDfmgrUnlock(locked);
	}
	PG_END_TRY();

	return &hentry->varValue;
}

static HTAB *
create_rendezvous_hash(void)
{
	HASHCTL		ctl;

	ctl.keysize = NAMEDATALEN;
	ctl.entrysize = sizeof(rendezvousHashEntry);
	ctl.hcxt = PgCurrentRuntimeExtensionModuleMemoryContext();

	/*
	 * Rendezvous variables last for the life of the address-space runtime.
	 * In threaded mode, this table must not be allocated under the first
	 * backend carrier's TopMemoryContext, because that root is deleted when
	 * the logical backend exits.
	 */
	return hash_create("Rendezvous variable hash",
					   16,
					   &ctl,
					   HASH_ELEM | HASH_STRINGS | HASH_CONTEXT);
}

/*
 * Estimate the amount of space needed to serialize the list of libraries
 * we have loaded.
 */
Size
EstimateLibraryStateSpace(void)
{
	DynamicFileList *file_scanner;
	Size		size = 1;

	for (file_scanner = file_list;
		 file_scanner != NULL;
		 file_scanner = file_scanner->next)
		size = add_size(size, strlen(file_scanner->filename) + 1);

	return size;
}

/*
 * Serialize the list of libraries we have loaded to a chunk of memory.
 */
void
SerializeLibraryState(Size maxsize, char *start_address)
{
	DynamicFileList *file_scanner;

	for (file_scanner = file_list;
		 file_scanner != NULL;
		 file_scanner = file_scanner->next)
	{
		Size		len;

		len = strlcpy(start_address, file_scanner->filename, maxsize) + 1;
		Assert(len < maxsize);
		maxsize -= len;
		start_address += len;
	}
	start_address[0] = '\0';
}

/*
 * Load every library the serializing backend had loaded.
 */
void
RestoreLibraryState(char *start_address)
{
	while (*start_address != '\0')
	{
		internal_load_library(start_address);
		start_address += strlen(start_address) + 1;
	}
}

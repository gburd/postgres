/*
 * sessions, and how they share the Python interpreter
 *
 * src/pl/plpython/plpy_session.c
 *
 * There is one interpreter per process, because widely used extension modules
 * cannot be loaded into several.  Each session has a Python thread state of its
 * own.  Backends that are fibers share a thread, and for Python they look like
 * threads that take turns.
 *
 * Only the session that holds Python's global lock, the GIL, can use Python.  A
 * fiber must not wait while it holds the GIL: others on its thread could then
 * try to take it, and block the thread forever.  So we release it around calls
 * that run SQL, and a hook does that for any other wait.
 *
 * Python and its libraries also have locks that belong to a thread, such as
 * those for the import of a module.  If a session has yielded in the middle of
 * Python code, it could hold such a lock.  Another session on the same thread
 * would pass it, or block the thread forever.  Therefore that has to wait until
 * the first one runs SQL or is done.
 *
 * Waiting for the GIL blocks the thread, and with it all sessions there, also
 * those that do not use Python.  So fibers first queue for a turn, where they
 * can wait without that.  Then only one of them at a time waits for the GIL.
 *
 * But code written in C can release the GIL during its turn, to sleep or to wait
 * for a lock.  The session that holds that lock may be one that has yielded, and
 * is waiting for a turn itself.  So others can take over such a turn.
 */

#include "postgres.h"

#include <pthread.h>
#include <signal.h>
#include <time.h>

/* This file needs more than the limited API. */
#define PLPYTHON_FULL_API

#include "access/xact.h"
#include "miscadmin.h"
#include "plpy_elog.h"
#include "plpy_main.h"
#include "plpy_procedure.h"
#include "plpy_session.h"
#include "postmaster/pg_xtc_carrier.h"
#include "utils/backend_runtime.h"
#include "utils/memutils.h"
#include "utils/portal.h"
#include "xtc_sync.h"

/* the thread state that has initialized Python */
static PyThreadState *PLy_main_tstate = NULL;

static void PLy_attach(void);
static void PLy_end_session(void *arg);
static void PLy_resource_free(PLyResource *resource);

#ifdef PLPYTHON_THREAD_SAFE

/*
 * Python code can run for long without calling the server, and then it has to
 * let other backends use the thread, and to notice a cancel or a timeout.
 *
 * Python can call a function at each jump and function call, but that makes
 * code take up to twice as long.  So a thread turns these calls on every 10 ms
 * while a session runs Python, and PLy_monitor_callback() turns them off once
 * the sessions have had the opportunity to react.  This works only in backends
 * that are fibers.  The GIL protects the variables, except the atomic ones.
 */
#define PLPY_TOOL_ID 4

static pg_atomic_uint32 PLy_num_running;	/* sessions that use Python now */
static pg_atomic_uint32 PLy_tick;	/* counts how often the thread did that */
static PyObject *PLy_set_events = NULL; /* sys.monitoring.set_events */
static PyObject *PLy_events_on = NULL;	/* its arguments */
static PyObject *PLy_events_off = NULL;
static bool PLy_monitoring = false; /* are the calls turned on? */
static int	PLy_repeated_calls = 0; /* made in vain since then */
static int	PLy_num_interrupted = 0;	/* sessions with an interrupt */

/*
 * The turn to take the GIL, see above.  Each turn has a number, and the holder's
 * is in PLy_current_turn, which is 0 if there is none.  The semaphore has one
 * unit then.
 */
static xtc_sem_t *PLy_turn_sem = NULL;
static pg_atomic_uint64 PLy_last_turn;
static pg_atomic_uint64 PLy_current_turn;
static pg_atomic_uint32 PLy_turn_tick;	/* PLy_tick when it began */

/* the session that has yielded in the middle of Python code, on this thread */
static PG_THREAD_LOCAL PLySession *PLy_yielding = NULL;

static void
PLy_set_monitoring(bool on)
{
	PyObject   *result;

	result = PyObject_CallObject(PLy_set_events,
								 on ? PLy_events_on : PLy_events_off);
	if (result == NULL)
		PyErr_Clear();
	else
		PLy_monitoring = on;
	Py_XDECREF(result);
}

static void *
PLy_ticker_main(void *arg)
{
	PyThreadState *tstate = PyThreadState_New(PLy_main_tstate->interp);
	const struct timespec interval = {0, 10 * 1000 * 1000};

	for (;;)
	{
		(void) nanosleep(&interval, NULL);
		if (pg_atomic_read_u32(&PLy_num_running) == 0)
			continue;

		PyEval_RestoreThread(tstate);
		pg_atomic_fetch_add_u32(&PLy_tick, 1);
		PLy_repeated_calls = 0;
		if (!PLy_monitoring)
			PLy_set_monitoring(true);
		(void) PyEval_SaveThread();
	}
	return NULL;
}

static PyObject *
PLy_monitor_callback(PyObject *self, PyObject *args)
{
	PLySession *session = PLy_session;

	/* A thread that Python code has started has no session. */
	if (session == NULL)
		Py_RETURN_NONE;

	if (session->interrupt == NULL)
	{
		MemoryContext oldcontext = CurrentMemoryContext;

		if (session->tick_seen == pg_atomic_read_u32(&PLy_tick))
		{
			/* The others had their turn while this session yielded. */
			if (++PLy_repeated_calls > 100 && PLy_num_interrupted == 0)
				PLy_set_monitoring(false);
			Py_RETURN_NONE;
		}
		session->tick_seen = pg_atomic_read_u32(&PLy_tick);

		PLy_yielding = session;
		PG_TRY();
		{
			PLy_release_gil();
			CHECK_FOR_INTERRUPTS();
			PLy_take_gil();
		}
		PG_CATCH();
		{
			PLy_take_gil();
			MemoryContextSwitchTo(TopMemoryContext);
			session->interrupt = CopyErrorData();
			MemoryContextSwitchTo(oldcontext);
			FlushErrorState();
			PLy_num_interrupted++;
		}
		PG_END_TRY();
		PLy_yielding = NULL;
	}

	/*
	 * Code can catch this, but the next call will raise it again, until there
	 * is no code left to run.
	 */
	if (session->interrupt != NULL)
	{
		if (!PLy_monitoring)
			PLy_set_monitoring(true);
		PyErr_SetString(PyExc_KeyboardInterrupt, session->interrupt->message);
		return NULL;
	}
	Py_RETURN_NONE;
}

/* Has another session on this thread yielded in the middle of Python code? */
static bool
PLy_must_wait(void)
{
	return PLy_yielding != NULL && PLy_yielding != PLy_session &&
		!INTERRUPTS_PENDING_CONDITION() && IsTransactionState();
}

static void
PLy_begin_turn(void)
{
	PLySession *session = PLy_session;
	uint64		turn = pg_atomic_add_fetch_u64(&PLy_last_turn, 1);

	for (;;)
	{
		PgCurrentWorkSnapshot snap;
		uint64		holder;
		uint32		ticks;
		int			rc;

		/* Other backends may run on this thread while we wait. */
		PgRuntimeSaveCurrentWork(&snap);
		rc = xtc_sem_acquire(PLy_turn_sem, 1, INT64CONST(20) * 1000 * 1000);
		PgRuntimeRestoreCurrentWork(&snap);

		if (rc == XTC_OK)
		{
			pg_atomic_write_u32(&PLy_turn_tick, pg_atomic_read_u32(&PLy_tick));
			pg_atomic_write_membarrier_u64(&PLy_current_turn, turn);
			break;
		}
		if (rc != XTC_E_TIMEDOUT && rc != XTC_E_AGAIN)
			elog(FATAL, "could not wait for a turn to use Python: libxtc error %d", rc);

		/*
		 * Python code ends its turn soon after a tick.  If there have been
		 * several, and the ticker needs the GIL for each, then the holder does
		 * not have the GIL.  Take over its turn.
		 */
		holder = pg_atomic_read_membarrier_u64(&PLy_current_turn);
		ticks = pg_atomic_read_u32(&PLy_tick) -
			pg_atomic_read_u32(&PLy_turn_tick);
		if (holder != 0 && ticks >= 3 && ticks < PG_INT32_MAX &&
			pg_atomic_compare_exchange_u64(&PLy_current_turn, &holder, turn))
		{
			pg_atomic_write_u32(&PLy_turn_tick, pg_atomic_read_u32(&PLy_tick));
			break;
		}
	}
	session->turn = turn;
}

static void
PLy_end_turn(void)
{
	uint64		turn = PLy_session->turn;

	/* If another session has taken over, the turn is not ours to end. */
	PLy_session->turn = 0;
	if (turn != 0 &&
		pg_atomic_compare_exchange_u64(&PLy_current_turn, &turn, 0))
		(void) xtc_sem_post(PLy_turn_sem, 1);
}

/* Called before this backend waits, see PgRuntimeRegisterWaitHooks(). */
static bool
PLy_park_hook(void)
{
	PLySession *session = PLy_session;

	if (session == NULL || !session->holds_gil)
		return false;
	PLy_release_gil();
	session->parked = true;
	return true;
}

/*
 * Called after it has waited.  Only if the park hook has released the GIL is
 * there something to do, but this is also called in other cases.  A hook cannot
 * wait for other sessions, so take the GIL out of turn.
 */
static void
PLy_resume_hook(void)
{
	PLySession *session = PLy_session;

	if (session != NULL && session->parked)
	{
		session->parked = false;
		PLy_attach();
	}
}

/*
 * Prepare the process to run Python in backends that are fibers.  The caller
 * holds the GIL.
 */
static void
PLy_start_ticker(void)
{
	static const char *const events[] = {"JUMP", "PY_START", "PY_RESUME"};
	static PyMethodDef callback_def = {
		"plpython_check_interrupts", PLy_monitor_callback, METH_VARARGS, NULL
	};
	static bool started = false;
	PyObject   *monitoring;
	PyObject   *event_ids;
	PyObject   *callback;
	long		mask = 0;
	sigset_t	all_signals;
	sigset_t	save_mask;
	pthread_t	thread;
	int			rc;

	if (started)
		return;

	monitoring = PySys_GetObject("monitoring");
	if (monitoring == NULL)
		elog(ERROR, "could not find sys.monitoring");
	event_ids = PyObject_GetAttrString(monitoring, "events");
	callback = PyCFunction_New(&callback_def, NULL);
	PLy_set_events = PyObject_GetAttrString(monitoring, "set_events");
	if (event_ids == NULL || callback == NULL || PLy_set_events == NULL ||
		PyObject_CallMethod(monitoring, "use_tool_id", "is",
							PLPY_TOOL_ID, "plpython") == NULL)
		PLy_elog(ERROR, "could not set up sys.monitoring");

	for (int i = 0; i < lengthof(events); i++)
	{
		PyObject   *event = PyObject_GetAttrString(event_ids, events[i]);

		if (event == NULL ||
			PyObject_CallMethod(monitoring, "register_callback", "iOO",
								PLPY_TOOL_ID, event, callback) == NULL)
			PLy_elog(ERROR, "could not set up sys.monitoring");
		mask |= PyLong_AsLong(event);
	}
	PLy_events_on = Py_BuildValue("(il)", PLPY_TOOL_ID, mask);
	PLy_events_off = Py_BuildValue("(ii)", PLPY_TOOL_ID, 0);
	if (PLy_events_on == NULL || PLy_events_off == NULL)
		PLy_elog(ERROR, "could not set up sys.monitoring");

	/* Signals are for the postmaster's own thread. */
	sigfillset(&all_signals);
	pthread_sigmask(SIG_SETMASK, &all_signals, &save_mask);
	rc = pthread_create(&thread, NULL, PLy_ticker_main, NULL);
	pthread_sigmask(SIG_SETMASK, &save_mask, NULL);
	if (rc != 0)
	{
		errno = rc;
		elog(ERROR, "could not create a thread for PL/Python: %m");
	}
	(void) pthread_detach(thread);

	PgRuntimeRegisterWaitHooks(PLy_park_hook, PLy_resume_hook);
	started = true;
}
#endif							/* PLPYTHON_THREAD_SAFE */

/*
 * Called once, by the thread that has initialized Python.  This releases the
 * GIL, which it holds since then.
 */
void
PLy_session_init_process(void)
{
	PLy_main_tstate = PyEval_SaveThread();
#ifdef PLPYTHON_THREAD_SAFE
	pg_atomic_init_u32(&PLy_num_running, 0);
	pg_atomic_init_u32(&PLy_tick, 1);
	pg_atomic_init_u64(&PLy_last_turn, 0);
	pg_atomic_init_u64(&PLy_current_turn, 0);
	pg_atomic_init_u32(&PLy_turn_tick, 0);
	if (xtc_sem_create(1, &PLy_turn_sem) != XTC_OK)
		elog(FATAL, "could not create a semaphore for PL/Python");
#endif
}

/*
 * Get the state of this session.  Creates it on first use.
 */
PLySession *
PLy_get_session(void)
{
	PLySession *session = PLy_session;

	if (session != NULL)
		return session;

	session = MemoryContextAllocZero(TopMemoryContext, sizeof(PLySession));
	session->is_thread = PgRuntimeIsThreadBacked(CurrentPgRuntime);
	dlist_init(&session->procedures);
	dlist_init(&session->resources);
	dlist_init(&session->garbage);

	/* Before 3.12, extension modules rely on the first one of the thread. */
	session->tstate = session->is_thread ?
		PyThreadState_New(PLy_main_tstate->interp) : PLy_main_tstate;
	if (session->tstate == NULL)
	{
		pfree(session);
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("out of memory")));
	}
	PgSessionRegisterResetCallback(PLy_end_session, NULL);
	PLy_session = session;

#ifdef PLPYTHON_THREAD_SAFE
	if (session->is_thread)
	{
		bool		entered = PLy_enter();

		PG_TRY();
		{
#if PY_VERSION_HEX >= 0x030E0100
			/* Python assumes the stack of the thread. */
			char	   *top = *PgCurrentStackBasePtrRef();
			size_t		size = XTC_PG_FIBER_STACK - 64 * 1024;

			if (PyUnstable_ThreadState_SetStackProtection(session->tstate,
														  top - size, size) != 0)
				PLy_elog(ERROR, "could not tell Python the size of the stack");
#endif
			PLy_start_ticker();
		}
		PG_FINALLY();
		{
			PLy_leave(entered);
		}
		PG_END_TRY();
	}
#endif

	return session;
}

/*
 * Start to use Python.  Returns whether the caller has to release the GIL in
 * the end, which it must do by passing that to PLy_leave(), in case of an error
 * too.  If not, a caller further up holds the GIL already.
 */
bool
PLy_enter(void)
{
	if (PLy_get_session()->holds_gil)
		return false;
	PLy_take_gil();
	return true;
}

void
PLy_leave(bool entered)
{
	PLySession *session = PLy_session;

	if (!entered)
		return;

	/*
	 * If another error hid a cancel, have the cancel noticed again.
	 */
	if (session->interrupt != NULL)
	{
		FreeErrorData(session->interrupt);
		session->interrupt = NULL;
#ifdef PLPYTHON_THREAD_SAFE
		PLy_num_interrupted--;
#endif
		QueryCancelPending = true;
		InterruptPending = true;
	}
	PLy_release_gil();
}

/*
 * Take the GIL, unless this session holds it.  This is also what a PG_CATCH()
 * block needs to do first, if the GIL was released in the PG_TRY() block.
 */
void
PLy_take_gil(void)
{
	if (PLy_session->holds_gil)
		return;

#ifdef PLPYTHON_THREAD_SAFE

	/*
	 * Let another session on this thread finish its Python code.  A session
	 * that is canceled goes first, because it only cleans up, and so does one
	 * that aborts its transaction.
	 */
	for (;;)
	{
		while (PLy_must_wait())
			pg_usleep(5000);
		if (!PLy_session->is_thread)
			break;
		PLy_begin_turn();
		if (!PLy_must_wait())
			break;
		PLy_end_turn();
	}
#endif
	PLy_attach();
}

static void
PLy_attach(void)
{
	PLySession *session = PLy_session;

#ifdef PLPYTHON_THREAD_SAFE
	pg_atomic_fetch_add_u32(&PLy_num_running, 1);
#endif
	PyEval_RestoreThread(session->tstate);
	session->holds_gil = true;
}

void
PLy_release_gil(void)
{
	PLySession *session = PLy_session;

	Assert(session->holds_gil);
	session->holds_gil = false;
	(void) PyEval_SaveThread();
#ifdef PLPYTHON_THREAD_SAFE
	pg_atomic_fetch_sub_u32(&PLy_num_running, 1);
	PLy_end_turn();
#endif
}

/*
 * Report a cancel or timeout that interrupted Python code, if any.
 */
void
PLy_report_interrupt(void)
{
	PLySession *session = PLy_session;
	ErrorData  *edata = session->interrupt;

	if (edata == NULL)
		return;
	session->interrupt = NULL;
#ifdef PLPYTHON_THREAD_SAFE
	PLy_num_interrupted--;
#endif
	PyErr_Clear();
	ReThrowError(edata);
}

/*
 * Free all that the session has in Python.  This is called when it ends, before
 * its memory contexts go away.
 */
static void
PLy_end_session(void *arg)
{
	PLySession *session = PLy_session;
	dlist_mutable_iter iter;
	bool		has_frames = false;

	if (session == NULL)
		return;
	PLy_take_gil();
#ifdef PLPYTHON_THREAD_SAFE
	if (PLy_yielding == session)
		PLy_yielding = NULL;
#endif

	/* No function is executing anymore, in case a destructor asks. */
	session->execution_contexts = NULL;
	session->explicit_subtransactions = NIL;

	/* Objects can outlive the session, in a module for example. */
	while (!dlist_is_empty(&session->resources))
		PLy_resource_free(dlist_head_element(PLyResource, node,
											 &session->resources));
	while (!dlist_is_empty(&session->garbage))
		PLy_resource_free(dlist_head_element(PLyResource, node,
											 &session->garbage));

	dlist_foreach_modify(iter, &session->procedures)
		PLy_procedure_forget(dlist_container(PLyProcedure, node, iter.cur));
	if (session->statics_hash != NULL)
		PLy_procedure_forget_statics(session->statics_hash);
	Py_CLEAR(session->gd);

	if (session->interrupt != NULL)
	{
#ifdef PLPYTHON_THREAD_SAFE
		PLy_num_interrupted--;
#endif
		FreeErrorData(session->interrupt);
	}

	/*
	 * A fatal error can end the session in the middle of Python code.  Python
	 * must not look at those stack frames anymore, since the stack goes away.
	 * But other objects can refer to the part that is in the thread state, so
	 * leak that.
	 */
#ifdef PLPYTHON_THREAD_SAFE
#if PY_VERSION_HEX >= 0x030D0000
	if (session->tstate->current_frame != NULL)
	{
		has_frames = true;
		session->tstate->current_frame = NULL;
	}
#else
	if (session->tstate->cframe->current_frame != NULL)
	{
		has_frames = true;
		session->tstate->cframe = &session->tstate->root_cframe;
		session->tstate->cframe->current_frame = NULL;
	}
#endif
#endif
	PyErr_Clear();
	if (session->is_thread && !has_frames)
	{
		PyThreadState_Clear(session->tstate);
		PyThreadState_DeleteCurrent();
	}
	else
		(void) PyEval_SaveThread();
#ifdef PLPYTHON_THREAD_SAFE
	pg_atomic_fetch_sub_u32(&PLy_num_running, 1);
	PLy_end_turn();
#endif

	PLy_session = NULL;
	pfree(session);
}

/*
 * Create the server's side of a Python object.  *ref is the object's pointer to
 * it, which is reset when this session ends.
 */
PLyResource *
PLy_resource_new(PLyResource **ref, const char *name)
{
	PLySession *session = PLy_session;
	MemoryContext mcxt;
	PLyResource *resource;

	mcxt = AllocSetContextCreate(
		PgRuntimeGetOwnedMemoryContextWithSizes(
			PgCurrentPLpythonMemoryContextRef(),
			"PL/Python session",
			ALLOCSET_DEFAULT_SIZES),
		"PL/Python object",
		ALLOCSET_DEFAULT_SIZES);
	MemoryContextSetIdentifier(mcxt, name);

	resource = MemoryContextAllocZero(mcxt, sizeof(PLyResource));
	resource->owner = session;
	resource->mcxt = mcxt;
	resource->ref = ref;
	dlist_push_tail(&session->resources, &resource->node);
	*ref = resource;
	return resource;
}

/*
 * Can this session use the object?  If not, sets a Python exception.
 */
bool
PLy_resource_check(PLyResource *resource)
{
	if (resource != NULL && resource->owner == PLy_session)
		return true;
	PLy_exception_set(PyExc_ValueError,
					  "plan or cursor was created in another session");
	return false;
}

/*
 * The object goes away.
 */
void
PLy_resource_release(PLyResource *resource)
{
	if (resource == NULL)
		return;

	if (resource->owner == PLy_session)
		PLy_resource_free(resource);
	else
	{
		PLySession *owner = resource->owner;

		/* Leave it to the owner.  The GIL protects the lists. */
		*resource->ref = NULL;
		resource->ref = NULL;
		dlist_delete(&resource->node);
		dlist_push_tail(&owner->garbage, &resource->node);
	}
}

static void
PLy_resource_free(PLyResource *resource)
{
	MemoryContext mcxt = resource->mcxt;

	if (resource->ref != NULL)
		*resource->ref = NULL;
	dlist_delete(&resource->node);

	if (resource->plan != NULL)
		SPI_freeplan(resource->plan);
	if (resource->portalname != NULL)
	{
		Portal		portal = GetPortalByName(resource->portalname);

		if (PortalIsValid(portal))
		{
			UnpinPortal(portal);
			SPI_cursor_close(portal);
		}
	}
	MemoryContextDelete(mcxt);
}

/*
 * Free what other sessions have left to this one.
 */
void
PLy_resource_collect(void)
{
	PLySession *session = PLy_session;

	while (!dlist_is_empty(&session->garbage))
		PLy_resource_free(dlist_head_element(PLyResource, node,
											 &session->garbage));
}

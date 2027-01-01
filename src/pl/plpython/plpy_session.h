/*
 * src/pl/plpython/plpy_session.h
 */

#ifndef PLPY_SESSION_H
#define PLPY_SESSION_H

#include "executor/spi.h"
#include "lib/ilist.h"
#include "plpython.h"
#include "utils/hsearch.h"

struct PLyExecutionContext;

/*
 * What a Python object owns in the server: a saved plan or an open cursor.
 *
 * Python can free an object in any session, because the sessions share its
 * garbage collector.  Only the session that created the plan or cursor may
 * free that, and only while it exists.
 */
typedef struct PLyResource
{
	dlist_node	node;			/* in one of the lists of the owner */
	struct PLySession *owner;
	struct PLyResource **ref;	/* the object's pointer to this */
	MemoryContext mcxt;			/* holds this struct and related data */
	SPIPlanPtr	plan;
	char	   *portalname;
} PLyResource;

/* State of a session that has used PL/Python */
typedef struct PLySession
{
	PyThreadState *tstate;
	bool		holds_gil;
	bool		parked;			/* did PLy_park_hook() release it? */
	uint64		turn;			/* see PLy_begin_turn(), or 0 */
	bool		is_thread;		/* is the backend a fiber? */
	uint32		tick_seen;		/* see PLy_monitor_callback() */
	ErrorData  *interrupt;		/* a cancel that is still to be reported */

	struct PLyExecutionContext *execution_contexts; /* stack head */
	List	   *explicit_subtransactions;	/* stack head */
	PyObject   *gd;				/* the GD dictionary */
	HTAB	   *statics_hash;	/* the SD dictionaries */

	dlist_head	procedures;		/* PLyProcedure.node */
	dlist_head	resources;		/* in use by an object */
	dlist_head	garbage;		/* object freed in another session */
} PLySession;

/* NULL if this session has not used PL/Python, or is done with it */
#define PLy_session (*(PLySession **) PgCurrentPLpythonSessionRef())

extern void PLy_session_init_process(void);
extern PLySession *PLy_get_session(void);

extern bool PLy_enter(void);
extern void PLy_leave(bool entered);
extern void PLy_take_gil(void);
extern void PLy_release_gil(void);
extern void PLy_report_interrupt(void);

extern PLyResource *PLy_resource_new(PLyResource **ref, const char *name);
extern bool PLy_resource_check(PLyResource *resource);
extern void PLy_resource_release(PLyResource *resource);
extern void PLy_resource_collect(void);

#endif							/* PLPY_SESSION_H */

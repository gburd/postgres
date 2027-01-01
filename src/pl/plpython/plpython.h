/*-------------------------------------------------------------------------
 *
 * plpython.h - Python as a procedural language for PostgreSQL
 *
 * Note: this file is #include'd by each of the sub-module header files
 * (plpy_elog.h, etc).  It's therefore unnecessary for any plpython *.c
 * files to include it directly.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/pl/plpython/plpython.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PLPYTHON_H
#define PLPYTHON_H

/* postgres.h needs to be included before Python.h, as usual */
#if !defined(POSTGRES_H)
#error postgres.h must be included before plpython.h
#elif defined(Py_PYTHON_H)
#error Python.h must be included via plpython.h
#endif

/*
 * Enable Python Limited API, except in plpy_session.c
 */
#ifndef PLPYTHON_FULL_API
#define Py_LIMITED_API 0x03020000
#endif

/*
 * Pull in Python headers via a wrapper header, to control the scope of
 * the system_header pragma therein.
 */
#include "plpython_system.h"

/*
 * Can this Python run in backends that are fibers?  That needs sys.monitoring,
 * which is new in 3.12, and the GIL.  And since 3.14, Python has to be told
 * where the stack is, which 3.14.0 lacks a function for.
 */
#if PY_VERSION_HEX >= 0x030C0000 && !defined(Py_GIL_DISABLED) && \
	!(PY_VERSION_HEX >= 0x030E0000 && PY_VERSION_HEX < 0x030E0100)
#define PLPYTHON_THREAD_SAFE
#define PLPYTHON_MODULE_BACKEND_MODEL PG_MODULE_MAGIC_BACKEND_MODEL_THREAD_SAFE
#else
#define PLPYTHON_MODULE_BACKEND_MODEL PG_MODULE_MAGIC_BACKEND_MODEL_PROCESS
#endif

/* define our text domain for translations */
#undef TEXTDOMAIN
#define TEXTDOMAIN PG_TEXTDOMAIN("plpython")

#endif							/* PLPYTHON_H */

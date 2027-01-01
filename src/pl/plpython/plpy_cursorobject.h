/*
 * src/pl/plpython/plpy_cursorobject.h
 */

#ifndef PLPY_CURSOROBJECT_H
#define PLPY_CURSOROBJECT_H

#include "plpy_session.h"
#include "plpy_typeio.h"


typedef struct PLyCursorObject
{
	PyObject_HEAD
	PLyResource *resource;		/* the portal; see PLy_resource_check() */
	PLyDatumToOb result;
	bool		closed;
} PLyCursorObject;

extern void PLy_cursor_init_type(void);
extern PyObject *PLy_cursor(PyObject *self, PyObject *args);
extern PyObject *PLy_cursor_plan(PyObject *ob, PyObject *args);

#endif							/* PLPY_CURSOROBJECT_H */

/*
 * src/pl/plpython/plpy_plpymodule.h
 */

#ifndef PLPY_PLPYMODULE_H
#define PLPY_PLPYMODULE_H

#include "plpython.h"

extern PyObject *PLy_get_spi_exception(int sqlstate);

PyMODINIT_FUNC PyInit_plpy(void);

#endif							/* PLPY_PLPYMODULE_H */

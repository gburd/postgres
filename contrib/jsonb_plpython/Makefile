# contrib/jsonb_plpython/Makefile

MODULE_big = jsonb_plpython$(python_majorversion)
OBJS = \
	$(WIN32RES) \
	jsonb_plpython.o
PGFILEDESC = "jsonb_plpython - jsonb transform for plpython"

PG_CPPFLAGS = -I$(top_srcdir)/src/pl/plpython $(python_includespec) -DPLPYTHON_LIBNAME='"plpython$(python_majorversion)"'

EXTENSION = jsonb_plpython3u
DATA = jsonb_plpython3u--1.0.sql

REGRESS = jsonb_plpython
# Before Python 3.12, sessions that use it have to be processes.
REGRESS_OPTS += $(if $(filter 3.2 3.3 3.4 3.5 3.6 3.7 3.8 3.9 3.10 3.11,$(python_version)),--temp-config=$(top_srcdir)/src/test/regress/process_fallback.conf)

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/jsonb_plpython
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

# We must link libpython explicitly
ifeq ($(PORTNAME), win32)
# ... see silliness in plpython Makefile ...
SHLIB_LINK_INTERNAL += $(sort $(wildcard ../../src/pl/plpython/libpython*.a))
else
rpathdir = $(python_libdir)
SHLIB_LINK += $(python_libspec) $(python_additional_libs)
endif

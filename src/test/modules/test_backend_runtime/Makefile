# src/test/modules/test_backend_runtime/Makefile

MODULES = test_backend_runtime_threaded test_backend_runtime_prefix
EXTRA_INSTALL = contrib/dblink \
	contrib/pg_stat_statements \
	contrib/postgres_fdw \
	src/test/modules/test_radixtree
PGFILEDESC = "test_backend_runtime - tests for backends running as fibers"

EXTENSION = test_backend_runtime_threaded
DATA = test_backend_runtime_threaded--1.0.sql

TAP_TESTS = 1


ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = src/test/modules/test_backend_runtime
top_builddir = ../../../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

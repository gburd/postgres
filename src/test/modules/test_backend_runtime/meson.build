# Copyright (c) 2026, PostgreSQL Global Development Group

test_backend_runtime_sources = files(
  'test_backend_runtime.c',
  'test_backend_runtime_adoption.c',
  'test_backend_runtime_backend.c',
  'test_backend_runtime_backend_core.c',
  'test_backend_runtime_backend_interrupt.c',
  'test_backend_runtime_backend_subsystems.c',
  'test_backend_runtime_carrier.c',
  'test_backend_runtime_connection.c',
  'test_backend_runtime_dsm.c',
  'test_backend_runtime_execution.c',
  'test_backend_runtime_exit.c',
  'test_backend_runtime_pmchild.c',
  'test_backend_runtime_session.c',
  'test_backend_runtime_session_cache.c',
  'test_backend_runtime_session_guc.c',
  'test_backend_runtime_session_guc_core.c',
  'test_backend_runtime_session_guc_planner.c',
  'test_backend_runtime_thread.c',
)

if host_system == 'windows'
  test_backend_runtime_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'test_backend_runtime',
    '--FILEDESC', 'test_backend_runtime - test code for backend runtime scaffolding',])
endif

test_backend_runtime = shared_module('test_backend_runtime',
  test_backend_runtime_sources,
  kwargs: pg_test_mod_args,
)
test_install_libs += test_backend_runtime

test_backend_runtime_threaded = shared_module('test_backend_runtime_threaded',
  files('test_backend_runtime_threaded.c'),
  kwargs: pg_test_mod_args,
)
test_install_libs += test_backend_runtime_threaded

test_backend_runtime_prefix = shared_module('test_backend_runtime_prefix',
  files('test_backend_runtime_prefix.c'),
  kwargs: pg_test_mod_args,
)
test_install_libs += test_backend_runtime_prefix

test_install_data += files(
  'test_backend_runtime.control',
  'test_backend_runtime--1.0.sql',
  'test_backend_runtime_threaded.control',
  'test_backend_runtime_threaded--1.0.sql',
)

tests += {
  'name': 'test_backend_runtime',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'test_backend_runtime',
    ],
  },
  'tap': {
    'env': {
       'enable_injection_points': get_option('injection_points') ? 'yes' : 'no',
       'with_xtc': xtc.found() ? 'yes' : 'no',
    },
    'tests': [
      't/001_threaded_runtime.pl',
      't/002_threaded_bgworker_crash.pl',
      't/003_milestone_w_core_smoke.pl',
      't/010_phase16_fiber_crash_recovery.pl',
      't/011_phase16_fiber_plan_cache_teardown.pl',
      't/012_threaded_plperl_refused.pl',
      't/013_phase19_process_fallback_crash.pl',
      't/015_phase_c_concurrent_startup_storm.pl',
      't/016_carrier_loop_count.pl',
      't/017_supervision_walwriter_selfheal.pl',
      't/018_dead_end_backend.pl',
      't/019_same_loop_latch.pl',
      't/020_parallel_attach.pl',
      't/021_session_guc_owners.pl',
      't/022_guc_prefix.pl',
      't/023_bgworker_startup_publication.pl',
      't/024_wait_fd_error.pl',
      't/025_wire_cancel.pl',
      't/026_fallback_guc_bootstrap.pl',
      't/027_timezone_cache_publication.pl',
      't/028_subscription_startup_stop.pl',
      't/029_origin_session_exit.pl',
      't/030_ri_check_ownership.pl',
      't/031_orc_supervision.pl',
      't/032_promote_while_paused.pl',
      't/033_shell_commands.pl',
      't/034_database_locale.pl',
      't/035_contention_yield.pl',
    ],
  },
}

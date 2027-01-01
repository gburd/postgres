# Copyright (c) 2026, PostgreSQL Global Development Group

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

# Not a module for the server to load, but for LD_PRELOAD.
slow_lookup = shared_module('slow_lookup',
  files('slow_lookup.c'),
  dependencies: [cc.find_library('dl', required: false)],
  name_prefix: '',
  name_suffix: dlsuffix.replace('.', ''),
  install: false,
)
testprep_targets += slow_lookup

test_install_data += files(
  'test_backend_runtime_threaded.control',
  'test_backend_runtime_threaded--1.0.sql',
)

tests += {
  'name': 'test_backend_runtime',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'tap': {
    'env': {
       'enable_injection_points': get_option('injection_points') ? 'yes' : 'no',
       'SLOW_LOOKUP_LIB': slow_lookup.full_path(),
    },
    'tests': [
      't/001_threaded_runtime.pl',
      't/002_threaded_bgworker_crash.pl',
      't/010_fiber_crash.pl',
      't/011_plan_cache_teardown.pl',
      't/013_process_fallback_crash.pl',
      't/015_concurrent_startup.pl',
      't/016_carrier_loop_count.pl',
      't/017_walwriter_restart.pl',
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
      't/036_same_loop_libpq.pl',
      't/037_process_port.pl',
      't/038_copy_program.pl',
      't/039_stats_flush_interval.pl',
      't/040_client_connection_check.pl',
      't/041_timeout_during_io.pl',
      't/042_timezone_abbrev_reload.pl',
      't/043_settings_lock_deadlock.pl',
      't/044_busy_loop.pl',
      't/045_procedural_languages.pl',
      't/046_locale_settings.pl',
      't/047_config_reload.pl',
      't/048_replication_sessions.pl',
      't/050_login_reload.pl',
      't/051_login_timeout.pl',
      't/052_login_ident.pl',
      't/053_login_host_lookup.pl',
      't/054_login_ldap.pl',
      't/055_login_pam.pl',
      't/056_libpq_blocking_call.pl',
      't/057_copy_fifo.pl',
    ],
  },
}

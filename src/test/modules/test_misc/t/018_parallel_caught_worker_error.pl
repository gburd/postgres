
# Copyright (c) 2026, PostgreSQL Global Development Group

# A parallel worker's error, caught by an exception block in the leader, must
# not leave the leader waiting for a worker that already exited.  If the
# worker exits before the leader reads its ErrorResponse, the one pending flag
# covers both, and the leader must still go back and find the worker's queue
# detached.  Stopping the leader while the worker raises and exits forces
# that timing.  SIGSTOP isn't available on Windows.
use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

if ($windows_os)
{
	plan skip_all => 'SIGSTOP not supported on Windows';
}

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->start;

# f() raises in the worker after a second.  In the leader, it catches any
# error, so the worker's error is thrown and caught there.
$node->safe_psql(
	'postgres', q{
CREATE TABLE tab AS SELECT g AS x FROM generate_series(1, 2000) g;
ANALYZE tab;
CREATE FUNCTION f(int) RETURNS int LANGUAGE plpgsql PARALLEL SAFE AS $$
BEGIN
	IF pg_backend_pid() <> current_setting('test.leader_pid')::int THEN
		PERFORM pg_sleep(1);
		RAISE EXCEPTION 'error in parallel worker';
	END IF;
	BEGIN
		PERFORM pg_sleep(0.01);
	EXCEPTION WHEN OTHERS THEN
		RAISE WARNING 'leader caught: %', SQLERRM;
	END;
	RETURN 1;
END $$;
});

my $psql = $node->background_psql('postgres', on_error_stop => 0);
$psql->query_safe(
	q{
SET max_parallel_workers_per_gather = 1;
SET parallel_setup_cost = 0;
SET parallel_tuple_cost = 0;
SET min_parallel_table_scan_size = 0;
SELECT set_config('test.leader_pid', pg_backend_pid()::text, false);
});
my $leader_pid = $psql->query_safe('SELECT pg_backend_pid()');

# Bound the wait, so that a lost message fails the test instead of hanging.
my $timeout_s = int($PostgreSQL::Test::Utils::timeout_default / 3);
$psql->query_safe("SET statement_timeout = '${timeout_s}s'");

$psql->query_until(qr/start/,
	"\\echo start\nSELECT count(*), sum(f(x)) FROM tab;\n");
$node->poll_query_until('postgres',
	"SELECT count(*) > 0 FROM pg_stat_activity WHERE backend_type = 'parallel worker' AND wait_event = 'PgSleep'"
) or die "timed out waiting for the parallel worker to start";

kill 'STOP', $leader_pid;
$node->poll_query_until('postgres',
	"SELECT count(*) = 0 FROM pg_stat_activity WHERE backend_type = 'parallel worker'"
) or die "timed out waiting for the parallel worker to exit";
kill 'CONT', $leader_pid;

# The query must fail promptly.  Usually the leader catches the worker's error
# and then reports the lost connection, but the error can also land outside
# the exception block and end the query directly.
$psql->query('SELECT 1');
like(
	$psql->{stderr},
	qr/ERROR:  (?:lost connection to parallel worker|error in parallel worker)/,
	'query fails once the parallel worker has exited');
unlike(
	$psql->{stderr},
	qr/canceling statement due to statement timeout/,
	'leader does not wait for the exited worker');

$psql->quit;
$node->stop;

done_testing();

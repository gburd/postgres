
# Copyright (c) 2026, PostgreSQL Global Development Group

# A leader apply worker that learns a parallel apply worker failed must exit,
# even if user code in the leader is inside an exception block at the time.
# The parallel apply worker is held on a lock, so that it fails on a unique
# violation only while a trigger fired by the leader sleeps in an exception
# block.  The leader must report the failure as FATAL there, since the block
# would catch an ERROR and let the leader carry on with a dead worker.
use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node_publisher = PostgreSQL::Test::Cluster->new('publisher');
$node_publisher->init(allows_streaming => 'logical');
$node_publisher->append_conf('postgresql.conf',
	'logical_decoding_work_mem = 64kB');
$node_publisher->start;

my $node_subscriber = PostgreSQL::Test::Cluster->new('subscriber');
$node_subscriber->init;
$node_subscriber->start;

my $publisher_connstr = $node_publisher->connstr . ' dbname=postgres';

$node_publisher->safe_psql(
	'postgres', q{
CREATE TABLE tab_streamed (a int PRIMARY KEY);
CREATE TABLE tab_trig (a int);
CREATE PUBLICATION pub FOR TABLE tab_streamed, tab_trig;
});

# The row in tab_streamed makes the streamed transaction fail on a unique
# violation.  The trigger's sleep is cut short by the error the leader raises
# when it learns of that failure.  It must run in the leader itself, so keep
# debug_parallel_query from moving it to a parallel worker.
$node_subscriber->safe_psql(
	'postgres', qq{
CREATE TABLE tab_streamed (a int PRIMARY KEY);
INSERT INTO tab_streamed VALUES (1);
CREATE TABLE tab_trig (a int);
CREATE FUNCTION trig_fn() RETURNS trigger LANGUAGE plpgsql
SET debug_parallel_query = off AS \$\$
BEGIN
	BEGIN
		PERFORM pg_sleep($PostgreSQL::Test::Utils::timeout_default);
	EXCEPTION WHEN OTHERS THEN
		RAISE WARNING 'trigger caught: %', SQLERRM;
	END;
	RETURN NEW;
END \$\$;
CREATE TRIGGER trig BEFORE INSERT ON tab_trig
	FOR EACH ROW EXECUTE FUNCTION trig_fn();
ALTER TABLE tab_trig ENABLE ALWAYS TRIGGER trig;
});
$node_subscriber->safe_psql('postgres',
	"CREATE SUBSCRIPTION sub CONNECTION '$publisher_connstr' PUBLICATION pub WITH (copy_data = false, streaming = parallel)"
);
$node_subscriber->wait_for_subscription_sync($node_publisher, 'sub');

my $lock = $node_subscriber->background_psql('postgres');
$lock->query_safe('BEGIN; LOCK TABLE tab_streamed IN ACCESS EXCLUSIVE MODE');

my $offset = -s $node_subscriber->logfile;

# A streamed transaction, applied by a parallel apply worker that blocks on
# the lock.
my $streamed = $node_publisher->background_psql('postgres');
$streamed->query_safe(
	'BEGIN; INSERT INTO tab_streamed SELECT generate_series(1, 5000)');
$node_subscriber->poll_query_until('postgres',
	"SELECT count(*) > 0 FROM pg_stat_activity WHERE backend_type = 'logical replication parallel worker' AND wait_event_type = 'Lock'"
) or die "timed out waiting for the parallel apply worker to block";

# A small transaction, applied by the leader, which fires the trigger.
$node_publisher->safe_psql('postgres', 'INSERT INTO tab_trig VALUES (1)');
$node_subscriber->poll_query_until('postgres',
	"SELECT count(*) > 0 FROM pg_stat_activity WHERE backend_type = 'logical replication apply worker' AND wait_event = 'PgSleep'"
) or die "timed out waiting for the leader to enter the trigger";

# Let the parallel apply worker run into the unique violation.
$lock->query_safe('COMMIT');
$lock->quit;

# Wait until the leader either exits or the trigger catches its error.
$node_subscriber->wait_for_log(
	qr/(?:ERROR|FATAL): ( [A-Z0-9]+:)? (?:logical replication parallel apply worker exited due to error|lost connection to the logical replication parallel apply worker)|WARNING: ( [A-Z0-9]+:)? trigger caught/,
	$offset);
ok( $node_subscriber->log_contains(
		qr/FATAL: ( [A-Z0-9]+:)? logical replication parallel apply worker exited due to error/,
		$offset),
	'parallel apply worker failure is FATAL inside an exception block');

$streamed->query_safe('ROLLBACK');
$streamed->quit;

$node_subscriber->stop('fast');
$node_publisher->stop('fast');

done_testing();

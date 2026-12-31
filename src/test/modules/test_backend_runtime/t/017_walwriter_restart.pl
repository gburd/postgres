# Copyright (c) 2026, PostgreSQL Global Development Group
#
# A WAL writer that exits cleanly while the server runs is started again, and
# the server keeps serving meanwhile.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

use Time::HiRes qw(usleep);

my $node = PostgreSQL::Test::Cluster->new('supervision_walwriter_selfheal');

$node->init;
$node->append_conf(
	'postgresql.conf', q{
autovacuum = off
io_method = sync
wal_writer_delay = 200
log_min_messages = debug1
});
$node->start;
$node->safe_psql('postgres', 'CREATE EXTENSION test_backend_runtime_threaded');

is($node->safe_psql('postgres', 'SHOW multithreaded'), 'on',
	'threaded runtime enabled for the supervision fixture');

# Establish a durability baseline so we can prove the server kept serving
# (and kept committing) across the WAL writer's clean-exit relaunch.
$node->safe_psql('postgres', q{
	CREATE TABLE selfheal_probe(id int primary key, v text);
	INSERT INTO selfheal_probe VALUES (1, 'before');
});
is($node->safe_psql('postgres', 'SELECT v FROM selfheal_probe WHERE id = 1'),
	'before', 'baseline row visible before the WAL writer is touched');

# Find the WAL writer's signal pid via pg_stat_activity
# (PostmasterChildSignalPid publishes the fiber's logical id).
sub walwriter_pid
{
	return $node->safe_psql('postgres',
		q{SELECT pid FROM pg_stat_activity WHERE backend_type = 'walwriter'}
	);
}

my $original_pid = walwriter_pid();
isnt($original_pid, '', 'WAL writer is visible in pg_stat_activity');

my $log_start = -s $node->logfile;

# Fibers share the postmaster's OS pid, so ask for the exit through the
# WAL writer's logical interrupt, which is where a SIGTERM is routed.
is($node->safe_psql('postgres',
		'SELECT test_backend_runtime_request_walwriter_exit()'),
	't', 'clean-exit request delivered to the WAL writer');

my $relaunched_pid;
for (1 .. 100)
{
	my $pid = walwriter_pid();
	if ($pid ne '' && $pid ne $original_pid)
	{
		$relaunched_pid = $pid;
		last;
	}
	usleep(100_000);
}
ok(defined $relaunched_pid,
	'WAL writer was relaunched with a new pid after a clean SIGTERM exit');

# The server must have kept running throughout: no crash-recovery log lines,
# and ordinary SQL keeps working.
$node->safe_psql('postgres',
	q{INSERT INTO selfheal_probe VALUES (2, 'after-clean-exit')});
is($node->safe_psql('postgres',
		'SELECT v FROM selfheal_probe WHERE id = 2'),
	'after-clean-exit',
	'server kept serving SQL across the WAL writer clean-exit relaunch');

my $log_after_case1 = slurp_file($node->logfile, $log_start);
unlike($log_after_case1, qr/terminating threaded server runtime/,
	'a clean WAL writer exit did NOT trigger the crash-fail-stop path');

$node->stop;

done_testing();

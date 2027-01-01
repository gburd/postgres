# Copyright (c) 2026, PostgreSQL Global Development Group

# A query that only computes must not keep the sessions that share its thread
# from their I/O.  Each check below took minutes or more when the thread asked
# the kernel about finished I/O only twice a second.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('busy_loop');
$node->init;
$node->append_conf(
	'postgresql.conf', q{
carrier_loops = 1
autovacuum = off
max_parallel_workers_per_gather = 0
});
$node->start;

# Use two sessions that compute, because giving up the thread in turns is harder
# than giving it up alone.
my @busy;
my @busy_pids;
for my $i (0 .. 1)
{
	$busy[$i] = $node->background_psql('postgres', on_error_stop => 0);
	$busy_pids[$i] = $busy[$i]->query_safe('SELECT pg_backend_pid()');
	$busy[$i]->query_until(
		qr/start/, q{
\echo start
DO $$ BEGIN LOOP END LOOP; END $$;
});
}

# A sort that writes its memory to a file does not look for a cancel between
# two writes, unless the code for temporary files does.
my $sort = $node->background_psql('postgres', on_error_stop => 0);
my $pid = $sort->query_safe('SELECT pg_backend_pid()');
$sort->query_safe(q{SET work_mem = '64MB'});
$sort->query_until(
	qr/start/, q{
\echo start
SELECT count(*) FROM
	(SELECT x FROM (SELECT generate_series(1, 2000000000) x) s ORDER BY x DESC) t;
});
ok( $node->poll_query_until(
		'postgres', 'SELECT count(*) > 0 FROM pg_ls_tmpdir()'),
	'the sort writes to a temporary file');
$node->safe_psql('postgres', "SELECT pg_cancel_backend($pid)");
is($sort->query('SELECT 5'), '5', 'the sort can be canceled');
like($sort->{stderr}, qr/canceling statement due to user request/,
	'and reports that');
$sort->quit;

# Each query waits for the client once.
my ($stdout, $stderr) = ('', '');
my $h = IPC::Run::start(
	[
		'pgbench', '--no-vacuum', '--client' => 1, '--transactions' => 500,
		'--file' => '-', '--host' => $node->host, '--port' => $node->port,
		'postgres'
	],
	'<' => \'SELECT 1;',
	'>' => \$stdout,
	'2>' => \$stderr,
	my $timer = IPC::Run::timeout($PostgreSQL::Test::Utils::timeout_default));
my $ok = eval { $h->finish; };
$h->kill_kill unless $ok;
ok($ok, 'a client gets answers to 500 queries');

# Wakeups that a backend got while it was idle must not slow down a computation
# later.  Canceling an idle session only wakes it.  Do so more often than its
# self-pipe has room for.
$node->safe_psql('postgres', "SELECT pg_cancel_backend($_)") for @busy_pids;
my $idle = $node->background_psql('postgres');
my $idle_pid = $idle->query_safe('SELECT pg_backend_pid()');
$node->pgbench(
	'--no-vacuum --client=1 --transactions=70000',
	0,
	[qr/processed: 70000/],
	[qr/^$/],
	'wake an idle session many times',
	{ '044_wake' => "SELECT pg_cancel_backend($idle_pid);" });
my $start = time;
$idle->query_safe(
	'SELECT count(*) FROM generate_series(1, 3000000) g WHERE g % 7 = 0');
cmp_ok(time - $start, '<', 20, 'and it still computes at full speed');
$idle->quit;

$_->quit for @busy;
$node->stop;
done_testing();

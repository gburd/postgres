# Copyright (c) 2026, PostgreSQL Global Development Group

# Connections to process_port get a process, the others a fiber.  Check that
# only the former can load a library that is not marked safe to run in a
# thread, and that sessions of the two kinds can wait for each other, notify
# each other, and cancel or terminate each other.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

my $node = PostgreSQL::Test::Cluster->new('process_port');
my $process_port = PostgreSQL::Test::Cluster::get_free_port();
$node->init;
$node->append_conf(
	'postgresql.conf', qq{
process_port = $process_port
shared_memory_type = sysv
carrier_loops = 2
max_connections = 60
});
$node->start;

my %connstr = (
	fiber => $node->connstr('postgres'),
	process => $node->connstr('postgres') . " port=$process_port");

# Which kind a session is shows in whether its pid is that of a process.
my %pid;
foreach my $kind (sort keys %connstr)
{
	$pid{$kind} = $node->safe_psql('postgres', 'SELECT pg_backend_pid()',
		connstr => $connstr{$kind});
}
cmp_ok($pid{fiber}, '>', 2**22, 'a fiber has an id that no process can have');
cmp_ok($pid{process}, '<=', 2**22, 'a connection to process_port is a process');

# test_radixtree is not marked safe to run in a thread.
my ($ret, $stdout, $stderr) =
  $node->psql('postgres', 'CREATE EXTENSION test_radixtree',
	connstr => $connstr{fiber});
isnt($ret, 0, 'a fiber cannot load the library');
like($stderr, qr/Set "process_port" and connect to that port/,
	'the error says how to use it');
$node->safe_psql('postgres', 'CREATE EXTENSION test_radixtree',
	connstr => $connstr{process});
$node->safe_psql('postgres', 'SELECT test_radixtree()',
	connstr => $connstr{process});
pass('a process can use it');

$node->safe_psql('postgres',
	'CREATE TABLE t (id int PRIMARY KEY, v int); INSERT INTO t VALUES (1, 0)');

foreach my $first (sort keys %connstr)
{
	my $second = $first eq 'fiber' ? 'process' : 'fiber';
	my $label = "$first and $second";
	my $one =
	  $node->background_psql('postgres', connstr => $connstr{$first});
	my $two = $node->background_psql(
		'postgres',
		connstr => $connstr{$second},
		on_error_stop => 0);
	my $one_pid = $one->query_safe('SELECT pg_backend_pid()');
	my $two_pid = $two->query_safe('SELECT pg_backend_pid()');

	# The second waits for a row lock until the first commits.
	$one->query_safe('BEGIN; UPDATE t SET v = v + 1');
	$two->query_until(
		qr/start/, q{
\echo start
UPDATE t SET v = v + 1;
});
	ok( $node->poll_query_until(
			'postgres',
			"SELECT pg_blocking_pids($two_pid) = ARRAY[$one_pid]"),
		"$label: the second waits for the first");
	$one->query_safe('COMMIT');
	is($two->query_safe('SELECT count(*) FROM t'), '1', "$label: and goes on");

	$two->query_safe('LISTEN c');
	$one->query_safe("NOTIFY c, 'hello'");
	my $received = '';
	for (1 .. 10 * $PostgreSQL::Test::Utils::timeout_default)
	{
		$received = $two->query('SELECT 1');
		last if $received =~ /hello/;
		usleep(100_000);
	}
	like($received, qr/hello/, "$label: the second is notified");

	# Sleep in this session, not in a parallel worker.
	$two->query_safe('SET debug_parallel_query = off');
	$two->{stderr} = '';
	$two->query_until(
		qr/start/, q{
\echo start
SELECT pg_sleep(600);
});
	ok( $node->poll_query_until(
			'postgres',
			"SELECT wait_event = 'PgSleep' FROM pg_stat_activity WHERE pid = $two_pid"
		),
		"$label: the second sleeps");
	is($one->query_safe("SELECT pg_cancel_backend($two_pid)"),
		't', "$label: the first cancels the second");
	is($two->query('SELECT 5'), '5', "$label: which can go on");
	like($two->{stderr}, qr/canceling statement due to user request/,
		"$label: and saw the cancel");

	is($one->query_safe("SELECT pg_terminate_backend($two_pid, 60000)"),
		't', "$label: the first terminates the second");
	$two->{run}->finish;
	$one->quit;
}

# Many sessions of both kinds that keep waiting for each other's locks.
$node->pgbench('-i -s 1 -q', 0, [qr/^$/], [qr/done in/], 'initialize pgbench');
my @load = ('pgbench', '--no-vacuum', '--client' => 12, '--jobs' => 4,
	'--transactions' => 300, '--host' => $node->host, 'postgres');
my ($out, $err) = ('', '');
my $h = IPC::Run::start([ @load, '--port' => $process_port ],
	'>' => \$out, '2>' => \$err);
$node->command_ok([ @load, '--port' => $node->port ],
	'load on fibers beside processes');
ok($h->finish, 'load on processes beside fibers') or diag($err);
is( $node->safe_psql(
		'postgres', q{
SELECT count(*) = 7200 AND
	sum(delta) = (SELECT sum(abalance) FROM pgbench_accounts) AND
	sum(delta) = (SELECT sum(bbalance) FROM pgbench_branches)
FROM pgbench_history}),
	't',
	'no update was lost');

# A program that a fiber waits for must not hold up a new process, nor may the
# process keep the program's input open.
my $dir = PostgreSQL::Test::Utils::tempdir();
my $copy = $node->background_psql('postgres');
$copy->query_until(
	qr/start/, qq{
\\echo start
COPY t (id) FROM PROGRAM 'while ! test -e $dir/go; do sleep 0.1; done; echo 2';
});
my $process =
  $node->background_psql('postgres', connstr => $connstr{process});
is($process->query_safe('SELECT 1'),
	'1', 'a process starts during COPY FROM PROGRAM');
append_to_file("$dir/go", "x\n");
is($copy->query_safe('SELECT count(*) FROM t'), '2', 'and COPY goes on');
$copy->query_until(
	qr/start/, qq{
\\echo start
COPY (SELECT 1 FROM pg_sleep(1)) TO PROGRAM 'cat > /dev/null';
});
my $process2 =
  $node->background_psql('postgres', connstr => $connstr{process});
$process2->query_safe('SELECT 1');
is($copy->query_safe('SELECT 3'), '3', 'COPY TO PROGRAM sees the end of input');
$copy->quit;

# When a backend crashes, no process is left that could still write, even one
# that does not wait for anything.
my $busy = $process->query_safe('SELECT pg_backend_pid()');
my $victim = $process2->query_safe('SELECT pg_backend_pid()');
$process->query_until(
	qr/start/, q{
\echo start
DO $$ BEGIN LOOP END LOOP; END $$;
});
ok( $node->poll_query_until(
		'postgres',
		"SELECT state = 'active' FROM pg_stat_activity WHERE pid = $busy"),
	'a process is busy');
kill 'KILL', $victim;
for (1 .. 10 * $PostgreSQL::Test::Utils::timeout_default)
{
	last if !-e $node->data_dir . '/postmaster.pid';
	usleep(100_000);
}
ok(!-e $node->data_dir . '/postmaster.pid', 'the server exits');
ok(!kill(0, $busy), 'and the busy process is gone');
$process->{run}->finish;
$process2->{run}->finish;
$node->_update_pid(0);
$node->start;
is($node->safe_psql('postgres', 'SELECT 1'), '1', 'the server starts again');

$node->stop;
done_testing();

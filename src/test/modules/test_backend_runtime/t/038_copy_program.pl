# Copyright (c) 2026, PostgreSQL Global Development Group

# COPY ... PROGRAM must not block the thread it runs on.  With one loop, every
# session shares that thread, so a second session shows whether it does.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

my $node = PostgreSQL::Test::Cluster->new('copy_program');
$node->init;
$node->append_conf('postgresql.conf', 'carrier_loops = 1');
$node->start;
$node->safe_psql('postgres', 'CREATE TABLE t (a text)');

my $dir = PostgreSQL::Test::Utils::tempdir();
my $timeout = $PostgreSQL::Test::Utils::timeout_default;

# Run a query that would hang if the thread were blocked.
sub other_session
{
	my ($query) = @_;
	my $timed_out;
	my ($ret, $stdout) = $node->psql(
		'postgres', $query,
		timeout => $timeout,
		timed_out => \$timed_out);
	if ($timed_out)
	{
		$node->stop('immediate', fail_ok => 1);
		die "timed out: $query";
	}
	return $stdout;
}

# The programs wait for a file that the other session's success creates.
my $psql = $node->background_psql('postgres', on_error_stop => 0);
$psql->query_until(
	qr/start/, qq{
\\echo start
COPY t FROM PROGRAM 'while ! test -e $dir/go1; do sleep 0.1; done; echo x';
});
is(other_session('SELECT 1'), '1', 'a session runs during COPY FROM PROGRAM');
append_to_file("$dir/go1", "x\n");
is($psql->query_safe('SELECT count(*) FROM t'), '1', 'and COPY gets its row');

# More than the pipe holds, for a program that does not read yet.
$psql->query_until(
	qr/start/, qq{
\\echo start
COPY (SELECT repeat('y', 1000) FROM generate_series(1, 5000)) TO PROGRAM 'while ! test -e $dir/go2; do sleep 0.1; done; cat > $dir/out';
});
is(other_session('SELECT 1'), '1', 'a session runs during COPY TO PROGRAM');
append_to_file("$dir/go2", "x\n");
$psql->query_safe('SELECT 1');
is(-s "$dir/out", 5000 * 1001, 'and the program gets all data');

# The program is a client of the same thread.
my $client = 'psql -X -At -h ' . $node->host . ' -p ' . $node->port;
other_session(
	qq{TRUNCATE t; COPY t FROM PROGRAM '$client -d postgres -c "SELECT 42"'});
is(other_session('SELECT a FROM t'), '42', 'a program can be a client');

# Failures.
my ($ret, $stdout, $stderr) =
  $node->psql('postgres', "COPY t FROM PROGRAM 'exit 3'");
like($stderr, qr/program "exit 3" failed.*exit code 3/s, 'exit status of a source');
($ret, $stdout, $stderr) = $node->psql('postgres',
	"COPY (SELECT repeat('y', 1000) FROM generate_series(1, 5000)) TO PROGRAM 'exit 4'"
);
like($stderr, qr/program "exit 4" failed.*exit code 4/s, 'exit status of a sink');
$node->safe_psql('postgres',
	"COPY (SELECT repeat('y', 1000) FROM generate_series(1, 5000)) TO PROGRAM 'cat > /dev/null'"
);

# Requests to end the query or session reach the program.
foreach my $how ('cancel', 'terminate', 'statement_timeout')
{
	my $s = $node->background_psql('postgres', on_error_stop => 0);
	my $pid = $s->query_safe('SELECT pg_backend_pid()');
	$s->query_safe("SET statement_timeout = '1s'")
	  if $how eq 'statement_timeout';
	$s->query_until(
		qr/start/, qq{
\\echo start
COPY t FROM PROGRAM 'echo \$\$ > $dir/$how; exec sleep 600';
});
	wait_for_file("$dir/$how", qr/\d+\n/);
	my $program = slurp_file("$dir/$how");
	chomp $program;
	other_session("SELECT pg_${how}_backend($pid)")
	  if $how ne 'statement_timeout';
	if ($how eq 'terminate')
	{
		$s->{run}->finish;
	}
	else
	{
		is($s->query('SELECT 5'), '5', "$how: the session goes on");
		$s->quit;
	}
	my $gone = 0;
	for (1 .. 10 * $timeout)
	{
		last if $gone = !kill(0, $program);
		usleep(100_000);
	}
	ok($gone, "$how: the program is gone");
}

$psql->quit;
$node->stop;
done_testing();

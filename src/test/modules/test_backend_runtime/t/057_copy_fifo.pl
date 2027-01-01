# Copyright (c) 2026, PostgreSQL Global Development Group

# COPY must not block the thread it runs on while it waits for the other end of
# a FIFO, which can be a session on the same thread.
use strict;
use warnings FATAL => 'all';

use POSIX qw(mkfifo);
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $timeout = $PostgreSQL::Test::Utils::timeout_default;
my $fifo = PostgreSQL::Test::Utils::tempdir() . '/fifo';
plan skip_all => 'no FIFOs here' unless mkfifo($fifo, 0600);

my $node = PostgreSQL::Test::Cluster->new('copy_fifo');
$node->init;
$node->append_conf('postgresql.conf', "carrier_loops = 1\n");
$node->start;
$node->safe_psql('postgres', 'CREATE TABLE t (a text)');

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

# Each end waits for the other.  Send more than a FIFO holds.
my $send = "COPY (SELECT repeat('x', 1000) FROM generate_series(1, 5000)) TO '$fifo'";
my $receive = "COPY t FROM '$fifo'";
my $psql = $node->background_psql('postgres', on_error_stop => 0);
foreach my $first ($send, $receive)
{
	other_session('TRUNCATE t');
	$psql->query_until(qr/start/, "\\echo start\n$first;\n");
	is(other_session('SELECT 1'), '1', 'a session runs while COPY waits');
	other_session($first eq $send ? $receive : $send);
	$psql->query_safe('SELECT 1');
	is(other_session('SELECT count(*), sum(length(a)) FROM t'),
		'5000|5000000', 'all data arrives');
}

foreach my $query ($send, $receive)
{
	my $pid = $psql->query_safe('SELECT pg_backend_pid()');
	$psql->query_until(qr/start/, "\\echo start\n$query;\n");
	ok( $node->poll_query_until(
			'postgres',
			"SELECT state = 'active' AND query LIKE 'COPY%' FROM pg_stat_activity WHERE pid = $pid"
		),
		'COPY has started');
	other_session("SELECT pg_cancel_backend($pid)");
	is($psql->query('SELECT 5'), '5', 'the session goes on after a cancel');
	like($psql->{stderr}, qr/canceling statement due to user request/,
		'and reports it');
	$psql->{stderr} = '';

	$psql->query_safe("SET statement_timeout = '100ms'");
	$psql->query($query);
	like($psql->{stderr}, qr/canceling statement due to statement timeout/,
		'statement_timeout');
	$psql->{stderr} = '';
	$psql->query_safe('RESET statement_timeout');
}

# The reader goes away early.
$psql->query_until(qr/start/, "\\echo start\n$send;\n");
open(my $reader, '<', $fifo) or die "could not open $fifo: $!";
sysread($reader, my $buf, 10);
close($reader);
$psql->query('SELECT 1');
like($psql->{stderr}, qr/could not write to COPY file: Broken pipe/,
	'the reader goes away');

$psql->quit;
$node->stop;
done_testing();

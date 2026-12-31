# Copyright (c) 2026, PostgreSQL Global Development Group

# A backend can be a libpq client of the server it runs in.  With one loop,
# both ends of such a connection share a thread, so libpq must not block that
# thread while it waits for the other end.  Send more than the socket buffers
# hold, so that libpq has to wait.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('same_loop_libpq');
$node->init;
$node->append_conf('postgresql.conf', 'carrier_loops = 1');
$node->start;

my ($host, $port) = ($node->host, $node->port);
$node->safe_psql(
	'postgres', qq{
CREATE EXTENSION postgres_fdw;
CREATE EXTENSION dblink;
CREATE SERVER loopback FOREIGN DATA WRAPPER postgres_fdw
	OPTIONS (host '$host', port '$port', dbname 'postgres');
CREATE USER MAPPING FOR CURRENT_USER SERVER loopback;
CREATE TABLE t (a text);
CREATE FOREIGN TABLE ft (a text) SERVER loopback
	OPTIONS (table_name 't', batch_size '5000');
});

my %query = (
	'postgres_fdw batch insert' =>
	  q{INSERT INTO ft SELECT repeat('x', 1000) FROM generate_series(1, 20000)},
	'dblink statement' =>
	  qq{SELECT dblink_exec('host=$host port=$port dbname=postgres',
		'INSERT INTO t VALUES (''' || repeat('y', 5000000) || ''')')});

foreach my $name (sort keys %query)
{
	my $timed_out;
	my $ret = $node->psql(
		'postgres', $query{$name},
		timeout => $PostgreSQL::Test::Utils::timeout_default,
		timed_out => \$timed_out);

	# If the thread is blocked, only an immediate shutdown can end the server.
	if ($timed_out)
	{
		$node->stop('immediate', fail_ok => 1);
		die "$name: timed out";
	}
	is($ret, 0, "$name succeeds");
}

is($node->safe_psql('postgres', 'SELECT count(*) FROM t'),
	'20001', 'all rows arrived');

$node->stop;
done_testing();

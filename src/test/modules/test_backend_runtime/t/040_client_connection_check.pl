# Copyright (c) 2026, PostgreSQL Global Development Group

# With client_connection_check_interval, a backend that runs a query looks from
# time to time whether its client is still there.  It does so with a wait that
# has a timeout of zero, which must report the events that are ready.
use strict;
use warnings FATAL => 'all';

use IPC::Run;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('client_connection_check');
$node->init;
$node->start;

my ($ret, $stdout, $stderr) =
  $node->psql('postgres', 'SET client_connection_check_interval = 100');
plan skip_all => 'client_connection_check_interval is not supported here'
  if $ret != 0;

my ($in, $out) = ('', '');
my $client = IPC::Run::start(
	[
		'psql', '--no-psqlrc', '--quiet',
		'--dbname' => $node->connstr('postgres') . ' application_name=lost',
		'--command' => 'SET client_connection_check_interval = 100',
		'--command' => 'SELECT pg_sleep(3600)'
	],
	'<' => \$in,
	'>' => \$out,
	'2>&1');
$node->poll_query_until(
	'postgres', q{
	SELECT count(*) = 1 FROM pg_stat_activity
	WHERE application_name = 'lost' AND wait_event = 'PgSleep'})
  or die 'the query did not start';

$client->signal('KILL');
$client->finish;
ok( $node->poll_query_until(
		'postgres', q{
	SELECT count(*) = 0 FROM pg_stat_activity
	WHERE application_name = 'lost'}),
	'a backend notices during a query that its client is gone');

$node->stop('immediate');
done_testing();

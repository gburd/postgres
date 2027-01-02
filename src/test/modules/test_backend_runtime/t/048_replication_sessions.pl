# Copyright (c) 2026, PostgreSQL Global Development Group

# What a session or WAL sender remembers about replication must be its own,
# although all of them are in one process.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $primary = PostgreSQL::Test::Cluster->new('primary');
$primary->init(allows_streaming => 1);
$primary->append_conf('postgresql.conf',
	"synchronous_standby_names = '2 (standby1, standby2)'");
$primary->start;
$primary->backup('backup');

my $standby = PostgreSQL::Test::Cluster->new('standby1');
$standby->init_from_backup($primary, 'backup', has_streaming => 1);
$standby->start;
my $standby2 = PostgreSQL::Test::Cluster->new('standby2');
$standby2->init_from_backup($primary, 'backup', has_streaming => 1);
$standby2->start;

# Each WAL sender logs once that its standby has become synchronous.  It does so
# when it gets a reply, and the next one can be wal_receiver_status_interval
# away.
ok( $primary->poll_query_until(
		'postgres',
		"SELECT count(*) = 2 FROM pg_stat_replication WHERE sync_state = 'sync'"
	),
	'two standbys are synchronous');
$primary->wait_for_catchup($_) for ($standby, $standby2);
$primary->wait_for_log(qr/standby "$_" is now a synchronous/)
  for ('standby1', 'standby2');
my @announced =
  slurp_file($primary->logfile) =~ /standby "(\w+)" is now a synchronous/g;
is("@{[sort @announced]}", 'standby1 standby2', 'both are announced, once');

# The end of recovery is reported to each client, with the answer to its next
# query.
my @session = map { $standby->background_psql('postgres') } (1 .. 3);
is(hot_standby(\@session), 'on on on', 'clients know of hot standby');
$standby->promote;
is(hot_standby(\@session), 'off off off', 'all clients learn of its end');
$_->quit for @session;

$standby->stop;
$standby2->stop;
$primary->stop;
done_testing();

# What does psql think of in_hot_standby in each session?
sub hot_standby
{
	my ($sessions) = @_;
	my @result;
	foreach my $session (@$sessions)
	{
		$session->query_safe('SELECT 1');
		my $info = $session->query_safe('\conninfo');
		push @result, $info =~ /Hot Standby\s*\|\s*(\w+)/ ? $1 : "? ($info)";
	}
	return join(' ', @result);
}

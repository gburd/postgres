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
$primary->start;
$primary->backup('backup');

my $standby = PostgreSQL::Test::Cluster->new('standby1');
$standby->init_from_backup($primary, 'backup', has_streaming => 1);
$standby->start;
$primary->wait_for_catchup($standby);

# The end of recovery is reported to each client, with the answer to its next
# query.
my @session = map { $standby->background_psql('postgres') } (1 .. 3);
is(hot_standby(\@session), 'on on on', 'clients know of hot standby');
$standby->promote;
is(hot_standby(\@session), 'off off off', 'all clients learn of its end');
$_->quit for @session;

$standby->stop;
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

# Copyright (c) 2026, PostgreSQL Global Development Group

# When the configuration is reloaded, the postmaster changes the settings that
# the whole server shares, and each session changes those of its own.  Neither
# may get in the way of the other.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

my $node = PostgreSQL::Test::Cluster->new('config_reload');
$node->init;
$node->append_conf(
	'postgresql.conf', q{
autovacuum = off
fsync = on
wal_sync_method = fdatasync
});
$node->start;

# A session keeps its WAL file open.  If wal_sync_method changes to one that
# syncs by a flag of the open file, the session has to open the file again, or
# else its commits are not durable.  Look at the flags where that is easy.
SKIP:
{
	skip 'needs /proc/PID/fdinfo and open_datasync', 2
	  unless -d '/proc/self/fdinfo'
	  && $node->safe_psql('postgres',
		"SELECT 'open_datasync' = ANY(enumvals) FROM pg_settings WHERE name = 'wal_sync_method'"
	  ) eq 't';

	my $session = $node->background_psql('postgres');
	$session->query_safe('CREATE TABLE t (a int)');
	$session->query_safe('INSERT INTO t VALUES (1)');
	is(count_plain_wal_files($node), 1, 'a session has a WAL file open');

	$node->append_conf('postgresql.conf', 'wal_sync_method = open_datasync');
	$node->reload;
	for (1 .. 10 * $PostgreSQL::Test::Utils::timeout_default)
	{
		last
		  if $session->query_safe('SHOW wal_sync_method') eq 'open_datasync';
		usleep(100_000);
	}
	$session->query_safe('INSERT INTO t VALUES (2)');
	is(count_plain_wal_files($node),
		0, 'it opens the file with O_DSYNC after the change');
	$session->quit;
}

# A session that reloads takes defaults from the environment, as the postmaster
# does, but those are weaker than the file, and the session must not change what
# the server uses.
$node->stop;
{
	local $ENV{PGPORT} = 1;
	PostgreSQL::Test::Utils::system_or_bail(
		'pg_ctl', '--wait',
		'--pgdata' => $node->data_dir,
		'--log' => $node->logfile, 'start');
	$node->_update_pid(1);
}
my $session = $node->background_psql('postgres');
my $port = $session->query_safe('SHOW port');
is($port, $node->port, 'the port comes from the file');
$node->append_conf('postgresql.conf', "log_line_prefix = 'reloaded '");
$node->reload;
ok( $node->poll_query_until(
		'postgres', "SELECT current_setting('log_line_prefix') = 'reloaded '"),
	'the configuration is reloaded');
$session->query_safe('SELECT 1');
is($session->query_safe('SHOW port'), $port, 'and still does');
$session->quit;

# The launcher warns if it finds a bad value after a reload.
$node->append_conf(
	'postgresql.conf', q{
autovacuum = on
autovacuum_worker_slots = 4
});
$node->restart;
ok( $node->poll_query_until(
		'postgres',
		"SELECT count(*) = 1 FROM pg_stat_activity WHERE backend_type = 'autovacuum launcher'"
	),
	'the autovacuum launcher is running');
my $log_start = -s $node->logfile;
$node->append_conf('postgresql.conf', 'autovacuum_max_workers = 6');
$node->reload;
$node->wait_for_log(
	qr/"autovacuum_max_workers" \(6\) should be less than or equal to/,
	$log_start);
pass('the launcher warns about a bad value');

$node->stop;
done_testing();

# Count the WAL files that the server has open for writing without O_DSYNC.
sub count_plain_wal_files
{
	my ($node) = @_;
	my $pid = $node->{_pid};
	my $count = 0;

	foreach my $fd (glob "/proc/$pid/fd/*")
	{
		my $file = readlink($fd) // '';
		next unless $file =~ m{/pg_wal/[0-9A-F]{24}$};
		my ($flags) =
		  slurp_file($fd =~ s{/fd/}{/fdinfo/}r) =~ /^flags:\s+(\d+)/m;
		$flags = oct($flags);
		$count++ if ($flags & 3) != 0 && ($flags & 010000) == 0;
	}
	return $count;
}

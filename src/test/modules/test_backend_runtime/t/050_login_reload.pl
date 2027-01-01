# Copyright (c) 2026, PostgreSQL Global Development Group

# Logins use the postmaster's copy of pg_hba.conf.  A reload must not free the
# line that a login has chosen while that login waits for its client.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('login_reload');
$node->init;
$node->append_conf('postgresql.conf', "log_connections = all\n");
$node->start;
plan skip_all => 'raw connections are unavailable'
  unless $node->raw_connect_works;

$node->safe_psql('postgres', q{CREATE USER u PASSWORD 'secret'});
my $hba = $node->data_dir . '/pg_hba.conf';
unlink($hba);
append_to_file($hba, "local all u password\nlocal all all trust\n");
$node->reload;

# Each of these clients has been asked for its password when it goes on.
sub start_login
{
	my $sock = $node->raw_connect;
	my $body = pack('N', 3 << 16) . "user\0u\0database\0postgres\0\0";

	$sock->syswrite(pack('N', 4 + length $body) . $body);
	$sock->sysread(my $request, 9);
	is(unpack('H*', $request), '520000000800000003', 'asked for a password');
	return $sock;
}

for my $round (1 .. 5)
{
	my @clients = map { start_login() } 1 .. 3;

	# The second reload can free what the first one replaced.
	for (1 .. 2)
	{
		my $offset = -s $node->logfile;
		append_to_file($hba, "# round $round\n");
		$node->reload;
		$node->wait_for_log(qr/received SIGHUP/, $offset);
		$node->safe_psql('postgres', 'SELECT 1');
	}

	foreach my $sock (@clients)
	{
		my $offset = -s $node->logfile;
		$sock->syswrite('p' . pack('N', 11) . "secret\0");
		$sock->sysread(my $reply, 9);
		is(unpack('H*', $reply // ''),
			'520000000800000000', "round $round: the login succeeds");
		$node->wait_for_log(
			qr/identity="u" method=password \(\Q$hba\E:1\)/, $offset);
		$sock->close;
	}
}

# Sessions read the file themselves for this view, at the same time.
$node->pgbench(
	'--no-vacuum --client=8 --jobs=4 --transactions=200',
	0,
	[qr/processed: 1600\/1600/],
	[qr/^$/],
	'sessions can read pg_hba_file_rules at once',
	{ '050_hba_rules' => 'SELECT count(*) FROM pg_hba_file_rules;' });

$node->stop;
done_testing();

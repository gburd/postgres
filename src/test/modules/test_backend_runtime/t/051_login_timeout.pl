# Copyright (c) 2026, PostgreSQL Global Development Group

# authentication_timeout and a shutdown must end a login that waits for its
# client, in each phase in which it can.
use strict;
use warnings FATAL => 'all';

use File::Copy;
use FindBin;
use IO::Select;
use IO::Socket::INET;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time);

my $have_ssl = check_pg_config("#define USE_OPENSSL 1");
my $have_gss = check_pg_config("#define ENABLE_GSS 1");

my $node = PostgreSQL::Test::Cluster->new('login_timeout');
$node->init;
$node->append_conf(
	'postgresql.conf', qq{
carrier_loops = 1
listen_addresses = '127.0.0.1'
authentication_timeout = '1s'
});
if ($have_ssl)
{
	my $ssl = "$FindBin::RealBin/../../../ssl/ssl";
	copy("$ssl/server-cn-only.$_", $node->data_dir . "/server.$_")
	  || die "could not copy server.$_: $!"
	  foreach ('crt', 'key');
	chmod 0600, $node->data_dir . '/server.key';
	$node->append_conf('postgresql.conf', 'ssl = on');
}
$node->start;
$node->safe_psql('postgres', q{CREATE USER u PASSWORD 'secret'});
unlink($node->data_dir . '/pg_hba.conf');
$node->append_conf('pg_hba.conf',
	"host all u 127.0.0.1/32 password\nlocal all all trust\n");
$node->reload;

my $startup = pack('N', 3 << 16) . "user\0u\0database\0postgres\0\0";
$startup = pack('N', 4 + length $startup) . $startup;

# What the client sends before it goes silent, and the answer it waits for.
my @phases = (
	[ 'the startup packet', '', '' ],
	[ 'the rest of the startup packet', substr($startup, 0, 6), '' ],
	[ 'a password', $startup, 'R' ]);
push @phases, [ 'a TLS handshake', pack('NN', 8, 80877103), 'S' ]
  if $have_ssl;
push @phases, [ 'a GSSAPI handshake', pack('NN', 8, 80877104), 'G' ]
  if $have_gss;

sub stalled_client
{
	my ($name, $send, $answer) = @{ $_[0] };
	my $sock = IO::Socket::INET->new(
		PeerHost => '127.0.0.1',
		PeerPort => $node->port,
		Proto => 'tcp') or die "could not connect: $!";

	$sock->syswrite($send) if $send ne '';
	if ($answer ne '')
	{
		$sock->sysread(my $reply, 100);
		is(substr($reply, 0, 1), $answer, "the server waits for $name");
	}
	return $sock;
}

# Returns true if the server closes the connection.
sub closed
{
	my ($sock) = @_;
	my $select = IO::Select->new($sock);
	my $end = time() + $PostgreSQL::Test::Utils::timeout_default;

	while ($select->can_read($end - time()))
	{
		return 1 unless $sock->sysread(my $buf, 1000);
	}
	return 0;
}

foreach my $phase (@phases)
{
	my $sock = stalled_client($phase);
	ok(closed($sock), "timeout while waiting for $phase->[0]");
}
is($node->safe_psql('postgres', 'SELECT 1'), '1', 'the server is fine');

# Now without the timeout.
$node->append_conf('postgresql.conf', "authentication_timeout = '600s'");
$node->reload;
$node->poll_query_until('postgres',
	"SELECT setting = '600' FROM pg_settings WHERE name = 'authentication_timeout'"
) or die "timed out waiting for the reload";
my @socks = map { stalled_client($_) } @phases;
ok($node->stop('fast', fail_ok => 1), 'a shutdown does not wait for them');
done_testing();

# Copyright (c) 2026, PostgreSQL Global Development Group

# A login that waits for an Ident server must not block the thread it runs on.
# The Ident port is fixed and privileged, so this needs permission to listen
# there.
use strict;
use warnings FATAL => 'all';

use IO::Socket::INET;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $server = IO::Socket::INET->new(
	LocalAddr => '127.0.0.1',
	LocalPort => 113,
	Proto => 'tcp',
	ReuseAddr => 1,
	Listen => 10);
plan skip_all => 'cannot listen on the Ident port' unless $server;

my $node = PostgreSQL::Test::Cluster->new('login_ident');
$node->init;
$node->append_conf(
	'postgresql.conf', q{
carrier_loops = 1
listen_addresses = '127.0.0.1'
log_connections = all
});
$node->start;
$node->safe_psql('postgres', 'CREATE USER u');
unlink($node->data_dir . '/pg_hba.conf');
$node->append_conf('pg_hba.conf',
	"host all u 127.0.0.1/32 ident\nlocal all all trust\n");
$node->reload;

my $timeout = $PostgreSQL::Test::Utils::timeout_default;

sub start_login
{
	my %login = (out => '', err => '');
	$login{run} = IPC::Run::start(
		[
			'psql', '-XAt', '-d',
			'host=127.0.0.1 user=u dbname=postgres port=' . $node->port,
			'-c', 'SELECT 2'
		],
		'>' => \$login{out},
		'2>' => \$login{err},
		IPC::Run::timeout($timeout));
	return \%login;
}

sub other_session_runs
{
	my ($name) = @_;
	my $timed_out;
	$node->psql(
		'postgres', 'SELECT 1',
		timeout => $timeout,
		timed_out => \$timed_out);
	if ($timed_out)
	{
		$node->stop('immediate', fail_ok => 1);
		die "timed out: $name";
	}
	pass($name);
}

# The server answers only after another session has run.
my $login = start_login();
my $ident = $server->accept;
my $query = <$ident>;
other_session_runs('a session runs while another waits for the Ident server');
$query =~ s/\s+$//;
print $ident "$query : USERID : UNIX : u\r\n";
$ident->close;
$login->{run}->finish;
is($login->{out}, "2\n", 'and then the login succeeds');

# The Ident server closes the connection without an answer.
$login = start_login();
$server->accept->close;
$login->{run}->finish;
like($login->{err}, qr/Ident authentication failed/, 'no answer');

# It never answers.
$node->append_conf('postgresql.conf', "authentication_timeout = '1s'");
$node->reload;
$login = start_login();
$ident = $server->accept;
$login->{run}->finish;
like($login->{err}, qr/server closed the connection/, 'authentication_timeout');
$query = <$ident>;
is(<$ident>, undef, 'the connection to the Ident server is closed too');

# Nobody listens.
$server->close;
$login = start_login();
$login->{run}->finish;
like($login->{err}, qr/Ident authentication failed/, 'connection refused');
ok( $node->log_contains(
		qr/could not connect to Ident server at address "127.0.0.1", port 113: Connection refused/
	),
	'and the log tells why');

$node->stop;
done_testing();

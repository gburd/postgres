# Copyright (c) 2026, PostgreSQL Global Development Group

# A login that waits for an LDAP server must not block the thread it runs on.
# This script is the LDAP server.
use strict;
use warnings FATAL => 'all';

use IO::Select;
use IO::Socket::INET;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => 'LDAP not supported by this build'
  unless check_pg_config("#define USE_LDAP 1");

my $timeout = $PostgreSQL::Test::Utils::timeout_default;
my $server = IO::Socket::INET->new(
	LocalAddr => '127.0.0.1',
	Proto => 'tcp',
	Timeout => $timeout,
	Listen => 10) or die "could not listen: $!";

my $node = PostgreSQL::Test::Cluster->new('login_ldap');
$node->init;
$node->append_conf('postgresql.conf', "carrier_loops = 1\n");
$node->start;
$node->safe_psql('postgres', 'CREATE USER u');

sub use_ldap
{
	my ($options) = @_;
	unlink($node->data_dir . '/pg_hba.conf');
	$node->append_conf('pg_hba.conf',
			'local all u ldap ldapserver=127.0.0.1 ldapport='
		  . $server->sockport
		  . " $options\nlocal all all trust\n");
	$node->reload;
}

sub start_login
{
	my %login = (out => '', err => '');
	local $ENV{PGPASSWORD} = 'secret';
	$login{run} = IPC::Run::start(
		[
			'psql', '-XAt', '-U', 'u', '-d', $node->connstr('postgres'),
			'-c', 'SELECT 2'
		],
		'>' => \$login{out},
		'2>' => \$login{err},
		IPC::Run::timeout($timeout));
	return \%login;
}

# Returns the next request, or '' at the end of the connection.
sub request
{
	my ($client) = @_;
	IO::Select->new($client)->can_read($timeout)
	  or die 'timed out waiting for the server';
	$client->sysread(my $request, 1000);
	return $request;
}

# Answer a request with an LDAP result that means success.  It has the
# request's number, and the tag says to what kind of request it belongs.
sub answer
{
	my ($client, $request, $tag) = @_;
	my $id = substr($request, 4, 1);
	$client->syswrite(
		"\x30\x0c\x02\x01$id" . chr($tag) . "\x07\x0a\x01\x00\x04\x00\x04\x00");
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

# The server answers each request only after another session has run.
use_ldap('ldapprefix="cn="');
my $login = start_login();
my $client = $server->accept;
my $request = request($client);
like($request, qr/cn=u.*secret/s, 'bind request');
other_session_runs('a session runs during a bind');
answer($client, $request, 0x61);
$login->{run}->finish;
is($login->{out}, "2\n", 'and then the login succeeds');

# The search finds nothing.
use_ldap('ldapbasedn="dc=example"');
$login = start_login();
$client = $server->accept;
answer($client, request($client), 0x61);
$request = request($client);
like($request, qr/dc=example.*uid.*u/s, 'search request');
other_session_runs('a session runs during a search');
answer($client, $request, 0x65);
$login->{run}->finish;
like($login->{err}, qr/LDAP authentication failed/, 'and then the login fails');

use_ldap('ldaptls=1 ldapprefix="cn="');
$login = start_login();
$client = $server->accept;
$request = request($client);
like($request, qr/1\.3\.6\.1\.4\.1\.1466\.20037/, 'request to start TLS');
other_session_runs('a session runs during a request to start TLS');
answer($client, $request, 0x78);
request($client);
other_session_runs('a session runs during a TLS handshake');
$client->close;
$login->{run}->finish;
like($login->{err}, qr/LDAP authentication failed/, 'and then the login fails');

# The server never answers.  The thread that waits for it must end as well.
$node->append_conf('postgresql.conf', "authentication_timeout = '1s'");
use_ldap('ldapprefix="cn="');
$login = start_login();
$client = $server->accept;
request($client);
$login->{run}->finish;
like($login->{err}, qr/server closed the connection/, 'authentication_timeout');
$request = request($client);
$request = request($client) if $request ne '';
is($request, '', 'the connection to the LDAP server is closed too');
is($node->safe_psql('postgres', 'SELECT 1'), '1', 'the server is fine');

$node->stop;
done_testing();

# Copyright (c) 2026, PostgreSQL Global Development Group

# When libpq in the server looks up a host name, its operating system user, or a
# service in LDAP, it must not block the thread.  A library loaded with
# LD_PRELOAD stands in for the servers that the C library asks, and this script
# for the LDAP server.
use strict;
use warnings FATAL => 'all';

use IO::Select;
use IO::Socket::INET;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => 'needs LD_PRELOAD' unless $^O eq 'linux';

my $timeout = $PostgreSQL::Test::Utils::timeout_default;
my $dir = PostgreSQL::Test::Utils::tempdir();
my $ldap = IO::Socket::INET->new(
	LocalAddr => '127.0.0.1',
	Proto => 'tcp',
	Timeout => $timeout,
	Listen => 10) or die "could not listen: $!";

my $node = PostgreSQL::Test::Cluster->new('libpq_blocking_call');
$node->init;

# If the LDAP server does not help, libpq goes on with the rest of the entry.
append_to_file("$dir/service.conf",
		"[s]\nldap://127.0.0.1:"
	  . $ldap->sockport
	  . "/dc=x?a?one?(cn=s)\nhost=127.0.0.1\nport="
	  . $node->port
	  . "\ndbname=postgres\n");
$node->append_conf(
	'postgresql.conf', q{
carrier_loops = 1
listen_addresses = '127.0.0.1'
});
$node->append_conf('pg_hba.conf', "host all all 127.0.0.1/32 trust\n");
{
	local $ENV{LD_PRELOAD} = $ENV{SLOW_LOOKUP_LIB};
	local $ENV{SLOW_LOOKUP_DIR} = $dir;
	local $ENV{PGSERVICEFILE} = "$dir/service.conf";
	local $ENV{ASAN_OPTIONS} =
	  join(':', $ENV{ASAN_OPTIONS} // (), 'verify_asan_link_order=0');
	$node->start;
}
# This looks up the operating system user, too.
append_to_file("$dir/go", "x\n");
$node->safe_psql('postgres', 'CREATE EXTENSION dblink');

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
		append_to_file("$dir/go", "x\n");
		$node->stop('immediate', fail_ok => 1);
		die "timed out: $name";
	}
	pass($name);
}

my $port = $node->port;
my $psql = $node->background_psql('postgres', on_error_stop => 0);

my $user = $node->safe_psql('postgres', 'SELECT session_user');
my %conninfo = (
	'getaddrinfo' => "host=server.slow.test user=$user",
	'getpwuid_r' => 'host=127.0.0.1');

# dblink itself looks up the user the first time, whatever the connection string
# says, so start with that.
foreach my $function ('getpwuid_r', 'getaddrinfo')
{
	unlink("$dir/go", "$dir/started");
	$psql->query_until(
		qr/start/, qq{
\\echo start
SELECT * FROM dblink('$conninfo{$function} port=$port dbname=postgres', 'SELECT 42') AS t (a int);
});
	wait_for_file("$dir/started", qr/$function/);
	other_session_runs("a session runs during $function()");
	append_to_file("$dir/go", "x\n");
	like($psql->query('SELECT 5'), qr/^42\n5$/, 'and then dblink connects');
}

SKIP:
{
	skip 'LDAP not supported by this build', 2
	  unless check_pg_config("#define USE_LDAP 1");

	$psql->query_until(
		qr/start/, qq{
\\echo start
SELECT * FROM dblink('service=s', 'SELECT 42') AS t (a int);
});
	my $client = $ldap->accept or die 'timed out waiting for the server';
	IO::Select->new($client)->can_read($timeout)
	  or die 'timed out waiting for a request';
	other_session_runs('a session runs during the lookup of a service');
	$client->close;
	like($psql->query('SELECT 5'), qr/^42\n5$/, 'and then dblink connects');
}

$psql->quit;
$node->stop;
done_testing();

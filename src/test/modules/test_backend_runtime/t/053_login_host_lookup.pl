# Copyright (c) 2026, PostgreSQL Global Development Group

# The lookup of a client's host name or operating system user must not block the
# thread it is for, and the login must still end when it should.  A library
# loaded with LD_PRELOAD stands in for a server that does not answer.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => 'needs LD_PRELOAD' unless $^O eq 'linux';

my $timeout = $PostgreSQL::Test::Utils::timeout_default;
my $dir = PostgreSQL::Test::Utils::tempdir();
my $node = PostgreSQL::Test::Cluster->new('login_host_lookup');
$node->init;
$node->append_conf(
	'postgresql.conf', q{
carrier_loops = 1
listen_addresses = '127.0.0.1'
});

sub restart_server
{
	local $ENV{LD_PRELOAD} = $ENV{SLOW_LOOKUP_LIB};
	local $ENV{SLOW_LOOKUP_DIR} = $dir;
	local $ENV{ASAN_OPTIONS} =
	  join(':', $ENV{ASAN_OPTIONS} // (), 'verify_asan_link_order=0');
	$node->restart;
}

sub start_login
{
	my ($host) = @_;
	my %login = (out => '', err => '');
	unlink("$dir/go", "$dir/started");
	$login{run} = IPC::Run::start(
		[
			'psql', '-XAt', '-d',
			"host=$host user=u dbname=postgres port=" . $node->port,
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
		append_to_file("$dir/go", "x\n");
		$node->stop('immediate', fail_ok => 1);
		die "timed out: $name";
	}
	pass($name);
}

$node->start;
$node->safe_psql('postgres', 'CREATE USER u');

# A host name in pg_hba.conf takes two lookups, the others one.
my %hba = (
	'pg_hba.conf' => 'host all u client.slow.test trust',
	'log_hostname' => 'host all u 127.0.0.1/32 trust',
	'peer' => 'local all u peer map=any');
$node->append_conf('pg_ident.conf', "any /^.*\$ u\n");
foreach my $what (sort keys %hba)
{
	my $lookups = $what eq 'pg_hba.conf' ? 2 : 1;
	my $host = $what eq 'peer' ? $node->host : '127.0.0.1';

	unlink($node->data_dir . '/pg_hba.conf');
	$node->append_conf('pg_hba.conf', "$hba{$what}\nlocal all all trust\n");
	$node->append_conf('postgresql.conf',
		'log_hostname = ' . ($what eq 'log_hostname' ? 'on' : 'off'));
	$node->append_conf('postgresql.conf', "authentication_timeout = '600s'");
	restart_server();

	my $login = start_login($host);
	wait_for_file("$dir/started", qr/get/);
	other_session_runs("$what: a session runs during the lookup");
	append_to_file("$dir/go", "x\n");
	$login->{run}->finish;
	is($login->{out}, "2\n", "$what: and then the login succeeds");
	is(scalar(split(/\n/, slurp_file("$dir/started"))),
		$lookups, "$what: number of lookups");

	# log_hostname works before the time limit starts.
	if ($what ne 'log_hostname')
	{
		$node->append_conf('postgresql.conf', "authentication_timeout = '1s'");
		$node->reload;
		$login = start_login($host);
		$login->{run}->finish;
		like($login->{err}, qr/server closed the connection/,
			"$what: authentication_timeout");
		is($node->safe_psql('postgres', 'SELECT 1'),
			'1', "$what: the server is fine");

		# Let the lookup that nobody waits for any more end.
		append_to_file("$dir/go", "x\n");
		$node->append_conf('postgresql.conf',
			"authentication_timeout = '600s'");
		$node->reload;
	}

	$login = start_login($host);
	wait_for_file("$dir/started", qr/get/);
	ok($node->stop('fast', fail_ok => 1),
		"$what: a shutdown does not wait for the lookup");
	$login->{run}->finish;
	$node->start;
}

$node->stop;
done_testing();

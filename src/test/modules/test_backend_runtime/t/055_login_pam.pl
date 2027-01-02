# Copyright (c) 2026, PostgreSQL Global Development Group

# A PAM module that takes long must not block the thread of the login it is
# for, and the login must still end when it should.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

plan skip_all => 'PAM not supported by this build'
  unless check_pg_config("#define USE_PAM 1");
plan skip_all => 'needs LD_PRELOAD' unless $^O eq 'linux';

my $timeout = $PostgreSQL::Test::Utils::timeout_default;
my $dir = PostgreSQL::Test::Utils::tempdir();

# PAM runs this script with the password as input.
append_to_file("$dir/check.sh", <<"EOS");
#!/bin/sh
cat > $dir/password
echo \$PPID > $dir/helper
while ! test -e $dir/go; do sleep 0.1; done
exit `cat $dir/go`
EOS
chmod 0700, "$dir/check.sh";
append_to_file("$dir/slow", <<"EOS");
auth required pam_exec.so expose_authtok $dir/check.sh
account required pam_permit.so
EOS

my $node = PostgreSQL::Test::Cluster->new('login_pam');
$node->init;
$node->append_conf('postgresql.conf', "carrier_loops = 1\n");
{
	local $ENV{LD_PRELOAD} = $ENV{SLOW_LOOKUP_LIB};
	local $ENV{SLOW_LOOKUP_DIR} = $dir;
	local $ENV{ASAN_OPTIONS} =
	  join(':', $ENV{ASAN_OPTIONS} // (), 'verify_asan_link_order=0');
	$node->start;
}
$node->safe_psql('postgres', 'CREATE USER u');
unlink($node->data_dir . '/pg_hba.conf');
$node->append_conf('pg_hba.conf',
	"local all u pam pamservice=slow\nlocal all all trust\n");
$node->reload;

sub start_login
{
	my %login = (out => '', err => '');
	unlink("$dir/go", "$dir/password", "$dir/helper");
	local $ENV{PGPASSWORD} = 'secret';
	$login{run} = IPC::Run::start(
		[
			'psql', '-XAt', '-U', 'u', '-d', $node->connstr('postgres'),
			'-c', 'SELECT 2'
		],
		'>' => \$login{out},
		'2>' => \$login{err},
		IPC::Run::timeout($timeout));
	for (1 .. 10 * $timeout)
	{
		if (-e "$dir/no_pam")
		{
			$login{run}->finish;
			$node->stop;
			plan skip_all => 'PAM cannot use another configuration directory';
		}
		last if -s "$dir/helper";

		# A 32-bit build, for example, may lack the modules of its kind.
		if ($node->log_contains(qr/pam_authenticate failed: Module is unknown/))
		{
			$login{run}->finish;
			$node->stop;
			plan skip_all => 'PAM cannot load pam_exec';
		}
		usleep(100_000);
	}
	$login{helper} = slurp_file("$dir/helper");
	chomp $login{helper};
	return \%login;
}

sub helper_is_gone
{
	my ($login) = @_;
	for (1 .. 10 * $timeout)
	{
		return 1 if !kill(0, $login->{helper});
		usleep(100_000);
	}
	return 0;
}

my $login = start_login();
is(slurp_file("$dir/password"), 'secret', 'PAM gets the password');
my $timed_out;
$node->psql(
	'postgres', 'SELECT 1',
	timeout => $timeout,
	timed_out => \$timed_out);
append_to_file("$dir/go", '0');
if ($timed_out)
{
	$node->stop('immediate', fail_ok => 1);
	die 'timed out: a session runs while another waits for PAM';
}
pass('a session runs while another waits for PAM');
$login->{run}->finish;
is($login->{out}, "2\n", 'and then the login succeeds');
ok(helper_is_gone($login), 'the helper is gone');

my $offset = -s $node->logfile;
$login = start_login();
append_to_file("$dir/go", '1');
$login->{run}->finish;
like($login->{err}, qr/PAM authentication failed for user "u"/,
	'PAM refuses the login');
ok($node->log_contains(qr/error from underlying PAM layer: .*exit code 1/, $offset),
	'message of the module');
ok($node->log_contains(qr/pam_authenticate failed: /, $offset),
	'failure is logged');

# psql disconnects when it is asked for a password that it does not have.
$offset = -s $node->logfile;
my ($ret, $stdout, $stderr) =
  $node->psql('postgres', 'SELECT 1', extra_params => [ '-w', '-U', 'u' ]);
like($stderr, qr/no password supplied/, 'no password');
ok(!$node->log_contains(qr/PAM|pam_/, $offset), 'nothing is logged');

$node->append_conf('postgresql.conf', "authentication_timeout = '1s'");
$node->reload;
$login = start_login();
$login->{run}->finish;
like($login->{err}, qr/server closed the connection/, 'authentication_timeout');
ok(helper_is_gone($login), 'the helper is gone');
append_to_file("$dir/go", '0');
is($node->safe_psql('postgres', 'SELECT 1'), '1', 'the server is fine');

$node->append_conf('postgresql.conf', "authentication_timeout = '600s'");
$node->reload;
$login = start_login();
ok($node->stop('fast', fail_ok => 1), 'a shutdown does not wait for PAM');
$login->{run}->finish;
ok(helper_is_gone($login), 'the helper is gone');
append_to_file("$dir/go", '0');

done_testing();

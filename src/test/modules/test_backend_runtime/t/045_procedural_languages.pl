# Copyright (c) 2026-2027, PostgreSQL Global Development Group

# Sessions that run functions in a procedural language share a thread.  A
# function that computes for long must let the others run, and end if the query
# is canceled, even if it catches errors.  Functions that wait in the middle
# must not disturb each other.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(time usleep);

# For each language: an endless loop, one that catches errors, and a function
# that keeps its argument in a variable of the session while it waits 20 times.
my %languages = (
	plperl => {
		forever => 'while (1) {}',
		stubborn => 'while (1) { eval { while (1) { $x++ } } }',
		interleave => q{
$_SHARED{v} = $_[0];
for (1 .. 20)
{
	spi_exec_query('select pg_sleep(0.005)');
	elog(ERROR, "saw $_SHARED{v}") if $_SHARED{v} != $_[0];
}
return $_SHARED{v};
},
	},
	pltcl => {
		forever => 'while {1} {}',
		stubborn => 'while {1} {catch {while {1} {incr x}}}',
		interleave => q{
global v
set v $1
for {set k 0} {$k < 20} {incr k} {
	spi_exec "select pg_sleep(0.005)"
	if {$v != $1} { error "saw $v" }
}
return $v
},
	});

my $node = PostgreSQL::Test::Cluster->new('procedural_languages');
$node->init;
$node->append_conf(
	'postgresql.conf', q{
carrier_loops = 1
autovacuum = off
debug_parallel_query = off
});
$node->start;

foreach my $language (sort keys %languages)
{
	my $code = $languages{$language};

  SKIP:
	{
		my $available = $node->safe_psql('postgres',
			"SELECT count(*) FROM pg_available_extensions WHERE name = '$language'"
		);
		skip "$language is not available", 1 if $available eq '0';

		$node->safe_psql(
			'postgres', qq{
CREATE EXTENSION $language;
CREATE FUNCTION forever() RETURNS int LANGUAGE $language AS \$f\$$code->{forever}\$f\$;
CREATE FUNCTION stubborn() RETURNS int LANGUAGE $language AS \$f\$$code->{stubborn}\$f\$;
CREATE FUNCTION interleave(i int) RETURNS int LANGUAGE $language AS \$f\$$code->{interleave}\$f\$;
});

		my $busy = $node->background_psql('postgres', on_error_stop => 0);
		my $pid = $busy->query_safe('SELECT pg_backend_pid()');
		foreach my $function ('forever', 'stubborn')
		{
			$busy->query_until(
				qr/start/, qq{
\\echo start
SELECT $function();
});
			my $timed_out;
			my ($ret, $stdout) = $node->psql(
				'postgres', 'SELECT 1',
				timeout => $PostgreSQL::Test::Utils::timeout_default,
				timed_out => \$timed_out);
			if ($timed_out)
			{
				$node->stop('immediate', fail_ok => 1);
				die "$language: $function() blocks the thread";
			}
			is($stdout, '1', "$language: another session runs beside $function()");

			$node->safe_psql('postgres', "SELECT pg_cancel_backend($pid)");
			is($busy->query('SELECT 5'), '5', "$language: $function() can be canceled");
			like(
				$busy->{stderr},
				qr/canceling statement due to user request/,
				"$language: and says so");
			$busy->{stderr} = '';
		}
		is($busy->query_safe('SELECT interleave(7)'),
			'7', "$language: functions still work after that");
		$busy->{stderr} = '';
		$busy->query("SET statement_timeout = '200ms'; SELECT forever()");
		like(
			$busy->{stderr},
			qr/canceling statement due to statement timeout/,
			"$language: statement_timeout ends a function");
		$busy->query_until(
			qr/start/, q{
RESET statement_timeout;
\echo start
SELECT forever();
});
		$node->safe_psql('postgres', "SELECT pg_terminate_backend($pid, 60000)");
		$busy->{run}->finish;

		# Each client checks what its own calls return.
		$node->pgbench(
			'--no-vacuum --client=12 --transactions=10',
			0,
			[qr/processed: 120\/120/],
			[qr/^$/],
			"$language: functions that wait keep apart",
			{
				"045_$language" => q{\set i random(1, 1000000)
SELECT interleave(:i) AS got \gset
\if :got <> :i
SELECT 'got ' || :got || ' instead of ' || :i || 1/0;
\endif
}
			});

		# The interpreter goes away with the session.
		$node->pgbench(
			'--no-vacuum --client=4 --transactions=25 --connect',
			0,
			[qr/processed: 100\/100/],
			[qr/^$/],
			"$language: many sessions can come and go",
			{ "045_${language}_connect" => q{SELECT interleave(1);} });

		$node->safe_psql('postgres', "DROP EXTENSION $language CASCADE");
	}
}

$node->stop;
unlike(slurp_file($node->logfile), qr/TRAP:|PANIC:|GENUINE-CRASH/,
	'no crash');
done_testing();

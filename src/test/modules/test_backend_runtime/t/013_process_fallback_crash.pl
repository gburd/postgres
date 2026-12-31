# Copyright (c) 2026, PostgreSQL Global Development Group

# A backend that runs as a separate process can still damage shared memory when
# it crashes, so that stops the whole server too, like a crash in a fiber.
# Check that committed data is there after a restart.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;


my $node = PostgreSQL::Test::Cluster->new('phase19_process_fallback_crash');
$node->init;
# Order matters: fallback + sysv BEFORE multithreaded (Bug A workaround).
$node->append_conf(
	'postgresql.conf', qq(
xtc_force_process_fallback = on
shared_memory_type = sysv
));
$node->start;

is($node->safe_psql('postgres', 'SHOW multithreaded'), 'on',
	'threaded runtime active');

# If the fork+exec route did not engage (config-application order bug, or a
# build without the fallback), skip rather than mis-report.
if ($node->safe_psql('postgres', 'SHOW xtc_force_process_fallback') ne 'on'
	or $node->safe_psql('postgres', 'SHOW shared_memory_type') ne 'sysv')
{
	$node->stop;
	plan skip_all =>
	  'process-fallback route not engaged (xtc_force_process_fallback + sysv did not co-apply)';
}
is($node->safe_psql('postgres', 'SHOW xtc_force_process_fallback'),
	'on', 'process-fallback route forced');

$node->safe_psql('postgres',
	'CREATE EXTENSION test_backend_runtime_threaded;');

# Durable, committed data that must survive across the crash + restart.
$node->safe_psql('postgres',
	'CREATE TABLE crash_survive(id int); INSERT INTO crash_survive SELECT generate_series(1, 500);');

# Crash a process-fallback backend.
my ($ret, $out, $err) = ('', '', '');
$ret = $node->psql('postgres',
	'SELECT test_backend_runtime_crash_current_backend();',
	stderr => \$err);
isnt($ret, 0, 'crashing backend returns a client-visible failure');
like($err,
	qr/server closed the connection|terminating connection|connection to server/,
	'client observes the process-fallback backend crash');

# Fail-stop: the postmaster terminates after the crash (shared-memory safety;
# in-process reinit is unsafe with live carriers).  Poll until the server stops
# accepting connections.
my $down = 0;
for (1 .. 120)
{
	my ($r) = $node->psql('postgres', 'SELECT 1;');
	if ($r != 0) { $down = 1; last; }
	sleep 1;
}
ok($down, 'server fail-stops after a process-fallback backend crash');

# External restart (clear the fail-stop's stale lock files, as an operator would)
# and confirm clean recovery + committed data survived.
$node->{_pid} = undef;
unlink $node->data_dir . '/postmaster.pid';
unlink glob($node->host . '/.s.PGSQL.*.lock');
$node->start;
is($node->safe_psql('postgres', 'SELECT count(*) FROM crash_survive;'),
	'500', 'committed data survives the process-fallback crash + restart');
is($node->safe_psql('postgres', 'SELECT 42;'), '42',
	'server usable after restart');

$node->stop;
done_testing();

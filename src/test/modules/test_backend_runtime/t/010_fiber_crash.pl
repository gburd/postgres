# Copyright (c) 2026, PostgreSQL Global Development Group

# A crash in one backend stops the whole server, because the memory it may have
# damaged belongs to all of them.  Check that the client sees the crash, that
# the server exits rather than hangs, and that committed data is there after a
# restart.

use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;


my $node = PostgreSQL::Test::Cluster->new('phase16_fiber_crash_recovery');
$node->init;
$node->append_conf(
	'postgresql.conf', q{
autovacuum = off
io_method = sync
});
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION test_backend_runtime_threaded;');

is($node->safe_psql('postgres', 'SHOW multithreaded'), 'on',
	'fiber crash test runs threaded');
like(slurp_file($node->logfile), qr/xtc: client backend launched as xtc fiber/,
	'fiber crash test runs client backends as fibers');

# Durable, committed data that must survive across the crash + restart.
$node->safe_psql('postgres', q{
	CREATE TABLE crash_survive(id int primary key, v text);
	INSERT INTO crash_survive SELECT g, 'row-'||g FROM generate_series(1, 500) g;
	CHECKPOINT;
});
is($node->safe_psql('postgres', 'SELECT count(*) FROM crash_survive;'),
	'500', 'committed rows present before crash');

# Crash one fiber session with a SIGSEGV.  The connection dies.
my ($ret, $out, $err) = $node->psql('postgres',
	'SELECT test_backend_runtime_crash_current_backend();');
isnt($ret, 0, 'crashing SELECT returns a client-visible failure');
like($err, qr/server closed the connection|terminating connection|connection to server/,
	'client observes the backend crash');

# Fail-stop: the postmaster terminates after the fiber crash.  Poll until the
# server is no longer accepting connections (bounded so we do not hang the
# suite indefinitely on the known escalation latency).
my $down = 0;
for (1 .. 120)
{
	my ($r) = $node->psql('postgres', 'SELECT 1;');
	if ($r != 0) { $down = 1; last; }
	sleep 1;
}
ok($down, 'server fail-stops (stops accepting connections) after the fiber backend crash');

# Bring the postmaster's bookkeeping in line, then restart and confirm the
# on-disk state recovered cleanly and committed data survived.
#
# The fail-stop is a fast _exit(2) with no cleanup (correct: we don't touch
# possibly-corrupt state), so the crashed postmaster leaves its stale lock files
# behind -- postmaster.pid in the data dir and the .s.PGSQL.<port>.lock socket
# lock in the socket dir.  An external supervisor/operator would clear them
# before restart; do the same here, or $node->start refuses with "lock file ...
# already exists".
$node->{_pid} = undef;    # postmaster already exited; avoid a stop() on a dead pid
unlink $node->data_dir . '/postmaster.pid';
unlink glob($node->host . '/.s.PGSQL.*.lock');
$node->start;
is($node->safe_psql('postgres', 'SELECT count(*) FROM crash_survive;'),
	'500', 'committed rows survive crash + restart with clean recovery');
$node->safe_psql('postgres',
	"INSERT INTO crash_survive VALUES (1001, 'after-restart');");
is($node->safe_psql('postgres',
		"SELECT v FROM crash_survive WHERE id = 1001;"),
	'after-restart', 'server fully usable after restart');

$node->stop('fast');
done_testing();

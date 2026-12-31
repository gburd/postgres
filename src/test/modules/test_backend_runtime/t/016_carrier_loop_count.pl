# Copyright (c) 2026, PostgreSQL Global Development Group

# Every backend runs on one of a fixed number of loops, each with a thread of its
# own, and libxtc creates one io_uring per loop.  The kernel can start many
# worker threads for each of those.
#
# Check that the server starts as many loops as carrier_loops says, and that the
# number of threads stays bounded.

use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;


my $loops = 4;

my $node = PostgreSQL::Test::Cluster->new('carrier_loop_count');
$node->init;
$node->append_conf(
	'postgresql.conf', qq(
carrier_loops = $loops
io_method = sync
autovacuum_max_workers = 3
max_worker_processes = 8
));
$node->start;

is($node->safe_psql('postgres', 'SHOW multithreaded'),
	'on', 'multithreaded is on');

# Drive some connections and I/O so the carrier is started and every loop
# has had work.
$node->safe_psql('postgres',
	'CREATE TABLE t AS SELECT generate_series(1, 50000) i;');
for (1 .. 8)
{
	$node->safe_psql('postgres', 'SELECT count(*) FROM t;');
}

like(
	slurp_file($node->logfile),
	qr/xtc: carrier up \($loops loops, /,
	"carrier scheduler came up with exactly $loops loops");

# The whole process thread count must stay bounded.  The postmaster pid is the
# first line of postmaster.pid.
my $pm = (split /\n/, slurp_file($node->data_dir . '/postmaster.pid'))[0];
if (-d "/proc/$pm/task")
{
	opendir(my $dh, "/proc/$pm/task") or die "opendir: $!";
	my @tasks = grep { /^\d+$/ } readdir($dh);
	closedir($dh);

	# Four loops, their supervisors, the scheduler thread, and a few io-wq
	# workers stay well under 128 threads.  A core-sized pool on a big CI
	# host would be hundreds or thousands.
	cmp_ok(scalar @tasks, '<', 128,
		'process thread count (' . scalar(@tasks) . ') stays bounded');
}
else
{
	# Not Linux / no procfs: the log assertion above still guards the sizing.
	ok(1, 'thread-count check skipped (no /proc)');
}

$node->stop;
done_testing();

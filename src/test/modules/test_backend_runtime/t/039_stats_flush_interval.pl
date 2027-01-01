# Copyright (c) 2026, PostgreSQL Global Development Group

# A session flushes its statistics when it goes idle, unless it did so less
# than a second ago.  That must depend on its own last flush, not on that of
# another session.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;
use Time::HiRes qw(usleep);

my $node = PostgreSQL::Test::Cluster->new('stats_flush_interval');
$node->init;
$node->append_conf('postgresql.conf', 'autovacuum = off');
$node->start;
$node->safe_psql('postgres', 'CREATE TABLE t AS SELECT 1 AS a');

my $reader = $node->background_psql('postgres');
my $other = $node->background_psql('postgres');
$reader->query_safe('SELECT 1');

# Let the reader's own interval expire, and then have the other session flush.
usleep(1_500_000);
$other->query_safe('SELECT pg_stat_force_next_flush()');

# The reader reports its scan before it is ready for the next query.
$reader->query_safe('SELECT * FROM t');
is( $other->query_safe(
		q{SELECT seq_scan FROM pg_stat_user_tables WHERE relname = 't'}),
	'1',
	'a flush in one session does not postpone that of another');

# A flush must not report again what an earlier one has reported.  The second
# notification here fits on the page that the first ones have started.
my $zeroed = q{SELECT blks_zeroed FROM pg_stat_slru WHERE name = 'notify'};
$reader->query_safe('LISTEN nothing');
$other->query_safe(
	q{SELECT count(pg_notify('c', repeat(i::text, 4000))) FROM generate_series(1, 9) i});
$other->query_safe('SELECT pg_stat_force_next_flush()');
my $before = $other->query_safe($zeroed);
cmp_ok($before, '>', 0, 'notifications fill new pages');
$other->query_safe(q{NOTIFY c, 'small'});
$other->query_safe('SELECT pg_stat_force_next_flush()');
is($other->query_safe($zeroed), $before, 'pages are counted once');

$reader->quit;
$other->quit;
$node->stop;
done_testing();


# Copyright (c) 2026, PostgreSQL Global Development Group

# A fiber that keeps failing a conditional buffer lock must give its carrier
# loop back, so that a lock holder on the same loop can finish.  An SP-GiST
# build retries its insertion whenever a child page's conditional lock
# fails, without ever waiting; with one carrier loop and buffers that other
# sessions and the background writer keep evicting and flushing, that retry
# loop used to spin forever while the flusher, parked on its write, never ran
# again.
use strict;
use warnings FATAL => 'all';
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => 'multithreaded mode needs a build with libxtc'
  unless ($ENV{with_xtc} // '') eq 'yes';

my $node = PostgreSQL::Test::Cluster->new('contention_yield');
$node->init;
$node->append_conf(
	'postgresql.conf', q{
multithreaded = on
carrier_loops = 1
shared_buffers = 1MB
bgwriter_delay = 10ms
bgwriter_lru_maxpages = 1000
});
$node->start;

$node->safe_psql(
	'postgres', q{
CREATE TABLE pts AS
  SELECT point(g % 997, g / 997) AS p FROM generate_series(1, 20000) g;
INSERT INTO pts SELECT '(333.0,400.0)'::point FROM generate_series(1, 1000);
CREATE TABLE churn AS SELECT g, repeat('x', 500) AS pad
  FROM generate_series(1, 20000) g;
});

# Sessions that dirty and scan another table keep evicting the builds'
# buffers, so the background writer and the evicting sessions write them out
# while the builds run.
my @churners;
for my $n (0 .. 3)
{
	my $s = $node->background_psql('postgres');
	$s->query_until(
		qr/started/, qq{
\\echo started
DO \$\$
BEGIN
  FOR k IN 1..400 LOOP
    UPDATE churn SET pad = pad WHERE g % 4 = $n;
    PERFORM count(*) FROM churn;
  END LOOP;
END \$\$;
});
	push @churners, $s;
}

my @builds;
for my $n (1 .. 4)
{
	my $s = $node->background_psql('postgres');
	$s->query_until(qr/started/, qq{
\\echo started
CREATE INDEX pts_spg_$n ON pts USING spgist (p);
});
	push @builds, $s;
}

# Each query waits for the build sent before it on the same session.
for my $n (1 .. 4)
{
	$builds[ $n - 1 ]->query_safe('SELECT 1');
}
is( $node->safe_psql(
		'postgres',
		q{SELECT count(*) FROM pg_class WHERE relname LIKE 'pts_spg_%'}),
	'4',
	'four concurrent SP-GiST builds finish on one contended carrier loop');

$_->quit for @builds;
$node->stop('immediate');
done_testing();

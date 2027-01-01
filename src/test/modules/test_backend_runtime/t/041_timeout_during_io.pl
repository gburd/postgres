# Copyright (c) 2026, PostgreSQL Global Development Group

# A fiber gets no signal when one of its timeouts expires, so it has to look.
# It must do so in a query that often waits for file I/O but never for a latch.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('timeout_during_io');
$node->init;
$node->start;

# The function scan writes its result to a temporary file as it goes.
my ($timed_out, $stderr);
$node->psql(
	'postgres', q{
	SET statement_timeout = '500ms';
	SELECT count(*) FROM generate_series(1, 4000000000);},
	stderr => \$stderr,
	timeout => 30,
	timed_out => \$timed_out);
ok(!$timed_out, 'a query that writes a temporary file ends');
like(
	$stderr,
	qr/canceling statement due to statement timeout/,
	'statement_timeout ended it');

$node->stop('immediate');
done_testing();

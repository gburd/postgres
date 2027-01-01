# Copyright (c) 2027, PostgreSQL Global Development Group

# Each session starts with a copy of the server's locale.  Sessions that start
# at the same time check settings such as lc_numeric, and must not change what
# the others copy.  If they do, a session reads "1.5" with the decimal point of
# lc_numeric.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

# Find a locale that has a decimal comma.
my $installed = `locale -a 2>/dev/null` // '';
my ($locale) = $installed =~ /^((?:de_DE|fr_FR|es_ES|cs_CZ)\.utf-?8)$/mi;
plan skip_all => 'no locale with a decimal comma' unless defined $locale;

my $node = PostgreSQL::Test::Cluster->new('locale_settings');
$node->init;
$node->append_conf(
	'postgresql.conf', qq{
lc_numeric = '$locale'
carrier_loops = 4
});
$node->start;

like($node->safe_psql('postgres', q{SELECT to_char(1.5, '0D0')}),
	qr/1,5/, 'lc_numeric is in effect');
$node->pgbench(
	'--no-vacuum --client=32 --jobs=8 --transactions=60 --connect',
	0,
	[qr/processed: 1920\/1920/],
	[qr/^$/],
	'sessions that start together read numbers alike',
	{ '046_float' => q{SELECT '1.5'::float8 + 1;} });

$node->stop;
done_testing();

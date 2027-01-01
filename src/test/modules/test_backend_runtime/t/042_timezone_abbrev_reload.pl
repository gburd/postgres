# Copyright (c) 2026, PostgreSQL Global Development Group

# Sessions use the postmaster's table of time zone abbreviations, and may still
# do so after the postmaster has loaded another.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('timezone_abbrev_reload');
$node->init;
$node->append_conf('postgresql.conf', "timezone_abbreviations = 'Default'");
$node->start;

# Each abbreviation is looked up in the table when it differs from the last.
my $session = $node->background_psql('postgres');
$session->query_until(
	qr/started/, q{
\echo started
DO $$
DECLARE
	z text[] := ARRAY['EST', 'PST', 'CET', 'MSK'];
	h int[] := ARRAY[17, 20, 11, 9];
	k int;
	stop timestamptz := clock_timestamp() + interval '3 s';
BEGIN
	WHILE clock_timestamp() < stop LOOP
		FOR i IN 1..1000 LOOP
			k := 1 + i % 4;
			IF extract(hour FROM ('2020-01-01 12:00 ' || z[k])::timestamptz
					   AT TIME ZONE 'UTC') <> h[k] THEN
				RAISE EXCEPTION 'wrong offset for %', z[k];
			END IF;
		END LOOP;
	END LOOP;
END $$;
});

foreach my $set ('India', 'Default', 'Australia', 'Default')
{
	$node->adjust_conf('postgresql.conf', 'timezone_abbreviations', "'$set'");
	$node->reload;
	ok( $node->poll_query_until(
			'postgres',
			"SELECT current_setting('timezone_abbreviations') = '$set'"),
		"new sessions use the set $set");
}

is($session->query_safe('SELECT 1'),
	'1', 'a session that used the old table got the right offsets');
$session->quit;
$node->stop;
done_testing();

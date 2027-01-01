# Copyright (c) 2026, PostgreSQL Global Development Group

# Assigning a setting can wait for a heavyweight lock: SET ROLE reads
# pg_authid.  A backend must not hold a lock that others need to change their
# settings meanwhile, or the holder of the heavyweight lock may be one of them.
use strict;
use warnings FATAL => 'all';

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('settings_lock_deadlock');
$node->init;
$node->start;
$node->safe_psql('postgres', 'CREATE ROLE regress_settings_lock');

my $holder = $node->background_psql('postgres');
my $waiter = $node->background_psql('postgres');
my $waiter_pid = $waiter->query_safe('SELECT pg_backend_pid()');

$holder->query_safe(
	'BEGIN; LOCK TABLE pg_authid IN ACCESS EXCLUSIVE MODE');
$waiter->query_until(qr/waiting/,
	"\\echo waiting\nSET ROLE regress_settings_lock;\n");

# New sessions need pg_authid, so ask the one that has it locked.
$holder->query_until(
	qr/blocked/, qq{
DO \$\$ BEGIN
	WHILE NOT EXISTS (SELECT FROM pg_locks
					  WHERE pid = $waiter_pid AND NOT granted) LOOP
		PERFORM pg_sleep(0.01);
	END LOOP;
END \$\$;
\\echo blocked
});

my $ok = eval {
	$holder->query_safe("SET LOCAL DateStyle = 'German'; COMMIT");
	1;
};
ok($ok, 'the session that holds the lock can change a setting');
if (!$ok)
{
	$node->stop('immediate', fail_ok => 1);
	done_testing();
	exit;
}

is($waiter->query_safe('SELECT current_user'),
	'regress_settings_lock', 'the other session gets its role');
$holder->quit;
$waiter->quit;
$node->stop;
done_testing();

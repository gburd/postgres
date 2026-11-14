# Copyright (c) 2021-2026, PostgreSQL Global Development Group

# Test dump+restore round trips that don't fit in 002_pg_upgrade.pl, e.g.,
# options too minor to justify testing on a full regression database.
use strict;
use warnings FATAL => 'all';

use Carp;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->start;
my $backupdir = $node->backup_dir;

$node->safe_psql(
	'postgres', q{
	CREATE DATABASE regression_utf8
		TEMPLATE template0 ENCODING 'UTF8' LC_COLLATE 'C' LC_CTYPE 'C'});

# Verify that pg_restore can restore a small database from each dump format,
# with or without each option that has format-specific code.  Currently,
# --inserts is the option having format-specific code.  (Search pg_backup*.c
# for "--inserts".)  Test more --inserts variants while here.
my $setup = <<'EOSQL';
CREATE ROLE pubowner;
ALTER SCHEMA public OWNER TO pubowner;
CREATE TABLE t (
	drop int,
	c0 bool,
	pk int GENERATED ALWAYS AS IDENTITY,
	c1 numeric,
	gc0 int GENERATED ALWAYS AS (7),
	c2 varbit,
	c3 text
);
INSERT INTO t (c0, c1, c2, c3) VALUES
	('t',  -9e2, '101', E'\n'),
	-- in SJIS, last byte of the multibyte character is a backslash
	('f', 'NaN', '010', U&'\30BDn'),
	('t', 12e-1,  NULL, '\N');
ALTER TABLE t DROP COLUMN drop;
CREATE STATISTICS t_stats ON c1, c3 FROM t;

CREATE TABLE generated_only (c int GENERATED ALWAYS AS (7));
INSERT INTO generated_only DEFAULT VALUES;

-- Meet getPartitioningInfo() "unsafe" condition, but use just one partition
-- so dump output is stable.
CREATE TYPE pp_colors AS
	ENUM ('green', 'blue', 'black');
CREATE TABLE pp_enumpart (a pp_colors)
	PARTITION BY HASH (a);
CREATE TABLE pp_enumpart1 PARTITION OF pp_enumpart
	FOR VALUES WITH (MODULUS 1, REMAINDER 0);
INSERT INTO pp_enumpart VALUES ('green'), ('blue'), ('black');

-- exercise mechanism that pg_dump calls "dummy_view", using approach from
-- create_index.sql
CREATE TABLE view_base_table (key int PRIMARY KEY, data varchar(20));
CREATE VIEW key_dependent_view AS
	SELECT * FROM view_base_table GROUP BY key;

-- Restore each owned index name before a later relation can claim it.
CREATE TABLE ivm_base (k int);
INSERT INTO ivm_base VALUES (1), (1), (NULL);
CREATE MATERIALIZED VIEW ivm_a WITH (incremental_view_maintenance) AS
 SELECT k, count(*) AS n FROM ivm_base GROUP BY k;
CREATE MATERIALIZED VIEW ivm_b WITH (incremental_view_maintenance) AS
 SELECT k, count(*) AS n FROM ivm_base GROUP BY k;
ALTER INDEX ivm_a_ivm_key RENAME TO ivm_spare;
ALTER INDEX ivm_b_ivm_key RENAME TO ivm_a_ivm_key;
ALTER INDEX ivm_spare RENAME TO ivm_b_ivm_key;
ALTER INDEX ivm_b_ivm_key SET (fillfactor = 75);
COMMENT ON INDEX ivm_b_ivm_key IS 'owned index comment';
CREATE MATERIALIZED VIEW ivm_c WITH (incremental_view_maintenance) AS
 SELECT k, count(*) AS n FROM ivm_base GROUP BY k;
ALTER INDEX ivm_c_ivm_key RENAME TO "quote'; SELECT 1; --";
CREATE TABLE ivm_c_ivm_key (k int);

CREATE TABLE ivm_state_base (k int, v int);
INSERT INTO ivm_state_base VALUES (1, 2), (1, 4), (2, NULL);
CREATE MATERIALIZED VIEW ivm_state WITH (incremental_view_maintenance) AS
 SELECT k, count(v) AS n, sum(v) AS total, avg(v) AS mean
 FROM ivm_state_base GROUP BY k;
COMMENT ON COLUMN ivm_state.total IS 'public aggregate comment';
ALTER MATERIALIZED VIEW ivm_state ALTER COLUMN total SET STATISTICS 42;
-- Internal metadata must not produce user-facing column commands.
UPDATE pg_attribute SET attstattarget = 123
 WHERE attrelid = 'ivm_state'::regclass AND attisinternal;
INSERT INTO pg_description
 SELECT attrelid, 'pg_class'::regclass, attnum, 'internal aggregate comment'
 FROM pg_attribute WHERE attrelid = 'ivm_state'::regclass AND attisinternal;

-- Exercise pg_init_privs treatment of pg_language outside an extension.  The
-- ALTER would be silly in a non-test database.
ALTER EXTENSION plpgsql DROP LANGUAGE plpgsql;
REVOKE USAGE ON LANGUAGE plpgsql FROM public;
EOSQL
# restore runs an identity sequence setval that prints a "3"
my $want_psql_stdout = qr/\n+3/;
$node->safe_psql('regression_utf8', $setup);
my @fmt_cases = (
	{ fmt => 'custom' },
	{ fmt => 'directory' },
	{ fmt => 'tar' },
	{
		fmt => 'custom',
		extra_dump => [qw(--column-inserts --rows-per-insert=2)],
		extra_restore => ['-j2']
	},
	{
		fmt => 'directory',
		extra_dump =>
		  [qw(--inserts --on-conflict-do-nothing --rows-per-insert=2)],
		extra_restore => ['-j2']
	},
	{ fmt => 'tar', extra_dump => [qw(--encoding=SJIS --inserts)] });
my $want_dump_sql;
foreach my $case (@fmt_cases)
{
	my $fmt = $case->{fmt};
	my $extra_dump = $case->{extra_dump} || [];
	my $extra_restore = $case->{extra_restore} || [];
	my $dump_file = join('', $backupdir, '/', $fmt, @$extra_dump, '-dump');
	my $space_dextra = $extra_dump ? join(' ', '', @$extra_dump) : '';
	my $space_rextra = $extra_restore ? join(' ', '', @$extra_restore) : '';

	# dump
	$node->command_ok(
		[
			'pg_dump',
			'--format' => $fmt,
			@$extra_dump,
			'--no-sync',
			'--file' => $dump_file,
			$node->connstr('regression_utf8'),
		],
		"dump$space_dextra in format $fmt");

	# pg_restore to plain format $sql_from_pg_restore
	my ($stdout, $stderr);
	my $result = run_log [
		'pg_restore',
		@$extra_restore,
		'--clean',
		'--restrict-key' => 'test',
		'--file' => '-',
		$dump_file,
	  ],
	  '>' => \$stdout,
	  '2>' => \$stderr;
	ok($result,
		"pg_restore$space_rextra $fmt$space_dextra => plain: succeeds");
	isnt($stdout, '',
		"pg_restore$space_rextra $fmt$space_dextra => plain: has stdout");
	is($stderr, '',
		"pg_restore$space_rextra $fmt$space_dextra => plain: no stderr");
	my $sql_from_pg_restore = $stdout;
	unlike(
		$sql_from_pg_restore,
		qr/pg_ivm_state_|internal aggregate comment/,
		"logical $fmt dump does not name internal columns");
	like(
		$sql_from_pg_restore,
		qr/COMMENT ON COLUMN public.ivm_state.total/,
		"logical $fmt dump retains public column comment");
	like(
		$sql_from_pg_restore,
		qr/ALTER COLUMN total SET STATISTICS 42/,
		"logical $fmt dump retains public column statistics target");
	# first time through, save for comparison
	$want_dump_sql = $sql_from_pg_restore unless $want_dump_sql;

	# direct pg_restore to database
	$node->command_ok(
		[
			'pg_restore', @$extra_restore,
			'--verbose', '--clean',
			'--dbname' => $node->connstr('regression_utf8'),
			$dump_file,
		],
		"restore$space_rextra from $fmt$space_dextra");

	# compare round trip
	$result = run_log [
		'pg_dump', '--clean',
		'--restrict-key' => 'test',
		$node->connstr('regression_utf8')
	  ],
	  '>' => \$stdout,
	  '2>' => \$stderr;
	ok($result,
		"comparison dump after restore$space_rextra from $fmt$space_dextra: succeeds"
	);
	is($stdout, $want_dump_sql,
		"comparison dump after restore$space_rextra from $fmt$space_dextra: expected stdout"
	);
	is($stderr, '',
		"comparison dump after restore$space_rextra from $fmt$space_dextra: no stderr"
	);

	# restore via plain format
	($result, $stdout, $stderr) =
	  $node->psql('regression_utf8', $sql_from_pg_restore);
	is($result, 0,
		"restore$space_rextra via $fmt$space_dextra => plain: succeeds");
	like($stdout, $want_psql_stdout,
		"restore$space_rextra via $fmt$space_dextra => plain: expected stdout"
	);
	is($stderr, '',
		"restore$space_rextra via $fmt$space_dextra => plain: no stderr");

	is( $node->safe_psql(
			'regression_utf8', q{
		SELECT count(*) > 0 FROM pg_attribute
		 WHERE attrelid = 'ivm_state'::regclass AND attisinternal
	}),
		't',
		"logical $fmt restore regenerates aggregate state");
	$node->safe_psql('regression_utf8',
		'INSERT INTO ivm_state_base VALUES (1, 9)');
	is( $node->safe_psql(
			'regression_utf8', q{
		SELECT n, total, mean = 5 FROM ivm_state WHERE k = 1;
	}),
		'3|15|t',
		"logical $fmt restore maintains regenerated state");
	$node->safe_psql('regression_utf8',
		'DELETE FROM ivm_state_base WHERE v = 9');

	# tar fmt: test restore.sql
	next unless $fmt eq 'tar';
  SKIP:
	{
		my $unpacked = $dump_file . '.unpacked';
		my $tar = $ENV{TAR};
		skip "no tar program available", 1
		  if (!defined $tar || $tar eq '');

		# Unpack tar; fetch and transform restore.sql from its root.  $$PATH$$
		# will appear in a line like:
		#
		#	-- default settings
		#	COPY public.t (c) FROM '$$PATH$$/4162.dat';
		#	-- inserts
		#	\i $$PATH$$/4162.dat
		#
		# We don't support a build directory containing a single quote.
		# Hence, the former needs no escaping, and plain single quotes suffice
		# for the latter.
		mkdir($unpacked) || croak "mkdir $unpacked: $!";
		system_or_bail($tar, 'xf' => $dump_file, '-C' => $unpacked);
		my $restore_dot_sql = slurp_file("$unpacked/restore.sql");
		$restore_dot_sql =~ s/'\$\$PATH\$\$/'$unpacked/g;
		$restore_dot_sql =~ s/\\i \$\$PATH\$\$/\\i '$unpacked'/g;

		Test::More->builder->todo_start(
			"--inserts restore.sql not updated for CVE-2025-8714 fix: data rows not restored"
		) if $space_dextra =~ /inserts/;

		# restore.sql drops and creates the database like "pg_dump --clean
		# --create", so connect to some other database.
		($result, $stdout, $stderr) =
		  $node->psql('postgres', $restore_dot_sql);
		is($result, 0, "restore.sql$space_dextra: succeeds");
		like($stdout, $want_psql_stdout,
			"restore.sql$space_dextra: expected stdout");
		is($stderr, '', "restore.sql$space_dextra: no stderr");

		# compare round trip
		$result = run_log [
			'pg_dump', '--clean',
			'--restrict-key' => 'test',
			$node->connstr('regression_utf8')
		  ],
		  '>' => \$stdout,
		  '2>' => \$stderr;
		ok($result,
			"comparison dump after restore.sql$space_dextra: succeeds");
		is($stdout, $want_dump_sql,
			"comparison dump after restore.sql$space_dextra: expected stdout"
		);
		is($stderr, '',
			"comparison dump after restore.sql$space_dextra: no stderr");

		Test::More->builder->todo_end if $space_dextra =~ /inserts/;
	}
}

# A stale definition must survive restore even if its predicate is now volatile.
$node->safe_psql('postgres', 'CREATE DATABASE ivm_stale_source');
$node->safe_psql(
	'ivm_stale_source', q{
	CREATE SCHEMA stale;
	CREATE TABLE stale.base (k text, v int);
	INSERT INTO stale.base VALUES ('one', 2), ('one', 4);
	CREATE FUNCTION stale.keep_volatile(int) RETURNS bool
	 LANGUAGE plpgsql IMMUTABLE AS $$BEGIN RETURN $1 > 0; END$$;
	CREATE FUNCTION stale.keep_immutable(int) RETURNS bool
	 LANGUAGE plpgsql IMMUTABLE AS $$BEGIN RETURN $1 > 0; END$$;
	CREATE MATERIALIZED VIEW stale.volatile_mv
	 WITH (incremental_view_maintenance) AS
	 SELECT k, sum(v) AS total FROM stale.base
	 WHERE stale.keep_volatile(v) GROUP BY k;
	CREATE MATERIALIZED VIEW stale.immutable_mv
	 WITH (incremental_view_maintenance) AS
	 SELECT k, sum(v) AS total FROM stale.base
	 WHERE stale.keep_immutable(v) GROUP BY k;
	CREATE MATERIALIZED VIEW stale.fresh_mv
	 WITH (incremental_view_maintenance) AS
	 SELECT k, sum(v) AS total FROM stale.base GROUP BY k;
	CREATE MATERIALIZED VIEW stale.dependent_mv AS
	 SELECT * FROM stale.volatile_mv;
	CREATE OR REPLACE FUNCTION stale.keep_volatile(int) RETURNS bool
	 LANGUAGE plpgsql VOLATILE AS $$BEGIN RAISE EXCEPTION 'stale predicate ran'; END$$;
	CREATE OR REPLACE FUNCTION stale.keep_immutable(int) RETURNS bool
	 LANGUAGE plpgsql IMMUTABLE AS $$BEGIN RETURN $1 > 2; END$$;
});
my $stale_status = q{
	SELECT relname, ivmstale, relispopulated
	FROM pg_class JOIN pg_matview_ivm ON ivmrelid = oid
	WHERE relnamespace = 'stale'::regnamespace ORDER BY relname
};
is( $node->safe_psql('ivm_stale_source', $stale_status),
	"fresh_mv|f|t\nimmutable_mv|t|t\nvolatile_mv|t|t",
	'source contains fresh and populated stale materialized views');
for my $mode ('full', 'schema', 'selective')
{
	my $dump = "$backupdir/ivm-stale-$mode.dump";
	my @dump_options = $mode eq 'schema' ? ('--schema-only') : ();
	$node->command_ok(
		[
			'pg_dump', '-Fc', @dump_options, '-f', $dump,
			$node->connstr('ivm_stale_source')
		],
		"dump stale definitions ($mode)");
	my $sql = "$backupdir/ivm-stale-$mode.sql";
	$node->command_ok(
		[ 'pg_restore', '-f', $sql, $dump ],
		"render stale archive ($mode)");
	unlike(
		slurp_file($sql),
		qr/REFRESH MATERIALIZED VIEW stale\.(?:immutable_mv|volatile_mv|dependent_mv)/,
		"stale views have no refresh entry ($mode)");
	$node->safe_psql('postgres', 'CREATE DATABASE ivm_stale_restored');
	$node->safe_psql('ivm_stale_restored', 'CREATE SCHEMA stale')
	  if $mode eq 'selective';
	my @restore_options = $mode eq 'selective' ? ('--schema=stale') : ();
	$node->command_ok(
		[
			'pg_restore', '--exit-on-error',
			@restore_options, '-d',
			$node->connstr('ivm_stale_restored'), $dump
		],
		"restore stale definitions ($mode)");
	is( $node->safe_psql('ivm_stale_restored', $stale_status),
		($mode eq 'schema' ? 'fresh_mv|f|f' : 'fresh_mv|f|t')
		  . "\nimmutable_mv|t|f\nvolatile_mv|t|f",
		"logical restore preserves stale without population ($mode)");
	is( $node->safe_psql(
			'ivm_stale_restored', q{
		SELECT relispopulated FROM pg_class
		WHERE oid = 'stale.dependent_mv'::regclass
	}),
		'f',
		"dependent ordinary view remains unpopulated ($mode)");
	$node->safe_psql('ivm_stale_restored',
		"INSERT INTO stale.base VALUES ('one', 9)");
	is( $node->safe_psql(
			'ivm_stale_restored', q{
		SELECT bool_and(pg_relation_size(ivmrelid) = 0)
		FROM pg_matview_ivm WHERE ivmstale
	}),
		't',
		"base write leaves stale heaps empty ($mode)");
	for my $view ('immutable_mv', 'volatile_mv')
	{
		my ($status, $out, $err) =
		  $node->psql('ivm_stale_restored', "TABLE stale.$view");
		isnt($status, 0, "stale view rejects reads ($mode, $view)");
	}
	$node->safe_psql(
		'ivm_stale_restored', q{
		CREATE OR REPLACE FUNCTION stale.keep_volatile(int) RETURNS bool
		 LANGUAGE plpgsql IMMUTABLE AS $$BEGIN RETURN $1 > 2; END$$;
		REFRESH MATERIALIZED VIEW stale.volatile_mv;
		REFRESH MATERIALIZED VIEW stale.immutable_mv;
		REFRESH MATERIALIZED VIEW stale.fresh_mv;
		INSERT INTO stale.base VALUES ('one', 7);
	});
	is( $node->safe_psql(
			'ivm_stale_restored', q{
		SELECT total FROM stale.volatile_mv
		UNION ALL SELECT total FROM stale.immutable_mv
		UNION ALL SELECT total FROM stale.fresh_mv
	}),
		$mode eq 'schema' ? "16\n16\n16" : "20\n20\n22",
		"repair and next write maintain restored state ($mode)");
	is( $node->safe_psql('ivm_stale_restored', $stale_status),
		"fresh_mv|f|t\nimmutable_mv|f|t\nvolatile_mv|f|t",
		"successful refresh clears stale ($mode)");
	$node->safe_psql('postgres', 'DROP DATABASE ivm_stale_restored');
}

# A table-selected archive must not rely on a separate stale-state entry.
my $stale_selected = "$backupdir/ivm-stale-selected.dump";
$node->command_ok(
	[
		'pg_dump', '-Fc', '-t', 'stale.volatile_mv', '-f', $stale_selected,
		$node->connstr('ivm_stale_source')
	],
	'dump only a stale materialized view');
$node->safe_psql('postgres', 'CREATE DATABASE ivm_stale_selected');
$node->safe_psql(
	'ivm_stale_selected', q{
	CREATE SCHEMA stale;
	CREATE TABLE stale.base (k text, v int);
	CREATE FUNCTION stale.keep_volatile(int) RETURNS bool
	 LANGUAGE plpgsql VOLATILE AS $$BEGIN RAISE EXCEPTION 'stale predicate ran'; END$$;
});
$node->command_ok(
	[
		'pg_restore', '--exit-on-error', '-t', 'volatile_mv',
		'-d', $node->connstr('ivm_stale_selected'),
		$stale_selected
	],
	'restore only the stale materialized view entry');
is($node->safe_psql('ivm_stale_selected', $stale_status),
	'volatile_mv|t|f', 'selected view definition restores atomically stale');
$node->safe_psql('ivm_stale_selected',
	"INSERT INTO stale.base VALUES ('one', 9)");

# An excluded stale prerequisite still prevents refreshing a selected dependent.
my $dependent_dump = "$backupdir/ivm-stale-dependent.dump";
$node->command_ok(
	[
		'pg_dump', '-Fc', '-t', 'stale.dependent_mv', '-f', $dependent_dump,
		$node->connstr('ivm_stale_source')
	],
	'dump only an ordinary materialized view with a stale prerequisite');
my $dependent_sql = "$backupdir/ivm-stale-dependent.sql";
$node->command_ok(
	[ 'pg_restore', '-f', $dependent_sql, $dependent_dump ],
	'render selected dependent materialized view');
unlike(
	slurp_file($dependent_sql),
	qr/REFRESH MATERIALIZED VIEW/,
	'selected dependent has no refresh entry for an excluded stale prerequisite'
);
$node->command_ok(
	[
		'pg_restore', '--exit-on-error',
		'-d', $node->connstr('ivm_stale_selected'),
		$dependent_dump
	],
	'restore selected dependent with an existing stale prerequisite');
is( $node->safe_psql(
		'ivm_stale_selected', q{
	SELECT relispopulated FROM pg_class
	WHERE oid = 'stale.dependent_mv'::regclass
}),
	'f',
	'selected dependent remains unpopulated');

# Public column renames can change the compiler's choice of hidden names.
$node->safe_psql(
	'postgres', q{
	CREATE DATABASE ivm_stats;
});
$node->safe_psql(
	'ivm_stats', q{
	CREATE TABLE b(k int, v int);
	INSERT INTO b VALUES (1, 2), (1, 4), (2, NULL);
	CREATE MATERIALIZED VIEW m WITH (incremental_view_maintenance) AS
	 SELECT k AS pg_ivm_state_3_0, sum(v) AS total FROM b GROUP BY k;
	ALTER MATERIALIZED VIEW m RENAME COLUMN pg_ivm_state_3_0 TO k;
	ANALYZE m;
});
my $stats_dump = "$backupdir/ivm-stats.sql";
$node->command_ok(
	[
		'pg_dump', '--statistics',
		'-f', $stats_dump,
		$node->connstr('ivm_stats')
	],
	'dump aggregate statistics after public column rename');
unlike(slurp_file($stats_dump), qr/pg_ivm_state_/,
	'logical statistics dump omits internal column names');
like(
	slurp_file($stats_dump),
	qr/'attname', 'total'/,
	'logical statistics dump retains public column statistics');
$node->safe_psql('postgres', 'CREATE DATABASE ivm_stats_restored');
$node->command_ok(
	[
		'psql', '-X', '-v', 'ON_ERROR_STOP=1', '-f', $stats_dump,
		'-d', $node->connstr('ivm_stats_restored')
	],
	'restore statistics with regenerated internal names');
$node->safe_psql('ivm_stats_restored', 'INSERT INTO b VALUES (1, 9)');
is( $node->safe_psql('ivm_stats_restored', 'SELECT total FROM m WHERE k = 1'),
	'15',
	'maintain state after restoring public statistics');

# Owned indexes can live apart from their views, including in a nonstandard
# database default tablespace.  Test metadata-only INDEX entries as well.
my $space1 = PostgreSQL::Test::Utils::tempdir;
my $space2 = PostgreSQL::Test::Utils::tempdir;
$node->safe_psql('postgres',
	"CREATE TABLESPACE ivm_space1 LOCATION '$space1'");
$node->safe_psql('postgres',
	"CREATE TABLESPACE ivm_space2 LOCATION '$space2'");
$node->safe_psql('postgres',
	'CREATE DATABASE ivm_spaces TABLESPACE ivm_space1');
$node->safe_psql(
	'ivm_spaces', q{
	CREATE SCHEMA ivm;
	CREATE TABLE ivm.base (k int);
	INSERT INTO ivm.base VALUES (1), (1), (NULL);
	CREATE MATERIALIZED VIEW ivm.mv WITH (incremental_view_maintenance)
	 TABLESPACE ivm_space2 AS SELECT k, count(*) AS n FROM ivm.base GROUP BY k;
	ALTER INDEX ivm.mv_ivm_key SET TABLESPACE ivm_space1;
	COMMENT ON INDEX ivm.mv_ivm_key IS 'default space index';
	CREATE MATERIALIZED VIEW ivm.mv2 WITH (incremental_view_maintenance) AS
	 SELECT k, count(*) AS n FROM ivm.base GROUP BY k;
	ALTER INDEX ivm.mv2_ivm_key SET TABLESPACE ivm_space2;
});
my $space_dump = "$backupdir/ivm-spaces.dump";
$node->command_ok(
	[ 'pg_dump', '-Fc', '-f', $space_dump, $node->connstr('ivm_spaces') ],
	'dump owned indexes in separate tablespaces');
my $space_query = q{
	SELECT c.relname, t.spcname, obj_description(c.oid, 'pg_class')
	FROM pg_matview_ivm m JOIN pg_class c ON c.oid = m.ivmkeyidx
	JOIN pg_database d ON d.datname = current_database()
	JOIN pg_tablespace t ON t.oid = CASE WHEN c.reltablespace = 0
	 THEN d.dattablespace ELSE c.reltablespace END ORDER BY c.relname
};
for my $no_spaces (0, 1)
{
	$node->safe_psql('postgres',
		'CREATE DATABASE ivm_restored TABLESPACE ivm_space1');
	$node->safe_psql('ivm_restored', 'CREATE SCHEMA ivm');
	$node->command_ok(
		[
			'pg_restore', '-n',
			'ivm', '--exit-on-error',
			($no_spaces ? ('--no-tablespaces') : ()), '-d',
			$node->connstr('ivm_restored'), $space_dump
		],
		"selective restore of owned indexes, no-tablespaces=$no_spaces");
	is( $node->safe_psql('ivm_restored', $space_query),
		($no_spaces ? 'mv2_ivm_key|ivm_space1|' : 'mv2_ivm_key|ivm_space2|')
		  . "\nmv_ivm_key|ivm_space1|default space index",
		"owned index tablespaces and comments, no-tablespaces=$no_spaces");
	$node->safe_psql('postgres', 'DROP DATABASE ivm_restored');
}
my $plain_spaces = "$backupdir/ivm-no-spaces.sql";
$node->command_ok(
	[
		'pg_dump', '--no-tablespaces',
		'-f', $plain_spaces,
		$node->connstr('ivm_spaces')
	],
	'plain dump without tablespaces');
$node->safe_psql('postgres',
	'CREATE DATABASE ivm_restored TABLESPACE ivm_space1');
$node->command_ok(
	[
		'psql', '-X',
		'-v', 'ON_ERROR_STOP=1',
		'-f', $plain_spaces,
		'-d', $node->connstr('ivm_restored')
	],
	'restore plain dump without tablespaces');
is( $node->safe_psql('ivm_restored', $space_query),
	"mv2_ivm_key|ivm_space1|\nmv_ivm_key|ivm_space1|default space index",
	'plain dump omits owned index relocation');
$node->safe_psql('postgres', 'DROP DATABASE ivm_restored');
$node->safe_psql('postgres', 'DROP DATABASE ivm_spaces');
$node->safe_psql('postgres', 'DROP TABLESPACE ivm_space1');
$node->safe_psql('postgres', 'DROP TABLESPACE ivm_space2');

# Confirm that a "pg_dumpall --clean" can be restored cleanly.
$node->safe_psql('postgres', 'CREATE USER other_super SUPERUSER;');

my @dumpall_cases = (
	{ name => 'basic', extra_args => [] },
	{
		name => 'with --role',
		extra_args => [ '--role' => 'other_super' ],
	},);
my $i = 0;

foreach my $c (@dumpall_cases)
{
	my $file = "$backupdir/dumpall-clean-$i";
	$i++;

	$node->command_ok(
		[
			'pg_dumpall',
			'--clean',
			'--verbose',
			'--no-sync',
			'--file' => $file,
			'--dbname' => $node->connstr('postgres'),
			@{ $c->{extra_args} },
		],
		"dump for: restore from pg_dumpall --clean ($c->{name})");
	$node->command_ok(
		[
			'psql', '--no-psqlrc',
			'--file' => $file,
			'--dbname' => $node->connstr('postgres'),
		],
		"restore from pg_dumpall --clean ($c->{name})");
}


done_testing();

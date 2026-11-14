# Copyright (c) 2022-2026, PostgreSQL Global Development Group

# Set of tests for pg_upgrade, including cross-version checks.
use strict;
use warnings FATAL => 'all';

use Cwd            qw(abs_path);
use File::Basename qw(dirname);
use File::Find     qw(find);
use File::Path     qw(rmtree);

use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use PostgreSQL::Test::AdjustDump;
use PostgreSQL::Test::AdjustUpgrade;
use Test::More;

# Can be changed to test the other modes.
my $mode = $ENV{PG_TEST_PG_UPGRADE_MODE} || '--copy';

my $tempdir = PostgreSQL::Test::Utils::tempdir;

# Generate a database with a name made of a range of ASCII characters.
sub generate_db
{
	my ($node, $prefix, $from_char, $to_char, $suffix) = @_;

	my $dbname = $prefix;
	for my $i ($from_char .. $to_char)
	{
		next if $i == 7 || $i == 10 || $i == 13;    # skip BEL, LF, and CR
		$dbname = $dbname . sprintf('%c', $i);
	}

	$dbname .= $suffix;
	$node->command_ok(
		[ 'createdb', $dbname ],
		"created database with ASCII characters from $from_char to $to_char");
}

sub generate_unsafe_foreign_connections
{
	my ($node, $dbname) = @_;

	# XXX ALTER ... ENABLE stresses the PG17-era subscription upgrade with
	# unsafe options, but it also fills the server logs with failure messages
	# from the apply bgworkers.
	$node->safe_psql(
		$dbname, qq{
		CREATE SUBSCRIPTION regress_upgrade_sub_unsafe
			   CONNECTION 'dbname=regress_doesnotexist sslkeylogfile=./noexist/log'
			   PUBLICATION foo
			   WITH (connect = false);

		ALTER SUBSCRIPTION regress_upgrade_sub_unsafe ENABLE;
	});
}

# Filter the contents of a dump before its use in a content comparison for
# upgrade testing. This returns the path to the filtered dump.
sub filter_dump
{
	my ($is_old, $old_version, $dump_file) = @_;
	my $dump_contents = slurp_file($dump_file);

	if ($is_old)
	{
		$dump_contents = adjust_old_dumpfile($old_version, $dump_contents);
	}
	else
	{
		$dump_contents = adjust_new_dumpfile($old_version, $dump_contents);
	}

	my $dump_file_filtered = "${dump_file}_filtered";
	open(my $dh, '>', $dump_file_filtered)
	  || die "opening $dump_file_filtered";
	print $dh $dump_contents;
	close($dh);

	return $dump_file_filtered;
}

# Dump database db from the given node in plain format and adjust it for
# comparing dumps from the original and the restored database.
#
# file_prefix is used to create unique names for all dump files so that they
# remain available for debugging in case the test fails.
#
# adjust_child_columns is passed to adjust_regress_dumpfile() which actually
# adjusts the dump output.
#
# The name of the file containing adjusted dump is returned.
sub get_dump_for_comparison
{
	my ($node, $db, $file_prefix, $adjust_child_columns) = @_;

	my $dumpfile = $tempdir . '/' . $file_prefix . '.sql';
	my $dump_adjusted = "${dumpfile}_adjusted";

	open(my $dh, '>', $dump_adjusted)
	  || die "could not open $dump_adjusted for writing $!";

	$node->run_log(
		[
			'pg_dump', '--no-sync',
			'--restrict-key' => 'test',
			'-d' => $node->connstr($db),
			'-f' => $dumpfile
		]);

	print $dh adjust_regress_dumpfile(slurp_file($dumpfile),
		$adjust_child_columns);
	close($dh);

	return $dump_adjusted;
}

# The test of pg_upgrade requires two clusters, an old one and a new one
# that gets upgraded.  Before running the upgrade, a logical dump of the
# old cluster is taken, and a second logical dump of the new one is taken
# after the upgrade.  The upgrade test passes if there are no differences
# (after filtering) in these two dumps.

# Testing upgrades with an older version of PostgreSQL requires setting up
# two environment variables, as of:
# - "olddump", to point to a dump file that will be used to set up the old
#   instance to upgrade from.
# - "oldinstall", to point to the installation path of the old cluster.
if (   (defined($ENV{olddump}) && !defined($ENV{oldinstall}))
	|| (!defined($ENV{olddump}) && defined($ENV{oldinstall})))
{
	# Not all variables are defined, so leave and die if test is
	# done with an older installation.
	die "olddump or oldinstall is undefined";
}

# Paths to the dumps taken during the tests.
my $dump1_file = "$tempdir/dump1.sql";
my $dump2_file = "$tempdir/dump2.sql";

note "testing using transfer mode $mode";

# Initialize node to upgrade
my $oldnode =
  PostgreSQL::Test::Cluster->new('old_node',
	install_path => $ENV{oldinstall});

my %old_node_params = ();

# To increase coverage of non-standard segment size and group access without
# increasing test runtime, run these tests with a custom setting.
# --allow-group-access and --wal-segsize have been added in v11.
my @custom_opts = ();
if ($oldnode->pg_version >= 11)
{
	push @custom_opts, ('--wal-segsize', '1');
	push @custom_opts, '--allow-group-access';
}

my $old_provider_field;
my $old_datlocale_field;

# account for field additions and changes
if ($oldnode->pg_version >= 15)
{
	$old_provider_field = "datlocprovider";
	if ($oldnode->pg_version >= '17devel')
	{
		$old_datlocale_field = "datlocale";
	}
	else
	{
		$old_datlocale_field = "daticulocale AS datlocale";
	}
}
else
{
	$old_provider_field = "'c' AS datlocprovider";
	$old_datlocale_field = "NULL AS datlocale";
}

# Set up the locale settings for the original cluster, so that we
# can test that pg_upgrade copies the locale settings of template0
# from the old to the new cluster.

my $original_enc_name;
my $original_provider;
my $original_datcollate = "C";
my $original_datctype = "C";
my $original_datlocale;

if ($oldnode->pg_version >= '17devel')
{
	$original_enc_name = "UTF-8";
	$original_provider = "b";
	$original_datlocale = "C.UTF-8";
}
elsif ($oldnode->pg_version >= 15 && $ENV{with_icu} eq 'yes')
{
	$original_enc_name = "UTF-8";
	$original_provider = "i";
	$original_datlocale = "fr-CA";
}
else
{
	$original_enc_name = "SQL_ASCII";
	$original_provider = "c";
	$original_datlocale = "";
}

my %encodings = ('UTF-8' => 6, 'SQL_ASCII' => 0);
my $original_encoding = $encodings{$original_enc_name};

my @old_initdb_params = @custom_opts;

push @old_initdb_params, ('--encoding', $original_enc_name);
push @old_initdb_params, ('--lc-collate', $original_datcollate);
push @old_initdb_params, ('--lc-ctype', $original_datctype);

# add --locale-provider, if supported
my %provider_name = ('b' => 'builtin', 'i' => 'icu', 'c' => 'libc');
if ($oldnode->pg_version >= 15)
{
	push @old_initdb_params,
	  ('--locale-provider', $provider_name{$original_provider});
	if ($original_provider eq 'b')
	{
		push @old_initdb_params, ('--builtin-locale', $original_datlocale);
	}
	elsif ($original_provider eq 'i')
	{
		push @old_initdb_params, ('--icu-locale', $original_datlocale);
	}
}

# Since checksums are now enabled by default, and weren't before 18,
# pass '-k' to initdb on old versions so that upgrades work.
push @old_initdb_params, '-k' if $oldnode->pg_version < 18;

$old_node_params{extra} = \@old_initdb_params;
$oldnode->init(%old_node_params);
# Override log_statement=all set by Cluster.pm.  This avoids large amounts
# of log traffic that slow this test down even more when run under valgrind.
$oldnode->append_conf('postgresql.conf', 'log_statement = none');

# Set wal_level = replica to run the regression tests in the same
# wal_level as when 'make check' runs.
$oldnode->append_conf('postgresql.conf', 'wal_level = replica');

# The OID counter is 8 bytes wide, check that it is carried across the
# test.  Older versions may not support 8-byte OIDs, so skip in this case.
my $big_next_oid = '4295067296';    # 2^32 + 100000
if (!defined($ENV{oldinstall}))
{
	command_ok(
		[
			'pg_resetwal',
			'--next-oid' => $big_next_oid,
			$oldnode->data_dir
		],
		'set an 8-byte OID counter in the old instance');
}

$oldnode->start;

my $result;
$result = $oldnode->safe_psql(
	'postgres',
	"SELECT encoding, $old_provider_field, datcollate, datctype, $old_datlocale_field
                 FROM pg_database WHERE datname='template0'");
is( $result,
	"$original_encoding|$original_provider|$original_datcollate|$original_datctype|$original_datlocale",
	"check locales in original cluster");

# The default location of the source code is the root of this directory.
my $srcdir = abs_path("../../..");

# Set up the data of the old instance with a dump or pg_regress.
if (defined($ENV{olddump}))
{
	# Use the dump specified.
	my $olddumpfile = $ENV{olddump};
	die "no dump file found!" unless -e $olddumpfile;

	# Load the dump using the "postgres" database as "regression" does
	# not exist yet, and we are done here.
	$oldnode->command_ok(
		[ 'psql', '--no-psqlrc', '--file' => $olddumpfile, 'postgres' ],
		'loaded old dump file');
}
else
{
	# Default is to use pg_regress to set up the old instance.

	# Create databases with names covering most ASCII bytes.  The
	# first name exercises backslashes adjacent to double quotes, a
	# Windows special case.
	generate_db($oldnode, 'regression\\"\\', 1, 45, '\\\\"\\\\\\');
	generate_db($oldnode, 'regression', 46, 90, '');
	generate_db($oldnode, 'regression', 91, 127, '');

	# Grab any regression options that may be passed down by caller.
	my $extra_opts = $ENV{EXTRA_REGRESS_OPTS} || "";

	# --dlpath is needed to be able to find the location of regress.so
	# and any libraries the regression tests require.
	my $dlpath = dirname($ENV{REGRESS_SHLIB});

	# --outputdir points to the path where to place the output files.
	my $outputdir = $PostgreSQL::Test::Utils::tmp_check;

	# --inputdir points to the path of the input files.
	my $inputdir = "$srcdir/src/test/regress";

	command_ok(
		[
			$ENV{PG_REGRESS},
			split(' ', $extra_opts),
			"--dlpath=$dlpath",
			'--bindir=',
			'--host=' . $oldnode->host,
			'--port=' . $oldnode->port,
			"--schedule=$srcdir/src/test/regress/parallel_schedule",
			'--max-concurrent-tests=20',
			"--inputdir=$inputdir",
			"--outputdir=$outputdir"
		],
		'regression tests in old instance');

	# CVE-2026-14661: push some unsafe options into subscriptions to ensure
	# that upgrade doesn't fall over if they're encountered.
	generate_unsafe_foreign_connections($oldnode, 'regression');
}

# Checks for 8-byte OIDs
if (!defined($ENV{olddump}))
{
	# Table with 8-byte OID values, past 2^32.  toasttest_oid8 is
	# defined in strings.sql.
	is( $oldnode->safe_psql(
			'regression',
			"SELECT max(pg_column_toast_chunk_id(f1)) > '$big_next_oid'::oid8 FROM toasttest_oid8"
		),
		't',
		'oid8 chunk_ids are past 2^32');
}

# Initialize a new node for the upgrade.
my $newnode = PostgreSQL::Test::Cluster->new('new_node');

# The new cluster will be initialized with different locale settings,
# but these settings will be overwritten with those of the original
# cluster.
my %new_node_params = %old_node_params;
my @new_initdb_params = @custom_opts;
push @new_initdb_params, ('--encoding', 'SQL_ASCII');
push @new_initdb_params, ('--locale-provider', 'libc');
$new_node_params{extra} = \@new_initdb_params;
$newnode->init(%new_node_params);
# Avoid unnecessary log noise
$newnode->append_conf('postgresql.conf', 'log_statement = none');

# Stabilize stats for comparison.
$newnode->append_conf('postgresql.conf', 'autovacuum = off');

my $newbindir = $newnode->config_data('--bindir');
my $oldbindir = $oldnode->config_data('--bindir');

# Before dumping, get rid of objects not existing or not supported in later
# versions. This depends on the version of the old server used, and matters
# only if different major versions are used for the dump.
if (defined($ENV{oldinstall}))
{
	# Consult AdjustUpgrade to find out what we need to do.
	my $dbnames =
	  $oldnode->safe_psql('postgres', qq(SELECT datname FROM pg_database));
	my %dbnames;
	do { $dbnames{$_} = 1; }
	  foreach split /\s+/s, $dbnames;
	my $adjust_cmds =
	  adjust_database_contents($oldnode->pg_version, %dbnames);

	foreach my $updb (keys %$adjust_cmds)
	{
		my @command_args = ();
		for my $upcmd (@{ $adjust_cmds->{$updb} })
		{
			push @command_args, '--command' => $upcmd;
		}

		# For simplicity, use the newer version's psql to issue the commands.
		$newnode->command_ok(
			[
				'psql', '--no-psqlrc',
				'--set' => 'ON_ERROR_STOP=1',
				'--dbname' => $oldnode->connstr($updb),
				@command_args,
			],
			"ran version adaptation commands for database $updb");
	}
}

# Stabilize stats before pg_dump / pg_dumpall. Doing it after initializing
# the new node gives enough time for autovacuum to update statistics on the
# old node.
$oldnode->append_conf('postgresql.conf', 'autovacuum = off');
$oldnode->restart;

# Test that dump/restore of the regression database roundtrips cleanly.  This
# doesn't work well when the nodes are different versions, so skip it in that
# case.  Note that this isn't a pg_upgrade test, but it's convenient to do it
# here because we've gone to the trouble of creating the regression database.
#
# Do this while the old cluster is running before it is shut down by the
# upgrade test but after turning its autovacuum off for stable statistics.
SKIP:
{
	my $dstnode = PostgreSQL::Test::Cluster->new('dst_node');

	skip "regress_dump_restore not enabled in PG_TEST_EXTRA"
	  if (!$ENV{PG_TEST_EXTRA}
		|| $ENV{PG_TEST_EXTRA} !~ /\bregress_dump_restore\b/);
	skip "different Postgres versions"
	  if ($oldnode->pg_version != $dstnode->pg_version);
	skip "source node not using default install"
	  if (defined $oldnode->install_path);

	# Setup destination database cluster with the same configuration as the
	# source cluster to avoid any differences between dumps taken from both the
	# clusters caused by differences in their configurations.
	$dstnode->init(%old_node_params);
	# Avoid unnecessary log noise
	$dstnode->append_conf('postgresql.conf', 'log_statement = none');
	# Stabilize stats for comparison.
	$dstnode->append_conf('postgresql.conf', 'autovacuum = off');
	$dstnode->start;

	# Use --create in dump and restore commands so that the restored
	# database has the same configurable variable settings as the original
	# database so that the dumps taken from both databases taken do not
	# differ because of locale changes. Additionally this provides test
	# coverage for --create option.
	#
	# Use directory format so that we can use parallel dump/restore.
	my $dump_file = "$tempdir/regression.dump";
	$oldnode->command_ok(
		[
			'pg_dump', '-Fd', '-j2', '--no-sync',
			'-d' => $oldnode->connstr('regression'),
			'--create', '-f' => $dump_file
		],
		'pg_dump on source instance');

	$dstnode->command_ok(
		[ 'pg_restore', '--create', '-j2', '-d' => 'postgres', $dump_file ],
		'pg_restore to destination instance');

	# Dump original and restored database for comparison.
	my $src_dump =
	  get_dump_for_comparison($oldnode, 'regression', 'src_dump', 1);
	my $dst_dump =
	  get_dump_for_comparison($dstnode, 'regression', 'dest_dump', 0);

	compare_files($src_dump, $dst_dump,
		'dump outputs from original and restored regression databases match');
}

# Compare physical identities, not just dump text, for owned indexes and TOAST.
my $ivm_identity;
my $ivm_identity_query = q{
	SELECT c.oid, c.relfilenode, c.reltablespace, c.reltoastrelid,
	 t.relfilenode, ti.indexrelid, tic.relfilenode,
	 m.ivmkeyidx, k.relfilenode, k.reltablespace
	FROM pg_class c LEFT JOIN pg_matview_ivm m ON m.ivmrelid = c.oid
	LEFT JOIN pg_class k ON k.oid = m.ivmkeyidx
	LEFT JOIN pg_class t ON t.oid = c.reltoastrelid
	LEFT JOIN pg_index ti ON ti.indrelid = t.oid
	LEFT JOIN pg_class tic ON tic.oid = ti.indexrelid
	WHERE c.relname IN ('ivm_count_key', 'ivm_count_key_m', 'ivm_toast_upgrade_m')
	ORDER BY c.relname
};
if (!defined($ENV{oldinstall}) && !defined($ENV{olddump}))
{
	$oldnode->safe_psql(
		'regression', q{
		CREATE MATERIALIZED VIEW ivm_toast_upgrade_m
		 WITH (incremental_view_maintenance) AS
		 SELECT v, count(*) AS n FROM ivm_count_key GROUP BY v;
	});
	$ivm_identity = $oldnode->safe_psql('regression', $ivm_identity_query);
	is( $oldnode->safe_psql(
			'regression', q{
		SELECT bool_and(reltoastrelid <> 0) FROM pg_class
		WHERE relname IN ('ivm_count_key', 'ivm_toast_upgrade_m')
	}),
		't',
		'upgrade fixture has base and materialized view TOAST identities');
}

# Exercise both pre-state development sources and sources with physical state.
my ($ivm_state_layout, $ivm_state_identity,
	$ivm_state_versions, $ivm_has_state);
my $ivm_state_identity_query = q{
	SELECT c.oid, c.relfilenode, c.reltoastrelid, t.relfilenode,
	 ti.indexrelid, tic.relfilenode, m.ivmkeyidx, k.relfilenode
	FROM pg_class c JOIN pg_matview_ivm m ON m.ivmrelid = c.oid
	LEFT JOIN pg_class t ON t.oid = c.reltoastrelid
	LEFT JOIN pg_index ti ON ti.indrelid = t.oid
	LEFT JOIN pg_class tic ON tic.oid = ti.indexrelid
	LEFT JOIN pg_class k ON k.oid = m.ivmkeyidx
	WHERE c.oid = 'ivm_state_upgrade'::regclass
};
my $ivm_state_layout_query = q{
	SELECT attnum, attname, atttypid, atttypmod, attlen, attalign,
	 attbyval, attstorage, attcompression, attisdropped
	FROM pg_attribute WHERE attrelid = 'ivm_state_upgrade'::regclass
	AND attnum > 0 ORDER BY attnum
};
my $ivm_state_versions_query = q{
	SELECT attnum, attversion FROM pg_attribute
	WHERE attrelid = 'ivm_state_upgrade'::regclass AND attnum > 0 ORDER BY attnum
};
my $has_ivm = $oldnode->safe_psql(
	'postgres', q{
	SELECT to_regclass('pg_catalog.pg_matview_ivm') IS NOT NULL
}) eq 't';
if ($has_ivm)
{
	$oldnode->safe_psql(
		'postgres', q{
		CREATE TABLE ivm_state_upgrade_base (k int, v int);
		INSERT INTO ivm_state_upgrade_base VALUES (1, 2), (1, 4), (2, NULL);
		CREATE MATERIALIZED VIEW ivm_state_upgrade
		 WITH (incremental_view_maintenance) AS
		 SELECT k AS pg_ivm_state_5_0, count(v) AS n, sum(v) AS total, avg(v) AS mean
		 FROM ivm_state_upgrade_base GROUP BY k;
		ALTER MATERIALIZED VIEW ivm_state_upgrade RENAME COLUMN pg_ivm_state_5_0 TO k;
		COMMENT ON COLUMN ivm_state_upgrade.total IS 'public state total';
		ALTER MATERIALIZED VIEW ivm_state_upgrade ALTER COLUMN total SET STATISTICS 42;
	});
	$ivm_state_layout =
	  $oldnode->safe_psql('postgres', $ivm_state_layout_query);
	$ivm_state_identity =
	  $oldnode->safe_psql('postgres', $ivm_state_identity_query);
	my $has_attversion = $oldnode->safe_psql(
		'postgres', q{
		SELECT EXISTS (SELECT FROM pg_attribute
		 WHERE attrelid = 'pg_attribute'::regclass AND attname = 'attversion')
	}) eq 't';
	$ivm_state_versions =
	  $oldnode->safe_psql('postgres', $ivm_state_versions_query)
	  if $has_attversion;
	$ivm_has_state = $oldnode->safe_psql(
		'postgres', q{
		SELECT EXISTS (SELECT FROM pg_attribute
		 WHERE attrelid = 'pg_attribute'::regclass AND attname = 'attisinternal')
	}) eq 't';
	is( $oldnode->safe_psql(
			'postgres', q{
		SELECT relnatts, reltoastrelid <> 0, ivmkeyidx <> 0
		FROM pg_class JOIN pg_matview_ivm ON ivmrelid = oid
		WHERE oid = 'ivm_state_upgrade'::regclass
	}),
		$ivm_has_state ? '11|t|t' : '4|t|f',
		'source aggregate has stateful or legacy public-only layout');
}

# Older development catalogs can have IVM without stale-state support.
my $has_ivm_stale = $oldnode->safe_psql(
	'postgres', q{
	SELECT EXISTS (SELECT FROM pg_attribute
	 WHERE attrelid = to_regclass('pg_catalog.pg_matview_ivm')
	 AND attname = 'ivmstale' AND NOT attisdropped)
}) eq 't';
my (%stale_identity, %stale_layout, %stale_heap);
my $stale_status_query = q{
	SELECT relname, ivmstale, relispopulated
	FROM pg_class JOIN pg_matview_ivm ON ivmrelid = oid
	WHERE relname IN ('ivm_stale_immutable', 'ivm_stale_volatile')
	ORDER BY relname
};
if ($has_ivm_stale)
{
	$oldnode->safe_psql(
		'postgres', q{
		CREATE TABLE ivm_stale_base (k text, v int);
		INSERT INTO ivm_stale_base VALUES ('one', 2), ('one', 4);
		CREATE FUNCTION ivm_stale_immutable(int) RETURNS bool
		 LANGUAGE plpgsql IMMUTABLE AS $$BEGIN RETURN $1 > 0; END$$;
		CREATE FUNCTION ivm_stale_volatile(int) RETURNS bool
		 LANGUAGE plpgsql IMMUTABLE AS $$BEGIN RETURN $1 > 0; END$$;
	});
	for my $kind ('immutable', 'volatile')
	{
		my $view = "ivm_stale_$kind";
		$oldnode->safe_psql(
			'postgres', qq{
			CREATE MATERIALIZED VIEW $view
			 WITH (incremental_view_maintenance) AS
			 SELECT k, count(v) AS n, sum(v) AS total, avg(v) AS mean
			 FROM ivm_stale_base WHERE $view(v) GROUP BY k;
		});
		my $identity_query = $ivm_state_identity_query;
		$identity_query =~ s/ivm_state_upgrade/$view/g;
		$stale_identity{$kind} =
		  $oldnode->safe_psql('postgres', $identity_query);
		my $layout_query = $ivm_state_layout_query;
		$layout_query =~ s/ivm_state_upgrade/$view/g;
		$layout_query =~
		  s/attisdropped/attisdropped, attisinternal, attversion/;
		$stale_layout{$kind} = $oldnode->safe_psql('postgres', $layout_query);
		$oldnode->safe_psql('postgres', 'CHECKPOINT');
		$stale_heap{$kind} = $oldnode->safe_psql(
			'postgres', qq{
			SELECT md5(pg_read_binary_file(pg_relation_filepath('$view')))
		});
	}
	$oldnode->safe_psql(
		'postgres', q{
		CREATE MATERIALIZED VIEW ivm_stale_dependent AS
		 SELECT * FROM ivm_stale_volatile;
	});
	$oldnode->safe_psql(
		'postgres', q{
		CREATE OR REPLACE FUNCTION ivm_stale_immutable(int) RETURNS bool
		 LANGUAGE plpgsql IMMUTABLE AS $$BEGIN RETURN $1 > 2; END$$;
		CREATE OR REPLACE FUNCTION ivm_stale_volatile(int) RETURNS bool
		 LANGUAGE plpgsql VOLATILE AS $$BEGIN RAISE EXCEPTION 'stale predicate ran'; END$$;
	});
	is( $oldnode->safe_psql('postgres', $stale_status_query),
		"ivm_stale_immutable|t|t\nivm_stale_volatile|t|t",
		'upgrade source has populated immutable and volatile stale views');
}

# Take a dump before performing the upgrade as a base comparison. Note
# that we need to use pg_dumpall from the new node here.
my @dump_command = (
	'pg_dumpall', '--no-sync',
	'--restrict-key' => 'test',
	'--dbname' => $oldnode->connstr('postgres'),
	'--file' => $dump1_file);
# --extra-float-digits is needed when upgrading from a version older than 11.
push(@dump_command, '--extra-float-digits', '0')
  if ($oldnode->pg_version < 12);
$newnode->command_ok(\@dump_command, 'dump before running pg_upgrade');

# After dumping, update references to the old source tree's regress.so
# to point to the new tree.
if (defined($ENV{oldinstall}))
{
	# First, fetch all the references to libraries that are not part
	# of the default path $libdir.
	my $output = $oldnode->safe_psql('regression',
		"SELECT DISTINCT probin::text FROM pg_proc WHERE probin NOT LIKE '\$libdir%';"
	);
	chomp($output);
	my @libpaths = split("\n", $output);

	my $dump_data = slurp_file($dump1_file);

	my $newregresssrc = dirname($ENV{REGRESS_SHLIB});
	foreach (@libpaths)
	{
		my $libpath = $_;
		$libpath = dirname($libpath);
		$dump_data =~ s/$libpath/$newregresssrc/g;
	}

	open my $fh, ">", $dump1_file or die "could not open dump file";
	print $fh $dump_data;
	close $fh;

	# This replaces any references to the old tree's regress.so
	# the new tree's regress.so.  Any references that do *not*
	# match $libdir are switched so as this request does not
	# depend on the path of the old source tree.  This is useful
	# when using an old dump.  Do the operation on all the databases
	# that allow connections so as this includes the regression
	# database and anything the user has set up.
	$output = $oldnode->safe_psql('postgres',
		"SELECT datname FROM pg_database WHERE datallowconn;");
	chomp($output);
	my @datnames = split("\n", $output);
	foreach (@datnames)
	{
		my $datname = $_;
		$oldnode->safe_psql(
			$datname, "UPDATE pg_proc SET probin =
		  regexp_replace(probin, '.*/', '$newregresssrc/')
		  WHERE probin NOT LIKE '\$libdir/%'");
	}
}

# In a VPATH build, we'll be started in the source directory, but we want
# to run pg_upgrade in the build directory so that any files generated finish
# in it, like delete_old_cluster.{sh,bat}.
chdir ${PostgreSQL::Test::Utils::tmp_check};

# Checks with the old server still running.
SKIP:
{
	skip "Timing issues with live server detection on Windows", 5
	  if ($windows_os);

	my @live_check_command = (
		'pg_upgrade', '--no-sync',
		'--old-datadir' => $oldnode->data_dir,
		'--new-datadir' => $newnode->data_dir,
		'--old-bindir' => $oldbindir,
		'--new-bindir' => $newbindir,
		'--socketdir' => $newnode->host,
		'--old-port' => $oldnode->port);

	# A live check must use different ports for the running old server and
	# the temporary new server.
	command_checks_all(
		[
			@live_check_command,
			'--new-port' => $oldnode->port,
			$mode, '--check',
		],
		1,
		[
			qr/When checking a live server, the old and new port numbers must be different\./
		],
		[],
		'pg_upgrade --check with the same old and new ports');

	rmtree($newnode->data_dir . "/pg_upgrade_output.d");

	# Check the old cluster while it is running.
	command_like(
		[
			@live_check_command,
			'--new-port' => $newnode->port,
			$mode, '--check',
		],
		qr/Performing Consistency Checks on Old Live Server/,
		'run of pg_upgrade --check with old instance running');
}

# Create an invalid database
$oldnode->safe_psql(
	'postgres', qq(
  CREATE DATABASE regression_invalid;
  UPDATE pg_database SET datconnlimit = -2 WHERE datname = 'regression_invalid';
));

# Upgrade the instance.
$oldnode->stop;

# --check command works here, cleans up pg_upgrade_output.d.
command_ok(
	[
		'pg_upgrade', '--no-sync',
		'--old-datadir' => $oldnode->data_dir,
		'--new-datadir' => $newnode->data_dir,
		'--old-bindir' => $oldbindir,
		'--new-bindir' => $newbindir,
		'--socketdir' => $newnode->host,
		'--old-port' => $oldnode->port,
		'--new-port' => $newnode->port,
		$mode, '--check',
	],
	'run of pg_upgrade --check for new instance');
ok(!-d $newnode->data_dir . "/pg_upgrade_output.d",
	"pg_upgrade_output.d/ removed after pg_upgrade --check success");

# Actual run, pg_upgrade_output.d is removed at the end.
command_ok(
	[
		'pg_upgrade', '--no-sync',
		'--old-datadir' => $oldnode->data_dir,
		'--new-datadir' => $newnode->data_dir,
		'--old-bindir' => $oldbindir,
		'--new-bindir' => $newbindir,
		'--socketdir' => $newnode->host,
		'--old-port' => $oldnode->port,
		'--new-port' => $newnode->port,
		$mode,
	],
	'run of pg_upgrade for new instance');
ok( !-d $newnode->data_dir . "/pg_upgrade_output.d",
	"pg_upgrade_output.d/ removed after pg_upgrade success");

$newnode->start;

if (defined($ivm_identity))
{
	is( $newnode->safe_psql('regression', $ivm_identity_query),
		$ivm_identity,
		'upgrade preserves view, owned index, tablespace, and TOAST identities'
	);
}

if ($has_ivm)
{
	is($newnode->safe_psql('postgres', $ivm_state_layout_query),
		$ivm_state_layout,
		'upgrade preserves aggregate physical column layout');
	is( $newnode->safe_psql('postgres', $ivm_state_identity_query),
		$ivm_state_identity,
		'upgrade preserves aggregate heap, TOAST, and index identities');
	is( $newnode->safe_psql('postgres', $ivm_state_versions_query),
		$ivm_state_versions,
		'upgrade preserves public and internal attribute versions'
	) if defined($ivm_state_versions);
	is( $newnode->safe_psql(
			'postgres', q{
		SELECT n, total, mean = 3 FROM ivm_state_upgrade WHERE k = 1
	}),
		'2|6|t',
		'upgraded aggregate reads transferred physical tuples');
	is( $newnode->safe_psql(
			'postgres', q{
		SELECT count(*) FROM pg_attribute
		WHERE attrelid = 'ivm_state_upgrade'::regclass AND attisinternal
	}),
		$ivm_has_state ? '7' : '0',
		'upgrade preserves internal attributes or legacy public-only shape');
}

if ($has_ivm_stale)
{
	is( $newnode->safe_psql('postgres', $stale_status_query),
		"ivm_stale_immutable|t|t\nivm_stale_volatile|t|t",
		'upgrade preserves stale and populated flags');
	is( $newnode->safe_psql(
			'postgres', q{
		SELECT relispopulated FROM pg_class
		WHERE oid = 'ivm_stale_dependent'::regclass
	}),
		't',
		'upgrade preserves ordinary dependent populated flag');
	is( $newnode->safe_psql(
			'postgres', 'SELECT total FROM ivm_stale_dependent'),
		'6',
		'upgraded ordinary dependent reads its transferred contents');
	for my $kind ('immutable', 'volatile')
	{
		my $view = "ivm_stale_$kind";
		my $identity_query = $ivm_state_identity_query;
		$identity_query =~ s/ivm_state_upgrade/$view/g;
		is( $newnode->safe_psql('postgres', $identity_query),
			$stale_identity{$kind},
			"upgrade preserves stale $kind heap, TOAST, and index identities"
		);
		my $layout_query = $ivm_state_layout_query;
		$layout_query =~ s/ivm_state_upgrade/$view/g;
		$layout_query =~
		  s/attisdropped/attisdropped, attisinternal, attversion/;
		is( $newnode->safe_psql('postgres', $layout_query),
			$stale_layout{$kind},
			"upgrade preserves stale $kind physical attribute layout and versions"
		);
		is( $newnode->safe_psql(
				'postgres', qq{
			SELECT md5(pg_read_binary_file(pg_relation_filepath('$view')))
		}),
			$stale_heap{$kind},
			"upgrade copies stale $kind heap contents unchanged");
		my ($status, $out, $err) = $newnode->psql('postgres', "TABLE $view");
		isnt($status, 0, "upgraded stale $kind view rejects reads");
	}
}

# The 8-byte OID has been carried.
if (!defined($ENV{oldinstall}))
{
	is( $newnode->safe_psql(
			'postgres',
			"SELECT next_oid >= '$big_next_oid'::oid8 FROM pg_control_checkpoint()"
		),
		't',
		'8-byte OID counter is carried over by pg_upgrade');
}

# Check if there are any logs coming from pg_upgrade, that would only be
# retained on failure.
my $log_path = $newnode->data_dir . "/pg_upgrade_output.d";
if (-d $log_path)
{
	my @log_files;
	find(
		sub {
			push @log_files, $File::Find::name
			  if $File::Find::name =~ m/.*\.log/;
		},
		$newnode->data_dir . "/pg_upgrade_output.d");

	my $test_logfile = $PostgreSQL::Test::Utils::test_logfile;

	note "=== pg_upgrade logs found - appending to $test_logfile ===\n";
	foreach my $log (@log_files)
	{
		note "=== appending $log ===\n";
		print "=== contents of $log ===\n";
		print slurp_file($log);
		print "=== EOF ===\n";
	}
}

# Test that upgraded cluster has original locale settings.
$result = $newnode->safe_psql(
	'postgres',
	"SELECT encoding, datlocprovider, datcollate, datctype, datlocale
                 FROM pg_database WHERE datname='template0'");
is( $result,
	"$original_encoding|$original_provider|$original_datcollate|$original_datctype|$original_datlocale",
	"check that locales in new cluster match original cluster");

# Test that the invalid database was not upgraded.
$result = $newnode->safe_psql('postgres',
	"SELECT count(*) FROM pg_database WHERE datname='regression_invalid'");
is($result, "0", "check that the invalid database is not upgraded");

# Second dump from the upgraded instance.
@dump_command = (
	'pg_dumpall', '--no-sync',
	'--restrict-key' => 'test',
	'--dbname' => $newnode->connstr('postgres'),
	'--file' => $dump2_file);
# --extra-float-digits is needed when upgrading from a version older than 11.
push(@dump_command, '--extra-float-digits' => '0')
  if ($oldnode->pg_version < 12);
$newnode->command_ok(\@dump_command, 'dump after running pg_upgrade');

# Filter the contents of the dumps.
my $dump1_filtered = filter_dump(1, $oldnode->pg_version, $dump1_file);
my $dump2_filtered = filter_dump(0, $oldnode->pg_version, $dump2_file);

# Compare the two dumps, there should be no differences.
compare_files($dump1_filtered, $dump2_filtered,
	'old and new dumps match after pg_upgrade');

if ($has_ivm)
{
	$newnode->safe_psql('postgres',
		'INSERT INTO ivm_state_upgrade_base VALUES (1, 9)');
	is( $newnode->safe_psql(
			'postgres', q{
		SELECT n, total, mean = 5 FROM ivm_state_upgrade WHERE k = 1
	}),
		'3|15|t',
		'first post-upgrade write maintains aggregate');
	$newnode->safe_psql('postgres',
		'REFRESH MATERIALIZED VIEW ivm_state_upgrade');
	is($newnode->safe_psql('postgres', $ivm_state_layout_query),
		$ivm_state_layout, 'refresh preserves upgraded aggregate layout');
	$newnode->safe_psql('postgres',
		'DELETE FROM ivm_state_upgrade_base WHERE v = 2');
	is( $newnode->safe_psql(
			'postgres', q{
		SELECT n, total, mean = 6.5 FROM ivm_state_upgrade WHERE k = 1
	}),
		'2|13|t',
		'post-refresh write maintains upgraded aggregate');
}

if ($has_ivm_stale)
{
	# A raising predicate makes accidental maintenance observable.
	$newnode->safe_psql(
		'postgres', q{
		INSERT INTO ivm_stale_base VALUES ('one', 9);
		CREATE OR REPLACE FUNCTION ivm_stale_volatile(int) RETURNS bool
		 LANGUAGE plpgsql IMMUTABLE AS $$BEGIN RETURN $1 > 2; END$$;
		REFRESH MATERIALIZED VIEW ivm_stale_volatile;
		REFRESH MATERIALIZED VIEW ivm_stale_immutable;
		INSERT INTO ivm_stale_base VALUES ('one', 7);
	});
	is( $newnode->safe_psql(
			'postgres', q{
		SELECT n, total, mean = 20.0 / 3 FROM ivm_stale_immutable
		UNION ALL SELECT n, total, mean = 20.0 / 3 FROM ivm_stale_volatile
	}),
		"3|20|t\n3|20|t",
		'repair and next write maintain upgraded stale views');
	is( $newnode->safe_psql('postgres', $stale_status_query),
		"ivm_stale_immutable|f|t\nivm_stale_volatile|f|t",
		'refresh clears upgraded stale state');
}

done_testing();

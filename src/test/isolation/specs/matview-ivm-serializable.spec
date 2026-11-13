# Incrementally maintained materialized views under SERIALIZABLE.
#
# Maintenance uses a later snapshot, but must preserve serialization
# failures for user reads of the view and of its base table.

setup
{
  CREATE TABLE ivm_ser (k int, v int);
  INSERT INTO ivm_ser VALUES (1, 1);
  CREATE MATERIALIZED VIEW ivm_serv WITH (incremental_view_maintenance) AS
    SELECT k, count(*) AS n FROM ivm_ser GROUP BY k;
  CREATE INDEX ON ivm_serv (n);
  CREATE TABLE ivm_flag (v int);
  INSERT INTO ivm_flag VALUES (0);
}

teardown
{
  DROP TABLE ivm_ser CASCADE;
  DROP TABLE ivm_flag;
}

session s1
setup          { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step s1_ins    { INSERT INTO ivm_ser VALUES (1, 10); }
step s1_read   { SELECT n FROM ivm_serv WHERE k = 1; }
step s1_base   { SELECT count(*) FROM ivm_ser WHERE k = 1; }
step s1_flag   { SELECT * FROM ivm_flag; }
step s1_ins2   { INSERT INTO ivm_ser VALUES (2, 10); }
step s1_commit { COMMIT; }

session s2
setup          { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step s2_ins    { INSERT INTO ivm_ser VALUES (1, 20); }
step s2_read   { SELECT n FROM ivm_serv WHERE k = 2; }
step s2_ins1   { INSERT INTO ivm_ser VALUES (1, 20); }
step s2_commit { COMMIT; }
step s2_flag   { UPDATE ivm_flag SET v = 1; }

session s3
step s3_snapshot
{
  BEGIN ISOLATION LEVEL SERIALIZABLE;
  SET LOCAL enable_seqscan = off;
  SET LOCAL enable_bitmapscan = off;
  SET LOCAL enable_indexonlyscan = off;
  SELECT * FROM ivm_flag;
}
step s3_plan   { EXPLAIN (COSTS OFF) SELECT n FROM ivm_serv WHERE n = 1; }
step s3_old    { SELECT n FROM ivm_serv WHERE n = 1; }
step s3_commit { COMMIT; }
step s3_show   { SELECT * FROM ivm_serv ORDER BY k; }
step s3_check
{
  SELECT NOT EXISTS (
    (SELECT * FROM ivm_serv EXCEPT ALL
     SELECT k, count(*) FROM ivm_ser GROUP BY k)
    UNION ALL
    (SELECT k, count(*) FROM ivm_ser GROUP BY k EXCEPT ALL
     SELECT * FROM ivm_serv)) AS consistent;
}

session s4
step s4_insert
{
  BEGIN ISOLATION LEVEL SERIALIZABLE;
  INSERT INTO ivm_ser VALUES (1, 30);
  COMMIT;
}

# Two blind inserts into one group both commit.
permutation s1_ins s2_ins s1_commit s2_commit s3_show s3_check

# Write skew through the view: s1 reads group 1 and writes group 2, s2
# reads group 2 and writes group 1.  One of them must fail.
permutation s1_read s2_read s1_ins2 s2_ins1 s1_commit s2_commit s3_show s3_check
permutation s1_read s2_read s1_ins2 s2_ins1 s2_commit s1_commit s3_show s3_check

# The same dependency cycle crosses a base-table read and a view read.
permutation s1_base s2_read s1_ins2 s2_ins1 s1_commit s2_commit s3_show s3_check
permutation s1_base s2_read s1_ins2 s2_ins1 s2_commit s1_commit s3_show s3_check

# The flag reads require s1 before s2 before s3.  The old count read by
# s3 requires s3 before s1, so all three cannot commit.  The intervening
# s4 maintenance makes s4, rather than s1, the deleter of the old view row.
# An index scan visits only that row, not the later replacement rows.
permutation s1_flag s1_ins s2_flag s2_commit s3_snapshot s4_insert s1_commit s3_plan s3_old s3_commit s3_show s3_check

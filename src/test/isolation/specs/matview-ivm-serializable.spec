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
}

teardown
{
  DROP TABLE ivm_ser CASCADE;
}

session s1
setup          { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step s1_ins    { INSERT INTO ivm_ser VALUES (1, 10); }
step s1_read   { SELECT n FROM ivm_serv WHERE k = 1; }
step s1_base   { SELECT count(*) FROM ivm_ser WHERE k = 1; }
step s1_ins2   { INSERT INTO ivm_ser VALUES (2, 10); }
step s1_commit { COMMIT; }

session s2
setup          { BEGIN ISOLATION LEVEL SERIALIZABLE; }
step s2_ins    { INSERT INTO ivm_ser VALUES (1, 20); }
step s2_read   { SELECT n FROM ivm_serv WHERE k = 2; }
step s2_ins1   { INSERT INTO ivm_ser VALUES (1, 20); }
step s2_commit { COMMIT; }

session s3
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

# Two blind inserts into one group both commit.
permutation s1_ins s2_ins s1_commit s2_commit s3_show s3_check

# Write skew through the view: s1 reads group 1 and writes group 2, s2
# reads group 2 and writes group 1.  One of them must fail.
permutation s1_read s2_read s1_ins2 s2_ins1 s1_commit s2_commit s3_show s3_check
permutation s1_read s2_read s1_ins2 s2_ins1 s2_commit s1_commit s3_show s3_check

# The same dependency cycle crosses a base-table read and a view read.
permutation s1_base s2_read s1_ins2 s2_ins1 s1_commit s2_commit s3_show s3_check
permutation s1_base s2_read s1_ins2 s2_ins1 s2_commit s1_commit s3_show s3_check

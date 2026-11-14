# Hold a maintainer after its first view by blocking its second view.
# The second writer can probe the first view's uncommitted key versions.
setup
{
  CREATE TABLE ic_base (k int, v int);
  INSERT INTO ic_base VALUES (1, 1), (2, 1), (NULL, 1);
  CREATE MATERIALIZED VIEW ic_view WITH (incremental_view_maintenance) AS
    SELECT k, count(*) AS n, count(v) AS nv, sum(v) AS total, avg(v) AS mean
    FROM ic_base GROUP BY k;
  CREATE MATERIALIZED VIEW ic_hold WITH (incremental_view_maintenance) AS
    SELECT count(*) AS n FROM ic_base;
}
teardown { DROP TABLE ic_base CASCADE; }

session a
step a_begin { BEGIN; }
step a_rr { BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1; }
step a_add { INSERT INTO ic_base VALUES (1, 2), (3, 2), (NULL, 2); }
step a_del { DELETE FROM ic_base WHERE k = 1 OR k IS NULL; }
step a_order { INSERT INTO ic_base VALUES (2, 2), (1, 2); }
step a_commit { COMMIT; }

session b
step b_begin { BEGIN; }
step b_rr { BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1; }
step b_add { INSERT INTO ic_base VALUES (1, 3), (3, 3), (NULL, 3); }
step b_order { INSERT INTO ic_base VALUES (1, 3), (2, 3); }
step b_commit { COMMIT; }

session h
step hold { BEGIN; REFRESH MATERIALIZED VIEW ic_hold; }
step release { COMMIT; }
step check
{
  SELECT NOT EXISTS (
    (SELECT * FROM ic_view EXCEPT ALL SELECT k, count(*), count(v), sum(v), avg(v) FROM ic_base GROUP BY k)
    UNION ALL
    (SELECT k, count(*), count(v), sum(v), avg(v) FROM ic_base GROUP BY k EXCEPT ALL SELECT * FROM ic_view)) AS correct;
  SELECT * FROM ic_view ORDER BY k;
}

# Existing key update and simultaneous absent-key creation, including NULL.
permutation hold a_begin b_begin a_add b_add a_commit b_commit release check
# Delete the last row before a waiting inserter recreates the group.
permutation hold a_begin b_begin a_del b_add a_commit b_commit release check
# Repeatable-read snapshots predate the other maintainer's commit.
permutation hold a_rr b_rr a_add b_add a_commit b_commit release check
# Opposite capture order must not become opposite row lock order.
permutation hold a_begin b_begin a_order b_order a_commit b_commit release check

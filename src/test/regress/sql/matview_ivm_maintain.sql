--
-- Maintenance of incrementally maintained materialized views at commit
--
CREATE TABLE mnt_t (k int, v int, w text);
INSERT INTO mnt_t VALUES (1, 10, 'a'), (1, 20, 'b'), (2, 5, 'c');
CREATE MATERIALIZED VIEW mnt_g WITH (incremental_view_maintenance) AS
  SELECT k, count(*) AS n, count(v) AS nv, sum(v) AS s, avg(v) AS a,
         min(w) AS lo, max(v) AS hi
  FROM mnt_t GROUP BY k;
CREATE MATERIALIZED VIEW mnt_s WITH (incremental_view_maintenance) AS
  SELECT count(*) AS n, sum(v) AS s FROM mnt_t;
CREATE MATERIALIZED VIEW mnt_w WITH (incremental_view_maintenance) AS
  SELECT k, count(*) AS n FROM mnt_t WHERE v > 8 GROUP BY k;
CREATE UNIQUE INDEX ON mnt_g (k) NULLS NOT DISTINCT;

-- every view equals its query
CREATE FUNCTION mnt_check() RETURNS TABLE (view text, ok bool)
LANGUAGE sql AS $$
  SELECT 'mnt_g', NOT EXISTS (
    (SELECT * FROM mnt_g EXCEPT ALL
     SELECT k, count(*), count(v), sum(v), avg(v), min(w), max(v)
     FROM mnt_t GROUP BY k)
    UNION ALL
    (SELECT k, count(*), count(v), sum(v), avg(v), min(w), max(v)
     FROM mnt_t GROUP BY k EXCEPT ALL SELECT * FROM mnt_g))
  UNION ALL
  SELECT 'mnt_s', NOT EXISTS (
    (SELECT * FROM mnt_s EXCEPT ALL SELECT count(*), sum(v) FROM mnt_t)
    UNION ALL
    (SELECT count(*), sum(v) FROM mnt_t EXCEPT ALL SELECT * FROM mnt_s))
  UNION ALL
  SELECT 'mnt_w', NOT EXISTS (
    (SELECT * FROM mnt_w EXCEPT ALL
     SELECT k, count(*) FROM mnt_t WHERE v > 8 GROUP BY k)
    UNION ALL
    (SELECT k, count(*) FROM mnt_t WHERE v > 8 GROUP BY k
     EXCEPT ALL SELECT * FROM mnt_w))
$$;
SELECT * FROM mnt_check();

INSERT INTO mnt_t VALUES (3, 7, 'd'), (1, 30, 'e');
SELECT * FROM mnt_check();
UPDATE mnt_t SET v = v + 100 WHERE k = 2;
SELECT * FROM mnt_check();
-- a row moving between groups, and in and out of the WHERE clause
UPDATE mnt_t SET k = 4, v = 1 WHERE k = 3;
SELECT * FROM mnt_check();
-- removing the extreme value of a group
DELETE FROM mnt_t WHERE v = 30;
SELECT * FROM mnt_check();
SELECT * FROM mnt_g ORDER BY k;
-- emptying a group removes its row; the scalar view keeps its one row
DELETE FROM mnt_t WHERE k = 4;
SELECT * FROM mnt_check();
DELETE FROM mnt_t;
SELECT * FROM mnt_check();
SELECT * FROM mnt_s;
SELECT count(*) FROM mnt_g;
-- NULL group keys and NULL inputs
INSERT INTO mnt_t VALUES (NULL, 1, 'x'), (NULL, 2, NULL), (5, NULL, 'y');
SELECT * FROM mnt_check();
SELECT * FROM mnt_g ORDER BY k;
UPDATE mnt_t SET v = 3 WHERE k IS NULL AND v = 1;
SELECT * FROM mnt_check();

-- several statements in one transaction
BEGIN;
INSERT INTO mnt_t VALUES (6, 60, 'z');
UPDATE mnt_t SET v = 61 WHERE k = 6;
INSERT INTO mnt_t VALUES (6, 1, 'z');
DELETE FROM mnt_t WHERE k = 5;
COMMIT;
SELECT * FROM mnt_check();

-- rolled back changes leave the views alone
BEGIN;
INSERT INTO mnt_t VALUES (7, 70, 'q');
ROLLBACK;
SELECT * FROM mnt_check();
BEGIN;
INSERT INTO mnt_t VALUES (8, 80, 'q');
SAVEPOINT a;
INSERT INTO mnt_t VALUES (9, 90, 'q');
ROLLBACK TO a;
COMMIT;
SELECT * FROM mnt_check();
SELECT k FROM mnt_g WHERE k IN (8, 9) ORDER BY k;

-- the view's own index is kept up to date
SET enable_seqscan = off;
SELECT k, n FROM mnt_g WHERE k = 8;
RESET enable_seqscan;

-- TRUNCATE recomputes the views
TRUNCATE mnt_t;
SELECT * FROM mnt_check();
SELECT * FROM mnt_s;
INSERT INTO mnt_t SELECT g % 10, g, 'g' FROM generate_series(1, 1000) g;
SELECT * FROM mnt_check();

-- COPY
COPY mnt_t FROM stdin;
11	1	c
11	2	c
\.
SELECT * FROM mnt_check();

-- captured rows that spill to temporary files survive the statement and
-- a released savepoint
SET work_mem = '64kB';
BEGIN;
INSERT INTO mnt_t VALUES (1, 1, 'w');
INSERT INTO mnt_t SELECT g % 7, g, 'w' FROM generate_series(1, 20000) g;
SAVEPOINT a;
UPDATE mnt_t SET v = v + 1 WHERE k = 3;
RELEASE a;
COMMIT;
RESET work_mem;
SELECT * FROM mnt_check();

-- a WITH NO DATA view is not maintained until REFRESH populates it
CREATE MATERIALIZED VIEW mnt_nd WITH (incremental_view_maintenance) AS
  SELECT k, count(*) AS n FROM mnt_t GROUP BY k WITH NO DATA;
INSERT INTO mnt_t VALUES (12, 1, 'n');
SELECT relispopulated FROM pg_class WHERE oid = 'mnt_nd'::regclass;
REFRESH MATERIALIZED VIEW mnt_nd;
INSERT INTO mnt_t VALUES (12, 2, 'n');
SELECT * FROM mnt_nd WHERE k = 12;
-- REFRESH of an incremental view needs a fresh snapshot
BEGIN ISOLATION LEVEL REPEATABLE READ;
REFRESH MATERIALIZED VIEW mnt_nd;
ROLLBACK;
BEGIN ISOLATION LEVEL REPEATABLE READ;
REFRESH MATERIALIZED VIEW mnt_nd WITH NO DATA;
ROLLBACK;
DROP MATERIALIZED VIEW mnt_nd;

-- maintenance runs the view's query as the view's owner
CREATE ROLE regress_mnt_writer;
GRANT INSERT, SELECT ON mnt_t TO regress_mnt_writer;
SET ROLE regress_mnt_writer;
INSERT INTO mnt_t VALUES (13, 13, 'r');
RESET ROLE;
SELECT * FROM mnt_check();
REVOKE ALL ON mnt_t FROM regress_mnt_writer;
DROP ROLE regress_mnt_writer;

-- an error while maintaining a view aborts the writer's transaction
CREATE TABLE mnt_z (k int, v int);
CREATE MATERIALIZED VIEW mnt_zv WITH (incremental_view_maintenance) AS
  SELECT k, sum(100 / v) AS q FROM mnt_z GROUP BY k;
INSERT INTO mnt_z VALUES (1, 5);
INSERT INTO mnt_z VALUES (1, 0);
SELECT * FROM mnt_z;
SELECT * FROM mnt_zv;
DROP TABLE mnt_z CASCADE;

-- a NULL group key next to keys without NULLs, in one transaction, and
-- a view whose grouping columns are out of order and repeated
CREATE TABLE mnt_n (a int, b text, v int);
CREATE MATERIALIZED VIEW mnt_nv WITH (incremental_view_maintenance) AS
  SELECT b AS bee, a, count(*) AS n, a AS a_again, sum(v) AS s
  FROM mnt_n GROUP BY a, b;
CREATE FUNCTION mnt_nv_ok() RETURNS bool LANGUAGE sql AS $$
  SELECT NOT EXISTS (
    (SELECT * FROM mnt_nv EXCEPT ALL
     SELECT b, a, count(*), a, sum(v) FROM mnt_n GROUP BY a, b)
    UNION ALL
    (SELECT b, a, count(*), a, sum(v) FROM mnt_n GROUP BY a, b
     EXCEPT ALL SELECT * FROM mnt_nv))
$$;
INSERT INTO mnt_n VALUES (1, 'x', 1), (1, NULL, 2), (NULL, 'x', 3),
  (NULL, NULL, 4);
SELECT mnt_nv_ok();
UPDATE mnt_n SET b = NULL WHERE a = 1;
SELECT mnt_nv_ok();
UPDATE mnt_n SET a = 5 WHERE a IS NULL AND b IS NULL;
SELECT mnt_nv_ok();
SELECT * FROM mnt_nv ORDER BY a, bee;
DROP TABLE mnt_n CASCADE;
DROP FUNCTION mnt_nv_ok();

-- a writer cannot modify the view directly
INSERT INTO mnt_g VALUES (99, 1, 1, 1, 1, 'x', 1);

DROP FUNCTION mnt_check();
DROP TABLE mnt_t CASCADE;

-- changes made by foreign key actions and deferred triggers, which run as
-- SPI DML, and by MERGE, repeated updates, and a writable CTE
CREATE TABLE mnt_p (id int PRIMARY KEY);
CREATE TABLE mnt_c (id int, pid int REFERENCES mnt_p
                    ON DELETE CASCADE ON UPDATE CASCADE, v int);
CREATE TABLE mnt_c2 (id int, pid int REFERENCES mnt_p ON DELETE SET NULL,
                     v int);
INSERT INTO mnt_p VALUES (1), (2);
INSERT INTO mnt_c VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30);
INSERT INTO mnt_c2 VALUES (1, 1, 1);
CREATE MATERIALIZED VIEW mnt_mc WITH (incremental_view_maintenance) AS
  SELECT pid, count(*) AS n, sum(v) AS s FROM mnt_c GROUP BY pid;
CREATE MATERIALIZED VIEW mnt_mc2 WITH (incremental_view_maintenance) AS
  SELECT pid, count(*) AS n FROM mnt_c2 GROUP BY pid;
CREATE FUNCTION mnt_ok() RETURNS bool LANGUAGE sql AS $$
  SELECT NOT EXISTS (
    (SELECT * FROM mnt_mc EXCEPT ALL
     SELECT pid, count(*), sum(v) FROM mnt_c GROUP BY pid)
    UNION ALL
    (SELECT pid, count(*), sum(v) FROM mnt_c GROUP BY pid
     EXCEPT ALL SELECT * FROM mnt_mc))
  AND NOT EXISTS (
    (SELECT * FROM mnt_mc2 EXCEPT ALL
     SELECT pid, count(*) FROM mnt_c2 GROUP BY pid)
    UNION ALL
    (SELECT pid, count(*) FROM mnt_c2 GROUP BY pid
     EXCEPT ALL SELECT * FROM mnt_mc2))
$$;
DELETE FROM mnt_p WHERE id = 1;
SELECT mnt_ok();
UPDATE mnt_p SET id = 20 WHERE id = 2;
SELECT mnt_ok();
CREATE TABLE mnt_trig (a int);
CREATE FUNCTION mnt_trigf() RETURNS trigger LANGUAGE plpgsql AS
  $$ BEGIN INSERT INTO mnt_c VALUES (99, NULL, 99); RETURN NULL; END $$;
CREATE CONSTRAINT TRIGGER mnt_ct AFTER INSERT ON mnt_trig
  DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION mnt_trigf();
INSERT INTO mnt_trig VALUES (1);
SELECT mnt_ok();
SELECT n, s FROM mnt_mc WHERE pid IS NULL;
BEGIN;
UPDATE mnt_c SET v = v + 1 WHERE id = 3;
UPDATE mnt_c SET v = v + 1 WHERE id = 3;
UPDATE mnt_c SET pid = NULL WHERE id = 3;
UPDATE mnt_c SET v = 0 WHERE id = 3;
COMMIT;
SELECT mnt_ok();
MERGE INTO mnt_c t USING (VALUES (99)) s(id) ON t.id = s.id
  WHEN MATCHED THEN DELETE;
SELECT mnt_ok();
WITH a AS (INSERT INTO mnt_c VALUES (70, NULL, 7) RETURNING 1)
INSERT INTO mnt_c2 SELECT 70, NULL, 7 FROM a;
SELECT mnt_ok();
BEGIN ISOLATION LEVEL SERIALIZABLE;
INSERT INTO mnt_c VALUES (60, NULL, 1);
COMMIT;
SELECT mnt_ok();
DROP FUNCTION mnt_ok();
DROP TABLE mnt_trig, mnt_c, mnt_c2, mnt_p CASCADE;
DROP FUNCTION mnt_trigf();

-- A count delta must not evaluate unchanged base rows.
CREATE FUNCTION ivm_count_filter(i int) RETURNS boolean LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  IF i = 0 AND current_setting('ivm.count_fail', true) = 'on' THEN
    RAISE EXCEPTION 'unchanged row read';
  END IF;
  RETURN true;
END
$$;
CREATE TABLE ivm_count_fast (k int, v int);
INSERT INTO ivm_count_fast VALUES (1, 0), (NULL, 2);
CREATE MATERIALIZED VIEW ivm_count_fast_m WITH (incremental_view_maintenance) AS
 SELECT k, count(*) AS n, count(*) AS n2 FROM ivm_count_fast
 WHERE ivm_count_filter(v) GROUP BY k;
SET ivm.count_fail = 'on';
INSERT INTO ivm_count_fast VALUES (1, 1), (NULL, 1), (2, 1);
SELECT * FROM ivm_count_fast_m ORDER BY k;
RESET ivm.count_fail;
BEGIN;
INSERT INTO ivm_count_fast VALUES (1, 3);
REFRESH MATERIALIZED VIEW ivm_count_fast_m;
COMMIT;
SELECT * FROM ivm_count_fast_m ORDER BY k;
DROP TABLE ivm_count_fast CASCADE;
DROP FUNCTION ivm_count_filter(int);

-- A new view's initial population already includes the pending capture.
CREATE TABLE ic_epoch (k int);
INSERT INTO ic_epoch VALUES (1), (2), (2);
CREATE MATERIALIZED VIEW ic_epoch_a WITH (incremental_view_maintenance) AS
 SELECT k, count(*) AS n FROM ic_epoch GROUP BY k;
BEGIN;
INSERT INTO ic_epoch VALUES (1);
CREATE MATERIALIZED VIEW ic_epoch_b WITH (incremental_view_maintenance) AS
 SELECT k, count(*) AS n FROM ic_epoch GROUP BY k;
COMMIT;
SELECT * FROM ic_epoch_a ORDER BY k;
SELECT * FROM ic_epoch_b ORDER BY k;
-- Additional unique indexes require replacing all touched groups together.
DELETE FROM ic_epoch WHERE ctid IN (SELECT ctid FROM ic_epoch WHERE k = 1 LIMIT 1);
CREATE UNIQUE INDEX ic_epoch_n ON ic_epoch_a ((n + 0)) WHERE n > 0;
BEGIN;
INSERT INTO ic_epoch VALUES (1);
DELETE FROM ic_epoch WHERE ctid IN (SELECT ctid FROM ic_epoch WHERE k = 2 LIMIT 1);
COMMIT;
SELECT * FROM ic_epoch_a ORDER BY k;
SELECT * FROM ic_epoch_b ORDER BY k;
-- A nonunique count index must receive normal index updates.
DROP INDEX ic_epoch_n;
CREATE INDEX ON ic_epoch_a (n);
INSERT INTO ic_epoch VALUES (2), (2);
SET enable_seqscan = off;
SELECT * FROM ic_epoch_a WHERE n = 3;
RESET enable_seqscan;
-- Net zero keys and a spilling sort leave the same counts.
SET work_mem = '64kB';
BEGIN;
INSERT INTO ic_epoch SELECT 10 + i FROM generate_series(1, 10000) i;
DELETE FROM ic_epoch WHERE k > 10;
COMMIT;
RESET work_mem;
SELECT * FROM ic_epoch_a ORDER BY k;
DROP TABLE ic_epoch CASCADE;

-- Captured rows still require the view owner's current SELECT permissions.
CREATE ROLE regress_ivm_count_owner;
GRANT CREATE ON SCHEMA public TO regress_ivm_count_owner;
CREATE TABLE ic_acl (k int, unused int);
GRANT SELECT, MAINTAIN ON ic_acl TO regress_ivm_count_owner;
SET ROLE regress_ivm_count_owner;
CREATE MATERIALIZED VIEW ic_acl_m WITH (incremental_view_maintenance) AS
 SELECT k, count(*) AS n FROM ic_acl GROUP BY k;
RESET ROLE;
REVOKE SELECT ON ic_acl FROM regress_ivm_count_owner;
INSERT INTO ic_acl VALUES (1, 10);
SELECT * FROM ic_acl;
GRANT SELECT(k) ON ic_acl TO regress_ivm_count_owner;
INSERT INTO ic_acl VALUES (2, 20);
SELECT * FROM ic_acl_m;
REVOKE SELECT(k) ON ic_acl FROM regress_ivm_count_owner;
BEGIN;
INSERT INTO ic_acl VALUES (3, 30);
COMMIT;
SELECT * FROM ic_acl_m;
DROP TABLE ic_acl CASCADE;
REVOKE CREATE ON SCHEMA public FROM regress_ivm_count_owner;
DROP ROLE regress_ivm_count_owner;

-- Moving state must maintain argument changes without rereading old inputs.
CREATE FUNCTION ivm_state_filter(i int) RETURNS boolean LANGUAGE plpgsql IMMUTABLE AS $$
BEGIN
  IF i = 0 AND current_setting('ivm.state_fail', true) = 'on' THEN
    RAISE EXCEPTION 'unchanged aggregate input read';
  END IF;
  RETURN true;
END
$$;
CREATE TABLE ivm_state_base (k int, marker int, v int, s smallint);
INSERT INTO ivm_state_base VALUES (1, 0, 10, 2), (1, 1, NULL, NULL);
CREATE MATERIALIZED VIEW ivm_state_m WITH (incremental_view_maintenance) AS
 SELECT k, count(*) AS n, count(v) AS nv, sum(v) AS total, avg(v) AS mean,
        sum(s) AS small_total, avg(s) AS small_mean
 FROM ivm_state_base WHERE ivm_state_filter(marker) GROUP BY k;
SET ivm.state_fail = 'on';
UPDATE ivm_state_base SET v = 20, s = 4 WHERE marker = 1;
RESET ivm.state_fail;
SELECT k, n, nv, total, mean, small_total, small_mean FROM ivm_state_m;
SELECT NOT EXISTS (
 (TABLE ivm_state_m EXCEPT ALL
  SELECT k, count(*), count(v), sum(v), avg(v), sum(s), avg(s)
  FROM ivm_state_base GROUP BY k)
 UNION ALL
 (SELECT k, count(*), count(v), sum(v), avg(v), sum(s), avg(s)
  FROM ivm_state_base GROUP BY k EXCEPT ALL TABLE ivm_state_m)
) AS matches_query;
-- Transient rows retain their arguments even when their net group weight is zero.
BEGIN;
INSERT INTO ivm_state_base VALUES (2, 1, NULL, NULL);
UPDATE ivm_state_base SET v = 7, s = 7 WHERE k = 2;
DELETE FROM ivm_state_base WHERE k = 2;
COMMIT;
SELECT k, n, nv, total, mean FROM ivm_state_m;
UPDATE ivm_state_base SET v = NULL, s = NULL;
SELECT k, n, nv, total, mean FROM ivm_state_m;
DELETE FROM ivm_state_base WHERE marker = 1;
SELECT k, n, nv, total, mean FROM ivm_state_m;
INSERT INTO ivm_state_base VALUES (1, 1, 6, 6), (NULL, 1, 4, 4);
SELECT k, n, nv, total, mean FROM ivm_state_m ORDER BY k;
REFRESH MATERIALIZED VIEW ivm_state_m;
UPDATE ivm_state_base SET v = v + 2;
SELECT k, n, nv, total, mean FROM ivm_state_m ORDER BY k;
DROP TABLE ivm_state_base CASCADE;
DROP FUNCTION ivm_state_filter(int);

-- Internal names must not reserve otherwise valid output aliases.
CREATE TABLE ivm_state_names (k int, v int);
INSERT INTO ivm_state_names VALUES (1, 2);
CREATE MATERIALIZED VIEW ivm_state_alias WITH (incremental_view_maintenance) AS
 SELECT k AS pg_ivm_state_3_0, sum(v) AS pg_ivm_state_3_1
 FROM ivm_state_names GROUP BY k;
INSERT INTO ivm_state_names VALUES (1, 3);
SELECT * FROM ivm_state_alias;
DROP TABLE ivm_state_names CASCADE;

-- A changed ctid before COMMIT proves REFRESH did not skip equal visible finals.
-- The unchanged control rules out unconditional delete/reinsert of every group.
CREATE TABLE refresh_state_base (k integer, v integer);
INSERT INTO refresh_state_base VALUES (1, 2), (1, 4), (2, 10), (NULL, 7);
CREATE MATERIALIZED VIEW refresh_state_mv WITH (incremental_view_maintenance) AS
  SELECT k, avg(v) AS a FROM refresh_state_base GROUP BY k;
DO $$
BEGIN
  ASSERT (SELECT reltoastrelid <> 0 FROM pg_class WHERE oid = 'refresh_state_mv'::regclass),
    'hidden array state needs TOAST before initial population';
END $$;
CREATE TEMP TABLE refresh_state_tids AS SELECT k, ctid AS tid FROM refresh_state_mv;
BEGIN;
DELETE FROM refresh_state_base WHERE k = 1;
INSERT INTO refresh_state_base VALUES (1, 3), (1, 3), (1, 3);
REFRESH MATERIALIZED VIEW CONCURRENTLY refresh_state_mv;
DO $$
BEGIN
  ASSERT (SELECT mv.ctid <> saved.tid FROM refresh_state_mv mv
          JOIN refresh_state_tids saved USING (k) WHERE k = 1),
    'equal visible average hid changed count and sum';
  ASSERT (SELECT mv.ctid = saved.tid FROM refresh_state_mv mv
          JOIN refresh_state_tids saved USING (k) WHERE k = 2),
    'unchanged group should keep its physical row';
  ASSERT (SELECT a = 3 FROM refresh_state_mv WHERE k = 1);
END $$;
COMMIT;
INSERT INTO refresh_state_base VALUES (1, 9);
DO $$ BEGIN
  ASSERT (SELECT a = 4.5 FROM refresh_state_mv WHERE k = 1);
END $$;

-- Additional unique indexes must accept a swap across existing groups.
CREATE UNIQUE INDEX refresh_state_a ON refresh_state_mv(a);
BEGIN;
UPDATE refresh_state_base SET v = CASE WHEN k = 1 THEN 10 ELSE 4 END WHERE k IS NOT NULL;
INSERT INTO refresh_state_base VALUES (2, 5);
REFRESH MATERIALIZED VIEW CONCURRENTLY refresh_state_mv;
DO $$ BEGIN
  ASSERT (SELECT a = 10 FROM refresh_state_mv WHERE k = 1);
  ASSERT (SELECT a = 4.5 FROM refresh_state_mv WHERE k = 2);
  ASSERT (SELECT a = 7 FROM refresh_state_mv WHERE k IS NULL);
END $$;
COMMIT;
DROP INDEX refresh_state_a;
REFRESH MATERIALIZED VIEW refresh_state_mv;
INSERT INTO refresh_state_base VALUES (1, 20);
DO $$ BEGIN
  ASSERT (SELECT a = 12 FROM refresh_state_mv WHERE k = 1);
END $$;
REFRESH MATERIALIZED VIEW refresh_state_mv WITH NO DATA;
REFRESH MATERIALIZED VIEW refresh_state_mv;
INSERT INTO refresh_state_base VALUES (2, 8);
DO $$ BEGIN
  ASSERT (SELECT a = (SELECT avg(v) FROM refresh_state_base WHERE k = 2)
          FROM refresh_state_mv WHERE k = 2);
END $$;

-- The nonincremental path still uses its existing public row diff.
CREATE MATERIALIZED VIEW refresh_plain_mv AS SELECT DISTINCT k, v FROM refresh_state_base;
CREATE UNIQUE INDEX refresh_plain_key ON refresh_plain_mv(k, v);
REFRESH MATERIALIZED VIEW CONCURRENTLY refresh_plain_mv;
DROP MATERIALIZED VIEW refresh_plain_mv;
DROP MATERIALIZED VIEW refresh_state_mv;
DROP TABLE refresh_state_base;

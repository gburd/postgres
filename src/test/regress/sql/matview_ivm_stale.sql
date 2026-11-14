-- Function changes invalidate every recorded dependent incremental view.
CREATE SCHEMA ivm_stale;
SET search_path = ivm_stale, public;
CREATE TABLE base(k int, v int);
INSERT INTO base VALUES (1, 10), (1, 20);
CREATE FUNCTION keep(int) RETURNS bool LANGUAGE sql IMMUTABLE
  RETURN $1 >= 10;
CREATE FUNCTION indirect(int) RETURNS bool LANGUAGE sql IMMUTABLE
  RETURN keep($1);
CREATE MATERIALIZED VIEW counts WITH (incremental_view_maintenance) AS
  SELECT k, count(*) AS n FROM base WHERE keep(v) GROUP BY k;
CREATE MATERIALIZED VIEW states WITH (incremental_view_maintenance) AS
  SELECT k, sum(v) AS s, avg(v) AS a FROM base WHERE indirect(v) GROUP BY k;
CREATE MATERIALIZED VIEW scalar WITH (incremental_view_maintenance) AS
  SELECT sum(v) FROM base WHERE keep(v);
CREATE TEMP TABLE identities AS
  SELECT ivmrelid, ivmkeyidx, (SELECT array_agg(attnum ORDER BY attnum)
    FROM pg_attribute WHERE attrelid=ivmrelid AND attisinternal) AS attrs
  FROM pg_matview_ivm WHERE ivmrelid IN ('counts'::regclass, 'states'::regclass);
PREPARE scan AS TABLE counts;
EXECUTE scan;
CREATE OR REPLACE FUNCTION keep(int) RETURNS bool LANGUAGE sql IMMUTABLE
  RETURN $1 >= 20;
SELECT ivmrelid::regclass, ivmstale FROM pg_matview_ivm
  WHERE ivmrelid IN ('counts'::regclass, 'states'::regclass, 'scalar'::regclass)
  ORDER BY ivmrelid::regclass::text;
EXECUTE scan;
TABLE states;
TABLE scalar;
EXPLAIN (COSTS OFF) TABLE counts;
EXPLAIN (ANALYZE, COSTS OFF, TIMING OFF) TABLE counts;
SELECT * FROM counts WHERE false;
INSERT INTO base VALUES (1, 30);
REFRESH MATERIALIZED VIEW CONCURRENTLY counts;
REFRESH MATERIALIZED VIEW states;
REFRESH MATERIALIZED VIEW scalar;
TABLE counts;
TABLE states;
TABLE scalar;
SELECT i.ivmrelid::regclass, i.ivmkeyidx = m.ivmkeyidx AS same_index,
  i.attrs IS NOT DISTINCT FROM (SELECT array_agg(attnum ORDER BY attnum)
    FROM pg_attribute WHERE attrelid=i.ivmrelid AND attisinternal) AS same_attrs
  FROM identities i JOIN pg_matview_ivm m USING (ivmrelid) ORDER BY 1;
INSERT INTO base VALUES (1, 40);
TABLE states;
BEGIN;
ALTER FUNCTION keep(int) VOLATILE;
INSERT INTO base VALUES (1, 50);
ROLLBACK;
TABLE counts;
BEGIN;
SAVEPOINT s;
CREATE OR REPLACE FUNCTION keep(int) RETURNS bool LANGUAGE sql IMMUTABLE RETURN false;
ROLLBACK TO s;
TABLE counts;
COMMIT;
ALTER FUNCTION keep(int) VOLATILE;
REFRESH MATERIALIZED VIEW states;
CREATE MATERIALIZED VIEW bad_nested WITH (incremental_view_maintenance) AS
  SELECT k, sum(v) FROM base WHERE indirect(v) GROUP BY k;
REFRESH MATERIALIZED VIEW counts;
TABLE counts;
REFRESH MATERIALIZED VIEW counts WITH NO DATA;
SELECT ivmstale FROM pg_matview_ivm WHERE ivmrelid='counts'::regclass;
CREATE MATERIALIZED VIEW restored
  WITH (incremental_view_maintenance, incremental_view_maintenance_stale)
  AS SELECT k, count(*) FROM base WHERE keep(v) GROUP BY k WITH NO DATA;
SELECT ivmstale FROM pg_matview_ivm WHERE ivmrelid='restored'::regclass;
TABLE restored;
CREATE MATERIALIZED VIEW bad WITH (incremental_view_maintenance_stale)
  AS SELECT * FROM base WITH NO DATA;
CREATE MATERIALIZED VIEW bad
  WITH (incremental_view_maintenance, incremental_view_maintenance_stale)
  AS SELECT k, count(*) FROM base WHERE keep(v) GROUP BY k;
CREATE MATERIALIZED VIEW bad
  WITH (incremental_view_maintenance, incremental_view_maintenance_stale)
  AS SELECT k, count(*) FROM base GROUP BY k HAVING count(*) > 0 WITH NO DATA;
CREATE MATERIALIZED VIEW bad
  WITH (incremental_view_maintenance, incremental_view_maintenance_stale=false)
  AS SELECT k, count(*) FROM base GROUP BY k WITH NO DATA;
CREATE MATERIALIZED VIEW bad
  WITH (incremental_view_maintenance, incremental_view_maintenance_stale,
        incremental_view_maintenance_stale)
  AS SELECT k, count(*) FROM base GROUP BY k WITH NO DATA;
CREATE TABLE bad WITH (incremental_view_maintenance_stale)
  AS SELECT * FROM base WITH NO DATA;
ALTER MATERIALIZED VIEW restored SET (incremental_view_maintenance_stale=true);
ALTER FUNCTION keep(int) IMMUTABLE;
BEGIN;
REFRESH MATERIALIZED VIEW counts;
TABLE counts;
COMMIT;
REFRESH MATERIALIZED VIEW states;
REFRESH MATERIALIZED VIEW scalar;
REFRESH MATERIALIZED VIEW restored;
BEGIN;
INSERT INTO base VALUES (2, 100);
CREATE OR REPLACE FUNCTION keep(int) RETURNS bool LANGUAGE plpgsql IMMUTABLE AS
  $$ BEGIN RAISE EXCEPTION 'predicate must not run while stale'; END $$;
COMMIT;
INSERT INTO base VALUES (2, 200);
REFRESH MATERIALIZED VIEW states;
SELECT ivmstale FROM pg_matview_ivm WHERE ivmrelid='states'::regclass;
-- Operator dependencies also reach their implementation function.
CREATE FUNCTION op_keep(int, int) RETURNS bool LANGUAGE sql IMMUTABLE RETURN $1 >= $2;
CREATE OPERATOR >=# (FUNCTION = op_keep, LEFTARG = int, RIGHTARG = int);
CREATE MATERIALIZED VIEW operator_view WITH (incremental_view_maintenance) AS
  SELECT k, count(*) FROM base WHERE v >=# 20 GROUP BY k;
ALTER FUNCTION op_keep(int, int) VOLATILE;
SELECT * FROM operator_view ORDER BY k;
REFRESH MATERIALIZED VIEW operator_view;
ALTER FUNCTION op_keep(int, int) IMMUTABLE;
REFRESH MATERIALIZED VIEW operator_view;
SELECT * FROM operator_view ORDER BY k;
-- An initialized cursor cannot outlive a same-transaction invalidation.
BEGIN;
DECLARE stale_cursor CURSOR FOR SELECT * FROM operator_view ORDER BY k;
FETCH 1 FROM stale_cursor;
ALTER FUNCTION op_keep(int, int) VOLATILE;
ROLLBACK;
SELECT * FROM operator_view ORDER BY k;
BEGIN;
ALTER FUNCTION op_keep(int, int) VOLATILE;
INSERT INTO base VALUES (3, 300);
COMMIT;
SELECT ivmstale FROM pg_matview_ivm WHERE ivmrelid='operator_view'::regclass;
ALTER FUNCTION op_keep(int, int) IMMUTABLE;
REFRESH MATERIALIZED VIEW operator_view;
SELECT * FROM operator_view ORDER BY k;
-- Restore does not bypass base-table privileges, including WITH NO DATA.
CREATE ROLE ivm_stale_user;
GRANT USAGE, CREATE ON SCHEMA ivm_stale TO ivm_stale_user;
GRANT SELECT ON base TO ivm_stale_user;
SET ROLE ivm_stale_user;
CREATE MATERIALIZED VIEW denied WITH
  (incremental_view_maintenance, incremental_view_maintenance_stale)
  AS SELECT k, count(*) FROM base GROUP BY k WITH NO DATA;
RESET ROLE;
REVOKE ALL ON SCHEMA ivm_stale FROM ivm_stale_user;
REVOKE ALL ON base FROM ivm_stale_user;
DROP ROLE ivm_stale_user;
-- Nested user SQL does not inherit a repair executor's scan permission.
CREATE TABLE other_base(k int);
INSERT INTO other_base VALUES(1);
CREATE FUNCTION other_keep(int) RETURNS bool LANGUAGE sql IMMUTABLE RETURN true;
CREATE MATERIALIZED VIEW other_view WITH (incremental_view_maintenance) AS
  SELECT k, count(*) FROM other_base WHERE other_keep(k) GROUP BY k;
CREATE FUNCTION consult(int) RETURNS bool LANGUAGE plpgsql IMMUTABLE AS
  $$ BEGIN PERFORM * FROM ivm_stale.other_view; RETURN true; END $$;
CREATE MATERIALIZED VIEW consulting WITH (incremental_view_maintenance) AS
  SELECT k, count(*) FROM base WHERE consult(v) GROUP BY k;
ALTER FUNCTION other_keep(int) STRICT;
REFRESH MATERIALIZED VIEW CONCURRENTLY consulting;
TABLE other_view;
DEALLOCATE scan;
RESET search_path;
DROP SCHEMA ivm_stale CASCADE;

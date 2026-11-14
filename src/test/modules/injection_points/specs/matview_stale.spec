# A queued maintainer must inspect stale status and reload its program only
# after taking its view lock.  Function replacement never waits in reverse order.
setup
{
  CREATE EXTENSION injection_points;
  CREATE TABLE stale_base(k int, v int);
  INSERT INTO stale_base VALUES (1, 10);
  CREATE FUNCTION stale_keep(int) RETURNS bool LANGUAGE sql IMMUTABLE RETURN true;
  CREATE MATERIALIZED VIEW stale_view WITH (incremental_view_maintenance) AS
    SELECT k, count(*) AS n FROM stale_base WHERE stale_keep(v) GROUP BY k;
}
teardown
{
  DROP TABLE stale_base CASCADE;
  DROP FUNCTION stale_keep(int);
  DROP EXTENSION injection_points;
}
session writer
setup
{
  SELECT injection_points_set_local();
  SELECT injection_points_attach('matview-ivm-count-before-lock', 'wait');
}
step insert { INSERT INTO stale_base VALUES (1, 20); }
step after_lock
{
  SELECT injection_points_detach('matview-ivm-count-before-lock');
  SELECT injection_points_attach('matview-ivm-maintained', 'wait');
}
step done { }
session ddl
step replace
{
  CREATE OR REPLACE FUNCTION stale_keep(int) RETURNS bool LANGUAGE sql IMMUTABLE
    RETURN $1 >= 20;
}
step bad
{
  CREATE OR REPLACE FUNCTION stale_keep(int) RETURNS bool LANGUAGE plpgsql IMMUTABLE
    AS $$ BEGIN RAISE EXCEPTION 'stale predicate executed'; END $$;
}
step wake
{
  SELECT injection_points_detach('matview-ivm-count-before-lock');
  SELECT injection_points_wakeup('matview-ivm-count-before-lock');
}
step wake_after
{
  SELECT injection_points_detach('matview-ivm-maintained');
  SELECT injection_points_wakeup('matview-ivm-maintained');
}
step refresh { REFRESH MATERIALIZED VIEW CONCURRENTLY stale_view; }
step check
{
  SELECT ivmstale FROM pg_matview_ivm WHERE ivmrelid='stale_view'::regclass;
  SELECT count(*) FROM stale_base;
}
step read { TABLE stale_view; }

permutation insert bad wake done check read
permutation insert replace refresh wake done check read
permutation after_lock insert replace wake_after done read replace check

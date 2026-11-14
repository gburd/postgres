# Certification must describe both the current definition and the rows visible
# to the reader, including a snapshot taken before replacement and repair.
setup
{
  CREATE TABLE stale_base (k int, v int);
  INSERT INTO stale_base VALUES (1, 10), (1, 20);
  CREATE FUNCTION stale_keep(int) RETURNS bool LANGUAGE sql IMMUTABLE RETURN $1 >= 10;
  CREATE MATERIALIZED VIEW stale_view WITH (incremental_view_maintenance) AS
    SELECT k, count(*) AS n, sum(v) AS s FROM stale_base WHERE stale_keep(v) GROUP BY k;
}
teardown
{
  DROP TABLE stale_base CASCADE;
  DROP FUNCTION stale_keep(int);
}
session reader
step rr { BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1; }
step read { TABLE stale_view; }
step rollback { ROLLBACK; }
session changer
step begin { BEGIN; }
step replace
{
  CREATE OR REPLACE FUNCTION stale_keep(int) RETURNS bool LANGUAGE sql IMMUTABLE
    RETURN $1 >= 20;
}
step refresh { REFRESH MATERIALIZED VIEW stale_view; }
step concurrent { REFRESH MATERIALIZED VIEW CONCURRENTLY stale_view; }
step commit { COMMIT; }
step abort { ROLLBACK; }
step create
{
  CREATE MATERIALIZED VIEW stale_new WITH (incremental_view_maintenance) AS
    SELECT k, count(*) FROM stale_base WHERE stale_keep(v) GROUP BY k;
}
step drop { DROP MATERIALIZED VIEW stale_new; }
step newread { TABLE stale_new; }
step reindex { REINDEX INDEX CONCURRENTLY stale_view_ivm_key; }
session observer
step freeze { VACUUM FREEZE pg_matview_ivm; }
step fresh { TABLE stale_view; }
step write { INSERT INTO stale_base VALUES (1, 30); }
step replace2
{
  CREATE OR REPLACE FUNCTION stale_keep(int) RETURNS bool LANGUAGE sql IMMUTABLE
    RETURN $1 >= 15;
}
step alter2 { ALTER FUNCTION stale_keep(int) STRICT; }
step create2
{
  CREATE MATERIALIZED VIEW stale_new WITH (incremental_view_maintenance) AS
    SELECT k, count(*) FROM stale_base WHERE stale_keep(v) GROUP BY k;
}

permutation rr replace concurrent read rollback fresh
permutation rr replace refresh read rollback fresh
permutation rr replace concurrent freeze read rollback fresh
permutation rr write read rollback fresh
permutation begin replace refresh fresh commit fresh
permutation begin replace abort fresh
permutation rr read replace rollback replace fresh
permutation begin create replace2 commit newread drop
permutation begin refresh alter2 commit fresh
permutation begin replace create commit newread drop fresh
permutation rr reindex read rollback fresh
permutation begin replace create2 commit newread drop

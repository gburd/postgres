# Change the index set after the maintainer's precheck but before its lock.
setup
{
  CREATE EXTENSION injection_points;
  CREATE TABLE count_base (k int);
  INSERT INTO count_base VALUES (1);
  CREATE MATERIALIZED VIEW count_view WITH (incremental_view_maintenance) AS
    SELECT k, count(*) AS n FROM count_base GROUP BY k;
}
teardown
{
  DROP TABLE count_base CASCADE;
  DROP EXTENSION injection_points;
}
session a
setup
{
  SELECT injection_points_set_local();
  SELECT injection_points_attach('matview-ivm-count-before-lock', 'wait');
}
step insert_a { INSERT INTO count_base VALUES (1); }
step done_a { }
session b
setup
{
  SELECT injection_points_set_local();
}
step park_create { SELECT injection_points_attach('define-index-before-set-valid', 'wait'); }
step park_reindex
{
  SELECT injection_points_attach('reindex-relation-concurrently-before-swap', 'wait');
}
step create_index { CREATE UNIQUE INDEX CONCURRENTLY count_extra ON count_view(n); }
step reindex { REINDEX INDEX CONCURRENTLY count_view_ivm_key; }
step done_b { }
session c
step wake_a
{
  SELECT injection_points_detach('matview-ivm-count-before-lock');
  SELECT injection_points_wakeup('matview-ivm-count-before-lock');
}
step wake_create
{
  SELECT injection_points_detach('define-index-before-set-valid');
  SELECT injection_points_wakeup('define-index-before-set-valid');
}
step wake_reindex
{
  SELECT injection_points_detach('reindex-relation-concurrently-before-swap');
  SELECT injection_points_wakeup('reindex-relation-concurrently-before-swap');
}
step check { SELECT * FROM count_view; SELECT count(*) FROM count_base; }

# CIC waits for the writer's snapshot; the writer must request retry, not wait
# for an ExclusiveLock upgrade against CIC's session lock.
permutation park_create insert_a create_index wake_a done_a wake_create done_b check
# The old index stays live during a swap, so the same conditional lock applies.
permutation park_reindex insert_a reindex wake_a done_a wake_reindex done_b check

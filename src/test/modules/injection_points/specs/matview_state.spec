# Both maintainers pass the absent-key precheck; the paused one must retry
# speculative insertion with a freshly formed proposed tuple.
setup
{
  CREATE EXTENSION injection_points;
  CREATE TABLE count_base (k int);
  CREATE MATERIALIZED VIEW count_view WITH (incremental_view_maintenance) AS
    SELECT k, count(*) AS n, sum(k) AS total, avg(k) AS mean
    FROM count_base GROUP BY k;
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
  SELECT injection_points_attach('matview-ivm-count-before-insert', 'wait');
}
step a_hold
{
  SELECT injection_points_detach('matview-ivm-count-before-insert');
  SELECT injection_points_attach('matview-ivm-maintained', 'wait');
}
step a_insert { INSERT INTO count_base VALUES (1); }
step a_done { }
session b
step b_disjoint { INSERT INTO count_base VALUES (2); }
step b_insert { INSERT INTO count_base VALUES (1); }
step wake
{
  SELECT injection_points_detach('matview-ivm-count-before-insert');
  SELECT injection_points_wakeup('matview-ivm-count-before-insert');
}
step check
{
  SELECT * FROM count_view ORDER BY k;
  SELECT count(*) FROM count_base;
}

# The first maintainer holds its group and relation locks until it is released.
session c
step release_maintainer
{
  SELECT injection_points_detach('matview-ivm-maintained');
  SELECT injection_points_wakeup('matview-ivm-maintained');
}
permutation a_hold a_insert b_disjoint release_maintainer a_done check
permutation a_insert b_insert wake a_done check

-- Box opclass ordering-return tests for the "ORDER BY values to the target
-- list" feature.  These require the point-to-box distance fix (a separate
-- patch, "Compute the distance between a point and a box exactly") so that
-- box_ops' leaf distance equals the <-> operator's and gistcanreturnorderby /
-- spgcanreturnorderby qualify box_ops.  Until that patch lands this file is
-- not wired into the schedule; once it does, fold these blocks back into
-- gist.sql beside the point_ops cases (and drop this file).
set enable_indexonlyscan = off;

create table gist_tbl (b box, p point, c circle);
insert into gist_tbl
select box(point(0.05 * i, 0.05 * i), point(0.05 * i, 0.05 * i)),
       point(0.05 * i, 0.05 * i),
       circle(point(0.05 * i, 0.05 * i), 1.0)
from generate_series(0, 10000) as i;
create index gist_tbl_box_index on gist_tbl using gist (b);
vacuum analyze gist_tbl;

-- The box opclass qualifies: its leaf distance is the operator's.
explain (verbose, costs off)
select b, b <-> point(5.2, 5.91) as dist from gist_tbl
  where b <@ box(point(5,5), point(6,6)) order by b <-> point(5.2, 5.91);

select count(*) filter (where dist = b <-> point(5.2, 5.91)) as same,
       count(*) as total
  from (select b, b <-> point(5.2, 5.91) as dist from gist_tbl
          order by b <-> point(5.2, 5.91) limit 300) ss;
-- Including for a point just off an edge's line, where the operator used to
-- be off in the last digits.
create temp table gist_box_eps (b box);
insert into gist_box_eps values ('((0,0),(1,1))');
create index on gist_box_eps using gist (b);
select count(*) filter (where dist = b <-> point(0.9999996, 2)) as same,
       count(*) as total
  from (select b, b <-> point(0.9999996, 2) as dist from gist_box_eps
          order by b <-> point(0.9999996, 2) limit 1) ss;
drop table gist_box_eps;

-- SP-GiST's box opclass qualifies as well.
create temp table spg_orderby (b box);
insert into spg_orderby
  select box(point(i % 97 * 0.31, i / 97 * 0.29),
             point(i % 97 * 0.31 + 0.2, i / 97 * 0.29 + 0.1))
  from generate_series(1, 5000) i;
create index spg_orderby_box on spg_orderby using spgist (b);
explain (verbose, costs off)
select b <-> point(3, 4) as dist from spg_orderby
  order by b <-> point(3, 4) limit 3;
select count(*) filter (where dist = b <-> point(3, 4)) as same,
       count(*) as total
  from (select b, b <-> point(3, 4) as dist from spg_orderby
          order by b <-> point(3, 4) limit 300) ss;
drop table spg_orderby;

drop index gist_tbl_box_index;
drop table gist_tbl;
reset enable_indexonlyscan;

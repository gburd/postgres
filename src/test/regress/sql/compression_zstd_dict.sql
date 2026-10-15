-- Tests for zstd TOAST compression with dictionaries, and their lifecycle:
-- dictionaries belong to one column, values compressed with them never leave
-- that column in compressed form, a rewrite retires old dictionaries, and
-- dropping the column or table drops them.

SELECT NOT(enumvals @> '{zstd}') AS skip_test FROM pg_settings WHERE
  name = 'default_toast_compression' \gset
\if :skip_test
   \echo '*** skipping TOAST tests with zstd dictionaries (not supported) ***'
   \quit
\endif

CREATE SCHEMA zstd_dict;
SET search_path TO zstd_dict, public;

\set HIDE_TOAST_COMPRESSION false

-- Many similar JSON documents: the case dictionaries are made for.  The
-- notes field pads each one past the TOAST threshold, so that the heap
-- tries to compress it.
CREATE FUNCTION doc(i int) RETURNS text LANGUAGE SQL AS $$
  SELECT format('{"customer_id": %s, "status": "active", "region": "us-east", '
                '"plan": "enterprise", "features": ["sso", "audit", "backup"], '
                '"tags": ["%s", "priority-%s"], "notes": "%s"}',
                i, fipshash(i::text), i % 5, repeat('lorem ipsum dolor sit amet ', 80))
$$;

CREATE TABLE cmdict (id int, f1 text COMPRESSION zstd_dict);
\d+ cmdict

-- before a dictionary is trained, zstd_dict compresses with plain zstd
INSERT INTO cmdict SELECT g, doc(g) FROM generate_series(1, 200) g;
SELECT pg_column_compression(f1), count(*) FROM cmdict GROUP BY 1;

-- training needs the MAINTAIN privilege, as ANALYZE does; only for a
-- zstd_dict column
CREATE ROLE regress_dict_user;
GRANT USAGE ON SCHEMA zstd_dict TO regress_dict_user;
GRANT SELECT ON cmdict TO regress_dict_user;
SET ROLE regress_dict_user;
SELECT pg_train_toast_dictionary('zstd_dict.cmdict', 'f1');
RESET ROLE;
-- a view is refused before anything is locked
CREATE VIEW cmview AS SELECT 'x'::text AS f1;
SELECT pg_train_toast_dictionary('cmview', 'f1');
DROP VIEW cmview;
CREATE TABLE cmplain (f1 text COMPRESSION zstd);
SELECT pg_train_toast_dictionary('cmplain', 'f1');
SELECT pg_train_toast_dictionary('cmdict', 'nosuchcol');
SELECT pg_train_toast_dictionary('cmdict', 'f1', 10);
SELECT pg_train_toast_dictionary('pg_class', 'relname');
-- a table with no values to train from gets no dictionary
CREATE TABLE cmempty (f1 text COMPRESSION zstd_dict);
SELECT pg_train_toast_dictionary('cmempty', 'f1');
DROP TABLE cmempty;
-- one value wider than the whole sample budget does not use it up
CREATE TABLE cmwide (id int, f1 text COMPRESSION zstd_dict);
INSERT INTO cmwide VALUES (0, repeat(fipshash('wide'), 8000));
INSERT INTO cmwide SELECT g, doc(g) FROM generate_series(1, 300) g;
SELECT pg_train_toast_dictionary('cmwide', 'f1', 1024) IS NOT NULL AS trained_small;
DROP TABLE cmwide;
-- the catalog is not readable by ordinary users
SET ROLE regress_dict_user;
SELECT count(*) FROM pg_toast_dictionary;
RESET ROLE;

GRANT MAINTAIN ON cmdict TO regress_dict_user;
SET ROLE regress_dict_user;
SELECT pg_train_toast_dictionary('zstd_dict.cmdict', 'f1', 4096) IS NOT NULL AS trained;
RESET ROLE;
REVOKE MAINTAIN ON cmdict FROM regress_dict_user;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdcurrent) AS ncurrent
  FROM pg_toast_dictionary WHERE tdrelid = 'cmdict'::regclass;
-- pg_toast_dictionaries shows them, without their contents, to those who
-- can read the column
SELECT tablename, attname, is_current, dict_size BETWEEN 256 AND 4096 AS size_ok
  FROM pg_toast_dictionaries WHERE schemaname = 'zstd_dict' AND tablename = 'cmdict';
SET ROLE regress_dict_user;
SELECT count(*) AS visible_with_select FROM pg_toast_dictionaries WHERE schemaname = 'zstd_dict' AND tablename = 'cmdict';
RESET ROLE;
REVOKE SELECT ON cmdict FROM regress_dict_user;
SET ROLE regress_dict_user;
SELECT count(*) AS visible_without_select FROM pg_toast_dictionaries WHERE schemaname = 'zstd_dict' AND tablename = 'cmdict';
RESET ROLE;
GRANT SELECT ON cmdict TO regress_dict_user;

-- new values use the dictionary, and read back correctly, whole and sliced
INSERT INTO cmdict SELECT g, doc(g) FROM generate_series(201, 400) g;
SELECT pg_column_compression(f1), count(*) FROM cmdict GROUP BY 1 ORDER BY 1;
SELECT bool_and(f1 = doc(id)) AS all_equal FROM cmdict;
SELECT bool_and(substr(f1, 10, 30) = substr(doc(id), 10, 30)) AS slices_ok
  FROM cmdict WHERE id > 200;
-- the dictionary pays off: same data, smaller than without it
SELECT avg(pg_column_size(f1)) FILTER (WHERE pg_column_compression(f1) = 'zstd_dict') <
       avg(pg_column_size(f1)) FILTER (WHERE pg_column_compression(f1) = 'zstd')
       AS dict_smaller FROM cmdict;

-- large values are compressed with the dictionary and stored out of line
INSERT INTO cmdict SELECT 1000 + g / 100, string_agg(doc(g), ',')
  FROM generate_series(1, 299) g GROUP BY g / 100;
SELECT pg_column_compression(f1), pg_column_toast_chunk_id(f1) IS NOT NULL AS external
  FROM cmdict WHERE id > 1000 LIMIT 1;
SELECT f1 = (SELECT string_agg(doc(g), ',') FROM generate_series(1, 99) g) AS whole_ok,
       substr(f1, 5000, 100) = substr((SELECT string_agg(doc(g), ',')
                                       FROM generate_series(1, 99) g), 5000, 100) AS slice_ok
  FROM cmdict WHERE id = 1000;

-- introspection: the dictionary of each value, in line or out of line, and
-- the values of each dictionary
SELECT pg_column_dictionary(f1) = (SELECT oid FROM pg_toast_dictionary
         WHERE tdrelid = 'cmdict'::regclass AND tdcurrent) AS current_dict,
       pg_column_toast_chunk_id(f1) IS NOT NULL AS external, count(*)
  FROM cmdict GROUP BY 1, 2 ORDER BY 1, 2;
SELECT pg_column_dictionary(42) AS not_varlena,
       pg_column_dictionary('short'::text) AS not_compressed,
       pg_column_dictionary(NULL::text) AS null_value;
SELECT attnum, attname, is_current, is_retired, nvalues,
       raw_bytes = (SELECT sum(octet_length(f1)) FROM cmdict
                    WHERE pg_column_dictionary(f1) IS NOT NULL) AS raw_ok,
       stored_bytes = (SELECT sum(pg_column_size(f1)) FROM cmdict
                       WHERE pg_column_dictionary(f1) IS NOT NULL) AS stored_ok
  FROM pg_toast_dictionary_usage('cmdict');
-- it needs SELECT on the table, and a table
SET ROLE regress_dict_user;
SELECT attname, nvalues FROM pg_toast_dictionary_usage('zstd_dict.cmdict');
RESET ROLE;
REVOKE SELECT ON cmdict FROM regress_dict_user;
SET ROLE regress_dict_user;
SELECT attname, nvalues FROM pg_toast_dictionary_usage('zstd_dict.cmdict');
RESET ROLE;
GRANT SELECT ON cmdict TO regress_dict_user;
-- nor counts of rows that row-level security hides, from either interface
ALTER TABLE cmdict ENABLE ROW LEVEL SECURITY;
CREATE POLICY cmdict_none ON cmdict FOR SELECT TO regress_dict_user USING (false);
SET ROLE regress_dict_user;
SELECT attname, nvalues FROM pg_toast_dictionary_usage('zstd_dict.cmdict');
SELECT count(*) FROM pg_toast_dictionaries WHERE tablename = 'cmdict';
RESET ROLE;
DROP POLICY cmdict_none ON cmdict;
ALTER TABLE cmdict DISABLE ROW LEVEL SECURITY;
CREATE VIEW cmview AS SELECT 'x'::text AS f1;
SELECT * FROM pg_toast_dictionary_usage('cmview');
DROP VIEW cmview;

----------------------------------------------------------------------
-- Containment: dictionary-compressed values do not leave their column
----------------------------------------------------------------------

-- copied into another table, even one whose column uses dictionaries too,
-- the values are no longer compressed with cmdict's dictionary
CREATE TABLE cmcopy2 (id int, f1 text COMPRESSION zstd_dict);
INSERT INTO cmcopy2 SELECT * FROM cmdict;
SELECT count(*) FILTER (WHERE pg_column_compression(f1) = 'zstd_dict') AS dict_values
  FROM cmcopy2;
-- another column of the same table does not own the dictionary either
ALTER TABLE cmdict ADD COLUMN f2 text COMPRESSION zstd_dict;
UPDATE cmdict SET f2 = f1 WHERE id <= 400;
SELECT count(*) FILTER (WHERE pg_column_compression(f2) = 'zstd_dict') AS dict_values
  FROM cmdict;
ALTER TABLE cmdict DROP COLUMN f2;

-- values nested in containers: rows, arrays, ranges of text are flattened
CREATE TYPE cmpair AS (a text, b text);
CREATE TABLE cmnest (p cmpair, arr text[], r textrange);
INSERT INTO cmnest SELECT ROW(f1, f1)::cmpair, ARRAY[f1, f1], textrange(f1, f1, '[]')
  FROM cmdict WHERE id BETWEEN 201 AND 210;
SELECT pg_column_compression((p).a) AS in_row, pg_column_compression(arr[1]) AS in_array,
       pg_column_compression(lower(r)) AS in_range
  FROM cmnest LIMIT 1;
SELECT bool_and(lower(r) = (p).a) AS range_ok FROM cmnest;

-- A table cannot get a new dictionary while a statement of the same session
-- is using it.  A rewrite in that position would otherwise retire the
-- previous dictionary with rows it had already copied still using it.
CREATE TABLE cmsub (id int, f1 text COMPRESSION zstd_dict);
INSERT INTO cmsub SELECT g, doc(g) FROM generate_series(1, 200) g;
SELECT pg_train_toast_dictionary('cmsub', 'f1', 4096) IS NOT NULL AS trained;
CREATE FUNCTION cmsub_retrain(int) RETURNS int LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_train_toast_dictionary('cmsub', 'f1', 4096);
  RETURN $1;
END $$;
ALTER TABLE cmsub ALTER COLUMN id TYPE bigint USING cmsub_retrain(id);
SELECT count(*) AS ndicts FROM pg_toast_dictionary WHERE tdrelid = 'cmsub'::regclass;
DROP TABLE cmsub;
DROP FUNCTION cmsub_retrain(int);

-- a domain check on a PL/pgSQL record field sees the value flattened too
CREATE TABLE cmsink (p cmpair);
CREATE FUNCTION cmcapture(v cmpair) RETURNS bool LANGUAGE sql AS
  $$ INSERT INTO cmsink VALUES (v) RETURNING true $$;
CREATE DOMAIN cmdom AS cmpair CHECK (cmcapture(VALUE));
DO $$
DECLARE v cmdom;
BEGIN
  v.a := (SELECT f1 FROM cmdict WHERE id = 300);
END $$;
SELECT count(*) FILTER (WHERE pg_column_compression((p).a) = 'zstd_dict') AS leaked
  FROM cmsink;

-- A holdable cursor and a procedure's variable outlive the transaction
-- that read their values, so they must not depend on the dictionary: here
-- it is deleted, by retraining and two rewrites, before they are read.
CREATE TABLE cmhold (id int, f1 text COMPRESSION zstd_dict);
INSERT INTO cmhold SELECT g, doc(g) FROM generate_series(1, 200) g;
SELECT pg_train_toast_dictionary('cmhold', 'f1', 4096) IS NOT NULL AS trained;
INSERT INTO cmhold VALUES (1001, doc(1001)), (1002, doc(1002));
BEGIN;
DECLARE c CURSOR WITH HOLD FOR SELECT f1 AS held FROM cmhold WHERE id = 1001;
COMMIT;
CREATE PROCEDURE cmproc() LANGUAGE plpgsql AS $$
DECLARE v text;
BEGIN
  SELECT f1 INTO v FROM cmhold WHERE id = 1002;
  COMMIT;
  PERFORM pg_train_toast_dictionary('cmhold', 'f1', 4096);
  COMMIT;
  REPACK cmhold;
  COMMIT;
  REPACK cmhold;
  COMMIT;
  RAISE NOTICE 'dictionaries %, variable ok %',
    (SELECT count(*) FROM pg_toast_dictionary WHERE tdrelid = 'cmhold'::regclass),
    v = doc(1002);
END $$;
CALL cmproc();
FETCH 1 FROM c \gset
SELECT :'held' = doc(1001) AS cursor_ok;
CLOSE c;
DROP PROCEDURE cmproc();
DROP TABLE cmhold;

----------------------------------------------------------------------
-- Commit before use: a dictionary compresses nothing until the
-- transaction that trained it has committed
----------------------------------------------------------------------

CREATE TABLE cmcbu (id int, f1 text COMPRESSION zstd_dict);
INSERT INTO cmcbu SELECT g, doc(g) FROM generate_series(1, 200) g;
BEGIN;
SELECT pg_train_toast_dictionary('cmcbu', 'f1', 4096) IS NOT NULL AS trained;
INSERT INTO cmcbu VALUES (1001, doc(1001));
SELECT pg_column_compression(f1) FROM cmcbu WHERE id = 1001;
COMMIT;
-- the next transaction of the same session uses it
INSERT INTO cmcbu VALUES (1002, doc(1002));
SELECT pg_column_compression(f1) FROM cmcbu WHERE id = 1002;

-- nor does a subtransaction, released or rolled back, make it usable
CREATE TABLE cmsp (id int, f1 text COMPRESSION zstd_dict);
INSERT INTO cmsp SELECT g, doc(g) FROM generate_series(1, 200) g;
BEGIN;
SAVEPOINT s1;
SELECT pg_train_toast_dictionary('cmsp', 'f1', 4096) IS NOT NULL AS trained;
INSERT INTO cmsp VALUES (1001, doc(1001));
SELECT pg_column_compression(f1) FROM cmsp WHERE id = 1001;
ROLLBACK TO s1;
SELECT count(*) AS ndicts FROM pg_toast_dictionary WHERE tdrelid = 'cmsp'::regclass;
SAVEPOINT s2;
SELECT pg_train_toast_dictionary('cmsp', 'f1', 4096) IS NOT NULL AS trained;
RELEASE s2;
INSERT INTO cmsp VALUES (1002, doc(1002));
SELECT pg_column_compression(f1) FROM cmsp WHERE id = 1002;
COMMIT;
INSERT INTO cmsp VALUES (1003, doc(1003));
SELECT pg_column_compression(f1) FROM cmsp WHERE id = 1003;
DROP TABLE cmsp;

----------------------------------------------------------------------
-- A rewrite retires dictionaries; a later transaction deletes them
----------------------------------------------------------------------

-- Values held in a function's record across a rewrite of their table in the
-- same transaction still read back: the rewrite retires their dictionary
-- rather than deleting it, also when it runs twice.  cmcbu has values of its
-- first dictionary; a second one, committed, makes the first non-current.
SELECT pg_train_toast_dictionary('cmcbu', 'f1', 4096) IS NOT NULL AS trained;
UPDATE cmcbu SET f1 = f1 || '' WHERE id = 8;
CREATE FUNCTION cmrecfn(how text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE
  rec record;
  row cmcbu;
  res text;
BEGIN
  SELECT * INTO rec FROM cmcbu WHERE id = 1002;
  SELECT * INTO row FROM cmcbu WHERE id = 8;
  res := format('%s %s', pg_column_compression(rec.f1),
                pg_column_compression(row.f1));
  IF how = 'drop' THEN
    DROP TABLE cmcbu;
  ELSE
    REPACK cmcbu;
    res := res || format(' %s', rec.f1 = doc(1002) AND row.f1 = doc(8));
    REPACK cmcbu;
  END IF;
  RETURN res || format(' %s', rec.f1 = doc(1002) AND row.f1 = doc(8));
EXCEPTION WHEN undefined_object THEN
  RETURN res || ' ' || regexp_replace(SQLERRM, '[0-9]+', 'N');
END $$;
SELECT cmrecfn('rewrite') AS rec_after_rewrite;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdcurrent) AS ncurrent,
       count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmcbu'::regclass;
SELECT pg_column_compression(f1), count(*) FROM cmcbu GROUP BY 1 ORDER BY 1;
-- the retired dictionary has no values left
SELECT attname, is_current, is_retired, nvalues
  FROM pg_toast_dictionary_usage('cmcbu')
  ORDER BY is_retired;
-- the next rewrite, in a later transaction, deletes the retired dictionary
VACUUM FULL cmcbu;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdcurrent) AS ncurrent,
       count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmcbu'::regclass;
SELECT bool_and(f1 = doc(id)) AS all_equal FROM cmcbu;
-- A table dropped in the transaction that holds its values takes their
-- dictionaries with it, and reading such a value then fails, as reading a
-- TOAST pointer of the dropped table would.
SELECT cmrecfn('drop') AS rec_after_drop;
DROP FUNCTION cmrecfn(text);
DROP TABLE cmcbu;


----------------------------------------------------------------------
-- Retirement
----------------------------------------------------------------------

-- retraining makes a new current dictionary; the old one stays readable
SELECT pg_train_toast_dictionary('cmdict', 'f1', 4096) IS NOT NULL AS trained;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdcurrent) AS ncurrent,
       count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmdict'::regclass;
SELECT bool_and(f1 = doc(id)) AS all_equal FROM cmdict WHERE id <= 400;

-- an update of another column leaves the value alone, with its old
-- dictionary; an update of the column compresses with the current one
UPDATE cmdict SET id = id WHERE id = 250;
UPDATE cmdict SET f1 = f1 || '' WHERE id = 251;
SELECT id, pg_column_dictionary(f1) = (SELECT oid FROM pg_toast_dictionary
         WHERE tdrelid = 'cmdict'::regclass AND tdcurrent) AS current_dict
  FROM cmdict WHERE id IN (250, 251) ORDER BY id;

-- a rewrite recompresses with the current dictionary and retires the rest;
-- each rewrite also deletes what an earlier transaction retired
VACUUM FULL cmdict;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdcurrent) AS ncurrent,
       count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmdict'::regclass;
SELECT bool_and(f1 = doc(id)) AS all_equal FROM cmdict WHERE id <= 400;
SELECT pg_column_compression(f1), count(*) FROM cmdict WHERE id <= 400 GROUP BY 1 ORDER BY 1;

-- the same for a rewriting ALTER TABLE
SELECT pg_train_toast_dictionary('cmdict', 'f1', 4096) IS NOT NULL AS trained;
ALTER TABLE cmdict ALTER COLUMN id TYPE bigint;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmdict'::regclass;
SELECT bool_and(f1 = doc(id::int)) AS all_equal FROM cmdict WHERE id <= 400;

-- switching the column away from zstd_dict: existing values stay readable
-- until the next rewrite, which recompresses them and retires the
-- dictionary
ALTER TABLE cmdict ALTER COLUMN f1 SET COMPRESSION pglz;
SELECT bool_and(f1 = doc(id::int)) AS all_equal FROM cmdict WHERE id <= 400;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmdict'::regclass;
VACUUM FULL cmdict;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmdict'::regclass;
SELECT pg_column_compression(f1), count(*) FROM cmdict WHERE id <= 400 GROUP BY 1 ORDER BY 1;
SELECT bool_and(f1 = doc(id::int)) AS all_equal FROM cmdict WHERE id <= 400;
ALTER TABLE cmdict ALTER COLUMN f1 SET COMPRESSION zstd_dict;
SELECT pg_train_toast_dictionary('cmdict', 'f1', 4096) IS NOT NULL AS trained;

-- the same for a storage mode without compression, which also refuses to
-- train
UPDATE cmdict SET f1 = f1 || '' WHERE id <= 400;
ALTER TABLE cmdict ALTER COLUMN f1 SET STORAGE EXTERNAL;
SELECT pg_train_toast_dictionary('cmdict', 'f1', 4096);
VACUUM FULL cmdict;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmdict'::regclass;
SELECT bool_and(f1 = doc(id::int)) AS all_equal FROM cmdict WHERE id <= 400;
ALTER TABLE cmdict ALTER COLUMN f1 SET STORAGE EXTENDED;
SELECT pg_train_toast_dictionary('cmdict', 'f1', 4096) IS NOT NULL AS trained;

----------------------------------------------------------------------
-- Cleanup with the owning objects
----------------------------------------------------------------------

ALTER TABLE cmdict ADD COLUMN f3 text COMPRESSION zstd_dict;
UPDATE cmdict SET f3 = f1 WHERE id <= 400;
SELECT pg_train_toast_dictionary('cmdict', 'f3', 4096) IS NOT NULL AS trained;
SELECT tdattnum > 2 AS f3_dict, count(*) FROM pg_toast_dictionary
  WHERE tdrelid = 'cmdict'::regclass GROUP BY 1 ORDER BY 1;
-- DROP COLUMN leaves the values on disk until a rewrite, and whole-row
-- references and REPLICA IDENTITY FULL still read them, so the dictionary
-- stays until then
ALTER TABLE cmdict DROP COLUMN f3;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmdict'::regclass;
SELECT count(*) AS wholerow FROM (SELECT t FROM cmdict t) s;
VACUUM FULL cmdict;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmdict'::regclass;

-- two trainings in one command: only the last one stays current
SELECT count(*) FROM (SELECT pg_train_toast_dictionary('cmdict', 'f1', 4096)
  FROM generate_series(1, 2)) s;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdcurrent) AS ncurrent,
       count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmdict'::regclass;

-- TRUNCATE retires old dictionaries too, whether it gives the table new
-- storage or, for a table created in the same transaction, empties it in
-- place
CREATE TABLE cmtrunc (id int, f1 text COMPRESSION zstd_dict);
INSERT INTO cmtrunc SELECT g, doc(g) FROM generate_series(1, 200) g;
SELECT pg_train_toast_dictionary('cmtrunc', 'f1', 4096) IS NOT NULL AS trained;
SELECT pg_train_toast_dictionary('cmtrunc', 'f1', 4096) IS NOT NULL AS trained;
TRUNCATE cmtrunc;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdcurrent) AS ncurrent,
       count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmtrunc'::regclass;
DROP TABLE cmtrunc;
BEGIN;
CREATE TABLE cmtrunc (id int, f1 text COMPRESSION zstd_dict);
INSERT INTO cmtrunc SELECT g, doc(g) FROM generate_series(1, 200) g;
SELECT pg_train_toast_dictionary('cmtrunc', 'f1', 4096) IS NOT NULL AS trained;
SELECT pg_train_toast_dictionary('cmtrunc', 'f1', 4096) IS NOT NULL AS trained;
TRUNCATE cmtrunc;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdcurrent) AS ncurrent,
       count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmtrunc'::regclass;
COMMIT;
DROP TABLE cmtrunc;

-- but emptying an ON COMMIT DELETE ROWS table at commit does not
CREATE TEMP TABLE cmtrunc (id int, f1 text COMPRESSION zstd_dict)
  ON COMMIT DELETE ROWS;
BEGIN;
INSERT INTO cmtrunc SELECT g, doc(g) FROM generate_series(1, 200) g;
SELECT pg_train_toast_dictionary('cmtrunc', 'f1', 4096) IS NOT NULL AS trained;
SELECT pg_train_toast_dictionary('cmtrunc', 'f1', 4096) IS NOT NULL AS trained;
COMMIT;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdcurrent) AS ncurrent,
       count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = 'cmtrunc'::regclass;
DROP TABLE cmtrunc;

-- the copies made above survive their source being dropped
SELECT 'cmdict'::regclass::oid AS cmdict_oid \gset
DROP TABLE cmdict;
SELECT count(*) AS ndicts, count(*) FILTER (WHERE tdretired) AS nretired
  FROM pg_toast_dictionary WHERE tdrelid = :cmdict_oid;
SELECT bool_and(f1 = doc(id)) AS copies_ok FROM cmcopy2 WHERE id <= 400;
SELECT bool_and((p).a = arr[1]) AS nested_ok FROM cmnest;

-- the function pg_upgrade restores dictionaries with is for it alone
SELECT binary_upgrade_add_toast_dictionary('cmcopy2', 2::int2, 9999::oid, true, false, '\x00');

-- Leave a table with a current, a non-current, and a retired dictionary
-- behind, so that the pg_upgrade test carries dictionaries over.
CREATE TABLE public.zstd_dict_upgrade (id int, f1 text COMPRESSION zstd_dict);
INSERT INTO public.zstd_dict_upgrade SELECT g, doc(g) FROM generate_series(1, 100) g;
SELECT pg_train_toast_dictionary('public.zstd_dict_upgrade', 'f1', 4096)
  IS NOT NULL AS trained;
INSERT INTO public.zstd_dict_upgrade SELECT g, doc(g) FROM generate_series(101, 150) g;
SELECT pg_train_toast_dictionary('public.zstd_dict_upgrade', 'f1', 4096)
  IS NOT NULL AS trained;
VACUUM FULL public.zstd_dict_upgrade;
INSERT INTO public.zstd_dict_upgrade SELECT g, doc(g) FROM generate_series(151, 200) g;
SELECT pg_train_toast_dictionary('public.zstd_dict_upgrade', 'f1', 4096)
  IS NOT NULL AS trained;
INSERT INTO public.zstd_dict_upgrade SELECT g, repeat(doc(g), 3)
  FROM generate_series(201, 210) g;
SELECT pg_column_compression(f1), count(*) FROM public.zstd_dict_upgrade
  GROUP BY 1 ORDER BY 1;
SELECT tdcurrent, tdretired, count(*) FROM pg_toast_dictionary
  WHERE tdrelid = 'public.zstd_dict_upgrade'::regclass GROUP BY 1, 2 ORDER BY 1, 2;

\set HIDE_TOAST_COMPRESSION true
RESET search_path;
DROP SCHEMA zstd_dict CASCADE;
DROP ROLE regress_dict_user;

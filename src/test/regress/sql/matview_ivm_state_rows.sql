-- Public composites must contain NULLs, not private aggregate payloads.
\getenv libdir PG_LIBDIR
\getenv dlsuffix PG_DLSUFFIX
\set regresslib :libdir '/regress' :dlsuffix
CREATE FUNCTION ivm_public_row(record) RETURNS boolean
  AS :'regresslib', 'regress_check_public_row'
  LANGUAGE C IMMUTABLE STRICT;
CREATE TABLE ivm_rows_base(k int, v int);
INSERT INTO ivm_rows_base VALUES (1, 10), (1, 20), (2, NULL);
CREATE MATERIALIZED VIEW ivm_rows WITH (incremental_view_maintenance) AS
  SELECT k, count(v) AS n, sum(v) AS s FROM ivm_rows_base GROUP BY k;
SELECT count(*) > 0 AS has_private_state FROM pg_attribute
  WHERE attrelid = 'ivm_rows'::regclass AND attisinternal AND NOT attisdropped;
SELECT * FROM ivm_rows ORDER BY k;
SELECT ivm_public_row(r), r::text, row_to_json(r), to_jsonb(r)
  FROM ivm_rows r ORDER BY k;
SELECT * FROM ivm_rows AS r(a, b, c) ORDER BY a;
SELECT * FROM ivm_rows AS r(a, b, c, private);
DO $$
DECLARE col name;
BEGIN
  SELECT attname INTO STRICT col FROM pg_attribute
    WHERE attrelid = 'ivm_rows'::regclass AND attisinternal ORDER BY attnum LIMIT 1;
  BEGIN
    EXECUTE format('SELECT %I FROM ivm_rows', col);
    RAISE EXCEPTION 'internal column was visible';
  EXCEPTION WHEN undefined_column THEN
    NULL;
  END;
END $$;
SELECT format('COPY ivm_rows (%I) TO STDOUT', attname) FROM pg_attribute
  WHERE attrelid = 'ivm_rows'::regclass AND attisinternal ORDER BY attnum LIMIT 1 \gexec
SELECT format('ALTER MATERIALIZED VIEW ivm_rows RENAME COLUMN %I TO stolen_state', attname)
  FROM pg_attribute WHERE attrelid = 'ivm_rows'::regclass AND attisinternal
  ORDER BY attnum LIMIT 1 \gexec
SELECT format('ALTER MATERIALIZED VIEW ivm_rows ALTER COLUMN %I SET STATISTICS 10', attname)
  FROM pg_attribute WHERE attrelid = 'ivm_rows'::regclass AND attisinternal
  ORDER BY attnum LIMIT 1 \gexec
SELECT format('ALTER MATERIALIZED VIEW ivm_rows ALTER COLUMN %I SET STORAGE PLAIN', attname)
  FROM pg_attribute WHERE attrelid = 'ivm_rows'::regclass AND attisinternal
  ORDER BY attnum LIMIT 1 \gexec
SELECT format('ALTER MATERIALIZED VIEW ivm_rows DROP COLUMN %I', attname)
  FROM pg_attribute WHERE attrelid = 'ivm_rows'::regclass AND attisinternal
  ORDER BY attnum LIMIT 1 \gexec
SELECT format('CREATE INDEX ivm_hidden_idx ON ivm_rows (%I)', attname)
  FROM pg_attribute WHERE attrelid = 'ivm_rows'::regclass AND attisinternal
  ORDER BY attnum LIMIT 1 \gexec
SELECT format('CREATE INDEX ivm_hidden_inc ON ivm_rows (k) INCLUDE (%I)', attname)
  FROM pg_attribute WHERE attrelid = 'ivm_rows'::regclass AND attisinternal
  ORDER BY attnum LIMIT 1 \gexec
SELECT format('CREATE STATISTICS ivm_hidden_stats ON k, %I FROM ivm_rows', attname)
  FROM pg_attribute WHERE attrelid = 'ivm_rows'::regclass AND attisinternal
  ORDER BY attnum LIMIT 1 \gexec
SELECT format('COMMENT ON COLUMN ivm_rows.%I IS %L', attname, 'private')
  FROM pg_attribute WHERE attrelid = 'ivm_rows'::regclass AND attisinternal
  ORDER BY attnum LIMIT 1 \gexec
SELECT format('GRANT SELECT (%I) ON ivm_rows TO PUBLIC', attname)
  FROM pg_attribute WHERE attrelid = 'ivm_rows'::regclass AND attisinternal
  ORDER BY attnum LIMIT 1 \gexec
CREATE FUNCTION ivm_rows_scalar() RETURNS ivm_rows LANGUAGE sql STABLE
  AS $$ SELECT r FROM ivm_rows r WHERE k = 1 $$;
CREATE FUNCTION ivm_rows_set() RETURNS SETOF ivm_rows LANGUAGE sql STABLE
  AS $$ SELECT r FROM ivm_rows r ORDER BY k $$;
SELECT ivm_public_row(ivm_rows_scalar());
SELECT ivm_public_row(r) FROM ivm_rows_set() r;
CREATE FUNCTION ivm_rows_plpgsql() RETURNS SETOF boolean LANGUAGE plpgsql AS $$
DECLARE r ivm_rows; q record;
BEGIN
  SELECT * INTO r FROM ivm_rows WHERE k = 1;
  RETURN NEXT ivm_public_row(r);
  r.n := 7;
  RETURN NEXT ivm_public_row(r);
  FOR q IN SELECT * FROM ivm_rows ORDER BY k LOOP
    RETURN NEXT ivm_public_row(q);
    q.n := 9;
    RETURN NEXT ivm_public_row(q);
  END LOOP;
END $$;
SELECT * FROM ivm_rows_plpgsql();
CREATE TABLE ivm_rows_saved(r ivm_rows, a ivm_rows[]);
INSERT INTO ivm_rows_saved SELECT r, ARRAY[r] FROM ivm_rows r
  RETURNING ivm_public_row(r);
SELECT format('UPDATE ivm_rows_saved SET r.%I = NULL', attname) FROM pg_attribute
  WHERE attrelid = 'ivm_rows'::regclass AND attisinternal ORDER BY attnum LIMIT 1 \gexec
SELECT format('CREATE FUNCTION ivm_private_type(ivm_rows.%I%%TYPE) RETURNS int LANGUAGE sql AS %L',
              attname, 'SELECT 1') FROM pg_attribute
  WHERE attrelid = 'ivm_rows'::regclass AND attisinternal ORDER BY attnum LIMIT 1 \gexec
SELECT ivm_public_row(r), ivm_public_row(a[1]) FROM ivm_rows_saved;
\getenv abs_builddir PG_ABS_BUILDDIR
\set binary_rows :abs_builddir '/results/ivm_rows.bin'
COPY ivm_rows_saved TO :'binary_rows' WITH (FORMAT binary);
TRUNCATE ivm_rows_saved;
COPY ivm_rows_saved FROM :'binary_rows' WITH (FORMAT binary);
SELECT ivm_public_row(r), ivm_public_row(a[1]) FROM ivm_rows_saved;

SELECT r = r::text::ivm_rows AS text_roundtrip,
       record_send(r) = record_send(r::text::ivm_rows) AS binary_equal,
       r IS NULL AS row_null, r IS NOT NULL AS row_not_null
  FROM ivm_rows r ORDER BY k;
SELECT count(DISTINCT r) FROM ivm_rows r;
COPY ivm_rows TO STDOUT WITH (FORMAT json);
CREATE TABLE ivm_rows_like (LIKE ivm_rows);
SELECT attname FROM pg_attribute
  WHERE attrelid = 'ivm_rows_like'::regclass AND attnum > 0 ORDER BY attnum;
CREATE INDEX ivm_rows_expr_idx ON ivm_rows ((n + 1));
CREATE TABLE ivm_rows_like_all (LIKE ivm_rows INCLUDING ALL);
INSERT INTO ivm_rows_like_all SELECT * FROM ivm_rows;
SELECT * FROM ivm_rows_like_all ORDER BY k;
DROP TABLE ivm_rows_like_all;
CREATE INDEX ivm_rows_public_idx ON ivm_rows ((ivm_public_row(ivm_rows)));
INSERT INTO ivm_rows_base VALUES (1, 30);
SELECT ivm_public_row(r), k, n, s FROM ivm_rows r ORDER BY k;
DROP TABLE ivm_rows_like, ivm_rows_saved;
DROP FUNCTION ivm_rows_scalar(), ivm_rows_set(), ivm_rows_plpgsql();
DROP MATERIALIZED VIEW ivm_rows;
DROP TABLE ivm_rows_base;
DROP FUNCTION ivm_public_row(record);

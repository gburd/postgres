-- Decoding of values compressed with a TOAST compression dictionary.  A
-- change is decoded with the catalogs as they were when it was made, so
-- its values can still be read after their dictionary has been deleted.

SELECT NOT(enumvals @> '{zstd}') AS skip_test FROM pg_settings WHERE
  name = 'default_toast_compression' \gset
\if :skip_test
   \echo '*** skipping decoding of TOAST dictionary values (zstd not supported) ***'
   \quit
\endif

-- predictability
SET synchronous_commit = on;

CREATE TABLE dict_decode (id int PRIMARY KEY, k int, doc text COMPRESSION zstd_dict);
ALTER TABLE dict_decode REPLICA IDENTITY FULL;
INSERT INTO dict_decode
  SELECT g, 0, repeat('lorem ipsum dolor sit amet ', 80) || g
  FROM generate_series(1, 200) g;
SELECT pg_train_toast_dictionary('dict_decode', 'doc', 4096) IS NOT NULL AS trained;

SELECT 'init' FROM pg_create_logical_replication_slot('regression_slot', 'test_decoding');

-- one value that stays in line, and one that is stored out of line
INSERT INTO dict_decode VALUES (1001, 0, repeat('lorem ipsum dolor sit amet ', 80) || 1001);
INSERT INTO dict_decode
  SELECT 1002, 0,
         string_agg(encode(sha256(g::text::bytea), 'hex'), '' ORDER BY g)
  FROM generate_series(1, 1000) g;
SELECT id, pg_column_compression(doc), pg_column_toast_chunk_id(doc) IS NULL AS in_line
  FROM dict_decode WHERE id > 1000 ORDER BY id;
UPDATE dict_decode SET k = 1 WHERE id > 1000;
DELETE FROM dict_decode WHERE id > 1000;

-- delete the dictionary: train another, and rewrite the table twice
SELECT oid AS old_dict FROM pg_toast_dictionary
  WHERE tdrelid = 'dict_decode'::regclass \gset
SELECT pg_train_toast_dictionary('dict_decode', 'doc', 4096) IS NOT NULL AS trained;
VACUUM FULL dict_decode;
VACUUM FULL dict_decode;
SELECT count(*) AS old_dict_left FROM pg_toast_dictionary WHERE oid = :old_dict;

-- a transaction that deletes a row and then drops the table, which deletes
-- the table's dictionaries at once
INSERT INTO dict_decode VALUES (1003, 0, repeat('lorem ipsum dolor sit amet ', 80) || 1003);
SELECT pg_column_dictionary(doc) IS NOT NULL AS has_dict FROM dict_decode WHERE id = 1003;
BEGIN;
DELETE FROM dict_decode WHERE id = 1003;
DROP TABLE dict_decode;
COMMIT;

-- the slot keeps the deleted catalog rows from being removed
VACUUM pg_toast_dictionary;

SELECT regexp_replace(regexp_replace(data,
         '(lorem ipsum dolor sit amet ){80}', '<lorem x 80> ', 'g'),
         '([0-9a-f]{64})+', '<sha256s>', 'g') AS data
  FROM pg_logical_slot_get_changes('regression_slot', NULL, NULL, 'include-xids', '0', 'skip-empty-xacts', '1');

SELECT pg_drop_replication_slot('regression_slot');

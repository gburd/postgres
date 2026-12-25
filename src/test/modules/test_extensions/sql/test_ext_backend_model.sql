CREATE FUNCTION test_ext_backend_model_get()
RETURNS text
AS 'test_ext_backend_model', 'test_ext_backend_model_get'
LANGUAGE C;

CREATE FUNCTION test_ext_backend_model_set(text)
RETURNS text
AS 'test_ext_backend_model', 'test_ext_backend_model_set'
LANGUAGE C STRICT;

CREATE FUNCTION test_ext_backend_model_expect_load_error(text, text)
RETURNS text
AS 'test_ext_backend_model', 'test_ext_backend_model_expect_load_error'
LANGUAGE C STRICT;

CREATE FUNCTION test_ext_backend_model_expect_lookup_error(text, text, text, text)
RETURNS text
AS 'test_ext_backend_model', 'test_ext_backend_model_expect_lookup_error'
LANGUAGE C STRICT;

CREATE FUNCTION test_ext_backend_model_expect_set_error(text, text)
RETURNS text
AS 'test_ext_backend_model', 'test_ext_backend_model_expect_set_error'
LANGUAGE C STRICT;

-- The starting model follows multithreaded.
SELECT test_ext_backend_model_get() =
  CASE WHEN current_setting('multithreaded')::bool THEN 'thread-safe' ELSE 'process' END
  AS model_follows_multithreaded;
SELECT test_ext_backend_model_expect_load_error('test_ext_bad_backend_model',
											   'invalid backend model');
SELECT test_ext_backend_model_expect_load_error('test_ext_short_magic',
											   'magic block mismatch');
SELECT test_ext_backend_model_set('thread-safe');
LOAD 'test_ext_threaded';
LOAD 'test_ext_backend_model';
SELECT test_ext_backend_model_expect_load_error('test_ext',
											   'not supported in the threaded backend runtime');
SELECT test_ext_backend_model_expect_load_error('test_ext_bad_backend_model',
											   'invalid backend model');
SELECT test_ext_backend_model_expect_load_error('test_ext_short_magic',
											   'magic block mismatch');
LOAD 'plpgsql';

SELECT test_ext_backend_model_set('process');
LOAD 'test_ext';
LOAD 'test_ext_threaded';
LOAD 'plpgsql';
SELECT test_ext_backend_model_expect_lookup_error('test_ext', 'test_ext',
												 'thread-safe',
												 'not supported in the threaded backend runtime');
SELECT test_ext_backend_model_get();
SELECT test_ext_backend_model_expect_set_error('thread-safe',
											  'not supported in the threaded backend runtime');
SELECT test_ext_backend_model_get();

SELECT test_ext_backend_model_set('not-a-model');

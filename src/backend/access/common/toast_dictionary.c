/*-------------------------------------------------------------------------
 *
 * toast_dictionary.c
 *	  Compression dictionaries for TOAST.
 *
 * A column with compression method zstd_dict or lz4_dict compresses its
 * values with a dictionary, once pg_train_toast_dictionary() or ANALYZE has
 * trained one from the column's own data and stored it in pg_dictionary.  A
 * value so compressed can be decompressed only while its dictionary exists.
 * These rules make every dictionary outlive the stored values compressed with
 * it (for a value that is only held in memory, see dict_fetch()):
 *
 * - A dictionary belongs to one column, and a value compressed with it is
 *   stored only in that column.  Anywhere else the value is decompressed
 *   first; see VARATT_HAS_EXTERNAL_REFS() and toast_dictionary_can_keep().
 *
 * - A column has at most one current dictionary, with which its new values
 *   are compressed, but not before the transaction that created the
 *   dictionary has committed; see dict_is_usable().
 *
 * - A dictionary stays while stored values may use it.  A rewrite of the
 *   table, or TRUNCATE, leaves no value compressed with any dictionary but
 *   the current one of the value's column, and marks the rest retired.  The
 *   next rewrite or TRUNCATE, in a later transaction, deletes the retired
 *   ones; see toast_dictionary_prune().  Dropping the table deletes all of
 *   its dictionaries immediately.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *	  src/backend/access/common/toast_dictionary.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#ifdef USE_ZSTD
#include <zstd.h>
#include <zdict.h>
#endif
#ifdef USE_LZ4
#include <lz4.h>
#endif

#include "access/detoast.h"
#include "access/genam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/toast_compression.h"
#include "access/toast_dictionary.h"
#include "access/xact.h"
#include "catalog/catalog.h"
#include "catalog/indexing.h"
#include "catalog/objectaddress.h"
#include "catalog/pg_class.h"
#include "catalog/pg_database.h"
#include "catalog/pg_dictionary.h"
#include "catalog/pg_type.h"
#include "commands/vacuum.h"
#include "common/pg_prng.h"
#include "executor/tuptable.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/bitmapset.h"
#include "nodes/value.h"
#include "pgstat.h"
#include "port/pg_crc32c.h"
#include "storage/lmgr.h"
#include "utils/acl.h"
#include "utils/attoptcache.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/resowner.h"
#include "utils/rls.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/tuplestore.h"

/* Limits on the dictionary size given to pg_train_toast_dictionary() */
#define DICT_MIN_SIZE		256
#define DICT_MAX_SIZE		(1024 * 1024)

/* Limits on the training samples taken from a column */
#define DICT_MAX_SAMPLES	10000
#define DICT_SAMPLE_LIMIT	(128 * 1024)	/* limit on bytes from one value */
#define DICT_MIN_SAMPLE		8	/* bytes in the shortest sample taken */

/* zstd recommends samples totalling about 100 times the dictionary size */
#define DICT_SAMPLE_FACTOR	100

/* Retraining by ANALYZE; see toast_dictionary_evolve() */
#define DICT_EVOLVE_SIZE		(64 * 1024) /* largest dictionary to train */
#define DICT_EVOLVE_HOLDOUT		5	/* test on one value in this many */
#define DICT_EVOLVE_MIN_VALUES	2000	/* see dict_try_candidate() */
#define DICT_EVOLVE_MIN_GAIN	0.05	/* gain that a new dictionary needs */
#define DICT_EVOLVE_MAX_DICTS	8	/* per column, not counting retired */

/* lz4 matches reach back at most 64kB, so it uses only a dictionary's end */
#define LZ4_DICT_WINDOW		(64 * 1024)

/* What pg_toast_dictionary_usage() reports about one dictionary */
typedef struct DictUsage
{
	Oid			dictid;
	AttrNumber	attnum;
	bool		current;
	bool		retired;
	int64		nvalues;
	int64		raw_bytes;
	int64		stored_bytes;
} DictUsage;

#if defined(USE_ZSTD) || defined(USE_LZ4)
/*
 * Each backend caches, for the dictionaries it used most recently, what it
 * builds from a dictionary in order to compress and decompress with it,
 * since building that costs far more than compressing a small value.  There
 * are a few entries so that alternating between dictionaries stays cheap:
 * two dictionary columns in one row, or the old and the new dictionary of a
 * column that was retrained without a rewrite.
 *
 * Note that this bounds only what is built.  The dictionaries themselves are
 * read through the syscache, which keeps each one that the backend has used.
 */
#define DICT_CACHE_SIZE 4

typedef struct DictCacheEntry
{
	Oid			dictid;			/* InvalidOid if the entry is unused */
	uint32		hashvalue;		/* syscache hash value of dictid */
	uint64		lastused;		/* value of dict_cache_clock at last use */
#ifdef USE_ZSTD
	ZSTD_CDict *cdict;			/* NULL until needed */
	ZSTD_DDict *ddict;			/* NULL until needed */
#endif
#ifdef USE_LZ4
	char	   *lz4dict;		/* the part lz4 uses, or NULL until needed */
	int			lz4dictlen;		/* its length */
	pg_crc32c	lz4crc;			/* CRC of the whole dictionary */
	LZ4_stream_t *lz4stream;	/* lz4dict loaded for compression, or NULL */
#endif
} DictCacheEntry;

static DictCacheEntry dict_cache[DICT_CACHE_SIZE];
static uint64 dict_cache_clock = 0;
static bool dict_cache_callback_registered = false;
#endif							/* USE_ZSTD || USE_LZ4 */

#ifdef USE_ZSTD
/*
 * zstd contexts for compressing and decompressing with a dictionary, created
 * when first needed and kept for the life of the backend, as
 * toast_compression.c keeps its own.
 */
static ZSTD_CCtx *dict_cctx = NULL;
static ZSTD_DCtx *dict_dctx = NULL;
#endif

#ifdef USE_LZ4
/*
 * The lz4 stream that compresses each value, also kept for the life of the
 * backend; see lz4_dict_prepare_stream().
 */
static LZ4_stream_t *dict_lz4stream = NULL;
#endif


/*
 * Return the OID of the relation that owns the dictionaries of rel's columns.
 */
static Oid
dict_owner_relid(Relation rel)
{
	/* The transient heap of a rewrite uses the dictionaries of its table. */
	if (OidIsValid(rel->rd_rel->relrewrite))
		return rel->rd_rel->relrewrite;
	return RelationGetRelid(rel);
}

/* Does this attcompression value name a method that uses a dictionary? */
static inline bool
dict_method_uses_dict(char cmethod)
{
	return (cmethod == TOAST_ZSTD_DICT_COMPRESSION ||
			cmethod == TOAST_LZ4_DICT_COMPRESSION);
}

/* Is this column set up to compress its values with a dictionary? */
static inline bool
dict_attr_uses_dict(Form_pg_attribute att)
{
	/*
	 * A dropped column stores no new values, and the storage modes other than
	 * EXTENDED and MAIN never compress, whatever the method.
	 */
	return (!att->attisdropped &&
			dict_method_uses_dict(att->attcompression) &&
			(att->attstorage == TYPSTORAGE_EXTENDED ||
			 att->attstorage == TYPSTORAGE_MAIN));
}

/* Like dict_attr_uses_dict(), for column attnum of relation relid. */
static bool
dict_attnum_uses_dict(Oid relid, AttrNumber attnum)
{
	HeapTuple	tp;
	bool		result;

	tp = SearchSysCache2(ATTNUM, ObjectIdGetDatum(relid),
						 Int16GetDatum(attnum));
	if (!HeapTupleIsValid(tp))
		return false;
	result = dict_attr_uses_dict((Form_pg_attribute) GETSTRUCT(tp));
	ReleaseSysCache(tp);
	return result;
}

/*
 * Begin a scan of pg_dictionary, opened as drel, for the dictionaries
 * of column attnum of relid, or of all columns of relid if attnum is 0.
 */
static SysScanDesc
dict_beginscan(Relation drel, Oid relid, AttrNumber attnum)
{
	ScanKeyData key[2];

	ScanKeyInit(&key[0], Anum_pg_dictionary_tdrelid,
				BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(relid));
	ScanKeyInit(&key[1], Anum_pg_dictionary_tdattnum,
				BTEqualStrategyNumber, F_INT2EQ, Int16GetDatum(attnum));
	return systable_beginscan(drel, DictionaryRelidAttnumIndexId, true,
							  NULL, attnum != 0 ? 2 : 1, key);
}

/*
 * May new values be compressed with the dictionary in tup, a
 * pg_dictionary row?
 */
static bool
dict_is_usable(HeapTuple tup)
{
	Form_pg_dictionary d = (Form_pg_dictionary) GETSTRUCT(tup);

	Assert(!(d->tdcurrent && d->tdretired));

	if (!d->tdcurrent)
		return false;

	/*
	 * Not if our own transaction created it.  If a subtransaction created it
	 * and then rolled back, the dictionary would be gone, while a value
	 * compressed with it could remain in a PL/pgSQL variable.  One created at
	 * top level has no such problem, but is treated the same, so that no
	 * dictionary is used before the transaction that created it commits.  (A
	 * row with tdcurrent set is never an updated version, so its xmin is the
	 * transaction that created the dictionary.)
	 */
	return !TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tup->t_data));
}

/*
 * Return the OID of the dictionary with which new values of column attnum of
 * rel are compressed, or InvalidOid if there is none: the column has no
 * current dictionary, or may not use it yet (see dict_is_usable()), or no
 * longer compresses with a dictionary.  rel is NULL if the value is not
 * being stored into a table (an index tuple's value, for instance); the
 * result is then InvalidOid.
 */
Oid
toast_dictionary_current(Relation rel, AttrNumber attnum)
{
	int			natts;
	Relation	drel;
	SysScanDesc scan;
	HeapTuple	tup;
	Oid			result = InvalidOid;
	MemoryContext oldcxt;

	if (rel == NULL)
		return InvalidOid;
	natts = RelationGetNumberOfAttributes(rel);
	Assert(attnum >= 1 && attnum <= natts);

	/*
	 * A column that no longer compresses with a dictionary can still have a
	 * current one, until toast_dictionary_prune() retires it.  Don't report
	 * it, so that toast_dictionary_can_keep() keeps no value that uses it.
	 */
	if (!dict_attr_uses_dict(TupleDescAttr(RelationGetDescr(rel), attnum - 1)))
		return InvalidOid;

	/*
	 * This can run for every value stored into the column, so the answer is
	 * cached in the relcache entry.  Only dict_install() gives a column a
	 * current dictionary, and it invalidates the entry.  The dictionary
	 * becomes usable when the transaction that created it commits, and the
	 * commit sends that invalidation to every backend, the one that created
	 * the dictionary included.
	 */
	if (rel->rd_toastdictoids != NULL &&
		bms_is_member(attnum, rel->rd_toastdictvalid))
		return rel->rd_toastdictoids[attnum - 1];

	/* Find the column's current dictionary; it has at most one. */
	drel = table_open(DictionaryRelationId, AccessShareLock);
	scan = dict_beginscan(drel, dict_owner_relid(rel), attnum);
	while (HeapTupleIsValid(tup = systable_getnext(scan)))
	{
		Form_pg_dictionary d = (Form_pg_dictionary) GETSTRUCT(tup);

		if (!d->tdcurrent)
			continue;
		if (dict_is_usable(tup))
			result = d->oid;
		break;
	}
	systable_endscan(scan);
	table_close(drel, AccessShareLock);

	/* Cache the answer, including the answer that there is no dictionary. */
	oldcxt = MemoryContextSwitchTo(CacheMemoryContext);
	if (rel->rd_toastdictoids == NULL)
		rel->rd_toastdictoids = palloc0_array(Oid, natts);
	rel->rd_toastdictoids[attnum - 1] = result;
	rel->rd_toastdictvalid = bms_add_member(rel->rd_toastdictvalid, attnum);
	MemoryContextSwitchTo(oldcxt);

	return result;
}

/*
 * Return the OID of the dictionary with which value, an in-line datum, is
 * compressed.  Only the first VARHDRSZ_COMPRESSED_DICT bytes of the datum
 * are read.  For a datum that may be stored out of line, or may not be
 * compressed with a dictionary, use toast_get_dictionary_id().
 */
Oid
toast_inline_dictionary_id(const varlena *value)
{
	Oid			dictid;

	if (VARSIZE(value) < VARHDRSZ_COMPRESSED_DICT)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg_internal("compressed data is corrupt")));
	memcpy(&dictid, (const char *) value + VARHDRSZ_COMPRESSED_LONG,
		   sizeof(dictid));
	return dictid;
}

/*
 * May value, an in-line datum compressed with a dictionary, be stored as it
 * is into column attnum of rel?
 *
 * NB: a table AM that does not store values through toast_tuple_init() must
 * ask this of every such value, including when it rewrites a table.
 */
bool
toast_dictionary_can_keep(Relation rel, AttrNumber attnum, const varlena *value)
{
	Oid			current = toast_dictionary_current(rel, attnum);

	return OidIsValid(current) && toast_inline_dictionary_id(value) == current;
}

#if defined(USE_ZSTD) || defined(USE_LZ4)
/*
 * Clear a cache entry: free what it holds, and mark it unused.
 */
static void
dict_cache_clear(DictCacheEntry *entry)
{
#ifdef USE_ZSTD
	ZSTD_freeCDict(entry->cdict);
	ZSTD_freeDDict(entry->ddict);
#endif
#ifdef USE_LZ4
	if (entry->lz4stream)
		LZ4_freeStream(entry->lz4stream);
	if (entry->lz4dict)
		pfree(entry->lz4dict);
#endif
	memset(entry, 0, sizeof(DictCacheEntry));
}

/*
 * Syscache invalidation callback for pg_dictionary.  It cannot read
 * the catalogs, so it finds the entries to clear by the hash value saved
 * with them; zero means all.
 */
static void
dict_cache_invalidate(Datum arg, SysCacheIdentifier cacheid, uint32 hashvalue)
{
	for (int i = 0; i < DICT_CACHE_SIZE; i++)
	{
		DictCacheEntry *entry = &dict_cache[i];

		if (OidIsValid(entry->dictid) &&
			(hashvalue == 0 || entry->hashvalue == hashvalue))
			dict_cache_clear(entry);
	}
}

/*
 * Return a palloc'd copy of the bytes of dictionary dictid, or raise an
 * error if there is no such dictionary.
 *
 * NB: this reads the catalogs, so it can process invalidation messages,
 * which clear entries of dict_cache.
 */
static bytea *
dict_fetch(Oid dictid)
{
	HeapTuple	tup;
	bytea	   *result;

	/* Have a dictionary's cache entry cleared when its row changes. */
	if (!dict_cache_callback_registered)
	{
		CacheRegisterSyscacheCallback(DICTIONARYOID, dict_cache_invalidate,
									  (Datum) 0);
		dict_cache_callback_registered = true;
	}

	tup = SearchSysCache1(DICTIONARYOID, ObjectIdGetDatum(dictid));

	/*
	 * A missing dictionary need not mean corruption.  A value held in memory,
	 * in a PL/pgSQL variable for instance, loses its dictionary if its
	 * transaction drops the table, or if it rolls back the subtransaction
	 * that took its lock on the table and other transactions then rewrite or
	 * drop the table.  A stored value whose dictionary is missing does mean
	 * corruption, but looks the same from here.
	 */
	if (!HeapTupleIsValid(tup))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_OBJECT),
				 errmsg("compression dictionary %u does not exist", dictid)));
	result = DatumGetByteaPCopy(SysCacheGetAttrNotNull(DICTIONARYOID, tup,
													   Anum_pg_dictionary_tddict));
	ReleaseSysCache(tup);
	return result;
}

/*
 * Return the cache entry of dictid.  If there is none, return NULL, or, if
 * assign is true, clear the least recently used entry, give it to dictid,
 * and return it.
 *
 * NB: assign an entry only after calling dict_fetch(), which can clear
 * entries; see there.
 */
static DictCacheEntry *
dict_cache_entry(Oid dictid, bool assign)
{
	DictCacheEntry *victim = &dict_cache[0];

	/*
	 * Look for dictid, noting the least recently used entry on the way.  An
	 * unused entry has lastused 0, so it is taken before any used one.
	 */
	for (int i = 0; i < DICT_CACHE_SIZE; i++)
	{
		DictCacheEntry *entry = &dict_cache[i];

		if (entry->dictid == dictid)
		{
			entry->lastused = ++dict_cache_clock;
			return entry;
		}
		if (entry->lastused < victim->lastused)
			victim = entry;
	}
	if (!assign)
		return NULL;

	/* Not found: reuse the least recently used entry. */
	dict_cache_clear(victim);
	victim->dictid = dictid;
	victim->hashvalue = GetSysCacheHashValue1(DICTIONARYOID,
											  ObjectIdGetDatum(dictid));
	victim->lastused = ++dict_cache_clock;
	return victim;
}
#endif							/* USE_ZSTD || USE_LZ4 */

#ifdef USE_ZSTD
/*
 * Return the ZSTD_CDict of dictionary dictid, building it if the cache does
 * not have it.  The result is valid until the next call that can process
 * invalidation messages; that includes fetching any other dictionary.
 */
static ZSTD_CDict *
dict_get_cdict(Oid dictid)
{
	DictCacheEntry *entry = dict_cache_entry(dictid, false);

	if (entry != NULL && entry->cdict != NULL)
		pgstat_count_toast_dict_cache_hits();
	else
	{
		bytea	   *dict = dict_fetch(dictid);

		pgstat_count_toast_dict_cache_misses();

		/* dict_fetch() can clear cache entries, so look ours up only now. */
		entry = dict_cache_entry(dictid, true);
		entry->cdict = ZSTD_createCDict(VARDATA_ANY(dict),
										VARSIZE_ANY_EXHDR(dict),
										ZSTD_CLEVEL_DEFAULT);
		pfree(dict);
		if (entry->cdict == NULL)
			elog(ERROR, "could not load compression dictionary %u", dictid);
	}
	return entry->cdict;
}

/*
 * Like dict_get_cdict(), for the ZSTD_DDict.
 */
static ZSTD_DDict *
dict_get_ddict(Oid dictid)
{
	DictCacheEntry *entry = dict_cache_entry(dictid, false);

	if (entry != NULL && entry->ddict != NULL)
		pgstat_count_toast_dict_cache_hits();
	else
	{
		bytea	   *dict = dict_fetch(dictid);

		pgstat_count_toast_dict_cache_misses();

		entry = dict_cache_entry(dictid, true);
		entry->ddict = ZSTD_createDDict(VARDATA_ANY(dict),
										VARSIZE_ANY_EXHDR(dict));
		pfree(dict);
		if (entry->ddict == NULL)
			elog(ERROR, "could not load compression dictionary %u", dictid);
	}
	return entry->ddict;
}
#endif							/* USE_ZSTD */

#ifdef USE_LZ4
/*
 * Return the cache entry of dictionary dictid, with lz4dict, lz4dictlen, and
 * lz4crc filled in.  The result is valid until the next call that can process
 * invalidation messages; that includes fetching any other dictionary.
 */
static DictCacheEntry *
dict_get_lz4_entry(Oid dictid)
{
	DictCacheEntry *entry = dict_cache_entry(dictid, false);

	if (entry != NULL && entry->lz4dict != NULL)
		pgstat_count_toast_dict_cache_hits();
	else
	{
		bytea	   *dict = dict_fetch(dictid);
		int			len = VARSIZE_ANY_EXHDR(dict);
		int			keep = Min(len, LZ4_DICT_WINDOW);
		pg_crc32c	crc;
		char	   *copy;

		pgstat_count_toast_dict_cache_misses();

		/* The CRC identifies the dictionary, so compute it over the whole. */
		INIT_CRC32C(crc);
		COMP_CRC32C(crc, VARDATA_ANY(dict), len);
		FIN_CRC32C(crc);

		/*
		 * lz4 takes any bytes as a dictionary, so one that zstd trained needs
		 * no conversion.  Keep only the end, which is all that lz4 can use;
		 * zstd's trainer puts the content it expects to be most useful there.
		 */
		copy = MemoryContextAlloc(CacheMemoryContext, keep);
		memcpy(copy, VARDATA_ANY(dict) + len - keep, keep);
		pfree(dict);

		entry = dict_cache_entry(dictid, true);
		entry->lz4dict = copy;
		entry->lz4dictlen = keep;
		entry->lz4crc = crc;
	}
	return entry;
}

/*
 * Return the backend's lz4 stream, set up to compress one value with the
 * dictionary of entry.  The stream points into memory that entry owns, so
 * the caller must compress before doing anything that can process
 * invalidation messages, and must call this again for the next value.
 */
static LZ4_stream_t *
lz4_dict_prepare_stream(DictCacheEntry *entry)
{
	if (dict_lz4stream == NULL)
	{
		dict_lz4stream = LZ4_createStream();
		if (dict_lz4stream == NULL)
			elog(ERROR, "could not create lz4 compression stream");
	}

	/*
	 * Loading a dictionary into a stream builds a hash table over it, which
	 * takes far longer than compressing a small value.  So load it only once,
	 * into a stream kept with the cache entry.
	 */
	if (entry->lz4stream == NULL)
	{
		LZ4_stream_t *stream = LZ4_createStream();

		if (stream == NULL)
			elog(ERROR, "could not create lz4 compression stream");
		LZ4_loadDict(stream, entry->lz4dict, entry->lz4dictlen);
		entry->lz4stream = stream;
	}

	/*
	 * Start each value from a copy of that stream; lz4.h mentions that use of
	 * a loaded stream where it describes LZ4_attach_dictionary().  (That
	 * function would save the copy, but is stable API only from lz4 1.10.)
	 */
	memcpy(dict_lz4stream, entry->lz4stream, sizeof(LZ4_stream_t));

	return dict_lz4stream;
}
#endif							/* USE_LZ4 */

/*
 * Compress a varlena using zstd with dictionary dictid.
 *
 * Returns the compressed varlena, or NULL if the data is incompressible.
 * The caller fills in va_tcinfo and the method byte of the result, as for
 * the other methods.
 */
varlena *
zstd_dict_compress_datum(const varlena *value, Oid dictid)
{
#ifndef USE_ZSTD
	NO_COMPRESSION_SUPPORT("zstd");
	return NULL;				/* keep compiler quiet */
#else
	int32		valsize = VARSIZE_ANY_EXHDR(value);
	size_t		max_size = ZSTD_compressBound(valsize);
	ZSTD_CDict *cdict;
	varlena    *tmp;
	size_t		len;

	/* ZSTD_compressBound() fails if the input is too big for zstd. */
	if (ZSTD_isError(max_size) || !AllocSizeIsValid(max_size))
		elog(ERROR, "toast object size is too big");

	if (dict_cctx == NULL)
	{
		dict_cctx = ZSTD_createCCtx();
		if (dict_cctx == NULL)
			elog(ERROR, "could not create zstd compression context");
	}
	cdict = dict_get_cdict(dictid);

	tmp = (varlena *) palloc(max_size + VARHDRSZ_COMPRESSED_DICT);
	len = ZSTD_compress_usingCDict(dict_cctx,
								   (char *) tmp + VARHDRSZ_COMPRESSED_DICT,
								   max_size, VARDATA_ANY(value), valsize,
								   cdict);
	if (ZSTD_isError(len))
		elog(ERROR, "zstd compression failed: %s", ZSTD_getErrorName(len));

	/* data is incompressible so just free the memory and return NULL */
	if (len > (size_t) valsize)
	{
		pfree(tmp);
		return NULL;
	}

	/* The dictionary's OID follows the long compressed header. */
	memcpy((char *) tmp + VARHDRSZ_COMPRESSED_LONG, &dictid, sizeof(dictid));
	SET_VARSIZE_COMPRESSED(tmp, len + VARHDRSZ_COMPRESSED_DICT);
	return tmp;
#endif
}

/*
 * Decompress a varlena that was compressed using zstd with a dictionary.
 * The value must be in line.  This fails if its dictionary no longer exists,
 * or is not the one that it was compressed with.
 */
varlena *
zstd_dict_decompress_datum(const varlena *value)
{
#ifndef USE_ZSTD
	NO_COMPRESSION_SUPPORT("zstd");
	return NULL;				/* keep compiler quiet */
#else
	Oid			dictid;
	uint32		extsize;
	const char *frame;
	size_t		framelen;
	ZSTD_DDict *ddict;
	unsigned	frame_dictid;
	varlena    *result;
	size_t		rawsize;

	/* This also checks that the datum is long enough for its header. */
	dictid = toast_inline_dictionary_id(value);

	extsize = VARDATA_COMPRESSED_GET_EXTSIZE(value);
	frame = (const char *) value + VARHDRSZ_COMPRESSED_DICT;
	framelen = VARSIZE(value) - VARHDRSZ_COMPRESSED_DICT;

	if (dict_dctx == NULL)
	{
		dict_dctx = ZSTD_createDCtx();
		if (dict_dctx == NULL)
			elog(ERROR, "could not create zstd decompression context");
	}
	ddict = dict_get_ddict(dictid);

	/*
	 * Check that the dictionary found under the value's OID is the one the
	 * value was compressed with.  They differ if the value or the catalog is
	 * damaged, or if a bug let a dictionary be deleted too early and its OID
	 * was reused.  zstd itself rejects a frame that names another dictionary,
	 * but decodes a frame that names none with whatever dictionary it is
	 * given.  Every frame written here names its dictionary, because every
	 * dictionary that is trained has an ID and pg_upgrade restores them
	 * unchanged, so a frame that names none is rejected as well.
	 */
	frame_dictid = ZSTD_getDictID_fromFrame(frame, framelen);
	if (frame_dictid == 0 || frame_dictid != ZSTD_getDictID_fromDDict(ddict))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("compressed value does not match compression dictionary %u",
						dictid)));

	/* Decompress into a buffer of the size that the header promises. */
	Assert(AllocSizeIsValid(extsize));	/* VARLENA_EXTSIZE_MASK ensures it */
	result = (varlena *) palloc(extsize + VARHDRSZ);
	rawsize = ZSTD_decompress_usingDDict(dict_dctx, VARDATA(result), extsize,
										 frame, framelen, ddict);
	if (ZSTD_isError(rawsize) || rawsize != extsize)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg_internal("compressed zstd data is corrupt")));
	SET_VARSIZE(result, rawsize + VARHDRSZ);
	pgstat_count_toast_dict_decompressed();
	return result;
#endif
}

/*
 * Compress a varlena using lz4 with dictionary dictid.
 *
 * Like zstd_dict_compress_datum(), but the result holds the CRC of the
 * dictionary after its OID; see VARHDRSZ_COMPRESSED_LZ4_DICT.
 */
varlena *
lz4_dict_compress_datum(const varlena *value, Oid dictid)
{
#ifndef USE_LZ4
	NO_COMPRESSION_SUPPORT("lz4");
	return NULL;				/* keep compiler quiet */
#else
	int32		valsize = VARSIZE_ANY_EXHDR(value);
	int32		max_size = LZ4_compressBound(valsize);
	DictCacheEntry *entry;
	LZ4_stream_t *stream;
	varlena    *tmp;
	int32		len;

	/* LZ4_compressBound() returns 0 if the input is too big for lz4. */
	if (max_size <= 0 || !AllocSizeIsValid(max_size))
		elog(ERROR, "toast object size is too big");

	entry = dict_get_lz4_entry(dictid);
	stream = lz4_dict_prepare_stream(entry);

	tmp = (varlena *) palloc(max_size + VARHDRSZ_COMPRESSED_LZ4_DICT);
	len = LZ4_compress_fast_continue(stream, VARDATA_ANY(value),
									 (char *) tmp + VARHDRSZ_COMPRESSED_LZ4_DICT,
									 valsize, max_size, 1);
	if (len <= 0)
		elog(ERROR, "lz4 compression failed");

	/* data is incompressible so just free the memory and return NULL */
	if (len > valsize)
	{
		pfree(tmp);
		return NULL;
	}

	/* The dictionary's OID and CRC follow the long compressed header. */
	memcpy((char *) tmp + VARHDRSZ_COMPRESSED_LONG, &dictid, sizeof(dictid));
	memcpy((char *) tmp + VARHDRSZ_COMPRESSED_DICT, &entry->lz4crc,
		   sizeof(entry->lz4crc));
	SET_VARSIZE_COMPRESSED(tmp, len + VARHDRSZ_COMPRESSED_LZ4_DICT);
	return tmp;
#endif
}

/*
 * Decompress a varlena that was compressed using lz4 with a dictionary.
 */
varlena *
lz4_dict_decompress_datum(const varlena *value)
{
#ifndef USE_LZ4
	NO_COMPRESSION_SUPPORT("lz4");
	return NULL;				/* keep compiler quiet */
#else
	Oid			dictid;
	uint32		extsize;
	const char *data;
	int32		datalen;
	pg_crc32c	crc;
	DictCacheEntry *entry;
	varlena    *result;
	int32		rawsize;

	/* Check that the datum is long enough for its header. */
	dictid = toast_inline_dictionary_id(value);
	if (VARSIZE(value) < VARHDRSZ_COMPRESSED_LZ4_DICT)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg_internal("compressed data is corrupt")));

	extsize = VARDATA_COMPRESSED_GET_EXTSIZE(value);
	data = (const char *) value + VARHDRSZ_COMPRESSED_LZ4_DICT;
	datalen = VARSIZE(value) - VARHDRSZ_COMPRESSED_LZ4_DICT;
	entry = dict_get_lz4_entry(dictid);

	/*
	 * Like zstd_dict_decompress_datum(), check that the dictionary found
	 * under the value's OID is the one the value was compressed with.  lz4
	 * cannot tell, and could return wrong data; hence the CRC.
	 */
	memcpy(&crc, (const char *) value + VARHDRSZ_COMPRESSED_DICT, sizeof(crc));
	if (!EQ_CRC32C(crc, entry->lz4crc))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("compressed value does not match compression dictionary %u",
						dictid)));

	/* Decompress into a buffer of the size that the header promises. */
	Assert(AllocSizeIsValid(extsize));	/* VARLENA_EXTSIZE_MASK ensures it */
	result = (varlena *) palloc(extsize + VARHDRSZ);
	rawsize = LZ4_decompress_safe_usingDict(data, VARDATA(result), datalen,
											extsize, entry->lz4dict,
											entry->lz4dictlen);
	if (rawsize < 0 || (uint32) rawsize != extsize)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg_internal("compressed lz4 data is corrupt")));
	SET_VARSIZE(result, rawsize + VARHDRSZ);
	pgstat_count_toast_dict_decompressed();
	return result;
#endif
}

/*
 * Delete the dictionaries of relation relid, which is being dropped along
 * with every stored value that uses them.  A value that the dropping
 * transaction still holds in memory can then no longer be decompressed; see
 * dict_fetch().
 */
void
RemoveToastDictionaries(Oid relid)
{
	Relation	drel;
	SysScanDesc scan;
	HeapTuple	tup;

	drel = table_open(DictionaryRelationId, RowExclusiveLock);
	scan = dict_beginscan(drel, relid, 0);
	while (HeapTupleIsValid(tup = systable_getnext(scan)))
		CatalogTupleDelete(drel, &tup->t_self);
	systable_endscan(scan);
	table_close(drel, RowExclusiveLock);
}

/*
 * Retire every dictionary of relation relid except the current one of a
 * column that still compresses with a dictionary, and delete those that
 * another transaction retired earlier.
 *
 * The caller must hold AccessExclusiveLock on the relation, and must have
 * stored anew every value that remains in it.  No such value is compressed
 * with a dictionary that is retired here; see toast_dictionary_can_keep().
 *
 * Not calling this is always safe, since the dictionaries then merely stay.
 */
void
toast_dictionary_prune(Oid relid)
{
	Relation	drel;
	SysScanDesc scan;
	HeapTuple	tup;
	int			nretired = 0;
	int			ndeleted = 0;

	Assert(CheckRelationOidLockedByMe(relid, AccessExclusiveLock, false));

	drel = table_open(DictionaryRelationId, RowExclusiveLock);
	scan = dict_beginscan(drel, relid, 0);
	while (HeapTupleIsValid(tup = systable_getnext(scan)))
	{
		Form_pg_dictionary d = (Form_pg_dictionary) GETSTRUCT(tup);

		if (d->tdretired)
		{
			/*
			 * No stored value uses a retired dictionary, but a value that was
			 * read before the dictionary was retired may still be in memory,
			 * in a PL/pgSQL record for instance.  Only the transaction that
			 * retired the dictionary can hold such a value and still hold a
			 * lock on the table: its AccessExclusiveLock waited for every
			 * other lock on the table to be released, and a value kept beyond
			 * its transaction is decompressed first.  So delete the
			 * dictionary unless our own transaction retired it.  (For a value
			 * held without a lock, see dict_fetch().)
			 *
			 * A row is never updated once tdretired is set, so its xmin is
			 * the transaction that set it.
			 */
			if (!TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tup->t_data)))
			{
				CatalogTupleDelete(drel, &tup->t_self);
				pgstat_count_toast_dict_dicts_deleted();
				ndeleted++;
			}
		}
		else if (!d->tdcurrent || !dict_attnum_uses_dict(relid, d->tdattnum))
		{
			HeapTuple	newtup = heap_copytuple(tup);
			Form_pg_dictionary newd;

			/*
			 * toast_dictionary_can_keep() no longer accepts values compressed
			 * with this dictionary, so the caller left none.  Mark it
			 * retired.
			 */
			newd = (Form_pg_dictionary) GETSTRUCT(newtup);
			newd->tdcurrent = false;
			newd->tdretired = true;
			CatalogTupleUpdate(drel, &newtup->t_self, newtup);
			heap_freetuple(newtup);
			pgstat_count_toast_dict_dicts_retired();
			nretired++;
		}
	}
	systable_endscan(scan);
	table_close(drel, RowExclusiveLock);

	if (nretired > 0 || ndeleted > 0)
		ereport(DEBUG1,
				errmsg_internal("retired %d and deleted %d compression dictionaries of relation %u",
								nretired, ndeleted, relid));
}

/*
 * Insert a dictionary of dictlen bytes for column attnum of rel, and return
 * its OID.  If current is true, the column's current dictionary, if any,
 * stops being current.  Only binary upgrade passes a valid dictid or a true
 * retired, to restore a dictionary as it was; otherwise an OID is chosen
 * here.
 *
 * The caller must hold a lock on rel that conflicts with itself, so that
 * only one transaction at a time changes a column's current dictionary.
 *
 * NB: this increments the command counter.
 */
static Oid
dict_install(Relation rel, AttrNumber attnum, Oid dictid, bool current,
			 bool retired, const void *dict, size_t dictlen)
{
	Relation	drel;
	SysScanDesc scan;
	HeapTuple	tup;
	Datum		values[Natts_pg_dictionary];
	bool		nulls[Natts_pg_dictionary] = {0};
	bytea	   *dictval;

	drel = table_open(DictionaryRelationId, RowExclusiveLock);

	/* A column has at most one current dictionary, so unset the old one. */
	if (current)
	{
		scan = dict_beginscan(drel, RelationGetRelid(rel), attnum);
		while (HeapTupleIsValid(tup = systable_getnext(scan)))
		{
			HeapTuple	newtup;

			if (!((Form_pg_dictionary) GETSTRUCT(tup))->tdcurrent)
				continue;
			newtup = heap_copytuple(tup);
			((Form_pg_dictionary) GETSTRUCT(newtup))->tdcurrent = false;
			CatalogTupleUpdate(drel, &newtup->t_self, newtup);
			heap_freetuple(newtup);
			break;
		}
		systable_endscan(scan);
	}

	/* Form the new dictionary's row, and insert it. */
	if (!OidIsValid(dictid))
		dictid = GetNewOidWithIndex(drel, DictionaryOidIndexId,
									Anum_pg_dictionary_oid);
	dictval = (bytea *) palloc(dictlen + VARHDRSZ);
	SET_VARSIZE(dictval, dictlen + VARHDRSZ);
	memcpy(VARDATA(dictval), dict, dictlen);

	values[Anum_pg_dictionary_oid - 1] = ObjectIdGetDatum(dictid);
	values[Anum_pg_dictionary_tdrelid - 1] =
		ObjectIdGetDatum(RelationGetRelid(rel));
	values[Anum_pg_dictionary_tdattnum - 1] = Int16GetDatum(attnum);
	values[Anum_pg_dictionary_tdcurrent - 1] = BoolGetDatum(current);
	values[Anum_pg_dictionary_tdretired - 1] = BoolGetDatum(retired);
	values[Anum_pg_dictionary_tddict - 1] = PointerGetDatum(dictval);
	tup = heap_form_tuple(RelationGetDescr(drel), values, nulls);
	CatalogTupleInsert(drel, tup);
	heap_freetuple(tup);
	table_close(drel, RowExclusiveLock);

	/* Make toast_dictionary_current() look the column up again. */
	CacheInvalidateRelcache(rel);

	/*
	 * Make the row visible to our own later calls, so that a second call in
	 * the same command finds this dictionary as the current one.
	 */
	CommandCounterIncrement();

	return dictid;
}

#ifdef USE_ZSTD
/*
 * Check that the current user may train a dictionary for relation relid,
 * whose pg_class row is classform.  Training reads the column's values as
 * ANALYZE does, without the SELECT privilege, so this logic should match
 * vacuum_is_permitted_for_relation().
 */
static void
dict_check_privilege(Oid relid, Form_pg_class classform)
{
	AclResult	aclresult;

	if (object_ownercheck(DatabaseRelationId, MyDatabaseId, GetUserId()) &&
		!classform->relisshared)
		return;
	aclresult = pg_class_aclcheck(relid, GetUserId(), ACL_MAINTAIN);
	if (aclresult != ACLCHECK_OK)
		aclcheck_error(aclresult, get_relkind_objtype(classform->relkind),
					   NameStr(classform->relname));
}

/*
 * Check that a dictionary can be trained for column colname of rel, which
 * must not be a system catalog or another session's temporary table, and
 * return the column's attnum.
 */
static AttrNumber
dict_check_column(Relation rel, const char *colname)
{
	AttrNumber	attnum;
	Form_pg_attribute att;

	/*
	 * Not for a system catalog: decompressing a value while reading a catalog
	 * row would need another catalog lookup, for the dictionary.
	 */
	if (IsCatalogRelation(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot use compression dictionaries on a system catalog")));

	/* Another session's temporary table cannot be read at all. */
	if (RELATION_IS_OTHER_TEMP(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot use compression dictionaries on temporary tables of other sessions")));

	/* The column must exist, and must compress with a dictionary. */
	attnum = get_attnum(RelationGetRelid(rel), colname);
	if (attnum <= 0)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_COLUMN),
				 errmsg("column \"%s\" of relation \"%s\" does not exist",
						colname, RelationGetRelationName(rel))));
	att = TupleDescAttr(RelationGetDescr(rel), attnum - 1);
	if (!dict_method_uses_dict(att->attcompression))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("column \"%s\" does not use a dictionary compression method",
						colname)));
	if (!dict_attr_uses_dict(att))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("column \"%s\" does not compress its values",
						colname),
				 errdetail("Dictionaries are used only with storage EXTENDED or MAIN.")));
	return attnum;
}

/*
 * Collect samples to train a dictionary of at most dict_size bytes from the
 * values of column attnum of rel.  The samples are appended to *samples and
 * their lengths stored in sizes[], which must have room for DICT_MAX_SAMPLES
 * entries.  Returns the number of samples.
 *
 * XXX: this takes the first values of a sequential scan, rather than a
 * random sample as ANALYZE does.
 */
static int
dict_collect_samples(Relation rel, AttrNumber attnum, int32 dict_size,
					 StringInfo samples, size_t *sizes)
{
	size_t		budget = (size_t) dict_size * DICT_SAMPLE_FACTOR;
	size_t		valuelimit;
	TableScanDesc scan;
	TupleTableSlot *slot;
	int			nsamples = 0;

	/* Don't let a few wide values at the start use up the budget. */
	valuelimit = Min((size_t) DICT_SAMPLE_LIMIT, budget / 10);

	slot = table_slot_create(rel, NULL);
	scan = table_beginscan(rel, GetActiveSnapshot(), 0, NULL, 0);
	while (nsamples < DICT_MAX_SAMPLES &&
		   table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		Datum		d;
		bool		isnull;
		varlena    *v;
		size_t		len;

		CHECK_FOR_INTERRUPTS();

		/* Take the start of the value, decompressed, as the sample. */
		d = slot_getattr(slot, attnum, &isnull);
		if (isnull)
			continue;
		v = detoast_attr_slice((varlena *) DatumGetPointer(d), 0, valuelimit);
		len = VARSIZE_ANY_EXHDR(v);

		/* Stop before the samples exceed the budget. */
		if (samples->len + len > budget)
		{
			pfree(v);
			break;
		}

		/*
		 * A sample shorter than this gives zstd's trainer nothing to count,
		 * and too many of them make it fail; see zdict.h.
		 */
		if (len >= DICT_MIN_SAMPLE)
		{
			appendBinaryStringInfo(samples, VARDATA_ANY(v), len);
			sizes[nsamples++] = len;
		}
		pfree(v);
	}
	table_endscan(scan);
	ExecDropSingleTupleTableSlot(slot);

	return nsamples;
}

/*
 * Train a dictionary of at most dict_size bytes for column attnum of rel, and
 * make it the column's current dictionary.  The nsamples samples are
 * concatenated in *samples, with their lengths in sizes[].  Returns the new
 * dictionary's OID, or InvalidOid if the samples are too few or too small for
 * zstd to build a dictionary from.
 */
static Oid
dict_train(Relation rel, AttrNumber attnum, int32 dict_size,
		   StringInfo samples, size_t *sizes, int nsamples)
{
	void	   *dictbuf;
	size_t		dictlen;

	if (nsamples == 0)
		return InvalidOid;

	dictbuf = palloc(dict_size);
	dictlen = ZDICT_trainFromBuffer(dictbuf, dict_size, samples->data, sizes,
									nsamples);
	if (ZDICT_isError(dictlen))
		return InvalidOid;

	/* zstd_dict_decompress_datum() relies on the ID that zstd assigns. */
	if (ZSTD_getDictID_fromDict(dictbuf, dictlen) == 0)
		elog(ERROR, "trained compression dictionary has no dictionary ID");

	return dict_install(rel, attnum, InvalidOid, true, false, dictbuf, dictlen);
}
#endif							/* USE_ZSTD */

/*
 * pg_train_toast_dictionary(rel regclass, col name, dict_size int4)
 *
 * Train a dictionary of at most dict_size bytes from the values of a column
 * and make it the column's current dictionary.  Returns the new dictionary's
 * OID, or NULL if none could be trained from the values found.
 *
 * An lz4_dict column's dictionary is trained by zstd too, since lz4 has no
 * trainer; see dict_get_lz4_entry().
 */
Datum
pg_train_toast_dictionary(PG_FUNCTION_ARGS)
{
#ifndef USE_ZSTD
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("training compression dictionaries is not supported by this build"),
			 errdetail("This functionality requires the server to be built with %s support.", "zstd")));
	PG_RETURN_NULL();			/* keep compiler quiet */
#else
	Oid			relid = PG_GETARG_OID(0);
	char	   *colname = NameStr(*PG_GETARG_NAME(1));
	int32		dict_size = PG_GETARG_INT32(2);
	HeapTuple	classtup;
	Form_pg_class classform;
	Relation	rel;
	AttrNumber	attnum;
	MemoryContext workcxt;
	MemoryContext oldcxt;
	StringInfoData samples;
	size_t	   *sizes;
	int			nsamples;
	Oid			dictid;

	if (dict_size < DICT_MIN_SIZE || dict_size > DICT_MAX_SIZE)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("dictionary size must be between %d and %d bytes",
						DICT_MIN_SIZE, DICT_MAX_SIZE)));

	PreventCommandDuringRecovery("pg_train_toast_dictionary()");

	/*
	 * Check the relation kind and the privilege before taking the lock, so
	 * that calling this without the privilege does not block maintenance of
	 * the table.  VACUUM and ANALYZE likewise check the privilege before they
	 * take this lock; see expand_vacuum_rel().
	 */
	classtup = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	if (!HeapTupleIsValid(classtup))
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_TABLE),
				 errmsg("relation with OID %u does not exist", relid)));
	classform = (Form_pg_class) GETSTRUCT(classtup);
	if (classform->relkind != RELKIND_RELATION &&
		classform->relkind != RELKIND_MATVIEW)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("cannot train a compression dictionary for relation \"%s\"",
						NameStr(classform->relname)),
				 errdetail_relkind_not_supported(classform->relkind)));
	dict_check_privilege(relid, classform);
	ReleaseSysCache(classtup);

	/* The same lock as ANALYZE: DML continues, other maintenance waits. */
	rel = table_open(relid, ShareUpdateExclusiveLock);

	/* The privilege may have changed while we waited for the lock. */
	dict_check_privilege(relid, rel->rd_rel);
	attnum = dict_check_column(rel, colname);

	/*
	 * Our lock does not conflict with locks of our own session, so this
	 * function could be running inside a rewrite of the table, called from an
	 * expression that the rewrite evaluates.  The rewrite would then retire
	 * the previous dictionary while rows that it had already copied still use
	 * it, which toast_dictionary_prune() relies on never being the case.  So
	 * refuse if anything else in this session has the table open.  This is
	 * the first test that CheckTableNotInUse() makes.  Its other test, for
	 * pending trigger events, protects commands that move tuples, and its
	 * messages name an SQL command, so it is not called here.
	 */
	if (rel->rd_refcnt != 1)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_IN_USE),
				 errmsg("cannot train a compression dictionary for relation \"%s\" because it is being used by active queries in this session",
						RelationGetRelationName(rel))));

	/* The samples can take about 100 MB, so free them before returning. */
	workcxt = AllocSetContextCreate(CurrentMemoryContext,
									"pg_train_toast_dictionary",
									ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(workcxt);

	initStringInfo(&samples);
	sizes = palloc_array(size_t, DICT_MAX_SAMPLES);
	nsamples = dict_collect_samples(rel, attnum, dict_size, &samples, sizes);

	/*
	 * Train.  Too few or too small samples are not an error: the column goes
	 * on without a new dictionary.
	 */
	dictid = dict_train(rel, attnum, dict_size, &samples, sizes, nsamples);
	if (OidIsValid(dictid))
		pgstat_count_toast_dict_dicts_trained();
	else
		ereport(NOTICE,
				(errmsg("could not train a compression dictionary for column \"%s\" from %d values",
						colname, nsamples)));

	MemoryContextSwitchTo(oldcxt);
	MemoryContextDelete(workcxt);

	/* Keep the lock until commit, as for other changes to a table. */
	table_close(rel, NoLock);

	if (!OidIsValid(dictid))
		PG_RETURN_NULL();
	PG_RETURN_OID(dictid);
#endif
}

#ifdef USE_ZSTD
/*
 * Return the total size of the nvalues values when each is compressed with
 * method cmethod, using dictionary dictid, or none if it is InvalidOid.
 */
static Size
dict_compressed_size(char cmethod, Oid dictid, varlena **values, int nvalues)
{
	Size		total = 0;

	for (int i = 0; i < nvalues; i++)
	{
		Size		size = VARSIZE(values[i]);
		varlena    *tmp;

		CHECK_FOR_INTERRUPTS();

		if (cmethod == TOAST_ZSTD_DICT_COMPRESSION)
			tmp = OidIsValid(dictid) ?
				zstd_dict_compress_datum(values[i], dictid) :
				zstd_compress_datum(values[i]);
		else
			tmp = OidIsValid(dictid) ?
				lz4_dict_compress_datum(values[i], dictid) :
				lz4_compress_datum(values[i]);

		/* A value that does not get smaller is stored uncompressed. */
		if (tmp != NULL)
		{
			size = Min(size, VARSIZE(tmp));
			pfree(tmp);
		}
		total += size;
	}
	return total;
}

/*
 * Train a dictionary for column attnum of rel from the rows that ANALYZE
 * sampled, make it the column's current dictionary, and return whether it
 * should stay so.  It should if it makes values that it was not trained on
 * smaller, by DICT_EVOLVE_MIN_GAIN, than curid does.  curid is the column's
 * dictionary until now, or InvalidOid if it has none.
 *
 * If this returns false or fails, the caller must roll back what it did.
 */
static bool
dict_try_candidate(Relation rel, AttrNumber attnum, Oid curid,
				   HeapTuple *rows, int numrows, int elevel)
{
	TupleDesc	tupdesc = RelationGetDescr(rel);
	Form_pg_attribute att = TupleDescAttr(tupdesc, attnum - 1);
	size_t		budget = (size_t) DICT_EVOLVE_SIZE * DICT_SAMPLE_FACTOR;
	StringInfoData samples;
	size_t	   *sizes;
	int			nsamples = 0;
	varlena   **tests;
	int			ntests = 0;
	int32		dict_size;
	Oid			dictid = InvalidOid;
	Size		cursize;
	Size		newsize;
	bool		better;

	initStringInfo(&samples);
	sizes = palloc_array(size_t, DICT_MAX_SAMPLES);
	tests = palloc_array(varlena *, DICT_MAX_SAMPLES);

	/*
	 * Collect the samples, and the values to test the dictionary on.  The
	 * limits can end this before all rows were seen, and the rows are in
	 * physical order, so take them in random order.
	 */
	for (int i = 0; i < numrows; i++)
	{
		int			j = pg_prng_uint64_range(&pg_global_prng_state, i, numrows - 1);
		HeapTuple	row = rows[j];
		Datum		d;
		bool		isnull;
		varlena    *value;

		if (nsamples + ntests >= DICT_MAX_SAMPLES || samples.len >= budget)
			break;

		rows[j] = rows[i];
		rows[i] = row;

		vacuum_delay_point(true);

		d = heap_getattr(row, attnum, tupdesc, &isnull);
		if (isnull)
			continue;
		value = (varlena *) DatumGetPointer(d);

		/*
		 * Skip a value stored in line and uncompressed.  Most likely its row
		 * is too short for its values to be compressed, so it does not matter
		 * how well a dictionary would compress them.
		 */
		if (!VARATT_IS_COMPRESSED(value) && !VARATT_IS_OUT_OF_LINE(value))
			continue;

		/*
		 * A dictionary does little for a value longer than itself, so don't
		 * fetch one longer than the largest dictionary.  This also keeps a
		 * few long values from using up the budget.
		 */
		if (toast_raw_datum_size(d) > DICT_EVOLVE_SIZE)
			continue;

		value = detoast_attr(value);
		if ((nsamples + ntests) % DICT_EVOLVE_HOLDOUT == 0)
			tests[ntests++] = value;
		else
		{
			sizes[nsamples++] = VARSIZE(value) - VARHDRSZ;
			appendBinaryStringInfo(&samples, VARDATA(value),
								   VARSIZE(value) - VARHDRSZ);
			pfree(value);
		}
	}

	/*
	 * Train on the samples, with a smaller dictionary for a small sample.  If
	 * the sample is too small, the comparison below depends on chance, and
	 * would replace the dictionary of data that has not changed.
	 */
	dict_size = Min(DICT_EVOLVE_SIZE, samples.len / DICT_SAMPLE_FACTOR);
	dict_size = Max(DICT_MIN_SIZE, dict_size);
	if (nsamples + ntests >= DICT_EVOLVE_MIN_VALUES || samples.len >= budget)
		dictid = dict_train(rel, attnum, dict_size, &samples, sizes, nsamples);
	if (!OidIsValid(dictid))
	{
		ereport(elevel,
				(errmsg("\"%s\": could not train a compression dictionary for column \"%s\" from %d values",
						RelationGetRelationName(rel), NameStr(att->attname),
						nsamples + ntests),
				 errdetail("Training needs %d values that are stored compressed or out of line, or fewer if they are long.",
						   DICT_EVOLVE_MIN_VALUES)));
		return false;
	}

	/* Compare the two on the other values. */
	cursize = dict_compressed_size(att->attcompression, curid, tests, ntests);
	newsize = dict_compressed_size(att->attcompression, dictid, tests, ntests);
	better = newsize < cursize * (1.0 - DICT_EVOLVE_MIN_GAIN);

	ereport(elevel,
			(better ?
			 errmsg("\"%s\": new compression dictionary for column \"%s\"",
					RelationGetRelationName(rel), NameStr(att->attname)) :
			 errmsg("\"%s\": no better compression dictionary found for column \"%s\"",
					RelationGetRelationName(rel), NameStr(att->attname)),
			 errdetail("The values used for comparison take %zu bytes with the newly trained dictionary, and %zu bytes as the column is compressed now.",
					   newsize, cursize)));
	return better;
}

/*
 * Do the work of toast_dictionary_evolve() for column attnum of rel.
 */
static void
dict_evolve_column(Relation rel, AttrNumber attnum, HeapTuple *rows,
				   int numrows, int elevel)
{
	Relation	drel;
	SysScanDesc scan;
	HeapTuple	tup;
	Oid			curid = InvalidOid;
	int			ndicts = 0;
	char	   *colname = NameStr(TupleDescAttr(RelationGetDescr(rel), attnum - 1)->attname);
	MemoryContext oldcxt = CurrentMemoryContext;
	ResourceOwner oldowner = CurrentResourceOwner;
	MemoryContext workcxt;
	volatile bool keep = false;
	ErrorData  *volatile edata = NULL;

	/* Find the column's current dictionary, and count those in use. */
	drel = table_open(DictionaryRelationId, AccessShareLock);
	scan = dict_beginscan(drel, RelationGetRelid(rel), attnum);
	while (HeapTupleIsValid(tup = systable_getnext(scan)))
	{
		Form_pg_dictionary d = (Form_pg_dictionary) GETSTRUCT(tup);

		if (d->tdretired)
			continue;
		if (d->tdcurrent)
			curid = d->oid;
		ndicts++;
	}
	systable_endscan(scan);
	table_close(drel, AccessShareLock);

	/*
	 * Data that keeps changing could otherwise add dictionaries without end,
	 * and a backend that reads the column keeps each one it needs in memory.
	 */
	if (ndicts >= DICT_EVOLVE_MAX_DICTS)
	{
		ereport(elevel,
				(errmsg("\"%s\": column \"%s\" has too many compression dictionaries to train another",
						RelationGetRelationName(rel), colname),
				 errhint("Rewrite the table, for example with VACUUM FULL, to retire the dictionaries that are not current.")));
		return;
	}

	/*
	 * Use a subtransaction, both to get rid of a dictionary that is not
	 * better and to let ANALYZE go on after an error.  This reads values that
	 * ANALYZE otherwise does not, so a damaged one would make every ANALYZE
	 * of the table fail.  Note that a rollback also ends the reporting of
	 * ANALYZE's progress, including that on the table's children.
	 */
	workcxt = AllocSetContextCreate(CurrentMemoryContext,
									"compression dictionary evolution",
									ALLOCSET_DEFAULT_SIZES);

	/*
	 * A subtransaction cannot change the catalogs while earlier changes, here
	 * those that ANALYZE made, are not visible to this transaction yet.
	 */
	CommandCounterIncrement();
	BeginInternalSubTransaction(NULL);
	MemoryContextSwitchTo(workcxt);
	PG_TRY();
	{
		keep = dict_try_candidate(rel, attnum, curid, rows, numrows, elevel);
		if (keep)
			ReleaseCurrentSubTransaction();
	}
	PG_CATCH();
	{
		keep = false;
		MemoryContextSwitchTo(oldcxt);
		edata = CopyErrorData();
		FlushErrorState();
	}
	PG_END_TRY();
	if (!keep)
		RollbackAndReleaseCurrentSubTransaction();
	MemoryContextSwitchTo(oldcxt);
	CurrentResourceOwner = oldowner;
	MemoryContextDelete(workcxt);

	if (keep)
		pgstat_count_toast_dict_dicts_trained();

	if (edata != NULL)
	{
		/* A cancel request is meant for the whole command. */
		if (edata->sqlerrcode == ERRCODE_QUERY_CANCELED)
			ReThrowError(edata);

		ereport(WARNING,
				(errcode(edata->sqlerrcode),
				 errmsg("could not train a compression dictionary for column \"%s\" of relation \"%s.%s\"",
						colname,
						get_namespace_name(RelationGetNamespace(rel)),
						RelationGetRelationName(rel)),
				 errdetail_internal("%s", edata->message)));
		FreeErrorData(edata);
	}
}
#endif							/* USE_ZSTD */

/*
 * For each column of rel with the dictionary_evolution option set, train a
 * dictionary from the rows that ANALYZE sampled, and make it the column's
 * current one if it compresses better than what the column uses now.
 *
 * va_cols lists the names of the columns being analyzed, or is NIL for all.
 * What was done is reported at elevel.  This changes the order of rows[].
 *
 * The caller must not be in a transaction block.  If this trained a
 * dictionary there, the rest of the block would compress with neither the
 * previous dictionary nor, per dict_is_usable(), the new one.
 */
void
toast_dictionary_evolve(Relation rel, List *va_cols, HeapTuple *rows,
						int numrows, int elevel)
{
#ifdef USE_ZSTD
	/* As in pg_train_toast_dictionary(), only these can have dictionaries. */
	if ((rel->rd_rel->relkind != RELKIND_RELATION &&
		 rel->rd_rel->relkind != RELKIND_MATVIEW) ||
		IsCatalogRelation(rel))
		return;

	/*
	 * As in pg_train_toast_dictionary(), not while anything else in this
	 * session has the table open.  A function in an index expression, which
	 * ANALYZE calls, can have left a cursor open, for instance.
	 */
	if (rel->rd_refcnt != 1)
		return;

	for (AttrNumber attnum = 1; attnum <= RelationGetNumberOfAttributes(rel); attnum++)
	{
		Form_pg_attribute att = TupleDescAttr(RelationGetDescr(rel), attnum - 1);
		AttributeOpts *aopt;

		if (!dict_attr_uses_dict(att))
			continue;
		aopt = get_attribute_options(RelationGetRelid(rel), attnum);
		if (aopt == NULL || !aopt->dictionary_evolution)
			continue;
		if (va_cols != NIL &&
			!list_member(va_cols, makeString(NameStr(att->attname))))
			continue;

		dict_evolve_column(rel, attnum, rows, numrows, elevel);
	}
#endif
}

/*
 * Add to usage[] the number and the sizes of the values of rel that are
 * compressed with each of its nusage dictionaries.  dictatts holds the
 * attnums of the columns that have dictionaries.
 */
static void
dict_count_values(Relation rel, DictUsage *usage, int nusage,
				  Bitmapset *dictatts)
{
	TableScanDesc scan;
	TupleTableSlot *slot;
	MemoryContext tmpcxt;
	MemoryContext oldcxt;

	/* Reading the dictionary OID of an out-of-line value allocates. */
	tmpcxt = AllocSetContextCreate(CurrentMemoryContext,
								   "pg_toast_dictionary_usage",
								   ALLOCSET_SMALL_SIZES);

	slot = table_slot_create(rel, NULL);
	scan = table_beginscan(rel, GetActiveSnapshot(), 0, NULL, 0);
	while (table_scan_getnextslot(scan, ForwardScanDirection, slot))
	{
		int			attnum = -1;

		CHECK_FOR_INTERRUPTS();
		oldcxt = MemoryContextSwitchTo(tmpcxt);
		while ((attnum = bms_next_member(dictatts, attnum)) >= 0)
		{
			Datum		value;
			bool		isnull;
			Oid			dictid;

			/* A dropped column's values are still there to count. */
			value = slot_getattr(slot, attnum, &isnull);
			if (isnull)
				continue;
			dictid = toast_get_dictionary_id((varlena *) DatumGetPointer(value));
			if (!OidIsValid(dictid))
				continue;

			/* A table has few dictionaries, so a linear search will do. */
			for (int i = 0; i < nusage; i++)
			{
				if (usage[i].dictid == dictid && usage[i].attnum == attnum)
				{
					usage[i].nvalues++;
					usage[i].raw_bytes += toast_raw_datum_size(value) - VARHDRSZ;
					usage[i].stored_bytes += toast_datum_size(value);
					break;
				}
			}
		}
		MemoryContextSwitchTo(oldcxt);
		MemoryContextReset(tmpcxt);
	}
	table_endscan(scan);
	ExecDropSingleTupleTableSlot(slot);
	MemoryContextDelete(tmpcxt);
}

/*
 * pg_toast_dictionary_usage(rel regclass)
 *
 * List the dictionaries of rel, each with the number of values compressed
 * with it and their decompressed and stored sizes.  Dictionaries that no
 * value uses are listed too.  This reads every row of rel, but decompresses
 * nothing.
 */
Datum
pg_toast_dictionary_usage(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	Oid			relid = PG_GETARG_OID(0);
	AclResult	aclresult;
	Relation	rel;
	Relation	drel;
	SysScanDesc scan;
	HeapTuple	tup;
	DictUsage  *usage = NULL;
	int			nusage = 0;
	int			maxusage = 0;
	Bitmapset  *dictatts = NULL;
	TupleDesc	tupdesc;

	InitMaterializedSRF(fcinfo, 0);

	/*
	 * The counts describe the table's contents, so require SELECT on it.
	 * Check before taking the lock, as pg_train_toast_dictionary() does.
	 */
	aclresult = pg_class_aclcheck(relid, GetUserId(), ACL_SELECT);
	if (aclresult != ACLCHECK_OK)
		aclcheck_error(aclresult, get_relkind_objtype(get_rel_relkind(relid)),
					   get_rel_name(relid));

	/* The counts would also cover rows that row-level security hides. */
	if (check_enable_rls(relid, InvalidOid, false) == RLS_ENABLED)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("pg_toast_dictionary_usage() is not supported for tables with row-level security enabled for the current user")));

	rel = table_open(relid, AccessShareLock);
	if (rel->rd_rel->relkind != RELKIND_RELATION &&
		rel->rd_rel->relkind != RELKIND_MATVIEW)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("relation \"%s\" cannot have compression dictionaries",
						RelationGetRelationName(rel)),
				 errdetail_relkind_not_supported(rel->rd_rel->relkind)));
	tupdesc = RelationGetDescr(rel);

	/* Collect the relation's dictionaries. */
	drel = table_open(DictionaryRelationId, AccessShareLock);
	scan = dict_beginscan(drel, relid, 0);
	while (HeapTupleIsValid(tup = systable_getnext(scan)))
	{
		Form_pg_dictionary d = (Form_pg_dictionary) GETSTRUCT(tup);

		if (nusage == maxusage)
		{
			maxusage = Max(8, maxusage * 2);
			usage = usage ? repalloc_array(usage, DictUsage, maxusage) :
				palloc_array(DictUsage, maxusage);
		}
		usage[nusage].dictid = d->oid;
		usage[nusage].attnum = d->tdattnum;
		usage[nusage].current = d->tdcurrent;
		usage[nusage].retired = d->tdretired;
		usage[nusage].nvalues = 0;
		usage[nusage].raw_bytes = 0;
		usage[nusage].stored_bytes = 0;
		nusage++;
		dictatts = bms_add_member(dictatts, d->tdattnum);
	}
	systable_endscan(scan);
	table_close(drel, AccessShareLock);

	/* Count the values that use each of them. */
	if (nusage > 0)
		dict_count_values(rel, usage, nusage, dictatts);

	/* Return a row for each dictionary. */
	for (int i = 0; i < nusage; i++)
	{
		Form_pg_attribute att = TupleDescAttr(tupdesc, usage[i].attnum - 1);
		Datum		values[8];
		bool		nulls[8] = {0};

		values[0] = Int16GetDatum(usage[i].attnum);
		if (att->attisdropped)
			nulls[1] = true;
		else
			values[1] = NameGetDatum(&att->attname);
		values[2] = ObjectIdGetDatum(usage[i].dictid);
		values[3] = BoolGetDatum(usage[i].current);
		values[4] = BoolGetDatum(usage[i].retired);
		values[5] = Int64GetDatum(usage[i].nvalues);
		values[6] = Int64GetDatum(usage[i].raw_bytes);
		values[7] = Int64GetDatum(usage[i].stored_bytes);
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	table_close(rel, AccessShareLock);
	return (Datum) 0;
}

/*
 * Restore a dictionary of column attnum of relation relid, for pg_upgrade,
 * with the OID and the state that it had in the old cluster.  pg_upgrade
 * carries a table's files over as they are, and with them the dictionary
 * OID in every value.
 */
void
toast_dictionary_restore(Oid relid, AttrNumber attnum, Oid dictid,
						 bool current, bool retired, bytea *dict)
{
	Relation	rel;

	Assert(IsBinaryUpgrade);

	rel = table_open(relid, AccessExclusiveLock);

	/* As in pg_train_toast_dictionary(), only these can have dictionaries. */
	if (rel->rd_rel->relkind != RELKIND_RELATION &&
		rel->rd_rel->relkind != RELKIND_MATVIEW)
		elog(ERROR, "relation %u cannot have compression dictionaries", relid);

	/*
	 * The column may have been dropped, or switched to another compression
	 * method, since the dictionary was trained.  Its old values use the
	 * dictionary until the table is rewritten, so check only the attnum.
	 */
	if (attnum <= 0 || attnum > RelationGetNumberOfAttributes(rel))
		elog(ERROR, "invalid attribute number %d for relation %u",
			 attnum, relid);
	if (current && retired)
		elog(ERROR, "a retired compression dictionary cannot be current");
	dict_install(rel, attnum, dictid, current, retired, VARDATA_ANY(dict),
				 VARSIZE_ANY_EXHDR(dict));
	table_close(rel, NoLock);
}

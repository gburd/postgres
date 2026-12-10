/*-------------------------------------------------------------------------
 *
 * toast_dictionary.c
 *	  Compression dictionaries for TOAST.
 *
 * A column with compression method zstd_dict or lz4_dict compresses its
 * values with a dictionary trained from the column's own data by
 * pg_train_toast_dictionary() and stored in pg_toast_dictionary.  Such a
 * value can be decompressed only while its dictionary exists, so most of the
 * code here is about knowing when a dictionary may be deleted.
 *
 * What makes that tractable is that a value compressed with a dictionary is
 * stored only in the column that owns the dictionary.  Any other copy is
 * decompressed: heap_fill_tuple() sets HEAP_HASEXTERNAL for a tuple holding
 * such a value and VARATT_HAS_EXTERNAL_REFS() is true for it, so the code
 * that makes TOAST pointers self-contained before they outlive their source
 * does the same for it, and toast_tuple_init() decompresses one that is
 * being stored into a column that does not own its dictionary.  Whether a
 * dictionary is still needed therefore depends only on the values of its
 * column.
 *
 * A dictionary is not used until the transaction that created it has
 * committed, so no value can refer to a dictionary that a rollback removes.
 *
 * Training a new dictionary leaves the previous one readable.  A rewrite of
 * the table recompresses the values that use it, and toast_dictionary_retire()
 * then marks it retired.  The next rewrite or truncation of the table in a
 * later transaction deletes it.  The delay is for the retiring transaction,
 * which may still hold values that it read before the rewrite, in a PL/pgSQL
 * variable for instance.  Other sessions cannot: the rewrite's
 * AccessExclusiveLock waits for every transaction that read the table, and
 * values that outlive their transaction are made self-contained.  This is
 * the same protection that the TOAST data of a rewritten table relies on.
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
#include "catalog/pg_toast_dictionary.h"
#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "executor/tuptable.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/bitmapset.h"
#include "pgstat.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/rls.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/tuplestore.h"

#define NO_ZSTD_SUPPORT() \
	ereport(ERROR, \
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED), \
			 errmsg("compression method %s not supported", "zstd_dict"), \
			 errdetail("This functionality requires the server to be built with %s support.", "zstd")))

#define NO_LZ4_SUPPORT() \
	ereport(ERROR, \
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED), \
			 errmsg("compression method %s not supported", "lz4_dict"), \
			 errdetail("This functionality requires the server to be built with %s support.", "lz4")))

/* Limits on the dictionary size given to pg_train_toast_dictionary() */
#define DICT_MIN_SIZE		256
#define DICT_MAX_SIZE		(1024 * 1024)

/* Limits on the training samples taken from a column */
#define DICT_MAX_SAMPLES	10000
#define DICT_SAMPLE_LIMIT	(128 * 1024)	/* bytes taken from one value */
#define DICT_MIN_SAMPLE		8	/* zstd's trainer ignores shorter ones */

/* zstd recommends samples totalling about 100 times the dictionary size */
#define DICT_SAMPLE_FACTOR	100

/* One output row of pg_toast_dictionary_usage() */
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
 * Each backend keeps the dictionaries it used most recently in the forms the
 * codecs need, since preparing one costs far more than compressing a small
 * value.  There are a few entries so that alternating between dictionaries
 * stays cheap: two dictionary columns in one row, or the old and the new
 * dictionary of a column that was retrained without a rewrite.  An entry
 * holds only the forms needed so far.
 */
#define DICT_CACHE_SIZE 4

/*
 * From lz4 1.10, LZ4_attach_dictionary() is stable API.  It lets
 * compression reuse a stream that LZ4_loadDict() prepared once, instead of
 * hashing the whole dictionary again for every value.
 */
#if defined(USE_LZ4) && LZ4_VERSION_NUMBER >= 11000
#define LZ4_DICT_ATTACH
#endif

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
	bytea	   *lz4dict;		/* the bytes, in CacheMemoryContext, or NULL */
	uint32		lz4hash;		/* lz4_dict_hash() of lz4dict */
#ifdef LZ4_DICT_ATTACH
	LZ4_stream_t *lz4stream;	/* prepared from lz4dict, or NULL */
#endif
#endif
} DictCacheEntry;

static DictCacheEntry dict_cache[DICT_CACHE_SIZE];
static uint64 dict_cache_clock = 0;
#endif

#ifdef USE_ZSTD
static ZSTD_CCtx *dict_cctx = NULL;
static ZSTD_DCtx *dict_dctx = NULL;
#endif
#ifdef USE_LZ4
static LZ4_stream_t *dict_lz4stream = NULL;
#endif


/*
 * The relation owning the dictionaries of rel's columns.  During a table
 * rewrite, rel is the transient heap that stands for the table.
 */
static Oid
dict_owner_relid(Relation rel)
{
	if (OidIsValid(rel->rd_rel->relrewrite))
		return rel->rd_rel->relrewrite;
	return RelationGetRelid(rel);
}

/* Is this compression method one that uses a dictionary? */
static inline bool
dict_method(char cmethod)
{
	return (cmethod == TOAST_ZSTD_DICT_COMPRESSION ||
			cmethod == TOAST_LZ4_DICT_COMPRESSION);
}

/*
 * Does this column compress its values with a dictionary?  Under PLAIN or
 * EXTERNAL storage nothing is compressed, whatever the method.
 */
static inline bool
dict_attr_uses_dict(Form_pg_attribute att)
{
	return (!att->attisdropped && dict_method(att->attcompression) &&
			(att->attstorage == TYPSTORAGE_EXTENDED ||
			 att->attstorage == TYPSTORAGE_MAIN));
}

/* As dict_attr_uses_dict(), for column attnum of relid */
static bool
dict_column_uses_dict(Oid relid, AttrNumber attnum)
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
 * Begin a scan of the dictionaries of relid.attnum, or of all columns of
 * relid if attnum is 0.
 */
static SysScanDesc
dict_beginscan(Relation drel, Oid relid, AttrNumber attnum)
{
	ScanKeyData key[2];

	ScanKeyInit(&key[0], Anum_pg_toast_dictionary_tdrelid,
				BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(relid));
	ScanKeyInit(&key[1], Anum_pg_toast_dictionary_tdattnum,
				BTEqualStrategyNumber, F_INT2EQ, Int16GetDatum(attnum));
	return systable_beginscan(drel, ToastDictionaryRelidAttnumIndexId, true,
							  NULL, attnum != 0 ? 2 : 1, key);
}

/*
 * May the dictionary in tup compress values, and may values compressed with
 * it be stored as they are?  Only a column's current dictionary, once the
 * transaction that created it has committed.  A current row is never
 * updated, so its xmin is that transaction.
 */
static bool
dict_is_usable(HeapTuple tup)
{
	Form_pg_toast_dictionary d = (Form_pg_toast_dictionary) GETSTRUCT(tup);

	Assert(!(d->tdcurrent && d->tdretired));
	return d->tdcurrent &&
		!TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tup->t_data));
}

/*
 * Return the dictionary to compress new values of rel.attnum with, or
 * InvalidOid if the column has no usable one.
 */
Oid
toast_dictionary_current(Relation rel, AttrNumber attnum)
{
	int			natts = RelationGetNumberOfAttributes(rel);
	Relation	drel;
	SysScanDesc scan;
	HeapTuple	tup;
	Oid			result = InvalidOid;
	bool		ours = false;
	MemoryContext oldcxt;

	Assert(attnum >= 1 && attnum <= natts);

	/*
	 * This runs for every value compressed, so the answer is cached in the
	 * relcache entry.  dict_install() invalidates the entry when the answer
	 * changes.
	 */
	if (rel->rd_toastdictoids != NULL &&
		bms_is_member(attnum, rel->rd_toastdictvalid))
		return rel->rd_toastdictoids[attnum - 1];

	drel = table_open(ToastDictionaryRelationId, AccessShareLock);
	scan = dict_beginscan(drel, dict_owner_relid(rel), attnum);
	while (HeapTupleIsValid(tup = systable_getnext(scan)))
	{
		Form_pg_toast_dictionary d = (Form_pg_toast_dictionary) GETSTRUCT(tup);

		if (!d->tdcurrent)
			continue;
		if (dict_is_usable(tup))
			result = d->oid;
		else
			ours = true;
		break;
	}
	systable_endscan(scan);
	table_close(drel, AccessShareLock);

	/*
	 * A dictionary that our own transaction created becomes usable when we
	 * commit, so the answer must not be cached.
	 */
	if (ours)
		return InvalidOid;

	oldcxt = MemoryContextSwitchTo(CacheMemoryContext);
	if (rel->rd_toastdictoids == NULL)
		rel->rd_toastdictoids = palloc0_array(Oid, natts);
	rel->rd_toastdictoids[attnum - 1] = result;
	rel->rd_toastdictvalid = bms_add_member(rel->rd_toastdictvalid, attnum);
	MemoryContextSwitchTo(oldcxt);

	return result;
}

/*
 * Return the OID of the dictionary of a value compressed with one.  value
 * need hold only the first VARHDRSZ_COMPRESSED_DICT bytes of the datum.
 */
Oid
toast_dict_datum_get_id(const varlena *value)
{
	Oid			dictid;

	if (VARSIZE(value) < VARHDRSZ_COMPRESSED_DICT)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg_internal("compressed dictionary data is corrupt")));
	memcpy(&dictid, (const char *) value + VARHDRSZ_COMPRESSED_LONG,
		   sizeof(dictid));
	return dictid;
}

/*
 * May value, which is compressed with a dictionary, be stored as it is into
 * rel.attnum?  Only if the column owns the dictionary, the dictionary is
 * usable, and the column still compresses its values with a dictionary.
 */
bool
toast_dictionary_keep(Relation rel, AttrNumber attnum, const varlena *value)
{
	HeapTuple	tup;
	Form_pg_toast_dictionary d;
	bool		result;

	if (!dict_attr_uses_dict(TupleDescAttr(RelationGetDescr(rel), attnum - 1)))
		return false;

	tup = SearchSysCache1(TOASTDICTOID,
						  ObjectIdGetDatum(toast_dict_datum_get_id(value)));
	if (!HeapTupleIsValid(tup))
		return false;
	d = (Form_pg_toast_dictionary) GETSTRUCT(tup);
	result = (d->tdrelid == dict_owner_relid(rel) && d->tdattnum == attnum &&
			  dict_is_usable(tup));
	ReleaseSysCache(tup);
	return result;
}

#if defined(USE_ZSTD) || defined(USE_LZ4)
/*
 * Free what a cache entry holds, and mark it unused.
 */
static void
dict_cache_clear(DictCacheEntry *entry)
{
#ifdef USE_ZSTD
	ZSTD_freeCDict(entry->cdict);
	ZSTD_freeDDict(entry->ddict);
#endif
#ifdef USE_LZ4
#ifdef LZ4_DICT_ATTACH
	if (entry->lz4stream)
		pfree(entry->lz4stream);
#endif
	if (entry->lz4dict)
		pfree(entry->lz4dict);
#endif
	memset(entry, 0, sizeof(DictCacheEntry));
}

/*
 * Syscache invalidation callback for pg_toast_dictionary.  It cannot read
 * the catalogs, so it finds the entries to drop by the hash value saved with
 * them; zero means all.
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
 * Return a copy of the bytes of a dictionary.
 */
static bytea *
dict_fetch(Oid dictid)
{
	static bool registered = false;
	HeapTuple	tup;
	bytea	   *result;

	if (!registered)
	{
		CacheRegisterSyscacheCallback(TOASTDICTOID, dict_cache_invalidate,
									  (Datum) 0);
		registered = true;
	}

	tup = SearchSysCache1(TOASTDICTOID, ObjectIdGetDatum(dictid));
	if (!HeapTupleIsValid(tup))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("compression dictionary %u does not exist", dictid)));
	result = DatumGetByteaPCopy(SysCacheGetAttrNotNull(TOASTDICTOID, tup,
													   Anum_pg_toast_dictionary_tddict));
	ReleaseSysCache(tup);
	return result;
}

/*
 * Return the cache entry of dictid, or NULL if there is none.  If assign is
 * true and there is none, empty the least recently used entry and give it to
 * dictid instead.
 *
 * NB: dict_fetch() can process invalidations, which empty entries, so assign
 * an entry only after fetching what goes into it.
 */
static DictCacheEntry *
dict_cache_entry(Oid dictid, bool assign)
{
	DictCacheEntry *victim = &dict_cache[0];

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

	dict_cache_clear(victim);
	victim->dictid = dictid;
	victim->hashvalue = GetSysCacheHashValue1(TOASTDICTOID,
											  ObjectIdGetDatum(dictid));
	victim->lastused = ++dict_cache_clock;
	return victim;
}
#endif

#ifdef USE_ZSTD

/*
 * Return dictid in the digested form used to compress, digesting it if it is
 * not cached yet.  Also makes sure dict_cctx exists.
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

		entry = dict_cache_entry(dictid, true);
		entry->cdict = ZSTD_createCDict(VARDATA_ANY(dict),
										VARSIZE_ANY_EXHDR(dict),
										ZSTD_CLEVEL_DEFAULT);
		pfree(dict);
		if (entry->cdict == NULL)
			elog(ERROR, "could not load compression dictionary %u", dictid);
	}
	if (dict_cctx == NULL && (dict_cctx = ZSTD_createCCtx()) == NULL)
		elog(ERROR, "could not create zstd compression context");
	return entry->cdict;
}

/*
 * Likewise for decompression, and dict_dctx.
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
	if (dict_dctx == NULL && (dict_dctx = ZSTD_createDCtx()) == NULL)
		elog(ERROR, "could not create zstd decompression context");
	return entry->ddict;
}
#endif							/* USE_ZSTD */

#ifdef USE_LZ4
/*
 * Hash of a dictionary's bytes.  Hash indexes store hash_bytes() results,
 * and pg_upgrade keeps them, so its results do not change across releases.
 */
static uint32
lz4_dict_hash(const bytea *dict)
{
	return hash_bytes((const unsigned char *) VARDATA_ANY(dict),
					  VARSIZE_ANY_EXHDR(dict));
}

/*
 * Return the cache entry of dictid with its bytes loaded.
 */
static DictCacheEntry *
lz4_dict_get(Oid dictid)
{
	DictCacheEntry *entry = dict_cache_entry(dictid, false);

	if (entry != NULL && entry->lz4dict != NULL)
		pgstat_count_toast_dict_cache_hits();
	else
	{
		bytea	   *dict = dict_fetch(dictid);
		bytea	   *copy;

		pgstat_count_toast_dict_cache_misses();

		copy = MemoryContextAlloc(CacheMemoryContext, VARSIZE(dict));
		memcpy(copy, dict, VARSIZE(dict));
		pfree(dict);
		entry = dict_cache_entry(dictid, true);
		entry->lz4dict = copy;
		entry->lz4hash = lz4_dict_hash(copy);
	}
	return entry;
}

/*
 * Make the backend's lz4 stream ready to compress one value with the
 * dictionary of entry.
 */
static LZ4_stream_t *
lz4_dict_prepare_stream(DictCacheEntry *entry)
{
	if (dict_lz4stream == NULL && (dict_lz4stream = LZ4_createStream()) == NULL)
		elog(ERROR, "could not create lz4 compression stream");

#ifdef LZ4_DICT_ATTACH
	if (entry->lz4stream == NULL)
	{
		LZ4_stream_t *ds;

		ds = LZ4_initStream(MemoryContextAlloc(CacheMemoryContext,
											   sizeof(LZ4_stream_t)),
							sizeof(LZ4_stream_t));
		if (ds == NULL)
			elog(ERROR, "could not initialize lz4 dictionary stream");
		/* The prepared stream points into entry->lz4dict. */
		LZ4_loadDict(ds, VARDATA_ANY(entry->lz4dict),
					 VARSIZE_ANY_EXHDR(entry->lz4dict));
		entry->lz4stream = ds;
	}
	LZ4_resetStream_fast(dict_lz4stream);
	LZ4_attach_dictionary(dict_lz4stream, entry->lz4stream);
#else
	LZ4_loadDict(dict_lz4stream, VARDATA_ANY(entry->lz4dict),
				 VARSIZE_ANY_EXHDR(entry->lz4dict));
#endif
	return dict_lz4stream;
}
#endif							/* USE_LZ4 */

/*
 * Compress a varlena with a dictionary.  Returns NULL if it did not get
 * smaller.  The caller fills in va_tcinfo and the method byte of the result.
 */
varlena *
zstd_dict_compress_datum(const varlena *value, Oid dictid)
{
#ifndef USE_ZSTD
	NO_ZSTD_SUPPORT();
	return NULL;				/* keep compiler quiet */
#else
	int32		valsize = VARSIZE_ANY_EXHDR(value);
	size_t		max_size = ZSTD_compressBound(valsize);
	ZSTD_CDict *cdict;
	varlena    *tmp;
	size_t		len;

	if (ZSTD_isError(max_size) || !AllocSizeIsValid(max_size))
		elog(ERROR, "toast object size is too big");
	cdict = dict_get_cdict(dictid);
	tmp = (varlena *) palloc(max_size + VARHDRSZ_COMPRESSED_DICT);
	len = ZSTD_compress_usingCDict(dict_cctx,
								   (char *) tmp + VARHDRSZ_COMPRESSED_DICT,
								   max_size, VARDATA_ANY(value), valsize,
								   cdict);
	if (ZSTD_isError(len))
		elog(ERROR, "zstd compression failed: %s", ZSTD_getErrorName(len));
	if (len > (size_t) valsize)
	{
		pfree(tmp);
		return NULL;
	}
	memcpy((char *) tmp + VARHDRSZ_COMPRESSED_LONG, &dictid, sizeof(dictid));
	SET_VARSIZE_COMPRESSED(tmp, len + VARHDRSZ_COMPRESSED_DICT);
	return tmp;
#endif
}

/*
 * Decompress a varlena that was compressed with a dictionary.
 */
varlena *
zstd_dict_decompress_datum(const varlena *value)
{
#ifndef USE_ZSTD
	NO_ZSTD_SUPPORT();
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

	/* This checks that the datum is long enough for our header. */
	dictid = toast_dict_datum_get_id(value);

	extsize = VARDATA_COMPRESSED_GET_EXTSIZE(value);
	frame = (const char *) value + VARHDRSZ_COMPRESSED_DICT;
	framelen = VARSIZE(value) - VARHDRSZ_COMPRESSED_DICT;
	ddict = dict_get_ddict(dictid);

	/*
	 * Our frames always carry the dictionary's ID, since training refuses a
	 * dictionary without one.  Check it ourselves: zstd would decode a frame
	 * without an ID with any dictionary, and would report a mismatch only as
	 * corrupt data.
	 */
	frame_dictid = ZSTD_getDictID_fromFrame(frame, framelen);
	if (frame_dictid == 0 || frame_dictid != ZSTD_getDictID_fromDDict(ddict))
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("compressed value does not match compression dictionary %u",
						dictid)));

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
 * Compress a varlena with a dictionary, using lz4.  Like
 * zstd_dict_compress_datum(), but the result also holds the hash of the
 * dictionary after its OID.
 */
varlena *
lz4_dict_compress_datum(const varlena *value, Oid dictid)
{
#ifndef USE_LZ4
	NO_LZ4_SUPPORT();
	return NULL;				/* keep compiler quiet */
#else
	int32		valsize = VARSIZE_ANY_EXHDR(value);
	int32		max_size = LZ4_compressBound(valsize);
	DictCacheEntry *entry;
	LZ4_stream_t *stream;
	varlena    *tmp;
	int32		len;

	/* LZ4_compressBound() returns 0 for input it cannot handle */
	if (max_size <= 0 || !AllocSizeIsValid(max_size))
		elog(ERROR, "toast object size is too big");
	entry = lz4_dict_get(dictid);
	stream = lz4_dict_prepare_stream(entry);

	tmp = (varlena *) palloc(max_size + VARHDRSZ_COMPRESSED_LZ4_DICT);
	len = LZ4_compress_fast_continue(stream, VARDATA_ANY(value),
									 (char *) tmp + VARHDRSZ_COMPRESSED_LZ4_DICT,
									 valsize, max_size, 1);
	if (len <= 0)
		elog(ERROR, "lz4 compression failed");
	if (len > valsize)
	{
		pfree(tmp);
		return NULL;
	}
	memcpy((char *) tmp + VARHDRSZ_COMPRESSED_LONG, &dictid, sizeof(dictid));
	memcpy((char *) tmp + VARHDRSZ_COMPRESSED_DICT, &entry->lz4hash,
		   sizeof(entry->lz4hash));
	SET_VARSIZE_COMPRESSED(tmp, len + VARHDRSZ_COMPRESSED_LZ4_DICT);
	return tmp;
#endif
}

/*
 * Decompress a varlena that was compressed with a dictionary, using lz4.
 */
varlena *
lz4_dict_decompress_datum(const varlena *value)
{
#ifndef USE_LZ4
	NO_LZ4_SUPPORT();
	return NULL;				/* keep compiler quiet */
#else
	Oid			dictid;
	uint32		extsize;
	uint32		value_hash;
	DictCacheEntry *entry;
	varlena    *result;
	int32		rawsize;

	dictid = toast_dict_datum_get_id(value);
	if (VARSIZE(value) < VARHDRSZ_COMPRESSED_LZ4_DICT)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg_internal("compressed dictionary data is corrupt")));
	extsize = VARDATA_COMPRESSED_GET_EXTSIZE(value);
	entry = lz4_dict_get(dictid);

	/* lz4 would decode with the wrong dictionary without complaint. */
	memcpy(&value_hash, (const char *) value + VARHDRSZ_COMPRESSED_DICT,
		   sizeof(value_hash));
	if (value_hash != entry->lz4hash)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("compressed value does not match compression dictionary %u",
						dictid)));

	Assert(AllocSizeIsValid(extsize));	/* VARLENA_EXTSIZE_MASK ensures it */
	result = (varlena *) palloc(extsize + VARHDRSZ);
	rawsize = LZ4_decompress_safe_usingDict((const char *) value + VARHDRSZ_COMPRESSED_LZ4_DICT,
											VARDATA(result),
											VARSIZE(value) - VARHDRSZ_COMPRESSED_LZ4_DICT,
											extsize,
											VARDATA_ANY(entry->lz4dict),
											VARSIZE_ANY_EXHDR(entry->lz4dict));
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
 * Delete the dictionaries of a relation that is being dropped.
 */
void
RemoveToastDictionaries(Oid relid)
{
	Relation	drel;
	SysScanDesc scan;
	HeapTuple	tup;

	drel = table_open(ToastDictionaryRelationId, RowExclusiveLock);
	scan = dict_beginscan(drel, relid, 0);
	while (HeapTupleIsValid(tup = systable_getnext(scan)))
		CatalogTupleDelete(drel, &tup->t_self);
	systable_endscan(scan);
	table_close(drel, RowExclusiveLock);
}

/*
 * Retire the dictionaries of relid that no stored value uses any more, and
 * delete those that were retired earlier.  Call this after every value of
 * the relation has been rewritten or removed, holding AccessExclusiveLock.
 */
void
toast_dictionary_retire(Oid relid)
{
	Relation	drel;
	SysScanDesc scan;
	HeapTuple	tup;
	int			nretired = 0;
	int			ndeleted = 0;

	drel = table_open(ToastDictionaryRelationId, RowExclusiveLock);
	scan = dict_beginscan(drel, relid, 0);
	while (HeapTupleIsValid(tup = systable_getnext(scan)))
	{
		Form_pg_toast_dictionary d = (Form_pg_toast_dictionary) GETSTRUCT(tup);

		if (d->tdretired)
		{
			/*
			 * Keep a dictionary that our own transaction retired, since we
			 * may still hold values compressed with it.  A retired row is
			 * never updated, so its xmin is the transaction that retired it.
			 */
			if (!TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetXmin(tup->t_data)))
			{
				CatalogTupleDelete(drel, &tup->t_self);
				pgstat_count_toast_dict_dicts_deleted();
				ndeleted++;
			}
		}
		else if (!d->tdcurrent || !dict_column_uses_dict(relid, d->tdattnum))
		{
			HeapTuple	newtup = heap_copytuple(tup);
			Form_pg_toast_dictionary newd;

			/*
			 * The rewrite recompressed the values of a non-current
			 * dictionary, and decompressed those of a column that no longer
			 * uses dictionaries.
			 */
			newd = (Form_pg_toast_dictionary) GETSTRUCT(newtup);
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
 * Insert a dictionary for rel.attnum and return its OID.  If current is
 * true, it replaces the column's current dictionary.  dictid is chosen here
 * unless one is given, as it is in binary upgrade.
 */
static Oid
dict_install(Relation rel, AttrNumber attnum, Oid dictid, bool current,
			 bool retired, const void *dict, size_t dictlen)
{
	Relation	drel;
	SysScanDesc scan;
	HeapTuple	tup;
	Datum		values[Natts_pg_toast_dictionary];
	bool		nulls[Natts_pg_toast_dictionary] = {0};
	bytea	   *dictval;

	drel = table_open(ToastDictionaryRelationId, RowExclusiveLock);

	if (current)
	{
		scan = dict_beginscan(drel, RelationGetRelid(rel), attnum);
		while (HeapTupleIsValid(tup = systable_getnext(scan)))
		{
			HeapTuple	newtup;

			if (!((Form_pg_toast_dictionary) GETSTRUCT(tup))->tdcurrent)
				continue;
			newtup = heap_copytuple(tup);
			((Form_pg_toast_dictionary) GETSTRUCT(newtup))->tdcurrent = false;
			CatalogTupleUpdate(drel, &newtup->t_self, newtup);
			heap_freetuple(newtup);
			break;
		}
		systable_endscan(scan);
	}

	if (!OidIsValid(dictid))
		dictid = GetNewOidWithIndex(drel, ToastDictionaryOidIndexId,
									Anum_pg_toast_dictionary_oid);
	dictval = (bytea *) palloc(dictlen + VARHDRSZ);
	SET_VARSIZE(dictval, dictlen + VARHDRSZ);
	memcpy(VARDATA(dictval), dict, dictlen);

	values[Anum_pg_toast_dictionary_oid - 1] = ObjectIdGetDatum(dictid);
	values[Anum_pg_toast_dictionary_tdrelid - 1] =
		ObjectIdGetDatum(RelationGetRelid(rel));
	values[Anum_pg_toast_dictionary_tdattnum - 1] = Int16GetDatum(attnum);
	values[Anum_pg_toast_dictionary_tdcurrent - 1] = BoolGetDatum(current);
	values[Anum_pg_toast_dictionary_tdretired - 1] = BoolGetDatum(retired);
	values[Anum_pg_toast_dictionary_tddict - 1] = PointerGetDatum(dictval);
	tup = heap_form_tuple(RelationGetDescr(drel), values, nulls);
	CatalogTupleInsert(drel, tup);
	heap_freetuple(tup);
	table_close(drel, RowExclusiveLock);

	/* Make toast_dictionary_current() look the column up again. */
	CacheInvalidateRelcache(rel);

	CommandCounterIncrement();

	return dictid;
}

#ifdef USE_ZSTD
/*
 * Training reads a sample of the column, as ANALYZE does, so it requires
 * what ANALYZE requires (see vacuum_is_permitted_for_relation()): the
 * MAINTAIN privilege on the table, or ownership of the database.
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
 * Check that a dictionary can be trained for column colname of rel, and
 * return its attnum.
 */
static AttrNumber
dict_check_column(Relation rel, const char *colname)
{
	AttrNumber	attnum;
	Form_pg_attribute att;

	if (IsCatalogRelation(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot use compression dictionaries on a system catalog")));
	if (RELATION_IS_OTHER_TEMP(rel))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot use compression dictionaries on temporary tables of other sessions")));

	attnum = get_attnum(RelationGetRelid(rel), colname);
	if (attnum <= 0)
		ereport(ERROR,
				(errcode(ERRCODE_UNDEFINED_COLUMN),
				 errmsg("column \"%s\" of relation \"%s\" does not exist",
						colname, RelationGetRelationName(rel))));
	att = TupleDescAttr(RelationGetDescr(rel), attnum - 1);
	if (!dict_method(att->attcompression))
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
 * Collect samples to train a dictionary of dict_size bytes from the values
 * of rel.attnum.  The samples are appended to *samples and their lengths
 * stored in sizes[], which must have room for DICT_MAX_SAMPLES entries.
 * Returns the number of samples.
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
		d = slot_getattr(slot, attnum, &isnull);
		if (isnull)
			continue;
		v = detoast_attr_slice((varlena *) DatumGetPointer(d), 0, valuelimit);
		len = VARSIZE_ANY_EXHDR(v);
		if (samples->len + len > budget)
		{
			pfree(v);
			break;
		}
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
#endif							/* USE_ZSTD */

/*
 * pg_train_toast_dictionary(rel regclass, col name, dict_size int4)
 *
 * Train a dictionary of at most dict_size bytes from the values of a column
 * and make it the column's current dictionary.  Values compressed with the
 * previous one stay readable until a rewrite of the table retires it.
 * Returns the new dictionary's OID, or NULL if zstd could not train one from
 * the values found.  lz4_dict columns use dictionaries trained by zstd too.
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
	void	   *dictbuf;
	size_t		dictlen = 0;
	Oid			dictid = InvalidOid;

	if (dict_size < DICT_MIN_SIZE || dict_size > DICT_MAX_SIZE)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("dictionary size must be between %d and %d bytes",
						DICT_MIN_SIZE, DICT_MAX_SIZE)));

	PreventCommandDuringRecovery("pg_train_toast_dictionary()");

	/*
	 * Check the relation kind and the privilege before taking the lock, as
	 * VACUUM and ANALYZE do, so that calling this without the privilege does
	 * not block maintenance of the table.  The privilege is checked again
	 * once the lock is held, in case it changed meanwhile.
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
	dict_check_privilege(relid, rel->rd_rel);
	attnum = dict_check_column(rel, colname);

	/* The samples can take about 100 MB, so give them a context to free. */
	workcxt = AllocSetContextCreate(CurrentMemoryContext,
									"pg_train_toast_dictionary",
									ALLOCSET_DEFAULT_SIZES);
	oldcxt = MemoryContextSwitchTo(workcxt);

	initStringInfo(&samples);
	sizes = palloc_array(size_t, DICT_MAX_SAMPLES);
	nsamples = dict_collect_samples(rel, attnum, dict_size, &samples, sizes);

	dictbuf = palloc(dict_size);
	if (nsamples > 0)
		dictlen = ZDICT_trainFromBuffer(dictbuf, dict_size, samples.data,
										sizes, nsamples);
	if (nsamples == 0 || ZDICT_isError(dictlen))
		ereport(NOTICE,
				(errmsg("could not train a compression dictionary for column \"%s\" from %d values",
						colname, nsamples)));
	else
	{
		/* zstd_dict_decompress_datum() relies on the dictionary's ID */
		if (ZSTD_getDictID_fromDict(dictbuf, dictlen) == 0)
			elog(ERROR, "trained compression dictionary has no dictionary ID");
		dictid = dict_install(rel, attnum, InvalidOid, true, false,
							  dictbuf, dictlen);
		pgstat_count_toast_dict_dicts_trained();
	}

	MemoryContextSwitchTo(oldcxt);
	MemoryContextDelete(workcxt);
	table_close(rel, NoLock);

	if (!OidIsValid(dictid))
		PG_RETURN_NULL();
	PG_RETURN_OID(dictid);
#endif
}

/*
 * Add to usage[] the number and the sizes of the values of rel that are
 * compressed with each of its nusage dictionaries.  dictatts holds the
 * columns that have dictionaries.
 */
static void
dict_count_values(Relation rel, DictUsage *usage, int nusage,
				  Bitmapset *dictatts)
{
	TableScanDesc scan;
	TupleTableSlot *slot;
	MemoryContext tmpcxt;
	MemoryContext oldcxt;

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
 * value uses are listed too.  Reads every row, but decompresses nothing.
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

	drel = table_open(ToastDictionaryRelationId, AccessShareLock);
	scan = dict_beginscan(drel, relid, 0);
	while (HeapTupleIsValid(tup = systable_getnext(scan)))
	{
		Form_pg_toast_dictionary d = (Form_pg_toast_dictionary) GETSTRUCT(tup);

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

	if (nusage > 0)
		dict_count_values(rel, usage, nusage, dictatts);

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
 * binary_upgrade_add_toast_dictionary(rel regclass, attnum int2, dictid oid,
 *									   current bool, retired bool, dict bytea)
 *
 * pg_upgrade copies the heap files, and with them the dictionary OIDs in
 * every value, so dictionaries are restored with their OIDs.
 */
Datum
binary_upgrade_add_toast_dictionary(PG_FUNCTION_ARGS)
{
	Oid			relid = PG_GETARG_OID(0);
	AttrNumber	attnum = PG_GETARG_INT16(1);
	Oid			dictid = PG_GETARG_OID(2);
	bool		current = PG_GETARG_BOOL(3);
	bool		retired = PG_GETARG_BOOL(4);
	bytea	   *dict = PG_GETARG_BYTEA_PP(5);
	Relation	rel;

	if (!IsBinaryUpgrade)
		ereport(ERROR,
				(errcode(ERRCODE_CANT_CHANGE_RUNTIME_PARAM),
				 errmsg("function can only be called when server is in binary upgrade mode")));

	/*
	 * dict_check_column() would reject a column that has been dropped or
	 * switched to another method since, but its old values still use these
	 * dictionaries until the table is rewritten.
	 */
	rel = table_open(relid, AccessExclusiveLock);
	if (attnum <= 0 || attnum > RelationGetNumberOfAttributes(rel))
		elog(ERROR, "invalid attribute number %d for relation %u",
			 attnum, relid);
	if (current && retired)
		elog(ERROR, "a retired compression dictionary cannot be current");
	dict_install(rel, attnum, dictid, current, retired, VARDATA_ANY(dict),
				 VARSIZE_ANY_EXHDR(dict));
	table_close(rel, NoLock);

	PG_RETURN_VOID();
}

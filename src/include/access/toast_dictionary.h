/*-------------------------------------------------------------------------
 *
 * toast_dictionary.h
 *	  Compression dictionaries for TOAST.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * src/include/access/toast_dictionary.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef TOAST_DICTIONARY_H
#define TOAST_DICTIONARY_H

#include "access/htup.h"
#include "nodes/pg_list.h"
#include "utils/relcache.h"
#include "varatt.h"

/*
 * A value compressed with a dictionary has the long form of the compressed
 * header, followed by the OID of its dictionary.  An lz4 block, unlike a
 * zstd frame, carries nothing that identifies its dictionary, so an lz4_dict
 * value has the CRC-32C of its dictionary next.  The compressed data
 * follows:
 *
 *	 zstd_dict: va_header | va_tcinfo | va_cmid | dictid | data
 *	 lz4_dict:  va_header | va_tcinfo | va_cmid | dictid | crc | data
 */
#define VARHDRSZ_COMPRESSED_DICT	(VARHDRSZ_COMPRESSED_LONG + sizeof(Oid))
#define VARHDRSZ_COMPRESSED_LZ4_DICT	(VARHDRSZ_COMPRESSED_DICT + sizeof(uint32))

extern Oid	toast_dictionary_current(Relation rel, AttrNumber attnum);
extern bool toast_dictionary_can_keep(Relation rel, AttrNumber attnum,
									  const varlena *value);
extern Oid	toast_inline_dictionary_id(const varlena *value);

extern varlena *zstd_dict_compress_datum(const varlena *value, Oid dictid);
extern varlena *zstd_dict_decompress_datum(const varlena *value);
extern varlena *lz4_dict_compress_datum(const varlena *value, Oid dictid);
extern varlena *lz4_dict_decompress_datum(const varlena *value);

extern void RemoveToastDictionaries(Oid relid);
extern void toast_dictionary_prune(Oid relid);
extern void toast_dictionary_evolve(Relation rel, List *va_cols,
									HeapTuple *rows, int numrows, int elevel);
extern void toast_dictionary_restore(Oid relid, AttrNumber attnum, Oid dictid,
									 bool current, bool retired, bytea *dict);

#endif							/* TOAST_DICTIONARY_H */

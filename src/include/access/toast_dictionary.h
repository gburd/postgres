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

#include "utils/relcache.h"
#include "varatt.h"

/*
 * A value compressed with a dictionary has the long form of the compressed
 * header, then the OID of its dictionary, then the compressed data:
 *
 *	 va_header | va_tcinfo | va_cmid | dictid (4 bytes) | compressed data
 *
 * An lz4 block, unlike a zstd frame, does not record which dictionary it was
 * compressed with, so an lz4_dict value also stores a hash of its
 * dictionary's bytes after the OID, which decompression checks.
 */
#define VARHDRSZ_COMPRESSED_DICT	(VARHDRSZ_COMPRESSED_LONG + sizeof(Oid))
#define VARHDRSZ_COMPRESSED_LZ4_DICT	(VARHDRSZ_COMPRESSED_DICT + sizeof(uint32))

extern Oid	toast_dictionary_current(Relation rel, AttrNumber attnum);
extern bool toast_dictionary_keep(Relation rel, AttrNumber attnum,
								  const varlena *value);
extern Oid	toast_dict_datum_get_id(const varlena *value);

extern varlena *zstd_dict_compress_datum(const varlena *value, Oid dictid);
extern varlena *zstd_dict_decompress_datum(const varlena *value);
extern varlena *lz4_dict_compress_datum(const varlena *value, Oid dictid);
extern varlena *lz4_dict_decompress_datum(const varlena *value);

extern void RemoveToastDictionaries(Oid relid);
extern void toast_dictionary_retire(Oid relid);

#endif							/* TOAST_DICTIONARY_H */

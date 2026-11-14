/*-------------------------------------------------------------------------
 *
 * matview_ivm_maintain.c
 *	  applying captured base-table changes to incrementally maintained
 *	  materialized views at commit
 *
 * At commit, for each base table this transaction changed, every
 * incrementally maintained view over it is brought up to date before the
 * commit record is written.  Grouped count(*) views with an owned key index
 * apply signed count deltas to the latest locked group rows, without reading
 * the base table.  Other views are maintained by recomputing only the groups
 * the transaction touched: maintenance collects the
 * distinct group keys of the captured rows that pass the view's WHERE
 * clause, deletes the view's rows for those keys, and inserts the rows the
 * view's query now produces for them.  A table changed outside the
 * executor (TRUNCATE) gets its views recomputed entirely.
 *
 * The keys without NULLs are handed to the planner as a named tuplestore,
 * the same mechanism trigger transition tables use, and joined to the
 * view's query and to the view, so each view costs one recompute query and
 * one lookup query however many groups changed, and the planner can use
 * the base table's and the view's indexes.  Keys with a NULL can't be
 * joined with equality; each gets its own pair of queries using IS NULL.
 *
 * Recomputing reads the base table, so concurrent maintainers of one view
 * must be ordered: each takes ExclusiveLock on the view, held until its
 * commit is visible, and reads with a snapshot taken after the lock.  Count
 * deltas instead use RowExclusiveLock and key-ordered row locks.  SERIALIZABLE,
 * TRUNCATE, and additional unique indexes retain recomputation.  Plain readers
 * of the view are not blocked.
 *
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/commands/matview_ivm_maintain.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/htup_details.h"
#include "access/sysattr.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "catalog/pg_am.h"
#include "catalog/pg_index.h"
#include "catalog/pg_matview_ivm.h"
#include "catalog/pg_type.h"
#include "commands/defrem.h"
#include "commands/matview.h"
#include "commands/matview_ivm.h"
#include "common/hashfn.h"
#include "common/int.h"
#include "executor/executor.h"
#include "executor/tstoreReceiver.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "parser/parse_node.h"
#include "parser/parse_oper.h"
#include "parser/parse_relation.h"
#include "rewrite/rewriteHandler.h"
#include "rewrite/rewriteManip.h"
#include "storage/lmgr.h"
#include "storage/procarray.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgroids.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "utils/injection_point.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/queryenvironment.h"
#include "utils/rel.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/tuplesort.h"
#include "utils/tuplestore.h"


/* one group key: values of the view's grouping columns */
typedef struct IvmGroupKey
{
	Datum	   *values;
	bool	   *isnull;
} IvmGroupKey;

/* the group keys with one hash value; nearly always a single key */
typedef struct IvmKeyBucket
{
	uint32		hash;			/* hash key; must be first */
	List	   *keys;			/* list of IvmGroupKey * */
} IvmKeyBucket;

/* what one view needs from the commit pass */
typedef struct IvmViewWork
{
	Oid			viewoid;
	IvmProgram *program;
	bool		recompute;		/* recompute all of it */
	IvmCapturedTable *captured;
	List	   *keys;			/* list of IvmGroupKey *, without duplicates */
	HTAB	   *keyhash;		/* IvmKeyBucket by key hash, for deduplication */
} IvmViewWork;

/* the name the planner and executor know the key tuplestore by */
#define IVM_KEYS_ENR_NAME	"pg_ivm_keys"


static IvmProgram *load_program(Oid viewoid);
static void collect_keys(IvmViewWork *work, Relation baserel,
						 Tuplestorestate *rows);
static void maintain_view(IvmViewWork *work);
static void maintain_count(Relation viewrel, IvmViewWork *work, Oid keyindex);
static Oid	count_key_index(Oid viewoid);
static void maintain_state(Relation viewrel, IvmViewWork *work, Oid keyindex);
static Tuplestorestate *state_population(Relation viewrel, IvmProgram *program,
										 Query *query, QueryEnvironment *env);


/*
 * Read the stored maintenance program of a view.
 */
static IvmProgram *
load_program(Oid viewoid)
{
	HeapTuple	tuple;
	Datum		datum;
	char	   *str;
	IvmProgram *program;

	tuple = SearchSysCache1(MATVIEWIVMRELID, ObjectIdGetDatum(viewoid));
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "cache lookup failed for incremental view %u", viewoid);
	datum = SysCacheGetAttrNotNull(MATVIEWIVMRELID, tuple,
								   Anum_pg_matview_ivm_ivmprogram);
	str = TextDatumGetCString(datum);
	program = castNode(IvmProgram, stringToNode(str));
	pfree(str);
	ReleaseSysCache(tuple);

	return program;
}

/*
 * Are two group keys equal?  Group key types have image equality (the
 * compiler checked their opclass), so compare bytes.
 */
static bool
keys_equal(IvmGroupKey *a, IvmGroupKey *b, TupleDesc desc, List *groupcols)
{
	int			i = 0;
	ListCell   *lc;

	foreach(lc, groupcols)
	{
		Form_pg_attribute att = TupleDescAttr(desc, lfirst_int(lc) - 1);

		if (a->isnull[i] != b->isnull[i])
			return false;
		if (!a->isnull[i] &&
			!datum_image_eq(a->values[i], b->values[i],
							att->attbyval, att->attlen))
			return false;
		i++;
	}
	return true;
}

/*
 * Hash a group key, consistently with keys_equal().
 */
static uint32
key_hash(IvmGroupKey *key, TupleDesc desc, List *groupcols)
{
	uint32		hash = 0;
	int			i = 0;
	ListCell   *lc;

	foreach(lc, groupcols)
	{
		Form_pg_attribute att = TupleDescAttr(desc, lfirst_int(lc) - 1);
		uint32		h = 0;

		if (!key->isnull[i])
			h = datum_image_hash(key->values[i], att->attbyval, att->attlen);
		hash = hash_combine(hash, h);
		i++;
	}
	return hash;
}

/*
 * Add one group key to work->keys unless an equal key is already there.
 * Takes ownership of key.
 */
static void
add_key(IvmViewWork *work, IvmGroupKey *key, TupleDesc desc)
{
	List	   *groupcols = work->program->groupcols;
	uint32		hash = key_hash(key, desc, groupcols);
	IvmKeyBucket *bucket;
	bool		found;
	ListCell   *lc;

	if (work->keyhash == NULL)
	{
		HASHCTL		ctl;

		ctl.keysize = sizeof(uint32);
		ctl.entrysize = sizeof(IvmKeyBucket);
		ctl.hcxt = CurrentMemoryContext;
		work->keyhash = hash_create("incremental view group keys", 256, &ctl,
									HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}

	bucket = hash_search(work->keyhash, &hash, HASH_ENTER, &found);
	if (!found)
		bucket->keys = NIL;
	foreach(lc, bucket->keys)
	{
		if (keys_equal(lfirst(lc), key, desc, groupcols))
			return;
	}
	bucket->keys = lappend(bucket->keys, key);
	work->keys = lappend(work->keys, key);
}

/*
 * Add the group keys of the captured rows that pass the view's WHERE
 * clause to work->keys.
 */
static void
collect_keys(IvmViewWork *work, Relation baserel, Tuplestorestate *rows)
{
	TupleDesc	desc = RelationGetDescr(baserel);
	List	   *groupcols = work->program->groupcols;
	int			nkeys = list_length(groupcols);
	TupleTableSlot *slot;
	EState	   *estate;
	ExprContext *econtext;
	ExprState  *qual = NULL;

	if (rows == NULL)
		return;

	estate = CreateExecutorState();
	econtext = GetPerTupleExprContext(estate);
	if (work->program->qual)
		qual = ExecPrepareQual(make_ands_implicit((Expr *) work->program->qual),
							   estate);
	slot = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);

	tuplestore_rescan(rows);
	while (tuplestore_gettupleslot(rows, true, false, slot))
	{
		IvmGroupKey *key;
		ListCell   *lc;
		int			i = 0;

		CHECK_FOR_INTERRUPTS();

		/* rows the WHERE clause filters out do not touch the view */
		if (qual)
		{
			econtext->ecxt_scantuple = slot;
			if (!ExecQual(qual, econtext))
			{
				ResetExprContext(econtext);
				continue;
			}
			ResetExprContext(econtext);
		}

		/* a view without GROUP BY has one group, with the empty key */
		key = palloc_object(IvmGroupKey);
		key->values = palloc_array(Datum, Max(nkeys, 1));
		key->isnull = palloc_array(bool, Max(nkeys, 1));
		slot_getallattrs(slot);
		foreach(lc, groupcols)
		{
			AttrNumber	attno = lfirst_int(lc);
			Form_pg_attribute att = TupleDescAttr(desc, attno - 1);

			key->isnull[i] = slot->tts_isnull[attno - 1];
			key->values[i] = key->isnull[i] ? (Datum) 0 :
				datumCopy(slot->tts_values[attno - 1], att->attbyval,
						  att->attlen);
			i++;
		}
		add_key(work, key, desc);
	}

	ExecDropSingleTupleTableSlot(slot);
	FreeExecutorState(estate);
}

/*
 * Does a group key have a NULL in it?
 */
static bool
key_has_null(IvmGroupKey *key, int nkeys)
{
	for (int i = 0; i < nkeys; i++)
		if (key->isnull[i])
			return true;
	return false;
}

/*
 * Build the named tuplestore holding the keys without NULLs, one row per
 * key with one column per grouping column, and register it in a new query
 * environment.  Returns NULL if there are no such keys.
 */
static QueryEnvironment *
make_key_env(IvmViewWork *work, TupleDesc basedesc)
{
	List	   *groupcols = work->program->groupcols;
	int			nkeys = list_length(groupcols);
	TupleDesc	keydesc;
	Tuplestorestate *store;
	EphemeralNamedRelation enr;
	QueryEnvironment *env;
	double		ntuples = 0;
	int			i = 0;
	ListCell   *lc;

	keydesc = CreateTemplateTupleDesc(nkeys);
	foreach(lc, groupcols)
	{
		Form_pg_attribute att = TupleDescAttr(basedesc, lfirst_int(lc) - 1);

		TupleDescInitEntry(keydesc, ++i, NameStr(att->attname),
						   att->atttypid, att->atttypmod, 0);
		TupleDescInitEntryCollation(keydesc, i, att->attcollation);
	}
	TupleDescFinalize(keydesc);

	store = tuplestore_begin_heap(false, false, work_mem);
	foreach(lc, work->keys)
	{
		IvmGroupKey *key = lfirst(lc);

		if (key_has_null(key, nkeys))
			continue;
		tuplestore_putvalues(store, keydesc, key->values, key->isnull);
		ntuples++;
	}
	if (ntuples == 0)
	{
		tuplestore_end(store);
		return NULL;
	}

	enr = palloc0_object(EphemeralNamedRelationData);
	enr->md.name = IVM_KEYS_ENR_NAME;
	enr->md.reliddesc = InvalidOid;
	enr->md.tupdesc = keydesc;
	enr->md.enrtype = ENR_NAMED_TUPLESTORE;
	enr->md.enrtuples = ntuples;
	enr->reldata = store;
	env = create_queryEnv();
	register_ENR(env, enr);
	return env;
}

/*
 * Make "var = value" with the default btree equality operator of var's type,
 * the operator the group key's distinctness was judged by at CREATE.
 */
static Expr *
make_key_eq(Var *var, Expr *value)
{
	Oid			opclass = GetDefaultOpClass(var->vartype, BTREE_AM_OID);
	Oid			opfamily = get_opclass_family(opclass);
	Oid			opcintype = get_opclass_input_type(opclass);
	Oid			eqop = get_opfamily_member(opfamily, opcintype, opcintype,
										   BTEqualStrategyNumber);

	if (!OidIsValid(eqop))
		elog(ERROR, "missing equality operator for type %u", var->vartype);
	return make_opclause(eqop, BOOLOID, false, (Expr *) var, value,
						 InvalidOid, var->varcollid);
}

/*
 * Restrict a query to group keys.  keyvars are the Vars of the query that
 * hold the grouping columns, in groupcols order.  With env set, join the
 * query to the key tuplestore registered there; the keys are distinct, so
 * the join doesn't duplicate rows.  Otherwise restrict it to the one key
 * given, using IS NULL for its NULL columns, or, with no key either, leave
 * it alone.
 */
static void
restrict_to_keys(Query *query, List *keyvars, QueryEnvironment *env,
				 IvmGroupKey *key)
{
	List	   *conds = NIL;
	int			keyrti = 0;
	int			i = 0;
	ListCell   *lc;

	if (env == NULL && key == NULL)
		return;

	if (env)
	{
		EphemeralNamedRelationMetadata md =
			get_visible_ENR_metadata(env, IVM_KEYS_ENR_NAME);
		RangeTblEntry *rte = makeNode(RangeTblEntry);
		RangeTblRef *rtr = makeNode(RangeTblRef);
		TupleDesc	keydesc = md->tupdesc;

		rte->rtekind = RTE_NAMEDTUPLESTORE;
		rte->enrname = md->name;
		rte->enrtuples = md->enrtuples;
		rte->eref = makeAlias(md->name, NIL);
		for (int j = 0; j < keydesc->natts; j++)
		{
			Form_pg_attribute att = TupleDescAttr(keydesc, j);

			rte->eref->colnames = lappend(rte->eref->colnames,
										  makeString(pstrdup(NameStr(att->attname))));
			rte->coltypes = lappend_oid(rte->coltypes, att->atttypid);
			rte->coltypmods = lappend_int(rte->coltypmods, att->atttypmod);
			rte->colcollations = lappend_oid(rte->colcollations,
											 att->attcollation);
		}
		rte->inFromCl = true;
		query->rtable = lappend(query->rtable, rte);
		keyrti = list_length(query->rtable);
		rtr->rtindex = keyrti;
		query->jointree->fromlist = lappend(query->jointree->fromlist, rtr);
	}

	foreach(lc, keyvars)
	{
		Var		   *var = copyObject(lfirst(lc));

		if (env)
		{
			Var		   *keyvar = makeVar(keyrti, i + 1, var->vartype,
										 var->vartypmod, var->varcollid, 0);

			conds = lappend(conds, make_key_eq(var, (Expr *) keyvar));
		}
		else if (key->isnull[i])
		{
			NullTest   *nt = makeNode(NullTest);

			nt->arg = (Expr *) var;
			nt->nulltesttype = IS_NULL;
			nt->argisrow = false;
			nt->location = -1;
			conds = lappend(conds, nt);
		}
		else
		{
			int16		typlen;
			bool		typbyval;
			Const	   *c;

			get_typlenbyval(var->vartype, &typlen, &typbyval);
			c = makeConst(var->vartype, var->vartypmod, var->varcollid,
						  typlen, key->values[i], false, typbyval);
			conds = lappend(conds, make_key_eq(var, (Expr *) c));
		}
		i++;
	}

	if (query->jointree->quals)
		conds = lappend(conds, query->jointree->quals);
	query->jointree->quals = (Node *) make_ands_explicit(conds);
}

/*
 * Return the view's query, rewritten.
 */
static Query *
view_query(Relation viewrel)
{
	RewriteRule *rule = viewrel->rd_rules->rules[0];
	Query	   *query = copyObject(linitial_node(Query, rule->actions));
	List	   *rewritten;

	AcquireRewriteLocks(query, true, false);
	rewritten = QueryRewrite(query);
	if (list_length(rewritten) != 1)
		elog(ERROR, "unexpected rewrite result for incremental view maintenance");
	return linitial_node(Query, rewritten);
}

/*
 * Return the view's query restricted to the given keys (see
 * restrict_to_keys).
 */
static Query *
view_query_for_keys(Relation viewrel, IvmProgram *program, TupleDesc basedesc,
					QueryEnvironment *env, IvmGroupKey *key)
{
	Query	   *query = view_query(viewrel);
	int			varno;
	List	   *keyvars = NIL;
	ListCell   *lc;

	varno = castNode(RangeTblRef, linitial(query->jointree->fromlist))->rtindex;
	foreach(lc, program->groupcols)
	{
		AttrNumber	attno = lfirst_int(lc);
		Form_pg_attribute att = TupleDescAttr(basedesc, attno - 1);

		keyvars = lappend(keyvars, makeVar(varno, attno, att->atttypid,
										   att->atttypmod, att->attcollation,
										   0));
	}
	restrict_to_keys(query, keyvars, env, key);
	return query;
}

/*
 * Return "SELECT ctid FROM view" restricted to the given keys (see
 * restrict_to_keys).  The view's grouping columns are found through
 * program->viewcols; the first view column for each grouping column is
 * used.
 */
static Query *
view_rows_for_keys(Relation viewrel, IvmProgram *program,
				   QueryEnvironment *env, IvmGroupKey *key)
{
	Query	   *query = makeNode(Query);
	ParseState *pstate = make_parsestate(NULL);
	ParseNamespaceItem *nsitem;
	RangeTblRef *rtr = makeNode(RangeTblRef);
	TupleDesc	viewdesc = RelationGetDescr(viewrel);
	int			nkeys = list_length(program->groupcols);
	Var		  **keyvars = palloc0_array(Var *, Max(nkeys, 1));
	List	   *keyvarlist = NIL;
	Var		   *ctid;
	int			col = 0;
	ListCell   *lc;

	nsitem = addRangeTableEntryForRelation(pstate, viewrel, AccessShareLock,
										   NULL, false, false);
	nsitem->p_perminfo->requiredPerms = ACL_SELECT;
	foreach(lc, program->viewcols)
	{
		int			pos = lfirst_int(lc);

		col++;
		if (pos > 0 && keyvars[pos - 1] == NULL)
		{
			Form_pg_attribute att = TupleDescAttr(viewdesc, col - 1);

			keyvars[pos - 1] = makeVar(1, col, att->atttypid, att->atttypmod,
									   att->attcollation, 0);
			nsitem->p_perminfo->selectedCols =
				bms_add_member(nsitem->p_perminfo->selectedCols,
							   col - FirstLowInvalidHeapAttributeNumber);
		}
	}
	for (int i = 0; i < nkeys; i++)
		keyvarlist = lappend(keyvarlist, keyvars[i]);

	query->commandType = CMD_SELECT;
	query->canSetTag = true;
	query->rtable = pstate->p_rtable;
	query->rteperminfos = pstate->p_rteperminfos;
	rtr->rtindex = 1;
	query->jointree = makeFromExpr(list_make1(rtr), NULL);
	ctid = makeVar(1, SelfItemPointerAttributeNumber, TIDOID, -1,
				   InvalidOid, 0);
	query->targetList = list_make1(makeTargetEntry((Expr *) ctid, 1,
												   pstrdup("ctid"), false));
	restrict_to_keys(query, keyvarlist, env, key);
	return query;
}

/*
 * Run a query and return its result rows in a tuplestore.
 */
static Tuplestorestate *
run_query(Query *query, QueryEnvironment *env)
{
	PlannedStmt *plan;
	QueryDesc  *qd;
	DestReceiver *dest;
	Tuplestorestate *result;

	result = tuplestore_begin_heap(false, false, work_mem);
	dest = CreateTuplestoreDestReceiver();
	SetTuplestoreDestReceiverParams(dest, result, CurrentMemoryContext,
									false, NULL, NULL);

	plan = pg_plan_query(query, "", 0, NULL, NULL);
	qd = CreateQueryDesc(plan, "", GetActiveSnapshot(), InvalidSnapshot,
						 dest, NULL, env, 0);
	ExecutorStart(qd, 0);
	ExecutorRun(qd, ForwardScanDirection, 0);
	ExecutorFinish(qd);
	ExecutorEnd(qd);
	FreeQueryDesc(qd);
	dest->rDestroy(dest);

	return result;
}

/*
 * Delete the view rows whose ctids a query returns.  Index entries of a
 * deleted row are removed by VACUUM, as for any DELETE.
 */
static void
delete_view_rows(Relation viewrel, Query *query, QueryEnvironment *env)
{
	Tuplestorestate *tids = run_query(query, env);
	TupleDesc	desc = CreateTemplateTupleDesc(1);
	TupleTableSlot *slot;

	TupleDescInitEntry(desc, 1, "ctid", TIDOID, -1, 0);
	TupleDescFinalize(desc);
	slot = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
	tuplestore_rescan(tids);
	while (tuplestore_gettupleslot(tids, true, false, slot))
	{
		bool		isnull;
		ItemPointer tid = DatumGetItemPointer(slot_getattr(slot, 1, &isnull));

		CHECK_FOR_INTERRUPTS();
		simple_table_tuple_delete(viewrel, tid, GetActiveSnapshot());
	}
	ExecDropSingleTupleTableSlot(slot);
	tuplestore_end(tids);
}

/*
 * Insert rows into the view, with index entries.
 */
static void
insert_view_rows(Relation viewrel, Tuplestorestate *rows)
{
	EState	   *estate;
	ResultRelInfo *rri;
	TupleTableSlot *slot;
	TupleTableSlot *readslot;
	CommandId	cid = GetCurrentCommandId(true);

	estate = CreateExecutorState();
	rri = makeNode(ResultRelInfo);
	InitResultRelInfo(rri, viewrel, 0, NULL, 0);
	ExecOpenIndices(rri, false);

	slot = table_slot_create(viewrel, NULL);
	readslot = MakeSingleTupleTableSlot(RelationGetDescr(viewrel),
										&TTSOpsMinimalTuple);
	tuplestore_rescan(rows);
	while (tuplestore_gettupleslot(rows, true, false, readslot))
	{
		List	   *recheck;

		CHECK_FOR_INTERRUPTS();
		ExecCopySlot(slot, readslot);
		table_tuple_insert(viewrel, slot, cid, 0, NULL);
		recheck = ExecInsertIndexTuples(rri, estate, 0, slot, NIL, NULL);
		list_free(recheck);
	}

	ExecDropSingleTupleTableSlot(readslot);
	ExecDropSingleTupleTableSlot(slot);
	ExecCloseIndices(rri);
	FreeExecutorState(estate);
}

/*
 * Replace the view's rows for some group keys (see restrict_to_keys) by
 * the rows its query now produces for them.  The lookup of the old rows
 * runs to completion before the first insert, so it can't see the new ones.
 */
static void
recompute_keys(Relation viewrel, IvmProgram *program, TupleDesc basedesc,
			   QueryEnvironment *env, IvmGroupKey *key)
{
	Tuplestorestate *rows;

	delete_view_rows(viewrel, view_rows_for_keys(viewrel, program, env, key),
					 env);
	if (program->cardinality)
		rows = state_population(viewrel, program,
								view_query_for_keys(viewrel, program, basedesc, env, key), env);
	else
		rows = run_query(view_query_for_keys(viewrel, program, basedesc, env, key), env);
	insert_view_rows(viewrel, rows);
	tuplestore_end(rows);
}

/* Lock for count deltas or recomputation, rechecking concurrent index DDL. */
static Relation
lock_view(IvmViewWork *work, Oid *keyindex)
{
	Relation	viewrel;

	if (!work->recompute && !IsolationIsSerializable())
		*keyindex = count_key_index(work->viewoid);
	INJECTION_POINT("matview-ivm-count-before-lock", NULL);

	/*
	 * Recomputing must follow every earlier maintainer.  Count deltas can
	 * proceed concurrently, with conflicts resolved by the owned key index.
	 */
	viewrel = table_open(work->viewoid, OidIsValid(*keyindex) ?
						 RowExclusiveLock : ExclusiveLock);
	AcceptInvalidationMessages();
	if (OidIsValid(*keyindex))
	{
		*keyindex = count_key_index(work->viewoid);
		if (!OidIsValid(*keyindex))
		{
			table_close(viewrel, RowExclusiveLock);
			if (!ConditionalLockRelationOid(work->viewoid, ExclusiveLock))
				ereport(ERROR,
						(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
						 errmsg("incremental view index set changed during maintenance"),
						 errhint("Retry the transaction.")));
			viewrel = table_open(work->viewoid, NoLock);
		}
	}

	return viewrel;
}

/*
 * Bring one view up to date.
 */
static void
maintain_view(IvmViewWork *work)
{
	Relation	viewrel;
	Relation	baserel;
	TupleDesc	basedesc;
	Oid			save_userid;
	int			save_sec_context;
	int			save_nestlevel;
	Oid			keyindex = InvalidOid;

	viewrel = lock_view(work, &keyindex);

	/* an unpopulated view is filled by REFRESH, not maintained */
	if (!RelationIsPopulated(viewrel) || IvmIsStale(work->viewoid))
	{
		table_close(viewrel, NoLock);
		return;
	}

	work->program = load_program(work->viewoid);
	baserel = table_open(work->program->baserel, AccessShareLock);
	basedesc = RelationGetDescr(baserel);

	/* run the view's query as its owner, as REFRESH does */
	GetUserIdAndSecContext(&save_userid, &save_sec_context);
	SetUserIdAndSecContext(viewrel->rd_rel->relowner,
						   save_sec_context | SECURITY_RESTRICTED_OPERATION);
	save_nestlevel = NewGUCNestLevel();
	RestrictSearchPath();

	CommandCounterIncrement();
	PushActiveSnapshot(GetLatestSnapshot());

	/* Capture projection bypasses ExecutorStart, but not its ACL checks. */
	{
		RewriteRule *rule = viewrel->rd_rules->rules[0];
		Query	   *query = linitial_node(Query, rule->actions);

		ExecCheckPermissions(query->rtable, query->rteperminfos, true);
	}

	if (OidIsValid(keyindex))
	{
		if (work->program->cardinality)
			maintain_state(viewrel, work, keyindex);
		else
			maintain_count(viewrel, work, keyindex);
	}
	else
	{
		if (!work->recompute)
		{
			collect_keys(work, baserel, work->captured->olds);
			collect_keys(work, baserel, work->captured->news);
		}
		if (work->recompute || work->program->groupcols == NIL)
		{
			/* the whole view, which is a single group if there's no GROUP BY */
			if (work->recompute || work->keys != NIL)
				recompute_keys(viewrel, work->program, basedesc, NULL, NULL);
		}
		else if (work->keys != NIL)
		{
			int			nkeys = list_length(work->program->groupcols);
			QueryEnvironment *env = make_key_env(work, basedesc);
			ListCell   *lc;

			if (env)
				recompute_keys(viewrel, work->program, basedesc, env, NULL);
			foreach(lc, work->keys)
			{
				IvmGroupKey *key = lfirst(lc);

				if (key_has_null(key, nkeys))
					recompute_keys(viewrel, work->program, basedesc, NULL, key);
			}
		}
	}
	PopActiveSnapshot();

	INJECTION_POINT("matview-ivm-maintained", NULL);

	AtEOXact_GUC(false, save_nestlevel);
	SetUserIdAndSecContext(save_userid, save_sec_context);

	table_close(baserel, NoLock);
	table_close(viewrel, NoLock);
}

/*
 * Return the incrementally maintained views over a base table, in OID
 * order, which is also the order their locks are taken in.
 */
static List *
views_over(Oid baserelid)
{
	Relation	ivmrel;
	SysScanDesc scan;
	HeapTuple	tuple;
	List	   *result = NIL;

	ivmrel = table_open(MatViewIvmRelationId, AccessShareLock);
	scan = systable_beginscan(ivmrel, InvalidOid, false, NULL, 0, NULL);
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		Form_pg_matview_ivm form = (Form_pg_matview_ivm) GETSTRUCT(tuple);

		for (int i = 0; i < form->ivmbaserels.dim1; i++)
			if (form->ivmbaserels.values[i] == baserelid)
				result = lappend_oid(result, form->ivmrelid);
	}
	systable_endscan(scan);
	table_close(ivmrel, AccessShareLock);

	list_sort(result, list_oid_cmp);
	return result;
}

/*
 * list_sort comparator for IvmViewWork, by view OID.
 */
static int
work_cmp(const ListCell *a, const ListCell *b)
{
	Oid			va = ((IvmViewWork *) lfirst(a))->viewoid;
	Oid			vb = ((IvmViewWork *) lfirst(b))->viewoid;

	return pg_cmp_u32(va, vb);
}

/*
 * PreCommit_MaintainMatViews
 *		Apply this transaction's captured changes to the incrementally
 *		maintained views over the tables it changed.
 *
 * Called in the pre-commit loop of CommitTransaction and PrepareTransaction,
 * after deferred triggers.  Returns true if it did any work, so the caller
 * can run the loop again.
 */
bool
PreCommit_MaintainMatViews(void)
{
	List	   *changed;
	List	   *works = NIL;
	ListCell   *lc;

	changed = IvmTakeCapturedChanges();
	if (changed == NIL)
		return false;

	foreach(lc, changed)
	{
		IvmCapturedTable *ct = lfirst(lc);
		Relation	baserel = table_open(ct->relid, AccessShareLock);
		ListCell   *vc;

		foreach(vc, views_over(ct->relid))
		{
			IvmViewWork *work = palloc0_object(IvmViewWork);

			work->viewoid = lfirst_oid(vc);
			work->recompute = ct->recompute || IvmWasPopulated(work->viewoid);
			work->captured = ct;
			works = lappend(works, work);
		}
		table_close(baserel, NoLock);
	}

	/*
	 * Maintain the views in OID order, which is the order their locks are
	 * taken in, so two committing transactions that touch the same views
	 * cannot wait for each other in a cycle.  Views read one table only, so
	 * each view appears once.
	 */
	list_sort(works, work_cmp);
	foreach(lc, works)
		maintain_view(lfirst(lc));

	/* close the stores' temporary files before commit releases them */
	foreach(lc, changed)
	{
		IvmCapturedTable *ct = lfirst(lc);

		if (ct->olds)
			tuplestore_end(ct->olds);
		if (ct->news)
			tuplestore_end(ct->news);
	}

	return works != NIL;
}

/* Read eligibility without opening the view with a weaker relation lock. */
static Oid
count_key_index(Oid viewoid)
{
	HeapTuple	tuple;
	Oid			result;
	Relation	indexes;
	SysScanDesc scan;
	ScanKeyData key;

	tuple = SearchSysCache1(MATVIEWIVMRELID, ObjectIdGetDatum(viewoid));
	if (!HeapTupleIsValid(tuple))
		return InvalidOid;
	result = ((Form_pg_matview_ivm) GETSTRUCT(tuple))->ivmkeyidx;
	ReleaseSysCache(tuple);
	if (!OidIsValid(result))
		return InvalidOid;

	/* Include indexes not yet ready: concurrent builds publish them first. */
	indexes = table_open(IndexRelationId, AccessShareLock);
	ScanKeyInit(&key, Anum_pg_index_indrelid, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(viewoid));
	scan = systable_beginscan(indexes, IndexIndrelidIndexId, true, NULL, 1, &key);
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		Form_pg_index form = (Form_pg_index) GETSTRUCT(tuple);

		if (form->indexrelid != result && form->indislive && form->indisunique)
		{
			result = InvalidOid;
			break;
		}
	}
	systable_endscan(scan);
	table_close(indexes, AccessShareLock);
	return result;
}

/* Project qualifying captured rows to view keys and a signed count. */
static void
count_sort_rows(IvmViewWork *work, Tuplestorestate *rows, int64 weight,
				EState *estate, Tuplesortstate *sort)
{
	Relation	base = table_open(work->program->baserel, AccessShareLock);
	TupleTableSlot *input = MakeSingleTupleTableSlot(RelationGetDescr(base),
													 &TTSOpsMinimalTuple);
	int			nkeys = list_length(work->program->groupcols);
	TupleDesc	desc = CreateTemplateTupleDesc(nkeys + 1);
	Datum		values[INDEX_MAX_KEYS + 1];
	bool		nulls[INDEX_MAX_KEYS + 1];
	ExprContext *context = GetPerTupleExprContext(estate);
	ExprState  *qual = ExecPrepareQual(make_ands_implicit((Expr *) work->program->qual),
									   estate);
	TupleTableSlot *output;
	ListCell   *lc;
	int			i = 0;

	foreach(lc, work->program->groupcols)
	{
		Form_pg_attribute att = TupleDescAttr(RelationGetDescr(base), lfirst_int(lc) - 1);

		TupleDescInitEntry(desc, ++i, NULL, att->atttypid, att->atttypmod, 0);
	}
	TupleDescInitEntry(desc, nkeys + 1, NULL, INT8OID, -1, 0);
	TupleDescFinalize(desc);
	output = MakeSingleTupleTableSlot(desc, &TTSOpsVirtual);
	if (rows)
		tuplestore_rescan(rows);
	while (rows && tuplestore_gettupleslot(rows, true, false, input))
	{
		CHECK_FOR_INTERRUPTS();
		context->ecxt_scantuple = input;
		if (ExecQual(qual, context))
		{
			i = 0;
			foreach(lc, work->program->groupcols)
			{
				values[i] = slot_getattr(input, lfirst_int(lc), &nulls[i]);
				i++;
			}
			values[nkeys] = Int64GetDatum(weight);
			nulls[nkeys] = false;
			ExecClearTuple(output);
			memcpy(output->tts_values, values, sizeof(Datum) * (nkeys + 1));
			memcpy(output->tts_isnull, nulls, sizeof(bool) * (nkeys + 1));
			ExecStoreVirtualTuple(output);
			tuplesort_puttupleslot(sort, output);
		}
		ResetExprContext(context);
	}
	ExecDropSingleTupleTableSlot(input);
	ExecDropSingleTupleTableSlot(output);
	FreeTupleDesc(desc);
	table_close(base, NoLock);
}

/* Update or remove the latest locked version, preserving all user indexes. */
static void
count_update(ResultRelInfo *rri, EState *estate, IvmProgram *program,
			 TupleTableSlot *old, TupleTableSlot *slot)
{
	Relation	rel = rri->ri_RelationDesc;
	int64		count = 0;
	int64		delta = 0;
	bool		isnull;
	TU_UpdateIndexes update_indexes;
	int			col;
	ListCell   *lc;

	col = 0;
	foreach(lc, program->viewcols)
	{
		col++;
		if (lfirst_int(lc) < 0)
		{
			delta = DatumGetInt64(slot_getattr(slot, col, &isnull));
			count = DatumGetInt64(slot_getattr(old, col, &isnull));
			Assert(!isnull);
			break;
		}
	}
	if (pg_add_s64_overflow(count, delta, &count))
		ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
						errmsg("bigint out of range")));
	if (count < 0)
		elog(ERROR, "negative incremental group cardinality");
	if (count == 0)
		simple_table_tuple_delete(rel, &old->tts_tid, GetLatestSnapshot());
	else
	{
		col = 0;
		foreach(lc, program->viewcols)
		{
			if (lfirst_int(lc) < 0)
				slot->tts_values[col] = Int64GetDatum(count);
			col++;
		}
		simple_table_tuple_update(rel, &old->tts_tid, slot, GetLatestSnapshot(), &update_indexes);
		if (update_indexes != TU_None)
			list_free(ExecInsertIndexTuples(rri, estate,
											EIIT_IS_UPDATE | (update_indexes == TU_Summarizing ? EIIT_ONLY_SUMMARIZING : 0),
											slot, NIL, NULL));
	}
}

/* Apply one nonzero net delta, retrying absent-key and deleted-row races. */
static void
count_apply(ResultRelInfo *rri, EState *estate, IvmProgram *program,
			TupleTableSlot *key, int64 delta)
{
	Relation	rel = rri->ri_RelationDesc;
	TupleTableSlot *slot = table_slot_create(rel, NULL);
	TupleTableSlot *old = table_slot_create(rel, NULL);
	List	   *arbiters = rri->ri_onConflictArbiterIndexes;
	ItemPointerData tid;
	ItemPointerData invalid;
	CommandId	cid = GetCurrentCommandId(true);
	ListCell   *lc;
	int			col = 0;


	ItemPointerSetInvalid(&invalid);
	for (;;)
	{
		CHECK_FOR_INTERRUPTS();
		col = 0;
		ExecClearTuple(slot);
		foreach(lc, program->viewcols)
		{
			int			pos = lfirst_int(lc);

			if (pos > 0)
				slot->tts_values[col] = slot_getattr(key, pos, &slot->tts_isnull[col]);
			else
			{
				slot->tts_values[col] = Int64GetDatum(delta);
				slot->tts_isnull[col] = false;
			}
			col++;
		}
		ExecStoreVirtualTuple(slot);
		ExecClearTuple(old);
		if (!ExecCheckIndexConstraints(rri, slot, estate, &tid, &invalid, arbiters))
		{
			TM_FailureData failure;
			TM_Result	status;

			status = table_tuple_lock(rel, &tid, GetLatestSnapshot(), old, cid,
									  LockTupleExclusive, LockWaitBlock,
									  TUPLE_LOCK_FLAG_FIND_LAST_VERSION, &failure);
			if (status == TM_Deleted || status == TM_Updated)
				continue;
			if (status != TM_Ok)
				elog(ERROR, "unexpected incremental count tuple lock status: %u", status);
			count_update(rri, estate, program, old, slot);
			break;
		}
		else
		{
			uint32		token;
			bool		conflict = false;
			List	   *recheck;

			if (delta < 0)
				elog(ERROR, "missing incremental count group");
			INJECTION_POINT("matview-ivm-count-before-insert", NULL);
			token = SpeculativeInsertionLockAcquire(GetCurrentTransactionId());
			table_tuple_insert_speculative(rel, slot, cid, 0, NULL, token);
			recheck = ExecInsertIndexTuples(rri, estate, EIIT_NO_DUPE_ERROR,
											slot, arbiters, &conflict);
			table_tuple_complete_speculative(rel, slot, token, !conflict);
			SpeculativeInsertionLockRelease(GetCurrentTransactionId());
			list_free(recheck);
			if (!conflict)
				break;
		}
	}
	ExecDropSingleTupleTableSlot(slot);
	ExecDropSingleTupleTableSlot(old);
}

/* Sort by btree key order, net adjacent deltas, and touch only changed groups. */
static void
maintain_count(Relation viewrel, IvmViewWork *work, Oid keyindex)
{
	Relation	index = index_open(keyindex, RowExclusiveLock);
	int			nkeys = list_length(work->program->groupcols);
	TupleDesc	desc = CreateTemplateTupleDesc(nkeys + 1);
	AttrNumber	attrs[INDEX_MAX_KEYS];
	Oid			operators[INDEX_MAX_KEYS];
	Oid			collations[INDEX_MAX_KEYS];
	bool		nullsfirst[INDEX_MAX_KEYS] = {false};
	Tuplesortstate *sort;
	TupleTableSlot *slot;
	TupleTableSlot *previous;
	EState	   *estate = CreateExecutorState();
	ResultRelInfo *rri = makeNode(ResultRelInfo);
	int64		delta = 0;
	bool		have_previous = false;

	for (int i = 0; i < nkeys; i++)
	{
		Form_pg_attribute att = TupleDescAttr(RelationGetDescr(index), i);

		attrs[i] = i + 1;
		collations[i] = att->attcollation;
		get_sort_group_operators(att->atttypid, true, false, false,
								 &operators[i], NULL, NULL, NULL);
		TupleDescInitEntry(desc, i + 1, NULL, att->atttypid, att->atttypmod, 0);
		TupleDescInitEntryCollation(desc, i + 1, att->attcollation);
	}
	TupleDescInitEntry(desc, nkeys + 1, NULL, INT8OID, -1, 0);
	TupleDescFinalize(desc);
	sort = tuplesort_begin_heap(desc, nkeys, attrs, operators, collations,
								nullsfirst, work_mem, NULL, TUPLESORT_NONE);
	count_sort_rows(work, work->captured->olds, -1, estate, sort);
	count_sort_rows(work, work->captured->news, 1, estate, sort);
	tuplesort_performsort(sort);
	slot = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
	previous = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
	InitResultRelInfo(rri, viewrel, 0, NULL, 0);
	rri->ri_onConflictArbiterIndexes = list_make1_oid(keyindex);
	ExecOpenIndices(rri, true);
	while (tuplesort_gettupleslot(sort, true, false, slot, NULL))
	{
		bool		same = have_previous;
		bool		isnull;
		int64		weight;

		slot_getallattrs(slot);
		for (int i = 0; same && i < nkeys; i++)
		{
			Form_pg_attribute att = TupleDescAttr(desc, i);

			same = slot->tts_isnull[i] == previous->tts_isnull[i] &&
				(slot->tts_isnull[i] || datum_image_eq(slot->tts_values[i],
													   previous->tts_values[i], att->attbyval, att->attlen));
		}
		if (!same)
		{
			if (have_previous && delta != 0)
				count_apply(rri, estate, work->program, previous, delta);
			ExecCopySlot(previous, slot);
			slot_getallattrs(previous);
			delta = 0;
			have_previous = true;
		}
		weight = DatumGetInt64(slot_getattr(slot, nkeys + 1, &isnull));
		if (pg_add_s64_overflow(delta, weight, &delta))
			ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
							errmsg("bigint out of range")));
	}
	if (have_previous && delta != 0)
		count_apply(rri, estate, work->program, previous, delta);
	ExecCloseIndices(rri);
	list_free(rri->ri_onConflictArbiterIndexes);
	ExecDropSingleTupleTableSlot(slot);
	ExecDropSingleTupleTableSlot(previous);
	tuplesort_end(sort);
	FreeTupleDesc(desc);
	FreeExecutorState(estate);
	index_close(index, NoLock);
}

/* The projected input keeps arguments even when a group's net weight is zero. */
static TupleDesc
state_input_desc(IvmProgram *program)
{
	Relation	base = table_open(program->baserel, AccessShareLock);
	TupleDesc	desc = CreateTemplateTupleDesc(list_length(program->groupcols) +
											   list_length(program->aggs) + 1);
	ListCell   *lc;
	int			col = 0;

	foreach(lc, program->groupcols)
	{
		Form_pg_attribute att = TupleDescAttr(RelationGetDescr(base), lfirst_int(lc) - 1);

		TupleDescInitEntry(desc, ++col, NULL, att->atttypid, att->atttypmod, 0);
		TupleDescInitEntryCollation(desc, col, att->attcollation);
	}
	foreach(lc, program->aggs)
	{
		IvmAgg	   *agg = lfirst_node(IvmAgg, lc);

		TupleDescInitEntry(desc, ++col, NULL,
						   agg->arg ? exprType((Node *) agg->arg) : INT8OID, -1, 0);
	}
	TupleDescInitEntry(desc, ++col, NULL, INT8OID, -1, 0);
	TupleDescFinalize(desc);
	table_close(base, NoLock);
	return desc;
}

/* Use the same btree order for population and concurrent delta application. */
static Tuplesortstate *
state_sort(TupleDesc desc, int nkeys)
{
	AttrNumber	attrs[INDEX_MAX_KEYS + 1];
	Oid			operators[INDEX_MAX_KEYS + 1];
	Oid			collations[INDEX_MAX_KEYS + 1];
	bool		nullsfirst[INDEX_MAX_KEYS + 1] = {false};

	for (int i = 0; i < nkeys; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);

		attrs[i] = i + 1;
		collations[i] = att->attcollation;
		get_sort_group_operators(att->atttypid, true, false, false,
								 &operators[i], NULL, NULL, NULL);
	}

	/*
	 * Insertions precede removals, including rows born and deleted in this
	 * transaction.
	 */
	attrs[nkeys] = desc->natts;
	collations[nkeys] = InvalidOid;
	get_sort_group_operators(INT8OID, false, false, true, NULL, NULL,
							 &operators[nkeys], NULL);
	return tuplesort_begin_heap(desc, nkeys + 1, attrs, operators, collations,
								nullsfirst, work_mem, NULL, TUPLESORT_NONE);
}

/* Compare just the projected key, not its arguments or weight. */
static bool
state_same_key(TupleTableSlot *a, TupleTableSlot *b, int nkeys)
{
	slot_getallattrs(a);
	slot_getallattrs(b);
	for (int i = 0; i < nkeys; i++)
	{
		Form_pg_attribute att = TupleDescAttr(a->tts_tupleDescriptor, i);

		if (a->tts_isnull[i] != b->tts_isnull[i] ||
			(!a->tts_isnull[i] && !datum_image_eq(a->tts_values[i], b->tts_values[i],
												  att->attbyval, att->attlen)))
			return false;
	}
	return true;
}

/* Initialize fresh, caller-owned SQL state from the catalog's input literal. */
static Datum
state_initial(IvmAgg *agg)
{
	Oid			input;
	Oid			param;

	getTypeInputInfo(agg->statetype, &input, &param);
	return OidInputFunctionCall(input, agg->initval, param, -1);
}

/* All selected functions accept an ordinary call and copy array inputs. */
static Datum
state_call(IvmAgg *agg, Oid function, Datum state, TupleTableSlot *input, int col)
{
	LOCAL_FCINFO(fcinfo, 2);
	FmgrInfo	flinfo;
	Datum		result;

	fmgr_info(function, &flinfo);
	InitFunctionCallInfoData(*fcinfo, &flinfo, agg->arg ? 2 : 1,
							 agg->inputcollid, NULL, NULL);
	fcinfo->args[0].value = state;
	fcinfo->args[0].isnull = false;
	if (agg->arg)
		fcinfo->args[1].value = slot_getattr(input, col, &fcinfo->args[1].isnull);
	result = FunctionCallInvoke(fcinfo);
	if (fcinfo->isnull)
		elog(ERROR, "incremental aggregate transition returned null");
	return result;
}

/* Form a fresh group or copy a locked physical row into retry-owned memory. */
static void
state_start(IvmProgram *program, TupleTableSlot *output,
			TupleTableSlot *key, TupleTableSlot *old)
{
	ListCell   *lc;
	int			col = 0;

	ExecClearTuple(output);
	memset(output->tts_isnull, true, output->tts_tupleDescriptor->natts * sizeof(bool));
	if (old)
	{
		slot_getallattrs(old);
		for (int i = 0; i < old->tts_tupleDescriptor->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(old->tts_tupleDescriptor, i);

			output->tts_isnull[i] = old->tts_isnull[i];
			if (!old->tts_isnull[i])
				output->tts_values[i] = datumCopy(old->tts_values[i], att->attbyval, att->attlen);
		}
	}
	else
	{
		foreach(lc, program->viewcols)
		{
			int			pos = lfirst_int(lc);

			if (pos > 0)
				output->tts_values[col] = slot_getattr(key, pos, &output->tts_isnull[col]);
			col++;
		}
		output->tts_values[program->cardinality - 1] = Int64GetDatum(0);
		output->tts_isnull[program->cardinality - 1] = false;
		foreach(lc, program->aggs)
		{
			IvmAgg	   *agg = lfirst_node(IvmAgg, lc);

			output->tts_values[agg->statecol - 1] = state_initial(agg);
			output->tts_values[agg->countcol - 1] = Int64GetDatum(0);
			output->tts_isnull[agg->statecol - 1] = false;
			output->tts_isnull[agg->countcol - 1] = false;
		}
	}
	ExecStoreVirtualTuple(output);
}

/* Check both the physical cardinality and each participating-input count. */
static int64
state_add_count(TupleTableSlot *output, int col, int64 weight)
{
	int64		count = DatumGetInt64(output->tts_values[col - 1]);

	if (pg_add_s64_overflow(count, weight, &count))
		ereport(ERROR, (errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
						errmsg("bigint out of range")));
	if (count < 0)
		elog(ERROR, "negative incremental aggregate input count");
	output->tts_values[col - 1] = Int64GetDatum(count);
	return count;
}

/* Fold one signed projected input into a complete physical group. */
static void
state_step(IvmProgram *program, TupleTableSlot *output, TupleTableSlot *input)
{
	int			col = list_length(program->groupcols);
	bool		isnull;
	int64		weight = DatumGetInt64(slot_getattr(input, input->tts_tupleDescriptor->natts,
													&isnull));
	ListCell   *lc;

	state_add_count(output, program->cardinality, weight);
	foreach(lc, program->aggs)
	{
		IvmAgg	   *agg = lfirst_node(IvmAgg, lc);
		int64		count;
		Datum		previous;
		int16		len;
		bool		byval;

		(void) slot_getattr(input, ++col, &isnull);
		if (agg->arg && isnull)
			continue;
		count = state_add_count(output, agg->countcol, weight);
		previous = output->tts_values[agg->statecol - 1];
		if (count == 0)
			output->tts_values[agg->statecol - 1] = state_initial(agg);
		else
			output->tts_values[agg->statecol - 1] =
				state_call(agg, weight > 0 ? agg->transfn : agg->invtransfn,
						   previous, input, col);
		get_typlenbyval(agg->statetype, &len, &byval);
		if (!byval &&
			previous != output->tts_values[agg->statecol - 1])
			pfree(DatumGetPointer(previous));
	}
}

/* Finalize without changing the persisted moving state. */
static void
state_finish(IvmProgram *program, TupleTableSlot *output)
{
	ListCell   *lc;
	int			col = 0;

	foreach(lc, program->viewcols)
	{
		int			pos = lfirst_int(lc);

		if (pos < 0)
		{
			IvmAgg	   *agg = list_nth_node(IvmAgg, program->aggs, -pos - 1);
			Datum		state = output->tts_values[agg->statecol - 1];

			output->tts_isnull[col] = false;
			if (OidIsValid(agg->finalfn))
			{
				LOCAL_FCINFO(fcinfo, 1);
				FmgrInfo	flinfo;

				fmgr_info(agg->finalfn, &flinfo);
				InitFunctionCallInfoData(*fcinfo, &flinfo, 1, agg->inputcollid, NULL, NULL);
				fcinfo->args[0].value = state;
				fcinfo->args[0].isnull = false;
				output->tts_values[col] = FunctionCallInvoke(fcinfo);
				output->tts_isnull[col] = fcinfo->isnull;
			}
			else
				output->tts_values[col] = state;
		}
		col++;
	}
}

/* Project captured rows under the already established owner and ACL context. */
static void
state_project(IvmViewWork *work, Tuplestorestate *rows, int64 weight,
			  TupleDesc desc, Tuplesortstate *sort)
{
	IvmProgram *program = work->program;
	Relation	base = table_open(program->baserel, AccessShareLock);
	TupleTableSlot *input = MakeSingleTupleTableSlot(RelationGetDescr(base), &TTSOpsMinimalTuple);
	TupleTableSlot *output = MakeSingleTupleTableSlot(desc, &TTSOpsVirtual);
	EState	   *estate = CreateExecutorState();
	ExprContext *context = GetPerTupleExprContext(estate);
	ExprState  *qual = ExecPrepareQual(make_ands_implicit((Expr *) program->qual), estate);
	List	   *args = NIL;
	ListCell   *lc;

	foreach(lc, program->aggs)
	{
		IvmAgg	   *agg = lfirst_node(IvmAgg, lc);

		args = lappend(args, agg->arg ? ExecPrepareExpr(agg->arg, estate) : NULL);
	}
	if (rows)
		tuplestore_rescan(rows);
	while (rows && tuplestore_gettupleslot(rows, true, false, input))
	{
		int			col = 0;

		CHECK_FOR_INTERRUPTS();
		context->ecxt_scantuple = input;
		ExecClearTuple(output);
		if (ExecQual(qual, context))
		{
			foreach(lc, program->groupcols)
			{
				output->tts_values[col] = slot_getattr(input, lfirst_int(lc),
													   &output->tts_isnull[col]);
				col++;
			}
			foreach(lc, args)
			{
				ExprState  *expr = lfirst(lc);

				output->tts_isnull[col] = false;
				output->tts_values[col] = expr ?
					ExecEvalExprSwitchContext(expr, context, &output->tts_isnull[col]) :
					Int64GetDatum(1);
				col++;
			}
			output->tts_values[col] = Int64GetDatum(weight);
			output->tts_isnull[col] = false;
			ExecStoreVirtualTuple(output);
			tuplesort_puttupleslot(sort, output);
		}
		ResetExprContext(context);
	}
	ExecDropSingleTupleTableSlot(input);
	ExecDropSingleTupleTableSlot(output);
	FreeExecutorState(estate);
	table_close(base, NoLock);
}

/* Replace aggregation with keys and arguments, retaining query permissions. */
static Query *
state_raw_query(Query *query, IvmProgram *program, TupleDesc desc)
{
	List	   *targets = NIL;
	ListCell   *lc;
	int			varno = castNode(RangeTblRef, linitial(query->jointree->fromlist))->rtindex;
	int			col = 0;

	foreach(lc, program->groupcols)
	{
		Form_pg_attribute att = TupleDescAttr(desc, col);
		Var		   *var = makeVar(varno, lfirst_int(lc), att->atttypid, att->atttypmod,
								  att->attcollation, 0);

		targets = lappend(targets, makeTargetEntry((Expr *) var, ++col, NULL, false));
	}
	foreach(lc, program->aggs)
	{
		IvmAgg	   *agg = lfirst_node(IvmAgg, lc);
		Expr	   *expr = agg->arg ? copyObject(agg->arg) :
			(Expr *) makeConst(INT8OID, -1, InvalidOid, sizeof(int64), Int64GetDatum(1),
							   false, FLOAT8PASSBYVAL);

		if (varno != 1)
			ChangeVarNodes((Node *) expr, 1, varno, 0);
		targets = lappend(targets, makeTargetEntry(expr, ++col, NULL, false));
	}
	targets = lappend(targets, makeTargetEntry((Expr *)
											   makeConst(INT8OID, -1, InvalidOid, sizeof(int64), Int64GetDatum(1),
														 false, FLOAT8PASSBYVAL), ++col, NULL, false));
	query->targetList = targets;
	query->hasAggs = false;
	query->groupClause = NIL;
	query->hasGroupRTE = false;
	/* The unused group RTE may precede the key ENR, so retain its index. */
	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		if (rte->rtekind == RTE_GROUP)
		{
			rte->rtekind = RTE_RESULT;
			rte->groupexprs = NIL;
		}
	}
	return query;
}

/* Populate complete physical rows, including fallback recomputations. */
static Tuplestorestate *
state_population(Relation viewrel, IvmProgram *program, Query *query, QueryEnvironment *env)
{
	TupleDesc	desc = state_input_desc(program);
	int			nkeys = list_length(program->groupcols);
	Tuplesortstate *sort = state_sort(desc, nkeys);
	Tuplestorestate *inputs = run_query(state_raw_query(query, program, desc), env);
	Tuplestorestate *result = tuplestore_begin_heap(false, false, work_mem);
	TupleTableSlot *input = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
	TupleTableSlot *key = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
	TupleTableSlot *output = MakeSingleTupleTableSlot(RelationGetDescr(viewrel), &TTSOpsVirtual);
	MemoryContext group = AllocSetContextCreate(CurrentMemoryContext,
												"incremental population group", ALLOCSET_DEFAULT_SIZES);
	MemoryContext save;
	bool		have = false;

	tuplestore_rescan(inputs);
	while (tuplestore_gettupleslot(inputs, true, false, input))
		tuplesort_puttupleslot(sort, input);
	tuplestore_end(inputs);
	tuplesort_performsort(sort);
	while (tuplesort_gettupleslot(sort, true, false, input, NULL))
	{
		CHECK_FOR_INTERRUPTS();
		if (!have || !state_same_key(input, key, nkeys))
		{
			if (have)
			{
				save = MemoryContextSwitchTo(group);
				state_finish(program, output);
				tuplestore_puttupleslot(result, output);
				MemoryContextSwitchTo(save);
			}
			ExecClearTuple(output);
			MemoryContextReset(group);
			ExecCopySlot(key, input);
			save = MemoryContextSwitchTo(group);
			state_start(program, output, key, NULL);
			MemoryContextSwitchTo(save);
			have = true;
		}
		save = MemoryContextSwitchTo(group);
		state_step(program, output, input);
		MemoryContextSwitchTo(save);
	}
	if (have)
	{
		save = MemoryContextSwitchTo(group);
		state_finish(program, output);
		tuplestore_puttupleslot(result, output);
		MemoryContextSwitchTo(save);
	}
	ExecDropSingleTupleTableSlot(input);
	ExecDropSingleTupleTableSlot(key);
	ExecDropSingleTupleTableSlot(output);
	MemoryContextDelete(group);
	tuplesort_end(sort);
	FreeTupleDesc(desc);
	return result;
}

/* Report whether this heap stores SQL aggregate state, including legacy layouts. */
bool
IvmHasAggregateState(Oid viewoid)
{
	if (!IsIncrementalMatView(viewoid))
		return false;
	return load_program(viewoid)->cardinality != 0;
}

/* REFRESH supplies the owner context and snapshot, as for its ordinary executor. */
uint64
IvmPopulateMatView(Relation viewrel, Query *query, DestReceiver *dest, const char *queryString)
{
	IvmProgram *program = load_program(RelationGetRelid(viewrel));
	List	   *rewritten;
	Tuplestorestate *rows;
	TupleTableSlot *slot;
	uint64		processed = 0;

	query = copyObject(query);
	AcquireRewriteLocks(query, true, false);
	rewritten = QueryRewrite(query);
	if (list_length(rewritten) != 1)
		elog(ERROR, "unexpected rewrite result for incremental population");
	rows = state_population(viewrel, program, linitial_node(Query, rewritten), NULL);
	slot = MakeSingleTupleTableSlot(RelationGetDescr(viewrel), &TTSOpsMinimalTuple);
	dest->rStartup(dest, CMD_SELECT, RelationGetDescr(viewrel));
	tuplestore_rescan(rows);
	while (tuplestore_gettupleslot(rows, true, false, slot))
	{
		CHECK_FOR_INTERRUPTS();
		if (!dest->receiveSlot(slot, dest))
			break;
		processed++;
	}
	dest->rShutdown(dest);
	ExecDropSingleTupleTableSlot(slot);
	tuplestore_end(rows);
	return processed;
}

/* Write a finished physical row, keeping ordinary index update semantics. */
static void
state_update(ResultRelInfo *rri, EState *estate, IvmProgram *program,
			 TupleTableSlot *old, TupleTableSlot *slot)
{
	Relation	rel = rri->ri_RelationDesc;
	TU_UpdateIndexes update_indexes;

	if (DatumGetInt64(slot->tts_values[program->cardinality - 1]) == 0)
		simple_table_tuple_delete(rel, &old->tts_tid, GetLatestSnapshot());
	else
	{
		simple_table_tuple_update(rel, &old->tts_tid, slot, GetLatestSnapshot(), &update_indexes);
		if (update_indexes != TU_None)
			list_free(ExecInsertIndexTuples(rri, estate,
											EIIT_IS_UPDATE | (update_indexes == TU_Summarizing ?
															  EIIT_ONLY_SUMMARIZING : 0), slot, NIL, NULL));
	}
}

/* Insert speculatively, returning false when a concurrent group won the key. */
static bool
state_insert(ResultRelInfo *rri, EState *estate, TupleTableSlot *slot)
{
	Relation	rel = rri->ri_RelationDesc;
	uint32		token;
	bool		conflict = false;
	List	   *recheck;

	INJECTION_POINT("matview-ivm-count-before-insert", NULL);
	token = SpeculativeInsertionLockAcquire(GetCurrentTransactionId());
	table_tuple_insert_speculative(rel, slot, GetCurrentCommandId(true), 0, NULL, token);
	recheck = ExecInsertIndexTuples(rri, estate, EIIT_NO_DUPE_ERROR,
									slot, rri->ri_onConflictArbiterIndexes, &conflict);
	table_tuple_complete_speculative(rel, slot, token, !conflict);
	SpeculativeInsertionLockRelease(GetCurrentTransactionId());
	list_free(recheck);
	return !conflict;
}

/* Replay all arguments against a fresh locked state on every conflict retry. */
static void
state_apply(ResultRelInfo *rri, EState *estate, IvmProgram *program,
			TupleTableSlot *key, Tuplestorestate *rows)
{
	Relation	rel = rri->ri_RelationDesc;
	TupleTableSlot *slot = table_slot_create(rel, NULL);
	TupleTableSlot *old = table_slot_create(rel, NULL);
	TupleTableSlot *input = MakeSingleTupleTableSlot(key->tts_tupleDescriptor, &TTSOpsMinimalTuple);
	MemoryContext retry = AllocSetContextCreate(CurrentMemoryContext,
												"incremental state retry", ALLOCSET_DEFAULT_SIZES);
	MemoryContext save;
	ItemPointerData tid;
	ItemPointerData invalid;

	ItemPointerSetInvalid(&invalid);
	for (;;)
	{
		bool		found;

		CHECK_FOR_INTERRUPTS();
		ExecClearTuple(slot);
		ExecClearTuple(old);
		ExecClearTuple(input);
		MemoryContextReset(retry);
		save = MemoryContextSwitchTo(retry);
		state_start(program, slot, key, NULL);
		found = !ExecCheckIndexConstraints(rri, slot, estate, &tid, &invalid,
										   rri->ri_onConflictArbiterIndexes);
		if (found)
		{
			TM_FailureData failure;
			TM_Result	status = table_tuple_lock(rel, &tid, GetLatestSnapshot(), old,
												  GetCurrentCommandId(true), LockTupleExclusive, LockWaitBlock,
												  TUPLE_LOCK_FLAG_FIND_LAST_VERSION, &failure);

			if (status == TM_Deleted || status == TM_Updated)
			{
				MemoryContextSwitchTo(save);
				continue;
			}
			if (status != TM_Ok)
				elog(ERROR, "unexpected incremental aggregate tuple lock status: %u", status);
			state_start(program, slot, key, old);
		}
		tuplestore_rescan(rows);
		while (tuplestore_gettupleslot(rows, true, false, input))
			state_step(program, slot, input);
		state_finish(program, slot);
		if (found)
			state_update(rri, estate, program, old, slot);
		else if (DatumGetInt64(slot->tts_values[program->cardinality - 1]) > 0 &&
				 !state_insert(rri, estate, slot))
		{
			MemoryContextSwitchTo(save);
			continue;
		}
		MemoryContextSwitchTo(save);
		break;
	}
	ExecDropSingleTupleTableSlot(input);
	ExecDropSingleTupleTableSlot(slot);
	ExecDropSingleTupleTableSlot(old);
	MemoryContextDelete(retry);
}

/* Buffer one group's signed arguments for lock retries, spilling as needed. */
static void
maintain_state(Relation viewrel, IvmViewWork *work, Oid keyindex)
{
	IvmProgram *program = work->program;
	TupleDesc	desc = state_input_desc(program);
	int			nkeys = list_length(program->groupcols);
	Tuplesortstate *sort = state_sort(desc, nkeys);
	Tuplestorestate *rows = tuplestore_begin_heap(false, false, work_mem);
	TupleTableSlot *input = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
	TupleTableSlot *key = MakeSingleTupleTableSlot(desc, &TTSOpsMinimalTuple);
	EState	   *estate = CreateExecutorState();
	ResultRelInfo *rri = makeNode(ResultRelInfo);
	bool		have = false;

	state_project(work, work->captured->olds, -1, desc, sort);
	state_project(work, work->captured->news, 1, desc, sort);
	tuplesort_performsort(sort);
	InitResultRelInfo(rri, viewrel, 0, NULL, 0);
	rri->ri_onConflictArbiterIndexes = list_make1_oid(keyindex);
	ExecOpenIndices(rri, true);
	while (tuplesort_gettupleslot(sort, true, false, input, NULL))
	{
		CHECK_FOR_INTERRUPTS();
		if (!have || !state_same_key(input, key, nkeys))
		{
			if (have)
				state_apply(rri, estate, program, key, rows);
			tuplestore_clear(rows);
			ExecCopySlot(key, input);
			have = true;
		}
		tuplestore_puttupleslot(rows, input);
	}
	if (have)
		state_apply(rri, estate, program, key, rows);
	ExecCloseIndices(rri);
	ExecDropSingleTupleTableSlot(input);
	ExecDropSingleTupleTableSlot(key);
	tuplestore_end(rows);
	tuplesort_end(sort);
	FreeTupleDesc(desc);
	FreeExecutorState(estate);
}

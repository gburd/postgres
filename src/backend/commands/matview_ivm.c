/*-------------------------------------------------------------------------
 *
 * matview_ivm.c
 *	  incremental maintenance of materialized views
 *
 * A materialized view created WITH (incremental_view_maintenance) is
 * compiled when it is created or refreshed: its query is checked against
 * what incremental maintenance supports, and a maintenance program (an
 * IvmProgram node) is stored in pg_matview_ivm.  Maintenance reads that
 * program instead of analysing the query again.
 *
 * Supported so far: a single plain table, an optional WHERE clause, GROUP
 * BY plain columns of that table (or no GROUP BY), and a target list of
 * grouping columns and aggregates from a fixed list.
 *
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/commands/matview_ivm.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/genam.h"
#include "access/htup_details.h"
#include "access/nbtree.h"
#include "access/table.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/binary_upgrade.h"
#include "catalog/catalog.h"
#include "catalog/dependency.h"
#include "catalog/index.h"
#include "catalog/heap.h"
#include "catalog/pg_attribute.h"
#include "catalog/pg_type.h"
#include "catalog/indexing.h"
#include "catalog/objectaddress.h"
#include "catalog/pg_aggregate.h"
#include "catalog/pg_am.h"
#include "catalog/pg_class.h"
#include "catalog/pg_depend.h"
#include "catalog/pg_operator_d.h"
#include "catalog/pg_proc.h"
#include "catalog/pg_rewrite.h"
#include "catalog/pg_inherits.h"
#include "catalog/pg_matview_ivm.h"
#include "catalog/pg_namespace_d.h"
#include "commands/defrem.h"
#include "commands/matview_ivm.h"
#include "commands/tablecmds.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "nodes/nodeFuncs.h"
#include "optimizer/optimizer.h"
#include "parser/parsetree.h"
#include "rewrite/rewriteHandler.h"
#include "rewrite/rewriteManip.h"
#include "storage/lmgr.h"
#include "utils/acl.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/regproc.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/snapmgr.h"


Oid			ivm_repair_target = InvalidOid;
PlannedStmt *ivm_repair_plan = NULL;

static Query *rewrite_view_query(Query *viewQuery);
static bool relation_has_row_security(Oid relid);
static Oid	check_view_query(Query *query, bool stale);
static List *lock_view_functions(Oid matviewOid);
static void check_function_volatility(List *objects, bool stale);
static IvmProgram *build_program(Query *query, Oid baserel);
static IvmAgg *build_agg(Aggref *aggref, bool *recomputes);
static Oid	get_agg_sortop(Oid aggfnoid);
static void check_group_key_type(Oid baserel, AttrNumber attno);
static void store_program(Oid matviewOid, IvmProgram *program, Oid keyindex, bool stale);
static Oid	create_key_index(Oid matviewOid, IvmProgram *program);
static void set_relhasivm(Oid relid);
static void install_aggregate_state(Oid matviewOid, IvmProgram *program);


/*
 * Raise the error for a query that cannot be incrementally maintained.  The
 * arguments are those of errdetail(), so that the detail is translatable.
 */
#define ivm_unsupported(...) \
	ereport(ERROR, \
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED), \
			 errmsg("materialized view cannot be incrementally maintained"), \
			 errdetail(__VA_ARGS__)))

/*
 * CompileIncrementalMatView
 *		Check the query of a new incrementally maintained materialized view,
 *		build its maintenance program and store it.
 *
 * viewQuery is the analysed, unrewritten query stored as the view's _RETURN
 * rule.  Called while the view is being created, before it is populated.
 */
void
CompileIncrementalMatView(Oid matviewOid, Query *viewQuery, bool stale)
{
	Query	   *query;
	Oid			baserel;
	IvmProgram *program;
	AclResult	aclresult;
	List	   *functions = lock_view_functions(matviewOid);

	query = rewrite_view_query(viewQuery);
	baserel = check_view_query(query, stale);

	/*
	 * Maintenance will run inside other users' transactions on the base
	 * table, and an error in it aborts them, so creating the view needs the
	 * MAINTAIN privilege on (or ownership of) the base table, as well as
	 * SELECT.  (A plain matview gets its SELECT check when it is populated,
	 * which WITH NO DATA skips.)  Check them separately: pg_class_aclcheck
	 * succeeds if any one of several requested privileges is held.
	 */
	aclresult = pg_class_aclcheck(baserel, GetUserId(), ACL_SELECT);
	if (aclresult == ACLCHECK_OK)
		aclresult = pg_class_aclcheck(baserel, GetUserId(), ACL_MAINTAIN);
	if (aclresult != ACLCHECK_OK)
		aclcheck_error(aclresult, get_relkind_objtype(RELKIND_RELATION),
					   get_rel_name(baserel));

	/*
	 * Keep the base table's writers out until this transaction commits: one
	 * that started before the view existed would make changes with no capture
	 * set up for them.  The lock must also exclude itself, because we update
	 * the table's pg_class row below and concurrent creators of views on the
	 * same table would otherwise race on it. ShareRowExclusiveLock, as CREATE
	 * TRIGGER takes, does both.
	 */
	LockRelationOid(baserel, ShareRowExclusiveLock);

	program = build_program(query, baserel);
	check_function_volatility(functions, stale);
	install_aggregate_state(matviewOid, program);

	store_program(matviewOid, program, create_key_index(matviewOid, program), stale);

	/*
	 * The program refers only to objects the view's _RETURN rule depends on
	 * already (rewriting adds nothing, since tables with row security are
	 * refused), so it needs no dependencies of its own.
	 */

	set_relhasivm(baserel);
}

/*
 * Run the rewriter over a copy of the view query, so that row security
 * policies and rules of the base table are applied as they would be by
 * REFRESH.
 */
static Query *
rewrite_view_query(Query *viewQuery)
{
	Query	   *copied_query;
	List	   *rewritten;

	copied_query = copyObject(viewQuery);
	AcquireRewriteLocks(copied_query, true, false);
	rewritten = QueryRewrite(copied_query);

	if (list_length(rewritten) != 1)
		elog(ERROR, "unexpected rewrite result for CREATE MATERIALIZED VIEW");

	return linitial_node(Query, rewritten);
}

/*
 * Check that a rewritten view query has a shape the compiler supports, and
 * return its base relation.
 */
static Oid
check_view_query(Query *query, bool stale)
{
	Oid			baserel = InvalidOid;
	int			nrels = 0;
	int			rti = 0;
	ListCell   *lc;

	Assert(query->commandType == CMD_SELECT);

	if (query->setOperations)
		ivm_unsupported("Set operations are not supported.");
	if (query->cteList)
		ivm_unsupported("WITH clauses are not supported.");
	if (query->distinctClause)
	{
		if (query->hasDistinctOn)
			ivm_unsupported("DISTINCT ON is not supported.");
		ivm_unsupported("DISTINCT is not supported.");
	}
	if (query->havingQual)
		ivm_unsupported("HAVING is not supported.");
	if (query->sortClause)
		ivm_unsupported("ORDER BY is not supported.");
	if (query->limitCount || query->limitOffset)
		ivm_unsupported("LIMIT and OFFSET are not supported.");
	if (query->hasWindowFuncs || query->windowClause)
		ivm_unsupported("Window functions are not supported.");
	if (query->groupingSets)
		ivm_unsupported("Grouping sets are not supported.");
	if (query->hasTargetSRFs)
		ivm_unsupported("Set-returning functions are not supported.");
	if (query->hasSubLinks)
		ivm_unsupported("Subqueries are not supported.");
	if (query->hasForUpdate || query->rowMarks)
		ivm_unsupported("FOR UPDATE and FOR SHARE are not supported.");
	if (!query->hasAggs && query->groupClause == NIL)
		ivm_unsupported("The query must have a GROUP BY clause or aggregates.");

	foreach(lc, query->rtable)
	{
		RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);

		rti++;
		switch (rte->rtekind)
		{
			case RTE_RELATION:
				if (rte->relkind != RELKIND_RELATION)
					ivm_unsupported("Base relation \"%s\" is not a table.",
									get_rel_name(rte->relid));
				if (IsCatalogRelationOid(rte->relid))
					ivm_unsupported("Base table \"%s\" is a system catalog.",
									get_rel_name(rte->relid));
				if (get_rel_relispartition(rte->relid))
					ivm_unsupported("Base table \"%s\" is a partition.",
									get_rel_name(rte->relid));
				/* children would be read but their changes never captured */
				if (rte->inh && has_subclass(rte->relid))
					ivm_unsupported("Base table \"%s\" has inheritance children.",
									get_rel_name(rte->relid));

				/*
				 * The program does not carry row security policies, and
				 * whether they apply depends on who reads, so refuse a table
				 * that has row security enabled at all, even if its policies
				 * are not applied to the creator.
				 */
				if (rte->securityQuals != NIL ||
					relation_has_row_security(rte->relid))
					ivm_unsupported("Base table \"%s\" has row-level security enabled.",
									get_rel_name(rte->relid));
				if (rte->tablesample)
					ivm_unsupported("TABLESAMPLE is not supported.");
				if (get_rel_persistence(rte->relid) != RELPERSISTENCE_PERMANENT)
					ivm_unsupported("Base table \"%s\" is not permanent.",
									get_rel_name(rte->relid));
				baserel = rte->relid;
				nrels++;
				break;
			case RTE_GROUP:
				/* the grouping step of a GROUP BY query */
				break;
			case RTE_SUBQUERY:
				if (OidIsValid(rte->relid))
					ivm_unsupported("Views in FROM are not supported, but \"%s\" is a view.",
									get_rel_name(rte->relid));
				ivm_unsupported("Subqueries in FROM are not supported.");
				break;
			case RTE_JOIN:
				ivm_unsupported("Joins are not supported.");
				break;
			case RTE_FUNCTION:
			case RTE_TABLEFUNC:
				ivm_unsupported("Functions in FROM are not supported.");
				break;
			case RTE_VALUES:
				ivm_unsupported("VALUES in FROM is not supported.");
				break;
			default:
				ivm_unsupported("This kind of FROM item is not supported.");
				break;
		}
	}

	if (nrels != 1)
		ivm_unsupported("Incremental maintenance requires exactly one base table.");

	/*
	 * The single base table must be the only item in FROM; with a GROUP BY
	 * the RTE_GROUP entry follows it in the range table.
	 */
	if (list_length(query->jointree->fromlist) != 1 ||
		!IsA(linitial(query->jointree->fromlist), RangeTblRef))
		ivm_unsupported("Incremental maintenance requires exactly one base table.");

	if (!stale && contain_mutable_functions((Node *) query))
		ivm_unsupported("Functions in an incrementally maintained materialized view must be immutable.");

	return baserel;
}

/*
 * Is row-level security enabled on the relation (pg_class.relrowsecurity)?
 */
static bool
relation_has_row_security(Oid relid)
{
	HeapTuple	tuple;
	bool		result;

	tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "cache lookup failed for relation %u", relid);
	result = ((Form_pg_class) GETSTRUCT(tuple))->relrowsecurity;
	ReleaseSysCache(tuple);

	return result;
}

/*
 * Return the varno of the base relation in a query that check_view_query
 * accepted.
 */
static int
base_varno(Query *query)
{
	return castNode(RangeTblRef, linitial(query->jointree->fromlist))->rtindex;
}

typedef struct
{
	int			varno;			/* varno of the base relation */
	Oid			relid;			/* the base relation */
} base_vars_context;

/*
 * Check the Vars of an expression over the base relation: no outer or other
 * relations, no system columns, no virtual generated columns (the planner,
 * not the rewriter, expands those, so the stored expression would name a
 * column that has no stored value).
 */
static bool
check_base_vars_walker(Node *node, base_vars_context *context)
{
	if (node == NULL)
		return false;
	if (IsA(node, Var))
	{
		Var		   *var = (Var *) node;

		if (var->varlevelsup != 0 || var->varno != context->varno)
			elog(ERROR, "unexpected Var in incrementally maintained materialized view");
		if (var->varattno <= 0)
			ivm_unsupported("System columns and whole-row references are not supported.");
		if (get_attgenerated(context->relid, var->varattno) ==
			ATTRIBUTE_GENERATED_VIRTUAL)
			ivm_unsupported("Virtual generated column \"%s\" is not supported.",
							get_attname(context->relid, var->varattno, false));
		return false;
	}
	return expression_tree_walker(node, check_base_vars_walker, context);
}

/*
 * Return a copy of an expression over the base relation, checked, with its
 * Vars renumbered to varno 1.
 */
static Node *
to_base_varno(Node *node, int varno, Oid relid)
{
	base_vars_context context;

	context.varno = varno;
	context.relid = relid;
	node = copyObject(node);
	(void) check_base_vars_walker(node, &context);
	if (varno != 1)
		ChangeVarNodes(node, varno, 1, 0);
	return node;
}

/*
 * Build the maintenance program of an accepted query.
 */
static IvmProgram *
build_program(Query *query, Oid baserel)
{
	IvmProgram *program = makeNode(IvmProgram);
	int			varno = base_varno(query);
	bool		recomputes = false;
	ListCell   *lc;

	program->baserel = baserel;
	if (query->jointree->quals)
		program->qual = to_base_varno(query->jointree->quals, varno, baserel);

	/* GROUP BY keys must be plain columns of the base table. */
	foreach(lc, query->groupClause)
	{
		SortGroupClause *sgc = lfirst_node(SortGroupClause, lc);
		TargetEntry *tle = get_sortgroupclause_tle(sgc, query->targetList);
		Node	   *expr = flatten_group_exprs(NULL, query, (Node *) tle->expr);
		Var		   *var;

		if (!IsA(expr, Var))
			ivm_unsupported("GROUP BY expressions are not supported.");
		var = castNode(Var, to_base_varno(expr, varno, baserel));
		check_group_key_type(baserel, var->varattno);
		program->groupcols = lappend_int(program->groupcols, var->varattno);
	}

	/* Each output column is a grouping column or an aggregate. */
	foreach(lc, query->targetList)
	{
		TargetEntry *tle = lfirst_node(TargetEntry, lc);
		Node	   *expr = (Node *) tle->expr;

		if (tle->resjunk)
			continue;

		if (tle->ressortgroupref != 0)
		{
			/* a GROUP BY key (ORDER BY was rejected earlier) */
			int			pos = 0;
			ListCell   *gc;

			foreach(gc, query->groupClause)
			{
				pos++;
				if (lfirst_node(SortGroupClause, gc)->tleSortGroupRef ==
					tle->ressortgroupref)
					break;
			}
			if (gc == NULL)
				elog(ERROR, "ORDER/GROUP BY expression not found in list");
			program->viewcols = lappend_int(program->viewcols, pos);
		}
		else if (IsA(expr, Aggref))
		{
			IvmAgg	   *agg = build_agg((Aggref *) expr, &recomputes);

			if (agg->arg)
				agg->arg = (Expr *) to_base_varno((Node *) agg->arg, varno, baserel);
			program->aggs = lappend(program->aggs, agg);
			program->viewcols = lappend_int(program->viewcols,
											-list_length(program->aggs));
		}
		else
		{
			/*
			 * A second output column naming a grouping column carries no
			 * ressortgroupref; match it to the key by expression.
			 */
			Node	   *flat = flatten_group_exprs(NULL, query, expr);
			int			pos = 0;
			ListCell   *gc;

			if (IsA(flat, Var) && ((Var *) flat)->varno == varno)
			{
				foreach(gc, program->groupcols)
				{
					pos++;
					if (lfirst_int(gc) == ((Var *) flat)->varattno)
						break;
				}
				if (gc != NULL)
				{
					program->viewcols = lappend_int(program->viewcols, pos);
					continue;
				}
			}
			ivm_unsupported("Column \"%s\" must be a grouping column or an aggregate.",
							tle->resname);
		}
	}

	/*
	 * Recomputing a group reads base rows that other transactions may be
	 * changing, so such a view needs the class 2 protocol.
	 */
	program->ivmclass = recomputes ? IVM_CLASS_READS_BASE :
		IVM_CLASS_SELF_MAINTAINABLE;

	/*
	 * The view's rows are identified by their group key, so every GROUP BY
	 * key must be an output column.
	 */
	for (int i = 1; i <= list_length(program->groupcols); i++)
	{
		if (!list_member_int(program->viewcols, i))
		{
			AttrNumber	attno = list_nth_int(program->groupcols, i - 1);

			ivm_unsupported("Grouping column \"%s\" must be an output column.",
							get_attname(baserel, attno, false));
		}
	}

	return program;
}

/* Load the SQL-typed moving state for the supported aggregate family. */
static void
load_aggregate_state(IvmAgg *agg)
{
	HeapTuple	tuple;
	Form_pg_aggregate form;
	Datum		value;
	bool		isnull;

	switch (agg->aggfnoid)
	{
		case F_COUNT_:
		case F_COUNT_ANY:
		case F_SUM_INT2:
		case F_SUM_INT4:
		case F_AVG_INT2:
		case F_AVG_INT4:
			break;
		default:
			return;
	}
	tuple = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(agg->aggfnoid));
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "cache lookup failed for aggregate %u", agg->aggfnoid);
	form = (Form_pg_aggregate) GETSTRUCT(tuple);
	agg->statetype = form->aggmtranstype;
	agg->transfn = form->aggmtransfn;
	agg->invtransfn = form->aggminvtransfn;
	agg->finalfn = form->aggmfinalfn;
	value = SysCacheGetAttr(AGGFNOID, tuple, Anum_pg_aggregate_aggminitval, &isnull);
	Assert(!isnull && agg->statetype != INTERNALOID);
	agg->initval = TextDatumGetCString(value);
	ReleaseSysCache(tuple);
}

/*
 * Check an aggregate call and describe how it is maintained.
 */
static IvmAgg *
build_agg(Aggref *aggref, bool *recomputes)
{
	IvmAgg	   *agg = makeNode(IvmAgg);
	bool		invertible;

	if (aggref->aggkind != AGGKIND_NORMAL)
		ivm_unsupported("Aggregate function %s is not supported.",
						format_procedure(aggref->aggfnoid));
	if (aggref->aggdistinct)
		ivm_unsupported("DISTINCT in an aggregate is not supported.");
	if (aggref->aggorder)
		ivm_unsupported("ORDER BY in an aggregate is not supported.");
	if (aggref->aggfilter)
		ivm_unsupported("FILTER in an aggregate is not supported.");

	switch (aggref->aggfnoid)
	{
			/*
			 * count, and sum and avg over integers and interval, have an
			 * inverse transition function that always succeeds.
			 */
		case F_COUNT_:
		case F_COUNT_ANY:
		case F_SUM_INT2:
		case F_SUM_INT4:
		case F_SUM_INT8:
		case F_SUM_INTERVAL:
		case F_AVG_INT2:
		case F_AVG_INT4:
		case F_AVG_INT8:
		case F_AVG_INTERVAL:
			invertible = true;
			break;

			/*
			 * The numeric inverse gives up when it removes the only input
			 * with the largest display scale (numeric_accum_inv); the group
			 * is then recomputed.  Maintenance is otherwise incremental.
			 */
		case F_SUM_NUMERIC:
		case F_AVG_NUMERIC:
			invertible = true;
			*recomputes = true;
			break;

			/*
			 * Built-in aggregates with a sort operator (min, max, bool_and,
			 * bool_or, every) are recomputed per group when an input goes
			 * away.  User-defined aggregates are not accepted: the volatility
			 * of their support functions is not visible here, since CREATE
			 * AGGREGATE marks the aggregate itself immutable.
			 */
		default:
			if (aggref->aggfnoid >= FirstUnpinnedObjectId ||
				!OidIsValid(get_agg_sortop(aggref->aggfnoid)))
				ivm_unsupported("Aggregate function %s is not supported.",
								format_procedure(aggref->aggfnoid));
			invertible = false;
			*recomputes = true;
			break;
	}

	agg->aggfnoid = aggref->aggfnoid;
	agg->aggtype = aggref->aggtype;
	agg->aggcollid = aggref->aggcollid;
	agg->inputcollid = aggref->inputcollid;
	agg->invertible = invertible;
	load_aggregate_state(agg);

	if (aggref->args != NIL)
	{
		if (list_length(aggref->args) != 1)
			ivm_unsupported("Aggregate function %s is not supported.",
							format_procedure(aggref->aggfnoid));
		agg->arg = linitial_node(TargetEntry, aggref->args)->expr;
	}

	return agg;
}

/*
 * Return the sort operator of an aggregate (pg_aggregate.aggsortop), or
 * InvalidOid if it has none.
 */
static Oid
get_agg_sortop(Oid aggfnoid)
{
	HeapTuple	tuple;
	Oid			sortop;

	tuple = SearchSysCache1(AGGFNOID, ObjectIdGetDatum(aggfnoid));
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "cache lookup failed for aggregate %u", aggfnoid);
	sortop = ((Form_pg_aggregate) GETSTRUCT(tuple))->aggsortop;
	ReleaseSysCache(tuple);

	return sortop;
}

/*
 * A group key is looked up by value in the view, so equal keys must have
 * identical bytes: the type needs a default btree opclass whose equality is
 * image equality (BTEQUALIMAGE_PROC returns true), as btree deduplication
 * requires.  That excludes numeric, floats, interval, and text under a
 * nondeterministic collation.
 */
static void
check_group_key_type(Oid baserel, AttrNumber attno)
{
	Oid			typid;
	int32		typmod;
	Oid			collid;
	Oid			opclass;
	Oid			opfamily;
	Oid			opcintype;
	Oid			equalimageproc;

	get_atttypetypmodcoll(baserel, attno, &typid, &typmod, &collid);

	opclass = GetDefaultOpClass(typid, BTREE_AM_OID);
	if (OidIsValid(opclass))
	{
		opfamily = get_opclass_family(opclass);
		opcintype = get_opclass_input_type(opclass);
		equalimageproc = get_opfamily_proc(opfamily, opcintype, opcintype,
										   BTEQUALIMAGE_PROC);
		if (OidIsValid(equalimageproc) &&
			DatumGetBool(OidFunctionCall1Coll(equalimageproc, collid,
											  ObjectIdGetDatum(opcintype))))
			return;
	}

	if (OidIsValid(collid) && !get_collation_isdeterministic(collid))
		ivm_unsupported("Grouping column \"%s\" uses nondeterministic collation \"%s\", which cannot be used as an incremental group key.",
						get_attname(baserel, attno, false),
						get_collation_name(collid));
	ivm_unsupported("Grouping column \"%s\" has type %s, which cannot be used as an incremental group key.",
					get_attname(baserel, attno, false),
					format_type_be(typid));
}

/*
 * Insert the pg_matview_ivm row of a new view.
 */
static void
store_program(Oid matviewOid, IvmProgram *program, Oid keyindex, bool stale)
{
	Relation	rel;
	HeapTuple	tuple;
	Datum		values[Natts_pg_matview_ivm] = {0};
	bool		nulls[Natts_pg_matview_ivm] = {0};
	char	   *programstr;

	programstr = nodeToString(program);

#ifdef USE_ASSERT_CHECKING
	{
		/* the stored form must read back as the same program */
		Node	   *readback = stringToNode(programstr);

		Assert(equal(readback, program));
		pfree(readback);
	}
#endif

	values[Anum_pg_matview_ivm_ivmrelid - 1] = ObjectIdGetDatum(matviewOid);
	values[Anum_pg_matview_ivm_ivmkeyidx - 1] = ObjectIdGetDatum(keyindex);
	values[Anum_pg_matview_ivm_ivmclass - 1] = Int16GetDatum(program->ivmclass);
	values[Anum_pg_matview_ivm_ivmstale - 1] = BoolGetDatum(stale);
	values[Anum_pg_matview_ivm_ivmbaserels - 1] =
		PointerGetDatum(buildoidvector(&program->baserel, 1));
	values[Anum_pg_matview_ivm_ivmprogram - 1] =
		CStringGetTextDatum(programstr);

	rel = table_open(MatViewIvmRelationId, RowExclusiveLock);
	tuple = heap_form_tuple(RelationGetDescr(rel), values, nulls);
	{
		HeapTuple	old = SearchSysCache1(MATVIEWIVMRELID, ObjectIdGetDatum(matviewOid));

		if (HeapTupleIsValid(old))
		{
			CatalogTupleUpdate(rel, &old->t_self, tuple);
			ReleaseSysCache(old);
		}
		else
			CatalogTupleInsert(rel, tuple);
	}
	heap_freetuple(tuple);
	table_close(rel, RowExclusiveLock);

	pfree(programstr);
}

/*
 * Mark a base table as having an incrementally maintained view, and make
 * every backend rebuild its relcache entry so it sees that.
 */
static void
set_relhasivm(Oid relid)
{
	Relation	pg_class;
	HeapTuple	tuple;
	Form_pg_class classForm;

	pg_class = table_open(RelationRelationId, RowExclusiveLock);
	tuple = SearchSysCacheCopy1(RELOID, ObjectIdGetDatum(relid));
	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "cache lookup failed for relation %u", relid);
	classForm = (Form_pg_class) GETSTRUCT(tuple);

	if (!classForm->relhasivm)
	{
		classForm->relhasivm = true;
		CatalogTupleUpdate(pg_class, &tuple->t_self, tuple);
	}
	else
		CacheInvalidateRelcacheByTuple(tuple);

	heap_freetuple(tuple);
	table_close(pg_class, RowExclusiveLock);
}

/*
 * IsIncrementalMatView
 *		Does the materialized view have a stored maintenance program?
 */
bool
IsIncrementalMatView(Oid matviewOid)
{
	return SearchSysCacheExists1(MATVIEWIVMRELID, ObjectIdGetDatum(matviewOid));
}

/*
 * CheckNoIncrementalMatViews
 *		Refuse DDL that would make a table something an incrementally
 *		maintained view on it could not have been created over.
 *
 * detail is the (translated) reason, for the error message.  Without this,
 * a dump of the database would fail to restore, since it recreates the view
 * after the table's new state.
 */
void
CheckNoIncrementalMatViews(Relation rel, const char *detail)
{
	Relation	ivmrel;
	SysScanDesc scan;
	HeapTuple	tuple;
	Oid			relid = RelationGetRelid(rel);

	/* relhasivm is set for every base table, and only cleared never */
	if (!rel->rd_rel->relhasivm)
		return;

	ivmrel = table_open(MatViewIvmRelationId, AccessShareLock);
	scan = systable_beginscan(ivmrel, InvalidOid, false, NULL, 0, NULL);
	while (HeapTupleIsValid(tuple = systable_getnext(scan)))
	{
		Form_pg_matview_ivm form = (Form_pg_matview_ivm) GETSTRUCT(tuple);

		for (int i = 0; i < form->ivmbaserels.dim1; i++)
		{
			if (form->ivmbaserels.values[i] == relid)
				ereport(ERROR,
						(errcode(ERRCODE_DEPENDENT_OBJECTS_STILL_EXIST),
						 errmsg("cannot alter table \"%s\" because incrementally maintained materialized view \"%s\" depends on it",
								RelationGetRelationName(rel),
								get_rel_name(form->ivmrelid)),
						 errdetail_internal("%s", detail)));
		}
	}
	systable_endscan(scan);
	table_close(ivmrel, AccessShareLock);
}

/*
 * RemoveMatViewIvmEntry
 *		Delete the pg_matview_ivm row of a materialized view being dropped,
 *		if it has one.
 */
void
RemoveMatViewIvmEntry(Oid matviewOid)
{
	Relation	rel;
	HeapTuple	tuple;

	tuple = SearchSysCache1(MATVIEWIVMRELID, ObjectIdGetDatum(matviewOid));
	if (!HeapTupleIsValid(tuple))
		return;

	rel = table_open(MatViewIvmRelationId, RowExclusiveLock);
	CatalogTupleDelete(rel, &tuple->t_self);
	ReleaseSysCache(tuple);
	table_close(rel, RowExclusiveLock);
}

/* Return an index description for fixed-width keys and supported moving states. */
static IndexInfo *
count_key_info(Relation rel, IvmProgram *program)
{
	int			nkeys = list_length(program->groupcols);
	int			width = 0;
	ListCell   *lc;
	IndexInfo  *info;

	if (nkeys == 0 || nkeys > INDEX_MAX_KEYS || program->aggs == NIL)
		return NULL;
	foreach(lc, program->aggs)
	{
		IvmAgg	   *agg = lfirst_node(IvmAgg, lc);

		if (!OidIsValid(agg->statetype))
			return NULL;
	}

	info = makeIndexInfo(nkeys, nkeys, BTREE_AM_OID, NIL, NIL,
						 true, true, true, false, false, false);
	for (int key = 1; key <= nkeys; key++)
	{
		int			col = 0;
		ListCell   *vc;
		Form_pg_attribute att;

		foreach(vc, program->viewcols)
		{
			col++;
			if (lfirst_int(vc) == key)
				break;
		}
		Assert(vc != NULL);
		att = TupleDescAttr(RelationGetDescr(rel), col - 1);
		/* A future input must not exceed btree's index tuple size limit. */
		if (att->attlen <= 0 ||
			(width += MAXALIGN(att->attlen)) > (BLCKSZ / 8))
			return NULL;
		info->ii_IndexAttrNumbers[key - 1] = col;
	}
	return info;
}

/* Keep private names deterministic without reserving any public column names. */
static char *
state_attribute_name(Relation rel, int attnum)
{
	char	   *name;
	int			suffix = 0;
	bool		collision;

	do
	{
		name = psprintf("pg_ivm_state_%d_%d", attnum, suffix++);
		collision = false;
		for (int i = 0; i < RelationGetDescr(rel)->natts; i++)
		{
			Form_pg_attribute att = TupleDescAttr(RelationGetDescr(rel), i);

			if (strcmp(NameStr(att->attname), name) == 0)
			{
				collision = true;
				pfree(name);
				break;
			}
		}
	} while (collision);
	return name;
}

/* Append state only when every aggregate and key has a delta implementation. */
static void
install_aggregate_state(Oid matviewOid, IvmProgram *program)
{
	Relation	rel = table_open(matviewOid, NoLock);
	Relation	attrs;
	Relation	classes;
	HeapTuple	tuple;
	TupleDesc	desc;
	Form_pg_class form;
	ListCell   *lc;
	int			first = RelationGetDescr(rel)->natts;
	int			nattrs = 1 + 2 * list_length(program->aggs);
	int			col = 1;
	bool		countonly = true;
	XLogRecPtr	version;

	foreach(lc, program->aggs)
	{
		if (lfirst_node(IvmAgg, lc)->aggfnoid != F_COUNT_)
			countonly = false;
	}
	if (countonly || first + nattrs > MaxHeapAttributeNumber ||
		count_key_info(rel, program) == NULL ||
		(IsBinaryUpgrade && !OidIsValid(binary_upgrade_next_ivm_index_oid)))
	{
		table_close(rel, NoLock);
		return;
	}
	desc = CreateTemplateTupleDesc(nattrs);
	program->cardinality = first + 1;
	TupleDescInitEntry(desc, 1, state_attribute_name(rel, first + 1), INT8OID, -1, 0);
	foreach(lc, program->aggs)
	{
		IvmAgg	   *agg = lfirst_node(IvmAgg, lc);

		agg->statecol = first + ++col;
		TupleDescInitEntry(desc, col, state_attribute_name(rel, first + col),
						   agg->statetype, -1, 0);
		agg->countcol = first + ++col;
		TupleDescInitEntry(desc, col, state_attribute_name(rel, first + col), INT8OID, -1, 0);
	}
	version = GetNextAttributeVersion();
	for (int i = 0; i < nattrs; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);

		att->attnum = first + i + 1;
		att->attisinternal = true;
		att->attversion = version;
	}
	attrs = table_open(AttributeRelationId, RowExclusiveLock);
	InsertPgAttributeTuples(attrs, desc, matviewOid, NULL, NULL);
	table_close(attrs, RowExclusiveLock);
	classes = table_open(RelationRelationId, RowExclusiveLock);
	tuple = SearchSysCacheCopy1(RELOID, ObjectIdGetDatum(matviewOid));
	form = (Form_pg_class) GETSTRUCT(tuple);
	form->relnatts = first + nattrs;
	CatalogTupleUpdate(classes, &tuple->t_self, tuple);
	heap_freetuple(tuple);
	table_close(classes, RowExclusiveLock);
	FreeTupleDesc(desc);
	table_close(rel, NoLock);
	CommandCounterIncrement();
}

/*
 * Build the owned index for visible counts or installed moving states.
 * Other accepted queries retain recomputation and its existing type limits.
 */
static Oid
create_key_index(Oid matviewOid, IvmProgram *program)
{
	Relation	rel;
	IndexInfo  *info;
	List	   *names = NIL;
	Oid			collations[INDEX_MAX_KEYS];
	Oid			opclasses[INDEX_MAX_KEYS];
	int16		options[INDEX_MAX_KEYS] = {0};
	Oid			indexoid;
	Oid			tablespace;
	Oid			saved_index_oid = InvalidOid;
	RelFileNumber saved_index_file = InvalidRelFileNumber;
	ObjectAddress indexaddr;
	ObjectAddress viewaddr;
	char	   *name;

	rel = table_open(matviewOid, NoLock);
	info = count_key_info(rel, program);
	if (program->cardinality == 0)
	{
		ListCell   *lc;

		foreach(lc, program->aggs)
		{
			if (lfirst_node(IvmAgg, lc)->aggfnoid != F_COUNT_)
				info = NULL;
		}
	}
	if (info == NULL)
	{
		table_close(rel, NoLock);
		return InvalidOid;
	}
	for (int i = 0; i < info->ii_NumIndexKeyAttrs; i++)
	{
		Form_pg_attribute att = TupleDescAttr(RelationGetDescr(rel),
											  info->ii_IndexAttrNumbers[i] - 1);

		collations[i] = att->attcollation;
		opclasses[i] = GetDefaultOpClass(att->atttypid, BTREE_AM_OID);
		names = lappend(names, pstrdup(NameStr(att->attname)));
	}
	name = ChooseRelationName(RelationGetRelationName(rel), NULL, "ivm_key",
							  RelationGetNamespace(rel), false);
	tablespace = rel->rd_rel->reltablespace;
	if (IsBinaryUpgrade)
	{
		if (!OidIsValid(binary_upgrade_next_ivm_index_oid) ||
			!RelFileNumberIsValid(binary_upgrade_next_ivm_index_relfilenumber))
			ereport(ERROR,
					(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
					 errmsg("incremental view index identity not set in binary upgrade mode")));

		/*
		 * Use dedicated identity slots, leaving TOAST identity untouched.
		 * index_create must still create storage.
		 */
		saved_index_oid = binary_upgrade_next_index_pg_class_oid;
		saved_index_file = binary_upgrade_next_index_pg_class_relfilenumber;
		binary_upgrade_next_index_pg_class_oid = binary_upgrade_next_ivm_index_oid;
		binary_upgrade_next_index_pg_class_relfilenumber =
			binary_upgrade_next_ivm_index_relfilenumber;
		tablespace = binary_upgrade_next_ivm_index_tablespace;
		binary_upgrade_next_ivm_index_oid = InvalidOid;
		binary_upgrade_next_ivm_index_relfilenumber = InvalidRelFileNumber;
		binary_upgrade_next_ivm_index_tablespace = InvalidOid;
	}
	indexoid = index_create(rel, name, InvalidOid, InvalidOid, InvalidOid,
							InvalidRelFileNumber, info, names, BTREE_AM_OID, tablespace,
							collations, opclasses, NULL, options, NULL, (Datum) 0,
							0, 0, false, true, NULL);
	if (IsBinaryUpgrade)
	{
		binary_upgrade_next_index_pg_class_oid = saved_index_oid;
		binary_upgrade_next_index_pg_class_relfilenumber = saved_index_file;
	}
	ObjectAddressSet(indexaddr, RelationRelationId, indexoid);
	ObjectAddressSet(viewaddr, RelationRelationId, matviewOid);
	recordDependencyOn(&indexaddr, &viewaddr, DEPENDENCY_INTERNAL);
	table_close(rel, NoLock);
	return indexoid;
}

/*
 * Restore the name of the index that CREATE MATERIALIZED VIEW made for us.
 * Only the view's owner may rename that index, with the usual schema privilege.
 */
Datum
pg_restore_matview_ivm_index(PG_FUNCTION_ARGS)
{
	Oid			viewoid = PG_GETARG_OID(0);
	text	   *newname = PG_GETARG_TEXT_PP(1);
	char	   *name;
	Relation	viewrel;
	Relation	indexrel;
	HeapTuple	tuple;
	Oid			indexoid = InvalidOid;
	AclResult	aclresult;

	PreventCommandIfReadOnly("pg_restore_matview_ivm_index()");
	PreventCommandIfParallelMode("pg_restore_matview_ivm_index()");
	if (VARSIZE_ANY_EXHDR(newname) == 0 || VARSIZE_ANY_EXHDR(newname) >= NAMEDATALEN)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("index name must contain between 1 and %d bytes", NAMEDATALEN - 1)));
	name = text_to_cstring(newname);

	/* Exclude concurrent reindex swaps before reading the catalog pointer. */
	viewrel = table_open(viewoid, ShareUpdateExclusiveLock);
	if (viewrel->rd_rel->relkind != RELKIND_MATVIEW)
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("\"%s\" is not a materialized view", RelationGetRelationName(viewrel))));
	if (!object_ownercheck(RelationRelationId, viewoid, GetUserId()))
		aclcheck_error(ACLCHECK_NOT_OWNER, OBJECT_MATVIEW, RelationGetRelationName(viewrel));
	aclresult = object_aclcheck(NamespaceRelationId, RelationGetNamespace(viewrel),
								GetUserId(), ACL_CREATE);
	if (aclresult != ACLCHECK_OK)
		aclcheck_error(aclresult, OBJECT_SCHEMA,
					   get_namespace_name(RelationGetNamespace(viewrel)));

	tuple = SearchSysCache1(MATVIEWIVMRELID, ObjectIdGetDatum(viewoid));
	if (HeapTupleIsValid(tuple))
	{
		indexoid = ((Form_pg_matview_ivm) GETSTRUCT(tuple))->ivmkeyidx;
		ReleaseSysCache(tuple);
	}
	if (!OidIsValid(indexoid))
		ereport(ERROR,
				(errcode(ERRCODE_WRONG_OBJECT_TYPE),
				 errmsg("materialized view \"%s\" has no incremental maintenance index",
						RelationGetRelationName(viewrel))));
	indexrel = index_open(indexoid, ShareUpdateExclusiveLock);
	Assert(indexrel->rd_index->indrelid == viewoid);
	if (strcmp(RelationGetRelationName(indexrel), name) != 0)
		RenameRelationInternal(indexoid, name, false, true);
	index_close(indexrel, NoLock);
	table_close(viewrel, NoLock);
	PG_RETURN_VOID();
}

/* Walk only recorded callable dependencies, not opaque procedural bodies. */
static List *
callable_dependencies(Oid classid, Oid objectid, bool reverse)
{
	List	   *objects = NIL;
	ListCell   *lc;
	ObjectAddresses *seen = new_object_addresses();
	ObjectAddress *first = palloc_object(ObjectAddress);
	Relation	dep = table_open(DependRelationId, AccessShareLock);

	ObjectAddressSet(*first, classid, objectid);
	objects = lappend(objects, first);
	add_exact_object_address(first, seen);
	foreach(lc, objects)
	{
		ObjectAddress *object = lfirst(lc);
		SysScanDesc scan;
		ScanKeyData keys[2];
		HeapTuple	tuple;

		if (!reverse && object->classId == ProcedureRelationId)
		{
			if (!ConditionalLockDatabaseObject(ProcedureRelationId, object->objectId,
											   0, AccessShareLock))
				ereport(ERROR,
						(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
						 errmsg("function used by incremental view is being changed"),
						 errhint("Retry the transaction.")));
			AcceptInvalidationMessages();
		}
		ScanKeyInit(&keys[0], reverse ? Anum_pg_depend_refclassid : Anum_pg_depend_classid,
					BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(object->classId));
		ScanKeyInit(&keys[1], reverse ? Anum_pg_depend_refobjid : Anum_pg_depend_objid,
					BTEqualStrategyNumber, F_OIDEQ, ObjectIdGetDatum(object->objectId));
		scan = systable_beginscan(dep,
								  reverse ? DependReferenceIndexId : DependDependerIndexId,
								  true, NULL, 2, keys);
		while (HeapTupleIsValid(tuple = systable_getnext(scan)))
		{
			Form_pg_depend form = (Form_pg_depend) GETSTRUCT(tuple);
			ObjectAddress next;
			ObjectAddress *copy;

			ObjectAddressSet(next, reverse ? form->classid : form->refclassid,
							 reverse ? form->objid : form->refobjid);
			if (next.classId != ProcedureRelationId &&
				next.classId != OperatorRelationId &&
				!(reverse && next.classId == RewriteRelationId))
				continue;
			if (object_address_present(&next, seen))
				continue;
			add_exact_object_address(&next, seen);
			copy = palloc_object(ObjectAddress);
			*copy = next;
			objects = lappend(objects, copy);
		}
		systable_endscan(scan);
	}
	table_close(dep, AccessShareLock);
	free_object_addresses(seen);
	return objects;
}

/* Lock every recorded function before checking its current definition. */
static List *
lock_view_functions(Oid matviewOid)
{
	Relation	rel = table_open(matviewOid, NoLock);
	Oid			ruleid = rel->rd_rules->rules[0]->ruleId;

	table_close(rel, NoLock);
	return callable_dependencies(RewriteRelationId, ruleid, false);
}

/* Check recorded callees too: a wrapper's IMMUTABLE flag does not certify them. */
static void
check_function_volatility(List *objects, bool stale)
{
	ListCell   *lc;

	if (!stale)
	{
		foreach(lc, objects)
		{
			ObjectAddress *object = lfirst(lc);

			if (object->classId == ProcedureRelationId &&
				func_volatile(object->objectId) != PROVOLATILE_IMMUTABLE)
				ivm_unsupported("Functions in an incrementally maintained materialized view must be immutable.");
		}
	}
	list_free_deep(objects);
}

/* Replacement owns the function lock before inspecting the dependency graph. */
void
IvmInvalidateFunction(Oid functionOid)
{
	List	   *objects;
	List	   *views = NIL;
	ListCell   *lc;

	AcceptInvalidationMessages();
	objects = callable_dependencies(ProcedureRelationId, functionOid, true);
	foreach(lc, objects)
	{
		ObjectAddress *object = lfirst(lc);
		HeapTuple	tuple;
		Oid			viewoid;

		if (object->classId != RewriteRelationId)
			continue;
		{
			Relation	rules = table_open(RewriteRelationId, AccessShareLock);
			ScanKeyData key;
			SysScanDesc scan;

			ScanKeyInit(&key, Anum_pg_rewrite_oid, BTEqualStrategyNumber,
						F_OIDEQ, ObjectIdGetDatum(object->objectId));
			scan = systable_beginscan(rules, RewriteOidIndexId, true, NULL, 1, &key);
			tuple = systable_getnext(scan);
			viewoid = HeapTupleIsValid(tuple) ?
				((Form_pg_rewrite) GETSTRUCT(tuple))->ev_class : InvalidOid;
			systable_endscan(scan);
			table_close(rules, AccessShareLock);
		}
		if (IsIncrementalMatView(viewoid))
			views = list_append_unique_oid(views, viewoid);
	}
	list_sort(views, list_oid_cmp);
	foreach(lc, views)
	{
		Oid			viewoid = lfirst_oid(lc);

		/* CREATE and REFRESH already own relation locks, so never wait here. */
		if (!ConditionalLockRelationOid(viewoid, AccessExclusiveLock))
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("incremental view is in use during function change"),
					 errhint("Retry the transaction.")));
		{
			Relation	view = table_open(viewoid, NoLock);

			CheckTableNotInUse(view, "change function used by incremental view");
			table_close(view, NoLock);
		}
		IvmSetStale(viewoid, true);
	}
	list_free(views);
	list_free_deep(objects);
}

/* Read the latest committed catalog state while holding the view lock. */
bool
IvmIsStale(Oid matviewOid)
{
	HeapTuple	tuple = SearchSysCache1(MATVIEWIVMRELID, ObjectIdGetDatum(matviewOid));
	bool		stale;

	if (!HeapTupleIsValid(tuple))
		return false;
	stale = ((Form_pg_matview_ivm) GETSTRUCT(tuple))->ivmstale;
	ReleaseSysCache(tuple);
	return stale;
}

/* A new tuple certifies population even when the stale flag was already false. */
void
IvmSetStale(Oid matviewOid, bool stale)
{
	Relation	rel = table_open(MatViewIvmRelationId, RowExclusiveLock);
	HeapTuple	tuple = SearchSysCacheCopy1(MATVIEWIVMRELID, ObjectIdGetDatum(matviewOid));

	if (!HeapTupleIsValid(tuple))
		elog(ERROR, "cache lookup failed for incremental view %u", matviewOid);
	((Form_pg_matview_ivm) GETSTRUCT(tuple))->ivmstale = stale;
	CatalogTupleUpdate(rel, &tuple->t_self, tuple);
	heap_freetuple(tuple);
	table_close(rel, RowExclusiveLock);
	CacheInvalidateRelcacheByRelid(matviewOid);
	CommandCounterIncrement();
}

/* Recompile without changing hidden attribute numbers or owned index identity. */
void
IvmRecompile(Relation matview, Query *viewQuery)
{
	Oid			viewoid = RelationGetRelid(matview);
	HeapTuple	tuple;
	IvmProgram *old;
	IvmProgram *program;
	Query	   *query;
	ListCell   *lc;
	ListCell   *oc;
	Oid			keyindex;
	bool		stale;
	Datum		programdatum;
	List	   *functions = lock_view_functions(viewoid);

	query = rewrite_view_query(viewQuery);
	program = build_program(query, check_view_query(query, false));
	check_function_volatility(functions, false);
	tuple = SearchSysCache1(MATVIEWIVMRELID, ObjectIdGetDatum(viewoid));
	programdatum = SysCacheGetAttrNotNull(MATVIEWIVMRELID, tuple,
										  Anum_pg_matview_ivm_ivmprogram);
	old = castNode(IvmProgram, stringToNode(TextDatumGetCString(programdatum)));
	keyindex = ((Form_pg_matview_ivm) GETSTRUCT(tuple))->ivmkeyidx;
	stale = ((Form_pg_matview_ivm) GETSTRUCT(tuple))->ivmstale;
	ReleaseSysCache(tuple);
	if (old->baserel != program->baserel ||
		!equal(old->groupcols, program->groupcols) ||
		!equal(old->viewcols, program->viewcols) ||
		list_length(old->aggs) != list_length(program->aggs))
		ivm_unsupported("The stored aggregate layout has changed.");
	program->cardinality = old->cardinality;
	forboth(lc, program->aggs, oc, old->aggs)
	{
		IvmAgg	   *agg = lfirst_node(IvmAgg, lc);
		IvmAgg	   *oldagg = lfirst_node(IvmAgg, oc);

		if (agg->aggfnoid != oldagg->aggfnoid || agg->statetype != oldagg->statetype ||
			agg->aggtype != oldagg->aggtype)
			ivm_unsupported("The stored aggregate layout has changed.");
		agg->statecol = oldagg->statecol;
		agg->countcol = oldagg->countcol;
	}
	store_program(viewoid, program, keyindex, stale);
	CommandCounterIncrement();
}

/*
 * A fresh catalog row must also belong to the scan's snapshot.  Otherwise an
 * old snapshot could see pre-replacement rows after a concurrent repair.
 */
void
IvmCheckScannable(Relation matview, Snapshot snapshot)
{
	Relation	catalog;
	SysScanDesc scan;
	ScanKeyData key;
	HeapTuple	tuple;
	bool		valid;

	if (!RelationIsIncrementalMatView(matview))
		return;
	catalog = table_open(MatViewIvmRelationId, AccessShareLock);
	ScanKeyInit(&key, Anum_pg_matview_ivm_ivmrelid, BTEqualStrategyNumber,
				F_OIDEQ, ObjectIdGetDatum(RelationGetRelid(matview)));
	scan = systable_beginscan(catalog, MatViewIvmRelidIndexId, true, snapshot, 1, &key);
	tuple = systable_getnext(scan);
	valid = HeapTupleIsValid(tuple) &&
		!((Form_pg_matview_ivm) GETSTRUCT(tuple))->ivmstale &&
		systable_recheck_tuple(scan, tuple);
	systable_endscan(scan);
	table_close(catalog, AccessShareLock);
	if (!valid)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("incremental materialized view \"%s\" is stale for this snapshot",
						RelationGetRelationName(matview)),
				 errhint("Use REFRESH MATERIALIZED VIEW, then retry with a new snapshot.")));
}

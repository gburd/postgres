/*-------------------------------------------------------------------------
 *
 * matview_ivm.h
 *	  incremental maintenance of materialized views
 *
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * src/include/commands/matview_ivm.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef MATVIEW_IVM_H
#define MATVIEW_IVM_H

#include "nodes/parsenodes.h"
#include "utils/relcache.h"
#include "utils/snapshot.h"

extern void CompileIncrementalMatView(Oid matviewOid, Query *viewQuery, bool stale);
extern void IvmInvalidateFunction(Oid functionOid);
extern bool IvmIsStale(Oid matviewOid);
extern void IvmSetStale(Oid matviewOid, bool stale);
extern void IvmRecompile(Relation matview, Query *viewQuery);
extern void IvmCheckScannable(Relation matview, Snapshot snapshot);
extern PGDLLIMPORT Oid ivm_repair_target;
struct PlannedStmt;
extern PGDLLIMPORT struct PlannedStmt *ivm_repair_plan;
extern bool IsIncrementalMatView(Oid matviewOid);
struct _DestReceiver;
extern bool IvmHasAggregateState(Oid viewoid);
extern uint64 IvmPopulateMatView(Relation viewrel, Query *query,
								 struct _DestReceiver *dest, const char *queryString);
extern void CheckNoIncrementalMatViews(Relation rel, const char *detail);
extern void RemoveMatViewIvmEntry(Oid matviewOid);

/* values of ResultRelInfo.ri_IvmCapture */
#define IVM_CAPTURE_UNKNOWN		0
#define IVM_CAPTURE_YES			1
#define IVM_CAPTURE_NO			2

/* capture of base-table changes, matview_ivm_capture.c */
struct ResultRelInfo;
struct TupleTableSlot;
extern void IvmCaptureRow(struct ResultRelInfo *relinfo,
						  struct TupleTableSlot *oldslot,
						  struct TupleTableSlot *newslot);
extern void IvmCaptureRecompute(Relation rel);
extern void AtEOSubXact_IvmCapture(bool isCommit, SubTransactionId mySubid,
								   SubTransactionId parentSubid);
extern void AtEOXact_IvmCapture(bool isCommit);
extern bool IvmCapturedCounts(Oid relid, int64 *nold, int64 *nnew,
							  bool *recompute);

/* the changes to one table handed to the commit pass */
typedef struct IvmCapturedTable
{
	Oid			relid;
	struct Tuplestorestate *olds;	/* rows removed, or NULL */
	struct Tuplestorestate *news;	/* rows added, or NULL */
	bool		recompute;		/* changed outside the executor */
} IvmCapturedTable;

extern List *IvmTakeCapturedChanges(void);

/* the commit pass, matview_ivm_maintain.c */
extern bool PreCommit_MaintainMatViews(void);
extern void IvmRememberPopulation(Oid viewoid);
extern bool IvmWasPopulated(Oid viewoid);

#endif							/* MATVIEW_IVM_H */

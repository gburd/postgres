/*-------------------------------------------------------------------------
 *
 * method_xtc.c
 *    AIO - route data-file IO through libxtc's async file path when the
 *    issuing backend runs as an xtc fiber (USE_XTC_CARRIER).
 *
 * This is a "wrap" at the IoMethodOps vtable seam.  It does not change any
 * pgaio_io_* call site.  When the issuer is an xtc backend fiber,
 * xtc_aio_preadv/pwritev run
 * the IO on the xtc loop (parking the fiber, not blocking the carrier thread)
 * and return the total byte count or a negative errno -- the same iovec
 * signature and convention as pg_preadv/pg_pwritev.  The IO is completed by
 * the issuer before submit() returns, exactly like method_sync, so there is
 * nothing left in flight and no reordering.
 *
 * Off a fiber (process mode, aux backends, or any backend not on a carrier
 * loop) needs_synchronous_execution() returns true, so the executor uses the
 * existing synchronous fallback (pgaio_io_perform_synchronously()) and this
 * method's submit() is never reached -- process mode is byte-for-byte
 * unchanged.
 *
 * Because libxtc v1.2.0 provides vectored xtc_aio_preadv/pwritev (the async-
 * fiber analog of preadv(2)/pwritev(2)), submit() mirrors
 * pgaio_io_perform_synchronously() almost line for line -- the only change
 * from the synchronous path is which preadv/pwritev is called.  Issuer-async
 * reap is Step 3; WAL/fsync is Step 4 (see the design doc).
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *	  src/backend/storage/aio/method_xtc.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#ifdef USE_XTC_CARRIER

#include "postmaster/pg_xtc_carrier.h"	/* xtc_in_backend_fiber */
#include "storage/aio.h"
#include "storage/aio_internal.h"
#include "utils/backend_runtime.h"	/* PgCurrentWorkSnapshot, save/restore */
#include "utils/wait_event.h"

#include "xtc_aio.h"					/* xtc_aio_preadv / xtc_aio_pwritev */

#ifndef WIN32
#include <sys/uio.h>					/* preadv2 / RWF_NOWAIT (Linux glibc) */
#endif

/*
 * Cached-read fast path: avoid a fiber park+resume (and thus a futex wait/wake
 * round trip) for a data-file read the OS page cache can satisfy immediately.
 * OLTP issues many tiny, mostly-cached reads per transaction; parking the fiber
 * for each one drives the carrier scheduler's wake path (F1 counters, F2 queue
 * notify, re-lease) into a futex storm under high concurrency -- measured at
 * 36% __x64_sys_futex with 192 VUs, mt collapsing to ~1% of fork.
 * preadv2(RWF_NOWAIT) returns the data with NO park when it is already cached,
 * and -EAGAIN when the read WOULD block -- only then do we fall through to the
 * async park path, where yielding the carrier is actually worth the wake cost.
 */
#if defined(RWF_NOWAIT)
#define XTC_AIO_HAVE_NOWAIT 1
#endif

static bool pgaio_xtc_needs_synchronous_execution(PgAioHandle *ioh);
static int	pgaio_xtc_submit(uint16 num_staged_ios, PgAioHandle **staged_ios);

const IoMethodOps pgaio_xtc_ops = {
	.needs_synchronous_execution = pgaio_xtc_needs_synchronous_execution,
	.submit = pgaio_xtc_submit,
};

/*
 * The xtc method handles an IO when the issuer is running as an xtc backend
 * fiber and the op is READV or WRITEV (any iovec length).  Off a fiber, or for
 * an invalid op, fall back to the synchronous method -- which preserves the
 * existing behavior exactly (process mode, aux backends).
 */
static bool
pgaio_xtc_needs_synchronous_execution(PgAioHandle *ioh)
{
	if (!xtc_pg_in_backend_fiber())
		return true;

	switch ((PgAioOp) ioh->op)
	{
		case PGAIO_OP_READV:
		case PGAIO_OP_WRITEV:
			return false;
		case PGAIO_OP_INVALID:
			return true;
	}
	return true;
}

#ifdef XTC_AIO_HAVE_NOWAIT
/*
 * Total bytes an IO's iovec covers.
 */
static ssize_t
pgaio_xtc_iov_bytes(const struct iovec *iov, int iovcnt)
{
	ssize_t		want = 0;

	for (int k = 0; k < iovcnt; k++)
		want += iov[k].iov_len;
	return want;
}
#endif

/*
 * Try to complete one READV or WRITEV without parking.
 *
 * preadv2/pwritev2(RWF_NOWAIT) is a plain synchronous syscall that returns at
 * once when the page cache can serve the read or absorb the write, and fails
 * with EAGAIN when it would block.  Serving an IO here costs no fiber park
 * and no carrier-scheduler wake, which matters because OLTP issues many small,
 * mostly cached reads: parking for each one drove the scheduler's wake path
 * into a futex storm (36% __x64_sys_futex at 192 clients, threaded mode at
 * about 1% of fork).  No fiber switch happens, so no current-work save or
 * restore is needed.  Returns true if the IO was completed.
 *
 * Buffered pwritev2(RWF_NOWAIT) is less uniform across kernels than the read
 * side: some kernels always answer EAGAIN for a buffered write.  That is not a
 * correctness problem, since the caller then issues the full write from the
 * original offset (positional I/O is idempotent, and durability still waits
 * for the fsync), but the write fast path may never fire on such a kernel.
 */
static bool
pgaio_xtc_try_nowait(PgAioHandle *ioh, struct iovec *iov)
{
#ifdef XTC_AIO_HAVE_NOWAIT
	ssize_t		want;
	ssize_t		done;

	if ((PgAioOp) ioh->op == PGAIO_OP_READV)
	{
		want = pgaio_xtc_iov_bytes(iov, ioh->op_data.read.iov_length);
		done = preadv2(ioh->op_data.read.fd, iov,
					   ioh->op_data.read.iov_length,
					   (int64) ioh->op_data.read.offset, RWF_NOWAIT);
	}
	else
	{
		want = pgaio_xtc_iov_bytes(iov, ioh->op_data.write.iov_length);
		done = pwritev2(ioh->op_data.write.fd, iov,
						ioh->op_data.write.iov_length,
						(int64) ioh->op_data.write.offset, RWF_NOWAIT);
	}
	if (done != want)
		return false;			/* EAGAIN, short, or error: park instead */
	ioh->result = (int) done;
	pgaio_io_process_completion(ioh, ioh->result);
	return true;
#else
	return false;
#endif
}

/*
 * Run one IO with the scalar vectored call, parking the fiber until it
 * finishes, and return its result in PG's convention (bytes, or a negative
 * errno, as pg_preadv/pg_pwritev report).  The caller has saved current work
 * and reports the wait event.
 */
static int
pgaio_xtc_run_one(PgAioHandle *ioh, struct iovec *iov)
{
	size_t		n_out;
	int			rc;

	if ((PgAioOp) ioh->op == PGAIO_OP_READV)
		rc = xtc_aio_preadv(ioh->op_data.read.fd, iov,
							ioh->op_data.read.iov_length,
							(int64) ioh->op_data.read.offset, &n_out);
	else
		rc = xtc_aio_pwritev(ioh->op_data.write.fd, iov,
							 ioh->op_data.write.iov_length,
							 (int64) ioh->op_data.write.offset, &n_out);
	return (rc == XTC_OK) ? (int) n_out : -xtc_err_errno(rc);
}

/*
 * Execute the staged IOs on the xtc loop and complete every one before
 * returning, exactly like method_sync, so nothing is left in flight and
 * pgaio_wref_wait() sees each handle done with no possible reordering.
 *
 * First each IO tries the non-blocking fast path (pgaio_xtc_try_nowait).
 * Those that would block are then run with the fiber parked, so sibling
 * fibers on the loop keep running.  When more than one IO is left and each
 * covers one contiguous buffer, they go to the kernel together through
 * xtc_aio_submitn: one submit and one park for the whole batch, where issuing
 * them one at a time cost a park and a carrier-scheduler wake per IO.  A
 * read stream's prefetch batch is the common case.  An IO whose iovec has
 * more than one element (its buffers are not adjacent in memory) has no
 * single-buffer batch request, so it is run on its own; md.c merges adjacent
 * buffers, so that is rare.
 *
 * The park clobbers PG's per-backend current-work thread-locals (the
 * hot-field refs behind CurrentPgBackend/Session/Execution, including
 * PrivateRefCountArray) because the loop runs other backend fibers on this OS
 * thread meanwhile.  Save them before parking and restore after with the lazy
 * restore, as xtc_pg_wait_fd() does: the six roots are reinstalled and the
 * derived caches and session-rooted GUC arrays re-derive on first touch.
 * Without the restore a resumed fiber reads a sibling's PrivateRefCountArray
 * and BufferLockAcquire()/GetPrivateRefCountEntry() dereference a bogus entry.
 */
static int
pgaio_xtc_submit(uint16 num_staged_ios, PgAioHandle **staged_ios)
{
	PgAioHandle *parked[PGAIO_SUBMIT_BATCH_SIZE];
	bool		batched[PGAIO_SUBMIT_BATCH_SIZE];
	xtc_aio_req_t reqs[PGAIO_SUBMIT_BATCH_SIZE];
	int			nparked = 0;
	int			nbatch = 0;
	bool		any_write;
	PgCurrentWorkSnapshot snap;

	StaticAssertDecl(PGAIO_SUBMIT_BATCH_SIZE <= XTC_AIO_PREADN_MAX,
					 "a staged batch must fit one xtc_aio_submitn call");

	for (int i = 0; i < num_staged_ios; i++)
	{
		PgAioHandle *ioh = staged_ios[i];

		/*
		 * needs_synchronous_execution() guarantees we only see READV/WRITEV
		 * issued from a backend fiber.
		 */
		Assert(xtc_pg_in_backend_fiber());
		if ((PgAioOp) ioh->op == PGAIO_OP_INVALID)
			elog(ERROR, "trying to execute invalid IO operation");

		/*
		 * Advance the handle to SUBMITTED before running the IO, exactly like
		 * every other method's submit().  Skipping this leaves the handle IDLE
		 * and pgaio_io_process_completion() PANICs ("waiting for own IO in
		 * wrong state: IDLE").
		 */
		pgaio_io_prepare_submit(ioh);

		if (!pgaio_xtc_try_nowait(ioh, &pgaio_ctl->iovecs[ioh->iovec_off]))
			parked[nparked++] = ioh;
	}

	if (nparked == 0)
		return num_staged_ios;

	/*
	 * Report the wait before parking and clear it after the restore:
	 * my_wait_event_info resolves through current work, which points at a
	 * sibling fiber's state until the restore runs.
	 */
	any_write = false;
	for (int i = 0; i < nparked; i++)
		if ((PgAioOp) parked[i]->op == PGAIO_OP_WRITEV)
			any_write = true;
	pgstat_report_wait_start(any_write ? WAIT_EVENT_DATA_FILE_WRITE :
							 WAIT_EVENT_DATA_FILE_READ);
	PgRuntimeSaveCurrentWork(&snap);

	/*
	 * Collect the single-buffer IOs into one batch.  Run the rest, and a lone
	 * IO, with the scalar call; a batch of one would gain nothing.
	 */
	for (int i = 0; i < nparked; i++)
	{
		PgAioHandle *ioh = parked[i];
		struct iovec *iov = &pgaio_ctl->iovecs[ioh->iovec_off];
		bool		is_read = ((PgAioOp) ioh->op == PGAIO_OP_READV);
		int			iovcnt = is_read ? ioh->op_data.read.iov_length :
			ioh->op_data.write.iov_length;

		if (nparked == 1 || iovcnt != 1)
		{
			ioh->result = pgaio_xtc_run_one(ioh, iov);
			batched[i] = false;
			continue;
		}
		batched[i] = true;
		reqs[nbatch] = (xtc_aio_req_t) XTC_AIO_REQ_INIT;
		reqs[nbatch].fd = is_read ? ioh->op_data.read.fd : ioh->op_data.write.fd;
		reqs[nbatch].buf = iov[0].iov_base;
		reqs[nbatch].len = iov[0].iov_len;
		reqs[nbatch].off = (int64) (is_read ? ioh->op_data.read.offset :
									ioh->op_data.write.offset);
		reqs[nbatch].op = is_read ? XTC_AIO_OP_READ : XTC_AIO_OP_WRITE;
		nbatch++;
	}

	if (nbatch > 0)
	{
		int			rc;
		int			b = 0;

		rc = xtc_aio_submitn(reqs, nbatch, 0);

		/*
		 * The call either ran every request, leaving each outcome in its res,
		 * or failed having submitted nothing (XTC_E_NOMEM for its one
		 * allocation, or XTC_E_INVAL).  In the latter case run each IO with
		 * the scalar call instead; nothing has touched the buffers yet.
		 */
		for (int i = 0; i < nparked; i++)
		{
			int64		res;

			if (!batched[i])
				continue;
			if (rc != XTC_OK)
			{
				parked[i]->result =
					pgaio_xtc_run_one(parked[i],
									  &pgaio_ctl->iovecs[parked[i]->iovec_off]);
				continue;
			}
			res = reqs[b++].res;
			parked[i]->result = (res >= 0) ? (int) res : -xtc_err_errno((int) res);
		}
	}

	PgRuntimeRestoreCurrentWorkLazy(&snap);
	XtcPgVerifyCurrentWorkIsSelf();
	pgstat_report_wait_end();

	/*
	 * Complete the parked IOs (Invariant A: COMPLETED before submit()
	 * returns).  The fast-path IOs already completed in the first loop, so
	 * completion is not in staged order; nothing depends on it, as a native
	 * io_uring method completes out of order too.  Completion runs after the
	 * restore, because the callbacks touch per-backend state.
	 */
	for (int i = 0; i < nparked; i++)
		pgaio_io_process_completion(parked[i], parked[i]->result);

	return num_staged_ios;
}

#endif							/* USE_XTC_CARRIER */

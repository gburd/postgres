/*-------------------------------------------------------------------------
 *
 * pg_xtc_carrier.h
 *	  Run postmaster children as fibers on libxtc.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * src/include/postmaster/pg_xtc_carrier.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef PG_XTC_CARRIER_H
#define PG_XTC_CARRIER_H

struct PgCarrier;
struct PgCurrentWorkSnapshot;
struct xtc_notify;

/*
 * The size of each fiber's stack.  libxtc's default of 64 kB is far below
 * max_stack_depth; use what platforms commonly give a process.
 */
#define XTC_PG_FIBER_STACK	((size_t) 8 * 1024 * 1024)

typedef void (*xtc_carrier_entry_fn) (void *arg);

/* starting the carrier, and fibers on it */
extern int	xtc_pg_carrier_loop_count(void);
extern int	xtc_pg_carrier_start(void);
extern int	xtc_pg_launch_backend_fiber(xtc_carrier_entry_fn entry,
										void *entry_arg);
extern bool xtc_pg_consume_genuine_crash(void);

/* called on a backend's fiber */
extern void xtc_pg_backend_fiber_begin(struct PgCarrier *carrier);
extern bool xtc_pg_in_backend_fiber(void);
extern int	xtc_pg_wait_fd(int fd, int interest_pg, long timeout_ms);
extern int	xtc_pg_socket_poll(int sock, int for_read, int for_write,
							   int64 end_time);
extern void xtc_pg_call_on_thread(void (*fn) (void *arg),
								  void (*cleanup) (void *arg),
								  void *arg, uint32 wait_event_info);
extern void xtc_pg_blocking_call(void (*fn) (void *arg), void *arg);
extern void xtc_pg_notify_wait(struct xtc_notify *n);
extern bool xtc_pg_yield_if_due(void);

/* for interpreters, to get at their running code from time to time */
extern void xtc_pg_register_tick_callback(void (*callback) (void));
pg_noreturn extern void xtc_pg_backend_fiber_exit(int code);

/* for tests: send the spawner a message that looks like a crash report */
extern bool xtc_pg_carrier_send_forged_down(int signo);

/*
 * Code that parks a fiber, and so saves and restores the current-work
 * pointers, checks with these that they are the fiber's own.
 */
#ifdef USE_ASSERT_CHECKING
extern void xtc_pg_verify_current_work_is_self(void);
extern void xtc_pg_verify_snapshot_is_self(const struct PgCurrentWorkSnapshot *snap);

#define XtcPgVerifyCurrentWorkIsSelf() xtc_pg_verify_current_work_is_self()
#define XtcPgVerifySnapshotIsSelf(snap) xtc_pg_verify_snapshot_is_self(snap)
#else
#define XtcPgVerifyCurrentWorkIsSelf() ((void) 0)
#define XtcPgVerifySnapshotIsSelf(snap) ((void) (snap))
#endif

#endif							/* PG_XTC_CARRIER_H */

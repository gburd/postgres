/*-------------------------------------------------------------------------
 *
 * be-secure.c
 *	  functions related to setting up a secure connection to the frontend.
 *	  Secure connections are expected to provide confidentiality,
 *	  message integrity and endpoint authentication.
 *
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 *
 * IDENTIFICATION
 *	  src/backend/libpq/be-secure.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#include <signal.h>
#include <fcntl.h>
#include <ctype.h>
#include <sys/socket.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <arpa/inet.h>

#include "libpq/libpq.h"
#include "miscadmin.h"
#include "storage/proc.h"
#include "storage/latch.h"
#include "tcop/tcopprot.h"
#include "utils/injection_point.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

PG_GLOBAL_RUNTIME char *ssl_library;
PG_GLOBAL_RUNTIME char *ssl_cert_file;
PG_GLOBAL_RUNTIME char *ssl_key_file;
PG_GLOBAL_RUNTIME char *ssl_ca_file;
PG_GLOBAL_RUNTIME char *ssl_crl_file;
PG_GLOBAL_RUNTIME char *ssl_crl_dir;
PG_GLOBAL_RUNTIME char *ssl_dh_params_file;
PG_GLOBAL_RUNTIME char *ssl_passphrase_command;
PG_GLOBAL_RUNTIME bool ssl_passphrase_command_supports_reload;

/* GUC variable controlling SSL cipher list */
PG_GLOBAL_RUNTIME char *SSLCipherSuites = NULL;
PG_GLOBAL_RUNTIME char *SSLCipherList = NULL;

/* GUC variable for the named groups to use for TLS key exchange. */
PG_GLOBAL_RUNTIME char *SSLNamedGroups;

/* GUC variable: if false, prefer client ciphers */
PG_GLOBAL_RUNTIME bool SSLPreferServerCiphers;

PG_GLOBAL_RUNTIME int ssl_min_protocol_version = PG_TLS1_2_VERSION;
PG_GLOBAL_RUNTIME int ssl_max_protocol_version = PG_TLS_ANY;

/* GUC variable: if false, discards hostname extensions in handshake */
PG_GLOBAL_RUNTIME bool ssl_sni = false;

/*
 * GUC variable (developer): route the backend-fiber TLS server path through
 * xtc_tls instead of driving OpenSSL directly.  Off by default; only consulted
 * under multithreaded=on in a backend fiber with a built xtc TLS context (see
 * be_tls_xtc_available() in be-secure-openssl.c).  Process mode and non-fiber
 * threaded backends ignore it entirely.
 */
PG_GLOBAL_RUNTIME bool xtc_tls_use_fiber = false;

/* ------------------------------------------------------------ */
/*			 Procedures common to all secure sessions			*/
/* ------------------------------------------------------------ */

/*
 *	Initialize global context.
 *
 * If isServerStart is true, report any errors as FATAL (so we don't return).
 * Otherwise, log errors at LOG level and return -1 to indicate trouble,
 * preserving the old SSL state if any.  Returns 0 if OK.
 */
int
secure_initialize(bool isServerStart)
{
#ifdef USE_SSL
	return be_tls_init(isServerStart);
#else
	return 0;
#endif
}

/*
 *	Destroy global context, if any.
 */
void
secure_destroy(void)
{
#ifdef USE_SSL
	be_tls_destroy();
#endif
}

/*
 * Indicate if we have loaded the root CA store to verify certificates
 */
bool
secure_loaded_verify_locations(void)
{
#ifdef USE_SSL
	return ssl_loaded_verify_locations;
#else
	return false;
#endif
}

/*
 *	Attempt to negotiate secure session.
 */
int
secure_open_server(Port *port)
{
#ifdef USE_SSL
	int			r = 0;
	ssize_t		len;

	/* push unencrypted buffered data back through SSL setup */
	len = pq_buffer_remaining_data();
	if (len > 0)
	{
		char	   *buf = palloc(len);

		pq_startmsgread();
		if (pq_getbytes(buf, len) == EOF)
			return STATUS_ERROR;	/* shouldn't be possible */
		pq_endmsgread();
		port->raw_buf = buf;
		port->raw_buf_remaining = len;
		port->raw_buf_consumed = 0;
	}
	Assert(pq_buffer_remaining_data() == 0);

	INJECTION_POINT("backend-ssl-startup", NULL);

	r = be_tls_open_server(port);

	if (port->raw_buf_remaining > 0)
	{
		/*
		 * This shouldn't be possible -- it would mean the client sent
		 * encrypted data before we established a session key...
		 */
		elog(LOG, "buffered unencrypted data remains after negotiating SSL connection");
		return STATUS_ERROR;
	}
	if (port->raw_buf != NULL)
	{
		pfree(port->raw_buf);
		port->raw_buf = NULL;
	}

	ereport(DEBUG2,
			(errmsg_internal("SSL connection from DN:\"%s\" CN:\"%s\"",
							 port->peer_dn ? port->peer_dn : "(anonymous)",
							 port->peer_cn ? port->peer_cn : "(anonymous)")));
	return r;
#else
	return 0;
#endif
}

/*
 *	Close secure session.
 */
void
secure_close(Port *port)
{
#ifdef USE_SSL
	if (port->ssl_in_use)
		be_tls_close(port);
#endif
}

/*
 *	Read data from a secure connection.
 */

/*
 * TEMPORARY secure_read loop trace (PG_XTC_SREAD_TRACE=1).  The fiber path parks
 * HERE (PgSessionRun -> pq_getbyte -> secure_read -> WaitEventSetWait), so this
 * is where a discarded readable wake would spin.  Decoded WL_* values, to avoid
 * the constant-misreading that produced two wrong root causes:
 *   WL_LATCH_SET=0x1 WL_SOCKET_READABLE=0x2 WL_SOCKET_WRITEABLE=0x4
 *   WL_TIMEOUT=0x8   WL_POSTMASTER_DEATH=0x10 WL_SOCKET_CLOSED=0x80
 * FeBe positions: 0=socket 1=latch 2=pmdeath 3=interrupt_wake_fd
 */
#ifdef USE_XTC_CARRIER
static int	xtc_sread_trace_on = -1;

#define XTC_SREAD_TRACE(waitfor_, to_, ev_, pos_, tag_) \
	do { \
		if (unlikely(xtc_sread_trace_on < 0)) \
		{ \
			const char *e_ = getenv("PG_XTC_SREAD_TRACE"); \
			xtc_sread_trace_on = (e_ != NULL && e_[0] == '1') ? 1 : 0; \
		} \
		if (xtc_sread_trace_on == 1) \
			fprintf(stderr, \
					"SREADTRACE pid=%d waitfor=0x%x timeout=%ld ev=0x%x pos=%d %s\n", \
					(int) MyProcPid, (unsigned) (waitfor_), (long) (to_), \
					(unsigned) (ev_), (pos_), (tag_)); \
	} while (0)
#else
#define XTC_SREAD_TRACE(waitfor_, to_, ev_, pos_, tag_) ((void) 0)
#endif

ssize_t
secure_read(Port *port, void *ptr, size_t len)
{
	ssize_t		n;
	int			waitfor;
	long		timeout = -1;

	/* Deal with any already-pending interrupt condition. */
	ProcessClientReadInterrupt(false);

retry:
#ifdef USE_SSL
	waitfor = 0;
	if (port->ssl_in_use)
	{
		n = be_tls_read(port, ptr, len, &waitfor);
	}
	else
#endif
#ifdef ENABLE_GSS
	if (port->gss && port->gss->enc)
	{
		n = be_gssapi_read(port, ptr, len);
		waitfor = WL_SOCKET_READABLE;
	}
	else
#endif
	{
		n = secure_raw_read(port, ptr, len);
		waitfor = WL_SOCKET_READABLE;
	}

	/* In blocking mode, wait until the socket is ready */
	if (xtc_sread_trace_on == 1)
		fprintf(stderr, "SREADRESULT pid=%d n=%zd errno=%d noblock=%d waitfor=0x%x\n",
				(int) MyProcPid, n, n < 0 ? errno : 0,
				(int) port->noblock, (unsigned) waitfor);
	if (n < 0 && !port->noblock && (errno == EWOULDBLOCK || errno == EAGAIN))
	{
		WaitEvent	event;

		Assert(waitfor);

		ModifyWaitEvent(FeBeWaitSet, FeBeWaitSetSocketPos, waitfor, NULL);

		if (port->client_read_deadline_active)
		{
			TimestampTz now = GetCurrentTimestamp();

			if (now >= port->client_read_deadline)
			{
				errno = ETIMEDOUT;
				return -1;
			}

			timeout = TimestampDifferenceMilliseconds(now,
													  port->client_read_deadline);
			if (timeout < 0)
				timeout = 0;
		}

		if (WaitEventSetWait(FeBeWaitSet, timeout, &event, 1,
							 WAIT_EVENT_CLIENT_READ) == 0)
		{
			XTC_SREAD_TRACE(waitfor, timeout, 0, -1, "TIMEOUT0");
			errno = ETIMEDOUT;
			return -1;
		}
		XTC_SREAD_TRACE(waitfor, timeout, event.events, event.pos, "event");

		/*
		 * If the postmaster has died, it's not safe to continue running,
		 * because it is the postmaster's job to kill us if some other backend
		 * exits uncleanly.  Moreover, we won't run very well in this state;
		 * helper processes like walwriter and the bgwriter will exit, so
		 * performance may be poor.  Finally, if we don't exit, pg_ctl will be
		 * unable to restart the postmaster without manual intervention, so no
		 * new connections can be accepted.  Exiting clears the deck for a
		 * postmaster restart.
		 *
		 * (Note that we only make this check when we would otherwise sleep on
		 * our latch.  We might still continue running for a while if the
		 * postmaster is killed in mid-query, or even through multiple queries
		 * if we never have to wait for read.  We don't want to burn too many
		 * cycles checking for this very rare condition, and this should cause
		 * us to exit quickly in most cases.)
		 */
		if (event.events & WL_POSTMASTER_DEATH)
			ereport(FATAL,
					(errcode(ERRCODE_ADMIN_SHUTDOWN),
					 errmsg("terminating connection due to unexpected postmaster exit")));

		/* Handle interrupt. */
		if (event.events & WL_LATCH_SET
#ifdef USE_XTC_CARRIER
			|| event.pos == FeBeWaitSetInterruptWakeFdPos
#endif
			)
		{
#ifdef USE_XTC_CARRIER
			/*
			 * The interrupt-wake eventfd (shared FeBe set position 3, present
			 * only for fiber-backed backends) firing is a cross-fiber interrupt
			 * arriving during a blocking client read.  Drain it (level-
			 * triggered) so it does not re-fire, and process interrupts exactly
			 * as for a latch set -- the pending_mask mailbox is the source of
			 * truth.  Distinguished by position (it shares WL_SOCKET_READABLE
			 * with the client socket at position 0).
			 */
			if (MyProc != NULL && MyProc->interrupt_wake_fd >= 0)
			{
				uint64		drain;

				while (read(MyProc->interrupt_wake_fd, &drain,
							sizeof(drain)) == sizeof(drain))
					;
			}
#endif
			ResetLatch(MyLatch);
			ProcessClientReadInterrupt(true);

			/*
			 * We'll retry the read. Most likely it will return immediately
			 * because there's still no data available, and we'll wait for the
			 * socket to become ready again.
			 */
		}
		goto retry;
	}

	/*
	 * Process interrupts that happened during a successful (or non-blocking,
	 * or hard-failed) read.
	 */
	ProcessClientReadInterrupt(false);

	return n;
}

ssize_t
secure_raw_read(Port *port, void *ptr, size_t len)
{
	ssize_t		n;

	/* Read from the "unread" buffered data first. c.f. libpq-be.h */
	if (port->raw_buf_remaining > 0)
	{
		/* consume up to len bytes from the raw_buf */
		if (len > port->raw_buf_remaining)
			len = port->raw_buf_remaining;
		Assert(port->raw_buf);
		memcpy(ptr, port->raw_buf + port->raw_buf_consumed, len);
		port->raw_buf_consumed += len;
		port->raw_buf_remaining -= len;
		return len;
	}

	/*
	 * Try to read from the socket without blocking. If it succeeds we're
	 * done, otherwise we'll wait for the socket using the latch mechanism.
	 */
#ifdef WIN32
	pgwin32_noblock = true;
#endif
	n = recv(port->sock, ptr, len, 0);
#ifdef WIN32
	pgwin32_noblock = false;
#endif

	return n;
}


/*
 *	Write data to a secure connection.
 */
ssize_t
secure_write(Port *port, const void *ptr, size_t len)
{
	ssize_t		n;
	int			waitfor;

	/* Deal with any already-pending interrupt condition. */
	ProcessClientWriteInterrupt(false);

retry:
	waitfor = 0;
#ifdef USE_SSL
	if (port->ssl_in_use)
	{
		n = be_tls_write(port, ptr, len, &waitfor);
	}
	else
#endif
#ifdef ENABLE_GSS
	if (port->gss && port->gss->enc)
	{
		n = be_gssapi_write(port, ptr, len);
		waitfor = WL_SOCKET_WRITEABLE;
	}
	else
#endif
	{
		n = secure_raw_write(port, ptr, len);
		waitfor = WL_SOCKET_WRITEABLE;
	}

	if (n < 0 && !port->noblock && (errno == EWOULDBLOCK || errno == EAGAIN))
	{
		WaitEvent	event;

		Assert(waitfor);

		ModifyWaitEvent(FeBeWaitSet, FeBeWaitSetSocketPos, waitfor, NULL);

		if (xtc_sread_trace_on == 1)
			fprintf(stderr, "SWRITEWAIT pid=%d n=%zd errno=%d waitfor=0x%x enter\n",
					(int) MyProcPid, n, errno, (unsigned) waitfor);

		WaitEventSetWait(FeBeWaitSet, -1 /* no timeout */ , &event, 1,
						 WAIT_EVENT_CLIENT_WRITE);

		if (xtc_sread_trace_on == 1)
			fprintf(stderr, "SWRITEWAIT pid=%d ev=0x%x pos=%d woke\n",
					(int) MyProcPid, (unsigned) event.events, event.pos);

		/* See comments in secure_read. */
		if (event.events & WL_POSTMASTER_DEATH)
			ereport(FATAL,
					(errcode(ERRCODE_ADMIN_SHUTDOWN),
					 errmsg("terminating connection due to unexpected postmaster exit")));

		/* Handle interrupt. */
		if (event.events & WL_LATCH_SET
#ifdef USE_XTC_CARRIER
			|| event.pos == FeBeWaitSetInterruptWakeFdPos
#endif
			)
		{
#ifdef USE_XTC_CARRIER
			/* See secure_read: drain the interrupt-wake eventfd (pos 3). */
			if (MyProc != NULL && MyProc->interrupt_wake_fd >= 0)
			{
				uint64		drain;

				while (read(MyProc->interrupt_wake_fd, &drain,
							sizeof(drain)) == sizeof(drain))
					;
			}
#endif
			ResetLatch(MyLatch);
			ProcessClientWriteInterrupt(true);

			/*
			 * We'll retry the write. Most likely it will return immediately
			 * because there's still no buffer space available, and we'll wait
			 * for the socket to become ready again.
			 */
		}
		goto retry;
	}

	/*
	 * Process interrupts that happened during a successful (or non-blocking,
	 * or hard-failed) write.
	 */
	ProcessClientWriteInterrupt(false);

	return n;
}

ssize_t
secure_raw_write(Port *port, const void *ptr, size_t len)
{
	ssize_t		n;

#ifdef WIN32
	pgwin32_noblock = true;
#endif
	n = send(port->sock, ptr, len, 0);
#ifdef WIN32
	pgwin32_noblock = false;
#endif

	return n;
}

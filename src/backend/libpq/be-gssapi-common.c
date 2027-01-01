/*-------------------------------------------------------------------------
 *
 * be-gssapi-common.c
 *     Common code for GSSAPI authentication and encryption
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 * Portions Copyright (c) 1994, Regents of the University of California
 *
 * IDENTIFICATION
 *       src/backend/libpq/be-gssapi-common.c
 *
 *-------------------------------------------------------------------------
 */

#include "postgres.h"

#ifdef HAVE_GSSAPI_H
#include <gssapi_krb5.h>
#else
#include <gssapi/gssapi_krb5.h>
#endif

#include "libpq/auth.h"
#include "libpq/be-gssapi-common.h"
#include "miscadmin.h"

/*
 * Fetch all errors of a specific type and append to "s" (buffer of size len).
 * If we obtain more than one string, separate them with spaces.
 * Call once for GSS_CODE and once for MECH_CODE.
 */
static void
pg_GSS_error_int(char *s, size_t len, OM_uint32 stat, int type)
{
	gss_buffer_desc gmsg;
	size_t		i = 0;
	OM_uint32	lmin_s,
				msg_ctx = 0;

	do
	{
		if (gss_display_status(&lmin_s, stat, type, GSS_C_NO_OID,
							   &msg_ctx, &gmsg) != GSS_S_COMPLETE)
			break;
		if (i > 0)
		{
			if (i < len)
				s[i] = ' ';
			i++;
		}
		if (i < len)
			memcpy(s + i, gmsg.value, Min(len - i, gmsg.length));
		i += gmsg.length;
		gss_release_buffer(&lmin_s, &gmsg);
	}
	while (msg_ctx);

	/* add nul termination */
	if (i < len)
		s[i] = '\0';
	else
	{
		elog(COMMERROR, "incomplete GSS error report");
		s[len - 1] = '\0';
	}
}

/*
 * Report the GSSAPI error described by maj_stat/min_stat.
 *
 * errmsg should be an already-translated primary error message.
 * The GSSAPI info is appended as errdetail.
 *
 * The error is always reported with elevel COMMERROR; we daren't try to
 * send it to the client, as that'd likely lead to infinite recursion
 * when elog.c tries to write to the client.
 *
 * To avoid memory allocation, total error size is capped (at 128 bytes for
 * each of major and minor).  No known mechanisms will produce error messages
 * beyond this cap.
 */
void
pg_GSS_error(const char *errmsg,
			 OM_uint32 maj_stat, OM_uint32 min_stat)
{
	char		msg_major[128],
				msg_minor[128];

	/* Fetch major status message */
	pg_GSS_error_int(msg_major, sizeof(msg_major), maj_stat, GSS_C_GSS_CODE);

	/* Fetch mechanism minor status message */
	pg_GSS_error_int(msg_minor, sizeof(msg_minor), min_stat, GSS_C_MECH_CODE);

	/*
	 * errmsg_internal, since translation of the first part must be done
	 * before calling this function anyway.
	 */
	ereport(COMMERROR,
			(errmsg_internal("%s", errmsg),
			 errdetail_internal("%s: %s", msg_major, msg_minor)));
}

/*
 * Have the library accept connections with the configured keytab, if there is
 * one.  This is a setting of the library for the whole process, like the
 * parameter that it comes from.  Don't set KRB5_KTNAME instead, because other
 * threads can be reading the environment.
 */
void
pg_gss_use_keytab(void)
{
	const char *keytab = pg_krb_server_keyfile;

	if (keytab != NULL && keytab[0] == '\0')
		keytab = NULL;
	if (krb5_gss_register_acceptor_identity(keytab) != GSS_S_COMPLETE)
		ereport(FATAL,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("could not set the Kerberos keytab")));
}

/*
 * Keep a credential that the client has delegated to us, for connections that
 * this session makes to other systems with, e.g., postgres_fdw or dblink.
 *
 * It must not become the default credential of the process, which other
 * sessions use too.  It is released when the session ends.
 */
void
pg_store_delegated_credential(Port *port, gss_cred_id_t cred)
{
	OM_uint32	minor;

	if (port->gss->delegated_cred != GSS_C_NO_CREDENTIAL)
		(void) gss_release_cred(&minor, &port->gss->delegated_cred);
	port->gss->delegated_cred = cred;
	port->gss->delegated_creds = true;
}

/*
 * Make a copy of the credential that the client delegated to this session, or
 * set *copy to GSS_C_NO_CREDENTIAL if there is none.  Returns false on failure.
 */
bool
pg_copy_delegated_credential(gss_cred_id_t *copy)
{
	gss_buffer_desc token = GSS_C_EMPTY_BUFFER;
	OM_uint32	major,
				minor;

	*copy = GSS_C_NO_CREDENTIAL;
	if (MyProcPort == NULL || MyProcPort->gss == NULL ||
		MyProcPort->gss->delegated_cred == GSS_C_NO_CREDENTIAL)
		return true;

	major = gss_export_cred(&minor, MyProcPort->gss->delegated_cred, &token);
	if (major == GSS_S_COMPLETE)
	{
		major = gss_import_cred(&minor, &token, copy);
		explicit_bzero(token.value, token.length);
		(void) gss_release_buffer(&minor, &token);
	}
	return major == GSS_S_COMPLETE;
}

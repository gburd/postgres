/*-------------------------------------------------------------------------
 *
 * hostlookup.c
 *	  Look up host names and addresses of clients.
 *
 * A name server can take many seconds to answer, or not answer at all.  The C
 * library's functions block the calling thread for that time, so a backend
 * that shares its thread with others has another thread call them.
 *
 * Portions Copyright (c) 1996-2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *	  src/backend/libpq/hostlookup.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <sys/socket.h>
#include <netdb.h>

#include "common/ip.h"
#include "libpq/libpq.h"
#include "postmaster/pg_xtc_carrier.h"
#include "utils/wait_event.h"

typedef struct HostLookup
{
	SockAddr	addr;
	int			flags;
	char		node[NI_MAXHOST];
	char		service[NI_MAXSERV];
	struct addrinfo *result;
	int			rc;
} HostLookup;

static void
host_lookup_free(void *arg)
{
	HostLookup *lookup = (HostLookup *) arg;

	if (lookup->result)
		freeaddrinfo(lookup->result);
	free(lookup);
}

static void
host_lookup_by_address(void *arg)
{
	HostLookup *lookup = (HostLookup *) arg;

	lookup->rc = pg_getnameinfo_all(&lookup->addr.addr, lookup->addr.salen,
									lookup->node, sizeof(lookup->node),
									lookup->service, sizeof(lookup->service),
									lookup->flags);
}

static void
host_lookup_by_name(void *arg)
{
	HostLookup *lookup = (HostLookup *) arg;

	lookup->rc = getaddrinfo(lookup->node, NULL, NULL, &lookup->result);
	if (lookup->rc != 0)
		lookup->result = NULL;
}

/*
 * Like pg_getnameinfo_all(), but doesn't block other backends.
 */
int
lookup_host_name(const SockAddr *addr, char *node, int nodelen,
				 char *service, int servicelen, int flags)
{
	HostLookup *lookup;
	int			rc;

	/* These don't ask a name server. */
	if (addr->addr.ss_family == AF_UNIX || (flags & NI_NUMERICHOST) != 0)
		return pg_getnameinfo_all(&addr->addr, addr->salen, node, nodelen,
								  service, servicelen, flags);

	lookup = (HostLookup *) calloc(1, sizeof(HostLookup));
	if (lookup == NULL)
		return EAI_MEMORY;
	lookup->addr = *addr;
	lookup->flags = flags;
	xtc_pg_call_on_thread(host_lookup_by_address, host_lookup_free, lookup,
						  WAIT_EVENT_HOST_LOOKUP);

	/* On failure too, since pg_getnameinfo_all() then returns "???". */
	if (node)
		strlcpy(node, lookup->node, nodelen);
	if (service)
		strlcpy(service, lookup->service, servicelen);
	rc = lookup->rc;
	host_lookup_free(lookup);
	return rc;
}

/*
 * Like getaddrinfo(), but doesn't block other backends.
 */
int
lookup_host_address(const char *hostname, struct addrinfo **result)
{
	HostLookup *lookup;
	int			rc;

	*result = NULL;
	lookup = (HostLookup *) calloc(1, sizeof(HostLookup));
	if (lookup == NULL)
		return EAI_MEMORY;
	strlcpy(lookup->node, hostname, sizeof(lookup->node));
	xtc_pg_call_on_thread(host_lookup_by_name, host_lookup_free, lookup,
						  WAIT_EVENT_HOST_LOOKUP);

	rc = lookup->rc;
	*result = lookup->result;
	lookup->result = NULL;
	host_lookup_free(lookup);
	return rc;
}

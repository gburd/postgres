/*--------------------------------------------------------------------------
 *
 * slow_lookup.c
 *		Stand-in for a slow name service.
 *
 * A test loads this into the server with LD_PRELOAD.  It replaces functions of
 * the C library that can ask a remote server.  Lookups that would do so block
 * until the file $SLOW_LOOKUP_DIR/go exists, and then give a fixed answer.
 * Each appends a line to $SLOW_LOOKUP_DIR/started first.
 *
 * It also makes PAM read its configuration from $SLOW_LOOKUP_DIR, which takes
 * root's permission otherwise.  If PAM cannot do that, it creates the file
 * $SLOW_LOOKUP_DIR/no_pam.
 *
 * Copyright (c) 2026, PostgreSQL Global Development Group
 *
 * IDENTIFICATION
 *		src/test/modules/test_backend_runtime/slow_lookup.c
 *
 * -------------------------------------------------------------------------
 */
#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif

/* Only the tests on Linux use this, and the prototypes differ elsewhere. */
#ifdef __linux__

#include <arpa/inet.h>
#include <dlfcn.h>
#include <netdb.h>
#include <pwd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

/* Modules are built with hidden visibility. */
#pragma GCC visibility push(default)

#define CLIENT_NAME "client.slow.test"

struct pam_conv;

typedef int (*pam_start_fn) (const char *, const char *,
							 const struct pam_conv *, void **);
typedef int (*pam_start_confdir_fn) (const char *, const char *,
									 const struct pam_conv *, const char *,
									 void **);

/* Don't depend on PAM's headers. */
extern int	pam_start(const char *service, const char *user,
					  const struct pam_conv *conv, void **pamh);

typedef int (*getnameinfo_fn) (const struct sockaddr *, socklen_t, char *,
							   socklen_t, char *, socklen_t, int);
typedef int (*getaddrinfo_fn) (const char *, const char *,
							   const struct addrinfo *, struct addrinfo **);
typedef int (*getpwuid_r_fn) (uid_t, struct passwd *, char *, size_t,
							  struct passwd **);

static void
be_slow(const char *what)
{
	const char *dir = getenv("SLOW_LOOKUP_DIR");
	char		path[1024];
	FILE	   *file;

	if (dir == NULL)
		return;
	snprintf(path, sizeof(path), "%s/started", dir);
	file = fopen(path, "a");
	if (file != NULL)
	{
		fprintf(file, "%s\n", what);
		fclose(file);
	}
	snprintf(path, sizeof(path), "%s/go", dir);
	while (access(path, F_OK) != 0)
		usleep(10000);
}

int
getnameinfo(const struct sockaddr *addr, socklen_t addrlen, char *host,
			socklen_t hostlen, char *serv, socklen_t servlen, int flags)
{
	getnameinfo_fn real = (getnameinfo_fn) dlsym(RTLD_NEXT, "getnameinfo");
	int			rc;

	rc = real(addr, addrlen, host, hostlen, serv, servlen,
			  (flags & ~NI_NAMEREQD) | NI_NUMERICHOST);
	if (rc != 0 || host == NULL || (flags & NI_NUMERICHOST) != 0)
		return rc;
	be_slow("getnameinfo");
	snprintf(host, hostlen, "%s", CLIENT_NAME);
	return 0;
}

int
getaddrinfo(const char *node, const char *service,
			const struct addrinfo *hints, struct addrinfo **res)
{
	getaddrinfo_fn real = (getaddrinfo_fn) dlsym(RTLD_NEXT, "getaddrinfo");
	size_t		len = node ? strlen(node) : 0;

	if (len > 10 && strcmp(node + len - 10, ".slow.test") == 0 &&
		(hints == NULL || (hints->ai_flags & AI_NUMERICHOST) == 0))
	{
		be_slow("getaddrinfo");
		node = "127.0.0.1";
	}
	return real(node, service, hints, res);
}

int
getpwuid_r(uid_t uid, struct passwd *pwd, char *buf, size_t buflen,
		   struct passwd **result)
{
	getpwuid_r_fn real = (getpwuid_r_fn) dlsym(RTLD_NEXT, "getpwuid_r");

	be_slow("getpwuid_r");
	return real(uid, pwd, buf, buflen, result);
}

int
pam_start(const char *service, const char *user,
		  const struct pam_conv *conv, void **pamh)
{
	pam_start_confdir_fn start =
		(pam_start_confdir_fn) dlsym(RTLD_DEFAULT, "pam_start_confdir");
	const char *dir = getenv("SLOW_LOOKUP_DIR");
	char		path[1024];
	FILE	   *file;

	if (dir != NULL && start != NULL)
		return start(service, user, conv, dir, pamh);
	if (dir != NULL)
	{
		snprintf(path, sizeof(path), "%s/no_pam", dir);
		file = fopen(path, "w");
		if (file != NULL)
			fclose(file);
	}
	return ((pam_start_fn) dlsym(RTLD_NEXT, "pam_start")) (service, user,
														   conv, pamh);
}

#else
extern int	slow_lookup_unused;
#endif

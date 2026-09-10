/*
 * contrib/xml2/xslt_proc.c
 *
 * XSLT processing functions (requiring libxslt)
 *
 * John Gray, for Torchbox 2003-04-01
 */
#include "postgres.h"

#include "fmgr.h"
#include "miscadmin.h"			/* multithreaded */
#include "utils/builtins.h"
#include "utils/xml.h"
#include "varatt.h"

#ifdef USE_LIBXSLT

/* libxml includes */

#include <libxml/xpath.h>
#include <libxml/tree.h>
#include <libxml/xmlmemory.h>

/* libxslt includes */

#include <libxslt/xslt.h>
#include <libxslt/xsltInternals.h>
#include <libxslt/security.h>
#include <libxslt/transform.h>
#include <libxslt/xsltutils.h>
#endif							/* USE_LIBXSLT */


#ifdef USE_LIBXSLT

/* declarations to come from xpath.c */
extern PgXmlErrorContext *pgxml_parser_init(PgXmlStrictness strictness);

/*
 * Declared non-static in xml.c for exactly this purpose: attach our error
 * context to a parser context we create, instead of relying on the
 * carrier-thread-global xmlSetStructuredErrorFunc handler that pg_xml_init()
 * installs.  See LIBXML_ERROR_HANDLER_THREADED_DESIGN.md.
 */
extern void pg_xml_ctxt_seterror(PgXmlErrorContext *errcxt, xmlParserCtxtPtr ctxt);

/* local defs */
static const char **parse_params(text *paramstr);
#endif							/* USE_LIBXSLT */


PG_FUNCTION_INFO_V1(xslt_process);

Datum
xslt_process(PG_FUNCTION_ARGS)
{
#ifdef USE_LIBXSLT

	text	   *doct = PG_GETARG_TEXT_PP(0);
	text	   *ssheet = PG_GETARG_TEXT_PP(1);
	text	   *volatile result = NULL;
	text	   *paramstr;
	const char **params;
	PgXmlErrorContext *xmlerrcxt;
	volatile xsltStylesheetPtr stylesheet = NULL;
	volatile xmlDocPtr doctree = NULL;
	volatile xmlDocPtr ssdoc = NULL;
	volatile xmlDocPtr restree = NULL;
	xmlParserCtxtPtr volatile pctxt = NULL;
	volatile xsltSecurityPrefsPtr xslt_sec_prefs = NULL;
	volatile xsltTransformContextPtr xslt_ctxt = NULL;
	xmlChar    *volatile resstrv = NULL;

	if (fcinfo->nargs == 3)
	{
		paramstr = PG_GETARG_TEXT_PP(2);
		params = parse_params(paramstr);
	}
	else
	{
		/* No parameters */
		params = palloc_object(const char *);
		params[0] = NULL;
	}

	/* Setup parser */
	xmlerrcxt = pgxml_parser_init(PG_XML_STRICTNESS_LEGACY);

	PG_TRY();
	{
		bool		xslt_sec_prefs_error;
		xmlChar    *resstr = NULL;
		int			reslen = 0;
		int			resstat;

		/*
		 * Parse document.  Use an explicit parser context so the error handler
		 * is attached to THIS parse (pg_xml_ctxt_seterror) instead of the
		 * OS-thread-global handler pg_xml_init() installs; under threaded
		 * carriers several sessions parse concurrently in one address space.
		 * See plan_docs/phase16_audits/LIBXML_ERROR_HANDLER_THREADED_DESIGN.md.
		 */
		pctxt = xmlNewParserCtxt();
		if (pctxt == NULL)
			xml_ereport(xmlerrcxt, ERROR, ERRCODE_OUT_OF_MEMORY,
						"could not allocate parser context");
		pg_xml_ctxt_seterror(xmlerrcxt, pctxt);

		doctree = xmlCtxtReadMemory(pctxt, (char *) VARDATA_ANY(doct),
									VARSIZE_ANY_EXHDR(doct), NULL, NULL,
									XML_PARSE_NOENT);
		xmlFreeParserCtxt(pctxt);
		pctxt = NULL;

		if (doctree == NULL || pg_xml_error_occurred(xmlerrcxt))
			xml_ereport(xmlerrcxt, ERROR, ERRCODE_INVALID_XML_DOCUMENT,
						"error parsing XML document");

		/* Same for stylesheet, with its own parser context */
		pctxt = xmlNewParserCtxt();
		if (pctxt == NULL)
			xml_ereport(xmlerrcxt, ERROR, ERRCODE_OUT_OF_MEMORY,
						"could not allocate parser context");
		pg_xml_ctxt_seterror(xmlerrcxt, pctxt);

		ssdoc = xmlCtxtReadMemory(pctxt, (char *) VARDATA_ANY(ssheet),
								  VARSIZE_ANY_EXHDR(ssheet), NULL, NULL,
								  XML_PARSE_NOENT);
		xmlFreeParserCtxt(pctxt);
		pctxt = NULL;

		if (ssdoc == NULL || pg_xml_error_occurred(xmlerrcxt))
			xml_ereport(xmlerrcxt, ERROR, ERRCODE_INVALID_XML_DOCUMENT,
						"error parsing stylesheet as XML document");

		/*
		 * On success, the stylesheet owns ssdoc, with xsltFreeStylesheet()
		 * calling xmlFreeDoc() on its associated doc.
		 */
		stylesheet = xsltParseStylesheetDoc(ssdoc);
		if (stylesheet != NULL)
			ssdoc = NULL;

		if (stylesheet == NULL || pg_xml_error_occurred(xmlerrcxt))
			xml_ereport(xmlerrcxt, ERROR, ERRCODE_INVALID_ARGUMENT_FOR_XQUERY,
						"failed to parse stylesheet");

		xslt_ctxt = xsltNewTransformContext(stylesheet, doctree);

		if (xslt_ctxt == NULL || pg_xml_error_occurred(xmlerrcxt))
			xml_ereport(xmlerrcxt, ERROR, ERRCODE_OUT_OF_MEMORY,
						"could not allocate transform context");

		xslt_sec_prefs_error = false;
		if ((xslt_sec_prefs = xsltNewSecurityPrefs()) == NULL)
			xslt_sec_prefs_error = true;

		if (xsltSetSecurityPrefs(xslt_sec_prefs, XSLT_SECPREF_READ_FILE,
								 xsltSecurityForbid) != 0)
			xslt_sec_prefs_error = true;
		if (xsltSetSecurityPrefs(xslt_sec_prefs, XSLT_SECPREF_WRITE_FILE,
								 xsltSecurityForbid) != 0)
			xslt_sec_prefs_error = true;
		if (xsltSetSecurityPrefs(xslt_sec_prefs, XSLT_SECPREF_CREATE_DIRECTORY,
								 xsltSecurityForbid) != 0)
			xslt_sec_prefs_error = true;
		if (xsltSetSecurityPrefs(xslt_sec_prefs, XSLT_SECPREF_READ_NETWORK,
								 xsltSecurityForbid) != 0)
			xslt_sec_prefs_error = true;
		if (xsltSetSecurityPrefs(xslt_sec_prefs, XSLT_SECPREF_WRITE_NETWORK,
								 xsltSecurityForbid) != 0)
			xslt_sec_prefs_error = true;
		if (xsltSetCtxtSecurityPrefs(xslt_sec_prefs, xslt_ctxt) != 0)
			xslt_sec_prefs_error = true;

		if (xslt_sec_prefs_error)
			ereport(ERROR,
					(errmsg("could not set libxslt security preferences")));

		restree = xsltApplyStylesheetUser(stylesheet, doctree, params,
										  NULL, NULL, xslt_ctxt);

		if (restree == NULL || pg_xml_error_occurred(xmlerrcxt))
			xml_ereport(xmlerrcxt, ERROR, ERRCODE_INVALID_ARGUMENT_FOR_XQUERY,
						"failed to apply stylesheet");

		resstat = xsltSaveResultToString(&resstr, &reslen, restree, stylesheet);
		resstrv = resstr;

		/*
		 * When xsltSaveResultToString() runs out of memory, it may return -1
		 * or return 0 while setting resstr to NULL.  However, it will also
		 * set resstr to NULL when the result tree is empty (no children), and
		 * we must not consider that an error case.
		 */
		if (resstat < 0 || (resstr == NULL && restree->children != NULL))
			xml_ereport(xmlerrcxt, ERROR, ERRCODE_OUT_OF_MEMORY,
						"could not allocate result");

		/* checking reslen here is just paranoia */
		if (resstr == NULL || reslen <= 0)
			result = cstring_to_text("");
		else
			result = cstring_to_text_with_len((char *) resstr, reslen);
	}
	PG_CATCH();
	{
		if (pctxt != NULL)
			xmlFreeParserCtxt(pctxt);
		if (restree != NULL)
			xmlFreeDoc(restree);
		if (xslt_ctxt != NULL)
			xsltFreeTransformContext(xslt_ctxt);
		if (xslt_sec_prefs != NULL)
			xsltFreeSecurityPrefs(xslt_sec_prefs);
		if (stylesheet != NULL)
			xsltFreeStylesheet(stylesheet);
		if (ssdoc != NULL)
			xmlFreeDoc(ssdoc);
		if (doctree != NULL)
			xmlFreeDoc(doctree);
		if (resstrv != NULL)
			xmlFree(resstrv);

		/*
		 * xsltCleanupGlobals() mutates libxslt PROCESS-GLOBAL state (its
		 * extension-module registry + a global mutex).  xml2 never populates
		 * that registry (no exsltRegisterAll / xsltRegisterExtModule), so the
		 * per-call cleanup frees nothing of ours -- but under multithreaded=on
		 * two sessions running xslt_process on different carriers would race it
		 * (libxslt globals are NOT thread-local; xsltexports.h).  Skip it in
		 * threaded mode; process mode keeps the historical call byte-for-byte.
		 */
		if (!multithreaded)
			xsltCleanupGlobals();

		pg_xml_done(xmlerrcxt, true);

		PG_RE_THROW();
	}
	PG_END_TRY();

	xmlFreeDoc(restree);
	xsltFreeTransformContext(xslt_ctxt);
	xsltFreeSecurityPrefs(xslt_sec_prefs);
	xsltFreeStylesheet(stylesheet);
	xmlFreeDoc(doctree);
	if (resstrv != NULL)
		xmlFree(resstrv);
	/* See the note above: skip the process-global libxslt cleanup in threaded mode. */
	if (!multithreaded)
		xsltCleanupGlobals();

	pg_xml_done(xmlerrcxt, false);

	PG_RETURN_TEXT_P(result);
#else							/* !USE_LIBXSLT */

	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("xslt_process() is not available without libxslt")));
	PG_RETURN_NULL();
#endif							/* USE_LIBXSLT */
}

#ifdef USE_LIBXSLT

static const char **
parse_params(text *paramstr)
{
	char	   *pos;
	char	   *pstr;
	char	   *nvsep = "=";
	char	   *itsep = ",";
	const char **params;
	int			max_params;
	int			nparams;

	pstr = text_to_cstring(paramstr);

	max_params = 20;			/* must be even! */
	params = palloc_array(const char *, max_params + 1);
	nparams = 0;

	pos = pstr;

	while (*pos != '\0')
	{
		if (nparams >= max_params)
		{
			max_params *= 2;
			params = repalloc_array(params, const char *, max_params + 1);
		}
		params[nparams++] = pos;
		pos = strstr(pos, nvsep);
		if (pos != NULL)
		{
			*pos = '\0';
			pos++;
		}
		else
		{
			/* No equal sign, so ignore this "parameter" */
			nparams--;
			break;
		}

		/* since max_params is even, we still have nparams < max_params */
		params[nparams++] = pos;
		pos = strstr(pos, itsep);
		if (pos != NULL)
		{
			*pos = '\0';
			pos++;
		}
		else
			break;
	}

	/* Add the terminator marker; we left room for it in the palloc's */
	params[nparams] = NULL;

	return params;
}

#endif							/* USE_LIBXSLT */

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upunk.c - the unknown commands' classes (upstream_unknown = pass): COMMAND INFO and
 * COMMAND GETKEYS asked of the master, on the writer thread */
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/types.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#include <time.h>
#include <unistd.h>

#include "pcaddr.h"
#include "uprespc.h"
#include "compat/compat.h"
#include "compat/dprint.h"
#include "compat/mem/mem.h"
#include "compat/str.h"
#include "compat/timer.h"
#include "core/pcache_arena.h"
#include "core/pcache_htable.h"
#include "cluster.h"
#include "pc_slot.h"
#include "config.h"
#include "daemon.h"
#include "hashrec.h"
#include "upjson.h"
#include "json.h"
#include "ptree.h"
#include "proto.h"
#include "quiesce.h"
#include "store.h"
#include "upstream.h"
#include "winctr_tw.h"
#include "verbs.h"
#include "upstreamint.h"
#include "upunk.h"

/* ---- the unknown commands' classes (upstream_unknown = pass) -------------- */

static int rv_has(const struct rv *a, const char *w)
{
	int i;
	size_t wl = strlen(w);

	if (!a || (a->t != '*' && a->t != '~'))
		return 0;
	for (i = 0; i < a->nel; i++)
		if (a->el[i].s && a->el[i].len == wl &&
		    !strncasecmp(a->el[i].s, w, wl))
			return 1;
	return 0;
}

/* Redis's COMMAND INFO of @name (a container's "name|sub"): flags, the key
 * positions and the ACL categories decide.  Cached for the master's life */
const struct uk_ent *uk_class(struct uconn *c, struct uk_cache *uk,
		const char *name, size_t nl)
{
	struct up_col *uc = c->uc;
	const char *av[3] = { "COMMAND", "INFO", name };
	size_t al[3] = { 7, 4, nl };
	long long dl = now_ms() + uc->timeout_ms;
	struct uk_ent *e;
	struct rv v;
	int i, none;

	for (i = 0; i < uk->n; i++)
		if (strlen(uk->e[i].name) == nl && !strncasecmp(uk->e[i].name, name, nl))
			return &uk->e[i];
	if (nl >= sizeof uk->e[0].name)
		return NULL;
	if (send_cmd(c, dl, 3, av, al) != 0 || read_reply(c, &v, dl) != 0)
		return NULL;
	ST_ADD(uc->wt_checks, 1);
	none = v.t != '*' || v.nel < 1 || v.el[0].t != '*' || v.el[0].nel < 6;
	e = none && memchr(name, '|', nl) ? &uk->miss : uk->n < WT_UNK_CACHE ?
		&uk->e[uk->n++] : &uk->e[WT_UNK_CACHE - 1];
	memset(e, 0, sizeof *e);
	memcpy(e->name, name, nl);
	if (none) {
		e->flags = UK_NONE;
	} else {
		const struct rv *d = &v.el[0], *fl = &d->el[2],
			*cat = d->nel > 6 ? &d->el[6] : NULL;

		e->first = d->el[3].t == ':' ? (int)d->el[3].n : 0;
		e->last = d->el[4].t == ':' ? (int)d->el[4].n : 0;
		e->step = d->el[5].t == ':' ? (int)d->el[5].n : 1;
		e->flags = rv_has(fl, "write") ? UK_WRITE : UK_READ;
		if (d->nel > 9 && d->el[9].t == '*' && d->el[9].nel > 0)
			e->flags |= UK_MOVABLE | UK_SUBS;
		if (rv_has(fl, "movablekeys"))
			e->flags |= UK_MOVABLE;
		if (rv_has(fl, "admin") || rv_has(cat, "@admin") ||
		    rv_has(cat, "@dangerous")) {
			e->flags |= UK_REFUSE;
			e->why = "an admin or dangerous command";
		} else if (rv_has(fl, "blocking") || rv_has(cat, "@blocking")) {
			e->flags |= UK_REFUSE;
			e->why = "a blocking command";
		} else if (rv_has(fl, "pubsub") || rv_has(cat, "@pubsub")) {
			e->flags |= UK_REFUSE;
			e->why = "pub/sub - not bridged";
		} else if (rv_has(cat, "@transaction") || rv_has(fl, "no_multi") ||
		    rv_has(cat, "@scripting")) {
			e->flags |= UK_REFUSE;
			e->why = "transactions and scripts are not passed";
		}
	}
	rv_free(&v);
	return e;
}

/* the keys of @argv, as Redis sees them: positions, or COMMAND GETKEYS.
 * Returns how many (into kidx), 0 keyless, -1 the connection failed */
int uk_keys(struct uconn *c, const struct uk_ent *e, int argc,
		char *const *argv, const size_t *argl, int *kidx, int max)
{
	struct up_col *uc = c->uc;
	int n = 0, i;

	if (!(e->flags & UK_MOVABLE)) {
		int last = e->last < 0 ? argc + e->last : e->last;

		if (e->first <= 0)
			return 0;
		for (i = e->first; i <= last && i < argc && n < max; ) {
			int st = e->step > 0 ? e->step : 1;

			kidx[n++] = i;
			if (st > argc - i)         /* past the arguments: no int overflow */
				break;
			i += st;
		}
		return n;
	}
	{
		/* COMMAND GETKEYS <the command>: names the keys, which are
		 * found among the arguments again (by content) */
		const char **av = malloc((size_t)(argc + 2) * sizeof *av);
		size_t *al = malloc((size_t)(argc + 2) * sizeof *al);
		long long dl = now_ms() + uc->timeout_ms;
		struct rv v;
		int rc;

		if (!av || !al) {
			free(av);
			free(al);
			return -1;
		}
		av[0] = "COMMAND";
		al[0] = 7;
		av[1] = "GETKEYS";
		al[1] = 7;
		for (i = 0; i < argc; i++) {
			av[i + 2] = argv[i];
			al[i + 2] = argl[i];
		}
		rc = send_cmd(c, dl, argc + 2, av, al) != 0 ||
			read_reply(c, &v, dl) != 0;
		free(av);
		free(al);
		if (rc)
			return -1;
		if (v.t == '*')
			for (i = 0; i < v.nel && n < max; i++) {
				int a;

				for (a = 1; a < argc; a++)
					if (v.el[i].s && argl[a] == v.el[i].len &&
					    !memcmp(argv[a], v.el[i].s, argl[a])) {
						kidx[n++] = a;
						break;
					}
			}
		rv_free(&v);
		return n;
	}
}


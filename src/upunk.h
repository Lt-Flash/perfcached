/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upunk.h - the unknown commands' classes (upstream_unknown = pass): Redis's COMMAND INFO cached
 * per collection, and a command's keys.  Called on the writer thread. */
#ifndef PC_UPUNK_H
#define PC_UPUNK_H

#include <stddef.h>

#include "uprespc.h"
#include "upstreamint.h"

#define WT_UNK_CACHE   128             /* commands classed per collection */
#define UK_WRITE   0x01
#define UK_READ    0x02
#define UK_REFUSE  0x04                /* admin, dangerous, blocking, pubsub,
                                        * another database, a transaction */
#define UK_MOVABLE 0x08                /* keys only COMMAND GETKEYS knows */
#define UK_NONE    0x10                /* Redis has no such command */
#define UK_SUBS    0x20                /* a container: COMMAND INFO lists sub-commands */

struct uk_ent {
	char name[40];
	int flags, first, last, step;
	const char *why;                   /* UK_REFUSE: what to say */
};

struct uk_cache {
	struct uk_ent e[WT_UNK_CACHE];
	struct uk_ent miss;                /* a "name|sub" Redis has not: answered, never cached */
	int n;
};

const struct uk_ent *uk_class(struct uconn *c, struct uk_cache *uk,
		const char *name, size_t nl);
int uk_keys(struct uconn *c, const struct uk_ent *e, int argc,
		char *const *argv, const size_t *argl, int *kidx, int max);

#endif

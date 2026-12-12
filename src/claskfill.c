/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* claskfill.c - a collection asked for whole (M_ASKFILL): a worker arms the ask, the peer
 * thread sends it and serves a peer's. */
#include <string.h>

#include "compat/dprint.h"
#include "config.h"                    /* PC_MAX_COLLECTIONS */
#include "store.h"
#include "cluster.h"
#include "clcodec.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clsend.h"
#include "clstate.h"
#include "claskfill.h"

/* ---- T600: a collection asked for whole (M_ASKFILL) ---- */
static long long askfill_at[PC_MAX_COLLECTIONS];  /* when to ask, 0 = not; workers set it */
/* sends left: one ask can land before the peer counts this restarted node live, and it drops it unseen */
static int askfill_left[PC_MAX_COLLECTIONS];

static int store_index(const char *col, size_t collen)
{
	int c;

	for (c = 0; c < pc_store_count(); c++)
		if (pc_store_live(c) && strlen(pc_store_name(c)) == collen &&
		    !memcmp(pc_store_name(c), col, collen))
			return c;
	return -1;
}

/* the drop leaves a negative version for 2 s (pc_verb_forget_local): the peers' copies of the
 * same version must arrive after it, so the ask waits 3 s */
void pc_cluster_ask_fill(const char *col, size_t collen)
{
	int c;

	if (!C.enabled || (c = store_index(col, collen)) < 0 ||
	    !pc_store_eager_enabled(pc_store_ht(c)))
		return;
	__atomic_store_n(&askfill_left[c], 3, __ATOMIC_RELAXED);
	__atomic_store_n(&askfill_at[c], cl_now_ms() + 3000, __ATOMIC_RELEASE);
}

void askfill_tick(long long now)
{
	unsigned char m[2 + 255];
	struct pc_wcur w;
	int c, up, left;

	for (c = 0; c < pc_store_count(); c++) {
		long long t = __atomic_load_n(&askfill_at[c], __ATOMIC_ACQUIRE);
		const char *cn = pc_store_name(c);
		size_t cl = strlen(cn);

		if (!t || now < t || cl > 255)
			continue;
		up = clpeers_count_live(&C.pt, now);
		if (!up)
			continue;              /* nobody yet: asked once one is up */
		pc_wcur_init(&w, m, sizeof m);
		pc_w8(&w, M_ASKFILL);
		pc_w8(&w, (unsigned char)cl);
		pc_wraw(&w, cn, cl);
		if (!w.ok)
			continue;
		(void)clsend_live(&C.pt, m, 2 + cl, now);
		left = __atomic_sub_fetch(&askfill_left[c], 1, __ATOMIC_RELAXED);
		/* a peer that took an earlier ask ignores the repeat while it sends */
		__atomic_store_n(&askfill_at[c], left > 0 ? now + 3000 : 0, __ATOMIC_RELEASE);
		if (left == 2)
			LM_NOTICE("cluster: asked %d peer(s) for collection '%s' whole - its "
				"records written through went with the upstream tracking gap\n",
				up, cn);
	}
}

void handle_askfill(const unsigned char *pt, size_t n, const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);
	size_t cl;
	int c;

	if (n < 2 || !p || !p->node || !clpeers_live(p, cl_now_ms()))
		return;
	cl = pt[1];
	if (n < 2 + cl || (c = store_index((const char *)pt + 2, cl)) < 0 ||
	    !pc_store_eager_enabled(pc_store_ht(c)) || p->askfill[c])
		return;
	p->askfill[c] = 1;
	p->repl_cursor[c] = 0;             /* a whole cycle from its first bucket */
	p->repl_bfcycle[c] = 0;
	LM_NOTICE("cluster: node %d asks for collection '%s' whole (its upstream tracking "
		"had a gap) - sending every record held here, copies included\n",
		p->node, pc_store_name(c));
}

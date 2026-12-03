/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clspack.c - the write-path push's other halves: a non-holder's copies dropped when the holder
 * acks their group, the next live holder of a slot, and the groups' timed flush.  The ack and
 * the timer run on the peer thread, the flush on the thread that owns the groups. */
#include <stdint.h>
#include <string.h>

#include "compat/ipc.h"               /* ipc_send_rpc_all(): the flush RPC */
#include "core/pcache_htable.h"
#include "daemon.h"                  /* pc_worker_id() */
#include "store.h"
#include "cluster.h"
#include "clorder.h"
#include "clpeers.h"
#include "clpush.h"
#include "clrpt.h"
#include "clstate.h"
#include "clspack.h"

/* ---- a non-holder's copy goes when the holder acks its group (keys ride with the records):
 * only a full ack drops; an unapplied record or a missing ack leaves the group's copies */
void spread_ack_drop(struct clpush_ack *a, unsigned int stored)
{
	extern void pc_wal_del(const char *, const char *, int);
	const unsigned char *r = a->nh, *end = a->nh + a->nhlen;
	pcache_htable_t *ht = NULL, *f = NULL, *o = NULL;
	const unsigned char *htcol = NULL;
	unsigned int htcollen = 0, dropped = 0;

	if (stored != a->count) {
		C.px.spread_ack_kept += a->nhcount;
		C.px.spread_ack_short += a->nhcount;
		return;
	}
	while (r + 11 <= end) {
		unsigned int collen = r[0], klen = (unsigned int)r[1] << 8 | r[2];
		unsigned long long ver = 0;
		const unsigned char *col = r + 11, *key = col + collen;
		char colz[256];
		str k;
		int b, live;

		if (key + klen > end)
			break;
		for (b = 0; b < 8; b++)
			ver = ver << 8 | r[3 + b];
		r = key + klen;
		/* a group is nearly always one collection: resolve it once */
		if (!htcol || collen != htcollen ||
		        memcmp(col, htcol, collen) != 0) {
			ht = pc_store_find((const char *)col, collen);
			f = ht ? pc_store_del_order(ht, &o) : NULL;
			htcol = col;
			htcollen = collen;
		}
		if (!ht || !ver)
			continue;
		k.s = (char *)key;
		k.len = (int)klen;
		/* version-guarded under the bucket lock, and from the table
		 * a resize is filling too */
		if (f != ht)                       /* the copier's source first */
			(void)pcache_ht_remove_below(f, &k, ver + 1);
		live = pcache_ht_remove_below(ht, &k, ver + 1) == 1;
		if (f == ht && o)
			(void)pcache_ht_remove_below(o, &k, ver + 1);
		if (live) {
			memcpy(colz, col, collen);
			colz[collen] = 0;
			pc_wal_del(colz, (const char *)key, (int)klen);
			dropped++;
		}
	}
	C.px.spread_ack_dropped += dropped;
}

/* the live holders of @slot, in peer order: the first (@after 0) or the one after @after; 0 = none
 * left, -1 = @after is no holder now */
int spread_next_holder(unsigned int slot, int k, int after)
{
	long long now = cl_now_ms();
	int i, seen = !after;

	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int id = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!id || id == C.node_id || !clpeers_live(p, now) ||
		        !pc_spread_in_set(slot, id, k))
			continue;
		if (seen)
			return id;
		if (id == after)
			seen = 1;
	}
	return seen ? 0 : -1;
}

/* ---- replicate on the write ---------------------------------------------- */

/* every write in an eager collection goes to every live peer NOW, fire-and-forget (req 0, stored
 * PASSIVE, unacked); no TTL filter; the sweep is repair, not delivery; own records only */
/* the push group is per THREAD per peer: appended without a lock, sent by its thread when full or
 * aged, flushed on the cluster loop's RPC - a shared per-peer group serialised the workers */

/* runs ON the thread whose groups these are (an RPC, or the thread
 * itself): any of its groups older than REPL_FLUSH_MS goes out now */
static void repl_flush_mine(long long now)
{
	clpush_flush_mine(&C.wp, pc_worker_id(), now, cl_wgroup_send_cb, NULL);
	clrpt_flush();                     /* what this thread queued by TCP */
}

static void repl_flush_rpc(int sender, void *arg)
{
	(void)sender; (void)arg;
	repl_flush_mine(cl_now_ms());
}

/* the cluster loop's timer: the groups are their threads', so it asks every thread to flush its
 * own, at most once per REPL_FLUSH_MS - a lone write waits no longer */
void repl_flush_due(long long now)
{
	static long long last;

	if (!clpush_open(&C.wp))
		return;
	if (now - last < REPL_FLUSH_MS)
		return;
	last = now;
	ipc_send_rpc_all(repl_flush_rpc, NULL);
}

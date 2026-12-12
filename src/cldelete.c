/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cldelete.c - the deletes on the peer plane: a delete this node originates, numbered in its own
 * space and sent; a peer's tombstone applied; an expiry retained as a delete.  Originate runs on
 * a worker, the apply on the peer thread, the expiry note on the maintenance thread. */
#include <stdint.h>
#include <string.h>

#include "compat/compat.h"             /* the Lamport clock */
#include "core/pcache_htable.h"
#include "store.h"
#include "wal.h"
#include "ackstate.h"
#include "fnv1a.h"
#include "cluster.h"
#include "clfwd.h"
#include "clmsg.h"
#include "clorder.h"
#include "clretain.h"
#include "clsend.h"
#include "clwire.h"
#include "clstate.h"
#include "clreq.h"
#include "cldelete.h"

/* [cluster] data_multicast (auto, the default) */
static int cl_data_mcast = 1;

void pc_cluster_set_data_multicast(int on)
{
	cl_data_mcast = on;
}

/* ---- tombstones --------------------------------------------------------- */

static void tomb_send_num(const char *col, size_t collen, const char *key,
		size_t klen, unsigned long long ver, const struct clfwd_tomb_num *num)
{
	unsigned char msg[CLFWD_TOMB_MAX];
	size_t n;
	int i;

	if (!C.enabled || collen > 255 || klen > 4096)
		return;
	/* the delete takes a fresh tick, newer than every write here: the push batches
	 * while this goes at once, so a peer needs it to refuse an overtaken set */
	if (!ver)
		ver = pc_lamport_tick();
	neg_set_ver_num(col, collen, key, klen, C.tombstone_ms, ver, num);
	{
		struct clfwd_key fk = {
			.col = col, .collen = (unsigned int)collen,
			.key = key, .klen = (unsigned int)klen };

		n = clfwd_tomb_build_n(msg, M_TOMBSTONE, &fk, ver, 0, num);
	}
	__atomic_fetch_add(&C.st.tomb_sent, 1, __ATOMIC_RELAXED);
	if (!n)
		return;
	/* while the fleet confirms, ONCE to the group (a lost copy is a hole the member
	 * asks for); else one copy a peer: unicast, data_multicast off, or it would fragment */
	if (!cl_unicast && cl_data_mcast && num &&
	    n + HDR_LEN + CLWIRE_TAG <= (size_t)(cl_max_dgram > 0 ?
	        cl_max_dgram : 1400) &&
	    pc_cluster_acks_gate(NULL, 0, NULL) &&
	    clsend_seal(&C.mcast_dst, msg, n) == 0) {
		__atomic_fetch_add(&C.st.tomb_group, 1, __ATOMIC_RELAXED);
		__atomic_fetch_add(&C.st.tomb_dgrams, 1, __ATOMIC_RELAXED);
		return;
	}
	for (i = 0; i < C.pt.n_peers; i++)
		if (clsend_seal(&C.pt.peers[i].addr, msg, n) == 0)
			__atomic_fetch_add(&C.st.tomb_dgrams, 1,
				__ATOMIC_RELAXED);
}

/* a delete this node originates: numbered in its space (identity hash, incarnation), logged WITH
 * the number (replay rebuilds the marks), counted in its own marks, then sent */
void pc_delete_originate(const char *col, size_t collen, const char *key,
		size_t klen, unsigned long long ver, int removed)
{
	struct clfwd_tomb_num num;
	unsigned long long ws;

	if (!C.enabled || collen > 255 || klen > 4096) {
		if (removed)
			pc_wal_del(col, key, (int)klen);
		return;
	}
	if (!ver)
		ver = pc_lamport_tick();       /* see tomb_send_num */
	num.oid = fnv1a64(C.self_ident, sizeof C.self_ident);
	num.incarn = C.self_incarn;
	num.seq = __atomic_add_fetch(&C.tomb_seq, 1, __ATOMIC_RELAXED);
	ws = pc_wal_del_n(col, key, (int)klen, ver, num.oid, num.incarn,
		num.seq);
	(void)pc_ack_applied(num.oid, num.incarn, num.seq, ws);
	tomb_send_num(col, collen, key, klen, ver, &num);
}

/* 1 when it removed this node's copy, 0 for a numbered one; either is logged to the WAL here,
 * the numbered one whether or not a copy went */
int handle_tombstone(const unsigned char *pt, size_t n)
{
	extern void pc_wal_del(const char *, const char *, int);
	pcache_htable_t *ht;
	unsigned int cn, kn;
	str k;

	{
		struct clfwd_key fk;
		struct clfwd_tomb_num num;
		uint64_t ver;
		unsigned int tf;
		int removed = 0;

		if (!clfwd_tomb_parse_n(pt, n, &fk, &ver, &tf, &num))
			return 0;
		cn = fk.collen;
		kn = fk.klen;
		C.st.tomb_applied++;
		/* keep the delete's version with the negative entry, so the set it
		 * superseded is refused when its batch lands later; 0 is an older sender */
		if (ver)
			pc_lamport_observe(ver);
		if (tf & CLFWD_TOMB_F_EXPIRY)
			neg_set_ver_expiry(fk.col, cn, fk.key, kn, C.tombstone_ms,
				ver, (tf & CLFWD_TOMB_F_KEEP) != 0);
		else if (num.seq)
			neg_set_ver_num(fk.col, cn, fk.key, kn, C.tombstone_ms,
				ver, &num);
		else
			pc_neg_set_ver(fk.col, cn, fk.key, kn, C.tombstone_ms, ver);
		ht = pc_store_find(fk.col, cn);
		if (ht) {
			k.s = (char *)fk.key;
			k.len = (int)kn;
			pcache_htable_t *o, *f = pc_store_del_order(ht, &o);

			removed = clorder_del(f, o, &k, ver);
		}
		/* a numbered delete is logged with its number and counted whether or not a
		 * copy went: a newer write or no copy is still this node holding it */
		if (num.seq) {
			char colz[256];
			unsigned long long ws;

			memcpy(colz, fk.col, cn);
			colz[cn] = 0;
			ws = pc_wal_del_n(colz, fk.key, (int)kn, ver, num.oid,
				num.incarn, num.seq);
			(void)pc_ack_applied(num.oid, num.incarn, num.seq, ws);
			return 0;
		}
		/* an unnumbered one only when a copy went, or a restart replays it back */
		if (removed) {
			char colz[256];

			memcpy(colz, fk.col, cn);
			colz[cn] = 0;
			pc_wal_del(colz, fk.key, (int)kn);
		}
		return removed;
	}
}

/* an expiry sends no tombstone: retain it as a delete at the reaped version, so an older copy is
 * refused on replay and receive.  Eager only; maintenance thread, clretain locks per shard */
void pc_cluster_note_expired(int slot, const char *key, int klen,
		unsigned long long ver, int keep)
{
	pcache_htable_t *ht;
	const char *col;

	if (!C.enabled || !C.cfg_eager || !ver || slot < 0 ||
	        slot >= pc_store_count() || !pc_store_live(slot))
		return;
	ht = pc_store_ht(slot);
	if (!ht || !pc_store_eager_enabled(ht))
		return;
	col = pc_store_name(slot);
	/* counted as an expiry, or a TTL workload's notes read as deletes */
	clretain_note_expiry(col, strlen(col), key, (size_t)klen, ver,
		(unsigned int)(cl_now_ms() / 1000), keep);
}

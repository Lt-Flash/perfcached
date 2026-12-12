/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clunkcmd.c - unknown commands, fleet-wide: the M_UNKCMD send and receive and the /stats fold.
 * unk_tick and handle_unkcmd run on the peer thread, the fold on a worker. */
#include <pthread.h>
#include <stdlib.h>
#include <string.h>

#include "cluster.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clsend.h"
#include "clunk.h"
#include "obs.h"
#include "clstate.h"
#include "clunkcmd.h"

/* ---- unknown commands, fleet-wide: each node sends its whole obs.c table to every live peer,
 * a lost one repaired by the next; the peer thread writes, /stats folds, under unk_mx ---- */
#define UNK_REFRESH_MS 30000
#define UNK_STALE_MS   (3 * UNK_REFRESH_MS + 5000)
struct unk_peer {
	int node;
	long long at_ms;
	struct clunk_table t;
};
static pthread_mutex_t unk_mx = PTHREAD_MUTEX_INITIALIZER;
static struct unk_peer *unk_peers[PC_CL_MAXPEER];   /* by peer slot, lazily */
static unsigned long long unk_sent_gen;
static long long unk_sent_ms = -UNK_REFRESH_MS;
static int unk_force;                  /* a peer is new: send ours now */
static unsigned long long unk_sent_set; /* the live peers it last went to */
static unsigned long long unk_recv, unk_bad;

void unk_tick(long long now)
{
	static unsigned char buf[1 + CLUNK_FRAME_MAX];
	static struct clunk_table t;
	unsigned long long gen = pc_obs_unknown_gen(), set = 0;
	size_t n;
	int i;

	if (!C.node_id || now - unk_sent_ms < 1000)
		return;
	/* the live set as a signature: a peer that became live since the last send has
	 * not heard us, and must not wait 30 s for the refresh */
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (node && clpeers_live(p, now))
			set += ((unsigned long long)(unsigned)node << 20) ^
				(unsigned long long)(i + 1) * 0x9E3779B97F4A7C15ULL;
	}
	if (gen == unk_sent_gen && !unk_force && set == unk_sent_set &&
	    now - unk_sent_ms < UNK_REFRESH_MS)
		return;
	pc_obs_unknown_local(&t);
	buf[0] = M_UNKCMD;
	n = clunk_write(&t, (unsigned)C.node_id, buf + 1, sizeof buf - 1);
	if (!n)
		return;
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		if (!__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) ||
		    !clpeers_live(p, now))
			continue;
		clsend_seal(&p->addr, buf, n + 1);
	}
	unk_sent_gen = gen;
	unk_sent_set = set;
	unk_sent_ms = now;
	unk_force = 0;
}

void handle_unkcmd(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	static struct clunk_table t;       /* the peer thread's alone */
	struct unk_peer *u;
	struct peer *p;
	unsigned node;
	int slot;

	if (n < 1 || clunk_parse(pt + 1, n - 1, &node, &t) != 0) {
		__atomic_add_fetch(&unk_bad, 1, __ATOMIC_RELAXED);
		return;
	}
	if (!(p = clpeers_by_id_from(&C.pt, node, from)))
		return;
	slot = (int)(p - C.pt.peers);
	pthread_mutex_lock(&unk_mx);
	if (!unk_peers[slot])
		unk_peers[slot] = calloc(1, sizeof *unk_peers[slot]);
	u = unk_peers[slot];
	if (u) {
		if (u->node != (int)node)
			unk_force = 1;         /* first word from it: answer with ours */
		u->node = (int)node;
		u->at_ms = cl_now_ms();
		u->t = t;
	}
	pthread_mutex_unlock(&unk_mx);
	__atomic_add_fetch(&unk_recv, 1, __ATOMIC_RELAXED);
}

int pc_cluster_unknown_fleet(const struct clunk_table *self,
		struct clunk_table *out, int *members, int *reporting)
{
	long long now = cl_now_ms();
	int i;

	memset(out, 0, sizeof *out);
	clunk_fold(out, self, 0);
	*members = *reporting = 1;
	if (C.enabled) {
		pthread_mutex_lock(&unk_mx);
		for (i = 0; i < C.pt.n_peers; i++) {
			struct peer *p = &C.pt.peers[i];
			int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);
			const struct unk_peer *u = unk_peers[i];

			if (!node || !clpeers_live(p, now))
				continue;
			(*members)++;
			if (u && u->node == node && now - u->at_ms < UNK_STALE_MS) {
				clunk_fold(out, &u->t, node);
				(*reporting)++;
			}
		}
		pthread_mutex_unlock(&unk_mx);
		for (i = 0; i < out->n; i++)
			if (!out->rows[i].node)
				out->rows[i].node = C.node_id;
	}
	clunk_sort(out);
	return C.enabled;
}

void pc_cluster_unknown_figures(unsigned long long *recv,
		unsigned long long *bad)
{
	*recv = __atomic_load_n(&unk_recv, __ATOMIC_RELAXED);
	*bad = __atomic_load_n(&unk_bad, __ATOMIC_RELAXED);
}

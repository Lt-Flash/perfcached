/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cleagercu.c - when an eager miss is final: the node's settle time, its catch-up to the live
 * READY peers and the peers in doubt.  The peer thread's tick writes; workers read with atomics. */
#include <string.h>

#include "compat/dprint.h"
#include "store.h"
#include "cluster.h"
#include "clpeers.h"
#include "logrl.h"
#include "clstate.h"
#include "claskfill.h"
#include "clfigs.h"
#include "cleagercu.h"

/* an eager miss is final only on a node holding every record, which READY does not say: not
 * before this node has been up cl_witness_grace_ms() (set once at start; 0 = not yet ticked) */
static long long eager_settle_ms;

/* nor before it has caught up: holds at least the record count of every live READY peer. Latched
 * once per process (counts move both ways later); only when every live collection is eager */
static int eager_caught_up;

static int all_live_eager(void)
{
	int c, any = 0;

	for (c = 0; c < pc_store_count(); c++) {
		if (!pc_store_live(c))
			continue;
		if (!pc_store_eager_enabled(pc_store_ht(c)))
			return 0;
		any = 1;
	}
	return any;
}

/* T600: the counts alone never settle while the peers hold records no client reads (a 7k gap
 * stood on PROD for hours, every miss parked on a pull) - so the pulls' own answers decide too */
#define CATCHUP_EVIDENCE   1000        /* pull answers per window */
#define CATCHUP_HIT_PCT    1           /* at most this share found a record: the doubt is spent */
#define CATCHUP_MIN_MS     (4 * cl_witness_grace_ms())  /* the sweeps' re-sends land first */

static void eager_catchup_tick(long long now)
{
	static unsigned long long h0, m0;
	unsigned long long dh, dm;
	unsigned int mine, most = 0;
	int i, seen = 0, behind = 0;

	if (__atomic_load_n(&eager_caught_up, __ATOMIC_RELAXED))
		return;
	if (!all_live_eager()) {
		__atomic_store_n(&eager_caught_up, 1, __ATOMIC_RELAXED);
		return;
	}
	if (C.role == PC_ROLE_JOINING || pc_node_state() != PC_NST_READY)
		return;
	mine = self_entries();
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		if (!__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) ||
		        !clpeers_live(p, now) || p->nstate != PC_NST_READY)
			continue;
		if (p->entries > mine) {
			behind = 1;            /* behind this peer: keep asking */
			if (p->entries > most)
				most = p->entries;
		}
		seen++;
	}
	if (!seen) {
		h0 = C.st.pull_hits;       /* nobody to compare with yet */
		m0 = C.st.pull_misses;
		return;
	}
	if (behind) {
		long long t0 = __atomic_load_n(&eager_settle_ms, __ATOMIC_RELAXED);

		if (!t0 || now - t0 < CATCHUP_MIN_MS) {
			h0 = C.st.pull_hits;   /* the window opens after it */
			m0 = C.st.pull_misses;
			return;
		}
		dh = C.st.pull_hits - h0;
		dm = C.st.pull_misses - m0;
		if (dh + dm < CATCHUP_EVIDENCE)
			return;
		h0 = C.st.pull_hits;
		m0 = C.st.pull_misses;
		if (dh * 100 > (dh + dm) * CATCHUP_HIT_PCT)
			return;            /* the peers still hold what it lacks */
		__atomic_store_n(&eager_caught_up, 1, __ATOMIC_RELAXED);
		LM_NOTICE("cluster: caught up - holding %u record(s) to a peer's %u, but %llu of "
			"the last %llu pull answers found nothing this node lacks; an eager miss "
			"here is final from now on\n", mine, most, dm, dh + dm);
		return;
	}
	__atomic_store_n(&eager_caught_up, 1, __ATOMIC_RELAXED);
	LM_NOTICE("cluster: caught up - holding %u record(s), as many as every "
		"live peer; an eager miss here is final from now on\n", mine);
}

/* a returning peer is doubted alone, and only if it may hold what this node lacks: it ran on
 * cut off (same incarnation) or replayed a WAL tail (RECOVERED) */
#define DOUBT_MAX (PC_CL_NODE_MAX + 1)
static struct { int node; unsigned int incarn; unsigned char live, seen, young;
	long long doubt_ms; } dq[DOUBT_MAX];
static int eager_doubt_n, eager_doubt_node;      /* read by workers */

/* indexed by node id: every id a fleet can assign has its slot */
static int dq_slot(int node)
{
	if (node <= 0 || node >= DOUBT_MAX)
		return -1;
	dq[node].node = node;
	return node;
}

static void eager_doubt_tick(long long now, int own)
{
	int i, k, n = 0, one = 0, young = 0;

	for (k = 0; k < DOUBT_MAX; k++)
		dq[k].seen = 0;
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!node || !clpeers_live(p, now) || (k = dq_slot(node)) < 0)
			continue;
		/* a restart inside PEER_UP_MS never left: its new incarnation says so */
		if (p->incarn == dq[k].incarn ? dq[k].incarn && !dq[k].live :
		        p->start_kind == PC_START_RECOVERED) {
			dq[k].doubt_ms = now;
			dq[k].young = (unsigned char)own;  /* opened in our own start window */
			if (pc_logrl_ok(LRL_EAGER_DOUBT, &p->addr))
				LM_NOTICE("cluster: node %d is back %s - its writes may "
					"not have reached this node, so a miss asks it for "
					"%lld s\n", node, p->incarn == dq[k].incarn ?
					"from a partition" : "with a recovered log",
					cl_witness_grace_ms() / 1000);
		}
		dq[k].incarn = p->incarn;
		dq[k].live = dq[k].seen = 1;
	}
	for (k = 0; k < DOUBT_MAX; k++) {
		if (!dq[k].seen)
			dq[k].live = 0;
		if (dq[k].doubt_ms && now - dq[k].doubt_ms >= cl_witness_grace_ms())
			dq[k].doubt_ms = 0;
		if (dq[k].doubt_ms) {
			n++;
			one = dq[k].node;
			young |= dq[k].young;
		}
	}
	/* ask one peer alone only if this node was complete when it came back: a young
	 * node would ask that peer for another's keys */
	__atomic_store_n(&eager_doubt_node, n == 1 && !young ? one : 0,
		__ATOMIC_RELAXED);
	__atomic_store_n(&eager_doubt_n, n, __ATOMIC_RELEASE);
}

void eager_settle_tick(long long now)
{
	long long t = __atomic_load_n(&eager_settle_ms, __ATOMIC_RELAXED);

	if (!t)                                /* this node's own start */
		__atomic_store_n(&eager_settle_ms, (t = now), __ATOMIC_RELAXED);
	eager_doubt_tick(now, now - t < cl_witness_grace_ms());
	eager_catchup_tick(now);
	askfill_tick(now);
}

int pc_cluster_eager_miss_final(void)
{
	long long t = __atomic_load_n(&eager_settle_ms, __ATOMIC_RELAXED);

	return t && cl_now_ms() - t >= cl_witness_grace_ms() &&
		!__atomic_load_n(&eager_doubt_n, __ATOMIC_ACQUIRE) &&
		__atomic_load_n(&eager_caught_up, __ATOMIC_RELAXED) &&
		pc_node_state() == PC_NST_READY &&
		__atomic_load_n(&C.px.recv_nomem, __ATOMIC_RELAXED) == 0;
}

/* the one peer a miss asks while only it is doubted; 0 = ask all - as a node
 * not yet caught up does, or it would ask one peer for another's keys */
int pc_cluster_eager_doubt_one(void)
{
	long long t = __atomic_load_n(&eager_settle_ms, __ATOMIC_RELAXED);

	if (!t || cl_now_ms() - t < cl_witness_grace_ms() ||
	    !__atomic_load_n(&eager_caught_up, __ATOMIC_RELAXED))
		return 0;
	return __atomic_load_n(&eager_doubt_node, __ATOMIC_RELAXED);
}

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clreq.c - a worker's requests on the peer plane: the locator and negative caches, the parked
 * request table and the completion queues.  Workers, the peer thread and the bulk thread all
 * call it; the failure reason and the pull's cap are per thread. */
#include <stdint.h>
#include <string.h>
#include <time.h>

#include "compat/dprint.h"
#include "daemon.h"                  /* pc_worker_id() */
#include "cluster.h"
#include "clfwd.h"
#include "clloc.h"
#include "clpend.h"
#include "clpeers.h"
#include "clretain.h"
#include "clstate.h"
#include "clreq.h"

/* the same clock, coarse - a few ns through the vDSO, at most a
 * jiffy behind now_ms(); for the write path's "anything to clear?" */
static long long now_ms_coarse(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC_COARSE, &ts);
	return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* ---- the locator and negative caches: clloc's, the wrappers read cl_now_ms() --- */

int pc_neg_hit(const char *col, size_t cn, const char *key, size_t kn)
{
	return clloc_neg_hit(&C.lc, col, cn, key, kn, cl_now_ms());
}

void pc_neg_set(const char *col, size_t cn, const char *key, size_t kn,
		int ms)
{
	clloc_neg_set(&C.lc, col, cn, key, kn, cl_now_ms(), ms);
}

void pc_neg_clear(const char *col, size_t cn, const char *key, size_t kn)
{
	/* every negative entry has expired: the write skips the key's hash and slot; 20 ms
	 * covers the coarse clock's lag */
	if (now_ms_coarse() > __atomic_load_n(&C.lc.neg_until_ms,
	        __ATOMIC_ACQUIRE) + 20)
		return;
	clloc_neg_clear(&C.lc, col, cn, key, kn);
}

/* the delete's version rides the negative entry, and every versioned one is RETAINED past it
 * (clretain.h): local deletes and those applied from peers all pass here */
void pc_neg_set_ver(const char *col, size_t cn, const char *key, size_t kn,
		int ms, unsigned long long ver)
{
	long long now = cl_now_ms();

	clloc_neg_set_ver(&C.lc, col, cn, key, kn, now, ms, ver);
	clretain_note(col, cn, key, kn, ver, (unsigned int)(now / 1000));
}

/* a numbered delete - planted as any, retained with its number
 * so the members' marks can forget it */
void neg_set_ver_num(const char *col, size_t cn, const char *key,
		size_t kn, int ms, unsigned long long ver,
		const struct clfwd_tomb_num *num)
{
	long long now = cl_now_ms();

	clloc_neg_set_ver(&C.lc, col, cn, key, kn, now, ms, ver);
	clretain_note_n(col, cn, key, kn, ver, (unsigned int)(now / 1000),
		num->oid, num->incarn, num->seq);
}

/* a replayed EXPIRY: planted as any tombstone, retained as the expiry the peer kept - never as a
 * delete, which would be replayed onward as one */
void neg_set_ver_expiry(const char *col, size_t cn, const char *key,
		size_t kn, int ms, unsigned long long ver, int keep)
{
	long long now = cl_now_ms();

	clloc_neg_set_ver(&C.lc, col, cn, key, kn, now, ms, ver);
	clretain_note_expiry(col, cn, key, kn, ver, (unsigned int)(now / 1000),
		keep);
}

/* a local drop's mark: retained apart from deletes, or the per-peer sweep would replay a restarted
 * node's startup flush to the peers as deletes */
void pc_neg_set_ver_local(const char *col, size_t cn, const char *key,
		size_t kn, int ms, unsigned long long ver)
{
	long long now = cl_now_ms();

	clloc_neg_set_ver(&C.lc, col, cn, key, kn, now, ms, ver);
	clretain_note_local(col, cn, key, kn, ver, (unsigned int)(now / 1000));
}

/* when the 2-s entry has lapsed (or held no version) the retained table answers, so every receive
 * path refuses a copy older than a retained delete, for tombstone_retain_s */
int pc_neg_ver(const char *col, size_t cn, const char *key, size_t kn,
		unsigned long long *ver)
{
	long long now = cl_now_ms();
	uint64_t v = 0, rv;
	int r = clloc_neg_ver(&C.lc, col, cn, key, kn, now, &v);

	/* the later of the two - a cached version can lag the retained one */
	if ((rv = clretain_get(col, cn, key, kn, (unsigned int)(now / 1000))) > v) {
		*ver = rv;
		return 1;
	}
	*ver = v;
	return r;
}

int pc_loc_get(const char *col, size_t cn, const char *key, size_t kn)
{
	return clloc_get(&C.lc, col, cn, key, kn);
}

void pc_loc_set(const char *col, size_t cn, const char *key, size_t kn,
		int node)
{
	clloc_set(&C.lc, col, cn, key, kn, node);
}

void pc_loc_clear(const char *col, size_t cn, const char *key, size_t kn)
{
	clloc_clear(&C.lc, col, cn, key, kn);
}

/* ---- completion queues (clpend) ---------------------------------------- */

void pc_cluster_worker_register(int worker, int efd)
{
	if (clpend_cq_register(&C.pd, worker, efd) != 0)
		LM_ERR("cluster: no completion queue for worker %d (out of memory?) - its "
			"pulls and forwards are answered only by their deadline, counted in "
			"pend_cq_dropped\n", worker);
}

void post_done_ex(int worker, uint32_t req, int kind, int found,
		int ok, long long newval, int from_node, unsigned int ttl_left,
		const unsigned char *val, int vlen, int jop, int count,
		unsigned long long ver, int timedout)
{
	clpend_cq_post(&C.pd, worker, req, kind, found, ok, newval, from_node,
		ttl_left, val, vlen, jop, count, ver, timedout);
}

void post_done_unconfirmed(int worker, uint32_t req, int kind, int node,
		int jop, int timedout)
{
	struct pc_pull_done d;

	memset(&d, 0, sizeof d);
	d.req = req;
	d.kind = kind;
	d.jop = jop;
	d.timedout = timedout;
	d.unconfirmed = 1;
	d.unavail_node = node;
	clpend_cq_post_d(&C.pd, worker, &d);
}

void post_done(int worker, uint32_t req, int found,
		unsigned int ttl_left, const unsigned char *val, int vlen)
{
	post_done_ex(worker, req, PC_DONE_PULL, found, found, 0, 0,
		ttl_left, val, vlen, 0, 0, 0, 0);
}

int pc_cluster_drain(int worker, struct pc_pull_done *out, int max)
{
	return clpend_cq_drain(&C.pd, worker, out, max);
}

/* ---- pending table ------------------------------------------------------ */

/* the ONLY release of a parked slot, so occupancy is exact; idempotent.  The clpend lock
 * must be held */
void pend_release(struct pending *p)
{
	clpend_release_locked(&C.pd, p);
}

/* set beside every 0 return from a begin(); see PC_CLFAIL_* */
__thread int cl_fail;

int pc_cluster_last_fail(void)
{
	return cl_fail;
}

int pc_cluster_pend_cap(void)
{
	return C.pd.cap;
}

int pc_cluster_pend_free(void)
{
	int f = C.pd.cap - clpend_used(&C.pd);

	return f > 0 ? f : 0;
}

/* see cluster.h */
__thread long long pend_cap_ms;

uint32_t pend_alloc(int kind, int expect, int extra_ms,
		struct pending **out)
{
	uint32_t req;
	int reason;
	long long now = cl_now_ms();

	if (pend_cap_ms) {                 /* not past the mget's deadline */
		long long room = pend_cap_ms - now - C.pull_timeout_ms;

		if (extra_ms > room)
			extra_ms = (int)room;
	}
	req = clpend_alloc(&C.pd, kind, expect, extra_ms, pc_worker_id(),
		now, C.pull_timeout_ms, out, &reason);
	if (!req) {
		unsigned long long n = clpend_exhausted(&C.pd);

		/* once, then at most every 10 s with the running total: it fires under the
		 * very load that caused it */
		if (n == 1 || now - C.pend_log_ms >= 10000) {
			C.pend_log_ms = now;
			LM_ERR("cluster: parked-request table FULL (%d slots) "
				"- %llu request(s) refused so far.  A forward "
				"or pull that cannot park is refused, not "
				"queued: that is the backpressure.  A client "
				"that cannot route (any RESP client) forwards "
				"most keys and hits this under pipelining; a "
				"cluster-aware client computes the owner and "
				"parks nothing.  stats.cluster.pend_peak "
				"shows the high-water mark.\n",
				C.pd.cap, n);
		}
		cl_fail = reason;
	}
	return req;
}

void cl_st_unavail_fast(void)
{
	__atomic_fetch_add(&C.st.unavailable_fail_fast, 1, __ATOMIC_RELAXED);
}

/* [cluster] peer_unavailable_ms: how long a peer that left a request unanswered is not asked
 * (S536); 0 = never marked (every request waits for it, as before) */
static int peer_unavail_ms = 2000;

void pc_cluster_set_peer_unavailable_ms(int ms)
{
	peer_unavail_ms = ms;
}

/* a request reached this node and the deadline came first: mark it, so the next requests do
 * not wait for it too.  Peer thread, from the sweep */
static void silent_peer(int node, void *ctx)
{
	struct peer *p = peer_by_node(node);
	long long now = *(long long *)ctx;

	C.st.pull_unanswered++;
	if (p) {
		clpeers_mark_unanswered(p, now, peer_unavail_ms);
		clloss_pair_answer(&p->loss, 0, now);       /* S537: an answer lost or late */
	}
}

void cl_answer_heard(int node)
{
	struct peer *p = node ? peer_by_node(node) : NULL;

	if (p)
		clloss_pair_answer(&p->loss, 1, cl_now_ms());
}

void pc_cluster_set_peer_suspect_ms(int ms)
{
	clpeers_suspect_ms = ms;
}

void pc_cluster_peer_silence(int node, unsigned long long *unanswered,
		long long *until_wall_ms, long long *unavail_for_ms, const char **why)
{
	long long now = cl_now_ms();
	int i;

	*unanswered = 0;
	*until_wall_ms = 0;
	*unavail_for_ms = 0;
	*why = "";
	for (i = 0; node && i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		if (__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) != node)
			continue;
		*unanswered = __atomic_load_n(&p->pull_unanswered, __ATOMIC_RELAXED);
		if (clpeers_marked(p, now)) {
			struct timespec ts;

			clock_gettime(CLOCK_REALTIME, &ts);
			*until_wall_ms = (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000 +
				__atomic_load_n(&p->unavail_until_ms, __ATOMIC_RELAXED) - now;
		}
		if (clpeers_state_serves(p->nstate) && clpeers_unavailable(p, now)) {
			long long since = p->unavail_since_ms;

			*unavail_for_ms = since && now > since ? now - since : 1;
			*why = clpeers_suspect(p, now) ? "silent" : "unanswered";
		}
		return;
	}
}

/* silent for the alert: a READY peer whose requests went unanswered from silent_since_ms to
 * silent_last_ms, no answer between (one resets both), the last within the past 5 s */
int pc_cluster_peers_silent(int *nodes, int max, long long hold_ms)
{
	long long now = cl_now_ms();
	int i, n = 0;

	for (i = 0; i < C.pt.n_peers && n < max; i++) {
		struct peer *p = &C.pt.peers[i];
		long long since = p->silent_since_ms, last = p->silent_last_ms;

		if (clpeers_live(p, now) && p->nstate == PC_NST_READY && since &&
		    last - since >= hold_ms && now - last < 5000)
			nodes[n++] = p->node;
	}
	return n;
}

void expire_pending(void)
{
	long long now = cl_now_ms();

	C.st.pull_timeouts += clpend_expire_cb(&C.pd, now, silent_peer, &now);
	C.recon.unruled += C.pd.reconcile_expired;
	C.pd.reconcile_expired = 0;
}

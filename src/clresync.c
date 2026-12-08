/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clresync.c - resync and rejoin: drop what was stored before the absence and pull the fleet's
 * state from a survivor, then verify the survivor that served the copy.  Peer thread; the
 * survivor's marks are read under the bulk thread's hand-off as before. */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "compat/dprint.h"
#include "compat/timer.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "upstream.h"
#include "metrics.h"
#include "rdb.h"
#include "recover.h"
#include "ackstate.h"                /* the watermarks */
#include "daemon.h"
#include "cluster.h"
#include "clboot.h"
#include "clinit.h"
#include "clpeers.h"
#include "clrecon.h"
#include "clstate.h"
#include "clfwdh.h"
#include "clresync.h"
#include "clrecwalk.h"

#define fnv1a64 clinit_fnv1a64

/* ---- resync: drop what was stored before the absence, pull the fleet's state (RECOVERING) --
 * When away > resync_after_s, or a rebuild with no witness; a restart with none keeps all. */

/* a live READY peer that can stand for the fleet: up cl_witness_grace_ms() and not younger than this
 * node by more (a peer restarted meanwhile may hold only its own WAL); most records wins */
struct peer *resync_source(long long now)
{
	long long self_boot = now - (long long)pc_metrics_uptime() * 1000;
	struct peer *best = NULL;
	int i;

	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		if (!__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) ||
		    !clpeers_live(p, now) || p->nstate != PC_NST_READY ||
		    !p->entries || !p->boot_ms ||
		    p->boot_ms + cl_witness_grace_ms() > now ||
		    p->boot_ms > self_boot + cl_witness_grace_ms())
			continue;
		if (!best || p->entries > best->entries)
			best = p;
	}
	return best;
}

static void resync_arm(void)
{
	C.decide_on = 0;                   /* the copy's end reports ready */
	C.resync_on = 1;
	C.resync_dropped_now = 0;
	C.rec_col = 0;
	C.rec_cursor = 0;
	C.recon.witness = 0;
	C.st.resyncing = 1;
	pc_node_state_set(PC_NST_RECOVERING);
}

void resync_begin(const struct peer *src, const char *why)
{
	C.boot_prefer = 0;
	C.st.resyncs++;
	resync_arm();
	LM_WARN("cluster: resync - %s: dropping every record this node stored "
		"before its absence and pulling the fleet's state (node %d holds "
		"%u record(s)); RECOVERING until it holds it\n", why,
		__atomic_load_n(&src->node, __ATOMIC_ACQUIRE), src->entries);
}

#define SURVIVOR_STILL_MS 3000

/* the hold ends with no copy to wait for: READY, serving the records the pass still rules on, as
 * before the hold; @why when it ran out */
void decide_end(const char *why)
{
	C.decide_on = 0;
	if (why)
		LM_WARN("cluster: %s - ready, serving its records while the fleet rules on them\n",
			why);
	if (C.role != PC_ROLE_JOINING)
		pc_node_state_set(PC_NST_READY);
}

int spcs_cb(uint64_t member, uint32_t incarn, uint64_t oid,
		uint32_t sincarn, uint64_t mark, void *ctx)
{
	struct spcs *s = ctx;
	int i;

	(void)member; (void)incarn; (void)mark;
	for (i = 0; i < s->n; i++)
		if (s->v[i].oid == oid && s->v[i].incarn == sincarn)
			return 0;
	if (s->n == (int)(sizeof s->v / sizeof s->v[0]))
		return 1;
	s->v[s->n].oid = oid;
	s->v[s->n++].incarn = sincarn;
	return 0;
}

/* short of deletes: its mark of a space below the highest any member reports, and still for
 * SURVIVOR_STILL_MS - its state lacks them, so copying it brings keys back.  -1: a mark below it
 * that moved since, or none yet (a delete in flight, a table just filling); @final reads those as
 * moving (not short) and missing (short) */
int peer_short(const struct peer *p, const struct spcs *s, long long now,
		int final)
{
	uint64_t member, m, hi, applied;
	long long moved;
	int i, open = 0;

	if (!p->has_ident || !p->acks)
		return 0;                      /* nothing to judge it by */
	member = fnv1a64(p->ident, sizeof p->ident);
	for (i = 0; i < s->n; i++) {
		uint64_t oid = s->v[i].oid, head;
		uint32_t inc = s->v[i].incarn;

		if (oid == member && inc == p->incarn)
			continue;              /* its own run's deletes are its own */
		head = pc_ack_fleet_max(oid, inc, NULL, 0);
		if (pc_ack_known(oid, inc, &applied, &hi) && hi > head)
			head = hi;
		if (!head)
			continue;
		if (!pc_ack_fleet_mark(member, oid, inc, &m)) {
			if (final)
				return 1;
			open = 1;
			continue;
		}
		if (m >= head)
			continue;
		if (pc_ack_fleet_moved(member, oid, inc, &moved) &&
		    now - moved < SURVIVOR_STILL_MS)
			open |= !final;
		else
			return 1;
	}
	return open ? -1 : 0;
}

/* 12ol: a survivor - live, READY, and up since before this node's absence (a witness), the
 * fullest of those short of no delete (*whole), else the fullest.  Its state is the fleet's.
 * *wait: a witness's marks are too fresh to judge yet - ask again next tick, for at most
 * SURVIVOR_STILL_MS */
struct peer *survivor(long long now, int *whole, int *wait)
{
	struct peer *best = NULL, *full = NULL;
	struct spcs s;
	int i, final, sh;
	long long open = -1;               /* the most records an undecided witness holds */
	static long long first_ask;

	if (!first_ask)
		first_ask = now;
	if (self_survivor_wait_ms && now - first_ask < self_survivor_wait_ms) {
		*whole = 0;
		*wait = 1;
		return NULL;
	}
	if (!C.surv_since || now - C.surv_since > 4 * SURVIVOR_STILL_MS)
		C.surv_since = now;            /* this pick's first ask, not an earlier pass's */
	final = now - C.surv_since >= SURVIVOR_STILL_MS;
	s.n = 0;
	(void)pc_ack_fleet_each(spcs_cb, &s);
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		if (!__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) ||
		    !clpeers_live(p, now) || p->nstate != PC_NST_READY ||
		    !is_witness(p))
			continue;
		if (!full || p->entries > full->entries)
			full = p;
		sh = peer_short(p, &s, now, final);
		if (sh < 0 && (long long)p->entries > open)
			open = p->entries;
		if (!sh && (!best || p->entries > best->entries))
			best = p;
	}
	*whole = best != NULL;
	/* only an undecided witness that would be picked over the best one judged holds the pick */
	*wait = open >= 0 && (!best || open > (long long)best->entries);
	if (*wait)
		return NULL;
	C.surv_since = 0;
	if (best && best != full)
		LM_NOTICE("cluster: rejoin - node %d holds more records (%u) but is short "
			"of deletes the fleet made; node %d (%u) is copied instead\n",
			__atomic_load_n(&full->node, __ATOMIC_ACQUIRE), full->entries,
			__atomic_load_n(&best->node, __ATOMIC_ACQUIRE), best->entries);
	return best ? best : full;
}

/* 12ol: drop the records in question and copy the survivor's state whole (a write this node
 * never pushed goes with them); no snapshot until the copy is complete */
void rejoin_begin(const struct peer *s, int whole)
{
	int node = __atomic_load_n(&s->node, __ATOMIC_ACQUIRE);

	C.boot_prefer = node;
	C.rejoin_on = 1;
	C.rejoin_whole = whole;
	__atomic_store_n(&C.rejoin_src, 0, __ATOMIC_RELEASE);
	C.st.rejoins++;
	pc_rdb_hold(1);
	resync_arm();
	LM_NOTICE("cluster: rejoin - node %d has been up since before %s "
		"(%lld s before), so it holds the fleet's state: dropping the "
		"%s and copying that state whole (%u record(s)); RECOVERING "
		"until it holds it\n", node, C.rec_floored ? "the deletes in "
		"question were lost" : C.rec_rebuild ? "this node was cut off"
		: "this node went down", (C.recon.death_mono - s->boot_ms) / 1000,
		C.rec_floored || C.rec_rebuild ? "records stored before then"
		: "replayed records", s->entries);
}

/* every survivor gone before the copy finished: start again from this node's own files, which
 * no snapshot has touched since the copy began; with no survivor then, it keeps them */
void rejoin_lost(const char *why)
{
	LM_WARN("cluster: rejoin - %s: stopping without a snapshot to start again "
		"from this node's own files\n", why ? why : "no peer that was up "
		"through this node's absence is left to copy from");
	C.rejoin_on = -1;                  /* stopping: the bootstrap is not re-picked */
	pc_daemon_restart_from_files();
}

/* a pull completed: its source must still be the survivor picked - a peer restarted since
 * serves what it replayed, not the fleet's state; ready only once it says so */
void rejoin_verify(void)
{
	int node = __atomic_load_n(&C.rejoin_src, __ATOMIC_ACQUIRE), i;
	long long end = __atomic_load_n(&C.rejoin_end_ms, __ATOMIC_ACQUIRE);
	struct peer *p = peer_by_node(node);
	unsigned int inc = 0;
	char why[160];

	for (i = 0; i < C.rejoin_ncand; i++)
		if (C.rejoin_cand[i] == node)
			inc = C.rejoin_inc[i];
	if (!p || p->alive_ms <= end) {
		if (cl_now_ms() - end < PEER_UP_MS)
			return;                    /* its next ALIVE says */
		snprintf(why, sizeof why, "node %d, which served the copy, has not "
			"been heard from since", node);
		rejoin_lost(why);
		return;
	}
	if (!inc || p->incarn != inc || !is_witness(p)) {
		snprintf(why, sizeof why, "node %d restarted after it was picked, so "
			"the copy it served is what it replayed, not a survivor's state",
			node);
		rejoin_lost(why);
		return;
	}
	__atomic_store_n(&C.rejoin_src, 0, __ATOMIC_RELEASE);
	if (C.reconcile_on && C.cfg_eager && !self_test_reconcile) {
		/* a pass asked during the copy rules first: no READY between two copies */
		LM_NOTICE("cluster: rejoin - node %d is still the survivor that served the "
			"copy; a pass asked during it rules before this node serves\n", node);
		C.decide_on = 1;
		C.decide_ms = cl_now_ms();
		return;
	}
	LM_NOTICE("cluster: rejoin - node %d is still the survivor that served the "
		"copy; ready\n", node);
	pc_node_state_set(PC_NST_READY);
}

struct rs_ctx {
	pcache_htable_t *ht;
	const char *col;
	int n, cap, nf;
	str *k;
};

static int resync_cb(const str *key, const str *val, unsigned int exp,
		void *arg)
{
	struct rs_ctx *r = arg;
	unsigned long long v;
	unsigned int wt;

	(void)val;
	(void)exp;
	/* only a record in question (recovered, or stored before a rebuilt
	 * member's absence): one written since is this node's own */
	if (pcache_ht_getmeta(r->ht, key, &v, &wt) != 0 || !rec_held(wt))
		return 0;
	/* a write-through mark goes with its record, never alone: the record's walk may have
	 * passed before the boundary moved up past both */
	if (r->nf && pc_upstream_mark_held(r->col, strlen(r->col), key->s,
	        (size_t)key->len))
		return 0;
	if (r->n == r->cap) {
		int nc = r->cap ? r->cap * 2 : 64;
		str *nk = realloc(r->k, (size_t)nc * sizeof *nk);

		if (!nk)
			return 0;          /* kept: the next resync or walk drops it */
		r->k = nk;
		r->cap = nc;
	}
	r->k[r->n].s = malloc((size_t)key->len);
	if (!r->k[r->n].s)
		return 0;
	memcpy(r->k[r->n].s, key->s, (size_t)key->len);
	r->k[r->n].len = key->len;
	r->n++;
	return 0;
}

/* the drop done: the hold off, the pass replaced by a joiner's pull */
static void resync_pull(void)
{
	const char *what = C.rec_floored ? "in question" : "stored before the absence";

	C.resync_on = 0;
	C.reconcile_on = 0;
	C.rec_rebuild = 0;
	C.rec_floored = 0;
	C.resync_floor = 1;                /* the floors, in boot_request */
	clrecon_walk_stop(&C.recon);
	clboot_rearm(&C.bt, cl_now_ms());
	LM_NOTICE("cluster: %s - dropped %llu record(s) %s; pulling the fleet's "
		"state now\n", C.rejoin_on ? "rejoin" : "resync",
		C.resync_dropped_now, what);
}

/* a ~2 ms slice of the drop.  No tombstone (the fleet deleted them, or the pull brings them
 * back) and no refusal mark (the pull's copy of a live key is the version dropped here) */
void resync_step(long long now)
{
	struct rs_ctx r;
	int i;

	if (C.rejoin_on && pc_rdb_busy())
		return;                    /* a snapshot begun before the hold walks: let it land */
	memset(&r, 0, sizeof r);
	while (C.rec_col < pc_store_count()) {
		pcache_htable_t *ht = pc_store_ht(C.rec_col);

		if (!ht || !pc_store_live(C.rec_col) ||
		    !pc_store_eager_enabled(ht)) {
			C.rec_col++;
			C.rec_cursor = 0;
			continue;
		}
		r.ht = ht;
		r.col = pc_store_name(C.rec_col);
		r.nf = pc_upstream_binds(r.col, strlen(r.col)) == 2;
		r.n = 0;
		pc_store_scan(ht, &C.rec_cursor, RECONCILE_BUCKETS,
			PCACHE_SCAN_NOVAL, resync_cb, &r);
		for (i = 0; i < r.n; i++) {
			if (store_remove(ht, &r.k[i]) == 1) {
				C.st.resync_dropped++;
				C.resync_dropped_now++;
			}
			free(r.k[i].s);
		}
		if (!C.rec_cursor) {
			C.rec_col++;
			continue;
		}
		if (cl_now_ms() - now >= 2) {
			free(r.k);
			return;
		}
	}
	free(r.k);
	resync_pull();
}

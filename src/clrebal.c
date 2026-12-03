/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clrebal.c - placement maintenance: the replicas-short warning, the reshard walk, the surplus
 * copies reclaimed once the fleet settled, the possess probe and the rebalancer.  The ticks run
 * on the peer thread; pc_cluster_rebalance is read by workers. */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "compat/dprint.h"
#include "compat/timer.h"
#include "core/pcache_htable.h"
#include "config.h"                    /* PC_MAX_COLLECTIONS */
#include "store.h"
#include "wal.h"
#include "pc_slot.h"
#include "cluster.h"
#include "clmap.h"
#include "clpeers.h"
#include "clpend.h"
#include "clplace.h"
#include "clsend.h"
#include "clspread.h"
#include "clstate.h"
#include "clmigrun.h"
#include "clreq.h"
#include "clsweep.h"
#include "cltomb.h"
#include "clspack.h"
#include "clpullsrv.h"
#include "clrebal.h"

/* a warning when `replicas` exceeds the live members - the
 * reading and when to say it are clspread's, the words are here */
struct clspread_short replicas_short = CLSPREAD_SHORT_INIT;

void replicas_short_tick(long long now)
{
	int k = pc_cluster_replicas(), live;

	if (k <= 0)
		return;
	live = 1 + clpeers_count_live(&C.pt, now);
	switch (clspread_short_step(&replicas_short, k,
	        pc_node_state() >= PC_NST_READY, pc_shard_grace(), live)) {
	case CLSPREAD_SHORT:
		LM_WARN("cluster: replicas = %d with %d live member(s): every "
			"key has at most %d copies until the fleet grows\n",
			k, live, live);
		break;
	case CLSPREAD_MET:
		LM_NOTICE("cluster: replicas = %d met again by %d live "
			"members\n", k, live);
		break;
	}
}

int pc_cluster_replicas_short(void)
{
	return clspread_short_now(&replicas_short);
}

uint32_t possess_probe(const char *col, size_t collen,
		const char *key, size_t klen, int holder_node)
{
	unsigned char msg[16 + 256 + 4096];
	struct pending *slot = NULL;
	struct peer *pr = peer_by_node(holder_node);
	uint32_t req;
	size_t n;

	if (!C.enabled || !pr || collen > 255 || klen > 4096)
		return 0;
	req = pend_alloc(PC_DONE_POSSESS, 1, 0, &slot);
	if (!req)
		return 0;
	if (collen >= sizeof slot->col || klen >= sizeof slot->key) {
		/* the answer has to carry the key back or we could not tell
		 * WHICH record was confirmed - refuse rather than guess */
		clpend_release(&C.pd, slot);
		return 0;
	}
	{
		struct clpend_fill f = { .col = col, .collen = collen, .key = key, .klen = klen };

		if (!clpend_fill(&C.pd, slot, req, &f))
			return 0;
	}
	n = build_pull_req(msg, sizeof msg, req, col, collen, key, klen);
	clsend_seal(&pr->addr, msg, n);
	__atomic_fetch_add(&C.st.pull_sent, 1, __ATOMIC_RELAXED);
	return req;
}

/* shard mode: ship each key whose HRW owner is now a peer to that owner, budgeted per peer;
 * the shard grace extends while records flow, so readers keep the broadcast fallback */
static void shard_reshard_tick(void)
{
	long long now = cl_now_ms();
	int i, have = 0;

	for (i = 0; i < pc_store_count(); i++) {
		if (!pc_store_live(i))
			continue;
		if (pc_store_shard_enabled(pc_store_ht(i))) {
			have = 1;
			break;
		}
	}
	if (!have)
		return;
	for (i = 0; i < C.pt.n_peers; i++) {
		if (!clpeers_live(&C.pt.peers[i], now))
			continue;
		if (run_migration(&C.pt.peers[i], 4 << 20, 1, 0, NULL, NULL, NULL, 0))
			shard_note_change();
	}
}

/* ---- reclaiming surplus copies ---------------------------------------------
 * a copy outside the holder set gets no writes yet serves local hits: stale until its TTL */
#define SPREAD_RECLAIM_PER_TICK  64    /* keys examined-and-dropped per tick */

/* settled is clspread's decision (reclaim only on the shared map) */
static int spread_settled(int c)
{
	return clspread_settled(pc_cluster_replicas(), pc_shard_grace(),
		cl_map_usable() ? cl_map() : NULL, C.node_id, &C.pt, c,
		cl_now_ms());
}

struct reclaim_ctx {
	int k;
	int n;
	unsigned scanned;
	long long deadline_ms;
	struct { char key[CLSPREAD_RECLAIM_KEYMAX]; int klen; } hit[SPREAD_RECLAIM_PER_TICK];
};

/* collect here, delete after the walk: removing during an iteration skips records */
static int reclaim_cb(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *arg)
{
	struct reclaim_ctx *r = arg;

	(void)val; (void)mt;
	if ((r->scanned++ & 511) == 0) {
		beat_pump();
		if (cl_now_ms() >= r->deadline_ms)
			return -1;             /* liveness: resume next tick */
	}
	if (r->n >= SPREAD_RECLAIM_PER_TICK)
		return -1;
	if (!clspread_reclaim_candidate(key->s, key->len, r->k))
		return 0;                      /* ours, degraded, or unbuffered */
	memcpy(r->hit[r->n].key, key->s, (size_t)key->len);
	r->hit[r->n].klen = key->len;
	r->n++;
	return 0;
}

/* every beat: the settle hold counts beats (30 s, not ten sweep periods' 100 s), a pass runs each
 * sweep period, and every beat while the last one still found surplus copies */
void spread_reclaim_tick(void)
{
	extern void pc_wal_del(const char *, const char *, int);
	static unsigned int cursor[PC_MAX_COLLECTIONS];
	static unsigned int settled_for[PC_MAX_COLLECTIONS];
	static unsigned char busy[PC_MAX_COLLECTIONS];
	static unsigned int beat;
	int c, i, k = pc_cluster_replicas();

	if (!k || !C.enabled)
		return;
	beat++;
	for (c = 0; c < pc_store_count(); c++) {
		pcache_htable_t *ht;
		struct reclaim_ctx r;
		const char *nm;

		if (!pc_store_live(c) || !pc_store_eager_enabled(pc_store_ht(c)))
			continue;
		/* settled, and for long enough - or the sweep restarts */
		if (!clspread_hold(&settled_for[c], &cursor[c], spread_settled(c))) {
			busy[c] = 0;
			continue;
		}
		if (!busy[c] && beat % REPL_SWEEP_BEATS)
			continue;              /* idle: one pass a sweep period */
		ht = pc_store_ht(c);
		nm = pc_store_name(c);
		r.k = k;
		r.n = 0;
		r.scanned = 0;
		r.deadline_ms = cl_now_ms() + 200;
		pcache_ht_iter_meta_from(ht, &cursor[c], reclaim_cb, &r);
		busy[c] = r.n > 0;
		/* ask before dropping: a live K-set does not prove a holder HOLDS the record;
		 * only every holder's yes (CLPEND_ANS_POSSESS) deletes; anything else keeps it */
		for (i = 0; i < r.n; i++) {
			unsigned kslot;
			int holder;

			kslot = pc_key_slot(r.hit[i].key,
				(size_t)r.hit[i].klen);
			holder = spread_next_holder(kslot, k, 0);
			if (holder <= 0) {
				C.px.spread_possess_kept++;
				continue;      /* nobody to ask: keep it */
			}
			if (possess_probe(nm, strlen(nm), r.hit[i].key,
			        (size_t)r.hit[i].klen, holder))
				C.px.spread_possess_sent++;
			else
				C.px.spread_possess_kept++;
		}
	}
}

/* the rebalancer's last verdict: written by the peer thread alone, read relaxed - a reader
 * may mix fields from adjacent ticks, which is still true of the fleet */
enum { RB_NONE = 0, RB_SMALL, RB_BAND, RB_NOPEER, RB_SHED };
static struct {
	int code, node, settled;
	unsigned int self, mean;
	long long kb, settled_since, last_move;
	unsigned long long moved, sheds;
} rb;

static void rb_set(int code, unsigned int self, unsigned int mean, int node,
		long long kb)
{
	int settled = code != RB_SHED;

	__atomic_store_n(&rb.self, self, __ATOMIC_RELAXED);
	__atomic_store_n(&rb.mean, mean, __ATOMIC_RELAXED);
	__atomic_store_n(&rb.node, node, __ATOMIC_RELAXED);
	__atomic_store_n(&rb.kb, kb, __ATOMIC_RELAXED);
	if (settled && !__atomic_load_n(&rb.settled, __ATOMIC_RELAXED))
		__atomic_store_n(&rb.settled_since, (long long)time(NULL),
			__ATOMIC_RELAXED);
	if (!settled)
		__atomic_store_n(&rb.settled_since, 0LL, __ATOMIC_RELAXED);
	__atomic_store_n(&rb.settled, settled, __ATOMIC_RELAXED);
	__atomic_store_n(&rb.code, code, __ATOMIC_RELEASE);
}

void pc_cluster_rebalance(struct pc_rebalance *out)
{
	int code = __atomic_load_n(&rb.code, __ATOMIC_ACQUIRE);
	unsigned int self = __atomic_load_n(&rb.self, __ATOMIC_RELAXED);
	unsigned int mean = __atomic_load_n(&rb.mean, __ATOMIC_RELAXED);

	memset(out, 0, sizeof *out);
	out->settled = code != RB_SHED;
	out->settled_since = __atomic_load_n(&rb.settled_since, __ATOMIC_RELAXED);
	out->last_move = __atomic_load_n(&rb.last_move, __ATOMIC_RELAXED);
	out->moved_records = __atomic_load_n(&rb.moved, __ATOMIC_RELAXED);
	out->ticks_shed = __atomic_load_n(&rb.sheds, __ATOMIC_RELAXED);
	switch (code) {
	case RB_SMALL:
		snprintf(out->reason, sizeof out->reason,
			"no live peer to level against");
		break;
	case RB_BAND:
		snprintf(out->reason, sizeof out->reason,
			"within band: this node %u.%u%%, fleet mean %u.%u%% "
			"(sheds only above mean + 5%%)", self / 10, self % 10,
			mean / 10, mean % 10);
		break;
	case RB_NOPEER:
		snprintf(out->reason, sizeof out->reason,
			"no peer less utilized than this node (%u.%u%%)",
			self / 10, self % 10);
		break;
	case RB_SHED:
		snprintf(out->reason, sizeof out->reason,
			"shedding up to %lld KB to node %d (this node %u.%u%%, "
			"fleet mean %u.%u%%)",
			__atomic_load_n(&rb.kb, __ATOMIC_RELAXED),
			__atomic_load_n(&rb.node, __ATOMIC_RELAXED),
			self / 10, self % 10, mean / 10, mean % 10);
		break;
	default:
		snprintf(out->reason, sizeof out->reason,
			"no rebalance tick yet");
	}
}

void pc_rebalance_tick(void)
{
	unsigned int self_per_mille = live_per_mille(self_live_kb(),
		self_total_mb());
	unsigned int sum = self_per_mille, mean, best_util = 1000, excess;
	struct peer *best = NULL;
	int i, n = 1;

	if (!C.enabled)
		return;
	tomb_catchup_tick();               /* deletes a peer missed */
	shard_reshard_tick();              /* ownership first: deterministic
	                                    * moves are not load leveling */
	eager_repl_tick();                 /* then the eager synchronizer */
	for (i = 0; i < C.pt.n_peers; i++) {
		unsigned int u;

		if (!clpeers_live(&C.pt.peers[i], cl_now_ms()) || !C.pt.peers[i].total_mb)
			continue;
		u = live_per_mille(C.pt.peers[i].live_kb, C.pt.peers[i].total_mb);
		sum += u;
		n++;
		/* ties go to more ABSOLUTE free space, or data double-hops
		 * through a tiny empty node */
		if (u < best_util || (u == best_util && best &&
		        C.pt.peers[i].free_mb > best->free_mb)) {
			best_util = u;
			best = &C.pt.peers[i];
		}
	}
	if (n < 2 || !best) {
		rb_set(RB_SMALL, self_per_mille, self_per_mille, 0, 0);
		return;
	}
	mean = sum / (unsigned int)n;
	/* level by UTILIZATION, not free bytes: shed only above mean + band, to the least
	 * utilized peer, and only the EXCESS, so it cannot overshoot and oscillate */
	if (self_per_mille <= mean + 50) {     /* band: 50 per-mille = 5% */
		rb_set(RB_BAND, self_per_mille, mean, 0, 0);
		return;
	}
	if (best_util >= self_per_mille) {
		rb_set(RB_NOPEER, self_per_mille, mean, 0, 0);
		return;
	}
	{
		long long budget = 4 << 20;    /* 4MB per 10s tick */
		unsigned long long before = C.px.migrated_out;

		excess = (self_per_mille - mean) * self_total_mb() / 1000;
		if ((long long)excess << 20 < budget)
			budget = (long long)excess << 20;
		if (budget <= 0) {
			rb_set(RB_BAND, self_per_mille, mean, 0, 0);
			return;
		}
		rb_set(RB_SHED, self_per_mille, mean, best->node, budget >> 10);
		run_migration(best, budget, 0, 0, NULL, NULL, NULL, 0);
		/* what this tick moved, by the records the migration counted out */
		if (C.px.migrated_out > before) {
			__atomic_fetch_add(&rb.moved, C.px.migrated_out - before,
				__ATOMIC_RELAXED);
			__atomic_store_n(&rb.last_move, (long long)time(NULL),
				__ATOMIC_RELAXED);
		}
		__atomic_fetch_add(&rb.sheds, 1, __ATOMIC_RELAXED);
	}
}

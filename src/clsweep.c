/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clsweep.c - the eager sweep: repair behind the write-path push, backfill to an empty member,
 * the digest gate that confines a cycle to the slots that differ, and the diff rounds toward a
 * member back from its WAL.  Peer thread. */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "compat/dprint.h"
#include "compat/timer.h"
#include "core/pcache_htable.h"
#include "config.h"                    /* PC_MAX_COLLECTIONS */
#include "store.h"
#include "pc_slot.h"
#include "cluster.h"
#include "clmap.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clplace.h"
#include "clsend.h"
#include "clsgmix.h"                 /* the sweep gate's digest term */
#include "clspread.h"
#include "clstate.h"
#include "clmigrun.h"
#include "clrdg.h"
#include "clrecwalk.h"
#include "clsweep.h"

/* eager store: a peer's mark advances to the sweep's start tick only after a CLEAN pass, so
 * a loss or budget cut just retries; a rejoined peer's zeroed marks force a full resync */
/* backfill for @target is sent by the lowest live member besides it, so an empty node gets
 * the keyspace once; two senders in a race are absorbed by the version compare */
static int lowest_live_sender(int target, int col)
{
	long long now = cl_now_ms();
	int i;

	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int id = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!id || id == target)
			continue;
		if (!clpeers_live(p, now))
			continue;
		if (p->nstate == PC_NST_RECOVERING || p->nstate == PC_NST_CONNECTING)
			continue;              /* still pulling its own, or not admitted yet */
		/* a candidate that holds nothing (its ALIVE count) can send nothing, at any age */
		if (!p->entries || p->start_kind == PC_START_COLD)
			continue;
		if (p->backfill[col] &&
		        now - p->fresh_ms < BACKFILL_SENDER_HOLDOFF_MS)
			continue;              /* arrived empty just now:
			                        * holds nothing worth sending */
		if (id < C.node_id)
			return 0;              /* someone smaller will do it */
	}
	return 1;
}

/* a live peer past its admission (not CONNECTING, not STALLED): one that can be elected */
int admitted_peer_live(long long now)
{
	int i;

	for (i = 0; i < C.pt.n_peers; i++)
		if (C.pt.peers[i].node && clpeers_usable(&C.pt.peers[i], now) &&
		        C.pt.peers[i].nstate != PC_NST_STALLED &&
		        !addr_eq(&C.pt.peers[i].addr, &C.master_addr))
			return 1;
	return 0;
}

/* a write was skipped to this peer while it was CONNECTING (the writer kept a copy): once it is
 * usable and placed, a walk sends what it now holds.  Every beat */
void spread_missed_tick(void)
{
	long long now = cl_now_ms();
	int i, c;

	if (!pc_cluster_replicas())
		return;
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int id = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!__atomic_load_n(&p->missed, __ATOMIC_RELAXED))
			continue;
		if (!clpeers_holds_slots(p, now)) {
			__atomic_store_n(&p->missed, 0, __ATOMIC_RELAXED);
			continue;              /* gone past its grace: the set moved without it */
		}
		if (!id || !clpeers_usable(p, now) || p->nstate == PC_NST_RECOVERING)
			continue;
		if (cl_map_usable() && !pc_clmap_placeable(pc_clmap_find(cl_map(), (uint16_t)id)))
			continue;              /* not placed yet: a walk now would send nothing */
		__atomic_store_n(&p->missed, 0, __ATOMIC_RELAXED);
		for (c = 0; c < PC_MAX_COLLECTIONS; c++) {
			p->setrepair[c] = 1;
			p->repl_cursor[c] = 0;
		}
		LM_NOTICE("cluster: node %d was skipped by writes while CONNECTING - re-placing the "
			"keys it now holds\n", id);
	}
}

/* a node the incoming map makes placeable is owed what it now holds: a write skipped while it was
 * CONNECTING reached no one, and reclaim must not drop the other copy before the walk sends it */
void spread_note_placeable(const struct pc_clmap *m)
{
	long long now = cl_now_ms();
	unsigned int i;
	int j, c;

	if (!pc_cluster_replicas() || !C.map_valid)
		return;                        /* the first map after a start re-places nothing */
	for (i = 0; i < m->nnodes; i++) {
		const struct pc_clmap_node *nd = &m->node[i];

		/* keys move to it from holders that were never skipped (formation's placement shifts),
		 * so every holder walks; spread_missed_tick() covers a node skipped while still placed */
		if (nd->node_id == (uint16_t)C.node_id || !pc_clmap_placeable(nd) ||
		        pc_clmap_placeable(pc_clmap_find(&C.map, nd->node_id)))
			continue;
		for (j = 0; j < C.pt.n_peers; j++) {
			struct peer *p = &C.pt.peers[j];

			if (__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) != (int)nd->node_id ||
			        !clpeers_live(p, now))
				continue;
			for (c = 0; c < PC_MAX_COLLECTIONS; c++) {
				p->setrepair[c] = 1;
				p->repl_cursor[c] = 0;
			}
			LM_NOTICE("cluster: node %u is placeable in the new map - re-placing the "
				"keys it now holds\n", nd->node_id);
		}
	}
}

/* a change in the spread holder set arms a backfill (from zero, copies included): a newly
 * promoted holder can only get a key from a holder that received it */
static void spread_note_set_change(void)
{
	static unsigned long long last_fp;
	unsigned long long fp;
	long long now = cl_now_ms();
	int i, c;

	if (!pc_cluster_replicas())
		return;
	fp = clspread_set_fp(&C.pt, now);      /* who is in the set */
	if (fp == last_fp)
		return;
	if (last_fp) {
		LM_NOTICE("cluster: the spread holder set changed - "
			"re-placing the keys whose holders moved\n");
		for (i = 0; i < C.pt.n_peers; i++) {
			if (!clpeers_live(&C.pt.peers[i], now))
				continue;
			for (c = 0; c < PC_MAX_COLLECTIONS; c++) {
				C.pt.peers[i].setrepair[c] = 1;
				C.pt.peers[i].repl_cursor[c] = 0;
			}
		}
		C.px.spread_repaired++;
	}
	last_fp = fp;
}

/* ---- the digest-gated sweep ------------------------------------------------
 * re-sends only slots whose digests differ; the receiver's version check still decides */
struct sg_col {
	unsigned char st;              /* 0 idle, 1 asked, 2 walking diffs */
	uint32_t req;
	unsigned char parts, got;
	unsigned char got_part[32];    /* which parts answered: a duplicated
	                                * reply must not count twice */
	long long deadline_ms;
	unsigned int start;            /* the tick the digests were taken */
	unsigned int rot;              /* the anti-entropy window's turn */
	unsigned char full;            /* a diff round: every slot held asked */
	unsigned char diff[PC_SLOTS / 8];
};
/* each cycle also compares 1/SG_ROT of all slots: a write whose push AND repeat were lost
 * sits below the mark where only this rotation looks */
#define SG_ROT 64
struct sg_peer {
	int node;                      /* whom this is for: a slot is reused */
	int fails;
	long long off_until_ms;
	struct sg_col *c[PC_MAX_COLLECTIONS];
};
static struct sg_peer *sg_tab[PC_CL_MAXPEER];
static uint32_t sg_next_req;
int pc_sweep_digests = 1;       /* [cluster] sweep_digests */

void pc_cluster_set_sweep_digests(int on)
{
	pc_sweep_digests = on ? 1 : 0;
}

/* the peer side: this node's digests, recomputed at most once a tick per
 * collection - the parts of one request, and several askers, share it */
struct sg_mine {
	unsigned int tick;
	unsigned long long pub;
	uint64_t dig[PC_SLOTS];
};
static struct sg_mine *sg_mine[PC_MAX_COLLECTIONS];

int sg_walk_cb(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *arg)
{
	struct sg_walk *w = arg;
	unsigned int slot;

	if ((w->scanned++ & 511) == 0)
		beat_pump();
	/* the sweep's own dying-soon skip, so expiry lag does not churn */
	if (mt->expires && mt->expires <= w->now + REPL_SWEEP_BEATS)
		return 0;
	slot = pc_key_slot(key->s, (size_t)key->len);
	if (w->peer) {
		/* spread: only slots both nodes hold; a surplus copy's slot
		 * is never gated (it would always differ) */
		if (w->kk && !pc_spread_in_set(slot, w->peer, w->kk))
			return 0;
		if (w->kk && !pc_spread_in_set(slot, 0, w->kk)) {
			SG_SET(w->ungated, slot);
			return 0;
		}
		if (!(mt->rflags & PCACHE_F_PASSIVE) &&
		        (!w->mark || mt->wtick > w->mark))
			SG_SET(w->cand, slot);
	}
	w->dig[slot] ^= sg_mix(key->s, (size_t)key->len, mt->ver, val->s,
		(size_t)val->len);
	if (w->has)
		SG_SET(w->has, slot);
	return 0;
}

/* ask @to for its digests of the @ask slots, SG_PER_DGRAM per part (sweep gate and
 * reconcile); returns the req id and *parts, 0 when nothing or too much to ask */
uint32_t sg_ask(const pc_addr *to, const char *col,
		size_t cl, const uint64_t *dig, const unsigned char *ask,
		unsigned int want, unsigned int *parts_out)
{
	unsigned char msg[64 + 256 + SG_PER_DGRAM * 10];
	unsigned int parts, p, s = 0, n;
	uint32_t req;

	*parts_out = 0;
	if (!want || cl > 255)
		return 0;
	parts = (want + SG_PER_DGRAM - 1) / SG_PER_DGRAM;
	if (parts > 255)
		return 0;
	req = ++sg_next_req ? sg_next_req : ++sg_next_req;
	for (p = 0; p < parts; p++) {
		unsigned char *q = msg, *np;

		*q++ = M_SWEEP_DIG;
		*q++ = (unsigned char)(req >> 24); *q++ = (unsigned char)(req >> 16);
		*q++ = (unsigned char)(req >> 8);  *q++ = (unsigned char)req;
		*q++ = (unsigned char)p;
		*q++ = (unsigned char)parts;
		*q++ = (unsigned char)cl;
		memcpy(q, col, cl); q += cl;
		np = q; q += 2;
		for (n = 0; s < PC_SLOTS && n < SG_PER_DGRAM; s++) {
			int b;

			if (!SG_BIT(ask, s))
				continue;
			*q++ = (unsigned char)(s >> 8); *q++ = (unsigned char)s;
			for (b = 56; b >= 0; b -= 8)
				*q++ = (unsigned char)(dig[s] >> b);
			n++;
		}
		np[0] = (unsigned char)(n >> 8); np[1] = (unsigned char)n;
		clsend_seal(to, msg, (size_t)(q - msg));
	}
	*parts_out = parts;
	return req;
}

static struct sg_col *sg_col_of(struct peer *pr, int i, int c)
{
	struct sg_peer *sp = sg_tab[i];

	if (!sp) {
		sp = sg_tab[i] = calloc(1, sizeof *sp);
		if (!sp)
			return NULL;
	}
	if (sp->node != pr->node) {        /* the slot changed hands */
		int k;

		for (k = 0; k < PC_MAX_COLLECTIONS; k++) {
			free(sp->c[k]);
			sp->c[k] = NULL;
		}
		sp->node = pr->node;
		sp->fails = 0;
		sp->off_until_ms = 0;
	}
	if (!sp->c[c])
		sp->c[c] = calloc(1, sizeof *sp->c[c]);
	return sp->c[c];
}

/* the sender's decision for one cycle of (peer, collection), taken with the cursor at 0;
 * @full, a diff round, asks every slot held here and ignores the mark */
static int sg_gate(struct peer *pr, int i, int c, long long now, int full)
{
	pcache_htable_t *ht = pc_store_ht(c);
	struct sg_peer *sp;
	struct sg_col *g;
	struct sg_walk w;
	uint64_t *dig;
	unsigned char *cand, *ungated;
	const char *col = pc_store_name(c);
	size_t cl = strlen(col);
	unsigned int s, parts, want = 0;
	uint32_t req;

	if (!ht || cl > 255 || !(g = sg_col_of(pr, i, c)))
		return SG_OFF;
	sp = sg_tab[i];
	if (sp->off_until_ms && now < sp->off_until_ms)
		return SG_OFF;
	if (g->st && g->full != full)
		g->st = 0;                     /* the other kind's round: asked again */
	if (g->st == 1) {
		if (g->got >= g->parts) {
			sp->fails = 0;         /* every part answered */
			C.px.sweep_gate_answered++;
			for (s = 0; s < PC_SLOTS / 8 && !g->diff[s]; s++)
				;
			if (s == PC_SLOTS / 8) {
				/* all equal: no walk.  The mark moves to when the
				 * digests were TAKEN - later writes are unswept */
				pr->repl_mark[c] = g->start ? g->start - 1 : 0;
				g->st = 0;
				C.px.sweep_gate_clean++;
				return SG_SKIP;
			}
			g->st = 2;
			return SG_WALK;
		}
		if (now < g->deadline_ms)
			return SG_WAIT;
		g->st = 0;                 /* unanswered: the old sweep */
		C.px.sweep_gate_unanswered++;
		if (++sp->fails >= SG_FAILS) {
			sp->off_until_ms = now + SG_OFF_MS;
			LM_NOTICE("cluster: node %d does not answer sweep digests "
				"(%d rounds) - it gets the full sweep for %lld s\n",
				pr->node, sp->fails, SG_OFF_MS / 1000);
		}
		return SG_OFF;
	}
	if (g->st == 2)
		return SG_WALK;               /* mid-walk: resumed by the caller */

	dig = calloc(PC_SLOTS, sizeof *dig);
	cand = calloc(PC_SLOTS / 8, 1);
	ungated = calloc(PC_SLOTS / 8, 1);
	if (!dig || !cand || !ungated) {
		free(dig); free(cand); free(ungated);
		return SG_OFF;
	}
	memset(&w, 0, sizeof w);
	w.dig = dig;
	w.cand = cand;
	w.ungated = ungated;
	w.peer = pr->node;
	w.kk = pc_cluster_replicas();
	w.now = get_ticks();
	w.mark = full ? 0 : pr->repl_mark[c];
	g->start = w.now;
	g->full = (unsigned char)full;
	if (cl_walk(ht, NULL, sg_walk_cb, &w) < 0) {
		/* digests of nothing would match nothing and move the mark: the old sweep instead */
		free(dig); free(cand); free(ungated);
		return SG_OFF;
	}
	C.px.sweep_gate_digested += w.scanned;
	memset(g->diff, 0, sizeof g->diff);
	g->rot = (g->rot + 1) % SG_ROT;
	for (s = 0; s < PC_SLOTS; s++) {
		if (SG_BIT(ungated, s))
			SG_SET(g->diff, s);     /* never gated: always walked */
		else if (full) {
			if (dig[s]) {           /* held here (a zero digest: near enough never) */
				SG_SET(cand, s);
				want++;
			} else
				SG_UNSET(cand, s);
		} else if (SG_BIT(cand, s) ||
		         (s % SG_ROT == g->rot &&
		          (!w.kk || (pc_spread_in_set(s, pr->node, w.kk) &&
		                     pc_spread_in_set(s, 0, w.kk))))) {
			/* rotation slots by PLACEMENT: an empty slot never reached sg_walk_cb, and
			 * one this node does not hold would always differ */
			SG_SET(cand, s);        /* compared this cycle */
			want++;
		}
	}
	if (!want) {
		/* nothing authored above the mark in a comparable slot: the
		 * old sweep would send nothing but the ungated slots */
		free(dig); free(cand); free(ungated);
		for (s = 0; s < PC_SLOTS / 8 && !g->diff[s]; s++)
			;
		if (s == PC_SLOTS / 8) {
			pr->repl_mark[c] = g->start ? g->start - 1 : 0;
			C.px.sweep_gate_idle++;
			return SG_SKIP;
		}
		g->st = 2;
		return SG_WALK;
	}
	/* the question, in parts: the compared slots are cand's */
	req = sg_ask(&pr->addr, col, cl, dig, cand, want, &parts);
	if (!req) {
		free(dig); free(cand); free(ungated);
		return SG_OFF;
	}
	C.px.sweep_gate_asked++;
	C.px.sweep_gate_slots_asked += want;
	free(dig); free(cand); free(ungated);
	g->req = req;
	g->parts = (unsigned char)parts;
	g->got = 0;
	memset(g->got_part, 0, sizeof g->got_part);
	g->deadline_ms = now + SG_TIMEOUT_MS;
	g->st = 1;
	return SG_WAIT;
}

void handle_sweep_dig(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	unsigned char out[16 + SG_PER_DGRAM * 2];
	unsigned char *q = out, *nq;
	unsigned int cl, cnt, k, diff = 0, now = get_ticks();
	pcache_htable_t *ht;
	struct sg_mine *m;
	char col[256];
	uint32_t req;
	int ci;

	if (n < 9)
		return;
	req = (uint32_t)pt[1] << 24 | (uint32_t)pt[2] << 16 |
		(uint32_t)pt[3] << 8 | pt[4];
	cl = pt[7];
	if (n < 8 + cl + 2)
		return;
	memcpy(col, pt + 8, cl);
	col[cl] = 0;
	cnt = (unsigned int)pt[8 + cl] << 8 | pt[9 + cl];
	if (n < 10 + cl + (size_t)cnt * 10 || cnt > SG_PER_DGRAM)
		return;
	ht = pc_store_find(col, cl);
	for (ci = 0; ci < pc_store_count(); ci++)
		if (pc_store_live(ci) && pc_store_ht(ci) == ht)
			break;
	if (!ht || ci == pc_store_count())
		return;                        /* no such collection: silence -
		                                * the asker sweeps as before */
	m = sg_mine[ci];
	if (!m && !(m = sg_mine[ci] = calloc(1, sizeof *m)))
		return;
	if (!m->tick || m->tick != now || m->pub != pc_store_pub_gen(ci)) {
		struct sg_walk w;

		memset(m->dig, 0, sizeof m->dig);
		memset(&w, 0, sizeof w);
		w.dig = m->dig;
		w.now = now;
		(void)pcache_ht_iter_meta(ht, sg_walk_cb, &w);
		m->tick = now;
		m->pub = pc_store_pub_gen(ci);
		C.px.sweep_gate_walks++;
	}
	*q++ = M_SWEEP_DIG_R;
	memcpy(q, pt + 1, 5); q += 5;      /* req and part, echoed */
	nq = q; q += 2;
	for (k = 0; k < cnt; k++) {
		const unsigned char *e = pt + 10 + cl + (size_t)k * 10;
		unsigned int slot = (unsigned int)e[0] << 8 | e[1];
		uint64_t d = 0;
		int b;

		for (b = 0; b < 8; b++)
			d = d << 8 | e[2 + b];
		if (slot >= PC_SLOTS || m->dig[slot] != d) {
			*q++ = e[0]; *q++ = e[1];
			diff++;
		}
	}
	nq[0] = (unsigned char)(diff >> 8); nq[1] = (unsigned char)diff;
	clsend_seal(from, out, (size_t)(q - out));
	(void)req;
}

/* the sender side: the answer to one part */
void handle_sweep_dig_r(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	uint32_t req;
	unsigned int cnt, k;
	int i, c;

	if (n < 8)
		return;
	req = (uint32_t)pt[1] << 24 | (uint32_t)pt[2] << 16 |
		(uint32_t)pt[3] << 8 | pt[4];
	cnt = (unsigned int)pt[6] << 8 | pt[7];
	if (n < 8 + (size_t)cnt * 2)
		return;
	if (rdg_answer(req, pt[5], pt + 8, cnt, from))
		return;                        /* the reconcile's round */
	for (i = 0; i < PC_CL_MAXPEER; i++) {
		struct sg_peer *sp = sg_tab[i];

		if (!sp)
			continue;
		for (c = 0; c < PC_MAX_COLLECTIONS; c++) {
			struct sg_col *g = sp->c[c];

			if (!g || g->st != 1 || g->req != req)
				continue;
			if (pt[5] >= g->parts ||
			        !addr_eq(from, &C.pt.peers[i].addr))
				return;            /* not a part asked, or not the peer asked */
			if (SG_BIT(g->got_part, pt[5]))
				return;            /* a duplicate of an answered part */
			SG_SET(g->got_part, pt[5]);
			for (k = 0; k < cnt; k++) {
				unsigned int slot = (unsigned int)pt[8 + 2 * k] << 8 |
					pt[9 + 2 * k];

				if (slot < PC_SLOTS)
					SG_SET(g->diff, slot);
			}
			C.px.sweep_gate_slots_diff += cnt;
			g->got++;
			return;
		}
	}
}

#define DSYNC_ROUNDS 8
/* a diff round's outcome toward a member back from its WAL: all equal ends it, a round that
 * does not shrink the differing slots twice running or the last round stops it */
static void dsync_round(struct peer *pr, int i, int c, int gate)
{
	struct sg_col *g;
	unsigned int s, n = 0;

	if (gate == SG_WAIT)
		return;
	if (gate == SG_OFF) {
		pr->dsync[c] = 0;
		C.px.dsync_off++;
		LM_NOTICE("cluster: no diff for node %d (%s) - it does not answer "
			"digests; it keeps what it recovered\n", pr->node,
			pc_store_name(c));
		return;
	}
	if (gate == SG_SKIP) {
		LM_NOTICE("cluster: diff sync with node %d done (%s) after %u "
			"round(s) - every slot matches\n", pr->node, pc_store_name(c),
			(unsigned int)pr->dsync[c] - 1);
		pr->dsync[c] = 0;
		C.px.dsync_done++;
		return;
	}
	if (!(g = sg_col_of(pr, i, c)))
		return;
	for (s = 0; s < PC_SLOTS; s++)
		if (SG_BIT(g->diff, s))
			n++;
	C.px.dsync_rounds++;
	C.px.dsync_slots += n;
	if (pr->dsync[c] > 1 && n >= pr->dsync_prev[c])
		pr->dsync_stall[c]++;
	else
		pr->dsync_stall[c] = 0;
	pr->dsync_prev[c] = n;
	if (pr->dsync_stall[c] >= 2 || pr->dsync[c] >= DSYNC_ROUNDS) {
		LM_NOTICE("cluster: diff sync with node %d stopped (%s) after %u "
			"round(s) - %u slot(s) still differ, newer there or deletes "
			"its reconcile rules on\n", pr->node, pc_store_name(c),
			(unsigned int)pr->dsync[c], n);
		pr->dsync[c] = 0;
		C.px.dsync_stopped++;
		return;                        /* this last walk still runs */
	}
	pr->dsync[c]++;
}

void eager_repl_tick(void)
{
	spread_note_set_change();

	long long now = cl_now_ms();
	int i, c;

	for (c = 0; c < pc_store_count(); c++) {
		if (!pc_store_live(c))
			continue;
		if (!pc_store_eager_enabled(pc_store_ht(c)))
			continue;
		for (i = 0; i < C.pt.n_peers; i++) {
			struct peer *pr = &C.pt.peers[i];
			unsigned int start, since;
			int clean = 0, bf, gate, ds, dswalk;
			struct sg_col *gc;

			if (!clpeers_live(pr, now))
				continue;
			/* no sweep for a peer pulling its own bootstrap: the pull
			 * carries its copies, the push its new writes */
			if (pr->nstate == PC_NST_RECOVERING || pr->nstate == PC_NST_CONNECTING)
				continue;          /* nor one still proving its links */
			/* a backfill walk may START only while the target reports cold: only the
			 * walker clears the flag, elsewhere it goes stale and is dropped here */
			if (pr->backfill[c] && !pr->repl_bfcycle[c] &&
			    !pr->setrepair[c] &&
			    !(pr->start_kind == PC_START_COLD ||
			      (pr->start_kind == PC_START_UNKNOWN && !pr->entries))) {
				pr->backfill[c] = 0;
				LM_NOTICE("cluster: node %d is established - a backfill "
					"armed for it here was never this node's to send, "
					"dropped as stale (%s)\n", pr->node,
					pc_store_name(c));
			}
			/* no walk for a target pulling its bootstrap: the armed flag covers a pull
			 * that fails and leaves it ready but cold */
			/* one sender is an EAGER rule; under spread every holder sends -
			 * duplication is bounded by K and the version check drops it */
			bf = pr->backfill[c] && pr->nstate != PC_NST_RECOVERING &&
				(pc_cluster_replicas() ||
				 lowest_live_sender(pr->node, c));
			/* a set repair is a backfill walk without the one-sender rule */
			if (pr->setrepair[c] && pr->nstate != PC_NST_RECOVERING)
				bf = 1;
			/* asked for whole: every peer walks it, the version compare keeps one */
			if (pr->askfill[c] && pr->nstate != PC_NST_RECOVERING)
				bf = 1;
			/* a backfill is a WHOLE cycle as sender: gaining the role mid-cycle
			 * starts over, losing it leaves the flag to the new sender */
			if (bf && pr->repl_cursor[c] && !pr->repl_bfcycle[c])
				pr->repl_cursor[c] = 0;
			if (!bf)
				pr->repl_bfcycle[c] = 0;
			if (pr->dsync[c] && (!pc_sweep_digests || pc_cluster_replicas())) {
				pr->dsync[c] = 0;
				C.px.dsync_off++;
				if (!pc_cluster_replicas())
					LM_NOTICE("cluster: no diff for node %d (%s) - "
						"sweep_digests = no; it keeps what it recovered\n",
						pr->node, pc_store_name(c));
			}
			ds = pr->dsync[c] && !bf;
			/* an ordinary cycle asks first (SKIP matched, WAIT, WALK the diffs, OFF
			 * the full sweep); a backfill or set repair is never gated */
			gate = SG_OFF;
			gc = NULL;
			if (!bf && pc_sweep_digests) {
				if (pr->repl_cursor[c] == 0)
					gate = sg_gate(pr, i, c, now, ds);
				else if ((gc = sg_col_of(pr, i, c)) && gc->st == 2)
					gate = SG_WALK;
			}
			if (ds && pr->repl_cursor[c] == 0)
				dsync_round(pr, i, c, gate);
			if (gate == SG_SKIP || gate == SG_WAIT)
				continue;
			if (gate == SG_WALK && !gc)
				gc = sg_col_of(pr, i, c);
			/* a diff round's walk sends copies too, in the differing slots only */
			dswalk = gate == SG_WALK && gc && gc->full;
			/* one slice of a resumable cycle: the start tick is taken at cursor 0
			 * only, or records written mid-cycle would fall below the next mark */
			if (pr->repl_cursor[c] == 0) {
				pr->repl_cycle[c] = get_ticks();
				pr->repl_dirty[c] = 0;
				pr->repl_bfcycle[c] = (unsigned char)bf;
				pr->repl_cycle_ms[c] = cl_now_ms();
				pr->repl_scanned[c] = 0;
				pr->repl_sent[c] = 0;
				/* a gated cycle started when its digests were taken */
				if (gate == SG_WALK && gc)
					pr->repl_cycle[c] = gc->start;
			}
			start = pr->repl_cycle[c];
			/* the mark covers only AUTHORED records (a copy's tick is its
			 * receipt), so a backfill walks from zero */
			since = bf ? 0 : pr->repl_mark[c];
			/* in a slot that differed, EVERY authored record goes: that heals
			 * a write whose push and repeat were both lost */
			if (gate == SG_WALK && gc)
				since = 0;
			{
				unsigned long long out0 = C.px.repl_out;
				int node0 = pr->node;
				pc_addr to0 = pr->addr;

				sg_walk_filter = gate == SG_WALK && gc ? gc->diff : NULL;
				mig_diff_walk = dswalk && !bf;
				run_migration(pr, 4 << 20, 2, since,
					pc_store_name(c), &clean,
					&pr->repl_cursor[c], bf || dswalk);
				mig_diff_walk = 0;
				sg_walk_filter = NULL;
				/* its pump handed the slot to another node: that one's
				 * zeroed cursor and marks are no cycle of this run */
				if (mig_slot_moved(pr, node0, &to0))
					continue;
				pr->repl_scanned[c] += C.last_run_scanned;
				pr->repl_sent[c] += C.px.repl_out - out0;
			}
			if (gate == SG_WALK && gc && pr->repl_cursor[c] == 0)
				gc->st = 0;            /* the gated walk is done */
			if (!clean)
				pr->repl_dirty[c] = 1;
			/* the sweep clock counts a cycle at cursor 0, clean or not:
			 * it times the walk, which a lost slice does not change */
			if (pr->repl_cursor[c] == 0) {
				C.st.repl_sweep_ms = (unsigned long long)
					(cl_now_ms() - pr->repl_cycle_ms[c]);
				C.st.repl_sweep_scanned = pr->repl_scanned[c];
				C.st.repl_sweep_sent = pr->repl_sent[c];
				C.st.repl_sweep_cycles++;
			}
			if (pr->repl_cursor[c] == 0 && !pr->repl_dirty[c]) {
				pr->repl_mark[c] = start ? start - 1 : 0;
				/* only a clean cycle that WAS a backfill clears the flags:
				 * an ordinary sweep (target recovering) carried no copies */
				if (pr->setrepair[c] && pr->repl_bfcycle[c]) {
					pr->setrepair[c] = 0;
					LM_NOTICE("cluster: re-placed the keys "
						"node %d now holds (%s)\n",
						pr->node, pc_store_name(c));
				}
				if (pr->repl_bfcycle[c] && pr->askfill[c]) {
					pr->askfill[c] = 0;
					LM_NOTICE("cluster: sent collection '%s' whole "
						"to node %d, as it asked\n",
						pc_store_name(c), pr->node);
				}
				if (pr->repl_bfcycle[c]) {
					pr->backfill[c] = 0;
					pr->repl_bfcycle[c] = 0;
					LM_NOTICE("cluster: backfilled node "
						"%d after its restart\n",
						pr->node);
				}
			}
		}
	}
}

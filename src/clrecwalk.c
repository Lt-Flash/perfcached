/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clrecwalk.c - reconcile a replayed keyspace against the live fleet (eager only): the witness,
 * the walk and its budget, the drops, and the rebuild passes a peer or a floor asks for.  Peer
 * thread; the beat touches the alive stamp. */
#include <fcntl.h>
#include <limits.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/stat.h>

#include "compat/dprint.h"
#include "compat/timer.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "upstream.h"
#include "wal.h"
#include "rdb.h"
#include "recover.h"
#include "ackstate.h"                /* the watermarks */
#include "statefile.h"
#include "cluster.h"
#include "clboot.h"
#include "clcodec.h"
#include "clmemb.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clpend.h"
#include "clrecon.h"
#include "clsend.h"
#include "clwire.h"
#include "cltomb.h"
#include "clstate.h"
#include "clfastp.h"
#include "clholdq.h"
#include "clrdg.h"
#include "clreq.h"
#include "clresync.h"
#include "clfwdh.h"
#include "clrecwalk.h"

/* [cluster] resync_after_s (a day by default; 0 = never by time) */
static long long resync_after_ms = 86400000LL;

void pc_cluster_set_resync_after(int s)
{
	resync_after_ms = s > 0 ? (long long)s * 1000 : 0;
}

/* nobody in the fleet has this key and eager holds everything: it was DELETED while this node was
 * down and replay revived it - drop it and log the delete, here: nothing waits on it */
void reconcile_drop(const struct clpend_ans_out *a)
{
	pcache_htable_t *ht = pc_store_find(a->col, a->collen);
	str k;

	/* a peer can restart between the probe and its answers: a "no" that may
	 * come from an empty store authorises nothing */
	if (any_live_peer_cold() || !reconcile_witness_live()) {
		C.st.reconcile_deferred++;
		C.recon.unruled++;
		return;
	}
	if (ht) {
		extern void pc_wal_del(const char *, const char *, int);
		char colz[64];

		k.s = (char *)a->key;
		k.len = (int)a->klen;
		/* written again since the probe - the write is the
		 * truth now, not the fleet's "no" about the old record */
		{
			unsigned long long v;
			unsigned int wt;

			if (pcache_ht_getmeta(ht, &k, &v, &wt) == 0 && !rec_held(wt)) {
				C.st.reconcile_rewritten++;
				return;
			}
		}
		if (store_remove(ht, &k) == 1) {
			memcpy(colz, a->col, a->collen);
			colz[a->collen] = 0;
			pc_wal_del(colz, a->key, (int)a->klen);
			C.st.reconciled++;
			LM_NOTICE("cluster: reconcile dropped %.*s/%.*s "
				"- recovered from the WAL but no node "
				"in the fleet still has it\n",
				(int)a->collen, a->col,
				(int)a->klen, a->key);
		}
	}
}

/* a record this node recovered and the fleet has not ruled on - EAGER ONLY: only an eager node
 * runs the pass that clears reconcile_on, so a shard node would be silenced for ever */
int rec_held(unsigned int wtick)
{
	return C.rec_hold && C.cfg_eager && wtick <= C.rec_tick;
}

/* ---- reconcile a replayed keyspace against the live fleet: EAGER ONLY ---
 * (a key no peer holds was deleted); the cost is a write this node never replicated. */
struct rec_ctx {
	pcache_htable_t *ht;               /* whose records are walked */
	const char *col;
	size_t collen;
	int budget;
	const unsigned char *diff;     /* only these slots, or NULL */
	unsigned int seen;             /* records walked this tick */
	int hold;                      /* asked by hold-check, not pull */
};

static int reconcile_cb(const str *key, const str *val, unsigned int exp,
		void *arg)
{
	struct rec_ctx *r = arg;

	(void)val;
	(void)exp;
	C.st.reconcile_walked++;           /* skipped ones too */
	/* only a record written at or before rec_tick is in question: a newer one is this node's
	 * own, and nobody else holding it yet is no evidence of a delete */
	{
		unsigned long long v;
		unsigned int wt;

		if (r->ht && pcache_ht_getmeta(r->ht, key, &v, &wt) == 0 &&
		    !rec_held(wt))
			return 0;
	}
	/* no budget stop: digest-skipped keys cost none, so one tick may walk most of a table -
	 * keep the beat going meanwhile */
	if ((r->seen++ & 511) == 511) {
		hq_flush();                /* not held across the pump */
		beat_pump();
	}
	/* a slot the witness holds identically has nothing to ask */
	if (r->diff && reconcile_digest_same(r->diff, key)) {
		C.st.reconcile_dig_skipped++;
		return 0;
	}
	/* by hold-check when every live member answers one - the
	 * same slot and outcome as a pull's probe, without the value */
	if (r->hold ? hq_add(r->col, r->collen, key->s, (size_t)key->len) :
	    pc_pull_begin_kind(r->col, r->collen, key->s, (size_t)key->len,
	        PC_DONE_RECONCILE) != 0) {
		if (!C.rec_start_ms)
			C.rec_start_ms = cl_now_ms();
		C.st.reconcile_probed++;
		if (r->hold)
			C.st.reconcile_holdq++;
	} else {
		C.recon.unruled++;             /* no slot, so not asked */
	}
	r->budget--;                       /* even unasked, or a full table burns the rounds */
	return 0;
}

/* a peer back EMPTY (COLD, or UNKNOWN not yet heard) says no to everything, so the pass waits
 * until none is live, and each drop re-checks; COLD ends within BACKFILL_SENDER_HOLDOFF_MS */
int any_live_peer_cold(void)
{
	long long now = cl_now_ms();
	int i;

	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		if (!clpeers_live(p, now))
			continue;
		if (p->start_kind == PC_START_COLD ||
		        p->start_kind == PC_START_UNKNOWN)
			return 1;
	}
	return 0;
}

/* the pass needs a WITNESS: a live peer up since before this node died (after a whole-fleet
 * outage every peer denies the others' keys).  Every clock error here falls toward KEEPING. */
#define ALIVE_STAMP_FILE   "alive"

static long long alive_stamp_mtime_ms(void)
{
	char path[600];
	struct stat sb;

	if (!C.state_dir[0])
		return 0;
	snprintf(path, sizeof path, "%s/" ALIVE_STAMP_FILE, C.state_dir);
	if (stat(path, &sb) != 0)
		return 0;
	return (long long)sb.st_mtim.tv_sec * 1000 + sb.st_mtim.tv_nsec / 1000000;
}

/* an idle eager node writes nothing: without this stamp its death estimate could be hours early
 * and no witness found.  Best effort - a failed stamp only makes the reconcile keep more. */
void alive_stamp_touch(void)
{
	char path[600];
	int fd;

	if (!C.cfg_eager || !C.state_dir[0])
		return;
	snprintf(path, sizeof path, "%s/" ALIVE_STAMP_FILE, C.state_dir);
	fd = open(path, O_WRONLY | O_CREAT | O_CLOEXEC, 0600);
	if (fd < 0)
		return;
	(void)futimens(fd, NULL);
	close(fd);
}

/* Called ONCE at init, before the first beat touches the stamp. */
long long reconcile_death_mono(void)
{
	struct timespec w;

	clock_gettime(CLOCK_REALTIME, &w);
	return clrecon_death_mono(pc_recovered_last_write_ms(),
		alive_stamp_mtime_ms(),
		(long long)w.tv_sec * 1000 + w.tv_nsec / 1000000, cl_now_ms());
}

/* THE predicate (clrecon): this peer was up, and complete, before we went
 * down - by the grace this file keeps */
int is_witness(const struct peer *p)
{
	return clrecon_is_witness(&C.recon, p->boot_ms, cl_witness_grace_ms());
}

/* asked every tick and at every drop: the witness that started the pass can die, leaving only
 * peers that came back with us */
int reconcile_witness_live(void)
{
	return clrecon_first_witness(&C.recon, &C.pt, cl_now_ms(),
		cl_witness_grace_ms(), NULL) != NULL;
}

/* the keepalive's sole_witness: 0 none live, the one's node id, or CLMEMB_SOLEWIT_MANY (two or
 * more, or no reconcile open); a peer refuses a restart only of the last witness */
int rec_witness_count(int *id)        /* no side effects */
{
	return clrecon_witnesses(&C.recon, &C.pt, cl_now_ms(), cl_witness_grace_ms(), id);
}

int rec_sole_witness(void)
{
	int id, n;

	if (!(C.rec_hold && C.cfg_eager)) {
		C.st.reconcile_witnesses_live = 0;
		return CLMEMB_SOLEWIT_MANY;
	}
	n = rec_witness_count(&id);
	C.st.reconcile_witnesses_live = n;
	return n == 0 ? 0 : n == 1 ? id : CLMEMB_SOLEWIT_MANY;
}

/* would a restart of this node NOW be witnessed, and when: a peer counts once up for the grace
 * plus both clock errors (uptime_s truncation, one alive-stamp period) */
#define RESTART_WITNESS_MS \
	(cl_witness_grace_ms() + ALIVE_STAMP_BEATS * 1000LL + 1000LL)

void restart_witness_note(void)
{
	struct clrecon_restart o;

	clrecon_restart(&C.pt, cl_now_ms(), RESTART_WITNESS_MS, C.node_id, &o);
	memcpy(C.st.restart_waits_for, o.waits_for,
		sizeof o.waits_for[0] * (size_t)o.waits_n);
	C.st.restart_witnesses = o.witnesses;
	C.st.restart_waits_n = o.waits_n;
	/* only an eager node reconciles, a lone one has nothing to ask; and not while a peer's
	 * reconcile is open - this node may be the only witness it has left */
	C.st.restart_safe = (!C.cfg_eager || !o.live || o.witnesses > 0) &&
		!o.waits_n;
	C.st.restart_safe_in_ms = C.st.restart_safe ? 0 : o.waits_n ? -1 :
		o.wait_ms;
}

static int reconcile_find_witness(void)
{
	long long now = cl_now_ms();
	int live;
	struct peer *src = resync_source(now);
	struct peer *p;

	/* away longer than resync_after_s - the fleet's whole state,
	 * whoever could rule on the records one by one */
	if (resync_after_ms && src && !C.rec_floored &&
	    C.recon.death_mono != LLONG_MIN &&
	    now - C.recon.death_mono > resync_after_ms) {
		char why[128];

		snprintf(why, sizeof why, "away ~%lld s, longer than "
			"resync_after_s (%lld)", (now - C.recon.death_mono) / 1000,
			resync_after_ms / 1000);
		resync_begin(src, why);
		return 0;
	}
	p = clrecon_first_witness(&C.recon, &C.pt, now, cl_witness_grace_ms(), &live);
	/* 12ol: a survivor holds the fleet's state - take it whole.  With none READY there is
	 * nobody to copy from or to ask: a split resyncs, a restart or a floor keeps all, below */
	if (!self_test_reconcile) {
		int whole, wait;
		struct peer *s = survivor(now, &whole, &wait);

		if (wait)
			return 0;              /* a witness's marks too fresh to judge: next tick */
		if (s) {
			rejoin_begin(s, whole);
			return 0;
		}
		p = NULL;
	}
	if (p) {
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		C.recon.witness = node;
		C.st.reconcile_witness = node;
		LM_NOTICE("cluster: reconcile - node %d has been up since "
			"before this node went down (%lld s before), so "
			"it saw anything deleted meanwhile; asking the "
			"fleet about %ld replayed record(s)\n", node,
			(C.recon.death_mono - p->boot_ms) / 1000,
			pc_recovered_records());
		if (C.decide_on)
			decide_end(NULL);      /* ruled on one by one: served meanwhile, as before */
		return 1;
	}
	/* back from a split with no witness (peers up through it, none long enough before it):
	 * pull the fleet's state.  A RESTART with none skips, below */
	if (live && src && C.rec_rebuild) {
		resync_begin(src, "no peer was up long enough before this "
			"absence to witness it");
		return 0;
	}
	if (live) {
		C.reconcile_on = 0;
		C.st.reconcile_skipped = 1;
		LM_NOTICE("cluster: reconcile SKIPPED - none of the %d live "
			"peer(s) was up and ready through this node's absence, "
			"so the fleet came back together and a \"no\" from any "
			"of them would only mean it lost its copy too.  Nothing "
			"is deleted.  "
			"A key deleted during the outage, if there was one, "
			"stays\n", live);
		if (C.decide_on)
			decide_end(NULL);
	}
	return 0;
}

static int pc_reconcile_rate_max = RECONCILE_PER_TICK_MAX;

void pc_cluster_set_reconcile_rate_max(int n)
{
	pc_reconcile_rate_max = n < RECONCILE_PER_TICK ? RECONCILE_PER_TICK : n;
}

/* ---- the probe budget, and how far the walk has got -------------------- */

/* the slice's probes (clrecon): the pending table's room and its refusals
 * and timeouts in, the second's budget out to the stats when renewed */
static int reconcile_slice_budget(long long now)
{
	int renewed, n = clrecon_slice_budget(&C.recon, now,
		C.pd.cap - clpend_used(&C.pd), clpend_exhausted(&C.pd),
		C.st.pull_timeouts, pc_reconcile_rate_max, &renewed);

	if (renewed)
		C.st.reconcile_budget = C.recon.budget;
	return n;
}

/* the keys the walk will visit, counted as it starts */
static void reconcile_walk_total(void)
{
	unsigned long long t = 0;
	int c;

	if (C.st.reconcile_walk_total)
		return;
	for (c = 0; c < pc_store_count(); c++) {
		pcache_htable_t *ht = pc_store_ht(c);

		if (pc_store_live(c) && ht && pc_store_eager_enabled(ht))
			t += pcache_ht_entries(ht);
	}
	C.st.reconcile_walk_total = t ? t : 1;
}

/* "finished asking" is not "ruled": a key kept by a silent peer or a refused drop is asked
 * only by another walk; the hold stays on through it.  1 = the pass goes on */
static int reconcile_walk_again(void)
{
	switch (clrecon_walk_end(&C.recon,
	        clpend_used_kind(&C.pd, PC_DONE_RECONCILE))) {
	case CLRECON_END_WAIT:
		return 1;
	case CLRECON_END_AGAIN:
		LM_NOTICE("cluster: reconcile walks again (%d of %d) - %llu key(s) "
			"got no verdict\n", C.recon.rounds, RECONCILE_ROUNDS,
			C.recon.unruled);
		C.recon.unruled = 0;
		C.st.reconcile_rounds++;
		C.rec_col = 0;
		C.rec_cursor = 0;
		C.st.reconcile_walk_total = 0;
		reconcile_walk_total();
		C.st.reconcile_walk_total += C.st.reconcile_walked;
		return 1;
	case CLRECON_END_GIVEUP:
		C.st.reconcile_unruled += C.recon.unruled;
		LM_WARN("cluster: reconcile stops asking - %llu key(s) still have no "
			"verdict after %d more walks: a live peer stayed silent, or was "
			"not fit to answer.  They are kept, so one the fleet deleted stays "
			"readable here\n", C.recon.unruled, RECONCILE_ROUNDS);
		return 0;
	default:
		return 0;
	}
}

/* one slice of probes: from the beat after reconcile_tick's checks, and from reconcile_pump
 * between beats while the beat's verdict stands */
static void reconcile_walk(void)
{
	struct rec_ctx r;
	/* a member that cannot answer hold-checks would leave every slot without its "no":
	 * pull while one is live */
	int hold_ok = pc_cluster_fleet_has(CLMEMB_FEAT_HOLDQ, NULL);

	reconcile_walk_total();
	/* a scan call finishes its window, so a slice can overshoot: the next slice owes it,
	 * keeping the per-second rate at the budget */
	r.budget = clrecon_slice_take(&C.recon, reconcile_slice_budget(cl_now_ms()));
	if (r.budget <= 0)
		return;
	r.seen = 0;
	while (r.budget > 0 && C.rec_col < pc_store_count()) {
		pcache_htable_t *ht = pc_store_ht(C.rec_col);

		r.ht = ht;
		r.col = pc_store_name(C.rec_col);
		r.collen = strlen(r.col);
		r.diff = reconcile_digest_filter(C.rec_col);
		/* not for a read-through collection: a pull there fetches from Redis (pull_serve),
		 * which a hold-check does not */
		r.hold = hold_ok && pc_upstream_binds(r.col, r.collen) != 1;
		/* only an EAGER collection has copies to ask about: a legacy eager-mode config
		 * leaves plain stores, where every peer truthfully answers "absent" */
		if (!ht || !pc_store_eager_enabled(ht)) {
			C.rec_col++;
			C.rec_cursor = 0;
			continue;
		}
		/* the store's cursor carries the table generation: across a resize the walk
		 * restarts, so a key may be asked twice but never skipped.  Keys only. */
		pc_store_scan(ht, &C.rec_cursor, RECONCILE_BUCKETS,
			PCACHE_SCAN_NOVAL, reconcile_cb, &r);
		if (!C.rec_cursor) {
			C.rec_col++;       /* this collection is done */
			continue;
		}
		if (r.budget <= 0) {
			clrecon_owe(&C.recon, r.budget);
			hq_flush();        /* the slice's last batch */
			return;            /* out of budget mid-collection */
		}
	}
	hq_flush();                        /* before "finished asking" */
	if (C.rec_col >= pc_store_count()) {
		if (reconcile_walk_again())
			return;
		C.reconcile_on = 0;
		clrecon_walk_stop(&C.recon);
		rdg_drop();
		C.st.reconcile_ms = C.rec_start_ms ? (unsigned long long)
			(cl_now_ms() - C.rec_start_ms) : 0;
		/* probes ISSUED, not resolved: each drop logs itself as its answer arrives */
		LM_NOTICE("cluster: reconcile pass finished asking - %llu "
			"key(s) probed; any that nobody still has are dropped "
			"as their answers arrive\n", C.st.reconcile_probed);
	}
}

void reconcile_tick(void)
{
	/* the beat decides afresh whether the slices may walk */
	clrecon_walk_stop(&C.recon);
	C.st.reconcile_open = C.reconcile_on && C.cfg_eager;
	clrecon_progress(&C.recon, cl_now_ms(), C.st.reconcile_open,
		C.fp.state == FPS_WALK, C.st.reconcile_walked,
		C.st.reconcile_walk_total, &C.st.reconcile_rate,
		&C.st.reconcile_eta_s);
	/* the hold outlives the pass until the last answer is in: a record the sweep pushes
	 * meanwhile reaches a peer that already answered "absent" - dropped here, kept there */
	C.rec_hold = C.reconcile_on ||
		clpend_used_kind(&C.pd, PC_DONE_RECONCILE) > 0;
	clwire_set_reconciling(C.rec_hold && C.cfg_eager);
	/* a resync is over once its pull has made this node READY; then a snapshot holds the
	 * fleet's state, and the files from before it go (12ol) */
	if (C.rejoin_on > 0 && pc_node_state() == PC_NST_RECOVERING &&
	    __atomic_load_n(&C.rejoin_src, __ATOMIC_ACQUIRE))
		rejoin_verify();
	if (C.st.resyncing && !C.resync_on &&
	    pc_node_state() >= PC_NST_READY) {
		/* a rejoin ends only by its copy: READY or CONNECTING any other way is not that, and
		 * a stop under way keeps the hold, so no snapshot replaces the files */
		if (C.rejoin_on < 0)
			return;                    /* stopping, to start again from its files */
		if (C.rejoin_on && !clboot_done(&C.bt)) {
			if (pc_node_state() != PC_NST_DRAINING)
				rejoin_lost(NULL);
			return;
		}
		C.st.resyncing = 0;
		C.boot_prefer = 0;
		C.rejoin_on = 0;
		pc_rdb_hold(0);
		C.snap_due = 1;
	}
	if (C.snap_due && pc_rdb_request_save() == 0)
		C.snap_due = 0;
	if (C.decide_on && (!C.reconcile_on || !C.cfg_eager))
		decide_end(NULL);                  /* the pass closed with no copy */
	else if (C.decide_on && cl_now_ms() - C.decide_ms > DECIDE_MAX_MS)
		decide_end("no ruling in 10 s on whether a peer up through this node's absence holds "
			"the fleet's state");
	if (!C.reconcile_on || !C.cfg_eager) {
		clrecon_nowit_stop(&C.recon);
		C.st.reconcile_no_witness_s = 0;
		return;
	}
	if (C.resync_on)
		return;                    /* the drop runs (reconcile_pump) */
	if (C.role == PC_ROLE_JOINING)
		return;                    /* nobody to ask yet */
	if (any_live_peer_cold())
		return;                    /* their "no" is not evidence yet */
	if (!C.recon.witness) {
		if (!reconcile_find_witness())
			return;            /* nobody was watching */
	} else if (!reconcile_witness_live()) {
		C.st.reconcile_deferred++;
		/* and no other peer saw the outage either - every one
		 * restarted since.  Nothing here can end that: say so once */
		if (clrecon_nowit(&C.recon, cl_now_ms(),
		        &C.st.reconcile_no_witness_s))
			LM_WARN("cluster: reconcile has had no witness for %llds - "
				"every live peer restarted after this node went down, "
				"so none can say what was deleted meanwhile; the pass "
				"waits and this node holds its replayed records until "
				"it can finish.  Restart THIS node: its peers have "
				"been up long enough to witness that\n",
				C.st.reconcile_no_witness_s);
		return;                    /* the witness left mid-pass */
	}
	clrecon_nowit_end(&C.recon);
	C.st.reconcile_no_witness_s = 0;
	/* the fast path first: wait while it holds the pass, finish when it ended it, else walk */
	if (fp_step())
		return;
	if (C.fp.state == FPS_DONE) {
		fp_finish();
		return;
	}
	if (!reconcile_digest_step())
		return;                    /* the witness's digests first */
	/* the beat's slice now, the rest between beats (reconcile_pump) */
	clrecon_walk_start(&C.recon, cl_now_ms());
	reconcile_walk();
}

/* the walk's further slices between beats, only while the beat's verdict stands
 * (C.recon.may_walk); a drop re-checks the witness when its answer lands anyway */
void reconcile_pump(long long now)
{
	if (C.resync_on) {
		resync_step(now);
		return;
	}
	if (!clrecon_pump_due(&C.recon, now, C.reconcile_on))
		return;
	reconcile_walk();
}

/* a pass over the records up to @bt, the hold on; a floor's never resyncs */
static void rebuild_pass(unsigned int bt, int floor, long long death,
		const char *why)
{
	C.rec_tick = bt;
	C.rec_rebuild = !floor;
	C.rec_floored = floor;
	C.recon.witness = 0;
	C.recon.death_mono = death;
	C.rec_col = 0;
	C.rec_cursor = 0;
	C.rec_start_ms = 0;
	clrecon_rounds_reset(&C.recon);
	rdg_drop();                        /* digests asked afresh */
	rdg_phase = 0;
	C.rec_hold = 1;
	C.reconcile_on = 1;
	fp_fall_back(why);
}

/* a rebuild folded into a pass under way: its deletes are held nowhere, and the fast path replays
 * only retained ones, so it may not end the pass - the pass walks */
static void rebuild_into_pass(const char *why)
{
	if (C.reconcile_on && C.fp.state != FPS_WALK)
		fp_fall_back(why);
}

/* nobody will resend these, so the mark goes past them, and every record
 * stored so far is re-checked: a key whose delete was in the hole is among them */
void gap_floor_over(const struct pc_ack_hole *h, long long death)
{
	unsigned int bt = get_ticks();
	uint64_t applied = 0, hi = 0, floor = h->to;

	if (pc_ack_known(h->oid, h->incarn, &applied, &hi) && hi > floor)
		floor = hi;
	if (pc_ack_floor(h->oid, h->incarn, floor) != CLACK_NEW)
		return;
	C.st.acks_floors++;
	C.st.gap_dead++;
	/* store keeps a pulled copy's version until it expires (doc/concepts.md): no pass to run */
	if (!C.cfg_eager) {
		LM_NOTICE("cluster: origin %016llx's run %u is over and nobody "
			"resends its deletes %llu..%llu - this node's mark floored "
			"there\n", (unsigned long long)h->oid, h->incarn,
			(unsigned long long)h->from, (unsigned long long)floor);
		return;
	}
	LM_WARN("cluster: origin %016llx's run %u is over and nobody resends its "
		"deletes %llu..%llu - this node's mark floored there; reconciling "
		"the records stored so far with the fleet\n",
		(unsigned long long)h->oid, h->incarn,
		(unsigned long long)h->from, (unsigned long long)floor);
	if ((C.reconcile_on && C.rec_tick >= bt) || (C.rb_cover && C.rb_cover >= bt)) {
		rebuild_into_pass("an origin's finished run left deletes past this "
			"node's marks that nobody resends");
		return;
	}
	C.rb_cover = bt;
	C.st.rebuilds++;
	if (C.reconcile_on) {
		C.rec_tick = bt;
		C.rec_col = 0;
		C.rec_cursor = 0;
		clrecon_rounds_reset(&C.recon);
		rdg_drop();                    /* the walk starts over: digests asked afresh */
		rdg_phase = 0;
		rebuild_into_pass("an origin's finished run left deletes past this "
			"node's marks that nobody resends");
		return;
	}
	rebuild_pass(bt, 1, death, "the deletes of an origin's finished run are "
		"out of reach");
}

void handle_rebuild(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);
	struct pc_rcur c;
	unsigned int kind, age_ms, nowt, bt;
	int floor;
	char why[128];

	if (!p || !__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) ||
	    n < M_REBUILD_LEN)
		return;
	pc_rcur_init(&c, pt, n);
	(void)pc_ru8(&c);
	kind = pc_ru8(&c);
	age_ms = pc_ru32(&c);
	if (kind == M_REBUILD_TAKEN) {
		if (p->rb_state == 1)
			LM_NOTICE("cluster: node %d took the rebuild asked of it\n",
				p->node);
		p->rb_state = 0;
		return;
	}
	if (kind != M_REBUILD_ASK || !C.cfg_eager)
		return;
	floor = age_ms == M_REBUILD_FLOOR;
	/* in question: every record stored before the absence, held and walked until the fleet
	 * rules; whole ticks rounded up, so the absence's first second counts */
	nowt = get_ticks();
	/* a floor's is every record stored so far: its age was no absence, and as one it walked none */
	bt = floor ? nowt : nowt > age_ms / 1000 ? nowt - age_ms / 1000 : 0;
	if (floor)
		snprintf(why, sizeof why, "node %d forgot deletes past this "
			"node's marks - no replay brings them back", p->node);
	else
		snprintf(why, sizeof why, "node %d no longer holds every delete "
			"made while this node was away (~%u s)", p->node,
			age_ms / 1000);
	if ((C.reconcile_on && C.rec_tick >= bt) || (C.rb_cover && C.rb_cover >= bt)) {
		C.st.rebuild_covered++;
		rebuild_into_pass(why);
		rebuild_send(from, M_REBUILD_TAKEN, 0);
		return;
	}
	C.rb_cover = bt;
	C.st.rebuilds++;
	if (C.reconcile_on) {
		/* a pass under way with an earlier boundary: the boundary moves up and the walk
		 * starts over, so every record stored before it is walked */
		C.rec_tick = bt;
		C.rec_col = 0;
		C.rec_cursor = 0;
		clrecon_rounds_reset(&C.recon);
		rdg_drop();                    /* the walk starts over: digests asked afresh */
		rdg_phase = 0;
		rebuild_into_pass(why);
		rebuild_send(from, M_REBUILD_TAKEN, 0);
		if (floor)
			LM_WARN("cluster: node %d no longer holds deletes this "
				"node's marks were below - the reconcile under way "
				"now covers them\n", p->node);
		else
			LM_WARN("cluster: node %d says this node was away ~%u s - "
				"the reconcile under way now covers every record "
				"stored before then\n", p->node, age_ms / 1000);
		return;
	}
	/* a split's rebuild - the fleet was up through it.  A floor is no
	 * absence: the origin made those deletes since its boot, so it witnesses */
	rebuild_pass(bt, floor, !floor ? cl_now_ms() - (long long)age_ms :
		p->boot_ms ? p->boot_ms + cl_witness_grace_ms() + 1 : LLONG_MIN,
		"asked to rebuild - the fleet no longer holds every "
		"delete made while this node was away");
	rebuild_send(from, M_REBUILD_TAKEN, 0);
	if (floor)
		LM_WARN("cluster: node %d no longer holds deletes this node's "
			"marks were below - reconciling the records in question "
			"with the fleet\n", p->node);
	else
		LM_WARN("cluster: node %d says this node was away ~%u s, longer "
			"than what it kept of the deletes made meanwhile - "
			"reconciling every record stored before then with the "
			"fleet\n", p->node, age_ms / 1000);
}

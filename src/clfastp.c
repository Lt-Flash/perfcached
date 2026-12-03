/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clfastp.c - the reconcile's fast path: a returning node asks a witness to replay the deletes
 * since its snapshot began, and the witness replays them when it retained that window whole.
 * Peer thread. */
#include <stdint.h>
#include <string.h>

#include "compat/dprint.h"
#include "ackstate.h"                /* the watermarks */
#include "metrics.h"
#include "recover.h"
#include "cluster.h"
#include "clfwd.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clrecon.h"
#include "clretain.h"
#include "clsend.h"
#include "clstate.h"
#include "cldelete.h"
#include "clrdg.h"
#include "clfastp.h"
#include "clrecwalk.h"

/* ---- the reconcile's fast path, the returning node's half ------------------
 * A witness replays the deletes planted since the snapshot BEGAN; if whole, no walk is needed. */
static int pc_reconcile_fast = 1;      /* [cluster] reconcile_fast */

void pc_cluster_set_reconcile_fast(int on)
{
	pc_reconcile_fast = on ? 1 : 0;
}

void fp_put32(unsigned char *p, uint32_t v)
{
	p[0] = (unsigned char)(v >> 24);
	p[1] = (unsigned char)(v >> 16);
	p[2] = (unsigned char)(v >> 8);
	p[3] = (unsigned char)v;
}

uint32_t fp_get32(const unsigned char *p)
{
	return (uint32_t)p[0] << 24 | (uint32_t)p[1] << 16 |
		(uint32_t)p[2] << 8 | p[3];
}

void fp_fall_back(const char *why)
{
	clrecon_fp_fall_back(&C.fp);
	C.st.reconcile_fast = 0;
	snprintf(C.st.reconcile_fast_why, sizeof C.st.reconcile_fast_why,
		"%s", why);
	LM_NOTICE("cluster: reconcile fast path not taken - %s; asking the "
		"fleet about the replayed records one by one\n", why);
}

/* a live witness: the one the pass found first, else any */
static struct peer *fp_witness(void)
{
	long long now = cl_now_ms();
	struct peer *w = peer_by_node(C.recon.witness);

	if (w && clpeers_live(w, now) && is_witness(w))
		return w;
	return clrecon_first_witness(&C.recon, &C.pt, now, cl_witness_grace_ms(), NULL);
}

/* "every delete planted since my snapshot began, @age seconds ago" */
static void fp_ask(struct peer *w, unsigned int age)
{
	unsigned char m[13];
	long long now = cl_now_ms();
	uint32_t req = clrecon_fp_asked(&C.fp, w->node, now);

	m[0] = M_TOMB_REQ;
	fp_put32(m + 1, req);
	fp_put32(m + 5, age);
	fp_put32(m + 9, C.self_incarn);
	(void)clsend_seal(&w->addr, m, sizeof m);
	if (!C.rec_start_ms)
		C.rec_start_ms = now;          /* the pass's clock */
	LM_NOTICE("cluster: reconcile - asking node %d for every delete made "
		"since this node's snapshot began (%u s ago), instead of asking "
		"the fleet about %ld replayed record(s) one by one%s\n",
		w->node, age, pc_recovered_records(),
		C.fp.tries > 1 ? " (asked again)" : "");
}

static unsigned int fp_snapshot_age(void)
{
	unsigned long long snap = pc_recovered_snapshot_wall();
	time_t wall = time(NULL);

	return (unsigned long long)wall > snap ?
		(unsigned int)((unsigned long long)wall - snap) : 0;
}

/* 1 while the fast path holds the pass; 0 when it ended it (FPS_DONE)
 * or gave way to the walk (FPS_WALK).  Reached only with a witness live. */
int fp_step(void)
{
	struct peer *w;
	char why[128];

	switch (C.fp.state) {
	case FPS_IDLE:
		if (!pc_reconcile_fast) {
			fp_fall_back("reconcile_fast = no");
			return 0;
		}
		if (!pc_recovered_snapshot_wall()) {
			fp_fall_back("no snapshot was loaded - what came back "
				"is the WAL alone");
			return 0;
		}
		if ((unsigned long long)time(NULL) < pc_recovered_snapshot_wall()) {
			fp_fall_back("this node's clock reads earlier than its "
				"own snapshot");
			return 0;
		}
		if (!(w = fp_witness()))
			return 1;
		fp_ask(w, fp_snapshot_age());
		return 1;
	case FPS_WAIT:
		switch (clrecon_fp_wait(&C.fp, cl_now_ms())) {
		case CLRECON_FP_DONE:
			return 0;
		case CLRECON_FP_HOLD:
			return 1;
		case CLRECON_FP_GIVE_UP:
			if (C.fp.n >= 0)
				snprintf(why, sizeof why, "node %d's replay arrived "
					"short %d times (%llu of %lld)", C.fp.node,
					C.fp.tries, C.fp.got, C.fp.n);
			else
				snprintf(why, sizeof why, "node %d did not answer "
					"(a build before 0.6.4 does not)", C.fp.node);
			fp_fall_back(why);
			return 0;
		default:
			break;             /* CLRECON_FP_ASK: again */
		}
		if (!(w = fp_witness()))
			return 1;
		fp_ask(w, fp_snapshot_age());
		return 1;
	default:
		return 0;
	}
}

void fp_finish(void)
{
	long long now = cl_now_ms();

	C.reconcile_on = 0;
	clrecon_walk_stop(&C.recon);
	rdg_drop();                        /* nothing was asked */
	C.st.reconcile_ms = C.rec_start_ms ?
		(unsigned long long)(now - C.rec_start_ms) : 0;
	C.st.reconcile_fast = 1;
	C.st.reconcile_fast_deletes = C.fp.got;
	C.st.reconcile_fast_why[0] = 0;
	C.st.reconcile_open = 0;
	C.st.reconcile_eta_s = 0;
	clrecon_fp_drop_seen(&C.fp);
	LM_NOTICE("cluster: reconcile finished by the fast path in %llu ms - "
		"node %d replayed %llu delete(s) made since this node's "
		"snapshot began, so the %ld replayed record(s) were not asked "
		"about one by one\n", C.st.reconcile_ms, C.fp.node, C.fp.got,
		pc_recovered_records());
}

/* a numbered delete of the witness's replay */
void handle_tomb_rpl(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);
	uint32_t req, seq;

	if (n < 10 || pt[9] != M_TOMBSTONE)
		return;
	req = fp_get32(pt + 1);
	seq = fp_get32(pt + 5);
	/* applied whatever became of the request, as a broadcast would be, and logged
	 * (handle_tombstone) so a second restart does not bring it back */
	(void)handle_tombstone(pt + 9, n - 9);
	if (!p || !clrecon_fp_mine(&C.fp, req,
	        __atomic_load_n(&p->node, __ATOMIC_ACQUIRE), cl_now_ms()))
		return;
	switch (clrecon_fp_number(&C.fp, seq)) {
	case -1:
		fp_fall_back("the witness's replay is larger than this node "
			"numbers");
		return;
	case -2:
		fp_fall_back("no memory to number the witness's replay");
		return;
	default:
		return;
	}
}

/* the witness's verdict, and how many it sent */
void handle_tomb_done(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);
	char why[160];

	if (n < 10 || !p || !clrecon_fp_mine(&C.fp, fp_get32(pt + 1),
	        __atomic_load_n(&p->node, __ATOMIC_ACQUIRE), cl_now_ms()))
		return;
	switch (pt[5]) {
	case TOMBFP_OK:
		clrecon_fp_count(&C.fp, fp_get32(pt + 6));   /* DONE: the next
		                                              * beat ends the pass */
		return;
	case TOMBFP_OFF:
		snprintf(why, sizeof why, "node %d keeps no retained deletes "
			"(tombstone_retain_s = 0)", C.fp.node);
		break;
	case TOMBFP_LOST:
		snprintf(why, sizeof why, "node %d's tombstone_retain_max cap "
			"dropped deletes made since this node's snapshot",
			C.fp.node);
		break;
	case TOMBFP_BEHIND:                 /* it said "older" */
		snprintf(why, sizeof why, "node %d forgot deletes made since this "
			"node's snapshot once all members confirmed them, and this "
			"node's marks are below them (an older state)", C.fp.node);
		break;
	default:
		snprintf(why, sizeof why, "node %d's retained deletes do not "
			"reach back to this node's snapshot (it is older than "
			"tombstone_retain_s there, or than that node's start)",
			C.fp.node);
		break;
	}
	fp_fall_back(why);
}

/* ---- the reconcile's fast path, the witness's half ----------------------
 * replay the deletes since the asker's snapshot only if this node retained that window whole */
#define TOMBFP_MARGIN_S 10
#define FP_MARKS_WAIT_MS 3000          /* under the asker's FP_QUIET_MS */

static void fp_wire_done(const struct peer *p, uint32_t req, int status,
		unsigned int n)
{
	unsigned char m[10];

	m[0] = M_TOMB_DONE;
	fp_put32(m + 1, req);
	m[5] = (unsigned char)status;
	fp_put32(m + 6, n);
	(void)clsend_seal(&p->addr, m, sizeof m);
}

/* a delete forgotten here after @from_s must be reached by the asker's current marks, or its
 * state predates what it confirmed (a backup restore); -1 = a mark not in yet */
struct fpm { uint64_t member; unsigned int from_s; int st; };

static int fp_marks_cb(uint64_t oid, uint32_t incarn, uint64_t through,
		unsigned int at_s, void *ctx)
{
	struct fpm *f = ctx;
	uint64_t m;

	if (at_s <= f->from_s)
		return 0;                      /* before its snapshot: it holds it */
	if (!pc_ack_fleet_mark(f->member, oid, incarn, &m)) {
		f->st = -1;
		return 0;                      /* keep looking for a BEHIND */
	}
	if (m < through) {
		f->st = TOMBFP_BEHIND;
		return 1;
	}
	return 0;
}

static int fp_vouch_marks(const struct peer *p, unsigned int from_s)
{
	struct fpm f = { 0, from_s, TOMBFP_OK };
	uint32_t inc;

	if (!p->has_ident)
		return TOMBFP_OK;              /* an older build forgets nothing */
	f.member = fnv1a64(p->ident, sizeof p->ident);
	/* marks its earlier run reported say nothing of what a restore brought back: not in yet */
	if (p->fp_incarn && (!pc_ack_fleet_incarn(f.member, &inc) || inc != p->fp_incarn))
		return -1;
	clretain_forgot_each(fp_marks_cb, &f);
	return f.st;
}

/* TOMBFP_OK when every delete planted after @from_s is held here */
static int fp_vouch(unsigned int from_s, unsigned int now_s)
{
	unsigned long up = (unsigned long)pc_metrics_uptime();
	unsigned int boot_s = now_s > up ? now_s - (unsigned int)up : 0;
	unsigned int rs = clretain_retain_s();

	if (!clretain_enabled())
		return TOMBFP_OFF;
	if (from_s < boot_s + (unsigned int)(cl_witness_grace_ms() / 1000) ||
	    from_s < (now_s > rs ? now_s - rs : 0))
		return TOMBFP_OLDER;
	return from_s < clretain_complete_since(now_s) ? TOMBFP_LOST : TOMBFP_OK;
}

static void fp_rpl_cb(const char *col, size_t cn, const char *key,
		size_t kn, uint64_t ver, int expiry, uint64_t oid, uint32_t incarn,
		uint64_t seq, void *ctx)
{
	unsigned char msg[9 + CLFWD_TOMB_MAX];
	struct peer *p = ctx;
	struct clfwd_key fk = {
		.col = col, .collen = (unsigned int)cn,
		.key = key, .klen = (unsigned int)kn };
	struct clfwd_tomb_num num = { oid, incarn, seq };
	size_t n = clfwd_tomb_build_n(msg + 9, M_TOMBSTONE, &fk, ver,
		(expiry ? CLFWD_TOMB_F_EXPIRY : 0) |
		(expiry == 2 ? CLFWD_TOMB_F_KEEP : 0), &num);

	if (n) {
		msg[0] = M_TOMB_RPL;
		fp_put32(msg + 1, p->fp_req);
		fp_put32(msg + 5, p->fp_seq);
		(void)clsend_seal(&p->addr, msg, 9 + n);
	}
	p->fp_seq++;
}

static const char *fp_status_why(int st)
{
	return st == TOMBFP_OFF ? "no retained deletes here" :
		st == TOMBFP_LOST ? "the cap dropped deletes inside it" :
		st == TOMBFP_BEHIND ? "deletes inside it were forgotten once every "
			"member held them, and its marks say it does not" :
		"it is older than the retained deletes reach";
}

void handle_tomb_req(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);
	unsigned int now_s = (unsigned int)(cl_now_ms() / 1000), age, from_s;
	uint32_t req;
	int st;

	if (n < 9 || !p || !__atomic_load_n(&p->node, __ATOMIC_ACQUIRE))
		return;                        /* silence: it asks again, then walks */
	req = fp_get32(pt + 1);
	if (p->fp_on && p->fp_req == req)
		return;                        /* replaying it already */
	age = fp_get32(pt + 5);
	p->fp_incarn = n >= 13 ? fp_get32(pt + 9) : 0;
	from_s = age < now_s && now_s - age > TOMBFP_MARGIN_S ?
		now_s - age - TOMBFP_MARGIN_S : 0;
	st = fp_vouch(from_s, now_s);
	if (st == TOMBFP_OK && (st = fp_vouch_marks(p, from_s)) < 0) {
		/* its marks are not in yet - its keepalives carry them
		 * a slice a beat; held, and decided by the replay's tick */
		p->fp_req = req;
		p->fp_from = from_s;
		p->fp_hold_ms = cl_now_ms() + FP_MARKS_WAIT_MS;
		p->fp_on = 2;
		return;
	}
	if (st != TOMBFP_OK) {
		C.st.reconcile_fast_refused++;
		fp_wire_done(p, req, st, 0);
		LM_NOTICE("cluster: node %d asked for the deletes made since its "
			"snapshot began (%u s ago) - this node cannot vouch for "
			"that window: %s\n", p->node, age, fp_status_why(st));
		return;
	}
	p->fp_req = req;
	p->fp_from = from_s;
	p->fp_mark = from_s;
	p->fp_win = 60;
	p->fp_seq = 0;
	p->fp_on = 1;
	LM_NOTICE("cluster: node %d asked for the deletes made since its "
		"snapshot began (%u s ago) - replaying them\n", p->node, age);
}

void fp_replay_tick(void)
{
	long long now = cl_now_ms();
	unsigned int now_s = (unsigned int)(now / 1000);
	int i;

	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		unsigned int upto, sent, win;
		int st;

		if (!p->fp_on)
			continue;
		if (!__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) ||
		    !clpeers_live(p, now)) {
			p->fp_on = 0;              /* gone: it asks again */
			continue;
		}
		if (p->fp_on == 2) {               /* held for its marks */
			st = fp_vouch_marks(p, p->fp_from);
			if (st < 0 && now < p->fp_hold_ms)
				continue;
			if (st == TOMBFP_OK)
				st = fp_vouch(p->fp_from, now_s);
			if (st != TOMBFP_OK) {
				if (st < 0)
					st = TOMBFP_BEHIND;   /* its marks never came */
				C.st.reconcile_fast_refused++;
				fp_wire_done(p, p->fp_req, st, 0);
				p->fp_on = 0;
				LM_NOTICE("cluster: node %d's fast path - this node "
					"cannot vouch for its window: %s\n", p->node,
					fp_status_why(st));
				continue;
			}
			p->fp_mark = p->fp_from;
			p->fp_win = 60;
			p->fp_seq = 0;
			p->fp_on = 1;
			LM_NOTICE("cluster: node %d's marks reach what this node "
				"forgot - replaying the deletes made since its snapshot "
				"began\n", p->node);
		}
		win = p->fp_win ? p->fp_win : 60;
		upto = p->fp_mark + win < now_s ? p->fp_mark + win : now_s;
		sent = clretain_each(p->fp_mark, upto, fp_rpl_cb, p);
		p->fp_mark = upto;
		/* the catch-up's pace: a few thousand a tick */
		if (sent > 4000 && win > 1)
			p->fp_win = win / 2;
		else if (sent < 1000 && win < 3600)
			p->fp_win = win * 2;
		if (upto < now_s)
			continue;
		/* the window is out: was it whole to the end, and does
		 * the asker still reach what was forgotten meanwhile? */
		st = fp_vouch(p->fp_from, now_s);
		if (st == TOMBFP_OK && (st = fp_vouch_marks(p, p->fp_from)) < 0)
			st = TOMBFP_BEHIND;
		fp_wire_done(p, p->fp_req, st, st == TOMBFP_OK ? p->fp_seq : 0);
		p->fp_on = 0;
		if (st == TOMBFP_OK) {
			C.st.reconcile_fast_served++;
			LM_NOTICE("cluster: node %d's fast path - %u delete(s) "
				"made since its snapshot replayed to it\n",
				p->node, p->fp_seq);
		} else {
			C.st.reconcile_fast_refused++;
			LM_NOTICE("cluster: node %d's fast path - %u delete(s) "
				"replayed, but the window did not stay whole (%s): "
				"it will walk\n", p->node, p->fp_seq,
				fp_status_why(st));
		}
	}
}

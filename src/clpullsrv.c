/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clpullsrv.c - the PULL plane: a worker's pull deadline and cancel, the pull frame, a peer's
 * pull served (through-fetch and its deferred answers included), the answers taken and the
 * birth race they can show.  The deadline API runs on workers, the rest on the peer thread. */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "compat/compat.h"             /* the Lamport clock */
#include "compat/dprint.h"
#include "compat/timer.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "upstream.h"
#include "wal.h"
#include "crc32c.h"                   /* a pull answer's value checksum */
#include "pc_slot.h"
#include "cluster.h"
#include "clfwd.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clpend.h"
#include "clplace.h"
#include "clpull.h"                  /* the PULL plane frame layouts */
#include "clsend.h"
#include "clspread.h"
#include "clstate.h"
#include "clrecwalk.h"
#include "clreq.h"
#include "clrebal.h"
#include "clspack.h"
#include "clfwdh.h"
#include "clpullsrv.h"

void pc_pull_cap_deadline(long long at_ms)
{
	pend_cap_ms = at_ms;
}

long long pc_pull_deadline_ms(const char *col, size_t collen)
{
	return cl_now_ms() + C.pull_timeout_ms +
		pc_upstream_pull_extra_ms(col, collen);
}

void pc_pull_cancel(uint32_t req)
{
	int worker, kind;

	(void)clpend_retire(&C.pd, req, 0, &worker, &kind);
}

size_t build_pull_req(unsigned char *msg, size_t cap, uint32_t req,
		const char *col, size_t collen, const char *key, size_t klen)
{
	return clpull_req_frame(msg, cap, req, C.node_id, col, collen, key, klen);
}

/* does @key's through copy belong HERE - owner (shard) or one of its K holders (spread)?  Eager
 * and store: no, every node fetches for itself */
static int through_here(pcache_htable_t *ht, const char *col, size_t collen,
		const char *key, size_t klen)
{
	int k;

	if (pc_store_shard_enabled(ht))
		return pc_shard_owner(col, collen, key, klen) == 0;
	k = pc_cluster_replicas();
	return k > 0 && pc_store_eager_enabled(ht) &&
		pc_spread_in_set(pc_key_slot(key, klen), 0, k);
}

void pull_serve(const pc_addr *from, uint32_t req,
		const char *col, size_t collen, const char *key, size_t klen,
		int deferred)
{
	pcache_htable_t *ht;
	unsigned char rsp[CLPULL_RHDR + 65536 + 64];
	unsigned long long ver = 0;
	struct clpull_rsp out;
	unsigned int exp = 0;
	unsigned char rfl = 0;                 /* the record's type */
	str k, v;
	size_t rn;
	int found = 0, rc;

	v.s = NULL;
	v.len = 0;
	ht = pc_store_find(col, collen);
	if (ht) {
		k.s = (char *)key;
		k.len = (int)klen;
		/* value and version from ONE read: a second lookup could pair these bytes with a
		 * LATER write's number, and the receiver would refuse that write */
		rc = pcache_ht_fetch_full(ht, &k, &v, &exp, &rfl, &ver);
		found = rc == 0;
		/* a recovered record the fleet has not ruled on is no answer: silence, as
		 * RECOVERING gives, leaves the slot inconclusive for a holder */
		if (found && C.rec_hold && C.cfg_eager) {
			unsigned long long mv;
			unsigned int wt = 0;

			if (pcache_ht_getmeta(ht, &k, &mv, &wt) == 0 &&
			        rec_held(wt)) {
				C.st.pull_held_recovered++;
				free(v.s);
				return;
			}
		}
		if (!found && pc_upstream_allowed(col, collen, key, klen) &&
		    through_here(ht, col, collen, key, klen)) {
			/* the OWNER's (shard) or a HOLDER's (spread) fetched copy, else its
			 * fetch; any other node a pull reaches answers absent */
			pcache_ht_shadow_reads(1);
			rc = pcache_ht_fetch_full(ht, &k, &v, &exp, &rfl, &ver);
			pcache_ht_shadow_reads(0);
			found = rc == 0;
			if (!found && !deferred &&
			    pc_upstream_pull_fetch(col, collen, key, klen,
			        from->in4.sin_addr.s_addr, from->in4.sin_port, req)) {
				C.st.pull_fetching++;
				return;            /* answered when the fetch is done */
			}
		}
	}
	out.req = req;
	out.node = C.node_id;
	{
		unsigned int now = get_ticks();

		out.ttl_left = found && exp ? (exp > now ? exp - now : 1) : 0;
	}
	/* too big for the datagram plane: reported ABSENT, ttl_left as computed */
	if (found && (size_t)v.len > MAX_DGRAM - CLPULL_RHDR)
		found = 0;
	out.found = found;
	out.vlen = found ? (uint32_t)v.len : 0;
	out.ver = found ? ver : 0;
	out.flags = (unsigned char)(rfl & PCACHE_F_CARRY);
	out.val = v.s;
	rn = clpull_rsp_write(rsp, sizeof rsp, M_PULL_RSP, &out);
	free(v.s);
	clsend_seal(from, rsp, rn);
}

/* the pulls whose fetch is done - answered here, on the cluster
 * thread, each beat */
void pull_answer_tick(void)
{
	uint32_t addr, req;
	uint16_t port;
	char col[PC_COL_NAME_MAX], key[4200];
	size_t collen, klen;

	while (pc_upstream_pull_answer_take(&addr, &port, &req, col, sizeof col,
	        &collen, key, sizeof key, &klen)) {
		pc_addr to;

		memset(&to, 0, sizeof to);
		pc_addr_from_v4(&to, addr, ntohs(port));
		pull_serve(&to, req, col, collen, key, klen, 1);
		C.st.pull_fetched++;
	}
}

void handle_pull_req(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct clpull_req q;

	if (!clpull_req_parse(pt, n, &q))
		return;
	/* RECOVERING must not answer: its "absent" is AUTHORITATIVE to a reconcile, silence
	 * INCONCLUSIVE.  A cold node answers: why it is asked is the asker's slot's affair */
	if (pc_node_state() == PC_NST_RECOVERING)
		return;
	C.st.pull_served++;
	pull_serve(from, q.req, q.col, q.collen, (const char *)q.key, q.klen, 0);
}

static void send_demote(int loser_node, int winner_node, const char *col,
		unsigned int cn, const char *key, unsigned int kn,
		unsigned long long loser_ver)
{
	unsigned char msg[16 + 256 + 256];
	struct peer *pr = peer_by_node(loser_node);
	size_t n;

	if (!pr || !kn)
		return;
	{
		struct clfwd_key fk = { .col = col, .collen = cn,
			.key = key, .klen = kn };

		n = clfwd_demote_build(msg, M_DEMOTE, (unsigned int)winner_node,
			&fk, loser_ver);
	}
	clsend_seal(&pr->addr, msg, n);
	C.px.demotes_sent++;
}

/* a birth race: two holders at different versions - the loser demoted in
 * favour of the winner.  From a pull's answers and a hold-check's */
void birth_race(const struct clpend_ans_out *a)
{
	LM_WARN("cluster: birth race on a key - node %d and node %d "
		"hold DIFFERENT versions; demoting %d in favour of "
		"%d\n", a->loser, a->winner, a->loser, a->winner);
	send_demote(a->loser, a->winner, a->col, a->collen, a->key, a->klen,
		a->loser_ver);
	pc_loc_set(a->col, a->collen, a->key, a->klen, a->winner);
}

void handle_pull_rsp(const unsigned char *pt, size_t n)
{
	struct clpend_ans_out a;
	struct clpull_rsp r;
	uint32_t req, vlen;
	int found, from, ar;
	unsigned int ttl_left;
	unsigned long long ver;

	if (!clpull_rsp_parse(pt, n, &r))
		return;
	req = r.req;
	from = r.node;
	found = r.found;
	ttl_left = r.ttl_left;
	vlen = r.vlen;
	ver = r.ver;
	/* the declared value must be wholly present - a truncated reply is
	 * dropped, never half-applied (and a length near 2^32 with it) */
	if (!clpull_rsp_whole(&r, n))
		return;
	pc_lamport_observe(ver);
	/* an answer, whatever it says: the node is not silent (S536's alert) */
	{
		struct peer *hp = peer_by_node(from);

		if (hp)
			clpeers_heard_answer(hp);
	}

	/* what the reply MEANS is clpend's, the side effects this file's; it returns unlocked with
	 * everything COPIED out of the slot, so the reconcile arm can touch the store */
	ar = clpend_answer(&C.pd, req, found, from, ver,
			/* the bytes answered, so equal versions with different values
			 * read as the race they are; never 0 when a value came */
			found && vlen ? pc_crc32c(0, r.val, vlen) | 1u : 0,
			/* only the probe transform uses it, and only a
			 * positive can transform - so a miss pays nothing */
			found ? cl_now_ms() + C.pull_timeout_ms + 700 : 0, &a);
	/* S537: an answer to a request still waiting is one in time (a late one finds its slot
	 * gone and was counted lost at the deadline) */
	if (ar != CLPEND_ANS_IGNORE) {
		struct peer *hp = peer_by_node(from);

		if (hp)
			clloss_pair_answer(&hp->loss, 1, cl_now_ms());
	}
	switch (ar) {
	case CLPEND_ANS_PROBE_FWD: {
		/* the responsible holder answered: the park became a
		 * forward to it, and the same req rides the datagram */
		unsigned char fmsg[32 + 256 + 4096 + MAX_FWD_VAL];
		struct peer *pr;
		int op = a.probe_op == 2 ? 2 : a.probe_op == 3 ? 3
			: a.probe_op == 4 ? 1 : 0;
		size_t fn;

		pc_loc_set(a.col, a.collen, a.key, a.klen, from);
		pr = peer_by_node(from);
		if (pr) {
			fn = build_fwd_op(fmsg, req, op, a.ttl_rel, a.by,
				a.col, a.collen, a.key, a.klen, a.stash,
				(size_t)a.stash_len);
			if (clsend_seal(&pr->addr, fmsg, fn) == 0)
				C.px.fwd_sent++;
			else
				C.px.fwd_fails++;
			/* a lost send: the deadline refuses honestly */
		}
		free(a.stash);
		return;
	}
	case CLPEND_ANS_HIT: {
		unsigned long long tv;

		/* a copy older than a remembered delete is a stale holder that missed it:
		 * stored, it would undo the delete after a heal - answered as a miss */
		if (a.collen && pc_neg_ver(a.col, a.collen, a.key, a.klen, &tv) &&
		    tv && ver <= tv) {
			__atomic_fetch_add(&C.px.recv_tombstoned, 1,
				__ATOMIC_RELAXED);
			C.st.pull_misses++;
			post_done(a.worker, req, 0, 0, NULL, 0);
			return;
		}
	}
		C.st.pull_hits++;
		/* a pull's newval carries the record's type */
		post_done_ex(a.worker, req, PC_DONE_PULL, 1, 1,
			(long long)(r.flags & PCACHE_F_CARRY), from,
			ttl_left, (const unsigned char *)r.val, (int)vlen, 0, 0, ver, 0);
		return;

	case CLPEND_ANS_SAME:
		/* two holders at the same version: the ordinary eager state -
		 * counted, never logged per key */
		C.st.pull_hits++;
		return;

	case CLPEND_ANS_RACE:
		birth_race(&a);
		return;

	case CLPEND_ANS_MISS:
		C.st.pull_misses++;
		if (a.unavail_node) {
			/* every node asked said no, but one was not asked for its
			 * mark: a miss nobody may cache, or the owner unavailable */
			post_done_unconfirmed(a.worker, req, PC_DONE_PULL,
				a.unavail_node, 0, 0);
			return;
		}
		post_done(a.worker, req, 0, 0, NULL, 0);
		return;

	case CLPEND_ANS_RESUME:
		if (a.unavail_node) {
			/* the probe could not ask a node that may hold the key:
			 * refused as a probe timeout is, nothing written */
			post_done_unconfirmed(a.worker, req, PC_DONE_SET_RESUME,
				a.unavail_node, a.probe_op, 1);
			free(a.stash);
			return;
		}
		/* fleet-wide confirmed absent: replay the write on the
		 * worker, the probe suppressed */
		C.st.pull_misses++;
		post_done_ex(a.worker, req, PC_DONE_SET_RESUME, 0, 1, a.by, 0,
			a.ttl_rel, (const unsigned char *)a.stash,
			a.stash_len, a.probe_op, 0, 0, 0);
		free(a.stash);
		return;

	case CLPEND_ANS_POSSESS: {
		/* every holder confirmed it has this record, so our surplus copy goes - a plain
		 * remove: a tombstone would delete the holders' copies too */
		pcache_htable_t *ht = pc_store_find(a.col, a.collen);
		str k;

		if (ht && a.klen) {
			extern void pc_wal_del(const char *, const char *, int);
			char colz[64];
			int kk = pc_cluster_replicas(), next = kk ? spread_next_holder(
				pc_key_slot(a.key, a.klen), kk, a.from_node) : 0;

			/* one holder's copy may be PASSIVE, which no sweep re-sends: ask the next
			 * holder too, and only the last one's yes drops ours */
			if (next) {
				if (next > 0 && possess_probe(a.col, a.collen, a.key, a.klen, next))
					C.px.spread_possess_sent++;
				else
					C.px.spread_possess_kept++;
				return;
			}

			k.s = a.key;
			k.len = (int)a.klen;
			/* only if the holder's copy is at least as new as ours, compared under our
			 * bucket lock (remove_below), so a newer write landing here is kept */
			/* and from the table a resize is filling: the copier may already
			 * have carried this record across */
			pcache_htable_t *o, *f = pc_store_del_order(ht, &o);
			int live;

			if (ver && f != ht)            /* the copier's source first */
				(void)pcache_ht_remove_below(f, &k, ver + 1);
			live = ver && pcache_ht_remove_below(ht, &k, ver + 1) == 1;
			if (ver && f == ht && o)
				(void)pcache_ht_remove_below(o, &k, ver + 1);
			if (live) {
				memcpy(colz, a.col, a.collen);
				colz[a.collen] = 0;
				pc_wal_del(colz, a.key, (int)a.klen);
				C.px.spread_reclaimed++;
			}
		}
		return;
	}

	case CLPEND_ANS_RECONCILE:
		reconcile_drop(&a);
		return;
	default:                       /* WAIT, and IGNORE */
		return;
	}
}

/* is there anything to pull?  Eager is a collection's property as much as the fleet's, and the
 * pull serves every eager collection, so this asks the collections */
int any_eager(void)
{
	int c;

	for (c = 0; c < pc_store_count(); c++)
		if (pc_store_live(c) && pc_store_eager_enabled(pc_store_ht(c)))
			return 1;
	return 0;
}

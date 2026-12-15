/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clpeers.c - the peer table (see clpeers.h): no sockets, logging or notifications
 * and the clock passed in, so its test links against clpeers.o alone */
#include <string.h>

#include "clpeers.h"

int clpeers_suspect_ms = 2500;
int clpeers_degraded_cut_ms;

void clpeers_loss_reset(struct peer *p)
{
	/* clloss_pair_reset's work, inline: the peer table links without clloss */
	__atomic_store_n(&p->loss.degraded, 0, __ATOMIC_RELAXED);
	memset(&p->loss, 0, sizeof p->loss);
	p->loss.beats_pct = p->loss.answers_pct = -1;
	p->deg_verdict = p->told_deg = 0;
	p->deg_verdict_since_ms = p->deg_clear_ms = 0;
}

struct peer *clpeers_by_id_live(struct clpeers *pt, int node, long long now)
{
	int i;

	for (i = 0; i < pt->n_peers; i++)
		if (clpeers_live(&pt->peers[i], now))
			if (pt->peers[i].node == node)
				return &pt->peers[i];
	return NULL;
}

int clpeers_id_elsewhere(struct clpeers *pt, int node, const pc_addr *from,
		long long now)
{
	int i;

	for (i = 0; i < pt->n_peers; i++)
		if (pt->peers[i].node == node && clpeers_live(&pt->peers[i], now) &&
		    !pc_addr_eq(&pt->peers[i].addr, from))
			return 1;
	return 0;
}

struct peer *clpeers_by_id_from(struct clpeers *pt, unsigned node,
		const pc_addr *from)
{
	int i;

	/* node 0 is nobody (no id yet, or a departed peer's slot); matching it let
	 * a restarted node filter relays before we counted it live: lost updates */
	if (!node)
		return NULL;
	for (i = 0; i < pt->n_peers; i++) {
		struct peer *p = &pt->peers[i];

		if (__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) == (int)node &&
		    pc_addr_eq_host(&p->addr, from))
			return p;
	}
	return NULL;
}

struct peer *clpeers_by_addr(struct clpeers *pt, const pc_addr *a)
{
	int i;

	for (i = 0; i < pt->n_peers; i++)
		if (pc_addr_eq(&pt->peers[i].addr, a))
			return &pt->peers[i];
	return NULL;
}

struct peer *clpeers_by_id_askable(struct clpeers *pt, int node, long long now)
{
	struct peer *p = clpeers_by_id_live(pt, node, now);

	return p && clpeers_askable(p, now) ? p : NULL;
}

int clpeers_count_askable(struct clpeers *pt, long long now)
{
	int i, n = 0;

	for (i = 0; i < pt->n_peers; i++)
		if (clpeers_askable(&pt->peers[i], now))
			n++;
	return n;
}

void clpeers_mark_unanswered(struct peer *p, long long now, int ms)
{
	if (ms > 0)
		__atomic_store_n(&p->unavail_until_ms, now + ms, __ATOMIC_RELAXED);
	__atomic_fetch_add(&p->pull_unanswered, 1, __ATOMIC_RELAXED);
	if (!p->silent_since_ms)
		p->silent_since_ms = now;
	p->silent_last_ms = now;
}

void clpeers_mark_clear(struct peer *p)
{
	__atomic_store_n(&p->unavail_until_ms, 0, __ATOMIC_RELAXED);
}

void clpeers_heard_answer(struct peer *p)
{
	p->silent_since_ms = p->silent_last_ms = 0;
}

int clpeers_count_live(struct clpeers *pt, long long now)
{
	int i, n = 0;

	for (i = 0; i < pt->n_peers; i++)
		if (clpeers_live(&pt->peers[i], now))
			n++;
	return n;
}

struct peer *clpeers_upsert(struct clpeers *pt, const pc_addr *addr,
		long long now, int *created)
{
	struct peer *freep = NULL, *gracep = NULL;
	int i;

	*created = 0;
	for (i = 0; i < pt->n_peers; i++) {
		struct peer *q = &pt->peers[i];

		if (pc_addr_eq(&q->addr, addr))
			return q;
		if (__atomic_load_n(&q->node, __ATOMIC_ACQUIRE))
			continue;
		/* a purged slot inside its placement grace still holds its slots: the last choice */
		if (q->gone_ms && now - q->gone_ms < PEER_SLOT_GRACE_MS) {
			if (!gracep || q->gone_ms < gracep->gone_ms)
				gracep = q;
		} else if (!freep)
			freep = q;
	}
	if (!freep && pt->n_peers >= PC_CL_MAXPEER)
		freep = gracep;
	if (!freep) {
		if (pt->n_peers >= PC_CL_MAXPEER)
			return NULL;
		freep = &pt->peers[pt->n_peers];
		memset(freep->repl_mark, 0, sizeof freep->repl_mark);
		memset(freep->repl_cursor, 0, sizeof freep->repl_cursor);
		memset(freep->repl_bfcycle, 0, sizeof freep->repl_bfcycle);
		memset(freep->backfill, 0, sizeof freep->backfill);
		freep->tomb_mark = freep->tomb_win = 0;
		freep->tomb_gap_from = 0;
		freep->tomb_drop_mark = freep->tomb_sent = 0;
		freep->tomb_owed = 0;
		freep->alive_ms = 0;
		freep->link_since_ms = freep->link_probe_ms = freep->link_ok_ms = 0;
		memset(freep->link_tcp_ms, 0, sizeof freep->link_tcp_ms);
		freep->unavail_until_ms = 0;
		freep->silent_since_ms = freep->silent_last_ms = 0;
		freep->unavail_since_ms = 0;
		freep->told_unavail = 0;
		clpeers_loss_reset(freep);
		freep->nstate = PC_NST_STARTING;   /* askable on its own READY only (S536) */
		/* publish the slot after addr is in place */
		freep->addr = *addr;
		__atomic_store_n(&pt->n_peers, pt->n_peers + 1,
			__ATOMIC_RELEASE);
		*created = 1;
		return freep;
	}
	/* a slot reused for a new address inherits nothing from its last occupant */
	freep->last_seen_ms = 0;
	freep->gone_ms = 0;
	freep->has_ident = 0;
	freep->incarn = 0;
	memset(freep->repl_mark, 0, sizeof freep->repl_mark);
	memset(freep->repl_cursor, 0, sizeof freep->repl_cursor);
	memset(freep->repl_bfcycle, 0, sizeof freep->repl_bfcycle);
	memset(freep->backfill, 0, sizeof freep->backfill);
	freep->tomb_mark = freep->tomb_win = 0;
	freep->tomb_gap_from = 0;
	freep->tomb_drop_mark = freep->tomb_sent = 0;
	freep->tomb_owed = 0;
	freep->alive_ms = 0;
	freep->link_since_ms = freep->link_probe_ms = freep->link_ok_ms = 0;
	memset(freep->link_tcp_ms, 0, sizeof freep->link_tcp_ms);
	/* a mark is the last occupant's silence, not this address's */
	__atomic_store_n(&freep->unavail_until_ms, 0, __ATOMIC_RELAXED);
	freep->pull_unanswered = 0;
	freep->silent_since_ms = freep->silent_last_ms = 0;
	freep->unavail_since_ms = 0;
	freep->told_unavail = 0;
	clpeers_loss_reset(freep);
	/* nor its state: the last occupant's READY made the newcomer askable before its own */
	freep->nstate = PC_NST_STARTING;
	freep->addr = *addr;
	return freep;
}

int clpeers_dup_persisted(struct clpeers *pt, const pc_addr *from,
		long long now)
{
	int i, slot = -1;

	for (i = 0; i < PC_CL_MAXPEER; i++) {
		if (pt->dup_seen[i].addr.s_addr == pc_addr_v4(from)) {
			/* a joiner knocks every second: a grace with no sighting ended that episode */
			if (now - pt->dup_seen[i].last_ms >= DUP_GRACE_MS)
				pt->dup_seen[i].first_ms = now;
			pt->dup_seen[i].last_ms = now;
			return now - pt->dup_seen[i].first_ms >= DUP_GRACE_MS;
		}
		if (slot < 0 && !pt->dup_seen[i].addr.s_addr)
			slot = i;
	}
	if (slot >= 0) {
		pt->dup_seen[slot].addr.s_addr = pc_addr_v4(from);
		pt->dup_seen[slot].first_ms = pt->dup_seen[slot].last_ms = now;
	}
	return 0;
}

void clpeers_dup_forget(struct clpeers *pt, const pc_addr *from)
{
	int i;

	for (i = 0; i < PC_CL_MAXPEER; i++)
		if (pt->dup_seen[i].addr.s_addr == pc_addr_v4(from)) {
			pt->dup_seen[i].addr.s_addr = 0;
			return;
		}
}

/* is @addr a joiner held for a duplicate claim within the grace window -
 * i.e. still knocking? */
int clpeers_dup_seen_recent(struct clpeers *pt, const struct in_addr *addr,
		long long now)
{
	int i;

	for (i = 0; i < PC_CL_MAXPEER; i++)
		if (pt->dup_seen[i].addr.s_addr == addr->s_addr &&
		        now - pt->dup_seen[i].first_ms < DUP_GRACE_MS)
			return 1;
	return 0;
}

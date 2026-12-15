/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clloss.c - S537's loss figures and verdict.  See clloss.h. */
#include <stdlib.h>
#include <string.h>

#include "clloss.h"

/* ---- the window ---- */

void clloss_win_sum(const struct clloss_win *w, long long now_ms, unsigned long *ok,
		unsigned long *bad)
{
	uint32_t s = (uint32_t)(now_ms / 1000) + 1;
	int i;

	*ok = *bad = 0;
	for (i = 0; i < CLLOSS_WIN_S; i++)
		if (w->sec[i] && w->sec[i] <= s && s - w->sec[i] < CLLOSS_WIN_S) {
			*ok += w->ok[i];
			*bad += w->bad[i];
		}
}

static int share(unsigned long ok, unsigned long bad)
{
	unsigned long t = ok + bad;

	if (t < CLLOSS_MIN_SAMPLES)
		return -1;
	return (int)((bad * 100 + t - 1) / t);
}

int clloss_win_pct(const struct clloss_win *w, long long now_ms)
{
	unsigned long ok, bad;

	clloss_win_sum(w, now_ms, &ok, &bad);
	return share(ok, bad);
}

/* ---- one pair ---- */

void clloss_pair_reset(struct clloss_pair *p)
{
	memset(p, 0, sizeof *p);
	p->beats_pct = p->answers_pct = -1;
}

/* over @pct: more than pct% of enough samples lost */
static int over(unsigned long ok, unsigned long bad, int pct)
{
	unsigned long t = ok + bad;

	return t >= CLLOSS_MIN_SAMPLES && bad * 100 > (unsigned long)pct * t;
}

/* under @pct over the whole window: no sample, or fewer than pct% lost */
static int under(unsigned long ok, unsigned long bad, int pct)
{
	unsigned long t = ok + bad;

	return !t || bad * 100 < (unsigned long)pct * t;
}

int clloss_pair_tick(struct clloss_pair *p, long long now_ms, int enter_pct, int leave_pct)
{
	unsigned long bo, bb, ao, ab, qr, qb;

	clloss_win_sum(&p->beats, now_ms, &bo, &bb);
	clloss_win_sum(&p->quiet, now_ms, &qr, &qb);
	if (qr >= CLLOSS_SILENCES_LOSS)
		bb += qb;
	clloss_win_sum(&p->answers, now_ms, &ao, &ab);
	p->beats_pct = share(bo, bb);
	p->answers_pct = share(ao, ab);
	if (!p->degraded) {
		if (over(bo, bb, enter_pct) || over(ao, ab, enter_pct)) {
			__atomic_store_n(&p->degraded, 1, __ATOMIC_RELAXED);
			p->since_ms = now_ms;
			return 1;
		}
		return 0;
	}
	if (now_ms - p->since_ms >= CLLOSS_HOLD_MS &&
	    under(bo, bb, leave_pct) && under(ao, ab, leave_pct)) {
		__atomic_store_n(&p->degraded, 0, __ATOMIC_RELAXED);
		p->since_ms = 0;
		return -1;
	}
	return 0;
}

int clloss_pair_report(const struct clloss_pair *p)
{
	int v = p->beats_pct > p->answers_pct ? p->beats_pct : p->answers_pct;

	return v < 1 ? 1 : v > 100 ? 100 : v;
}

/* ---- the list a beat carries ---- */

static int worse(const void *a, const void *b)
{
	const struct clloss_ent *x = a, *y = b;

	if (x->pct != y->pct)
		return x->pct > y->pct ? -1 : 1;
	return (int)x->node - (int)y->node;
}

int clloss_list_pick(struct clloss_ent *all, int n, unsigned rot, int room,
		struct clloss_ent *out)
{
	int rounds, start, k;

	if (room > CLLOSS_LIST_MAX)
		room = CLLOSS_LIST_MAX;
	if (n <= 0 || room <= 0)
		return 0;
	qsort(all, (size_t)n, sizeof *all, worse);
	if (n <= room) {
		memcpy(out, all, (size_t)n * sizeof *all);
		return n;
	}
	/* round 0 carries the worst; the last round wraps to the top to fill its room */
	rounds = (n + room - 1) / room;
	start = (int)(rot % (unsigned)rounds) * room;
	for (k = 0; k < room; k++)
		out[k] = all[(start + k) % n];
	return room;
}

/* ---- the reports ---- */

void clloss_mx_init(struct clloss_mx *m)
{
	memset(m, 0, sizeof *m);
}

void clloss_mx_fini(struct clloss_mx *m)
{
	int i;

	for (i = 0; i < CLLOSS_NODES; i++)
		if (m->obs[i]) {
			free(m->obs[i]->e);
			free(m->obs[i]);
		}
	memset(m, 0, sizeof *m);
}

static void drop_at(struct clloss_mx *m, struct clloss_obs *o, int k)
{
	if (m->cnt[o->e[k].node])
		m->cnt[o->e[k].node]--;
	m->entries--;
	o->e[k] = o->e[--o->n];
}

void clloss_mx_forget(struct clloss_mx *m, int obs)
{
	struct clloss_obs *o;

	if (obs <= 0 || obs >= CLLOSS_NODES || !(o = m->obs[obs]))
		return;
	while (o->n)
		drop_at(m, o, o->n - 1);
}

int clloss_mx_report(struct clloss_mx *m, int obs, int total, const struct clloss_ent *e,
		int n, long long now_ms, int interval_ms)
{
	struct clloss_obs *o;
	long long exp;
	int i, k, rounds;

	if (obs <= 0 || obs >= CLLOSS_NODES || n < 0)
		return 0;
	if (total < n)
		total = n;
	o = m->obs[obs];
	if (!o) {
		if (!n)
			return 0;                /* nothing to keep, nothing kept */
		o = calloc(1, sizeof *o);
		if (!o)
			return -1;
		m->obs[obs] = o;
	}
	/* a whole list: what it does not name, it no longer sees lossy */
	if (n == total) {
		for (k = 0; k < o->n; ) {
			for (i = 0; i < n && e[i].node != o->e[k].node; i++)
				;
			if (i == n)
				drop_at(m, o, k);
			else
				k++;
		}
	}
	/* 3 missed refreshes, a refresh being one rotation of the sender's list; half a beat more
	 * for the jitter between two beats */
	rounds = n ? (total + n - 1) / n : 1;
	exp = now_ms + 3LL * rounds * interval_ms + interval_ms / 2;
	for (i = 0; i < n; i++) {
		int t = e[i].node;

		if (t <= 0 || t >= CLLOSS_NODES || t == obs || !e[i].pct)
			continue;
		for (k = 0; k < o->n && o->e[k].node != t; k++)
			;
		if (k == o->n) {
			if (o->n == o->cap) {
				int nc = o->cap ? o->cap * 2 : 8;
				struct clloss_rep *ne = realloc(o->e, (size_t)nc * sizeof *ne);

				if (!ne)
					return -1;
				o->e = ne;
				o->cap = nc;
			}
			o->e[o->n].node = (uint16_t)t;
			o->n++;
			m->cnt[t]++;
			m->entries++;
		}
		o->e[k].pct = e[i].pct;
		o->e[k].exp_ms = exp;
	}
	return 0;
}

void clloss_mx_expire(struct clloss_mx *m, long long now_ms)
{
	int i, k;

	for (i = 0; i < CLLOSS_NODES && m->entries; i++) {
		struct clloss_obs *o = m->obs[i];

		for (k = 0; o && k < o->n; ) {
			if (o->e[k].exp_ms <= now_ms)
				drop_at(m, o, k);
			else
				k++;
		}
	}
}

int clloss_mx_get(const struct clloss_mx *m, int obs, int target)
{
	const struct clloss_obs *o;
	int k;

	if (obs <= 0 || obs >= CLLOSS_NODES || !(o = m->obs[obs]))
		return 0;
	for (k = 0; k < o->n; k++)
		if (o->e[k].node == target)
			return o->e[k].pct;
	return 0;
}

/* ---- the verdict ---- */

static void add_path(struct clloss_verdict *v, int a, int b, int pct)
{
	int i, lo = a < b ? a : b, hi = a < b ? b : a;

	for (i = 0; i < v->npath; i++)
		if (v->path[i].a == lo && v->path[i].b == hi) {
			if (pct > v->path[i].pct)
				v->path[i].pct = (uint8_t)pct;
			return;
		}
	if (v->npath == CLLOSS_PATHS_MAX) {
		v->path_more++;
		return;
	}
	v->path[v->npath].a = (uint16_t)lo;
	v->path[v->npath].b = (uint16_t)hi;
	v->path[v->npath].pct = (uint8_t)pct;
	v->npath++;
}

void clloss_verdict(const struct clloss_mx *m, const int *members, int nmem,
		struct clloss_verdict *v)
{
	unsigned char ismem[CLLOSS_NODES];
	uint16_t listed[CLLOSS_NODES], count[CLLOSS_NODES];
	int i, k, others = nmem - 1, majority;

	memset(v, 0, sizeof *v);
	memset(ismem, 0, sizeof ismem);
	v->nmem = nmem;
	for (i = 0; i < nmem; i++)
		if (members[i] > 0 && members[i] < CLLOSS_NODES)
			ismem[members[i]] = 1;
	majority = nmem >= 3;          /* two have no majority: alerts only */
	/* what each member observer reports about members, and who reports what */
	for (i = 0; i < nmem; i++) {
		int o = members[i];

		if (o <= 0 || o >= CLLOSS_NODES)
			continue;
		listed[o] = 0;
		count[o] = 0;
	}
	for (i = 0; i < nmem; i++) {
		int o = members[i];
		const struct clloss_obs *ob;

		if (o <= 0 || o >= CLLOSS_NODES || !(ob = m->obs[o]))
			continue;
		for (k = 0; k < ob->n; k++) {
			int t = ob->e[k].node;

			if (!ismem[t])
				continue;
			listed[o]++;
			v->by[t]++;
			if (ob->e[k].pct > v->worst[t])
				v->worst[t] = ob->e[k].pct;
		}
	}
	/* an observer that loses a majority of the others is its own end's problem (its NIC, its
	 * port): its reports do not count against them, and it is the degraded one */
	for (i = 0; majority && i < nmem; i++) {
		int o = members[i];

		if (o > 0 && o < CLLOSS_NODES && listed[o] * 2 > others)
			v->flag[o] |= CLLOSS_V_WIDE;
	}
	for (i = 0; i < nmem; i++) {
		int o = members[i];
		const struct clloss_obs *ob;

		if (o <= 0 || o >= CLLOSS_NODES || !(ob = m->obs[o]) ||
		    (v->flag[o] & CLLOSS_V_WIDE))
			continue;
		for (k = 0; k < ob->n; k++)
			if (ismem[ob->e[k].node])
				count[ob->e[k].node]++;
	}
	for (i = 0; majority && i < nmem; i++) {
		int t = members[i];

		if (t <= 0 || t >= CLLOSS_NODES)
			continue;
		if (count[t] * 2 > others || (v->flag[t] & CLLOSS_V_WIDE)) {
			v->flag[t] |= CLLOSS_V_DEG;
			v->ndeg++;
		}
	}
	/* a majority of the fleet degraded is no node's fault: the network is lossy, no verdict */
	if (majority && v->ndeg * 2 > nmem) {
		v->network = 1;
		for (i = 0; i < nmem; i++)
			if (members[i] > 0 && members[i] < CLLOSS_NODES)
				v->flag[members[i]] &= (unsigned char)~CLLOSS_V_DEG;
		v->ndeg = 0;
	}
	/* what a healthy observer sees: the lossy paths between healthy nodes, and every node one
	 * reports lossy (never a handover target) */
	for (i = 0; i < nmem; i++) {
		int o = members[i];
		const struct clloss_obs *ob;

		if (o <= 0 || o >= CLLOSS_NODES || !(ob = m->obs[o]) ||
		    (v->flag[o] & (CLLOSS_V_DEG | CLLOSS_V_WIDE)))
			continue;
		for (k = 0; k < ob->n; k++) {
			int t = ob->e[k].node;

			if (!ismem[t])
				continue;
			v->flag[t] |= CLLOSS_V_SEEN;
			if (!v->network && !(v->flag[t] & CLLOSS_V_DEG))
				add_path(v, o, t, ob->e[k].pct);
		}
	}
}

/* ---- the roles ---- */

int clloss_handover_due(int self_deg, int network, int busy, long long since_ms,
		long long last_ms, long long now_ms)
{
	if (!self_deg || network || busy || !since_ms)
		return 0;
	if (now_ms - since_ms < CLLOSS_HANDOVER_HOLD_MS)
		return 0;
	return !last_ms || now_ms - last_ms >= CLLOSS_HANDOVER_EVERY_MS;
}

static int healthy(const struct clloss_cand *c)
{
	return c->ok && !(c->flag & (CLLOSS_V_DEG | CLLOSS_V_SEEN));
}

int clloss_handover_pick(const struct clloss_cand *c, int n, int backup)
{
	int i, best = 0;

	for (i = 0; i < n; i++)
		if (backup && c[i].node == backup && healthy(&c[i]))
			return backup;
	for (i = 0; i < n; i++)
		if (healthy(&c[i]) && (!best || c[i].node < best))
			best = c[i].node;
	return best;
}

int clloss_least_lossy(const struct clloss_cand *c, int n)
{
	int i, best = -1;

	for (i = 0; i < n; i++) {
		if (!c[i].ok)
			continue;
		if (best < 0 || c[i].by < c[best].by ||
		    (c[i].by == c[best].by && c[i].node < c[best].node))
			best = i;
	}
	return best < 0 ? 0 : c[best].node;
}

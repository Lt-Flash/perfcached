/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* mgetfan.c - an mget waiting on several remote lookups at once (mgetfan.h).  A key no READY node
 * answered is read as a single GET reads it (S536 rule 3, the operator 12-12: "mget per mode: nil
 * for eager/store, unavailable for shard"): under eager and store a miss that is never cached;
 * under shard, proxy and spread, where only the silent node can hold it, the whole mget fails
 * "owner unavailable (node N)" - at once, the other lookups dropped. */
#include <stdlib.h>
#include <string.h>

#include "mgetfan.h"
#include "cluster.h"
#include "clpend.h"                    /* PEND_SLOT_MASK */
#include "store.h"
#include "proto.h"
#include "ptree.h"
#include "json.h"
#include "respout.h"
#include "upstream.h"                  /* pc_upstream_pull_lost */
#include "pc_slot.h"                   /* pc_key_slot: a spread key's next holder */
#include "compat/timer.h"

/* a retry needs at least this long before the deadline to be worth it */
#define MGET_RETRY_ROOM_MS 2

struct mref {                          /* a key of an mget: (mget, index) */
	struct pc_mget *m;
	unsigned int i;
};

struct mkey {
	uint32_t req;                      /* the pull it waits on */
	unsigned char st;                  /* PC_MK_* */
	unsigned char retried;             /* asked again: everyone once, or the next spread holder */
	int target;                        /* a unicast pull's node, 0: all */
	char *key;                         /* copied while it waits */
	size_t klen;
	char *val;                         /* a hit's value */
	int vlen;
	unsigned int exp;                  /* absolute ticks, 0 = never */
	struct mref next;                  /* the slot's chain */
};

struct pc_mget {
	void *conn;                        /* NULL until the door attaches */
	int door;
	char id[8];
	char col[256];
	size_t collen;
	unsigned int n, waiting, unanswered;
	unsigned int unconfirmed;          /* eager/store misses a silent node left unconfirmed */
	int unav, unav_node;               /* shard/proxy/spread: a silent owner fails it, named */
	int count;                         /* pc_mget_set_count */
	int over;                          /* past PC_MGET_MAX_BYTES */
	size_t bytes;                      /* the hits' value bytes */
	long long deadline;
	int linked;                        /* its waiting keys are in the map */
	struct pc_mget *next;              /* the worker's attached mgets */
	struct mkey k[];
};

static __thread struct mref *heads;    /* by pending slot */
static __thread unsigned int nheads;
static __thread struct pc_mget *live;
static __thread struct pc_mget *parked_now;

static unsigned long long n_fanout, n_unanswered, n_refused;
static unsigned long long b_fanout, b_unanswered, b_refused;   /* reset */

/* ---- the map ---------------------------------------------------------- */

static int heads_ready(void)
{
	unsigned int cap;

	if (heads)
		return 0;
	cap = (unsigned int)pc_cluster_pend_cap();
	if (!cap)
		cap = 1024;
	heads = calloc(cap, sizeof *heads);
	if (!heads)
		return -1;
	nheads = cap;
	return 0;
}

/* a slot can carry an expired request (its timeout still queued) and the next one, so keys chain
 * through themselves and a lookup compares the whole id */
static struct mref *head_of(uint32_t req)
{
	return &heads[(req & PEND_SLOT_MASK) % nheads];
}

static void link_key(struct pc_mget *m, unsigned int i)
{
	struct mref *h = head_of(m->k[i].req);

	m->k[i].next = *h;
	h->m = m;
	h->i = i;
}

static void unlink_key(struct pc_mget *m, unsigned int i)
{
	struct mref *pp = head_of(m->k[i].req);

	while (pp->m) {
		if (pp->m == m && pp->i == i) {
			*pp = m->k[i].next;
			break;
		}
		pp = &pp->m->k[pp->i].next;
	}
	m->k[i].next.m = NULL;
}

static int find_key(uint32_t req, struct mref *out)
{
	struct mref r;

	if (!heads || !req)
		return 0;
	for (r = *head_of(req); r.m; r = r.m->k[r.i].next)
		if (r.m->k[r.i].req == req && r.m->k[r.i].st == PC_MK_WAIT) {
			*out = r;
			return 1;
		}
	return 0;
}

/* ---- building it (the verb) ------------------------------------------- */

struct pc_mget *pc_mget_new(const char *col, size_t collen, unsigned int n)
{
	struct pc_mget *m;

	if (collen >= sizeof m->col)
		return NULL;
	m = calloc(1, sizeof *m + (size_t)n * sizeof m->k[0]);
	if (!m)
		return NULL;
	memcpy(m->col, col, collen);
	m->collen = collen;
	m->n = n;
	m->deadline = pc_pull_deadline_ms(col, collen);
	return m;
}

void pc_mget_set_count(struct pc_mget *m)
{
	m->count = 1;
}

/* 0 when @vlen more value bytes fit the budget; else the mget is over */
static int budget(struct pc_mget *m, int vlen)
{
	if (vlen > 0 && (m->over || (size_t)vlen > PC_MGET_MAX_BYTES - m->bytes))
		m->over = 1;
	else if (vlen > 0)
		m->bytes += (size_t)vlen;
	return m->over ? -1 : 0;
}

int pc_mget_over(const struct pc_mget *m)
{
	return m->over;
}

void pc_mget_hit(struct pc_mget *m, unsigned int i, char *val, int vlen,
		unsigned int exp)
{
	if (budget(m, vlen) != 0) {
		free(val);
		m->k[i].st = PC_MK_ABSENT;
		return;
	}
	m->k[i].st = PC_MK_HIT;
	m->k[i].val = val;
	m->k[i].vlen = vlen;
	m->k[i].exp = exp;
}

void pc_mget_absent(struct pc_mget *m, unsigned int i)
{
	m->k[i].st = PC_MK_ABSENT;
}

int pc_mget_wait(struct pc_mget *m, unsigned int i, const char *key,
		size_t klen, uint32_t req, const char **why)
{
	int cap = pc_cluster_pend_cap();
	unsigned int ttl;

	/* the guard is read after this lookup took its slot: the mget never
	 * leaves the table below a quarter free for everything else */
	if (m->waiting >= PC_MGET_MAX_REMOTE) {
		*why = m->count ? "exists needs more than 1000 remote lookups - "
			"split it" : "mget needs more than 1000 remote lookups - split it";
		return PC_MGET_E_CAP;
	}
	if (pc_cluster_pend_free() < cap / 4) {
		*why = m->count ? "exists: the cluster's pending table is busy - "
			"retry, or split the keys" : "mget: the cluster's pending "
			"table is busy - retry, or split the mget";
		return PC_MGET_E_BUSY;
	}
	m->k[i].key = malloc(klen ? klen : 1);
	if (!m->k[i].key) {
		*why = "out of memory";
		return PC_MGET_E_NOMEM;
	}
	memcpy(m->k[i].key, key, klen);
	m->k[i].klen = klen;
	m->k[i].req = req;
	m->k[i].st = PC_MK_WAIT;
	m->k[i].target = pc_fwd_target_of(req, &ttl);
	m->waiting++;
	return 0;
}

unsigned int pc_mget_waiting(const struct pc_mget *m)
{
	return m->waiting;
}

long long pc_mget_deadline(const struct pc_mget *m)
{
	return m->deadline;
}

/* ---- the reply -------------------------------------------------------- */

void pc_mget_tree(const struct pc_mget *m, struct pc_tw *w)
{
	unsigned int i;

	if (m->over) {
		w->over = 1;
		return;
	}
	pc_tw_map(w);
	pc_tw_key(w, "values");
	pc_tw_arr(w);
	for (i = 0; i < m->n; i++) {
		const struct mkey *k = &m->k[i];

		pc_tw_map(w);
		pc_tw_key(w, "found");
		pc_tw_bool(w, k->st == PC_MK_HIT);
		if (k->st == PC_MK_HIT) {
			/* the {found, value, ttl} shape of get and mget */
			long long ttl = k->exp ? (long long)k->exp -
				(long long)get_ticks() : -1;

			pc_tw_key(w, "value");
			pc_tw_bulk(w, k->val, (size_t)k->vlen);
			pc_tw_key(w, "ttl");
			pc_tw_i64(w, !k->exp ? -1 : ttl > 0 ? ttl : 0);
		} else if (k->st == PC_MK_UNANSWERED || k->st == PC_MK_UNAVAIL) {
			pc_tw_key(w, "unanswered");
			pc_tw_bool(w, 1);
		}
		pc_tw_end(w);
	}
	pc_tw_end(w);
	pc_tw_end(w);
}

void pc_mget_resp(const struct pc_mget *m, struct pc_jw *w)
{
	unsigned int i, hits = 0;

	if (m->over) {
		w->overflow = 1;
		return;
	}
	if (m->unav) {
		/* a single GET's words for a key only a silent node can hold: Redis's for a slot no
		 * working node serves, so cluster clients treat it as they already do */
		pc_jw_lit(w, "-CLUSTERDOWN Hash slot not served (owner node ");
		pc_jw_i64(w, (long long)m->unav_node);
		pc_jw_lit(w, " unavailable)\r\n");
		return;
	}
	if (m->unanswered) {
		/* left only for a key its owner's upstream fetch lost (and out of memory): all or
		 * nothing, never values beside nils for keys it could not read */
		pc_jw_lit(w, m->count ? "-TRYAGAIN exists: " :
			"-TRYAGAIN mget: ");
		pc_jw_i64(w, (long long)m->unanswered);
		pc_jw_lit(w, " key(s) not answered\r\n");
		return;
	}
	if (m->count) {
		for (i = 0; i < m->n; i++)
			hits += m->k[i].st == PC_MK_HIT;
		resp_int(w, (long long)hits);
		return;
	}
	resp_arr(w, (int)m->n);
	for (i = 0; i < m->n; i++) {
		if (m->k[i].st == PC_MK_HIT)
			resp_bulk(w, m->k[i].val, (size_t)m->k[i].vlen);
		else
			resp_nil(w);
	}
}

/* ---- its life --------------------------------------------------------- */

void pc_mget_free(struct pc_mget *m)
{
	struct pc_mget **pp;
	unsigned int i;

	if (!m)
		return;
	for (i = 0; i < m->n; i++) {
		if (m->k[i].st == PC_MK_WAIT) {
			if (m->linked)
				unlink_key(m, i);
			pc_pull_cancel(m->k[i].req);
		}
		free(m->k[i].key);
		free(m->k[i].val);
	}
	for (pp = &live; *pp; pp = &(*pp)->next)
		if (*pp == m) {
			*pp = m->next;
			break;
		}
	free(m);
}

void pc_mget_park(struct pc_mget *m)
{
	/* one at a time: the door takes each right after its verb; one
	 * never taken is given up rather than left waiting for ever */
	if (parked_now && parked_now != m)
		pc_mget_free(parked_now);
	parked_now = m;
}

int pc_mget_parked(void)
{
	return parked_now != NULL;
}

struct pc_mget *pc_mget_take(void)
{
	struct pc_mget *m = parked_now;

	parked_now = NULL;
	return m;
}

int pc_mget_attach(struct pc_mget *m, void *conn, int door, const char *id)
{
	unsigned int i;

	if (heads_ready() != 0)
		return -1;
	m->conn = conn;
	m->door = door;
	if (id)
		memcpy(m->id, id, sizeof m->id);
	for (i = 0; i < m->n; i++)
		if (m->k[i].st == PC_MK_WAIT)
			link_key(m, i);
	m->linked = 1;
	m->next = live;
	live = m;
	__atomic_add_fetch(&n_fanout, 1, __ATOMIC_RELAXED);
	return 0;
}

void *pc_mget_conn(const struct pc_mget *m)
{
	return m->conn;
}

int pc_mget_door(const struct pc_mget *m)
{
	return m->door;
}

const char *pc_mget_id(const struct pc_mget *m)
{
	return m->id;
}

int pc_mget_unavail(const struct pc_mget *m, int *node)
{
	*node = m->unav_node;
	return m->unav;
}

void pc_mget_drop_conn(void *conn)
{
	struct pc_mget *m = live, *nx;

	for (; m; m = nx) {
		nx = m->next;
		if (m->conn == conn)
			pc_mget_free(m);
	}
}

/* ---- a pull's answer -------------------------------------------------- */

static void unanswered(struct pc_mget *m, struct mkey *k)
{
	k->st = PC_MK_UNANSWERED;
	m->unanswered++;
}

/* S536: a collection whose key has ONE possible holder (shard's owner, proxy's holder) or K
 * (spread) - a lookup nobody there answered cannot be a miss, as pulldone.c's single GET reads it */
static int single_holder(pcache_htable_t *ht)
{
	return pc_cluster_replicas() || (ht && (pc_store_shard_enabled(ht) ||
		pc_store_proxy_enabled(ht)));
}

/* the key's only possible holder @node did not answer: the whole mget fails with its name; the
 * first such node is the one named */
static void owner_unavailable(struct pc_mget *m, struct mkey *k, int node)
{
	k->st = PC_MK_UNAVAIL;
	if (!m->unav) {
		m->unav = 1;
		m->unav_node = node;
	}
}

/* spread: K nodes hold the key, so a silent one is not all of them - ask the best holder not yet
 * asked (the silent one is marked by now, so the pick passes it over), up to K - 1 times.  The
 * retry gets a pull's own timeout, as a GET's does: the mget's deadline is spent by then */
static int ask_next_holder(struct pc_mget *m, unsigned int i, int silent)
{
	struct mkey *k = &m->k[i];
	int kk = pc_cluster_replicas(), h;
	uint32_t req;

	if (k->retried >= kk - 1)
		return 0;
	h = pc_spread_pick_peer(pc_key_slot(k->key, k->klen), kk);
	if (!h || h == silent || h == k->target)
		return 0;
	req = pc_pull_begin_at(m->col, m->collen, k->key, k->klen, h);
	if (!req)
		return 0;
	k->req = req;
	k->retried++;
	k->target = h;
	k->st = PC_MK_WAIT;
	link_key(m, i);
	m->waiting++;
	return 1;
}

/* ask everyone once more, inside the deadline: 1 when it was asked */
static int ask_all(struct pc_mget *m, unsigned int i)
{
	struct mkey *k = &m->k[i];
	uint32_t req;

	if (pc_cluster_now_ms() + MGET_RETRY_ROOM_MS > m->deadline)
		return 0;
	pc_pull_cap_deadline(m->deadline);
	req = pc_pull_begin(m->col, m->collen, k->key, k->klen);
	pc_pull_cap_deadline(0);
	if (!req)
		return 0;
	k->req = req;
	k->retried = 1;
	k->target = 0;
	k->st = PC_MK_WAIT;
	link_key(m, i);
	m->waiting++;
	return 1;
}

static void settle(struct pc_mget *m, unsigned int i,
		const struct pc_pull_done *d)
{
	struct mkey *k = &m->k[i];
	pcache_htable_t *ht = pc_store_find(m->col, m->collen);

	if (d->found) {
		pc_pull_found_keep(m->col, m->collen, k->key, k->klen, d);
		if (m->count) {
			k->st = PC_MK_HIT;
			return;
		}
		/* a document answers an mget as a miss under strict */
		if (ht && (d->newval & PCACHE_F_TYPES) &&
		        pc_store_types_strict(ht)) {
			k->st = PC_MK_ABSENT;
			return;
		}
		if (budget(m, d->vlen) != 0) {
			k->st = PC_MK_ABSENT;
			return;
		}
		k->val = malloc(d->vlen > 0 ? (size_t)d->vlen : 1);
		if (!k->val) {
			unanswered(m, k);
			return;
		}
		if (d->vlen > 0)
			memcpy(k->val, d->val, (size_t)d->vlen);
		k->vlen = d->vlen;
		k->exp = d->ttl_left ? get_ticks() + d->ttl_left : 0;
		k->st = PC_MK_HIT;
		return;
	}
	if (d->timedout || d->unconfirmed || d->unasked) {
		/* a node asked did not answer by the deadline, or one silent a moment ago was not
		 * asked (S536 rule 3).  An owner whose upstream fetch failed says nothing either:
		 * that key stays unanswered, as a GET answers it with the upstream's error */
		if (d->timedout && pc_upstream_pull_lost(m->col, m->collen, k->key,
		        k->klen)) {
			unanswered(m, k);
			return;
		}
		if (!single_holder(ht)) {
			/* eager, store: everyone else said no or nothing - a miss, but no negative
			 * entry and no holder forgotten: the silent node may have it, and says so
			 * once it answers */
			k->st = PC_MK_ABSENT;
			m->unconfirmed++;
			return;
		}
		if (pc_cluster_replicas() && !d->unasked &&
		    ask_next_holder(m, i, d->unavail_node))
			return;
		owner_unavailable(m, k, d->unavail_node ? d->unavail_node : k->target);
		return;
	}
	if (ht && pc_store_shard_enabled(ht)) {
		/* an owner miss is authoritative, but inside the reshard grace the data may still
		 * sit on the old owner: ask everyone once, as a get does */
		if (!k->retried && pc_shard_grace()) {
			if (!ask_all(m, i))
				unanswered(m, k);
			return;
		}
		k->st = PC_MK_ABSENT;
		return;
	}
	if (ht && pc_store_proxy_enabled(ht) && k->target && !k->retried) {
		/* the locator can be stale - forget it, ask everyone */
		pc_loc_clear(m->col, m->collen, k->key, k->klen);
		if (!ask_all(m, i))
			unanswered(m, k);
		return;
	}
	pc_neg_set(m->col, m->collen, k->key, k->klen, pc_cluster_neg_ms());
	pc_loc_clear(m->col, m->collen, k->key, k->klen);
	k->st = PC_MK_ABSENT;
}

int pc_mget_pull_done(const struct pc_pull_done *d, struct pc_mget **done)
{
	struct mref r;
	struct pc_mget *m;

	*done = NULL;
	if (d->kind != PC_DONE_PULL || !find_key(d->req, &r))
		return 0;
	m = r.m;
	unlink_key(m, r.i);
	m->k[r.i].req = 0;
	m->waiting--;
	settle(m, r.i, d);
	/* a silent owner fails the whole mget at once: what it still waits on is dropped with it */
	if (!m->waiting || m->unav) {
		if (m->unanswered || m->unconfirmed || m->unav)
			__atomic_add_fetch(&n_unanswered, 1, __ATOMIC_RELAXED);
		*done = m;
	}
	return 1;
}

/* ---- counters --------------------------------------------------------- */

void pc_mget_stats(int since_reset, unsigned long long *fanout,
		unsigned long long *unans, unsigned long long *refused)
{
	*fanout = __atomic_load_n(&n_fanout, __ATOMIC_RELAXED);
	*unans = __atomic_load_n(&n_unanswered, __ATOMIC_RELAXED);
	*refused = __atomic_load_n(&n_refused, __ATOMIC_RELAXED);
	if (since_reset) {
		*fanout -= __atomic_load_n(&b_fanout, __ATOMIC_RELAXED);
		*unans -= __atomic_load_n(&b_unanswered, __ATOMIC_RELAXED);
		*refused -= __atomic_load_n(&b_refused, __ATOMIC_RELAXED);
	}
}

/* the stats reset (statsreset.c, one at a time): a baseline, so /metrics
 * keeps counting from the start */
void pc_mget_stats_reset(void)
{
	__atomic_store_n(&b_fanout, __atomic_load_n(&n_fanout,
		__ATOMIC_RELAXED), __ATOMIC_RELAXED);
	__atomic_store_n(&b_unanswered, __atomic_load_n(&n_unanswered,
		__ATOMIC_RELAXED), __ATOMIC_RELAXED);
	__atomic_store_n(&b_refused, __atomic_load_n(&n_refused,
		__ATOMIC_RELAXED), __ATOMIC_RELAXED);
}

void pc_mget_count_refused(void)
{
	__atomic_add_fetch(&n_refused, 1, __ATOMIC_RELAXED);
}

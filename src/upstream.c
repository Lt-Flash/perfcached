/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upstream.c - read-through from a RESP upstream: a shadow table per collection, filled by
 * single-flight fetches on read-only connections (plus one optional writer per collection) */
/* no Redis code: the RESP reader is written from the published protocol */
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/types.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#include <time.h>
#include <unistd.h>

#include "pcaddr.h"
#include "uprespc.h"
#include "compat/compat.h"
#include "compat/dprint.h"
#include "compat/mem/mem.h"
#include "compat/str.h"
#include "compat/timer.h"
#include "core/pcache_arena.h"
#include "core/pcache_htable.h"
#include "cluster.h"
#include "pc_slot.h"
#include "config.h"
#include "daemon.h"
#include "hashrec.h"
#include "upjson.h"
#include "json.h"
#include "ptree.h"
#include "proto.h"
#include "quiesce.h"
#include "store.h"
#include "upstream.h"
#include "winctr_tw.h"
#include "verbs.h"
#include "upstreamint.h"
#include "upstate.h"
#include "upwt.h"
#include "upwriter.h"
#include "uprtgate.h"
#include "uprewarm.h"
#include "uppass.h"
#include "uppull.h"

struct up_wq *wq;
int wq_n;
const char *const upws_name[] = { "ok", "starting", "no master",
	"two masters, no replica names one", "the master is not answering" };
const char *const updr_name[] = { "idle", "running", "done",
	"stopped", "failed" };
struct up_col up_cols[UP_MAX_COLS];
int ncols;
static char up_state_dir[1024];       /* for the re-warm names file */
unsigned int next_id = 1;

int pc_upstream_any(void)
{
	return ncols > 0;
}

/* another node's read-through fetcher read @col, which reads through itself: answered
 * from what this node holds, never fetched onward (one hop); counted for the alert */
void pc_upstream_chain_note(const char *col, size_t collen)
{
	struct up_col *uc = col_of(col, collen);

	if (uc)
		ST_ADD(uc->chained, 1);
}

int pc_upstream_count(void)
{
	return ncols;
}

/* a reload re-reads every rediss:// collection's files: staged here, then applied or dropped
 * (pc_upstream_tls_commit), so one that does not load changes none */
int pc_upstream_tls_stage(char *err, size_t el)
{
	int i, n = 0;

	for (i = 0; i < ncols; i++) {
		struct up_col *uc = &up_cols[i];
		char te[300];

		if (!uc->tls)
			continue;
		uc->tls_next = uptls_new(uc->tls_ca, uc->tls_cert, uc->tls_key, uc->tls_verify,
			te, sizeof te);
		if (!uc->tls_next) {
			snprintf(err, el, "collection '%s': %s", uc->name, te);
			pc_upstream_tls_commit(0);
			return -1;
		}
		n++;
	}
	return n;
}

void pc_upstream_tls_commit(int apply)
{
	int i;

	for (i = 0; i < ncols; i++) {
		struct up_col *uc = &up_cols[i];

		if (!uc->tls_next)
			continue;
		if (apply)
			uptls_swap(uc->tls, uc->tls_next);
		else
			uptls_free(uc->tls_next);
		uc->tls_next = NULL;
	}
}

int pc_upstream_health(int i, struct pc_up_health *h)
{
	struct up_col *uc;
	int j;

	if (i < 0 || i >= ncols)
		return -1;
	uc = &up_cols[i];
	memset(h, 0, sizeof *h);
	h->col = uc->name;
	h->host = uc->srv[0].host;
	h->port = uc->srv[0].port;
	h->tracking_wanted = uc->tracking;
	h->nsrv = srv_n(uc);
	h->role_replica = uc->role_req == PC_UP_ROLE_REPLICA;
	h->chained = ST_GET(uc->chained);
	h->through = uc->through;
	h->w_state = __atomic_load_n(&uc->w_state, __ATOMIC_RELAXED);
	h->w_target = __atomic_load_n(&uc->w_master, __ATOMIC_RELAXED);
	h->w_json = __atomic_load_n(&uc->w_json, __ATOMIC_RELAXED);
	h->w_forwarded = UPV(uc, wt_fwd);
	h->w_passed = UPV(uc, pass_w);
	h->w_qfull = UPV(uc, wt_qfull);
	h->w_qexpired = UPV(uc, wt_qexpired);
	h->w_bcast = bcast_state(uc);
	pthread_mutex_lock(&uc->mx);
	h->failover = uc->mode == PC_UP_MODE_FAILOVER;
	h->primary = uc->primary;
	h->active = uc->active;
	pthread_mutex_unlock(&uc->mx);
	for (j = 0; j < srv_n(uc); j++) {
		const struct up_srv *s = &uc->srv[j];
		struct pc_up_srv_health *sh = &h->srv[j];

		pthread_mutex_lock((pthread_mutex_t *)&s->run_mx);
		memcpy(sh->hbuf, s->host, sizeof sh->hbuf);
		sh->port = s->port;
		pthread_mutex_unlock((pthread_mutex_t *)&s->run_mx);
		sh->hbuf[sizeof sh->hbuf - 1] = 0;
		sh->host = sh->hbuf;
		sh->conns_up = __atomic_load_n(&s->conns_up, __ATOMIC_RELAXED);
		sh->tracking_on = __atomic_load_n(&s->inv_id, __ATOMIC_ACQUIRE) > 0;
		sh->failing = __atomic_load_n(&s->failing, __ATOMIC_RELAXED);
		sh->state = srv_state(s);
		sh->role = __atomic_load_n(&s->role, __ATOMIC_RELAXED);
		sh->link_down = __atomic_load_n(&s->link_down, __ATOMIC_RELAXED);
		sh->lag_ms = __atomic_load_n(&s->lag_ms, __ATOMIC_RELAXED);
		sh->perfcached = __atomic_load_n(&s->is_pc, __ATOMIC_RELAXED) &&
			!uc->allow_pc;                         /* refused */
		sh->chain_hop = __atomic_load_n(&s->is_pc, __ATOMIC_RELAXED) &&
			uc->allow_pc;                          /* allowed */
		sh->quiet = __atomic_load_n(&s->is_sentinel, __ATOMIC_RELAXED) ||
			__atomic_load_n(&s->gone, __ATOMIC_RELAXED);
		h->conns_up += sh->conns_up;
		if (sh->state == PC_UPS_SERVE)
			h->serving++;
		else if (sh->state == PC_UPS_FALLBACK && !h->fallback)
			h->fallback = sh;
	}
	if (h->serving)
		h->fallback = NULL;            /* a replica serves: no fallback */
	h->tracking_on = 1;
	for (j = 0; j < srv_n(uc); j++)
		if (!h->srv[j].tracking_on && (srv_n(uc) == 1 ||
		    h->srv[j].state != PC_UPS_OFF))
			h->tracking_on = 0;
	return 0;
}

struct up_col *col_of(const char *col, size_t collen)
{
	int i;

	for (i = 0; i < ncols; i++)
		if (up_cols[i].nlen == collen && !memcmp(up_cols[i].name, col, collen))
			return &up_cols[i];
	return NULL;
}

/* 1 every upstream whose tracking connection is up follows every change (broadcast),
 * -1 one refused it, 0 none up or not asked */
int bcast_state(const struct up_col *uc)
{
	int i, up = 0, on = 0;

	for (i = 0; i < srv_n(uc); i++) {
		int b = __atomic_load_n(&uc->srv[i].bcast, __ATOMIC_RELAXED);

		if (b < 0)
			return -1;
		if (__atomic_load_n(&uc->srv[i].inv_id, __ATOMIC_ACQUIRE) > 0) {
			up++;
			on += b == 1;
		}
	}
	return up && on == up ? 1 : 0;
}

int allowed(const struct up_col *uc, const char *k, size_t kl)
{
	int i;

	if (kl > INT_MAX)
		return 0;
	for (i = 0; i < uc->npat; i++)
		if (pc_glob_match(uc->pat[i], uc->patlen[i], k, (int)kl))
			return 1;
	return 0;
}

/* ---- the worker side --------------------------------------------------- */

void pc_upstream_worker_register(int worker, int efd)
{
	if (worker >= 0 && worker < wq_n)
		wq[worker].efd = efd;
}

/* a fetched copy the arena had no room for: its bytes in one block every waiter's relay
 * shares, freed with the last; never stored */
struct up_rdata {
	int refs;
	char b[];
};
struct up_relay {
	struct pcache_relay r;             /* first: the store walks these */
	struct up_rdata *d;
};

static struct pcache_relay *relay_new(const str *k, const str *v,
		unsigned int exp, unsigned char fl, unsigned long long ver)
{
	struct up_relay *u = malloc(sizeof *u);
	struct up_rdata *d = malloc(sizeof *d + (size_t)k->len + (size_t)v->len + 1);

	if (!u || !d) {
		free(u);
		free(d);
		return NULL;
	}
	d->refs = 1;
	memcpy(d->b, k->s, (size_t)k->len);
	if (v->len)
		memcpy(d->b + k->len, v->s, (size_t)v->len);
	u->d = d;
	u->r.next = NULL;
	u->r.key.s = d->b;
	u->r.key.len = k->len;
	u->r.val.s = d->b + k->len;
	u->r.val.len = v->len;
	u->r.exp = exp;
	u->r.fl = fl;
	u->r.ver = ver;
	return &u->r;
}

/* another waiter's relay of the same bytes */
static struct pcache_relay *relay_share(const struct pcache_relay *r)
{
	const struct up_relay *o = (const struct up_relay *)r;
	struct up_relay *u = malloc(sizeof *u);

	if (!u)
		return NULL;
	*u = *o;
	u->r.next = NULL;
	__atomic_add_fetch(&u->d->refs, 1, __ATOMIC_RELAXED);
	return &u->r;
}

void relay_free(struct pcache_relay *r)
{
	while (r) {
		struct up_relay *u = (struct up_relay *)r;

		r = r->next;
		if (__atomic_sub_fetch(&u->d->refs, 1, __ATOMIC_ACQ_REL) == 0)
			free(u->d);
		free(u);
	}
}

/* a completion that cannot be posted: what it owns freed; a dropped invalidation becomes
 * a drop of every record written through at the next drain */
static void post_drop(const struct up_done *d)
{
	if ((d->kind == UPD_INV || d->kind == UPD_INVALL) && d->col >= 0 &&
	    d->col < ncols)
		__atomic_store_n(&up_cols[d->col].inv_all_pending, 1, __ATOMIC_RELEASE);
	free(d->key);
	free(d->val);
	free(d->fwd);
	rb_free(d->rb, d->nrb);
	relay_free(d->relay);
}

void post_done(int worker, const struct up_done *d)
{
	struct up_wq *w;
	uint64_t one = 1;

	if (worker < 0 || worker >= wq_n) {
		post_drop(d);
		return;
	}
	w = &wq[worker];
	pthread_mutex_lock(&w->mx);
	if (w->n == w->cap) {
		int nc = w->cap ? w->cap * 2 : 64;
		struct up_done *nq = realloc(w->q, (size_t)nc * sizeof *nq);

		if (!nq) {
			/* the request can never complete: its connection stays held until it closes
			 * (logged; the caller counts an error) */
			pthread_mutex_unlock(&w->mx);
			LM_ERR("upstream: no memory to post a completion - a "
				"client connection stays held\n");
			post_drop(d);
			return;
		}
		w->q = nq;
		w->cap = nc;
	}
	w->q[w->n++] = *d;
	pthread_mutex_unlock(&w->mx);
	if (w->efd >= 0 && write(w->efd, &one, sizeof one) < 0 &&
	        errno != EAGAIN)
		LM_ERR("upstream: cannot wake worker %d: %s\n", worker,
			strerror(errno));
}

static void post(int worker, unsigned int id, int status,
		struct pcache_relay *rl)
{
	struct up_done d;

	memset(&d, 0, sizeof d);
	d.id = id;
	d.status = status;
	d.kind = UPD_REQ;
	d.relay = rl;
	post_done(worker, &d);
}

static void own_apply(struct up_col *uc, const char *k, size_t kl);
static void pull_apply(struct up_col *uc, const struct up_done *d);
/* ---- write-through invalidation: a worker drops each key broadcast tracking reports ---- */
/* is @key's through copy another node's to fetch and hold (the owner in shard, the K holders
 * in spread when this node is not one)?  0 in eager, store, proxy and outside a cluster */
int through_elsewhere(pcache_htable_t *ht, const char *col,
		size_t collen, const char *key, size_t kl)
{
	int k;

	if (!pc_cluster_enabled())
		return 0;
	if (pc_store_shard_enabled(ht))
		return pc_shard_owner(col, collen, key, kl) != 0;
	k = pc_cluster_replicas();
	if (k > 0 && pc_store_eager_enabled(ht))
		return !pc_spread_in_set(pc_key_slot(key, kl), 0, k);
	return 0;
}

/* the worker that applies them: the first registered (workers are slots 1..n, there is no
 * worker 0); -1 before any has registered */
int inv_worker(void)
{
	int i;

	for (i = 0; i < wq_n; i++)
		if (wq[i].efd >= 0)
			return i;
	return -1;
}

static void inv_post(struct up_col *uc, const char *k, size_t kl)
{
	struct up_done d;
	int w = inv_worker();

	if (w < 0)
		return;                        /* at start: nothing held yet */
	memset(&d, 0, sizeof d);
	d.kind = UPD_INV;
	d.col = uc->idx;
	d.key = malloc(kl ? kl : 1);
	if (!d.key) {
		post_drop(&d);
		return;
	}
	memcpy(d.key, k, kl);
	d.klen = kl;
	post_done(w, &d);
}

/* a gap in the tracking (a connection lost or new, a FLUSHALL) may have missed any change:
 * every record written through goes, not the fleet's own keys under allow ("1") */
void inv_post_all(struct up_col *uc)
{
	struct up_done d;
	int w = inv_worker();

	if (w < 0) {
		/* at start, before the workers: records recovered from the WAL may have missed a change
		 * while the node was down - the first drain on any worker drops them */
		__atomic_store_n(&uc->inv_all_pending, 1, __ATOMIC_RELEASE);
		return;
	}
	memset(&d, 0, sizeof d);
	d.kind = UPD_INVALL;
	d.col = uc->idx;
	post_done(w, &d);
}

/* a turn on the store's tables, for the upstream's own threads (attached at their start); a worker
 * already inside one keeps it.  1 entered here: qs_out(1) leaves */
int qs_in(void)
{
	if (pc_qs_inside())
		return 0;
	pc_qs_enter();
	return 1;
}

void qs_out(int entered)
{
	if (entered)
		pc_qs_exit();
}

/* the no-fall entry's value ('1', 't' or 'g'), 0 when none; uncounted, like every gate
 * look at the companion */
int nofall_mark(struct up_col *uc, const str *k)
{
	pcache_htable_t *nf = pc_store_find(uc->nf, uc->nflen);
	unsigned char m = 0;

	if (!nf || pcache_ht_peek_main_byte(nf, k, &m) != 0)
		return 0;
	return m;
}

/* a 't' mark without its record (an invalidation landed between the replicated record and
 * its mark) would answer nil: dropped here, the key falls through; 1 it was one, 0 not.
 * T594: a writer stores the record BEFORE its mark, so the record is looked for again after the
 * mark was seen, and only that version of the mark goes - a read that missed the record must not
 * drop the mark of a write landing meanwhile (the record kept, unmarked, fleet_owned for good) */
int nofall_bare_t(struct up_col *uc, const str *k)
{
	pcache_htable_t *nf = pc_store_find(uc->nf, uc->nflen);
	pcache_htable_t *ht;
	unsigned long long mv = 0;

	if (!nf || nofall_mark(uc, k) != 't' || pcache_ht_getver(nf, k, &mv) != 0)
		return 0;
	ht = pc_store_find(uc->name, uc->nlen);
	if (ht && pcache_ht_probe_main(ht, k, NULL) == 0)
		return 0;                      /* its record landed: the mark is not bare */
	pc_verb_forget_upto(nf, k, mv);
	ST_ADD(uc->wt_bare, 1);
	return 1;
}

/* tests only: PERFCACHED_TEST_BARE_GAP_US=<us> holds a read between missing the record and
 * looking at its mark - the window a write's record and mark land in (T594) */
void bare_test_gap(void)
{
	static int us = -1;

	if (us < 0) {
		const char *e = getenv("PERFCACHED_TEST_BARE_GAP_US");

		us = e && atoi(e) > 0 ? atoi(e) : 0;
		if (us)
			LM_WARN("upstream: PERFCACHED_TEST_BARE_GAP_US=%d - a read waits %d us between "
				"a missed record and its mark (a test setting)\n", us, us);
	}
	if (us)
		usleep((useconds_t)us);
}

/* FNV-1a over the key */
uint64_t echo_hash(const char *k, size_t kl)
{
	uint64_t h = 1469598103934665603ULL;
	size_t i;

	for (i = 0; i < kl; i++)
		h = (h ^ (unsigned char)k[i]) * 1099511628211ULL;
	return h ? h : 1;
}

/* a removal of copies or records, bracketed for a read the gate let through while it ran
 * (pc_upstream_resp_lost): begun before the first entry goes, done after the last */
void rm_begin(struct up_col *uc)
{
	__atomic_add_fetch(&uc->rm_begin, 1, __ATOMIC_SEQ_CST);
}

void rm_end(struct up_col *uc)
{
	__atomic_add_fetch(&uc->rm_end, 1, __ATOMIC_RELEASE);
}

/* this node applied a write-through of @k now (wt_apply) */
void echo_note(struct up_col *uc, const char *k, size_t kl)
{
	uint64_t h;

	if (!uc->echo)
		return;
	h = echo_hash(k, kl);
	uc->echo[h % UP_ECHO_N].h = h;
	uc->echo[h % UP_ECHO_N].t0 = now_ms();
}

/* is an invalidation of @k arriving now the echo of this node's own write
 * (inside upstream_echo_ms of its apply)? */
static int echo_hit(struct up_col *uc, const char *k, size_t kl)
{
	uint64_t h;
	struct up_echo *e;

	if (!uc->echo || uc->echo_ms <= 0)
		return 0;
	h = echo_hash(k, kl);
	e = &uc->echo[h % UP_ECHO_N];
	return e->h == h && now_ms() - e->t0 <= uc->echo_ms;
}

/* the echo left no copy of @k here: fetch it again now so the next read hits
 * (the fetched copy is Redis's current state) */
static void echo_refetch(struct up_col *uc, pcache_htable_t *ht, const str *k)
{
	unsigned char fl = 0, mark = 0;
	unsigned int exp = 0;

	if (pcache_ht_shadow_peek(ht, k, &fl, &mark, &exp) == 0)
		return;                        /* another upstream's copy answers */
	pthread_mutex_lock(&uc->mx);
	if (join_key(uc, k->s, (size_t)k->len, NULL, 0, -1, 1) == 0)
		ST_ADD(uc->wt_echo, 1);
	pthread_mutex_unlock(&uc->mx);
}

/* tests only: PERFCACHED_TEST_INV_GAP_US=<us> holds an invalidation between dropping a
 * mark and its record - the window a read's lost check and a fresher copy land in */
static void inv_test_gap(void)
{
	static int us = -1;

	if (us < 0) {
		const char *e = getenv("PERFCACHED_TEST_INV_GAP_US");

		us = e && atoi(e) > 0 ? atoi(e) : 0;
		if (us)
			LM_WARN("upstream: PERFCACHED_TEST_INV_GAP_US=%d - an invalidation "
				"waits %d us between a mark and its record (a test setting)\n", us, us);
	}
	if (us)
		usleep((useconds_t)us);
}

static void inv_apply(struct up_col *uc, const char *key, size_t klen)
{
	pcache_htable_t *ht = pc_store_find(uc->name, uc->nlen);
	pcache_htable_t *nf = pc_store_find(uc->nf, uc->nflen);
	unsigned long long mv = 0;
	str k;
	int had = 0, rec;

	/* outside upstream_prefixes the fleet keeps its own keys: a change
	 * Redis makes there is none of this collection's business */
	if (!ht || klen > INT_MAX || !allowed(uc, key, klen))
		return;
	k.s = (char *)key;
	k.len = (int)klen;
	/* the record goes with its mark, but a 't' mark found WITHOUT its record stays: the record
	 * may still be on its way and must land marked (a read drops a lone mark: nofall_bare_t) */
	rm_begin(uc);
	rec = pcache_ht_probe_main(ht, &k, NULL) == 0;
	/* the mark first, at the version seen: a fresher copy stored meanwhile (its record, then
	 * its mark) keeps its mark, or loses its record with it - never the record alone */
	if (nf && pcache_ht_getver(nf, &k, &mv) == 0 &&
	    (rec || nofall_mark(uc, &k) != 't')) {
		pc_verb_forget_upto(nf, &k, mv);
		had = 1;
	}
	if (rec) {
		inv_test_gap();
		pc_verb_forget_local(ht, &k);
		had = 1;
	}
	rm_end(uc);
	if (had)
		ST_ADD(uc->wt_inval, 1);
	/* the echo of this node's own write (or a change racing it) inside the window: the key is
	 * read again rather than left empty (at most one fetch per tracked upstream) */
	if (echo_hit(uc, key, klen))
		echo_refetch(uc, ht, &k);
}

static int inv_collect(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *ctx)
{
	struct inv_keys *ik = ctx;

	(void)mt;
	if (!val || val->len != 1 || (val->s[0] != 't' && val->s[0] != 'g'))
		return 0;                      /* the fleet's own ("1") stays */
	if (ik->n == ik->cap) {
		int nc = ik->cap ? ik->cap * 2 : 256;
		str *nk = realloc(ik->k, (size_t)nc * sizeof *nk);
		char *nm = nk ? realloc(ik->mk, (size_t)nc) : NULL;
		unsigned int *nw = nm ? realloc(ik->wt, (size_t)nc * sizeof *nw) : NULL;

		if (nk)
			ik->k = nk;
		if (nm)
			ik->mk = nm;
		if (nw)
			ik->wt = nw;
		if (!nk || !nm || !nw)
			return 0;
		ik->cap = nc;
	}
	ik->k[ik->n].s = malloc((size_t)key->len ? (size_t)key->len : 1);
	if (!ik->k[ik->n].s)
		return 0;
	memcpy(ik->k[ik->n].s, key->s, (size_t)key->len);
	ik->k[ik->n].len = key->len;
	ik->mk[ik->n] = val->s[0];
	ik->wt[ik->n] = mt ? mt->wtick : 0;
	ik->n++;
	return 0;
}

/* newest-written first: the keys a client is likeliest to ask for next come back first */
int rw_cmp_desc(const void *a, const void *b)
{
	unsigned int x = *(const unsigned int *)a, y = *(const unsigned int *)b;

	return x < y ? 1 : x > y ? -1 : 0;
}

/* room for one more name on the re-warm list, under mx: the names already fetched are moved out
 * before it grows, so a long run's re-queues do not grow it for ever.  0, -1 no memory */
int rw_room(struct up_col *uc)
{
	int nc;
	str *nr;

	if (uc->rw_n < uc->rw_cap)
		return 0;
	if (uc->rw_head && uc->rw_head >= uc->rw_n / 2) {
		memmove(uc->rw, uc->rw + uc->rw_head,
			(size_t)(uc->rw_n - uc->rw_head) * sizeof *uc->rw);
		uc->rw_n -= uc->rw_head;
		uc->rw_head = 0;
		return 0;
	}
	nc = uc->rw_cap ? uc->rw_cap * 2 : 1024;
	if (!(nr = realloc(uc->rw, (size_t)nc * sizeof *nr)))
		return -1;
	uc->rw = nr;
	uc->rw_cap = nc;
	return 0;
}

static void inv_apply_all(struct up_col *uc)
{
	pcache_htable_t *ht = pc_store_find(uc->name, uc->nlen);
	pcache_htable_t *nf = pc_store_find(uc->nf, uc->nflen);
	struct inv_keys ik = { NULL, NULL, NULL, 0, 0 };
	int i, fill;

	if (!nf)
		return;
	pcache_ht_iter_meta(nf, inv_collect, &ik);   /* collected, then dropped */
	/* an eager fleet sends them back whole (pc_cluster_ask_fill): a remembered delete would
	 * refuse those copies, at the version dropped, for tombstone_retain_s */
	fill = ht && pc_cluster_enabled() && pc_store_eager_enabled(ht);
	rm_begin(uc);
	for (i = 0; i < ik.n; i++) {
		if (fill) {
			pc_verb_forget_unguarded(nf, &ik.k[i]);
			pc_verb_forget_unguarded(ht, &ik.k[i]);
			continue;
		}
		pc_verb_forget_local(nf, &ik.k[i]);
		if (ht)
			pc_verb_forget_local(ht, &ik.k[i]);
	}
	rm_end(uc);
	ST_ADD(uc->wt_invall, 1);
	if (ik.n)
		LM_NOTICE("collection '%s': the tracking had a gap - %d record(s) "
			"written through are dropped here and fetched again from "
			"the upstream when read\n", uc->name, ik.n);
	if (ik.n && uc->rewarm_max > 0)
		rewarm_queue(uc, &ik);         /* or re-fetched in the background */
	/* an eager fleet's peers tracked on: what they hold is current, so it comes back whole
	 * from them, the marks too (T600) */
	if (ik.n && fill) {
		pc_cluster_ask_fill(uc->name, uc->nlen);
		pc_cluster_ask_fill(uc->nf, uc->nflen);
	}
	for (i = 0; i < ik.n; i++)
		free(ik.k[i].s);
	free(ik.k);
	free(ik.mk);
	free(ik.wt);
}

/* the result being re-run on this worker (pc_upstream_drain sets it for the one completion it
 * hands to proto; the gate takes it once) */
__thread struct up_done *wt_cur;
/* the copies that found no room, for the request being re-run (the gate takes them once,
 * as rl_live, until the next gate or the drain) */
__thread struct pcache_relay *rl_cur;
__thread struct pcache_relay *rl_live;

void relay_drop(void)
{
	if (rl_live) {
		rl_live = NULL;
		pcache_ht_set_relay(NULL, NULL);
	}
}

void pc_upstream_drain(int worker)
{
	struct up_wq *w;
	struct up_done buf[32];
	int n, i;

	if (worker < 0 || worker >= wq_n)
		return;
	/* a tracking gap no worker could take when it was seen */
	for (i = 0; i < ncols; i++)
		if (__atomic_load_n(&up_cols[i].inv_all_pending, __ATOMIC_ACQUIRE) &&
		    __atomic_exchange_n(&up_cols[i].inv_all_pending, 0,
		        __ATOMIC_ACQ_REL))
			inv_apply_all(&up_cols[i]);
	w = &wq[worker];
	for (;;) {
		pthread_mutex_lock(&w->mx);
		/* the wake fd fires for the cluster and pub/sub too: most drains find nothing,
		 * and a queue never posted to has no buffer (memcpy from NULL is undefined) */
		if (!w->n) {
			pthread_mutex_unlock(&w->mx);
			return;
		}
		n = w->n < 32 ? w->n : 32;
		memcpy(buf, w->q, (size_t)n * sizeof *buf);
		memmove(w->q, w->q + n, (size_t)(w->n - n) * sizeof *buf);
		w->n -= n;
		pthread_mutex_unlock(&w->mx);
		if (!n)
			return;
		for (i = 0; i < n; i++) {
			if (buf[i].kind == UPD_PULL) {
				if (buf[i].col >= 0 && buf[i].col < ncols) {
					pull_apply(&up_cols[buf[i].col], &buf[i]);
					__atomic_sub_fetch(&up_cols[buf[i].col].drain_inflight,
						1, __ATOMIC_RELAXED);
				}
				free(buf[i].key);
				free(buf[i].val);
				continue;
			}
			if (buf[i].kind == UPD_OWN) {
				if (buf[i].col >= 0 && buf[i].col < ncols)
					own_apply(&up_cols[buf[i].col], buf[i].key,
						buf[i].klen);
				free(buf[i].key);
				continue;
			}
			if (buf[i].kind == UPD_INV || buf[i].kind == UPD_INVALL) {
				if (buf[i].col >= 0 && buf[i].col < ncols) {
					if (buf[i].kind == UPD_INV)
						inv_apply(&up_cols[buf[i].col], buf[i].key,
							buf[i].klen);
					else
						inv_apply_all(&up_cols[buf[i].col]);
				}
				free(buf[i].key);
				continue;
			}
			if (buf[i].kind == UPD_WT) {
				/* the fleet takes Redis's state of the keys first, then the parked
				 * command answers with Redis's reply, handed over in wt_cur */
				if (buf[i].col >= 0 && buf[i].col < ncols)
					wt_apply(&up_cols[buf[i].col], &buf[i]);
				if (buf[i].fwd) {
					/* a peer's forwarded op: the owner holds what Redis holds
					 * now; the asker gets the ack on the cluster thread */
					fa_push(buf[i].fwd, &buf[i]);
				} else {
					wt_cur = &buf[i];
					pc_proto_upstream_complete(buf[i].id, PC_UPV_WT);
					wt_cur = NULL;
				}
				rb_free(buf[i].rb, buf[i].nrb);
				free(buf[i].val);
				continue;
			}
			rl_cur = buf[i].relay;
			pc_proto_upstream_complete(buf[i].id, buf[i].status);
			rl_cur = NULL;
			relay_drop();
			relay_free(buf[i].relay);
		}
	}
}

/* ---- the upstreams' shadow chain, and which upstream fetches --- */

/* the first copy or marker of @k in any upstream's table: 0 found */
static int sh_peek(struct up_col *uc, const str *k, unsigned char *fl,
		unsigned char *mark, unsigned int *exp)
{
	int j;

	for (j = 0; j < srv_n(uc); j++)
		if (pcache_ht_peek(uc->srv[j].shadow, k, fl, mark, exp) == 0)
			return 0;
	return -2;
}

/* @k changed or is the fleet's: no upstream's copy may answer */
void sh_remove(struct up_col *uc, const str *k)
{
	int j;

	rm_begin(uc);
	for (j = 0; j < srv_n(uc); j++)
		pcache_ht_remove(uc->srv[j].shadow, k);
	rm_end(uc);
}

/* what an upstream may do now (PC_UPS_*): SERVE takes fetches, UNKNOWN is not connected yet,
 * FALLBACK a master serving while no replica does, OFF unreachable/wrong role/link down/lagging */
int srv_state(const struct up_srv *s)
{
	const struct up_col *uc = s->uc;
	int role = __atomic_load_n(&s->role, __ATOMIC_RELAXED);
	long long lag = __atomic_load_n(&s->lag_ms, __ATOMIC_RELAXED);

	if (__atomic_load_n(&s->failing, __ATOMIC_RELAXED))
		return PC_UPS_OFF;
	/* a ring of read-throughs (perfcached <-> perfcached, a fleet reading its own VIP) is a fetch
	 * storm: refused unless allowed, and then one hop at most */
	if (__atomic_load_n(&s->is_pc, __ATOMIC_RELAXED) && !uc->allow_pc)
		return PC_UPS_OFF;
	if (__atomic_load_n(&s->is_sentinel, __ATOMIC_RELAXED) ||
	    __atomic_load_n(&s->gone, __ATOMIC_RELAXED))
		return PC_UPS_OFF;
	if (uc->role_req == PC_UP_ROLE_REPLICA) {
		if (role == UPR_UNKNOWN && !__atomic_load_n(&s->checked_ms,
		        __ATOMIC_RELAXED))
			return PC_UPS_UNKNOWN;
		if (role == UPR_MASTER)
			return uc->master_fallback ? PC_UPS_FALLBACK : PC_UPS_OFF;
		if (role != UPR_REPLICA)
			return PC_UPS_OFF;
	} else if (!__atomic_load_n(&s->checked_ms, __ATOMIC_RELAXED))
		return PC_UPS_UNKNOWN;
	if (role == UPR_REPLICA) {
		if (__atomic_load_n(&s->link_down, __ATOMIC_RELAXED))
			return PC_UPS_OFF;
		if (uc->max_lag_ms > 0 && lag > uc->max_lag_ms)
			return PC_UPS_OFF;
	}
	return PC_UPS_SERVE;
}

static long long wall_ms(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_REALTIME, &ts);
	return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* why an upstream is not used (PC_UPS_OFF), "" when it is - /stats, the
 * page and the failover log line */
const char *srv_why(const struct up_srv *s)
{
	int ro = __atomic_load_n(&s->role, __ATOMIC_RELAXED);

	if (srv_state(s) != PC_UPS_OFF)
		return "";
	if (__atomic_load_n(&s->failing, __ATOMIC_RELAXED))
		return "unreachable";
	if (__atomic_load_n(&s->is_pc, __ATOMIC_RELAXED) && !s->uc->allow_pc)
		return "a perfcached: daisy-chaining off";
	if (__atomic_load_n(&s->gone, __ATOMIC_RELAXED))
		return "gone from the topology";
	if (__atomic_load_n(&s->is_sentinel, __ATOMIC_RELAXED))
		return "a sentinel: the topology comes from it";
	if (ro == UPR_MASTER)
		return "a master";
	if (ro != UPR_REPLICA)
		return "not a replica";
	if (__atomic_load_n(&s->link_down, __ATOMIC_RELAXED))
		return "its master link is down";
	return "lagging";
}

/* under uc->mx: in failover order (the primary, then the list), by tier the first that serves,
 * else one not reached yet, else a master the fallback allows; @not left out; -1 none */
static int fo_first(struct up_col *uc, const struct up_srv *not)
{
	static const int tier[3] = { PC_UPS_SERVE, PC_UPS_UNKNOWN,
		PC_UPS_FALLBACK };
	int t, j;

	for (t = 0; t < 3; t++)
		for (j = -1; j < srv_n(uc); j++) {
			int i = j < 0 ? uc->primary : j;

			if (j >= 0 && i == uc->primary)
				continue;
			if (&uc->srv[i] != not && srv_state(&uc->srv[i]) == tier[t])
				return i;
		}
	return -1;
}

/* under uc->mx: @to becomes the active upstream */
static void fo_switch(struct up_col *uc, int to)
{
	int from = uc->active;

	uc->active = to;
	uc->active_since = wall_ms();
	if (from < 0)
		return;
	if (from == uc->primary && to != uc->primary)
		uc->failovers++;
	if (to == uc->primary)
		LM_NOTICE("collection '%s': primary %s is back - it takes over "
			"from %s (serving again for %lld s)\n", uc->name,
			uc->srv[to].addr, uc->srv[from].addr, uc->hold_ms / 1000);
	else
		LM_WARN("collection '%s': failed over from %s to %s - %s is %s\n",
			uc->name, uc->srv[from].addr, uc->srv[to].addr,
			uc->srv[from].addr, srv_why(&uc->srv[from]));
}

/* under uc->mx, on every pick and once a second: the active one stays while it serves (or is
 * not reached yet); a preempting primary takes over only after serving for the hold time */
static void fo_eval(struct up_col *uc)
{
	const struct up_srv *p = &uc->srv[uc->primary];
	long long now = now_ms();
	int a = uc->active, st, best;

	if (srv_state(p) == PC_UPS_SERVE) {
		if (!uc->pri_ok_since)
			uc->pri_ok_since = now;
	} else
		uc->pri_ok_since = 0;
	if (a >= 0 && a != uc->primary && uc->preempt && uc->pri_ok_since &&
	    now - uc->pri_ok_since >= uc->hold_ms) {
		fo_switch(uc, uc->primary);
		return;
	}
	best = fo_first(uc, NULL);
	if (a < 0) {
		if (best >= 0)
			fo_switch(uc, best);
		return;
	}
	st = srv_state(&uc->srv[a]);
	if (st == PC_UPS_SERVE || st == PC_UPS_UNKNOWN)
		return;
	if (st == PC_UPS_FALLBACK && (best < 0 ||
	    srv_state(&uc->srv[best]) != PC_UPS_SERVE))
		return;                        /* the master, while nothing better */
	if (best >= 0 && best != a)
		fo_switch(uc, best);
}

/* under uc->mx: the upstream a fetch goes to - of those that serve, the one with the fewest
 * fetches queued or running; else one not known yet; else an allowed master; @not left out */
struct up_srv *pick(struct up_col *uc, const struct up_srv *not)
{
	return pick_in(uc, not, ~0u);
}

/* in a Redis Cluster, among the servers of the key's shard */
static struct up_srv *pick_key(struct up_col *uc, const char *k, size_t kl,
		const struct up_srv *not)
{
	return pick_in(uc, not, uc->cluster ? cl_key_nodes(uc, k, kl, NULL) : ~0u);
}

/* @allow: the servers it may be (a bit per index) */
struct up_srv *pick_in(struct up_col *uc, const struct up_srv *not,
		uint32_t allow)
{
	static const int order[3] = { PC_UPS_SERVE, PC_UPS_UNKNOWN,
		PC_UPS_FALLBACK };
	int o, j;

	if (uc->mode == PC_UP_MODE_FAILOVER && !uc->cluster) {
		int i;

		fo_eval(uc);
		if (!not)
			return uc->active >= 0 ? &uc->srv[uc->active] : NULL;
		i = fo_first(uc, not);         /* a retry: the next in order */
		return i >= 0 ? &uc->srv[i] : NULL;
	}

	for (o = 0; o < 3; o++) {
		struct up_srv *best = NULL;

		for (j = 0; j < srv_n(uc); j++) {
			struct up_srv *s = &uc->srv[(uc->rr + j) % srv_n(uc)];

			if (s == not || !(allow & (1u << s->idx)) || srv_state(s) != order[o])
				continue;
			if (!best || s->queued + s->busy < best->queued + best->busy)
				best = s;
		}
		if (best) {
			uc->rr = (best->idx + 1) % srv_n(uc);
			return best;
		}
	}
	return NULL;
}

/* is @s's tracking up (or tracking off for the collection): a copy fetched there now is tracked */
static int srv_tracked(const struct up_srv *s)
{
	/* inv_ready, not inv_id: the id is published before tracking_moved() flushes the
	 * shadow, so a copy routed here in that instant would be flushed and never queued again */
	return !s->uc->tracking || __atomic_load_n(&s->inv_ready, __ATOMIC_ACQUIRE);
}

/* the re-warm's pick: pick()'s order among the servers whose tracking is up; NULL while none is */
struct up_srv *pick_rw(struct up_col *uc, uint32_t allow)
{
	static const int order[3] = { PC_UPS_SERVE, PC_UPS_UNKNOWN,
		PC_UPS_FALLBACK };
	int o, j;

	if (uc->mode == PC_UP_MODE_FAILOVER && !uc->cluster) {
		struct up_srv *s = pick(uc, NULL);

		return s && srv_tracked(s) ? s : NULL;
	}
	for (o = 0; o < 3; o++) {
		struct up_srv *best = NULL;

		for (j = 0; j < srv_n(uc); j++) {
			struct up_srv *s = &uc->srv[(uc->rr + j) % srv_n(uc)];

			if (!(allow & (1u << s->idx)) || srv_state(s) != order[o] ||
			    !srv_tracked(s))
				continue;
			if (!best || s->queued + s->busy < best->queued + best->busy)
				best = s;
		}
		if (best) {
			uc->rr = (best->idx + 1) % srv_n(uc);
			return best;
		}
	}
	return NULL;
}

/* under uc->mx: @e onto @s's queue */
static void enqueue(struct up_srv *s, struct up_key *e)
{
	e->qnext = NULL;
	if (s->qtail)
		s->qtail->qnext = e;
	else
		s->qhead = e;
	s->qtail = e;
	s->queued++;
	pthread_cond_signal(&s->cv);
}

/* the master among the listed upstreams, when its ROLE says so and it is reachable;
 * NULL else.  Under uc->mx */
static struct up_srv *master_srv(struct up_col *uc, const char *k, size_t kl)
{
	int j, m = -1;

	if (uc->cluster)                   /* the master of the key's shard */
		cl_key_nodes(uc, k, kl, &m);
	for (j = 0; j < srv_n(uc); j++) {
		struct up_srv *s = &uc->srv[j];

		if (uc->cluster && j != m)
			continue;

		if (__atomic_load_n(&s->role, __ATOMIC_RELAXED) == UPR_MASTER &&
		    !__atomic_load_n(&s->failing, __ATOMIC_RELAXED) &&
		    !__atomic_load_n(&s->gone, __ATOMIC_RELAXED) &&
		    !(__atomic_load_n(&s->is_pc, __ATOMIC_RELAXED) && !uc->allow_pc))
			return s;
	}
	return NULL;
}

#define UP_IFH 4096                    /* the in-flight table's buckets */

/* @k's bucket in the in-flight table, uc->mx held; NULL the table cannot be made */
static struct up_key **if_bucket(struct up_col *uc, const char *k, size_t kl)
{
	if (!uc->inflight && !(uc->inflight = calloc(UP_IFH, sizeof *uc->inflight)))
		return NULL;
	return &uc->inflight[echo_hash(k, kl) & (UP_IFH - 1)];
}

/* join @k's single-flight entry (or start one and queue it), uc->mx held; @r the waiting
 * request (NULL: none); @own: the fetch also decides ownership (own_apply on @own_worker) */
int join_key(struct up_col *uc, const char *k, size_t kl,
		struct up_req *r, int own, int own_worker, int full)
{
	struct up_key *e, **b = if_bucket(uc, k, kl);
	struct up_wait *w = NULL;

	if (!b || (r && !(w = malloc(sizeof *w))))
		return -1;
	for (e = *b; e; e = e->next)
		if (e->klen == kl && !memcmp(e->key, k, kl))
			break;
	if (e) {
		ST_ADD(uc->joined, 1);
	} else {
		e = malloc(sizeof *e + kl);
		if (!e) {
			free(w);
			return -1;
		}
		e->klen = kl;
		memcpy(e->key, k, kl);
		e->waiters = NULL;
		e->own = 0;
		e->own_worker = -1;
		e->full = 0;
		e->fetched = 0;
		e->tried = 0;
		e->inv = 0;
		e->rounds = 0;
		e->unkept = NULL;
		e->rw = uc->rw_dispatch;
		e->bgown = !r && own && !full;
		__atomic_add_fetch(&uc->own_bg, e->bgown, __ATOMIC_RELAXED);
		e->next = *b;
		*b = e;
		{
			/* none serving: the first takes it, and fails it fast.  In the echo window
			 * of this node's own write the key goes to the master, which has the write */
			struct up_srv *s = NULL;
			uint32_t allow = uc->cluster ? cl_key_nodes(uc, k, kl, NULL) : ~0u;

			e->ask = e->redirs = 0;
			if (echo_hit(uc, k, kl) &&
			    (s = master_srv(uc, k, kl)) != NULL)
				ST_ADD(uc->wt_echo_master, 1);
			else if (!uc->rw_dispatch || !(s = pick_rw(uc, allow)))
				s = pick_in(uc, NULL, allow);
			enqueue(s ? s : &uc->srv[0], e);
		}
	}
	if (own && !e->own) {
		e->own = 1;
		e->own_worker = own_worker;
	}
	if (full)
		e->full = 1;
	if (r) {
		w->r = r;
		w->next = e->waiters;
		e->waiters = w;
		r->left++;
	}
	return 0;
}

/* ---- ownership: the companion's no-fall entries ------------------------ */

/* has this fleet written or deleted @k (a no-fall entry)?  On a worker; the companion is resolved
 * by name each time, so a resize of it is never a stale pointer */
int nofall_has(struct up_col *uc, const str *k)
{
	pcache_htable_t *nf = pc_store_find(uc->nf, uc->nflen);

	return nf && pcache_ht_probe_main(nf, k, NULL) == 0;
}

/* the shadow's gate (pcache_ht_set_shadow_gate): a fetched copy answers
 * only while the fleet has not taken the key over */
static int shadow_ok(void *ctx, const str *k)
{
	return !nofall_has(ctx, k);
}

/* this fleet owns @k from here on, until the upstream's copy would expire (@exp absolute ticks,
 * 0 none); the shadow's copy goes.  A worker only: it is a logged, replicated write */
int nofall_put_m(struct up_col *uc, const str *k, unsigned int exp,
		const char *m)
{
	pcache_htable_t *nf = pc_store_find(uc->nf, uc->nflen);

	sh_remove(uc, k);
	if (!nf)
		return -1;
	if (pc_verb_store_local(nf, k, m, 1, exp, 0) != 0)
		return -1;
	ST_ADD(uc->nofall_written, 1);
	return 0;
}

/* who left the entry: "1" the fleet took the key over (Redis may not have it); "t"/"g" a write-through
 * read-back found a value / found it gone, so an invalidation or a gap may drop it */
int nofall_put(struct up_col *uc, const str *k, unsigned int exp)
{
	return nofall_put_m(uc, k, exp, "1");
}

/* PROMOTE: the shadow's copy of @k becomes a logged, replicated record before a command changes it,
 * and the key is the fleet's from here; 0 done, -1 not (the copy went, or no memory) */
int promote(struct up_col *uc, pcache_htable_t *ht, const str *k)
{
	str v;
	unsigned int exp = 0;
	unsigned char fl = 0;
	int rc, j;

	v.s = NULL;
	v.len = 0;
	for (j = 0; j < srv_n(uc); j++)                 /* the chain */
		if (pcache_ht_fetch_full(uc->srv[j].shadow, k, &v, &exp, &fl,
		        NULL) == 0)
			break;
	if (j == srv_n(uc))
		return -1;
	if (fl & PCACHE_F_UPMARK) {
		pkg_free(v.s);
		return -1;
	}
	rc = pc_verb_store_local(ht, k, v.s, (size_t)v.len, exp, fl);
	pkg_free(v.s);
	if (rc != 0)
		return -1;
	ST_ADD(uc->promoted, 1);
	nofall_put(uc, k, exp);
	return 0;
}

/* this re-run's relay of @k, NULL none */
const struct pcache_relay *relay_of(const str *k)
{
	const struct pcache_relay *r;

	for (r = rl_live; r; r = r->next)
		if (r->key.len == k->len && !memcmp(r->key.s, k->s, (size_t)k->len))
			return r;
	return NULL;
}

/* promote() from the copy that found no room (the relay): 0 taken over, 1 none relayed for @k,
 * -1 not stored either */
int relay_promote(struct up_col *uc, pcache_htable_t *ht, const str *k)
{
	const struct pcache_relay *r = relay_of(k);

	if (!r)
		return 1;
	if ((r->fl & PCACHE_F_UPMARK) || pc_verb_store_local(ht, k, r->val.s,
	        (size_t)r->val.len, r->exp, r->fl) != 0)
		return -1;
	ST_ADD(uc->promoted, 1);
	nofall_put(uc, k, r->exp);
	return 0;
}

/* an ownership check is back (a worker, before the request it rode with
 * runs again): if the upstream has the key, the fleet owns it now */
static void own_apply(struct up_col *uc, const char *kp, size_t kl)
{
	unsigned char fl = 0, mark = 0;
	unsigned int exp = 0;
	str k;

	k.s = (char *)kp;
	k.len = (int)kl;
	if (sh_peek(uc, &k, &fl, &mark, &exp) != 0)
		return;                        /* nothing came back (an error) */
	if ((fl & PCACHE_F_UPMARK) && mark == PCACHE_UPMARK_ABSENT)
		return;                        /* not upstream: nothing to own */
	ST_ADD(uc->own_found, 1);
	nofall_put(uc, &k, (fl & PCACHE_F_UPMARK) ? 0 : exp);
}

/* the drain sweep read a key (a worker): the fleet takes it over, as a promotion does, unless it
 * already holds, wrote or deleted it - the fleet's version wins */
static void pull_apply(struct up_col *uc, const struct up_done *d)
{
	pcache_htable_t *ht = pc_store_find(uc->name, uc->nlen);
	str k;

	k.s = d->key;
	k.len = (int)d->klen;
	if (!ht)
		return;
	if (d->exp && d->exp <= get_ticks()) {
		ST_ADD(uc->dr_absent, 1);      /* expired on the way */
		return;
	}
	if (pcache_ht_probe_main(ht, &k, NULL) == 0 ||
	    (nofall_has(uc, &k) && !nofall_bare_t(uc, &k))) {
		ST_ADD(uc->dr_owned, 1);
		return;
	}
	if (pc_verb_store_local(ht, &k, d->val, d->vlen, d->exp, d->fl) != 0) {
		ST_ADD(uc->dr_errors, 1);
		return;
	}
	nofall_put(uc, &k, d->exp);
	ST_ADD(uc->dr_pulled, 1);
}

/* deletes and expiries: a LOCAL key whose ownership was never decided asks the upstream first,
 * else it would read through to the upstream's copy the moment it is gone here */
int deletes_key(const char *c, size_t cl)
{
	return name_is(c, cl, "DEL") || name_is(c, cl, "UNLINK") ||
		name_is(c, cl, "DELEX") || name_is(c, cl, "HDEL") ||
		name_is(c, cl, "JSON.DEL") || name_is(c, cl, "EXPIRE") ||
		name_is(c, cl, "PEXPIRE") || name_is(c, cl, "EXPIREAT") ||
		name_is(c, cl, "PEXPIREAT");
}

/* ---- a connection's tracking: the shadow flushes and the pushes ---------
 * (the RESP client itself - connect, send, read, ROLE - is upconn.c) */

static int rm_cb(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *ctx)
{
	(void)val;
	(void)mt;
	pcache_ht_remove(ctx, key);
	return 0;
}

/* everything an upstream's shadow holds goes (that upstream's copies, no other's): an invalidation
 * from it may have been missed - the next read fetches afresh */
void flush_shadow(struct up_srv *s)
{
	rm_begin(s->uc);
	pcache_ht_iter_meta(s->shadow, rm_cb, s->shadow);
	rm_end(s->uc);
	ST_ADD(s->uc->flushes, 1);
	ST_ADD(s->flushes, 1);
}

/* the names of a shadow's value copies (its marks left out) */
struct name_list {
	str *k;
	int n, cap;
};

static int name_collect(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *ctx)
{
	struct name_list *nl = ctx;

	(void)val;
	if (mt && (mt->rflags & PCACHE_F_UPMARK))
		return 0;
	if (nl->n == nl->cap) {
		int nc = nl->cap ? nl->cap * 2 : 256;
		str *nk = realloc(nl->k, (size_t)nc * sizeof *nk);

		if (!nk)
			return 0;
		nl->k = nk;
		nl->cap = nc;
	}
	nl->k[nl->n].s = malloc((size_t)key->len ? (size_t)key->len : 1);
	if (!nl->k[nl->n].s)
		return 0;
	memcpy(nl->k[nl->n].s, key->s, (size_t)key->len);
	nl->k[nl->n].len = key->len;
	nl->n++;
	return 0;
}

/* an upstream's invalidation connection changed: its fetch connections re-arm, and what was fetched
 * may have missed an invalidation; on a through collection the flushed copies are re-warmed */
static void tracking_moved(struct up_srv *s)
{
	struct up_col *uc = s->uc;
	struct name_list nl = { NULL, 0, 0 };
	int i, q = 0;

	__atomic_add_fetch(&s->inv_gen, 1, __ATOMIC_ACQ_REL);
	if (uc->through && uc->rewarm_max > 0)
		pcache_ht_iter_meta(s->shadow, name_collect, &nl);
	flush_shadow(s);
	if (nl.n) {
		pthread_mutex_lock(&uc->mx);
		for (i = 0; i < nl.n; i++)
			q += rewarm_add_locked(uc, nl.k[i].s, (size_t)nl.k[i].len);
		pthread_mutex_unlock(&uc->mx);
		LM_NOTICE("collection '%s': the tracking of %s changed - its %d "
			"copy(ies) are dropped and %d re-warmed in the background\n",
			uc->name, s->addr, nl.n, q);
	}
	for (i = 0; i < nl.n; i++)
		free(nl.k[i].s);
	free(nl.k);
	if (uc->through)
		inv_post_all(uc);              /* the records written through may have missed one too */
}

/* an invalidation of @k (all keys: @k NULL) while a fetch of it is in flight: the fetch may have read
 * the older value and land after this push, so the entry is marked and its copy refetched (conn_main) */
static void inflight_inv(struct up_col *uc, const char *k, size_t kl)
{
	struct up_key *e;
	int i;

	pthread_mutex_lock(&uc->mx);
	for (i = 0; uc->inflight && i < UP_IFH; i++) {
		/* one key: its bucket alone; every key: each bucket */
		e = k ? uc->inflight[echo_hash(k, kl) & (UP_IFH - 1)] : uc->inflight[i];
		for (; e; e = e->next)
			if (!k || (e->klen == kl && !memcmp(e->key, k, kl))) {
				if (!e->inv)
					ST_ADD(uc->inv_inflight, 1);
				e->inv = 1;
			}
		if (k)
			break;
	}
	pthread_mutex_unlock(&uc->mx);
}

/* push messages (RESP3 '>') between replies: "invalidate" drops the keys (null: everything, a
 * FLUSHALL); "tracking-redir-broken" on a fetch connection makes it re-arm */
void on_push(struct uconn *c, struct rv *v)
{
	struct up_col *uc = c->uc;
	const struct rv *n;

	if (v->nel < 1 || !v->el[0].s)
		return;
	n = &v->el[0];
	if (n->len == 10 && !memcmp(n->s, "invalidate", 10)) {
		const struct rv *ks = v->nel > 1 ? &v->el[1] : NULL;
		int i;

		if (!ks || ks->t == '_') {
			flush_shadow(c->s);        /* a FLUSHALL: each says it */
			inflight_inv(uc, NULL, 0);
			if (uc->through)
				inv_post_all(uc);
			return;
		}
		for (i = 0; i < ks->nel; i++) {
			str k;

			if (!ks->el[i].s)
				continue;
			k.s = ks->el[i].s;
			k.len = (int)ks->el[i].len;
			/* changed upstream: a copy from any of them is stale; each tracking
			 * connection says so for its own */
			sh_remove(uc, &k);
			inflight_inv(uc, k.s, (size_t)k.len);
			if (uc->through)
				inv_post(uc, k.s, (size_t)k.len);
			ST_ADD(uc->invalidations, 1);
			ST_ADD(c->s->invalidations, 1);
		}
		return;
	}
	if (n->len == 21 && !memcmp(n->s, "tracking-redir-broken", 21))
		c->gen = (unsigned int)-1;     /* re-arm before the next fetch */
}

/* ---- one fetch --------------------------------------------------------- */

/* a DURATION (ms) as an expiry tick - the negative cache, a cover window:
 * rounded up, a second at least */
unsigned int ttl_ticks(long long ms)
{
	long long s = (ms + 999) / 1000;

	if (s < 1)
		s = 1;
	if (s > 0x7fffffffLL)
		s = 0x7fffffffLL;
	return get_ticks() + (unsigned int)s;
}

/* an upstream KEY's time left (PTTL, ms) as its copy's expiry tick: the last tick boundary at or
 * before the key's deadline, so the copy never outlives the key (ttl_ticks would round up) */
unsigned int pttl_ticks(long long ms)
{
	unsigned int e = compat_ticks_deadline(ms);

	return e ? e : 1;                  /* 0 is "never" */
}

static void put_mark(struct up_srv *s, const str *k, char mark)
{
	struct up_col *uc = s->uc;
	str v;
	char b = mark;

	if (uc->neg_ms <= 0 && mark == PCACHE_UPMARK_ABSENT)
		return;                        /* not remembered at all */
	v.s = &b;
	v.len = 1;
	pcache_ht_store_ex(s->shadow, k, &v,
		ttl_ticks(uc->neg_ms > 0 ? uc->neg_ms : 1000), PCACHE_F_UPMARK);
}

/* a copy no invalidation can reach (this fetch untracked, or the tracking moved while it ran)
 * lives no longer than upstream_negative_ms: stale for at most that */
__thread int fill_capped;
__thread int fill_gen_set;      /* fill_gen is this fetch's generation */
static __thread unsigned int fill_gen;

/* capped: untracked, or the server's tracking moved (or it left the topology) while out */
static int fill_cap_now(struct up_srv *s)
{
	return fill_capped || (fill_gen_set && s->uc->tracking &&
		fill_gen != __atomic_load_n(&s->inv_gen, __ATOMIC_ACQUIRE));
}

/* the fill found no room: the copy goes to the commands waiting for it instead (one per fetch:
 * a refetch replaces it) */
static void keep_unkept(struct up_key *e, const str *k, const str *v,
		unsigned int exp, unsigned char fl)
{
	relay_free(e->unkept);
	e->unkept = relay_new(k, v, exp, fl, pc_lamport_tick());
}

/* the upstream has @k (TYPE said @tfl's type), its value not read; it lives as a copy would
 * (the upstream's expiry, invalidations, the untracked cap) */
static void put_present(struct up_srv *s, struct up_key *e, const str *k,
		unsigned char tfl, unsigned int exp)
{
	struct up_col *uc = s->uc;
	char b[2] = { PCACHE_UPMARK_PRESENT, (char)tfl };
	str v;

	if (fill_cap_now(s)) {
		unsigned int cap = ttl_ticks(uc->neg_ms > 0 ? uc->neg_ms : 1000);

		if (!exp || exp > cap)
			exp = cap;
		ST_ADD(uc->untracked, 1);
	}
	v.s = b;
	v.len = 2;
	if (pcache_ht_store_ex(s->shadow, k, &v, exp, PCACHE_F_UPMARK) == 0)
		ST_ADD(uc->fill_present, 1);
	else {
		ST_ADD(uc->fill_failed, 1);
		keep_unkept(e, k, &v, exp, PCACHE_F_UPMARK);
	}
}

#define UPF_FINAL   1                  /* what any waiter needs is stored */
#define UPF_PRESENT 2                  /* only a PRESENT marker */

/* a fetched value into the shadow: over the cell ceiling it becomes a marker (not fetched again);
 * an arena with no room stores nothing and the value is relayed to the waiters */
static void store_fill(struct up_srv *s, struct up_key *e, const str *k,
		const str *v, unsigned int exp, unsigned char fl,
		unsigned long long *ok_ctr)
{
	struct up_col *uc = s->uc;
	int rc;

	if (fill_cap_now(s)) {
		unsigned int cap = ttl_ticks(uc->neg_ms > 0 ? uc->neg_ms : 1000);

		if (!exp || exp > cap)
			exp = cap;
		ST_ADD(uc->untracked, 1);
	}
	rc = pcache_ht_store_ex(s->shadow, k, v, exp, fl);

	if (rc == 0)
		ST_ADD(*ok_ctr, 1);
	else if (rc == -2) {
		ST_ADD(uc->fill_failed, 1);
		keep_unkept(e, k, v, exp, fl);
	} else {
		put_mark(s, k, PCACHE_UPMARK_TOOBIG);
		ST_ADD(uc->toobig, 1);
	}
}

/* a HGETALL reply as a hash record (hashrec.h); <0 too big / malformed */
long hash_record(const struct rv *v, unsigned char **out)
{
	size_t n = 8, i;
	int pairs = v->nel / 2, k;
	unsigned char *r, *p;

	if (v->nel % 2 || pairs < 1)
		return -1;
	for (k = 0; k < v->nel; k++) {
		const struct rv *e = &v->el[k];

		if (!e->s && e->t != '+' && e->t != '$')
			return -1;
		if (k % 2 == 0 && (e->len == 0 || e->len > PC_HR_FIELD_MAX))
			return -2;
		n += e->len + (k % 2 == 0 ? 6 : 0);
	}
	if (n > PC_HR_MAX)
		return -2;
	r = malloc(n);
	if (!r)
		return -1;
	r[0] = 1; r[1] = 0; r[2] = 0; r[3] = 0;
	r[4] = (unsigned char)pairs;
	r[5] = (unsigned char)(pairs >> 8);
	r[6] = (unsigned char)(pairs >> 16);
	r[7] = (unsigned char)(pairs >> 24);
	p = r + 8;
	for (k = 0; k < v->nel; k += 2) {
		const struct rv *f = &v->el[k], *val = &v->el[k + 1];

		p[0] = (unsigned char)f->len;
		p[1] = (unsigned char)(f->len >> 8);
		p[2] = (unsigned char)val->len;
		p[3] = (unsigned char)(val->len >> 8);
		p[4] = (unsigned char)(val->len >> 16);
		p[5] = (unsigned char)(val->len >> 24);
		p += 6;
		for (i = 0; i < f->len; i++)
			p[i] = (unsigned char)f->s[i];
		p += f->len;
		for (i = 0; i < val->len; i++)
			p[i] = (unsigned char)val->s[i];
		p += val->len;
	}
	if (!pc_hr_valid(r, n, NULL)) {
		free(r);
		return -1;
	}
	*out = r;
	return (long)n;
}

/* an -ASK sent the key here: each of its commands goes after ASKING, whose +OK is read past */
static int send_ask(struct uconn *c, long long dl, int ask, int argc,
		const char *const *av, const size_t *al)
{
	static const char *const as[1] = { "ASKING" };
	static const size_t asl[1] = { 6 };

	if (ask && send_cmd(c, dl, 1, as, asl) != 0)
		return -1;
	return send_cmd(c, dl, argc, av, al);
}

static int read_ask(struct uconn *c, struct rv *v, long long dl, int ask)
{
	int rc;

	if (ask) {
		if ((rc = read_reply(c, v, dl)) != 0)
			return rc;
		rv_free(v);
		memset(v, 0, sizeof *v);
	}
	return read_reply(c, v, dl);
}

/* a Redis Cluster's answer for a key not here: 1 -MOVED or -ASK (the target in @e; an empty host
 * is @cur's), 2 -TRYAGAIN, -CLUSTERDOWN or an unparsable redirect, 0 neither */
static int cluster_err(const struct rv *v, struct up_key *e, const char *cur)
{
	char t[160], *sp, *col;
	int ask;

	if (v->t != '-' || !v->s)
		return 0;
	snprintf(t, sizeof t, "%.*s", (int)(v->len < sizeof t - 1 ? v->len : sizeof t - 1),
		v->s);
	if (!strncmp(t, "TRYAGAIN", 8) || !strncmp(t, "CLUSTERDOWN", 11))
		return 2;
	ask = !strncmp(t, "ASK ", 4);
	if (!ask && strncmp(t, "MOVED ", 6))
		return 0;
	sp = strchr(t + (ask ? 4 : 6), ' ');
	col = sp ? strrchr(sp + 1, ':') : NULL;
	if (!col || (size_t)(col - sp - 1) >= sizeof e->rhost || atoi(col + 1) <= 0 ||
	    atoi(col + 1) > 65535 || (col == sp + 1 && strlen(cur) >= sizeof e->rhost))
		return 2;
	*col = 0;
	snprintf(e->rhost, sizeof e->rhost, "%.63s", col == sp + 1 ? cur : sp + 1);
	e->rport = atoi(col + 1);
	e->ask = ask;
	return 1;
}

/* an error reply other than WRONGTYPE (-LOADING, -BUSY, -NOAUTH ...): the upstream refused */
int up_refused(const struct rv *v)
{
	return (v->t == '-' || v->t == '!') &&
		!(v->s && v->len >= 9 && !strncmp(v->s, "WRONGTYPE", 9));
}

/* fetch @k into the shadow: 0 ok (a value or a marker stored), -1 the connection failed,
 * -2 timed out, -5 redirected (the target in @e), -6 the upstream cannot answer now (TRYAGAIN,
 * CLUSTERDOWN, an error reply) */
int fetch(struct uconn *c, struct up_key *e)
{
	const char *kp = e->key;
	size_t kl = e->klen;
	struct up_col *uc = c->uc;
	struct up_srv *s = c->s;
	long long t0 = now_ms(), dl = t0 + uc->timeout_ms;
	struct rv ty, tt, gv;
	str k, v;
	int rc, ce, ask = e->ask;              /* kept for a refetch here; a retry elsewhere clears it */
	unsigned int exp;
	char tname[32];
	size_t tn;

	k.s = (char *)kp;
	k.len = (int)kl;
	memset(&ty, 0, sizeof ty);
	memset(&tt, 0, sizeof tt);
	memset(&gv, 0, sizeof gv);
	e->fetched = UPF_FINAL;
	relay_free(e->unkept);             /* an earlier round's */
	e->unkept = NULL;
	/* tracking moved since this connection armed it: re-arm (a quiet
	 * close - the gap was already flushed) */
	if (c->fd >= 0 && uc->tracking && c->gen !=
	    __atomic_load_n(&s->inv_gen, __ATOMIC_ACQUIRE)) {
		c->tracked = 0;
		uc_close(c);
	}
	if (c->fd >= 0 && c->incarn != __atomic_load_n(&s->incarn, __ATOMIC_ACQUIRE))
		uc_close(c);                   /* dialled another address */
	if (c->fd < 0 && uc_connect(c, dl) != 0)
		return -1;
	{
		unsigned int g0 = __atomic_load_n(&s->inv_gen, __ATOMIC_ACQUIRE);

		fill_capped = uc->tracking && (!c->tracked || g0 != c->gen);
		fill_gen = g0;
		fill_gen_set = 1;
	}
	{
		/* one round trip for the common case: TYPE, PTTL and GET
		 * pipelined (GET on a hash is a WRONGTYPE reply, unused) */
		const char *a1[2] = { "TYPE", kp }, *a2[2] = { "PTTL", kp },
			*a3[2] = { "GET", kp };
		size_t l1[2] = { 4, kl }, l2[2] = { 4, kl }, l3[2] = { 3, kl };

		if (send_ask(c, dl, ask, 2, a1, l1) != 0 ||
		    send_ask(c, dl, ask, 2, a2, l2) != 0 ||
		    send_ask(c, dl, ask, 2, a3, l3) != 0)
			goto io;
	}
	if ((rc = read_ask(c, &ty, dl, ask)) != 0)
		goto io_rc;
	/* not here, or not now.  A redirect is followed in a cluster only: a perfcached door with
	 * resp_redirect = moved names a node that is no upstream of this one */
	if ((ce = cluster_err(&ty, e, s->host)) == 1 &&
	    !__atomic_load_n(&uc->cluster, __ATOMIC_ACQUIRE)) {
		ce = 2;
		e->ask = ask;
	}
	if (!ce && up_refused(&ty))
		ce = 2;
	if (ce) {
		rv_free(&ty);
		if ((rc = read_ask(c, &tt, dl, ask)) != 0)
			goto io_rc;
		rv_free(&tt);
		if ((rc = read_ask(c, &gv, dl, ask)) != 0)
			goto io_rc;
		rv_free(&gv);
		return ce == 1 ? -5 : -6;
	}
	/* the TYPE text NOW: a reply's strings point into the read buffer,
	 * which the next read may reset or move */
	tn = ty.t == '+' && ty.len < sizeof tname ? ty.len : 0;
	memcpy(tname, ty.s ? ty.s : "", tn);
	tname[tn] = 0;
	rv_free(&ty);
	if ((rc = read_ask(c, &tt, dl, ask)) != 0)
		goto io_rc;
	if ((rc = read_ask(c, &gv, dl, ask)) != 0)
		goto io_rc;
	if (up_refused(&tt) || up_refused(&gv)) {
		rv_free(&tt);
		rv_free(&gv);
		return -6;
	}

	exp = tt.t == ':' && tt.n >= 0 ? pttl_ticks(tt.n) : 0;
	if (tt.t == ':' && tt.n == -2) {
		rv_free(&tt);
		put_mark(s, &k, PCACHE_UPMARK_ABSENT);  /* gone meanwhile */
		ST_ADD(uc->absent, 1);
		rv_free(&gv);
		goto done;
	}
	rv_free(&tt);                      /* an integer; an upstream may send anything */

	if (!strcmp(tname, "none")) {
		put_mark(s, &k, PCACHE_UPMARK_ABSENT);
		ST_ADD(uc->absent, 1);
		rv_free(&gv);
		goto done;
	}
	if (!strcmp(tname, "string")) {
		if (gv.t != '$' && gv.t != '+') {
			/* it changed type between TYPE and GET */
			rv_free(&gv);
			put_mark(s, &k, PCACHE_UPMARK_ABSENT);
			ST_ADD(uc->absent, 1);
			goto done;
		}
		v.s = gv.s;
		v.len = (int)gv.len;
		store_fill(s, e, &k, &v, exp, 0, &uc->fill_string);
		rv_free(&gv);
		goto done;
	}
	rv_free(&gv);
	/* a hash or a document nobody waiting needs the value of (EXISTS, TTL, TYPE, an ownership
	 * check): TYPE and PTTL are the answer - no second round trip, no value stored */
	if ((!strcmp(tname, "hash") || !strcmp(tname, "ReJSON-RL")) &&
	    !__atomic_load_n(&e->full, __ATOMIC_ACQUIRE)) {
		put_present(s, e, &k, !strcmp(tname, "hash") ? PCACHE_F_HASH
			: PCACHE_F_JSON, exp);
		e->fetched = UPF_PRESENT;
		goto done;
	}
	if (!strcmp(tname, "hash")) {
		const char *a[2] = { "HGETALL", kp };
		size_t l[2] = { 7, kl };
		unsigned char *rec = NULL;
		long n;

		if (send_ask(c, dl, ask, 2, a, l) != 0)
			goto io;
		if ((rc = read_ask(c, &gv, dl, ask)) != 0)
			goto io_rc;
		if (up_refused(&gv)) {
			rv_free(&gv);
			return -6;
		}
		if (gv.t != '%' && gv.t != '*') {
			rv_free(&gv);
			put_mark(s, &k, PCACHE_UPMARK_ABSENT);
			ST_ADD(uc->absent, 1);
			goto done;
		}
		if (gv.nel == 0) {
			rv_free(&gv);
			put_mark(s, &k, PCACHE_UPMARK_ABSENT);
			ST_ADD(uc->absent, 1);
			goto done;
		}
		n = hash_record(&gv, &rec);
		rv_free(&gv);
		if (n < 0) {
			put_mark(s, &k, PCACHE_UPMARK_TOOBIG);
			ST_ADD(uc->toobig, 1);
			goto done;
		}
		v.s = (char *)rec;
		v.len = (int)n;
		store_fill(s, e, &k, &v, exp, PCACHE_F_HASH, &uc->fill_hash);
		free(rec);
		goto done;
	}
	if (!strcmp(tname, "ReJSON-RL")) {
		const char *a[2] = { "JSON.GET", kp };
		size_t l[2] = { 8, kl };

		if (send_ask(c, dl, ask, 2, a, l) != 0)
			goto io;
		if ((rc = read_ask(c, &gv, dl, ask)) != 0)
			goto io_rc;
		if (up_refused(&gv)) {
			rv_free(&gv);
			return -6;
		}
		if (gv.t != '$') {
			rv_free(&gv);
			put_mark(s, &k, PCACHE_UPMARK_ABSENT);
			ST_ADD(uc->absent, 1);
			goto done;
		}
		v.s = gv.s;
		v.len = (int)gv.len;
		store_fill(s, e, &k, &v, exp, PCACHE_F_JSON, &uc->fill_json);
		rv_free(&gv);
		goto done;
	}
	/* list, set, zset, stream, a module type: not held here */
	put_mark(s, &k, PCACHE_UPMARK_WRONGTYPE);
	ST_ADD(uc->wrongtype, 1);
done:
	ST_ADD(uc->lat_us_sum, (unsigned long long)(now_ms() - t0) * 1000);
	ST_ADD(uc->lat_n, 1);
	ST_ADD(s->lat_us_sum, (unsigned long long)(now_ms() - t0) * 1000);
	ST_ADD(s->lat_n, 1);
	return 0;
io:
	rc = -1;
io_rc:
	rv_free(&tt);
	uc_close(c);
	if (rc == -3) {
		/* a value larger than any record: marked so it is not read
		 * again, the connection dropped (it stopped mid-value) */
		put_mark(s, &k, PCACHE_UPMARK_TOOBIG);
		ST_ADD(uc->toobig, 1);
		return 0;
	}
	return rc;
}

/* ---- the connection threads ------------------------------------------- */

/* finish @e: count every waiting request down, post the ones done (@held: uc->mx already held) */
static void finish(struct up_col *uc, struct up_key *e, int status, int held)
{
	struct up_wait *w, *wn;
	struct up_key **pp;

	if (!held)
		pthread_mutex_lock(&uc->mx);
	pp = uc->inflight ? &uc->inflight[echo_hash(e->key, e->klen) & (UP_IFH - 1)] : NULL;
	for (; pp && *pp && *pp != e; pp = &(*pp)->next)
		;
	if (pp && *pp)
		*pp = e->next;
	__atomic_sub_fetch(&uc->own_bg, e->bgown, __ATOMIC_RELAXED);
	if (e->own && status == PC_UPV_OK) {
		/* first, on the worker that asked: the request it rode with
		 * (if any) runs again AFTER the no-fall entry exists */
		struct up_done d;

		memset(&d, 0, sizeof d);
		d.kind = UPD_OWN;
		d.col = uc->idx;
		d.key = malloc(e->klen ? e->klen : 1);
		d.klen = e->klen;
		if (d.key) {
			memcpy(d.key, e->key, e->klen);
			post_done(e->own_worker, &d);
		}
	}
	for (w = e->waiters; w; w = wn) {
		struct up_req *r = w->r;

		wn = w->next;
		if (status != PC_UPV_OK)
			r->status = status;
		else if (e->unkept) {
			/* each waiter its own, freed with its completion */
			struct pcache_relay *c = relay_share(e->unkept);

			if (c) {
				c->next = r->relay;
				r->relay = c;
			}
		}
		if (--r->left == 0) {
			if (r->pull && r->status == PC_UPV_ERROR &&
			    uc->on_error == PC_UP_ON_ERROR_ERROR) {
				/* not answered: the asker reads its timeout as the upstream error;
				 * under on_error = miss the store's answer (absent) goes at once */
				relay_free(r->relay);
				free(r->pull);
			} else if (r->pull) {
				r->pull->relay = r->relay;
				pa_push(r->pull);  /* the cluster thread answers */
			} else
				post(r->worker, r->id, r->status, r->relay);
			free(r);
		}
		free(w);
	}
	pthread_mutex_unlock(&uc->mx);
	relay_free(e->unkept);
	free(e);
}

/* upstream_prefixes as BCAST PREFIXes: "abc*" is PREFIX abc, an exact key its own (inv_apply
 * filters); "*" or any other glob means every key.  Returns how many set in @pv/@pl, 0 every key */
static int bcast_prefixes(const struct up_col *uc, const char **pv, size_t *pl,
		int max)
{
	int i, n = 0;

	for (i = 0; i < uc->npat && n < max; i++) {
		const char *p = uc->pat[i];
		size_t l = (size_t)uc->patlen[i], m;

		for (m = 0; m < l; m++)
			if (p[m] == '*' || p[m] == '?' || p[m] == '[' || p[m] == '\\')
				break;
		if (m == l) {                  /* an exact key */
			pv[n] = p;
			pl[n++] = l;
			continue;
		}
		if (m == 0 || m != l - 1 || p[m] != '*')
			return 0;                  /* "*", or a glob a prefix cannot say */
		pv[n] = p;
		pl[n++] = m;
	}
	return i < uc->npat ? 0 : n;
}

static void inv_down(struct up_srv *s, struct uconn *c);

/* this connection hears every change Redis makes under the collection's prefixes, not only
 * the keys fetched through it */
static void bcast_on(struct up_srv *s, struct uconn *c, long long dl)
{
	struct up_col *uc = s->uc;
	const char *av[4 + 2 * 32];
	size_t al[4 + 2 * 32];
	const char *pv[32];
	size_t pl[32];
	int n = 4, np, i, ok;
	struct rv v;

	av[0] = "CLIENT"; al[0] = 6;
	av[1] = "TRACKING"; al[1] = 8;
	av[2] = "ON"; al[2] = 2;
	av[3] = "BCAST"; al[3] = 5;
	np = bcast_prefixes(uc, pv, pl, 32);
	for (i = 0; i < np; i++) {
		av[n] = "PREFIX"; al[n++] = 6;
		av[n] = pv[i]; al[n++] = pl[i];
	}
	if (send_cmd(c, dl, n, av, al) != 0 || read_reply(c, &v, dl) != 0) {
		/* no answer is no refusal: a late +OK would leave Redis broadcasting unseen */
		LM_WARN("collection '%s': %s did not answer CLIENT TRACKING ON BCAST in "
			"time - the tracking connection is dialled again\n", uc->name,
			s->addr);
		inv_down(s, c);
		return;
	}
	ok = is_ok(&v);
	if (!ok)
		LM_WARN("collection '%s': %s refused broadcast tracking "
			"(%.*s) - a change another Redis client makes to a "
			"key written through here is NOT seen until the key "
			"expires.  Allow CLIENT TRACKING for the upstream user "
			"(Redis 6+)\n", uc->name, s->addr,
			(int)(v.s ? (v.len < 120 ? v.len : 120) : 1),
			v.s ? v.s : "?");
	rv_free(&v);
	__atomic_store_n(&s->bcast, ok ? 1 : -1, __ATOMIC_RELAXED);
	if (ok)
		LM_NOTICE("collection '%s': broadcast tracking on %s - %s\n",
			uc->name, s->addr, np ? "the collection's prefixes" :
			"every key (upstream_prefixes is not a list of prefixes)");
}

/* the tracking connection is down: no redirect to it, its server's copies dropped */
static void inv_down(struct up_srv *s, struct uconn *c)
{
	__atomic_store_n(&s->inv_ready, 0, __ATOMIC_RELEASE);
	uc_close(c);
	__atomic_store_n(&s->inv_id, 0, __ATOMIC_RELEASE);
	__atomic_store_n(&s->bcast, 0, __ATOMIC_RELAXED);
	pthread_mutex_lock(&s->run_mx);
	s->inv_run[0] = 0;
	pthread_mutex_unlock(&s->run_mx);
	tracking_moved(s);
}

/* the invalidation connection: RESP3, its id published for the fetch connections to
 * redirect to, then nothing but pushes */
static void *inv_loop(void *arg)
{
	struct up_srv *s = arg;
	struct up_col *uc = s->uc;
	struct uconn c;
	int said = 0;

	memset(&c, 0, sizeof c);
	c.uc = uc;
	c.s = s;
	c.fd = -1;
	c.inv = 1;
#ifdef __linux__
	{
		char tn[16];

		snprintf(tn, sizeof tn, "pc-inv%d-%.7s", s->idx, uc->name);
		prctl(PR_SET_NAME, (unsigned long)tn, 0, 0, 0);
	}
#endif
	while (!uc->stop) {
		struct rv v;
		int rc, gone = __atomic_load_n(&s->gone, __ATOMIC_ACQUIRE);

		/* gone: closed, not dialled; the slot took another address: dialled again */
		if (c.fd >= 0 && (gone || c.incarn != __atomic_load_n(&s->incarn, __ATOMIC_ACQUIRE)))
			inv_down(s, &c);
		if (gone) {
			nap_ms(200);
			continue;
		}
		if (c.fd < 0) {
			long long dl = now_ms() + uc->timeout_ms;
			const char *av[2] = { "CLIENT", "ID" };
			size_t al[2] = { 6, 2 };

			if (uc_connect(&c, dl) != 0) {
				int w;

				if (__atomic_load_n(&s->is_sentinel, __ATOMIC_RELAXED))
					goto out;          /* a sentinel: no data to track */
				for (w = 0; w < 10 && !uc->stop; w++)
					nap_ms(100);
				continue;
			}
			if (!c.resp3) {
				LM_NOTICE("collection '%s': the upstream has no RESP3 "
					"- no tracking: a fetched copy lives at most "
					"upstream_negative_ms (%d ms)\n", uc->name,
					uc->neg_ms);
				goto out;
			}
			if (!c.run_id[0]) {
				LM_WARN("collection '%s': the upstream does not say "
					"which server it is (INFO server refused, or no "
					"run_id) - tracking stays off, because perfcached "
					"cannot confirm its connections reach one server: "
					"a fetched copy lives at most upstream_negative_ms "
					"(%d ms).  Allow +info for the upstream user and "
					"restart\n", uc->name, uc->neg_ms);
				goto out;
			}
			memset(&v, 0, sizeof v);
			if (send_cmd(&c, dl, 2, av, al) != 0 ||
			    read_reply(&c, &v, dl) != 0 || v.t != ':') {
				if (!said++)
					LM_NOTICE("collection '%s': the upstream does "
						"not answer CLIENT ID - no tracking\n",
						uc->name);
				rv_free(&v);
				goto out;
			}
			/* the server first, then the id: a fetch connection that
			 * sees the id compares against this server */
			pthread_mutex_lock(&s->run_mx);
			memcpy(s->inv_run, c.run_id, sizeof s->inv_run);
			pthread_mutex_unlock(&s->run_mx);
			__atomic_store_n(&s->inv_id, v.n, __ATOMIC_RELEASE);
			rv_free(&v);
			tracking_moved(s);
			__atomic_store_n(&s->inv_ready, 1, __ATOMIC_RELEASE);
			LM_NOTICE("collection '%s': tracking on - %s's "
				"invalidations reach connection %lld on server "
				"%.12s\n", uc->name, s->addr, s->inv_id, c.run_id);
			if (uc->through)
				bcast_on(s, &c, now_ms() + uc->timeout_ms);
			if (c.fd < 0)
				continue;          /* no answer to BCAST: dialled again */
		}
		rc = read_reply(&c, &v, now_ms() + 1000);
		rewarm_tick(uc);               /* at most once a second when quiet */
		if (rc == -2)
			continue;                  /* quiet: nothing changed */
		if (rc != 0) {
			LM_WARN("collection '%s': the tracking connection to %s "
				"was lost - the copies fetched from it are dropped\n",
				uc->name, s->addr);
			inv_down(s, &c);
			continue;
		}
		rv_free(&v);                   /* not a push: nothing asked */
	}
out:
	uc_close(&c);
	free(c.buf);
	return NULL;
}

/* inv_quit says the thread is over, so a reused slot starts another */
static void *inv_main(void *arg)
{
	struct up_srv *s = arg;

	pc_qs_attach();                    /* the re-warm reads the collection in turns */
	inv_loop(arg);
	pc_qs_detach();
	__atomic_store_n(&s->inv_quit, 1, __ATOMIC_RELEASE);
	return NULL;
}

/* an upstream's health, on its first fetch thread once a second */
static void srv_tick(struct uconn *c)
{
	struct up_srv *s = c->s;
	struct up_col *uc = c->uc;
	long long now = now_ms(), dl = now + uc->timeout_ms;
	long long chk = __atomic_load_n(&s->checked_ms, __ATOMIC_RELAXED);
	int st = srv_state(s);

	if (__atomic_load_n(&s->gone, __ATOMIC_ACQUIRE))
		return;                        /* not dialled while gone */
	if (c->fd >= 0) {
		if (now - chk < 10000)
			return;
		if (uc->role_req == PC_UP_ROLE_REPLICA) {
			/* failed, or refused now: no fetch on it */
			if (role_check(c, dl) != 0 || srv_state(s) == PC_UPS_OFF)
				uc_close(c);
		} else if (srv_n(uc) > 1) {
			/* several upstreams: a PING says this one still answers - failover must
			 * not wait for traffic to find a dead server behind an idle connection */
			const char *av[1] = { "PING" };
			size_t al[1] = { 4 };
			struct rv v;

			if (send_cmd(c, dl, 1, av, al) != 0 ||
			    read_reply(c, &v, dl) != 0)
				uc_close(c);
			else {
				rv_free(&v);
				__atomic_store_n(&s->checked_ms, now, __ATOMIC_RELAXED);
			}
		}
		return;
	}
	if (srv_n(uc) > 1) {
		/* several: this first connection is kept, so each upstream's health is known
		 * without traffic; re-dialled at once, every 2 s while failing, 10 s while refused */
		long long gap = st == PC_UPS_OFF && !__atomic_load_n(&s->failing,
			__ATOMIC_RELAXED) ? 10000 : 2000;

		if (now - c->backoff_until >= gap && uc_connect(c, dl) != 0)
			c->backoff_until = now_ms();
		return;
	}
	/* one upstream: every fetch dials; refused, ROLE again every 10 s, so a demoted master
	 * comes back */
	if (st == PC_UPS_OFF && !__atomic_load_n(&s->failing, __ATOMIC_RELAXED) &&
	    now - chk >= 10000 && uc_connect(c, dl) != 0)
		c->backoff_until = now_ms();
}

/* under uc->mx: a fetch on @s is over - done, or handed on */
static void unbusy(struct up_srv *s)
{
	if (s->busy > 0)
		s->busy--;
}

/* a fetch on @s failed: once more on another upstream that serves, else the waiters get the error */
static void fail_or_retry(struct up_srv *s, struct up_key *e)
{
	struct up_col *uc = s->uc;
	struct up_srv *o;

	pthread_mutex_lock(&uc->mx);
	unbusy(s);
	o = e->tried ? NULL : pick_key(uc, e->key, e->klen, s);
	if (o) {
		e->tried = 1;
		e->ask = 0;                    /* ASKING was for the node the ASK named */
		enqueue(o, e);
		pthread_mutex_unlock(&uc->mx);
		return;
	}
	pthread_mutex_unlock(&uc->mx);
	finish(uc, e, PC_UPV_ERROR, 0);
}

static void *conn_main(void *arg)
{
	struct up_srv *s = arg;
	struct up_col *uc = s->uc;
	struct uconn c;
	long long next_tick = 0;

	memset(&c, 0, sizeof c);
	c.uc = uc;
	c.s = s;
	c.fd = -1;
#ifdef __linux__
	{
		char tn[16];

		snprintf(tn, sizeof tn, "pc-up%d-%.8s", s->idx, uc->name);
		prctl(PR_SET_NAME, (unsigned long)tn, 0, 0, 0);
	}
#endif
	for (;;) {
		struct up_key *e;
		int rc;

		pthread_mutex_lock(&uc->mx);
		while (!s->qhead && !uc->stop) {
			struct timespec ts;

			clock_gettime(CLOCK_REALTIME, &ts);
			ts.tv_sec += 1;
			pthread_cond_timedwait(&s->cv, &uc->mx, &ts);
			break;
		}
		if (uc->stop) {
			pthread_mutex_unlock(&uc->mx);
			break;
		}
		e = s->qhead;
		if (e) {
			s->qhead = e->qnext;
			if (!s->qhead)
				s->qtail = NULL;
			s->queued--;
			/* refused or unreachable since it was queued here: another upstream that
			 * serves takes it; a redirect that names this one is read here, once */
			if (srv_state(s) == PC_UPS_OFF && (!e->redirs ||
			    __atomic_load_n(&s->failing, __ATOMIC_RELAXED))) {
				struct up_srv *o = pick_key(uc, e->key, e->klen, s);

				if (o) {
					e->ask = 0;
					enqueue(o, e);
					pthread_mutex_unlock(&uc->mx);
					continue;
				}
			}
			s->busy++;
		}
		pthread_mutex_unlock(&uc->mx);
		/* gone, or the slot took another address: nothing held open */
		if (c.fd >= 0 && (__atomic_load_n(&s->gone, __ATOMIC_ACQUIRE) ||
		    c.incarn != __atomic_load_n(&s->incarn, __ATOMIC_ACQUIRE)))
			uc_close(&c);

		/* the shadow's own upkeep on the first thread (expired copies reaped, the table
		 * widened as it fills), and this upstream's health */
		if (s->thr[0] == pthread_self() && now_ms() >= next_tick) {
			next_tick = now_ms() + 1000;
			pcache_ht_sweep(s->shadow, get_ticks(), NULL, NULL);
			pcache_ht_grow_at(s->shadow, 75, 1024);
			srv_tick(&c);
			/* failover decides once a second too, so a switch (and a preempt)
			 * happens without traffic */
			if (s->idx == 0 && uc->mode == PC_UP_MODE_FAILOVER) {
				pthread_mutex_lock(&uc->mx);
				fo_eval(uc);
				pthread_mutex_unlock(&uc->mx);
			}
		}
		if (!e)
			continue;
		if (srv_state(s) == PC_UPS_OFF && !e->redirs &&
		    !__atomic_load_n(&s->failing, __ATOMIC_RELAXED)) {
			/* a master, a replica cut off, or a perfcached, and nothing else
			 * serves: refused, not asked */
			ST_ADD(uc->errors, 1);
			ST_ADD(s->errors, 1);
			fail_or_retry(s, e);
			continue;
		}
		if (c.fd < 0 && c.backoff_until && now_ms() < c.backoff_until) {
			/* reconnecting too soon: fail fast rather than stall the
			 * queue behind a dead upstream */
			ST_ADD(uc->errors, 1);
			ST_ADD(s->errors, 1);
			fail_or_retry(s, e);
			continue;
		}
		ST_ADD(uc->fetches, 1);
		ST_ADD(s->fetches, 1);
		c.redir = e->redirs > 0;
		rc = fetch(&c, e);
		c.redir = 0;
		if (rc == -5) {                /* MOVED or ASK: to the node it names */
			int k = -1;

			if (e->ask)
				ST_ADD(uc->cl_asked, 1);
			else {
				ST_ADD(uc->cl_moved, 1);
				cl_kick(uc);
			}
			if (e->redirs < 3 && !uc->stop) {
				k = cl_redirect_to(uc, e->rhost, e->rport);
				if (k < 0)
					cl_kick(uc);       /* a node the map lacks: asked again */
			}
			pthread_mutex_lock(&uc->mx);
			unbusy(s);
			if (k >= 0) {
				e->redirs++;
				enqueue(&uc->srv[k], e);
				pthread_mutex_unlock(&uc->mx);
				continue;
			}
			pthread_mutex_unlock(&uc->mx);
			ST_ADD(uc->errors, 1);
			ST_ADD(s->errors, 1);
			finish(uc, e, PC_UPV_ERROR, 0);
			continue;
		}
		if (rc == -6) {                /* TRYAGAIN, CLUSTERDOWN, -LOADING: the connection stands */
			ST_ADD(uc->errors, 1);
			ST_ADD(s->errors, 1);
			fail_or_retry(s, e);
			continue;
		}
		if (rc == 0) {
			/* it stopped at a PRESENT marker and a read or a change joined meanwhile:
			 * once more for the value, the entry staying in flight with its waiters */
			pthread_mutex_lock(&uc->mx);
			unbusy(s);
			/* overtaken by an invalidation, the stored copy may predate the change:
			 * dropped and refetched (waiters stay), three rounds at most, then kept */
			if (e->inv && e->rounds < 3) {
				str ik;

				ik.s = e->key;
				ik.len = (int)e->klen;
				e->inv = 0;
				e->rounds++;
				rm_begin(uc);
				pcache_ht_remove(s->shadow, &ik);
				rm_end(uc);
				enqueue(s, e);
				pthread_mutex_unlock(&uc->mx);
				ST_ADD(uc->inv_refetch, 1);
				continue;
			}
			if (e->inv) {
				/* ...but no longer than an untracked fill: the change that overtook
				 * it spent its invalidation here; nothing else would reach the copy */
				str ik;
				unsigned char kf = 0, km = 0;
				unsigned int kx = 0, cap = ttl_ticks(uc->neg_ms > 0 ?
					uc->neg_ms : 1000);

				ik.s = e->key;
				ik.len = (int)e->klen;
				if (pcache_ht_peek(s->shadow, &ik, &kf, &km, &kx) == 0 &&
				    (!kx || kx > cap))
					pcache_ht_touch(s->shadow, &ik, cap);
				ST_ADD(uc->inv_kept, 1);
			}
			if (e->fetched == UPF_PRESENT && e->full) {
				enqueue(s, e);
				pthread_mutex_unlock(&uc->mx);
				ST_ADD(uc->refetches, 1);
				continue;
			}
			/* a re-warm's copy that landed untracked, or on a connection armed before
			 * the tracking moved: dropped and queued again, for a settled server */
			if (e->rw && c.untrackable && c.gen ==
			        __atomic_load_n(&s->inv_gen, __ATOMIC_ACQUIRE)) {
				uc->rw_dropped++;  /* never trackable here: the capped copy stays */
			} else if (e->rw && (fill_capped || c.gen !=
			        __atomic_load_n(&s->inv_gen, __ATOMIC_ACQUIRE))) {
				str ik;

				ik.s = e->key;
				ik.len = (int)e->klen;
				rm_begin(uc);
				pcache_ht_remove(s->shadow, &ik);
				rm_end(uc);
				rewarm_add_locked(uc, e->key, e->klen);
			}
			/* out of flight under the lock its e->inv check ran under: let go between, a push
			 * dropped the copy and marked e, its echo refetch joined e - and no copy was left */
			finish(uc, e, PC_UPV_OK, 1);
			continue;
		}
		if (rc == -2) {
			ST_ADD(uc->timeouts, 1);
			ST_ADD(s->timeouts, 1);
		} else {
			ST_ADD(uc->errors, 1);
			ST_ADD(s->errors, 1);
		}
		/* the next attempt to connect waits a little: an upstream that
		 * is down must not be dialled once per key */
		c.backoff_until = now_ms() + 250;
		fail_or_retry(s, e);
	}
	uc_close(&c);
	free(c.buf);
	return NULL;
}

/* ---- init / shutdown --------------------------------------------------- */

/* redis://[user@]host:port[/db], the host an IPv6 literal in brackets too ("redis://[::1]:6379");
 * rediss:// the same, over TLS */
static int parse_url(struct up_srv *s, const char *url)
{
	const char *p, *at, *slash;

	if (strncmp(url, "redis://", 8) && strncmp(url, "rediss://", 9))
		return -1;
	p = url + (strncmp(url, "rediss://", 9) ? 8 : 9);
	at = strchr(p, '@');
	if (at) {
		size_t ul = (size_t)(at - p);

		if (ul >= sizeof s->user)
			return -1;
		memcpy(s->user, p, ul);
		s->user[ul] = 0;
		p = at + 1;
	}
	slash = strchr(p, '/');
	{
		/* the one host:port parser (pcaddr.c): "[v6]:port" unwrapped,
		 * the port a plain decimal number in 1..65535 */
		char hp[sizeof s->host + 16];
		size_t n = slash ? (size_t)(slash - p) : strlen(p);

		if (!n || n >= sizeof hp)
			return -1;
		memcpy(hp, p, n);
		hp[n] = 0;
		if (pc_hostport_split(hp, s->host, sizeof s->host, &s->port) != 0 ||
		    !s->host[0])
			return -1;
	}
	s->db = slash ? atoi(slash + 1) : 0;
	if (s->db < 0 || s->db > 1023)
		return -1;
	{
		/* from a copy: addr and host are both in up_cols[], which gcc 14
		 * reads as a possible overlap (-Wrestrict) */
		char hb[sizeof s->host];

		memcpy(hb, s->host, sizeof hb);
		snprintf(s->addr, sizeof s->addr, strchr(hb, ':') ? "[%.253s]:%d" :
			"%.255s:%d", hb, s->port);
	}
	return 0;
}

/* `upstream = url[, url...]`, each into its own up_srv */
static int parse_urls(struct up_col *uc, const char *list)
{
	const char *p = list;

	uc->nsrv = 0;
	while (*p) {
		const char *e;
		size_t n;
		char one[512];

		while (*p == ' ' || *p == '\t' || *p == ',')
			p++;
		if (!*p)
			break;
		e = p;
		while (*e && *e != ',')
			e++;
		n = (size_t)(e - p);
		while (n && (p[n - 1] == ' ' || p[n - 1] == '\t'))
			n--;
		if (!n || n >= sizeof one || uc->nsrv >= PC_UP_MAX_SRV)
			return -1;
		memcpy(one, p, n);
		one[n] = 0;
		if (parse_url(&uc->srv[uc->nsrv], one) != 0)
			return -1;
		uc->nsrv++;
		p = e;
	}
	return uc->nsrv ? 0 : -1;
}

static int parse_prefixes(struct up_col *uc, const char *list)
{
	const char *p = list;

	while (*p) {
		const char *e;
		size_t n;

		while (*p == ' ' || *p == '\t' || *p == ',')
			p++;
		if (!*p)
			break;
		e = p;
		while (*e && *e != ',')
			e++;
		n = (size_t)(e - p);
		while (n && (p[n - 1] == ' ' || p[n - 1] == '\t'))
			n--;
		if (n) {
			if (uc->npat >= UP_MAX_PREFIXES)
				return -1;
			uc->pat[uc->npat] = strndup(p, n);
			if (!uc->pat[uc->npat])
				return -1;
			uc->patlen[uc->npat] = (int)n;
			uc->npat++;
		}
		p = e;
	}
	return uc->npat ? 0 : -1;
}

/* does @s, a configured server named by host, answer at @ip (the address a ROLE, a sentinel or a
 * cluster gives for it)?  Not yet connected: what its name resolves to */
static int srv_answers_at(struct up_srv *s, const char *ip)
{
	char pi[sizeof s->peer_ip];

	if (s->origin != UPO_CONFIG)
		return 0;
	pthread_mutex_lock(&s->run_mx);
	memcpy(pi, s->peer_ip, sizeof pi);
	pthread_mutex_unlock(&s->run_mx);
	return pi[0] ? !strcmp(pi, ip) : same_host(s->host, ip);
}

/* under add_mx, every slot taken or no room for another's copies: the discovered one gone longest,
 * if past the quarantine (what began at its address is over) */
static int srv_reusable(struct up_col *uc)
{
	long long now = now_ms(), q = 2LL * uc->timeout_ms + 1000, best = 0;
	int k, n = srv_n(uc), pick = -1;

	pthread_mutex_lock(&uc->mx);
	for (k = 0; k < n; k++) {
		struct up_srv *s = &uc->srv[k];
		long long t = __atomic_load_n(&s->gone_ms, __ATOMIC_RELAXED);

		if (s->origin != UPO_CONFIG && __atomic_load_n(&s->gone, __ATOMIC_ACQUIRE) &&
		    now - t >= q && !s->qhead && !s->busy && (pick < 0 || t < best)) {
			pick = k;
			best = t;
		}
	}
	pthread_mutex_unlock(&uc->mx);
	return pick;
}

/* slot @k, gone past the quarantine, takes @host:@port as a new server: its threads (idle while
 * gone) start over at the new address, its shadow empty */
static int srv_reuse(struct up_col *uc, int k, const char *host, int port, int origin,
		const char *why)
{
	struct up_srv *s = &uc->srv[k];
	char was[sizeof s->addr];
	long long ago = (now_ms() - __atomic_load_n(&s->gone_ms, __ATOMIC_RELAXED)) / 1000;

	memcpy(was, s->addr, sizeof was);
	pthread_mutex_lock(&s->run_mx);
	strcpy(s->host, host);
	s->port = port;
	snprintf(s->addr, sizeof s->addr, strchr(host, ':') ? "[%s]:%d" : "%s:%d", host, port);
	s->peer_ip[0] = 0;
	s->behind[0] = 0;
	s->inv_run[0] = 0;
	s->mhost[0] = 0;
	pthread_mutex_unlock(&s->run_mx);
	pthread_mutex_lock(&uc->mx);
	s->slots[0] = 0;
	pthread_mutex_unlock(&uc->mx);
	__atomic_store_n(&s->origin, origin, __ATOMIC_RELAXED);
	__atomic_store_n(&s->direct, -1, __ATOMIC_RELAXED);
	__atomic_store_n(&s->role_by, -1, __ATOMIC_RELAXED);
	__atomic_store_n(&s->shard, -1, __ATOMIC_RELAXED);
	__atomic_store_n(&s->lag_ms, -1, __ATOMIC_RELAXED);
	__atomic_store_n(&s->role, UPR_UNKNOWN, __ATOMIC_RELAXED);
	__atomic_store_n(&s->link_down, 0, __ATOMIC_RELAXED);
	__atomic_store_n(&s->failing, 0, __ATOMIC_RELAXED);
	__atomic_store_n(&s->is_pc, 0, __ATOMIC_RELAXED);
	__atomic_store_n(&s->is_cluster, 0, __ATOMIC_RELAXED);
	__atomic_store_n(&s->is_sentinel, 0, __ATOMIC_RELAXED);
	__atomic_store_n(&s->checked_ms, 0, __ATOMIC_RELAXED);
	{
		int *iz[] = { &s->mport, &s->behind_said, &s->other_said, &s->refused_said,
			&s->lag_said, &s->pc_said, &s->cluster_said };
		unsigned long long *uz[] = { &s->other_server, &s->fetches, &s->errors,
			&s->timeouts, &s->connects, &s->lat_us_sum, &s->lat_n,
			&s->invalidations, &s->flushes };
		size_t j;

		for (j = 0; j < sizeof iz / sizeof *iz; j++)
			__atomic_store_n(iz[j], 0, __ATOMIC_RELAXED);
		for (j = 0; j < sizeof uz / sizeof *uz; j++)
			__atomic_store_n(uz[j], 0, __ATOMIC_RELAXED);
	}
	flush_shadow(s);                   /* a late fill from the old address */
	__atomic_add_fetch(&s->inv_gen, 1, __ATOMIC_ACQ_REL);
	__atomic_add_fetch(&s->incarn, 1, __ATOMIC_ACQ_REL);
	if (s->has_inv && __atomic_load_n(&s->inv_quit, __ATOMIC_ACQUIRE)) {
		pthread_join(s->inv_thr, NULL);    /* it stopped for the old server (no RESP3 ...) */
		s->has_inv = 0;
	}
	if (uc->tracking && !s->has_inv) {
		__atomic_store_n(&s->inv_quit, 0, __ATOMIC_RELAXED);
		s->has_inv = pthread_create(&s->inv_thr, NULL, inv_main, s) == 0;
	}
	__atomic_store_n(&s->gone, 0, __ATOMIC_RELEASE);
	pthread_mutex_unlock(&uc->add_mx);
	LM_NOTICE("collection '%s': upstream %s added - %s - in the slot of %s, gone from "
		"the topology %lld s ago (%s)\n", uc->name, s->addr,
		origin == UPO_SENTINEL ? "a sentinel names it" : origin == UPO_CLUSTER ?
		"the Redis Cluster names it" : "its master's ROLE names it", was, ago, why);
	return k;
}

/* a server the topology names and the config did not: a free slot, the seed's database and user,
 * its shadow chained after the last, its threads, then the count */
int srv_add(struct up_col *uc, const char *host, int port, int origin)
{
	struct up_srv *s, *seed = &uc->srv[0];
	int n, k, j;

	n = srv_n(uc);
	for (k = 0; k < n; k++)                /* a configured one by another name */
		if (uc->srv[k].origin == UPO_CONFIG && uc->srv[k].port == port &&
		    strcmp(uc->srv[k].host, host) && srv_answers_at(&uc->srv[k], host))
			return k;
	pthread_mutex_lock(&uc->add_mx);
	n = srv_n(uc);
	for (k = 0; k < n; k++)
		if (uc->srv[k].port == port && !strcmp(uc->srv[k].host, host)) {
			if (__atomic_exchange_n(&uc->srv[k].gone, 0, __ATOMIC_RELAXED))
				LM_NOTICE("collection '%s': upstream %s is back in the "
					"topology\n", uc->name, uc->srv[k].addr);
			pthread_mutex_unlock(&uc->add_mx);
			return k;
		}
	if (n >= PC_UP_MAX_SRV && strlen(host) < sizeof s->host &&
	    (k = srv_reusable(uc)) >= 0)
		return srv_reuse(uc, k, host, port, origin,   /* unlocks add_mx */
			"every slot taken");
	if (n >= PC_UP_MAX_SRV || strlen(host) >= sizeof s->host) {
		if (!uc->full_said++)
			LM_WARN("collection '%s': the topology names more upstreams than "
				"the %d this node holds - %s:%d and any after it are not "
				"used\n", uc->name, PC_UP_MAX_SRV, host, port);
		pthread_mutex_unlock(&uc->add_mx);
		return -1;
	}
	s = &uc->srv[n];
	strcpy(s->host, host);
	s->port = port;
	s->db = seed->db;
	memcpy(s->user, seed->user, sizeof s->user);
	snprintf(s->addr, sizeof s->addr, strchr(host, ':') ? "[%s]:%d" : "%s:%d", host, port);
	s->uc = uc;
	s->idx = n;
	s->lag_ms = -1;
	s->direct = -1;
	s->shard = -1;
	s->role_by = -1;
	s->origin = origin;
	s->shadow = pcache_htable_new((unsigned int)uc->shadow_log2);
	if (!s->shadow && (k = srv_reusable(uc)) >= 0)
		return srv_reuse(uc, k, host, port, origin, "no room in the arena for another "
			"slot's copies");
	if (!s->shadow) {
		if (!uc->full_said++)
			LM_WARN("collection '%s': no room in the arena for %s:%d's copies (a table "
				"of 2^%d buckets) - it and any after it are not used; raise arena_mb\n",
				uc->name, host, port, uc->shadow_log2);
		pthread_mutex_unlock(&uc->add_mx);
		return -1;
	}
	pthread_cond_init(&s->cv, NULL);
	pthread_mutex_init(&s->run_mx, NULL);
	for (j = 0; j < uc->conns; j++)
		if (pthread_create(&s->thr[s->nthr], NULL, conn_main, s) == 0)
			s->nthr++;
	if (!s->nthr) {
		/* nothing would serve its queue: not published (the next add takes the slot) */
		LM_ERR("collection '%s': cannot start a connection thread for %s - it is not "
			"used\n", uc->name, s->addr);
		pthread_cond_destroy(&s->cv);
		pthread_mutex_destroy(&s->run_mx);
		pthread_mutex_unlock(&uc->add_mx);
		return -1;
	}
	if (uc->tracking && pthread_create(&s->inv_thr, NULL, inv_main, s) == 0)
		s->has_inv = 1;
	pcache_ht_set_shadow(uc->srv[n - 1].shadow, s->shadow);
	__atomic_store_n(&uc->nsrv, n + 1, __ATOMIC_RELEASE);
	pthread_mutex_unlock(&uc->add_mx);
	LM_NOTICE("collection '%s': upstream %s added - %s\n", uc->name, s->addr,
		origin == UPO_SENTINEL ? "a sentinel names it" : origin == UPO_CLUSTER ?
		"the Redis Cluster names it" : "its master's ROLE names it");
	return n;
}

/* a discovered server the topology no longer names: off, its slot kept, and what it fetched
 * dropped - it may no longer follow the master */
void srv_gone(struct up_srv *s)
{
	if (s->origin == UPO_CONFIG)
		return;
	pthread_mutex_lock(&s->uc->add_mx);    /* srv_reusable sees gone together with its time */
	if (__atomic_load_n(&s->gone, __ATOMIC_RELAXED)) {
		pthread_mutex_unlock(&s->uc->add_mx);
		return;
	}
	__atomic_store_n(&s->gone_ms, now_ms(), __ATOMIC_RELAXED);
	__atomic_store_n(&s->gone, 1, __ATOMIC_RELEASE);
	pthread_mutex_unlock(&s->uc->add_mx);
	__atomic_add_fetch(&s->inv_gen, 1, __ATOMIC_ACQ_REL);   /* a fetch in flight: capped */
	flush_shadow(s);
	LM_NOTICE("collection '%s': upstream %s left the topology - not used, its copies "
		"dropped\n", s->uc->name, s->addr);
}

/* the replicas a master's ROLE names, used as upstream_discover says: under auto only when the master
 * answers at its configured address (no proxy), and not for write-through, whose reads must not move */
void srv_discovered(struct up_srv *m, char hosts[][64], const int *ports, int n)
{
	struct up_col *uc = m->uc;
	int use = uc->discover == PC_UP_DISC_YES || (uc->discover == PC_UP_DISC_AUTO &&
		__atomic_load_n(&m->direct, __ATOMIC_RELAXED) == 1 && !uc->through);
	int seen[PC_UP_MAX_SRV] = { 0 }, i, k, nn;
	char b[sizeof m->behind];
	size_t bl = 0;

	if (uc->discover == PC_UP_DISC_NO || __atomic_load_n(&uc->cluster, __ATOMIC_ACQUIRE) ||
	    __atomic_load_n(&m->is_cluster, __ATOMIC_ACQUIRE) ||
	    __atomic_load_n(&uc->sen_started, __ATOMIC_ACQUIRE))
		return;                        /* the cluster's or the sentinels' topology */
	b[0] = 0;
	for (i = 0; i < n; i++) {
		if (bl < sizeof b)
			bl += (size_t)snprintf(b + bl, sizeof b - bl, "%s%s:%d", i ? "," : "",
				hosts[i], ports[i]);
		if (use && (k = srv_add(uc, hosts[i], ports[i], UPO_ROLE)) >= 0) {
			seen[k] = 1;
			if (uc->srv[k].origin == UPO_ROLE)
				__atomic_store_n(&uc->srv[k].role_by, m->idx, __ATOMIC_RELAXED);
		}
	}
	pthread_mutex_lock(&m->run_mx);
	memcpy(m->behind, b, sizeof b);
	pthread_mutex_unlock(&m->run_mx);
	if (!use && n && !__atomic_exchange_n(&m->behind_said, 1, __ATOMIC_RELAXED)) {
		if (uc->discover == PC_UP_DISC_AUTO && uc->through &&
		    __atomic_load_n(&m->direct, __ATOMIC_RELAXED) == 1)
			LM_NOTICE("collection '%s': upstream %s names %d replica(s) - shown, "
				"not used: a write-through collection reads only the upstreams "
				"its config names (upstream_discover = yes uses them)\n",
				uc->name, m->addr, n);
		else
			LM_NOTICE("collection '%s': upstream %s answers from another address - a "
				"proxy - so the %d replica(s) its ROLE names are shown, not used "
				"(upstream_discover = auto)\n", uc->name, m->addr, n);
	}
	nn = srv_n(uc);
	for (k = 0; k < nn; k++) {             /* the replicas it (or the file) named, not itself */
		int by = __atomic_load_n(&uc->srv[k].role_by, __ATOMIC_RELAXED);

		if (uc->srv[k].origin == UPO_ROLE && !seen[k] && k != m->idx &&
		    (by < 0 || by == m->idx))
			srv_gone(&uc->srv[k]);
	}
	topo_save(uc);
}

int pc_upstream_init(const struct pc_config *cfg, int nworkers)
{
	int i, j, k;

	wq_n = nworkers;
	wq = calloc((size_t)nworkers, sizeof *wq);
	if (!wq)
		return -1;
	for (i = 0; i < nworkers; i++) {
		pthread_mutex_init(&wq[i].mx, NULL);
		wq[i].efd = -1;
	}
	for (i = 0; i < cfg->n_col; i++) {
		const struct pc_collection *cc = &cfg->col[i];
		struct up_col *uc;
		pcache_htable_t *ht;
		int log2;

		if (!cc->upstream)
			continue;
		if (ncols >= UP_MAX_COLS) {
			LM_ERR("upstream: more than %d read-through collections\n",
				UP_MAX_COLS);
			return -1;
		}
		ht = pc_store_find(cc->name, strlen(cc->name));
		if (!ht) {
			LM_ERR("upstream: collection '%s' does not exist\n",
				cc->name);
			return -1;
		}
		/* the collection decides its keys here, or at the key's owner (shard: a miss
		 * pulls from the owner; spread: the K holders fetch); not a proxy collection */
		if (pc_store_proxy_enabled(ht)) {
			LM_ERR("upstream: [collection %s] read-through needs a "
				"store, eager, shard or spread collection (not "
				"proxy)\n", cc->name);
			return -1;
		}
		uc = &up_cols[ncols];
		memset(uc, 0, sizeof *uc);
		uc->idx = ncols;
		uc->nlen = strlen(cc->name);
		if (uc->nlen >= sizeof uc->name)
			return -1;
		memcpy(uc->name, cc->name, uc->nlen);
		uc->nflen = (size_t)snprintf(uc->nf, sizeof uc->nf, "%s.nofall",
			cc->name);
		uc->refuse = cc->up_refuse_writes;
		if (uc->nflen >= sizeof uc->nf ||
		    (!uc->refuse && !pc_store_find(uc->nf, uc->nflen))) {
			LM_ERR("upstream: the companion '%s' does not exist\n",
				uc->nf);
			return -1;
		}
		if (parse_urls(uc, cc->upstream) != 0) {
			LM_ERR("upstream: [collection %s] upstream = %s: not "
				"redis://[user@]host:port[/db], one or more\n", cc->name,
				cc->upstream);
			return -1;
		}
		{
			/* from a copy: the message and the host are both in
			 * up_cols[], which gcc 14 reads as a possible overlap */
			char hb[sizeof uc->srv[0].addr];

			memcpy(hb, uc->srv[0].addr, sizeof hb);
			snprintf(uc->refuse_msg, sizeof uc->refuse_msg, "collection "
				"'%s' is a read-through of %.200s%s and refuses writes "
				"(upstream_writes = refuse)", cc->name, hb, srv_n(uc) > 1 ?
				" and its other upstreams" : "");
		}
		uc->role_req = cc->up_role;
		uc->master_fallback = cc->up_master_fallback;
		uc->max_lag_ms = cc->up_max_lag_ms;
		uc->allow_pc = cc->up_allow_pc;
		uc->through = cc->up_write_through;
		uc->unknown_pass = cc->up_write_through &&
			cc->up_unknown == PC_UP_UNKNOWN_PASS;
		uc->wq_max = cc->up_write_queue > 0 ? cc->up_write_queue : 10000;
		uc->pass_max = (cc->up_pass_max_kb > 0 ? cc->up_pass_max_kb : 1024)
			* 1024;
		uc->w_master = -1;
		uc->w_json = -1;
		uc->w_state = UPWS_STARTING;
		uc->mode = cc->up_mode;
		uc->preempt = cc->up_preempt;
		uc->hold_ms = (long long)cc->up_preempt_hold_s * 1000;
		uc->active = -1;
		uc->primary = 0;
		if (cc->up_primary)
			for (k = 0; k < srv_n(uc); k++)
				if (!strcmp(uc->srv[k].addr, cc->up_primary))
					uc->primary = k;
		if (parse_prefixes(uc, cc->up_prefixes) != 0) {
			LM_ERR("upstream: [collection %s] upstream_prefixes: "
				"empty, or more than %d patterns\n", cc->name,
				UP_MAX_PREFIXES);
			return -1;
		}
		uc->password = cc->up_password;
		uc->wuser = cc->up_wuser;
		uc->wpassword = cc->up_wpassword;
		uc->neg_ms = cc->up_negative_ms;
		uc->rewarm_max = cc->up_rewarm_max;
		/* at least twice the lag a tracked replica may echo with */
		uc->echo_ms = cc->up_echo_ms;
		if (uc->echo_ms > 0 && uc->max_lag_ms * 2 > uc->echo_ms)
			uc->echo_ms = uc->max_lag_ms * 2;
		if (uc->echo_ms > 0 && cc->up_write_through)
			uc->echo = calloc(UP_ECHO_N, sizeof *uc->echo);
		if (cc->up_write_through) {
			int l;

			uc->order = calloc(UP_ORDER_N, sizeof *uc->order);
			for (l = 0; l < UP_ORDER_LOCKS; l++)
				pthread_mutex_init(&uc->order_mx[l], NULL);
		}
		uc->timeout_ms = cc->up_timeout_ms;
		uc->conns = cc->up_conns;
		uc->tracking = cc->up_tracking;
		uc->on_error = cc->up_on_error;
		uc->drain_rate = cc->up_drain_rate;
		uc->drain_mb_rate = cc->up_drain_mb_rate;
		uc->wt_owned = -1;
		log2 = cc->buckets_log2 > 0 ? cc->buckets_log2 : 12;
		uc->shadow_log2 = log2;
		uc->discover = cc->up_discover;
		uc->sen_master = -1;
		uc->smaster = cc->up_smaster;
		uc->spassword = cc->up_spassword;
		pthread_mutex_init(&uc->sen_mx, NULL);
		pthread_mutex_init(&uc->tls_mx, NULL);
		if (cc->up_tls) {                             /* rediss:// */
			char te[300];

			uc->tls = uptls_new(cc->up_tls_ca, cc->up_tls_cert, cc->up_tls_key,
				cc->up_tls_verify, te, sizeof te);
			if (!uc->tls) {
				LM_ERR("upstream: [collection %s] %s\n", cc->name, te);
				return -1;
			}
			uc->tls_name = cc->up_tls_name;
			uc->tls_ca = cc->up_tls_ca;
			uc->tls_cert = cc->up_tls_cert;
			uc->tls_key = cc->up_tls_key;
			uc->tls_verify = cc->up_tls_verify;
		}
		pthread_mutex_init(&uc->add_mx, NULL);
		for (k = 0; k < srv_n(uc); k++) {
			struct up_srv *s = &uc->srv[k];

			s->uc = uc;
			s->idx = k;
			s->lag_ms = -1;
			s->direct = -1;
			s->shadow = pcache_htable_new((unsigned int)log2);
			if (!s->shadow) {
				LM_ERR("upstream: no memory for '%s''s shadow table\n",
					cc->name);
				return -1;
			}
			pthread_cond_init(&s->cv, NULL);
			pthread_mutex_init(&s->run_mx, NULL);
			/* the chain: each table names the next */
			if (k)
				pcache_ht_set_shadow(uc->srv[k - 1].shadow, s->shadow);
		}
		pthread_mutex_init(&uc->mx, NULL);
		pthread_mutex_init(&uc->upf_qmx, NULL);
		pthread_mutex_init(&uc->own_mx, NULL);
		pthread_cond_init(&uc->wcv, NULL);
		pthread_cond_init(&uc->prcv, NULL);
		ncols++;
		pcache_ht_set_shadow_gate(ht, shadow_ok, uc);
		pcache_ht_set_shadow(ht, uc->srv[0].shadow);
		for (k = 0; k < srv_n(uc); k++) {
			struct up_srv *s = &uc->srv[k];

			if (uc->tracking) {
				if (pthread_create(&s->inv_thr, NULL, inv_main, s) != 0) {
					LM_ERR("upstream: cannot start the tracking "
						"thread for '%s'\n", cc->name);
					return -1;
				}
				s->has_inv = 1;
			}
			for (j = 0; j < uc->conns; j++) {
				if (pthread_create(&s->thr[j], NULL, conn_main, s) != 0) {
					LM_ERR("upstream: cannot start a connection "
						"thread for '%s'\n", cc->name);
					return -1;
				}
				s->nthr++;
			}
		}
		/* the writer starts now, not on the first write: the master and RedisJSON
		 * are known before any traffic */
		if (uc->through) {
			if (pthread_create(&uc->wthr, NULL, wr_main, uc) != 0) {
				LM_ERR("upstream: cannot start the writer for '%s'\n",
					cc->name);
				return -1;
			}
			uc->has_wthr = 1;
			if (uc->unknown_pass) {
				if (pthread_create(&uc->rthr, NULL, pr_main, uc) != 0) {
					LM_ERR("upstream: cannot start the pass reader for "
						"'%s'\n", cc->name);
					return -1;
				}
				uc->has_rthr = 1;
			}
		}
		{
			char list[PC_UP_MAX_SRV * 32];
			size_t ll = 0;

			list[0] = 0;
			for (k = 0; k < srv_n(uc) && ll < sizeof list; k++)
				ll += (size_t)snprintf(list + ll, sizeof list - ll,
					"%s%.24s:%d", k ? ", " : "", uc->srv[k].host,
					uc->srv[k].port);
			LM_NOTICE("collection '%s': read-through from %s db %d%s, "
				"%d pattern(s), %d connection(s)%s, negative %d ms, "
				"timeout %d ms, on_error %s - %s\n", cc->name, list,
				uc->srv[0].db, uc->role_req == PC_UP_ROLE_REPLICA ?
				(uc->master_fallback ? ", replicas (the master while "
				"none serves)" : ", replicas only") : "", uc->npat,
				uc->conns, srv_n(uc) > 1 ? " each" : "", uc->neg_ms,
				uc->timeout_ms,
				uc->on_error == PC_UP_ON_ERROR_MISS ? "miss" : "error",
				uc->through ? (uc->unknown_pass ? "WRITE-THROUGH to its "
				"master, unknown commands passed (pub/sub is not "
				"bridged)" : "WRITE-THROUGH to its master (pub/sub is not "
				"bridged)") : "this node READS the upstream and never "
				"writes it");
		}
	}
	/* the names a clean stop saved re-warm now (the pacer runs on the invalidation threads once
	 * they connect) */
	snprintf(up_state_dir, sizeof up_state_dir, "%s",
		cfg->state_dir ? cfg->state_dir : "");
	for (i = 0; i < ncols; i++) {
		rewarm_load(&up_cols[i], up_state_dir);
		topo_load(&up_cols[i], up_state_dir);
	}
	return 0;
}

void pc_upstream_shutdown(void)
{
	int i, j, k;

	for (i = 0; i < ncols; i++) {
		struct up_col *uc = &up_cols[i];

		/* the names held, taken while the shadows are still whole: a closing tracked
		 * connection drops its upstream's copies */
		rewarm_save(uc, up_state_dir);
		uc->drain_stop = 1;
		uc->upf_stop = 1;
		pthread_mutex_lock(&uc->mx);
		uc->stop = 1;
		for (k = 0; k < srv_n(uc); k++)
			pthread_cond_broadcast(&uc->srv[k].cv);
		pthread_cond_broadcast(&uc->wcv);
		pthread_cond_broadcast(&uc->prcv);
		pthread_mutex_unlock(&uc->mx);
		/* after stop: the workers are gone, and the sweep's end waits for them or for it */
		if (uc->drain_joinable) {
			pthread_join(uc->drain_thr, NULL);
			uc->drain_joinable = 0;
		}
		if (uc->upf_joinable) {
			pthread_join(uc->upf_thr, NULL);
			uc->upf_joinable = 0;
		}
		if (uc->has_wthr) {
			pthread_join(uc->wthr, NULL);
			uc->has_wthr = 0;
		}
		if (uc->has_rthr) {
			pthread_join(uc->rthr, NULL);
			uc->has_rthr = 0;
		}
		for (k = 0; k < srv_n(uc); k++) {
			struct up_srv *s = &uc->srv[k];

			for (j = 0; j < s->nthr; j++)
				pthread_join(s->thr[j], NULL);
			s->nthr = 0;
			if (s->has_inv) {
				pthread_join(s->inv_thr, NULL);
				s->has_inv = 0;
			}
		}
		/* the topology threads, after every thread that may start them */
		if (uc->sen_joinable) {
			pthread_join(uc->sen_thr, NULL);
			uc->sen_joinable = 0;
		}
		if (uc->cl_joinable) {
			pthread_join(uc->cl_thr, NULL);
			uc->cl_joinable = 0;
		}
	}
}

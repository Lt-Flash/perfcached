/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* uppull.c - a peer's pull answered after the fetch, and a forwarded write run through at the
 * owner: the queues the cluster thread drains to send the answers and acks */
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
#include "upwgate.h"
#include "uppull.h"

/* ---- a pull answered after the fetch: in shard mode the owner fetches a through key a peer
 * pulled (op_get_miss); the cluster thread, the only sender on its socket, sends the M_PULL_RSP */
static struct {
	pthread_mutex_t mx;
	struct up_pull **q;
	int n, cap;
} PA = { PTHREAD_MUTEX_INITIALIZER, NULL, 0, 0 };

void pa_push(struct up_pull *p)
{
	pthread_mutex_lock(&PA.mx);
	if (PA.n == PA.cap) {
		int nc = PA.cap ? PA.cap * 2 : 32;
		struct up_pull **nq = realloc(PA.q, (size_t)nc * sizeof *nq);

		if (!nq) {
			pthread_mutex_unlock(&PA.mx);
			relay_free(p->relay);
			free(p);                   /* the asker's slot times out */
			return;
		}
		PA.q = nq;
		PA.cap = nc;
	}
	PA.q[PA.n++] = p;
	pthread_mutex_unlock(&PA.mx);      /* the cluster loop's next beat takes it */
}

int pc_upstream_pull_fetch(const char *col, size_t collen, const char *key,
		size_t klen, uint32_t addr, uint16_t port, uint32_t req)
{
	struct up_col *uc = ncols ? col_of(col, collen) : NULL;
	struct up_req *r;
	struct up_pull *p;

	if (!uc || klen > INT_MAX || !allowed(uc, key, klen))
		return 0;
	{
		/* the owner's negative marker answers a pull as it answers a client's read: a key
		 * every upstream said is absent is not fetched again within upstream_negative_ms */
		pcache_htable_t *ht = pc_store_find(uc->name, uc->nlen);
		unsigned char fl = 0, mark = 0;
		unsigned int exp = 0;
		str k;

		k.s = (char *)key;
		k.len = (int)klen;
		if (ht && pcache_ht_shadow_peek(ht, &k, &fl, &mark, &exp) == 0 &&
		    (fl & PCACHE_F_UPMARK) && mark == PCACHE_UPMARK_ABSENT) {
			ST_ADD(uc->neg_hits, 1);
			return 0;
		}
	}
	r = calloc(1, sizeof *r);
	p = malloc(sizeof *p + klen);
	if (!r || !p) {
		free(r);
		free(p);
		return 0;
	}
	p->addr = addr;
	p->port = port;
	p->req = req;
	p->col = uc->idx;
	p->relay = NULL;
	p->klen = klen;
	memcpy(p->key, key, klen);
	r->worker = -1;
	r->status = PC_UPV_OK;
	r->id = __atomic_fetch_add(&next_id, 1, __ATOMIC_RELAXED);
	r->pull = p;
	pthread_mutex_lock(&uc->mx);
	if (join_key(uc, key, klen, r, 0, -1, 1) != 0 || !r->left) {
		pthread_mutex_unlock(&uc->mx);
		free(r);
		free(p);
		return 0;
	}
	ST_ADD(uc->pull_fetches, 1);
	pthread_mutex_unlock(&uc->mx);
	return 1;
}

int pc_upstream_pull_answer_take(uint32_t *addr, uint16_t *port, uint32_t *req,
		char *col, size_t ccap, size_t *collen, char *key, size_t kcap,
		size_t *klen)
{
	/* a copy that found no room, answered to the pull_serve after this (the cluster thread's reads)
	 * until the next take */
	static __thread struct pcache_relay *pa_live;
	struct up_pull *p;
	struct up_col *uc;

	if (pa_live) {
		pcache_ht_set_relay(NULL, NULL);
		relay_free(pa_live);
		pa_live = NULL;
	}
	pthread_mutex_lock(&PA.mx);
	if (!PA.n) {
		pthread_mutex_unlock(&PA.mx);
		return 0;
	}
	p = PA.q[0];
	memmove(PA.q, PA.q + 1, (size_t)(PA.n - 1) * sizeof *PA.q);
	PA.n--;
	pthread_mutex_unlock(&PA.mx);
	uc = p->col >= 0 && p->col < ncols ? &up_cols[p->col] : NULL;
	if (!uc || uc->nlen >= ccap || p->klen >= kcap) {
		relay_free(p->relay);
		free(p);
		return pc_upstream_pull_answer_take(addr, port, req, col, ccap,
			collen, key, kcap, klen);
	}
	if (p->relay) {
		pa_live = p->relay;
		pcache_ht_set_relay(pc_store_find(uc->name, uc->nlen), pa_live);
	}
	*addr = p->addr;
	*port = p->port;
	*req = p->req;
	memcpy(col, uc->name, uc->nlen);
	col[uc->nlen] = 0;
	*collen = uc->nlen;
	memcpy(key, p->key, p->klen);
	*klen = p->klen;
	free(p);
	return 1;
}

/* ---- a forwarded write run through at the owner: the Redis command the op means goes to the writer,
 * wt_apply stores what Redis holds here, the asker gets ok/newval (a master refusal is ok 0) ---- */
static struct {
	pthread_mutex_t mx;
	struct up_fwd_ack {
		uint32_t addr;
		uint16_t port;
		uint32_t req;
		int ok;
		long long newval;
	} *q;
	int n, cap;
} FA = { PTHREAD_MUTEX_INITIALIZER, NULL, 0, 0 };

static void fa_queue(uint32_t addr, uint16_t port, uint32_t req, int ok,
		long long newval)
{
	struct up_fwd_ack *a;

	pthread_mutex_lock(&FA.mx);
	if (FA.n == FA.cap) {
		int nc = FA.cap ? FA.cap * 2 : 32;
		struct up_fwd_ack *nq = realloc(FA.q, (size_t)nc * sizeof *nq);

		if (!nq) {
			pthread_mutex_unlock(&FA.mx);
			return;                    /* the asker's slot times out */
		}
		FA.q = nq;
		FA.cap = nc;
	}
	a = &FA.q[FA.n++];
	a->addr = addr;
	a->port = port;
	a->req = req;
	a->ok = ok;
	a->newval = newval;
	pthread_mutex_unlock(&FA.mx);      /* the cluster loop's next beat sends it */
}

/* the forward plane's answer to what Redis said (handle_fwd_op's ok/newval
 * for each op, with the master deciding instead of the holder's table) */
void fa_push(struct up_fwd *f, const struct up_done *d)
{
	int iserr = d->wst == UPW_R_ERR ||
		(d->val && d->vlen > 0 && (d->val[0] == '-' || d->val[0] == '!'));
	int ok = 0;
	long long nv = 0;

	if (iserr) {
		if (d->val && strstr(d->val, "WRONGTYPE"))
			nv = PC_FWD_E_TYPE;        /* the type error, typed */
	} else {
		switch (f->op) {
		case 0:                        /* SET: +OK */
		case 1:                        /* DEL: the count */
		case 3:                        /* EXPIRE/PERSIST: 1 re-armed */
			ok = d->ival != 0;
			break;
		case 2:                        /* INCRBY/DECRBY: the new value */
			ok = 1;
			nv = d->ival;
			break;
		case 4: case 5:                /* SET NX/XX: decided; stored? */
			ok = 1;
			nv = d->ival != 0;
			break;
		default:
			break;
		}
	}
	fa_queue(f->addr, f->port, f->req, ok, nv);
	free(f);
}

int pc_upstream_fwd_through(const char *col, size_t collen, int op,
		const char *key, size_t klen, const char *val, size_t vlen,
		unsigned int ttl_rel, long long delta, uint32_t addr, uint16_t port,
		uint32_t req)
{
	struct up_col *uc = ncols ? col_of(col, collen) : NULL;
	const char *av[6], *a2[3];
	size_t al[6], l2[3];
	char tb[24], db[24];
	static const int k1[1] = { 1 };
	struct pc_upfw fw;
	struct up_wjob *j;
	struct up_fwd *f;
	int ac = 0, n2 = 0, guess = UPWG_STRING;

	if (!uc || !uc->through || op < 0 || op > 5 || !allowed(uc, key, klen))
		return 0;                      /* not a through key here: the usual forward */
	/* the Redis command the op means (handle_fwd_op's contract: ttl_rel in
	 * seconds, PCACHE_EXP_PRESERVE keeps the key's, 0 none) */
	switch (op) {
	case 0: case 4: case 5:
		av[ac] = "SET"; al[ac++] = 3;
		av[ac] = key; al[ac++] = klen;
		av[ac] = val; al[ac++] = vlen;
		if (op != 0) {
			av[ac] = op == 4 ? "NX" : "XX";
			al[ac++] = 2;
		}
		if (ttl_rel && ttl_rel != PCACHE_EXP_PRESERVE) {
			av[ac] = "EX"; al[ac++] = 2;
			av[ac] = tb;
			al[ac++] = (size_t)snprintf(tb, sizeof tb, "%u", ttl_rel);
		}
		break;
	case 1:
		av[ac] = "DEL"; al[ac++] = 3;
		av[ac] = key; al[ac++] = klen;
		guess = UPWG_GONE;
		break;
	case 2:
		/* LLONG_MIN has no positive twin: it goes as a negative increment */
		av[ac] = delta < 0 && delta != LLONG_MIN ? "DECRBY" : "INCRBY";
		al[ac++] = 6;
		av[ac] = key; al[ac++] = klen;
		av[ac] = db;
		al[ac++] = (size_t)snprintf(db, sizeof db, "%lld",
			delta < 0 && delta != LLONG_MIN ? -delta : delta);
		if (ttl_rel != PCACHE_EXP_PRESERVE) {
			a2[0] = ttl_rel ? "EXPIRE" : "PERSIST";
			l2[0] = ttl_rel ? 6 : 7;
			a2[1] = key;
			l2[1] = klen;
			n2 = 2;
			if (ttl_rel) {
				a2[2] = tb;
				l2[2] = (size_t)snprintf(tb, sizeof tb, "%u", ttl_rel);
				n2 = 3;
			}
		}
		break;
	case 3:
		if (ttl_rel && ttl_rel != PCACHE_EXP_PRESERVE) {
			av[ac] = "EXPIRE"; al[ac++] = 6;
			av[ac] = key; al[ac++] = klen;
			av[ac] = tb;
			al[ac++] = (size_t)snprintf(tb, sizeof tb, "%u", ttl_rel);
		} else {
			av[ac] = "PERSIST"; al[ac++] = 7;
			av[ac] = key; al[ac++] = klen;
		}
		break;
	}
	memset(&fw, 0, sizeof fw);
	fw.argc = ac;
	fw.argv = av;
	fw.argl = al;
	fw.argc2 = n2;
	fw.argv2 = a2;
	fw.argl2 = l2;
	fw.nk = 1;
	fw.kidx = k1;
	fw.guess = guess;
	j = wt_job_new(&fw);
	f = j ? malloc(sizeof *f) : NULL;
	if (!j || !f) {
		wt_job_free(j);
		free(f);
		return -1;                     /* refused now: the asker hears no */
	}
	f->addr = addr;
	f->port = port;
	f->req = req;
	f->op = op;
	j->fwd = f;
	j->worker = inv_worker();
	j->id = __atomic_fetch_add(&next_id, 1, __ATOMIC_RELAXED);
	if (!j->id)
		j->id = __atomic_fetch_add(&next_id, 1, __ATOMIC_RELAXED);
	pthread_mutex_lock(&uc->mx);
	if (j->worker < 0 ||
	    uc->wq_n + __atomic_load_n(&uc->w_inflight, __ATOMIC_RELAXED) >=
	    uc->wq_max) {
		static const char qmsg[] = "upstream: the write-through queue is "
			"full - a peer's forwarded write not applied";

		pthread_mutex_unlock(&uc->mx);
		ST_ADD(uc->wt_qfull, 1);
		wt_err_add(uc, "refused", av[0], al[0], key, klen, qmsg,
			sizeof qmsg - 1);
		wt_job_free(j);
		free(f);
		return -1;
	}
	wt_queue(uc, j);
	pthread_mutex_unlock(&uc->mx);
	ST_ADD(uc->fwd_through, 1);
	return 1;
}

int pc_upstream_fwd_ack_take(uint32_t *addr, uint16_t *port, uint32_t *req,
		int *ok, long long *newval)
{
	struct up_fwd_ack a;

	pthread_mutex_lock(&FA.mx);
	if (!FA.n) {
		pthread_mutex_unlock(&FA.mx);
		return 0;
	}
	a = FA.q[0];
	memmove(FA.q, FA.q + 1, (size_t)(FA.n - 1) * sizeof *FA.q);
	FA.n--;
	pthread_mutex_unlock(&FA.mx);
	*addr = a.addr;
	*port = a.port;
	*req = a.req;
	*ok = a.ok;
	*newval = a.newval;
	return 1;
}

const char *pc_upstream_pull_lost(const char *col, size_t collen,
		const char *key, size_t klen)
{
	struct up_col *uc = ncols ? col_of(col, collen) : NULL;
	pcache_htable_t *ht;

	if (!uc || uc->on_error != PC_UP_ON_ERROR_ERROR || !allowed(uc, key, klen))
		return NULL;
	ht = pc_store_find(uc->name, uc->nlen);
	if (!ht || !through_elsewhere(ht, col, collen, key, klen))
		return NULL;
	return "upstream: the read-through fetch failed (upstream unreachable "
		"or timed out)";
}

int pc_upstream_pull_extra_ms(const char *col, size_t collen)
{
	struct up_col *uc = ncols ? col_of(col, collen) : NULL;

	return uc ? uc->timeout_ms + 100 : 0;              /* read-only too */
}

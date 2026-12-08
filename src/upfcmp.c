/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upfcmp.c - what Redis's value replaces: an upfill's declined NX compared with what the sweep
 * offered, on the sweep's thread; the writer hands it copies over a bounded queue */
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
#include "upfcmp.h"

/* ---- what Redis's value replaces: an upfill whose NX Redis declined compares Redis's value with
 * the one the sweep offered (same, retimed, differed); `upfill <col> check` only compares ---- */
#define UPF_SAME     0
#define UPF_RETIMED  1
#define UPF_DIFFERED 2
#define UPF_MISSING  3                 /* check: Redis lacks it - a run writes it */
#define UPF_EXP_SLACK 2                /* ticks: the PTTL's rounding */

#define UPF_UNCOMPARED 4                /* not decided: counted apart */
#define UPF_HOW_TEXT   0                /* the bytes (or the text pass) said */
#define UPF_HOW_WALKED 1                /* a document walked */

/* Redis's read-back against what the fleet had: UPF_*; *@how the path */
static int upf_compare(const char *v, size_t vl, int json, unsigned int exp,
		const struct up_rb *rb, int *how)
{
	int same, walked = 0;

	*how = UPF_HOW_TEXT;
	if (rb->what == UPRB_GONE)
		return UPF_MISSING;
	if (rb->what != UPRB_VALUE)
		return UPF_DIFFERED;           /* a type the fleet cannot hold */
	if (!!(rb->fl & PCACHE_F_JSON) != !!json || (rb->fl & PCACHE_F_HASH))
		return UPF_DIFFERED;
	same = json ? up_json_same(v, vl, rb->val, rb->vlen, &walked) :
		vl == rb->vlen && !memcmp(v, rb->val, vl);
	if (walked)
		*how = UPF_HOW_WALKED;
	if (same < 0)
		return UPF_UNCOMPARED;
	if (!same)
		return UPF_DIFFERED;
	if (!exp != !rb->exp)
		return UPF_RETIMED;
	if (exp && (exp > rb->exp ? exp - rb->exp : rb->exp - exp) > UPF_EXP_SLACK)
		return UPF_RETIMED;
	return UPF_SAME;
}

/* "never" or "in N s" */
static void upf_exp_txt(char *d, size_t dn, unsigned int exp)
{
	unsigned int now = get_ticks();

	if (!exp)
		snprintf(d, dn, "never");
	else
		snprintf(d, dn, "in %u s", exp > now ? exp - now : 0);
}

/* count one comparison; a differing value is named (never its bytes: a collection may hold
 * credentials), at most UPF_NAME_MAX a sweep; in a check a key Redis lacks means a run writes it */
void upf_judge(struct up_col *uc, const char *k, size_t kl,
		const char *v, size_t vl, int json, unsigned int exp,
		const struct up_rb *rb)
{
	int how, r = upf_compare(v, vl, json, exp, rb, &how);
	char kb[128], e1[24], e2[24];

	if (r == UPF_MISSING && !uc->upf_check)
		r = UPF_DIFFERED;              /* declined, then deleted: gone here too */
	if (r == UPF_UNCOMPARED) {         /* never folded into differed */
		ST_ADD(uc->upf_uncompared, 1);
		return;
	}
	if (r != UPF_MISSING)              /* how a verdict on a key Redis had came */
		ST_ADD(*(how == UPF_HOW_WALKED ? &uc->upf_cmp_walked :
			&uc->upf_cmp_text), 1);
	ST_ADD(*(r == UPF_SAME ? &uc->upf_same : r == UPF_RETIMED ?
		&uc->upf_retimed : r == UPF_MISSING ? &uc->upf_missing :
		&uc->upf_differed), 1);
	if (r != UPF_DIFFERED)
		return;
	if (__atomic_fetch_add(&uc->upf_named, 1, __ATOMIC_RELAXED) >=
	    UPF_NAME_MAX)
		return;
	wt_asc(kb, sizeof kb, k, kl);
	upf_exp_txt(e1, sizeof e1, exp);
	if (rb->what != UPRB_VALUE) {
		LM_NOTICE("collection '%s': upfill%s: Redis %s '%s' - %s\n",
			uc->name, uc->upf_check ? " check" : "",
			rb->what == UPRB_GONE ? "no longer holds" :
			"holds a type the fleet cannot keep for", kb,
			uc->upf_check ? "a run would drop the fleet's copy" :
			"the fleet's copy is dropped on every member");
		return;
	}
	upf_exp_txt(e2, sizeof e2, rb->exp);
	LM_NOTICE("collection '%s': upfill%s: Redis holds '%s' with another "
		"value - %s (the fleet: %s, %zu bytes, expires %s; Redis: %s, "
		"%zu bytes, expires %s)\n", uc->name, uc->upf_check ? " check" : "",
		kb, uc->upf_check ? "a run would replace the fleet's with it" :
		"it replaces the fleet's on every member", json ? "a document" :
		"a string", vl, e1, (rb->fl & PCACHE_F_JSON) ? "a document" :
		(rb->fl & PCACHE_F_HASH) ? "a hash" : "a string", rb->vlen, e2);
}

/* ---- the comparison on the sweep's own thread: the writer hands it copies over a bounded queue and
 * goes on (a document's walk there held the clients' writes); what does not fit is uncompared ---- */
#define UPF_CQ_MAX   1024
#define UPF_CQ_BYTES (8u << 20)

struct upf_cj {
	struct upf_cj *next;
	char *key, *val;
	size_t klen, vlen, bytes;
	int json;
	unsigned int exp;
	struct up_rb rb;                   /* Redis's: what, its own val copy */
};

static void upf_cj_free(struct upf_cj *c)
{
	free(c->key);
	free(c->val);
	free(c->rb.val);
	free(c);
}

/* the writer: one declined NX's comparison to the sweep's thread */
void upf_handoff(struct up_col *uc, const struct up_wjob *j,
		const struct up_rb *rb)
{
	const char *v = j->argv[j->upf_vi];
	size_t vl = j->argl[j->upf_vi], rl = rb->what == UPRB_VALUE ? rb->vlen : 0;
	size_t bytes = rb->klen + vl + rl;
	struct upf_cj *c;
	int fits;

	/* a look without the lock first: a full queue costs no allocation */
	if (__atomic_load_n(&uc->upf_qn, __ATOMIC_RELAXED) >= UPF_CQ_MAX ||
	    __atomic_load_n(&uc->upf_qbytes, __ATOMIC_RELAXED) + bytes >
	    UPF_CQ_BYTES || !(c = calloc(1, sizeof *c)))
		goto uncompared;
	c->key = malloc(rb->klen ? rb->klen : 1);
	c->val = malloc(vl ? vl : 1);
	c->rb.val = malloc(rl ? rl : 1);   /* a byte for an empty value too */
	if (!c->key || !c->val || !c->rb.val) {
		upf_cj_free(c);
		goto uncompared;
	}
	memcpy(c->key, rb->key, rb->klen);
	memcpy(c->val, v, vl);
	if (rl)
		memcpy(c->rb.val, rb->val, rl);
	c->klen = rb->klen;
	c->vlen = vl;
	c->json = j->json;
	c->exp = j->upf_exp;
	c->rb.what = rb->what;
	c->rb.vlen = rl;
	c->rb.exp = rb->exp;
	c->rb.fl = rb->fl;
	c->bytes = bytes;
	pthread_mutex_lock(&uc->upf_qmx);
	fits = uc->upf_qn < UPF_CQ_MAX && uc->upf_qbytes + bytes <= UPF_CQ_BYTES;
	if (fits) {
		if (uc->upf_qt)
			uc->upf_qt->next = c;
		else
			uc->upf_qh = c;
		uc->upf_qt = c;
		__atomic_store_n(&uc->upf_qn, uc->upf_qn + 1, __ATOMIC_RELAXED);
		__atomic_store_n(&uc->upf_qbytes, uc->upf_qbytes + bytes,
			__ATOMIC_RELAXED);
	}
	pthread_mutex_unlock(&uc->upf_qmx);
	if (fits)
		return;
	upf_cj_free(c);
uncompared:
	ST_ADD(uc->upf_uncompared, 1);
}

/* the sweep's thread: judge what the writer handed over (@judge 0: drop
 * it, at shutdown) */
void upf_drain_q(struct up_col *uc, int judge)
{
	struct upf_cj *c;

	for (;;) {
		pthread_mutex_lock(&uc->upf_qmx);
		c = uc->upf_qh;
		if (c) {
			uc->upf_qh = c->next;
			if (!uc->upf_qh)
				uc->upf_qt = NULL;
			__atomic_store_n(&uc->upf_qn, uc->upf_qn - 1,
				__ATOMIC_RELAXED);
			__atomic_store_n(&uc->upf_qbytes, uc->upf_qbytes - c->bytes,
				__ATOMIC_RELAXED);
		}
		pthread_mutex_unlock(&uc->upf_qmx);
		if (!c)
			return;
		if (judge)
			upf_judge(uc, c->key, c->klen, c->val, c->vlen, c->json,
				c->exp, &c->rb);
		upf_cj_free(c);
	}
}

/* a pacing sleep that keeps the comparisons moving */
void upf_nap(struct up_col *uc, int ms)
{
	upf_drain_q(uc, 1);
	nap_ms(ms);
}

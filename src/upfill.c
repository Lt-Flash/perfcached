/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upfill.c - upfill: the keys the fleet owns go to the master through the writer as NX writes
 * (Redis's value wins), on their own thread; `upfill <col> check` only compares */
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
#include "upfcmp.h"
#include "updrain.h"
#include "upfill.h"

/* ---- upfill: the keys the fleet owns (no companion "t"/"g") go to the master THROUGH THE WRITER as
 * SET/JSON.SET ... NX, so Redis's value wins; hashes, locks and rate limits are skipped ---- */

struct upf_keys {
	const struct up_col *uc;
	unsigned int now;
	str *k;
	int n, cap;
};

/* the walk of the COLLECTION: every live record inside upstream_prefixes; the companion is read
 * afterwards (upf_filter) with no lock held, not under this bucket lock */
static int upf_collect(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *ctx)
{
	struct upf_keys *uk = ctx;

	(void)val;
	if ((mt && mt->expires && mt->expires <= uk->now) ||
	    !allowed(uk->uc, key->s, (size_t)key->len))
		return 0;
	if (uk->n == uk->cap) {
		int nc = uk->cap ? uk->cap * 2 : 256;
		str *nk = realloc(uk->k, (size_t)nc * sizeof *nk);

		if (!nk)
			return 0;
		uk->k = nk;
		uk->cap = nc;
	}
	uk->k[uk->n].s = malloc((size_t)key->len ? (size_t)key->len : 1);
	if (!uk->k[uk->n].s)
		return 0;
	memcpy(uk->k[uk->n].s, key->s, (size_t)key->len);
	uk->k[uk->n].len = key->len;
	uk->n++;
	return 0;
}

/* keep the keys whose state Redis does not hold: no companion entry, or
 * "1" (taken over); drop "t" (written through) and "g" (found gone) */
static void upf_filter(struct up_col *uc, struct upf_keys *uk)
{
	pcache_htable_t *nf = pc_store_find(uc->nf, uc->nflen);
	int i, n = 0;

	for (i = 0; i < uk->n; i++) {
		str v = { NULL, 0 };
		unsigned int exp = 0;
		unsigned char fl = 0;
		int m = 0;

		if (nf && pcache_ht_fetch_ex(nf, &uk->k[i], &v, &exp, &fl) == 0) {
			m = v.len > 0 ? (unsigned char)v.s[0] : 0;
			free(v.s);
		}
		if (m == 't' || m == 'g') {
			free(uk->k[i].s);
			continue;
		}
		uk->k[n++] = uk->k[i];
	}
	uk->n = n;
}

static void upf_gather(struct up_col *uc, struct upf_keys *uk)
{
	int q = qs_in();                   /* the walk is one turn (the sweep's and the writer's) */
	pcache_htable_t *ht = pc_store_find(uc->name, uc->nlen);

	memset(uk, 0, sizeof *uk);
	uk->uc = uc;
	uk->now = get_ticks();
	if (ht) {
		pcache_ht_iter_meta(ht, upf_collect, uk);
		upf_filter(uc, uk);
	}
	qs_out(q);
}

/* @k's record, found afresh in a turn of its own: a sweep paces for minutes, and a resize or a
 * drop retires the table it found at its start.  0, or -1 none */
static int upf_fetch(struct up_col *uc, const str *k, str *v, unsigned int *exp,
		unsigned char *fl)
{
	int q = qs_in(), rc;
	pcache_htable_t *ht = pc_store_find(uc->name, uc->nlen);

	rc = ht && pcache_ht_fetch_ex(ht, k, v, exp, fl) == 0 ? 0 : -1;
	qs_out(q);
	return rc;
}

static void upf_release(struct upf_keys *uk)
{
	int i;

	for (i = 0; i < uk->n; i++)
		free(uk->k[i].s);
	free(uk->k);
	uk->k = NULL;
	uk->n = uk->cap = 0;
}

static int own_cmp(const void *a, const void *b)
{
	unsigned long long x = *(const unsigned long long *)a;
	unsigned long long y = *(const unsigned long long *)b;

	return x < y ? -1 : x > y;
}

/* the writer, a minute apart: how many keys the fleet still owns here - only a key unmarked at
 * this walk and the one before (a write in flight holds its record a moment before its "t") */
void wt_count_owned(struct up_col *uc)
{
	struct upf_keys uk;
	unsigned long long *h = NULL;
	long long n = 0;
	int i, j, l;

	upf_gather(uc, &uk);
	if (uk.n && !(h = malloc((size_t)uk.n * sizeof *h))) {
		upf_release(&uk);
		return;                        /* the last count stands */
	}
	for (i = 0; i < uk.n; i++) {
		unsigned long long x = 1469598103934665603ULL;   /* FNV-1a */

		for (l = 0; l < uk.k[i].len; l++)
			x = (x ^ (unsigned char)uk.k[i].s[l]) * 1099511628211ULL;
		h[i] = x;
	}
	if (uk.n > 1)
		qsort(h, (size_t)uk.n, sizeof *h, own_cmp);
	pthread_mutex_lock(&uc->own_mx);
	if (!uc->own_seen)
		n = uk.n;
	else
		for (i = 0, j = 0; i < uk.n && j < uc->own_prev_n; )
			if (h[i] < uc->own_prev[j])
				i++;
			else if (h[i] > uc->own_prev[j])
				j++;
			else {
				n++;
				i++;
				j++;
			}
	free(uc->own_prev);
	uc->own_prev = h;
	uc->own_prev_n = uk.n;
	uc->own_seen = 1;
	pthread_mutex_unlock(&uc->own_mx);
	__atomic_store_n(&uc->wt_owned, n, __ATOMIC_RELAXED);
	upf_release(&uk);
}

/* one owned key to the writer's queue: 0 queued, 1 skipped (its type),
 * -2 gone meanwhile, -1 out of memory */
static int upf_one(struct up_col *uc, const str *k, size_t *vlen)
{
	static const int k1[1] = { 1 };
	str v = { NULL, 0 };
	unsigned int exp = 0, now = get_ticks();
	unsigned char fl = 0;
	const char *av[6], *a2[3];
	size_t al[6], l2[3];
	char ms[24];
	struct pc_upfw fw;
	struct up_wjob *j;
	int ac = 0, ml = 0;

	if (upf_fetch(uc, k, &v, &exp, &fl) != 0)
		return -2;
	if (exp && exp <= now) {
		free(v.s);
		return -2;
	}
	if (fl & (PCACHE_F_HASH | PCACHE_F_RL | PCACHE_F_LOCK)) {
		free(v.s);
		return 1;
	}
	if (exp)
		ml = snprintf(ms, sizeof ms, "%lld", (long long)(exp - now) * 1000);
	memset(&fw, 0, sizeof fw);
	if (fl & PCACHE_F_JSON) {
		av[ac] = "JSON.SET"; al[ac++] = 8;
		av[ac] = k->s; al[ac++] = (size_t)k->len;
		av[ac] = "$"; al[ac++] = 1;
		av[ac] = v.s; al[ac++] = (size_t)v.len;
		av[ac] = "NX"; al[ac++] = 2;
		if (ml > 0) {                  /* sent only if the NX applied */
			a2[0] = "PEXPIRE"; l2[0] = 7;
			a2[1] = k->s; l2[1] = (size_t)k->len;
			a2[2] = ms; l2[2] = (size_t)ml;
			fw.argc2 = 3;
			fw.argv2 = a2;
			fw.argl2 = l2;
		}
		fw.json = 1;
		fw.guess = PC_UPFW_JSON;
	} else {
		av[ac] = "SET"; al[ac++] = 3;
		av[ac] = k->s; al[ac++] = (size_t)k->len;
		av[ac] = v.s; al[ac++] = (size_t)v.len;
		av[ac] = "NX"; al[ac++] = 2;
		if (ml > 0) {
			av[ac] = "PX"; al[ac++] = 2;
			av[ac] = ms; al[ac++] = (size_t)ml;
		}
		fw.guess = PC_UPFW_STRING;
	}
	fw.argc = ac;
	fw.argv = av;
	fw.argl = al;
	fw.nk = 1;
	fw.kidx = k1;
	j = wt_job_new(&fw);
	*vlen = (size_t)v.len;             /* what the byte rate counts */
	free(v.s);
	if (!j)
		return -1;
	j->upfill = 1;
	j->upf_vi = (fl & PCACHE_F_JSON) ? 3 : 2;  /* SET k v / JSON.SET k $ v */
	j->upf_exp = exp;
	/* its read-back is applied on a registered worker (there is no worker 0) */
	j->worker = inv_worker();
	if (j->worker < 0) {
		wt_job_free(j);
		return -1;
	}
	j->id = __atomic_fetch_add(&next_id, 1, __ATOMIC_RELAXED);
	if (!j->id)
		j->id = __atomic_fetch_add(&next_id, 1, __ATOMIC_RELAXED);
	pthread_mutex_lock(&uc->mx);
	wt_queue(uc, j);
	pthread_mutex_unlock(&uc->mx);
	return 0;
}

/* `check`: one owned key read from the master on the sweep's own untracked RESP2 connection and
 * compared, nothing applied.  0 compared, 1 skipped (its type), -2 gone here, -1 the read failed */
static int upf_check_one(struct up_col *uc, struct uconn *c, const str *k,
		size_t *vlen)
{
	str v = { NULL, 0 };
	unsigned int exp = 0, now = get_ticks();
	unsigned char fl = 0;
	struct up_rb rb;
	long long dl;
	int json, g;

	if (upf_fetch(uc, k, &v, &exp, &fl) != 0)
		return -2;
	if (exp && exp <= now) {
		free(v.s);
		return -2;
	}
	if (fl & (PCACHE_F_HASH | PCACHE_F_RL | PCACHE_F_LOCK)) {
		free(v.s);
		return 1;
	}
	json = !!(fl & PCACHE_F_JSON);
	g = json ? UPWG_JSON : UPWG_STRING;
	*vlen = (size_t)v.len;
	dl = now_ms() + uc->timeout_ms;
	memset(&rb, 0, sizeof rb);
	if ((c->fd < 0 && uc_connect(c, dl) != 0) ||
	    rb_send(c, dl, k->s, (size_t)k->len, g) != 0 ||
	    rb_read(c, dl, k->s, (size_t)k->len, g, &rb) != 0) {
		uc_close(c);
		free(rb.key);
		free(rb.val);
		free(v.s);
		return -1;
	}
	if (rb.what != UPRB_GONE)
		ST_ADD(uc->upf_kept, 1);
	upf_judge(uc, k->s, (size_t)k->len, v.s, (size_t)v.len, json, exp, &rb);
	free(rb.key);
	free(rb.val);
	free(v.s);
	return 0;
}

static void *upf_main(void *arg)
{
	struct up_col *uc = arg;
	struct upf_keys uk;
	struct uconn c;
	long long t0 = now_ms(), done = 0;
	int i, m, q, have;

	/* a check reads the writer's master itself */
	memset(&c, 0, sizeof c);
	c.uc = uc;
	c.fd = -1;
	c.notrack = 1;
	c.wr = 1;
	m = __atomic_load_n(&uc->w_master, __ATOMIC_RELAXED);
	c.s = m >= 0 ? &uc->srv[m] : NULL;
#ifdef __linux__
	{
		char tn[16];

		snprintf(tn, sizeof tn, "pc-upf-%.8s", uc->name);
		prctl(PR_SET_NAME, (unsigned long)tn, 0, 0, 0);
	}
#endif
	pc_qs_attach();                    /* a line: the tables it reads are found in turns */
	q = qs_in();
	have = pc_store_find(uc->name, uc->nlen) && pc_store_find(uc->nf, uc->nflen);
	qs_out(q);
	if (have)
		upf_gather(uc, &uk);
	else
		memset(&uk, 0, sizeof uk);
	uc->upf_found = (unsigned long long)uk.n;
	if (uc->upf_check)
		LM_NOTICE("collection '%s': upfill check starts - %d key(s) the "
			"fleet owned before write-through, each read from the "
			"master and compared, nothing written (at most %d keys and "
			"%d MB a second)\n", uc->name, uk.n, uc->drain_rate,
			uc->drain_mb_rate);
	else
		LM_NOTICE("collection '%s': the upfill sweep starts - %d key(s) "
			"the fleet owned before write-through, each written to the "
			"master unless Redis has it (at most %d keys and %d MB a "
			"second)\n", uc->name, uk.n, uc->drain_rate,
			uc->drain_mb_rate);
	for (i = 0; i < uk.n && !uc->upf_stop && !uc->stop; i++) {
		int r;
		size_t vl = 0;

		if (uc->upf_check) {           /* counted as compared */
			r = c.s ? upf_check_one(uc, &c, &uk.k[i], &vl) : -1;
			if (r == 1)
				ST_ADD(uc->upf_skipped, 1);
			else if (r == -2)
				ST_ADD(uc->upf_gone, 1);
			else if (r == -1) {
				ST_ADD(uc->upf_errors, 1);
				nap_ms(250);       /* not once a key at a dead master */
			}
		} else {
			/* half the write queue at most: the clients' writes keep room */
			while (!uc->upf_stop && !uc->stop &&
			       uc->wq_n + __atomic_load_n(&uc->w_inflight,
			       __ATOMIC_RELAXED) >= (uc->wq_max + 1) / 2)
				upf_nap(uc, 5);    /* comparisons go on */
			if (uc->upf_stop || uc->stop)
				break;
			r = upf_one(uc, &uk.k[i], &vl);
			ST_ADD(*(r == 0 ? &uc->upf_queued : r == 1 ?
				&uc->upf_skipped : r == -2 ? &uc->upf_gone :
				&uc->upf_errors), 1);
			upf_drain_q(uc, 1);
		}
		done++;
		if (r == 0)
			__atomic_add_fetch(&uc->upf_bytes, (long long)vl,
				__ATOMIC_RELAXED);
		{
			/* the caps, keys and bytes */
			long long want = sweep_due(uc, t0, done,
				__atomic_load_n(&uc->upf_bytes, __ATOMIC_RELAXED));

			while (now_ms() < want && !uc->upf_stop && !uc->stop)
				upf_nap(uc, (int)(want - now_ms() < 50 ?
					want - now_ms() : 50));
		}
	}
	upf_release(&uk);
	uc_close(&c);
	free(c.buf);
	/* the writer finishes what was queued before the state is final, and every comparison it
	 * handed over is made */
	while (!uc->stop && ST_GET(uc->upf_answered) < ST_GET(uc->upf_queued))
		upf_nap(uc, 10);
	upf_drain_q(uc, !uc->stop);
	up_json_release();                 /* this thread's walk buffer, after its last comparison */
	/* the count before the state: "done" means fleet_owned already says what is left */
	wt_count_owned(uc);
	uc->upf_state = uc->upf_stop ? UPDR_STOPPED : UPDR_DONE;
	uc->upf_t1 = (long long)time(NULL);
	if (uc->upf_check)
		LM_NOTICE("collection '%s': upfill check %s - %llu found: %llu "
			"Redis lacks (a run writes them), %llu Redis holds the same, "
			"%llu the same with another expiry, %llu differently (a run "
			"replaces the fleet's with Redis's), %llu not compared; "
			"%llu skipped (a hash, a rate-limit or a lock record), %llu "
			"gone, %llu errors%s\n",
			uc->name, updr_name[uc->upf_state], ST_GET(uc->upf_found),
			ST_GET(uc->upf_missing), ST_GET(uc->upf_same),
			ST_GET(uc->upf_retimed), ST_GET(uc->upf_differed),
			ST_GET(uc->upf_uncompared),
			ST_GET(uc->upf_skipped), ST_GET(uc->upf_gone),
			ST_GET(uc->upf_errors), uc->upf_named > UPF_NAME_MAX ?
			" - more keys differed than the log names" : "");
	else
		LM_NOTICE("collection '%s': the upfill sweep %s - %llu found, %llu "
			"written to the master, %llu Redis had (%llu the same, %llu "
			"the same with another expiry, %llu differently - Redis's "
			"value replaced the fleet's on every member - and %llu not "
			"compared), %llu skipped (a hash, a rate-limit or a lock "
			"record), %llu gone, %llu errors%s\n", uc->name,
			updr_name[uc->upf_state],
			ST_GET(uc->upf_found), ST_GET(uc->upf_written),
			ST_GET(uc->upf_kept), ST_GET(uc->upf_same),
			ST_GET(uc->upf_retimed), ST_GET(uc->upf_differed),
			ST_GET(uc->upf_uncompared),
			ST_GET(uc->upf_skipped), ST_GET(uc->upf_gone),
			ST_GET(uc->upf_errors), uc->upf_named > UPF_NAME_MAX ?
			" - more keys differed than the log names" : "");
	pc_qs_detach();
	return NULL;
}

/* PERFCACHED_TEST_UPFILL_CTL_MS: a start waits this long between its checks and the start */
static int upf_ctl_ms(void)
{
	static int v = -1;

	if (v < 0) {
		const char *e = getenv("PERFCACHED_TEST_UPFILL_CTL_MS");

		v = e && atoi(e) > 0 ? atoi(e) : 0;
	}
	return v;
}

static int upfill_ctl(struct up_col *uc, int stop, int check, const char **msg);

/* two privileged clients on two workers: one checks and starts at a time */
static pthread_mutex_t upf_ctl_mx = PTHREAD_MUTEX_INITIALIZER;

int pc_upstream_upfill_ctl(const char *col, size_t collen, int stop,
		int check, const char **msg)
{
	struct up_col *uc = col_of(col, collen);
	int rc;

	pthread_mutex_lock(&upf_ctl_mx);
	rc = upfill_ctl(uc, stop, check, msg);
	pthread_mutex_unlock(&upf_ctl_mx);
	return rc;
}

static int upfill_ctl(struct up_col *uc, int stop, int check, const char **msg)
{
	if (!uc) {
		*msg = "this collection has no upstream";
		return -1;
	}
	if (stop) {
		if (uc->upf_state != UPDR_RUNNING) {
			*msg = "no upfill sweep is running";
			return -1;
		}
		uc->upf_stop = 1;
		*msg = "stopping";
		return 0;
	}
	if (!uc->through) {
		*msg = "the upfill sweep writes to the upstream's master - the "
			"collection needs upstream_writes = through";
		return -1;
	}
	if (uc->upf_state == UPDR_RUNNING) {
		*msg = "an upfill sweep is already running";
		return -1;
	}
	if (check && __atomic_load_n(&uc->cluster, __ATOMIC_ACQUIRE)) {
		*msg = "upfill check reads one master - not built for a Redis Cluster yet; "
			"the upfill itself writes each key to its slot's master";
		return -1;
	}
	if (check && __atomic_load_n(&uc->w_master, __ATOMIC_RELAXED) < 0) {
		*msg = "upfill check reads the upstream's master - the writer has "
			"none now (see upstream.write_through.state)";
		return -1;
	}
	if (upf_ctl_ms())
		nap_ms(upf_ctl_ms());
	if (uc->upf_joinable) {
		pthread_join(uc->upf_thr, NULL);
		uc->upf_joinable = 0;
	}
	uc->upf_stop = 0;
	uc->upf_check = check;
	uc->upf_same = uc->upf_retimed = uc->upf_differed = uc->upf_missing = 0;
	uc->upf_cmp_text = uc->upf_cmp_walked = uc->upf_uncompared = 0;
	__atomic_store_n(&uc->upf_bytes, 0, __ATOMIC_RELAXED);
	uc->upf_named = 0;
	uc->upf_state = UPDR_RUNNING;
	uc->upf_t0 = (long long)time(NULL);
	uc->upf_t1 = 0;
	uc->upf_found = uc->upf_queued = uc->upf_written = uc->upf_kept =
		uc->upf_skipped = uc->upf_gone = uc->upf_errors =
		uc->upf_answered = 0;
	if (pthread_create(&uc->upf_thr, NULL, upf_main, uc) != 0) {
		uc->upf_state = UPDR_FAILED;
		*msg = "cannot start the upfill thread";
		return -1;
	}
	uc->upf_joinable = 1;
	*msg = check ? "checking" : "started";
	return 0;
}

/* the refusal message when @col refuses writes, counted; NULL when it takes them.  Every mutation
 * path asks this, so a write the gate never classified (MSET, a CMD method) is refused too */
const char *pc_upstream_write_refusal(const char *col, size_t collen)
{
	struct up_col *uc;

	if (!ncols)
		return NULL;
	uc = col_of(col, collen);
	if (!uc || !uc->refuse)
		return NULL;
	ST_ADD(uc->writes_refused, 1);
	return uc->refuse_msg;
}

/* the same, not counted - for the cluster's config digest */
int pc_upstream_refuses_writes(const char *col, size_t collen)
{
	struct up_col *uc = ncols ? col_of(col, collen) : NULL;

	return uc && uc->refuse;
}

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* updrain.c - the drain sweep: every key the upstream holds under the prefixes, read and posted
 * to the workers to hold here, on its own thread; and its start/stop control */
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
#include "updrain.h"

/* ---- the drain sweep ----------------------------------------------------- */

#define DR_BATCH    256                /* keys per SCAN and per pipeline */
#define DR_INFLIGHT 8192               /* posted, not yet applied */

static int pull_worker;                /* round-robin over the workers */

/* when a sweep that has moved @done keys and @bytes since @t0 (mono ms) may go on: the later of
 * what upstream_drain_rate (keys) and upstream_drain_mb_rate (bytes) allow; 0 for either is no cap */
long long sweep_due(const struct up_col *uc, long long t0,
		long long done, long long bytes)
{
	long long a = uc->drain_rate > 0 ? t0 + done * 1000 / uc->drain_rate : 0;
	long long b = uc->drain_mb_rate > 0 ?
		t0 + bytes * 1000 / ((long long)uc->drain_mb_rate << 20) : 0;

	return a > b ? a : b;
}

/* hand one read key to a worker (it decides and writes) */
static void pull_post(struct up_col *uc, const char *k, size_t kl,
		const char *v, size_t vl, unsigned int exp, unsigned char fl)
{
	struct up_done d;
	int i, w = -1;

	while (__atomic_load_n(&uc->drain_inflight, __ATOMIC_RELAXED) >
	       DR_INFLIGHT && !uc->drain_stop)
		nap_ms(5);                     /* the workers are behind */
	for (i = 0; i < wq_n; i++) {
		int j = (pull_worker + i) % wq_n;

		if (wq[j].efd >= 0) {
			w = j;
			break;
		}
	}
	if (w < 0)
		return;
	pull_worker = w + 1;
	memset(&d, 0, sizeof d);
	d.kind = UPD_PULL;
	d.col = uc->idx;
	d.key = malloc(kl ? kl : 1);
	d.val = malloc(vl ? vl : 1);
	if (!d.key || !d.val) {
		free(d.key);
		free(d.val);
		ST_ADD(uc->dr_errors, 1);
		return;
	}
	memcpy(d.key, k, kl);
	memcpy(d.val, v, vl);
	d.klen = kl;
	d.vlen = vl;
	d.exp = exp;
	d.fl = fl;
	__atomic_add_fetch(&uc->dr_bytes, (long long)vl, __ATOMIC_RELAXED);
	__atomic_add_fetch(&uc->drain_inflight, 1, __ATOMIC_RELAXED);
	post_done(w, &d);
}

/* read one batch of keys: TYPE, PTTL and GET for all in one pipeline, then HGETALL / JSON.GET for
 * the hashes and documents in a second.  0, -3 key *@big's reply is over rv_max (the connection
 * stopped mid-reply), other <0 the connection failed (the batch is read again) */
static int drain_batch(struct uconn *c, char **ks, size_t *kl, int n, int *big)
{
	struct up_col *uc = c->uc;
	long long dl = now_ms() + uc->timeout_ms * 4LL + 50LL * n;
	unsigned char *kind;               /* 'h' hash, 'j' json, 0 done */
	unsigned int *exps;
	int i, rc = 0;

	if (n <= 0)                        /* a SCAN page may be empty */
		return 0;
	kind = calloc((size_t)n, 1);
	exps = calloc((size_t)n, sizeof *exps);
	if (!kind || !exps) {
		free(kind);
		free(exps);
		return -1;
	}
	for (i = 0; i < n; i++) {
		const char *a1[2] = { "TYPE", ks[i] }, *a2[2] = { "PTTL", ks[i] },
			*a3[2] = { "GET", ks[i] };
		size_t l1[2] = { 4, kl[i] }, l2[2] = { 4, kl[i] },
			l3[2] = { 3, kl[i] };

		if (send_cmd(c, dl, 2, a1, l1) != 0 ||
		    send_cmd(c, dl, 2, a2, l2) != 0 ||
		    send_cmd(c, dl, 2, a3, l3) != 0) {
			rc = -1;
			goto out;
		}
	}
	for (i = 0; i < n; i++) {
		struct rv ty, tt, gv;
		char tname[32];
		size_t tn;
		int gone;

		if ((rc = read_reply(c, &ty, dl)) != 0)
			goto fail;
		tn = ty.t == '+' && ty.len < sizeof tname ? ty.len : 0;
		memcpy(tname, ty.s ? ty.s : "", tn);
		tname[tn] = 0;
		rv_free(&ty);
		if ((rc = read_reply(c, &tt, dl)) != 0)
			goto fail;
		if ((rc = read_reply(c, &gv, dl)) != 0) {
			rv_free(&tt);
			goto fail;
		}
		ST_ADD(uc->dr_scanned, 1);
		gone = tt.t == ':' && tt.n == -2;
		exps[i] = tt.t == ':' && tt.n >= 0 ? pttl_ticks(tt.n) : 0;
		rv_free(&tt);                  /* an integer; an upstream may send anything */
		if (!strcmp(tname, "none") || gone) {
			exps[i] = 0;
			ST_ADD(uc->dr_absent, 1);
			rv_free(&gv);
			continue;
		}
		if (!strcmp(tname, "string")) {
			if (gv.t == '$' || gv.t == '+')
				pull_post(uc, ks[i], kl[i], gv.s, gv.len, exps[i], 0);
			else
				ST_ADD(uc->dr_absent, 1);
		} else if (!strcmp(tname, "hash")) {
			kind[i] = 'h';
		} else if (!strcmp(tname, "ReJSON-RL")) {
			kind[i] = 'j';
		} else {
			ST_ADD(uc->dr_wrongtype, 1);
		}
		rv_free(&gv);
	}
	/* the second pipeline: hashes and documents */
	for (i = 0; i < n; i++) {
		const char *a[2];
		size_t l[2];

		if (!kind[i])
			continue;
		a[0] = kind[i] == 'h' ? "HGETALL" : "JSON.GET";
		l[0] = strlen(a[0]);
		a[1] = ks[i];
		l[1] = kl[i];
		if (send_cmd(c, dl, 2, a, l) != 0) {
			rc = -1;
			goto out;
		}
	}
	for (i = 0; i < n; i++) {
		struct rv gv;

		if (!kind[i])
			continue;
		if ((rc = read_reply(c, &gv, dl)) != 0)
			goto fail;
		if (kind[i] == 'h') {
			unsigned char *rec = NULL;
			long rl;

			if ((gv.t != '%' && gv.t != '*') || !gv.nel) {
				ST_ADD(uc->dr_absent, 1);
			} else if ((rl = hash_record(&gv, &rec)) < 0) {
				ST_ADD(uc->dr_toobig, 1);
			} else {
				pull_post(uc, ks[i], kl[i], (char *)rec, (size_t)rl,
					exps[i], PCACHE_F_HASH);
				free(rec);
			}
		} else if (gv.t == '$') {
			pull_post(uc, ks[i], kl[i], gv.s, gv.len, exps[i],
				PCACHE_F_JSON);
		} else {
			ST_ADD(uc->dr_absent, 1);
		}
		rv_free(&gv);
	}
	goto out;
fail:
	*big = i;
	rc = rc == -3 ? -3 : -1;
out:
	free(kind);
	free(exps);
	return rc;
}

/* tests only: PERFCACHED_TEST_DRAIN_UNAPPLIED=1 counts one post at the sweep's end that no worker
 * applies, as when the workers stopped first - its end then waits for the shutdown */
static int drain_unapplied(void)
{
	static int v = -1;

	if (v < 0) {
		const char *e = getenv("PERFCACHED_TEST_DRAIN_UNAPPLIED");

		v = e && atoi(e) > 0;
	}
	return v;
}

static void *drain_main(void *arg)
{
	struct up_col *uc = arg;
	struct uconn c;
	struct up_srv *tg[PC_UP_MAX_SRV];
	long long t0 = now_ms(), done = 0;
	int p, t, ntg = 0, failures = 0;   /* tg: the servers swept, one a shard */
	int failed = 0;

	pc_qs_attach();                        /* each page's table is found in a turn */
	memset(&c, 0, sizeof c);
	c.uc = uc;
	pthread_mutex_lock(&uc->mx);           /* one that serves */
	if (uc->cluster && uc->cmap) {         /* a server of each shard, a SCAN each */
		for (t = 0; t < uc->cmap->nsh; t++)
			if ((tg[ntg] = pick_in(uc, NULL, uc->cmap->nodes[t])) != NULL)
				ntg++;
			else
				LM_WARN("collection '%s': the drain sweep has no server for shard %d of "
					"the Redis Cluster - its keys are not swept\n", uc->name, t);
	} else if ((tg[0] = pick(uc, NULL)) != NULL)
		ntg = 1;
	if (!ntg)
		tg[ntg++] = &uc->srv[0];
	pthread_mutex_unlock(&uc->mx);
	c.s = tg[0];
	c.fd = -1;
	/* never tracked: the sweep writes the collection, not the shadow (nothing to drop);
	 * tracking would make the upstream push an invalidation per later write to any key */
	c.notrack = 1;
	fill_capped = 0;
	fill_gen_set = 0;
#ifdef __linux__
	{
		char tn[16];

		snprintf(tn, sizeof tn, "pc-drn-%.8s", uc->name);
		prctl(PR_SET_NAME, (unsigned long)tn, 0, 0, 0);
	}
#endif
	LM_NOTICE("collection '%s': the drain sweep starts - every key the "
		"upstream holds under %d pattern(s), read and written here where "
		"the fleet has not taken it over (at most %d keys and %d MB a "
		"second)\n", uc->name, uc->npat, uc->drain_rate,
		uc->drain_mb_rate);
	for (p = 0; p < uc->npat * ntg && !uc->drain_stop; p++) {
		char cur[32] = "0";
		int q = p % uc->npat, more = 1;   /* the last page not read yet */          /* each pattern on each shard's server */
		unsigned int inc = __atomic_load_n(&tg[p / uc->npat]->incarn, __ATOMIC_ACQUIRE);

		if (c.s != tg[p / uc->npat] || (c.fd >= 0 && c.incarn != inc)) {
			uc_close(&c);
			c.s = tg[p / uc->npat];
		}
		do {
			/* its slot took another address: the cursor is not its */
			if (__atomic_load_n(&c.s->incarn, __ATOMIC_ACQUIRE) != inc) {
				uc_close(&c);
				break;
			}
			const char *av[6] = { "SCAN", cur, "MATCH", uc->pat[q],
				"COUNT", "256" };
			size_t al[6];
			long long dl = now_ms() + uc->timeout_ms * 4LL;
			struct rv v;
			char **ks = NULL;
			size_t *kl = NULL;
			int n = 0, i, ok = 0, rc = 0, big = 0;

			al[0] = 4;
			al[1] = strlen(cur);
			al[2] = 5;
			al[3] = (size_t)uc->patlen[q];
			al[4] = 5;
			al[5] = 3;
			if (c.fd < 0 && uc_connect(&c, dl) != 0)
				goto retry;
			if (send_cmd(&c, dl, 6, av, al) != 0 ||
			    read_reply(&c, &v, dl) != 0)
				goto retry;
			if ((v.t != '*' && v.t != '>') || v.nel != 2 ||
			    !v.el[0].s || v.el[0].len >= sizeof cur) {
				rv_free(&v);
				goto retry;
			}
			{
				char next[32];

				memcpy(next, v.el[0].s, v.el[0].len);
				next[v.el[0].len] = 0;
				n = v.el[1].nel;
				ks = calloc((size_t)(n ? n : 1), sizeof *ks);
				kl = calloc((size_t)(n ? n : 1), sizeof *kl);
				for (i = 0; ks && kl && i < n; i++) {
					kl[i] = v.el[1].el[i].len;
					ks[i] = malloc(kl[i] ? kl[i] : 1);
					if (ks[i])
						memcpy(ks[i], v.el[1].el[i].s, kl[i]);
				}
				rv_free(&v);
				ok = ks && kl;
				for (i = 0; ok && i < n; i++)
					ok = ks[i] != NULL;
				if (ok) {
					/* the sweep takes the keys that belong HERE (the owner's
					 * in shard, a holder's in spread); the rest are skipped */
					int qt = qs_in();  /* the table, for this page only */
					pcache_htable_t *ht = pc_store_find(uc->name,
						uc->nlen);
					int m = 0;

					for (i = 0; i < n; i++) {
						if (ht && through_elsewhere(ht, uc->name,
						        uc->nlen, ks[i], kl[i])) {
							ST_ADD(uc->dr_elsewhere, 1);
							free(ks[i]);
							continue;
						}
						ks[m] = ks[i];
						kl[m++] = kl[i];
					}
					qs_out(qt);
					for (i = m; i < n; i++)
						ks[i] = NULL;
					done += n - m;
					n = m;
				}
				/* a value over the ceiling: counted, left out, the batch read again */
				while (ok && (rc = drain_batch(&c, ks, kl, n, &big)) == -3) {
					ST_ADD(uc->dr_toobig, 1);
					uc_close(&c);
					free(ks[big]);
					memmove(ks + big, ks + big + 1, (size_t)(n - big - 1) * sizeof *ks);
					memmove(kl + big, kl + big + 1, (size_t)(n - big - 1) * sizeof *kl);
					ks[--n] = NULL;
					done++;
					if (uc_connect(&c, now_ms() + uc->timeout_ms * 4LL) != 0)
						ok = 0;
				}
				if (ok && rc == 0) {
					memcpy(cur, next, strlen(next) + 1);
					more = strcmp(cur, "0") != 0;
					done += n;
					failures = 0;
				} else {
					ok = 0;
				}
				for (i = 0; ks && i < n; i++)
					free(ks[i]);
				free(ks);
				free(kl);
			}
			if (!ok)
				goto retry;
			/* the rate caps, keys and bytes: the upstream may be production */
			{
				long long want = sweep_due(uc, t0, done,
					__atomic_load_n(&uc->dr_bytes, __ATOMIC_RELAXED));

				while (now_ms() < want && !uc->drain_stop)
					nap_ms((int)(want - now_ms() < 50 ?
						want - now_ms() : 50));
			}
			continue;
retry:
			uc_close(&c);
			ST_ADD(uc->dr_errors, 1);
			if (++failures > 10) {
				LM_ERR("collection '%s': the drain sweep gave up - the "
					"upstream failed ten times running\n", uc->name);
				failed = 1;
				goto out;
			}
			nap_ms(500);
		} while (more && !uc->drain_stop);
	}
out:
	if (drain_unapplied())
		__atomic_add_fetch(&uc->drain_inflight, 1, __ATOMIC_RELAXED);
	/* the workers finish what was posted before the state is final: a new updrain joins this
	 * thread only then, and never while it waits for the worker that asks */
	while (__atomic_load_n(&uc->drain_inflight, __ATOMIC_RELAXED) > 0 &&
	       !uc->stop)
		nap_ms(10);
	uc->drain_t1 = (long long)time(NULL);
	uc->drain_state = failed ? UPDR_FAILED : uc->drain_stop ? UPDR_STOPPED : UPDR_DONE;
	LM_NOTICE("collection '%s': the drain sweep %s - %llu read, %llu taken "
		"over, %llu the fleet already had, %llu gone, %llu of a type it "
		"cannot hold, %llu too big, %llu errors, %llu other nodes' to take\n",
		uc->name, updr_name[uc->drain_state], ST_GET(uc->dr_scanned),
		ST_GET(uc->dr_pulled), ST_GET(uc->dr_owned), ST_GET(uc->dr_absent),
		ST_GET(uc->dr_wrongtype), ST_GET(uc->dr_toobig),
		ST_GET(uc->dr_errors), ST_GET(uc->dr_elsewhere));
	uc_close(&c);
	free(c.buf);
	pc_qs_detach();
	return NULL;
}

static int drain_ctl(struct up_col *uc, int stop, const char **msg);

/* two privileged clients on two workers: one checks and starts at a time */
static pthread_mutex_t drain_ctl_mx = PTHREAD_MUTEX_INITIALIZER;

int pc_upstream_drain_ctl(const char *col, size_t collen, int stop,
		const char **msg)
{
	struct up_col *uc = col_of(col, collen);
	int rc;

	pthread_mutex_lock(&drain_ctl_mx);
	rc = drain_ctl(uc, stop, msg);
	pthread_mutex_unlock(&drain_ctl_mx);
	return rc;
}

static int drain_ctl(struct up_col *uc, int stop, const char **msg)
{
	if (!uc) {
		*msg = "this collection has no upstream";
		return -1;
	}
	if (stop) {
		if (uc->drain_state != UPDR_RUNNING) {
			*msg = "no drain sweep is running";
			return -1;
		}
		uc->drain_stop = 1;
		*msg = "stopping";
		return 0;
	}
	if (uc->refuse) {
		*msg = "a drain sweep takes the upstream's keys over - it writes "
			"them - and this collection refuses writes (upstream_writes = "
			"refuse)";
		return -1;
	}
	if (uc->drain_state == UPDR_RUNNING) {
		*msg = "a drain sweep is already running";
		return -1;
	}
	if (__atomic_load_n(&uc->cluster, __ATOMIC_ACQUIRE)) {
		int none;

		pthread_mutex_lock(&uc->mx);
		none = !uc->cmap;
		pthread_mutex_unlock(&uc->mx);
		if (none) {
			*msg = "the Redis Cluster's slots are not mapped yet - try again in a few "
				"seconds";
			return -1;
		}
	}
	if (uc->drain_joinable) {
		pthread_join(uc->drain_thr, NULL);
		uc->drain_joinable = 0;
	}
	uc->drain_stop = 0;
	uc->drain_state = UPDR_RUNNING;
	uc->drain_t0 = (long long)time(NULL);
	uc->drain_t1 = 0;
	uc->dr_scanned = uc->dr_pulled = uc->dr_owned = uc->dr_absent =
		uc->dr_wrongtype = uc->dr_toobig = uc->dr_errors = 0;
	uc->dr_elsewhere = 0;
	__atomic_store_n(&uc->dr_bytes, 0, __ATOMIC_RELAXED);
	if (pthread_create(&uc->drain_thr, NULL, drain_main, uc) != 0) {
		uc->drain_state = UPDR_FAILED;
		*msg = "cannot start the drain thread";
		return -1;
	}
	uc->drain_joinable = 1;
	*msg = "started";
	return 0;
}

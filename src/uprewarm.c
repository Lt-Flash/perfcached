/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* uprewarm.c - the re-warm: names a tracking gap or flush dropped, fetched again by a pacer on
 * the invalidation threads, and the held names written on a clean stop and queued at the start */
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
#include "uprewarm.h"

/* the names of the 't' records a gap dropped go on the re-warm list, bounded by
 * upstream_rewarm_max; the pacer (rewarm_tick) fetches them again */
void rewarm_queue(struct up_col *uc, struct inv_keys *ik)
{
	int i, kept = 0, dropped = 0, nt = 0;
	unsigned int *order;

	for (i = 0; i < ik->n; i++)
		if (ik->mk[i] == 't')
			nt++;
	order = nt ? malloc((size_t)nt * 2 * sizeof *order) : NULL;
	if (order) {
		int j = 0;

		for (i = 0; i < ik->n; i++)
			if (ik->mk[i] == 't') {
				order[2 * j] = ik->wt[i];
				order[2 * j + 1] = (unsigned int)i;
				j++;
			}
		qsort(order, (size_t)nt, 2 * sizeof *order, rw_cmp_desc);
	}
	pthread_mutex_lock(&uc->mx);
	for (i = 0; i < (order ? nt : ik->n); i++) {
		int at = order ? (int)order[2 * i + 1] : i;

		if (!order && ik->mk[at] != 't')
			continue;
		if (uc->rewarm_max <= 0 || uc->rw_n - uc->rw_head >= uc->rewarm_max) {
			dropped++;
			continue;
		}
		if (rw_room(uc) != 0) {
			dropped++;
			continue;
		}
		uc->rw[uc->rw_n++] = ik->k[at];   /* the name moves: not freed below */
		ik->k[at].s = NULL;
		kept++;
	}
	if (kept && uc->rw_n - uc->rw_head == kept)
		uc->rw_runs++;                 /* a run starts (nothing was queued) */
	uc->rw_dropped += (unsigned long long)dropped;
	uc->rw_last_ms = now_ms();
	pthread_mutex_unlock(&uc->mx);
	free(order);
	if (kept)
		LM_NOTICE("collection '%s': re-warming %d of them in the background "
			"at %d keys/s%s\n", uc->name, kept, uc->drain_rate,
			dropped ? " (the rest over upstream_rewarm_max: when read)" : "");
}

/* one name onto the re-warm list, under mx: a copy a tracking change flushed, or fetched while
 * its server's tracking was not up; 1 queued, 0 not (over upstream_rewarm_max) */
int rewarm_add_locked(struct up_col *uc, const char *k, size_t kl)
{
	char *c;

	if (uc->rewarm_max <= 0 || uc->rw_n - uc->rw_head >= uc->rewarm_max) {
		uc->rw_dropped++;
		return 0;
	}
	if (rw_room(uc) != 0) {
		uc->rw_dropped++;
		return 0;
	}
	c = malloc(kl ? kl : 1);
	if (!c) {
		uc->rw_dropped++;
		return 0;
	}
	memcpy(c, k, kl);
	if (uc->rw_n == uc->rw_head)
		uc->rw_runs++;                 /* a run starts (nothing was queued) */
	uc->rw[uc->rw_n].s = c;
	uc->rw[uc->rw_n].len = (int)kl;
	uc->rw_n++;
	uc->rw_requeued++;
	return 1;
}

/* the pacer, once a loop of an invalidation thread: up to drain_rate names a second, at most
 * RW_QUEUE_CAP fetches queued; a name a client read fetched already is skipped */
#define RW_QUEUE_CAP 512
static void rewarm_tick_in(struct up_col *uc)
{
	pcache_htable_t *ht;
	long long now, budget;
	int queued = 0, i, started = 0, skipped = 0;

	/* a gap seen before any worker registered waited for the first request's drain;
	 * the re-warm needs it applied now, traffic or not */
	if (__atomic_load_n(&uc->inv_all_pending, __ATOMIC_ACQUIRE) &&
	    inv_worker() >= 0 &&
	    __atomic_exchange_n(&uc->inv_all_pending, 0, __ATOMIC_ACQ_REL))
		inv_post_all(uc);
	if (!uc->rw_n)
		return;
	ht = pc_store_find(uc->name, uc->nlen);
	if (!ht)
		return;
	pthread_mutex_lock(&uc->mx);
	if (uc->rw_head >= uc->rw_n) {
		pthread_mutex_unlock(&uc->mx);
		return;
	}
	/* not before a server's tracking is up: at a start, a name fetched on a server still connecting
	 * was untracked, or flushed when its tracking came up, and lost */
	if (!pick_rw(uc, ~0u)) {
		pthread_mutex_unlock(&uc->mx);
		return;
	}
	now = now_ms();
	budget = (long long)uc->drain_rate * (now - uc->rw_last_ms) / 1000;
	if (budget > uc->drain_rate)
		budget = uc->drain_rate;
	if (budget <= 0) {
		pthread_mutex_unlock(&uc->mx);
		return;
	}
	uc->rw_last_ms = now;
	for (i = 0; i < srv_n(uc); i++)
		queued += uc->srv[i].queued;
	if (budget > RW_QUEUE_CAP - queued)
		budget = RW_QUEUE_CAP - queued;
	uc->rw_dispatch = 1;               /* join_key routes to pick_rw */
	while (budget > 0 && uc->rw_head < uc->rw_n) {
		str *k = &uc->rw[uc->rw_head++];
		unsigned char fl = 0, mark = 0;
		unsigned int exp = 0;

		if (pcache_ht_shadow_peek(ht, k, &fl, &mark, &exp) == 0) {
			skipped++;                 /* a read got there first */
		} else if (join_key(uc, k->s, (size_t)k->len, NULL, 0, -1, 1) == 0) {
			started++;
			budget--;
		}
		free(k->s);
		k->s = NULL;
	}
	uc->rw_dispatch = 0;
	uc->rw_started += (unsigned long long)started;
	uc->rw_skipped += (unsigned long long)skipped;
	if (uc->rw_head >= uc->rw_n) {
		uc->rw_head = uc->rw_n = 0;    /* the run is over: the list is reused */
		pthread_mutex_unlock(&uc->mx);
		LM_NOTICE("collection '%s': the re-warm is done - %llu fetched again, "
			"%llu already back by a read\n", uc->name,
			(unsigned long long)uc->rw_started,
			(unsigned long long)uc->rw_skipped);
		return;
	}
	pthread_mutex_unlock(&uc->mx);
}

/* the tick holds its table inside a quiescence turn: a resize or a drop retires it only after */
void rewarm_tick(struct up_col *uc)
{
	int q = qs_in();

	rewarm_tick_in(uc);
	qs_out(q);
}

/* ---- the names held across a clean restart: a clean stop writes the held copies' names, newest
 * first, to <state_dir>/upstream-rewarm-<col>; the start queues them and deletes it (one shot) ---- */
struct rw_names {
	str *k;
	unsigned int *wt;
	int n, cap;
};

static int rw_collect(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *ctx)
{
	struct rw_names *r = ctx;

	(void)val;
	if (mt && (mt->rflags & PCACHE_F_UPMARK))
		return 0;                      /* a marker, not a copy */
	if (r->n == r->cap) {
		int nc = r->cap ? r->cap * 2 : 1024;
		str *nk = realloc(r->k, (size_t)nc * sizeof *nk);
		unsigned int *nw = nk ? realloc(r->wt, (size_t)nc * sizeof *nw) : NULL;

		if (nk)
			r->k = nk;
		if (nw)
			r->wt = nw;
		if (!nk || !nw)
			return 1;                  /* out of memory: what we have */
		r->cap = nc;
	}
	r->k[r->n].s = malloc((size_t)key->len ? (size_t)key->len : 1);
	if (!r->k[r->n].s)
		return 1;
	memcpy(r->k[r->n].s, key->s, (size_t)key->len);
	r->k[r->n].len = key->len;
	r->wt[r->n] = mt ? mt->wtick : 0;
	r->n++;
	return 0;
}

static void rw_path(char *p, size_t n, const char *state_dir,
		const struct up_col *uc)
{
	snprintf(p, n, "%.1024s/upstream-rewarm-%.*s", state_dir, (int)uc->nlen,
		uc->name);
}

void rewarm_save(struct up_col *uc, const char *state_dir)
{
	struct rw_names r = { NULL, NULL, 0, 0 };
	unsigned int *order = NULL;
	char path[1400], tmp[1420];
	FILE *f;
	int i, k, written = 0;

	if (!state_dir || !*state_dir || !uc->through || uc->rewarm_max <= 0)
		return;
	for (k = 0; k < srv_n(uc); k++)
		if (uc->srv[k].shadow)
			pcache_ht_iter_meta(uc->srv[k].shadow, rw_collect, &r);
	/* what the re-warm list still had: it was wanted, keep wanting it (copied under mx: the
	 * invalidation threads' pacer still runs) */
	pthread_mutex_lock(&uc->mx);
	for (i = uc->rw_head; i < uc->rw_n; i++) {
		struct pcache_rec_meta mt = { 0, 0, 0, 0 };

		if (uc->rw[i].s)
			rw_collect(&uc->rw[i], NULL, &mt, &r);
	}
	pthread_mutex_unlock(&uc->mx);
	rw_path(path, sizeof path, state_dir, uc);
	if (!r.n) {
		unlink(path);
		LM_NOTICE("collection '%s': nothing held to re-warm after the "
			"restart\n", uc->name);
		return;
	}
	order = malloc((size_t)r.n * 2 * sizeof *order);
	if (order) {
		for (i = 0; i < r.n; i++) {
			order[2 * i] = r.wt[i];
			order[2 * i + 1] = (unsigned int)i;
		}
		qsort(order, (size_t)r.n, 2 * sizeof *order, rw_cmp_desc);
	}
	snprintf(tmp, sizeof tmp, "%.1400s.tmp", path);
	f = fopen(tmp, "wb");
	if (!f)
		LM_WARN("collection '%s': cannot write %s: %s - the restart "
			"re-warms nothing\n", uc->name, tmp, strerror(errno));
	if (f) {
		for (i = 0; i < r.n && written < uc->rewarm_max; i++) {
			int at = order ? (int)order[2 * i + 1] : i;
			unsigned char len[4];
			size_t l = (size_t)r.k[at].len;

			len[0] = l & 255; len[1] = (l >> 8) & 255;
			len[2] = (l >> 16) & 255; len[3] = (l >> 24) & 255;
			if (fwrite(len, 1, 4, f) != 4 || fwrite(r.k[at].s, 1, l, f) != l)
				break;
			written++;
		}
		if (fclose(f) == 0 && rename(tmp, path) == 0)
			LM_NOTICE("collection '%s': %d key name(s) held saved for the "
				"re-warm after the restart\n", uc->name, written);
		else
			unlink(tmp);
	}
	for (i = 0; i < r.n; i++)
		free(r.k[i].s);
	free(r.k);
	free(r.wt);
	free(order);
}

void rewarm_load(struct up_col *uc, const char *state_dir)
{
	char path[1400];
	FILE *f;
	int n = 0;

	if (!state_dir || !*state_dir || !uc->through)
		return;
	rw_path(path, sizeof path, state_dir, uc);
	f = fopen(path, "rb");
	if (!f)
		return;
	unlink(path);                      /* one shot */
	if (uc->rewarm_max <= 0) {
		fclose(f);
		return;
	}
	for (;;) {
		unsigned char len[4];
		size_t l;
		str k;

		if (fread(len, 1, 4, f) != 4)
			break;
		l = (size_t)len[0] | (size_t)len[1] << 8 | (size_t)len[2] << 16 |
			(size_t)len[3] << 24;
		if (l == 0 || l > 65536)
			break;                     /* not ours */
		k.s = malloc(l);
		if (!k.s || fread(k.s, 1, l, f) != l) {
			free(k.s);
			break;
		}
		k.len = (int)l;
		pthread_mutex_lock(&uc->mx);   /* the collection's threads run already */
		if (uc->rw_n - uc->rw_head >= uc->rewarm_max || rw_room(uc) != 0) {
			pthread_mutex_unlock(&uc->mx);
			free(k.s);
			break;
		}
		uc->rw[uc->rw_n++] = k;
		pthread_mutex_unlock(&uc->mx);
		n++;
	}
	fclose(f);
	if (n) {
		pthread_mutex_lock(&uc->mx);
		uc->rw_runs++;
		uc->rw_last_ms = now_ms();
		pthread_mutex_unlock(&uc->mx);
		LM_NOTICE("collection '%s': re-warming %d key(s) held before the "
			"restart, in the background at %d keys/s\n", uc->name, n,
			uc->drain_rate);
	}
}

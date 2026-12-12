/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clfigs.c - the fleet's figures: this node's collection blocks and entry count for the beat,
 * a peer's blocks merged on the peer thread, the fleet columns and the replication planes'
 * figures that /stats reads on a worker. */
#include <stdint.h>
#include <stdio.h>
#include <string.h>

#include "core/pcache_htable.h"
#include "store.h"
#include "winctr.h"
#include "cluster.h"
#include "clfleet.h"
#include "clmemb.h"
#include "clpeers.h"
#include "clrp.h"
#include "clrpt.h"
#include "clstate.h"
#include "clfigs.h"

void pc_cluster_repl_tcp_figures(unsigned long long out[6])
{
	struct clrp_figures f;
	struct clrpt_figs t;

	clrp_figures(&f);
	clrpt_figures(&t);
	out[0] = f.sent_tcp;
	out[1] = t.fallbacks;
	out[2] = t.lost_frames;
	out[3] = t.rx_frames;
	out[4] = t.connects;
	out[5] = t.connect_fail;
}

void pc_cluster_repl_plane_figures(int *peers_direct,
		unsigned long long *sent_direct, unsigned long long *sent_cluster,
		unsigned long long *rx_groups, unsigned long long *rx_refused)
{
	struct clrp_figures f;

	clrp_figures(&f);
	*peers_direct = f.peers_direct;
	*sent_direct = f.sent_direct;
	*sent_cluster = f.sent_cluster;
	*rx_groups = f.rx_groups;
	*rx_refused = f.rx_refused;
}

/* one collection's block as this node counts it, named by hash: stores and removes are the client
 * range too, or one eager write would count on every member */
static void col_fill(int i, struct clmemb_col *c)
{
	pcache_ht_totals_t t, ct;

	pcache_ht_totals(pc_store_ht(i), &t);
	pcache_ht_totals_client(pc_store_ht(i), &ct);
	c->hash = clmemb_col_hash(pc_store_name(i));
	c->entries = t.entries;
	c->hits = ct.hits;
	c->misses = ct.misses;
	c->stores = ct.stores;
	c->removes = ct.removes;
	c->expired = t.expired;
}

/* a beat carries a window of a peer's collections - each kept by
 * hash until it has gone unsaid for COLS_STALE_MS */
#define COLS_STALE_MS 5000
void cols_merge(struct peer *p, const struct clmemb_col *c, int n,
		long long now)
{
	int i, j;

	for (i = 0; i < n; i++) {
		for (j = 0; j < p->ncols && p->cols[j].hash != c[i].hash; j++)
			;
		if (j == p->ncols) {
			if (p->ncols >= CLMEMB_COLS_MAX)
				continue;
			p->ncols++;
		}
		p->cols[j] = c[i];
		p->cols_ms[j] = now;
	}
	for (j = 0; j < p->ncols; )
		if (now - p->cols_ms[j] > COLS_STALE_MS) {
			p->ncols--;
			p->cols[j] = p->cols[p->ncols];
			p->cols_ms[j] = p->cols_ms[p->ncols];
		} else
			j++;
}

void self_cols(struct clmemb_col *cols, int *ncols, int *ntotal)
{
	int i, n = 0, tot = 0;

	for (i = 0; i < pc_store_count(); i++) {
		if (!pc_store_live(i))
			continue;
		tot++;
		if (n >= CLMEMB_COLS_MAX)
			continue;
		col_fill(i, &cols[n]);
		n++;
	}
	*ncols = n;
	*ntotal = tot;
}

/* one member's counters for a collection, replaced by its last five minutes, keyed by member and
 * collection (winctr.h); 0 when any has no baseline yet */
static int col_win(struct clmemb_col *c, const char *who, int from_zero)
{
	static const char *const nm[5] = { "hits", "misses", "stores",
		"removes", "expired" };
	uint64_t *f[5] = { &c->hits, &c->misses, &c->stores, &c->removes,
		&c->expired };
	char k[96];
	int i, ok = 1;

	for (i = 0; i < 5; i++) {
		long long d;

		snprintf(k, sizeof k, "fleet.%s.%016llx.%s", who,
			(unsigned long long)c->hash, nm[i]);
		d = pc_win_delta(k, *f[i], from_zero, NULL);
		if (d < 0) {
			ok = 0;
			d = 0;
		}
		*f[i] = (uint64_t)d;
	}
	return ok;
}

int pc_cluster_col_fleet(int store, int basis, struct pc_col_fleet *out)
{
	struct clmemb_col own, wown;
	struct clfleet a, aw;
	struct pc_col_fleet wf;
	int wok;
	long long now = cl_now_ms();
	int i;

	memset(out, 0, sizeof *out);
	if (!C.enabled)
		return 0;
	col_fill(store, &own);
	clfleet_begin(&a, basis, &own);        /* the rules are clfleet's */
	wown = own;
	wok = col_win(&wown, "self", 1);
	clfleet_begin(&aw, basis, &wown);
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		const struct clmemb_col *c;
		struct clmemb_col snap;

		if (!__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) ||
		    !clpeers_live(p, now))
			continue;
		c = clfleet_find(p->cols, p->cols_reported ? p->ncols : 0,
			own.hash);
		if (c)
			snap = *c;             /* the peer thread may rewrite it */
		clfleet_member(&a, c ? &snap : NULL);
		if (c) {
			char who[16];

			snprintf(who, sizeof who, "%d", p->node);
			if (!col_win(&snap, who, 0))
				wok = 0;
		}
		clfleet_member(&aw, c ? &snap : NULL);
	}
	clfleet_end(&a, pc_cluster_replicas(), out);
	clfleet_end(&aw, pc_cluster_replicas(), &wf);
	out->w_ok = wok;
	out->w_expired = wf.expired;
	out->w_hits = wf.hits;
	out->w_misses = wf.misses;
	out->w_stores = wf.stores;
	out->w_removes = wf.removes;
	return 1;
}

unsigned int self_entries(void)
{
	unsigned long long n = 0;
	int i;

	for (i = 0; i < pc_store_count(); i++) {
		if (!pc_store_live(i))
			continue;   /* a dropped collection */
		pcache_ht_totals_t t;

		pcache_ht_totals(pc_store_ht(i), &t);
		n += t.entries;
	}
	return n > 0xffffffffULL ? 0xffffffffU : (unsigned int)n;
}

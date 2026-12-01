/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clrefuse.c - the peers refused at the door.  See clrefuse.h. */
#include <pthread.h>
#include <stdio.h>
#include <string.h>

#include "clrefuse.h"

#define CLREFUSE_MAX 32

struct ref { pc_addr a; char addr[48]; int master; long long since_ms, last_ms;
	long long master_ms; uint64_t theirs, ours; unsigned long long frames; };

static struct ref refv[CLREFUSE_MAX];
static int refn;
static pthread_mutex_t ref_mx = PTHREAD_MUTEX_INITIALIZER;

void clrefuse_note(const pc_addr *from, int master, uint64_t theirs,
		uint64_t ours, long long now)
{
	struct ref *r = NULL;
	int i, old = 0;

	pthread_mutex_lock(&ref_mx);
	for (i = 0; i < refn; i++) {
		if (pc_addr_eq(&refv[i].a, from)) {
			r = &refv[i];
			break;
		}
		if (refv[i].last_ms < refv[old].last_ms)
			old = i;
	}
	if (!r) {
		/* a full table gives up its stalest entry */
		r = refn < CLREFUSE_MAX ? &refv[refn++] : &refv[old];
		memset(r, 0, sizeof *r);
		r->a = *from;
		snprintf(r->addr, sizeof r->addr, "%s", pc_addr_str_port(from));
	}
	/* a peer silent past the window starts a new episode */
	if (!r->since_ms || now - r->last_ms > CLREFUSE_FRESH_MS)
		r->since_ms = now;
	r->last_ms = now;
	if (master)
		r->master_ms = now;
	r->master = r->master_ms && now - r->master_ms <= CLREFUSE_FRESH_MS;
	r->theirs = theirs;
	r->ours = ours;
	r->frames++;
	pthread_mutex_unlock(&ref_mx);
}

void clrefuse_map_seen(const pc_addr *from, long long now)
{
	int i;

	pthread_mutex_lock(&ref_mx);
	for (i = 0; i < refn; i++)
		if (pc_addr_eq(&refv[i].a, from) &&
		    now - refv[i].last_ms <= CLREFUSE_FRESH_MS) {
			refv[i].master_ms = now;
			refv[i].master = 1;
			break;
		}
	pthread_mutex_unlock(&ref_mx);
}

int clrefuse_list(struct pc_refused_peer *out, int max, long long now,
		long long fresh_ms)
{
	int i, j, n = 0;

	pthread_mutex_lock(&ref_mx);
	for (i = 0; i < refn; i++) {
		const struct ref *r = &refv[i];

		if (now - r->last_ms > fresh_ms)
			continue;
		/* kept in order, the latest first; a full list keeps only one later than its last */
		j = n < max ? n : max;
		if (j == max) {
			if (max <= 0 || out[max - 1].last_ms >= r->last_ms)
				continue;
			j = max - 1;
		} else
			n++;
		for (; j > 0 && out[j - 1].last_ms < r->last_ms; j--)
			out[j] = out[j - 1];
		memset(&out[j], 0, sizeof out[j]);
		snprintf(out[j].addr, sizeof out[j].addr, "%s", r->addr);
		out[j].master = r->master_ms && now - r->master_ms <= fresh_ms;
		out[j].since_ms = r->since_ms;
		out[j].last_ms = r->last_ms;
		out[j].theirs = r->theirs;
		out[j].ours = r->ours;
		out[j].frames = r->frames;
	}
	pthread_mutex_unlock(&ref_mx);
	return n;
}

int clrefuse_master_fresh(long long now, long long fresh_ms, char *addr,
		size_t cap)
{
	int i, found = 0;

	pthread_mutex_lock(&ref_mx);
	for (i = 0; i < refn && !found; i++)
		if (refv[i].master_ms && now - refv[i].master_ms <= fresh_ms) {
			found = 1;
			if (addr && cap)
				snprintf(addr, cap, "%s", refv[i].addr);
		}
	pthread_mutex_unlock(&ref_mx);
	return found;
}

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* rlhit.c - RL.HIT, the sliding-window rate limiter on one record.  See rlhit.h. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include <pthread.h>

#include "store.h"
#include "events.h"
#include "wal.h"
#include "cluster.h"
#include "verbs.h"
#include "verbsint.h"
#include "rlhit.h"

/* ---- RL.HIT: one sliding-window hit, decided as SET NX is, under the key's stripe.  Record:
 * [ver 1][0][0][0][n u32 LE][n x ms u64 LE], oldest first; at PC_RL_MAX the oldest goes */
#define RL_HDR 8

void rl_w64(unsigned char *p, unsigned long long v)
{
	int i;

	for (i = 0; i < 8; i++)
		p[i] = (unsigned char)(v >> (8 * i));
}

unsigned long long rl_r64(const unsigned char *p)
{
	unsigned long long v = 0;
	int i;

	for (i = 7; i >= 0; i--)
		v = (v << 8) | p[i];
	return v;
}

long long rl_now_ms(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_REALTIME, &ts);
	return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* 0 ok (*count, *allowed set), -1 refused (*errmsg) */
int rl_hit_local(pcache_htable_t *ht, const char *key, int klen,
		long long window_ms, long long limit, long long *count,
		int *allowed, const char **errmsg)
{
	pthread_mutex_t *mu = jp_lock(key, klen);
	unsigned char *nd, fl = 0;
	const unsigned char *old;
	unsigned int exp = 0, newexp, n = 0, first = 0, keep = 0;
	long long now;
	str k, v, nvs;
	int rc;

	nd = malloc(RL_HDR + 8 * (PC_RL_MAX + 1));
	if (!nd) {
		*errmsg = "out of memory";
		return -1;
	}
	k.s = (char *)key;
	k.len = klen;
	pthread_mutex_lock(mu);
	rc = pcache_ht_fetch_ex(ht, &k, &v, &exp, &fl);
	if (rc == 0 && !(fl & PCACHE_F_RL)) {
		free(v.s);
		if (pc_store_types_strict(ht)) {
			pthread_mutex_unlock(mu);
			free(nd);
			*errmsg = pc_json_wrongtype_msg;   /* routes as type */
			return -1;
		}
		rc = -2;                       /* loose: a string is replaced */
	}
	if (rc != 0 && rc != -2) {
		pthread_mutex_unlock(mu);
		free(nd);
		*errmsg = "get failed";
		return -1;
	}
	now = rl_now_ms();
	if (rc == 0) {
		old = (const unsigned char *)v.s;
		if (v.len >= RL_HDR && old[0] == 1) {
			n = (unsigned int)old[4] | (unsigned int)old[5] << 8 |
				(unsigned int)old[6] << 16 |
				(unsigned int)old[7] << 24;
			if (n > (unsigned int)(v.len - RL_HDR) / 8)
				n = (unsigned int)(v.len - RL_HDR) / 8;
		}
		if (n) {
			long long last = (long long)rl_r64(old + RL_HDR +
				8 * (n - 1));

			if (now < last)
				now = last;    /* monotonic per key */
		}
		while (first < n && (long long)rl_r64(old + RL_HDR +
		        8 * first) <= now - window_ms)
			first++;
		keep = n - first;
		if (keep > PC_RL_MAX - 1) {
			first += keep - (PC_RL_MAX - 1);
			keep = PC_RL_MAX - 1;
		}
		memcpy(nd + RL_HDR, old + RL_HDR + 8 * first, 8 * (size_t)keep);
		free(v.s);
	}
	rl_w64(nd + RL_HDR + 8 * keep, (unsigned long long)now);
	keep++;
	memset(nd, 0, RL_HDR);
	nd[0] = 1;
	nd[4] = (unsigned char)keep;
	nd[5] = (unsigned char)(keep >> 8);
	nd[6] = (unsigned char)(keep >> 16);
	nd[7] = (unsigned char)(keep >> 24);
	nvs.s = (char *)nd;
	nvs.len = (int)(RL_HDR + 8 * keep);
	newexp = ttl_to_abs(window_ms / 1000 + 2);  /* outlives the window */
	if (pcache_ht_store_ex(ht, &k, &nvs, newexp, PCACHE_F_RL) == 0) {
		const char *cn = col_name_of(ht);

		pc_ev_store(ht, &k, (unsigned int)nvs.len, 0);
		pc_wal_upsert_fl(cn, k.s, k.len, nvs.s, nvs.len, newexp,
			pcache_last_ver, PCACHE_F_RL);
		eager_push(ht, &k, nvs.s, (size_t)nvs.len, newexp,
			pcache_last_ver, PCACHE_F_RL);
		if (pc_cluster_enabled())
			pc_neg_clear(cn, strlen(cn), k.s, (size_t)k.len);
	} else {
		pthread_mutex_unlock(mu);
		free(nd);
		*errmsg = "store failed";
		return -1;
	}
	pthread_mutex_unlock(mu);
	free(nd);
	*count = keep;
	*allowed = limit <= 0 || (long long)keep <= limit;
	return 0;
}

/* the gate's refusal, with the member that holds it back */
static __thread char rl_gate_msg[160];

const char *rl_gate_text(int lacking)
{
	snprintf(rl_gate_msg, sizeof rl_gate_msg, "RL.HIT needs every node "
		"in the fleet on 0.4.4 or later - node %d does not carry the "
		"rate-limit type yet", lacking);
	return rl_gate_msg;
}

const char rl_mode_msg[] = "RL.HIT needs a shard or eager "
	"collection in a cluster: this collection has no node that decides it";

/* PC_OP_OK (*count, *allowed), PARKED forwarded to the deciding node (SET NX's rule), or
 * PC_OP_ERR_* */
int op_rlhit(pcache_htable_t *ht, str *k, long long window_ms,
		long long limit, long long *count, int *allowed,
		unsigned int *park, int *lacking)
{
	const char *emsg = NULL;
	HOT(ht, k->s, k->len);

	if (op_refused(ht))
		return PC_OP_ERR_WRFAIL;
	if (!pc_cluster_fleet_has(PC_FEAT_TYPES2, lacking))
		return PC_OP_ERR_GATE;
	if (pc_cluster_enabled()) {
		const char *cn = col_name_of(ht);
		int owner;

		if (pc_store_proxy_enabled(ht) ||
		        (!pc_store_shard_enabled(ht) &&
		         !pc_store_eager_enabled(ht)))
			return PC_OP_ERR_MODE;
		owner = pc_shard_owner(cn, strlen(cn), k->s, (size_t)k->len);
		if (owner) {
			unsigned int req = pc_fwd_json_begin(owner,
				PC_JOP_RLHIT, cn, strlen(cn), k->s,
				(size_t)k->len, "", 0, "", 0, window_ms,
				limit > 0, limit > 0 ? limit : 0, 0, 0, 0);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			return fwd_fail_code();
		}
	}
	if (rl_hit_local(ht, k->s, k->len, window_ms, limit, count, allowed,
	        &emsg) != 0)
		return emsg == pc_json_wrongtype_msg ? PC_OP_ERR_TYPE :
			PC_OP_ERR_GET;
	return PC_OP_OK;
}

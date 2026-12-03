/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* slock.c - Symfony Lock's RedisStore scripts run as C on one lock record.  See slock.h. */
#include <stdio.h>
#include <string.h>

#include <pthread.h>

#include "store.h"
#include "events.h"
#include "wal.h"
#include "cluster.h"
#include "hashrec.h"                   /* PC_HR_MAX */
#include "verbs.h"
#include "verbsint.h"
#include "rlhit.h"
#include "slock.h"

/* ---- Symfony Lock's (RedisStore) fixed Lua scripts, approved by body SHA1 and run as C.  Record:
 * [ver 1][0][0][0][n u32 LE] then n x [exp_ms u64 LE][len u16 LE][member]; decided as RL.HIT */
#define LK_HDR      8
#define LK_MAX      1024               /* members a lock record holds */
#define LK_TOK_MAX  4096               /* bytes in one token */

struct lk_m {
	unsigned long long exp;
	const unsigned char *tok;
	unsigned int len;
};

static __thread struct lk_m lk_scratch[LK_MAX + 2];

/* the members, or -1 when the record is malformed */
static int lk_parse(const unsigned char *r, size_t n, struct lk_m *m)
{
	unsigned int cnt, i;
	size_t o = LK_HDR;

	if (n < LK_HDR || r[0] != 1)
		return -1;
	cnt = (unsigned int)r[4] | (unsigned int)r[5] << 8 |
		(unsigned int)r[6] << 16 | (unsigned int)r[7] << 24;
	if (cnt > LK_MAX)
		return -1;
	for (i = 0; i < cnt; i++) {
		unsigned int l;

		if (n - o < 10)
			return -1;
		m[i].exp = rl_r64(r + o);
		l = (unsigned int)r[o + 8] | (unsigned int)r[o + 9] << 8;
		if (n - o - 10 < l)
			return -1;
		m[i].tok = r + o + 10;
		m[i].len = l;
		o += 10 + l;
	}
	return o == n ? (int)cnt : -1;
}

static int lk_find(const struct lk_m *m, int n, const void *t, size_t tl)
{
	int i;

	for (i = 0; i < n; i++)
		if (m[i].len == tl && !memcmp(m[i].tok, t, tl))
			return i;
	return -1;
}

/* ZADD: set the member's expiry, adding it if absent; -1 when full */
static int lk_set(struct lk_m *m, int *n, const void *t, size_t tl,
		unsigned long long exp)
{
	int i = lk_find(m, *n, t, tl);

	if (i < 0) {
		if (*n >= LK_MAX)
			return -1;
		i = (*n)++;
		m[i].tok = t;
		m[i].len = (unsigned int)tl;
	}
	m[i].exp = exp;
	return 0;
}

/* ZREM */
static void lk_rem(struct lk_m *m, int *n, const void *t, size_t tl)
{
	int i = lk_find(m, *n, t, tl);

	if (i >= 0) {
		m[i] = m[*n - 1];
		(*n)--;
	}
}

/* ZREMRANGEBYSCORE key -inf now; 1 when anything went */
static int lk_trim(struct lk_m *m, int *n, unsigned long long now)
{
	int i, gone = 0;

	for (i = 0; i < *n; )
		if (m[i].exp <= now) {
			m[i] = m[--(*n)];
			gone = 1;
		} else {
			i++;
		}
	return gone;
}

static const char lk_write[] = "__write__";

/* run one script on THIS node's table: 0 with *result (1 true, 0 false),
 * -1 with *errmsg (pc_json_wrongtype_msg for a key of another type) */
int slock_local(pcache_htable_t *ht, const char *key, int klen,
		int script, long long now_arg, long long ttl_ms,
		const char *tok, size_t toklen, int *result,
		const char **errmsg)
{
	pthread_mutex_t *mu = jp_lock(key, klen);
	struct lk_m *m = lk_scratch;
	char *cur = get_buf();
	unsigned char *nb = hr_buf();
	unsigned int vl = 0, exp = 0;
	unsigned char fl = 0;
	unsigned long long now, wall = (unsigned long long)rl_now_ms();
	int rc, n = 0, ti, wi, changed = 0, res = 0;
	str k;

	*result = 0;
	if (script == PC_SLOCK_PROBE) {
		/* TIME works here, which is all the probe asks; its SET of a
		 * 1 ms key is not kept - it would only expire */
		*result = 1;
		return 0;
	}
	if (!cur || !nb) {
		*errmsg = "out of memory";
		return -1;
	}
	if (toklen > LK_TOK_MAX) {
		*errmsg = "lock token too long";
		return -1;
	}
	now = now_arg >= 0 ? (unsigned long long)now_arg : wall;
	k.s = (char *)key;
	k.len = klen;
	pthread_mutex_lock(mu);
	rc = pcache_ht_fetch_buf_fl(ht, &k, cur, VAL_MAX, &vl, NULL, &exp, &fl);
	if (rc != 0 && rc != -2) {
		pthread_mutex_unlock(mu);
		*errmsg = "get failed";
		return -1;
	}
	if (rc == 0 && !(fl & PCACHE_F_TYPES)) {
		/* the scripts' first line: a string key is an old-format
		 * lock (Symfony < 5.2) - answer false, touch nothing */
		pthread_mutex_unlock(mu);
		return 0;
	}
	if (rc == 0 && !(fl & PCACHE_F_LOCK)) {
		/* Redis: the first Z command on a hash or a document fails */
		pthread_mutex_unlock(mu);
		*errmsg = pc_json_wrongtype_msg;
		return -1;
	}
	if (rc == 0 && (n = lk_parse((const unsigned char *)cur, vl, m)) < 0) {
		pthread_mutex_unlock(mu);
		*errmsg = "corrupt lock record";
		return -1;
	}
	if (script == PC_SLOCK_SAVE || script == PC_SLOCK_READ ||
	        script == PC_SLOCK_EXISTS)
		changed = lk_trim(m, &n, now);
	ti = lk_find(m, n, tok, toklen);
	wi = lk_find(m, n, lk_write, sizeof lk_write - 1);
	switch (script) {
	case PC_SLOCK_SAVE:
		/* held by us: only a write lock, or a read lock we hold alone,
		 * may be (re)taken; held by anyone else: refused */
		if (ti >= 0 ? (wi < 0 && n > 1) : n > 0)
			break;
		if (lk_set(m, &n, tok, toklen, now + (unsigned long long)ttl_ms) ||
		    lk_set(m, &n, lk_write, sizeof lk_write - 1,
		        now + (unsigned long long)ttl_ms))
			break;
		res = changed = 1;
		break;
	case PC_SLOCK_READ:
		if (ti < 0 && wi >= 0)
			break;
		if (lk_set(m, &n, tok, toklen, now + (unsigned long long)ttl_ms))
			break;
		lk_rem(m, &n, lk_write, sizeof lk_write - 1);
		res = changed = 1;
		break;
	case PC_SLOCK_REFRESH:
		if (ti < 0)
			break;
		m[ti].exp = now + (unsigned long long)ttl_ms;
		if (wi >= 0)
			m[wi].exp = now + (unsigned long long)ttl_ms;
		res = changed = 1;
		break;
	case PC_SLOCK_RELEASE:
		if (ti < 0)
			break;
		lk_rem(m, &n, tok, toklen);
		lk_rem(m, &n, lk_write, sizeof lk_write - 1);
		res = changed = 1;
		break;
	case PC_SLOCK_EXISTS:
		res = ti >= 0;
		break;
	default:
		pthread_mutex_unlock(mu);
		*errmsg = "unknown lock script";
		return -1;
	}
	if (changed && rc == 0 && n == 0) {
		/* an emptied zset is no key at all */
		hash_drop_local(ht, &k);
	} else if (changed && n > 0) {
		unsigned long long max = 0;
		size_t o = LK_HDR;
		int i;

		for (i = 0; i < n; i++)
			if (m[i].exp > max)
				max = m[i].exp;
		if (max <= wall) {
			/* PEXPIREAT in the past: the key goes */
			if (rc == 0)
				hash_drop_local(ht, &k);
		} else {
			const char *cn = col_name_of(ht);
			unsigned int newexp = ttl_to_abs((long long)
				((max - wall + 999) / 1000));
			size_t need = LK_HDR;
			str nvs;

			for (i = 0; i < n; i++)
				need += 10 + m[i].len;
			if (need > PC_HR_MAX) {
				/* the edit buffer's and a replicated record's
				 * ceiling (PC_MAX_FWD_VAL) */
				pthread_mutex_unlock(mu);
				*errmsg = "lock record full";
				return -1;
			}
			memset(nb, 0, LK_HDR);
			nb[0] = 1;
			nb[4] = (unsigned char)n;
			nb[5] = (unsigned char)(n >> 8);
			for (i = 0; i < n; i++) {
				rl_w64(nb + o, m[i].exp);
				nb[o + 8] = (unsigned char)m[i].len;
				nb[o + 9] = (unsigned char)(m[i].len >> 8);
				/* memmove: a member may point into cur, never nb */
				memmove(nb + o + 10, m[i].tok, m[i].len);
				o += 10 + m[i].len;
			}
			nvs.s = (char *)nb;
			nvs.len = (int)o;
			if (pcache_ht_store_ex(ht, &k, &nvs, newexp,
			        PCACHE_F_LOCK) != 0) {
				pthread_mutex_unlock(mu);
				*errmsg = "store failed";
				return -1;
			}
			pc_ev_store(ht, &k, (unsigned int)nvs.len, 0);
			pc_wal_upsert_fl(cn, k.s, k.len, nvs.s, nvs.len, newexp,
				pcache_last_ver, PCACHE_F_LOCK);
			eager_push(ht, &k, nvs.s, (size_t)nvs.len, newexp,
				pcache_last_ver, PCACHE_F_LOCK);
			if (pc_cluster_enabled())
				pc_neg_clear(cn, strlen(cn), k.s, (size_t)k.len);
		}
	}
	pthread_mutex_unlock(mu);
	*result = res;
	return 0;
}

const char slock_gate_fmt[] = "the Symfony lock scripts need every "
	"node in the fleet on 0.5.0 or later - node %d is older";
const char slock_mode_msg[] = "the Symfony lock scripts need a shard "
	"or eager collection in a cluster: this collection has no node that "
	"decides a key";

/* PC_OP_OK with *result, PARKED forwarded to the deciding node,
 * PC_OP_ERR_TYPE, PC_OP_ERR_GATE (*lacking), else PC_OP_ERR_* */
int op_slock(pcache_htable_t *ht, str *k, int script,
		long long now_arg, long long ttl_ms, const char *tok,
		size_t toklen, int *result, unsigned int *park, int *lacking)
{
	const char *emsg = NULL;
	HOT(ht, k->s, k->len);

	*result = 0;
	if (script == PC_SLOCK_PROBE) {
		*result = 1;
		return PC_OP_OK;
	}
	if (op_refused(ht))
		return PC_OP_ERR_WRFAIL;
	if (!pc_cluster_fleet_has(PC_FEAT_SLOCK, lacking))
		return PC_OP_ERR_GATE;
	if (toklen > LK_TOK_MAX)
		return PC_OP_ERR_2BIG;
	if (pc_cluster_enabled()) {
		const char *cn = col_name_of(ht);
		int owner;

		if (pc_store_proxy_enabled(ht) ||
		        (!pc_store_shard_enabled(ht) &&
		         !pc_store_eager_enabled(ht)))
			return PC_OP_ERR_MODE;
		owner = pc_shard_owner(cn, strlen(cn), k->s, (size_t)k->len);
		if (owner) {
			unsigned char enc[17 + LK_TOK_MAX];
			unsigned int req;

			enc[0] = (unsigned char)script;
			rl_w64(enc + 1, (unsigned long long)now_arg);
			rl_w64(enc + 9, (unsigned long long)ttl_ms);
			memcpy(enc + 17, tok, toklen);
			req = pc_fwd_json_begin(owner, PC_JOP_SLOCK, cn,
				strlen(cn), k->s, (size_t)k->len, "", 0,
				(const char *)enc, (int)(17 + toklen), 0, 0, 0, 0,
				0, 0);
			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			return fwd_fail_code();
		}
	}
	if (slock_local(ht, k->s, k->len, script, now_arg, ttl_ms, tok, toklen,
	        result, &emsg) != 0)
		return emsg == pc_json_wrongtype_msg ? PC_OP_ERR_TYPE :
			PC_OP_ERR_GET;
	return PC_OP_OK;
}

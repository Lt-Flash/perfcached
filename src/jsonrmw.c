/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* jsonrmw.c - the JSON read-modify-write under the key stripe (pc_json_rmw, also the deciding
 * node's side of forwarded hash, lock and rate-limit ops) and a JSON.GET's pull park.  See
 * jsonrmw.h. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include <pthread.h>

#include "store.h"
#include "events.h"
#include "wal.h"
#include "cluster.h"
#include "jsonpath.h"
#include "upstream.h"
#include "pc_slot.h"
#include "verbs.h"
#include "verbsint.h"
#include "hcmd.h"
#include "rlhit.h"
#include "slock.h"
#include "jsonrmw.h"

/* ---- json path verbs: a document is read, edited as text and stored back, so a 64-way
 * stripe on the key bytes serializes the read-modify-write (all writers are in-process) */
static pthread_mutex_t jp_mu[64];
static pthread_once_t jp_mu_once = PTHREAD_ONCE_INIT;

static void jp_mu_init(void)
{
	int i;

	for (i = 0; i < 64; i++)
		pthread_mutex_init(&jp_mu[i], NULL);
}

pthread_mutex_t *jp_lock(const char *key, int klen)
{
	unsigned int h = 2166136261u;
	int i;

	for (i = 0; i < klen; i++)
		h = (h ^ (unsigned char)key[i]) * 16777619u;
	pthread_once(&jp_mu_once, jp_mu_init);
	return &jp_mu[h & 63];
}

const char *jp_strerror(int rc)
{
	switch (rc) {
	case PC_JP_E_DOC:     return "stored value is not JSON";
	case PC_JP_E_PATH:    return "bad path";
	case PC_JP_E_MISSING: return "intermediate path member missing";
	case PC_JP_E_TYPE:    return "wrong type along the path";
	case PC_JP_E_NOLEAF:  return "no value at path";
	case PC_JP_E_EXISTS:  return "value exists (nx)";
	case PC_JP_E_VAL:     return "new value is not valid JSON";
	case PC_JP_E_NUM:     return "path value is not an integer";
	case PC_JP_E_SIZE:    return "result too large";
	default:
		break;
	}
	return "json path error";
}

/* a forwarded read's encoded arguments, left for the door's park entry (same thread, the door
 * parks right after PARKED); taking clears it */
__thread unsigned char *hcmd_park_args_v;
__thread size_t hcmd_park_argl_v;

/* the node a read pulls the record from to render here, or 0: shard, the owner of a read-through
 * key (a plain key is forwarded); spread, a holder when this node is not one and lacks the key */
int read_pull_peer(pcache_htable_t *ht, const char *cn, int shard,
		int owner, const char *key, size_t klen)
{
	size_t cl = strlen(cn);
	unsigned long long v;
	int kk = pc_cluster_replicas(), slot;
	str k;

	if (shard)
		return owner && pc_upstream_allowed(cn, cl, key, klen) ? owner : 0;
	slot = pc_key_slot(key, klen);
	if (kk <= 0 || !pc_store_pull_enabled(ht) ||
	        pc_spread_in_set(slot, 0, kk))
		return 0;
	k.s = (char *)key;
	k.len = (int)klen;
	if (pcache_ht_getmeta(ht, &k, &v, NULL) == 0 ||
	        pc_neg_hit(cn, cl, key, klen))
		return 0;
	return pc_spread_pick_peer(slot, kk);
}

int pc_jget_park(pcache_htable_t *ht, const char *key, size_t klen,
		const char *path, size_t plen, int shape, unsigned int *park)
{
	const char *cn = col_name_of(ht);
	int sh = pc_store_shard_enabled(ht), at;
	unsigned char sb = (unsigned char)shape;
	const char *ja[4];
	size_t jl[4], need;
	unsigned char *enc;
	unsigned int req;

	if (!pc_cluster_enabled() || pc_store_proxy_enabled(ht))
		return 0;
	at = read_pull_peer(ht, cn, sh, sh ? pc_shard_owner(cn, strlen(cn),
		key, klen) : 0, key, klen);
	if (at <= 0)
		return 0;
	ja[0] = PC_JGET_PARK;
	jl[0] = sizeof PC_JGET_PARK - 1;
	ja[1] = key;
	jl[1] = klen;
	ja[2] = path;
	jl[2] = plen;
	ja[3] = (const char *)&sb;
	jl[3] = 1;
	if (!(enc = hcmd_enc_heap(4, ja, jl, &need)))
		return 0;
	req = pc_pull_begin_at(cn, strlen(cn), key, klen, at);
	if (!req) {
		free(enc);
		return 0;
	}
	free(hcmd_park_args_v);
	hcmd_park_args_v = enc;
	hcmd_park_argl_v = need;
	*park = req;
	return 1;
}

int pc_jget_park_shape(const unsigned char *args, size_t argsl)
{
	const char *argv[PC_HCMD_MAXARGS];
	size_t argl[PC_HCMD_MAXARGS];
	int argc;

	if (!args || hcmd_decode(args, argsl, argv, argl, &argc) != 0 ||
	        argc != 4 || argl[3] != 1)
		return -1;
	return (unsigned char)argv[3][0];
}

/* the JSON read-modify-write's two per-thread VAL_MAX buffers (record, result), kept for the
 * thread's life; a fragment pc_json_rmw hands back is borrowed until its next call */
__thread char *jr_doc, *jr_out;

int jr_scratch(void)
{
	if (!jr_doc)
		jr_doc = malloc(VAL_MAX);
	if (!jr_out)
		jr_out = malloc(VAL_MAX);
	return jr_doc && jr_out ? 0 : -1;
}

int pc_jget_render_pull(const unsigned char *args, size_t argsl,
		const char *col, size_t collen, const char *rec, size_t rlen,
		int found, long long type, char **frag, int *fraglen)
{
	const char *argv[PC_HCMD_MAXARGS];
	size_t argl[PC_HCMD_MAXARGS];
	pcache_htable_t *ht;
	int argc, rc;

	if (!args || hcmd_decode(args, argsl, argv, argl, &argc) != 0 ||
	        argc < 3 || argl[0] != sizeof PC_JGET_PARK - 1 ||
	        memcmp(argv[0], PC_JGET_PARK, argl[0]) != 0)
		return -1;
	if (!found)
		return 1;
	ht = pc_store_find(col, collen);
	/* as the owner's jget - a string is not a document */
	if (!(type & PCACHE_F_JSON) && (!ht || pc_store_types_strict(ht)))
		return 3;
	if (jr_scratch() != 0)
		return 2;
	rc = pc_jp_get(rec, rlen, argv[2], argl[2], jr_out, VAL_MAX);
	if (rc == PC_JP_E_NOLEAF)
		return 1;
	if (rc < 0)
		return 2;
	*frag = jr_out;
	*fraglen = rc;
	return 0;
}

int pc_json_rmw(pcache_htable_t *ht, const char *key, int klen, int op,
		const char *path, int plen, const char *val, int vlen,
		long long by, int have_ttl, long long ttl, int nx, int xx,
		int mkpath, char **frag_out, int *fraglen_out,
		long long *newval, int *count_out, const char **errmsg)
{
	pthread_mutex_t *mu;
	str k, v, nvs;
	unsigned int exp = 0, newexp;
	char *doc = NULL, *nd = NULL;
	const char *fmsg = NULL;
	int rc, rc2 = 0, absent;
	HOT(ht, key, klen);

	k.s = (char *)key;
	k.len = klen;
	if (op != PC_JOP_RLHIT && jr_scratch() != 0) {
		*errmsg = "out of memory";
		return -1;
	}

	/* not document ops (hash, lock, rate limit): the same stripe and forward plane,
	 * so a forwarded one runs here on the deciding node unchanged */
	if (op == PC_JOP_HCMD) {
		(void)klen; (void)nx; (void)xx; (void)mkpath; (void)path;
		(void)plen; (void)by; (void)have_ttl; (void)ttl;
		if (hcmd_remote(ht, val, vlen, frag_out, fraglen_out) != 0) {
			*errmsg = "bad hash command";
			return -1;
		}
		return 0;
	}
	if (op == PC_JOP_HCMD_READ) {
		unsigned char fl = 0;
		unsigned int vl = 0;

		(void)val; (void)vlen;
		rc = pcache_ht_fetch_buf_fl(ht, &k, jr_doc, VAL_MAX, &vl, NULL,
			&exp, &fl);
		if (rc == -2)
			return 1;                      /* absent: the asker renders the miss */
		if (rc != 0) {
			*errmsg = "get failed";
			return -1;
		}
		if (!(fl & PCACHE_F_HASH)) {
			*errmsg = pc_json_wrongtype_msg;   /* st 3: the asker says WRONGTYPE */
			return -1;
		}
		/* the record itself is the fragment (borrowed; at most PC_HR_MAX, so it
		 * always fits the ack) - the asker renders HGETALL and the rest over it */
		*frag_out = jr_doc;
		*fraglen_out = (int)vl;
		return 0;
	}
	if (op == PC_JOP_SLOCK) {
		const unsigned char *e = (const unsigned char *)val;
		int res = 0, r;

		(void)nx; (void)xx; (void)mkpath; (void)path; (void)plen;
		(void)by; (void)have_ttl; (void)ttl; (void)frag_out;
		(void)fraglen_out; (void)count_out;
		if (vlen < 17) {
			*errmsg = "bad lock request";
			return -1;
		}
		r = slock_local(ht, key, klen, e[0], (long long)rl_r64(e + 1),
			(long long)rl_r64(e + 9), (const char *)e + 17,
			(size_t)vlen - 17, &res, errmsg);
		if (r == 0 && newval)
			*newval = res;
		return r;
	}
	/* a write asks as the op_ cores do, here so a forwarded apply and RESP ask too */
	if ((op == PC_JOP_RLHIT || op == PC_JOP_SET || op == PC_JOP_DEL ||
	        op == PC_JOP_INCR || op == PC_JOP_APPEND) && op_refused(ht)) {
		*errmsg = wr_refused_msg();
		return -1;
	}
	if (op == PC_JOP_RLHIT) {
		long long cnt = 0;
		int al = 0, r;

		(void)nx; (void)xx; (void)mkpath; (void)path; (void)plen;
		(void)val; (void)vlen; (void)frag_out; (void)fraglen_out;
		r = rl_hit_local(ht, key, klen, by, have_ttl ? ttl : 0, &cnt,
			&al, errmsg);
		if (r == 0) {
			if (newval)
				*newval = cnt;
			if (count_out)
				*count_out = al;
		}
		return r;
	}

	if (op == PC_JOP_GET) {
		unsigned char fl = 0;
		unsigned int vl = 0;

		rc = pcache_ht_fetch_buf_fl(ht, &k, jr_doc, VAL_MAX, &vl, NULL,
			&exp, &fl);
		if (rc == -2)
			return 1;
		if (rc != 0) {
			*errmsg = "get failed";
			return -1;
		}
		/* a string is not a document, whatever its bytes */
		if (!(fl & PCACHE_F_JSON) && pc_store_types_strict(ht)) {
			*errmsg = pc_json_wrongtype_msg;
			return -1;
		}
		rc2 = pc_jp_get(jr_doc, (size_t)vl, path, (size_t)plen, jr_out,
			VAL_MAX);
		if (rc2 == PC_JP_E_NOLEAF)
			return 1;
		if (rc2 < 0) {
			*errmsg = jp_strerror(rc2);
			return -1;
		}
		*frag_out = jr_out;                    /* borrowed */
		*fraglen_out = rc2;
		return 0;
	}

	mu = jp_lock(key, klen);
	pthread_mutex_lock(mu);
	{
		unsigned char fl = 0;
		unsigned int vl = 0;

		rc = pcache_ht_fetch_buf_fl(ht, &k, jr_doc, VAL_MAX, &vl, NULL,
			&exp, &fl);
		v.s = jr_doc;
		v.len = (int)vl;
		/* every JSON write - $ or a path, set, del, incr,
		 * append - refuses a key that holds a string */
		if (rc == 0 && !(fl & PCACHE_F_JSON) &&
		        pc_store_types_strict(ht)) {
			pthread_mutex_unlock(mu);
			*errmsg = pc_json_wrongtype_msg;
			return -1;
		}
	}
	absent = (rc == -2);
	if (rc != 0 && rc != -2) {
		fmsg = "get failed";
	} else if (absent && op == PC_JOP_SET && plen == 1) {
		doc = NULL;                    /* jset $ on a missing key CREATES */
		v.s = NULL;
		v.len = 0;
		exp = 0;
	} else if (absent && op == PC_JOP_DEL) {
		pthread_mutex_unlock(mu);
		return 1;
	} else if (absent) {
		fmsg = "no such key";
	}
	if (!fmsg) {
		doc = v.s;
		nd = jr_out;
	}
	if (!fmsg) {
		switch (op) {
		case PC_JOP_SET:
			rc2 = pc_jp_set(doc ? doc : "", doc ? (size_t)v.len
				: 0, path, (size_t)plen, val, (size_t)vlen,
				nx, xx, mkpath, nd, VAL_MAX);
			break;
		case PC_JOP_DEL:
			rc2 = pc_jp_del(doc, (size_t)v.len, path,
				(size_t)plen, nd, VAL_MAX);
			break;
		case PC_JOP_INCR:
			rc2 = pc_jp_incr(doc, (size_t)v.len, path,
				(size_t)plen, by, newval, nd, VAL_MAX);
			break;
		default:                       /* APPEND */
			/* @by: how many values @val joins (RESP's several); 0 or 1 = one */
			rc2 = pc_jp_append(doc, (size_t)v.len, path,
				(size_t)plen, val, (size_t)vlen,
				by > 1 && by <= vlen ? (int)by : 1, count_out,
				nd, VAL_MAX);
		}
		if (op == PC_JOP_DEL && rc2 == PC_JP_E_NOLEAF) {
			pthread_mutex_unlock(mu);
			return 1;
		}
		if (rc2 < 0)
			fmsg = jp_strerror(rc2);
	}
	if (!fmsg) {
		const char *cn = col_name_of(ht);

		newexp = have_ttl ? ttl_to_abs(ttl) : exp;
		nvs.s = nd;
		nvs.len = rc2;
		/* what a JSON write stores is a document */
		if (pcache_ht_store_ex(ht, &k, &nvs, newexp, PCACHE_F_JSON) == 0) {
			pc_ev_store(ht, &k, (unsigned int)nvs.len, 0);
			pc_wal_upsert_fl(cn, k.s, k.len, nd, rc2, newexp,
				pcache_last_ver, PCACHE_F_JSON);
			eager_push(ht, &k, nd, (size_t)rc2, newexp,
				pcache_last_ver, PCACHE_F_JSON);
			if (pc_cluster_enabled())
				pc_neg_clear(cn, strlen(cn), k.s,
					(size_t)k.len);
		} else {
			fmsg = "store failed";
		}
	}
	pthread_mutex_unlock(mu);
	if (fmsg) {
		*errmsg = fmsg;
		return -1;
	}
	return 0;
}

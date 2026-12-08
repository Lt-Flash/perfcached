/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* hcmd.c - the hash commands: the table, the record edits and renders (hcmd_exec), the cluster
 * routing (op_hcmd), the forwarded command's encoding and RESP's H handler.  See hcmd.h. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <strings.h>                        /* strncasecmp */
#include <time.h>

#include <pthread.h>
#include <unistd.h>

#include "store.h"
#include "events.h"
#include "wal.h"
#include "cluster.h"
#include "hashrec.h"
#include "ptree.h"
#include "json.h"
#include "respout.h"
#include "upstream.h"
#include "pc_slot.h"
#include "pcglob.h"                     /* pc_glob */
#include "verbs.h"
#include "verbsint.h"
#include "jsonrmw.h"
#include "hcmd.h"

/* ---- hash commands: a hash is ONE record (hashrec.c); hcmd_exec runs a write on the deciding
 * node, so field writes on two nodes both land.  The reply is a ptree that forwards unchanged. */

/* the little-endian u32 the two argument decoders read: a forwarded
 * command's [argc u16][(len u32)(bytes)]* and the HCMD frame's */
unsigned int rd_u32(const unsigned char *p)
{
	return (unsigned int)p[0] | (unsigned int)p[1] << 8 |
		(unsigned int)p[2] << 16 | (unsigned int)p[3] << 24;
}

enum { HC_HSET, HC_HSETNX, HC_HMSET, HC_HGET, HC_HMGET, HC_HDEL,
	HC_HEXISTS, HC_HLEN, HC_HSTRLEN, HC_HKEYS, HC_HVALS, HC_HGETALL,
	HC_HINCRBY, HC_HINCRBYFLOAT, HC_HRANDFIELD, HC_HSCAN };

const struct hcmd_spec hcmds[] = {
	{ "HSET", "hset", 4, -1, 1 }, { "HSETNX", "hsetnx", 4, 4, 1 },
	{ "HMSET", "hmset", 4, -1, 1 }, { "HGET", "hget", 3, 3, 0 },
	{ "HMGET", "hmget", 3, -1, 0 }, { "HDEL", "hdel", 3, -1, 1 },
	{ "HEXISTS", "hexists", 3, 3, 0 }, { "HLEN", "hlen", 2, 2, 0 },
	{ "HSTRLEN", "hstrlen", 3, 3, 0 }, { "HKEYS", "hkeys", 2, 2, 0 },
	{ "HVALS", "hvals", 2, 2, 0 }, { "HGETALL", "hgetall", 2, 2, 0 },
	{ "HINCRBY", "hincrby", 4, 4, 1 },
	{ "HINCRBYFLOAT", "hincrbyfloat", 4, 4, 1 },
	{ "HRANDFIELD", "hrandfield", 2, 4, 0 }, { "HSCAN", "hscan", 3, -1, 0 },
};
#define HC_N ((int)(sizeof hcmds / sizeof hcmds[0]))

int hcmd_find(const char *name, size_t n)
{
	int i;

	for (i = 0; i < HC_N; i++)
		if (strlen(hcmds[i].name) == n &&
		        !strncasecmp(hcmds[i].name, name, n))
			return i;
	return -1;
}

int hcmd_arity_ok(int ci, int argc)
{
	if (argc < hcmds[ci].min || (hcmds[ci].max > 0 && argc > hcmds[ci].max))
		return 0;
	if ((ci == HC_HSET || ci == HC_HMSET) && argc % 2)
		return 0;
	return 1;
}

static const char hc_wrongtype[] =
	"WRONGTYPE Operation against a key holding the wrong kind of value";
static const char hc_toolarge[] = "ERR hash too large - this is a cache";

static unsigned long long hc_rand(void)
{
	static __thread unsigned long long s;

	if (!s)
		s = (unsigned long long)time(NULL) ^
			((unsigned long long)(size_t)&s << 16) ^ 0x9e3779b97f4a7c15ULL;
	s ^= s << 13;
	s ^= s >> 7;
	s ^= s << 17;
	return s;
}

/* strict decimal: an optional '-', digits, inside 64 bits */
static int hc_ll(const char *p, size_t n, long long *out)
{
	char buf[32], *end;

	if (!n || n >= sizeof buf)
		return 0;
	memcpy(buf, p, n);
	buf[n] = 0;
	if (buf[0] == '+' || buf[0] == ' ')
		return 0;
	errno = 0;
	*out = strtoll(buf, &end, 10);
	return end == buf + n && errno == 0;
}

/* the field names a hash command takes: 1..PC_HR_FIELD_MAX bytes each.
 * -1 = refused, with the error written to @t */
static int hcmd_check_fields(int ci, int argc, const size_t *argl,
		struct pc_tw *t)
{
	int i;

	for (i = 2; i < argc; i++) {
		int is_field = (ci == HC_HSET || ci == HC_HMSET) ? !(i % 2) :
			(ci == HC_HMGET || ci == HC_HDEL) ? 1 :
			(ci == HC_HSETNX || ci == HC_HGET || ci == HC_HEXISTS ||
			 ci == HC_HSTRLEN || ci == HC_HINCRBY ||
			 ci == HC_HINCRBYFLOAT) ? i == 2 : 0;

		if (is_field && (!argl[i] || argl[i] > PC_HR_FIELD_MAX)) {
			pc_tw_err(t, argl[i] ? "ERR field too long" :
				"ERR empty field name");
			return -1;
		}
	}
	return 0;
}

/* render a READ command's reply over one hash record (NULL/0/0 = absent), for hcmd_exec and for
 * the asker of a forwarded read, so the reply is the same whichever node answers */
static void hcmd_render(int ci, int argc, const char *const *argv,
		const size_t *argl, const unsigned char *r, size_t n,
		unsigned int cnt, struct pc_tw *t)
{
	int i;

	switch (ci) {
	case HC_HGET:
	case HC_HSTRLEN:
	case HC_HEXISTS: {
		const unsigned char *fv;
		size_t fvl;
		int got = pc_hr_get(r, n, argv[2], argl[2], &fv, &fvl);

		if (ci == HC_HGET) {
			if (got)
				pc_tw_bulk(t, fv, fvl);
			else
				pc_tw_nil(t);
		} else {
			pc_tw_i64(t, ci == HC_HEXISTS ? got : got ? (long long)fvl : 0);
		}
		break;
	}
	case HC_HMGET:
		pc_tw_arr(t);
		for (i = 2; i < argc; i++) {
			const unsigned char *fv;
			size_t fvl;

			if (pc_hr_get(r, n, argv[i], argl[i], &fv, &fvl))
				pc_tw_bulk(t, fv, fvl);
			else
				pc_tw_nil(t);
		}
		pc_tw_end(t);
		break;
	case HC_HLEN:
		pc_tw_i64(t, cnt);
		break;
	case HC_HKEYS:
	case HC_HVALS:
	case HC_HGETALL: {
		size_t off = 0, flen, vlen;
		const unsigned char *f, *fv;

		pc_tw_arr(t);
		while (r && pc_hr_next(r, n, &off, &f, &flen, &fv, &vlen)) {
			if (ci != HC_HVALS)
				pc_tw_bulk(t, f, flen);
			if (ci != HC_HKEYS)
				pc_tw_bulk(t, fv, vlen);
		}
		pc_tw_end(t);
		break;
	}
	case HC_HRANDFIELD: {
		long long want = 0;
		int withv = 0, single = argc == 2;
		unsigned int j, pick, m, *idx = NULL;
		size_t off, flen, vl;
		const unsigned char *f, *fv;

		if (argc >= 3 && !hc_ll(argv[2], argl[2], &want)) {
			pc_tw_err(t, "ERR value is not an integer or out of range");
			break;
		}
		if (argc == 4) {
			if (argl[3] != 10 || strncasecmp(argv[3], "WITHVALUES", 10)) {
				pc_tw_err(t, "ERR syntax error");
				break;
			}
			withv = 1;
		}
		if (single) {
			if (!cnt) {
				pc_tw_nil(t);
				break;
			}
			pick = (unsigned int)(hc_rand() % cnt);
			off = 0;
			for (j = 0; j <= pick; j++)
				pc_hr_next(r, n, &off, &f, &flen, &fv, &vl);
			pc_tw_bulk(t, f, flen);
			break;
		}
		if (!cnt || !want) {
			pc_tw_arr(t);
			pc_tw_end(t);
			break;
		}
		/* every field's offset once, in the edit scratch (idle in a read): a pick indexes it;
		 * positive count: distinct fields, a partial shuffle of it; negative: repeats */
		m = want > 0 ? (want > cnt ? cnt : (unsigned int)want) :
			(unsigned int)(want < -1000000 ? 1000000 : -want);
		idx = (unsigned int *)hr_buf();
		if (!idx) {
			pc_tw_err(t, "ERR out of memory");
			break;
		}
		off = 0;
		for (j = 0; j < cnt; j++) {
			idx[j] = (unsigned int)(off ? off : PC_HR_HDR);
			if (!pc_hr_next(r, n, &off, &f, &flen, &fv, &vl))
				break;
		}
		cnt = j;
		if (!cnt) {
			pc_tw_arr(t);
			pc_tw_end(t);
			break;
		}
		if (m > cnt && want > 0)
			m = cnt;
		for (j = 0; want > 0 && j < m; j++) {
			unsigned int s = j + (unsigned int)(hc_rand() %
				(cnt - j)), tmp2 = idx[j];

			idx[j] = idx[s];
			idx[s] = tmp2;
		}
		pc_tw_arr(t);
		for (j = 0; j < m && !t->over; j++) {
			pick = want > 0 ? j : (unsigned int)(hc_rand() % cnt);
			off = idx[pick];
			pc_hr_next(r, n, &off, &f, &flen, &fv, &vl);
			pc_tw_bulk(t, f, flen);
			if (withv)
				pc_tw_bulk(t, fv, vl);
		}
		pc_tw_end(t);
		break;
	}
	case HC_HSCAN: {
		/* a hash is one small record, so - as Redis does for its
		 * listpack hashes - one call returns everything, cursor 0 */
		const char *pat = NULL;
		size_t patl = 0, off = 0, flen, vlen;
		const unsigned char *f, *fv;
		long long cur2, count;
		int novals = 0, bad = 0;

		if (!hc_ll(argv[2], argl[2], &cur2)) {
			pc_tw_err(t, "ERR invalid cursor");
			break;
		}
		for (i = 3; i < argc && !bad; i++) {
			if (argl[i] == 5 && !strncasecmp(argv[i], "MATCH", 5) &&
			        i + 1 < argc) {
				pat = argv[i + 1];
				patl = argl[i + 1];
				i++;
			} else if (argl[i] == 5 && !strncasecmp(argv[i], "COUNT", 5) &&
			        i + 1 < argc) {
				if (!hc_ll(argv[i + 1], argl[i + 1], &count) ||
				        count < 1) {
					pc_tw_err(t, "ERR value is not an integer or out of range");
					bad = 1;
				}
				i++;
			} else if (argl[i] == 8 && !strncasecmp(argv[i], "NOVALUES", 8)) {
				novals = 1;
			} else {
				pc_tw_err(t, "ERR syntax error");
				bad = 1;
			}
		}
		if (bad)
			break;
		/* the hits go straight in: the writer back-patches the count
		 * when the array closes */
		pc_tw_arr(t);
		pc_tw_bulk(t, "0", 1);
		pc_tw_arr(t);
		while (r && pc_hr_next(r, n, &off, &f, &flen, &fv, &vlen)) {
			if (pat && !pc_glob(pat, (int)patl, (const char *)f,
			        (int)flen))
				continue;
			pc_tw_bulk(t, f, flen);
			if (!novals)
				pc_tw_bulk(t, fv, vlen);
		}
		pc_tw_end(t);
		pc_tw_end(t);
		break;
	}
	default:
		pc_tw_err(t, "ERR not a read command");
		break;
	}
}

/* decode a forwarded hash command: [argc u16][(len u32)(bytes)] x argc.
 * -1 = malformed, or more arguments than any door accepts */
int hcmd_decode(const unsigned char *p, size_t vlen,
		const char **argv, size_t *argl, int *argc_out)
{
	size_t o = 2;
	int argc, i;

	if (vlen < 2)
		return -1;
	argc = p[0] | p[1] << 8;
	if (argc < 2 || argc > PC_HCMD_MAXARGS)
		return -1;
	for (i = 0; i < argc; i++) {
		size_t l;

		if (vlen - o < 4)
			return -1;
		l = (size_t)rd_u32(p + o);
		if (vlen - o - 4 < l)
			return -1;
		argv[i] = (const char *)p + o + 4;
		argl[i] = l;
		o += 4 + l;
	}
	*argc_out = argc;
	return 0;
}

int pc_hcmd_render_read(const unsigned char *args, size_t argsl,
		const unsigned char *rec, size_t rlen, int st, struct pc_tw *t)
{
	const char *argv[PC_HCMD_MAXARGS];
	size_t argl[PC_HCMD_MAXARGS];
	unsigned int cnt = 0;
	int argc, ci;

	if (!args || hcmd_decode(args, argsl, argv, argl, &argc) != 0)
		return -1;
	ci = hcmd_find(argv[0], argl[0]);
	if (ci < 0 || !hcmd_arity_ok(ci, argc) || hcmds[ci].write)
		return -1;
	/* the owner's answer, in the order hcmd_exec would have given it:
	 * the key's type first, then the record, then the arguments */
	if (st == 3) {
		pc_tw_err(t, hc_wrongtype);
		return 0;
	}
	if (st != 0) {
		rec = NULL;
		rlen = 0;
	} else if (!pc_hr_valid(rec, rlen, &cnt)) {
		pc_tw_err(t, "ERR corrupt hash record");
		return 0;
	}
	if (hcmd_check_fields(ci, argc, argl, t) != 0)
		return 0;
	hcmd_render(ci, argc, argv, argl, rec, rlen, cnt, t);
	return 0;
}

/* run one hash command on THIS node's table, reply in @t.  A read takes GET's lock-free copy-out;
 * a write holds the key's stripe from copy-out to store, editing between get_buf() and hr_buf() */
static void hcmd_exec(pcache_htable_t *ht, int ci, int argc,
		const char *const *argv, const size_t *argl, struct pc_tw *t)
{
	pthread_mutex_t *mu = NULL;
	const unsigned char *r = NULL;
	unsigned char *a, *b = NULL, fl = 0;
	unsigned int exp = 0, cnt = 0, rlen = 0;
	size_t n = 0;
	long cur;
	str k;
	int rc, i;

	k.s = (char *)argv[1];
	k.len = (int)argl[1];
	a = (unsigned char *)get_buf();
	if (hcmds[ci].write)
		b = hr_buf();
	if (!a || (hcmds[ci].write && !b)) {
		pc_tw_err(t, "ERR out of memory");
		return;
	}
	if (hcmds[ci].write) {
		mu = jp_lock(k.s, k.len);
		pthread_mutex_lock(mu);
	}
	/* VAL_MAX-sized: any record fits (no TOOSMALL), so a string where a hash was expected still
	 * reads whole enough to be refused by its flags */
	rc = pcache_ht_fetch_buf_fl(ht, &k, (char *)a, VAL_MAX, &rlen, NULL,
		&exp, &fl);
	if (rc == 0 && !(fl & PCACHE_F_HASH)) {
		pc_tw_err(t, hc_wrongtype);
		goto out;
	}
	if (rc != 0 && rc != -2) {
		pc_tw_err(t, "ERR get failed");
		goto out;
	}
	if (rc == 0) {
		r = a;
		n = rlen;
		if (!pc_hr_valid(r, n, &cnt)) {
			pc_tw_err(t, "ERR corrupt hash record");
			goto out;
		}
	} else {
		/* an absent key has no TTL: an expired miss reports the PAST expiry,
		 * which a new hash must not inherit (pc_json_rmw resets it too) */
		exp = 0;
	}
	if (hcmd_check_fields(ci, argc, argl, t) != 0)
		goto out;
	if (!hcmds[ci].write) {
		/* the same rendering the asking node of a forwarded read
		 * runs over the record the owner sent it */
		hcmd_render(ci, argc, argv, argl, r, n, cnt, t);
		goto out;
	}
	switch (ci) {
	case HC_HSET:
	case HC_HMSET:
	case HC_HSETNX: {
		const unsigned char *src = r;
		size_t sn = n;
		long long added = 0;
		int ad;

		cur = (long)n;
		for (i = 2; i + 1 < argc; i += 2) {
			/* the copy-out is in a, so the first edit lands in b */
			unsigned char *dst = (src == b) ? a : b;

			cur = pc_hr_set(src, sn, argv[i], argl[i], argv[i + 1],
				argl[i + 1], ci == HC_HSETNX, dst,
				PC_HR_MAX + 64, &ad);
			if (cur < 0)
				break;
			added += ad;
			src = dst;
			sn = (size_t)cur;
		}
		if (cur < 0) {
			pc_tw_err(t, cur == PC_HR_E_SIZE ? hc_toolarge :
				"ERR bad field");
		} else if (added || ci != HC_HSETNX) {
			if (hash_store_local(ht, &k, src, sn, exp) != 0)
				pc_tw_err(t, "ERR cache full");
			else if (ci == HC_HMSET)
				pc_tw_ok(t);
			else
				pc_tw_i64(t, added);
		} else {
			pc_tw_i64(t, 0);              /* HSETNX declined */
		}
		break;
	}
	case HC_HDEL: {
		const unsigned char *src = r;
		size_t sn = n;
		long long removed = 0;
		int rm;

		if (!r) {
			pc_tw_i64(t, 0);
			break;
		}
		for (i = 2; i < argc; i++) {
			unsigned char *dst = (src == b) ? a : b;

			cur = pc_hr_del(src, sn, argv[i], argl[i], dst,
				PC_HR_MAX + 64, &rm);
			if (cur < 0)
				break;
			removed += rm;
			src = dst;
			sn = (size_t)cur;
		}
		if (removed) {
			if (sn == PC_HR_HDR)
				hash_drop_local(ht, &k);
			else if (hash_store_local(ht, &k, src, sn, exp) != 0) {
				pc_tw_err(t, "ERR cache full");
				break;
			}
		}
		pc_tw_i64(t, removed);
		break;
	}
	case HC_HINCRBY: {
		long long by, res = 0;

		if (!hc_ll(argv[3], argl[3], &by)) {
			pc_tw_err(t, "ERR value is not an integer or out of range");
			break;
		}
		cur = pc_hr_incrby(r, n, argv[2], argl[2], by, &res, b,
			PC_HR_MAX + 64);
		if (cur == PC_HR_E_NUM)
			pc_tw_err(t, "ERR hash value is not an integer");
		else if (cur == PC_HR_E_OVF)
			pc_tw_err(t, "ERR increment or decrement would overflow");
		else if (cur < 0)
			pc_tw_err(t, hc_toolarge);
		else if (hash_store_local(ht, &k, b, (size_t)cur, exp) != 0)
			pc_tw_err(t, "ERR cache full");
		else
			pc_tw_i64(t, res);
		break;
	}
	case HC_HINCRBYFLOAT: {
		char res[64], tmp[64];
		const unsigned char *fv;
		size_t fvl;

		/* which refusal (pc_hr_incrbyfloat says "not a number" for all three):
		 * probes write a one-field record into b, the real edit overwrites it */
		if (pc_hr_incrbyfloat(NULL, 0, "x", 1, argv[3], argl[3], tmp, b,
		        PC_HR_MAX + 64) < 0) {
			pc_tw_err(t, "ERR value is not a valid float");
			break;
		}
		cur = pc_hr_incrbyfloat(r, n, argv[2], argl[2], argv[3],
			argl[3], res, b, PC_HR_MAX + 64);
		if (cur == PC_HR_E_NUM) {
			if (pc_hr_get(r, n, argv[2], argl[2], &fv, &fvl) &&
			        pc_hr_incrbyfloat(NULL, 0, "x", 1,
			        (const char *)fv, fvl, tmp, b, PC_HR_MAX + 64) < 0)
				pc_tw_err(t, "ERR hash value is not a float");
			else
				pc_tw_err(t, "ERR increment would produce NaN or "
					"Infinity");
		} else if (cur < 0) {
			pc_tw_err(t, hc_toolarge);
		} else if (hash_store_local(ht, &k, b, (size_t)cur, exp) != 0) {
			pc_tw_err(t, "ERR cache full");
		} else {
			pc_tw_bulk(t, res, strlen(res));
		}
		break;
	}
	default:
		pc_tw_err(t, "ERR not a write command");
		break;
	}
out:
	if (mu)
		pthread_mutex_unlock(mu);
}

const char hc_mode_msg[] = "ERR hash commands need a shard or eager "
	"collection in a cluster: this collection has no node that decides a key";

static __thread char hc_gate_msg[160];

const char *hc_gate_text(int lacking)
{
	snprintf(hc_gate_msg, sizeof hc_gate_msg, "ERR hash commands need every "
		"node in the fleet on 0.4.4 or later - node %d does not carry "
		"the hash type yet", lacking);
	return hc_gate_msg;
}

/* the arguments encoded as a forward carries them, on the heap for the park entry */
unsigned char *hcmd_enc_heap(int argc, const char *const *argv,
		const size_t *argl, size_t *need_out)
{
	size_t need = 2, o = 2;
	unsigned char *enc;
	int i;

	for (i = 0; i < argc; i++)
		need += 4 + argl[i];
	enc = malloc(need);
	if (!enc)
		return NULL;
	enc[0] = (unsigned char)argc;
	enc[1] = (unsigned char)(argc >> 8);
	for (i = 0; i < argc; i++) {
		enc[o] = (unsigned char)argl[i];
		enc[o + 1] = (unsigned char)(argl[i] >> 8);
		enc[o + 2] = (unsigned char)(argl[i] >> 16);
		enc[o + 3] = (unsigned char)(argl[i] >> 24);
		memcpy(enc + o + 4, argv[i], argl[i]);
		o += 4 + argl[i];
	}
	*need_out = need;
	return enc;
}

/* PC_OP_OK (the reply in @t), PARKED (forwarded to the deciding node), or
 * PC_OP_ERR_* (GATE / MODE / WRFAIL / 2BIG / BUSY / FWD) */
int op_hcmd(pcache_htable_t *ht, int ci, int argc,
		const char *const *argv, const size_t *argl, struct pc_tw *t,
		unsigned int *park, int *lacking)
{
	if (argc > 1)                        /* argv[1] is the key */
		HOT(ht, argv[1], argl[1]);
	if (hcmds[ci].write && op_refused(ht))
		return PC_OP_ERR_WRFAIL;
	if (!pc_cluster_fleet_has(PC_FEAT_TYPES2, lacking))
		return PC_OP_ERR_GATE;
	{
		/* one ceiling for the arguments wherever the command runs (the forward
		 * frame's), so a command cannot work on the owner yet fail via a forwarder */
		size_t need = 2;
		int i;

		for (i = 0; i < argc; i++)
			need += 4 + argl[i];
		if (need > PC_MAX_FWD_VAL)
			return PC_OP_ERR_2BIG;
	}
	if (pc_cluster_enabled()) {
		const char *cn = col_name_of(ht);
		int shard = pc_store_shard_enabled(ht), owner;

		if (pc_store_proxy_enabled(ht) ||
		        (!shard && !pc_store_eager_enabled(ht)))
			return PC_OP_ERR_MODE;
		owner = (shard || hcmds[ci].write) ? pc_shard_owner(cn,
			strlen(cn), argv[1], argl[1]) : 0;
		if (!hcmds[ci].write) {
			int at = read_pull_peer(ht, cn, shard, owner, argv[1],
				argl[1]);
			size_t need;
			unsigned char *enc;
			unsigned int req;

			if (at > 0 && (enc = hcmd_enc_heap(argc, argv, argl,
			        &need)) != NULL) {
				req = pc_pull_begin_at(cn, strlen(cn), argv[1],
					argl[1], at);
				if (req) {
					free(hcmd_park_args_v);
					hcmd_park_args_v = enc;
					hcmd_park_argl_v = need;
					*park = req;
					return PC_OP_PARKED;
				}
				free(enc);
			}
		}
		if (owner) {
			size_t need = 2, o = 2;
			unsigned char *enc;
			unsigned int req;
			int i, rd;

			for (i = 0; i < argc; i++)
				need += 4 + argl[i];
			/* a READ asks the owner for the record and renders it here, once
			 * every node speaks it (an older owner runs the old plane) */
			rd = !hcmds[ci].write &&
				pc_cluster_fleet_has(PC_FEAT_HREAD, NULL);
			/* a write's encoding goes in the edit scratch (the forward plane copies it
			 * before returning); a read's outlives the call in the park entry: heap */
			enc = rd ? malloc(need) : hr_buf();
			if (!enc)
				return PC_OP_ERR_FWD;
			enc[0] = (unsigned char)argc;
			enc[1] = (unsigned char)(argc >> 8);
			for (i = 0; i < argc; i++) {
				enc[o] = (unsigned char)argl[i];
				enc[o + 1] = (unsigned char)(argl[i] >> 8);
				enc[o + 2] = (unsigned char)(argl[i] >> 16);
				enc[o + 3] = (unsigned char)(argl[i] >> 24);
				memcpy(enc + o + 4, argv[i], argl[i]);
				o += 4 + argl[i];
			}
			req = pc_fwd_json_begin(owner,
				rd ? PC_JOP_HCMD_READ : PC_JOP_HCMD, cn,
				strlen(cn), argv[1], argl[1], "", 0,
				rd ? "" : (const char *)enc, rd ? 0 : (int)need,
				0, 0, 0, 0, 0, 0);
			if (req) {
				if (rd) {
					/* the door's park entry takes them; the
					 * reply is rendered from them on completion */
					free(hcmd_park_args_v);
					hcmd_park_args_v = enc;
					hcmd_park_argl_v = need;
				}
				*park = req;
				return PC_OP_PARKED;
			}
			if (rd)
				free(enc);
			return fwd_fail_code();
		}
	}
	hcmd_exec(ht, ci, argc, argv, argl, t);
	return t->over ? PC_OP_ERR_FULL : PC_OP_OK;
}

unsigned char *pc_hcmd_take_park_args(size_t *n)
{
	unsigned char *p = hcmd_park_args_v;

	if (n)
		*n = p ? hcmd_park_argl_v : 0;
	hcmd_park_args_v = NULL;
	hcmd_park_argl_v = 0;
	return p;
}

/* the deciding node's side of a forwarded hash command: decode, run,
 * ship the tree back as the ack's fragment.  0 ok, -1 a bad frame. */
int hcmd_remote(pcache_htable_t *ht, const char *val, int vlen,
		char **frag_out, int *fraglen_out)
{
	const char *argv[PC_HCMD_MAXARGS];
	size_t argl[PC_HCMD_MAXARGS];
	struct pc_tw t;
	int argc, ci;

	if (vlen < 0 || hcmd_decode((const unsigned char *)val, (size_t)vlen,
	        argv, argl, &argc) != 0)
		return -1;
	ci = hcmd_find(argv[0], argl[0]);
	if (ci < 0 || !hcmd_arity_ok(ci, argc))
		return -1;
	/* into this thread's result buffer, borrowed by the caller */
	pc_tw_init(&t, (unsigned char *)jr_out, VAL_MAX);
	hcmd_exec(ht, ci, argc, argv, argl, &t);
	*frag_out = jr_out;
	if (t.over) {
		/* larger than the buffer, so far past the forward ack's ceiling: report
		 * too big by length, which the caller refuses (fwd_reply_too_big) */
		*fraglen_out = VAL_MAX + 1;
		return 0;
	}
	if (pc_tw_done(&t) != 0)
		return -1;
	*fraglen_out = (int)t.n;
	return 0;
}

/* every H command - the reply tree rendered as RESP */
int rh_hash(struct resp_ctx *c)
{
	int ci = hcmd_find(c->cmd, c->cl), rc, lacking = 0;
	struct pc_tw t;
	char msg[96];

	if (ci < 0 || !hcmd_arity_ok(ci, c->nargs)) {
		snprintf(msg, sizeof msg, "wrong number of arguments for '%s' "
			"command", ci < 0 ? "?" : hcmds[ci].lower);
		resp_err(c->out, msg);
		return 0;
	}
	if (c->argl[1] == 0 || c->argl[1] > KEY_MAX) {
		resp_err(c->out, "key too long");
		return 0;
	}
	*c->keyp = c->argv[1];
	*c->klenp = c->argl[1];
	pc_tw_init(&t, NULL, 0);
	rc = op_hcmd(c->ht, ci, c->nargs, (const char *const *)c->argv,
		c->argl, &t, c->park_req, &lacking);
	if (rc == PC_OP_OK) {
		if (!t.n || pc_tree_resp(c->out, t.b, t.n) != t.n)
			resp_err(c->out, "internal reply error");
	} else if (rc == PC_OP_PARKED)
		resp_err(c->out, "busy");         /* park fallback only */
	else if (rc == PC_OP_ERR_GATE)
		resp_err_line(c->out, hc_gate_text(lacking));
	else if (rc == PC_OP_ERR_MODE)
		resp_err_line(c->out, hc_mode_msg);
	else if (rc == PC_OP_ERR_2BIG)
		resp_err(c->out, "hash command too large: its arguments exceed "
			"58000 bytes");
	else if (rc == PC_OP_ERR_BUSY)
		resp_err_code(c->out, "TRYAGAIN", "cluster busy, retry");
	else if (rc == PC_OP_ERR_FWD)
		resp_err(c->out, "forward failed");
	else if (rc == PC_OP_ERR_WRFAIL)
		resp_err(c->out, wr_refused_msg());
	else
		resp_err(c->out, "out of memory");
	pc_tw_free(&t);
	return 0;
}

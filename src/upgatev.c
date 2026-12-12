/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upgatev.c - read-through and write-through on the native doors: the gate a native verb or
 * binary frame passes before its op core, and the writes forwarded as Redis commands.  See
 * upgatev.h. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "store.h"
#include "ptree.h"
#include "upstream.h"
#include "proto.h"
#include "verbs.h"
#include "verbsint.h"
#include "hcmd.h"
#include "upgatev.h"

/* ---- read-through on the native doors (the RESP door's gate is in pc_verb_resp).  HELD:
 * proto parks a copy of the FRAME under its id and dispatches it again on completion */
static int up_native(pcache_htable_t *ht, int cls, int del,
		const char *const *keys, const size_t *kl, int n,
		const char **errmsg, const struct pc_upfw *fw, struct up_ans *ans)
{
	struct pc_upg g;
	const char *cn = col_name_of(ht);
	size_t cl = strlen(cn);
	int rc, verdict = pc_conn_upstream_frame_verdict();
	int rd = (cls == PC_UPC_READ || cls == PC_UPC_PROBE) && !del;
	unsigned long long end0 = rd ? pc_upstream_rm_mark(cn, cl) : 0;

	rc = pc_upstream_gate_fw(ht, cn, cl, cls, del, keys, kl, n, verdict, &g,
		fw);
	if (rc == PC_UPG_HELD) {
		pc_conn_upstream_park_frame(g.req);
		pc_conn_upstream_park_frame_mark(end0);
	} else if (rc == PC_UPG_PROCEED && rd && verdict != PC_UPV_ERROR)
		/* for pc_upstream_lost: on the run after a fetch, what went since it parked */
		pc_upstream_lost_arm(cn, cl, verdict == PC_UPV_OK ?
			pc_conn_upstream_frame_mark() : end0);
	else if (rc == PC_UPG_ANSWERED && g.done && ans && ans->want_tree) {
		up_reply_tree(&ans->tree, &g);
		return UPG_TREE;
	} else if (rc == PC_UPG_ANSWERED && g.done && !g.rerr) {
		if (ans)
			ans->ival = g.ival;        /* Redis applied it */
		return UPG_REPLY;
	} else if (rc == PC_UPG_ANSWERED)
		*errmsg = g.rerr ? g.rerr : g.wrongtype ? pc_wrongtype_msg : g.err;
	return rc;
}

/* a native get that missed: 1 its key went between the gate and the read - gate it again
 * (twice at most), the verdict cleared so it fetches */
int up_get_lost(pcache_htable_t *ht, const str *k, int *tries)
{
	const char *cn = col_name_of(ht), *kp = k->s;
	size_t kn = (size_t)k->len;

	if (!pc_upstream_lost(ht, cn, strlen(cn), &kp, &kn, 1))
		return 0;
	if (*tries >= 2) {
		pc_upstream_lost_spent();
		return 0;
	}
	(*tries)++;
	pc_conn_upstream_frame_regate();
	return 1;
}

/* the verbs upstream_writes = through forwards; the rest (conditional sets and
 * deletes, jincr, jarrappend, rlhit) are refused there, not guessed at */
static const char up_fw_refused[] = "upstream_writes = through does not "
	"forward this verb (set, setnx, setxx, add, sub, del, expire, hcmd, "
	"mset, jset and jdel are)";

static void fw_one(struct pc_upfw *fw, const char **av, size_t *al, int ac,
		int guess)
{
	static const int k1[1] = { 1 };

	memset(fw, 0, sizeof *fw);
	fw->argc = ac;
	fw->argv = av;
	fw->argl = al;
	fw->nk = 1;
	fw->kidx = k1;
	fw->guess = guess;
}

/* an add/sub's TTL as op_addsub means it: < 0 keeps the key's, 0 removes it, > 0 sets
 * it - the command after INCRBY/DECRBY, or none (0 returned) */
static int up_ctr_ttl(const char *kp, size_t kn, long long ttl,
		const char **a2, size_t *l2, char *tb, size_t tbn)
{
	if (ttl < 0)
		return 0;
	a2[0] = ttl > 0 ? "EXPIRE" : "PERSIST";
	l2[0] = ttl > 0 ? 6 : 7;
	a2[1] = kp;
	l2[1] = kn;
	if (!ttl)
		return 2;
	a2[2] = tb;
	l2[2] = (size_t)snprintf(tb, tbn, "%lld", ttl);
	return 3;
}

/* an H write forwarded as itself - argv [name, key, args...], Redis's reply as the hash
 * core's tree; arguments the handler would refuse are left to it (PROCEED) */
static int up_hcmd_fw(pcache_htable_t *ht, int cls, int del,
		const char **hv, size_t *hl, int argc, const char **errmsg,
		struct up_ans *ans)
{
	struct pc_upfw fw;
	int ci = hcmd_find(hv[0], hl[0]);

	if (ci < 0 || !hcmds[ci].write || !hcmd_arity_ok(ci, argc))
		return PC_UPG_PROCEED;
	hv[0] = hcmds[ci].name;
	hl[0] = strlen(hcmds[ci].name);
	fw_one(&fw, hv, hl, argc, PC_UPFW_HASH);
	ans->want_tree = 1;
	return up_native(ht, cls, del, &hv[1], &hl[1], 1, errmsg, &fw, ans);
}

int up_bin_gate(pcache_htable_t *ht, unsigned int verb,
		const char *pl, size_t plen, size_t koff, size_t klen,
		const char **errmsg, struct up_ans *ans)
{
	const char *kp = pl + koff;
	int cls = PC_UPC_NONE, del = 0, all = 0;

	switch (verb) {
	case PC_VERB_GET:
		cls = PC_UPC_READ;
		break;
	case PC_VERB_EXISTS: case PC_VERB_TTL:
		cls = PC_UPC_PROBE;
		break;
	case PC_VERB_SET:
		cls = PC_UPC_PLAIN;
		break;
	case PC_VERB_DEL: case PC_VERB_EXPIRE:
		cls = PC_UPC_MUTATE;
		del = 1;
		break;
	case PC_VERB_ADD: case PC_VERB_SUB: case PC_VERB_SETNX:
	case PC_VERB_SETXX:
		cls = PC_UPC_MUTATE;
		break;
	case PC_VERB_HCMD: {
		/* [argc u16] then [len u32][bytes]...; the first is the name */
		size_t e = koff + klen;

		if (plen < e + 6)
			return PC_UPG_PROCEED;  /* the codec refuses it below */
		{
			size_t nl = (size_t)rd_u32((const unsigned char *)pl + e + 2);

			if (plen - e - 6 < nl)
				return PC_UPG_PROCEED;
			cls = pc_upstream_cmd_class(pl + e + 6, nl, NULL, NULL, 0,
				&del, &all);
		}
		break;
	}
	default:
		if (verb == PC_VERB_RLHIT &&
		    pc_upstream_through(col_name_of(ht), strlen(col_name_of(ht)))) {
			pc_upstream_wt_refused(col_name_of(ht),
				strlen(col_name_of(ht)), "bin:rlhit", 9, up_fw_refused);
			*errmsg = up_fw_refused;
			return PC_UPG_ANSWERED;
		}
		return PC_UPG_PROCEED;         /* RLHIT and the rest */
	}
	if (verb == PC_VERB_HCMD && cls == PC_UPC_MUTATE &&
	    pc_upstream_through(col_name_of(ht), strlen(col_name_of(ht)))) {
		/* the H write as itself - [argc u16][(len u32)(bytes)]* after
		 * the key, the name first (checked above: 6 bytes) */
		const unsigned char *e = (const unsigned char *)kp + klen;
		size_t el = plen - koff - klen, o = 2;
		const char *hv[PC_HCMD_MAXARGS];
		size_t hl[PC_HCMD_MAXARGS];
		int hc = e[0] | e[1] << 8, i;

		if (hc < 1 || hc + 1 > PC_HCMD_MAXARGS)
			return PC_UPG_PROCEED;     /* the handler refuses it */
		for (i = 0; i < hc; i++) {
			size_t l;

			if (el - o < 4)
				return PC_UPG_PROCEED;
			l = (size_t)rd_u32(e + o);
			if (el - o - 4 < l)
				return PC_UPG_PROCEED;
			hv[i ? i + 1 : 0] = (const char *)e + o + 4;
			hl[i ? i + 1 : 0] = l;
			o += 4 + l;
		}
		hv[1] = kp;
		hl[1] = klen;
		return up_hcmd_fw(ht, cls, del, hv, hl, hc + 1, errmsg, ans);
	}
	if ((cls == PC_UPC_PLAIN || cls == PC_UPC_MUTATE || del) &&
	    pc_upstream_through(col_name_of(ht), strlen(col_name_of(ht)))) {
		/* the Redis command the verb means (TTLs are seconds) */
		const char *av[7], *a2[3];
		size_t al[7], l2[3];
		char tb[24], bb[24];
		struct pc_upfw fw;
		long long ttl = 0;
		int ac = 0, guess = PC_UPFW_STRING, n2 = 0;

		switch (verb) {
		case PC_VERB_SET: case PC_VERB_SETNX: case PC_VERB_SETXX:
			ttl = br_i64(pl + 4);
			av[ac] = "SET"; al[ac++] = 3;
			av[ac] = kp; al[ac++] = klen;
			av[ac] = pl + koff + klen; al[ac++] = plen - koff - klen;
			if (verb != PC_VERB_SET) {
				av[ac] = verb == PC_VERB_SETNX ? "NX" : "XX";
				al[ac++] = 2;
			}
			if (ttl > 0) {
				av[ac] = "EX"; al[ac++] = 2;
				av[ac] = tb;
				al[ac++] = (size_t)snprintf(tb, sizeof tb, "%lld", ttl);
			}
			break;
		case PC_VERB_DEL:
			av[ac] = "DEL"; al[ac++] = 3;
			av[ac] = kp; al[ac++] = klen;
			guess = PC_UPFW_GONE;
			break;
		case PC_VERB_EXPIRE:
			ttl = br_i64(pl + 4);
			if (ttl > 0) {
				av[ac] = "EXPIRE"; al[ac++] = 6;
				av[ac] = kp; al[ac++] = klen;
				av[ac] = tb;
				al[ac++] = (size_t)snprintf(tb, sizeof tb, "%lld", ttl);
			} else {
				av[ac] = "PERSIST"; al[ac++] = 7;  /* 0: no expiry */
				av[ac] = kp; al[ac++] = klen;
			}
			break;
		case PC_VERB_ADD: case PC_VERB_SUB:
			/* INCRBY/DECRBY, read back as the string Redis
			 * holds; the reply is Redis's new value */
			av[ac] = verb == PC_VERB_ADD ? "INCRBY" : "DECRBY";
			al[ac++] = 6;
			av[ac] = kp; al[ac++] = klen;
			av[ac] = bb;
			al[ac++] = (size_t)snprintf(bb, sizeof bb, "%lld",
				br_i64(pl + 4));
			n2 = up_ctr_ttl(kp, klen, br_i64(pl + 12), a2, l2, tb,
				sizeof tb);
			break;
		default:
			memset(&fw, 0, sizeof fw);
			fw.refuse = up_fw_refused;
			fw.what = verb == PC_VERB_HCMD ? "bin:hcmd" : "bin:?";
			fw.whatlen = strlen(fw.what);
			return up_native(ht, cls, del, &kp, &klen, 1, errmsg, &fw,
				ans);
		}
		fw_one(&fw, av, al, ac, guess);
		fw.argc2 = n2;
		fw.argv2 = a2;
		fw.argl2 = l2;
		return up_native(ht, cls, del, &kp, &klen, 1, errmsg, &fw, ans);
	}
	return up_native(ht, cls, del, &kp, &klen, 1, errmsg, NULL, ans);
}

/* a native mset on a write-through collection: one MSET, an EXPIRE per item with a TTL;
 * an mset whose keys are all the fleet's own (outside upstream_prefixes) is the handler's */
static int up_mset_fw(pcache_htable_t *ht, const struct pc_tv *v, int ta,
		const char *const *ks, const size_t *kl, int n, const char **errmsg,
		struct up_ans *ans)
{
	const char *cn = col_name_of(ht), **av = NULL, **a2 = NULL;
	size_t cl = strlen(cn), *al = NULL, *l2 = NULL;
	char *tb = NULL;
	int *kx = NULL, ac = 0, nv = 0, nx = 0, outside = 0, rc, e;
	unsigned int it;
	struct pc_upfw fw;
	static const char mixed[] = "upstream_writes = through: this mset "
		"mixes keys inside and outside upstream_prefixes - send them in two";

	av = malloc((size_t)(2 * n + 1) * sizeof *av);
	al = malloc((size_t)(2 * n + 1) * sizeof *al);
	kx = malloc((size_t)n * sizeof *kx);
	a2 = malloc((size_t)(3 * n) * sizeof *a2);
	l2 = malloc((size_t)(3 * n) * sizeof *l2);
	tb = malloc((size_t)n * 24);
	if (!av || !al || !kx || !a2 || !l2 || !tb) {
		rc = PC_UPG_ANSWERED;
		*errmsg = "upstream: out of memory forwarding the mset";
		goto out;
	}
	av[ac] = "MSET";
	al[ac++] = 4;
	for (it = 0, e = ta + 1; it < v->n[ta].len; it++, e = v->n[e].next) {
		const char *kp, *vp;
		size_t kn, vn;
		long long ttl = 0;

		if (v->n[e].type != 'm')
			continue;
		if (get_bytes(v, e, "key", &kp, &kn, KEY_MAX) != 0 || !kn ||
		        get_bytes(v, e, "value", &vp, &vn, VAL_MAX) != 0 ||
		        (pc_tv_get_int(v, e, "ttl", &ttl) == 0 && ttl > PC_TTL_MAX)) {
			ans->dropped++;            /* as the handler drops it */
			continue;
		}
		if (!pc_upstream_allowed(cn, cl, kp, kn))
			outside++;
		kx[nv++] = ac;
		av[ac] = kp; al[ac++] = kn;
		av[ac] = vp; al[ac++] = vn;
		pc_tv_get_int(v, e, "ttl", &ttl);
		if (ttl > 0) {                 /* MSET leaves none: set_local's 0 */
			a2[3 * nx] = "EXPIRE";
			l2[3 * nx] = 6;
			a2[3 * nx + 1] = kp;
			l2[3 * nx + 1] = kn;
			a2[3 * nx + 2] = tb + 24 * nx;
			l2[3 * nx + 2] = (size_t)snprintf(tb + 24 * nx, 24, "%lld",
				ttl);
			nx++;
		}
	}
	if (!nv || outside == nv) {
		rc = PC_UPG_PROCEED;           /* the fleet's own keys: here */
		goto out;
	}
	if (outside) {
		pc_upstream_wt_refused(cn, cl, "cmd:mset", 8, mixed);
		*errmsg = mixed;
		rc = PC_UPG_ANSWERED;
		goto out;
	}
	memset(&fw, 0, sizeof fw);
	fw.argc = ac;
	fw.argv = av;
	fw.argl = al;
	fw.nk = nv;
	fw.kidx = kx;
	fw.guess = PC_UPFW_STRING;
	if (nx) {
		fw.argc2 = 3;
		fw.n2 = nx;
		fw.argv2 = a2;
		fw.argl2 = l2;
	}
	ans->stored = nv;
	rc = up_native(ht, PC_UPC_PLAIN, 0, ks, kl, n, errmsg, &fw, ans);
out:
	free(av);
	free(al);
	free(kx);
	free(a2);
	free(l2);
	free(tb);
	return rc;
}

/* a j* verb's path as its handler reads it: absent is the root; -1 for one present but not
 * readable, or empty - the gate then proceeds and the handler refuses it */
static int gate_jpath(const struct pc_tv *v, int params, char *path)
{
	int pl = pc_tv_get_str(v, params, "path", path, JP_NAME_PARAM);

	if (pl < 0 && pc_tv_get(v, params, "path") < 0) {
		path[0] = '$';
		return 1;
	}
	return pl > 0 ? pl : -1;
}

int up_cmd_gate(pcache_htable_t *ht, const char *method, size_t mlen,
		const struct pc_tv *v, int params, const char **errmsg,
		struct up_ans *ans)
{
	int cls = PC_UPC_NONE, del = 0, all = 0, rc;
	const char *kp;
	size_t kn;

	if (m_is(method, mlen, "get") || m_is(method, mlen, "probe") ||
	    m_is(method, mlen, "jget"))
		cls = PC_UPC_READ;
	else if (m_is(method, mlen, "exists") || m_is(method, mlen, "ttl"))
		cls = PC_UPC_PROBE;
	else if (m_is(method, mlen, "set"))
		cls = PC_UPC_PLAIN;
	else if (m_is(method, mlen, "jset")) {
		char path[JP_NAME_PARAM];
		int pl = gate_jpath(v, params, path);
		int tn = pc_tv_get(v, params, "nx"), tx = pc_tv_get(v, params, "xx");

		if (pl < 0)
			return PC_UPG_PROCEED;
		cls = pl == 1 && (path[0] == '$' || path[0] == '.') &&
			tn < 0 && tx < 0 ? PC_UPC_PLAIN : PC_UPC_MUTATE;
	} else if (m_is(method, mlen, "del") || m_is(method, mlen, "delifeq") ||
	    m_is(method, mlen, "delifne") || m_is(method, mlen, "expire") ||
	    m_is(method, mlen, "jdel")) {
		cls = PC_UPC_MUTATE;
		del = 1;
	} else if (m_is(method, mlen, "setnx") || m_is(method, mlen, "setxx") ||
	    m_is(method, mlen, "setifeq") || m_is(method, mlen, "setifne") ||
	    m_is(method, mlen, "add") || m_is(method, mlen, "sub") ||
	    m_is(method, mlen, "jincr") || m_is(method, mlen, "jarrappend"))
		cls = PC_UPC_MUTATE;
	else if (m_is(method, mlen, "hcmd")) {
		char cmd[16];
		int cl = pc_tv_get_str(v, params, "cmd", cmd, sizeof cmd - 1);

		if (cl <= 0)
			return PC_UPG_PROCEED;
		cls = pc_upstream_cmd_class(cmd, (size_t)cl, NULL, NULL, 0, &del,
			&all);
	} else if (m_is(method, mlen, "rlhit")) {
		/* the rate limiter writes perfcached only - refused on a
		 * write-through collection, as the binary verb and RL.HIT are */
		if (!pc_upstream_through(col_name_of(ht), strlen(col_name_of(ht))))
			return PC_UPG_PROCEED;
		pc_upstream_wt_refused(col_name_of(ht), strlen(col_name_of(ht)),
			"cmd:rlhit", 9, up_fw_refused);
		*errmsg = up_fw_refused;
		return PC_UPG_ANSWERED;
	} else if (m_is(method, mlen, "mget") || m_is(method, mlen, "mset")) {
		/* many keys: mget's "keys", mset's "items"[].key */
		int ism = method[1] == 's';
		int ta = pc_tv_get(v, params, ism ? "items" : "keys");
		const char **ks;
		size_t *kl;
		unsigned int i;
		int n = 0, e;

		/* past the handler's element cap: the handler refuses it */
		if (ta < 0 || v->n[ta].type != 'a' || !v->n[ta].len ||
		        v->n[ta].len > MULTI_MAX)
			return PC_UPG_PROCEED;
		ks = malloc(v->n[ta].len * sizeof *ks);
		kl = malloc(v->n[ta].len * sizeof *kl);
		if (!ks || !kl) {
			free(ks);
			free(kl);
			*errmsg = "upstream: out of memory";
			return PC_UPG_ANSWERED;
		}
		for (i = 0, e = ta + 1; i < v->n[ta].len; i++, e = v->n[e].next) {
			if (ism) {
				if (get_bytes(v, e, "key", &kp, &kn, KEY_MAX) != 0 ||
				        !kn)
					continue;
			} else {
				if (v->n[e].type != 'b' || v->n[e].len > KEY_MAX)
					continue;
				kp = (const char *)v->n[e].p;
				kn = v->n[e].len;
			}
			ks[n] = kp;
			kl[n] = kn;
			n++;
		}
		if (ism && n && pc_upstream_through(col_name_of(ht),
		        strlen(col_name_of(ht)))) {
			rc = up_mset_fw(ht, v, ta, ks, kl, n, errmsg, ans);
			free(ks);
			free(kl);
			return rc;
		}
		rc = n ? up_native(ht, ism ? PC_UPC_PLAIN : PC_UPC_READ, 0, ks,
			kl, n, errmsg, NULL, ans) : PC_UPG_PROCEED;
		free(ks);
		free(kl);
		return rc;
	}
	if (cls == PC_UPC_NONE)
		return PC_UPG_PROCEED;
	if (get_bytes(v, params, "key", &kp, &kn, KEY_MAX) != 0 || !kn)
		return PC_UPG_PROCEED;          /* the method refuses it below */
	if ((cls == PC_UPC_PLAIN || cls == PC_UPC_MUTATE || del) &&
	    pc_upstream_through(col_name_of(ht), strlen(col_name_of(ht)))) {
		/* the Redis command the method means */
		const char *av[7], *a2[3];
		size_t al[7], l2[3];
		char tb[24], bb[24], path[JP_NAME_PARAM];
		struct pc_upfw fw;
		long long ttl = 0;
		int ac = 0, guess = PC_UPFW_STRING, pl;

		memset(&fw, 0, sizeof fw);
		if (m_is(method, mlen, "set") || m_is(method, mlen, "setnx") ||
		    m_is(method, mlen, "setxx")) {
			const char *vp;
			size_t vl;

			if (get_bytes(v, params, "value", &vp, &vl, (size_t)-1) != 0)
				return PC_UPG_PROCEED;     /* refused below */
			pc_tv_get_int(v, params, "ttl", &ttl);
			av[ac] = "SET"; al[ac++] = 3;
			av[ac] = kp; al[ac++] = kn;
			av[ac] = vp; al[ac++] = vl;
			if (!m_is(method, mlen, "set")) {
				av[ac] = m_is(method, mlen, "setnx") ? "NX" : "XX";
				al[ac++] = 2;
			}
			if (ttl > 0) {
				av[ac] = "EX"; al[ac++] = 2;
				av[ac] = tb;
				al[ac++] = (size_t)snprintf(tb, sizeof tb, "%lld", ttl);
			}
		} else if (m_is(method, mlen, "del")) {
			av[ac] = "DEL"; al[ac++] = 3;
			av[ac] = kp; al[ac++] = kn;
			guess = PC_UPFW_GONE;
		} else if (m_is(method, mlen, "expire")) {
			if (pc_tv_get_int(v, params, "ttl", &ttl) != 0)
				return PC_UPG_PROCEED;     /* refused below */
			if (ttl > 0) {
				av[ac] = "EXPIRE"; al[ac++] = 6;
				av[ac] = kp; al[ac++] = kn;
				av[ac] = tb;
				al[ac++] = (size_t)snprintf(tb, sizeof tb, "%lld", ttl);
			} else {
				av[ac] = "PERSIST"; al[ac++] = 7;
				av[ac] = kp; al[ac++] = kn;
			}
		} else if ((m_is(method, mlen, "jset") || m_is(method, mlen, "jdel")) &&
		    !pc_tv_get_bool(v, params, "mkpath")) {
			const char *vp = NULL;
			size_t vl = 0;

			pl = gate_jpath(v, params, path);
			if (pl < 0)
				return PC_UPG_PROCEED;     /* refused below */
			fw.json = 1;
			guess = PC_UPFW_JSON;
			if (m_is(method, mlen, "jset")) {
				if (get_bytes(v, params, "val", &vp, &vl, (size_t)-1) != 0)
					return PC_UPG_PROCEED; /* refused below */
				av[ac] = "JSON.SET"; al[ac++] = 8;
				av[ac] = kp; al[ac++] = kn;
				av[ac] = path; al[ac++] = (size_t)pl;
				av[ac] = vp; al[ac++] = vl;
				if (pc_tv_get_bool(v, params, "nx")) {
					av[ac] = "NX"; al[ac++] = 2;
				} else if (pc_tv_get_bool(v, params, "xx")) {
					av[ac] = "XX"; al[ac++] = 2;
				}
				if (pc_tv_get_int(v, params, "ttl", &ttl) == 0) {
					/* RedisJSON has no EX: an EXPIRE after it */
					a2[0] = ttl > 0 ? "EXPIRE" : "PERSIST";
					l2[0] = ttl > 0 ? 6 : 7;
					a2[1] = kp;
					l2[1] = kn;
					a2[2] = tb;
					l2[2] = (size_t)snprintf(tb, sizeof tb, "%lld", ttl);
					fw.argc2 = ttl > 0 ? 3 : 2;
					fw.argv2 = a2;
					fw.argl2 = l2;
				}
			} else {
				av[ac] = "JSON.DEL"; al[ac++] = 8;
				av[ac] = kp; al[ac++] = kn;
				av[ac] = path; al[ac++] = (size_t)pl;
			}
		} else if (m_is(method, mlen, "add") || m_is(method, mlen, "sub")) {
			/* INCRBY/DECRBY, the handler's defaults (by 1, ttl 0) */
			long long by = 1;

			if (pc_tv_get_int(v, params, "by", &by) != 0)
				by = 1;
			pc_tv_get_int(v, params, "ttl", &ttl);
			av[ac] = method[0] == 'a' ? "INCRBY" : "DECRBY"; al[ac++] = 6;
			av[ac] = kp; al[ac++] = kn;
			av[ac] = bb;
			al[ac++] = (size_t)snprintf(bb, sizeof bb, "%lld", by);
			fw.argc2 = up_ctr_ttl(kp, kn, ttl, a2, l2, tb, sizeof tb);
			fw.argv2 = a2;
			fw.argl2 = l2;
		} else if (m_is(method, mlen, "hcmd")) {
			/* the H write as itself, its args after the key */
			const char *hv[PC_HCMD_MAXARGS];
			size_t hl[PC_HCMD_MAXARGS];
			char cmd[16];
			int cl = pc_tv_get_str(v, params, "cmd", cmd, sizeof cmd - 1);
			int ta = pc_tv_get(v, params, "args"), hc = 2;

			if (cl <= 0)
				return PC_UPG_PROCEED;     /* the handler refuses it */
			hv[0] = cmd;
			hl[0] = (size_t)cl;
			hv[1] = kp;
			hl[1] = kn;
			if (ta >= 0) {
				unsigned int ai;

				if (v->n[ta].type != 'a')
					return PC_UPG_PROCEED;
				for (ai = 0; ai < v->n[ta].len; ai++) {
					int an = pc_tv_at(v, ta, ai);

					if (an < 0 || v->n[an].type != 'b' ||
					    hc >= PC_HCMD_MAXARGS)
						return PC_UPG_PROCEED;
					hv[hc] = (const char *)v->n[an].p;
					hl[hc++] = v->n[an].len;
				}
			}
			return up_hcmd_fw(ht, cls, del, hv, hl, hc, errmsg, ans);
		} else {
			char wn[40];

			snprintf(wn, sizeof wn, "cmd:%.*s", (int)(mlen < 32 ? mlen : 32),
				method);
			fw.refuse = up_fw_refused;
			fw.what = wn;
			fw.whatlen = strlen(wn);
			return up_native(ht, cls, del, &kp, &kn, 1, errmsg, &fw, ans);
		}
		{
			int argc2 = fw.argc2, json = fw.json;
			const char *const *v2 = fw.argv2;
			const size_t *l2p = fw.argl2;

			fw_one(&fw, av, al, ac, guess);
			fw.argc2 = argc2;
			fw.argv2 = v2;
			fw.argl2 = l2p;
			fw.json = json;
		}
		return up_native(ht, cls, del, &kp, &kn, 1, errmsg, &fw, ans);
	}
	return up_native(ht, cls, del, &kp, &kn, 1, errmsg, NULL, ans);
}

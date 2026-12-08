/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* verbbin.c - the binary codec: one fixed-layout frame = one data verb (pc_verb_bin), answered
 * through the same op cores as the other doors. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <limits.h>

#include "store.h"
#include "ptree.h"
#include "json.h"
#include "cluster.h"
#include "upstream.h"
#include "proto.h"
#include "presence.h"
#include "compat/timer.h"
#include "verbs.h"
#include "verbsint.h"
#include "hcmd.h"
#include "upgatev.h"

/* ---- the binary codec: one frame = one data verb (layouts in proto.h), its bytes used
 * in place.  When parking, a verb pre-writes its own park-failure shape into @out/@flags */

static void bw_u8(struct pc_jw *w, unsigned int v)
{
	char b = (char)v;

	pc_jw_raw(w, &b, 1);
}

static void bw_u32(struct pc_jw *w, unsigned int v)
{
	unsigned char b[4];

	b[0] = v; b[1] = v >> 8; b[2] = v >> 16; b[3] = v >> 24;
	pc_jw_raw(w, (char *)b, 4);
}

static void bw_i64(struct pc_jw *w, long long sv)
{
	unsigned long long v = (unsigned long long)sv;
	unsigned char b[8];
	int i;

	for (i = 0; i < 8; i++)
		b[i] = (unsigned char)(v >> (8 * i));
	pc_jw_raw(w, (char *)b, 8);
}

static unsigned int br_u16(const char *p)
{
	return (unsigned char)p[0] | ((unsigned int)(unsigned char)p[1] << 8);
}

long long br_i64(const char *p)
{
	unsigned long long v = 0;
	int i;

	for (i = 0; i < 8; i++)
		v |= (unsigned long long)(unsigned char)p[i] << (8 * i);
	return (long long)v;
}

#define ERRB(msg) do { *errmsg = (msg); return -1; } while (0)
const char pc_bin_unknown_verb[] = "unknown verb";

/* Redis's reply to a forwarded H command as the tree hcmd_exec builds: an integer, OK,
 * a bulk (HINCRBYFLOAT), nil, or Redis's error as the error item */
void up_reply_tree(struct pc_tw *t, const struct pc_upg *g)
{
	const char *r = g->raw, *e;
	size_t n = g->rawlen;
	long long l;

	if (g->rerr) {
		pc_tw_err(t, g->rerr);
		return;
	}
	if (!r || n < 3) {
		pc_tw_err(t, "ERR upstream: no reply");
		return;
	}
	switch (r[0]) {
	case ':':
		pc_tw_i64(t, g->ival);
		return;
	case '+':
		if (n == 5 && !memcmp(r + 1, "OK", 2))
			pc_tw_ok(t);
		else
			pc_tw_bulk(t, r + 1, n - 3);
		return;
	case '_':
		pc_tw_nil(t);
		return;
	case '$':
		/* the reply ends in CRLF: the number stops there */
		l = strtoll(r + 1, NULL, 10);
		e = memchr(r, '\n', n);
		if (l < 0) {
			pc_tw_nil(t);
			return;
		}
		if (e && (size_t)(e + 1 - r) + (size_t)l <= n) {
			pc_tw_bulk(t, e + 1, (size_t)l);
			return;
		}
		break;
	}
	pc_tw_err(t, "ERR upstream: an unexpected reply");
}

int pc_verb_bin(const char *pl, size_t plen, struct pc_jw *out, int *flags,
		unsigned int *park_req, const char **colp, size_t *collenp,
		const char **keyp, size_t *klenp, const char **errmsg, void *conn)
{
	unsigned int verb, cn;
	size_t klen, off;
	pcache_htable_t *ht;
	str k, v;
	long long by = 1, ttl = 0, nv = 0;
	unsigned int exp;
	int rc, lost_tries = 0;

	(void)conn;
	if (!plen)
		ERRB("empty request");
	verb = (unsigned char)pl[0];
	if (verb == PC_VERB_PING) {
		pc_jw_raw(out, pl + 1, plen - 1);
		return 0;
	}
	if ((verb < PC_VERB_GET || verb > PC_VERB_SUB) &&
	        verb != PC_VERB_SETNX && verb != PC_VERB_SETXX &&
	        verb != PC_VERB_RLHIT && verb != PC_VERB_HCMD)
		ERRB(pc_bin_unknown_verb);     /* proto.c counts it by this pointer */
	if (serving_denied())                  /* PING above is exempt */
		ERRB(PC_NOTREADY_MSG);
	if (plen < 4)
		ERRB("short request");
	cn = (unsigned char)pl[1];
	klen = br_u16(pl + 2);
	off = 4;
	if (verb == PC_VERB_EXPIRE || verb == PC_VERB_SET ||
	        verb == PC_VERB_SETNX || verb == PC_VERB_SETXX)
		off += 8;                      /* ttl i64 */
	else if (verb == PC_VERB_ADD || verb == PC_VERB_SUB ||
	        verb == PC_VERB_RLHIT)
		off += 16;                     /* by i64, ttl i64 */
	if (plen < off + cn + klen)
		ERRB("short request");
	if (!klen || klen > KEY_MAX)
		ERRB("missing or bad key");
	if (((verb == PC_VERB_EXPIRE || verb == PC_VERB_SET || verb == PC_VERB_SETNX ||
	        verb == PC_VERB_SETXX) && br_i64(pl + 4) > PC_TTL_MAX) ||
	        ((verb == PC_VERB_ADD || verb == PC_VERB_SUB) &&
	        br_i64(pl + 12) > PC_TTL_MAX))
		ERRB(PC_TTL_MSG);
	ht = pc_store_find(pl + off, cn);
	if (!ht)
		ERRB("no such collection");
	k.s = (char *)pl + off + cn;
	k.len = (int)klen;
	*colp = pl + off;
	*collenp = cn;
	*keyp = k.s;
	*klenp = klen;

regate:
	if (ht->shadow && conn) {
		struct up_ans ans;
		int g;

		memset(&ans, 0, sizeof ans);
		pc_tw_init(&ans.tree, NULL, 0);
		g = up_bin_gate(ht, verb, pl, plen, off + cn, klen, errmsg, &ans);
		if (g == UPG_TREE) {
			if (pc_tw_done(&ans.tree) != 0 || !ans.tree.n) {
				pc_tw_free(&ans.tree);
				ERRB("internal reply error");
			}
			pc_jw_raw(out, (const char *)ans.tree.b, ans.tree.n);
			pc_tw_free(&ans.tree);
			return 0;
		}
		pc_tw_free(&ans.tree);
		if (g == PC_UPG_HELD)
			return 0;
		if (g == PC_UPG_ANSWERED)
			return -1;
		if (g == UPG_REPLY && (verb == PC_VERB_ADD || verb == PC_VERB_SUB)) {
			bw_i64(out, ans.ival);
			return 0;
		}
		if (g == UPG_REPLY) {
			bw_u8(out, ans.ival > 0);
			return 0;
		}
	}

	switch (verb) {
	case PC_VERB_GET:
		{
			char *gb = get_buf();
			unsigned int gl = 0;

			if (!gb)
				ERRB("get failed");
			if (ht->shadow && conn)
				pc_upstream_test_pause();
			rc = op_get_buf(ht, &k, gb, VAL_MAX, &gl, &exp,
				park_req);
			if (rc == PC_OP_OK) {
				unsigned int now = get_ticks();

				/* 0 is "no expiry" on this wire: a record past its
				 * expiry since the fetch has 1 s left, never 0 */
				bw_u8(out, 1);
				bw_u32(out, !exp ? 0 : exp > now ? exp - now : 1);
				pc_jw_raw(out, gb, (size_t)gl);
				return 0;
			}
		}
		if (rc == PC_OP_ERR_TYPE)
			ERRB(pc_wrongtype_msg);
		if (rc != PC_OP_ERR_GET && ht->shadow && conn &&
		    !(park_req && *park_req) && up_get_lost(ht, &k, &lost_tries))
			goto regate;
		if (rc == PC_OP_ERR_GET) {
			ERRB("get failed");
		} else {
			bw_u8(out, 0);         /* miss; also the park fallback */
		}
		return 0;

	case PC_VERB_EXISTS:
	case PC_VERB_TTL:
		pc_pres_verb(ht, &k, verb == PC_VERB_EXISTS ? PC_PRES_EXISTS :
			PC_PRES_TTL, out, park_req);
		return 0;

	case PC_VERB_DEL:
		rc = op_del(ht, &k, park_req);
		if (op_fail_text(rc))
			ERRB(op_fail_text(rc));
		bw_u8(out, rc == PC_OP_OK);       /* parked falls back to 0 */
		return 0;

	case PC_VERB_EXPIRE:
		ttl = br_i64(pl + 4);
		rc = op_expire(ht, &k, ttl, park_req);
		if (op_fail_text(rc))
			ERRB(op_fail_text(rc));
		if (rc == PC_OP_ERR_FULL)
			ERRB("cache full");
		bw_u8(out, rc == PC_OP_OK);       /* parked falls back to 0 */
		return 0;

	case PC_VERB_ADD:
	case PC_VERB_SUB:
		by = br_i64(pl + 4);
		ttl = br_i64(pl + 12);
		if (verb == PC_VERB_SUB && by == LLONG_MIN)
			ERRB("sub: by out of range");
		if (verb == PC_VERB_SUB)
			by = -by;
		rc = op_addsub(ht, &k, by, ttl, &nv, park_req, 0);
		if (rc == PC_OP_PARKED) {
			*flags = PC_BIN_F_ERR; /* the park-failure fallback */
			pc_jw_raw(out, "cluster busy", 12);
			return 0;
		}
		if (rc == PC_OP_ERR_BUSY)
			ERRB("parked-request table full - retry");
		if (rc == PC_OP_ERR_FWD)
			ERRB("forward failed");
		if (rc == PC_OP_ERR_TYPE)
			ERRB(pc_wrongtype_msg);
		if (rc == PC_OP_ERR_NOTINT)
			ERRB("value is not an integer");
		if (rc == PC_OP_ERR_OVF)
			ERRB(PC_OVF_MSG);
		if (rc == PC_OP_ERR_WRFAIL)    /* refused: nv was never written */
			ERRB(wr_refused_msg());
		bw_i64(out, nv);
		return 0;

	case PC_VERB_HCMD: {
		const unsigned char *e = (const unsigned char *)pl + off + cn + klen;
		size_t el = plen - off - cn - klen, o = 2;
		const char *hargv[PC_HCMD_MAXARGS];
		size_t hargl[PC_HCMD_MAXARGS];
		struct pc_tw t;
		int hargc, i, ci, lacking = 0;

		if (el < 2)
			ERRB("short request");
		hargc = e[0] | e[1] << 8;      /* the name + the args after the key */
		if (hargc < 1 || hargc + 1 > PC_HCMD_MAXARGS)
			ERRB("bad argument count");
		for (i = 0; i < hargc; i++) {
			size_t l;

			if (el - o < 4)
				ERRB("short request");
			l = (size_t)rd_u32(e + o);
			if (el - o - 4 < l)
				ERRB("short request");
			hargv[i ? i + 1 : 0] = (const char *)e + o + 4;
			hargl[i ? i + 1 : 0] = l;
			o += 4 + l;
		}
		hargv[1] = k.s;
		hargl[1] = (size_t)k.len;
		ci = hcmd_find(hargv[0], hargl[0]);
		if (ci < 0)
			ERRB("not a hash command");
		if (!hcmd_arity_ok(ci, hargc + 1))
			ERRB("wrong number of arguments");
		pc_tw_init(&t, NULL, 0);
		rc = op_hcmd(ht, ci, hargc + 1, hargv, hargl, &t, park_req,
			&lacking);
		if (rc == PC_OP_OK && (pc_tw_done(&t) != 0 || !t.n)) {
			pc_tw_free(&t);
			ERRB("internal reply error");
		}
		if (rc == PC_OP_OK) {
			pc_jw_raw(out, (const char *)t.b, t.n);
		} else if (rc == PC_OP_PARKED) {
			/* the park-failure fallback is an error frame */
			*flags = PC_BIN_F_ERR;
			pc_jw_raw(out, "cluster busy", 12);
		}
		pc_tw_free(&t);
		if (rc == PC_OP_OK || rc == PC_OP_PARKED)
			return 0;
		if (rc == PC_OP_ERR_GATE)
			ERRB(hc_gate_text(lacking));
		if (rc == PC_OP_ERR_MODE)
			ERRB(hc_mode_msg);
		if (rc == PC_OP_ERR_2BIG)
			ERRB("hash command too large: its arguments exceed 58000 bytes");
		if (rc == PC_OP_ERR_BUSY)
			ERRB("parked-request table full - retry");
		if (rc == PC_OP_ERR_FWD)
			ERRB("forward failed");
		if (rc == PC_OP_ERR_WRFAIL)
			ERRB(wr_refused_msg());
		ERRB("hash command failed");
	}

	case PC_VERB_RLHIT: {
		long long win = br_i64(pl + 4), lim = br_i64(pl + 12), cnt = 0;
		int al = 0, lacking = 0;

		if (win < 1 || win > 86400000LL)
			ERRB("window_ms: 1..86400000");
		if (lim < 0 || lim >= PC_RL_MAX)
			ERRB("limit: 0 (none) .. 5999");
		rc = op_rlhit(ht, &k, win, lim, &cnt, &al, park_req, &lacking);
		if (rc == PC_OP_OK) {
			bw_i64(out, cnt);
			bw_u8(out, al ? 1 : 0);
		} else if (rc == PC_OP_PARKED) {
			/* the park-failure fallback is an error frame */
			*flags = PC_BIN_F_ERR;
			pc_jw_raw(out, "cluster busy", 12);
		} else if (rc == PC_OP_ERR_GATE) {
			ERRB(rl_gate_text(lacking));
		} else if (rc == PC_OP_ERR_MODE) {
			ERRB(rl_mode_msg);
		} else if (rc == PC_OP_ERR_TYPE) {
			ERRB(pc_wrongtype_msg);
		} else if (rc == PC_OP_ERR_BUSY) {
			ERRB("parked-request table full - retry");
		} else if (rc == PC_OP_ERR_FWD) {
			ERRB("forward failed");
		} else if (rc == PC_OP_ERR_WRFAIL) {
			ERRB(wr_refused_msg());
		} else {
			ERRB("rate-limit hit failed");
		}
		return 0;
	}

	case PC_VERB_SETNX:
	case PC_VERB_SETXX:
		v.s = (char *)pl + off + cn + klen;
		v.len = (int)(plen - off - cn - klen);
		ttl = br_i64(pl + 4);
		rc = op_setcond(ht, &k, &v, ttl, verb == PC_VERB_SETNX ?
			PC_SETCOND_NX : PC_SETCOND_XX, park_req);
		if (rc == PC_OP_OK)
			bw_u8(out, 1);
		else if (rc == PC_OP_ABSENT || rc == PC_OP_PARKED)
			bw_u8(out, 0);         /* declined; park fallback */
		else if (rc == PC_OP_ERR_MODE)
			ERRB(setcond_mode_msg);
		else if (rc == PC_OP_ERR_BUSY)
			ERRB("parked-request table full - retry");
		else if (rc == PC_OP_ERR_FWD)
			ERRB("forward failed");
		else if (rc == PC_OP_ERR_WRFAIL)
			ERRB(wr_refused_msg());
		else if (rc == PC_OP_ERR_FULL)
			ERRB("cache full");
		else
			ERRB("value too large");
		return 0;

	default:                               /* PC_VERB_SET */
		v.s = (char *)pl + off + cn + klen;
		v.len = (int)(plen - off - cn - klen);
		ttl = br_i64(pl + 4);
		rc = op_set(ht, &k, &v, ttl, park_req, 0);
		if (rc == PC_OP_OK)
			bw_u8(out, 1);
		else if (rc == PC_OP_PARKED)
			bw_u8(out, 0);         /* the park-failure fallback */
		else if (rc == PC_OP_ERR_BUSY)
			ERRB("parked-request table full - retry");
		else if (rc == PC_OP_ERR_FWD)
			ERRB("forward failed");
		else if (rc == PC_OP_ERR_WRFAIL)
			ERRB(wr_refused_msg());
		else if (rc == PC_OP_ERR_FULL)
			ERRB("cache full");
		else
			ERRB("value too large");
		return 0;
	}
}

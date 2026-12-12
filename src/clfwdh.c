/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clfwdh.c - forwarded writes (proxy mode: the holder serializes): the op frame, the holder's
 * apply and ack, the asker's ack, a birth race's demote and the forwarded JSON path ops.  The
 * frame is built on a worker, the rest runs on the peer thread. */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "compat/dprint.h"
#include "compat/timer.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "upstream.h"
#include "wal.h"
#include "events.h"                     /* applied-here notifications */
#include "verbs.h"
#include "cluster.h"
#include "clfwd.h"                   /* the proxy write plane frames */
#include "clmsg.h"
#include "clorder.h"
#include "clpeers.h"
#include "clpend.h"
#include "clsend.h"
#include "clstate.h"
#include "clreq.h"
#include "clfwdh.h"

/* ---- forwarded writes (proxy mode: the holder serializes) --------------- */

size_t build_fwd_op(unsigned char *msg, uint32_t req, int op,
		unsigned int ttl_rel, long long delta, const char *col,
		size_t collen, const char *key, size_t klen, const char *val,
		size_t vlen)
{
	return clfwd_op_frame(msg, req, C.node_id, op, ttl_rel, delta, col,
		collen, key, klen, val, vlen);
}

/* the acks of forwarded ops the master decided, sent from here -
 * the only sender on the cluster socket */
void fwd_ack_tick(void)
{
	uint32_t addr, req;
	uint16_t port;
	long long newval;
	int ok;

	while (pc_upstream_fwd_ack_take(&addr, &port, &req, &ok, &newval)) {
		pc_addr to;
		unsigned char ack[16];
		struct clfwd_ack a = { .req = req, .ok = ok, .newval = newval };

		memset(&to, 0, sizeof to);
		pc_addr_from_v4(&to, addr, ntohs(port));
		clsend_seal(&to, ack, clfwd_ack_build(ack, M_FWD_ACK, &a));
		C.st.fwd_through_acked++;
	}
}

/* a delete reaches the table a resize is filling as well as the live one, or a key the copier
 * already carried comes back at the swap */
int store_remove(pcache_htable_t *ht, const str *k)
{
	pcache_htable_t *o, *f = pc_store_del_order(ht, &o);
	int rs = pcache_ht_remove(f, k);                /* the copier's source first */

	return (o ? pcache_ht_remove(o, k) : 0) == 1 || rs == 1;
}

/* as store_remove, with the delete's version stamped under the live
 * table's bucket lock - for a remove a tombstone follows */
static int store_remove_ver(pcache_htable_t *ht, const str *k,
		unsigned long long *ver)
{
	pcache_htable_t *o, *f = pc_store_del_order(ht, &o);
	int rc, rs = 0;

	if (f != ht)                                    /* the copier's source first */
		rs = pcache_ht_remove(f, k);
	rc = pcache_ht_remove_ver(ht, k, ver) == 1;
	if (f == ht && o)
		rs = pcache_ht_remove(o, k);
	return rc || rs == 1;
}

/* the holder applies a forwarded write and acks with the outcome */
void handle_fwd_op(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	extern void pc_wal_upsert(const char *, const char *, int,
		const char *, int, unsigned int, unsigned long long);
	extern void pc_wal_del(const char *, const char *, int);
	pcache_htable_t *ht;
	unsigned char ack[16];
	uint32_t req, ttl_rel;
	long long delta, newval = 0;
	unsigned long long dver = 0;
	unsigned int cn, kn, vlen, exp = 0;
	int op, ok = 0;
	str k, v;
	char colz[256];
	const char *fkey, *fval;

	{
		struct clfwd_op f;

		if (!clfwd_op_parse(pt, n, &f))
			return;      /* truncated: dropped, never half-applied */
		req = f.req;
		op = f.op;
		ttl_rel = f.ttl_rel;
		delta = f.delta;
		cn = f.collen;
		kn = f.klen;
		vlen = f.vlen;
		/* the parse already located these; recomputing them from a
		 * literal 23 is how the header length gets two spellings */
		fkey = f.key;
		fval = f.val;
		memcpy(colz, f.col, cn);
		colz[cn] = 0;
	}
	C.px.fwd_served++;

	ht = pc_store_find(colz, cn);
	if (ht) {
		int th;

		k.s = (char *)fkey;
		k.len = (int)kn;
		/* a through key this node owns: the master decides, the read-back is stored
		 * here and acked from fwd_ack_tick; -1 is a refusal (queue full), acked now */
		th = pc_upstream_fwd_through(colz, cn, op, fkey, kn, fval, vlen,
			ttl_rel, delta, from->in4.sin_addr.s_addr, from->in4.sin_port, req);
		if (th > 0) {
			C.st.fwd_through++;
			return;
		}
		if (th < 0)
			goto acked;
		if (ttl_rel && ttl_rel != PCACHE_EXP_PRESERVE)
			exp = get_ticks() + ttl_rel;
		if (op == 0) {
			v.s = (char *)fval;
			v.len = (int)vlen;
			ok = pcache_ht_store(ht, &k, &v, exp) == 0;
			if (ok) {
				pc_ev_applied(ht, &k);          /* the holder */
				pc_wal_upsert(colz, k.s, k.len, v.s, v.len, exp,
				pcache_last_ver);
				pc_neg_clear(colz, cn, k.s, (size_t)kn);
			}
		} else if (op == 1) {
			int dead;

			ok = store_remove_ver(ht, &k, &dver) == 1;
			dead = ok && pcache_last_del_dead;
			if (ok) {
				/* logged below - numbered where it is sent */
				pc_neg_set(colz, cn, k.s, kn, C.tombstone_ms);
				/* shard and proxy keep ONE copy: the remove was the
				 * delete; else this holder's clock tombstones the rest */
				if (!pc_store_shard_enabled(ht) &&
				    !pc_store_proxy_enabled(ht))
					pc_delete_originate(colz, cn, k.s, kn,
						dver, 1);
				else
					pc_wal_del(colz, k.s, k.len);
			}
			ok = ok && !dead;    /* past its deadline: removed, acked absent as a DEL */
		} else if (op == 2) {
			/* PCACHE_EXP_PRESERVE = the Redis INCR contract: keep the
			 * holder's existing expiry, WAL the effective one */
			unsigned int eff = exp;
			unsigned char tfl = 0;

			/* INCR on a document is WRONGTYPE at the holder too */
			if (pc_store_types_strict(ht) &&
			        pcache_ht_getflags(ht, &k, &tfl) == 0 &&
			        (tfl & PCACHE_F_TYPES)) {
				newval = PC_FWD_E_TYPE;
				goto acked;
			}
			ok = pcache_ht_add_ex(ht, &k, delta,
				ttl_rel == PCACHE_EXP_PRESERVE ?
				PCACHE_EXP_PRESERVE : exp, &newval, &eff) == 0;
			if (ok) {
				char nb[24];
				int nl = snprintf(nb, sizeof nb, "%lld", newval);

				pc_wal_upsert(colz, k.s, k.len, nb, nl, eff,
				pcache_last_ver);
			}
		} else if (op == 3) {
			/* a re-arm forwarded by the node that took it: the same adopt/WAL/push
			 * as a local expire, so a spread holder carries it on */
			ok = pc_op_expire_apply(colz, cn, k.s, (size_t)kn, exp) == 1;
		} else if (op == 4 || op == 5) {
			/* SET NX (4) / XX (5): this node decides; ok = decided, newval = stored.
			 * An older node acks ok 0, reported as a refusal, never as a store */
			int r = pc_op_setcond_apply(colz, cn, k.s, (size_t)kn,
				fval, vlen,
				ttl_rel == PCACHE_EXP_PRESERVE ? 0 : (long long)ttl_rel,
				op == 4 ? 1 : 2);

			ok = r >= 0;
			newval = r == 1;
		} else if (op >= 6 && op <= 9) {
			/* SET IFEQ (6) / IFNE (7), DELEX IFEQ (8) / IFNE (9): value is
			 * [cmplen u32 LE][cmp][new]; an older node acks ok 0 = "holder rejected" */
			uint32_t cl = vlen >= 4 ? (uint32_t)(unsigned char)fval[0] |
				(uint32_t)(unsigned char)fval[1] << 8 |
				(uint32_t)(unsigned char)fval[2] << 16 |
				(uint32_t)(unsigned char)fval[3] << 24 : 0;

			if (vlen >= 4 && cl <= vlen - 4) {
				int r = pc_op_cmp_apply(colz, cn, k.s, (size_t)kn,
					fval + 4, cl, fval + 4 + cl, vlen - 4 - cl,
					ttl_rel == PCACHE_EXP_PRESERVE ? 0 :
					(long long)ttl_rel, op - 5);

				if (r == PC_OP_ERR_TYPE) {
					newval = PC_FWD_E_TYPE;
				} else {
					ok = r >= 0;
					newval = r == 1;
				}
			}
		}
	}
acked:
	{
		struct clfwd_ack a = { .req = req, .ok = ok, .newval = newval };

		clsend_seal(from, ack, clfwd_ack_build(ack, M_FWD_ACK, &a));
	}
}

void handle_fwd_ack(const unsigned char *pt, size_t n)
{
	uint32_t req;
	long long newval;
	int ok, worker = -1, kind = 0;

	{
		struct clfwd_ack a;

		if (!clfwd_ack_parse(pt, n, &a))
			return;
		req = a.req;
		ok = a.ok;
		newval = a.newval;
	}
	/* only_unanswered: a probe turned forward completes on the holder's ack, so a
	 * stray second ack must not complete it twice */
	if (clpend_retire(&C.pd, req, 1, &worker, &kind)) {
		cl_answer_heard(C.pd.retired_node);       /* S537: answered in time */
		post_done_ex(worker, req, kind, 0, ok, newval, 0, 0, NULL, 0, 0,
			0, 0, 0);
	}
}

/* the birth-race loser drops its copy and records the winner */
void handle_demote(const unsigned char *pt, size_t n)
{
	extern void pc_wal_del(const char *, const char *, int);
	pcache_htable_t *ht;
	unsigned int cn, kn, winner;
	str k;
	char colz[256];

	{
		struct clfwd_key fk;
		uint64_t ver;

		if (!clfwd_demote_parse(pt, n, &winner, &fk, &ver))
			return;
		cn = fk.collen;
		kn = fk.klen;
		memcpy(colz, fk.col, cn);
		colz[cn] = 0;
		C.px.demotes_applied++;
		ht = pc_store_find(colz, cn);
		if (ht) {
			k.s = (char *)fk.key;
			k.len = (int)kn;
			/* the copy the race found and nothing newer: a later write or the winner's
			 * own replica stays; ver 0 (an older sender) removes unconditionally */
			if (ver) {
				str lv;
				unsigned int le;
				unsigned long long lver = 0;

				if (pcache_ht_fetch_ver(ht, &k, &lv, &le, &lver) == 0) {
					free(lv.s);
					if (lver > ver) {
						C.px.demotes_kept++;
						pc_loc_set(colz, cn, fk.key, kn, (int)winner);
						return;
					}
				}
			}
			if (store_remove(ht, &k) == 1)
				pc_wal_del(colz, k.s, k.len);
		}
		pc_loc_set(colz, cn, fk.key, kn, (int)winner);
	}
}

/* ---- forwarded JSON path ops (proxy mode) ------------------------------- */

void handle_fwd_json(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	unsigned char ack[24 + MAX_FWD_VAL];
	pcache_htable_t *ht;
	uint32_t req, ttl;
	unsigned int cn, kn, pl2, vl;
	long long by, newval = 0;
	int jop, flags, rc, fraglen = 0, cnt = 0, st;
	char *frag = NULL, colz[256], pathz[512];
	const char *emsg = NULL, *kp = NULL, *vp = NULL;

	{
		struct clfwd_json j;

		if (!clfwd_json_parse(pt, n, &j))
			return;
		ttl = j.ttl;
		/* the two bounds the frame cannot express: colz and pathz are
		 * fixed buffers here, so a frame declaring more is refused */
		if (j.collen > 255 || j.plen > 511)
			return;
		req = j.req;
		jop = j.jop;
		flags = j.flags;
		by = j.by;
		cn = j.collen;
		kn = j.klen;
		pl2 = j.plen;
		vl = j.vlen;
		memcpy(colz, j.col, cn);
		colz[cn] = 0;
		memcpy(pathz, j.path, pl2);
		pathz[pl2] = 0;
		kp = j.key;
		vp = j.val;
	}
	ht = pc_store_find(colz, cn);
	if (!ht) {
		st = 2;
	} else {
		rc = pc_json_rmw(ht, kp, (int)kn,
			jop, pathz, (int)pl2,
			vp, (int)vl,
			by, (flags & 8) ? 1 : 0, (long long)ttl,
			flags & 1, (flags & 2) ? 1 : 0, (flags & 4) ? 1 : 0,
			&frag, &fraglen, &newval, &cnt, &emsg);
		/* 3 = the key holds a string (redis_types = strict) */
		st = rc == 0 ? 0 : rc == 1 ? 1 :
			emsg == pc_json_wrongtype_msg ? 3 : 2;
	}
	if (fraglen > (int)MAX_FWD_VAL) {  /* fragment too big to ship */
		/* logged: a reply over the ack ceiling otherwise failed
		 * through a forwarder with nothing to show for it */
		C.st.fwd_reply_too_big++;
		LM_WARN("cluster: a forwarded reply of %d bytes (jop %d) exceeds "
			"the %u-byte ack ceiling - refused\n", fraglen, (int)jop,
			(unsigned)MAX_FWD_VAL);
		st = 2;
		fraglen = 0;
	}
	{
		struct clfwd_jack a = {
			.req = req, .st = (unsigned char)st,
			.jop = (unsigned char)jop, .newval = newval,
			.cnt = (unsigned int)cnt,
			.frag = frag, .fraglen = (unsigned int)fraglen,
		};
		size_t an = clfwd_jack_build(ack, M_FWD_JACK, &a);

		/* frag is borrowed from pc_json_rmw's thread buffer */
		clsend_seal(from, ack, an);
	}
}

void handle_fwd_jack(const unsigned char *pt, size_t n)
{
	uint32_t req;
	long long newval = 0;
	unsigned int fraglen;
	int worker = -1, kind = 0, st, jop, cnt;
	const char *frag;

	{
		struct clfwd_jack a;

		if (!clfwd_jack_parse(pt, n, &a))
			return;
		req = a.req;
		st = a.st;
		jop = a.jop;
		newval = a.newval;
		cnt = (int)a.cnt;
		fraglen = a.fraglen;
		frag = a.frag;         /* NULL already when fraglen is 0 */
	}
	/* the JSON ack retires whether or not the request was answered -
	 * unlike the FWD ack above; see clpend_retire */
	if (!clpend_retire(&C.pd, req, 0, &worker, &kind))
		return;
	cl_answer_heard(C.pd.retired_node);
	if (kind != PC_DONE_JSON)
		return;
	post_done_ex(worker, req, PC_DONE_JSON, st == 0, st, newval, 0, 0,
		(const unsigned char *)frag, (int)fraglen, jop, cnt, 0, 0);
}

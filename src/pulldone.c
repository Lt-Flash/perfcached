/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* pulldone.c - moved out of proto.c: a parked pull or read-through fetch completes on the worker
 * that parked it - the reply built, the frame re-dispatched, the holder hint counted. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <poll.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sodium.h>

#include "iostat.h"
#include "uring.h"
#include "compat/dprint.h"
#include "json.h"                      /* the HTTP bodies, the RESP writer */
#include "ptree.h"                     /* the native door's codec */
#include "metrics.h"
#include "pc_noise.h"
#include "verbs.h"
#include "obs.h"
#include "clunk.h"
#include "store.h"
#include "events.h"
#include <arpa/inet.h>
#include "pc_slot.h"     /* pc_key_slot, for the spread holder test */
#include "core/pcache_htable.h"
#include "compat/timer.h"
#include "daemon.h"
#include "pcaddr.h"
#include "proto.h"
#include "resident.h"
#include "pubsub.h"
#include "psudp.h"
#include "uphold.h"
#include "protostate.h"
#include "memguard.h"
#include "protoint.h"
#include "tls.h"
#include "upstream.h"                /* pc_upstream_copy_exp */
#include "mgetfan.h"
#include "presence.h"
#include "wal.h"                     /* the writer pause */
#include <sodium.h>
#include <time.h>

/* hints sent, and hint-asking requests a proxy collection answered
 * from this node's own table - the client was already at the holder */
static unsigned long long hint_sent_n;
unsigned long long hint_local_n;

/* ---- pull completion (runs on the owning worker) ------------------------ */

/* the one-key result maps a parked CMD method answers with */
static void tw_flag(struct pc_tw *w, const char *key, int v)
{
	pc_tw_map(w);
	pc_tw_key(w, key);
	pc_tw_bool(w, v);
	pc_tw_end(w);
}

static void tw_int(struct pc_tw *w, const char *key, long long v)
{
	pc_tw_map(w);
	pc_tw_key(w, key);
	pc_tw_i64(w, v);
	pc_tw_end(w);
}

static void tw_error(struct pc_tw *w, const char *msg)
{
	pc_tw_map(w);
	pc_tw_key(w, "error");
	pc_tw_str(w, msg);
	pc_tw_end(w);
}

/* under shard and spread a parked reply means the client asked the wrong node: say so with
 * PC_BIN_F_MOVED and this node's map stamp after the payload; trailer length, 0 if none */
static size_t park_moved(const struct parked *pk, int *flags, char *trail)
{
	pcache_htable_t *mht = pc_store_find(pk->col, pk->collen);
	unsigned int mt = 0, ms = 0;

	if (!mht || !(pc_store_shard_enabled(mht) || pc_cluster_replicas()) ||
	        !pc_cluster_map_stamp(&mt, &ms))
		return 0;
	put32(trail, mt);
	put32(trail + 4, ms);
	*flags |= PC_BIN_F_MOVED;
	return 8;
}

void pc_proto_hint_stats(unsigned long long *sent, unsigned long long *local)
{
	*sent = __atomic_load_n(&hint_sent_n, __ATOMIC_RELAXED);
	*local = __atomic_load_n(&hint_local_n, __ATOMIC_RELAXED);
}

/* the holder hint after the payload (and any moved stamp) for a proxy collection that
 * another node answered: the node that had the record, or the node a forward went to */
static size_t park_hint(const struct parked *pk, const struct pc_pull_done *d,
		int *flags, char *trail)
{
	pcache_htable_t *ht;
	unsigned int ttl;
	int node;

	if (!pk->hint)
		return 0;
	ht = pc_store_find(pk->col, pk->collen);
	if (!ht || !pc_store_proxy_enabled(ht))
		return 0;
	if (d->kind == PC_DONE_PULL && d->found && d->from_node > 0) {
		node = d->from_node;
		ttl = d->ttl_left;              /* 0: the record has none */
	} else if ((d->kind == PC_DONE_FWD_SET || d->kind == PC_DONE_FWD_TOUCH ||
	            d->kind == PC_DONE_FWD_ADD) && d->ok && pk->target > 0) {
		node = pk->target;
		ttl = PC_HINT_TTL_UNKNOWN;      /* the client knows what it set */
	} else {
		return 0;
	}
	put32(trail, (uint32_t)node);
	put32(trail + 4, ttl);
	*flags |= PC_BIN_F_HINT;
	__atomic_fetch_add(&hint_sent_n, 1, __ATOMIC_RELAXED);
	return 8;
}

static struct parked *park_find(unsigned int req)
{
	int i;

	if (!parks)
		return NULL;
	for (i = 0; i < parks_cap; i++)
		if (parks[i].conn && parks[i].req == req)
			return &parks[i];
	return NULL;
}

static void pull_complete_body(const struct pc_pull_done *d, int rd);

/* S536: a collection whose key has ONE possible holder (shard's owner, proxy's holder) or K
 * (spread): a read nobody there answered cannot be a miss - only that node could say.  The
 * broadcast pull asks it too (S537: whom a miss may be decided without) */
int pc_pull_single_holder(const char *col, size_t collen)
{
	pcache_htable_t *ht = pc_store_find(col, collen);

	return pc_cluster_replicas() || (ht && (pc_store_shard_enabled(ht) ||
		pc_store_proxy_enabled(ht)));
}

/* "owner unavailable (node N)": the native doors' text (RESP words it as Redis does) */
static const char *unav_text(char *buf, size_t cap, int node)
{
	snprintf(buf, cap, "owner unavailable (node %d)", node);
	return buf;
}

/* a read-through fetch this worker's connection waited on is done: release the hold and
 * run the parked command, then what the client pipelined behind it, in order */
void pc_proto_upstream_complete(unsigned int req, int status)
{
	struct pc_conn *c = NULL;
	int i;

	for (i = 0; i < up_held_n; i++)
		if (up_held[i]->up_hold == req) {
			c = up_held[i];
			break;
		}
	if (!c) {
		/* the native doors: a parked FRAME, dispatched again */
		for (i = 0; i < up_frames_n; i++)
			if (up_frames[i].req == req)
				break;
		if (i == up_frames_n)
			return;                /* it closed meanwhile */
		{
			struct up_frame f = up_frames[i];
			char *b = f.frame;
			uint32_t plen = get32(b + 4);
			uint64_t id = get64(b + 8);
			int rc;

			up_frames[i] = up_frames[--up_frames_n];
			c = f.c;
			up_frame_verdict = status;
			up_frame_mark = f.mark;
			rc = f.cmd ? cmd_frame(c, b, id, b + PC_BIN_HDR, plen)
				: bin_dispatch(c, b, id, b + PC_BIN_HDR, plen);
			up_frame_verdict = 0;
			up_frame_mark = 0;
			up_frame_pending = 0;
			free(b);
			if (rc < 0) {
				c->why = "protocol error";
				conn_destroy(c);
				return;
			}
			if (conn_flush(c) < 0) {
				c->why = "write error";
				conn_destroy(c);
			}
		}
		return;
	}
	up_unhold(c);
	c->up_verdict = status;
	if (process_plaintext(c) < 0) {
		c->why = "protocol error";
		conn_destroy(c);
		return;
	}
	if (conn_flush(c) < 0) {
		c->why = "write error";
		conn_destroy(c);
		return;
	}
	if (c->close_after && !c->out_len && !c->wire_len)
		conn_destroy(c);
}


/* a RESP command that waited on the cluster has its reply in
 * place: the hold goes, and what the client pipelined behind it runs */
static void resp_park_done(struct pc_conn *c)
{
	c->park_hold = 0;
	if (c->out_failed) {               /* its reply was lost: run nothing behind it */
		conn_destroy(c);
		return;
	}
	if (process_plaintext(c) < 0) {
		c->why = "protocol error";
		conn_destroy(c);
		return;
	}
	if (conn_flush(c) < 0) {
		c->why = "write error";
		conn_destroy(c);
		return;
	}
	if (c->close_after && !c->out_len && !c->wire_len)
		conn_destroy(c);
}

/* an mget's last lookup answered: its reply in its door's shape; a held RESP connection
 * then runs what it pipelined after */
static void mget_answer(struct pc_mget *m)
{
	struct pc_conn *c = pc_mget_conn(m);
	char *buf = scratch_buf(0);

	if (pc_mget_door(m) == PC_MGET_DOOR_CMD) {
		uint64_t id = get64(pc_mget_id(m));
		struct pc_tw w;
		char ub[64];
		int un;

		if (pc_mget_unavail(m, &un)) {
			/* a key only a silent node can hold fails the whole mget in a single GET's
			 * words (S536): no per-key error in the reply's shape */
			pc_mget_free(m);
			unav_text(ub, sizeof ub, un);
			bin_reply(c, id, PC_BIN_F_ERR, ub, strlen(ub));
			if (conn_flush(c) < 0)
				conn_destroy(c);
			return;
		}
		if (!buf) {
			pc_mget_free(m);
			bin_reply(c, id, PC_BIN_F_ERR, "out of memory", 13);
			if (conn_flush(c) < 0)
				conn_destroy(c);
			return;
		}
		pc_tw_init(&w, (unsigned char *)buf, JW_REPLY_CAP);
		pc_mget_tree(m, &w);
		pc_mget_free(m);
		if (w.over)
			bin_reply(c, id, PC_BIN_F_ERR, "reply too large", 15);
		else if (pc_tw_done(&w) != 0)
			bin_reply(c, id, PC_BIN_F_ERR, "malformed reply", 15);
		else
			bin_reply(c, id, 0, (const char *)w.b, w.n);
		pc_tw_free(&w);
		if (conn_flush(c) < 0)
			conn_destroy(c);
		return;
	}
	{
		static const char big[] = "-ERR reply too large\r\n";
		struct pc_jw w;

		if (!buf) {
			pc_mget_free(m);
			out_append(c, "-ERR out of memory\r\n", 20);
		} else {
			pc_jw_init(&w, buf, JW_REPLY_CAP);
			pc_mget_resp(m, &w);
			pc_mget_free(m);
			if (w.overflow)
				out_append(c, big, sizeof big - 1);
			else
				out_append(c, w.buf, w.len);
			pc_jw_free(&w);
		}
	}
	resp_park_done(c);
}

/* a forwarded hash read returns the owner's record: the client's reply is rendered here
 * over the park's arguments and handed on as a PC_JOP_HCMD reply tree would be */
void pc_proto_pull_complete(const struct pc_pull_done *d)
{
	struct pc_pull_done dd;
	struct pc_tw rt;
	struct pc_mget *mg;
	int rendered = 0;

	if (pc_mget_pull_done(d, &mg)) {
		if (mg)
			mget_answer(mg);
		return;
	}
	if ((d->kind == PC_DONE_JSON && d->jop == PC_JOP_HCMD_READ) ||
	    d->kind == PC_DONE_PULL) {
		struct parked *pk = park_find(d->req);
		struct pc_pull_done un;
		int st = d->ok;

		if (!pk)
			return;                /* conn died while pulling */
		/* eager, store: a pull some peer left unanswered is a miss - every other node said
		 * no or nothing - only one never cached (S536 rule 3) */
		if (d->kind == PC_DONE_PULL && !d->found && pk->hargs && !pk->pres &&
		    (d->timedout || d->unasked) && !pc_pull_single_holder(pk->col, pk->collen) &&
		    !pc_upstream_pull_lost(pk->col, pk->collen, pk->key, pk->klen)) {
			un = *d;
			un.timedout = un.unasked = 0;
			un.unconfirmed = 1;
			d = &un;
		}
		if (d->kind == PC_DONE_PULL) {
			char *frag = NULL;
			int fl = 0;

			if (!pk->hargs || pk->pres)
				goto plain;
			/* a jget pulled the document - its fragment, as the
			 * owner's forwarded jget answers */
			st = pc_jget_render_pull(pk->hargs, pk->hargl, pk->col,
				pk->collen, d->val, (size_t)d->vlen, d->found,
				d->newval, &frag, &fl);
			if (st >= 0) {
				if (d->timedout)
					st = 2;
				dd = *d;
				dd.kind = PC_DONE_JSON;
				dd.jop = PC_JOP_GET;
				dd.ok = st;
				dd.val = st == 0 ? frag : NULL;
				dd.vlen = st == 0 ? fl : 0;
				pull_complete_body(&dd, 1);
				return;
			}
			/* a hash read pulled the record: 0 a hash, 1 absent, 3 wrong type */
			st = !d->found ? 1 : (d->newval & PCACHE_F_HASH) ? 0 : 3;
		}
		dd = *d;
		dd.kind = PC_DONE_JSON;
		dd.jop = PC_JOP_HCMD;
		dd.val = NULL;
		dd.vlen = 0;
		pc_tw_init(&rt, NULL, 0);
		if (!d->timedout && (st == 0 || st == 1 || st == 3) &&
		    pc_hcmd_render_read(pk->hargs, pk->hargl,
		        (const unsigned char *)d->val, (size_t)d->vlen, st,
		        &rt) == 0 && pc_tw_done(&rt) == 0) {
			rendered = 1;
			dd.ok = 0;
			dd.val = (char *)rt.b;
			dd.vlen = (int)rt.n;
		} else {
			pc_tw_free(&rt);
			dd.ok = 2;             /* holder rejected / timed out */
		}
		d = &dd;
		pull_complete_body(d, 1);
		if (rendered)
			pc_tw_free(&rt);
		return;
	}
plain:
	pull_complete_body(d, d->kind == PC_DONE_JSON && d->jop == PC_JOP_GET);
}

/* a pull found the key: this node keeps nothing (shard; spread on a non-holder), a passive
 * copy (store) or the holder's name (proxy) - for a get's park and an mget's fan-out alike */
void pc_pull_found_keep(const char *col, size_t collen, const char *key,
		size_t klen, const struct pc_pull_done *d)
{
	pcache_htable_t *ht = pc_store_find(col, collen);

	if (ht && (pc_store_shard_enabled(ht) ||
	        (pc_cluster_replicas() &&
	         !pc_spread_in_set(pc_key_slot(key, klen), 0,
	                pc_cluster_replicas())))) {
		/* serve only: shard keeps the one copy at the owner, and a spread non-holder would
		 * bring back the orphans the write path avoids (a holder that pulled keeps it) */
	} else if (ht && !pc_store_proxy_enabled(ht)) {
		/* store mode: keep the pulled value PASSIVE, TTL
		 * re-anchored - the replicate-on-demand behavior */
		str k, v;
		/* a copy of an upstream-bound collection's record
		 * never outlives its key */
		unsigned int exp = pc_upstream_copy_exp(col, collen, d->ttl_left);

		k.s = (char *)key;
		k.len = (int)klen;
		v.s = d->val;
		v.len = d->vlen;
		/* the HOLDER's version, not a local tick: clocks converge to the fleet maximum, so
		 * a local one could outrank the holder's next genuine update */
		/* a through collection's pulled record is Redis's, as a pushed one: marked (T594) */
		if (pcache_ht_store_ver(ht, &k, &v, exp,
			(unsigned char)(PCACHE_F_PASSIVE |
			(d->newval & PCACHE_F_CARRY)), d->ver) == 0)
			pc_upstream_note_copy(col, collen, key, klen, exp, d->ver);
	} else if (ht) {
		/* proxy mode: serve WITHOUT storing, remember the holder */
		pc_loc_set(col, collen, key, klen, d->from_node);
	}
}

/* @rd: the request was a read (a pull, or a forwarded document or hash read) */
static void pull_complete_body(const struct pc_pull_done *d, int rd)
{
	struct parked *pk = NULL;
	struct pc_conn *c;
	long long resume_nv;
	int resume_rc, pull_wrongtype = 0, unav = 0, unconf = 0, unav_node = 0;
	const char *pull_uperr = NULL;
	char unav_buf[64];

	pk = park_find(d->req);
	if (!pk)
		return;                        /* conn died while pulling */
	c = pk->conn;
	/* a pulled document answers a string GET with WRONGTYPE under
	 * this node's redis_types = strict (the copy is still kept, typed) */
	if (d->kind == PC_DONE_PULL && d->found && !pk->pres &&
	    (d->newval & PCACHE_F_TYPES)) {
		pcache_htable_t *tht = pc_store_find(pk->col, pk->collen);

		pull_wrongtype = tht && pc_store_types_strict(tht);
	}

	if (d->kind == PC_DONE_PULL && !d->found && d->timedout && !pk->pres)
		pull_uperr = pc_upstream_pull_lost(pk->col, pk->collen, pk->key,
			pk->klen);
	/* S536 rule 3: a read some node did not answer (or was not asked, being silent or not
	 * serving) is never "cluster busy".  Under shard, proxy and spread only that node could
	 * hold the key: "owner unavailable (node N)", at once.  Under eager and store everyone else
	 * said no or nothing: a miss, never cached.  A write that never left fails the same way */
	if (!pull_uperr && (d->timedout || d->unasked ||
	        (d->kind == PC_DONE_PULL && d->unconfirmed)) &&
	    (d->kind == PC_DONE_PULL ? !d->found : rd)) {
		if (d->kind == PC_DONE_PULL && !pc_pull_single_holder(pk->col, pk->collen))
			unconf = 1;
		else
			unav = 1;
	} else if (d->unasked && !rd && d->kind != PC_DONE_PULL &&
	        d->kind != PC_DONE_SET_RESUME) {
		unav = 1;
	}
	/* spread: K hold the key - one silent holder is not all of them, so ask the next one
	 * once (its mark is set by now, so the pick passes it over) */
	if (unav && d->kind == PC_DONE_PULL && pc_cluster_replicas() && !pk->retried &&
	    !d->unasked) {
		int h = pc_spread_pick_peer(pc_key_slot(pk->key, pk->klen),
			pc_cluster_replicas());

		if (h && h != d->unavail_node) {
			unsigned int req2 = pc_pull_begin_at(pk->col, pk->collen,
				pk->key, pk->klen, h);

			if (req2) {
				pk->retried = 1;
				pk->target = h;
				pk->req = req2;
				return;
			}
		}
	}
	if (unav) {
		unav_node = d->unavail_node ? d->unavail_node : pk->target;
		unav_text(unav_buf, sizeof unav_buf, unav_node);
	}
	if (d->kind == PC_DONE_PULL && d->found) {
		pc_pull_found_keep(pk->col, pk->collen, pk->key, pk->klen, d);
	} else if (pull_uperr) {
		/* the owner's upstream fetch failed: neither a miss nor a marker */
	} else if (unav) {
		/* answered below */
	} else if (unconf) {
		/* a miss no READY node confirmed: no negative entry, no holder forgotten - the
		 * silent node may have it, and says so once it answers */
	} else if (d->kind == PC_DONE_PULL) {
		pcache_htable_t *ht = pc_store_find(pk->col, pk->collen);

		if (ht && pc_store_shard_enabled(ht)) {
			/* an owner miss is final, except in the reshard grace: the data may
			 * still be on the old owner, so retry ONCE as a broadcast */
			if (!pk->retried && pc_shard_grace()) {
				unsigned int req2 = pc_pull_begin(pk->col,
					pk->collen, pk->key, pk->klen);

				if (req2) {
					pk->retried = 1;
					pk->req = req2;
					return;
				}
			}
		} else {
			/* the locator's node missed, but it can be stale (rewritten
			 * elsewhere): forget it and ask the fleet once before answering */
			if (ht && pc_store_proxy_enabled(ht) && pk->target &&
			        !pk->retried) {
				unsigned int req2;

				pc_loc_clear(pk->col, pk->collen, pk->key,
					pk->klen);
				req2 = pc_pull_begin(pk->col, pk->collen, pk->key,
					pk->klen);
				if (req2) {
					pk->retried = 1;
					pk->target = 0;
					pk->req = req2;
					return;
				}
			}
			pc_neg_set(pk->col, pk->collen, pk->key, pk->klen,
				pc_cluster_neg_ms());
			pc_loc_clear(pk->col, pk->collen, pk->key, pk->klen);
		}
	} else if ((d->kind == PC_DONE_FWD_DEL || d->kind == PC_DONE_FWD_TOUCH) &&
	        !d->ok && !d->timedout && pk->target && !pk->retried &&
	        pc_store_find(pk->col, pk->collen) &&
	        pc_store_proxy_enabled(pc_store_find(pk->col, pk->collen))) {
		/* a DEL or EXPIRE the locator sent to a node that no longer holds the key: ask the
		 * fleet - the probe forwards to the holder or answers absent (SET_RESUME) */
		unsigned int req2;

		pc_loc_clear(pk->col, pk->collen, pk->key, pk->klen);
		req2 = pc_probe_fwd_begin(d->kind == PC_DONE_FWD_DEL ? 1 : 3,
			pk->col, pk->collen, pk->key, pk->klen, NULL, 0,
			d->kind == PC_DONE_FWD_TOUCH ? pk->target_ttl : 0, 0);
		if (req2) {
			pk->retried = 1;
			pk->target = 0;
			pk->req = req2;
			return;
		}
	} else if ((d->kind == PC_DONE_FWD_SET || d->kind == PC_DONE_FWD_TOUCH ||
	        (d->kind == PC_DONE_FWD_SETCOND && d->newval)) && d->ok) {
		/* the write landed at the holder: the key is no longer a known miss */
		pcache_htable_t *ht = pc_store_find(pk->col, pk->collen);

		(void)ht;
		pc_neg_clear(pk->col, pk->collen, pk->key, pk->klen);
	}

	/* probe-before-place found a fleet-wide miss: replay the write through the normal core;
	 * a forward re-parks THIS entry and its ack completes it later */
	resume_rc = -1000;
	resume_nv = 0;
	if (d->kind == PC_DONE_SET_RESUME && d->ok) {
		unsigned int req2 = 0;

		if (d->jop == 3 || d->jop == 4) {
			/* a re-arm or a delete never places; remember the fleet's
			 * no, so the next miss of this key costs nothing */
			resume_rc = PC_OP_ABSENT;
			pc_neg_set(pk->col, pk->collen, pk->key, pk->klen,
				pc_cluster_neg_ms());
		} else if (d->jop == 2)
			resume_rc = pc_op_add_resume(pk->col, pk->collen,
				pk->key, pk->klen, d->newval,
				d->ttl_left == 0xFFFFFFFFu ? -1 :
				(long long)d->ttl_left, &resume_nv, &req2);
		else
			resume_rc = pc_op_set_resume(pk->col, pk->collen,
				pk->key, pk->klen, d->val, d->vlen,
				(long long)d->ttl_left, &req2);
		if (resume_rc == PC_OP_PARKED) {
			pk->req = req2;
			return;
		}
	}

	if (pk->bin == PARK_RESP) {
		/* the request came as a RESP command: complete in kind.
		 * The done kind names the verb, so no extra state parks. */
		char nb[32];
		struct pc_jw w;

		pc_jw_init(&w, nb, sizeof nb);
		if (unav) {
			/* Redis's own words for a key whose slot no working node serves
			 * (CLUSTER_REDIR_DOWN_UNBOUND), so cluster clients treat it as such */
			char rb[96];
			int rn = snprintf(rb, sizeof rb, "-CLUSTERDOWN Hash slot not served "
				"(owner node %d unavailable)\r\n", unav_node);

			out_append(c, rb, (size_t)rn);
		} else switch (d->kind) {
		case PC_DONE_PULL:
			if (pk->pres) {
				pc_pres_resp(&w, pk->pres, d->found,
					(unsigned int)d->newval, d->ttl_left);
				out_append(c, w.buf, w.len);
			} else if (pull_wrongtype || pull_uperr) {
				const char *em = pull_uperr ? pull_uperr
					: pc_wrongtype_msg;

				out_append(c, pull_uperr ? "-ERR " : "-",
					pull_uperr ? 5 : 1);
				out_append(c, em, strlen(em));
				out_append(c, "\r\n", 2);
			} else if (d->found) {
				size_t at = c->out_len;

				pc_jw_lit(&w, "$");
				pc_jw_i64(&w, d->vlen);
				pc_jw_lit(&w, "\r\n");
				if (out_append(c, w.buf, w.len) < 0 ||
				        out_append(c, d->val, (size_t)d->vlen) < 0 ||
				        out_append(c, "\r\n", 2) < 0)
					c->out_len = at;   /* resp_park_done closes it */
			} else {
				out_append(c, "$-1\r\n", 5);
			}
			break;
		case PC_DONE_FWD_SET:
			/* deliberately NOT retryable: the holder may have stored it, so a retry
			 * is safe for SET and not for INCR */
			if (d->ok)
				out_append(c, "+OK\r\n", 5);
			else if (d->timedout)
				out_append(c, "-ERR holder timed out\r\n", 23);
			else
				out_append(c, "-ERR holder rejected\r\n", 22);
			break;
		case PC_DONE_FWD_DEL:
		case PC_DONE_FWD_TOUCH:
			out_append(c, d->ok ? ":1\r\n" : ":0\r\n", 4);
			break;
		case PC_DONE_FWD_SETCOND:      /* OK, nil, or refused */
			if (d->ok)
				out_append(c, d->newval ? "+OK\r\n" : "$-1\r\n",
					5);
			else if (d->newval == PC_FWD_E_TYPE) {
				out_append(c, "-", 1);
				out_append(c, pc_wrongtype_msg,
					strlen(pc_wrongtype_msg));
				out_append(c, "\r\n", 2);
			} else if (d->timedout)
				out_append(c, "-ERR holder timed out\r\n", 23);
			else
				out_append(c, "-ERR holder rejected\r\n", 22);
			break;
		case PC_DONE_FWD_DELCOND:      /* DELEX: 1, 0, or refused */
			if (d->ok)
				out_append(c, d->newval ? ":1\r\n" : ":0\r\n", 4);
			else if (d->newval == PC_FWD_E_TYPE)
				out_append(c, "-ERR Key should be of string type if "
					"conditions are specified\r\n", 63);
			else if (d->timedout)
				out_append(c, "-ERR holder timed out\r\n", 23);
			else
				out_append(c, "-ERR holder rejected\r\n", 22);
			break;
		case PC_DONE_JSON:
			/* RL.HIT's count and allowed as *2 :n :0|1, the hash reads and JSON.GET;
			 * d->ok: 0 ok, 3 wrong type */
			if (d->jop == PC_JOP_GET &&
			    pc_jget_park_shape(pk->hargs, pk->hargl) >= 0) {
				/* JSON.GET over a pulled document */
				int sh = pc_jget_park_shape(pk->hargs, pk->hargl);
				size_t cap = (size_t)d->vlen + 128;
				char *rb = malloc(cap);
				struct pc_jw rw2;

				if (rb) {
					pc_jw_init(&rw2, rb, cap);
					pc_resp_jget_reply(&rw2, d->ok, d->val, d->vlen,
						sh & 1, (sh & 2) != 0);
					if (!rw2.overflow)
						out_append(c, rw2.buf, rw2.len);
					else
						out_append(c, "-ERR bad reply\r\n", 16);
					free(rb);
				} else {
					out_append(c, "-ERR out of memory\r\n", 20);
				}
			} else if (d->ok == 0 && d->jop == PC_JOP_HCMD && d->val) {
				/* sized by the WORST item: a nil is one tree byte
				 * and five of RESP ($-1\r\n) */
				size_t cap = (size_t)d->vlen * 6 + 1024;
				char *rb = malloc(cap);
				struct pc_jw rw2;

				if (rb) {
					pc_jw_init(&rw2, rb, cap);
					if (pc_tree_resp(&rw2, (const unsigned char *)d->val,
					        (size_t)d->vlen) == (size_t)d->vlen &&
					    !rw2.overflow)
						out_append(c, rw2.buf, rw2.len);
					else
						out_append(c, "-ERR bad reply\r\n", 16);
					free(rb);
				} else {
					out_append(c, "-ERR out of memory\r\n", 20);
				}
			} else if (d->ok == 0 && d->jop == PC_JOP_SLOCK) {
				/* the script's answer: Lua true / false */
				if (d->newval)
					out_append(c, ":1\r\n", 4);
				else
					out_append(c, "$-1\r\n", 5);
			} else if (d->ok == 0 && d->jop == PC_JOP_RLHIT) {
				pc_jw_lit(&w, "*2\r\n:");
				pc_jw_i64(&w, d->newval);
				pc_jw_lit(&w, d->count ? "\r\n:1\r\n" : "\r\n:0\r\n");
				out_append(c, w.buf, w.len);
			} else if (d->ok == 3) {
				out_append(c, "-", 1);
				out_append(c, pc_wrongtype_msg,
					strlen(pc_wrongtype_msg));
				out_append(c, "\r\n", 2);
			} else if (d->timedout) {
				out_append(c, "-ERR holder timed out\r\n", 23);
			} else {
				out_append(c, "-ERR holder rejected\r\n", 22);
			}
			break;
		case PC_DONE_FWD_ADD:
			if (d->ok) {
				pc_jw_lit(&w, ":");
				pc_jw_i64(&w, d->newval);
				pc_jw_lit(&w, "\r\n");
				out_append(c, w.buf, w.len);
			} else if (d->newval == PC_FWD_E_TYPE) {
				out_append(c, "-", 1);
				out_append(c, pc_wrongtype_msg,
					strlen(pc_wrongtype_msg));
				out_append(c, "\r\n", 2);
			} else if (d->timedout) {
				out_append(c, "-ERR holder timed out\r\n", 23);
			} else {
				out_append(c, "-ERR holder rejected\r\n", 22);
			}
			break;
		case PC_DONE_SET_RESUME:
			if (d->jop == 3 || d->jop == 4) {
				/* a re-arm or a delete: nobody has it, or nobody
				 * said so in time - nothing was done either way */
				out_append(c, ":0\r\n", 4);
			} else if (!d->ok) {   /* probe timeout: refuse */
				out_append(c, "-ERR cluster busy\r\n", 19);
			} else if (d->jop == 2) {
				if (resume_rc == PC_OP_OK) {
					pc_jw_lit(&w, ":");
					pc_jw_i64(&w, resume_nv);
					pc_jw_lit(&w, "\r\n");
					out_append(c, w.buf, w.len);
				} else {
					out_append(c, "-ERR value is not an "
						"integer or out of range\r\n",
						46);
				}
			} else if (resume_rc == PC_OP_OK) {
				out_append(c, "+OK\r\n", 5);
			} else if (resume_rc == PC_OP_ERR_FULL) {
				out_append(c, "-ERR cache full\r\n", 17);
			} else {
				out_append(c, "-ERR value too large\r\n", 22);
			}
			break;
		default:                       /* the document ops never park RESP */
			out_append(c, "-ERR protocol\r\n", 15);
		}
		free(pk->key);
		pk->key = NULL;
		free(pk->hargs);
		pk->hargs = NULL;
		pk->conn = NULL;
		resp_park_done(c);
		return;
	}

	if (pk->bin == PARK_BIN) {
		/* the request came as a data verb's frame: its fixed layout */
		uint64_t id = get64(pk->id);
		char pay[16], trail[16];       /* moved stamp + holder hint */
		const char *emsg = NULL;
		size_t pn = 0, tn;
		int tree = 0;                  /* the reply is d->val */
		int flags = 0;

		switch (d->kind) {
		case PC_DONE_FWD_SET:          /* [stored u8] */
		case PC_DONE_FWD_DEL:          /* [deleted u8] */
		case PC_DONE_FWD_TOUCH:        /* [updated u8] */
			pay[0] = d->ok ? 1 : 0;
			pn = 1;
			break;
		case PC_DONE_FWD_SETCOND:      /* [stored u8] */
		case PC_DONE_FWD_DELCOND:      /* [deleted u8]: no verb asks, kept total */
			pay[0] = d->ok && d->newval ? 1 : 0;
			pn = 1;
			break;
		case PC_DONE_JSON:             /* [count i64][allowed u8] */
			/* d->ok is the holder status (0 ok, 3 wrong type) */
			if (d->ok == 0 && d->jop == PC_JOP_HCMD && d->val) {
				tree = 1;
			} else if (d->ok == 0 && d->jop == PC_JOP_RLHIT) {
				put64(pay, (uint64_t)d->newval);
				pay[8] = d->count ? 1 : 0;
				pn = 9;
			} else {
				emsg = d->ok == 3 ? pc_wrongtype_msg :
					d->timedout ? "holder timed out" :
					"holder rejected";
			}
			break;
		case PC_DONE_FWD_ADD:          /* [value i64] */
			if (d->ok) {
				put64(pay, (uint64_t)d->newval);
				pn = 8;
			} else {
				emsg = d->newval == PC_FWD_E_TYPE ?
					pc_wrongtype_msg :
					d->timedout ? "holder timed out"
					: "holder rejected";
			}
			break;
		case PC_DONE_PULL:             /* the get reply shape */
			if (pull_wrongtype)
				emsg = pc_wrongtype_msg;
			else if (pull_uperr)
				emsg = pull_uperr;
			break;
		case PC_DONE_SET_RESUME:
			if (!d->ok) {          /* probe timeout: refuse */
				if (d->jop == 2)
					emsg = "cluster busy";
				else {
					pay[0] = 0;
					pn = 1;
				}
			} else if (d->jop == 3 || d->jop == 4) {
				pay[0] = 0;            /* nobody has it */
				pn = 1;
			} else if (d->jop == 2) {
				if (resume_rc == PC_OP_OK) {
					put64(pay, (uint64_t)resume_nv);
					pn = 8;
				} else {
					emsg = "value is not an integer";
				}
			} else if (resume_rc == PC_OP_OK) {
				pay[0] = 1;
				pn = 1;
			} else if (resume_rc == PC_OP_ERR_FULL) {
				emsg = "cache full";
			} else {
				emsg = "value too large";
			}
			break;
		default:
			emsg = "protocol";     /* document ops park CMD frames only */
		}
		if (unav)
			emsg = unav_buf;        /* PERFD_E_UNAVAILABLE */
		tn = park_moved(pk, &flags, trail);
		if (!emsg)
			tn += park_hint(pk, d, &flags, trail + tn);
		if (emsg) {
			bin_reply(c, id, PC_BIN_F_ERR, emsg, strlen(emsg));
		} else if (tree) {
			bin_reply_ex(c, id, flags, d->val, (size_t)d->vlen,
				trail, tn);
		} else if (d->kind == PC_DONE_PULL && pk->pres) {
			pn = pc_pres_bin(pay, pk->pres, d->found, d->ttl_left);
			bin_reply_ex(c, id, flags, pay, pn, trail, tn);
		} else if (d->kind == PC_DONE_PULL) {
			if (d->found) {
				char *pb = malloc(5 + (size_t)d->vlen);

				if (pb) {
					pb[0] = 1;
					put32(pb + 1, d->ttl_left);
					memcpy(pb + 5, d->val, (size_t)d->vlen);
					bin_reply_ex(c, id, flags, pb,
						5 + (size_t)d->vlen, trail, tn);
					free(pb);
				} else {
					bin_reply(c, id, PC_BIN_F_ERR, "out of memory", 13);
				}
			} else {
				pay[0] = 0;
				bin_reply_ex(c, id, flags, pay, 1, trail, tn);
			}
		} else {
			bin_reply_ex(c, id, flags, pay, pn, trail, tn);
		}
		if (conn_flush(c) < 0)
			conn_destroy(c);           /* drops this park too */
		free(pk->key);
		pk->key = NULL;
		free(pk->hargs);
		pk->hargs = NULL;
		pk->conn = NULL;
		return;
	}

	if (pk->bin == PARK_CMD) {
		/* a CMD frame: the method's reply tree; a refusal the HOLDER made is a result map
		 * {error: ...}, not an error frame (that is a method that could not run at all) */
		uint64_t id = get64(pk->id);
		unsigned char *tb = (unsigned char *)scratch_buf(0);
		struct pc_tw w;
		char trail[8];
		size_t tn = 0;
		int flags = 0;

		if (!tb) {
			/* the frame's id is answered, whatever else is short */
			bin_reply(c, id, PC_BIN_F_ERR, "out of memory", 13);
			if (conn_flush(c) < 0)
				conn_destroy(c);
			goto done;
		}
		if (pull_uperr || unav) {
			/* as the same read's local upstream failure answers; a read or write
			 * its only holder did not answer, as the data verbs' frame does */
			const char *em = pull_uperr ? pull_uperr : unav_buf;

			bin_reply(c, id, PC_BIN_F_ERR, em, strlen(em));
			if (conn_flush(c) < 0)
				conn_destroy(c);
			goto done;
		}
		pc_tw_init(&w, tb, JW_REPLY_CAP);
		switch (d->kind) {
		case PC_DONE_FWD_SET:
			tw_flag(&w, "stored", d->ok);
			break;
		case PC_DONE_FWD_DEL:
			tw_flag(&w, "deleted", d->ok);
			break;
		case PC_DONE_FWD_TOUCH:
			tw_flag(&w, "updated", d->ok);
			break;
		case PC_DONE_FWD_SETCOND:
			if (!d->ok && d->newval == PC_FWD_E_TYPE)
				tw_error(&w, pc_wrongtype_msg);
			else
				tw_flag(&w, "stored", d->ok && d->newval);
			break;
		case PC_DONE_FWD_DELCOND:
			if (d->ok)
				tw_flag(&w, "deleted", d->newval != 0);
			else if (d->newval == PC_FWD_E_TYPE)
				tw_error(&w, "Key should be of string type if "
					"conditions are specified");
			else
				tw_error(&w, d->timedout ? "holder timed out"
					: "holder rejected");
			break;
		case PC_DONE_FWD_ADD:
			if (d->ok)
				tw_int(&w, "value", d->newval);
			else if (d->newval == PC_FWD_E_TYPE)
				tw_error(&w, pc_wrongtype_msg);
			else
				tw_error(&w, d->timedout ? "holder timed out"
					: "holder rejected");
			break;
		case PC_DONE_SET_RESUME:
			if (!d->ok) {          /* probe timeout: refuse */
				if (d->jop == 2)
					tw_error(&w, "cluster busy");
				else
					tw_flag(&w, d->jop == 3 ? "updated"
						: d->jop == 4 ? "deleted" : "stored", 0);
			} else if (d->jop == 3) {
				tw_flag(&w, "updated", 0);
			} else if (d->jop == 4) {
				tw_flag(&w, "deleted", 0);
			} else if (d->jop == 2) {
				if (resume_rc == PC_OP_OK)
					tw_int(&w, "value", resume_nv);
				else
					tw_error(&w, "value is not an integer");
			} else if (resume_rc == PC_OP_OK) {
				tw_flag(&w, "stored", 1);
			} else if (resume_rc == PC_OP_ERR_FULL) {
				tw_error(&w, "cache full");
			} else {
				tw_error(&w, "value too large");
			}
			break;
		case PC_DONE_JSON:
			/* d->ok carries the holder status: 0 ok, 1 benign
			 * absent, 2 error/timeout, 3 the key holds a string */
			if (d->ok == 3) {
				tw_error(&w, d->jop == PC_JOP_RLHIT ?
					pc_wrongtype_msg :     /* a string op's */
					pc_json_wrongtype_msg);
				break;
			}
			switch (d->jop) {
			case PC_JOP_SET:
				tw_flag(&w, "set", d->ok == 0);
				break;
			case PC_JOP_DEL:
				tw_flag(&w, "deleted", d->ok == 0);
				break;
			case PC_JOP_INCR:
				if (d->ok == 0)
					tw_int(&w, "value", d->newval);
				else
					tw_error(&w, "holder rejected");
				break;
			case PC_JOP_APPEND:
				if (d->ok == 0)
					tw_int(&w, "count", d->count);
				else
					tw_error(&w, "holder rejected");
				break;
			case PC_JOP_HCMD:
				/* the deciding node's reply tree IS the reply: a valid
				 * item of this codec (i b n a o e), handed on as it came */
				if (d->ok == 0 && d->val)
					pc_tw_raw(&w, d->val, (size_t)d->vlen);
				else
					tw_error(&w, "holder rejected");
				break;
			case PC_JOP_RLHIT:
				if (d->ok == 0) {
					pc_tw_map(&w);
					pc_tw_key(&w, "count");
					pc_tw_i64(&w, d->newval);
					pc_tw_key(&w, "allowed");
					pc_tw_bool(&w, d->count != 0);
					pc_tw_end(&w);
				} else {
					tw_error(&w, "holder rejected");
				}
				break;
			default:               /* GET: the fragment's JSON text */
				if (d->ok == 0 && d->val) {
					pc_tw_map(&w);
					pc_tw_key(&w, "found");
					pc_tw_bool(&w, 1);
					pc_tw_key(&w, "value");
					pc_tw_bulk(&w, d->val, (size_t)d->vlen);
					pc_tw_end(&w);
				} else {
					tw_flag(&w, "found", 0);
				}
			}
			break;
		default:                       /* PC_DONE_PULL: the get reply */
			if (pk->pres) {
				pc_pres_tree(&w, pk->pres, d->found, d->ver,
					d->ttl_left);
			} else if (pull_wrongtype) {
				tw_error(&w, pc_wrongtype_msg);
			} else if (d->found) {
				pc_tw_map(&w);
				pc_tw_key(&w, "found");
				pc_tw_bool(&w, 1);
				pc_tw_key(&w, "source");
				pc_tw_str(&w, "cluster");
				pc_tw_key(&w, "value");
				pc_tw_bulk(&w, d->val, (size_t)d->vlen);
				pc_tw_key(&w, "ttl");
				pc_tw_i64(&w, d->ttl_left ? (long long)d->ttl_left
					: -1);
				pc_tw_end(&w);
			} else {
				tw_flag(&w, "found", 0);
			}
		}
		tn = park_moved(pk, &flags, trail);
		if (pc_tw_done(&w) == 0)
			bin_reply_ex(c, id, flags, (const char *)w.b, w.n, trail, tn);
		else
			bin_reply(c, id, PC_BIN_F_ERR, "reply too large", 15);
		if (conn_flush(c) < 0)
			conn_destroy(c);
	}

done:

	free(pk->key);
	pk->key = NULL;
	free(pk->hargs);
	pk->hargs = NULL;
	pk->conn = NULL;
}

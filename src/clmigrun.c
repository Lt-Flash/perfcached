/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clmigrun.c - the migration walk: records moved or copied to a peer through the ack-gated
 * window (reshard, proxy rebalance, eager repair and backfill), coldest first when asked, and
 * the bulk hand-off for records above the datagram ceiling.  Peer thread. */
#include <poll.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "compat/dprint.h"
#include "compat/timer.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "wal.h"
#include "pc_slot.h"
#include "cluster.h"
#include "clane.h"
#include "clbulk.h"
#include "clcodec.h"
#include "clmig.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clplace.h"
#include "clsend.h"
#include "clspread.h"
#include "clstate.h"
#include "clrecwalk.h"
#include "clreq.h"
#include "clsweep.h"
#include "clmigrun.h"

/* digest-gated sweep: a slot bitmap, and the slots the running repair walk is confined to
 * (NULL when the cycle is not gated) */
const unsigned char *sg_walk_filter;
/* a diff walk sends copies but, unlike a backfill, still holds this node's own recovered ones */
int mig_diff_walk;

struct mig_ctx {
	const char *col;
	struct peer *to;
	long long budget;
	unsigned int now;
	unsigned int min_age;          /* coldest-first threshold, 0 = all */
	int shard;                     /* reshard run: move ONLY the keys
	                                * whose HRW owner is @to */
	int repl;                      /* eager store: COPY records newer than @since
	                                * to @to; the local record stays */
	unsigned int since;
	int incl_passive;              /* one-shot backfill: send copies too */
	int stopped;                   /* the walk hit the budget */
	const char *only_col;          /* restrict the run to one collection
	                                * (per-collection marks), NULL = all */
	long long scan_deadline_ms;    /* walk deadline so a tick never costs heartbeats;
	                                * unreached victims resume next tick, 0 = none */
	unsigned scanned;              /* records seen, for the pump gate */
	int held;                      /* recovered records held back */
};

static int mig_cb(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *arg)
{
	struct mig_ctx *m = arg;
	unsigned char *msg;
	pcache_htable_t *ht;
	unsigned int cn = (unsigned int)strlen(m->col), ttl_left = 0;
	uint32_t req;
	size_t n;
	str k;
	extern void pc_wal_del(const char *, const char *, int);

	if ((m->scanned++ & 511) == 0) {
		beat_pump();
		if (m->scan_deadline_ms && cl_now_ms() >= m->scan_deadline_ms) {
			m->stopped = 1;
			return -1;
		}
	}
	if (self_mig_scan_recs && m->scanned > self_mig_scan_recs) {
		m->stopped = 1;
		return -1;
	}
	if (m->budget <= 0) {
		m->stopped = 1;
		return -1;
	}
	if (mt->expires) {
		/* a record dying before its next read is not worth moving; for the repair sweep
		 * that horizon is one sweep period (pc_repl_push has no threshold) */
		unsigned int horizon = m->repl ? REPL_SWEEP_BEATS : 60;

		if (mt->expires <= m->now + horizon) {
			if (m->repl)
				C.px.repl_skipped_dying++;
			return 0;
		}
		ttl_left = mt->expires - m->now;
	}
	if (key->len > 4096)
		return 0;
	if (m->repl) {
		/* eager sends only what this node authored: re-sending a PASSIVE (received) copy
		 * would echo the keyspace around the fleet forever */
		if ((mt->rflags & PCACHE_F_PASSIVE) && !m->incl_passive)
			return 0;
		/* since == 0 is no lower bound at all: a record written in the daemon's first
		 * second carries wtick 0 */
		if (m->since && mt->wtick <= m->since)
			return 0;
		/* a recovered record waits for reconcile: expiry leaves no tombstone, so pushing
		 * a restored copy could resurrect a key that expired everywhere else */
		/* not for backfill/set-repair (incl_passive): reconcile waits for a cold peer,
		 * so holding the walk that warms it would hold both forever */
		if ((!m->incl_passive || mig_diff_walk) && rec_held(mt->wtick)) {
			m->held++;
			return 0;
		}
	}
	if (m->shard) {
		/* the ownership pass: shard keys move by HRW owner */
		if (pc_shard_owner(m->col, cn, key->s,
		        (size_t)key->len) != m->to->node)
			return 0;
	}
	/* the sweep repairs toward the push's replica set only; unscoped, it would copy every
	 * record to every peer and turn spread back into eager */
	{
		int kk = pc_cluster_replicas();

		if (m->repl && kk &&
		        !pc_spread_in_set(pc_key_slot(key->s, (size_t)key->len),
		                m->to->node, kk))
			return 0;
	}
	/* a gated cycle walks only the slots whose digests differed */
	if (m->repl && sg_walk_filter &&
	        !SG_BIT(sg_walk_filter, pc_key_slot(key->s, (size_t)key->len)))
		return 0;
	/* coldest-first: pass A computed a minimum AGE for this tick's
	 * victims - younger records stay put */
	if (m->min_age) {
		unsigned int age = m->now >= mt->wtick ? m->now - mt->wtick
			: 0xffffffffu;

		if (mt->wtick && age < m->min_age)
			return 0;
	}

	/* stub first, never reinstate: delete and locate at @to BEFORE sending - a lost
	 * transfer is a miss, never a fork; a replication copy just retries next tick */
	ht = pc_store_find(m->col, cn);
	if (!ht) {
		m->stopped = 1;
		return -1;
	}
	k.s = key->s;
	k.len = key->len;
	n = MIG_RHDR + cn + (size_t)key->len + (size_t)val->len;
	/* room first: a stubbed record that cannot be sent is gone; this one waits for the next tick */
	if (val->len > MAX_FWD_VAL ? C.bulkb_len + n > MIG_BATCH_CAP
	    : C.migb.len + 2 + MIG_GHDR + n > C.migb.cap) {
		m->stopped = 1;
		return -1;
	}
	if (!m->repl) {
		if (pcache_ht_remove(ht, &k) != 1)
			return 0;
		pc_wal_del(m->col, key->s, key->len);
		pc_loc_set(m->col, cn, key->s, (size_t)key->len, m->to->node);
	} else {
		C.px.repl_out++;
	}

	/* a record above the datagram ceiling goes to the bulk TCP batch (same record format) */
	if (val->len > MAX_FWD_VAL) {
		{
			unsigned char *rp = C.bulkb + C.bulkb_len;
			struct clmig_rec br = {
				.ttl_left = ttl_left,
				.col = m->col, .collen = cn,
				.key = key->s, .klen = (unsigned int)key->len,
				.val = val->s, .vlen = (unsigned int)val->len,
				.ver = mt->ver,
				.flags = (unsigned char)(mt->rflags & PCACHE_F_CARRY)
			};

			clmig_rec_write(rp, &br);
		}
		C.bulkb_len += n;
		C.bulk_recs++;
		m->budget -= (long long)n;
		return 0;
	}

	/* collect, never send here: the pump paces the gathered groups through the ack window
	 * once the scan drops its locks; record [ttl4][cn1][klen2][vlen4][ver8][col][key][val] */
	{
		int opened = clmig_open_for(&C.migb, n, MIG_GHDR,
			MIG_GATHER_CAP, &msg);

		if (opened < 0) {
			m->stopped = 1;
			return -1;
		}
		if (opened) {
			/* a fresh group: the header CONTENTS belong to this protocol, not clmig */
			/* 31 bits: a group id must never look like a parked-request
			 * handle (PEND_TAG) */
			req = ++C.next_req & ~PEND_TAG;
			if (!req)
				req = ++C.next_req & ~PEND_TAG;
			clmig_group_hdr(msg, MIG_GHDR,
				m->repl ? M_REPL_MANY : M_MIGRATE_MANY,
				req, C.node_id, 0);   /* patched as records land */
		}
	}
	{
		struct clmig_rec r = {
			.ttl_left = ttl_left,
			.col = m->col, .collen = cn,
			.key = key->s, .klen = (unsigned int)key->len,
			.val = val->s, .vlen = (unsigned int)val->len,
			.ver = mt->ver,
			.flags = (unsigned char)(mt->rflags & PCACHE_F_CARRY),
		};

		clmig_rec_write(clmig_record_at(&C.migb), &r);
		clmig_record_done(&C.migb, n, 7);   /* count2 sits at +7 */
	}
	m->budget -= (long long)n;
	return 0;
}

/* coldest-first pass A: a log2-age byte histogram picks the age threshold whose older side
 * covers the tick budget, without copying a key */
struct age_hist {
	unsigned long long bytes[32];  /* age is 32-bit: floor(log2) is 0..31 */
	unsigned int now;
	unsigned int scanned;
};

static int age_cb(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *arg)
{
	struct age_hist *h = arg;
	unsigned int age, b;

	/* a whole-table walk on the cluster thread: beat and stamp progress as the others do */
	if ((h->scanned++ & 511) == 0)
		beat_pump();
	if (key->len > 4096)
		return 0;
	age = (!mt->wtick || h->now < mt->wtick) ? 0xffffffffu
		: h->now - mt->wtick;
	b = 0;
	while (b < 31 && (age >> (b + 1)))
		b++;                           /* b = floor(log2(age)); the never-written
	                                    * 0xffffffff sentinel lands in 31, the coldest */
	h->bytes[b] += 11u + (unsigned int)key->len +
		(unsigned int)val->len;
	return 0;
}

static unsigned int pick_min_age(pcache_htable_t *ht, unsigned int now,
		long long budget)
{
	struct age_hist h;
	unsigned long long acc = 0;
	int b;

	memset(&h, 0, sizeof h);
	h.now = now;
	pcache_ht_iter_meta(ht, age_cb, &h);
	for (b = 31; b >= 0; b--) {
		acc += h.bytes[b];
		if ((long long)acc >= budget)
			return b ? 1u << b : 0;
	}
	return 0;                          /* everything fits: no threshold */
}

/* a re-send is idempotent: the receiver stores a duplicate as "not newer" and acks
 * again; the ack handler frees the slot on the first ack and ignores the rest */
/* clmig hands back each due datagram's offset, so it needs no seal_send of its own */
static void mig_resend_one(void *ctx, size_t off)
{
	const pc_addr *to = ctx;

	clsend_seal(to, C.migb.b + off + 2, pc_g16(C.migb.b + off));
	C.px.migrate_retx++;
}

static void mig_retransmit(const pc_addr *to)
{
	clmig_retransmit(&C.mig, cl_now_ms(), mig_resend_one, (void *)to);
}

/* the run's target slot now holds another node, or none */
int mig_slot_moved(const struct peer *p, int node0, const pc_addr *to0)
{
	return __atomic_load_n(&p->node, __ATOMIC_ACQUIRE) != node0 || !addr_eq(&p->addr, to0);
}

/* one 20 ms turn of the migration pump: datagrams, and frames the lane received.  The ack window
 * can hold the peer thread for its whole 5 s deadline (a frozen target never acks), so the
 * multicast socket is watched too - the peers' beats come by it, and unread every other peer
 * turns suspect here and a pull finds no holder to ask - and the pending table's timeouts run,
 * so a pull parked meanwhile gives up at its own deadline and its read asks the next holder */
static void mig_pump_poll(struct pollfd pf[3])
{
	static long long last_sweep;
	long long now;

	if (poll(pf, 3, 20) > 0) {
		drain_dgrams();
		if (pf[2].fd >= 0 && (pf[2].revents & POLLIN))
			drain_lane();
	}
	now = cl_now_ms();
	if (now - last_sweep >= PEND_SWEEP_MS) {
		last_sweep = now;
		expire_pending();
	}
}

/* a table walk of the sweep or a migration; -1 when it could not run, as pcache_ht_iter_meta */
int cl_walk(pcache_htable_t *ht, unsigned int *cursor, pcache_iter_meta_cb cb, void *ctx)
{
	if (self_walk_nomem_until && cl_now_ms() < self_walk_nomem_until)
		return -1;
	return cursor ? pcache_ht_iter_meta_from(ht, cursor, cb, ctx)
		: pcache_ht_iter_meta(ht, cb, ctx);
}

/* a shard or proxy walk resumes where the last tick's stopped: shard per (peer slot, collection),
 * proxy per collection; a slot that changed hands starts over */
static unsigned int shard_cur[PC_CL_MAXPEER][PC_MAX_COLLECTIONS];
static int shard_cur_node[PC_CL_MAXPEER];
static unsigned int proxy_cur[PC_MAX_COLLECTIONS];

static unsigned int *mig_cursor(const struct peer *to, int shard, int c)
{
	long i = to - C.pt.peers;

	if (c < 0 || c >= PC_MAX_COLLECTIONS)
		return NULL;
	if (!shard)
		return &proxy_cur[c];
	if (i < 0 || i >= PC_CL_MAXPEER)
		return NULL;
	if (shard_cur_node[i] != to->node) {
		memset(shard_cur[i], 0, sizeof shard_cur[i]);
		shard_cur_node[i] = to->node;
	}
	return &shard_cur[i][c];
}

int run_migration(struct peer *to, long long budget, int mode,
		unsigned int since, const char *only_col, int *clean,
		unsigned int *cursor, int incl_passive)
{
	struct mig_ctx m;
	int i, moved = 0, unfinished = 0, failed = 0, moved_away = 0;
	/* the pump dispatches datagrams: a goodbye and a join there can hand the slot to
	 * another address, and nothing of this run is that node's */
	int node0 = to->node;
	pc_addr to0 = to->addr;

	m.to = to;
	m.budget = budget;
	m.shard = mode == 1;
	m.repl = mode == 2;
	m.since = since;
	m.incl_passive = incl_passive;
	m.stopped = 0;
	m.only_col = only_col;
	m.now = get_ticks();
	m.scanned = 0;
	m.held = 0;
	m.scan_deadline_ms = cl_now_ms() + 1500;
	if (clean)
		*clean = 0;
	if (!C.migb.b) {
		if (clmig_buf_init(&C.migb, MIG_BATCH_CAP) != 0)
			return 0;
	}
	if (!C.bulkb) {
		C.bulkb = malloc(MIG_BATCH_CAP);
		if (!C.bulkb)
			return 0;
	}
	clmig_buf_reset(&C.migb);
	C.bulkb_len = 0;
	C.bulk_recs = 0;
	clmig_reset(&C.mig);
	for (i = 0; i < pc_store_count() && m.budget > 0; i++) {
		if (!pc_store_live(i))
			continue;
		pcache_htable_t *ht = pc_store_ht(i);

		if (m.repl ? !pc_store_eager_enabled(ht)
		    : m.shard ? !pc_store_shard_enabled(ht)
		              : !pc_store_proxy_enabled(ht))
			continue;
		if (m.only_col && strcmp(m.only_col, pc_store_name(i)))
			continue;
		m.col = pc_store_name(i);
		/* reshard/replication move by OWNERSHIP/AGE MARK, never
		 * temperature */
		m.min_age = (m.shard || m.repl) ? 0
			: pick_min_age(ht, m.now, m.budget);
		{
			unsigned int *cur = cursor ? cursor
				: m.repl ? NULL : mig_cursor(to, m.shard, i);

			/* -1 with nothing stopping it: the walk could not run, its cursor untouched */
			if (cl_walk(ht, cur, mig_cb, &m) < 0 && !m.stopped)
				failed = 1;
			unfinished |= cur && !cursor && *cur;
		}
	}
	/* a walk that has not reached the table's end yet keeps the shard grace open too */
	moved = C.migb.len > 0 || C.bulkb_len > 0 || (m.shard && unfinished);
	C.last_run_scanned = m.scanned;

	/* the pump: an ack-gated window never overruns the receiver's UDP buffer; victims are
	 * already stubbed, so one undelivered by the deadline is a counted miss */
	if (C.migb.len) {
		long long deadline = cl_now_ms() + 5000;
		size_t off = 0;
		unsigned int sent = 0, lost = 0, n = 0;
		const unsigned char *gp = NULL;
		/* the lane too: a forced peer's acks come back by it */
		struct pollfd pf[3] = { { .fd = C.fd, .events = POLLIN },
			{ .fd = C.mfd, .events = POLLIN },
			{ .fd = clane_rx_fd(), .events = POLLIN } };

		while (clmig_group_walk(&C.migb, &off, &gp, &n)) {
			while (clmig_inflight(&C.mig) >= MIG_WINDOW &&
			        cl_now_ms() < deadline) {
				mig_pump_poll(pf);
				if ((moved_away = mig_slot_moved(m.to, node0, &to0)))
					break;
				beat_pump();   /* the ack window may poll for as
				                * long as PEER_UP_MS - never mute */
				mig_retransmit(&to0);
			}
			if (moved_away || cl_now_ms() >= deadline) {
				lost += clmig_group_count(gp);   /* walked past, never sent */
				break;
			}
			clsend_seal(&to0, gp, n);
			/* track each group: a loss is charged in records,
			 * and a late ack costs one re-send, not a cycle */
			/* gp sits just past the group's len2 header; `off` has already moved on */
			clmig_track(&C.mig, clmig_group_req(gp), clmig_group_count(gp),
				(size_t)(gp - C.migb.b) - 2, cl_now_ms());
			C.px.migrate_dgrams++;
			sent++;
		}
		while (!moved_away && clmig_inflight(&C.mig) > 0 && cl_now_ms() < deadline) {
			mig_pump_poll(pf);
			if ((moved_away = mig_slot_moved(m.to, node0, &to0)))
				break;
			beat_pump();
			mig_retransmit(&to0);
		}
		/* losses in records: unsent groups plus sends still unacked
		 * after MIG_RETX re-sends each */
		while (clmig_group_walk(&C.migb, &off, &gp, &n))
			lost += clmig_group_count(gp);
		lost += (unsigned int)clmig_lost_records(&C.mig);
		if (lost) {
			C.px.migrate_lost += lost;
			LM_WARN("rebalancer: %u record(s) unconfirmed across "
				"%u datagram(s) after re-sending each up to %d "
				"times (receiver slow or unreachable) - stubs "
				"stand, the keys read as misses\n",
				lost, sent, MIG_RETX);
		}
		clmig_buf_reset(&C.migb);
		clmig_reset(&C.mig);
		if (clean)
			/* with a cursor, the cursor reports the walk's end, so
			 * this only says whether the slice lost anything */
			*clean = !moved_away &&
				(cursor ? lost == 0 : (!m.stopped && lost == 0));
	} else if (clean) {
		*clean = cursor ? 1 : !m.stopped;  /* nothing to send: clean
		                                * = the peer is in sync */
	}

	/* oversized victims (already stubbed) go to the bulk thread */
	if (C.bulkb_len) {
		if (!moved_away && clbulk_offer(&C.bk, C.bulkb, C.bulkb_len, C.bulk_recs,
		        m.repl ? CLBULK_KIND_REPLICA : CLBULK_KIND_MIGRATE,
		        &to0)) {
			C.bulkb = NULL;        /* re-alloc next tick */
		} else if (m.repl) {
			/* repair: the record is still here, so a refused offer only marks
			 * THIS peer's cycle unclean - a node-wide flag would pin every mark */
			__atomic_fetch_add(&C.px.repl_bulk_lost, 1,
				__ATOMIC_RELAXED);
			if (clean)
				*clean = 0;
		} else {
			/* the bulk thread is still on the last batch, or the target left:
			 * these stubs are lost - honest misses, counted */
			C.px.migrate_lost += C.bulk_recs;
			LM_WARN("rebalancer: %s, %u oversized record(s) dropped to "
				"misses\n", moved_away ? "the target left" :
				"bulk channel busy", C.bulk_recs);
		}
		C.bulkb_len = 0;
		C.bulk_recs = 0;
	}
	if (m.held) {
		C.st.repl_held_recovered += (unsigned long long)m.held;
		if (clean)
			*clean = 0;        /* the mark must not pass them */
	}
	if (failed && clean)
		*clean = 0;                /* nothing was scanned: no cycle ended */
	return moved;
}

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clbulkio.c - the bulk TCP plane (records above the datagram ceiling) and the bootstrap pull
 * over it: the bulk thread owns every TCP socket, so membership never stalls on TCP timeouts.
 * boot_tick runs on the peer thread and hands the pull to the bulk thread under bmx. */
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sodium.h>

#include "compat/compat.h"             /* the Lamport clock */
#include "compat/dprint.h"
#include "compat/timer.h"
#include "core/pcache_htable.h"
#include "core/pcache_arena.h"
#include "quiesce.h"
#include "store.h"
#include "upstream.h"
#include "upgrade.h"
#include "wal.h"
#include "ackstate.h"                /* the watermarks */
#include "events.h"                     /* applied-here notifications */
#include "pc_noise.h"
#include "pc_slot.h"
#include "cluster.h"
#include "clboot.h"
#include "clbulk.h"
#include "clcodec.h"                 /* the LE wire codec */
#include "clmig.h"
#include "clorder.h"
#include "clpeers.h"
#include "clplace.h"
#include "clrecv.h"                  /* replication receive/apply */
#include "clspread.h"
#include "cltomb.h"                  /* tombstones+acks */
#include "logrl.h"
#include "clstate.h"
#include "clfwdh.h"
#include "clpullsrv.h"
#include "clrecwalk.h"
#include "clresync.h"
#include "clbulkio.h"

static void bulk_bind_self(int fd);

/* the bootstrap PULL: a joiner holding nothing asks ONE ready peer for a full bulk-TCP walk, ready
 * when it ends; the ask is a record count no batch can have, and an older peer just closes */
#define BOOT_MAGIC      0xFFFFFFFFu
#define BOOT_KIND_PULL  1
#define BOOT_BUF        (512u * 1024u)

/* ---- LE helpers -------------------------------------------------------- */
/* clcodec.h's LE helpers, under the short names used below */
#define p16 pc_p16
#define p32 pc_p32
#define p64 pc_p64
#define g16 pc_g16
#define g32 pc_g32
#define g64 pc_g64


/* who to pull the bootstrap from: live, READY, holding records ahead of none, lowest id first,
 * handed to the bulk thread.  1 = a pull is on its way, 0 = nobody qualifies yet */
static int boot_request(void)
{
	long long now = cl_now_ms();
	pc_addr addr[BOOT_MAX_CAND];
	int id[BOOT_MAX_CAND], n = 0, i, j, held_unready = 0, anyent = 0;
	unsigned int ent[BOOT_MAX_CAND];
	int pref = C.boot_prefer;
	struct spcs sp;

	sp.n = 0;
	if (C.rejoin_on && C.rejoin_whole)
		(void)pc_ack_fleet_each(spcs_cb, &sp);
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int pid = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);
		unsigned int pe = p->entries;

		if (pid && clpeers_live(p, now) && p->nstate != PC_NST_READY && pe)
			held_unready = 1;      /* still replaying, or not admitted yet */
		if (!pid || !clpeers_live(p, now) ||
		        p->nstate != PC_NST_READY || (C.rejoin_on && !is_witness(p)) ||
		        (C.rejoin_on && C.rejoin_whole && pid != pref &&
		         peer_short(p, &sp, now, 1) == 1))
			continue;
		anyent |= pe > 0;
		/* insertion sort: a rejoin's survivor first, then (holds records) desc, id asc */
		for (j = n; j > 0; j--) {
			int before = id[j - 1] == pref ? 0 : pid == pref ? 1
				: (ent[j - 1] > 0) != (pe > 0)
				? (pe > 0) : pid < id[j - 1];

			if (!before)
				break;
			if (j < BOOT_MAX_CAND) {
				addr[j] = addr[j - 1];
				id[j] = id[j - 1];
				ent[j] = ent[j - 1];
			}
		}
		if (j < BOOT_MAX_CAND) {
			addr[j] = p->addr;
			id[j] = pid;
			ent[j] = pe;
		}
		if (n < BOOT_MAX_CAND)
			n++;
	}
	/* empty ready peers say nothing while one not ready yet holds records: after a whole-fleet
	 * restart only the authors' WALs hold the keyspace, and done here, nobody backfills us */
	if (!n || (!anyent && held_unready && !C.rejoin_on))
		return 0;
	acks_boot_floors(id, n);
	if (C.rejoin_on) {
		for (j = 0; j < n; j++) {
			struct peer *q = peer_by_node(id[j]);

			C.rejoin_cand[j] = id[j];
			C.rejoin_inc[j] = q ? q->incarn : 0;
		}
		C.rejoin_ncand = n;
	}
	if (!anyent)
		return 2;                      /* every ready peer holds nothing:
		                                * there is nothing to pull */
	clboot_handoff(&C.bt, clbulk_lock(&C.bk), addr, id, n);
	LM_NOTICE("cluster: pulling a bootstrap from node %d (%u record(s) "
		"reported)%s\n", id[0], ent[0], n > 1 ? ", others as fallback"
		: "");
	return 1;
}

/* the bootstrap decision on the tick, for a member and a master alike (a founder with live
 * peers pulls too); the arithmetic is clboot's, the peer scan and messages are here */
void boot_tick(long long now)
{
	int pending, failed_round, act;

	/* a joiner that is still waiting to pull - the first
	 * heartbeats may not have reached it at ASSIGN time */
	if (pc_node_state() != PC_NST_RECOVERING || clboot_done(&C.bt) ||
	    C.rejoin_on < 0 || C.decide_on)
		return;                        /* held for the pass's ruling: nothing to pull yet */
	clboot_tick_state(&C.bt, clbulk_lock(&C.bk), &pending, &failed_round);
	act = clboot_before_pick(&C.bt, now, pending, failed_round);
	if (act == CLBOOT_PICK)
		act = clboot_after_pick(&C.bt, now, failed_round, boot_request());
	if (C.rejoin_on && (act == CLBOOT_GIVE_UP || act == CLBOOT_DEADLINE)) {
		rejoin_lost(NULL);             /* no survivor left to copy from */
		return;
	}
	if (act == CLBOOT_GIVE_UP) {
		LM_WARN("cluster: no peer served a bootstrap in %d "
			"rounds - reporting ready and relying on the push "
			"backfill (the keyspace arrives over the next "
			"sweeps)\n", C.bt.rounds);
		pc_node_state_set(PC_NST_READY);
	} else if (act == CLBOOT_EMPTY) {
		LM_NOTICE("cluster: every %s reports holding nothing - "
			"nothing to pull; ready\n", C.rejoin_on ? "survivor"
			: "ready peer");
		pc_node_state_set(PC_NST_READY);
	} else if (act == CLBOOT_DEADLINE) {
		LM_WARN("cluster: no ready peer to pull a "
			"bootstrap from - reporting ready and "
			"relying on the push backfill\n");
		pc_node_state_set(PC_NST_READY);
	}
}

/* ---- the bulk TCP plane (records above the datagram ceiling) ------------
 * the bulk thread owns every TCP socket, so membership never stalls on TCP timeouts */

/* ---- the bootstrap pull over the bulk plane --------------------------------
 * the walk callback writes the stream, so a flush in the overflow leg holds its lock (5 s cap) */
struct boot_ctx {
	int fd;
	struct pc_cipherstate *cs;
	unsigned char *buf;
	size_t len, cap;
	const char *col;
	unsigned int cn, now, streamed;
	unsigned int skipped;          /* outside the joiner's share */
	int node;                      /* the joiner */
	int k;                         /* copy factor; 0 = not spread */
	int err;
};

static int boot_flush(struct boot_ctx *bc)
{
	if (bc->len && clbulk_send(bc->fd, bc->cs, bc->buf, bc->len) != 0) {
		bc->err = 1;
		return -1;
	}
	bc->len = 0;
	return 0;
}

static int boot_cb(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *arg)
{
	struct boot_ctx *bc = arg;
	unsigned int ttl_left = 0;
	size_t n;
	unsigned char *rp;

	if (bc->err)
		return -1;
	if (mt->expires) {
		if (mt->expires <= bc->now)
			return 0;                  /* expired: nothing to hand on */
		ttl_left = mt->expires - bc->now;
	}
	if (key->len > 4096)
		return 0;
	/* under spread the joiner gets only its share, placed as a write would; one the map
	 * does not list yet gets nothing here - set repair delivers it */
	if (bc->k && !pc_spread_in_set(pc_key_slot(key->s, (size_t)key->len),
	        bc->node, bc->k)) {
		bc->skipped++;
		return 0;
	}
	n = MIG_RHDR + bc->cn + (size_t)key->len + (size_t)val->len;
	if (n > bc->cap)
		return 0;                      /* cannot happen: cap > max record */
	if (bc->len + n > bc->cap && boot_flush(bc) != 0)
		return -1;
	rp = bc->buf + bc->len;
	{
		struct clmig_rec br = {
			.ttl_left = ttl_left,
			.col = bc->col, .collen = bc->cn,
			.key = key->s, .klen = (unsigned int)key->len,
			.val = val->s, .vlen = (unsigned int)val->len,
			.ver = mt->ver,
			.flags = (unsigned char)(mt->rflags & PCACHE_F_CARRY)
		};

		clmig_rec_write(rp, &br);
	}
	bc->len += n;
	bc->streamed++;
	return 0;
}

/* the peer's side: stream every eager collection, end marker, read the
 * joiner's count.  The handshake is done; @cs_s/@cs_r are ours. */
static void bulk_serve_boot(int cfd, struct pc_cipherstate *cs_s,
		struct pc_cipherstate *cs_r, unsigned char *stash, size_t *slen,
		size_t scap)
{
	unsigned char req[CLBULK_BOOTREQ_LEN], end[MIG_RHDR], cnt4[4];
	int bkind;
	struct boot_ctx bc;
	int c, node;

	if (clbulk_recv_exact(cfd, cs_r, stash, slen, scap, req,
	        CLBULK_BOOTREQ_LEN) != 0)
		return;
	/* parse BEFORE testing the kind: -Wall cannot flag an uninitialised
	 * bkind, since its address is taken */
	if (!clbulk_bootreq_parse(req, CLBULK_BOOTREQ_LEN, &bkind, &node))
		return;
	if (bkind != BOOT_KIND_PULL)
		return;
	memset(&bc, 0, sizeof bc);
	bc.fd = cfd;
	bc.cs = cs_s;
	bc.cap = BOOT_BUF;
	bc.buf = malloc(bc.cap);
	if (!bc.buf)
		return;
	bc.now = get_ticks();
	bc.node = node;
	bc.k = pc_cluster_replicas();      /* scope the walk under spread */
	for (c = 0; c < pc_store_count() && !bc.err; c++) {
		if (!pc_store_live(c))
			continue;
		pcache_htable_t *ht = pc_store_ht(c);

		if (!pc_store_eager_enabled(ht))
			continue;
		bc.col = pc_store_name(c);
		bc.cn = (unsigned int)strlen(bc.col);
		if (bc.cn > 255)
			continue;
		pcache_ht_iter_meta(ht, boot_cb, &bc);
	}
	if (bc.err || boot_flush(&bc) != 0)
		goto out;
	memset(end, 0, sizeof end);
	if (clbulk_send(cfd, cs_s, end, sizeof end) != 0)
		goto out;
	__atomic_fetch_add(&C.px.boot_out, bc.streamed, __ATOMIC_RELAXED);
	if (clbulk_recv_exact(cfd, cs_r, stash, slen, scap, cnt4, 4) == 0)
		LM_INFO("cluster: streamed a bootstrap of %u record(s) to node %d, "
			"which stored %u (%u outside its share skipped)\n",
			bc.streamed, node, g32(cnt4), bc.skipped);
	else
		LM_INFO("cluster: streamed a bootstrap of %u record(s) to node %d "
			"(no count back; %u outside its share skipped)\n",
			bc.streamed, node, bc.skipped);
out:
	free(bc.buf);
}

/* one candidate: 0 = clean end; -2 = nothing before the first record (an older build or a
 * refusal); -1 = the stream broke */
/* the bulk thread's stop flag, for the transfers that run longer than one poll */
static int bulk_never;
static volatile int *bulk_stop = &bulk_never;

static int bulk_pull_from(const pc_addr *peer,
		unsigned int *streamed, unsigned int *stored, unsigned int *older)
{
	unsigned char hdr[3 + PC_NOISE_MAXMSG], m2[PC_NOISE_MAXMSG];
	unsigned char stash[PC_NOISE_MAXMSG], cnt4[4], req[4], rhdr[MIG_RHDR];
	unsigned char *rec = NULL, ver1 = PC_CLIENT_VER;
	pc_addr to = *peer;
	struct pc_handshake hs;
	struct pc_cipherstate cs_s, cs_r;
	struct timeval tv = { 5, 0 };
	uint8_t prologue[1] = { PC_PRIN_CLUSTER };
	size_t mlen = 0, plen = 0, cl, slen = 0;
	int fd, rc = -2;

	*streamed = *stored = *older = 0;
	pc_addr_set_port(&to, pc_addr_port(&C.mcast_dst));    /* the cluster port, TCP */
	fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0)
		return -1;
	setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
	setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
	bulk_bind_self(fd);
	if (connect(fd, &to.sa, pc_addr_len(&to)) != 0)
		goto out;
	pc_hs_init_initiator(&hs, prologue, 1);
	if (pc_hs_write_msg1(&hs, C.psk, &ver1, 1, hdr + CLBULK_HS1_AT,
			&mlen) != 0)
		goto out;
	if (clbulk_io(fd, 1, hdr,
	        clbulk_hs1_frame(hdr, sizeof hdr, PC_PRIN_CLUSTER, mlen)) != 0 ||
	    clbulk_io(fd, 0, hdr, CLBULK_LEN_PREFIX) != 0)
		goto out;
	cl = clbulk_len_get(hdr);
	if (cl == 0 || cl > sizeof m2 || clbulk_io(fd, 0, m2, cl) != 0 ||
	        pc_hs_read_msg2(&hs, m2, cl, NULL, &plen, &cs_s, &cs_r) != 0)
		goto out;
	p32(cnt4, BOOT_MAGIC);
	clbulk_bootreq_write(req, sizeof req, BOOT_KIND_PULL, C.node_id);
	if (clbulk_send(fd, &cs_s, cnt4, 4) != 0 ||
	        clbulk_send(fd, &cs_s, req, 4) != 0)
		goto out;
	rec = malloc(11u + 255 + 4096 + PCACHE_CELL_MAX);
	if (!rec) {
		rc = -1;
		goto out;
	}
	for (;;) {
		unsigned int ttl_left, cn, kn, vl, exp;
		unsigned long long ver;
		unsigned char rtype;
		pcache_htable_t *ht;
		char colz[256];
		str k, v;
		int brc;

		if (*bulk_stop)
			goto out;
		if (clbulk_recv_exact(fd, &cs_r, stash, &slen, sizeof stash,
		        rhdr, MIG_RHDR) != 0)
			goto out;                  /* -2 before any record, -1 after */
		rc = -1;
		{
			struct clmig_rec hr;

			clmig_rec_hdr_parse(rhdr, &hr);
			ttl_left = hr.ttl_left;
			cn = hr.collen;
			kn = hr.klen;
			vl = hr.vlen;
			ver = hr.ver;
			rtype = (unsigned char)(hr.flags & PCACHE_F_CARRY);
		}
		if (!cn && !kn && !vl)
			break;                     /* the end marker */
		if (cn > 255 || kn > 4096 || vl > PCACHE_CELL_MAX)
			goto out;
		if (clbulk_recv_exact(fd, &cs_r, stash, &slen, sizeof stash,
		        rec, (size_t)cn + kn + vl) != 0)
			goto out;
		(*streamed)++;
		memcpy(colz, rec, cn);
		colz[cn] = 0;
		ht = pc_store_find(colz, cn);
		if (!ht)
			continue;
		k.s = (char *)rec + cn;
		k.len = (int)kn;
		v.s = (char *)rec + cn + kn;
		v.len = (int)vl;
		exp = pc_upstream_copy_exp(colz, cn, ttl_left);
		pc_lamport_observe(ver);
		{
			unsigned long long tv;

			/* superseded by a newer tombstone - resolved, not
			 * stored (the batch must not be retried for it) */
			if (pc_neg_ver(colz, cn, k.s, kn, &tv) && tv && ver <= tv) {
				(*older)++;
				__atomic_fetch_add(&C.px.recv_tombstoned, 1,
					__ATOMIC_RELAXED);
				continue;
			}
		}
		if (dropfloor_refuses(colz, cn, k.s, kn, ver)) {
			(*older)++;
			continue;
		}
		brc = pcache_ht_store_peer(ht, &k, &v, exp,      /* a replica: ties broken */
			(unsigned char)(PCACHE_F_PASSIVE | rtype), ver);
		if (brc == PCACHE_E_OLDER) {
			(*older)++;
			__atomic_fetch_add(&C.px.recv_older, 1, __ATOMIC_RELAXED);
		} else if (brc == -2) {
			nomem_drop(ht, colz, cn, &k, ver);
		} else if (brc == 0) {
			unsigned long long tv;

			if (pc_neg_ver(colz, cn, k.s, kn, &tv) &&
			        clorder_take_back(ht, &k, ver, tv)) {
				__atomic_fetch_add(&C.px.recv_tombstoned, 1,
					__ATOMIC_RELAXED);
				continue;
			}
			pc_loc_clear(colz, cn, k.s, kn);
			pc_upstream_note_copy(colz, cn, k.s, kn, exp, ver);
			(*stored)++;
		}
	}
	p32(cnt4, *stored);
	clbulk_send(fd, &cs_s, cnt4, 4);   /* so the peer can say what landed */
	rc = 0;
out:
	free(rec);
	if (fd >= 0)
		close(fd);
	return rc;
}

/* the joiner's side: the candidates in order, first clean stream wins */
static void bulk_pull(void)
{
	pc_addr cand[BOOT_MAX_CAND];
	int node[BOOT_MAX_CAND], n, k;

	n = clboot_take_cands(&C.bt, clbulk_lock(&C.bk), cand, node);
	if (n && self_boot_delay_ms > 0) {
		usleep((useconds_t)self_boot_delay_ms * 1000);
		self_boot_delay_ms = 0;
	}
	for (k = 0; k < n && !*bulk_stop; k++) {
		unsigned int streamed, stored, older;
		long long t0 = cl_now_ms();
		int rc = bulk_pull_from(&cand[k], &streamed, &stored, &older);

		if (rc == 0) {
			int rj = __atomic_load_n(&C.rejoin_on, __ATOMIC_ACQUIRE) > 0;

			__atomic_fetch_add(&C.px.boot_in, stored, __ATOMIC_RELAXED);
			clboot_pull_ok(&C.bt, clbulk_lock(&C.bk));
			LM_NOTICE("cluster: bootstrapped from node %d - %u record(s) "
				"streamed, %u stored, %u already held at the same or a "
				"newer version, in %lld ms; %s\n", node[k], streamed,
				stored, older, cl_now_ms() - t0, rj ? "ready once it is "
				"heard again as the survivor picked" : "ready");
			if (rj) {
				__atomic_store_n(&C.rejoin_end_ms, cl_now_ms(),
					__ATOMIC_RELEASE);
				__atomic_store_n(&C.rejoin_src, node[k],
					__ATOMIC_RELEASE);
			} else
				(void)pc_node_state_move(PC_NST_RECOVERING,
					PC_NST_READY);
			return;
		}
		__atomic_fetch_add(&C.px.boot_failed, 1, __ATOMIC_RELAXED);
		LM_WARN("cluster: the bootstrap pull from node %d failed after %u "
			"record(s): %s%s\n", node[k], streamed,
			rc == -2 ? "nothing came back - a build before the pull, "
			"or unreachable" : "the stream broke",
			k + 1 < n ? " - trying the next candidate" : "");
	}
	/* every candidate failed: the tick re-picks from the peers known by then, or gives up
	 * after three rounds */
	clboot_pull_failed(&C.bt, clbulk_lock(&C.bk));
}

/* runs on the bulk thread: setting repl_dirty races the cluster thread's writes, harmlessly -
 * the flag only ever costs an extra walk */
static void repl_bulk_peer_failed(const pc_addr *to)
{
	int i, c;

	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *pr = &C.pt.peers[i];

		if (!__atomic_load_n(&pr->node, __ATOMIC_ACQUIRE) ||
		    !pc_addr_eq_host(&pr->addr, to))
			continue;
		for (c = 0; c < PC_MAX_COLLECTIONS; c++)
			__atomic_store_n(&pr->repl_dirty[c], 1,
				__ATOMIC_RELAXED);
		return;
	}
}

static void bulk_tx(volatile int *stop)
{
	unsigned char *batch = NULL, hdr[3 + PC_NOISE_MAXMSG];
	unsigned char m2[PC_NOISE_MAXMSG], cnt4[4], ver = PC_CLIENT_VER;
	unsigned char stash[PC_NOISE_MAXMSG];
	pc_addr to;
	struct pc_handshake hs;
	struct pc_cipherstate cs_s, cs_r;
	struct timeval tv = { 5, 0 };
	uint8_t prologue[1] = { PC_PRIN_CLUSTER };
	size_t blen, mlen = 0, plen = 0, cl, slen = 0;
	unsigned int recs, stored = 0;
	int fd = -1, ok = 0, kind = CLBULK_KIND_MIGRATE;

	(void)stop;
	if (!clbulk_take(&C.bk, &batch, &blen, &recs, &kind, &to))
		return;

	pc_addr_set_port(&to, pc_addr_port(&C.mcast_dst));
	fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0)
		goto out;
	setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
	setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
	bulk_bind_self(fd);
	if (connect(fd, &to.sa, pc_addr_len(&to)) != 0)
		goto out;

	pc_hs_init_initiator(&hs, prologue, 1);
	{
		/* [client version][batch kind]: an older receiver reads byte 0 only,
		 * taking a replica batch for a placement move */
		unsigned char pay[2] = { ver, (unsigned char)kind };

		if (pc_hs_write_msg1(&hs, C.psk, pay, sizeof pay,
				hdr + CLBULK_HS1_AT, &mlen) != 0)
			goto out;
	}
	if (clbulk_io(fd, 1, hdr,
	        clbulk_hs1_frame(hdr, sizeof hdr, PC_PRIN_CLUSTER, mlen)) != 0 ||
	    clbulk_io(fd, 0, hdr, CLBULK_LEN_PREFIX) != 0)
		goto out;
	cl = clbulk_len_get(hdr);
	if (cl == 0 || cl > sizeof m2 || clbulk_io(fd, 0, m2, cl) != 0 ||
	        pc_hs_read_msg2(&hs, m2, cl, NULL, &plen, &cs_s, &cs_r) != 0)
		goto out;

	p32(cnt4, recs);
	if (clbulk_send(fd, &cs_s, cnt4, 4) != 0 ||
	        clbulk_send(fd, &cs_s, batch, blen) != 0)
		goto out;
	if (clbulk_recv_exact(fd, &cs_r, stash, &slen, sizeof stash, cnt4, 4)
	        != 0)
		goto out;
	stored = g32(cnt4);
	ok = 1;
out:
	if (fd >= 0)
		close(fd);
	if (kind == CLBULK_KIND_STAGE) {
		/* the answer is the receiver's status, 0 = staged */
		pc_upg_relay_note(to.in4.sin_addr.s_addr, ok ? stored : PC_UPG_RELAY_LOST);
		free(batch);
		clbulk_done(&C.bk);
		return;
	}
	__atomic_fetch_add(&C.px.bulk_out, stored, __ATOMIC_RELAXED);
	if (!ok || stored < recs) {
		unsigned int miss = recs - (ok ? stored : 0);

		if (kind == CLBULK_KIND_REPLICA) {
			/* the copies are still here: only this peer's cycle is unproven,
			 * so its mark must not advance past them */
			__atomic_fetch_add(&C.px.repl_bulk_lost, 1,
				__ATOMIC_RELAXED);
			repl_bulk_peer_failed(&to);
			LM_WARN("eager sweep: %u of %u oversized copy(ies) "
				"unconfirmed - the next sweep offers them "
				"again\n", miss, recs);
		} else {
			__atomic_fetch_add(&C.px.migrate_lost, miss,
				__ATOMIC_RELAXED);
			LM_WARN("bulk migration: %u of %u record(s) "
				"unconfirmed\n", miss, recs);
		}
	}
	free(batch);
	clbulk_done(&C.bk);
}

/* ---- a staged build over bulk: [size8][sha256 32][signed1][sig64][vlen1][version][build],
 * answered [status u32]; verified against the receiver's OWN keys and never relayed further */
#define STAGE_HDR (8 + 32 + 1 + PC_UPG_SIG_LEN + 1)

static void bulk_rx_stage(int cfd, struct pc_cipherstate *cs_s,
		struct pc_cipherstate *cs_r, unsigned char *stash, size_t *slen,
		size_t scap)
{
	unsigned char h[STAGE_HDR], cnt4[4], *buf = NULL;
	char ver[48], shx[65], id[33], who[96];
	const char *e = "";
	unsigned long long size, got = 0;
	unsigned int code = PC_UPG_RELAY_OK, vl;
	long long g = 0;

	if (clbulk_recv_exact(cfd, cs_r, stash, slen, scap, h, STAGE_HDR) != 0)
		return;
	size = g64(h);
	vl = h[STAGE_HDR - 1];
	if (vl == 0 || vl >= sizeof ver || size == 0 ||
	        size > (unsigned long long)PC_UPG_ARTIFACT_MAX ||
	        clbulk_recv_exact(cfd, cs_r, stash, slen, scap,
	        (unsigned char *)ver, vl) != 0) {
		p32(cnt4, PC_UPG_RELAY_MALFORMED);
		clbulk_send(cfd, cs_s, cnt4, 4);
		return;
	}
	ver[vl] = 0;
	sodium_bin2hex(shx, sizeof shx, h + 8, 32);
	if (pc_upg_stage_begin((long long)size, shx, h[40] ? h + 41 : NULL, ver,
	        id, sizeof id, &e) != 0) {
		code = PC_UPG_RELAY_BEGIN;
		LM_WARN("upgrade: a member's build %s (%s) not staged here: %s\n",
			ver, shx, e);
	}
	buf = malloc(64 * 1024);
	if (!buf && code == PC_UPG_RELAY_OK) {
		pc_upg_stage_abort(id, &e);
		code = PC_UPG_RELAY_CHUNK;
	}
	/* the whole stream is read, refused or not, so the answer arrives
	 * where the sender looks for it */
	while (got < size) {
		size_t n = size - got < 64 * 1024 ? (size_t)(size - got) : 64 * 1024;
		unsigned char sink[512];
		size_t k;

		if (!buf) {
			for (k = 0; k < n; k += sizeof sink)
				if (clbulk_recv_exact(cfd, cs_r, stash, slen, scap, sink,
				        n - k < sizeof sink ? n - k : sizeof sink) != 0)
					return;
		} else if (clbulk_recv_exact(cfd, cs_r, stash, slen, scap, buf,
		        n) != 0) {
			if (code == PC_UPG_RELAY_OK)
				pc_upg_stage_abort(id, &e);
			free(buf);
			return;
		}
		if (code == PC_UPG_RELAY_OK &&
		        pc_upg_stage_chunk(id, (long long)got, buf, n, &g, &e) != 0) {
			code = PC_UPG_RELAY_CHUNK;
			LM_WARN("upgrade: a member's build %s: %s\n", ver, e);
			pc_upg_stage_abort(id, &e);
		}
		got += n;
	}
	free(buf);
	if (code == PC_UPG_RELAY_OK &&
	        pc_upg_stage_end(id, shx, sizeof shx, who, sizeof who, &e) != 0) {
		code = PC_UPG_RELAY_REFUSED;
		LM_WARN("upgrade: a member's build %s refused here: %s\n", ver, e);
	}
	p32(cnt4, code);
	clbulk_send(cfd, cs_s, cnt4, 4);
}

int pc_cluster_stage_relay(const void *data, size_t len,
		const unsigned char *sha, const unsigned char *sig,
		const char *version, int *older)
{
	struct pc_member *m;
	size_t vl = strlen(version), tot = STAGE_HDR + vl + len;
	int n, i, offered = 0;

	*older = 0;
	if (!vl || vl > 47)
		return 0;
	m = calloc(PC_CL_MAXPEER, sizeof *m);
	if (!m)
		return 0;
	n = pc_cluster_members(m, PC_CL_MAXPEER);
	for (i = 0; i < n; i++) {
		pc_addr to;
		unsigned char *b;
		uint32_t f = 0;

		if (m[i].is_self || !m[i].live || m[i].gone_s >= 0)
			continue;                  /* down or departed: nobody to ask */
		if (!pc_member_fact(&m[i], PC_FACT_FEATURES, &f) ||
		        !(f & CLMEMB_FEAT_STAGE)) {
			(*older)++;
			pc_upg_relay_note(m[i].addr.s_addr, PC_UPG_RELAY_OLDER);
			continue;
		}
		/* the copy is the whole build: made only when the queue can take it */
		if (!clbulk_room(&C.bk)) {
			pc_upg_relay_note(m[i].addr.s_addr, PC_UPG_RELAY_BUSY);
			continue;
		}
		b = malloc(tot);
		if (!b) {                      /* each member still gets its note */
			pc_upg_relay_note(m[i].addr.s_addr, PC_UPG_RELAY_BUSY);
			continue;
		}
		p64(b, (unsigned long long)len);
		memcpy(b + 8, sha, 32);
		b[40] = sig != NULL;
		if (sig)
			memcpy(b + 41, sig, PC_UPG_SIG_LEN);
		else
			memset(b + 41, 0, PC_UPG_SIG_LEN);
		b[STAGE_HDR - 1] = (unsigned char)vl;
		memcpy(b + STAGE_HDR, version, vl);
		memcpy(b + STAGE_HDR + vl, data, len);
		memset(&to, 0, sizeof to);
		to.in4.sin_family = AF_INET;
		to.in4.sin_addr = m[i].addr;
		/* "sending" BEFORE the offer: the bulk thread may answer first */
		pc_upg_relay_note(m[i].addr.s_addr, PC_UPG_RELAY_SENDING);
		if (!clbulk_offer(&C.bk, b, tot, CLBULK_STAGE_MAGIC,
		        CLBULK_KIND_STAGE, &to)) {
			free(b);
			pc_upg_relay_note(m[i].addr.s_addr, PC_UPG_RELAY_BUSY);
			continue;
		}
		offered++;
	}
	free(m);
	return offered;
}

/* from this node's own host, as the receiver's gate below expects -
 * unbound, a multi-homed host or a loopback-alias fleet connects from another */
static void bulk_bind_self(int fd)
{
	pc_addr me = C.self_addr;

	pc_addr_set_port(&me, 0);
	if (bind(fd, &me.sa, pc_addr_len(&me)) != 0) { /* unbound: the route's */ }
}

/* the bulk plane is served one connection at a time, so only a host
 * the peer table knows (a joiner's slot too, before its id) is read from */
static int bulk_host_known(const pc_addr *a)
{
	int i;

	for (i = 0; i < C.pt.n_peers; i++)
		if (pc_addr_eq_host(&C.pt.peers[i].addr, a))
			return 1;
	return 0;
}

#define BULK_M1_PAY 16                 /* message 1's payload: the version, the kind */

/* exactly @n bytes by the monotonic @deadline: a receive timeout restarts with every byte read */
static int bulk_read_by(int fd, unsigned char *buf, size_t n, long long deadline)
{
	size_t off = 0;

	while (off < n) {
		struct pollfd pf = { .fd = fd, .events = POLLIN };
		long long left = deadline - cl_now_ms();
		ssize_t r;
		int pr;

		if (left <= 0)
			return -1;
		pr = poll(&pf, 1, (int)left);
		if (pr < 0 && errno == EINTR)
			continue;
		if (pr <= 0)
			return -1;
		r = read(fd, buf + off, n - off);
		if (r < 0 && errno == EINTR)
			continue;
		if (r <= 0)
			return -1;
		off += (size_t)r;
	}
	return 0;
}

static void bulk_rx(int cfd)
{
	extern void pc_wal_upsert(const char *, const char *, int,
		const char *, int, unsigned int, unsigned long long);
	unsigned char frame[3 + PC_NOISE_MAXMSG], m2[3 + PC_NOISE_MAXMSG];
	unsigned char stash[PC_NOISE_MAXMSG], rhdr[MIG_RHDR], cnt4[4];
	unsigned char *rec = NULL;
	struct pc_handshake hs;
	struct pc_cipherstate cs_s, cs_r;
	struct timeval tv = { 5, 0 };
	long long dl = cl_now_ms() + 1000;
	size_t flen, mlen = 0, slen = 0;
	unsigned int nrec, i, resolved = 0;
	int replica = 0, stage = 0;

	/* the opening message within a second - a silent connection
	 * holds the bulk thread, and everything queued behind it, that long */
	setsockopt(cfd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
	if (bulk_read_by(cfd, frame, 2, dl) != 0)
		goto out;
	flen = (size_t)frame[0] | ((size_t)frame[1] << 8);
	/* message 1 is the principal, e, a payload of a byte or two and the tag: one longer would
	 * be opened past pay[] below, written even when its tag fails */
	if (flen < 1 + 48 || flen > 1 + 32 + BULK_M1_PAY + PC_NOISE_TAGLEN ||
	        bulk_read_by(cfd, frame + 2, flen, dl) != 0)
		goto out;
	setsockopt(cfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
	if (frame[2] != PC_PRIN_CLUSTER)
		goto out;                      /* cluster principal ONLY */
	pc_hs_init_responder(&hs, frame + 2, 1);
	{
		unsigned char pay[BULK_M1_PAY];
		size_t pl2 = 0;

		if (pc_hs_read_msg1(&hs, C.psk, frame + 3, flen - 1, pay,
		        &pl2) != 0) {
			if (!have_psk_accept)              /* the other secret */
				goto out;
			pc_hs_init_responder(&hs, frame + 2, 1);
			if (pc_hs_read_msg1(&hs, psk_accept, frame + 3, flen - 1,
			        pay, &pl2) != 0)
				goto out;
		}
		if (pl2 < 1 || pay[0] != PC_CLIENT_VER)
			goto out;
		/* the batch kind is an ADDITIVE second byte - a peer
		 * on an older build sends one and means a placement move */
		if (pl2 >= 2 && pay[1] == CLBULK_KIND_REPLICA)
			replica = 1;
		if (pl2 >= 2 && pay[1] == CLBULK_KIND_STAGE)
			stage = 1;
	}
	if (pc_hs_write_msg2(&hs, NULL, 0, m2 + CLBULK_HS2_AT, &mlen,
	        &cs_s, &cs_r) != 0)
		goto out;
	{
		size_t f2 = clbulk_hs2_frame(m2, sizeof m2, mlen);

		if (!f2 || clbulk_io(cfd, 1, m2, f2) != 0)
			goto out;
	}
	/* pc_hs_write_msg2 hands the responder ITS oriented pair already */

	if (clbulk_recv_exact(cfd, &cs_r, stash, &slen, sizeof stash, cnt4, 4)
	        != 0)
		goto out;
	nrec = g32(cnt4);
	if (nrec == BOOT_MAGIC) {              /* a pull, not a batch */
		bulk_serve_boot(cfd, &cs_s, &cs_r, stash, &slen, sizeof stash);
		goto out;
	}
	if (stage || nrec == CLBULK_STAGE_MAGIC) {     /* both, or neither */
		if (stage && nrec == CLBULK_STAGE_MAGIC)
			bulk_rx_stage(cfd, &cs_s, &cs_r, stash, &slen, sizeof stash);
		goto out;
	}
	if (nrec > 100000)
		goto out;
	rec = malloc(11u + 255 + 4096 + PCACHE_CELL_MAX);
	if (!rec)
		goto out;
	for (i = 0; i < nrec; i++) {
		unsigned int ttl_left, cn, kn, vl, exp;
		unsigned long long ver;
		unsigned char rtype;
		pcache_htable_t *ht;
		char colz[256];
		str k, v;
		int brc;

		if (*bulk_stop)
			goto out;                  /* unanswered: the sender keeps its batch */
		if (clbulk_recv_exact(cfd, &cs_r, stash, &slen, sizeof stash,
		        rhdr, MIG_RHDR) != 0)
			goto out;
		{
			struct clmig_rec hr;

			clmig_rec_hdr_parse(rhdr, &hr);
			ttl_left = hr.ttl_left;
			cn = hr.collen;
			kn = hr.klen;
			vl = hr.vlen;
			ver = hr.ver;
			rtype = (unsigned char)(hr.flags & PCACHE_F_CARRY);
		}
		if (cn > 255 || kn > 4096 || vl > PCACHE_CELL_MAX)
			goto out;
		if (clbulk_recv_exact(cfd, &cs_r, stash, &slen, sizeof stash,
		        rec, (size_t)cn + kn + vl) != 0)
			goto out;
		memcpy(colz, rec, cn);
		colz[cn] = 0;
		ht = pc_store_find(colz, cn);
		if (!ht)
			continue;
		k.s = (char *)rec + cn;
		k.len = (int)kn;
		v.s = (char *)rec + cn + kn;
		v.len = (int)vl;
		exp = pc_upstream_copy_exp(colz, cn, ttl_left);
		pc_lamport_observe(ver);
		/* a replica lands PASSIVE (never re-sent) and off the WAL (its author persists
		 * it); a placement move makes this node the owner */
		{
			unsigned long long tv;

			/* superseded by a newer tombstone for the key */
			if (pc_neg_ver(colz, cn, k.s, kn, &tv) && tv && ver <= tv) {
				__atomic_fetch_add(&C.px.recv_tombstoned, 1,
					__ATOMIC_RELAXED);
				continue;
			}
		}
		if (dropfloor_refuses(colz, cn, k.s, kn, ver))
			continue;
		brc = (replica ? pcache_ht_store_peer : pcache_ht_store_ver)(ht, &k, &v, exp,
			(unsigned char)((replica ? PCACHE_F_PASSIVE : 0) | rtype), ver);
		if (brc == -2)
			nomem_drop(ht, colz, cn, &k, ver);
		if (brc == PCACHE_E_OLDER) {
			__atomic_fetch_add(&C.px.recv_older, 1,
				__ATOMIC_RELAXED);
			/* refused as older = held here at this version or newer: delivered */
			resolved++;
		}
		if (brc == 0) {
			unsigned long long tv;

			if (pc_neg_ver(colz, cn, k.s, kn, &tv) &&
			        clorder_take_back(ht, &k, ver, tv)) {
				__atomic_fetch_add(&C.px.recv_tombstoned, 1,
					__ATOMIC_RELAXED);
				continue;
			}
			pc_upstream_note_copy(colz, cn, k.s, kn, exp, ver);
			if (replica) {
				pc_ev_applied(ht, &k);
			} else {
				pc_wal_upsert_fl(colz, k.s, k.len, v.s, v.len,
					exp, pcache_last_ver, rtype);
				pc_loc_clear(colz, cn, k.s, kn);
				if (pc_store_shard_enabled(ht))
					shard_note_change();
			}
			__atomic_fetch_add(&C.px.migrated_in, 1,
				__ATOMIC_RELAXED);
			__atomic_fetch_add(&C.px.bulk_in, 1,
				__ATOMIC_RELAXED);
			resolved++;
		}
	}
	/* answer RESOLVED, not stored: what this node now holds is all the sender can act on */
	p32(cnt4, resolved);
	clbulk_send(cfd, &cs_s, cnt4, 4);
out:
	free(rec);
	close(cfd);
}

void pc_bulk_thread(volatile int *stop)
{
	struct pollfd pf;

	if (C.blfd < 0)
		return;
	bulk_stop = stop;
	pf.fd = C.blfd;
	pf.events = POLLIN;
	pc_qs_enter();                     /* a pull or a boot walk holds a table */
	while (!*stop) {
		int have_tx, have_boot, prc;

		/* both read under ONE acquisition, as boot_tick does - never split them */
		pthread_mutex_lock(clbulk_lock(&C.bk));
		have_tx = C.bk.n > 0;              /* a queue, not one */
		have_boot = C.bt.pending;
		pthread_mutex_unlock(clbulk_lock(&C.bk));
		if (have_boot)
			bulk_pull();
		if (have_tx)
			bulk_tx(stop);
		pcache_arena_flush_if_asked();
		pc_qs_exit();
		prc = poll(&pf, 1, 200);
		pc_qs_enter();
		if (prc > 0) {
			pc_addr a;
			socklen_t al = sizeof a;
			int cfd = accept(C.blfd, &a.sa, &al);

			if (cfd >= 0 && !bulk_host_known(&a)) {
				if (pc_logrl_ok(LRL_BULK_HOST, &a)) {
					char ab[PC_ADDR_STRLEN];

					pc_addr_ntop(&a, ab, sizeof ab);
					LM_NOTICE("cluster: a bulk connection from %s, "
						"which is no member's host - closed\n", ab);
				}
				close(cfd);
			} else if (cfd >= 0)
				bulk_rx(cfd);
		}
	}
	pc_qs_exit();
}

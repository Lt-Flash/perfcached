/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cluster.c - the peer plane: automatic membership, placement, replication.  Every datagram is
 * sealed with the cluster PSK (no session-key layer); multicast carries control only. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <limits.h>
#include <signal.h>
#include <time.h>
#include <poll.h>
#include <pthread.h>
#include <netdb.h>
#include <sys/socket.h>
#include <sys/eventfd.h>
#include <sys/stat.h>
#include <sys/vfs.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sodium.h>

#include "iostat.h"
#include "compat/dprint.h"
#include "quiesce.h"
#include "psindex.h"                 /* the fleet pattern index */
#include "pubsub.h"
#include "compat/pt.h"
#include "compat/timer.h"
#include "core/pcache_htable.h"
#include "core/pcache_arena.h"
#include "config.h"                    /* PC_MAX_COLLECTIONS */
#include "store.h"
#include "winctr.h"
#include "upstream.h"
#include "version.h"
#include "upgrade.h"
#include <sodium.h>
#include "cluster.h"
#include "verbs.h"
#include "alerts.h"                     /* the link in the ALIVE */
#include "clrpt.h"
#include "clcodec.h"                 /* the LE wire codec */
#include "fnv1a.h"                   /* the one FNV-1a */
#include "clmig.h"                   /* the migration in-flight window */
#include "clfwd.h"                   /* the proxy write plane frames */
#include "clinit.h"                  /* the node identity file format */
#include "pc_slot.h"                  /* pc_key_slot(): placement input */
#include "pc_mix.h"                   /* pc_hrw_mix(): the rendezvous weight */
#include "daemon.h"                  /* pc_worker_id() */
#include "ptree.h"                   /* the membership push is a tree */
#include "compat/ipc.h"               /* ipc_send_rpc_all(): the flush RPC */
#include "clmap.h"
#include "clterm.h"
#include "clplace.h"
#include "recover.h"
#include "metrics.h"                 /* pc_metrics_uptime() for the ALIVE */
#include "clhist.h"
#include "clsync.h"
#include "clpend.h"
#include "clloc.h"
#include "clretain.h"
#include "clorder.h"
#include "clrp.h"
#include "clres.h"                   /* the id reservations */
#include "wal.h"                     /* PC_WAL_SHED_*, pc_wal_on_shed() */
#include "rdb.h"                     /* pc_rdb_safe_marker() */
#include "ackstate.h"                /* the watermarks */
#include "clapply.h"                 /* apply sharded by key hash */
#include "clplat.h"                  /* platform-derived identity */
#include "clcid.h"                   /* the cluster id */
#include "statefile.h"               /* the state dir's small files */
#include "clmesh.h"                  /* discovery = unicast */
#include "cladmit.h"
#include "clddl.h"                   /* the collection DDL */
#include "clfound.h"
#include "clane.h"                   /* the frame lane */
#include "clprobe.h"                 /* the lane probes' table */
#include "clmemb.h"                  /* the keepalive frame layouts */
#include "clrefuse.h"                /* the peers refused at the door */
#include "proto.h"                      /* the door gauges */
#include "clpull.h"                  /* the PULL plane frame layouts */
#include "crc32c.h"                   /* a pull answer's value checksum */
#include "clhold.h"                   /* the hold-check frames */
#include "clrecon.h"                    /* the reconcile's pacing */
#include "clepoch.h"                     /* the wire epoch */
#include "respmap.h"
#include "clcol.h"                   /* the collection-announce frame */
#include "clunk.h"                   /* unknown commands, fleet-wide */
#include "obs.h"                     /* this node's table */
#include "clboot.h"
#include "clpush.h"
#include "clwire.h"
#include "clreplay.h"
#include "clbulk.h"
#include "pubsub.h"                     /* the relay */
#include "psrelay.h"                    /* the relay's sequence accounting */
#include "events.h"                     /* applied-here notifications */
#include "clstate.h"
#include "logrl.h"
#include "clpeers.h"
#include "core/pcache_mem.h"

/* the watchdog re-sends the last stored keepalive and clwire_beat_store() silently drops one that
 * does not fit, so an outgrown frame would re-broadcast a stale claim: caught at compile time */
_Static_assert(CLMEMB_ALIVE_BUF <= sizeof ((struct clwire *)0)->alive,
	"ALIVE outgrew clwire's beat buffer - clwire_beat_store would drop it");
_Static_assert(PC_CFGSIG_MAX == CLMEMB_CFG_MAX,
	"the settings the cluster keeps must be the ones the keepalive carries");
_Static_assert(CLMEMB_MALIVE_BUF <= sizeof ((struct clwire *)0)->malive,
	"MASTER_ALIVE outgrew clwire's beat buffer - it would be dropped");

#define SHARD_GRACE_S  30              /* after a membership change (extended while reshard
                                        * migrations flow), owner-misses broadcast-pull */

#include "clmsg.h"                  /* the datagram types */
#include "clsend.h"                  /* the send path */
#include "clps.h"                    /* the pub/sub relay plane */
#include "clspread.h"                /* spread's decisions */
#include "clrecv.h"                  /* replication receive/apply */
#include "cltomb.h"                  /* tombstones+acks */
#include "clunkcmd.h"
#include "clforeign.h"
#include "claskfill.h"
#include "clforget.h"
#include "clmprobe.h"
#include "clhint.h"
#include "cllane.h"
#include "clfigs.h"
#include "cleagercu.h"
#include "clpsprobe.h"
#include "clident.h"
#include "cldigest.h"
#include "clbeat.h"
#include "clfleetop.h"
#include "clreq.h"
#include "cldelete.h"
#include "clholdq.h"
#include "clsweep.h"
#include "clrdg.h"
#include "clfastp.h"
#include "clresync.h"
#include "clrecwalk.h"
#include "clmigrun.h"
#include "clrebal.h"
#include "clspack.h"
#include "clpullsrv.h"
#include "clfwdh.h"
#include "clbulkio.h"
#include "clalive.h"
#include "clpeerg.h"
#include "clbye.h"
#include "cljoin.h"
#include "clmaster.h"
#include "clmember.h"
#include "clsgmix.h"                 /* the sweep gate's digest term */

/* how long a staged change waits for the standby's ack.  One unicast
 * round trip on a LAN; generous, because abandoning burns a sequence. */
#define CLSYNC_ACK_MS   1000
/* a standby that let a staged change time out is passed over this long, or pick_backup() names the
 * same silent peer again; six re-publication intervals */
#define CLSYNC_PASS_OVER_MS  30000
/* a departed member's address/identity -> id binding is RESERVED, so it gets its id back and no
 * newcomer is handed it; every node records departures, so no sync (table: clres.h) */
struct clres reserved;
int addr_eq(const pc_addr *a, const pc_addr *b);
int rec_held(unsigned int wtick);

struct cl_state cl_C;

/* PERFCACHED_TEST_NO_RESPMAP: announce no RESPMAP bit, as an older build, so a suite sees the map
 * verb refused */
int self_no_respmap;
/* PERFCACHED_TEST_NO_AUTOSCALE: no AUTOSCALE bit, no digest, no fleet modes (an older build);
 * PERFCACHED_TEST_AUTOSCALE_DEAF: advertise both but ignore the fleet's modes */
int self_no_autoscale, self_as_deaf;
/* PERFCACHED_TEST_NO_ACKS: send an older build's keepalive (no features word, no marks), so a
 * suite sees the fleet's gate name it */
int self_no_acks;
/* PERFCACHED_TEST_FREEZE_MARKS: announce each space's first mark for ever while applying as usual;
 * PERFCACHED_TEST_ACKS_STUCK_MS: how long a mark must stand still to be stuck */
int self_freeze_marks;
/* PERFCACHED_TEST_GAP_NO_COPIES: re-send no copy of another origin's deletes, as past its time
 * rule (a 10 s tick) */
int self_gap_no_copies;
long long acks_stuck_ms = 30000;    /* a stuck mark: still 30 s */
_Static_assert(CLACKF_MEMBERS == PC_CL_MAXMEMBERS,
	"clackf holds every member a fleet can have");
/* PERFCACHED_TEST_NO_HOLDQ: announce no HOLDQ bit and drop M_HOLD_Q, as an older build, so a suite
 * sees such a fleet walk with pulls */
int self_no_holdq;
/* PERFCACHED_TEST_NO_PROMOTE: never take mastership, so a suite can stand up the higher address
 * the bounded deferral exists for */
int self_no_promote;
/* PERFCACHED_TEST_RECONCILE: a restart's or a floor's records are ruled on one by one with a
 * witness, as before 12ol, so the suites of that pass and its hold can reach it */
int self_test_reconcile;
/* PERFCACHED_TEST_SURVIVOR_WAIT_MS: a rejoin's survivor is picked no sooner after the first ask, so a
 * suite sees what the node serves once admitted and before its copy */
int self_survivor_wait_ms;
/* PERFCACHED_TEST_BOOT_DELAY_MS: this node's first bootstrap pull waits, so a suite can stop its
 * sources mid-copy */
int self_boot_delay_ms;
/* PERFCACHED_TEST_RECONCILE_WALK_WAIT_MS: a narrowed reconcile pass waits before it walks, so a
 * suite can reach the pass between its digests and its walk */
int self_recon_walk_wait_ms;
/* PERFCACHED_TEST_MIG_SCAN_RECS: a migration walk stops after this many records as at its
 * deadline, so a suite reaches a table too large for one tick's walk */
unsigned int self_mig_scan_recs;
/* PERFCACHED_TEST_WALK_NOMEM_MS: for this long after the start the sweep and migration walks fail
 * as when their buffers cannot be allocated */
long long self_walk_nomem_until;


static long long now_ms(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* ---- sealed datagrams -------------------------------------------------- */

/* the send path is clsend's, handed C.fd and C.psk at init */
static int seal_send(const pc_addr *to, const unsigned char *pt,
		size_t n)
{
	return clsend_seal(to, pt, n);
}

/* [cluster] discovery = unicast - set before pc_cluster_init */
int cl_unicast;
const char *cl_seeds;

void pc_cluster_set_discovery(int unicast, const char *seeds)
{
	cl_unicast = unicast;
	cl_seeds = seeds;
}

int cl_max_dgram, cl_lane_port;
static int cl_expect;

void pc_cluster_set_expect(int n)
{
	cl_expect = n;
}

/* the page's header counts the fleet against it */
int pc_cluster_expect(void)
{
	return cl_expect;
}

void pc_cluster_set_lane(int max_dgram, int lane_port)
{
	cl_max_dgram = max_dgram;
	cl_lane_port = lane_port;
	clrp_set_tcp_min(max_dgram > 0 ? (size_t)max_dgram : 0);
}

/* a CONTROL frame to the fleet: the multicast group, or in unicast mode one sealed copy per target
 * (clmesh.h); data never comes here.  0 if a copy left (or no target), -1 if every send failed */
int ctl_send(const unsigned char *pt, size_t n)
{
	static __thread pc_addr tgt[CLMESH_MAX_SEEDS * 8 +
		CLMESH_MAX_KNOWN];
	int i, k, ok = 0;

	if (!cl_unicast)
		return seal_send(&C.mcast_dst, pt, n);
	k = clmesh_targets(tgt, (int)(sizeof tgt / sizeof tgt[0]),
		&C.self_addr, now_ms());
	for (i = 0; i < k; i++)
		if (seal_send(&tgt[i], pt, n) == 0)
			ok = 1;
	return !k || ok ? 0 : -1;
}

/* the header of the datagram this thread is dispatching, so a handler can read the sender's
 * cluster id and flags (handle_assign adopts it, handle_master_alive yields to it) */
__thread const unsigned char *rx_hdr;
/* ...a COPY of it, never the receive buffer (drain_one_fd's stack); rx_hdr points here while a
 * datagram is dispatched, NULL otherwise */
static __thread unsigned char rx_hdr_copy[19];

/* a rotation's other secret, opened with and never sealed with */
uint8_t psk_accept[PC_NOISE_KEYLEN];
int have_psk_accept;

void pc_cluster_set_accept_psk(const uint8_t psk[PC_NOISE_KEYLEN])
{
	memcpy(psk_accept, psk, PC_NOISE_KEYLEN);
	have_psk_accept = 1;
}

static int open_dgram(unsigned char *buf, size_t n, unsigned char *pt,
		unsigned long long *ptlen)
{
	return clwire_open(C.psk, buf, n, pt, ptlen) == 0 ||
		(have_psk_accept && clwire_open(psk_accept, buf, n, pt, ptlen) == 0)
		? 0 : -1;
}

void prog(int what)
{
	__atomic_store_n(&C.prog_what, what, __ATOMIC_RELAXED);
	__atomic_store_n(&C.prog_ms, now_ms(), __ATOMIC_RELAXED);
}

/* ---- the apply threads ------------------------------------------------- */
void pc_cluster_set_apply_threads(int n)
{
	C.apply_threads_cfg = n;
}

int pc_cluster_apply_threads(void)
{
	return C.ap.n;
}

/* ---- the node's lifecycle state ---------------------------------------- */

_Static_assert(PC_NST_STARTING == PC_CLMAP_ST_STARTING &&
               PC_NST_RECOVERING == PC_CLMAP_ST_RECOVERING &&
               PC_NST_READY == PC_CLMAP_ST_READY &&
               PC_NST_DRAINING == PC_CLMAP_ST_DRAINING &&
               PC_NST_FAILED == PC_CLMAP_ST_FAILED &&
               PC_NST_STALLED == PC_CLMAP_ST_STALLED &&
               PC_NST_HEALING == PC_CLMAP_ST_HEALING &&
               PC_NST_CONNECTING == PC_CLMAP_ST_CONNECTING,
               "node state values must match the map's wire encoding");



void pc_cluster_set_acks(int on)
{
	if (!on)
		self_no_acks = 1;
}

void pc_cluster_set_retain(int retain_s, int max)
{
	clretain_init(retain_s > 0 ? (unsigned int)retain_s : 0,
		max > 0 ? (unsigned int)max : 0);
}
int pc_cluster_mode(void)
{
	return C.cfg_mode;
}

int pc_cluster_eager(void)
{
	return C.cfg_eager;
}

int pc_cluster_replicas(void)
{
	return C.cfg_replicas;
}

int pc_cluster_map_stamp(unsigned int *term, unsigned int *seq)
{
	if (!C.st.map_valid)
		return 0;
	*term = C.st.map_term;
	*seq = C.st.map_seq;
	return 1;
}

const char *pc_cluster_mode_name(void)
{
	if (C.cfg_mode == PC_MODE_PROXY)
		return "proxy";
	if (C.cfg_mode == PC_MODE_SHARD)
		return "shard";
	if (C.cfg_mode == PC_MODE_SPREAD)
		return "spread";
	return C.cfg_eager ? "eager" : "store";
}

int pc_cluster_port(void)
{
	return pc_addr_port(&C.mcast_dst);
}

int pc_cluster_authoritative(void)
{
	return C.cfg_authoritative;
}

unsigned int self_free_mb(void);
unsigned int self_total_mb(void);

/* the fleet as a CLIENT needs to see it - address, client port,
 * id, role and load per member, self included.  Returns the count. */
const char *pc_cluster_gone_reason(int why)
{
	return clres_why_name(why);
}

int pc_cluster_members(struct pc_member *out, int max)
{
	int i, n = 0;

	if (!C.enabled || max < 1)
		return 0;
	/* every field the self entry does not set reads 0, as the departed ones do */
	memset(&out[n], 0, sizeof out[n]);
	out[n].addr = C.self_addr.in4.sin_addr;
	out[n].client_port = C.cfg_client_port;
	out[n].resp_port = C.cfg_resp_port;
	out[n].http_port = C.cfg_http_port;
	out[n].uptime_s = (long)pc_metrics_uptime();
	pc_alerts_link_state(&out[n].link_pct, &out[n].link_level);
	out[n].entries = (long)self_entries();
	out[n].start = pc_start_kind_name(self_start_kind());
	out[n].node = C.node_id;
	out[n].is_self = 1;
	out[n].is_master = C.role == PC_ROLE_MASTER;
	out[n].is_backup = C.map_valid &&
		C.map.backup_id == (uint16_t)C.node_id;
	out[n].mem_tier = (int)pcache_mem.tier;
	out[n].state = pc_node_state();
	out[n].reason = pc_node_reason();
	out[n].reconciling = C.rec_hold && C.cfg_eager;
	if (out[n].reconciling) {
		int wid, wn = rec_witness_count(&wid);

		out[n].sole_witness = wn == 0 ? 0 : wn == 1 ? wid
			: CLMEMB_SOLEWIT_MANY;
	} else
		out[n].sole_witness = CLMEMB_SOLEWIT_MANY;
	out[n].gone_s = -1;                             /* present */
	out[n].live = 1;
	out[n].gone_why = 0;
	out[n].gone_silent_s = 0;
	out[n].held_s = 0;
	out[n].free_mb = (int)self_free_mb();
	out[n].total_mb = (int)self_total_mb();
	out[n].has_ident = 1;
	memcpy(out[n].ident, C.self_ident, 16);
	out[n].incarn = C.self_incarn;
	out[n].cl_reported = 1;
	out[n].cl_open = (long)PC_RESP_READ(pc_clients_open);
	out[n].cl_resp = (long)PC_RESP_READ(pc_resp_open);
	out[n].cl_bin = (long)PC_RESP_READ(pc_nat_bin_open);
	out[n].cl_nresp = (long)PC_RESP_READ(pc_nat_resp_open);
	out[n].cols_reported = 1;
	out[n].relay_port = clps_rx_port();
	out[n].relay_direct = 0;
	self_cols(out[n].cols, &out[n].ncols, &out[n].ncols_total);
	out[n].ncfg = ncfgsig;
	for (i = 0; i < ncfgsig; i++) {
		out[n].cfg_name[i] = cfgsig[i].name_h;
		out[n].cfg_val[i] = cfgsig[i].val_h;
	}
	out[n].ncfg = put_facts(out[n].cfg_name, out[n].cfg_val,
		out[n].ncfg, PC_CFGSIG_MAX, self_features());
	n++;
	for (i = 0; i < C.pt.n_peers && n < max; i++) {
		struct peer *p = &C.pt.peers[i];

		if (!__atomic_load_n(&p->node, __ATOMIC_ACQUIRE))
			continue;
		if (!p->client_port)
			continue;      /* older peer: cannot be dialled */
		out[n].addr = p->addr.in4.sin_addr;
		out[n].client_port = p->client_port;
		out[n].resp_port = p->resp_port;
		out[n].http_port = p->http_port;
		out[n].uptime_s = p->boot_ms ? (long)((now_ms() - p->boot_ms) / 1000) : -1;
		out[n].link_pct = p->link_pct;
		out[n].link_level = p->link_level;
		out[n].entries = (long)p->entries;
		out[n].start = pc_start_kind_name(p->start_kind);
		out[n].node = p->node;
		out[n].is_self = 0;
		out[n].is_master = p->node == C.master_id;
		out[n].is_backup = C.map_valid &&
			C.map.backup_id == (uint16_t)p->node;
		out[n].state = p->nstate;
		out[n].reason = p->nreason;
		out[n].reconciling = p->reconciling;
		out[n].sole_witness = p->sole_witness;
		out[n].gone_s = -1;
		out[n].live = clpeers_live(p, now_ms());
		out[n].gone_why = 0;
		out[n].gone_silent_s = 0;
		out[n].held_s = 0;
		out[n].mem_tier = p->mem_tier;
		out[n].cl_reported = p->cl_reported;
		out[n].cl_open = (long)p->cl_open;
		out[n].cl_resp = (long)p->cl_resp;
		out[n].cl_bin = (long)p->cl_bin;
		out[n].cl_nresp = (long)p->cl_nresp;
		out[n].cols_reported = p->cols_reported;
		out[n].relay_port = __atomic_load_n(&p->ps.port, __ATOMIC_ACQUIRE);
		out[n].relay_direct = psr_path_direct(&p->ps, now_ms());
		out[n].relay_interest = __atomic_load_n(&p->pv_mode, __ATOMIC_ACQUIRE);
		out[n].ncols = p->ncols;
		out[n].ncols_total = p->ncols_total;
		memcpy(out[n].cols, p->cols, (size_t)p->ncols * sizeof p->cols[0]);
		out[n].free_mb = (int)p->free_mb;
		out[n].total_mb = (int)p->total_mb;
		out[n].has_ident = p->has_ident;
		memcpy(out[n].ident, p->ident, 16);
		out[n].incarn = p->incarn;
		out[n].ncfg = p->ncfg;
		memcpy(out[n].cfg_name, p->cfg_name, sizeof out[n].cfg_name);
		memcpy(out[n].cfg_val, p->cfg_val, sizeof out[n].cfg_val);
		n++;
	}
	/* and the members that LEFT, for as long as their reservation holds the id: purged from the
	 * peer table and dropped by the map's next build, only the reservation remembers them */
	{
		long long now = now_ms();
		int r, k;

		for (r = 0; r < CLRES_MAX && n < max; r++) {
			const struct clres_ent *e = &reserved.e[r];
			long long left_ms;

			if (!e->id || e->until_ms <= now)
				continue;
			left_ms = now - (e->until_ms - RESERVE_MS);
			if (left_ms < 0)
				continue;
			for (k = 0; k < n; k++)
				if (out[k].node == e->id)
					break;
			if (k < n)
				continue;              /* it is back */
			memset(&out[n], 0, sizeof out[n]);
			out[n].node = e->id;
			out[n].addr = e->addr;
			out[n].state = PC_NST_STARTING;   /* not reporting */
			out[n].reconciling = 0;
			out[n].sole_witness = -1;
			out[n].gone_s = (int)(left_ms / 1000);
			/* and how much longer the id is held, so the card
			 * says when it will go of its own accord */
			out[n].held_s = (int)((e->until_ms - now) / 1000);
			out[n].gone_why = e->why;
			out[n].gone_silent_s = e->silent_s;
			out[n].has_ident = e->has_ident;
			memcpy(out[n].ident, e->ident, 16);
			out[n].uptime_s = -1;
			out[n].link_pct = -1;
			n++;
		}
	}
	return n;
}

int pc_cluster_rcvbuf(void)
{
	return C.rcvbuf;
}


int pc_shard_owner(const char *col, size_t cn, const char *key, size_t kn)
{
	(void)col; (void)cn;           /* placement is collection-blind now */
	return pc_shard_owner_slot(pc_key_slot(key, kn));
}

int pc_shard_grace(void)
{
	return C.enabled &&
		get_ticks() - C.last_change_tick < SHARD_GRACE_S;
}

void shard_note_change(void)
{
	C.last_change_tick = get_ticks();
}

/* ---- forward declarations ----------------------------------------------- */

/* defined below with the pending table / peer plane */
/* the WAL entry points this file uses; declared here rather than
 * including wal.h, matching the existing local externs below */
extern void pc_wal_upsert(const char *col, const char *key, int klen,
		const char *val, int vlen, unsigned int expires,
		unsigned long long ver);

/* ---- placement (power-of-two on free-MB, self-preference band) ---------- */

/* the beat's free/total figures are the CEILING's (what this node takes before refusing a write):
 * the pool's free share falls when give-back returns pages.  No arena: the pool's */
unsigned int self_free_mb(void)
{
	unsigned long total = 0, used = 0, freeb = 0, mx, held;
	int active = 0;

	mx = pcache_arena_max_bytes;
	if (mx) {
		held = pcache_arena_held_bytes();
		return (unsigned int)((mx > held ? mx - held : 0) >> 20);
	}
	pcache_arena_hugepage_capacity(&active, &total, &used, &freeb);
	return (unsigned int)(freeb >> 20);
}

unsigned int self_total_mb(void)
{
	unsigned long total = 0, used = 0, freeb = 0;
	int active = 0;

	if (pcache_arena_max_bytes)
		return (unsigned int)(pcache_arena_max_bytes >> 20);
	pcache_arena_hugepage_capacity(&active, &total, &used, &freeb);
	return (unsigned int)(total >> 20);
}

unsigned int self_entries_bias;  /* PERFCACHED_TEST_ENTRIES_BIAS: a peer ahead for good */

unsigned int self_live_kb(void)
{
	return (unsigned int)(pcache_arena_live_bytes() >> 10);
}

/* live-data PER-MILLE of the arena (the leveling metric), on KB: percent-on-MB integer floors
 * swallow a small node's whole imbalance */
unsigned int live_per_mille(unsigned int live_kb, unsigned int total_mb)
{
	unsigned long long t = (unsigned long long)total_mb << 10;

	if (!t)
		return 0;
	if (live_kb > t)
		return 1000;
	return (unsigned int)((unsigned long long)live_kb * 1000 / t);
}

long long pc_cluster_now_ms(void)
{
	return now_ms();
}

/* ---- the peer thread ---------------------------------------------------- */


/* the pending table's timeouts, every PEND_SWEEP_MS while a request waits (the loop's poll is
 * capped to it), so a pull gives up close to pull_timeout_ms; skipped while nothing waits */
#define PEND_SWEEP_MS 25


/* ---- automatic membership: the peer thread ONLY ------------------------- */

/* (ip,port): the election's total order over nodes; pc_addr_cmp keeps IPv4's order exactly */
int addr_cmp(const pc_addr *a, const pc_addr *b)
{
	return pc_addr_cmp(a, b);
}

int addr_eq(const pc_addr *a, const pc_addr *b)
{
	return pc_addr_eq(a, b);
}

#define fnv1a64 clinit_fnv1a64

/* for paths that learn a peer other than by its own ALIVE (ASSIGN list, MASTER_ALIVE): no
 * identity, so node-id behaviour holds until its ALIVE brings the real one */
const unsigned char pd_noident[16];

/* ---- the cluster map (control plane, additive) --------------------------
 * The master builds and broadcasts it; every other node adopts it if the epoch is newer. */

static int pick_backup(void);
static void clsync_send(const struct pc_clmap *m);

/* master only: two maps at one epoch is the ambiguity the term exists to remove */
static int clmap_build(struct pc_clmap *m)
{
	long long now = now_ms();
	unsigned int i;

	if (C.role != PC_ROLE_MASTER)
		return -1;
	memset(m, 0, sizeof *m);
	m->term = pc_term_current();
	m->seq = C.map_valid ? C.map.seq + 1 : 1;
	m->master_id = (uint16_t)C.node_id;
	/* the backup rides the same publication, so the fleet learns master and backup atomically;
	 * clmap_stage() picked it, so the map names the node that acks it */
	m->backup_id = (uint16_t)C.backup_id;
	m->mode = (uint8_t)C.cfg_mode;
	m->eager = (uint8_t)(C.cfg_eager ? 1 : 0);
	m->config_digest = config_digest();

	/* self first, then every peer heard from inside the up window */
	pc_clhist_note(&C.hist, C.self_ident, (uint16_t)C.node_id);
	m->node[0].node_id = (uint16_t)C.node_id;
	memcpy(m->node[0].ident, C.self_ident, 16);
	m->node[0].addr = C.self_addr.in4.sin_addr.s_addr;
	m->node[0].cluster_port = C.self_addr.in4.sin_port;
	m->node[0].client_port = (uint16_t)C.cfg_client_port;
	m->node[0].state = (uint8_t)pc_node_state();
	m->node[0].master_pref = 0;
	m->node[0].cap_weight = PC_CLMAP_W_NOMINAL;
	m->node[0].admin_weight = PC_CLMAP_W_UNSET;
	m->nnodes = 1;

	for (i = 0; i < (unsigned int)C.pt.n_peers &&
	        m->nnodes < PC_CLMAP_MAXNODE; i++) {
		struct peer *p = &C.pt.peers[i];
		struct pc_clmap_node *nd;
		int id = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!id || !clpeers_live(p, now))
			continue;
		if (id == C.node_id)
			continue;      /* a duplicate id makes every receiver refuse the map */
		/* a node enters the map once READY and leaves only by going away: a
		 * JOINING peer listed as STARTING could not be placed until a reissue */
		if (p->nstate != PC_NST_READY &&
		        !pc_clmap_find(&C.map, (uint16_t)id))
			continue;
		/* the master records every identity it maps: it tells a returning node from a new
		 * one, and a promoted backup cannot rebuild it */
		if (p->has_ident)
			pc_clhist_note(&C.hist, p->ident, (uint16_t)id);
		nd = &m->node[m->nnodes];
		nd->node_id = (uint16_t)id;
		memcpy(nd->ident, p->ident, 16);
		nd->addr = p->addr.in4.sin_addr.s_addr;
		nd->cluster_port = p->addr.in4.sin_port;
		nd->client_port = (uint16_t)p->client_port;
		nd->state = (uint8_t)p->nstate;
		nd->master_pref = 0;
		/* uniform weights place exactly as the unweighted HRW does, so switching
		 * placement to the map moves no key */
		nd->cap_weight = PC_CLMAP_W_NOMINAL;
		nd->admin_weight = PC_CLMAP_W_UNSET;
		m->nnodes++;
	}
	return 0;
}

/* a witness must have been up THREE sweep periods before we died - up is not complete: in a
 * staggered failure an early riser had not yet been re-sent the others' records */
#define WITNESS_GRACE_MS   (3LL * REPL_SWEEP_BEATS * 1000)

/* the standby: preferred first, then the highest (ip,port) - whom the election promotes. Keyed
 * on liveness, not state: a node still recovering its keyspace can hold the small control state */
static int pick_backup(void)
{
	long long now = now_ms();
	const pc_addr *best_addr = NULL;
	unsigned int i;
	int best = 0, best_pref = -1;

	if (C.role != PC_ROLE_MASTER)
		return 0;
	for (i = 0; i < (unsigned int)C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int id = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);
		int pref = id == __atomic_load_n(&prefer_id, __ATOMIC_RELAXED);

		if (!id || id == C.node_id || !clpeers_usable(p, now) ||
		    p->nstate == PC_NST_STALLED)   /* the election skips it too */
			continue;
		if (id == C.passed_over_id && now < C.passed_over_until_ms)
			continue;          /* it let a stage time out */
		if (pref > best_pref || (pref == best_pref &&
		        (!best || addr_cmp(&p->addr, best_addr) > 0))) {
			best_pref = pref;
			best = id;
			best_addr = &p->addr;
		}
	}
	return best;
}

void clmap_recheck_usable(void)
{
	long long now = now_ms();
	unsigned int i, live = 1, ok = 0;
	const struct pc_clmap_node *nd;

	C.map_usable = 0;
	if (!C.map_valid)
		return;
	nd = pc_clmap_find(&C.map, (uint16_t)C.node_id);
	if (!nd || !pc_clmap_placeable(nd))
		return;                    /* we are not placeable in it */
	ok = 1;
	for (i = 0; i < (unsigned int)C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int id = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!id || id == C.node_id || !clpeers_live(p, now))
			continue;
		nd = pc_clmap_find(&C.map, (uint16_t)id);
		/* a FAILED member owns nothing: a map that leaves it out agrees (STALLED passes) */
		if (p->nstate == PC_NST_FAILED && !pc_clmap_placeable(nd))
			continue;
		live++;
		if (pc_clmap_placeable(nd))
			ok++;
	}
	/* every live node placeable, and nothing placeable we cannot see */
	C.map_usable = (live == ok) &&
		(ok == (unsigned int)pc_clmap_placeable_count(&C.map));
}

/* a peer turning READY or any member's state change republishes at once (the timer only
 * covers lost datagrams); self is checked apart, or a failing master stays READY in it */
int clmap_membership_moved(void)
{
	long long now = now_ms();
	unsigned int i, want = 1;          /* self */
	const struct pc_clmap_node *me;

	if (!C.map_valid)
		return 1;
	me = pc_clmap_find(&C.map, (uint16_t)C.node_id);
	if (me && me->state != (uint8_t)pc_node_state())
		return 1;                  /* our own state moved */
	for (i = 0; i < (unsigned int)C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int id = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);
		const struct pc_clmap_node *nd;

		if (!id || id == C.node_id || !clpeers_live(p, now))
			continue;
		nd = pc_clmap_find(&C.map, (uint16_t)id);
		if (!nd) {
			if (p->nstate != PC_NST_READY)
				continue;  /* not eligible yet, not missing */
			return 1;          /* someone new became READY */
		}
		if (nd->state != (uint8_t)p->nstate)
			return 1;          /* a member's state moved */
		want++;
	}
	return want != C.map.nnodes;       /* or someone went away */
}

/* fold in a peer's term: followed at once, written by pc-maint - the node claims nothing above it
 * until it is on disk (become_master), and a refused write is said by the membership tick */
void term_seen(uint32_t t)
{
	(void)pc_term_observe(t);
}

/* build, stage to the standby, broadcast only once it acked: the standby is never BEHIND the
 * fleet.  No standby = publish at once; a hung stage is abandoned and its seq never reused. */
/* the workers rank by C.map with no lock: the copy runs between two generation bumps, and a reader
 * that saw the generation odd or changed reads again (cl_map_gen) */
/* FNV-1a over the fields pc_clplace_owner reads; the seq a re-publication bumps is left out */
static uint64_t clmap_place_digest(const struct pc_clmap *m)
{
	uint64_t h = fnv1a64_u64(FNV1A64_BASIS, m->nnodes);
	unsigned int i;

	for (i = 0; i < m->nnodes; i++) {
		const struct pc_clmap_node *n = &m->node[i];

		h = fnv1a64_u64(h, n->node_id);
		h = fnv1a64_u64(h, n->addr);
		h = fnv1a64_u64(h, n->cluster_port);
		h = fnv1a64_u64(h, (uint64_t)pc_clmap_placeable(n));
		h = fnv1a64_u64(h, pc_clmap_weight(n));
	}
	return h;
}

void map_set(const struct pc_clmap *m)
{
	__atomic_store_n(&C.map_gen, C.map_gen + 1, __ATOMIC_RELAXED);
	__atomic_thread_fence(__ATOMIC_RELEASE);
	C.map = *m;
	__atomic_store_n(&C.map_gen, C.map_gen + 1, __ATOMIC_RELEASE);
	__atomic_store_n(&C.map_place, clmap_place_digest(m), __ATOMIC_RELAXED);
}

/* a mastership claim that could not be stored: no map until claim_term lands it */
int claim_owed;

void clmap_stage(void)
{
	uint32_t seq = 0;

	if (C.role != PC_ROLE_MASTER)
		return;
	/* a claim not stored yet: the term in hand is the last master's, so retried each beat */
	if (claim_owed && !claim_term())
		return;
	if (!pc_term_current()) {
		/* no term claimed: a map under term 0 would be unorderable
		 * against the next master's.  Silence is the safer failure. */
		return;
	}
	if (C.sync.state != PC_CLSYNC_IDLE)
		return;                    /* one in flight already */
	/* pick FIRST, so the change waits on the ack of the standby this map names */
	C.backup_id = pick_backup();
	pc_clsync_set_backup(&C.sync, C.backup_id != 0);
	if (pc_clsync_stage(&C.sync, &seq) != 0)
		return;
	if (clmap_build(&C.staged) != 0) {
		pc_clsync_abort(&C.sync);
		return;
	}
	C.staged.seq = seq;
	C.staged_deadline_ms = now_ms() + CLSYNC_ACK_MS;
	clsync_send(&C.staged);
}

static void clmap_publish(void)
{
	unsigned char msg[1 + PC_CLMAP_MAXBYTES];
	long n;

	if (!pc_clsync_publishable(&C.sync))
		return;
	n = pc_clmap_encode(&C.staged, msg + CLMAP_FRAME_AT,
		sizeof msg - CLMAP_FRAME_AT);
	if (n <= 0) {
		pc_clsync_abort(&C.sync);
		return;
	}
	msg[0] = M_CLMAP;   /* CLMAP_FRAME_AT: the map follows it */
	if (ctl_send(msg, (size_t)n + 1) != 0)
		return;                    /* retry on the next tick */
	pc_clsync_published(&C.sync);
	spread_note_placeable(&C.staged);
	map_set(&C.staged);
	C.map_valid = 1;
	C.map_pub_ms = now_ms();
	C.map_pub_n++;
	clmap_recheck_usable();
}

/* drive the machine: publish what is ready, abandon what has hung */
void clmap_tick(long long now)
{
	if (C.role != PC_ROLE_MASTER)
		return;
	clmap_publish();
	if (C.sync.state == PC_CLSYNC_STAGED &&
	        now >= C.staged_deadline_ms) {
		pc_clsync_abort(&C.sync);
		C.stage_timeout_n++;
		/* pass it over: the next stage (due at once) goes to another live peer or
		 * publishes unsynced, rather than stall on the same silent node */
		if (C.passed_over_id != C.backup_id ||
		        now >= C.passed_over_until_ms)
			LM_WARN("cluster: the standby (node %d) has not "
				"acknowledged a control-state sync in %d ms - "
				"passing it over for %d s\n", C.backup_id,
				CLSYNC_ACK_MS, CLSYNC_PASS_OVER_MS / 1000);
		C.passed_over_id = C.backup_id;
		C.passed_over_until_ms = now + CLSYNC_PASS_OVER_MS;
	}
}

/* ---- the control state a promoted standby cannot rebuild ------------- */

static void clsync_send(const struct pc_clmap *m)
{
	static unsigned char msg[1 + 4 + PC_CLMAP_MAXBYTES + 4 +
		2 + PC_CLHIST_MAX * PC_CLHIST_ENTSZ];
	struct peer *pr;
	long ml, hl;
	size_t off;

	if (C.role != PC_ROLE_MASTER || !C.backup_id)
		return;
	pr = peer_by_node(C.backup_id);
	if (!pr)
		return;
	ml = pc_clmap_encode(m, msg + CLSYNC_ENV_MAP_AT,
		sizeof msg - CLSYNC_ENV_MAP_AT);
	if (ml <= 0)
		return;
	off = clsync_env_hist_at((uint32_t)ml);
	hl = pc_clhist_encode(&C.hist, msg + off, sizeof msg - off);
	if (hl < 0)
		return;
	off = clsync_env_finish(msg, sizeof msg, M_CLSYNC,
		(uint32_t)ml, (uint32_t)hl);
	if (!off)
		return;
	if (seal_send(&pr->addr, msg, off) == 0)
		C.sync_sent_n++;
}

/* handle_clsync's decode scratch: the peer thread only */
static struct pc_clhist sync_hist;

static void handle_clsync(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct pc_clmap m;
	unsigned char ack[CLSYNC_ACK_LEN];
	const char *why = "?";
	const unsigned char *mp, *hp;
	uint32_t ml, hl;

	if (n < CLSYNC_ENV_HDR)
		return;
	if (!sender_admitted(from)) {
		C.map_unadmitted_n++;
		return;
	}
	C.sync_rx_n++;
	if (!clsync_env_parse(pt, n, &mp, &ml, &hp, &hl))
		goto bad;
	if (pc_clmap_decode(mp, ml, &m, &why) != 0)
		goto bad;
	/* only the master the map names, as handle_clmap; a deposed master's term is below the
	 * fleet's, and one term has one master */
	{
		struct peer *sp = clpeers_by_addr(&C.pt, from);
		int sid = sp ? __atomic_load_n(&sp->node, __ATOMIC_ACQUIRE) : 0;

		if (!sid && C.master_id && addr_eq(from, &C.master_addr))
			sid = C.master_id;
		if ((int)m.master_id != sid) {
			C.st.sender_refused++;
			why = "the sender is not the master it names";
			goto bad;
		}
	}
	if (!pc_term_plausible(m.term)) {
		why = "implausible term";
		goto bad;
	}
	if (C.map_valid && (pc_term_cmp(C.map.term, m.term) == PC_TERM_STALE ||
	        (m.term == C.map.term && m.master_id != C.map.master_id))) {
		why = "not the master of the fleet's term";
		goto bad;
	}
	if (C.held_valid && pc_clmap_epoch_cmp(m.term, m.seq,
	        C.held_term, C.held_seq) < 0) {
		why = "older than the state held";
		goto bad;
	}
	/* into a scratch: a refused history must not leave the held one half-written */
	if (pc_clhist_decode(hp, hl, &sync_hist, &why) != 0)
		goto bad;
	C.held_hist = sync_hist;

	/* held, not adopted: a copy kept for a failover; this node still places from the
	 * broadcast map, so a standby never acts on state the fleet has not been told */
	C.held_valid = 1;
	C.held_map = m;
	C.held_term = m.term;
	C.held_seq = m.seq;
	/* acked but not yet seen published is OWED: if this node is promoted before
	 * the master broadcasts it, publishing it is this node's job */
	pc_clsync_hold(&C.sync, m.term, m.seq);

	/* acked only after it is stored, so the master never
	 * publishes a change this node failed to keep */
	seal_send(from, ack,
		clsync_ack_write(ack, sizeof ack, M_CLSYNC_ACK, m.term, m.seq));
	return;
bad:
	if (++C.sync_bad_n % 100 == 1)
		LM_WARN("cluster: refusing a control-state sync (%s)\n", why);
}

static void handle_clsync_ack(const unsigned char *pt, size_t n)
{
	uint32_t term, seq;

	if (!clsync_ack_parse(pt, n, &term, &seq))
		return;
	C.sync_ack_n++;
	pc_clsync_ack(&C.sync, term, seq);
}

static void handle_clmap(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct pc_clmap m;
	const char *why = "?";

	if (n < 2)
		return;
	/* our own multicast comes back to us: skipped, so received/stale counts stay honest */
	if (addr_eq(from, &C.self_addr))
		return;
	/* before the decode and the term observe: a refused node's term must not even raise ours */
	if (!sender_admitted(from)) {
		/* a refused peer's map: it is a master of this cluster (cid_admit let it in) */
		clrefuse_map_seen(from, now_ms());
		if (++C.map_unadmitted_n % 100 == 1)
			LM_WARN("cluster: ignoring a cluster map from %s - it is "
				"not a member this node admits (refused at the "
				"door: config or epoch), so its term does not "
				"bind this fleet\n", pc_addr_str(from));
		return;
	}
	C.map_rx_n++;
	if (pc_clmap_decode(pt + CLMAP_FRAME_AT, n - CLMAP_FRAME_AT,
			&m, &why) != 0) {
		/* counted and named, never silently dropped: a map we cannot
		 * read is a fleet that disagrees about its own format */
		if (++C.map_bad_n % 100 == 1)
			LM_WARN("cluster: refusing a cluster map (%s)\n", why);
		return;
	}
	/* only a master publishes a map, stamped with its own id; the sender's id is its slot's
	 * (or the master's), not from the map's node list: a wildcard bind need not match it */
	{
		struct peer *sp = clpeers_by_addr(&C.pt, from);
		int sid = sp ? __atomic_load_n(&sp->node, __ATOMIC_ACQUIRE) : 0;

		if (!sid && C.master_id && addr_eq(from, &C.master_addr))
			sid = C.master_id;
		if ((int)m.master_id != sid) {
			C.st.sender_refused++;
			if (++C.map_bad_n % 100 == 1)
				LM_WARN("cluster: refusing a cluster map from %s - it "
					"names node %d its master, and the sender is "
					"node %d\n", pc_addr_str(from),
					(int)m.master_id, sid);
			return;
		}
	}
	/* the term is a peer's claim: a map the jump guard refuses is not adopted, or one
	 * implausible term demotes a master and pins the fleet to it (clterm.h) */
	if (!pc_term_plausible(m.term)) {
		if (++C.map_bad_n % 100 == 1)
			LM_WARN("cluster: refusing a cluster map at term %u - "
				"implausible from our term %u\n", m.term,
				pc_term_current());
		return;
	}
	term_seen(m.term);

	if (C.map_valid &&
	        pc_clmap_epoch_cmp(m.term, m.seq, C.map.term, C.map.seq) <= 0) {
		C.map_stale_n++;
		return;                /* not newer: nothing to learn */
	}
	if (pc_term_must_stepdown(C.role == PC_ROLE_MASTER, C.map.term,
	        m.term)) {
		/* rule 3 (clterm.h): a master seeing a higher term steps down at once, no member
		 * count; compared with our published map's term - pc_term_current() holds theirs */
		LM_WARN("cluster: stepping down - a map at term %u outranks "
			"our own term %u (master is node %u)\n",
			m.term, C.map.term, m.master_id);
		yield_mastership(from);
	}
	spread_note_placeable(&m);
	map_set(&m);
	C.map_valid = 1;
	if (cl_unicast) {
		long long nw = now_ms();
		unsigned int mi;

		for (mi = 0; mi < m.nnodes; mi++) {
			pc_addr na;

			memset(&na, 0, sizeof na);
			pc_addr_from_v4(&na, m.node[mi].addr,
				ntohs(m.node[mi].cluster_port));
			if (m.node[mi].addr && m.node[mi].cluster_port)
				clmesh_heard(&na, nw, 0);   /* the map's: confirmed */
		}
	}
	clmap_recheck_usable();
	/* nothing is owed at or below the fleet's epoch, and a later term clears
	 * the debt too: whatever we held belonged to a master that is gone */
	pc_clsync_saw(&C.sync, m.term, m.seq);
	if (C.map_rx_n == 1 || !(C.map_rx_n % 60))
		LM_NOTICE("cluster: holding map epoch (%u,%u), %u node(s), "
			"master %u\n", m.term, m.seq, m.nnodes, m.master_id);
}

/* an eager member holding nothing pulls the keyspace first - READY means complete */
int cl_will_bootstrap(void)
{
	return any_eager() && !self_entries() && pc_recovered_records() == 0 && !clboot_done(&C.bt);
}

unsigned long long pc_cluster_rx_drops(void)
{
	return __atomic_load_n(&C.rxq_drops, __ATOMIC_RELAXED);
}

/* bytes in a receive queue now: SO_MEMINFO's first word (sk_rmem_alloc); FIONREAD on a Linux
 * UDP socket answers only the FIRST datagram's size, flat while a node drowns */
static unsigned int rx_queue_bytes(int fd)
{
	unsigned int mi[16];
	socklen_t l = sizeof mi;

	if (fd < 0 || getsockopt(fd, SOL_SOCKET, SO_MEMINFO, mi, &l) != 0 ||
	        l < sizeof mi[0])
		return 0;
	return mi[0];
}

/* rx rates are sampled on read by the stats reader: the cluster and maintenance ticks starve
 * under the load they report; below RX_SAMPLE_MIN_MS the last reading is served again */
#define RX_SAMPLE_MIN_MS 500

static pthread_mutex_t rx_mx = PTHREAD_MUTEX_INITIALIZER;

static void rx_sample(void)
{
	unsigned long long applied, older, drops;
	long long now, dt;

	if (!C.enabled)
		return;
	pthread_mutex_lock(&rx_mx);
	now = now_ms();
	dt = now - C.rxs.at_ms;
	if (C.rxs.at_ms && dt < RX_SAMPLE_MIN_MS) {
		pthread_mutex_unlock(&rx_mx);
		return;                /* too soon to divide: the last reading stands */
	}
	applied = __atomic_load_n(&C.px.migrated_in, __ATOMIC_RELAXED);
	older = __atomic_load_n(&C.px.recv_older, __ATOMIC_RELAXED);
	drops = __atomic_load_n(&C.rxq_drops, __ATOMIC_RELAXED);
	if (!C.rxs.at_ms) {
		C.st.rx_applied_ps = C.st.rx_older_ps = C.st.rx_drops_ps = 0;
	} else {
		C.st.rx_applied_ps = (unsigned int)
			((applied - C.rxs.applied) * 1000 / (unsigned long long)dt);
		C.st.rx_older_ps = (unsigned int)
			((older - C.rxs.older) * 1000 / (unsigned long long)dt);
		C.st.rx_drops_ps = (unsigned int)
			((drops - C.rxs.drops) * 1000 / (unsigned long long)dt);
	}
	C.rxs.at_ms = now;
	C.rxs.applied = applied;
	C.rxs.older = older;
	C.rxs.drops = drops;
	pthread_mutex_unlock(&rx_mx);
}

/* cap one socket's drain: a firehose (migration ingest) must not starve the other socket and the
 * 1 Hz tick, or a live master is convicted dead; poll is level-triggered, so the cap is free */
#define DRAIN_BATCH 64

/* the socket's drop count stamped on a datagram as it was queued: per daemon, unlike host-wide
 * RcvbufErrors; it wraps at 32 bits, so deltas are 32-bit, summed into 64 */
static void note_ovfl(int slot, unsigned int now)
{
	if (!C.ovfl[slot].seen) {
		C.ovfl[slot].seen = 1;
	} else if (now != C.ovfl[slot].last) {
		__atomic_fetch_add(&C.rxq_drops, (unsigned long long)
			(unsigned int)(now - C.ovfl[slot].last),
			__ATOMIC_RELAXED);
	}
	C.ovfl[slot].last = now;
}

/* each sealed frame once - a copy taken before, one older than its
 * stream's window, or one from a sender's older incarnation is dropped */
static int replay_ok(const unsigned char *buf, const pc_addr *from)
{
	struct clwire_id id;
	int rc;

	clwire_id_read(buf, &id);
	rc = clreplay_admit(&id, from->in4.sin_addr.s_addr, now_ms());
	if (clreplay_taken(rc))
		return 1;
	if (pc_logrl_ok(LRL_REPLAY, from))
		LM_INFO("cluster: dropped a frame from %s - %s\n", pc_addr_str(from),
			rc == CLREPLAY_DUP ? "its sequence was taken before" :
			rc == CLREPLAY_OLD ? "older than its stream's window" :
			rc == CLREPLAY_HOST ? "its header names another host" :
			rc == CLREPLAY_FULL ? "the replay table has no room to track its sender" :
			"from an older incarnation of its sender");
	return 0;
}

/* one sealed frame, from a datagram or the TCP frame lane: open,
 * admit, dispatch.  1 if it was handled, 0 if refused. */
static int dispatch_dgram(unsigned char *buf, size_t r,
		const pc_addr *from, unsigned char *pt)
{
	unsigned long long ptlen = 0;

	if (open_dgram(buf, (size_t)r, pt, &ptlen) != 0) {
		/* the header is clear before the AEAD: another version is a build this one
		 * cannot talk to, not a forgery - said by name, once a minute */
		if (r >= 2 && buf[0] == PC_CL_MAGIC && buf[1] != PC_CL_VER) {
			static long long said;
			long long t = now_ms();
			char ab[PC_ADDR_STRLEN] = "?";

			C.st.wire_ver_refused++;
			if (t - said >= 60000) {
				said = t;
				pc_addr_ntop(from, ab, sizeof ab);
				LM_WARN("cluster: %s speaks cluster header version %u and "
					"this build speaks %u - builds this far apart cannot "
					"talk; upgrade the older side (%llu such datagrams "
					"so far)\n", ab, (unsigned)buf[1],
					(unsigned)PC_CL_VER, C.st.wire_ver_refused);
			}
			return 0;
		}
		/* the quarantine posture: count, name the source, drop -
		 * not a block by source: a spoofed one would silence a member */
		C.st.bad_auth++;
		if (pc_logrl_ok(LRL_BAD_AUTH, from)) {
			char ab[PC_ADDR_STRLEN];

			pc_addr_ntop(from, ab, sizeof ab);
			LM_WARN("cluster: a datagram from %s does not authenticate - "
				"a different cluster secret, or not a member (%llu "
				"such so far)\n", ab, C.st.bad_auth);
		}
		return 0;
	}
	if (!ptlen)
		return 0;
	if (!cid_admit(buf, pt[0], from))
		return 0;
	memcpy(rx_hdr_copy, buf, sizeof rx_hdr_copy);
	rx_hdr = rx_hdr_copy;
	/* an ALIVE's or a map's sender is learned after its handler, once admitted; a JOIN_REQ,
	 * hint or master beacon first: that is how joiners and seeds find each other */
	if (cl_unicast && pt[0] != M_ALIVE && pt[0] != M_CLMAP)
		mesh_note(from, pt[0], 1);  /* on trial, confirmed below */
	if (!sender_gate(pt[0], from)) {
		C.st.sender_refused++;
		/* logged, not only counted: a refusal is a lost pull, a timed-out forward or a
		 * refused write, and the counter alone names neither frame nor sender */
		if (pc_logrl_ok(LRL_SENDER_GATE, from))
			LM_NOTICE("cluster: refused a type %d frame from %s - "
				"not a sender this %s node takes it from\n", pt[0],
				pc_addr_str(from), C.role == PC_ROLE_MASTER ? "master" :
				C.role == PC_ROLE_JOINING ? "joining" : "member");
		rx_hdr = NULL;
		return 1;
	}
	if (!replay_ok(buf, from)) {          /* past the gate */
		rx_hdr = NULL;
		return 0;
	}
	switch (pt[0]) {
	case M_COL_SET:   handle_col_set(pt, ptlen); break;
	case M_SWEEP_DIG:   handle_sweep_dig(pt, ptlen, from); break;
	case M_SWEEP_DIG_R: handle_sweep_dig_r(pt, ptlen, from); break;
	case M_PUBLISH:   clps_handle_publish(pt, ptlen); break;
	case M_PULL_REQ:  handle_pull_req(pt, ptlen, from); break;
	case M_PULL_RSP:  handle_pull_rsp(pt, ptlen); break;
	case M_TOMBSTONE:
		/* its own delete, already applied, looped back by the group
		 * (single-host fleets need the loop): counted only */
		if (addr_eq(from, &C.self_addr))
			__atomic_fetch_add(&C.st.tomb_own, 1, __ATOMIC_RELAXED);
		else
			(void)handle_tombstone(pt, ptlen);
		break;
	case M_TOMB_REQ:  handle_tomb_req(pt, ptlen, from); break;
	case M_TOMB_RPL:  handle_tomb_rpl(pt, ptlen, from); break;
	case M_TOMB_DONE: handle_tomb_done(pt, ptlen, from); break;
	case M_HOLD_Q:    handle_hold_q(pt, ptlen, from); break;
	case M_HOLD_A:    handle_hold_a(pt, ptlen); break;
	case M_GAP_REQ:   handle_gap_req(pt, ptlen, from); break;
	case M_GAP_FLOOR: handle_gap_floor(pt, ptlen, from); break;
	case M_HANDOVER: handle_handover(pt, ptlen, from); break;
	case M_ASKFILL:  handle_askfill(pt, ptlen, from); break;
	case M_MEMBERS_REQ: cladmit_members_req(pt, ptlen, from); break;
	case M_MEMBERS:  cladmit_members(pt, ptlen, from); break;
	case M_LINK_REPORT: cladmit_link_report(pt, ptlen, from); break;
	case M_ONLINE:   cladmit_online(pt, ptlen, from); break;
	case M_REBUILD:   handle_rebuild(pt, ptlen, from); break;
	case M_UPG_SWITCH: handle_upg_switch(pt, ptlen, from); break;
	case M_UPG_ACK:   handle_upg_ack(pt, ptlen, from); break;
	case M_FWD_OP:    handle_fwd_op(pt, ptlen, from); break;
	case M_FWD_ACK:   handle_fwd_ack(pt, ptlen); break;
	case M_FWD_JSON:  handle_fwd_json(pt, ptlen, from); break;
	case M_FWD_JACK:  handle_fwd_jack(pt, ptlen); break;
	case M_MIGRATE:   handle_migrate(pt, ptlen, from); break;
	case M_MIGRATE_MANY: handle_migrate_many(pt, ptlen, from, 0, 0); break;
	case M_REPL_MANY:    handle_migrate_many(pt, ptlen, from, 1, 0); break;
	case M_MIGRATE_ACK: {
		/* ANY ack frees a window slot; the stored-count (u16
		 * after the ok byte) credits migrated_out in RECORDS */
		uint32_t mreq;
		unsigned int mstored;
		int mok;

		if (!clmig_ack_parse(pt, ptlen, &mreq, &mok, &mstored))
			break;
		/* req 0 is an older peer acking a write-path push:
		 * it owns no window slot and must not free one */
		if (!mreq)
			break;
		/* a push group's ack: its id has the top bit, never a window slot's;
		 * an older peer's short ack does not say how many it stored: all kept */
		if (mreq & CLPUSH_ACK_TAG) {
			struct clpush_ack *pa = clpush_ack_take(&C.wp, mreq,
				from);

			if (pa) {
				spread_ack_drop(pa, ptlen >= CLMIG_ACK_LEN ?
					mstored : 0);
				clpush_ack_done(&C.wp, pa);
			}
			break;
		}
		/* only a matching ack frees a slot and credits migrated_out; a duplicate
		 * or an ack for a slot written off as lost returns 0 */
		if (!clmig_ack(&C.mig, mreq))
			break;
		/* the long ack credits RECORDS; the short one from an
		 * older peer can only say "at least one" */
		if (ptlen >= CLMIG_ACK_LEN)
			C.px.migrated_out += mstored;
		else if (mok)
			C.px.migrated_out++;
		break; }
	case M_DEMOTE:    handle_demote(pt, ptlen); break;
	case M_JOIN_REQ:     handle_join_req(pt, ptlen, from); break;
	case M_JOIN_REJ:     handle_join_rej(pt, ptlen, from); break;
	case M_JOIN_WAIT:    handle_join_wait(pt, ptlen, from); break;
	case M_ASSIGN:       handle_assign(pt, ptlen, from); break;
	case M_MASTER_ALIVE: handle_master_alive(pt, ptlen, from); break;
	case M_ALIVE:        handle_alive(pt, ptlen, from); break;
	case M_GOODBYE:      handle_goodbye(pt, ptlen, from); break;
	case M_FLEETSTOP:    handle_fleetstop(pt, ptlen, from); break;
	case M_CLMAP:        handle_clmap(pt, ptlen, from); break;
	case M_CLSYNC:       handle_clsync(pt, ptlen, from); break;
	case M_CLSYNC_ACK:   handle_clsync_ack(pt, ptlen); break;
	case M_PSPROBE_ACK:  clps_handle_probe_ack(pt, ptlen, from); break;
	case M_RPPROBE_ACK:  clrp_handle_probe_ack(pt, ptlen, from); break;
	case M_PSINT_ADD:    clps_handle_int_add(pt, ptlen, from); break;
	case M_PSINT_REQ:    clps_handle_int_req(pt, ptlen, from); break;
	case M_PSINT_FULL:   clps_handle_int_full(pt, ptlen, from); break;
	case M_UNKCMD:       handle_unkcmd(pt, ptlen, from); break;
	case M_PEER_HINT:    handle_peer_hint(pt, ptlen, from); break;
	case M_LANE_FORCE:   handle_lane_force(from); break;
	case M_LANE_PROBE:   handle_lane_probe(from); break;
	case M_LANE_PROBE_R: handle_lane_probe_r(from); break;
	case M_MPROBE:       handle_mprobe(pt, ptlen, from); break;
	case M_MPROBE_R:     handle_mprobe_r(pt, ptlen, from); break;
	case M_STATS_RESET:  handle_statsreset(pt, ptlen, from); break;
	case M_ALERT_RELAY:  handle_alertrelay(pt, ptlen, from); break;
	default:
		break;
	}
	if (cl_unicast && (pt[0] == M_ALIVE || pt[0] == M_CLMAP ||
	        pt[0] == M_MASTER_ALIVE) && sender_admitted(from))
		mesh_note(from, pt[0], 0);    /* see above - confirmed */
	rx_hdr = NULL;                 /* only during a dispatch */
	return 1;
}

int drain_one_fd(int fd, int slot)
{
	unsigned char buf[HDR_LEN + MAX_DGRAM + 64];
	unsigned char pt[MAX_DGRAM + 16];
	int handled = 0, seen = 0;

	while (seen++ < DRAIN_BATCH) {
		pc_addr from;
		struct msghdr mh;

		prog(PC_PROG_DGRAM);
		struct iovec iov;
		struct cmsghdr *cm;
		char cbuf[CMSG_SPACE(sizeof(unsigned int)) +
#ifdef IP_PKTINFO
			CMSG_SPACE(sizeof(struct in_pktinfo)) +
#endif
			32];
		ssize_t r;
		int stray = 0;

		iov.iov_base = buf;
		iov.iov_len = sizeof buf;
		memset(&mh, 0, sizeof mh);
		mh.msg_name = &from;
		mh.msg_namelen = sizeof from;
		mh.msg_iov = &iov;
		mh.msg_iovlen = 1;
		mh.msg_control = cbuf;
		mh.msg_controllen = sizeof cbuf;
		r = recvmsg(fd, &mh, 0);
		pc_iostat_udp_rx(PC_UDP_CLUSTER, 1, r > 0);

		if (r <= 0)
			break;
		for (cm = CMSG_FIRSTHDR(&mh); cm; cm = CMSG_NXTHDR(&mh, cm)) {
			if (cm->cmsg_level == SOL_SOCKET &&
			        cm->cmsg_type == SO_RXQ_OVFL) {
				unsigned int d;

				memcpy(&d, CMSG_DATA(cm), sizeof d);
				note_ovfl(slot, d);
			}
#ifdef IP_PKTINFO
			/* the multicast socket shares ANY:port with the host's other daemons and
			 * gets unicasts for unbound local addresses; this node's arrive on C.fd */
			if (slot == 1 && cm->cmsg_level == IPPROTO_IP &&
			        cm->cmsg_type == IP_PKTINFO) {
				struct in_pktinfo pi;

				memcpy(&pi, CMSG_DATA(cm), sizeof pi);
				stray = pi.ipi_addr.s_addr !=
					C.mcast_dst.in4.sin_addr.s_addr;
				if (stray && pc_logrl_ok(LRL_MCAST_STRAY, &from)) {
					char to[INET_ADDRSTRLEN];

					inet_ntop(AF_INET, &pi.ipi_addr, to, sizeof to);
					LM_NOTICE("cluster: dropped a datagram from %s "
						"for %s on the multicast socket - another "
						"address on this host, not this node's\n",
						pc_addr_str(&from), to);
				}
			}
#endif
		}
		if (stray) {
			C.st.mcast_stray++;
			continue;
		}
		handled += dispatch_dgram(buf, (size_t)r, &from, pt);
	}
	return handled;
}

/* frames the TCP lane received - the same dispatch as a
 * datagram, on this thread */
int drain_lane(void)
{
	unsigned char buf[HDR_LEN + MAX_DGRAM + 64];
	unsigned char pt[MAX_DGRAM + 16];
	pc_addr from;
	size_t r;
	int n = 0, seen = 0;

	while (seen++ < DRAIN_BATCH &&
	        (r = clane_rx_take(buf, sizeof buf, &from)) > 0) {
		rx_via_lane = 1;
		n += dispatch_dgram(buf, r, &from, pt);
		rx_via_lane = 0;
	}
	return n;
}

int drain_dgrams(void)
{
	int n = drain_one_fd(C.fd, 0);

	if (C.mfd >= 0)
		n += drain_one_fd(C.mfd, 1);
	return n;
}

void pc_cluster_thread(volatile int *stop)
{
	struct pollfd pf[3];
	long long last_hb = 0, last_sweep = 0;

	pf[0].fd = C.fd;
	pf[0].events = POLLIN;
	pf[1].fd = C.mfd;
	pf[1].events = POLLIN;
	pf[2].fd = clane_rx_fd();              /* -1 = off */
	pf[2].events = POLLIN;
	pc_qs_enter();                     /* tables in hand between waits */
	while (!*stop) {
		long long now = now_ms();
		int prc;

		prog(PC_PROG_LOOP);
		cladmit_link_tick(now);        /* every 500 ms while a link check runs */
		if (now - last_hb >= 1000) {
			static int tick;

			prog(PC_PROG_TICK);
			{
				/* the clean stop a fleet stop asked for: the same SIGTERM
				 * a service manager sends, so it takes the same road down */
				long long at = __atomic_load_n(
					&C.stop_self_at_ms, __ATOMIC_ACQUIRE);

				if (at && now >= at) {
					__atomic_store_n(&C.stop_self_at_ms, -1,
						__ATOMIC_RELEASE);
					kill(getpid(), SIGTERM);
				}
			}
			membership_tick();
			forget_tick();
			self_state_tick();
			upg_msg_tick();                /* asks and answers */
			pull_answer_tick();            /* the owner's fetched pulls */
			fwd_ack_tick();                /* the master's answers */
			fp_replay_tick();              /* every beat: the asker waits on it */
			replicas_short_tick(now);
			if (clretain_enabled())        /* every beat, */
				acks_forget_tick((unsigned int)(now / 1000));   /* not the 10-s tick */
			acks_gap_tick(now);
			acks_rebuild_tick(now);
			ps_probe_tick(now);
			clps_interest_tick(now);
			unk_tick(now);
			rz_again_tick(now);
			{
				unsigned int lost = clpush_ack_expire(&C.wp, now,
					SPREAD_ACK_WAIT_MS);

				C.px.spread_ack_kept += lost;
				C.px.spread_ack_lost += lost;
			}
			if (tick % ALIVE_STAMP_BEATS == 0)
				alive_stamp_touch();
			spread_missed_tick();      /* a peer owed writes it was skipped for */
			spread_reclaim_tick();     /* surplus copies, once the fleet has settled */
			if (++tick % REPL_SWEEP_BEATS == 0) {
				prog(PC_PROG_REBAL);
				pc_rebalance_tick();
			}
			last_hb = now;
			prog(PC_PROG_LOOP);
		}
		reconcile_pump(now);           /* the walk's slices */
		/* the join FSM needs sub-second deadlines */
		if (C.role == PC_ROLE_JOINING && now >= C.join_deadline_ms)
			membership_tick();
		{
			/* an open push group must not wait for the 100 ms poll, nor a
			 * request on the pending table for its timeout (PEND_SWEEP_MS) */
			int waiting = clpend_used(&C.pd) > 0, to;

			if (waiting && now - last_sweep >= PEND_SWEEP_MS) {
				last_sweep = now;
				expire_pending();
			}
			to = clpush_open(&C.wp) ? REPL_FLUSH_MS : 100;
			if (waiting && to > PEND_SWEEP_MS)
				to = PEND_SWEEP_MS;
			pcache_arena_flush_if_asked();
			pc_qs_exit();          /* parked across the wait */
			prc = poll(pf, 3, to);
			pc_qs_enter();
		}
		prog(PC_PROG_FLUSH);
		if (prc <= 0) {
			repl_flush_due(now_ms());
			continue;
		}
		drain_dgrams();
		if (pf[2].fd >= 0 && (pf[2].revents & POLLIN))
			drain_lane();
		prog(PC_PROG_FLUSH);
		repl_flush_due(now_ms());
	}
	pc_qs_exit();
	alive_stamp_touch();               /* a clean stop dates its death */
	if (C.role != PC_ROLE_JOINING) {
		pc_node_state_set(PC_NST_DRAINING);
		send_goodbye();                /* leave cleanly: peers purge now */
	}
}

/* ---- the rebalancer (donor-initiated, hysteresis, byte budget) ---------- */

void pc_proxy_get_stats(struct pc_proxy_stats *out)
{
	*out = C.px;
	out->loc_hits = clloc_loc_hits(&C.lc);
	out->loc_clears = clloc_loc_clears(&C.lc);
}

int pc_mcast_ttl = 1;           /* [cluster] multicast_ttl */
const char *pc_cid_pin;         /* [cluster] cluster_id */

void pc_cluster_set_cluster_id(const char *pin)
{
	pc_cid_pin = pin;
}
void pc_cluster_set_multicast_ttl(int ttl)
{
	pc_mcast_ttl = ttl < 1 ? 1 : ttl > 255 ? 255 : ttl;
}

int pc_cluster_multicast_ttl(void)
{
	return pc_mcast_ttl;
}

/* ---- the cluster plane's internal API (clstate.h) -----------------------
 * the only way other units reach C; no mutable pointer escapes, counters keep their ordering */

struct clpeers *cl_peers(void) { return &C.pt; }
struct clpend  *cl_pend(void)  { return &C.pd; }
struct clpush  *cl_push(void)  { return &C.wp; }
struct clapply *cl_ap(void)    { return &C.ap; }

int cl_enabled(void)    { return C.enabled; }
int cl_node_id(void)    { return C.node_id; }
int cl_role(void)       { return C.role; }
int cl_master_id(void)  { return C.master_id; }
const char *cl_state_dir(void) { return C.state_dir; }
int cl_map_usable(void) { return C.map_usable; }
int pc_cluster_map_usable(void) { return cl_map_usable(); }
uint64_t pc_cluster_map_place(void)
{
	return C.st.map_valid ? __atomic_load_n(&C.map_place, __ATOMIC_RELAXED) : 0;
}
const struct pc_clmap *cl_map(void) { return &C.map; }
unsigned int cl_map_gen(void) { return __atomic_load_n(&C.map_gen, __ATOMIC_ACQUIRE); }
pc_addr cl_self_addr(void) { return C.self_addr; }

/* per thread, folded on its first hit and then 1,024 at a time: a shared ++ from every
 * worker is a contended line, and loses counts */
void cl_place_map_hit(void)
{
	static __thread unsigned int n;

	if (++n == 1 || n == 1025) {
		__atomic_add_fetch(&C.place_map_n, n == 1 ? 1 : 1024,
			__ATOMIC_RELAXED);
		n = 1;
	}
}
void cl_place_hrw_hit(void) { C.place_hrw_n++; }

void cl_st_fwd_no_route(void)
{
	__atomic_fetch_add(&C.st.fwd_no_route, 1, __ATOMIC_RELAXED);
}

void cl_st_fwd_send_fail(void)
{
	__atomic_fetch_add(&C.st.fwd_send_fail, 1, __ATOMIC_RELAXED);
}

void cl_st_pull_sent(unsigned long long n)
{
	__atomic_fetch_add(&C.st.pull_sent, n, __ATOMIC_RELAXED);
}

void cl_st_fwd_send_errno(int e) { C.st.fwd_send_errno = e; }
void cl_st_epoch_commits(void) { C.st.epoch_commits++; }       /* plain ++ */

void cl_px_fwd_sent(void)            { C.px.fwd_sent++; }
void cl_px_fwd_fails(void)           { C.px.fwd_fails++; }
void cl_px_migrate_skipped_big(void) { C.px.migrate_skipped_big++; }
void cl_px_placed_local(void)        { C.px.placed_local++; }
void cl_px_placed_remote(void)       { C.px.placed_remote++; }

/* the primitives clwork.c's entry points call instead of statics */
uint32_t cl_pend_alloc(int kind, int expect, int extra_ms,
		struct pending **out)
{
	return pend_alloc(kind, expect, extra_ms, out);
}

int cl_pend_fill(struct pending *slot, uint32_t req, const struct clpend_fill *f)
{
	return clpend_fill(&C.pd, slot, req, f);
}

int cl_pend_sent(struct pending *slot, uint32_t req, int asked, int sent)
{
	return clpend_sent(&C.pd, slot, req, asked, sent);
}

void cl_pend_release(struct pending *slot)
{
	clpend_lock(&C.pd);
	pend_release(slot);
	clpend_unlock(&C.pd);
}

void cl_set_fail(int reason) { cl_fail = reason; }
void cl_px_repl_pushed(unsigned long long n)
{
	__atomic_fetch_add(&C.px.repl_pushed, n, __ATOMIC_RELAXED);
}
void cl_px_repl_groups(void)
{
	__atomic_fetch_add(&C.px.repl_groups, 1, __ATOMIC_RELAXED);
}
void cl_px_spread_not_held(void)     { C.px.spread_not_held++; }
void cl_px_spread_ack(unsigned int parked, unsigned int kept)
{
	if (parked)
		__atomic_fetch_add(&C.px.spread_ack_parked, parked,
			__ATOMIC_RELAXED);
	if (kept)
		__atomic_fetch_add(&C.px.spread_ack_kept, kept, __ATOMIC_RELAXED);
}

/* clwork reaches these statics through wrappers rather than a rename at every site */
long long cl_now_ms(void) { return now_ms(); }
unsigned int cl_self_free_mb(void) { return self_free_mb(); }
unsigned int cl_self_total_mb(void) { return self_total_mb(); }
unsigned int cl_self_live_kb(void) { return self_live_kb(); }
int cl_max_datagram(void) { return cl_max_dgram; }

/* clrecv.c's writes, each as its call site had it - migrated_in
 * both ways (handle_migrate's plain ++, apply_rec's atomic) */
void cl_shard_note_change(void) { shard_note_change(); }
void cl_px_migrated_in(void)
{
	__atomic_fetch_add(&C.px.migrated_in, 1, __ATOMIC_RELAXED);
}
void cl_px_migrated_in_plain(void)   { C.px.migrated_in++; }
void cl_px_recv_nomem(void)
{
	__atomic_fetch_add(&C.px.recv_nomem, 1, __ATOMIC_RELAXED);
}
void cl_px_recv_older(void)
{
	__atomic_fetch_add(&C.px.recv_older, 1, __ATOMIC_RELAXED);
}
void cl_px_recv_tombstoned(void)
{
	__atomic_fetch_add(&C.px.recv_tombstoned, 1, __ATOMIC_RELAXED);
}
void cl_px_recv_below_dropped(void)
{
	__atomic_fetch_add(&C.px.recv_below_dropped, 1, __ATOMIC_RELAXED);
}
void cl_px_recv_stale_dropped(void)
{
	__atomic_fetch_add(&C.px.recv_stale_dropped, 1, __ATOMIC_RELAXED);
}

/* what cltomb.c reads and writes: the identity, the test hooks, two policy constants, the
 * resync flag and its counters (each a plain ++ as it was) */
const unsigned char *cl_self_ident(void) { return C.self_ident; }
const struct clres *cl_reserved(void) { return &reserved; }
long long cl_reserve_ms(void)        { return RESERVE_MS; }
long long cl_witness_grace_ms(void)  { return WITNESS_GRACE_MS; }
int cl_self_no_acks(void)            { return self_no_acks; }
int cl_self_gap_no_copies(void)      { return self_gap_no_copies; }
int cl_self_no_autoscale(void)       { return self_no_autoscale; }
int cl_self_as_deaf(void)            { return self_as_deaf; }
long long cl_acks_stuck_ms(void)     { return acks_stuck_ms; }
int cl_resync_floor(void)            { return C.resync_floor; }
void cl_resync_floor_clear(void)     { C.resync_floor = 0; }
void cl_st_acks_floors(void)         { C.st.acks_floors++; }
unsigned long long cl_st_acks_floors_read(void) { return C.st.acks_floors; }
void cl_st_tomb_forgotten(unsigned long long n) { C.st.tomb_forgotten += n; }
void cl_st_gap_asked(void)           { C.st.gap_asked++; }
void cl_st_gap_tail(void)            { C.st.gap_tail++; }
void cl_st_gap_resent(void)          { C.st.gap_resent++; }
void cl_st_gap_floored(void)         { C.st.gap_floored++; }
void cl_st_gap_served(void)          { C.st.gap_served++; }
void cl_st_rebuild_sent(void)        { C.st.rebuild_sent++; }
pc_addr cl_master_addr(void)         { return C.master_addr; }
int cl_unicast_on(void)              { return cl_unicast; }
void cl_st_members_asked(void)       { C.st.members_asked++; }
void cl_st_members_sent(void)        { C.st.members_sent++; }
void cl_st_admission_stuck(unsigned long long n) { C.st.admission_stuck = n; }

/* ---- init / stats ------------------------------------------------------- */

int pc_my_node_id(void)
{
	return __atomic_load_n(&C.node_id, __ATOMIC_RELAXED);
}

int pc_cluster_enabled(void)
{
	return C.enabled;
}

int pc_cluster_neg_ms(void)
{
	return C.negative_ms;
}

void pc_cluster_get_stats(struct pc_cl_stats *out)
{

	rx_sample();                   /* sampled by the reader */
	*out = C.st;
	out->stalled = pc_node_stalled();
	out->reconcile_pending = (unsigned long long)
		clpend_used_kind(&C.pd, PC_DONE_RECONCILE);
	out->apply_threads = C.ap.n;
	out->apply_dispatched = C.ap.dispatched;
	out->apply_blocks = 0;
	out->apply_backlog = 0;
	{
		int i;

		long long now = now_ms();

		for (i = 0; i < C.ap.n; i++) {
			long long b = __atomic_load_n(&C.ap.ring[i].busy_since_ms,
				__ATOMIC_RELAXED);
			long long w = __atomic_load_n(&C.ap.ring[i].wait_since_ms,
				__ATOMIC_RELAXED);

			out->apply_blocks += C.ap.ring[i].blocks;
			out->apply_backlog += clapply_backlog(&C.ap, i);
			if (i < 16) {
				out->apply_ring[i].backlog = clapply_backlog(&C.ap, i);
				out->apply_ring[i].busy_ms = b ? now - b : 0;
				out->apply_ring[i].wait_ms = w ? now - w : 0;
			}
		}
	}
	out->stalled_for_ms = out->stalled ? now_ms() - C.stall_since_ms : 0;
	/* totals and queue gauges are read live, so they never disagree with migrated_in in one
	 * reply; only the per-second figures come from the sample */
	out->rx_applied = __atomic_load_n(&C.px.migrated_in, __ATOMIC_RELAXED);
	out->rx_drops = __atomic_load_n(&C.rxq_drops, __ATOMIC_RELAXED);
	out->rx_queue = rx_queue_bytes(C.fd) + rx_queue_bytes(C.mfd);
	out->rx_rcvbuf = (unsigned int)(C.rcvbuf > 0 ? C.rcvbuf : 0);
	out->pend_max = C.pd.cap;      /* the capacity peak is measured against */
	out->pend_used = clpend_used(&C.pd);
	out->pend_peak = clpend_peak(&C.pd);
	out->pend_peak_win = clpend_peak_win(&C.pd);
	out->pend_exhausted = clpend_exhausted(&C.pd);
	out->pend_cq_dropped = clpend_cq_dropped(&C.pd);
	out->neg_hits = clloc_neg_hits(&C.lc);
	out->neg_displaced = clloc_neg_displaced(&C.lc);
	out->tomb_displaced = clloc_tomb_displaced(&C.lc);
	out->node_id = pc_my_node_id();
	out->peers_up = 0;
	out->reserved_ids = clres_count(&reserved, now_ms());
	out->peers_up = clpeers_count_live(&C.pt, now_ms());
	out->replicas_short = clspread_short_now(&replicas_short);
	out->term_unpersisted = pc_term_unpersisted();
	out->term_errno = out->term_unpersisted ? pc_term_store_errno() : 0;
}

int pc_cluster_peers_known(void)
{
	int i, n = 0;

	for (i = 0; i < C.pt.n_peers; i++)
		if (__atomic_load_n(&C.pt.peers[i].node, __ATOMIC_ACQUIRE))
			n++;
	/* a purged silent member keeps its id reserved - and its share */
	return n + clres_count_why(&reserved, CLRES_GONE_SILENT, now_ms());
}

int pc_cluster_peers(struct pc_cl_peer_info *out, int max)
{
	int i, n = 0;

	for (i = 0; i < C.pt.n_peers && n < max; i++) {
		out[n].node = C.pt.peers[i].node;
		out[n].up = now_ms() - C.pt.peers[i].last_seen_ms < PEER_UP_MS;
		out[n].last_seen_ms = C.pt.peers[i].last_seen_ms;
		out[n].free_mb = C.pt.peers[i].free_mb;
		out[n].state = C.pt.peers[i].nstate;
		if (C.pt.peers[i].has_ident) {
			clplat_uuid_str(C.pt.peers[i].ident, out[n].ident);
			out[n].ident_ver = clplat_uuid_version(
				C.pt.peers[i].ident);
		} else {
			out[n].ident[0] = 0;
			out[n].ident_ver = 0;
		}
		n++;
	}
	return n;
}

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* The cluster plane's internal API: `C`'s definition, included by cluster files only, and the
 * accessors the modules outside them use. */
#ifndef PC_CLSTATE_H
#define PC_CLSTATE_H

#include <netinet/in.h>
#include <stddef.h>
#include <stdint.h>

#include "clmap.h"                     /* struct pc_clmap */
#include "pcaddr.h"
#include "compat/str.h"
#include "core/pcache_htable.h"
#include "pc_noise.h"
#include "cluster.h"
#include "clwire.h"
#include "clpeers.h"
#include "clpend.h"
#include "clloc.h"
#include "clmig.h"
#include "clhist.h"
#include "clsync.h"
#include "clrecon.h"
#include "clapply.h"
#include "clbulk.h"
#include "clboot.h"
#include "clpush.h"

struct clpeers;
struct clpend;
struct clpush;
struct clapply;

struct cl_state {
	int enabled;
	int fd;
	int node_id;
	unsigned char self_ident[16];  /* persisted; stable across restarts */
	char self_ident_hex[33];
	unsigned int self_incarn;      /* fresh every process start */
	/* the last delete this incarnation numbered - its
	 * numbering space is (identity hash, incarnation), seq from 1 */
	unsigned long long tomb_seq;
	long long ready_ms;            /* first READY heartbeat; 0 = not yet */
	int ident_durable;             /* 0 = nothing to persist to */
	char state_dir[512];           /* in use; empty = ephemeral */
	int state_tmpfs;               /* said loudly at startup */
	int proposed_id;               /* derived from the identity */
	uint8_t psk[PC_NOISE_KEYLEN];
	struct clwire wr;              /* sealed frames + the beat pair */
	struct clpeers pt;
	int pull_timeout_ms, negative_ms, tombstone_ms;
	struct clpend pd;              /* parked requests + the CQs */
	uint32_t next_req;
	struct clloc lc;               /* locator + negative cache */
	struct pc_cl_stats st;
	struct pc_proxy_stats px;
	/* the migration batch: payloads collected during the scan go through an ack-gated
	 * window - a raw burst overruns the peer's UDP receive buffer */
	struct clmig_buf migb;         /* the gather buffer */
	/* the in-flight window; losses count in RECORDS, since one gathered group carries many */
	struct clmig mig;
	/* automatic membership (peer thread writes, workers read node_id
	 * and peers[] - int/ptr-free fields, release/acquire on .node) */
	int mfd;                       /* multicast rx socket */
	int rcvbuf;                    /* EFFECTIVE unicast SO_RCVBUF (read
	                                * back: the kernel clamps silently) */
	/* the receive plane, sampled once a beat: the cluster thread owns it, workers
	 * read only the copy it publishes in C.st */
	struct {
		long long at_ms;               /* the previous sample */
		unsigned long long applied, older, drops;
	} rxs;
	/* SO_RXQ_OVFL's 32-bit drop count is stamped at queue time (lags by the queue
	 * depth) and wraps, hence the 64-bit total; one slot per socket: unicast, mcast */
	struct {
		unsigned int last;             /* last 32-bit value seen */
		int seen;                      /* a value has been seen at all */
	} ovfl[2];
	unsigned long long rxq_drops;      /* the 64-bit running total */
	/* the interchange-relevant config this node runs, and who we
	 * have already shouted about (once per peer, not once per second) */
	int cfg_mode, cfg_eager, cfg_authoritative;
	int cfg_replicas;              /* K under spread, else 0 */
	const char *cfg_site_salt;      /* [cluster] site_salt */
	long long pend_log_ms;         /* rate limit for the FULL shout */
	int cfg_client_port;           /* where CLIENTS reach this node, not the peer port */
	int told_self_state;           /* this node's state its clients were told */
	int cfg_http_port;             /* this node's HTTP door, 0 = none */
	int cfg_wal;                   /* 1 = this node logs a WAL */
	int cfg_resp_port;             /* this node's RESP door: CLUSTER replies advertise
	                                * it, since the native door is Noise off-box */
	pc_addr cfg_shouted[PC_CL_MAXPEER];   /* either family; empty = a free slot */
	unsigned long long cfg_refused;
	pc_addr mcast_dst;  /* group:port */
	pc_addr self_addr;  /* advertised unicast addr */
	unsigned int last_change_tick; /* membership/reshard activity; 32-bit so worker
	                                * reads are tear-free on ILP32 (no cross-thread u64) */
	int role;                      /* PC_ROLE_* */
	/* the map this node believes: a master builds its own, everyone else adopts
	 * what arrives and only forwards (clmap_adopt()) */
	struct pc_clmap map;
	int map_valid;
	long long map_pub_ms;          /* last publication, master side */
	unsigned long long map_pub_n, map_rx_n, map_stale_n, map_bad_n;
	unsigned long long map_unadmitted_n;
	/* the map's placeable set matches what this node sees as live; cached, since
	 * placement is on the request path */
	int map_usable;
	unsigned int map_gen;          /* odd while map is rewritten (map_set) */
	uint64_t map_place;            /* digest of what placement reads from map */
	/* the master's record of identities this cluster has seen: NEW vs RETURNING is
	 * no judgement a node can make about itself (a wiped state dir believes it is new) */
	struct pc_clhist hist;
	int backup_id;                 /* the master's chosen standby, 0 = none */
	struct pc_clsync sync;         /* master side: stage -> ack -> publish */
	struct pc_clmap staged;        /* built and staged, not yet published */
	long long staged_deadline_ms;
	unsigned long long stage_timeout_n;
	/* the standby that last let a stage time out, and until when
	 * pick_backup() passes it over */
	int passed_over_id;
	long long passed_over_until_ms;
	/* backup side: control state held ON BEHALF of a master, never adopted - this
	 * node places from the broadcast map */
	struct pc_clhist held_hist;
	struct pc_clmap held_map;      /* so a promotion can republish it */
	int held_valid;
	uint32_t held_term, held_seq;
	unsigned long long sync_sent_n, sync_rx_n, sync_ack_n, sync_bad_n;
	int reconcile_on;
	/* the tick recovery finished at: while reconcile_on, a record written at or below
	 * it is unruled recovered data (after a rebuild ask: stored before the absence) */
	unsigned int rec_tick;
	/* the boundary of the last rebuild pass started - an ask
	 * at or below it is covered by it */
	unsigned int rb_cover;
	/* the hold is on: reconcile is asking or its answers are due; retaken each tick,
	 * so a record's check is one load */
	int rec_hold;
	/* the pass is a REBUILD: back without a restart, so the fleet was up through the absence */
	int rec_rebuild;
	int rec_floored;                   /* a floor's pass, never a rebuild's */
	/* a resync: the records in question dropped by a sliced walk (hold on), then the
	 * fleet's state pulled as a bootstrap; resync_floor gives it an empty node's floors */
	int resync_on;
	int resync_floor;
	unsigned long long resync_dropped_now;  /* this resync's drops */
	/* a rejoin's pull asks this survivor first (0 = none), takes survivors only while rejoin_on;
	 * a snapshot follows any resync */
	int boot_prefer;
	int rejoin_on;
	int rejoin_whole;              /* the survivor picked is short of no delete: so are its fallbacks */
	long long surv_since;          /* a survivor's pick waits on marks too fresh to judge, since (ms) */
	/* RECOVERING from its ONLINE (or a copy's end) until the open pass first rules: what it
	 * replayed is never served before a survivor's copy replaces it */
	int decide_on;
	long long decide_ms;
	int snap_due;
	/* the copy counts once the node that served it (rejoin_src, the bulk thread's) is heard
	 * again at the incarnation it had when picked, still a survivor */
	int rejoin_src;
	long long rejoin_end_ms;
	int rejoin_ncand;
	int rejoin_cand[BOOT_MAX_CAND];
	unsigned int rejoin_inc[BOOT_MAX_CAND];
	/* when this node raises its own SIGTERM (0 = not scheduled): written by a worker
	 * or the cluster thread, read by the cluster thread's tick */
	long long stop_self_at_ms;
	int rec_col;
	unsigned int rec_cursor;
	long long rec_start_ms;        /* the pass's first probe */
	struct clrecon_fp fp;          /* the fast path's state */
	struct clrecon recon;          /* the walk's pacing */
	unsigned long long last_run_scanned;   /* run_migration's last walk */
	unsigned long long place_map_n, place_hrw_n;
	int master_id;
	pc_addr master_addr;
	long long master_seen_ms;
	/* the cluster thread's progress clock: stamped by that thread, read by the
	 * heartbeat thread (all atomics; see stall_check) */
	long long prog_ms;
	int prog_what;
	long long stall_since_ms, stall_last_ms;
	int apply_stall_ms;            /* config; 0 = the detector is off */
	struct clapply ap;             /* the apply rings; ap.n = 0 inline */
	int apply_threads_cfg;
	uint64_t join_tok;
	long long join_deadline_ms, join_last_ms;
	int join_held;                 /* said "held" once this join */
	/* the bulk TCP plane (records above the datagram ceiling): the peer thread's
	 * tick fills a batch and target, the bulk thread owns every socket */
	int blfd;                      /* TCP listener on advertise:port */
	struct clbulk bk;              /* framing + the batch handoff */
	unsigned char *bulkb;          /* tick-side collect buffer */
	size_t bulkb_len;
	unsigned int bulk_recs;
	/* the bootstrap pull, handed to the bulk thread under bmx */
	struct clboot bt;              /* the bootstrap decision */
	struct clpush wp;              /* per-thread write-path groups */
	int boot_done;                 /* pulled a full walk this incarnation */
	int boot_rounds;               /* candidate lists tried so far */
	int boot_round_failed;         /* set by the bulk thread: re-pick */
};
extern struct cl_state cl_C;
#define C cl_C
/* cluster.c's file-local names that another module also exports: the cluster's own symbols */
#define store_remove cl_store_remove
#define post_done cl_post_done

/* ---- module handles -------------------------------------------------- */
struct clpeers *cl_peers(void);
struct clpend  *cl_pend(void);
struct clpush  *cl_push(void);
struct clapply *cl_ap(void);           /* the apply rings */

/* ---- readers --------------------------------------------------------- */
int cl_enabled(void);
int cl_node_id(void);
int cl_role(void);                    /* PC_ROLE_* */
int cl_master_id(void);
const char *cl_state_dir(void);       /* "" = none */
int cl_map_usable(void);
const struct pc_clmap *cl_map(void);
/* cl_map()'s write generation, odd while the peer thread rewrites the map: a reader takes it before
 * it reads the map and retries when it differs after */
unsigned int cl_map_gen(void);
pc_addr cl_self_addr(void);
long long cl_now_ms(void);
unsigned int cl_self_free_mb(void);

/* ---- placement counters (pc_shard_owner_slot's, plain increments) ---- */
void cl_place_map_hit(void);
void cl_place_hrw_hit(void);

/* ---- counters the worker entry points write ------------------------- */
void cl_st_fwd_no_route(void);         /* atomic, as at its call site */
void cl_st_fwd_send_fail(void);        /* atomic */
void cl_st_pull_sent(unsigned long long n);  /* atomic */
void cl_st_unavail_fast(void);                /* atomic: S536's fail-fast */
void cl_st_fwd_send_errno(int e);      /* a STORED value, not a tally */
void cl_st_epoch_commits(void);        /* plain ++ */
void cl_px_fwd_sent(void);             /* plain ++ */
void cl_px_fwd_fails(void);            /* plain ++ */
void cl_px_migrate_skipped_big(void);  /* plain ++ */
void cl_px_placed_local(void);         /* plain ++ */
void cl_px_placed_remote(void);        /* plain ++ */

/* ---- the "complete request" primitive: cl_set_fail sets the CALLING thread's
 * failure reason, the one pc_cluster_last_fail() reports */
struct pending;
uint32_t cl_pend_alloc(int kind, int expect, int extra_ms,
		struct pending **out);
void cl_pend_release(struct pending *slot);
struct clpend_fill;
int cl_pend_fill(struct pending *slot, uint32_t req, const struct clpend_fill *f);
int cl_pend_sent(struct pending *slot, uint32_t req, int asked, int sent);
void cl_set_fail(int reason);
/* the pull behind pc_pull_begin, with the answer's kind: PC_DONE_PULL for
 * a client's miss, PC_DONE_RECONCILE for the reconcile probe (clwork.c) */
uint32_t pc_pull_begin_kind(const char *col, size_t collen,
		const char *key, size_t klen, int kind);

/* Unicast receive buffer, sized for a pipelined burst of MAX_FWD_VAL values: a dropped
 * forward is a refused write, not a retried one.  Also each relay-port socket's. */
#define PC_CLUSTER_RCVBUF (8 << 20)

/* ---- the write-path push (clwork.c) and its counters -------------- */
struct wgroup;
void cl_wgroup_send_cb(struct wgroup *g, void *ctx);   /* clpush's callback */
void cl_px_repl_pushed(unsigned long long n);   /* atomic, as at its call site */
void cl_px_repl_groups(void);                  /* atomic */
void cl_px_spread_not_held(void);              /* plain ++ */
void cl_px_spread_ack(unsigned int parked, unsigned int kept); /* atomic */

/* ---- replication receive/apply (clrecv.c) ----------------------- */
void cl_shard_note_change(void);               /* shard_note_change() */
void cl_px_migrated_in(void);                  /* atomic, as in apply_rec */
void cl_px_migrated_in_plain(void);            /* plain ++, as in handle_migrate */
void cl_px_recv_nomem(void);                   /* atomic */
void cl_px_recv_older(void);                   /* atomic */
void cl_px_recv_tombstoned(void);              /* atomic */
void cl_px_recv_below_dropped(void);           /* atomic */
void cl_px_recv_stale_dropped(void);           /* atomic */

/* ---- tombstones+acks (cltomb.c) --------------------------------- */
struct clres;
struct pc_ack_hole;
const unsigned char *cl_self_ident(void);      /* the 16 raw bytes */
const struct clres *cl_reserved(void);         /* the id reservations */
long long cl_reserve_ms(void);                 /* RESERVE_MS */
long long cl_witness_grace_ms(void);           /* WITNESS_GRACE_MS */
int cl_self_no_acks(void);                     /* the test hooks */
int cl_self_gap_no_copies(void);
long long cl_acks_stuck_ms(void);
long long cl_acks_grace_ms(void);
int cl_resync_floor(void);
void cl_resync_floor_clear(void);
void cl_st_acks_floors(void);                  /* plain ++ */
unsigned long long cl_st_acks_floors_read(void);
void cl_st_tomb_forgotten(unsigned long long n);   /* plain += */
void cl_st_gap_asked(void);                    /* plain ++, and the five below */
void cl_st_gap_tail(void);
void cl_st_gap_resent(void);
void cl_st_gap_floored(void);
void cl_st_gap_served(void);
void cl_st_rebuild_sent(void);
/* clrecwalk.c's: it starts a reconcile pass */
void gap_floor_over(const struct pc_ack_hole *h, long long death);

/* ---- the collection DDL (clddl.c) -------------------------------- */
int cl_self_no_autoscale(void);                /* the test flags */
int cl_self_as_deaf(void);

/* ---- admission (cladmit.c) --------------------------------------- */
struct peer;
pc_addr cl_master_addr(void);
int cl_unicast_on(void);                       /* [cluster] discovery = unicast */
void cl_st_members_asked(void);                /* plain ++ */
void cl_st_members_sent(void);                 /* plain ++ */
void cl_st_admission_stuck(unsigned long long n);   /* a gauge, stored */
unsigned int cl_self_total_mb(void);
unsigned int cl_self_live_kb(void);
int cl_max_datagram(void);                     /* [cluster] max_datagram, 0 = none */
int cl_will_bootstrap(void);                   /* a blank eager member pulls first */
/* cluster.c's: the queue replays a JOIN_REQ, the member list's digest, its members
 * published, and ONLINE ending as an ASSIGN without the connect flag would */
void handle_join_req(const unsigned char *pt, size_t n, const pc_addr *from);
uint64_t member_digest(void);
struct peer *peer_upsert(const pc_addr *addr);
void peer_publish(struct peer *p, int node, unsigned int free_mb, unsigned int total_mb,
		unsigned int live_kb, const unsigned char *ident, unsigned int incarn,
		unsigned int entries, int start);
void joined_state(int members);
void send_alive(void);

/* how a node STARTED: an additive tail byte on the ALIVE, 0 from an older build */
#define PC_START_UNKNOWN     0
#define PC_START_COLD        1   /* replayed nothing, within its first holdoff */
#define PC_START_RECOVERED   2   /* replayed a WAL: owed a diff, not a push */
#define PC_START_ESTABLISHED 3   /* past its first holdoff */

/* buckets per scan call; a call is never stopped part-way (a stopped call re-asks its window), so
 * a tick may overshoot its budget by one small window */
#define RECONCILE_BUCKETS  16

/* the eager sweep runs every this many beats, repair behind the write-path push; its "dying soon"
 * skip derives from this, never a fixed number */
#define REPL_SWEEP_BEATS 10
#define PEER_PURGE_MS   6000

#define MAX_FWD_VAL PC_MAX_FWD_VAL

#define MIG_BATCH_CAP  ((4 << 20) + (64 << 10))
#define MIG_WINDOW     3           /* 3 x ~56KB fits a default rmem */
/* a batch whose ack is late is re-sent up to MIG_RETX times, one per MIG_RETX_MS; the bytes stay
 * in migb until the slice ends, so a lost datagram costs one datagram, not a re-walk */
#define MIG_RETX       2
#define MIG_RETX_MS    1500
#define MIG_GATHER_CAP 56000       /* gathered group payload cap */
/* the pending table's timeouts, every PEND_SWEEP_MS while a request waits (the loop's poll is
 * capped to it, and the migration's ack window sweeps as often), so a pull gives up close to
 * pull_timeout_ms; skipped while nothing waits */
#define PEND_SWEEP_MS  25
/* the write-path push's per-peer group - flushed when this full,
 * when this old at the next append, or by the cluster loop's timer */
#define REPL_GROUP_FLUSH_BYTES 48000
#define REPL_FLUSH_MS 3
#define MIG_GHDR       9           /* type+req4+node2+count2 */
#define MIG_RHDR      20           /* per record: ttl4+cn1+klen2+vlen4+ver8+flags1 */

/* a peer that arrived EMPTY is not trusted as sender for three sweeps: a holdoff, because
 * backfill[] clears only where the backfill ran and would leave every node self-designating */
#define BACKFILL_SENDER_HOLDOFF_MS 30000

#define JOIN_WAIT_MS    2000

/* a week: the window only keeps the id from newcomers, rejoining is never limited by it */
#define RESERVE_MS  604800000LL

/* ---- cluster.c's, for the modules split out of it (peer thread unless said) ---- */
extern int cl_unicast;                         /* [cluster] discovery = unicast */
extern int cl_max_dgram, cl_lane_port;         /* [cluster] max_datagram, the lane's port */
/* the header of the datagram this thread is dispatching (cluster.c's dispatch sets it) */
extern __thread const unsigned char *rx_hdr;
int addr_eq(const pc_addr *a, const pc_addr *b);
/* a CONTROL frame to the fleet (any thread: the beat re-sends through it) */
int ctl_send(const unsigned char *pt, size_t n);
void join_again(const pc_addr *to);
extern struct clres reserved;                  /* the id reservations */
struct peer *peer_by_node(int node);
void send_master_alive_to(const pc_addr *to);
extern int self_can_mail;                      /* this node can mail (pc_cluster_set_can_mail) */
extern int self_no_holdq;                      /* PERFCACHED_TEST_NO_HOLDQ */
extern int self_recon_walk_wait_ms;            /* PERFCACHED_TEST_RECONCILE_WALK_WAIT_MS */
/* a pull's or a hold-check's answer that found a birth race */
struct clpend_ans_out;
void birth_race(const struct clpend_ans_out *a);
void beat_pump(void);                          /* the beat, from a long walk */
void pull_serve(const pc_addr *from, uint32_t req,
		const char *col, size_t collen, const char *key, size_t klen,
		int deferred);
extern int self_test_reconcile;                /* PERFCACHED_TEST_RECONCILE */
extern int self_survivor_wait_ms;              /* PERFCACHED_TEST_SURVIVOR_WAIT_MS */
int drain_lane(void);                           /* the frames the lane has queued */
int drain_dgrams(void);                         /* the datagrams the sockets hold */
extern unsigned int self_mig_scan_recs;         /* PERFCACHED_TEST_MIG_SCAN_RECS */
extern long long self_walk_nomem_until;         /* PERFCACHED_TEST_WALK_NOMEM_MS */
void shard_note_change(void);                   /* a membership or reshard change: the grace */
unsigned int self_total_mb(void);
unsigned int self_live_kb(void);
unsigned int live_per_mille(unsigned int live_kb, unsigned int total_mb);
extern uint8_t psk_accept[PC_NOISE_KEYLEN];    /* a rotation's other secret */
extern int have_psk_accept;
extern int self_boot_delay_ms;                 /* PERFCACHED_TEST_BOOT_DELAY_MS */
void prog(int what);                            /* the progress clock stamped (PC_PROG_*) */
extern unsigned int self_entries_bias;         /* PERFCACHED_TEST_ENTRIES_BIAS */
unsigned int self_free_mb(void);
extern int self_freeze_marks;                  /* PERFCACHED_TEST_FREEZE_MARKS */
extern int self_no_acks;                       /* PERFCACHED_TEST_NO_ACKS */
extern int self_no_respmap;                    /* PERFCACHED_TEST_NO_RESPMAP */
extern int self_no_autoscale, self_as_deaf;   /* PERFCACHED_TEST_NO_AUTOSCALE, _AUTOSCALE_DEAF */
extern const unsigned char pd_noident[16];      /* no identity: node-id behaviour */
extern int claim_owed;                          /* a term claim is owed (claim_term retries) */
void map_set(const struct pc_clmap *m);         /* the map this node believes, replaced */
void clmap_stage(void);                         /* master: a changed map staged */
extern int self_no_promote;                     /* PERFCACHED_TEST_NO_PROMOTE */
int addr_cmp(const pc_addr *a, const pc_addr *b); /* the election's order */
int clmap_membership_moved(void);
void clmap_recheck_usable(void);
void clmap_tick(long long now);
void term_seen(uint32_t t);
extern int self_gap_no_copies;                 /* PERFCACHED_TEST_GAP_NO_COPIES */
extern long long acks_stuck_ms;                 /* PERFCACHED_TEST_ACKS_STUCK_MS */
extern const char *cl_seeds;                    /* [cluster] seeds */
extern int pc_mcast_ttl;                        /* [cluster] multicast_ttl */
extern const char *pc_cid_pin;                  /* [cluster] cluster_id */
int drain_one_fd(int fd, int slot);             /* one socket's queued datagrams */

#endif /* PC_CLSTATE_H */

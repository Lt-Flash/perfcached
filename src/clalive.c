/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clalive.c - what this node says about itself: the join request, the keepalive and its facts
 * and features, the master's beacon, the beat between long duties and the goodbye.  Peer
 * thread; the settings the fleet agrees on are set before the threads start. */
#include <stdint.h>
#include <string.h>

#include "compat/compat.h"             /* the Lamport clock */
#include "compat/dprint.h"
#include "core/pcache_mem.h"
#include "alerts.h"                     /* the link in the ALIVE */
#include "ackstate.h"                /* the watermarks */
#include "daemon.h"
#include "metrics.h"                 /* pc_metrics_uptime() for the ALIVE */
#include "proto.h"                      /* the door gauges */
#include "pubsub.h"
#include "rdb.h"                     /* pc_rdb_safe_marker() */
#include "recover.h"
#include "store.h"
#include "upgrade.h"
#include "version.h"
#include "wal.h"
#include "cluster.h"
#include "clboot.h"
#include "clmemb.h"                  /* the keepalive frame layouts */
#include "clmsg.h"                  /* the datagram types */
#include "clmesh.h"                  /* discovery = unicast */
#include "clpeers.h"
#include "clps.h"
#include "clsend.h"
#include "clterm.h"
#include "cltomb.h"                  /* tombstones+acks */
#include "clwire.h"
#include "clstate.h"
#include "clbeat.h"
#include "cldigest.h"
#include "clfigs.h"
#include "clrecwalk.h"
#include "cldegr.h"                  /* S537: the loss list */
#include "clalive.h"

/* the settings the fleet must agree on: set once before the threads start, read by them after;
 * the keepalive and the members reply carry them, with the facts (put_facts, self_features) */
struct pc_cfgsig cfgsig[PC_CFGSIG_MAX];
int ncfgsig;

void send_join_req(const pc_addr *to)
{
	unsigned char msg[CLMEMB_JOINREQ_BUF];
	struct clmemb_joinreq j;

	memset(&j, 0, sizeof j);
	j.tok = C.join_tok;
	/* the collection config goes UP FRONT: a master running another one refuses the
	 * join rather than assign an id and half-complete it */
	j.mode = C.cfg_mode;
	j.eager = C.cfg_eager;
	j.cfg_digest = config_digest();
	j.cfg2 = 1;
	j.cfg_digest2 = config_digest2();
	/* a proposal only: the master rejects it if taken (two identities may hash alike) */
	j.ident = C.self_ident;
	j.proposed = C.proposed_id;
	/* identity alone cannot tell a member re-joining from a second process claiming
	 * to be it; the incarnation can */
	j.incarn = C.self_incarn;
	/* the WAL posture, so a refusal can NAME it.  1 = no WAL,
	 * 2 = logs one; a build before the byte sends 41 and reads as unknown */
	j.wal = C.cfg_wal ? 2 : 1;
	j.epoch = pc_cluster_epoch();            /* what the fleet speaks */
	{
		size_t jn = clmemb_joinreq_write(msg, sizeof msg, M_JOIN_REQ, &j);

		if (to)
			clsend_seal(to, msg, jn);
		else {
			/* no target: the group, or every seed and known
			 * address; a seed that moved is re-resolved now */
			if (cl_unicast)
				clmesh_resolve_soon();
			ctl_send(msg, jn);
		}
	}
	C.join_last_ms = cl_now_ms();
	C.st.joins++;
}

/* the ALIVE's start kind: COLD lasts one sender holdoff past READY, enough for peers to arm the
 * backfill; ready_ms is stamped lazily on the cluster thread at the first beat after READY */
int self_start_kind(void)
{
	if (pc_recovered_records() > 0)
		return PC_START_RECOVERED;
	/* a node that pulled its bootstrap KNOWS it is complete; flags peers armed on our
	 * cold beat drop as stale at their next tick */
	if (clboot_done(&C.bt) &&
	        pc_node_state() >= PC_NST_READY)
		return PC_START_ESTABLISHED;
	if (!C.ready_ms) {
		if (pc_node_state() < PC_NST_READY)
			return PC_START_COLD;
		C.ready_ms = cl_now_ms();
	}
	return cl_now_ms() - C.ready_ms < BACKFILL_SENDER_HOLDOFF_MS
		? PC_START_COLD : PC_START_ESTABLISHED;
}

/* this node can mail (pc_cluster_set_can_mail, from the alert tick) */
int self_can_mail;

/* cfgsig/ncfgsig are defined with C, above: the members reply reads them too */
void pc_cluster_set_cfgsig(const struct pc_cfgsig *e, int n)
{
	if (n < 0)
		n = 0;
	if (n > PC_CFGSIG_MAX)
		n = PC_CFGSIG_MAX;
	memcpy(cfgsig, e, (size_t)n * sizeof cfgsig[0]);
	ncfgsig = n;
}

void pc_cluster_set_cfgsig_one(const struct pc_cfgsig *e)
{
	int i;

	for (i = 0; i < ncfgsig; i++)
		if (cfgsig[i].name_h == e->name_h && !strcmp(cfgsig[i].name, e->name)) {
			memcpy(cfgsig[i].val, e->val, sizeof cfgsig[i].val);
			__atomic_store_n(&cfgsig[i].val_h, e->val_h, __ATOMIC_RELEASE);
		}
}

int pc_cluster_cfgsig(const struct pc_cfgsig **e)
{
	*e = cfgsig;
	return ncfgsig;
}

/* PC_BUILD_REV's first 7 hex digits (git's shortest abbreviation, so every build has them) as a
 * word: 1, or 0 for a rev too short or not hex */
static int build_rev_word(uint32_t *w)
{
	const char *r = PC_BUILD_REV;
	uint32_t v = 0;
	int i;

	for (i = 0; i < 7; i++) {
		char c = r[i];

		if (c >= '0' && c <= '9')
			v = v << 4 | (uint32_t)(c - '0');
		else if (c >= 'a' && c <= 'f')
			v = v << 4 | (uint32_t)(c - 'a' + 10);
		else
			return 0;
	}
	*w = v;
	return 1;
}

/* this node's facts, after its settings, in @name/@val from @at; returns the new count */
int put_facts(uint32_t *name, uint32_t *val, int at, int cap, int features)
{
	if (at + PC_CL_NFACTS > cap)
		return at;
	name[at] = PC_FACT_VERSION;
	val[at++] = (uint32_t)PC_VERSION_TWEAK << 24 | (uint32_t)PC_VERSION_MAJOR << 16 |
		(uint32_t)PC_VERSION_MINOR << 8 | (uint32_t)PC_VERSION_PATCH;
	name[at] = PC_FACT_EPOCHS;
	val[at++] = (uint32_t)PC_CL_EPOCH_MIN << 8 | (uint32_t)pc_cluster_epoch_max();
	name[at] = PC_FACT_FEATURES;
	val[at++] = (uint32_t)features;
	name[at] = PC_FACT_UPGRADE;                    /* a cached word */
	val[at++] = pc_upg_fact();
	/* in a SPARE slot only (see PC_FACT_AUTOSCALE) */
	if (at < cap && (features & CLMEMB_FEAT_AUTOSCALE)) {
		name[at] = PC_FACT_AUTOSCALE;
		val[at++] = pc_store_autoscale_sig(NULL);
	}
	if (at < cap && build_rev_word(&val[at]))
		name[at++] = PC_FACT_REV;
	return at;
}

int self_features(void)
{
	int f = CLMEMB_FEAT_TYPES2 | CLMEMB_FEAT_HREAD |
		CLMEMB_FEAT_SLOCK | CLMEMB_FEAT_STAGE;

	/* a statement of its own: symlocktest and hashfwdtest build their
	 * old-member variants by editing the line above as text */
	if (!self_no_respmap)
		f |= CLMEMB_FEAT_RESPMAP;
	if (!self_no_holdq)
		f |= CLMEMB_FEAT_HOLDQ;
	if (!self_no_autoscale)
		f |= CLMEMB_FEAT_AUTOSCALE;

	if (__atomic_load_n(&self_can_mail, __ATOMIC_RELAXED))
		f |= CLMEMB_FEAT_MAILER;
	return f;
}

int pc_member_fact(const struct pc_member *m, uint32_t key, uint32_t *val)
{
	int k;

	for (k = 0; k < m->ncfg; k++)
		if (m->cfg_name[k] == key) {
			*val = m->cfg_val[k];
			return 1;
		}
	return 0;
}

void send_alive(void)
{
	unsigned char msg[CLMEMB_ALIVE_BUF];
	struct clmemb_alive a;
	size_t len;

	/* the durable point, every beat: the marks this frame announces are confirmed against it */
	pc_ack_synced(pc_wal_durable_seq(pc_rdb_safe_marker()));

	memset(&a, 0, sizeof a);
	a.node = C.node_id;
	a.free_mb = self_free_mb();
	a.total_mb = self_total_mb();
	a.live_kb = self_live_kb();
	/* what this node believes the collections ARE: a peer that disagrees is refused, not fed */
	a.mode = C.cfg_mode;
	a.eager = C.cfg_eager;
	a.cfg_digest = config_digest();
	a.cfg2 = 1;                        /* written behind the ext group */
	a.cfg_digest2 = config_digest2();
	a.client_port = C.cfg_client_port;
	/* identity, incarnation and all after them are additive tail fields: an older peer reads
	 * the prefix it knows and ignores the rest (clmemb's gates) */
	a.ident = C.self_ident;
	a.incarn = C.self_incarn;
	a.entries = self_entries() + self_entries_bias;
	/* the Lamport clock rides the heartbeat: every node folds in every other's at 1 Hz,
	 * so the fleet converges with no extra traffic */
	a.lamport = pc_lamport_now();
	a.nstate = pc_node_state();
	a.epoch = pc_cluster_epoch();
	a.sole_witness = rec_sole_witness();
	a.features = self_features();
	/* the ext group always goes, for the link; ACKS and marks only below */
	a.ext = 1;
	a.features32 = (uint32_t)a.features;
	pc_alerts_link_state(&a.link_pct, &a.link_level);
	/* the features word and this beat's slice of the marks */
	if (!self_no_acks && pc_ack_enabled()) {
		uint64_t o[CLMEMB_MARKS_MAX], m[CLMEMB_MARKS_MAX];
		uint32_t in[CLMEMB_MARKS_MAX];
		int i, ns;

		a.ext = 1;
		a.features32 = (uint32_t)a.features | CLMEMB_F32_ACKS;
		a.nmarks = pc_ack_slice(o, in, m, CLMEMB_MARKS_MAX, &ns);
		a.nspaces = ns;
		for (i = 0; i < a.nmarks; i++) {
			a.marks[i].oid = o[i];
			a.marks[i].incarn = in[i];
			a.marks[i].mark = self_freeze_marks ?
				freeze_mark(o[i], in[i], m[i]) : m[i];
		}
	}
	a.nreason = pc_node_reason();
	a.mem_tier = pcache_mem.tier;   /* the arena's ACTUAL tier; 0 = none */
	a.resp_port = C.cfg_resp_port;
	a.start_kind = self_start_kind();
	a.http_port = C.cfg_http_port;
	a.uptime_s = (uint32_t)pc_metrics_uptime();
	/* open clients ride the heartbeat, so the page sums the map
	 * and never fetches another node */
	a.cl_open = PC_RESP_READ(pc_clients_open);
	a.cl_resp = PC_RESP_READ(pc_resp_open);
	a.cl_bin = PC_RESP_READ(pc_nat_bin_open);
	a.cl_nresp = PC_RESP_READ(pc_nat_resp_open);
	{
		struct clmemb_col all[CLMEMB_COLS_MAX];
		static unsigned rot;                   /* a window a beat */
		int n, k;

		self_cols(all, &n, &a.ncols_total);
		for (k = 0; k < n && k < CLMEMB_COLS_BEAT; k++)
			a.cols[k] = all[n <= CLMEMB_COLS_BEAT ? k
				: (int)((rot * CLMEMB_COLS_BEAT + (unsigned)k) % (unsigned)n)];
		a.ncols = k;
		rot++;
	}
	a.ps_port = clps_rx_port();
	a.ps_interest = pc_pubsub_interest_version();
	{
		int k;

		a.ncfg = ncfgsig;
		for (k = 0; k < ncfgsig; k++) {
			a.cfg_name[k] = cfgsig[k].name_h;
			a.cfg_val[k] = cfgsig[k].val_h;
		}
		a.ncfg = put_facts(a.cfg_name, a.cfg_val, a.ncfg,
			CLMEMB_CFG_MAX, a.features);
	}
	/* S537: the beat's number, so each peer counts the ones it lost, and this node's loss list -
	 * clipped so the sealed frame stays inside max_datagram (a beat never takes the TCP lane) */
	{
		static uint32_t seq;
		int cap = cl_max_datagram() > 0 ? cl_max_datagram() : 1232, room;

		a.beat_seq = ++seq ? seq : ++seq;
		len = clmemb_alive_write(msg, sizeof msg, M_ALIVE, &a);
		room = ((int)cap - CLMEMB_SEALED_OVER - (int)len) / CLMEMB_LOSS_LEN;
		if (room > CLMEMB_LOSS_MAX)
			room = CLMEMB_LOSS_MAX;
		if (room > 0 && len) {
			a.nloss = cldeg_beat_list(a.loss, room, &a.loss_total);
			if (a.nloss)
				len = clmemb_alive_write(msg, sizeof msg, M_ALIVE, &a);
		} else {
			int t;

			a.nloss = cldeg_beat_list(a.loss, 0, &t);
			a.loss_total = t;
			if (t)
				len = clmemb_alive_write(msg, sizeof msg, M_ALIVE, &a);
		}
	}
	ctl_send(msg, len);
	C.st.hb_sent++;
	/* publish for the watchdog; a non-master's stale MASTER_ALIVE
	 * must not outlive the role, so clear it here */
	clwire_beat_store(&C.wr, CLWIRE_ALIVE, msg, len);
	if (C.role != PC_ROLE_MASTER)
		clwire_beat_store(&C.wr, CLWIRE_MALIVE, NULL, 0);
	clwire_mark_sent(&C.wr, cl_now_ms());
}

/* @to NULL: the fleet and the beat watchdog's copy; else that one address - a master
 * told of a joiner answers it inside the joiner's JOIN_WAIT_MS */
void send_master_alive_to(const pc_addr *to)
{
	unsigned char msg[CLMEMB_MALIVE_BUF];
	struct clmemb_malive m;
	size_t len;

	memset(&m, 0, sizeof m);
	m.node = C.node_id;
	m.members = clpeers_count_live(&C.pt, cl_now_ms()) + 1;
	m.member_digest = member_digest();
	m.free_mb = self_free_mb();
	m.total_mb = self_total_mb();
	m.live_kb = self_live_kb();
	/* MASTER_ALIVE admits peers too, so it carries the config identity, or a
	 * refused joiner still learns the master and the refusal is one-sided */
	m.mode = C.cfg_mode;
	m.eager = C.cfg_eager;
	m.cfg_digest = config_digest();
	m.cfg2 = 1;
	m.cfg_digest2 = config_digest2();
	/* the term rides the 1 Hz keepalive, not only the map: the split-brain cure reads
	 * this message.  Appended, so a peer that stops reading at 35 is unaffected */
	m.term = pc_term_current();
	m.epoch = pc_cluster_epoch();
	m.committed = pc_cluster_epoch();            /* the fleet's epoch */
	len = clmemb_malive_write(msg, sizeof msg, M_MASTER_ALIVE, &m);
	if (to) {
		clsend_seal(to, msg, len);
		return;
	}
	ctl_send(msg, len);
	clwire_beat_store(&C.wr, CLWIRE_MALIVE, msg, len);
}

void send_master_alive(void)
{
	send_master_alive_to(NULL);
}

/* peer-thread-only 1 Hz emitter for long duties (migration ack windows, the victim walk):
 * emission only, no membership decisions, so safe anywhere on the peer thread */
void beat_pump(void)
{
	prog(PC_PROG_PUMP);                /* a long duty, still moving */
	if (cl_now_ms() - clwire_sent_ms(&C.wr)
	        < 1000)
		return;
	if (C.role == PC_ROLE_MEMBER || C.role == PC_ROLE_MASTER)
		send_alive();
	if (C.role == PC_ROLE_MASTER)
		send_master_alive();
}

void send_goodbye(void)
{
	unsigned char msg[CLMEMB_GOODBYE_LEN];

	ctl_send(msg, clmemb_goodbye_write(msg, sizeof msg, M_GOODBYE,
		C.node_id, C.self_incarn));
}

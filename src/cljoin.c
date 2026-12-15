/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cljoin.c - joining: a node's join again, the master's id allocation, its answer to a join
 * request (assign, reject or wait), the member limit and the joiner's side of each answer.
 * Peer thread. */
#include <signal.h>
#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <sodium.h>

#include "compat/dprint.h"
#include "recover.h"
#include "cluster.h"
#include "cladmit.h"
#include "clboot.h"
#include "clcid.h"                   /* the cluster id */
#include "clepoch.h"                     /* the wire epoch */
#include "clfound.h"
#include "clmemb.h"                  /* the keepalive frame layouts */
#include "clmesh.h"                  /* discovery = unicast */
#include "clmsg.h"                  /* the datagram types */
#include "clpeers.h"
#include "clrefuse.h"                /* the peers refused at the door */
#include "clres.h"                   /* the id reservations */
#include "clsend.h"
#include "clwire.h"
#include "logrl.h"
#include "clstate.h"
#include "clalive.h"
#include "cldigest.h"
#include "clforeign.h"
#include "clident.h"
#include "clpeerg.h"
#include "clmaster.h"
#include "cljoin.h"

#define JOIN_HOLD_MS    5000   /* one JOIN_WAIT extends the joiner's deadline this
                                * much, per retry: a master dying mid-hold lets it lapse */

/* JOINING again through @to, with a fresh token and deadline */
void join_again(const pc_addr *to)
{
	C.role = PC_ROLE_JOINING;
	/* a joiner sends no ALIVE, so the watchdog would re-send these for ever:
	 * the old claim held members and joiners to a master that admits nobody */
	clwire_beat_store(&C.wr, CLWIRE_ALIVE, NULL, 0);
	clwire_beat_store(&C.wr, CLWIRE_MALIVE, NULL, 0);
	C.join_tok = 0;
	randombytes_buf(&C.join_tok, 8);
	C.join_deadline_ms = cl_now_ms() + JOIN_WAIT_MS;
	clfound_window_open(cl_now_ms());
	C.join_held = 0;
	send_join_req(to);
}

/* master: allocate the lowest unused node id (rejoiners keep theirs) */
static int id_taken(int id)
{
	int i;

	if (id == C.node_id)
		return 1;
	if (clres_holds(&reserved, id, cl_now_ms()))   /* held for a departed member */
		return 1;
	for (i = 0; i < C.pt.n_peers; i++)
		if (C.pt.peers[i].node == id)
			return 1;
	return 0;
}

/* honour the joiner's proposal (derived from its identity) when free: 1023 slots collide near 38
 * nodes, so the master arbitrates and two identities never share an id.  @preferred 0 = none */
int alloc_node_id(int preferred)
{
	int id;

	if (preferred > 0 && preferred <= PC_CL_NODE_MAX && !id_taken(preferred))
		return preferred;
	if (preferred > 0)
		LM_NOTICE("cluster: node id %d proposed but taken - "
			"assigning another\n", preferred);
	for (id = 1; id <= PC_CL_NODE_MAX; id++)
		if (!id_taken(id))
			return id;
	return 0;
}

static void send_assign(const pc_addr *to, uint64_t tok, int your_id)
{
	send_member_list(M_ASSIGN, to, tok, your_id);
	C.st.assigns++;
}

/* is this identity claimed by a member still ALIVE?  Liveness is the test, never the address:
 * a clone can come from any address, and a dead node's slot ages out to free the identity */
static int ident_claimed_live(const unsigned char *ident,
		unsigned int incarn, const pc_addr *from)
{
	long long now = cl_now_ms();
	int i;

	if (!memcmp(ident, pd_noident, 16))
		return 0;                      /* older joiner: nothing to check */
	if (!memcmp(ident, C.self_ident, 16) && !addr_eq(from, &C.self_addr))
		return 1;                      /* a clone of the master itself */
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		if (!__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) ||
		        !p->has_ident)
			continue;
		if (!clpeers_live(p, now))
			continue;              /* not up: the claim has lapsed */
		if (memcmp(ident, p->ident, 16))
			continue;
		/* a member re-joins on every mastership move, and refusing it deadlocks the fleet:
		 * same identity and incarnation (per process, unpersisted) = the same process */
		if (incarn && p->incarn == incarn)
			continue;
		return 1;
	}
	return 0;
}

static void send_join_rej(const pc_addr *to, uint64_t tok,
		int reason)
{
	unsigned char msg[CLMEMB_REJ_LEN];

	clsend_seal(to, msg,
		clmemb_rej_write(msg, sizeof msg, M_JOIN_REJ, tok, reason));
}

/* "your join is held": a duplicate is not condemned while the incumbent may just have died,
 * only once it heartbeats through a purge window; each held retry renews the joiner's patience */
static void send_join_wait(const pc_addr *to, uint64_t tok)
{
	unsigned char msg[CLMEMB_TOK_LEN];

	clsend_seal(to, msg,
		clmemb_tok_write(msg, sizeof msg, M_JOIN_WAIT, tok));
}

void handle_join_wait(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct clmemb_wait w;
	uint64_t tok;
	long long until;

	if (C.role != PC_ROLE_JOINING || !clmemb_wait_parse(pt, n, &tok, &w))
		return;
	if (tok != C.join_tok)
		return;                        /* not our join */
	if (w.reason == CLMEMB_WAIT_QUEUED || w.reason == CLMEMB_WAIT_ELECTING) {
		until = clfound_wait(&w, from, cl_now_ms());   /* the settle window restarts */
		if (until > C.join_deadline_ms)
			C.join_deadline_ms = until;
		return;
	}
	until = cl_now_ms() + JOIN_HOLD_MS;
	if (until > C.join_deadline_ms)
		C.join_deadline_ms = until;
	if (!C.join_held) {
		C.join_held = 1;
		LM_NOTICE("cluster: the master at %s is holding this join - an "
			"identity like ours is still counted live there.  "
			"Waiting for it to lapse, not founding; a refusal "
			"follows if it never does\n", pc_addr_str(from));
	}
}

/* a duplicate-identity refusal stops the daemon: a clone corrupts the cluster's shared state,
 * unlike a failed AUTH, which is quarantined and never fatal */

static int join_over_limit(const pc_addr *from, int *limit);
void handle_join_rej(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	uint64_t tok;
	int reason, have_reason;

	if (!clmemb_rej_parse(pt, n, &tok, &reason, &have_reason))
		return;
	/* a refusal answers a join only: a member or master must not shut down on a JOIN_REJ
	 * carrying its old token, which a holder of the secret could read off its JOIN_REQ */
	if (C.role != PC_ROLE_JOINING)
		return;
	if (tok != C.join_tok)
		return;
	if (have_reason && reason == PC_REJ_DUP_IDENT) {
		LM_ERR("cluster: the master at %s REFUSED this node - its "
			"identity %s is already held by a live member, so "
			"this daemon is a clone of one.  Shutting down: two "
			"nodes sharing an identity corrupt membership.  Fix: "
			"delete node-identity in the state directory (a fresh "
			"one is generated on the next start).\n",
			pc_addr_str(from), C.self_ident_hex);
	} else if (have_reason && reason == PC_REJ_FULL) {
		LM_ERR("cluster: the master at %s REFUSED this node - the fleet "
			"is at its member limit ([cluster] max_members, or the "
			"build's 256 peers).  Shutting down rather than founding "
			"a second cluster beside it.  Raise max_members on the "
			"fleet, or point this node at another group.\n",
			pc_addr_str(from));
	} else {
		LM_ERR("cluster: the master at %s refused this node "
			"(reason %d).  Shutting down.\n",
			pc_addr_str(from), reason);
	}
	/* the ordinary shutdown path: the main thread joins the workers and tears
	 * down, rather than this thread calling exit() under them */
	kill(getpid(), SIGTERM);
}

void handle_join_req(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct clmemb_joinreq jq;
	uint64_t tok;
	int proposed = 0;
	unsigned int j_incarn = 0;

	if (addr_eq(from, &C.self_addr) || !clmemb_joinreq_parse(pt, n, &jq))
		return;
	tok = jq.tok;
	if (jq.have & CLMEMB_J_PROP)
		proposed = jq.proposed;    /* derived from its identity */
	if (jq.have & CLMEMB_J_INCARN)
		j_incarn = jq.incarn;
	/* the wire epoch, before the config digest: a peer that means something else by
	 * these bytes cannot be reasoned with about collections; absent = 0, refused */
	if (!epoch_ok((jq.have & CLMEMB_J_EPOCH) ? jq.epoch : 0, from, "join")) {
		C.st.epoch_refused++;
		peer_forget(from);
		return;
	}
	if (jq.have & CLMEMB_J_CFG) {
		int have2 = (jq.have & CLMEMB_J_CFG2) != 0;
		uint64_t theirs = have2 ? jq.cfg_digest2 : jq.cfg_digest, ours;

		if (digest_differs(have2, jq.cfg_digest2, jq.cfg_digest, &ours) &&
		    C.cfg_authoritative) {
			/* refuse the JOIN itself - no id is assigned, so
			 * the node never becomes a member at all */
			shout_mismatch(from, jq.mode, jq.eager, theirs, ours,
				(jq.have & CLMEMB_J_WAL) ? jq.wal : 0);
			clrefuse_note(from, 0, theirs, ours, cl_now_ms());
			C.cfg_refused++;
			peer_forget(from);
			return;
		}
	}
	if (C.role == PC_ROLE_MASTER) {
		struct peer *p;
		int id, lim;

		if (cladmit_hold(pt, n, from, tok))   /* in turn, told its place meanwhile */
			return;
		/* a fleet at its ceiling refuses a joiner out loud: a joiner reads
		 * silence as "no master" and founds a second cluster */
		/* identity and incarnation live at another address: a replay or forgery,
		 * which answered would make a slot at its source and draw an ASSIGN there */
		if ((jq.have & CLMEMB_J_IDENT) &&
		    ident_elsewhere(jq.ident, j_incarn, from)) {
			C.st.sender_refused++;
			if (pc_logrl_ok(LRL_SENDER_JOIN, from))
				LM_NOTICE("cluster: refused a join from %s - its "
					"identity and incarnation are a live member's "
					"at another address\n", pc_addr_str(from));
			return;
		}
		if (join_over_limit(from, &lim) || !(p = peer_upsert(from))) {
			static long long said_ms;

			if (cl_now_ms() - said_ms > 10000) {
				said_ms = cl_now_ms();
				LM_WARN("cluster: REFUSING join from %s - the "
					"fleet is at its member limit (%d, this "
					"node included; [cluster] max_members)\n",
					pc_addr_str(from), lim);
			}
			send_join_rej(from, tok, PC_REJ_FULL);
			C.st.joins_rejected++;
			return;
		}
		if ((jq.have & CLMEMB_J_IDENT) &&
				ident_claimed_live(jq.ident, j_incarn, from)) {
			char hx[33];

			ident_hex(jq.ident, hx);
			if (!clpeers_dup_persisted(&C.pt, from, cl_now_ms())) {
				/* ambiguous: the predecessor may not have aged out; held,
				 * not ignored - silence makes a joiner found its own cluster */
				if (pc_logrl_ok(LRL_JOIN_HELD, from))
					LM_WARN("cluster: join from %s claims identity "
						"%s, still held by a live member - "
						"holding it to see whether that member is "
						"actually gone\n",
						pc_addr_str(from), hx);
				send_join_wait(from, tok);
				return;
			}
			if (pc_logrl_ok(LRL_JOIN_CLONE, from))
				LM_ERR("cluster: REFUSING join from %s - identity %s "
					"is held by a member that has kept "
					"heartbeating throughout.  A node that had "
					"died could not, so this daemon is a CLONE of "
					"it: its identity file was copied with the "
					"machine.  Delete node-identity in its state "
					"directory and restart it.\n",
					pc_addr_str(from), hx);
			send_join_rej(from, tok, PC_REJ_DUP_IDENT);
			C.st.joins_rejected++;
			return;
		}
		clpeers_dup_forget(&C.pt, from);
		id = p->node;
		if (id && (id == C.node_id || clpeers_id_elsewhere(&C.pt, id, from, cl_now_ms())))
			id = 0;                /* a merge left it two holders: this one gets another */
		if (!id) {
			/* a returning identity, or a replacement at its address, gets the
			 * reserved id back over its proposal, unless a live member holds it */
			const char *how = "";
			struct in_addr home;
			int rid;

			/* of two claimants to a lapsed identity, the one at its last home is the
			 * restart; the other is held, then refused as a duplicate */
			if ((jq.have & CLMEMB_J_IDENT) &&
			        clres_home(&reserved, jq.ident, cl_now_ms(), &home) &&
			        home.s_addr != from->in4.sin_addr.s_addr &&
			        clpeers_dup_seen_recent(&C.pt, &home, cl_now_ms())) {
				char hx[33], hs[24];

				ident_hex(jq.ident, hx);
				snprintf(hs, sizeof hs, "%s", inet_ntoa(home));
				if (pc_logrl_ok(LRL_JOIN_HOME, from))
					LM_WARN("cluster: join from %s claims identity %s "
						"whose last home, %s, is itself re-joining - "
						"holding this one; the copy at a new address "
						"waits for the original\n",
						pc_addr_str(from), hx, hs);
				send_join_wait(from, tok);
				return;
			}
			rid = clres_take(&reserved,
				(jq.have & CLMEMB_J_IDENT) ? jq.ident : NULL,
				&from->in4.sin_addr, from->in4.sin_port, cl_now_ms(), &how);

			if (rid && !id_taken(rid)) {
				id = rid;
				LM_NOTICE("cluster: %s returns as node %d (reserved, "
					"matched by %s)\n", pc_addr_str(from), id,
					how);
			}
		}
		if (!id)
			id = alloc_node_id(proposed);
		if (!id)
			return;
		/* a node joining serves nothing yet (S536): its slot may still say READY from before
		 * a crash or a goodbye, and published so it was asked while it started - askable
		 * again only on its own heartbeat saying READY */
		p->nstate = PC_NST_STARTING;
		peer_publish(p, id, p->free_mb, 0, 0, pd_noident, 0, 0, PC_START_UNKNOWN);
		send_assign(from, tok, id);
		return;
	}
	if (C.role == PC_ROLE_MEMBER)
		cladmit_electing(from, tok, C.master_seen_ms);   /* a fleet without a master */
	if (C.role == PC_ROLE_JOINING)
		clfound_note(from, jq.have & CLMEMB_J_IDENT ? jq.ident : NULL, cl_now_ms());
}

/* a member at last: RECOVERING for a bootstrap, or READY */
void joined_state(int members)
{
	if (C.st.resyncing) {              /* a copy under way: its pull reports ready */
		LM_NOTICE("cluster: joined as node %d (master is node %d, %d "
			"member(s)) - still copying the fleet's state\n", C.node_id,
			C.master_id, members);
		return;
	}
	/* the candidates come from heartbeats not all sent yet: picked on the tick, bounded */
	if (cl_will_bootstrap()) {
		pc_node_state_set(PC_NST_RECOVERING);
		clboot_arm(&C.bt, cl_now_ms());
		LM_NOTICE("cluster: joined as node %d (master is node %d, "
			"%d member(s)) holding nothing - pulling a bootstrap "
			"before reporting ready\n", C.node_id, C.master_id, members);
	} else if (C.reconcile_on && C.cfg_eager && !self_test_reconcile) {
		/* a survivor's copy may replace what it replayed: not served before the pass rules */
		pc_node_state_set(PC_NST_RECOVERING);
		C.decide_on = 1;
		C.decide_ms = cl_now_ms();
		LM_NOTICE("cluster: joined as node %d (master is node %d, %d member(s)) holding "
			"%ld replayed record(s) - RECOVERING until it knows whether a peer up "
			"through its absence holds the fleet's state\n", C.node_id, C.master_id,
			members, pc_recovered_records());
	} else {
		pc_node_state_set(PC_NST_READY);
		LM_NOTICE("cluster: joined as node %d (master is node %d, "
			"%d member(s))\n", C.node_id, C.master_id, members);
	}
}

void handle_assign(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct clmemb_assign as;
	struct clmemb_member mr;
	int i;

	if (!clmemb_assign_parse(pt, n, &as))
		return;
	/* an ASSIGN answers a join, so only a JOINING node takes one: a late duplicate,
	 * a rival master's or a replay would reset a member's ids and master address */
	if (C.role != PC_ROLE_JOINING) {
		cladmit_assign_part(pt, n, &as, from);   /* a later part of its own */
		return;
	}
	if (as.tok != C.join_tok)
		return;
	/* a master hands out 1..PC_CL_NODE_MAX (alloc_node_id); an id outside
	 * that is not an assignment it made - 0 reads as "no id" everywhere */
	if (as.your_id < 1 || as.your_id > PC_CL_NODE_MAX ||
	        as.master_id < 1 || as.master_id > PC_CL_NODE_MAX)
		return;
	/* the cluster this node now belongs to is the master's */
	if (rx_hdr)
		pc_cid_adopt(CLWIRE_HDR_CID(rx_hdr), cl_now_ms());
	C.node_id = as.your_id;
	C.st.node_id = C.node_id;
	C.master_id = as.master_id;
	C.master_addr = *from;
	C.master_seen_ms = cl_now_ms();
	/* clmemb_member_at bounds each record against the REAL length, so a
	 * count that overstates the frame stops at the last whole record */
	for (i = 0; i < as.count && clmemb_member_at(pt, n, i, &mr); i++) {
		pc_addr pa;
		struct peer *p;

		memset(&pa, 0, sizeof pa);
		pc_addr_from_v4(&pa, mr.addr.s_addr, ntohs(mr.port));
		if (addr_eq(&pa, &C.self_addr) || mr.node < 1 ||
		        mr.node > PC_CL_NODE_MAX)
			continue;
		if (cl_unicast)
			clmesh_heard(&pa, cl_now_ms(), 0);   /* the master's word */
		p = peer_upsert(&pa);
		if (p)
			peer_publish(p, mr.node, mr.free_mb,
				mr.total_mb, mr.live_kb,
				pd_noident, 0, 0, PC_START_UNKNOWN);
	}
	if (C.role != PC_ROLE_MEMBER) {
		struct clmemb_trailer t;

		C.role = PC_ROLE_MEMBER;
		if (clmemb_trailer_parse(pt, n, as.count, &t) && (t.flags & CLMEMB_ASSIGN_CONNECT)) {
			/* admitted, and every path to every member proved before it serves */
			pc_node_state_set(PC_NST_CONNECTING);
			cladmit_connect_begin(cl_now_ms(), as.tok);
			LM_NOTICE("cluster: admitted as node %d (master is node %d, %d member(s), part %d "
				"of %d) - CONNECTING: proving every link before it serves\n", C.node_id,
				C.master_id, as.count + 1, t.part + 1, t.parts);
		} else {
			joined_state(as.count + 1);
		}
	}
	/* the token is spent: a fresh random one (never 0, which a forged reply could
	 * carry) matches nothing until a yield makes this node join again */
	do
		randombytes_buf(&C.join_tok, sizeof C.join_tok);
	while (!C.join_tok);
	/* announced at once, not on the next beat: members take this node's pulls and
	 * forwards only once they hold its slot, which this ALIVE makes */
	send_alive();
}

static int pc_max_members;             /* 0 = PC_CL_MAXPEER + 1 */

void pc_cluster_set_max_members(int n)
{
	pc_max_members = n < 0 ? 0 : n > PC_CL_MAXPEER + 1 ? PC_CL_MAXPEER + 1 : n;
}

/* would a NEW member at @from pass the fleet's ceiling?  A peer already holding an id is
 * re-joining and never counts */
static int join_over_limit(const pc_addr *from, int *limit)
{
	int lim = pc_max_members ? pc_max_members : PC_CL_MAXPEER + 1;
	int i, n = 1;                          /* this node */

	*limit = lim;
	for (i = 0; i < C.pt.n_peers; i++) {
		if (!__atomic_load_n(&C.pt.peers[i].node, __ATOMIC_ACQUIRE))
			continue;
		if (addr_eq(&C.pt.peers[i].addr, from))
			return 0;                  /* already a member */
		n++;
	}
	return n >= lim;
}

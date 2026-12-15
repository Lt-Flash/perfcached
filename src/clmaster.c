/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clmaster.c - mastership: who a datagram is admitted from, an identity already claimed
 * elsewhere, the term claim, becoming master, yielding it and the handover to the synced
 * standby.  Peer thread. */
#include <stdint.h>
#include <string.h>

#include "compat/dprint.h"
#include "recover.h"
#include "cluster.h"
#include "cladmit.h"
#include "clboot.h"
#include "clcid.h"                   /* the cluster id */
#include "clcodec.h"                 /* the LE wire codec */
#include "clmsg.h"                  /* the datagram types */
#include "clpeers.h"
#include "clrefuse.h"                /* the peers refused at the door */
#include "clsend.h"
#include "clsync.h"
#include "clterm.h"
#include "clstate.h"
#include "clalive.h"
#include "clfigs.h"
#include "clforeign.h"
#include "cljoin.h"
#include "clpeerg.h"
#include "clpullsrv.h"
#include "clsweep.h"
#include "clmaster.h"

/* a handover the named member has not taken by then is given up */
#define HANDOVER_GIVEUP_MS   20000

/* @from is admitted: a member by id, or the master we follow.  A node refused at the doors must
 * not bind the fleet via a map's term; a new master's keepalive precedes its map and admits it */
int sender_admitted(const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);

	if (p && __atomic_load_n(&p->node, __ATOMIC_ACQUIRE))
		return 1;
	return C.master_id && addr_eq(from, &C.master_addr);
}

/* admission-gated types are re-sent (COL_SET) or member-only with a timeout as "no answer"; the
 * data plane needs only a known address, as a node restarted without state has no id yet */
static int sender_known(const pc_addr *from)
{
	return clpeers_by_addr(&C.pt, from) != NULL ||
		(C.master_id && addr_eq(from, &C.master_addr));
}

int sender_gate(int type, const pc_addr *from)
{
	/* the group loops this node's own delete back from its address, which no slot
	 * holds: let through only to be counted at the dispatch (tomb_own) */
	if (type == M_TOMBSTONE && addr_eq(from, &C.self_addr))
		return 1;
	switch (type) {
	case M_COL_SET:
	case M_HOLD_Q:
	case M_SWEEP_DIG:
	case M_MPROBE:
	case M_MPROBE_R:
		return sender_admitted(from);
	case M_CLSYNC_ACK:
		return C.backup_id &&
			clpeers_by_id_from(&C.pt, (unsigned)C.backup_id, from) != NULL;
	/* a lane ask may arrive before the peer's first ALIVE: a slot at the address (even
	 * a purged one's) or the master will do; a stranger could force a lane or draw UDP */
	case M_LANE_FORCE:
	case M_LANE_PROBE:
	case M_LANE_PROBE_R:
		return C.role == PC_ROLE_JOINING || sender_known(from);
	/* the data plane, from a known address: a stranger's PULL_REQ would send the
	 * value, many times its own size, to any address it named */
	case M_PULL_REQ:
	case M_FWD_OP:
	case M_FWD_JSON:
	case M_MIGRATE:
	case M_MIGRATE_MANY:
	case M_REPL_MANY:
	case M_TOMBSTONE:
	case M_PUBLISH:
	case M_DEMOTE:
	case M_ASKFILL:
	case M_TOMB_RPL:
	case M_TOMB_DONE:
		/* ... except on a joiner: restarted inside the purge window it knows nobody,
		 * yet the map still forwards its keys' writes to it; refused, each times out */
		return C.role == PC_ROLE_JOINING || sender_known(from);
	default:
		return 1;
	}
}

/* a live slot at another address holds this identity and incarnation: one process has one
 * address, so the frame is a replay or forgery (a restart or clone has a new incarnation) */
int ident_elsewhere(const unsigned char *ident, unsigned int incarn,
		const pc_addr *from)
{
	long long now = cl_now_ms();
	int i;

	if (!incarn || !memcmp(ident, pd_noident, 16))
		return 0;                      /* an older build: nothing to compare */
	if (incarn == C.self_incarn && !memcmp(ident, C.self_ident, 16))
		return !addr_eq(from, &C.self_addr);
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		if (!p->has_ident || p->incarn != incarn ||
		        !clpeers_live(p, now) || addr_eq(&p->addr, from))
			continue;
		if (!memcmp(ident, p->ident, 16))
			return 1;
	}
	return 0;
}

/* give up mastership and re-join through @to: the ONE demotion path, so none can forget the
 * join token or deadline and leave a node neither master nor member */
void yield_mastership(const pc_addr *to)
{
	prefer_clear();                        /* handed over, or moot */
	C.st.demotions++;
	cid_follow_foreign();
	join_again(to);
}

/* a master that yields to a beacon follows its sender at once, rather than name itself until the
 * winner's next beacon */
void yield_follow(const pc_addr *from, int their_id)
{
	yield_mastership(from);
	C.master_id = their_id;
	C.master_addr = *from;
	C.master_seen_ms = cl_now_ms();
}

/* claim a term above everything this node has SEEN, not its own last; persisted before returned,
 * so a master that dies cannot reissue it with other content.  0 while it cannot be stored */
int claim_term(void)
{
	uint32_t t = pc_term_claim();

	if (!t) {
		/* nowhere to write it: serve as master, but publish no map - a map
		 * under a term we cannot remember is one we could contradict */
		if (!claim_owed)
			LM_CRIT("cluster: could not persist a mastership term "
				"- serving as master WITHOUT publishing a "
				"cluster map until it can (check the state directory)\n");
		claim_owed = 1;
		return 0;
	}
	claim_owed = 0;
	{
		uint32_t owed_t = 0, owed_s = 0;
		int owed = pc_clsync_owed(&C.sync, &owed_t, &owed_s);

		/* a promoted standby starts from the identity history it was handed:
		 * without it every returning node looks NEW and is backfilled */
		if (C.held_valid) {
			C.hist = C.held_hist;
			LM_NOTICE("cluster: promoted holding the "
				"previous master's state - %u "
				"identities, map epoch (%u,%u)\n",
				C.hist.n, C.held_term, C.held_seq);
		} else {
			LM_WARN("cluster: promoted with NO synced "
				"state - every returning node will "
				"look new until this master has seen "
				"it once\n");
		}

		/* the staging machine issues under this term: a sequence carried
		 * over would be ordered against maps that no longer matter */
		pc_clsync_init(&C.sync, t, 0);

		/* acked but never published = COMMITTED: republished under the NEW
		 * term, since reissuing the old one would put two maps at one epoch */
		if (owed) {
			spread_note_placeable(&C.held_map);
			map_set(&C.held_map);
			C.map_valid = 1;
			LM_NOTICE("cluster: republishing a change the "
				"previous master committed but never "
				"broadcast (was %u,%u)\n",
				owed_t, owed_s);
		}
		LM_NOTICE("cluster: claimed mastership term %u\n", t);
	}
	return 1;
}

void become_master(int founded)
{
	static long long said_ms;
	uint32_t unsaved = pc_term_unpersisted();

	/* its claim's floor is not on disk: after a restart it could claim the term it follows */
	if (unsaved) {
		if (!said_ms || cl_now_ms() - said_ms >= 10000) {
			said_ms = cl_now_ms();
			LM_CRIT("cluster: not taking mastership - term %u, which this "
				"node follows, is not persisted (%s); retrying it every "
				"beat\n", unsaved, strerror(pc_term_store_errno()));
		}
		if (founded)
			C.join_deadline_ms = cl_now_ms() + 1000;  /* re-announcing meanwhile */
		return;
	}
	/* a master of this cluster it refuses is alive: taking mastership too splits the fleet in
	 * two serving halves (seen on prod), whatever the transport - wait for it, loudly */
	{
		char who[48];
		static long long split_said_ms;

		if (clrefuse_master_fresh(cl_now_ms(), CLREFUSE_FRESH_MS, who, sizeof who)) {
			if (!split_said_ms || cl_now_ms() - split_said_ms >= 10000) {
				split_said_ms = cl_now_ms();
				LM_CRIT("cluster: not taking mastership - %s is a master "
					"of this cluster that this node refuses (interchange "
					"config differs): a second master would split the "
					"fleet; make the configs agree\n", who);
			}
			if (founded)
				C.join_deadline_ms = cl_now_ms() + 1000;
			return;
		}
	}
	/* the term it claims is written by pc-maint before it is used: the caller comes back */
	if (!pc_term_claim_ready())
		return;
	/* found under the id this identity always proposes, so a whole-fleet restart
	 * keeps its ids; with no durable identity the proposal is 0 and the scan gives 1 */
	if (!C.node_id)
		C.node_id = alloc_node_id(C.proposed_id);
	if (!C.node_id)
		C.node_id = 1;
	/* a master with no cluster id founds one before its first map or keepalive (which
	 * carry it), unless it hears live members of one: then it founds into theirs */
	{
		unsigned char h[CLWIRE_CID_LEN];
		long long t, now = cl_now_ms();

		pthread_mutex_lock(&cid_heard_mx);
		memcpy(h, cid_heard, sizeof h);
		t = cid_heard_ms;
		pthread_mutex_unlock(&cid_heard_mx);
		if (t && now - t < CID_HEARD_FRESH_MS)
			pc_cid_adopt(h, now);
		pc_cid_mint(now);              /* no-op if it now has one */
	}
	C.role = PC_ROLE_MASTER;
	cladmit_master_begin(cl_now_ms());        /* the admission gate counts from here */
	/* founding or winning an election settles membership */
	if (founded && any_eager() && !self_entries() &&
	        pc_recovered_records() == 0 &&
	        !clboot_done(&C.bt) &&
	        clpeers_count_live(&C.pt, cl_now_ms()) > 0) {
		/* a founder with live peers (restarted before its death was noticed) holds
		 * nothing they hold: it pulls like a joiner before it serves */
		pc_node_state_set(PC_NST_RECOVERING);
		clboot_arm(&C.bt, cl_now_ms());
		LM_NOTICE("cluster: founding with %d live peer(s) while holding "
			"nothing - pulling a bootstrap before reporting ready\n",
			clpeers_count_live(&C.pt, cl_now_ms()));
	} else if (pc_node_state() == PC_NST_RECOVERING && C.bt.pick_ms &&
	           !clboot_done(&C.bt)) {
		/* elected mid-bootstrap: READY means complete, so boot_tick still decides */
		LM_NOTICE("cluster: taking mastership while its bootstrap pull is out - "
			"RECOVERING until it settles\n");
	} else if (!C.st.resyncing)        /* a copy under way: its pull reports ready */
		pc_node_state_set(PC_NST_READY);
	C.master_id = C.node_id;
	C.master_addr = C.self_addr;
	C.st.elections++;
	claim_owed = 0;
	(void)claim_term();
	LM_NOTICE("cluster: %s as node %d (%d live peer(s))\n",
		founded ? "founded the cluster - master" :
		"elected master", C.node_id, clpeers_count_live(&C.pt, cl_now_ms()));
	send_master_alive();
	/* stage the first map at once rather than waiting a tick - a fleet
	 * should not wait to learn who its master is */
	clmap_stage();
}

/* once the published map names the preferred standby (it acked the sync), tell it to promote;
 * this master steps down on its beacon */
void handover_tick(long long now)
{
	static long long sent_ms;
	int id = __atomic_load_n(&prefer_id, __ATOMIC_ACQUIRE);
	unsigned char m[M_HANDOVER_LEN];
	struct pc_wcur c;
	struct peer *p;

	if (!id || now - sent_ms < 1000)
		return;
	sent_ms = now;
	if (now - prefer_ms > HANDOVER_GIVEUP_MS || !(p = peer_by_node(id))) {
		LM_WARN("cluster: the handover to node %d did not happen in %d s "
			"- this node stays master\n", id, HANDOVER_GIVEUP_MS / 1000);
		prefer_clear();
		return;
	}
	if (!C.map_valid || C.map.backup_id != id) {
		clmap_stage();                 /* no-op while one is in flight */
		return;
	}
	pc_wcur_init(&c, m, sizeof m);
	pc_w8(&c, M_HANDOVER);
	pc_w32(&c, C.map.term);
	if (c.ok && clsend_seal(&p->addr, m, sizeof m) == 0)
		LM_NOTICE("cluster: handing mastership to node %d, the synced "
			"standby (term %u)\n", id, C.map.term);
}

/* a handover taken while become_master() waited for its term on disk: kept until it takes, the
 * map moves on, or the master's own give-up passes.  Dropping it left the promotion to the next
 * M_HANDOVER - under S537's loss, often none arrived before the 20 s give-up (degradedtest,
 * unicast: one heard, the master stayed) */
static uint32_t taken_term;
static pc_addr taken_from;
static long long taken_until_ms;

/* is this node the standby of the master's map at @term?  The broadcast map says so, or the
 * sync this node acked does: the master hands over once that map is published, but a lossy
 * master's broadcast of it can be lost while its sync got through (degradedtest, mcast: the
 * standby held the map naming it and refused every M_HANDOVER on an older broadcast one) - unless
 * a later broadcast at that term names another */
static int told_standby(uint32_t term)
{
	if (C.map_valid && C.map.term == term && C.map.backup_id == C.node_id)
		return 1;
	return C.held_valid && C.held_term == term && C.held_map.backup_id == C.node_id &&
		!(C.map_valid && C.map.term == term && C.map.seq > C.held_seq);
}

void handover_taken_tick(long long now)
{
	if (!taken_until_ms)
		return;
	if (now > taken_until_ms || C.role != PC_ROLE_MEMBER ||
	    !addr_eq(&taken_from, &C.master_addr) || !told_standby(taken_term)) {
		taken_until_ms = 0;
		return;
	}
	become_master(0);
	if (C.role == PC_ROLE_MASTER)
		taken_until_ms = 0;
}

void handle_handover(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct pc_rcur c;
	uint32_t term;

	if (n < M_HANDOVER_LEN || C.role != PC_ROLE_MEMBER ||
	    !addr_eq(from, &C.master_addr))
		return;
	pc_rcur_init(&c, pt, n);
	(void)pc_ru8(&c);
	term = pc_ru32(&c);
	if (!told_standby(term))
		return;                        /* not its standby, or a replay from an older map */
	LM_NOTICE("cluster: node %d hands mastership to this node, its standby\n",
		C.master_id);
	taken_term = term;
	taken_from = *from;
	taken_until_ms = cl_now_ms() + HANDOVER_GIVEUP_MS;
	handover_taken_tick(cl_now_ms());
}

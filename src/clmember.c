/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clmember.c - the membership core: a member's keepalive and the master's beacon taken, and the
 * beat's membership tick - failover, the election and its bounded deferral, the purge of silent
 * peers and this node's own lateness.  Peer thread. */
#include <stdint.h>
#include <string.h>

#include "compat/compat.h"             /* the Lamport clock */
#include "compat/dprint.h"
#include "ackstate.h"                /* the watermarks */
#include "cluster.h"
#include "cladmit.h"
#include "clcid.h"                   /* the cluster id */
#include "clepoch.h"                     /* the wire epoch */
#include "clfound.h"
#include "clinit.h"                  /* the node identity file format */
#include "clmemb.h"                  /* the keepalive frame layouts */
#include "clmsg.h"                  /* the datagram types */
#include "clpeers.h"
#include "clps.h"
#include "clrefuse.h"                /* the peers refused at the door */
#include "clres.h"                   /* the id reservations */
#include "clterm.h"
#include "cltomb.h"                  /* tombstones+acks */
#include "clddl.h"                   /* the collection DDL */
#include "clwire.h"
#include "logrl.h"
#include "clstate.h"
#include "clalive.h"
#include "clbulkio.h"
#include "cldigest.h"
#include "cleagercu.h"
#include "clfigs.h"
#include "clforeign.h"
#include "clhint.h"
#include "cljoin.h"
#include "cllane.h"
#include "clmaster.h"
#include "clmprobe.h"
#include "clpeerg.h"
#include "clrecwalk.h"
#include "clsweep.h"
#include "cldegr.h"                  /* S537 */
#include "clmember.h"

#define fnv1a64 clinit_fnv1a64

#define COL_RESYNC_BEATS 5   /* the created set re-announced this often */
#define MASTER_DEAD_MS  8000   /* 8 beats at 1 Hz: two stretched beats plus jitter
                                * must not promote; slower failover only delays the map */
#define CLMAP_PUB_MS    5000   /* map re-publication interval */

/* a member's election defers to a live higher address; since when,
 * and to which.  Cleared by a master beacon followed, and by promoting */
static long long elect_defer_ms;
static long long elect_warned_ms;     /* the deferral the bound already said it ran out */
static pc_addr elect_defer_to;

void handle_alive(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct clmemb_alive a;
	struct peer *p;

	if (addr_eq(from, &C.self_addr) || !clmemb_alive_parse(pt, n, &a))
		return;
	/* an ALIVE is the other door into a fleet (a member never re-sends JOIN_REQ): same rule */
	if (!epoch_ok((a.have & CLMEMB_A_EPOCH) ? a.epoch : 0, from, "keepalive")) {
		C.st.epoch_refused++;
		peer_forget(from);
		return;
	}
	C.st.hb_seen++;
	/* an ALIVE comes from a member or a master, and every one holds
	 * an id a master handed out; and its identity is at one address */
	if (a.node < 1 || a.node > PC_CL_NODE_MAX ||
	    ((a.have & CLMEMB_A_IDENT) && ident_elsewhere(a.ident, a.incarn, from))) {
		C.st.sender_refused++;
		if (pc_logrl_ok(LRL_SENDER_ALIVE, from))
			LM_NOTICE("cluster: refused a keepalive from %s as node %d - "
				"%s\n", pc_addr_str(from), a.node,
				a.node < 1 || a.node > PC_CL_NODE_MAX ?
				"an id no master hands out" :
				"its identity is live at another address");
		return;
	}
	/* an id live at another address is counted and logged, not refused: the halves
	 * of a split can each admit one under it, and refusing would hide that */
	{
		struct peer *q = clpeers_by_id_live(&C.pt, a.node, cl_now_ms());

		if (q && !addr_eq(&q->addr, from)) {
			C.st.id_collisions++;
			if (pc_logrl_ok(LRL_ID_COLLISION, from))
				LM_WARN("cluster: node %d is claimed by %s and by %s - two "
					"members under one id: the halves of a split each "
					"admitted a joiner, or a forgery\n", a.node,
					pc_addr_str(&q->addr), pc_addr_str(from));
		}
	}
	if (a.have & CLMEMB_A_CFG) {
		int have2 = (a.have & CLMEMB_A_CFG2) != 0;
		uint64_t ours;

		if (digest_differs(have2, a.cfg_digest2, a.cfg_digest, &ours) &&
		    C.cfg_authoritative) {
			/* differing collection config is not admitted, so the fleet splits visibly;
			 * only a node that declared [cluster] collections can enforce it */
			shout_mismatch(from, a.mode, a.eager, have2 ? a.cfg_digest2
				: a.cfg_digest, ours, 0);
			clrefuse_note(from, 0, have2 ? a.cfg_digest2 : a.cfg_digest,
				ours, cl_now_ms());
			C.cfg_refused++;
			peer_forget(from);
			return;
		}
	} else if (C.cfg_authoritative) {
		if (pc_logrl_ok(LRL_NO_DIGEST, from))
			LM_WARN("cluster: peer %s sends no config digest (older "
				"build) - its collection config CANNOT be checked\n",
				pc_addr_str(from));
	}
	/* a member that cannot speak the fleet's committed epoch is refused by name, before it is
	 * taken in: it joined before the commit, or an old build is back */
	if (a.have & CLMEMB_A_CFGSIG) {
		int k, e = pc_cluster_epoch();

		for (k = 0; k < a.ncfg && a.cfg_name[k] != PC_FACT_EPOCHS; k++)
			;
		if (k < a.ncfg && (e < (int)(a.cfg_val[k] >> 8 & 0xff) ||
		                   e > (int)(a.cfg_val[k] & 0xff))) {
			if (pc_logrl_ok(LRL_EPOCH_ALIVE, from))
				LM_ERR("cluster: REFUSING node %d (%s) - it speaks wire "
					"epochs %d..%d and the fleet is committed to %d; "
					"upgrade it\n", a.node, pc_addr_str(from),
					(int)(a.cfg_val[k] >> 8 & 0xff),
					(int)(a.cfg_val[k] & 0xff), e);
			C.st.epoch_refused++;
			peer_forget(from);
			return;
		}
	}
	/* this node's id at another address: two halves of a merge each handed it out.
	 * The higher identity re-joins for a new one; a master keeps its own */
	if (a.node == C.node_id && C.role == PC_ROLE_MEMBER && (addr_eq(from, &C.master_addr) ||
	    ((a.have & CLMEMB_A_IDENT) && memcmp(C.self_ident, a.ident, 16) > 0))) {
		LM_WARN("cluster: node %d is claimed by %s too - re-joining for an id "
			"of this node's own\n", a.node, pc_addr_str(from));
		join_again(&C.master_addr);
	}
	p = peer_upsert(from);
	if (p) {
		p->alive_ms = cl_now_ms();            /* before the publish, which may admit */
		peer_publish(p, a.node, a.free_mb,
			(a.have & CLMEMB_A_MEM) ? a.total_mb : 0,
			(a.have & CLMEMB_A_MEM) ? a.live_kb : 0,
			(a.have & CLMEMB_A_IDENT) ? a.ident : pd_noident,
			(a.have & CLMEMB_A_IDENT) ? a.incarn : 0,
			(a.have & CLMEMB_A_ENTRIES) ? a.entries : 0,
			(a.have & CLMEMB_A_STARTKIND) ? a.start_kind
				: PC_START_UNKNOWN);
		if (a.have & CLMEMB_A_LAMPORT)
			pc_lamport_observe(a.lamport);
		if (a.have & CLMEMB_A_CLIPORT)
			p->client_port = a.client_port;
		/* a peer that predates the field reads as READY - which
		 * is exactly how it behaves, since it has no state to be in */
		{
			int ns = (a.have & CLMEMB_A_STATE) ? a.nstate
				: PC_NST_READY;

			/* a RECOVERING member is silent on pulls, so lookups meanwhile learned
			 * only the other holder: forget them when it turns READY */
			if (ns == PC_NST_READY && p->nstate != PC_NST_READY)
				holders_forget(a.node, "is ready");
			/* its own word that it serves, or a new state: the green light that
			 * ends the mark an unanswered request left (S536) */
			if (ns == PC_NST_READY || ns != p->nstate)
				clpeers_mark_clear(p);
			/* it stopped serving (draining, healing, failed ...): nothing waits for it */
			if (clpeers_state_serves(p->nstate) && !clpeers_state_serves(ns))
				clpend_node_gone(cl_pend(), p->node, cl_now_ms());
			p->nstate = ns;
		}
		/* S537: its beat counted by number, its loss list kept */
		cldeg_heard(p, &a, cl_now_ms());
		/* an older build never sets the bit - reads as not */
		p->reconciling = rx_hdr &&
			(CLWIRE_HDR_FLAGS(rx_hdr) & CLWIRE_F_RECONCILING) != 0;
		/* a member that says it reconciles but not who its witnesses
		 * are is unknown (-1), so a restart waits for it */
		p->sole_witness = (a.have & CLMEMB_A_SOLEWIT)
			? a.sole_witness : -1;
		/* its marks belong to its incarnation; a keepalive without them (an older
		 * build) confirms nothing, so its marks are cleared */
		p->acks = (a.have & CLMEMB_A_FEAT32) &&
			(a.features32 & CLMEMB_F32_ACKS);
		if (a.have & CLMEMB_A_IDENT) {
			uint64_t mo = fnv1a64(a.ident, CLMEMB_IDENT_LEN);
			int i;

			int rs = pc_ack_fleet_member(mo, a.incarn);
			long long now = cl_now_ms(), was;

			/* silent for a purge or more and back with its incarnation:
			 * cut off, not restarted (a restart is the reconcile's case) */
			was = rs >= 0 ? pc_ack_fleet_heard(mo, now) : 0;
			if (rs == 0 && p->acks && C.cfg_eager && was &&
			    now - was >= PEER_PURGE_MS)
				acks_back_check(p, mo, was, now);
			if (rs >= 0) {
				if (!p->acks)
					pc_ack_fleet_clear(mo);
				else if (a.have & CLMEMB_A_MARKS) {
					for (i = 0; i < a.nmarks; i++)
						if (pc_ack_fleet_report(mo,
						        a.marks[i].oid,
						        a.marks[i].incarn,
						        a.marks[i].mark, now) == 1)
							C.st.acks_lowered++;
					pc_ack_fleet_beat(mo, (unsigned int)a.nspaces);
				}
			}
		}
		/* its settings; absent from older builds */
		p->ncfg = (a.have & CLMEMB_A_CFGSIG) ? a.ncfg : 0;
		if (p->ncfg) {
			memcpy(p->cfg_name, a.cfg_name,
				(size_t)p->ncfg * sizeof p->cfg_name[0]);
			memcpy(p->cfg_val, a.cfg_val,
				(size_t)p->ncfg * sizeof p->cfg_val[0]);
		}
		p->nreason = (a.have & CLMEMB_A_REASON) ? a.nreason : PC_NRE_NONE;
		p->mem_tier = (a.have & CLMEMB_A_TIER)
			? a.mem_tier : 0;                   /* 0 = not reported */
		p->resp_port = (a.have & CLMEMB_A_RESPPORT)
			? a.resp_port : 0;
		p->features = (a.have & CLMEMB_A_FEATURES)
			? (unsigned char)a.features : 0;
		p->http_port = (a.have & CLMEMB_A_HTTP) ? a.http_port : 0;
		p->boot_ms = (a.have & CLMEMB_A_HTTP)
			? p->last_seen_ms - (long long)a.uptime_s * 1000 : 0;
		p->cl_reported = !!(a.have & CLMEMB_A_CLIENTS);
		p->link_pct = (a.have & CLMEMB_A_LINK) ? (signed char)a.link_pct : -1;
		p->link_level = (a.have & CLMEMB_A_LINK) ? (unsigned char)a.link_level : 0;
		p->cl_open = p->cl_reported ? a.cl_open : 0;
		p->cl_resp = p->cl_reported ? a.cl_resp : 0;
		p->cl_bin = p->cl_reported ? a.cl_bin : 0;
		p->cl_nresp = p->cl_reported ? a.cl_nresp : 0;
		p->cols_reported = !!(a.have & CLMEMB_A_COLS);
		p->ncols_total = p->cols_reported ? (unsigned char)a.ncols_total : 0;
		if (p->cols_reported)
			cols_merge(p, a.cols, a.ncols, p->last_seen_ms);
		else
			p->ncols = 0;
		{
			/* its relay port and what it wants relayed -
			 * a new or withdrawn port starts unproven (clps) */
			uint16_t np = (a.have & CLMEMB_A_PSRELAY) ? (uint16_t)a.ps_port : 0;

			/* a withdrawn port is a peer's configuration, not an
			 * outage: say so, and do not report it as a fallback */
			if (clps_heard(p, np, (a.have & CLMEMB_A_PSRELAY) ?
			        a.ps_interest : 0, cl_now_ms()))
				LM_NOTICE("cluster: node %d no longer has a pub/sub "
					"relay port - relays to it use the cluster "
					"socket\n", p->node);
		}
		/* clients hear of a member once per membership; a restart under a new identity
		 * reuses the slot with no purge, so the id clients were told is retired first */
		{
			int now_id = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

			if (p->clients_told && now_id && p->told_node != now_id) {
				p->clients_told = 0;
				clients_membership("expelled", p, p->told_node);
			}
			if (!p->clients_told && p->client_port && now_id &&
			        p->nstate != PC_NST_CONNECTING) {   /* once it is ONLINE */
				p->clients_told = 1;
				p->told_node = now_id;
				p->told_state = p->nstate;
				clients_membership("joined", p, now_id);
			} else if (p->clients_told && p->told_state != p->nstate) {
				p->told_state = p->nstate;
				clients_membership("state", p, now_id);
			}
		}
	}
	if (C.role == PC_ROLE_MASTER)
		cladmit_alive(cl_now_ms());       /* one in flight arrived */
}

void handle_master_alive(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct clmemb_malive m;
	struct peer *p;
	int their_id, their_count;

	if (addr_eq(from, &C.self_addr) || !clmemb_malive_parse(pt, n, &m))
		return;
	/* a master holds an id a master handed out and counts 1..PC_CL_MAXPEER + 1:
	 * the count decides who yields, and a forged 0 or 65535 made a real one yield */
	if (m.node < 1 || m.node > PC_CL_NODE_MAX ||
	    m.members < 1 || m.members > PC_CL_MAXPEER + 1) {
		C.st.sender_refused++;
		if (pc_logrl_ok(LRL_SENDER_MRANGE, from))
			LM_NOTICE("cluster: refused a master keepalive from %s - node "
				"%d counting %d member(s) is out of range\n",
				pc_addr_str(from), m.node, m.members);
		return;
	}
	/* a master keepalive admits a peer on its own, so the epoch is checked here
	 * too, before the config digest: the coarser question first */
	if (!epoch_ok((m.have & CLMEMB_M_EPOCH) ? m.epoch : 0, from,
			"master keepalive")) {
		C.st.epoch_refused++;
		peer_forget(from);
		return;
	}
	/* a member adopts and persists the committed epoch the master beacons (it may be
	 * the next master); one this build cannot speak is a fleet it cannot stay in */
	/* only from the map's master, or a replayed old beacon rolls the epoch back; a
	 * new master beacons the epoch it adopted as a member, so nothing waits for its map */
	if ((m.have & CLMEMB_M_COMMIT) && m.committed != pc_cluster_epoch() &&
	    C.role != PC_ROLE_MASTER &&
	    (!C.map_valid || m.node == (int)C.map.master_id)) {
		if (m.committed >= PC_CL_EPOCH_MIN && m.committed <= pc_cluster_epoch_max()) {
			LM_NOTICE("cluster: wire epoch %d -> %d committed by node %d\n",
				pc_cluster_epoch(), m.committed, m.node);
			epoch_adopt(m.committed);
		} else {
			static long long said;

			if (cl_now_ms() - said > 60000) {
				said = cl_now_ms();
				LM_ERR("cluster: the master (node %d) committed the fleet "
					"to wire epoch %d, which this build does not speak "
					"(%d..%d) - this node must be upgraded; it keeps "
					"speaking %d and the fleet will refuse it\n", m.node,
					m.committed, PC_CL_EPOCH_MIN, pc_cluster_epoch_max(),
					pc_cluster_epoch());
			}
		}
	}
	if (m.have & CLMEMB_M_CFG) {
		int have2 = (m.have & CLMEMB_M_CFG2) != 0;
		uint64_t ours;

		if (digest_differs(have2, m.cfg_digest2, m.cfg_digest, &ours) &&
		    C.cfg_authoritative) {
			/* a master we disagree with is not our master */
			shout_mismatch(from, m.mode, m.eager, have2 ? m.cfg_digest2
				: m.cfg_digest, ours, 0);
			clrefuse_note(from, 1, have2 ? m.cfg_digest2 : m.cfg_digest,
				ours, cl_now_ms());
			C.cfg_refused++;
			peer_forget(from);
			return;
		}
	}
	their_id = m.node;
	their_count = m.members;
	/* a foreign master gets here only while this node is provisional (cid_admit): an
	 * established foreign cluster wins; a provisional one falls to the rules below */
	if (rx_hdr && C.role == PC_ROLE_MASTER) {
		unsigned char mine_c[16];

		if (clwire_cid(mine_c) == CLWIRE_CID_PROVISIONAL &&
		        memcmp(CLWIRE_HDR_CID(rx_hdr), mine_c, 16) != 0 &&
		        !(CLWIRE_HDR_FLAGS(rx_hdr) & CLWIRE_F_PROVISIONAL)) {
			char t[37];

			pc_cid_str(CLWIRE_HDR_CID(rx_hdr), t);
			LM_WARN("cluster: yielding to node %d - its cluster %s is "
				"established and ours was founded moments ago; "
				"re-joining\n", their_id, t);
			yield_follow(from, their_id);
			return;
		}
	}
	if (C.role == PC_ROLE_MASTER) {
		/* split-brain cure: rank (term, then address).  A member count is the claimant's own
		 * word; the only reach this node sees is its own peer table, the same for both sides */
		int mine = clpeers_count_live(&C.pt, cl_now_ms()) + 1;

		/* rule 3 first: a term is totally ordered and an address arbitrary;
		 * a beacon without a term falls to the address */
		if (m.have & CLMEMB_M_TERM) {
			uint32_t theirs_t = m.term;
			/* a promoted master's map is the last master's until its first
			 * is published: the term it claimed is what its beacon asserts */
			uint32_t mine_t = C.sync.term > C.map.term ?
				C.sync.term : C.map.term;

			/* rule 3 obeys any higher term, so an implausible one is refused first,
			 * with the beacon (counted in term_rejected, as the map's guard counts) */
			if (!pc_term_plausible(theirs_t)) {
				if (pc_term_rejected % 100 == 1)
					LM_WARN("cluster: ignoring node %d's "
						"beacon - term %u is implausible "
						"from our %u\n", their_id,
						theirs_t, pc_term_current());
				return;
			}
			/* seen, so a later claim is above it: it yields here before any map from
			 * the winner arrives, and must not promote at the term it yielded to */
			term_seen(theirs_t);
			if (pc_term_must_stepdown(1, mine_t, theirs_t)) {
				LM_WARN("cluster: stepping down - node %d holds "
					"term %u and we hold %u\n", their_id,
					theirs_t, mine_t);
				yield_follow(from, their_id);
				return;
			}
			/* a LOWER term never outranks us (clterm.h rule 1 on the keepalive);
			 * EQUAL terms fall through to the address: a total order */
			if (pc_term_cmp(mine_t, theirs_t) == PC_TERM_STALE)
				return;
		}
		if (addr_cmp(from, &C.self_addr) > 0) {
			LM_WARN("cluster: yielding mastership to node %d "
				"(the higher address; it says %d members, %d live "
				"here) - re-joining\n", their_id, their_count, mine);
			yield_follow(from, their_id);
		}
		return;
	}
	/* the keepalive is the authoritative master-identity signal */
	/* a member follows only its master or a node it knows by that id at that address,
	 * so a replayed beacon cannot move master_addr; a JOINING node follows any */
	if (C.role == PC_ROLE_MEMBER && !addr_eq(from, &C.master_addr) &&
	    !clpeers_by_id_from(&C.pt, (unsigned)their_id, from)) {
		C.st.sender_refused++;
		if (pc_logrl_ok(LRL_SENDER_MFOLLOW, from))
			LM_NOTICE("cluster: not following node %d at %s - this "
				"member follows node %d at %s, and knows no node %d "
				"there\n", their_id, pc_addr_str(from), C.master_id,
				pc_addr_str(&C.master_addr), their_id);
		return;
	}
	/* no beacon below the map's term is followed (clterm.h rule 1): the loser's
	 * last one would move a member's master for a beat */
	if (C.role == PC_ROLE_MEMBER && (m.have & CLMEMB_M_TERM) &&
	    pc_term_cmp(C.map.term, m.term) == PC_TERM_STALE) {
		C.st.sender_refused++;
		return;
	}
	/* the term of the master followed is seen, as its map's is - a
	 * member that must promote before its first map claims above it */
	if ((m.have & CLMEMB_M_TERM) && pc_term_plausible(m.term))
		term_seen(m.term);
	C.master_id = their_id;
	C.master_addr = *from;
	C.master_seen_ms = cl_now_ms();
	elect_defer_ms = 0;                    /* a master is followed */
	p = peer_upsert(from);
	if (p)
		peer_publish(p, their_id, m.free_mb,
			(m.have & CLMEMB_M_MEM) ? m.total_mb : 0,
			(m.have & CLMEMB_M_MEM) ? m.live_kb : 0,
			pd_noident, 0, 0, PC_START_UNKNOWN);
	if (C.role == PC_ROLE_MEMBER)
		cladmit_members_check(m.member_digest, from);
	if (C.role == PC_ROLE_JOINING) {
		cid_follow_foreign();
		send_join_req(from);           /* fast path: join the announcer */
	}
}

#define SELF_LATE_MS 2000
static long long self_late_until;
static unsigned long long self_late_n;

unsigned long long pc_cluster_self_late(void)
{
	return self_late_n;
}

void membership_tick(void)
{
	long long now = cl_now_ms();
	int i;

	/* the created set to every live peer: when first seen, then every COL_RESYNC_BEATS
	 * beats, behind the create's one fire-and-forget datagram; idempotent by generation */
	{
		static int col_beat;
		int resync = ++col_beat % COL_RESYNC_BEATS == 0;

		for (i = 0; i < C.pt.n_peers; i++)
			if (clpeers_live(&C.pt.peers[i], now) &&
			        (resync || !C.pt.peers[i].col_synced)) {
				C.pt.peers[i].col_synced = 1;
				col_sync_peer(&C.pt.peers[i]);
			}
	}

	pc_cid_tick(now);                      /* provisional -> established */
	{
		static uint32_t said;
		int r = pc_term_retry();
		uint32_t u = pc_term_unpersisted();

		if (r == 1)
			LM_NOTICE("cluster: mastership term %u persisted - this node may "
				"take mastership again\n", pc_term_current());
		else if (r < 0 && u && said != u) {
			said = u;
			LM_CRIT("cluster: could not persist mastership term %u (%s) - "
				"following it, but this node takes no mastership until "
				"it is on disk (check the state directory)\n", said,
				strerror(pc_term_store_errno()));
		}
	}
	eager_settle_tick(now);
	mesh_hint_tick(now);
	lane_retry_tick(now);

	/* after its OWN loop ran late (starved, a paused VM) a node holds purges and elections
	 * for as long as the stall (2 s at least): its peers' beats are still unread */
	{
		static long long last_tick;

		if (last_tick && now - last_tick > SELF_LATE_MS) {
			long long hold = now - last_tick;  /* > SELF_LATE_MS here */

			self_late_until = now + hold;
			self_late_n++;
			LM_NOTICE("cluster: this node's own loop ran %lld ms late - "
				"holding purges and elections for %lld ms while "
				"its peers' beats catch up\n", now - last_tick, hold);
		}
		last_tick = now;
	}

	/* purge silent peers */
	for (i = 0; i < C.pt.n_peers && now >= self_late_until; i++)
		if (C.pt.peers[i].node &&
		        now - C.pt.peers[i].last_seen_ms >= PEER_PURGE_MS &&
		        !lane_keeps(&C.pt.peers[i].addr,
		                now - C.pt.peers[i].last_seen_ms, now))
			peer_gone(&C.pt.peers[i], CLRES_GONE_SILENT);

	switch (C.role) {
	case PC_ROLE_JOINING:
		if (now >= C.join_deadline_ms && clfound_gate_blocks(now)) {
			/* a blank unicast node waits - re-announcing */
			C.join_deadline_ms = now + 1000;
			send_join_req(NULL);
		} else if (now >= C.join_deadline_ms && C.master_id &&
		           C.master_seen_ms && now - C.master_seen_ms < MASTER_DEAD_MS) {
			/* a master beacons: wait for its answer - founding beside it
			 * would take mastership back after a handover */
			C.join_deadline_ms = now + 1000;
			send_join_req(&C.master_addr);
		} else if (now >= C.join_deadline_ms) {
			long long at = clfound_settle_at(now);     /* lowest identity founds */

			if (now >= at)
				become_master(1);
			else
				C.join_deadline_ms = at;   /* re-announcing meanwhile, below */
		} else if (now - C.join_last_ms >= 1000) {
			send_join_req(NULL);       /* re-announce while waiting */
		}
		break;
	case PC_ROLE_MEMBER:
		send_alive();
		boot_tick(now);
		handover_taken_tick(now);
		if (C.role != PC_ROLE_MEMBER)
			break;                 /* it took the handover: a master from the next tick */
		if (now - C.master_seen_ms < MASTER_DEAD_MS)
			mprobe_first_ms = 0;          /* heard again */
		/* never admitted, so no candidate: an admitted member elects the next master, which
		 * checks this node again; with none left it waited for ever - a joiner again founds */
		if (pc_node_state() == PC_NST_CONNECTING &&
		        now - C.master_seen_ms >= MASTER_DEAD_MS && now >= self_late_until &&
		        (C.master_seen_ms == 0 ||
		         !lane_keeps(&C.master_addr, now - C.master_seen_ms, now)) &&
		        !admitted_peer_live(now)) {
			LM_NOTICE("cluster: master %d lost while this node was CONNECTING - "
				"joining again\n", C.master_id);
			C.master_id = 0;
			C.master_seen_ms = 0;
			join_again(NULL);
			break;
		}
		/* master_seen_ms 0 is the master's GOODBYE: elect at once, without asking the
		 * lane - a stopping master's lane is often still up, and now - 0 is no silence */
		if (now - C.master_seen_ms >= MASTER_DEAD_MS &&
		        now >= self_late_until &&
		        (C.master_seen_ms == 0 ||
		         !lane_keeps(&C.master_addr,
		                now - C.master_seen_ms, now)) &&
		        !mprobe_holds_election(now) &&
		        pc_node_state() != PC_NST_CONNECTING &&   /* not admitted yet */
		        (!cladmit_online_ms() || now - cladmit_online_ms() >= MASTER_DEAD_MS) &&
		        !self_no_promote) {                   /* a test flag */
			/* the highest live (ip,port) self-promotes; stickiness
			 * holds because a live master never reaches this path */
			int best = 1;
			struct peer *higher = NULL, *sb = NULL;

			/* the map's standby holds the synced state - a live
			 * one is the candidate, itself or the one deferred to */
			/* a CONNECTING one cannot promote (its own election waits for ONLINE): named
			 * in the map the moment it was admitted, deferring to it only ran out the bound */
			if (C.map_valid && C.map.backup_id && C.map.backup_id != C.node_id &&
			    (sb = peer_by_node(C.map.backup_id)) &&
			    (now - sb->last_seen_ms >= MASTER_DEAD_MS ||
			     sb->nstate == PC_NST_STALLED || sb->nstate == PC_NST_CONNECTING))
				sb = NULL;
			if (sb) {
				best = 0;
				higher = sb;
			} else if (!(C.map_valid && C.map.backup_id == C.node_id))
			for (i = 0; i < C.pt.n_peers; i++)
				if (C.pt.peers[i].node &&
				        now - C.pt.peers[i].last_seen_ms < MASTER_DEAD_MS &&
				        /* a STALLED peer is live (its watchdog beats) but not
				         * a candidate: deferring to it deferred for ever */
				        C.pt.peers[i].nstate != PC_NST_STALLED &&
				        C.pt.peers[i].nstate != PC_NST_CONNECTING &&
				        addr_cmp(&C.pt.peers[i].addr, &C.self_addr) > 0) {
					best = 0;
					higher = &C.pt.peers[i];
					break;
				}
			/* deferred longer than a probe hold plus a master's death to a higher
			 * address that never beacons: it is not electing, so this node promotes */
			if (!best && higher) {
				if (!elect_defer_ms ||
				        !addr_eq(&elect_defer_to, &higher->addr)) {
					elect_defer_ms = now;
					elect_defer_to = higher->addr;
				} else if (now - elect_defer_ms >=
				        MPROBE_HOLD_MS + MASTER_DEAD_MS) {
					/* once: the promotion may wait ticks for its term on disk */
					if (elect_warned_ms != elect_defer_ms)
						LM_WARN("cluster: node %d at %s, a higher address, "
							"has been live for %lld s without taking "
							"mastership - promoting instead\n",
							higher->node, pc_addr_str(&higher->addr),
							(now - elect_defer_ms) / 1000);
					elect_warned_ms = elect_defer_ms;
					best = 1;
				}
			}
			if (best) {
				/* it may come back for its term on disk: the bound stays run out */
				become_master(0);
				if (C.role == PC_ROLE_MASTER)
					elect_defer_ms = 0;
			} else
				C.master_seen_ms = now - MASTER_DEAD_MS + 1000;
				/* re-check in ~1s: the winner's MASTER_ALIVE
				 * arrives, or the live set shrank to us */
		}
		break;
	case PC_ROLE_MASTER:
		send_alive();
		send_master_alive();
		boot_tick(now);                /* a founder may be pulling */
		cladmit_tick(now);
		/* publish what the standby acked and drop what it left hanging; restage every few
		 * seconds so a missed map heals, and at once when membership moves */
		clmap_tick(now);
		handover_tick(now);
		if (now - C.map_pub_ms >= CLMAP_PUB_MS ||
		        clmap_membership_moved())
			clmap_stage();
		break;
	default:
		break;
	}
	/* liveness moves without a map, so the verdict is retaken every tick: a stale
	 * "usable" lets the two bases disagree and fork a re-write */
	clmap_recheck_usable();
	reconcile_tick();
	restart_witness_note();
	C.st.node_id = C.node_id;
	C.st.role = C.role;
	C.st.state = pc_node_state();
	C.st.map_valid = C.map_valid;
	C.st.map_term = C.map_valid ? C.map.term : 0;
	C.st.map_seq = C.map_valid ? C.map.seq : 0;
	C.st.map_nodes = C.map_valid ? C.map.nnodes : 0;
	C.st.map_master = C.map_valid ? C.map.master_id : 0;
	C.st.map_pub = C.map_pub_n;
	C.st.map_rx = C.map_rx_n;
	C.st.map_stale = C.map_stale_n;
	C.st.map_bad = C.map_bad_n;
	C.st.map_unadmitted = C.map_unadmitted_n;
	/* the published standby, not this node's own variable: a member has none and would report
	 * "no standby" for a cluster that has one */
	C.st.backup_id = C.map_valid ? C.map.backup_id : C.backup_id;
	/* the same test as /members' backup flag, so /stats cluster.role and /members agree */
	C.st.self_backup = C.map_valid && C.node_id && C.map.backup_id == (uint16_t)C.node_id;
	C.st.hist_n = C.hist.n;
	C.st.held_valid = C.held_valid;
	C.st.held_hist_n = C.held_hist.n;
	C.st.held_term = C.held_term;
	C.st.held_seq = C.held_seq;
	C.st.sync_sent = C.sync_sent_n;
	C.st.sync_rx = C.sync_rx_n;
	C.st.sync_ack = C.sync_ack_n;
	C.st.sync_bad = C.sync_bad_n;
	C.st.sync_timeouts = C.stage_timeout_n;
	C.st.map_usable = C.map_usable;
	C.st.place_map = C.place_map_n;
	C.st.place_hrw = C.place_hrw_n;
	C.st.master_id = C.role == PC_ROLE_MASTER ? C.node_id : C.master_id;
}

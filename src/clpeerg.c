/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clpeerg.c - the peer table's glue: a peer heard, published, gone or forgotten, this node's own
 * clients told, the member digest, the operator's handover preference and the fleet-wide feature
 * and acks gates.  Peer thread; the gates and the preference verb run on workers. */
#include <stdint.h>
#include <string.h>

#include "compat/dprint.h"
#include "compat/timer.h"
#include "ackstate.h"                /* the watermarks */
#include "daemon.h"
#include "proto.h"
#include "ptree.h"                   /* the membership push is a tree */
#include "cluster.h"
#include "clane.h"                   /* the frame lane */
#include "clloc.h"
#include "clmemb.h"                  /* the keepalive frame layouts */
#include "clpeers.h"
#include "clps.h"
#include "clres.h"                   /* the id reservations */
#include "clstate.h"
#include "clalive.h"
#include "clident.h"
#include "cldegr.h"                  /* S537: the verdict on this node */
#include "clpeerg.h"
#include "cladmit.h"                 /* the link checks */

/* may the fleet hold a record type needing @feat?  Only if every live member advertises it (an
 * older one keeps it as untyped bytes for good); 0 sets *@lacking; outside a cluster, always 1 */
_Static_assert(PC_FEAT_TYPES2 == CLMEMB_FEAT_TYPES2,
	"the verbs' feature bit and the ALIVE's must be the same bit");
_Static_assert(PC_FEAT_HREAD == CLMEMB_FEAT_HREAD,
	"the HREAD feature bit must match its wire bit");
_Static_assert(PC_FEAT_SLOCK == CLMEMB_FEAT_SLOCK,
	"the SLOCK feature bit must match its wire bit");
_Static_assert(PC_FEAT_RESPMAP == CLMEMB_FEAT_RESPMAP,
	"the RESPMAP feature bit must match its wire bit");
_Static_assert(PC_FEAT_AUTOSCALE == CLMEMB_FEAT_AUTOSCALE,
	"the AUTOSCALE feature bit must match its wire bit");

int pc_cluster_fleet_has(int feat, int *lacking)
{
	long long now = cl_now_ms();
	int i;

	if (lacking)
		*lacking = 0;
	if (!pc_cluster_enabled())
		return 1;
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!node || !clpeers_live(p, now))
			continue;
		if (!(p->features & feat)) {
			if (lacking)
				*lacking = node;
			return 0;
		}
	}
	return 1;
}

/* may an origin forget by the members' marks?  Only while every live member announces them - a
 * feature bit, so an older member blocks it by silence; 0 lists up to @max lacking in @lack */
int pc_cluster_acks_gate(int *lack, int max, int *nlack)
{
	long long now = cl_now_ms();
	int i, n = 0;

	if (!pc_cluster_enabled() || !pc_ack_enabled() || self_no_acks) {
		if (nlack)
			*nlack = 0;
		return 0;
	}
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!node || !clpeers_live(p, now) || p->acks)
			continue;
		if (n < max && lack)
			lack[n] = node;
		n++;
	}
	if (nlack)
		*nlack = n;
	return n == 0;
}

/* the start kind as a word, for members and the page */
const char *pc_start_kind_name(int kind)
{
	switch (kind) {
	case PC_START_COLD:        return "cold";
	case PC_START_RECOVERED:   return "recovered";
	case PC_START_ESTABLISHED: return "established";
	default:                   return "unknown";
	}
}

struct peer *peer_by_node(int node)
{
	return clpeers_by_id_live(&C.pt, node, cl_now_ms());
}

/* the member named to take over (master_prefer), 0 = none; held by this
 * master until it hands over, gives up, or the node goes */
int prefer_id;
long long prefer_ms;

void prefer_clear(void)
{
	__atomic_store_n(&prefer_id, 0, __ATOMIC_RELAXED);
}

const char *pc_cluster_master_prefer(int node)
{
	struct peer *p;

	if (!C.enabled)
		return "this node is not clustered";
	if (C.role != PC_ROLE_MASTER)
		return "ask the master - only it hands mastership over";
	if (node && (node == C.node_id || !(p = peer_by_node(node)) ||
	        p->nstate == PC_NST_STALLED))
		return "not a live, unstalled member other than the master";
	prefer_ms = cl_now_ms();
	__atomic_store_n(&prefer_id, node, __ATOMIC_RELEASE);
	if (node)
		LM_NOTICE("cluster: the operator hands mastership to node %d\n", node);
	else
		LM_NOTICE("cluster: the operator cancels the handover\n");
	return NULL;
}

/* not a node state: what clients are told of a member that may not be asked (S536 rule 7) */
#define CLIENT_ST_UNAVAILABLE 100
/* not a node state either: a READY member the fleet's verdict finds DEGRADED (S537) - routable,
 * preferred last by clients that have a choice */
#define CLIENT_ST_DEGRADED    101

/* the word clients are told for a READY peer: degraded while the verdict holds */
static int client_word(const struct peer *p)
{
	return p->deg_verdict && p->nstate == PC_NST_READY ? CLIENT_ST_DEGRADED : p->nstate;
}

/* tell this node's OWN clients a member joined or left; "members" lets a client check its next
 * member list.  A ptree map in a NOTIFY frame, keys in the JSON line's order. */
static void clients_tell(const char *event, const pc_addr *addr, int port, int node,
		const unsigned char *ident, int state)
{
	unsigned char buf[256];
	char hx[33];
	struct pc_tw w;
	int members = clpeers_count_live(&C.pt, cl_now_ms()) + 1;

	if (ident)
		ident_hex(ident, hx);
	else
		hx[0] = 0;
	pc_tw_init(&w, buf, sizeof buf);
	pc_tw_map(&w);
	pc_tw_key(&w, "notify");
	pc_tw_str(&w, "membership");
	pc_tw_key(&w, "event");
	pc_tw_str(&w, event);
	pc_tw_key(&w, "addr");
	pc_tw_str(&w, pc_addr_str(addr));
	pc_tw_key(&w, "port");
	pc_tw_i64(&w, port);
	pc_tw_key(&w, "node");
	pc_tw_i64(&w, node);
	pc_tw_key(&w, "identity");
	pc_tw_str(&w, hx);
	pc_tw_key(&w, "members");
	pc_tw_i64(&w, members);
	pc_tw_key(&w, "state");
	pc_tw_str(&w, state == CLIENT_ST_UNAVAILABLE ? "unavailable"
		: state == CLIENT_ST_DEGRADED ? "degraded" : pc_node_state_name(state));
	pc_tw_end(&w);
	if (pc_tw_done(&w) == 0) {
		pc_clients_notify((const char *)w.b, w.n);
		LM_INFO("cluster: telling this node's clients that node %d %s "
			"(%s:%d, %d member(s) now)\n", node, event,
			pc_addr_str(addr), port, members);
	}
}

void clients_membership(const char *event, struct peer *p, int node)
{
	clients_tell(event, &p->addr, p->client_port, node,
		p->has_ident ? p->ident : NULL, client_word(p));
	p->told_deg = (unsigned char)(client_word(p) == CLIENT_ST_DEGRADED);
}

/* a client linked to this node hears no peer report this node's state: tell it ourselves,
 * each beat, rather than leave it to its refresh */
void self_state_tick(void)
{
	int st = pc_node_state();

	/* S537: the verdict on this node is told to its own clients as well */
	if (st == PC_NST_READY && cldeg_self_degraded())
		st = CLIENT_ST_DEGRADED;
	if (st == C.told_self_state || !C.cfg_client_port || !C.node_id)
		return;
	C.told_self_state = st;
	clients_tell("state", &C.self_addr, C.cfg_client_port, C.node_id, C.self_ident, st);
}

/* S536 rule 7: a peer in a serving state that may not be asked - its heartbeats stopped, or it
 * left a request unanswered - is told to this node's clients as "unavailable", so a client fails
 * its keys without sending; its real state is told again the moment that ends */
static void unavail_tick(long long now)
{
	int i;

	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);
		int un = node && clpeers_live(p, now) &&
			clpeers_state_serves(p->nstate) && clpeers_unavailable(p, now);

		if (un && !p->unavail_since_ms) {
			p->unavail_since_ms = now;
			LM_NOTICE("cluster: node %d (%s) is not answering (%s) - requests "
				"no longer go to it or wait for it\n", node,
				pc_addr_str(&p->addr), clpeers_suspect(p, now)
				? "its heartbeats stopped" : "it left a request unanswered");
		} else if (!un && p->unavail_since_ms) {
			if (node)
				LM_NOTICE("cluster: node %d (%s) answers again after %lld ms\n",
					node, pc_addr_str(&p->addr), now - p->unavail_since_ms);
			p->unavail_since_ms = 0;
		}
		if (p->clients_told && un != p->told_unavail) {
			p->told_unavail = (unsigned char)un;
			p->told_deg = (unsigned char)(client_word(p) == CLIENT_ST_DEGRADED);
			clients_tell("state", &p->addr, p->client_port, p->told_node,
				p->has_ident ? p->ident : NULL,
				un ? CLIENT_ST_UNAVAILABLE : client_word(p));
		} else if (p->clients_told && !un &&
		           p->told_deg != (client_word(p) == CLIENT_ST_DEGRADED)) {
			/* S537: the verdict reached, or cleared - its word, or the real one */
			p->told_deg = (unsigned char)(client_word(p) == CLIENT_ST_DEGRADED);
			clients_tell("state", &p->addr, p->client_port, p->told_node,
				p->has_ident ? p->ident : NULL, client_word(p));
		}
	}
}

/* A READY node is the peers' green light: their mark on it ends with its ALIVE, so that ALIVE
 * leaves now, not on the next beat - nor its clients' state push.  Any other change goes the
 * same way, as a fresh state is news too */
void loop_tick(long long now)
{
	static int said = -1;
	int st = pc_node_state();

	cladmit_link_tick(now);            /* every 500 ms while a link check runs */
	unavail_tick(now);
	if (st == said)
		return;
	if (said >= 0 && C.node_id &&
	        (C.role == PC_ROLE_MEMBER || C.role == PC_ROLE_MASTER)) {
		send_alive();
		self_state_tick();
		C.st.state_told_now++;
	}
	said = st;
}

/* a member left this node's view (purged, goodbye or forgotten): reserve its id, tell the
 * clients, clear the slot */
void peer_gone(struct peer *p, int why)
{
	long long now = cl_now_ms();
	int silent_s = (int)((now - p->last_seen_ms) / 1000);

	/* a departed peer's forced lane goes: whatever returns at that address starts on UDP,
	 * and the detector forces it again if UDP really is blocked */
	if (clane_forced(&p->addr))
		clane_force(&p->addr, 0);
	if (p->node && p->node == __atomic_load_n(&prefer_id, __ATOMIC_RELAXED))
		prefer_clear();                /* it left before the handover */

	if (p->clients_told) {
		p->clients_told = 0;
		clients_membership("expelled", p, p->told_node);
	}
	/* logged here, not in clres, and before the store below clears p->node */
	if (clres_note(&reserved, p->node, p->addr.in4.sin_addr,
			p->addr.in4.sin_port, p->ident, p->has_ident, now,
			RESERVE_MS)) {
		clres_why(&reserved, p->node, why, silent_s);
		if (why == CLRES_GONE_SILENT)
			LM_WARN("cluster: node %d (%s) went silent %d s ago and "
				"was purged - its id is reserved for it for "
				"%lld s\n", p->node, pc_addr_str(&p->addr),
				silent_s, RESERVE_MS / 1000);
		else if (why == CLRES_GONE_FORGOTTEN)
			LM_NOTICE("cluster: node %d (%s) was dropped (refused) - "
				"its id is reserved for it for %lld s\n", p->node,
				pc_addr_str(&p->addr), RESERVE_MS / 1000);
		else
			LM_NOTICE("cluster: node %d (%s) said goodbye - its id is "
				"reserved for it for %lld s\n", p->node,
				pc_addr_str(&p->addr), RESERVE_MS / 1000);
	}
	/* S536: nothing waits for it any more - its goodbye or its purge answers for it */
	clpend_node_gone(cl_pend(), p->node, now);
	/* and it serves nothing until its own heartbeat says READY again: a stopping node says
	 * DRAINING in the same breath as its goodbye, so the slot still read READY - and a rejoin
	 * at this address, which reuses the slot, made it askable while it was still starting */
	p->nstate = PC_NST_STARTING;
	/* stamp BEFORE clearing the id - the spread grace reads this
	 * to keep the departed node's placement slots for a while longer */
	p->gone_ms = cl_now_ms();
	clps_forget(p);                        /* the slot may be reused */
	__atomic_store_n(&p->node, 0, __ATOMIC_RELEASE);
	shard_note_change();
}

/* drop a peer we refuse to federate with (config mismatch): like GOODBYE, the slot stays and
 * node goes to 0, which every read path treats as "not a member" */
void peer_forget(const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);

	if (p && __atomic_load_n(&p->node, __ATOMIC_ACQUIRE))
		peer_gone(p, CLRES_GONE_FORGOTTEN);
}

struct peer *peer_upsert(const pc_addr *addr)
{
	struct peer *p;
	int created;

	p = clpeers_upsert(&C.pt, addr, cl_now_ms(), &created);
	if (created)
		shard_note_change();
	return p;
}

/* a returning member may hold copies of keys remembered at another holder (a fork); a fork heals
 * only when one lookup gets two answers, and a remembered holder is asked alone: forget them */
void holders_forget(int node, const char *why)
{
	unsigned long n = clloc_forget_holders(&C.lc);

	if (n)
		LM_NOTICE("cluster: node %d %s - forgot %lu remembered "
			"holder(s): the next read of each asks every member\n",
			node, why, n);
}

void peer_publish(struct peer *p, int node, unsigned int free_mb,
		unsigned int total_mb, unsigned int live_kb,
		const unsigned char *ident, unsigned int incarn,
		unsigned int entries, int start)
{
	int fresh, known = 0;

	p->free_mb = free_mb;
	if (total_mb) {
		p->total_mb = total_mb;
		p->live_kb = live_kb;
	}
	/* a silence over 3 s may have swallowed a delete broadcast: note where it began for the
	 * catch-up replay - here, as a short cut can fall between two sweep ticks */
	{
		long long nowh = cl_now_ms();

		if (p->last_seen_ms && nowh - p->last_seen_ms > 3000) {
			unsigned int from = (unsigned int)(p->last_seen_ms / 1000);

			holders_forget(node, "is back from a silence");

			from = from > 2 ? from - 2 : 0;
			if (!p->tomb_gap_from || from < p->tomb_gap_from)
				p->tomb_gap_from = from ? from : 1;
			/* under spread a silence is a repair event: pushes during it are lost,
			 * and a cut inside the slot grace never changes the holder set */
			if (pc_cluster_replicas()) {
				memset(p->setrepair, 1, sizeof p->setrepair);
				memset(p->repl_cursor, 0, sizeof p->repl_cursor);
				C.px.spread_gap_repaired++;
				LM_NOTICE("cluster: node %d is back after %lld s "
					"of silence - re-placing what this node "
					"shares with it\n", node,
					(nowh - p->last_seen_ms) / 1000);
			}
		}
	}
	p->last_seen_ms = cl_now_ms();

	/* the incarnation (new each start) tells a restart; entries and start kind come ONLY with
	 * its own ALIVE: JOIN, ASSIGN and MASTER_ALIVE callers know neither, so write neither */
	if (incarn) {
		p->entries = entries;          /* state, not a timer */
		p->start_kind = (unsigned char)start;
		fresh = !p->has_ident || p->incarn != incarn ||
			memcmp(p->ident, ident, 16) != 0;
		known = p->has_ident;
		p->has_ident = 1;
		memcpy(p->ident, ident, 16);
		p->incarn = incarn;
	} else {
		/* an older build reports neither: fall back to the id */
		fresh = __atomic_load_n(&p->node, __ATOMIC_RELAXED) != node;
	}
	if (fresh) {
		/* assume its memory is gone: reset mark AND cursor, or the resumed cycle
		 * skips the head of the table */
		memset(p->repl_mark, 0, sizeof p->repl_mark);
		memset(p->repl_cursor, 0, sizeof p->repl_cursor);
		memset(p->repl_dirty, 0, sizeof p->repl_dirty);
		memset(p->repl_bfcycle, 0, sizeof p->repl_bfcycle);
		memset(p->askfill, 0, sizeof p->askfill);
		memset(p->dsync, 0, sizeof p->dsync);
		memset(p->dsync_stall, 0, sizeof p->dsync_stall);
		memset(p->dsync_prev, 0, sizeof p->dsync_prev);
		/* the sweep sends only AUTHORED records (copies would echo), so an empty node needs
		 * a ONE-SHOT pass that includes copies, bounded to one clean cycle */
		/* armed by the start kind it reports (PC_START_*), never its count; COLD arms only
		 * on a restart this node witnessed or once this node is past its own cold window */
		if (incarn && ((start == PC_START_COLD &&
		        (known || self_start_kind() != PC_START_COLD)) ||
		        (start == PC_START_UNKNOWN && !entries))) {
			memset(p->backfill, 1, sizeof p->backfill);
			p->fresh_ms = p->last_seen_ms;
			p->cold_fresh = 1;
			/* under spread a cold member is a repair event: one sender holds only K
			 * of P, and a bounce inside the slot grace never arms setrepair */
			if (pc_cluster_replicas()) {
				memset(p->setrepair, 1, sizeof p->setrepair);
				memset(p->repl_cursor, 0, sizeof p->repl_cursor);
			}
			LM_NOTICE("cluster: node %d started cold (%u records) - "
				"backfilling it%s\n", node, entries,
				pc_cluster_replicas()
				? ", and re-placing its share from every holder"
				: "");
		} else if (incarn && start == PC_START_RECOVERED &&
		        pc_cluster_replicas()) {
			/* under spread a recovered member is a repair event too: its copies are
			 * off the WAL, so one overwritten after its snapshot comes back old */
			memset(p->setrepair, 1, sizeof p->setrepair);
			memset(p->repl_cursor, 0, sizeof p->repl_cursor);
			LM_NOTICE("cluster: node %d restarted holding %u recovered "
				"records - re-placing its share from every holder "
				"(its copies came from a snapshot and may be older)\n",
				node, entries);
		} else if (incarn && start == PC_START_RECOVERED) {
			/* its sweeps from mark 0 carry only what live peers authored: the copies
			 * it lacks or holds older come by the diff, slot by slot */
			memset(p->dsync, 1, sizeof p->dsync);
			C.px.dsync_armed++;
			LM_NOTICE("cluster: node %d restarted holding %u records "
				"recovered from its WAL - diffing it (the slots that "
				"differ, copies included)\n", node, entries);
		}
		else if (incarn && start == PC_START_UNKNOWN)
			LM_NOTICE("cluster: node %d (older build) restarted holding "
				"%u records - NOT backfilling (judged by its count: a "
				"recovered node needs a diff)\n", node, entries);
	}
	/* a cold peer now ESTABLISHED (pulled, or the push finished it) no longer needs the resync
	 * from mark zero: the pull carried it, and later writes went by the write-path push */
	if (incarn && start == PC_START_ESTABLISHED && p->cold_fresh) {
		int c;

		p->cold_fresh = 0;
		for (c = 0; c < PC_MAX_COLLECTIONS; c++) {
			p->repl_mark[c] = get_ticks();
			p->repl_cursor[c] = 0;
			p->repl_dirty[c] = 0;
		}
	}
	{
		int was = __atomic_load_n(&p->node, __ATOMIC_RELAXED);

		__atomic_store_n(&p->node, node, __ATOMIC_RELEASE);
		/* only a REAL change re-arms the reshard grace: this runs every heartbeat, and an
		 * always-on grace makes every owner's miss broadcast instead of authoritative */
		if (fresh || was != node)
			shard_note_change();
	}
}

/* order-independent membership digest over (node,ip): FNV-1a constants fed a word at a time, so
 * NOT FNV-1a - it need only be fleet-stable, and reshaping it would change the wire */
uint64_t member_digest(void)
{
	uint64_t d = 0;
	long long now = cl_now_ms();
	int i;

	for (i = 0; i < C.pt.n_peers; i++) {
		uint64_t h = FNV1A64_BASIS;

		if (!clpeers_live(&C.pt.peers[i], now))
			continue;
		h = (h ^ (uint32_t)C.pt.peers[i].node) * FNV1A64_PRIME;
		h = (h ^ C.pt.peers[i].addr.in4.sin_addr.s_addr) * FNV1A64_PRIME;
		d ^= h;
	}
	{
		uint64_t h = FNV1A64_BASIS;

		h = (h ^ (uint32_t)C.node_id) * FNV1A64_PRIME;
		h = (h ^ C.self_addr.in4.sin_addr.s_addr) * FNV1A64_PRIME;
		d ^= h;
	}
	return d;
}

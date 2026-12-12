/* clpeergtest.c - the peer table's glue (clpeerg.c) on the real clpeers and clres: the feature
 * and acks gates, the handover preference, a peer gone (reserved, told, cleared), a peer
 * published (what a restart arms by its start kind, a silence's gap) and the member digest. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/compat.h"
#include "compat/dprint.h"
#include "ackstate.h"
#include "daemon.h"
#include "fnv1a.h"
#include "ptree.h"
#include "cluster.h"
#include "clane.h"
#include "clloc.h"
#include "clmemb.h"
#include "clpeers.h"
#include "clps.h"
#include "clres.h"
#include "clstate.h"
#include "clalive.h"
#include "clident.h"
#include "clpeerg.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

extern int prefer_id;

/* ---- the stubs: the clock, the gates' inputs, the lane, the clients' notify ---- */
struct cl_state cl_C;
struct clres reserved;
int self_no_acks;
int compat_log_level = L_NOTICE;

static long long now = 600000000;
static int enabled = 1, acks_on = 1, replicas, self_kind = PC_START_ESTABLISHED, node_st;
static int notes, forgets, ps_forgets, forced, unforced, notifies;
static unsigned int ticks = 4321;
static char notified[512];

long long cl_now_ms(void) { return now; }
unsigned int compat_ticks(void) { return ticks; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
int pc_cluster_enabled(void) { return enabled; }
int pc_ack_enabled(void) { return acks_on; }
int pc_cluster_replicas(void) { return replicas; }
int self_start_kind(void) { return self_kind; }
int pc_node_state(void) { return node_st; }
const char *pc_node_state_name(int st) { return st == PC_NST_READY ? "ready" : "other"; }
void shard_note_change(void) { notes++; }
unsigned long clloc_forget_holders(struct clloc *l) { (void)l; forgets++; return 1; }
void clps_forget(struct peer *p) { (void)p; ps_forgets++; }
int clane_forced(const pc_addr *to) { (void)to; return forced; }
void clane_force(const pc_addr *to, int on) { (void)to; unforced += !on; }
void ident_hex(const unsigned char *id, char *out) { snprintf(out, 33, "%02x..", id[0]); }
void pc_clients_notify(const char *payload, size_t n)
{
	snprintf(notified, sizeof notified, "%.*s", (int)n, payload);
	notifies++;
}

/* the tree written as key=value; text */
void pc_tw_init(struct pc_tw *w, unsigned char *buf, size_t cap)
{
	memset(w, 0, sizeof *w);
	w->b = buf;
	w->cap = cap;
}
void pc_tw_map(struct pc_tw *w) { (void)w; }
void pc_tw_end(struct pc_tw *w) { (void)w; }
int pc_tw_done(const struct pc_tw *w) { return w->over ? -1 : 0; }
static void tw_put(struct pc_tw *w, const char *s)
{
	int k = snprintf((char *)w->b + w->n, w->cap - w->n, "%s", s);

	if (k < 0 || (size_t)k >= w->cap - w->n)
		w->over = 1;
	else
		w->n += (size_t)k;
}
void pc_tw_key(struct pc_tw *w, const char *k) { tw_put(w, k); tw_put(w, "="); }
void pc_tw_str(struct pc_tw *w, const char *s) { tw_put(w, s); tw_put(w, ";"); }
void pc_tw_i64(struct pc_tw *w, long long v)
{
	char t[24];

	snprintf(t, sizeof t, "%lld;", v);
	tw_put(w, t);
}

static pc_addr addr(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

static struct peer *peer(int i, int node)
{
	struct peer *p = &C.pt.peers[i];

	memset(p, 0, sizeof *p);
	p->addr = addr(node);
	p->node = node;
	p->last_seen_ms = now;
	p->nstate = PC_NST_READY;
	if (C.pt.n_peers <= i)
		C.pt.n_peers = i + 1;
	return p;
}

static uint64_t digest_of(const int *node, const int *last, int n)
{
	uint64_t d = 0;
	int i;

	for (i = 0; i < n; i++) {
		uint64_t h = FNV1A64_BASIS;

		h = (h ^ (uint32_t)node[i]) * FNV1A64_PRIME;
		h = (h ^ htonl(0x0a000000u | (unsigned)last[i])) * FNV1A64_PRIME;
		d ^= h;
	}
	return d;
}

int main(void)
{
	unsigned char id1[16] = { 0xa1 }, id2[16] = { 0xa2 };
	struct peer *p, *q;
	int lack[4], nlack, lacking;

	C.enabled = 1;
	C.node_id = 1;
	C.self_addr = addr(1);

	printf("--- A: the fleet gates\n");
	p = peer(0, 2);
	q = peer(1, 3);
	p->features = q->features = CLMEMB_FEAT_TYPES2 | CLMEMB_FEAT_SLOCK;
	CHK(pc_cluster_fleet_has(PC_FEAT_SLOCK, &lacking) && lacking == 0,
		"every live member has it: yes");
	q->features = CLMEMB_FEAT_TYPES2;
	CHK(!pc_cluster_fleet_has(PC_FEAT_SLOCK, &lacking) && lacking == 3, "node 3 lacks it: no");
	q->last_seen_ms = now - PEER_UP_MS;
	CHK(pc_cluster_fleet_has(PC_FEAT_SLOCK, NULL), "node 3 not live: yes");
	q->last_seen_ms = now;
	enabled = 0;
	CHK(pc_cluster_fleet_has(PC_FEAT_SLOCK, &lacking), "outside a cluster: always yes");
	CHK(!pc_cluster_acks_gate(lack, 4, &nlack) && nlack == 0, "acks gate outside a cluster: no");
	enabled = 1;
	p->acks = 1;
	CHK(!pc_cluster_acks_gate(lack, 4, &nlack) && nlack == 1 && lack[0] == 3,
		"node 3 announces no marks: no, it is listed");
	CHK(!pc_cluster_acks_gate(lack, 0, &nlack) && nlack == 1, "listed in none when max is 0, "
		"still counted");
	q->acks = 1;
	CHK(pc_cluster_acks_gate(lack, 4, &nlack) && nlack == 0, "all announce: yes");
	self_no_acks = 1;
	CHK(!pc_cluster_acks_gate(lack, 4, &nlack), "the test flag: no");
	self_no_acks = 0;
	acks_on = 0;
	CHK(!pc_cluster_acks_gate(NULL, 0, NULL), "this node keeps no marks: no");
	acks_on = 1;
	CHK(!strcmp(pc_start_kind_name(PC_START_COLD), "cold") &&
		!strcmp(pc_start_kind_name(PC_START_RECOVERED), "recovered") &&
		!strcmp(pc_start_kind_name(PC_START_ESTABLISHED), "established") &&
		!strcmp(pc_start_kind_name(9), "unknown"), "the start kinds' words");

	printf("--- B: the handover preference\n");
	C.role = PC_ROLE_MEMBER;
	CHK(strstr(pc_cluster_master_prefer(2), "ask the master") != NULL, "a member: ask the master");
	C.role = PC_ROLE_MASTER;
	CHK(pc_cluster_master_prefer(1) != NULL && pc_cluster_master_prefer(7) != NULL,
		"itself, or a node not live: refused");
	q->nstate = PC_NST_STALLED;
	CHK(pc_cluster_master_prefer(3) != NULL, "a stalled member: refused");
	q->nstate = PC_NST_READY;
	CHK(pc_cluster_master_prefer(3) == NULL && prefer_id == 3, "node 3: named");
	CHK(pc_cluster_master_prefer(0) == NULL && prefer_id == 0, "0 cancels it");
	C.enabled = 0;
	CHK(strstr(pc_cluster_master_prefer(3), "not clustered") != NULL, "not clustered");
	C.enabled = 1;

	printf("--- C: a peer gone\n");
	pc_cluster_master_prefer(3);
	q->clients_told = 1;
	q->told_node = 3;
	q->client_port = 7000;
	forced = 1;
	notes = 0;
	peer_gone(q, CLRES_GONE_SILENT);
	CHK(q->node == 0 && q->gone_ms == now && prefer_id == 0 && unforced == 1 && ps_forgets == 1 &&
		notes == 1, "cleared, stamped, the preference dropped, its forced lane released");
	CHK(clres_holds(&reserved, 3, now) && notifies == 1 && strstr(notified, "event=expelled;") &&
		strstr(notified, "node=3;") && strstr(notified, "port=7000;") &&
		strstr(notified, "members=3;"), "its id reserved; the clients told, itself still counted (%s)",
		notified);
	forced = 0;
	peer(1, 3);
	{
		pc_addr a = addr(3), b = addr(9);

		peer_forget(&b);
		CHK(q->node == 3, "forget an address not in the table: nothing");
		peer_forget(&a);
		CHK(q->node == 0 && notifies == 1, "forget node 3: gone, no clients to tell");
		peer_forget(&a);
		CHK(ps_forgets == 2, "and once only");
	}

	printf("--- D: a peer published\n");
	q = peer(1, 0);
	q->last_seen_ms = 0;
	notes = 0;
	peer_publish(q, 3, 10, 100, 2000, id1, 5, 0, PC_START_COLD);
	CHK(q->node == 3 && q->has_ident && q->incarn == 5 && q->backfill[0] && q->backfill[63] &&
		q->cold_fresh && q->fresh_ms == now && notes == 1 && q->total_mb == 100 && q->live_kb == 2000,
		"a first COLD report while this node is established: backfill armed");
	q->repl_mark[0] = 99;
	peer_publish(q, 3, 10, 0, 0, id1, 5, 10, PC_START_COLD);
	CHK(q->repl_mark[0] == 99 && notes == 1 && q->total_mb == 100 && q->entries == 10,
		"the same run again: not fresh, its marks kept; no size, the last one kept");
	q->backfill[0] = 0;
	q->repl_mark[0] = 99;
	peer_publish(q, 3, 10, 100, 2000, id1, 6, 0, PC_START_COLD);
	CHK(q->repl_mark[0] == 0 && q->backfill[0] && notes == 2, "a new incarnation: fresh, armed "
		"again (a restart this node saw)");
	self_kind = PC_START_COLD;
	q = peer(1, 0);
	peer_publish(q, 3, 10, 100, 2000, id1, 5, 0, PC_START_COLD);
	CHK(!q->backfill[0], "first heard COLD while this node is cold itself: not armed");
	self_kind = PC_START_ESTABLISHED;
	q = peer(1, 0);
	peer_publish(q, 3, 10, 100, 2000, id1, 5, 0, PC_START_UNKNOWN);
	CHK(q->backfill[0], "UNKNOWN with no records: armed");
	q = peer(1, 0);
	peer_publish(q, 3, 10, 100, 2000, id1, 5, 4, PC_START_UNKNOWN);
	CHK(!q->backfill[0] && !q->dsync[0], "UNKNOWN with records: nothing armed");
	q = peer(1, 0);
	peer_publish(q, 3, 10, 100, 2000, id1, 5, 4, PC_START_RECOVERED);
	CHK(!q->backfill[0] && q->dsync[0] && q->dsync[63] && C.px.dsync_armed == 1,
		"RECOVERED: the diff armed");
	replicas = 2;
	q = peer(1, 0);
	peer_publish(q, 3, 10, 100, 2000, id1, 5, 4, PC_START_RECOVERED);
	CHK(q->setrepair[0] && !q->dsync[0], "RECOVERED under spread: a set repair instead");
	q = peer(1, 0);
	peer_publish(q, 3, 10, 100, 2000, id1, 5, 0, PC_START_COLD);
	CHK(q->setrepair[0] && q->backfill[0], "COLD under spread: both");
	replicas = 0;
	q = peer(1, 0);
	peer_publish(q, 3, 10, 100, 2000, id1, 5, 0, PC_START_COLD);
	q->repl_cursor[0] = 8;
	peer_publish(q, 3, 10, 100, 2000, id1, 5, 9, PC_START_ESTABLISHED);
	CHK(!q->cold_fresh && q->repl_mark[0] == ticks && q->repl_cursor[0] == 0,
		"a cold peer now ESTABLISHED: marked at now, no resync from zero");
	peer_publish(q, 3, 10, 100, 2000, id2, 5, 9, PC_START_ESTABLISHED);
	CHK(q->repl_mark[0] == 0, "another identity at the same incarnation: fresh");

	printf("--- E: a silence, and an older build\n");
	forgets = 0;
	q->last_seen_ms = now - 3001;
	q->tomb_gap_from = 0;
	peer_publish(q, 3, 10, 0, 0, id2, 5, 9, PC_START_ESTABLISHED);
	CHK(forgets == 1 && q->tomb_gap_from == (unsigned int)((now - 3001) / 1000) - 2 &&
		q->last_seen_ms == now, "silent over 3 s: holders forgotten, the gap from 2 s before");
	q->last_seen_ms = now - 3000;
	peer_publish(q, 3, 10, 0, 0, id2, 5, 9, PC_START_ESTABLISHED);
	CHK(forgets == 1, "3 s exactly: no silence");
	replicas = 2;
	q->last_seen_ms = now - 5000;
	q->repl_cursor[0] = 4;
	peer_publish(q, 3, 10, 0, 0, id2, 5, 9, PC_START_ESTABLISHED);
	CHK(q->setrepair[5] && q->repl_cursor[0] == 0 && C.px.spread_gap_repaired == 1,
		"under spread a silence is a set repair");
	replicas = 0;
	notes = 0;
	q->repl_mark[0] = 50;
	peer_publish(q, 3, 10, 0, 0, NULL, 0, 0, 0);
	CHK(q->repl_mark[0] == 50 && notes == 0, "no incarnation, the same id: not fresh");
	peer_publish(q, 4, 10, 0, 0, NULL, 0, 0, 0);
	CHK(q->repl_mark[0] == 0 && q->node == 4 && notes == 1, "no incarnation, another id: fresh");

	printf("--- F: the member digest\n");
	C.pt.n_peers = 0;
	peer(0, 2);
	peer(1, 3);
	{
		static const int nodes[] = { 1, 2, 3 }, lasts[] = { 1, 2, 3 };
		uint64_t d = member_digest();

		CHK(d == digest_of(nodes, lasts, 3), "the XOR of FNV-1a-constant words over (node, "
			"ip), self included (%016llx)", (unsigned long long)d);
		peer(0, 3);
		peer(1, 2);
		CHK(member_digest() == d, "order-independent");
		C.pt.peers[1].last_seen_ms = now - PEER_UP_MS;
		CHK(member_digest() == (digest_of(nodes, lasts, 1) ^ digest_of(nodes + 2, lasts + 2, 1)),
			"a member not live is left out");
	}

	printf("--- G: this node's state told to its clients\n");
	notifies = 0;
	C.cfg_client_port = 7100;
	node_st = PC_NST_READY;
	self_state_tick();
	CHK(notifies == 1 && strstr(notified, "event=state;") && strstr(notified, "state=ready;") &&
		strstr(notified, "node=1;"), "a change: told (%s)", notified);
	self_state_tick();
	CHK(notifies == 1, "no change: not again");
	node_st = PC_NST_RECOVERING;
	C.cfg_client_port = 0;
	self_state_tick();
	CHK(notifies == 1, "no client port: never");

	printf("clpeergtest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

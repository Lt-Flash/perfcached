/* cleagercutest.c - when an eager miss is final (cleagercu.c): the settle time, the catch-up by
 * counts or by the pulls' answers (evidence window, 1%), the doubted peers (partition, recovered
 * log, expiry, one vs several, a slot for every node id) and what workers are answered. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "store.h"
#include "cluster.h"
#include "clpeers.h"
#include "logrl.h"
#include "clstate.h"
#include "claskfill.h"
#include "clfigs.h"
#include "cleagercu.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock (grace 5 s), the collections, the node's state and count -- */
#define G 5000
struct cl_state cl_C;
static long long now = 50000000;
static int nst = PC_NST_READY, n_askfill;
static unsigned int mine = 50;
static char hts[2];
int compat_log_level = L_ERR;

long long cl_now_ms(void) { return now; }
long long cl_witness_grace_ms(void) { return G; }
int pc_node_state(void) { return nst; }
unsigned int self_entries(void) { return mine; }
void askfill_tick(long long t) { (void)t; n_askfill++; }
int pc_store_count(void) { return 2; }
int pc_store_live(int i) { return i == 0; }
pcache_htable_t *pc_store_ht(int i) { return (pcache_htable_t *)(void *)&hts[i]; }
int pc_store_eager_enabled(pcache_htable_t *ht) { return ht == (pcache_htable_t *)(void *)&hts[0]; }
int pc_logrl_ok(int reason, const pc_addr *src) { (void)reason; (void)src; return 1; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }

static struct peer *add_peer(int node, unsigned int incarn, unsigned int entries)
{
	struct peer *p = &C.pt.peers[C.pt.n_peers++];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)node), 6480);
	p->node = node;
	p->incarn = incarn;
	p->entries = entries;
	p->nstate = PC_NST_READY;
	p->last_seen_ms = now;
	return p;
}

/* a tick with every peer not marked silent heard just now */
static void tick(long long t)
{
	int i;

	now = t;
	for (i = 0; i < C.pt.n_peers; i++)
		if (C.pt.peers[i].last_seen_ms > 0)
			C.pt.peers[i].last_seen_ms = now;
	eager_settle_tick(now);
}

static void silence(struct peer *p) { p->last_seen_ms = 0; }
static void hear(struct peer *p) { p->last_seen_ms = now; }

int main(void)
{
	struct peer *p11, *p12, *p13;
	long long T0 = now;
	int i;

	C.role = PC_ROLE_MEMBER;
	p11 = add_peer(11, 5, 100);

	/* ---- A: before the first tick */
	CHK(!pc_cluster_eager_miss_final() && !pc_cluster_eager_doubt_one(), "A: no tick yet: no miss is final");

	/* ---- B: behind a peer by count - the pulls' answers decide after 4 x grace */
	tick(T0);
	CHK(n_askfill == 1, "B: the tick runs the ask-fill tick too");
	tick(T0 + G);
	CHK(!pc_cluster_eager_miss_final(), "B: past the grace but behind 11 (50 < 100): not final");
	C.st.pull_misses = 5000;
	tick(T0 + 4 * G - 1);
	C.st.pull_misses = 5500;
	tick(T0 + 4 * G);
	CHK(!pc_cluster_eager_miss_final(), "B: 4 x grace on: the window opens; 500 answers are not evidence yet");
	C.st.pull_hits = 20;
	C.st.pull_misses = 5980;
	tick(T0 + 4 * G + 1000);
	CHK(!pc_cluster_eager_miss_final(), "B: 1000 answers, 20 found a record (2%%): the peers still hold more");
	C.st.pull_hits = 30;
	C.st.pull_misses = 6970;
	tick(T0 + 4 * G + 2000);
	CHK(pc_cluster_eager_miss_final(), "B: the next 1000, 10 found (1%%): caught up - a miss is final");
	nst = PC_NST_READY + 1;
	CHK(!pc_cluster_eager_miss_final(), "B: ... only while READY");
	nst = PC_NST_READY;
	C.px.recv_nomem = 1;
	CHK(!pc_cluster_eager_miss_final(), "B: ... and with no copy refused at the ceiling");
	C.px.recv_nomem = 0;
	CHK(pc_cluster_eager_doubt_one() == 0, "B: nobody doubted: a miss asks no one alone (0)");
	mine = 10;
	tick(now + 1000);
	CHK(pc_cluster_eager_miss_final(), "B: caught up is latched: falling behind later does not undo it");

	/* ---- C: a peer back from a partition (same incarnation) is doubted for the grace */
	p12 = add_peer(12, 7, 0);
	tick(now + 1000);
	silence(p12);
	tick(now + 1000);
	hear(p12);
	tick(now + 1000);
	CHK(!pc_cluster_eager_miss_final() && pc_cluster_eager_doubt_one() == 12,
		"C: 12 back after a silence, same incarnation: misses not final, asked of 12 alone");
	tick(now + G - 1);
	CHK(pc_cluster_eager_doubt_one() == 12, "C: grace - 1 ms on: still doubted");
	tick(now + 1);
	CHK(pc_cluster_eager_miss_final() && pc_cluster_eager_doubt_one() == 0, "C: grace on: the doubt expires");

	/* ---- D: a restart - doubted only when it replayed a log */
	p12->incarn = 8;
	tick(now + 1000);
	CHK(pc_cluster_eager_miss_final(), "D: 12 restarted cold (new incarnation): not doubted");
	p12->incarn = 9;
	p12->start_kind = PC_START_RECOVERED;
	tick(now + 1000);
	CHK(pc_cluster_eager_doubt_one() == 12, "D: restarted from its WAL: doubted");
	p13 = add_peer(13, 3, 0);
	p13->start_kind = PC_START_RECOVERED;
	tick(now + 1000);
	CHK(!pc_cluster_eager_miss_final() && pc_cluster_eager_doubt_one() == 0,
		"D: 13 also recovered: two doubted - a miss asks everyone (0)");
	tick(now + G);
	CHK(pc_cluster_eager_miss_final(), "D: both expire after the grace");

	/* ---- E: every node id has its slot - past 64 nodes, and the highest id */
	for (i = 0; i < 61; i++)
		add_peer(100 + i, 1, 0);
	tick(now + 1000);
	{
		struct peer *late = add_peer(PC_CL_NODE_MAX, 1, 0);

		tick(now + 1000);
		CHK(pc_cluster_eager_miss_final(), "E: 65 nodes seen, the 65th new: nobody doubted");
		late->incarn = 2;
		late->start_kind = PC_START_RECOVERED;
		tick(now + 1000);
		CHK(!pc_cluster_eager_miss_final() && pc_cluster_eager_doubt_one() == PC_CL_NODE_MAX,
			"E: the 65th node, id %d, back recovered: doubted, asked alone", PC_CL_NODE_MAX);
	}
	(void)p11;

	printf("cleagercutest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

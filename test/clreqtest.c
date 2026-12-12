/* clreqtest.c - a worker's requests (clreq.c) over real clloc, clpend and clretain on a fake clock
 * (clock_gettime overridden): the negative cache and its version (the later of cache and retained),
 * the locator, pend_alloc's deadline and the mget cap, the full table, expiry and the CQs. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <arpa/inet.h>
#include "compat/dprint.h"
#include "daemon.h"
#include "cluster.h"
#include "clfwd.h"
#include "clloc.h"
#include "clpend.h"
#include "clpeers.h"
#include "clretain.h"
#include "clstate.h"
#include "clreq.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the worker id, one clock for cl_now_ms and clock_gettime ---------- */
struct cl_state cl_C;
static long long now = 5000000;

long long cl_now_ms(void) { return now; }
/* clpeerg.c's lookup, over the table this test fills */
struct peer *peer_by_node(int node)
{
	return clpeers_by_id_live(&C.pt, node, now);
}
int pc_worker_id(void) { return 2; }

int clock_gettime(clockid_t clk, struct timespec *ts)
{
	(void)clk;
	ts->tv_sec = now / 1000;
	ts->tv_nsec = (now % 1000) * 1000000;
	return 0;
}

int main(void)
{
	struct pc_pull_done d[80];
	struct clfwd_tomb_num num = { 0xABC, 3, 9 };
	struct pending *p, *q;
	unsigned long long v;
	uint32_t req, reqs[70];
	int i, n, k;

	compat_log_level = L_CRIT;
	clretain_init(100, 640);

	/* ---- A: the negative cache */
	pc_neg_set("c", 1, "k1", 2, 1000);
	CHK(pc_neg_hit("c", 1, "k1", 2) && !pc_neg_hit("c", 1, "k2", 2), "A: k1 confirmed absent; k2 not");
	now += 999;
	CHK(pc_neg_hit("c", 1, "k1", 2), "A: 999 ms on: still");
	now += 1;
	CHK(!pc_neg_hit("c", 1, "k1", 2), "A: 1000 ms on: decayed");
	pc_neg_set("c", 1, "k1", 2, 1000);
	pc_neg_clear("c", 1, "k1", 2);
	CHK(!pc_neg_hit("c", 1, "k1", 2), "A: cleared by a write");

	/* ---- B: the delete's version - the cache, then the retained table, the later of the two */
	pc_neg_set_ver("c", 1, "d1", 2, 2000, 50);
	CHK(pc_neg_ver("c", 1, "d1", 2, &v) == 1 && v == 50, "B: a delete at 50: its version answers");
	now += 2001;
	CHK(pc_neg_ver("c", 1, "d1", 2, &v) == 1 && v == 50 && !pc_neg_hit("c", 1, "d1", 2),
		"B: the 2 s entry lapsed: the retained delete still answers 50 (no longer a negative hit)");
	pc_neg_set("c", 1, "d1", 2, 2000);
	CHK(pc_neg_ver("c", 1, "d1", 2, &v) == 1 && v == 50, "B: an unversioned entry over it: the retained 50 wins");
	CHK(pc_neg_ver("c", 1, "none", 4, &v) == 0 && v == 0, "B: a key never deleted: 0");
	pc_neg_set("c", 1, "u1", 2, 2000);
	CHK(pc_neg_ver("c", 1, "u1", 2, &v) == 1 && v == 0, "B: an unversioned entry alone: live, version 0");
	neg_set_ver_num("c", 1, "n1", 2, 2000, 60, &num);
	CHK(pc_neg_ver("c", 1, "n1", 2, &v) == 1 && v == 60 && clretain_get("c", 1, "n1", 2, (unsigned)(now / 1000)) == 60,
		"B: a numbered delete: planted and retained at 60");
	pc_neg_set_ver_local("c", 1, "l1", 2, 2000, 70);
	neg_set_ver_expiry("c", 1, "e1", 2, 2000, 80, 0);
	CHK(pc_neg_ver("c", 1, "l1", 2, &v) == 1 && v == 70 && pc_neg_ver("c", 1, "e1", 2, &v) == 1 && v == 80,
		"B: a local drop (70) and a replayed expiry (80): planted with their versions");

	/* ---- C: the locator */
	CHK(pc_loc_get("c", 1, "x", 1) == 0, "C: nothing known: 0");
	pc_loc_set("c", 1, "x", 1, 7);
	CHK(pc_loc_get("c", 1, "x", 1) == 7, "C: set to node 7");
	pc_loc_clear("c", 1, "x", 1);
	CHK(pc_loc_get("c", 1, "x", 1) == 0, "C: cleared");

	/* ---- D: pend_alloc - the deadline, the mget's cap, the full table */
	CHK(clpend_init(&C.pd, PEND_MIN) == PEND_MIN && pc_cluster_pend_cap() == PEND_MIN &&
		pc_cluster_pend_free() == PEND_MIN, "D: a table of %d, all free", PEND_MIN);
	C.pull_timeout_ms = 500;
	req = pend_alloc(PC_DONE_PULL, 1, 100, &p);
	CHK(req && p->deadline_ms == now + 600 && p->worker == 2 && pc_cluster_pend_free() == PEND_MIN - 1,
		"D: parked: deadline now + timeout + extra (600), for worker 2");
	pend_cap_ms = now + 700;
	(void)pend_alloc(PC_DONE_PULL, 1, 1000, &q);
	CHK(q->deadline_ms == now + 700, "D: under an mget's deadline: the extra cut to fit it (700, not 1500)");
	pend_cap_ms = now + 300;
	(void)pend_alloc(PC_DONE_PULL, 1, 1000, &q);
	CHK(q->deadline_ms == now + 300, "D: a deadline nearer than the timeout: the extra goes negative to fit (300)");
	pend_cap_ms = 0;
	for (i = 0, k = 0; i < 70; i++)
		if ((reqs[i] = pend_alloc(i < 4 ? PC_DONE_RECONCILE : PC_DONE_PULL, 1, 0, &q)) != 0)
			k++;
	CHK(k == PEND_MIN - 3 && !reqs[PEND_MIN - 3] && pc_cluster_last_fail() == PC_CLFAIL_BUSY &&
		pc_cluster_pend_free() == 0, "D: the table full: the next refused, PC_CLFAIL_BUSY, 0 free");

	/* ---- E: expiry - released, counted, a timeout posted per request, reconcile counted apart */
	CHK(clpend_cq_register(&C.pd, 2, -1) == 0, "E: (worker 2's completion queue)");
	pc_cluster_worker_register(2, -1);
	now += 300;
	expire_pending();
	CHK(C.st.pull_timeouts == 1 && C.recon.unruled == 0 && pc_cluster_pend_free() == 1,
		"E: 300 ms on: the one capped at 300 timed out");
	now += 400;
	expire_pending();
	CHK(C.st.pull_timeouts == 1 + 2 + (PEND_MIN - 3) && C.recon.unruled == 4 && C.pd.reconcile_expired == 0 &&
		pc_cluster_pend_free() == PEND_MIN, "E: 700 ms on: all timed out; the 4 reconcile probes counted as unruled");
	n = pc_cluster_drain(2, d, 80);
	for (i = 0, k = 0; i < n; i++)
		k += d[i].timedout && !d[i].found;
	CHK(n == PEND_MIN && k == PEND_MIN, "E: worker 2 drains %d timeouts", n);

	/* ---- F: post_done - a pull's answer to its worker */
	post_done(2, 1234, 1, 30, (const unsigned char *)"val", 3);
	n = pc_cluster_drain(2, d, 80);
	CHK(n == 1 && d[0].req == 1234 && d[0].kind == PC_DONE_PULL && d[0].found == 1 && d[0].ok == 1 &&
		d[0].ttl_left == 30 && d[0].vlen == 3 && !memcmp(d[0].val, "val", 3) && !d[0].timedout,
		"F: post_done: a found pull, its value and TTL, to worker 2");
	free(d[0].val);

	/* ---- G: S536 - the sweep marks each node a request was sent to and never heard from */
	memset(&C.pt, 0, sizeof C.pt);
	C.pt.n_peers = 2;
	for (i = 0; i < 2; i++) {
		C.pt.peers[i].addr.in4.sin_family = AF_INET;
		C.pt.peers[i].addr.in4.sin_addr.s_addr = htonl(0x0a000001u + (unsigned)i);
		C.pt.peers[i].node = 7 + i;
		C.pt.peers[i].last_seen_ms = C.pt.peers[i].alive_ms = now;
		C.pt.peers[i].nstate = PC_NST_READY;
	}
	{
		uint64_t ask[CLPEND_NODE_WORDS];
		struct clpend_ans_out a;
		unsigned long long pu;
		long long until, ufor;
		const char *why;

		memset(ask, 0, sizeof ask);
		ask[0] = 1ull << 7 | 1ull << 8;
		req = pend_alloc(PC_DONE_PULL, 2, 0, &p);
		clpend_asked(&C.pd, p, req, ask, 0);
		(void)clpend_answer(&C.pd, req, 0, 8, 0, 0, 0, &a);
		pc_cluster_set_peer_unavailable_ms(2000);
		now += 600;
		C.pt.peers[0].last_seen_ms = C.pt.peers[0].alive_ms = now;
		C.pt.peers[1].last_seen_ms = C.pt.peers[1].alive_ms = now;
		expire_pending();
		n = pc_cluster_drain(2, d, 80);
		CHK(n == 1 && d[0].timedout && d[0].unavail_node == 7 && C.st.pull_unanswered == 1,
			"G: node 7 never answered: the timeout names it, counted once");
		CHK(clpeers_marked(&C.pt.peers[0], now) && !clpeers_askable(&C.pt.peers[0], now) &&
			clpeers_askable(&C.pt.peers[1], now) && C.pt.peers[0].pull_unanswered == 1,
			"G: node 7 marked (not asked), node 8 that said no is not");
		CHK(!clpeers_marked(&C.pt.peers[0], now + 2000), "G: the mark lasts peer_unavailable_ms");
		pc_cluster_peer_silence(7, &pu, &until, &ufor, &why);
		CHK(pu == 1 && until == now + 2000 && ufor > 0 && !strcmp(why, "unanswered"),
			"G: /stats - 1 unanswered, marked until wall %lld, why %s", until, why);
		pc_cluster_peer_silence(8, &pu, &until, &ufor, &why);
		CHK(pu == 0 && until == 0 && ufor == 0 && !*why, "G: node 8: nothing");
		now += 2600;            /* node 8's heartbeats stopped 2.6 s ago: rule 7 */
		C.pt.peers[0].alive_ms = C.pt.peers[0].last_seen_ms = now;
		pc_cluster_peer_silence(8, &pu, &until, &ufor, &why);
		CHK(clpeers_suspect(&C.pt.peers[1], now) && !clpeers_askable(&C.pt.peers[1], now) &&
			clpeers_live(&C.pt.peers[1], now) && ufor > 0 && !strcmp(why, "silent"),
			"G: no heartbeat for 2.6 s - not asked (silent) though still live for placement");
		pc_cluster_set_peer_suspect_ms(0);
		CHK(clpeers_askable(&C.pt.peers[1], now), "G: peer_suspect_ms 0 - off");
		pc_cluster_set_peer_suspect_ms(2500);
		pc_cluster_set_peer_unavailable_ms(0);
		req = pend_alloc(PC_DONE_PULL, 1, 0, &p);
		memset(ask, 0, sizeof ask);
		ask[0] = 1ull << 7;
		clpend_asked(&C.pd, p, req, ask, 0);
		now += 600;
		C.pt.peers[0].alive_ms = C.pt.peers[0].last_seen_ms = now;
		expire_pending();
		(void)pc_cluster_drain(2, d, 80);
		CHK(C.st.pull_unanswered == 2 && !clpeers_marked(&C.pt.peers[0], now),
			"G: peer_unavailable_ms 0 - counted, not marked");
		pc_cluster_set_peer_unavailable_ms(2000);
	}
	post_done_unconfirmed(2, 4321, PC_DONE_PULL, 9, 0, 0);
	n = pc_cluster_drain(2, d, 80);
	CHK(n == 1 && d[0].req == 4321 && d[0].unconfirmed && d[0].unavail_node == 9 && !d[0].found &&
		!d[0].timedout, "G: post_done_unconfirmed - a miss nobody may cache, node 9 named");

	printf("clreqtest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

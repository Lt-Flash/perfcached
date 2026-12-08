/* cllanetest.c - the frame lane's glue (cllane.c): lane_keeps over a stubbed TCP state (probe once,
 * the UDP ask and its resends, a new incarnation, the force), the retry tick's cadence, the probe
 * answers lifting the force, the peer's force request and the figures. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "cluster.h"
#include "cladmit.h"
#include "clane.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clsend.h"
#include "logrl.h"
#include "pcaddr.h"
#include "clstate.h"
#include "clforeign.h"
#include "cllane.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock, the lane's TCP state and forced set, the sends ---------- */
struct cl_state cl_C;
int cl_unicast = 1, cl_max_dgram = 1200, cl_lane_port = 6481;
static long long now = 10000000;
static int tcp_st, n_tcp_probe, n_answered, frx;
static pc_addr forced[8];
static int n_forced;
int compat_log_level = L_ERR;

long long cl_now_ms(void) { return now; }
int frx_since(const pc_addr *a, long long since) { (void)a; (void)since; return frx; }
int pc_logrl_ok(int reason, const pc_addr *src) { (void)reason; (void)src; return 1; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
void cladmit_probe_answered(struct peer *p, long long t) { (void)t; n_answered += p != NULL; }
int clane_tcp_state(const pc_addr *to, long long *age_ms) { (void)to; *age_ms = 0; return tcp_st; }
void clane_probe(const pc_addr *to) { (void)to; n_tcp_probe++; }
void clane_figures(struct clane_figs *f) { memset(f, 0, sizeof *f); }

int clane_forced(const pc_addr *to)
{
	int i;

	for (i = 0; i < n_forced; i++)
		if (pc_addr_eq(&forced[i], to))
			return 1;
	return 0;
}

void clane_force(const pc_addr *to, int on)
{
	int i;

	for (i = 0; i < n_forced && !pc_addr_eq(&forced[i], to); i++)
		;
	if (on && i == n_forced && n_forced < 8)
		forced[n_forced++] = *to;
	else if (!on && i < n_forced)
		forced[i] = forced[--n_forced];
}

/* the sends: by plain UDP or the normal path, and the one-byte type */
static int n_udp, n_seal, last_type;

int clsend_seal_udp(const pc_addr *to, const unsigned char *pt, size_t n)
{
	(void)to; (void)n;
	n_udp++;
	last_type = pt[0];
	return 0;
}

int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	(void)to; (void)n;
	n_seal++;
	last_type = pt[0];
	return 0;
}

static pc_addr A(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

static void clear(void)
{
	n_udp = n_seal = n_tcp_probe = 0;
	last_type = -1;
}

int main(void)
{
	pc_addr a11 = A(11), a12 = A(12), a13 = A(13);
	struct clane_figs f;
	long long t0;
	int md, lp, i;

	/* ---- A: the gates - unicast, a datagram ceiling, no foreign refusal inside the silence */
	tcp_st = CLANE_TCP_UP;
	cl_unicast = 0;
	CHK(lane_keeps(&a11, 15000, now) == 0, "A: multicast discovery: never kept");
	cl_unicast = 1;
	cl_max_dgram = 0;
	CHK(lane_keeps(&a11, 15000, now) == 0, "A: no max_datagram (no lane): never kept");
	cl_max_dgram = 1200;
	frx = 1;
	CHK(lane_keeps(&a11, 15000, now) == 0 && n_udp == 0, "A: refused as another cluster's inside the silence: not kept");
	frx = 0;

	/* ---- B: TCP down or pending - asked once, kept while pending for LANE_PROBE_MS */
	clear();
	tcp_st = CLANE_TCP_DOWN;
	t0 = now;
	CHK(lane_keeps(&a11, 15000, now) == 1 && n_tcp_probe == 1, "B: first word: TCP asked, kept meanwhile");
	tcp_st = CLANE_TCP_PENDING;
	now = t0 + 2999;
	CHK(lane_keeps(&a11, 15000, now) == 1 && n_tcp_probe == 1, "B: pending 2999 ms on: kept, not asked again");
	now = t0 + 3000;
	CHK(lane_keeps(&a11, 15000, now) == 0, "B: pending 3 s on: given up");
	now = t0 + 1000;
	tcp_st = CLANE_TCP_DOWN;
	CHK(lane_keeps(&a11, 15000, now) == 0, "B: TCP down after the ask: given up");

	/* ---- C: TCP up - a UDP ask first, resent every 250 ms, then the lane forced */
	clear();
	tcp_st = CLANE_TCP_UP;
	now = t0 = 20000000;
	CHK(lane_keeps(&a12, 15000, now) == 1 && n_udp == 1 && last_type == M_LANE_PROBE && n_seal == 0,
		"C: TCP up, silent on UDP: a UDP probe asked, kept");
	now = t0 + 249;
	CHK(lane_keeps(&a12, 15000, now) == 1 && n_udp == 1, "C: 249 ms on: kept, no resend");
	now = t0 + 250;
	CHK(lane_keeps(&a12, 15000, now) == 1 && n_udp == 2, "C: 250 ms on: resent");
	now = t0 + 2999;
	CHK(lane_keeps(&a12, 15000, now) == 1 && n_udp == 3, "C: 2999 ms: still asking (resent)");
	now = t0 + 3000;
	CHK(lane_keeps(&a12, 15000, now) == 1 && clane_forced(&a12) && n_seal == 1 && last_type == M_LANE_FORCE &&
		pc_cluster_lane_saves() == 1, "C: no UDP answer in 3 s: the lane forced, M_LANE_FORCE sent by it, saved 1");
	clear();
	now = t0 + 5000;
	CHK(lane_keeps(&a12, 15000, now) == 1 && n_udp == 0 && n_seal == 0 && pc_cluster_lane_saves() == 1,
		"C: forced already: kept, nothing more sent");

	/* ---- D: an ask answered by UDP inside the silence - the incarnation we knew is gone */
	clear();
	now = t0 = 30000000;
	CHK(lane_keeps(&a13, 15000, now) == 1 && n_udp == 1, "D: 13: asked by UDP");
	now += 100;
	rx_via_lane = 1;
	handle_lane_probe_r(&a13);
	CHK(lane_keeps(&a13, 15000, now) == 1, "D: an answer that came by the lane does not count");
	rx_via_lane = 0;
	handle_lane_probe_r(&a13);
	now += 100;
	CHK(lane_keeps(&a13, 15000, now) == 0 && !clane_forced(&a13),
		"D: answered by UDP: not kept (whatever is on TCP is a new process), never forced");
	now += 20000;
	clear();
	CHK(lane_keeps(&a13, 15000, now) == 1 && n_udp == 1, "D: a later silence asks afresh");

	/* ---- E: the retry tick probes each forced peer by UDP, every lane_retry_s */
	C.pt.n_peers = 2;
	C.pt.peers[0].addr = a12;
	C.pt.peers[0].node = 12;
	C.pt.peers[0].last_seen_ms = now;
	C.pt.peers[1].addr = a11;
	C.pt.peers[1].node = 11;
	clear();
	t0 = now;
	lane_retry_tick(now);
	CHK(n_udp == 1 && last_type == M_LANE_PROBE, "E: the tick probes the one forced peer (12) by UDP");
	clear();
	now = t0 + 29999;
	lane_retry_tick(now);
	CHK(n_udp == 0, "E: 29999 ms on: not yet (30 s default)");
	now = t0 + 30000;
	lane_retry_tick(now);
	CHK(n_udp == 1, "E: 30 s on: again");
	pc_cluster_set_lane_retry(5);
	clear();
	now += 5000;
	lane_retry_tick(now);
	CHK(n_udp == 1, "E: lane_retry 5 s: due 5 s on");
	pc_cluster_set_lane_retry(0);
	clear();
	now += 5000;
	lane_retry_tick(now);
	CHK(n_udp == 0, "E: lane_retry 0: back to 30 s");
	cl_unicast = 0;
	now += 30000;
	lane_retry_tick(now);
	CHK(n_udp == 0, "E: multicast discovery: no tick");
	cl_unicast = 1;

	/* ---- F: the probe and its answer */
	clear();
	rx_via_lane = 1;
	handle_lane_probe(&a11);
	CHK(n_udp == 0, "F: a probe that came by the lane: no answer (it proves nothing)");
	rx_via_lane = 0;
	handle_lane_probe(&a11);
	CHK(n_udp == 1 && last_type == M_LANE_PROBE_R, "F: a probe by UDP: answered by UDP");
	i = n_answered;
	handle_lane_probe_r(&a12);
	CHK(!clane_forced(&a12) && pc_cluster_lane_restored() == 1 && n_answered == i + 1,
		"F: 12 answers by UDP: the force lifted, restored 1, admission told");
	handle_lane_probe_r(&a12);
	CHK(pc_cluster_lane_restored() == 1, "F: answered again, not forced: not counted");

	/* ---- G: a peer's request for the lane */
	handle_lane_force(&a11);
	CHK(clane_forced(&a11), "G: 11 asks for TCP: forced");
	clane_force(&a11, 0);
	cl_max_dgram = 0;
	handle_lane_force(&a11);
	CHK(!clane_forced(&a11), "G: without a lane configured: ignored");

	/* ---- H: the figures */
	pc_cluster_lane_info(&f, &md, &lp);
	CHK(md == 0 && lp == 0, "H: max_datagram 0: no lane port shown");
	cl_max_dgram = 1200;
	pc_cluster_lane_info(&f, &md, &lp);
	CHK(md == 1200 && lp == 6481, "H: unicast with a lane: 1200 and port 6481");
	cl_unicast = 0;
	pc_cluster_lane_info(&f, &md, &lp);
	CHK(md == 0 && lp == 0, "H: multicast: neither");

	printf("cllanetest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

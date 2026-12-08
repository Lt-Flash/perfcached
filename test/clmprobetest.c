/* clmprobetest.c - the master probe (clmprobe.c): who is asked, the answer's age (master, member,
 * clamps), and the election hold - one tick, a fresh answer's window, MPROBE_HOLD_MS, the counter. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "cluster.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clsend.h"
#include "clstate.h"
#include "clmprobe.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock, the peer table's upsert, the sends ---------------------- */
struct cl_state cl_C;
static long long now = 10000000;
int compat_log_level = L_WARN;

long long cl_now_ms(void) { return now; }
struct peer *peer_upsert(const pc_addr *addr) { return clpeers_by_addr(&C.pt, addr); }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }

static int n_sent, asked[8];
static unsigned char last[16];

int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	int i;

	for (i = 0; i < C.pt.n_peers; i++)
		if (pc_addr_eq(&C.pt.peers[i].addr, to) && i < 8)
			asked[i]++;
	memcpy(last, pt, n < sizeof last ? n : sizeof last);
	n_sent++;
	return 0;
}

static void add_peer(int node, int live)
{
	struct peer *p = &C.pt.peers[C.pt.n_peers++];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)node), 6480);
	p->node = node;
	p->last_seen_ms = live ? now + 1000000 : 0;
}

static uint32_t ago_of(void)
{
	return ((uint32_t)last[3] << 24) | ((uint32_t)last[4] << 16) | ((uint32_t)last[5] << 8) | last[6];
}

static size_t answer(unsigned char *r, int master, uint32_t ago)
{
	r[0] = M_MPROBE_R;
	r[1] = (unsigned char)(master >> 8);
	r[2] = (unsigned char)master;
	r[3] = (unsigned char)(ago >> 24);
	r[4] = (unsigned char)(ago >> 16);
	r[5] = (unsigned char)(ago >> 8);
	r[6] = (unsigned char)ago;
	return 7;
}

static void clear(void)
{
	n_sent = 0;
	memset(asked, 0, sizeof asked);
}

int main(void)
{
	unsigned char q[3] = { M_MPROBE, 0x01, 0x02 }, r[8];
	pc_addr from;
	long long t0, ok;
	int i, held;

	pc_addr_from_v4(&from, htonl(0x0a000063u), 6480);

	/* ---- A: handle_mprobe - the answer's age */
	C.role = PC_ROLE_MASTER;
	C.node_id = 0x102;
	handle_mprobe(q, 3, &from);
	CHK(n_sent == 1 && last[0] == M_MPROBE_R && last[1] == 1 && last[2] == 2 && ago_of() == 0,
		"A: the master asked about itself: [M_MPROBE_R][0x0102] ago 0");
	C.role = PC_ROLE_MEMBER;
	C.node_id = 5;
	C.master_id = 0x102;
	C.master_seen_ms = now - 1234;
	handle_mprobe(q, 3, &from);
	CHK(ago_of() == 1234, "A: a member that heard that master 1234 ms ago says 1234");
	C.master_seen_ms = now + 50;
	handle_mprobe(q, 3, &from);
	CHK(ago_of() == 0, "A: a beat stamped ahead of the clock: 0");
	C.master_seen_ms = now - 0x100000000LL;
	handle_mprobe(q, 3, &from);
	CHK(ago_of() == 0x7FFFFFFFu, "A: heard over 2^31 ms ago: clamped to 0x7FFFFFFF");
	C.master_seen_ms = 0;
	handle_mprobe(q, 3, &from);
	CHK(ago_of() == 0xFFFFFFFFu, "A: never heard: 0xFFFFFFFF");
	C.master_seen_ms = now;
	C.master_id = 9;
	handle_mprobe(q, 3, &from);
	CHK(ago_of() == 0xFFFFFFFFu, "A: asked about a master that is not ours: 0xFFFFFFFF");
	clear();
	handle_mprobe(q, 2, &from);
	CHK(n_sent == 0, "A: a short probe: no answer");

	/* ---- B: the first call asks up to 3 live members, never the master, and holds one tick */
	C.master_id = 2;
	add_peer(2, 1);
	add_peer(11, 0);
	add_peer(12, 1);
	add_peer(13, 1);
	add_peer(14, 1);
	add_peer(15, 1);
	clear();
	t0 = now;
	CHK(mprobe_holds_election(now) == 1 && mprobe_first_ms == t0, "B: the first call holds (a tick for the answers)");
	CHK(n_sent == 3 && !asked[0] && !asked[1] && asked[2] && asked[3] && asked[4] && !asked[5] &&
		last[0] == M_MPROBE && last[1] == 0 && last[2] == 2,
		"B: asked 12, 13, 14 about master 2 - not the master, not silent 11, three at most");
	clear();
	now += 1000;
	CHK(mprobe_holds_election(now) == 0 && n_sent == 0, "B: no answer by the next tick: elect");

	/* ---- C: an answer within MPROBE_FRESH_MS holds; a stale, foreign or short one does not */
	mprobe_first_ms = 0;
	now += 1000;
	t0 = now;
	(void)mprobe_holds_election(now);
	handle_mprobe_r(r, answer(r, 2, 2000), &C.pt.peers[2].addr);
	handle_mprobe_r(r, answer(r, 3, 10), &C.pt.peers[2].addr);
	handle_mprobe_r(r, answer(r, 2, 10) - 1, &C.pt.peers[2].addr);
	now += 1000;
	CHK(mprobe_holds_election(now) == 0, "C: answers 2000 ms old, about another master, short: none holds");
	mprobe_first_ms = 0;
	t0 = now;
	(void)mprobe_holds_election(now);
	handle_mprobe_r(r, answer(r, 2, 1999), &C.pt.peers[3].addr);
	ok = now;
	now += 1000;
	clear();
	CHK(mprobe_holds_election(now) == 1 && n_sent == 3 && pc_cluster_mprobe_holds() == 1,
		"C: 13 heard the master 1999 ms ago: hold, ask again, counted once");
	now = ok + 2999;
	CHK(mprobe_holds_election(now) == 1 && pc_cluster_mprobe_holds() == 1,
		"C: 2999 ms after the answer: still holding, not counted again");
	now = ok + 3000;
	CHK(mprobe_holds_election(now) == 0, "C: 3000 ms after the answer (FRESH + 1 s): elect");

	/* ---- D: at most MPROBE_HOLD_MS, however fresh the answers; the counter every 10 s */
	mprobe_first_ms = 0;
	t0 = now;
	(void)mprobe_holds_election(now);
	for (held = 0, i = 1; i < 40; i++) {
		now = t0 + 1000LL * i;
		handle_mprobe_r(r, answer(r, 2, 5), &C.pt.peers[3].addr);
		held += mprobe_holds_election(now);
	}
	CHK(held == 29, "D: answered every second: held %d ticks, released at %d s", held, MPROBE_HOLD_MS / 1000);
	CHK(pc_cluster_mprobe_holds() == 4, "D: the hold counted at most every 10 s (%llu in all)",
		pc_cluster_mprobe_holds());

	printf("clmprobetest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

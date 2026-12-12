/* claskfilltest.c - a collection asked for whole (claskfill.c): the ask armed 3 s out, three sends
 * 3 s apart once a peer is live, and the receive side's checks and what it arms. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "config.h"
#include "store.h"
#include "cluster.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clsend.h"
#include "clstate.h"
#include "claskfill.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock, three collections (users eager, plain not, gone dropped) - */
struct cl_state cl_C;
static long long now = 1000000;
static const char *names[3] = { "users", "plain", "gone" };
static char hts[3];
int compat_log_level = L_NOTICE;

long long cl_now_ms(void) { return now; }
int pc_store_count(void) { return 3; }
int pc_store_live(int i) { return i != 2; }
const char *pc_store_name(int i) { return names[i]; }
pcache_htable_t *pc_store_ht(int i) { return (pcache_htable_t *)(void *)&hts[i]; }
int pc_store_eager_enabled(pcache_htable_t *ht)
{
	return ht == (pcache_htable_t *)(void *)&hts[0] || ht == (pcache_htable_t *)(void *)&hts[2];
}
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }

static int n_sent;
static unsigned char last[300];
static size_t last_n;

int clsend_live(struct clpeers *pt, const unsigned char *msg, size_t n, long long t)
{
	(void)pt; (void)t;
	n_sent++;
	last_n = n < sizeof last ? n : sizeof last;
	memcpy(last, msg, last_n);
	return 1;
}

static struct peer *add_peer(int last_octet, int live)
{
	struct peer *p = &C.pt.peers[C.pt.n_peers++];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)last_octet), 6480);
	p->node = last_octet;
	p->last_seen_ms = live ? now : now - 2 * PEER_UP_MS;
	return p;
}

static size_t ask(unsigned char *m, const char *col, int claim)
{
	size_t cl = strlen(col);

	m[0] = M_ASKFILL;
	m[1] = (unsigned char)(claim >= 0 ? claim : (int)cl);
	memcpy(m + 2, col, cl);
	return 2 + cl;
}

int main(void)
{
	unsigned char m[300];
	struct peer *p11, *p12;
	pc_addr stranger;
	long long t0 = now;
	int i;

	/* ---- A: pc_cluster_ask_fill arms only an eager, live collection of a clustered node */
	pc_cluster_ask_fill("users", 5);
	now = t0 + 3000;
	askfill_tick(now);
	CHK(n_sent == 0, "A: not clustered: nothing armed");
	C.enabled = 1;
	now = t0;
	pc_cluster_ask_fill("plain", 5);
	pc_cluster_ask_fill("gone", 4);
	pc_cluster_ask_fill("user", 4);
	pc_cluster_ask_fill("users", 5);
	p11 = add_peer(11, 0);
	now = t0 + 2999;
	askfill_tick(now);
	CHK(n_sent == 0, "A: 2999 ms after the ask: not yet (3 s, past the forget's 2 s)");
	now = t0 + 3000;
	askfill_tick(now);
	CHK(n_sent == 0, "A: due, but no peer live: held");
	p11->last_seen_ms = now;
	now += 10;
	askfill_tick(now);
	CHK(n_sent == 1 && last_n == 7 && last[0] == M_ASKFILL && last[1] == 5 && !memcmp(last + 2, "users", 5),
		"A: a peer live: [M_ASKFILL][5]users sent - plain (not eager), gone (dropped), user (none) never armed");

	/* ---- B: three sends, 3 s apart, then disarmed */
	p11->last_seen_ms = now + 20000;
	now += 2999;
	askfill_tick(now);
	CHK(n_sent == 1, "B: 2999 ms after the first: no repeat yet");
	now += 1;
	askfill_tick(now);
	CHK(n_sent == 2, "B: 3 s after: the second");
	for (i = 0; i < 5; i++) {
		now += 3000;
		askfill_tick(now);
	}
	CHK(n_sent == 3, "B: one more, then none: three sends in all (%d)", n_sent);
	pc_cluster_ask_fill("users", 5);
	now += 3000;
	askfill_tick(now);
	CHK(n_sent == 4, "B: asked again: armed again");

	/* ---- C: handle_askfill */
	p12 = add_peer(12, 0);
	pc_addr_from_v4(&stranger, htonl(0x0a000063u), 6480);
	p11->repl_cursor[0] = 7;
	p11->repl_bfcycle[0] = 1;
	handle_askfill(m, ask(m, "users", -1), &stranger);
	handle_askfill(m, ask(m, "users", -1), &p12->addr);
	handle_askfill(m, 1, &p11->addr);
	handle_askfill(m, ask(m, "users", 6), &p11->addr);
	handle_askfill(m, ask(m, "plain", -1), &p11->addr);
	handle_askfill(m, ask(m, "nope", -1), &p11->addr);
	CHK(!p11->askfill[0] && !p11->askfill[1] && !p12->askfill[0] && p11->repl_cursor[0] == 7,
		"C: a stranger, a silent peer, a short frame, a length past the frame, not eager, unknown: none taken");
	handle_askfill(m, ask(m, "users", -1), &p11->addr);
	CHK(p11->askfill[0] == 1 && p11->repl_cursor[0] == 0 && p11->repl_bfcycle[0] == 0,
		"C: node 11 asks for users: armed, its sweep restarted from the first bucket");
	p11->repl_cursor[0] = 9;
	handle_askfill(m, ask(m, "users", -1), &p11->addr);
	CHK(p11->repl_cursor[0] == 9, "C: asked again while sending: ignored, the sweep keeps its place");

	printf("claskfilltest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

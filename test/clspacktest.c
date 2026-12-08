/* clspacktest.c - the write-path push's other halves (clspack.c): only a full ack drops a
 * non-holder's copies, the drop's record walk, the next live holder's order, the flush timer. */
#include <arpa/inet.h>
#include <stdio.h>
#include <string.h>
#include "compat/ipc.h"
#include "core/pcache_htable.h"
#include "daemon.h"
#include "store.h"
#include "cluster.h"
#include "clpeers.h"
#include "clpush.h"
#include "clrpt.h"
#include "clstate.h"
#include "clspack.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, the spread set, the store, the flush calls ---- */
struct cl_state cl_C;

static long long now = 1000000;
static int open_groups = 1, rpcs, flushes, rpt_flushes, wal_dels, removes_main, removes_other;
static int resize;                     /* the collection's table is being resized */
static unsigned long long last_below;
static char ht_main[8], ht_other[8];
static char wal_col[300];

long long cl_now_ms(void) { return now; }
int pc_worker_id(void) { return 2; }
int clpush_open(const struct clpush *p) { (void)p; return open_groups; }
void clrpt_flush(void) { rpt_flushes++; }
void cl_wgroup_send_cb(struct wgroup *g, void *ctx) { (void)g; (void)ctx; }

void clpush_flush_mine(struct clpush *p, int tidx, long long t, clpush_send_fn send, void *ctx)
{
	(void)p; (void)ctx;
	CHK(tidx == 2 && t == now && send == cl_wgroup_send_cb,
		"  the flush runs as worker 2, with the cluster's sender");
	flushes++;
}

int ipc_send_rpc_all(ipc_rpc_f fn, void *param)
{
	rpcs++;
	fn(0, param);                      /* as each thread would */
	return 0;
}

/* slot 7 is held by nodes 2, 4 and 5; slot 8 by none */
int pc_spread_in_set(unsigned slot, int node_id, int k)
{
	(void)k;
	return slot == 7 && (node_id == 2 || node_id == 4 || node_id == 5);
}

pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	return nlen == 1 && name[0] == 'a' ? (pcache_htable_t *)ht_main : NULL;
}

pcache_htable_t *pc_store_del_order(pcache_htable_t *ht, pcache_htable_t **second)
{
	*second = resize ? (pcache_htable_t *)ht_other : NULL;
	return ht;
}

/* key "x..." is no longer held (or newer): 0; anything else removed */
int pcache_ht_remove_below(pcache_htable_t *ht, const str *key, unsigned long long below)
{
	last_below = below;
	if ((char *)ht == ht_other) {
		removes_other++;
		return 1;
	}
	removes_main++;
	return key->s[0] == 'x' ? 0 : 1;
}

void pc_wal_del(const char *col, const char *key, int klen)
{
	(void)key; (void)klen;
	snprintf(wal_col, sizeof wal_col, "%s", col);
	wal_dels++;
}

/* one non-holder record: [collen][klen2][ver8][col][key] */
static size_t rec(unsigned char *p, const char *col, const char *key, unsigned long long ver)
{
	size_t cl = strlen(col), kl = strlen(key);
	int b;

	p[0] = (unsigned char)cl;
	p[1] = (unsigned char)(kl >> 8);
	p[2] = (unsigned char)kl;
	for (b = 0; b < 8; b++)
		p[3 + b] = (unsigned char)(ver >> (56 - 8 * b));
	memcpy(p + 11, col, cl);
	memcpy(p + 11 + cl, key, kl);
	return 11 + cl + kl;
}

static void set_peer(int i, int node, int live)
{
	struct peer *p = &C.pt.peers[i];

	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)(i + 1)), 6480);
	p->node = node;
	p->last_seen_ms = live ? now : now - PEER_UP_MS;
}

int main(void)
{
	unsigned char buf[256];
	struct clpush_ack a;
	size_t n = 0;

	printf("--- A: only a full ack drops\n");
	n += rec(buf + n, "a", "k1", 5);
	n += rec(buf + n, "a", "x2", 6);
	n += rec(buf + n, "b", "k3", 7);
	n += rec(buf + n, "a", "k4", 0);
	n += rec(buf + n, "a", "k5", 9);
	memset(&a, 0, sizeof a);
	a.nh = buf;
	a.nhlen = n;
	a.count = 10;
	a.nhcount = 5;
	spread_ack_drop(&a, 9);
	CHK(removes_main == 0 && C.px.spread_ack_kept == 5 && C.px.spread_ack_short == 5,
		"9 of 10 stored: the group's 5 copies kept, counted short");
	spread_ack_drop(&a, 10);
	CHK(removes_main == 3 && wal_dels == 2 && C.px.spread_ack_dropped == 2 &&
		!strcmp(wal_col, "a") && last_below == 10,
		"all stored: k1 and k5 dropped and logged, below their version + 1; x2 not held; "
		"another collection's and a version-0 record left");
	resize = 1;
	removes_main = removes_other = wal_dels = 0;
	spread_ack_drop(&a, 10);
	CHK(removes_main == 3 && removes_other == 3 && wal_dels == 2,
		"a resize's second table: its copy removed too, logged once");
	resize = 0;
	removes_main = wal_dels = 0;
	a.nhlen = n - 1;
	spread_ack_drop(&a, 10);
	CHK(removes_main == 2 && wal_dels == 1, "a record cut short ends the walk");
	a.nhlen = 10;
	spread_ack_drop(&a, 10);
	CHK(removes_main == 2, "under one header: nothing");

	printf("--- B: the next holder\n");
	C.node_id = 2;
	set_peer(0, 3, 1);
	set_peer(1, 4, 1);
	set_peer(2, 2, 1);
	set_peer(3, 5, 1);
	set_peer(4, 6, 1);
	C.pt.n_peers = 5;
	CHK(spread_next_holder(7, 2, 0) == 4, "the first live holder in peer order, never self: 4");
	CHK(spread_next_holder(7, 2, 4) == 5, "after 4: 5");
	CHK(spread_next_holder(7, 2, 5) == 0, "after 5: none left");
	CHK(spread_next_holder(7, 2, 3) == -1, "after a non-holder: -1");
	set_peer(1, 4, 0);
	CHK(spread_next_holder(7, 2, 0) == 5 && spread_next_holder(7, 2, 4) == -1,
		"4 not live: 5 first, and 4 is no holder now");
	CHK(spread_next_holder(8, 2, 0) == 0, "a slot nobody holds: 0");

	printf("--- C: the flush timer\n");
	repl_flush_due(now);
	CHK(rpcs == 1 && flushes == 1 && rpt_flushes == 1, "every thread asked to flush its own");
	repl_flush_due(now + REPL_FLUSH_MS - 1);
	CHK(rpcs == 1, "again within REPL_FLUSH_MS: not");
	now += REPL_FLUSH_MS;
	repl_flush_due(now);
	CHK(rpcs == 2, "at REPL_FLUSH_MS: again");
	open_groups = 0;
	repl_flush_due(now + 100);
	CHK(rpcs == 2, "no open group: nothing to ask");

	printf("clspacktest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

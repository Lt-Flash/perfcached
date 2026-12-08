/* clresynctest.c - resync and rejoin (clresync.c): the resync source, a survivor's "short of
 * deletes" judgement and its SURVIVOR_STILL_MS wait, the survivor pick, the copy's verification
 * and the sliced drop, over a stub peer table and stub fleet marks. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "upstream.h"
#include "metrics.h"
#include "rdb.h"
#include "ackstate.h"
#include "daemon.h"
#include "cluster.h"
#include "clackf.h"
#include "clboot.h"
#include "clinit.h"
#include "clpeers.h"
#include "clrecon.h"
#include "clstate.h"
#include "clfwdh.h"
#include "clresync.h"
#include "clrecwalk.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, node state, the fleet's marks, the store ---- */
struct cl_state cl_C;
int self_survivor_wait_ms, self_test_reconcile;
int compat_log_level = L_NOTICE;

static long long now = 50000000;
static int node_st, restarts, rdb_held, rdb_busy, rearms, binds = 2, removed;
static int witness[8];                 /* by node */
static int have_mark[0x20][400];       /* [member][oid] */
static uint64_t mark[0x20][400];
static long long moved_at[0x20];
static char hts[2];

long long cl_now_ms(void) { return now; }
long long cl_witness_grace_ms(void) { return 20000; }
long pc_metrics_uptime(void) { return 100; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
void pc_node_state_set(int st) { node_st = st; }
void pc_daemon_restart_from_files(void) { restarts++; }
void pc_rdb_hold(int on) { rdb_held = on; }
int pc_rdb_busy(void) { return rdb_busy; }
void clboot_rearm(struct clboot *b, long long t) { (void)b; (void)t; rearms++; }
int is_witness(const struct peer *p) { return witness[p->node]; }
struct peer *peer_by_node(int node)
{
	int i;

	for (i = 0; i < C.pt.n_peers; i++)
		if (C.pt.peers[i].node == node)
			return &C.pt.peers[i];
	return NULL;
}

/* a member is its identity's first byte */
uint64_t clinit_fnv1a64(const unsigned char *p, size_t n) { (void)n; return p[0]; }

/* oid 100's highest mark is 50; oid 200 has none; oid 300's is 30 but this node applied to 40 */
uint64_t pc_ack_fleet_max(uint64_t oid, uint32_t sincarn, const uint64_t *members, int n)
{
	(void)sincarn; (void)members; (void)n;
	return oid == 100 ? 50 : oid == 300 ? 30 : 0;
}

int pc_ack_known(uint64_t oid, uint32_t incarn, uint64_t *applied, uint64_t *hi)
{
	(void)incarn;
	*applied = 0;
	*hi = 40;
	return oid == 300;
}

int pc_ack_fleet_mark(uint64_t member, uint64_t oid, uint32_t sincarn, uint64_t *m)
{
	(void)sincarn;
	*m = mark[member][oid];
	return have_mark[member][oid];
}

int pc_ack_fleet_moved(uint64_t member, uint64_t oid, uint32_t sincarn, long long *moved)
{
	(void)oid; (void)sincarn;
	*moved = moved_at[member];
	return 1;
}

int pc_ack_fleet_each(clackf_each_cb cb, void *ctx)
{
	cb(0x11, 1, 100, 1, 0, ctx);
	cb(0x12, 1, 100, 1, 0, ctx);
	cb(0x11, 1, 200, 1, 0, ctx);
	cb(0x11, 1, 300, 1, 0, ctx);
	return 0;
}

/* the store: collection 0 is not eager; collection 1's scan hands "r1" (recovered), "n1"
 * (written since) and "m1" (recovered, with a write-through mark held) */
int pc_store_count(void) { return 2; }
pcache_htable_t *pc_store_ht(int i) { return (pcache_htable_t *)&hts[i]; }
int pc_store_live(int i) { (void)i; return 1; }
int pc_store_eager_enabled(pcache_htable_t *ht) { return (char *)ht == &hts[1]; }
const char *pc_store_name(int i) { return i ? "c1" : "c0"; }
int pc_upstream_binds(const char *col, size_t collen) { (void)col; (void)collen; return binds; }
int pc_upstream_mark_held(const char *col, size_t collen, const char *k, size_t kl)
{
	(void)col; (void)collen; (void)kl;
	return k[0] == 'm';
}
int rec_held(unsigned int wtick) { return wtick == 7; }
int pcache_ht_getmeta(pcache_htable_t *ht, const str *key, unsigned long long *ver,
		unsigned int *wt)
{
	(void)ht;
	*ver = 1;
	*wt = key->s[0] == 'n' ? 1 : 7;
	return 0;
}
int store_remove(pcache_htable_t *ht, const str *k) { (void)ht; (void)k; removed++; return 1; }

static int scan_parts = 1;
int pc_store_scan(pcache_htable_t *ht, unsigned int *cursor, unsigned int max_buckets,
		unsigned int flags, pcache_iter_cb cb, void *ctx)
{
	static const char *const keys[] = { "r1", "n1", "m1" };
	unsigned int i;

	(void)ht; (void)max_buckets; (void)flags;
	for (i = 0; i < 3; i++) {
		str k = { (char *)keys[i], 2 };

		cb(&k, NULL, 0, ctx);
	}
	*cursor = --scan_parts > 0 ? *cursor + 1 : 0;
	return 0;
}

/* peer slot @i: node @node, READY, live, @entries records, up since @boot_ms */
static struct peer *peer(int i, int node, unsigned int entries, long long boot_ms)
{
	struct peer *p = &C.pt.peers[i];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)node), 6480);
	p->node = node;
	p->nstate = PC_NST_READY;
	p->last_seen_ms = now;
	p->entries = entries;
	p->boot_ms = boot_ms;
	p->has_ident = 1;
	p->acks = 1;
	p->ident[0] = (unsigned char)(0x10 + node);
	p->incarn = 4;
	if (C.pt.n_peers <= i)
		C.pt.n_peers = i + 1;
	return p;
}

int main(void)
{
	long long self_boot = now - 100000, old = self_boot - 60000;
	struct peer *p, *a, *b;
	struct spcs s;
	int whole, wait, i;

	printf("--- A: the resync source\n");
	peer(0, 1, 500, old);
	peer(1, 2, 900, old);
	peer(2, 3, 5000, now - 19999);
	peer(3, 4, 6000, self_boot + 20001);
	CHK(resync_source(now) == &C.pt.peers[1], "the fullest of those up long enough (node 2); "
		"one up under the grace and one younger than this node by more are not");
	C.pt.peers[1].nstate = PC_NST_RECOVERING;
	CHK(resync_source(now) == &C.pt.peers[0], "a RECOVERING peer is not");
	C.pt.peers[0].last_seen_ms = now - PEER_UP_MS;
	CHK(resync_source(now) == NULL, "nor one not heard for PEER_UP_MS");
	peer(0, 1, 0, old);
	peer(1, 2, 900, 0);
	CHK(resync_source(now) == NULL, "nor an empty one, nor one with no boot time");
	peer(3, 4, 6000, self_boot + 20000);
	CHK(resync_source(now) == &C.pt.peers[3], "younger by exactly the grace is (node 4)");
	C.pt.n_peers = 0;

	printf("--- B: the spaces in question\n");
	s.n = 0;
	pc_ack_fleet_each(spcs_cb, &s);
	CHK(s.n == 3 && s.v[0].oid == 100 && s.v[2].oid == 300, "each (oid, incarnation) once: 3");
	s.n = 0;
	for (i = 0; i < 256; i++)
		if (spcs_cb(0, 0, (uint64_t)i, 1, 0, &s))
			break;
	CHK(s.n == 256 && spcs_cb(0, 0, 999, 1, 0, &s) == 1 && spcs_cb(0, 0, 5, 1, 0, &s) == 0,
		"256 spaces at most: a new one stops the walk, a known one does not");

	printf("--- C: short of deletes\n");
	s.n = 0;
	pc_ack_fleet_each(spcs_cb, &s);
	s.v[s.n].oid = 0x11;
	s.v[s.n++].incarn = 4;             /* its own run's space, never judged */
	p = peer(0, 1, 100, old);          /* member 0x11 */
	p->has_ident = 0;
	CHK(peer_short(p, &s, now, 1) == 0, "no identity: nothing to judge it by");
	p->has_ident = 1;
	p->acks = 0;
	CHK(peer_short(p, &s, now, 1) == 0, "no acks: nothing to judge it by");
	p->acks = 1;
	have_mark[0x11][100] = have_mark[0x11][300] = 1;
	mark[0x11][100] = 50;
	mark[0x11][300] = 40;
	CHK(peer_short(p, &s, now, 0) == 0, "marks at the heads (50; 300's raised to what this node "
		"applied, 40): not short");
	mark[0x11][300] = 39;
	moved_at[0x11] = now - 3000;
	CHK(peer_short(p, &s, now, 0) == 1, "one below a head and still for SURVIVOR_STILL_MS: short");
	moved_at[0x11] = now - 2999;
	CHK(peer_short(p, &s, now, 0) == -1, "below it but moved 2999 ms ago: undecided");
	CHK(peer_short(p, &s, now, 1) == 0, "the same at the final ask: moving, not short");
	mark[0x11][300] = 40;
	have_mark[0x11][100] = 0;
	CHK(peer_short(p, &s, now, 0) == -1 && peer_short(p, &s, now, 1) == 1,
		"no mark yet for a space with a head: undecided, and short at the final ask");
	have_mark[0x11][100] = 1;

	printf("--- D: the survivor\n");
	a = peer(0, 1, 1000, old);         /* member 0x11 */
	b = peer(1, 2, 800, old);          /* member 0x12 */
	peer(2, 3, 2000, old);             /* no witness */
	peer(3, 4, 3000, old)->nstate = PC_NST_RECOVERING;
	witness[1] = witness[2] = witness[4] = 1;
	have_mark[0x12][100] = have_mark[0x12][300] = 1;
	mark[0x12][100] = 50;
	mark[0x12][300] = 40;
	CHK(survivor(now, &whole, &wait) == a && whole && !wait && C.surv_since == 0,
		"both whole: the fullest witness (node 1), never a non-witness or a RECOVERING one");
	mark[0x11][300] = 39;
	moved_at[0x11] = 0;
	CHK(survivor(now, &whole, &wait) == b && whole && !wait,
		"node 1 short: node 2, though it holds fewer");
	mark[0x12][300] = 39;
	moved_at[0x12] = 0;
	CHK(survivor(now, &whole, &wait) == a && !whole && !wait,
		"both short: the fullest, and not whole");
	mark[0x12][300] = 40;
	mark[0x11][300] = 40;
	have_mark[0x11][100] = 0;          /* node 1 undecided, holding more than node 2 */
	CHK(survivor(now, &whole, &wait) == NULL && wait && C.surv_since == now,
		"node 1 undecided and fuller than the best judged: wait");
	now += 2999;
	CHK(survivor(now, &whole, &wait) == NULL && wait, "2999 ms on: still");
	now += 1;
	CHK(survivor(now, &whole, &wait) == b && whole && !wait && C.surv_since == 0,
		"at SURVIVOR_STILL_MS the missing mark reads as short: node 2");
	a->entries = 700;
	CHK(survivor(now, &whole, &wait) == b && !wait, "undecided but holding fewer: no wait");
	a->entries = 1000;
	C.surv_since = now - 4 * 3000 - 1;
	CHK(survivor(now, &whole, &wait) == NULL && wait && C.surv_since == now,
		"an earlier pass's first ask, 12 s old, is not this pick's");
	have_mark[0x11][100] = 1;
	mark[0x11][300] = 40;
	C.surv_since = 0;
	witness[1] = witness[2] = 0;
	CHK(survivor(now, &whole, &wait) == NULL && !whole && !wait, "no witness: none");
	witness[1] = witness[2] = 1;

	printf("--- E: rejoin, and the copy verified\n");
	rejoin_begin(b, 1);
	CHK(C.boot_prefer == 2 && C.rejoin_on == 1 && C.rejoin_whole == 1 && C.st.rejoins == 1 &&
		rdb_held == 1 && C.resync_on == 1 && C.st.resyncing == 1 && node_st == PC_NST_RECOVERING,
		"begun: node 2 preferred, snapshots held, RECOVERING");
	C.rejoin_src = 2;
	C.rejoin_end_ms = now - 1000;
	C.rejoin_ncand = 2;
	C.rejoin_cand[0] = 1;
	C.rejoin_cand[1] = 2;
	C.rejoin_inc[0] = 3;
	C.rejoin_inc[1] = 4;
	b->alive_ms = C.rejoin_end_ms;
	rejoin_verify();
	CHK(C.rejoin_src == 2 && restarts == 0, "not heard since the copy ended: wait");
	now += PEER_UP_MS - 1000;
	rejoin_verify();
	CHK(C.rejoin_on == -1 && restarts == 1, "PEER_UP_MS without it: start again from files");
	C.rejoin_on = 1;
	C.rejoin_end_ms = now - 1000;
	b->alive_ms = now;
	b->incarn = 5;
	rejoin_verify();
	CHK(C.rejoin_on == -1 && restarts == 2, "heard at another incarnation: from files");
	b->incarn = 4;
	witness[2] = 0;
	rejoin_verify();
	CHK(restarts == 3, "no longer a witness: from files");
	witness[2] = 1;
	C.rejoin_cand[1] = 7;
	rejoin_verify();
	CHK(restarts == 4, "not among the candidates picked: from files");
	C.rejoin_cand[1] = 2;
	node_st = 0;
	C.reconcile_on = 1;
	C.cfg_eager = 1;
	rejoin_verify();
	CHK(C.rejoin_src == 0 && C.decide_on == 1 && C.decide_ms == now && node_st == 0,
		"still the survivor, a pass open: it rules first");
	C.rejoin_src = 2;
	C.reconcile_on = 0;
	rejoin_verify();
	CHK(C.rejoin_src == 0 && node_st == PC_NST_READY, "no pass open: READY");
	node_st = 0;
	C.role = PC_ROLE_JOINING;
	decide_end(NULL);
	CHK(!C.decide_on && node_st == 0, "the hold ended while joining: no READY");
	C.role = PC_ROLE_JOINING + 1;
	decide_end("x");
	CHK(node_st == PC_NST_READY, "a member: READY");

	printf("--- F: the sliced drop\n");
	C.rejoin_on = 1;
	rdb_busy = 1;
	resync_step(now);
	CHK(removed == 0 && C.resync_on == 1, "a snapshot still walking: wait for it");
	rdb_busy = 0;
	scan_parts = 2;
	resync_step(now - 2);
	CHK(removed == 1 && C.resync_dropped_now == 1 && C.rec_col == 1 && C.rec_cursor == 1 &&
		C.resync_on == 1, "2 ms gone: one slice - the recovered key dropped, the one written "
		"since and the one with its mark held kept");
	binds = 1;
	C.recon.may_walk = 1;
	resync_step(now);
	CHK(removed == 3 && C.st.resync_dropped == 3 && C.resync_on == 0 && C.reconcile_on == 0 &&
		C.resync_floor == 1 && rearms == 1 && C.recon.may_walk == 0,
		"not write-through: the marked one goes too; done, the pull rearmed");

	printf("clresynctest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

/* clrebaltest.c - placement maintenance (clrebal.c): the rebalancer's verdict (too small, in band,
 * shed and how much, to whom) as pc_cluster_rebalance reports it, the reshard walk's gate, and the
 * possess probe's refusals, over stub peers and a stub run_migration. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "cluster.h"
#include "clmap.h"
#include "clpeers.h"
#include "clpend.h"
#include "clspread.h"
#include "clstate.h"
#include "clmigrun.h"
#include "clreq.h"
#include "clsweep.h"
#include "cltomb.h"
#include "clspack.h"
#include "clpullsrv.h"
#include "clrebal.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, this node's use, the peers' runs, the pending slots ---- */
struct cl_state cl_C;
int compat_log_level = L_NOTICE;

static long long now = 3000000;
static unsigned int my_total_mb = 1000, my_live_kb = 800000;
static int runs, run_mode, run_node, run_moves, shard_col, notes, tombs, eagers;
static long long run_budget;
static int slots_ok = 1, fill_ok = 1, releases, seals;
static struct pending slot;
static char ht0[8];

long long cl_now_ms(void) { return now; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
void beat_pump(void) {}
unsigned int self_total_mb(void) { return my_total_mb; }
unsigned int self_live_kb(void) { return my_live_kb; }
/* per mille of the total, straight from the two numbers */
unsigned int live_per_mille(unsigned int live_kb, unsigned int total_mb)
{
	return total_mb ? live_kb / total_mb : 0;
}
void shard_note_change(void) { notes++; }
void tomb_catchup_tick(void) { tombs++; }
void eager_repl_tick(void) { eagers++; }
int pc_cluster_replicas(void) { return 0; }
int pc_node_state(void) { return PC_NST_READY; }
int pc_shard_grace(void) { return 0; }
int cl_map_usable(void) { return 0; }
const struct pc_clmap *cl_map(void) { return NULL; }
int clspread_short_step(struct clspread_short *s, int k, int ready, int in_grace, int live)
{
	(void)s; (void)k; (void)ready; (void)in_grace; (void)live;
	return CLSPREAD_QUIET;
}
int clspread_short_now(const struct clspread_short *s) { (void)s; return 0; }
int clspread_settled(int k, int in_grace, const struct pc_clmap *m, int self_id,
		const struct clpeers *pt, int c, long long t)
{
	(void)k; (void)in_grace; (void)m; (void)self_id; (void)pt; (void)c; (void)t;
	return 0;
}
int clspread_hold(unsigned int *settled_for, unsigned int *cursor, int settled)
{
	(void)settled_for; (void)cursor;
	return settled;
}
int clspread_reclaim_candidate(const char *key, int klen, int k) { (void)key; (void)klen; (void)k; return 0; }
int spread_next_holder(unsigned int s, int k, int after) { (void)s; (void)k; (void)after; return 0; }
int pcache_ht_iter_meta_from(pcache_htable_t *ht, unsigned int *cursor, pcache_iter_meta_cb cb,
		void *ctx)
{
	(void)ht; (void)cursor; (void)cb; (void)ctx;
	return 0;
}
int pc_store_count(void) { return 1; }
int pc_store_live(int i) { (void)i; return 1; }
pcache_htable_t *pc_store_ht(int i) { (void)i; return (pcache_htable_t *)ht0; }
const char *pc_store_name(int i) { (void)i; return "c"; }
int pc_store_eager_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return shard_col; }
struct peer *peer_by_node(int node) { return node == 2 ? &C.pt.peers[0] : NULL; }

int run_migration(struct peer *to, long long budget, int mode, unsigned int since,
		const char *only_col, int *clean, unsigned int *cursor, int incl_passive)
{
	(void)since; (void)only_col; (void)clean; (void)cursor; (void)incl_passive;
	runs++;
	run_mode = mode;
	run_node = to->node;
	run_budget = budget;
	C.px.migrated_out += (unsigned long long)run_moves;
	return mode == 1 && to->node == 2;
}

uint32_t pend_alloc(int kind, int expect, int extra_ms, struct pending **out)
{
	(void)extra_ms;
	if (!slots_ok || kind != PC_DONE_POSSESS || expect != 1)
		return 0;
	*out = &slot;
	return 0x77;
}
void clpend_release(struct clpend *p, struct pending *s) { (void)p; (void)s; releases++; }
int clpend_fill(struct clpend *p, struct pending *s, uint32_t req, const struct clpend_fill *f)
{
	(void)p; (void)s; (void)f;
	return fill_ok && req == 0x77;
}
size_t build_pull_req(unsigned char *msg, size_t cap, uint32_t req, const char *col,
		size_t collen, const char *key, size_t klen)
{
	(void)cap; (void)col; (void)collen; (void)key; (void)klen;
	msg[0] = (unsigned char)req;
	return 1;
}
int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	(void)n;
	seals += to == &C.pt.peers[0].addr && pt[0] == 0x77;
	return 0;
}

/* peer slot @i: node @node at @util per mille of @total_mb, @free_mb free */
static void peer(int i, int node, unsigned int util, unsigned int total_mb, unsigned int free_mb)
{
	struct peer *p = &C.pt.peers[i];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)node), 6480);
	p->node = node;
	p->last_seen_ms = now;
	p->total_mb = total_mb;
	p->live_kb = util * total_mb;
	p->free_mb = free_mb;
	if (C.pt.n_peers <= i)
		C.pt.n_peers = i + 1;
}

static struct pc_rebalance rb_now(void)
{
	struct pc_rebalance r;

	pc_cluster_rebalance(&r);
	return r;
}

int main(void)
{
	struct pc_rebalance r;
	static char big[300];

	printf("--- A: the rebalancer's verdict\n");
	r = rb_now();
	CHK(r.settled && !strcmp(r.reason, "no rebalance tick yet"), "before a tick: %s", r.reason);
	pc_rebalance_tick();
	CHK(tombs == 0 && eagers == 0, "the cluster off: nothing runs");
	C.enabled = 1;
	pc_rebalance_tick();
	r = rb_now();
	CHK(tombs == 1 && eagers == 1 && r.settled && r.settled_since > 0 &&
		!strcmp(r.reason, "no live peer to level against"), "no peer: settled (%s); the "
		"delete catch-up and the sweep run first", r.reason);
	peer(0, 2, 480, 1000, 10);
	peer(1, 3, 500, 1000, 10);
	my_live_kb = 500 * 1000;
	pc_rebalance_tick();
	r = rb_now();
	CHK(r.settled && !strcmp(r.reason, "within band: this node 50.0%, fleet mean 49.3% (sheds "
		"only above mean + 5%)"), "%s", r.reason);
	my_live_kb = 565 * 1000;
	pc_rebalance_tick();
	r = rb_now();
	CHK(r.settled && runs == 0 && strstr(r.reason, "56.5%, fleet mean 51.5%"),
		"exactly 50 per mille above the mean: still in band (%s)", r.reason);
	peer(0, 2, 300, 1000, 10);
	peer(1, 3, 300, 1000, 20);
	my_live_kb = 800 * 1000;
	run_moves = 7;
	pc_rebalance_tick();
	r = rb_now();
	CHK(runs == 1 && run_mode == 0 && run_node == 3 && run_budget == 4 << 20,
		"80%% against 30%% and 30%%: shed to the tie with more free space (node %d), 4 MB "
		"at most", run_node);
	CHK(!r.settled && r.settled_since == 0 && r.moved_records == 7 && r.ticks_shed == 1 &&
		r.last_move > 0 && !strcmp(r.reason, "shedding up to 4096 KB to node 3 (this node "
		"80.0%, fleet mean 46.6%)"), "%s", r.reason);
	my_total_mb = 6;
	my_live_kb = 800 * 6;
	run_moves = 0;
	pc_rebalance_tick();
	r = rb_now();
	CHK(runs == 2 && run_budget == 2 << 20 && r.moved_records == 7 && r.ticks_shed == 2,
		"only the excess: (800 - 466) x 6 MB / 1000 = 2 MB; nothing moved, nothing added");
	my_total_mb = 1;
	my_live_kb = 800;
	pc_rebalance_tick();
	r = rb_now();
	CHK(runs == 2 && r.settled && strstr(r.reason, "within band"),
		"an excess under 1 MB: nothing to shed, reported in band");
	C.pt.peers[0].last_seen_ms = now - PEER_UP_MS;
	C.pt.peers[1].total_mb = 0;
	pc_rebalance_tick();
	r = rb_now();
	CHK(!strcmp(r.reason, "no live peer to level against"),
		"a quiet peer and one with no size reported: not counted");
	C.pt.peers[0].last_seen_ms = now;
	C.pt.peers[1].total_mb = 1000;

	printf("--- B: the reshard walk\n");
	my_total_mb = 1000;
	my_live_kb = 300 * 1000;
	runs = 0;
	pc_rebalance_tick();
	CHK(runs == 0, "no shard collection: no reshard walk");
	shard_col = 1;
	pc_rebalance_tick();
	CHK(runs == 2 && notes == 1, "one walk per live peer; a walk that moved keeps the grace open");
	shard_col = 0;

	printf("--- C: the possess probe\n");
	seals = 0;
	CHK(possess_probe("c", 1, "k", 1, 2) == 0x77 && seals == 1 && C.st.pull_sent == 1,
		"asked of the holder: a pull ask under a POSSESS slot");
	CHK(possess_probe("c", 1, "k", 1, 9) == 0, "no such holder: not asked");
	CHK(possess_probe(big, 40, "k", 1, 2) == 0 && releases == 1,
		"a name the slot cannot carry back: the slot released, not asked");
	CHK(possess_probe("c", 1, big, 256, 2) == 0 && releases == 2, "nor a key it cannot carry");
	CHK(possess_probe(big, 256, "k", 1, 2) == 0 && releases == 2, "over 255: refused at once");
	slots_ok = 0;
	CHK(possess_probe("c", 1, "k", 1, 2) == 0, "no slot: not asked");
	slots_ok = 1;
	fill_ok = 0;
	CHK(possess_probe("c", 1, "k", 1, 2) == 0 && seals == 1, "a slot gone before its fill: not "
		"asked");
	fill_ok = 1;
	C.enabled = 0;
	CHK(possess_probe("c", 1, "k", 1, 2) == 0, "the cluster off: not asked");

	printf("clrebaltest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

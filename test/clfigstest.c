/* clfigstest.c - the fleet's figures (clfigs.c) over a real clfleet: a peer's collection blocks
 * merged and cut after COLS_STALE_MS, this node's blocks and entries, the fleet column by basis and
 * its five-minute window (keys, baselines), the replication planes' figures. */
#include <arpa/inet.h>
#include <stdio.h>
#include <string.h>
#include "core/pcache_htable.h"
#include "store.h"
#include "winctr.h"
#include "cluster.h"
#include "clfleet.h"
#include "clmemb.h"
#include "clpeers.h"
#include "clrp.h"
#include "clrpt.h"
#include "clstate.h"
#include "clfigs.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock, the collections and their totals, the window, the planes - */
struct cl_state cl_C;
static long long now = 1000000;
static int nstores = 3, replicas = 2, win_refuse11;
static char hts[40];
static pcache_ht_totals_t tot[40], ctot[40];
static char names[40][16];
static char lastkey[96];

long long cl_now_ms(void) { return now; }
int pc_store_count(void) { return nstores; }
int pc_store_live(int i) { return i != 1; }
const char *pc_store_name(int i) { return names[i]; }
pcache_htable_t *pc_store_ht(int i) { return (pcache_htable_t *)(void *)&hts[i]; }
int pc_cluster_replicas(void) { return replicas; }

void pcache_ht_totals(pcache_htable_t *ht, pcache_ht_totals_t *t) { *t = tot[(char *)ht - hts]; }
void pcache_ht_totals_client(pcache_htable_t *ht, pcache_ht_totals_t *t) { *t = ctot[(char *)ht - hts]; }

/* the window gives half of the counter; node 11's keys have no baseline when asked */
long long pc_win_delta(const char *key, unsigned long long cur, int from_zero, unsigned int *secs)
{
	(void)from_zero; (void)secs;
	if (!strncmp(key, "fleet.self.", 11) && strstr(key, ".hits"))
		snprintf(lastkey, sizeof lastkey, "%s", key);
	if (win_refuse11 && !strncmp(key, "fleet.11.", 9))
		return -1;
	return (long long)(cur / 2);
}

void clrp_figures(struct clrp_figures *f)
{
	f->peers_direct = 3;
	f->sent_direct = 11;
	f->sent_cluster = 12;
	f->rx_groups = 13;
	f->rx_refused = 14;
	f->sent_tcp = 15;
}

void clrpt_figures(struct clrpt_figs *f)
{
	memset(f, 0, sizeof *f);
	f->fallbacks = 21;
	f->lost_frames = 22;
	f->rx_frames = 23;
	f->connects = 24;
	f->connect_fail = 25;
}

static struct clmemb_col col(uint64_t hash, uint64_t entries)
{
	struct clmemb_col c;

	memset(&c, 0, sizeof c);
	c.hash = hash;
	c.entries = entries;
	return c;
}

static struct peer *add_peer(int node, int live)
{
	struct peer *p = &C.pt.peers[C.pt.n_peers++];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)node), 6480);
	p->node = node;
	p->last_seen_ms = live ? now : now - 2 * PEER_UP_MS;
	return p;
}

int main(void)
{
	static struct peer pp;
	struct clmemb_col c[CLMEMB_COLS_MAX + 4], mine[CLMEMB_COLS_MAX];
	struct pc_col_fleet f;
	struct peer *p11, *p12;
	unsigned long long figs[6], sd, sc, rg, rr;
	int i, n, tot_n, pd;
	char want[96];

	/* ---- A: cols_merge - by hash, replaced in place, cut once unsaid past 5 s, bounded */
	c[0] = col(0xA, 1);
	c[1] = col(0xB, 2);
	cols_merge(&pp, c, 2, now);
	CHK(pp.ncols == 2 && pp.cols[0].hash == 0xA && pp.cols[1].entries == 2, "A: two blocks taken");
	c[0] = col(0xB, 20);
	c[1] = col(0xC, 3);
	cols_merge(&pp, c, 2, now + 1000);
	CHK(pp.ncols == 3 && pp.cols[1].entries == 20 && pp.cols_ms[1] == now + 1000 && pp.cols[2].hash == 0xC,
		"A: B again (20) replaces its block in place, C is added");
	cols_merge(&pp, c, 0, now + 5000);
	CHK(pp.ncols == 3, "A: A unsaid for exactly 5 s: kept");
	cols_merge(&pp, c, 0, now + 5001);
	CHK(pp.ncols == 2 && pp.cols[0].hash == 0xC && pp.cols[1].hash == 0xB,
		"A: unsaid for 5001 ms: A cut (the last block moved into its slot)");
	for (i = 0; i < CLMEMB_COLS_MAX + 4; i++)
		c[i] = col(0x100 + (uint64_t)i, (uint64_t)i);
	cols_merge(&pp, c, CLMEMB_COLS_MAX + 4, now + 5001);
	CHK(pp.ncols == CLMEMB_COLS_MAX && pp.cols[CLMEMB_COLS_MAX - 1].hash == 0x100 + CLMEMB_COLS_MAX - 3,
		"A: %d blocks at most, the overflow dropped", CLMEMB_COLS_MAX);

	/* ---- B: self_cols and self_entries - live collections only, the client range */
	for (i = 0; i < 40; i++) {
		snprintf(names[i], sizeof names[i], "c%d", i);
		tot[i].entries = 10;
	}
	snprintf(names[0], sizeof names[0], "users");
	tot[0].entries = 100;
	tot[0].expired = 4;
	tot[0].hits = 999;
	ctot[0].hits = 10;
	ctot[0].misses = 2;
	ctot[0].stores = 3;
	ctot[0].removes = 1;
	tot[1].entries = 5000;
	self_cols(mine, &n, &tot_n);
	CHK(n == 2 && tot_n == 2 && mine[0].hash == clmemb_col_hash("users") && mine[0].entries == 100 &&
		mine[0].hits == 10 && mine[0].misses == 2 && mine[0].stores == 3 && mine[0].removes == 1 &&
		mine[0].expired == 4 && mine[1].hash == clmemb_col_hash("c2"),
		"B: 3 collections, 1 dropped: 2 blocks; entries and expired from the table, the rest the client range");
	CHK(self_entries() == 110, "B: self_entries sums the live ones (100 + 10), not the dropped (%u)", self_entries());
	nstores = 40;
	self_cols(mine, &n, &tot_n);
	CHK(n == CLMEMB_COLS_MAX && tot_n == 39, "B: 39 live: %d blocks, the total still 39", CLMEMB_COLS_MAX);
	tot[2].entries = 0xffffffffUL;
	CHK(self_entries() == 0xffffffffU, "B: past 32 bits: clamped");
	nstores = 3;
	tot[2].entries = 10;

	/* ---- C: pc_cluster_col_fleet - disabled */
	memset(&f, 0x55, sizeof f);
	CHK(pc_cluster_col_fleet(0, PC_FLEET_SUM, &f) == 0 && f.members == 0 && f.entries == 0,
		"C: not clustered: 0, zeroed");
	C.enabled = 1;
	p11 = add_peer(11, 1);
	p12 = add_peer(12, 1);
	add_peer(13, 0);
	p11->cols_reported = 1;
	p11->ncols = 2;
	p11->cols[0] = col(0x77, 1);
	p11->cols[1] = col(clmemb_col_hash("users"), 80);
	p11->cols[1].expired = 6;
	p11->cols[1].hits = 5;
	p12->cols_reported = 0;
	p12->ncols = 1;
	p12->cols[0] = col(clmemb_col_hash("users"), 999);

	/* ---- D: the bases - sum, fullest, per K */
	CHK(pc_cluster_col_fleet(0, PC_FLEET_SUM, &f) == 1 && f.members == 3 && f.reporting == 2 && f.entries == 180 &&
		f.expired == 10 && f.hits == 15 && f.copies == 180,
		"D: sum: 3 members (13 silent), 2 reporting (12 sent no blocks), 180 entries, 10 expired, 15 hits");
	pc_cluster_col_fleet(0, PC_FLEET_FULLEST, &f);
	CHK(f.entries == 100 && f.expired == 6, "D: fullest: the largest entries (100) and expired (6)");
	pc_cluster_col_fleet(0, PC_FLEET_PER_K, &f);
	CHK(f.entries == 90 && f.expired == 5, "D: per K (2): 180 / 2, 10 / 2");
	replicas = 3;
	pc_cluster_col_fleet(0, PC_FLEET_PER_K, &f);
	CHK(f.entries == 90, "D: per K (3) with 2 reporting: divided by 2");

	/* ---- E: the window - its keys, combined by the same rules; a member without baseline */
	pc_cluster_col_fleet(0, PC_FLEET_SUM, &f);
	snprintf(want, sizeof want, "fleet.self.%016llx.hits", (unsigned long long)clmemb_col_hash("users"));
	CHK(!strcmp(lastkey, want), "E: our window key: %s", lastkey);
	CHK(f.w_ok == 1 && f.w_hits == 5 + 2 && f.w_misses == 1 && f.w_stores == 1 && f.w_expired == 2 + 3,
		"E: windowed: hits 10/2 + 5/2, misses 1, stores 1, expired 2 + 3");
	win_refuse11 = 1;
	pc_cluster_col_fleet(0, PC_FLEET_SUM, &f);
	CHK(f.w_ok == 0 && f.w_hits == 5 && f.hits == 15, "E: 11 has no baseline yet: w_ok 0, its share 0; totals unchanged");
	win_refuse11 = 0;

	/* ---- F: the replication planes' figures */
	pc_cluster_repl_tcp_figures(figs);
	CHK(figs[0] == 15 && figs[1] == 21 && figs[2] == 22 && figs[3] == 23 && figs[4] == 24 && figs[5] == 25,
		"F: tcp figures: sent_tcp, fallbacks, lost, rx, connects, connect_fail in that order");
	pc_cluster_repl_plane_figures(&pd, &sd, &sc, &rg, &rr);
	CHK(pd == 3 && sd == 11 && sc == 12 && rg == 13 && rr == 14, "F: plane figures mapped one to one");

	printf("clfigstest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

/* clrecwalktest.c - the reconcile's gates (clrecwalk.c) on the real clrecon and clpeers: a held
 * record, a cold peer, the witnesses, a drop's checks, and reconcile_tick's choice of what a pass
 * does (resync, rejoin, a witness, skip) and its end of a resync.  The walk itself is not driven:
 * past the witness the tick hands over to the fast path, stubbed. */
#include <arpa/inet.h>
#include <limits.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/compat.h"
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "upstream.h"
#include "wal.h"
#include "rdb.h"
#include "recover.h"
#include "ackstate.h"
#include "cluster.h"
#include "clboot.h"
#include "clmemb.h"
#include "clpeers.h"
#include "clpend.h"
#include "clrecon.h"
#include "clwire.h"
#include "cltomb.h"
#include "clstate.h"
#include "clfastp.h"
#include "clholdq.h"
#include "clrdg.h"
#include "clreq.h"
#include "clresync.h"
#include "clfwdh.h"
#include "clrecwalk.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, node state, the store, what the pass hands over to ---- */
struct cl_state cl_C;
int self_test_reconcile, rdg_phase;
int compat_log_level = L_NOTICE;

static long long now = 500000000;
static int node_st = PC_NST_READY, boot_done, fp_ret = 1, dig_ret, fp_steps, fp_finishes;
static int decides, resyncs, rejoins, rejoin_whole, verifies, losts, saves, save_rc, rdb_held = -1;
static int surv_wait, removes, wal_dels, store_wt = 1, getmeta_rc = -1, reconciling = -1;
static const char *decide_why, *resync_why;
static struct peer *surv, *src;

long long cl_now_ms(void) { return now; }
long long cl_witness_grace_ms(void) { return 20000; }
unsigned int compat_ticks(void) { return 1; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
int pc_node_state(void) { return node_st; }
int clboot_done(const struct clboot *b) { (void)b; return boot_done; }
long pc_recovered_records(void) { return 10; }
long long pc_recovered_last_write_ms(void) { return 0; }
void clwire_set_reconciling(int on) { reconciling = on; }
int clpend_used(const struct clpend *p) { (void)p; return 0; }
int clpend_used_kind(const struct clpend *p, int kind) { (void)p; (void)kind; return 0; }
unsigned long long clpend_exhausted(const struct clpend *p) { (void)p; return 0; }
int pc_cluster_fleet_has(int feat, int *lacking) { (void)feat; (void)lacking; return 1; }
int fp_step(void) { fp_steps++; return fp_ret; }
void fp_finish(void) { fp_finishes++; }
void fp_fall_back(const char *why) { (void)why; }
int reconcile_digest_step(void) { return dig_ret; }
const unsigned char *reconcile_digest_filter(int c) { (void)c; return NULL; }
int reconcile_digest_same(const unsigned char *diff, const str *key) { (void)diff; (void)key; return 0; }
void rdg_drop(void) {}
void decide_end(const char *why) { decides++; decide_why = why; C.decide_on = 0; }
static char resync_buf[160];
/* copied: the caller's reason is its own stack buffer */
void resync_begin(const struct peer *s, const char *why)
{
	(void)s;
	resyncs++;
	snprintf(resync_buf, sizeof resync_buf, "%s", why ? why : "");
	resync_why = why ? resync_buf : NULL;
}
struct peer *resync_source(long long t) { (void)t; return src; }
void resync_step(long long t) { (void)t; }
struct peer *survivor(long long t, int *whole, int *wait)
{
	(void)t;
	*whole = 1;
	*wait = surv_wait;
	return surv_wait ? NULL : surv;
}
void rejoin_begin(const struct peer *s, int whole) { (void)s; rejoins++; rejoin_whole = whole; }
void rejoin_verify(void) { verifies++; }
void rejoin_lost(const char *why) { (void)why; losts++; }
void pc_rdb_hold(int on) { rdb_held = on; }
int pc_rdb_request_save(void) { saves++; return save_rc; }
void beat_pump(void) {}
void hq_flush(void) {}
int hq_add(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return 0;
}
uint32_t pc_pull_begin_kind(const char *col, size_t collen, const char *key, size_t klen, int kind)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)kind;
	return 0;
}
int pc_ack_floor(uint64_t oid, uint32_t incarn, uint64_t floor) { (void)oid; (void)incarn; (void)floor; return 0; }
int pc_ack_known(uint64_t oid, uint32_t incarn, uint64_t *applied, uint64_t *hi)
{
	(void)oid; (void)incarn; (void)applied; (void)hi;
	return 0;
}
void rebuild_send(const pc_addr *to, int kind, long long age_ms) { (void)to; (void)kind; (void)age_ms; }
int pc_upstream_binds(const char *col, size_t collen) { (void)col; (void)collen; return 0; }
unsigned long pcache_ht_entries(pcache_htable_t *ht) { (void)ht; return 0; }
int pc_store_scan(pcache_htable_t *ht, unsigned int *cursor, unsigned int max_buckets,
		unsigned int flags, pcache_iter_cb cb, void *ctx)
{
	(void)ht; (void)cursor; (void)max_buckets; (void)flags; (void)cb; (void)ctx;
	return 0;
}
static char ht_c[8];
int pc_store_count(void) { return 1; }
int pc_store_live(int i) { (void)i; return 1; }
pcache_htable_t *pc_store_ht(int i) { (void)i; return (pcache_htable_t *)ht_c; }
int pc_store_eager_enabled(pcache_htable_t *ht) { (void)ht; return 1; }
const char *pc_store_name(int i) { (void)i; return "c"; }
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	return nlen == 1 && name[0] == 'c' ? (pcache_htable_t *)ht_c : NULL;
}
int pcache_ht_getmeta(pcache_htable_t *ht, const str *key, unsigned long long *ver,
		unsigned int *wt)
{
	(void)ht; (void)key;
	*ver = 1;
	*wt = (unsigned int)store_wt;
	return getmeta_rc;
}
int store_remove(pcache_htable_t *ht, const str *k) { (void)ht; (void)k; removes++; return 1; }
void pc_wal_del(const char *col, const char *key, int klen) { (void)col; (void)key; (void)klen; wal_dels++; }

static struct peer *peer(int i, int node, long long boot_ms, int start_kind)
{
	struct peer *p = &C.pt.peers[i];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)node), 6480);
	p->node = node;
	p->last_seen_ms = now;
	p->boot_ms = boot_ms;
	p->start_kind = (unsigned char)start_kind;
	p->nstate = PC_NST_READY;
	if (C.pt.n_peers <= i)
		C.pt.n_peers = i + 1;
	return p;
}

/* a pass just opened: eager, on, no witness yet */
static void open_pass(void)
{
	C.reconcile_on = 1;
	C.cfg_eager = 1;
	C.resync_on = 0;
	C.recon.witness = 0;
	C.role = PC_ROLE_MEMBER;
	C.fp.state = FPS_IDLE;
	resyncs = rejoins = fp_steps = decides = 0;
}

int main(void)
{
	struct clpend_ans_out a;
	struct peer *w, *young;
	int id;

	C.recon.death_mono = now - 100000;             /* this node died 100 s ago */
	w = peer(0, 2, now - 500000, PC_START_ESTABLISHED);
	young = peer(1, 3, now - 90000, PC_START_ESTABLISHED);

	printf("--- A: a held record\n");
	C.rec_hold = C.cfg_eager = 1;
	C.rec_tick = 50;
	CHK(rec_held(50) && rec_held(1) && !rec_held(51), "written at or before the pass's tick: held");
	C.cfg_eager = 0;
	CHK(!rec_held(1), "not eager: never held");
	C.cfg_eager = 1;
	C.rec_hold = 0;
	CHK(!rec_held(1), "no hold: never");
	C.rec_hold = 1;

	printf("--- B: witnesses and cold peers\n");
	CHK(is_witness(w) && !is_witness(young), "up since 20 s before the death: a witness; up "
		"since after it: not");
	CHK(rec_sole_witness() == 2 && C.st.reconcile_witnesses_live == 1, "one live: its id");
	peer(2, 4, now - 400000, PC_START_ESTABLISHED);
	CHK(rec_sole_witness() == CLMEMB_SOLEWIT_MANY && rec_witness_count(&id) == 2,
		"two: MANY");
	C.pt.peers[2].last_seen_ms = now - PEER_UP_MS;
	C.pt.peers[0].last_seen_ms = now - PEER_UP_MS;
	CHK(rec_sole_witness() == 0, "none live: 0");
	C.pt.peers[0].last_seen_ms = now;
	C.rec_hold = 0;
	CHK(rec_sole_witness() == CLMEMB_SOLEWIT_MANY && C.st.reconcile_witnesses_live == 0,
		"no reconcile open: MANY");
	C.rec_hold = 1;
	CHK(!any_live_peer_cold(), "every live peer established: none cold");
	young->start_kind = PC_START_UNKNOWN;
	CHK(any_live_peer_cold(), "an UNKNOWN start (not heard yet) counts as cold");
	young->start_kind = PC_START_COLD;
	young->last_seen_ms = now - PEER_UP_MS;
	CHK(!any_live_peer_cold(), "a cold one not live: no");
	young->last_seen_ms = now;

	printf("--- C: a drop's checks\n");
	memset(&a, 0, sizeof a);
	memcpy(a.col, "c", 1);
	a.collen = 1;
	memcpy(a.key, "k", 1);
	a.klen = 1;
	reconcile_drop(&a);
	CHK(removes == 0 && C.st.reconcile_deferred == 1 && C.recon.unruled == 1,
		"a cold peer live: deferred, the key unruled");
	young->start_kind = PC_START_ESTABLISHED;
	w->last_seen_ms = now - PEER_UP_MS;
	C.pt.peers[2].boot_ms = 0;
	reconcile_drop(&a);
	CHK(removes == 0 && C.st.reconcile_deferred == 2, "no witness live: deferred");
	w->last_seen_ms = now;
	getmeta_rc = 0;
	store_wt = 99;
	reconcile_drop(&a);
	CHK(removes == 0 && C.st.reconcile_rewritten == 1, "written again since the probe: kept");
	store_wt = 1;
	reconcile_drop(&a);
	CHK(removes == 1 && wal_dels == 1 && C.st.reconciled == 1, "nobody holds it: dropped and "
		"logged");
	memcpy(a.col, "z", 1);
	reconcile_drop(&a);
	CHK(removes == 1, "no such collection: nothing");

	printf("--- D: what the pass does\n");
	open_pass();
	C.cfg_eager = 0;
	reconcile_tick();
	CHK(fp_steps == 0 && reconciling == 0 && !C.st.reconcile_open,
		"not eager: no pass, the wire not marked reconciling");
	open_pass();
	C.resync_on = 1;
	reconcile_tick();
	CHK(fp_steps == 0 && reconciling == 1 && C.rec_hold, "a resync dropping: the drop runs, "
		"the hold on");
	open_pass();
	C.role = PC_ROLE_JOINING;
	reconcile_tick();
	CHK(fp_steps == 0, "joining: nobody to ask yet");
	open_pass();
	young->start_kind = PC_START_COLD;
	reconcile_tick();
	CHK(fp_steps == 0 && C.recon.witness == 0, "a cold peer live: its no is not evidence yet");
	young->start_kind = PC_START_ESTABLISHED;
	open_pass();
	src = young;
	pc_cluster_set_resync_after(99);
	reconcile_tick();
	CHK(resyncs == 1 && resync_why && strstr(resync_why, "longer than resync_after_s") &&
		fp_steps == 0, "away 100 s, longer than resync_after_s 99: a resync (%s)", resync_why);
	pc_cluster_set_resync_after(100);
	open_pass();
	surv_wait = 1;
	reconcile_tick();
	CHK(resyncs == 0 && rejoins == 0 && fp_steps == 0, "away exactly 100 s: no resync; a "
		"survivor's marks too fresh: wait");
	surv_wait = 0;
	surv = w;
	open_pass();
	reconcile_tick();
	CHK(rejoins == 1 && rejoin_whole == 1 && fp_steps == 0, "a survivor: its state copied whole");
	surv = NULL;
	open_pass();
	C.decide_on = 1;
	C.decide_ms = now;
	reconcile_tick();
	CHK(rejoins == 0 && C.recon.witness == 0 && C.reconcile_on == 0 && C.st.reconcile_skipped &&
		decides == 1 && fp_steps == 0, "no survivor READY, peers live, a restart: skipped - "
		"nothing deleted, the hold ended");
	open_pass();
	C.rec_rebuild = 1;
	reconcile_tick();
	CHK(resyncs == 1 && strstr(resync_why, "no peer was up long enough"),
		"no survivor, back from a split: a resync");
	C.rec_rebuild = 0;
	src = NULL;
	open_pass();
	self_test_reconcile = 1;
	C.decide_on = 1;
	reconcile_tick();
	CHK(C.recon.witness == 2 && C.st.reconcile_witness == 2 && decides == 1 && fp_steps == 1,
		"the test's one-by-one pass: the first witness (node 2) asks, served meanwhile; the "
		"fast path tried first");
	fp_ret = 0;
	C.fp.state = FPS_DONE;
	fp_finishes = 0;
	reconcile_tick();
	CHK(fp_steps == 2 && fp_finishes == 1, "the fast path ended it: finished");
	C.fp.state = FPS_WALK;
	w->last_seen_ms = now - PEER_UP_MS;
	reconcile_tick();
	CHK(fp_steps == 2 && C.st.reconcile_deferred == 3, "the witness left mid-pass: deferred");
	w->last_seen_ms = now;
	self_test_reconcile = 0;
	fp_ret = 1;

	printf("--- E: the hold's end and a resync's\n");
	open_pass();
	C.reconcile_on = 0;
	C.decide_on = 1;
	reconcile_tick();
	CHK(decides == 1 && decide_why == NULL, "the pass closed with the hold on: it ends");
	open_pass();
	C.decide_on = 1;
	C.decide_ms = now - DECIDE_MAX_MS - 1;
	C.recon.witness = 2;
	reconcile_tick();
	CHK(decides == 1 && decide_why && strstr(decide_why, "no ruling in 10 s"),
		"no ruling within DECIDE_MAX_MS: it ends, said so");
	C.reconcile_on = 0;
	C.st.resyncing = 1;
	C.rejoin_on = 1;
	node_st = PC_NST_READY;
	reconcile_tick();
	CHK(losts == 1 && C.st.resyncing == 1, "READY by any way but the rejoin's copy: lost");
	node_st = PC_NST_DRAINING;
	reconcile_tick();
	CHK(losts == 1, "draining: not lost, stopping anyway");
	node_st = PC_NST_READY;
	C.rejoin_on = -1;
	reconcile_tick();
	CHK(losts == 1 && C.st.resyncing == 1, "stopping to start again from files: the hold kept");
	C.rejoin_on = 1;
	boot_done = 1;
	save_rc = -1;
	reconcile_tick();
	CHK(!C.st.resyncing && !C.rejoin_on && rdb_held == 0 && C.snap_due && saves == 1,
		"the copy done and READY: the hold off, a snapshot due");
	save_rc = 0;
	reconcile_tick();
	CHK(!C.snap_due && saves == 2, "asked again until it is taken");
	C.rejoin_on = 1;
	C.rejoin_src = 2;
	node_st = PC_NST_RECOVERING;
	reconcile_tick();
	CHK(verifies == 1, "a rejoin's pull completed while RECOVERING: its source verified");

	printf("clrecwalktest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

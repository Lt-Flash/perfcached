/* clsweeptest.c - the eager sweep (clsweep.c): the backfill's one sender, a backfill's life, the
 * digest gate's ask, answer, walk, skip and fallback, and the peer side's answer, over a stub
 * peer table and a stub run_migration. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/compat.h"
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "config.h"
#include "store.h"
#include "pc_slot.h"
#include "cluster.h"
#include "clmap.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clsend.h"
#include "clsgmix.h"
#include "clspread.h"
#include "clstate.h"
#include "clmigrun.h"
#include "clrdg.h"
#include "clsweep.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clocks, one eager collection "e", the walk, run_migration, the sends ---- */
struct cl_state cl_C;
const unsigned char *sg_walk_filter;
int mig_diff_walk;
int compat_log_level = L_NOTICE;

static long long now = 90000000;
static unsigned int ticks = 5000;
static char ht_e[8];
static int seals, run_clean = 1, walk_fails, bad_runs;
static unsigned int run_cursor_out;
static unsigned long long pub = 1;
static unsigned char sent[64 + 256 + SG_PER_DGRAM * 10];
static size_t sent_n;
static const pc_addr *sent_to;
struct run { int calls, incl, filter_s1; unsigned int since, cursor_in; };
static struct run runs[8];             /* by node */
static unsigned int s1;                /* the slot of "k1" */

struct rec { const char *key; unsigned int wtick; unsigned long long ver; };
static struct rec recs[4];
static int nrecs;

long long cl_now_ms(void) { return now; }
unsigned int compat_ticks(void) { return ticks; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
void beat_pump(void) {}
int addr_eq(const pc_addr *a, const pc_addr *b) { return !memcmp(a, b, sizeof *a); }
int cl_map_usable(void) { return 0; }
const struct pc_clmap *cl_map(void) { return &C.map; }
unsigned long long clspread_set_fp(const struct clpeers *pt, long long t) { (void)pt; (void)t; return 1; }
int pc_cluster_replicas(void) { return 0; }
int pc_spread_in_set(unsigned slot, int node_id, int k) { (void)slot; (void)node_id; (void)k; return 1; }
int rdg_answer(uint32_t req, unsigned int part, const unsigned char *slots, unsigned int cnt,
		const pc_addr *from)
{
	(void)req; (void)part; (void)slots; (void)cnt; (void)from;
	return 0;
}
int mig_slot_moved(const struct peer *p, int node0, const pc_addr *to0) { (void)p; (void)node0; (void)to0; return 0; }
int pc_store_count(void) { return 1; }
int pc_store_live(int i) { (void)i; return 1; }
pcache_htable_t *pc_store_ht(int i) { (void)i; return (pcache_htable_t *)ht_e; }
int pc_store_eager_enabled(pcache_htable_t *ht) { (void)ht; return 1; }
const char *pc_store_name(int i) { (void)i; return "e"; }
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	return nlen == 1 && name[0] == 'e' ? (pcache_htable_t *)ht_e : NULL;
}
unsigned long long pc_store_pub_gen(int i) { (void)i; return pub; }

int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	memcpy(sent, pt, n);
	sent_n = n;
	sent_to = to;
	seals++;
	return 0;
}

static int feed(pcache_iter_meta_cb cb, void *ctx)
{
	int i;

	for (i = 0; i < nrecs; i++) {
		struct pcache_rec_meta mt = { 0, recs[i].wtick, 0, recs[i].ver };
		str k = { (char *)recs[i].key, (int)strlen(recs[i].key) };
		str v = { "v", 1 };

		cb(&k, &v, &mt, ctx);
	}
	return 0;
}

int cl_walk(pcache_htable_t *ht, unsigned int *cursor, pcache_iter_meta_cb cb, void *ctx)
{
	(void)ht; (void)cursor;
	if (walk_fails)
		return -1;
	return feed(cb, ctx);
}

int pcache_ht_iter_meta(pcache_htable_t *ht, pcache_iter_meta_cb cb, void *ctx)
{
	(void)ht;
	return feed(cb, ctx);
}

int run_migration(struct peer *to, long long budget, int mode, unsigned int since,
		const char *only_col, int *clean, unsigned int *cursor, int incl_passive)
{
	struct run *r = &runs[to->node];

	(void)budget;
	bad_runs += mode != 2 || strcmp(only_col, "e") != 0;
	r->calls++;
	r->since = since;
	r->incl = incl_passive;
	r->cursor_in = *cursor;
	r->filter_s1 = sg_walk_filter ? (SG_BIT(sg_walk_filter, s1) ? 1 : 0) : -1;
	*cursor = run_cursor_out;
	*clean = run_clean;
	return 0;
}

static struct peer *peer(int i, int node, int start_kind, unsigned int entries)
{
	struct peer *p = &C.pt.peers[i];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)node), 6480);
	p->node = node;
	p->nstate = PC_NST_READY;
	p->start_kind = (unsigned char)start_kind;
	p->entries = entries;
	if (C.pt.n_peers <= i)
		C.pt.n_peers = i + 1;
	return p;
}

/* one sweep beat, every peer just heard */
static void tick(void)
{
	int i;

	for (i = 0; i < C.pt.n_peers; i++)
		C.pt.peers[i].last_seen_ms = now;
	memset(runs, 0, sizeof runs);
	eager_repl_tick();
}

static void answer(uint32_t req, unsigned int part, const unsigned int *slots, unsigned int cnt,
		const pc_addr *from)
{
	unsigned char m[8 + 16];
	unsigned int k;

	m[0] = M_SWEEP_DIG_R;
	m[1] = (unsigned char)(req >> 24); m[2] = (unsigned char)(req >> 16);
	m[3] = (unsigned char)(req >> 8); m[4] = (unsigned char)req;
	m[5] = (unsigned char)part;
	m[6] = 0;
	m[7] = (unsigned char)cnt;
	for (k = 0; k < cnt; k++) {
		m[8 + 2 * k] = (unsigned char)(slots[k] >> 8);
		m[9 + 2 * k] = (unsigned char)slots[k];
	}
	handle_sweep_dig_r(m, 8 + 2 * cnt, from);
}

static uint32_t sent_req(void)
{
	return (uint32_t)sent[1] << 24 | (uint32_t)sent[2] << 16 | (uint32_t)sent[3] << 8 | sent[4];
}

/* a question for collection @col: (slot, digest) pairs */
static size_t question(unsigned char *m, const char *col, const unsigned int *slots,
		const uint64_t *dig, unsigned int cnt)
{
	size_t cl = strlen(col), at;
	unsigned int k;
	int b;

	m[0] = M_SWEEP_DIG;
	m[1] = 0; m[2] = 0; m[3] = 0; m[4] = 42;
	m[5] = 0;
	m[6] = 1;
	m[7] = (unsigned char)cl;
	memcpy(m + 8, col, cl);
	m[8 + cl] = 0;
	m[9 + cl] = (unsigned char)cnt;
	at = 10 + cl;
	for (k = 0; k < cnt; k++) {
		m[at++] = (unsigned char)(slots[k] >> 8);
		m[at++] = (unsigned char)slots[k];
		for (b = 56; b >= 0; b -= 8)
			m[at++] = (unsigned char)(dig[k] >> b);
	}
	return at;
}

int main(void)
{
	struct peer *t, *o;
	unsigned int want, sl[2];
	uint32_t req;
	pc_addr stranger;
	int i;

	C.node_id = 3;
	s1 = pc_key_slot("k1", 2);
	pc_addr_from_v4(&stranger, htonl(0x0a0000ffu), 6480);

	printf("--- A: the backfill's one sender (digests off)\n");
	pc_cluster_set_sweep_digests(0);
	t = peer(0, 5, PC_START_COLD, 0);
	o = peer(1, 2, PC_START_ESTABLISHED, 100);
	t->backfill[0] = 1;
	t->repl_mark[0] = 77;
	tick();
	CHK(runs[5].calls == 1 && runs[5].since == 77 && !runs[5].incl && t->backfill[0] &&
		t->repl_mark[0] == ticks - 1, "node 2 is a lower live sender: an ordinary sweep from "
		"the mark, the backfill left to it; clean, the mark moves");
	CHK(runs[2].calls == 1, "and node 2 swept as usual");
	o->node = 4;
	t->repl_mark[0] = 77;
	tick();
	CHK(runs[5].since == 0 && runs[5].incl && !t->backfill[0] && t->repl_mark[0] == ticks - 1,
		"node 4 is higher: this node backfills from zero with copies; clean, the flag clears");
	o->node = 2;
	t->backfill[0] = 1;
	o->start_kind = PC_START_COLD;
	tick();
	CHK(runs[5].incl, "a COLD lower node sends nothing");
	o->start_kind = PC_START_ESTABLISHED;
	t->backfill[0] = 1;
	o->entries = 0;
	tick();
	CHK(runs[5].incl, "nor one that holds nothing");
	o->entries = 100;
	t->backfill[0] = 1;
	o->nstate = PC_NST_RECOVERING;
	tick();
	CHK(runs[5].incl && runs[2].calls == 0, "nor a RECOVERING one, which is not swept either");
	o->nstate = PC_NST_READY;
	t->backfill[0] = 1;
	o->backfill[0] = 1;
	o->fresh_ms = now - BACKFILL_SENDER_HOLDOFF_MS + 1;
	tick();
	CHK(runs[5].incl, "nor one that arrived empty under BACKFILL_SENDER_HOLDOFF_MS ago");
	t->backfill[0] = 1;
	o->fresh_ms = now - BACKFILL_SENDER_HOLDOFF_MS;
	o->backfill[0] = 1;
	tick();
	CHK(!runs[5].incl && t->backfill[0], "past it, node 2 sends again");

	printf("--- B: a backfill's life\n");
	o->node = 4;
	run_clean = 0;
	t->repl_mark[0] = 77;
	tick();
	CHK(runs[5].incl && t->backfill[0] && t->repl_mark[0] == 77 && t->repl_dirty[0],
		"a dirty cycle: the mark and the flag stay");
	run_clean = 1;
	run_cursor_out = 9;
	tick();
	CHK(t->repl_cursor[0] == 9 && t->repl_bfcycle[0] && t->backfill[0] && t->repl_mark[0] == 77,
		"a slice: the cycle goes on as a backfill");
	run_cursor_out = 0;
	ticks += 10;
	tick();
	CHK(runs[5].cursor_in == 9 && runs[5].incl && !t->backfill[0] &&
		t->repl_mark[0] == ticks - 10 - 1, "resumed at 9; the end clears it, the mark from "
		"the cycle's start tick");
	t->start_kind = PC_START_ESTABLISHED;
	t->entries = 50;
	t->backfill[0] = 1;
	o->node = 2;
	tick();
	CHK(!t->backfill[0] && !runs[5].incl, "an established target's flag, never this node's to "
		"send: dropped as stale");
	t->askfill[0] = 1;
	tick();
	CHK(runs[5].incl && runs[5].since == 0 && !t->askfill[0],
		"asked for whole: sent with copies whoever is lower, then cleared");
	t->setrepair[0] = 1;
	run_clean = 0;
	tick();
	CHK(runs[5].incl && t->setrepair[0], "a set repair's dirty cycle keeps it");
	run_clean = 1;
	tick();
	CHK(!t->setrepair[0], "a clean one clears it");
	t->nstate = PC_NST_CONNECTING;
	tick();
	CHK(runs[5].calls == 0, "a CONNECTING target is not swept");
	t->nstate = PC_NST_READY;
	C.pt.n_peers = 1;

	printf("--- C: the digest gate\n");
	pc_cluster_set_sweep_digests(1);
	recs[0].key = "k1";
	recs[0].wtick = 4500;
	recs[0].ver = 1;
	nrecs = 1;
	ticks = 5000;
	t->repl_mark[0] = 4000;
	seals = 0;
	tick();
	want = 256 + (s1 % 64 != 1);
	CHK(runs[5].calls == 0 && seals == 1 && sent_to == &t->addr && sent[0] == M_SWEEP_DIG &&
		sent[5] == 0 && sent[6] == 1 && sent[7] == 1 && sent[8] == 'e' &&
		((unsigned int)sent[9] << 8 | sent[10]) == want && C.px.sweep_gate_asked == 1 &&
		C.px.sweep_gate_slots_asked == want, "asked first, no walk: the slot written above the "
		"mark and the rotation's 1/64 (%u slots, one part)", want);
	req = sent_req();
	now += 100;
	tick();
	CHK(runs[5].calls == 0 && seals == 1, "no answer yet: waiting, not asked again");
	sl[0] = s1;
	answer(req, 0, sl, 1, &stranger);
	answer(req + 1, 0, sl, 1, &t->addr);
	answer(req, 1, sl, 1, &t->addr);
	CHK(C.px.sweep_gate_slots_diff == 0, "an answer from another node, to another question, or "
		"a part not asked: not taken");
	answer(req, 0, sl, 1, &t->addr);
	answer(req, 0, sl, 1, &t->addr);
	CHK(C.px.sweep_gate_slots_diff == 1, "the answer taken once");
	ticks = 5100;
	tick();
	CHK(runs[5].calls == 1 && runs[5].since == 0 && runs[5].filter_s1 == 1 && !runs[5].incl &&
		C.px.sweep_gate_answered == 1 && t->repl_mark[0] == 4999,
		"the differing slot walked whole from 0; the mark moves to when the digests were taken");
	CHK(sg_walk_filter == NULL, "the filter is cleared after the walk");
	ticks = 5200;
	tick();
	req = sent_req();
	CHK(seals == 2 && runs[5].calls == 0, "the next cycle asks again");
	answer(req, 0, sl, 0, &t->addr);
	tick();
	CHK(runs[5].calls == 0 && C.px.sweep_gate_clean == 1 && t->repl_mark[0] == 5199,
		"every slot equal: no walk, the mark moves");

	printf("--- D: an unanswered gate\n");
	walk_fails = 1;
	ticks += 100;
	seals = 0;
	tick();
	CHK(runs[5].calls == 1 && runs[5].filter_s1 == -1 && seals == 0,
		"a digest walk that could not run: the full sweep, nothing asked");
	walk_fails = 0;
	for (i = 1; i <= 3; i++) {
		ticks += 100;
		tick();
		now += SG_TIMEOUT_MS;
		tick();
		CHK(runs[5].calls == 1 && runs[5].filter_s1 == -1 && C.px.sweep_gate_unanswered ==
			(unsigned long long)i, "round %d unanswered after SG_TIMEOUT_MS: the full sweep",
			i);
	}
	seals = 0;
	tick();
	CHK(runs[5].calls == 1 && seals == 0, "after SG_FAILS rounds: no more asking");
	now += SG_OFF_MS;
	tick();
	CHK(runs[5].calls == 0 && seals == 1, "SG_OFF_MS later: asked again");

	printf("--- E: the peer side\n");
	{
		unsigned char m[64];
		unsigned int qs[3] = { s1, s1 ^ 1, 0xffff };
		uint64_t qd[3] = { sg_mix("k1", 2, 1, "v", 1), 5, 0 };
		size_t n;

		n = question(m, "e", qs, qd, 3);
		seals = 0;
		handle_sweep_dig(m, n, &stranger);
		CHK(seals == 1 && sent_to == &stranger && sent[0] == M_SWEEP_DIG_R && sent[4] == 42 &&
			sent[7] == 2 && ((unsigned int)sent[8] << 8 | sent[9]) == (s1 ^ 1) &&
			sent[10] == 0xff && sent[11] == 0xff && C.px.sweep_gate_walks == 1,
			"answered with the slots that differ: not the equal one, the other, and one past "
			"PC_SLOTS");
		handle_sweep_dig(m, n, &stranger);
		CHK(C.px.sweep_gate_walks == 1, "the same tick and publication: digests not retaken");
		pub++;
		handle_sweep_dig(m, n, &stranger);
		CHK(C.px.sweep_gate_walks == 2, "a new publication: retaken");
		n = question(m, "x", qs, qd, 1);
		handle_sweep_dig(m, n, &stranger);
		CHK(seals == 3, "no such collection: silence");
		n = question(m, "e", qs, qd, 3);
		handle_sweep_dig(m, n - 1, &stranger);
		CHK(seals == 3, "cut short: silence");
	}

	printf("--- F: a question in parts\n");
	{
		static uint64_t dig[PC_SLOTS];
		static unsigned char ask[PC_SLOTS / 8];
		unsigned int parts;

		memset(ask, 0xff, sizeof ask);
		seals = 0;
		CHK(sg_ask(&t->addr, "e", 1, dig, ask, 4001, &parts) != 0 && parts == 2 && seals == 2 &&
			sent[5] == 1 && sent[6] == 2 && ((unsigned int)sent[9] << 8 | sent[10]) == 4000,
			"4001 slots: 2 parts, the last one carrying the 4000 after the first's");
		CHK(sg_ask(&t->addr, "e", 1, dig, ask, 0, &parts) == 0 && parts == 0,
			"nothing to ask: no question");
	}

	CHK(bad_runs == 0, "every walk was collection e's repair copy");
	printf("clsweeptest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

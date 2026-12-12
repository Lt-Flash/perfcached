/* clrdgtest.c - the reconcile's digest round (clrdg.c): when it asks, how it waits, the answers
 * taken (sender, part, duplicates), the narrowed filter, and the fallback on the deadline. */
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
#include "clpeers.h"
#include "clstate.h"
#include "clsweep.h"
#include "clrdg.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, the witness, four collections, sg_ask ---- */
struct cl_state cl_C;
int pc_sweep_digests = 1, self_recon_walk_wait_ms;
int compat_log_level = L_NOTICE;

static long long now = 1000000;
static struct peer witness;
static int have_witness = 1, asks, ask_fail;
static char hts[4];
static char asked_cols[64];

/* collection 0: eager, records in slots 5 and 9000; 1: not live; 2: eager, empty; 3: not eager */
long long cl_now_ms(void) { return now; }
unsigned int compat_ticks(void) { return 1; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
struct peer *peer_by_node(int node) { return have_witness && node == 2 ? &witness : NULL; }
int addr_eq(const pc_addr *a, const pc_addr *b) { return !memcmp(a, b, sizeof *a); }
int pc_store_count(void) { return 4; }
int pc_store_live(int i) { return i != 1; }
pcache_htable_t *pc_store_ht(int i) { return (pcache_htable_t *)&hts[i]; }
int pc_store_eager_enabled(pcache_htable_t *ht) { return (char *)ht != &hts[3]; }
const char *pc_store_name(int i) { static const char *n[] = { "c0", "c1", "c2", "c3" }; return n[i]; }

int sg_walk_cb(const str *key, const str *val, const struct pcache_rec_meta *mt, void *arg)
{
	(void)key; (void)val; (void)mt; (void)arg;
	return 0;
}

int pcache_ht_iter_meta(pcache_htable_t *ht, pcache_iter_meta_cb cb, void *ctx)
{
	struct sg_walk *sw = ctx;

	CHK(cb == sg_walk_cb && sw->dig && sw->now == 1, "  the walk is the sweep's digest walk");
	if ((char *)ht == &hts[0]) {
		SG_SET(sw->has, 5);
		SG_SET(sw->has, 9000);
	}
	return 0;
}

uint32_t sg_ask(const pc_addr *to, const char *col, size_t cl, const uint64_t *dig,
		const unsigned char *ask, unsigned int want, unsigned int *parts_out)
{
	(void)dig; (void)ask;
	asks++;
	strncat(asked_cols, col, cl);
	CHK(addr_eq(to, &witness.addr) && want == 2, "  asked of the witness, %u slots", want);
	*parts_out = 2;
	return ask_fail ? 0 : 77;
}

static void restart(void)
{
	rdg_drop();
	rdg_phase = 0;
	C.rec_start_ms = 0;
	asked_cols[0] = 0;
}

int main(void)
{
	static const unsigned char sl[] = { 0x00, 0x05, 0x01, 0x00, 0xff, 0xff };
	pc_addr other;
	str key;
	const unsigned char *f;

	pc_addr_from_v4(&witness.addr, htonl(0x0a000002u), 6480);
	pc_addr_from_v4(&other, htonl(0x0a000003u), 6480);
	C.recon.witness = 2;

	printf("--- A: when it does not ask\n");
	pc_sweep_digests = 0;
	CHK(reconcile_digest_step() == 1 && rdg_phase == 3, "sweep_digests off: probe everything");
	CHK(reconcile_digest_step() == 1 && reconcile_digest_filter(0) == NULL,
		"and it stays so, with no filter");
	restart();
	pc_sweep_digests = 1;
	have_witness = 0;
	CHK(reconcile_digest_step() == 1 && rdg_phase == 3 && asks == 0, "no witness: everything");
	restart();
	have_witness = 1;
	ask_fail = 1;
	CHK(reconcile_digest_step() == 1 && rdg_phase == 3 && asks == 1,
		"the only question not sent: everything");
	ask_fail = 0;

	printf("--- B: asked, answered, narrowed\n");
	restart();
	CHK(reconcile_digest_step() == 0 && rdg_phase == 1 && asks == 2 &&
		!strcmp(asked_cols, "c0") && C.rec_start_ms == now && C.st.reconcile_dig_asked == 1,
		"only the live eager collection with records is asked (%s); the pass starts now",
		asked_cols);
	now += 100;
	CHK(reconcile_digest_step() == 0, "no answer yet: waiting");
	CHK(rdg_answer(78, 0, sl, 3, &witness.addr) == 0, "another question's answer: not ours");
	CHK(rdg_answer(77, 2, sl, 3, &witness.addr) == 1 && C.st.reconcile_dig_diff == 0,
		"a part past those asked: ours, ignored");
	CHK(rdg_answer(77, 0, sl, 3, &other) == 1 && C.st.reconcile_dig_diff == 0,
		"from another node: ours, ignored");
	CHK(rdg_answer(77, 0, sl, 3, &witness.addr) == 1 && C.st.reconcile_dig_diff == 3,
		"part 0: three slots counted, the one past PC_SLOTS too");
	CHK(rdg_answer(77, 0, sl, 3, &witness.addr) == 1 && C.st.reconcile_dig_diff == 3,
		"part 0 again: ignored");
	CHK(reconcile_digest_step() == 0, "one part of two in: waiting");
	CHK(rdg_answer(77, 1, sl + 4, 1, &witness.addr) == 1 && C.st.reconcile_dig_diff == 4,
		"part 1");
	self_recon_walk_wait_ms = 50;
	CHK(reconcile_digest_step() == 0 && rdg_phase == 2, "all parts in: narrowed, and the "
		"test's walk wait holds the probe");
	CHK(rdg_answer(77, 1, sl, 1, &witness.addr) == 0, "an answer after: no longer taken");
	now += 49;
	CHK(reconcile_digest_step() == 0, "49 ms on: held");
	now += 1;
	CHK(reconcile_digest_step() == 1, "50 ms on: probe");
	f = reconcile_digest_filter(0);
	CHK(f && SG_BIT(f, 5) && SG_BIT(f, 256) && !SG_BIT(f, 9000) && !SG_BIT(f, 6),
		"the filter: the slots the witness named (5, 256), not the others");
	CHK(reconcile_digest_filter(2) == NULL && reconcile_digest_filter(PC_MAX_COLLECTIONS) == NULL,
		"a collection not asked about, or past the table: no filter");
	key.s = "k";
	key.len = 1;
	{
		unsigned char diff[PC_SLOTS / 8];

		memset(diff, 0, sizeof diff);
		CHK(reconcile_digest_same(diff, &key) == 1, "a key in an unnamed slot: the same");
		SG_SET(diff, pc_key_slot("k", 1));
		CHK(reconcile_digest_same(diff, &key) == 0, "in a named slot: to be asked about");
	}

	printf("--- C: no answer by the deadline\n");
	restart();
	self_recon_walk_wait_ms = 0;
	C.rec_start_ms = 5;
	CHK(reconcile_digest_step() == 0 && C.rec_start_ms == 5,
		"asked; a pass already started keeps its start");
	now += SG_TIMEOUT_MS - 1;
	CHK(reconcile_digest_step() == 0, "1 ms before SG_TIMEOUT_MS: waiting");
	now += 1;
	CHK(reconcile_digest_step() == 1 && rdg_phase == 3 && C.st.reconcile_dig_fallback == 1 &&
		reconcile_digest_filter(0) == NULL, "at it: everything, counted as a fallback");
	restart();
	reconcile_digest_step();
	rdg_answer(77, 0, sl, 1, &witness.addr);
	rdg_answer(77, 1, sl, 1, &witness.addr);
	CHK(reconcile_digest_step() == 1 && rdg_phase == 2,
		"narrowed with no walk wait: probe at once");
	restart();

	printf("clrdgtest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

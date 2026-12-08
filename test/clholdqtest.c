/* clholdqtest.c - the reconcile's hold-check (clholdq.c): the batch on a fake clock (HQ_HOLD_MS,
 * a collection change, a full batch), a peer's batch answered, the answers dispatched. */
#include <arpa/inet.h>
#include <stdio.h>
#include <string.h>
#include "compat/compat.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "cluster.h"
#include "clhold.h"
#include "clpeers.h"
#include "clpend.h"
#include "clsend.h"
#include "clstate.h"
#include "clholdq.h"
#include "clrecwalk.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, the peers, the pending table, the store ---- */
struct cl_state cl_C;
int self_no_holdq;

static long long now = 100000;
static int live = 2, node_st, allow_slots = 1, stale_fill, races, drops, held_rec;
static uint32_t next_req = 100;
static unsigned long long observed;
static unsigned char out[CLHOLD_MAX];
static size_t out_n;
static int sends, seals;
static const pc_addr *sealed_to;
static char fake_ht[8];
static int answer_kind[512], slot_kind, slot_expect;

long long cl_now_ms(void) { return now; }
int clpeers_count_live(struct clpeers *pt, long long t) { (void)pt; (void)t; return live; }
int pc_node_state(void) { return node_st; }
void pc_lamport_observe(unsigned long long seen) { observed = seen; }

int clsend_live(struct clpeers *pt, const unsigned char *msg, size_t n, long long t)
{
	(void)pt; (void)t;
	memcpy(out, msg, n);
	out_n = n;
	sends++;
	return live;
}

int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	memcpy(out, pt, n);
	out_n = n;
	sealed_to = to;
	seals++;
	return 0;
}

uint32_t cl_pend_alloc(int kind, int expect, int extra_ms, struct pending **o)
{
	static char slot[64];

	(void)extra_ms;
	slot_kind = kind;
	slot_expect = expect;
	if (!allow_slots)
		return 0;
	*o = (struct pending *)slot;
	return next_req++;
}

int clpend_fill(struct clpend *p, struct pending *slot, uint32_t req, const struct clpend_fill *f)
{
	(void)p; (void)slot; (void)req; (void)f;
	return !stale_fill;
}

int clpend_answer(struct clpend *p, uint32_t req, int positive, int from_node,
		unsigned long long ver, uint32_t vsum, long long fwd_deadline_ms,
		struct clpend_ans_out *o)
{
	(void)p; (void)positive; (void)from_node; (void)ver; (void)vsum; (void)fwd_deadline_ms;
	memset(o, 0, sizeof *o);
	return answer_kind[req % 512];
}

void birth_race(const struct clpend_ans_out *a) { (void)a; races++; }
void reconcile_drop(const struct clpend_ans_out *a) { (void)a; drops++; }
int rec_held(unsigned int wtick) { return wtick == 7 ? (held_rec++, 1) : 0; }

pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	return nlen == 1 && name[0] == 'a' ? (pcache_htable_t *)fake_ht : NULL;
}

/* keys "h<n>" are held at version n; "r<n>" are recovered (write tick 7); others are not */
int pcache_ht_getmeta(pcache_htable_t *ht, const str *key, unsigned long long *ver,
		unsigned int *wt)
{
	(void)ht;
	if (key->len < 2 || (key->s[0] != 'h' && key->s[0] != 'r'))
		return -1;
	*ver = (unsigned long long)(key->s[1] - '0');
	*wt = key->s[0] == 'r' ? 7 : 1;
	return 0;
}

static unsigned int batch_keys(void)
{
	struct clhold_qr r;

	return clhold_q_open(&r, out, out_n) == 0 ? r.cnt : 0;
}

/* a query from node 4 for the given keys of collection @col, request ids from 1 */
static size_t query(unsigned char *buf, const char *col, const char *const *keys, int nk)
{
	struct clhold_qw w;
	int i;

	clhold_q_begin(&w, buf, CLHOLD_MAX, 4, col, strlen(col));
	for (i = 0; i < nk; i++)
		clhold_q_add(&w, (uint32_t)(i + 1), keys[i], strlen(keys[i]));
	return clhold_q_end(&w);
}

int main(void)
{
	static unsigned char buf[CLHOLD_MAX];
	static char big[CLHOLD_MAX];
	unsigned int node, cnt, i;
	unsigned long long ver;
	uint32_t req;
	pc_addr from;
	int held;
	size_t n;

	C.node_id = 3;
	memset(big, 'x', sizeof big);
	pc_addr_from_v4(&from, htonl(0x0a000009u), 6480);

	printf("--- A: the batch\n");
	hq_flush();
	CHK(sends == 0, "an empty batch: nothing sent");
	CHK(hq_add("a", 1, "k1", 2) == 1 && hq_add("a", 1, "k2", 2) == 1 && sends == 0,
		"two keys of one collection: asked, held in the batch");
	now += 9;
	CHK(hq_add("a", 1, "k3", 2) == 1 && sends == 0, "9 ms on: still the same batch");
	now += 1;
	CHK(hq_add("a", 1, "k4", 2) == 1 && sends == 1 && batch_keys() == 3,
		"10 ms after its first key: sent with its 3 keys, the 4th starts the next");
	{
		struct clhold_qr r;
		const char *key;
		size_t kl;

		CHK(clhold_q_open(&r, out, out_n) == 0 && r.node == 3 && r.collen == 1 &&
			clhold_q_next(&r, &req, &key, &kl) && req == 100 && kl == 2 &&
			!memcmp(key, "k1", 2), "the batch names node 3 and the first slot's request id");
	}
	CHK(hq_add("b", 1, "k5", 2) == 1 && sends == 2 && batch_keys() == 1,
		"another collection: the batch with k4 goes first");
	hq_flush();
	CHK(sends == 3 && batch_keys() == 1, "a flush sends what is held");
	hq_flush();
	CHK(sends == 3, "and a second flush nothing");
	for (i = 0; i < CLHOLD_MAXN; i++)
		hq_add("a", 1, "kk", 2);
	CHK(sends == 3, "%d keys fill one batch", CLHOLD_MAXN);
	CHK(hq_add("a", 1, "kk", 2) == 1 && sends == 4 && batch_keys() == CLHOLD_MAXN,
		"one more: the full batch goes");
	hq_flush();
	CHK(hq_add("a", 1, big, 4000) == 1 && hq_add("a", 1, big, 4000) == 1 && sends == 5,
		"two 4000-byte keys share a batch");
	CHK(hq_add("a", 1, big, 4000) == 1 && sends == 6 && batch_keys() == 2,
		"a third does not fit 8192 bytes: the two go");
	hq_flush();
	CHK(hq_add("a", 1, big, 4097) == 0, "a key over 4096: not asked");
	CHK(hq_add(big, 256, "k", 1) == 0, "a collection name over 255: not asked");
	live = 0;
	CHK(hq_add("a", 1, "k", 1) == 0, "no live peer: not asked");
	live = 2;
	allow_slots = 0;
	CHK(hq_add("a", 1, "k", 1) == 0, "no pending slot: not asked");
	allow_slots = 1;
	stale_fill = 1;
	CHK(hq_add("a", 1, "k", 1) == 0, "a slot gone before its fill: not asked");
	stale_fill = 0;
	hq_flush();
	CHK(sends == 7, "and none of those left a batch to send");
	CHK(slot_kind == PC_DONE_RECONCILE && slot_expect == 2, "each slot a reconcile probe "
		"expecting an answer from each live peer (%d)", slot_expect);

	printf("--- B: a peer's batch answered\n");
	{
		static const char *const k[] = { "h5", "zz", "r3", "h9" };

		n = query(buf, "a", k, 4);
		self_no_holdq = 1;
		handle_hold_q(buf, n, &from);
		CHK(seals == 0, "the test flag: silent, as an older build");
		self_no_holdq = 0;
		node_st = PC_NST_RECOVERING;
		handle_hold_q(buf, n, &from);
		CHK(seals == 0, "a RECOVERING node: silent");
		node_st = 0;
		handle_hold_q(buf, n, &from);
		CHK(seals == 1 && sealed_to == &from && C.st.holdq_served == 4 &&
			clhold_a_open(out, out_n, &node, &cnt) == 0 && node == 3 && cnt == 4,
			"answered to the asker: node 3, all 4 keys");
		CHK(clhold_a_get(out, out_n, 0, &req, &held, &ver) && req == 1 && held && ver == 5 &&
			clhold_a_get(out, out_n, 1, &req, &held, &ver) && req == 2 && !held && ver == 0,
			"held at its version, and held-not");
		C.rec_hold = 1;
		C.cfg_eager = 1;
		handle_hold_q(buf, n, &from);
		CHK(seals == 2 && C.st.holdq_served == 4 + 3 && C.st.pull_held_recovered == 1 &&
			clhold_a_open(out, out_n, &node, &cnt) == 0 && cnt == 3 &&
			clhold_a_get(out, out_n, 2, &req, &held, &ver) && req == 4 && ver == 9,
			"the hold on, eager: the unruled recovered record is left out (3 answered)");
		C.cfg_eager = 0;
		handle_hold_q(buf, n, &from);
		CHK(seals == 3 && C.st.holdq_served == 7 + 4, "the hold on, not eager: it answers");
		C.cfg_eager = 1;
	}
	{
		static const char *const k[] = { "r1" };

		n = query(buf, "a", k, 1);
		handle_hold_q(buf, n, &from);
		CHK(seals == 3 && C.st.pull_held_recovered == 2, "every key left out: no answer at all");
		n = query(buf, "q", k, 1);
		handle_hold_q(buf, n, &from);
		CHK(seals == 4 && clhold_a_get(out, out_n, 0, &req, &held, &ver) && !held,
			"no such collection: held-not");
	}
	C.rec_hold = 0;

	printf("--- C: the answers taken\n");
	n = clhold_a_begin(buf, 6);
	n = clhold_a_put(buf, n, 10, 1, 42);
	n = clhold_a_put(buf, n, 11, 0, 0);
	n = clhold_a_put(buf, n, 12, 1, 43);
	n = clhold_a_put(buf, n, 13, 1, 44);
	clhold_a_end(buf, 4);
	answer_kind[10] = CLPEND_ANS_RACE;
	answer_kind[11] = CLPEND_ANS_RECONCILE;
	answer_kind[12] = CLPEND_ANS_HIT;
	answer_kind[13] = CLPEND_ANS_SAME;
	handle_hold_a(buf, n);
	CHK(races == 1 && drops == 1 && observed == 44, "a race to birth_race, nobody-holds to "
		"reconcile_drop, HIT and SAME kept; held versions observed (%llu)", observed);
	handle_hold_a(buf, n - CLHOLD_A_ENTRY);
	CHK(races == 2 && drops == 2 && observed == 43, "a frame cut short: the entries it has");
	handle_hold_a(buf, 2);
	CHK(races == 2 && drops == 2, "no header: nothing");

	printf("clholdqtest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

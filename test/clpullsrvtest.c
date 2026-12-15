/* clpullsrvtest.c - the PULL plane (clpullsrv.c): a pull served from a stub store (found, a held
 * recovered record's silence, the through copy and its fetch, the size cap, ttl_left), RECOVERING
 * silence, and each answer kind's side effects - hit, a stale hit, race, probe forward, possess. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "compat/compat.h"
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "upstream.h"
#include "wal.h"
#include "crc32c.h"
#include "pc_slot.h"
#include "cluster.h"
#include "clfwd.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clpend.h"
#include "clpull.h"
#include "clsend.h"
#include "clstate.h"
#include "clrecwalk.h"
#include "clreq.h"
#include "clrebal.h"
#include "clspack.h"
#include "clfwdh.h"
#include "clpullsrv.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, a one-key store, the pending table's verdict, the sends ---- */
struct cl_state cl_C;
__thread long long pend_cap_ms;
int compat_log_level = L_NOTICE;

static long long now = 4000000;
static char ht_c[8], ht_o[8];
static int have = 1, shadow_have, held, shard, owner = 1, replicas, in_set, eager, allowed = 1;
static int fetch_started, node_st, removed_below, wal_dels, probes, probe_ok = 1, next_holder;
static int verdict, dones, done_kind, done_found, last_loc = -1, fwd_op = -1, drops;
static int resize, have_neg;
static unsigned long long neg_v, observed;
static unsigned int rec_exp;
static int vlen_big;
static unsigned char sent[CLPULL_RHDR + 65536 + 64];
static size_t sent_n;
static const pc_addr *sent_to;
static struct clpend_ans_out ans;
static char big[70000];

long long cl_now_ms(void) { return now; }
unsigned int compat_ticks(void) { return 1000; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
int pc_node_state(void) { return node_st; }
void pc_lamport_observe(unsigned long long v) { observed = v; }
int pc_store_count(void) { return 2; }
int pc_store_live(int i) { return i == 0; }
pcache_htable_t *pc_store_ht(int i) { (void)i; return (pcache_htable_t *)ht_c; }
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	return nlen == 1 && name[0] == 'c' ? (pcache_htable_t *)ht_c : NULL;
}
pcache_htable_t *pc_store_del_order(pcache_htable_t *ht, pcache_htable_t **second)
{
	*second = resize ? (pcache_htable_t *)ht_o : NULL;
	return ht;
}
int pc_store_eager_enabled(pcache_htable_t *ht) { (void)ht; return eager; }
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return shard; }
int pc_shard_owner(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return owner;
}
int pc_cluster_replicas(void) { return replicas; }
int pc_spread_in_set(unsigned slot, int node_id, int k) { (void)slot; (void)node_id; (void)k; return in_set; }
int pc_upstream_allowed(const char *col, size_t collen, const char *k, size_t kl)
{
	(void)col; (void)collen; (void)k; (void)kl;
	return allowed;
}
int pc_upstream_pull_extra_ms(const char *col, size_t collen) { (void)col; (void)collen; return 250; }
int pc_upstream_pull_fetch(const char *col, size_t collen, const char *key, size_t klen,
		uint32_t addr, uint16_t port, uint32_t req)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)addr; (void)port; (void)req;
	return fetch_started;
}
int pc_upstream_pull_answer_take(uint32_t *addr, uint16_t *port, uint32_t *req, char *col,
		size_t ccap, size_t *collen, char *key, size_t kcap, size_t *klen)
{
	(void)addr; (void)port; (void)req; (void)col; (void)ccap; (void)collen; (void)key;
	(void)kcap; (void)klen;
	return 0;
}
static int shadow_on;
void pcache_ht_shadow_reads(int on) { shadow_on = on; }
int pcache_ht_fetch_full(pcache_htable_t *ht, const str *key, str *val, unsigned int *expires,
		unsigned char *rflags, unsigned long long *ver)
{
	int n = vlen_big ? (int)sizeof big : 3;

	(void)ht; (void)key;
	if (!(shadow_on ? shadow_have : have))
		return -2;
	val->s = malloc((size_t)n);
	memcpy(val->s, vlen_big ? big : "val", (size_t)n);
	val->len = n;
	*expires = rec_exp;
	*rflags = PCACHE_F_JSON;
	*ver = shadow_on ? 8 : 7;
	return 0;
}
int pcache_ht_getmeta(pcache_htable_t *ht, const str *key, unsigned long long *ver,
		unsigned int *wt)
{
	(void)ht; (void)key;
	*ver = 7;
	*wt = 3;
	return 0;
}
int rec_held(unsigned int wtick) { return held && wtick == 3; }
int pcache_ht_remove_below(pcache_htable_t *ht, const str *key, unsigned long long below)
{
	(void)key;
	if ((char *)ht == ht_c)
		removed_below = (int)below;
	return 1;
}
void pc_wal_del(const char *col, const char *key, int klen) { (void)col; (void)key; (void)klen; wal_dels++; }
int pc_neg_ver(const char *col, size_t cn, const char *key, size_t kn, unsigned long long *ver)
{
	(void)col; (void)cn; (void)key; (void)kn;
	*ver = neg_v;
	return have_neg;
}
void pc_loc_set(const char *col, size_t collen, const char *key, size_t klen, int node)
{
	(void)col; (void)collen; (void)key; (void)klen;
	last_loc = node;
}
struct peer *peer_by_node(int node) { return node == 2 || node == 5 ? &C.pt.peers[node == 5] : NULL; }
uint32_t possess_probe(const char *col, size_t collen, const char *key, size_t klen, int holder)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)holder;
	probes++;
	return probe_ok ? 1 : 0;
}
int spread_next_holder(unsigned int slot, int k, int after) { (void)slot; (void)k; (void)after; return next_holder; }
void reconcile_drop(const struct clpend_ans_out *a) { (void)a; drops++; }
int clpend_retire(struct clpend *p, uint32_t req, int only_unanswered, int *worker, int *kind)
{
	(void)p; (void)req; (void)only_unanswered; (void)worker; (void)kind;
	return 1;
}
int clpend_answer(struct clpend *p, uint32_t req, int positive, int from_node,
		unsigned long long ver, uint32_t vsum, long long fwd_deadline_ms,
		struct clpend_ans_out *out)
{
	(void)p; (void)req; (void)positive; (void)from_node; (void)ver;
	CHK(positive ? (vsum & 1u) && fwd_deadline_ms == now + C.pull_timeout_ms + 700 :
		!vsum && !fwd_deadline_ms, "  a positive carries an odd value sum and the forward "
		"deadline, a negative neither");
	*out = ans;
	if (ans.stash) {
		out->stash = malloc(4);
		memcpy(out->stash, "SSSS", 4);
	}
	return verdict;
}
void post_done(int worker, uint32_t req, int found, unsigned int ttl_left,
		const unsigned char *val, int vlen)
{
	(void)worker; (void)req; (void)ttl_left; (void)val; (void)vlen;
	dones++;
	done_kind = PC_DONE_PULL;
	done_found = found;
}
void post_done_ex(int worker, uint32_t req, int kind, int found, int ok, long long newval,
		int from_node, unsigned int ttl_left, const unsigned char *val, int vlen, int jop,
		int count, unsigned long long ver, int timedout)
{
	(void)worker; (void)req; (void)ok; (void)newval; (void)from_node; (void)ttl_left;
	(void)val; (void)vlen; (void)jop; (void)count; (void)ver; (void)timedout;
	dones++;
	done_kind = kind;
	done_found = found;
}
/* S536: an unconfirmed completion (a node skipped for its mark), and the answer that ends a
 * peer's silence */
static int unconf_n, unconf_kind, unconf_node, unconf_timedout, heard_n;
void post_done_unconfirmed(int worker, uint32_t req, int kind, int node, int jop, int timedout)
{
	(void)worker; (void)req; (void)jop;
	unconf_n++;
	unconf_kind = kind;
	unconf_node = node;
	unconf_timedout = timedout;
}
void clpeers_heard_answer(struct peer *p) { (void)p; heard_n++; }
size_t build_fwd_op(unsigned char *msg, uint32_t req, int op, unsigned int ttl_rel,
		long long delta, const char *col, size_t collen, const char *key, size_t klen,
		const char *val, size_t vlen)
{
	(void)req; (void)ttl_rel; (void)delta; (void)col; (void)collen; (void)key; (void)klen;
	(void)val; (void)vlen;
	fwd_op = op;
	msg[0] = M_FWD_OP;
	return 1;
}
int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	memcpy(sent, pt, n < sizeof sent ? n : sizeof sent);
	sent_n = n;
	sent_to = to;
	return 0;
}

static pc_addr from;

/* a pull for c/"k" served; the reply as parsed, found -1 for no reply */
static struct clpull_rsp serve(int deferred)
{
	struct clpull_rsp r;

	sent_n = 0;
	pull_serve(&from, 33, "c", 1, "k", 1, deferred);
	memset(&r, 0, sizeof r);
	if (!sent_n || !clpull_rsp_parse(sent, sent_n, &r))
		r.found = -1;
	return r;
}

/* an answer to request 40 from node 2 */
static void answer(int found, unsigned long long ver)
{
	unsigned char m[128];
	struct clpull_rsp r = { 40, 2, found, 0, found ? 3 : 0, ver, 0, "abc" };
	size_t n = clpull_rsp_write(m, sizeof m, M_PULL_RSP, &r);

	sent_n = 0;
	handle_pull_rsp(m, n);
}

int main(void)
{
	struct clpull_rsp r;
	unsigned char m[128];
	size_t n;

	pc_addr_from_v4(&from, htonl(0x0a000009u), 6480);
	pc_addr_from_v4(&C.pt.peers[0].addr, htonl(0x0a000002u), 6480);
	pc_addr_from_v4(&C.pt.peers[1].addr, htonl(0x0a000005u), 6480);
	C.node_id = 3;
	C.pull_timeout_ms = 400;
	memset(big, 'b', sizeof big);

	printf("--- A: a pull served\n");
	r = serve(0);
	CHK(r.found == 1 && r.req == 33 && r.node == 3 && r.ver == 7 && r.vlen == 3 &&
		!memcmp(r.val, "val", 3) && r.ttl_left == 0 && (r.flags & PCACHE_F_JSON),
		"held: the value and version from one read, its type, no expiry");
	rec_exp = 1060;
	r = serve(0);
	CHK(r.ttl_left == 60, "an expiry 60 s ahead: ttl_left 60");
	rec_exp = 900;
	r = serve(0);
	CHK(r.ttl_left == 1, "an expiry already past: ttl_left 1, never 0 (no expiry)");
	rec_exp = 0;
	C.rec_hold = C.cfg_eager = 1;
	held = 1;
	r = serve(0);
	CHK(r.found == -1 && C.st.pull_held_recovered == 1, "a recovered record unruled: silence");
	C.rec_hold = 0;
	r = serve(0);
	CHK(r.found == 1, "the hold off: answered");
	held = 0;
	C.cfg_eager = 0;
	vlen_big = 1;
	r = serve(0);
	CHK(r.found == 0 && r.vlen == 0, "over the datagram: reported absent");
	vlen_big = 0;
	n = clpull_req_frame(m, sizeof m, 33, 4, "z", 1, "k", 1);
	sent_n = 0;
	handle_pull_req(m, n, &from);
	CHK(sent_n && clpull_rsp_parse(sent, sent_n, &r) && !r.found && C.st.pull_served == 1,
		"no such collection: absent");
	node_st = PC_NST_RECOVERING;
	sent_n = 0;
	handle_pull_req(m, n, &from);
	CHK(sent_n == 0 && C.st.pull_served == 1, "RECOVERING: silence, its absent would be "
		"authoritative");
	node_st = PC_NST_READY;

	printf("--- B: the through copy\n");
	have = 0;
	shard = 1;
	owner = 0;
	shadow_have = 1;
	r = serve(0);
	CHK(r.found == 1 && r.ver == 8 && !shadow_on, "the shard owner: its fetched copy");
	shadow_have = 0;
	fetch_started = 1;
	r = serve(0);
	CHK(r.found == -1 && C.st.pull_fetching == 1, "none yet: the fetch started, answered later");
	r = serve(1);
	CHK(r.found == 0, "the deferred answer after the fetch: absent, no second fetch");
	owner = 1;
	r = serve(0);
	CHK(r.found == 0 && C.st.pull_fetching == 1, "not the owner: absent");
	shard = 0;
	owner = 0;
	replicas = 2;
	eager = 1;
	in_set = 1;
	r = serve(0);
	CHK(r.found == -1 && C.st.pull_fetching == 2, "spread: one of the key's holders fetches");
	in_set = 0;
	r = serve(0);
	CHK(r.found == 0, "not a holder: absent");
	in_set = 1;
	allowed = 0;
	r = serve(0);
	CHK(r.found == 0, "not a through key: absent");
	allowed = 1;
	replicas = 0;
	r = serve(0);
	CHK(r.found == 0, "eager with no spread: every node fetches for itself, none for a peer");
	fetch_started = 0;
	have = 1;
	eager = 0;

	printf("--- C: the answers\n");
	ans.worker = 1;
	verdict = CLPEND_ANS_HIT;
	answer(1, 50);
	CHK(dones == 1 && done_kind == PC_DONE_PULL && done_found == 1 && observed == 50 &&
		C.st.pull_hits == 1, "a hit: completed found, the version observed");
	ans.collen = 1;
	memcpy(ans.col, "c", 1);
	have_neg = 1;
	neg_v = 50;
	answer(1, 50);
	CHK(dones == 2 && done_found == 0 && C.st.pull_misses == 1 && C.px.recv_tombstoned == 1,
		"a copy no newer than a remembered delete: answered as a miss");
	neg_v = 49;
	answer(1, 50);
	CHK(done_found == 1 && C.st.pull_hits == 2, "a newer one: a hit");
	have_neg = 0;
	verdict = CLPEND_ANS_SAME;
	answer(1, 50);
	CHK(dones == 3 && C.st.pull_hits == 3, "the same record twice: counted, nothing posted");
	verdict = CLPEND_ANS_MISS;
	answer(0, 0);
	CHK(dones == 4 && done_found == 0 && C.st.pull_misses == 2, "every node said no: a miss");
	ans.unavail_node = 9;
	answer(0, 0);
	CHK(dones == 4 && unconf_n == 1 && unconf_kind == PC_DONE_PULL && unconf_node == 9 &&
		!unconf_timedout, "S536: every node asked said no, node 9 skipped for its mark: "
		"an unconfirmed miss naming it, not a plain one");
	verdict = CLPEND_ANS_RESUME;
	ans.stash = (char *)1;
	answer(0, 0);
	CHK(dones == 4 && unconf_n == 2 && unconf_kind == PC_DONE_SET_RESUME && unconf_timedout,
		"S536: a probe's no with node 9 skipped: refused as a probe timeout, the write not replayed");
	ans.stash = NULL;
	ans.unavail_node = 0;
	CHK(heard_n > 0, "S536: an answer from a known node ends its silence (%d)", heard_n);
	verdict = CLPEND_ANS_RECONCILE;
	answer(0, 0);
	CHK(drops == 1, "nobody holds a replayed record: the reconcile drops it");
	verdict = CLPEND_ANS_RACE;
	ans.loser = 2;
	ans.winner = 5;
	ans.loser_ver = 49;
	memcpy(ans.key, "k", 1);
	ans.klen = 1;
	answer(1, 50);
	{
		unsigned int w;
		struct clfwd_key fk;
		uint64_t v;

		CHK(sent_to == &C.pt.peers[0].addr && clfwd_demote_parse(sent, sent_n, &w, &fk, &v) &&
			w == 5 && v == 49 && last_loc == 5 && C.px.demotes_sent == 1,
			"a race: the loser demoted at its version, the winner remembered");
	}
	ans.loser = 7;
	sent_n = 0;
	answer(1, 50);
	CHK(sent_n == 0 && C.px.demotes_sent == 1 && last_loc == 5, "a loser not live: no demote, "
		"the winner still remembered");
	verdict = CLPEND_ANS_PROBE_FWD;
	ans.stash = (char *)1;
	ans.stash_len = 4;
	ans.probe_op = 4;
	answer(1, 50);
	CHK(fwd_op == 1 && sent_to == &C.pt.peers[0].addr && C.px.fwd_sent == 1 && last_loc == 2,
		"probe hit: the parked write forwarded to the holder (probe op 4 is DEL, op 1)");
	ans.probe_op = 2;
	answer(1, 50);
	CHK(fwd_op == 2, "probe op 2 is INCR (2)");
	ans.probe_op = 9;
	answer(1, 50);
	CHK(fwd_op == 0, "anything else is SET (0)");
	verdict = CLPEND_ANS_RESUME;
	answer(0, 0);
	CHK(done_kind == PC_DONE_SET_RESUME, "absent fleet-wide: the write resumed on the worker");
	ans.stash = NULL;

	printf("--- D: possessed\n");
	verdict = CLPEND_ANS_POSSESS;
	replicas = 2;
	next_holder = 5;
	answer(1, 50);
	CHK(probes == 1 && C.px.spread_possess_sent == 1 && wal_dels == 0,
		"another holder follows: asked too, nothing dropped yet");
	probe_ok = 0;
	answer(1, 50);
	CHK(C.px.spread_possess_kept == 1, "its probe refused: kept");
	probe_ok = 1;
	next_holder = 0;
	answer(1, 50);
	CHK(removed_below == 51 && wal_dels == 1 && C.px.spread_reclaimed == 1,
		"the last holder's yes: ours removed below its version + 1, logged");
	removed_below = 0;
	answer(1, 0);
	CHK(removed_below == 0 && wal_dels == 1, "no version to compare: kept");
	replicas = 0;

	printf("--- E: the rest\n");
	CHK(pc_pull_deadline_ms("c", 1) == now + 400 + 250, "the deadline: timeout + the through "
		"fetch's allowance");
	pc_pull_cap_deadline(123);
	CHK(pend_cap_ms == 123, "the cap is this thread's");
	CHK(!any_eager(), "no live eager collection: nothing to pull");
	eager = 1;
	CHK(any_eager(), "one: yes");
	{
		struct clpull_rsp x = { 40, 2, 1, 0, 3, 50, 0, "abc" };

		n = clpull_rsp_write(m, sizeof m, M_PULL_RSP, &x);
		dones = 0;
		observed = 0;
		handle_pull_rsp(m, n - 1);
		CHK(dones == 0 && observed == 0, "a reply short of its value: dropped whole");
	}

	printf("clpullsrvtest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

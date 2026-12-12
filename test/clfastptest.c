/* clfastptest.c - the reconcile's fast path (clfastp.c) over the real clrecon state: the
 * returning node's ask, wait, replay and verdict; the witness's vouch, hold and paced replay. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include "compat/dprint.h"
#include "ackstate.h"
#include "metrics.h"
#include "recover.h"
#include "cluster.h"
#include "clfwd.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clrecon.h"
#include "clretain.h"
#include "clsend.h"
#include "clstate.h"
#include "cldelete.h"
#include "clrdg.h"
#include "clfastp.h"
#include "clrecwalk.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

void pc_cluster_set_reconcile_fast(int on);

/* ---- the stubs: the clock, the snapshot, the retained deletes, the marks, the sends ---- */
struct cl_state cl_C;
int compat_log_level = L_NOTICE;

static long long now = 1000000000LL;  /* 1,000,000 s */
static unsigned long long snap;
static int tombs, rdg_drops, retain_on = 1, have_incarn, behind_mark, each_n;
static unsigned int complete_s = 999000, retain_s = 3600, peer_incarn = 5, ask_incarn = 5;
static long uptime_s = 5000;
static unsigned char last[16 + CLFWD_TOMB_MAX], done[10];
static size_t last_n;
static int seals, dones;

long long cl_now_ms(void) { return now; }
long long cl_witness_grace_ms(void) { return 20000; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
unsigned long long pc_recovered_snapshot_wall(void) { return snap; }
long pc_recovered_records(void) { return 123; }
long pc_metrics_uptime(void) { return uptime_s; }
int is_witness(const struct peer *p) { (void)p; return 1; }
void rdg_drop(void) { rdg_drops++; }
struct peer *peer_by_node(int node) { return node == 2 ? &C.pt.peers[0] : NULL; }
int handle_tombstone(const unsigned char *pt, size_t n) { (void)pt; (void)n; tombs++; return 0; }
int clretain_enabled(void) { return retain_on; }
unsigned int clretain_retain_s(void) { return retain_s; }
unsigned int clretain_complete_since(unsigned int t) { (void)t; return complete_s; }

int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	(void)to;
	seals++;
	if (pt[0] == M_TOMB_DONE) {
		memcpy(done, pt, sizeof done);
		dones++;
	}
	memcpy(last, pt, n);
	last_n = n;
	return 0;
}

int pc_ack_fleet_incarn(uint64_t member, uint32_t *incarn)
{
	(void)member;
	*incarn = peer_incarn;
	return have_incarn;
}

/* one delete forgotten at 999,950 s through seq 10; the asker's mark is 9 when behind */
int pc_ack_fleet_mark(uint64_t member, uint64_t oid, uint32_t sincarn, uint64_t *mark)
{
	(void)member; (void)oid; (void)sincarn;
	*mark = behind_mark ? 9 : 10;
	return 1;
}

int clretain_forgot_each(int (*cb)(uint64_t oid, uint32_t incarn, uint64_t through,
		unsigned int at_s, void *ctx), void *ctx)
{
	if (cb(1, 1, 10, 999000, ctx))
		return 1;
	return cb(1, 1, 10, 999950, ctx);
}

unsigned int clretain_each(unsigned int since_s, unsigned int upto_s,
		void (*cb)(const char *col, size_t cn, const char *key, size_t kn,
			uint64_t ver, int expiry, uint64_t oid, uint32_t incarn,
			uint64_t seq, void *ctx), void *ctx)
{
	int i;

	(void)since_s; (void)upto_s;
	for (i = 0; i < each_n; i++)
		cb("col", 3, "key", 3, 7, i == 0 ? 2 : 0, 1, 1, (uint64_t)i + 1, ctx);
	return (unsigned int)each_n;
}

/* the clock moves on; both peers were heard just now */
static void tick(long long ms)
{
	now += ms;
	C.pt.peers[0].last_seen_ms = C.pt.peers[1].last_seen_ms = now;
}

static void fresh(void)
{
	clrecon_fp_drop_seen(&C.fp);
	memset(&C.fp, 0, sizeof C.fp);
	C.rec_start_ms = 0;
}

static size_t rpl(unsigned char *m, uint32_t req, uint32_t seq)
{
	struct clfwd_key k = { "col", 3, "key", 3 };

	m[0] = M_TOMB_RPL;
	fp_put32(m + 1, req);
	fp_put32(m + 5, seq);
	return 9 + clfwd_tomb_build_n(m + 9, M_TOMBSTONE, &k, 5, 0, NULL);
}

static void verdict(uint32_t req, int st, uint32_t n, const pc_addr *from)
{
	unsigned char m[10];

	m[0] = M_TOMB_DONE;
	fp_put32(m + 1, req);
	m[5] = (unsigned char)st;
	fp_put32(m + 6, n);
	handle_tomb_done(m, sizeof m, from);
}

static void ask_of(struct peer *p, uint32_t req, uint32_t age, int with_incarn)
{
	unsigned char m[13];

	m[0] = M_TOMB_REQ;
	fp_put32(m + 1, req);
	fp_put32(m + 5, age);
	fp_put32(m + 9, ask_incarn);
	handle_tomb_req(m, with_incarn ? 13 : 9, &p->addr);
}

int main(void)
{
	static unsigned char m[16 + CLFWD_TOMB_MAX];
	struct peer *w = &C.pt.peers[0], *a = &C.pt.peers[1];
	unsigned int age;
	uint32_t req;
	size_t n;

	pc_addr_from_v4(&w->addr, htonl(0x0a000002u), 6480);
	pc_addr_from_v4(&a->addr, htonl(0x0a000003u), 6480);
	w->node = 2;
	a->node = 3;
	w->last_seen_ms = a->last_seen_ms = now;
	C.pt.n_peers = 2;
	C.recon.witness = 2;
	C.self_incarn = 0x01020304u;

	printf("--- A: the codec\n");
	fp_put32(m, 0xdeadbeefu);
	CHK(m[0] == 0xde && m[3] == 0xef && fp_get32(m) == 0xdeadbeefu, "big-endian, round trip");

	printf("--- B: when the fast path is not taken\n");
	pc_cluster_set_reconcile_fast(0);
	CHK(fp_step() == 0 && C.fp.state == FPS_WALK && C.st.reconcile_fast == 0 &&
		!strcmp(C.st.reconcile_fast_why, "reconcile_fast = no"), "reconcile_fast off: walk (%s)",
		C.st.reconcile_fast_why);
	CHK(fp_step() == 0, "and FPS_WALK stays out of it");
	pc_cluster_set_reconcile_fast(1);
	fresh();
	CHK(fp_step() == 0 && C.fp.state == FPS_WALK && strstr(C.st.reconcile_fast_why, "no snapshot"),
		"no snapshot loaded: walk");
	fresh();
	snap = (unsigned long long)time(NULL) + 1000;
	CHK(fp_step() == 0 && strstr(C.st.reconcile_fast_why, "earlier than its own snapshot"),
		"a clock behind its own snapshot: walk");

	printf("--- C: asked, and a silent witness\n");
	fresh();
	snap = (unsigned long long)time(NULL) - 100;
	CHK(fp_step() == 1 && C.fp.state == FPS_WAIT && C.fp.tries == 1 && C.rec_start_ms == now,
		"asked: waiting, one try, the pass's clock started");
	age = fp_get32(last + 5);
	CHK(last_n == 13 && last[0] == M_TOMB_REQ && fp_get32(last + 1) == C.fp.req &&
		(age == 100 || age == 101) && fp_get32(last + 9) == C.self_incarn,
		"the ask: [M_TOMB_REQ][req][age %u s][incarnation]", age);
	tick(FP_QUIET_MS - 1);
	CHK(fp_step() == 1 && seals == 1, "quiet less than FP_QUIET_MS: held");
	tick(1);
	CHK(fp_step() == 1 && seals == 2 && C.fp.tries == 2, "then asked again");
	tick(FP_QUIET_MS);
	CHK(fp_step() == 1 && seals == 3 && C.fp.tries == 3, "and a third time");
	tick(FP_QUIET_MS);
	CHK(fp_step() == 0 && C.fp.state == FPS_WALK &&
		strstr(C.st.reconcile_fast_why, "node 2 did not answer"),
		"silent after FP_TRIES: walk (%s)", C.st.reconcile_fast_why);

	printf("--- D: the replay and the verdict\n");
	fresh();
	fp_step();
	req = C.fp.req;
	n = rpl(m, req, 0);
	m[9] = M_TOMB_REQ;
	handle_tomb_rpl(m, n, &w->addr);
	handle_tomb_rpl(m, 9, &w->addr);
	CHK(tombs == 0 && C.fp.got == 0, "not a tombstone after the header, or cut: nothing");
	n = rpl(m, req, 0);
	handle_tomb_rpl(m, n, &w->addr);
	handle_tomb_rpl(m, n, &w->addr);
	CHK(tombs == 2 && C.fp.got == 1, "seq 0 twice: applied both times, numbered once");
	n = rpl(m, req, 1);
	handle_tomb_rpl(m, n, &a->addr);
	n = rpl(m, req + 1, 1);
	handle_tomb_rpl(m, n, &w->addr);
	CHK(tombs == 4 && C.fp.got == 1, "from another node or another request: applied, not counted");
	verdict(req, TOMBFP_OK, 2, &w->addr);
	CHK(C.fp.state == FPS_WAIT && C.fp.n == 2 && fp_step() == 1, "OK, 2 sent, 1 held: waiting");
	n = rpl(m, req, 1);
	handle_tomb_rpl(m, n, &w->addr);
	CHK(fp_step() == 0 && C.fp.state == FPS_DONE, "the second held: done");
	tick(250);
	C.reconcile_on = 1;
	fp_finish();
	CHK(!C.reconcile_on && C.st.reconcile_fast == 1 && C.st.reconcile_fast_deletes == 2 &&
		C.st.reconcile_ms == 250 && rdg_drops == 1 && C.fp.seen == NULL,
		"finished: reconcile off, 2 deletes, 250 ms from the ask, the bitmap freed");
	fresh();
	fp_step();
	n = rpl(m, C.fp.req, FP_SEEN_MAX);
	handle_tomb_rpl(m, n, &w->addr);
	CHK(C.fp.state == FPS_WALK && strstr(C.st.reconcile_fast_why, "larger than this node numbers"),
		"a seq past FP_SEEN_MAX: walk");
	{
		static const struct { int st; const char *why; } v[] = {
			{ TOMBFP_OFF, "keeps no retained deletes" },
			{ TOMBFP_LOST, "tombstone_retain_max cap" },
			{ TOMBFP_BEHIND, "marks are below them" },
			{ TOMBFP_OLDER, "do not reach back" } };
		unsigned int i;

		for (i = 0; i < sizeof v / sizeof v[0]; i++) {
			fresh();
			fp_step();
			verdict(C.fp.req, v[i].st, 0, &w->addr);
			CHK(C.fp.state == FPS_WALK && strstr(C.st.reconcile_fast_why, v[i].why),
				"verdict %d: walk (%s)", v[i].st, v[i].why);
		}
	}
	fresh();
	fp_step();
	verdict(C.fp.req, TOMBFP_OFF, 0, &a->addr);
	CHK(C.fp.state == FPS_WAIT, "a verdict from a node not asked: ignored");
	fresh();

	printf("--- E: the witness vouches\n");
	/* now_s 1,000,020: an age of 100 asks from 1,000,020 - 100 - 10 = 999,910 */
	now = 1000020000LL;
	tick(0);
	seals = dones = 0;
	retain_on = 0;
	ask_of(a, 9, 100, 1);
	CHK(dones == 1 && done[5] == TOMBFP_OFF && fp_get32(done + 1) == 9 && !a->fp_on &&
		C.st.reconcile_fast_refused == 1, "no retained deletes: OFF, refused");
	retain_on = 1;
	ask_of(a, 9, 4000, 1);
	CHK(dones == 2 && done[5] == TOMBFP_OLDER, "a window older than retain_s: OLDER");
	uptime_s = 100;
	ask_of(a, 9, 100, 1);
	CHK(dones == 3 && done[5] == TOMBFP_OLDER, "a window from before this node's start and "
		"its grace: OLDER");
	uptime_s = 5000;
	complete_s = 999950;
	ask_of(a, 9, 100, 1);
	CHK(dones == 4 && done[5] == TOMBFP_LOST, "the cap lost deletes inside it: LOST");
	complete_s = 999000;
	ask_of(a, 9, 100, 1);
	CHK(dones == 4 && a->fp_on == 1 && a->fp_req == 9 && a->fp_from == 999910 &&
		a->fp_win == 60 && a->fp_seq == 0, "an older build's asker (no identity): replaying "
		"from 999,910 s");
	ask_of(a, 9, 100, 1);
	CHK(a->fp_on == 1 && dones == 4, "the same request again: no change");

	printf("--- F: the paced replay\n");
	each_n = 0;
	fp_replay_tick();
	CHK(a->fp_on == 1 && a->fp_mark == 999970 && a->fp_win == 120 && dones == 4,
		"60 s replayed, few sent: the window doubles to 120 s");
	each_n = 5000;
	a->fp_win = 10;
	fp_replay_tick();
	CHK(a->fp_mark == 999980 && a->fp_win == 5 && a->fp_seq == 5000 && last[0] == M_TOMB_RPL &&
		fp_get32(last + 1) == 9 && fp_get32(last + 5) == 4999,
		"5000 sent in 10 s: halved; each [M_TOMB_RPL][req][seq] numbered from 0");
	each_n = 2;
	a->fp_win = 3600;
	fp_replay_tick();
	CHK(a->fp_on == 0 && dones == 5 && done[5] == TOMBFP_OK && fp_get32(done + 6) == 5002 &&
		C.st.reconcile_fast_served == 1, "the window reaches now: OK with the 5002 sent");
	a->last_seen_ms = now - PEER_UP_MS;
	ask_of(a, 10, 100, 1);
	fp_replay_tick();
	CHK(a->fp_on == 0 && dones == 5, "an asker gone quiet: dropped, nothing said");
	tick(0);

	printf("--- G: held for the asker's marks\n");
	a->has_ident = 1;
	have_incarn = 0;
	ask_of(a, 11, 100, 1);
	CHK(a->fp_on == 2 && a->fp_hold_ms == now + 3000 && dones == 5,
		"its marks not in: held 3 s");
	tick(2999);
	fp_replay_tick();
	CHK(a->fp_on == 2 && dones == 5, "2999 ms: still held");
	tick(1);
	fp_replay_tick();
	CHK(a->fp_on == 0 && dones == 6 && done[5] == TOMBFP_BEHIND, "3 s with no marks: BEHIND");
	have_incarn = 1;
	ask_incarn = 6;
	ask_of(a, 12, 100, 1);
	CHK(a->fp_on == 2, "marks from its earlier incarnation only: held");
	peer_incarn = 6;
	fp_replay_tick();
	CHK(a->fp_on == 1, "this one's marks reach what was forgotten: replaying");
	a->fp_on = 0;
	behind_mark = 1;
	ask_of(a, 13, 100, 1);
	CHK(a->fp_on == 0 && dones == 7 && done[5] == TOMBFP_BEHIND,
		"a mark below a forgotten delete inside the window: BEHIND");
	behind_mark = 0;
	ask_of(a, 14, 100, 0);
	CHK(a->fp_on == 1 && a->fp_incarn == 0, "an ask without the incarnation: no wait on it");

	clrecon_fp_drop_seen(&C.fp);
	printf("clfastptest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

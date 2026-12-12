/* clbulkiotest.c - the bulk plane's peer-thread side (clbulkio.c): boot_tick's gates and what each
 * bootstrap verdict does, the candidate pick (a rejoin's survivor, then holders, then id), and a
 * staged build's relay - who is asked, who is older or busy, and the frame each is offered. */
#include <arpa/inet.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "compat/compat.h"
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "core/pcache_arena.h"
#include "quiesce.h"
#include "store.h"
#include "upstream.h"
#include "upgrade.h"
#include "wal.h"
#include "ackstate.h"
#include "events.h"
#include "pc_noise.h"
#include "cluster.h"
#include "clboot.h"
#include "clbulk.h"
#include "clmemb.h"
#include "clmig.h"
#include "clorder.h"
#include "clpeers.h"
#include "clplace.h"
#include "clrecv.h"
#include "clspread.h"
#include "cltomb.h"
#include "logrl.h"
#include "clstate.h"
#include "clfwdh.h"
#include "clpullsrv.h"
#include "clrecwalk.h"
#include "clresync.h"
#include "clbulkio.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* the stage frame's header: length, sha256, has-sig, signature, version length */
#define T_STAGE_HDR (8 + 32 + 1 + PC_UPG_SIG_LEN + 1)

/* ---- the stubs: the boot verdicts the test's to choose, the handoff and offers captured ---- */
struct cl_state cl_C;
uint8_t psk_accept[PC_NOISE_KEYLEN];
int have_psk_accept, self_boot_delay_ms;
__thread unsigned long long pcache_last_ver;
int compat_log_level = L_NOTICE;

static long long now = 600000000;
static pthread_mutex_t bmx = PTHREAD_MUTEX_INITIALIZER;
static int node_st = PC_NST_RECOVERING, boot_done, act_before = CLBOOT_WAIT, act_after = CLBOOT_WAIT;
static int tick_states, afters, picked, state_sets, state_set_to, losts, fleet_eaches, floors_n;
static int handoffs, hand_n, hand_id[BOOT_MAX_CAND], floor_id[BOOT_MAX_CAND];
static pc_addr hand_addr[BOOT_MAX_CAND];
static int witness_of[PC_CL_MAXPEER], short_of[PC_CL_MAXPEER];
static struct pc_member mem[8];
static uint32_t mem_feat[8];
static int nmem, room = 1, offer_ok = 1, offers, notes;
static unsigned int note_status[16];
static uint32_t note_addr[16];
static unsigned char *offered;
static size_t offered_len;
static unsigned int offered_recs;
static int offered_kind;
static pc_addr offered_to;

long long cl_now_ms(void) { return now; }
unsigned int compat_ticks(void) { return 1; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
int pc_logrl_ok(int reason, const pc_addr *src) { (void)reason; (void)src; return 0; }
int pc_node_state(void) { return node_st; }
void pc_node_state_set(int st) { state_sets++; state_set_to = st; }
int pc_node_state_move(int from, int to) { (void)from; (void)to; return 0; }
int clboot_done(const struct clboot *b) { (void)b; return boot_done; }
pthread_mutex_t *clbulk_lock(struct clbulk *b) { (void)b; return &bmx; }
void clboot_tick_state(struct clboot *b, pthread_mutex_t *mx, int *pending, int *failed_round)
{
	(void)b; (void)mx;
	tick_states++;
	*pending = 0;
	*failed_round = 0;
}
int clboot_before_pick(struct clboot *b, long long t, int pending, int failed_round)
{
	(void)b; (void)t; (void)pending; (void)failed_round;
	return act_before;
}
int clboot_after_pick(struct clboot *b, long long t, int failed_round, int p)
{
	(void)b; (void)t; (void)failed_round;
	afters++;
	picked = p;
	return act_after;
}
void clboot_handoff(struct clboot *b, pthread_mutex_t *mx, const pc_addr *addr, const int *id, int n)
{
	int i;

	(void)b; (void)mx;
	handoffs++;
	hand_n = n;
	for (i = 0; i < n && i < BOOT_MAX_CAND; i++) {
		hand_addr[i] = addr[i];
		hand_id[i] = id[i];
	}
}
void acks_boot_floors(const int *ids, int n)
{
	int i;

	floors_n = n;
	for (i = 0; i < n && i < BOOT_MAX_CAND; i++)
		floor_id[i] = ids[i];
}
void rejoin_lost(const char *why) { (void)why; losts++; }
int pc_ack_fleet_each(clackf_each_cb cb, void *ctx) { (void)cb; (void)ctx; fleet_eaches++; return 0; }
int spcs_cb(uint64_t member, uint32_t incarn, uint64_t oid, uint32_t sincarn, uint64_t mark, void *ctx)
{
	(void)member; (void)incarn; (void)oid; (void)sincarn; (void)mark; (void)ctx;
	return 0;
}
int is_witness(const struct peer *p) { return witness_of[p - C.pt.peers]; }
int peer_short(const struct peer *p, const struct spcs *s, long long t, int final)
{
	(void)s; (void)t; (void)final;
	return short_of[p - C.pt.peers];
}
struct peer *peer_by_node(int node) { return clpeers_by_id_live(&C.pt, node, now); }
int pc_cluster_members(struct pc_member *out, int max)
{
	int i;

	for (i = 0; i < nmem && i < max; i++)
		out[i] = mem[i];
	return i;
}
int pc_member_fact(const struct pc_member *m, uint32_t key, uint32_t *val)
{
	int i;

	for (i = 0; i < nmem; i++)
		if (mem[i].addr.s_addr == m->addr.s_addr && key == PC_FACT_FEATURES && mem_feat[i]) {
			*val = mem_feat[i];
			return 1;
		}
	return 0;
}
int clbulk_room(struct clbulk *b) { (void)b; return room; }
int clbulk_offer(struct clbulk *b, unsigned char *buf, size_t len, unsigned int recs, int kind,
		const pc_addr *to)
{
	(void)b;
	if (!offer_ok)
		return 0;
	offers++;
	free(offered);                     /* the queue owns it: the test keeps the last */
	offered = buf;
	offered_len = len;
	offered_recs = recs;
	offered_kind = kind;
	offered_to = *to;
	return 1;
}
/* the build copy's allocation made to fail (linked with --wrap=malloc): only a request of
 * exactly fail_size bytes, so nothing else the test or the module allocates is touched */
static size_t fail_size;
void *__real_malloc(size_t n);
void *__wrap_malloc(size_t n);
void *__wrap_malloc(size_t n)
{
	return fail_size && n == fail_size ? NULL : __real_malloc(n);
}
void pc_upg_relay_note(uint32_t addr_be, unsigned int status)
{
	if (notes < 16) {
		note_addr[notes] = addr_be;
		note_status[notes] = status;
	}
	notes++;
}

/* ---- linked, never reached from boot_tick or the relay: the bulk thread's ---- */
int clboot_take_cands(struct clboot *b, pthread_mutex_t *mx, pc_addr *cand, int *node)
{ (void)b; (void)mx; (void)cand; (void)node; return 0; }
void clboot_pull_ok(struct clboot *b, pthread_mutex_t *mx) { (void)b; (void)mx; }
void clboot_pull_failed(struct clboot *b, pthread_mutex_t *mx) { (void)b; (void)mx; }
size_t clbulk_bootreq_write(unsigned char *buf, size_t cap, int kind, int node)
{ (void)buf; (void)cap; (void)kind; (void)node; return 0; }
int clbulk_bootreq_parse(const unsigned char *p, size_t n, int *kind, int *node)
{ (void)p; (void)n; (void)kind; (void)node; return 0; }
int clbulk_take(struct clbulk *b, unsigned char **buf, size_t *len, unsigned int *recs, int *kind, pc_addr *to)
{ (void)b; (void)buf; (void)len; (void)recs; (void)kind; (void)to; return 0; }
void clbulk_done(struct clbulk *b) { (void)b; }
size_t clbulk_hs1_frame(unsigned char *buf, size_t cap, int principal, size_t paylen)
{ (void)buf; (void)cap; (void)principal; (void)paylen; return 0; }
size_t clbulk_hs2_frame(unsigned char *buf, size_t cap, size_t paylen) { (void)buf; (void)cap; (void)paylen; return 0; }
int clbulk_io(int fd, int wr, void *buf, size_t n) { (void)fd; (void)wr; (void)buf; (void)n; return -1; }
size_t clbulk_len_get(const unsigned char *p) { (void)p; return 0; }
int clbulk_recv_exact(int fd, struct pc_cipherstate *cs, unsigned char *stash, size_t *slen, size_t scap,
		unsigned char *out, size_t want)
{ (void)fd; (void)cs; (void)stash; (void)slen; (void)scap; (void)out; (void)want; return -1; }
int clbulk_send(int fd, struct pc_cipherstate *cs, const unsigned char *p, size_t n)
{ (void)fd; (void)cs; (void)p; (void)n; return -1; }
void clmig_rec_hdr_parse(const unsigned char *p, struct clmig_rec *r) { (void)p; memset(r, 0, sizeof *r); }
void clmig_rec_write(unsigned char *p, const struct clmig_rec *r) { (void)p; (void)r; }
int clorder_take_back(pcache_htable_t *ht, const str *k, unsigned long long ver, unsigned long long tv)
{ (void)ht; (void)k; (void)ver; (void)tv; return 0; }
int dropfloor_refuses(const char *col, size_t cn, const char *key, size_t kn, unsigned long long ver)
{ (void)col; (void)cn; (void)key; (void)kn; (void)ver; return 0; }
void nomem_drop(pcache_htable_t *ht, const char *col, size_t cn, const str *k, unsigned long long ver)
{ (void)ht; (void)col; (void)cn; (void)k; (void)ver; }
void pcache_arena_flush_if_asked(void) {}
int pcache_ht_iter_meta(pcache_htable_t *ht, pcache_iter_meta_cb cb, void *ctx) { (void)ht; (void)cb; (void)ctx; return 0; }
int pcache_ht_store_peer(pcache_htable_t *ht, const str *key, const str *val, unsigned int expires,
		unsigned char rflags, unsigned long long ver)
{ (void)ht; (void)key; (void)val; (void)expires; (void)rflags; (void)ver; return -1; }
int pcache_ht_store_ver(pcache_htable_t *ht, const str *key, const str *val, unsigned int expires,
		unsigned char rflags, unsigned long long ver)
{ (void)ht; (void)key; (void)val; (void)expires; (void)rflags; (void)ver; return -1; }
int pc_cluster_replicas(void) { return 0; }
void pc_ev_applied(pcache_htable_t *ht, const str *key) { (void)ht; (void)key; }
void pc_hs_init_initiator(struct pc_handshake *hs, const uint8_t *prologue, size_t plen) { (void)hs; (void)prologue; (void)plen; }
void pc_hs_init_responder(struct pc_handshake *hs, const uint8_t *prologue, size_t plen) { (void)hs; (void)prologue; (void)plen; }
int pc_hs_read_msg1(struct pc_handshake *hs, const uint8_t psk[32], const uint8_t *msg, size_t mlen,
		uint8_t *payload, size_t *paylen)
{ (void)hs; (void)psk; (void)msg; (void)mlen; (void)payload; (void)paylen; return -1; }
int pc_hs_read_msg2(struct pc_handshake *hs, const uint8_t *msg, size_t mlen, uint8_t *payload,
		size_t *paylen, struct pc_cipherstate *send, struct pc_cipherstate *recv)
{ (void)hs; (void)msg; (void)mlen; (void)payload; (void)paylen; (void)send; (void)recv; return -1; }
int pc_hs_write_msg1(struct pc_handshake *hs, const uint8_t psk[32], const uint8_t *payload,
		size_t paylen, uint8_t *out, size_t *outlen)
{ (void)hs; (void)psk; (void)payload; (void)paylen; (void)out; (void)outlen; return -1; }
int pc_hs_write_msg2(struct pc_handshake *hs, const uint8_t *payload, size_t paylen, uint8_t *out,
		size_t *outlen, struct pc_cipherstate *send, struct pc_cipherstate *recv)
{ (void)hs; (void)payload; (void)paylen; (void)out; (void)outlen; (void)send; (void)recv; return -1; }
void pc_loc_clear(const char *col, size_t collen, const char *key, size_t klen) { (void)col; (void)collen; (void)key; (void)klen; }
int pc_neg_ver(const char *col, size_t cn, const char *key, size_t kn, unsigned long long *ver)
{ (void)col; (void)cn; (void)key; (void)kn; (void)ver; return 0; }
void pc_qs_enter(void) {}
void pc_qs_exit(void) {}
int pc_spread_in_set(unsigned slot, int node_id, int k) { (void)slot; (void)node_id; (void)k; return 0; }
int pc_store_count(void) { return 0; }
int pc_store_eager_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
pcache_htable_t *pc_store_find(const char *name, size_t nlen) { (void)name; (void)nlen; return NULL; }
pcache_htable_t *pc_store_ht(int i) { (void)i; return NULL; }
int pc_store_live(int i) { (void)i; return 0; }
const char *pc_store_name(int i) { (void)i; return ""; }
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
int pc_upg_stage_abort(const char *id, const char **err) { (void)id; (void)err; return -1; }
int pc_upg_stage_begin(long long size, const char *sha_hex, const unsigned char *sig, const char *version,
		char *id, size_t idl, const char **err)
{ (void)size; (void)sha_hex; (void)sig; (void)version; (void)id; (void)idl; (void)err; return -1; }
int pc_upg_stage_chunk(const char *id, long long off, const void *data, size_t n, long long *got, const char **err)
{ (void)id; (void)off; (void)data; (void)n; (void)got; (void)err; return -1; }
int pc_upg_stage_end(const char *id, char *sha_hex, size_t shl, char *who, size_t wl, const char **err)
{ (void)id; (void)sha_hex; (void)shl; (void)who; (void)wl; (void)err; return -1; }
unsigned int pc_upstream_copy_exp(const char *col, size_t collen, unsigned int ttl) { (void)col; (void)collen; return ttl; }
void pc_upstream_note_copy(const char *col, size_t collen, const char *k, size_t kl, unsigned int exp,
		unsigned long long ver)
{ (void)col; (void)collen; (void)k; (void)kl; (void)exp; (void)ver; }
void pc_wal_upsert_fl(const char *col, const char *key, int klen, const char *val, int vlen,
		unsigned int expires_ticks, unsigned long long ver, unsigned char flags)
{ (void)col; (void)key; (void)klen; (void)val; (void)vlen; (void)expires_ticks; (void)ver; (void)flags; }
void pc_lamport_observe(unsigned long long seen) { (void)seen; }
void shard_note_change(void) {}
char *sodium_bin2hex(char * const hex, const size_t hex_maxlen, const unsigned char * const bin, const size_t bin_len)
{ (void)bin; (void)bin_len; if (hex_maxlen) hex[0] = 0; return hex; }

static pc_addr addr(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

/* slot @i: node @node, live, in @nstate, holding @ent records, a witness */
static void peer(int i, int node, int nstate, unsigned int ent)
{
	struct peer *p = &C.pt.peers[i];

	memset(p, 0, sizeof *p);
	p->addr = addr(i + 2);
	p->node = node;
	p->nstate = nstate;
	p->entries = ent;
	p->incarn = 100 + (unsigned)node;
	p->last_seen_ms = now;
	witness_of[i] = 1;
	short_of[i] = 0;
	if (C.pt.n_peers <= i)
		C.pt.n_peers = i + 1;
}

static void counters_reset(void)
{
	tick_states = afters = picked = state_sets = state_set_to = losts = fleet_eaches = 0;
	floors_n = handoffs = hand_n = offers = notes = 0;
	memset(hand_id, 0, sizeof hand_id);
	memset(floor_id, 0, sizeof floor_id);
	memset(hand_addr, 0, sizeof hand_addr);
	memset(note_status, 0, sizeof note_status);
	memset(note_addr, 0, sizeof note_addr);
	free(offered);
	offered = NULL;
	offered_len = 0;
	offered_recs = 0;
	offered_kind = 0;
	memset(&offered_to, 0, sizeof offered_to);
}

/* every precondition a section reads, set at its start: a recovering joiner, nobody yet */
static void world(void)
{
	memset(&C.pt, 0, sizeof C.pt);
	memset(C.rejoin_cand, 0, sizeof C.rejoin_cand);
	memset(C.rejoin_inc, 0, sizeof C.rejoin_inc);
	C.rejoin_ncand = 0;
	C.rejoin_on = C.rejoin_whole = C.decide_on = C.boot_prefer = 0;
	C.bt.rounds = 3;
	node_st = PC_NST_RECOVERING;
	boot_done = 0;
	act_before = CLBOOT_PICK;
	act_after = CLBOOT_WAIT;
	nmem = 0;
	memset(mem, 0, sizeof mem);
	memset(mem_feat, 0, sizeof mem_feat);
	room = offer_ok = 1;
	counters_reset();
}

static struct pc_member *member(int i, int last, uint32_t feat)
{
	struct pc_member *m = &mem[i];

	memset(m, 0, sizeof *m);
	m->addr.s_addr = htonl(0x0a000000u | (unsigned)last);
	m->node = i + 1;
	m->live = 1;
	m->gone_s = -1;
	mem_feat[i] = feat;
	if (nmem <= i)
		nmem = i + 1;
	return m;
}

int main(void)
{
	static const unsigned char sha[32] = { 0x51, [31] = 0x5f }, sig[PC_UPG_SIG_LEN] = { 0x61, [63] = 0x6f };
	static const char data[5] = { 'B', 'U', 'I', 'L', 'D' };
	int older, i, ok;

	printf("--- A: boot_tick's gates\n");
	world();
	node_st = PC_NST_READY;
	boot_tick(now);
	CHK(tick_states == 0 && afters == 0, "a READY node pulls nothing");
	world();
	boot_done = 1;
	boot_tick(now);
	CHK(tick_states == 0, "a bootstrap already done: nothing");
	world();
	C.rejoin_on = -1;
	boot_tick(now);
	CHK(tick_states == 0, "a rejoin held for the pass's ruling: nothing");
	world();
	C.decide_on = 1;
	boot_tick(now);
	CHK(tick_states == 0, "a decide pass open: nothing");
	world();
	act_before = CLBOOT_WAIT;
	boot_tick(now);
	CHK(tick_states == 1 && afters == 0 && state_sets == 0, "recovering, WAIT: the state read, no pick");

	printf("--- B: what each verdict does\n");
	world();
	act_before = CLBOOT_GIVE_UP;
	boot_tick(now);
	CHK(state_sets == 1 && state_set_to == PC_NST_READY && losts == 0, "GIVE_UP: ready, the push backfills");
	world();
	act_before = CLBOOT_DEADLINE;
	boot_tick(now);
	CHK(state_sets == 1 && state_set_to == PC_NST_READY, "DEADLINE: ready");
	world();
	act_after = CLBOOT_EMPTY;
	boot_tick(now);
	CHK(afters == 1 && picked == 0 && state_sets == 1 && state_set_to == PC_NST_READY,
		"PICK with no peer (picked 0), then EMPTY: ready");
	world();
	C.rejoin_on = 1;
	act_before = CLBOOT_GIVE_UP;
	boot_tick(now);
	CHK(losts == 1 && state_sets == 0, "a rejoin's GIVE_UP: the rejoin is lost, the node not made ready");
	world();
	C.rejoin_on = 1;
	act_after = CLBOOT_DEADLINE;
	boot_tick(now);
	CHK(losts == 1 && state_sets == 0, "a rejoin's DEADLINE after the pick: lost too");
	world();
	C.rejoin_on = 1;
	act_before = CLBOOT_EMPTY;
	boot_tick(now);
	CHK(losts == 0 && state_sets == 1, "a rejoin's EMPTY: ready, not lost");

	printf("--- C: the candidate pick\n");
	world();
	peer(0, 5, PC_NST_READY, 0);
	peer(1, 3, PC_NST_READY, 10);
	peer(2, 2, PC_NST_READY, 10);
	peer(3, 1, PC_NST_RECOVERING, 10);   /* not ready: never a candidate */
	peer(4, 0, PC_NST_READY, 10);        /* no id */
	peer(5, 4, PC_NST_READY, 10);
	C.pt.peers[5].last_seen_ms = now - PEER_UP_MS;   /* not live */
	boot_tick(now);
	CHK(picked == 1 && handoffs == 1 && hand_n == 3 && hand_id[0] == 2 && hand_id[1] == 3 &&
		hand_id[2] == 5, "holders first by id, then the empty one: %d %d %d", hand_id[0],
		hand_id[1], hand_id[2]);
	CHK(pc_addr_eq(&hand_addr[0], &C.pt.peers[2].addr) && pc_addr_eq(&hand_addr[2], &C.pt.peers[0].addr),
		"each id with its own address");
	CHK(floors_n == 3 && floor_id[0] == 2 && floor_id[2] == 5 && C.rejoin_ncand == 0,
		"the ack floors told the same list; no rejoin, no survivors noted");
	world();
	peer(0, 5, PC_NST_READY, 0);
	peer(1, 3, PC_NST_READY, 10);
	peer(2, 2, PC_NST_READY, 10);
	C.boot_prefer = 5;
	boot_tick(now);
	CHK(hand_n == 3 && hand_id[0] == 5 && hand_id[1] == 2 && hand_id[2] == 3,
		"the preferred survivor first even holding nothing: %d %d %d", hand_id[0], hand_id[1],
		hand_id[2]);
	world();
	for (i = 0; i < BOOT_MAX_CAND + 2; i++)
		peer(i, 20 - i, PC_NST_READY, 1);
	boot_tick(now);
	ok = hand_n == BOOT_MAX_CAND;
	for (i = 0; i < BOOT_MAX_CAND; i++)
		ok &= hand_id[i] == 11 + i;
	CHK(ok, "%d holders: the %d lowest ids, in order (first %d, last %d)", BOOT_MAX_CAND + 2,
		BOOT_MAX_CAND, hand_id[0], hand_id[BOOT_MAX_CAND - 1]);

	world();
	peer(0, 5, PC_NST_READY, 0);
	peer(1, 3, PC_NST_RECOVERING, 10);
	boot_tick(now);
	CHK(picked == 0 && handoffs == 0 && floors_n == 0,
		"the ready ones empty, one not ready holds records: wait for it (0)");
	world();
	peer(0, 5, PC_NST_READY, 0);
	peer(1, 3, PC_NST_READY, 0);
	boot_tick(now);
	CHK(picked == 2 && handoffs == 0 && floors_n == 2, "every ready one empty: nothing to pull (2), floors told");
	world();
	peer(0, 5, PC_NST_RECOVERING, 10);
	boot_tick(now);
	CHK(picked == 0 && floors_n == 0, "no ready peer: 0");

	world();
	C.rejoin_on = 1;
	peer(0, 5, PC_NST_READY, 10);
	peer(1, 3, PC_NST_READY, 10);
	peer(2, 2, PC_NST_READY, 10);
	witness_of[2] = 0;
	boot_tick(now);
	CHK(picked == 1 && hand_n == 2 && hand_id[0] == 3 && hand_id[1] == 5 && fleet_eaches == 0,
		"a rejoin takes witnesses only (node 2 is none): 3 5");
	CHK(C.rejoin_ncand == 2 && C.rejoin_cand[0] == 3 && C.rejoin_inc[0] == 103 &&
		C.rejoin_cand[1] == 5 && C.rejoin_inc[1] == 105, "the survivors and their incarnations noted");
	world();
	C.rejoin_on = 1;
	C.rejoin_whole = 1;
	C.boot_prefer = 5;
	peer(0, 5, PC_NST_READY, 10);
	peer(1, 3, PC_NST_READY, 10);
	peer(2, 2, PC_NST_READY, 10);
	short_of[0] = short_of[1] = 1;
	boot_tick(now);
	CHK(fleet_eaches == 1 && hand_n == 2 && hand_id[0] == 5 && hand_id[1] == 2,
		"a whole rejoin: the marks read, 3 short of a delete dropped, the preferred kept though short");
	world();
	C.rejoin_on = 1;
	peer(0, 5, PC_NST_READY, 0);
	peer(1, 3, PC_NST_RECOVERING, 10);
	boot_tick(now);
	CHK(picked == 2 && C.rejoin_ncand == 1 && C.rejoin_cand[0] == 5,
		"a rejoin's survivors all empty: nothing to pull (2), not held for the unready one");

	printf("--- D: a staged build's relay\n");
	world();
	CHK(pc_cluster_stage_relay(data, sizeof data, sha, sig, "", &older) == 0 && older == 0 && notes == 0,
		"no version: nobody asked");
	CHK(pc_cluster_stage_relay(data, sizeof data, sha, sig,
		"012345678901234567890123456789012345678901234567", &older) == 0 && notes == 0,
		"a 48-byte version: nobody asked");
	member(0, 1, CLMEMB_FEAT_STAGE)->is_self = 1;
	member(1, 2, CLMEMB_FEAT_STAGE)->live = 0;
	member(2, 3, CLMEMB_FEAT_STAGE)->gone_s = 5;
	member(3, 4, CLMEMB_FEAT_HREAD);
	member(4, 5, 0);
	member(5, 6, CLMEMB_FEAT_STAGE);
	CHK(pc_cluster_stage_relay(data, sizeof data, sha, sig, "0.7.5.5", &older) == 1 && older == 2 &&
		offers == 1, "self, down and departed skipped; no stage feature or no facts: older (2); one offered");
	CHK(notes == 3 && note_status[0] == PC_UPG_RELAY_OLDER && note_addr[0] == htonl(0x0a000004u) &&
		note_status[1] == PC_UPG_RELAY_OLDER && note_status[2] == PC_UPG_RELAY_SENDING &&
		note_addr[2] == htonl(0x0a000006u), "the notes: older, older, sending - each by its address");
	CHK(offered && offered_len == T_STAGE_HDR + 7 + sizeof data && offered_recs == CLBULK_STAGE_MAGIC &&
		offered_kind == CLBULK_KIND_STAGE && offered_to.in4.sin_family == AF_INET &&
		offered_to.in4.sin_addr.s_addr == htonl(0x0a000006u),
		"offered as a STAGE batch to 10.0.0.6, %zu bytes", offered_len);
	CHK(offered && offered[0] == sizeof data && offered[7] == 0 && !memcmp(offered + 8, sha, 32) &&
		offered[40] == 1 && !memcmp(offered + 41, sig, PC_UPG_SIG_LEN) &&
		offered[T_STAGE_HDR - 1] == 7 && !memcmp(offered + T_STAGE_HDR, "0.7.5.5", 7) &&
		!memcmp(offered + T_STAGE_HDR + 7, data, sizeof data),
		"the frame: length LE, sha256, signed, the signature, the version, the build");
	counters_reset();
	CHK(pc_cluster_stage_relay(data, sizeof data, sha, NULL, "0.7.5.5", &older) == 1 && offered &&
		offered[40] == 0 && offered[41] == 0 && offered[41 + PC_UPG_SIG_LEN - 1] == 0,
		"unsigned: the flag and the signature zero");
	counters_reset();
	room = 0;
	CHK(pc_cluster_stage_relay(data, sizeof data, sha, sig, "0.7.5.5", &older) == 0 && notes == 3 &&
		note_status[2] == PC_UPG_RELAY_BUSY && offers == 0, "the queue full: busy, not copied");
	room = 1;
	offer_ok = 0;
	counters_reset();
	CHK(pc_cluster_stage_relay(data, sizeof data, sha, sig, "0.7.5.5", &older) == 0 && notes == 4 &&
		note_status[2] == PC_UPG_RELAY_SENDING && note_status[3] == PC_UPG_RELAY_BUSY,
		"the offer refused after 'sending': busy follows");
	offer_ok = 1;
	member(4, 5, CLMEMB_FEAT_STAGE);
	counters_reset();
	fail_size = T_STAGE_HDR + 7 + sizeof data;
	CHK(pc_cluster_stage_relay(data, sizeof data, sha, sig, "0.7.5.5", &older) == 0 && offers == 0 &&
		notes == 3 && note_status[1] == PC_UPG_RELAY_BUSY && note_addr[1] == htonl(0x0a000005u) &&
		note_status[2] == PC_UPG_RELAY_BUSY && note_addr[2] == htonl(0x0a000006u),
		"no memory for the copy: that member busy, and the next one still gets its note");
	fail_size = 0;

	counters_reset();
	printf("%s (%d failure%s)\n", fails ? "FAIL" : "PASS", fails, fails == 1 ? "" : "s");
	return fails ? 1 : 0;
}

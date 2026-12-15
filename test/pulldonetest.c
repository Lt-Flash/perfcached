/* pulldonetest.c - completions on the worker that parked (pulldone.c): a read-through fetch's done
 * releasing a held connection or re-dispatching a parked frame under its verdict and mark, a found
 * pull kept per mode (shard nothing, store a passive copy, proxy the holder's name), and the RESP
 * replies of crafted completions (found, miss, a silent node per mode, the owner's upstream error, wrong type, the
 * reshard retry, the forwards and the probe's resume) with the park released after.  uphold.o and
 * the ptree/JSON writers are real; the rest is stubbed. */
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "compat/dprint.h"
#include "json.h"
#include "ptree.h"
#include "verbs.h"
#include "store.h"
#include "cluster.h"
#include "core/pcache_htable.h"
#include "proto.h"
#include "protoint.h"
#include "protostate.h"
#include "uphold.h"
#include "upstream.h"
#include "mgetfan.h"
#include "presence.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- proto.c's park table and the connection's side --------------------- */
__thread struct parked *parks;
__thread int parks_cap;

static char outb[1024];
static int serves, flushes, destroys, dispatched_bin, dispatched_cmd, dispatch_rc;
static int seen_verdict, seen_plen;
static unsigned long long seen_mark, seen_id;
static const char *destroy_why;

static void out_reset(struct pc_conn *c)
{
	c->out_len = 0;
	outb[0] = 0;
}
int out_append(struct pc_conn *c, const char *p, size_t n)
{
	if (c->out_len + n < sizeof outb) {
		memcpy(outb + c->out_len, p, n);
		outb[c->out_len + n] = 0;
	}
	c->out_len += n;
	return 0;
}
int process_plaintext(struct pc_conn *c) { (void)c; serves++; return 0; }
int conn_flush(struct pc_conn *c) { (void)c; flushes++; return 0; }
void conn_destroy(struct pc_conn *c) { destroys++; destroy_why = c->why; c->dead = 1; }
int bin_dispatch(struct pc_conn *c, char *base, uint64_t id, char *pl, uint32_t plen)
{
	(void)c; (void)base; (void)pl;
	dispatched_bin++;
	seen_verdict = up_frame_verdict;
	seen_mark = up_frame_mark;
	seen_id = id;
	seen_plen = (int)plen;
	return dispatch_rc;
}
int cmd_frame(struct pc_conn *c, const char *base, uint64_t id, const char *pl, size_t plen)
{
	(void)c; (void)base; (void)id; (void)pl; (void)plen;
	dispatched_cmd++;
	return 0;
}
/* the last frame reply, copied: payload, flags, id and the trailer after it */
static int rep_n, rep_flags;
static uint64_t rep_id;
static char rep_pay[512], rep_trail[16];
static size_t rep_len, rep_tn;
static void rep_take(uint64_t id, int flags, const char *payload, size_t n, const char *trail,
		size_t tn)
{
	rep_n++;
	rep_id = id;
	rep_flags = flags;
	rep_len = n;
	memcpy(rep_pay, payload, n < sizeof rep_pay ? n : sizeof rep_pay);
	rep_tn = tn;
	if (tn)
		memcpy(rep_trail, trail, tn < sizeof rep_trail ? tn : sizeof rep_trail);
}
int bin_reply(struct pc_conn *c, uint64_t id, int flags, const char *payload, size_t n)
{
	(void)c;
	rep_take(id, flags, payload, n, NULL, 0);
	return 0;
}
int bin_reply_ex(struct pc_conn *c, uint64_t id, int flags, const char *payload, size_t n,
		const char *trail, size_t tn)
{
	(void)c;
	rep_take(id, flags, payload, n, trail, tn);
	return 0;
}
static char scratch[JW_REPLY_CAP];
char *scratch_buf(int i) { (void)i; return scratch; }

/* ---- the store and the cluster ----------------------------------------- */
const char pc_wrongtype_msg[] = "WRONGTYPE Operation against a key holding the wrong kind of value";
const char pc_json_wrongtype_msg[] = "Existing key has wrong Redis type";
static char htd;
static int shard_on, proxy_on, strict_on, replicas, in_set = 1, grace, pull_req;
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	return nlen == 1 && name[0] == 'c' ? (pcache_htable_t *)&htd : NULL;
}
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return shard_on; }
int pc_store_proxy_enabled(pcache_htable_t *ht) { (void)ht; return proxy_on; }
int pc_store_types_strict(pcache_htable_t *ht) { (void)ht; return strict_on; }
int pc_cluster_replicas(void) { return replicas; }
int pc_spread_in_set(unsigned slot, int node_id, int k) { (void)slot; (void)node_id; (void)k; return in_set; }
int pc_shard_grace(void) { return grace; }
int pc_cluster_neg_ms(void) { return 250; }
int pc_cluster_map_stamp(unsigned int *term, unsigned int *seq) { *term = 1; *seq = 2; return 1; }

static int stores, store_rc, notes, loc_sets, loc_node, loc_clears, neg_sets, neg_ms, neg_clears;
static unsigned char store_fl;
static unsigned int store_exp;
static unsigned long long store_ver;
int pcache_ht_store_ver(pcache_htable_t *ht, const str *key, const str *val,
		unsigned int expires, unsigned char rflags, unsigned long long ver)
{
	(void)ht; (void)key; (void)val;
	stores++;
	store_fl = rflags;
	store_exp = expires;
	store_ver = ver;
	return store_rc;
}
unsigned int pc_upstream_copy_exp(const char *col, size_t collen, unsigned int ttl)
{
	(void)col; (void)collen;
	return ttl ? 1000 + ttl : 0;
}
void pc_upstream_note_copy(const char *col, size_t collen, const char *k, size_t kl,
		unsigned int exp, unsigned long long ver)
{
	(void)col; (void)collen; (void)k; (void)kl; (void)exp; (void)ver;
	notes++;
}
static const char *uplost;
const char *pc_upstream_pull_lost(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return uplost;
}
void pc_loc_set(const char *col, size_t collen, const char *key, size_t klen, int node)
{
	(void)col; (void)collen; (void)key; (void)klen;
	loc_sets++;
	loc_node = node;
}
void pc_loc_clear(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	loc_clears++;
}
void pc_neg_set(const char *col, size_t collen, const char *key, size_t klen, int ms)
{
	(void)col; (void)collen; (void)key; (void)klen;
	neg_sets++;
	neg_ms = ms;
}
void pc_neg_clear(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	neg_clears++;
}
uint32_t pc_pull_begin(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return (uint32_t)pull_req;
}
/* S536: spread's retry at the next holder */
static int pick_node, pull_at_req, pull_at_node;
int pc_spread_pick_peer(unsigned slot, int k) { (void)slot; (void)k; return pick_node; }
uint32_t pc_pull_begin_at(const char *col, size_t collen, const char *key, size_t klen,
		int holder_node)
{
	(void)col; (void)collen; (void)key; (void)klen;
	pull_at_node = holder_node;
	return (uint32_t)pull_at_req;
}
uint32_t pc_probe_fwd_begin(int op, const char *col, size_t collen, const char *key,
		size_t klen, const char *val, size_t vlen, unsigned int ttl_rel, long long by)
{
	(void)op; (void)col; (void)collen; (void)key; (void)klen; (void)val; (void)vlen;
	(void)ttl_rel; (void)by;
	return 0;
}
static int set_resume_rc;
int pc_op_set_resume(const char *col, size_t collen, const char *key, size_t klen,
		const char *val, int vlen, long long ttl, unsigned int *park)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)val; (void)vlen; (void)ttl; (void)park;
	return set_resume_rc;
}
int pc_op_add_resume(const char *col, size_t collen, const char *key, size_t klen,
		long long by, long long ttl, long long *nv, unsigned int *park)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)ttl; (void)park;
	*nv = by;
	return PC_OP_OK;
}

/* the renderers this test's completions do not reach */
int pc_hcmd_render_read(const unsigned char *args, size_t argsl, const unsigned char *rec,
		size_t rlen, int st, struct pc_tw *t)
{
	(void)args; (void)argsl; (void)rec; (void)rlen; (void)st; (void)t;
	return -1;
}
int pc_jget_park_shape(const unsigned char *args, size_t argsl) { (void)args; (void)argsl; return -1; }
int pc_jget_render_pull(const unsigned char *args, size_t argsl, const char *col, size_t collen,
		const char *rec, size_t rlen, int found, long long type, char **frag, int *fraglen)
{
	(void)args; (void)argsl; (void)col; (void)collen; (void)rec; (void)rlen; (void)found;
	(void)type; (void)frag; (void)fraglen;
	return -1;
}
void pc_resp_jget_reply(struct pc_jw *out, int st, const char *frag, int fraglen, int rootpath,
		int v2)
{
	(void)out; (void)st; (void)frag; (void)fraglen; (void)rootpath; (void)v2;
}
size_t pc_pres_bin(char *pay, int kind, int found, unsigned int ttl_left)
{
	(void)pay; (void)kind; (void)found; (void)ttl_left;
	return 0;
}
void pc_pres_resp(struct pc_jw *w, int kind, int found, unsigned int fl, unsigned int ttl_left)
{
	(void)kind; (void)fl; (void)ttl_left;
	pc_jw_lit(w, found ? ":1\r\n" : ":0\r\n");
}
void pc_pres_tree(struct pc_tw *w, int kind, int found, unsigned long long ver,
		unsigned int ttl_left)
{
	(void)w; (void)kind; (void)found; (void)ver; (void)ttl_left;
}
static int mget_mine;
int pc_mget_pull_done(const struct pc_pull_done *d, struct pc_mget **done)
{
	(void)d;
	*done = NULL;
	return mget_mine;
}
void *pc_mget_conn(const struct pc_mget *m) { (void)m; return NULL; }
int pc_mget_door(const struct pc_mget *m) { (void)m; return 0; }
const char *pc_mget_id(const struct pc_mget *m) { (void)m; return "\0\0\0\0\0\0\0\0"; }
int pc_mget_unavail(const struct pc_mget *m, int *node) { (void)m; *node = 0; return 0; }
void pc_mget_free(struct pc_mget *m) { (void)m; }
void pc_mget_resp(const struct pc_mget *m, struct pc_jw *w) { (void)m; (void)w; }
void pc_mget_tree(const struct pc_mget *m, struct pc_tw *w) { (void)m; (void)w; }

/* ---- the harness ------------------------------------------------------- */
static struct parked tab[4];
static struct pc_conn conn;

/* a RESP command parked on @req for key "k" of collection "c" */
static struct parked *park(unsigned int req)
{
	struct parked *pk = &tab[1];

	memset(pk, 0, sizeof *pk);
	pk->conn = &conn;
	pk->req = req;
	pk->bin = PARK_RESP;
	memcpy(pk->col, "c", 2);
	pk->collen = 1;
	pk->key = strdup("k");
	pk->klen = 1;
	conn.park_hold = 1;
	out_reset(&conn);
	return pk;
}

/* S536: the next completion's node not heard from, and how (unasked: never sent; unconfirmed:
 * a no from everyone asked, one node skipped) */
static int unav_n, unasked_n, unconf_n;

static void done_n(unsigned int req, int kind, int found, int ok, int timedout, const char *val,
		long long newval, int jop, int count)
{
	struct pc_pull_done d;

	memset(&d, 0, sizeof d);
	d.unavail_node = unav_n;
	d.unasked = (unsigned char)unasked_n;
	d.unconfirmed = (unsigned char)unconf_n;
	d.req = req;
	d.kind = kind;
	d.found = found;
	d.ok = ok;
	d.timedout = timedout;
	d.val = (char *)val;
	d.vlen = val ? (int)strlen(val) : 0;
	d.newval = newval;
	d.jop = jop;
	d.ttl_left = 30;
	d.ver = 77;
	d.from_node = 4;
	d.count = count;
	pc_proto_pull_complete(&d);
}

static void done(unsigned int req, int kind, int found, int ok, int timedout, const char *val,
		long long newval, int jop)
{
	done_n(req, kind, found, ok, timedout, val, newval, jop, 0);
}

/* a frame parked on @req, as PARK_BIN or PARK_CMD, its id 0x0102030405060708; the reply cleared */
static struct parked *parkf(unsigned int req, int bin)
{
	static const char id[8] = { 8, 7, 6, 5, 4, 3, 2, 1 };
	struct parked *pk = &tab[1];

	memset(pk, 0, sizeof *pk);
	pk->conn = &conn;
	pk->req = req;
	pk->bin = bin;
	memcpy(pk->id, id, 8);
	memcpy(pk->col, "c", 2);
	pk->collen = 1;
	pk->key = strdup("k");
	pk->klen = 1;
	rep_n = rep_flags = 0;
	rep_id = 0;
	rep_len = rep_tn = 0;
	memset(rep_pay, 0, sizeof rep_pay);
	memset(rep_trail, 0, sizeof rep_trail);
	return pk;
}

static int frame_released(void) { return !tab[1].conn && !tab[1].key; }

/* the last reply as an error frame's message */
static int err_is(const char *m)
{
	return rep_n == 1 && rep_flags == PC_BIN_F_ERR && rep_tn == 0 && rep_len == strlen(m) &&
		!memcmp(rep_pay, m, rep_len);
}

/* the last reply's payload as bytes */
static int pay_is(const char *b, size_t n)
{
	return rep_n == 1 && !(rep_flags & PC_BIN_F_ERR) && rep_len == n && !memcmp(rep_pay, b, n);
}

/* the last CMD reply's tree, rendered as JSON text */
static const char *tree(void)
{
	static char jb[512], out[512];
	struct pc_jw w;

	memset(out, 0, sizeof out);
	if (rep_n != 1 || (rep_flags & PC_BIN_F_ERR))
		return "(no tree)";
	pc_jw_init(&w, jb, sizeof jb);
	if (pc_tree_json(&w, (const unsigned char *)rep_pay, rep_len) != rep_len || w.overflow) {
		pc_jw_free(&w);
		return "(bad tree)";
	}
	memcpy(out, w.buf, w.len < sizeof out - 1 ? w.len : sizeof out - 1);
	pc_jw_free(&w);
	return out;
}

static int released(void) { return !tab[1].conn && !tab[1].key && !conn.park_hold; }

int main(void)
{
	static struct pc_conn hc;
	char frame[PC_BIN_HDR + 3];
	int s0;

	parks = tab;
	parks_cap = 4;

	/* A: a read-through fetch done - the held connection released and served */
	pc_conn_upstream_hold(&hc, 5);
	pc_proto_upstream_complete(9, PC_UPV_OK);
	CHK(hc.up_hold == 5 && serves == 0, "A: another id - nothing");
	pc_proto_upstream_complete(5, PC_UPV_ERROR);
	CHK(!hc.up_hold && up_held_n == 0 && hc.up_verdict == PC_UPV_ERROR && serves == 1 &&
		flushes == 1 && destroys == 0, "A: its id - unheld, the verdict set, served, flushed");
	pc_conn_upstream_hold(&hc, 6);
	hc.close_after = 1;
	pc_proto_upstream_complete(6, PC_UPV_OK);
	CHK(destroys == 1, "A: a quit with nothing left - closed after");
	hc.close_after = 0;

	/* B: a parked frame - dispatched again under its verdict and mark, then freed */
	memset(frame, 0, sizeof frame);
	frame[4] = 3;                      /* payload length, LE */
	frame[8] = 0x2a;                   /* the frame id, LE */
	pc_conn_upstream_park_frame(7);
	pc_conn_upstream_park_frame_mark(19);
	up_frame_park(&hc, frame, 3, 0);
	pc_proto_upstream_complete(7, PC_UPV_OK);
	CHK(dispatched_bin == 1 && seen_verdict == PC_UPV_OK && seen_mark == 19 && seen_id == 0x2a &&
		seen_plen == 3 && up_frame_verdict == 0 && up_frame_mark == 0 && up_frames_n == 0,
		"B: a data verb's frame - re-dispatched with verdict and mark 19, both cleared after");
	pc_conn_upstream_park_frame(8);
	up_frame_park(&hc, frame, 3, 1);
	pc_proto_upstream_complete(8, PC_UPV_OK);
	CHK(dispatched_cmd == 1, "B: a CMD frame - through cmd_frame");
	pc_conn_upstream_park_frame(9);
	up_frame_park(&hc, frame, 3, 0);
	dispatch_rc = -1;
	pc_proto_upstream_complete(9, PC_UPV_OK);
	CHK(destroys == 2 && !strcmp(destroy_why, "protocol error"), "B: the dispatch failed - closed");
	dispatch_rc = 0;

	/* C: a found pull kept per mode */
	{
		struct pc_pull_done d;

		memset(&d, 0, sizeof d);
		d.val = "v";
		d.vlen = 1;
		d.ttl_left = 30;
		d.ver = 77;
		d.from_node = 4;
		d.newval = PCACHE_F_JSON;
		shard_on = 1;
		pc_pull_found_keep("c", 1, "k", 1, &d);
		CHK(stores == 0 && loc_sets == 0, "C: shard - served only, nothing kept");
		shard_on = 0;
		replicas = 2;
		in_set = 0;
		pc_pull_found_keep("c", 1, "k", 1, &d);
		CHK(stores == 0, "C: spread, not a holder - nothing kept");
		in_set = 1;
		pc_pull_found_keep("c", 1, "k", 1, &d);
		CHK(stores == 1 && store_fl == (PCACHE_F_PASSIVE | PCACHE_F_JSON) && store_exp == 1030 &&
			store_ver == 77 && notes == 1,
			"C: store - a passive copy, typed, the holder's version, its expiry, marked");
		replicas = 0;
		store_rc = -1;
		pc_pull_found_keep("c", 1, "k", 1, &d);
		CHK(stores == 2 && notes == 1, "C: not stored - not marked");
		store_rc = 0;
		proxy_on = 1;
		pc_pull_found_keep("c", 1, "k", 1, &d);
		CHK(stores == 2 && loc_sets == 1 && loc_node == 4, "C: proxy - the holder remembered, nothing stored");
		proxy_on = 0;
	}

	/* D: RESP completions */
	s0 = serves;
	park(21);
	done(21, PC_DONE_PULL, 1, 0, 0, "hello", 0, 0);
	CHK(!strcmp(outb, "$5\r\nhello\r\n") && stores == 3 && released() && serves == s0 + 1,
		"D: found - the bulk, the copy kept, the park released, the pipeline served");
	park(22);
	done(22, PC_DONE_PULL, 0, 0, 0, NULL, 0, 0);
	CHK(!strcmp(outb, "$-1\r\n") && neg_sets == 1 && neg_ms == 250 && loc_clears == 1 && released(),
		"D: a miss - nil, the fleet's no remembered 250 ms");
	park(23);
	unav_n = 6;
	done(23, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
	CHK(!strcmp(outb, "$-1\r\n") && neg_sets == 1 && loc_clears == 1,
		"D: S536 store, node 6 silent at the deadline - a miss (never TRYAGAIN), nothing remembered");
	park(123);
	unav_n = 0;
	unconf_n = 1;
	done(123, PC_DONE_PULL, 0, 0, 0, NULL, 0, 0);
	CHK(!strcmp(outb, "$-1\r\n") && neg_sets == 1 && loc_clears == 1,
		"D: S536 store, every node asked said no but one was skipped for its mark - a miss, not "
		"cached");
	unconf_n = 0;
	shard_on = 1;
	park(124);
	unav_n = 6;
	done(124, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
	CHK(!strcmp(outb, "-CLUSTERDOWN Hash slot not served (owner node 6 unavailable)\r\n") &&
		neg_sets == 1 && released(), "D: S536 shard, the owner silent - CLUSTERDOWN naming it, "
		"nothing cached");
	park(125);
	unasked_n = 1;
	done(125, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
	CHK(!strcmp(outb, "-CLUSTERDOWN Hash slot not served (owner node 6 unavailable)\r\n"),
		"D: S536 shard, the owner marked - the same at once (never sent)");
	unasked_n = 0;
	shard_on = 0;
	proxy_on = 1;
	park(126);
	unconf_n = 1;
	unav_n = 8;
	done(126, PC_DONE_PULL, 0, 0, 0, NULL, 0, 0);
	CHK(!strcmp(outb, "-CLUSTERDOWN Hash slot not served (owner node 8 unavailable)\r\n") &&
		neg_sets == 1 && loc_clears == 1,
		"D: S536 proxy, a broadcast with node 8 skipped - the holder may be it: CLUSTERDOWN");
	unconf_n = 0;
	proxy_on = 0;
	replicas = 2;
	pick_node = 9;
	pull_at_req = 127;
	park(126);
	unav_n = 3;
	done(126, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
	CHK(tab[1].req == 127 && tab[1].retried && tab[1].target == 9 && pull_at_node == 9 && !outb[0],
		"D: S536 spread, holder 3 silent - the next holder (9) asked once, no reply yet");
	unav_n = 9;
	done(127, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
	CHK(!strcmp(outb, "-CLUSTERDOWN Hash slot not served (owner node 9 unavailable)\r\n") &&
		released(), "D: S536 spread, ...it is silent too - CLUSTERDOWN");
	pick_node = 3;
	park(128);
	unav_n = 3;
	done(128, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
	CHK(!strcmp(outb, "-CLUSTERDOWN Hash slot not served (owner node 3 unavailable)\r\n"),
		"D: S536 spread, no other holder to ask - CLUSTERDOWN at once");
	replicas = pick_node = pull_at_req = 0;
	park(129);
	unav_n = 4;
	unasked_n = 1;
	done(129, PC_DONE_FWD_SET, 0, 0, 1, NULL, 0, 0);
	CHK(!strcmp(outb, "-CLUSTERDOWN Hash slot not served (owner node 4 unavailable)\r\n"),
		"D: S536 a SET whose owner is marked - never sent: CLUSTERDOWN, not 'holder timed out'");
	park(130);
	unconf_n = 1;
	done(130, PC_DONE_SET_RESUME, 0, 0, 1, NULL, 0, 2);
	CHK(!strcmp(outb, "-ERR cluster busy\r\n"),
		"D: S536 rule 4 - an INCR's probe that skipped a node still refuses as busy");
	unav_n = unasked_n = unconf_n = 0;
	uplost = "upstream: the read-through fetch failed";
	park(24);
	done(24, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
	CHK(!strcmp(outb, "-ERR upstream: the read-through fetch failed\r\n"),
		"D: the owner's upstream failed - its error, not a miss");
	uplost = NULL;
	strict_on = 1;
	park(25);
	done(25, PC_DONE_PULL, 1, 0, 0, "{}", PCACHE_F_JSON, 0);
	CHK(!strncmp(outb, "-WRONGTYPE", 10) && stores == 4,
		"D: a document for a string GET, types strict - WRONGTYPE, the copy still kept");
	strict_on = 0;
	shard_on = 1;
	grace = 1;
	pull_req = 31;
	park(26);
	done(26, PC_DONE_PULL, 0, 0, 0, NULL, 0, 0);
	CHK(tab[1].req == 31 && tab[1].retried && tab[1].conn && !outb[0],
		"D: an owner miss in the reshard grace - asked again once, under the new id");
	done(31, PC_DONE_PULL, 0, 0, 0, NULL, 0, 0);
	CHK(!strcmp(outb, "$-1\r\n") && released(), "D: ...its second miss - final");
	shard_on = grace = 0;
	park(27);
	done(27, PC_DONE_FWD_SET, 0, 1, 0, NULL, 0, 0);
	CHK(!strcmp(outb, "+OK\r\n") && neg_clears == 1, "D: a forwarded SET landed - +OK, the miss forgotten");
	park(28);
	done(28, PC_DONE_FWD_SET, 0, 0, 1, NULL, 0, 0);
	CHK(!strcmp(outb, "-ERR holder timed out\r\n"), "D: ...timed out - not retryable");
	park(29);
	done(29, PC_DONE_FWD_DEL, 0, 1, 0, NULL, 0, 0);
	CHK(!strcmp(outb, ":1\r\n"), "D: a forwarded DEL - :1");
	park(30);
	done(30, PC_DONE_FWD_SETCOND, 0, 1, 0, NULL, 0, 0);
	CHK(!strcmp(outb, "$-1\r\n"), "D: SET NX not applied - nil");
	park(32);
	done(32, PC_DONE_FWD_DELCOND, 0, 0, 0, NULL, PC_FWD_E_TYPE, 0);
	CHK(!strcmp(outb, "-ERR Key should be of string type if conditions are specified\r\n"),
		"D: DELEX on another type - Redis's words");
	park(33);
	done(33, PC_DONE_FWD_ADD, 0, 1, 0, NULL, 42, 0);
	CHK(!strcmp(outb, ":42\r\n"), "D: a forwarded INCRBY - the new value");
	park(34);
	set_resume_rc = PC_OP_OK;
	done(34, PC_DONE_SET_RESUME, 0, 1, 0, "v", 0, 1);
	CHK(!strcmp(outb, "+OK\r\n"), "D: the probe found none - the SET replayed here, +OK");
	park(35);
	set_resume_rc = PC_OP_ERR_FULL;
	done(35, PC_DONE_SET_RESUME, 0, 1, 0, "v", 0, 1);
	CHK(!strcmp(outb, "-ERR cache full\r\n"), "D: ...the arena full");
	park(36);
	done(36, PC_DONE_SET_RESUME, 0, 1, 0, NULL, 0, 3);
	CHK(!strcmp(outb, ":0\r\n") && neg_sets == 2, "D: a re-arm nobody holds - :0, remembered");
	park(37)->pres = 1;
	done(37, PC_DONE_PULL, 1, 0, 0, "x", 0, 0);
	CHK(!strcmp(outb, ":1\r\n"), "D: an EXISTS - the presence reply");
	park(38);
	done(99, PC_DONE_PULL, 1, 0, 0, "x", 0, 0);
	CHK(tab[1].conn && !outb[0], "D: another id - the park untouched");
	conn.out_failed = 1;
	s0 = destroys;
	done(38, PC_DONE_PULL, 1, 0, 0, "x", 0, 0);
	CHK(destroys == s0 + 1 && released(), "D: its reply lost - closed, nothing behind it run");
	conn.out_failed = 0;
	mget_mine = 1;
	park(39);
	done(39, PC_DONE_PULL, 1, 0, 0, "x", 0, 0);
	CHK(tab[1].conn && !outb[0], "D: an mget's lookup - the fan-out's, not this park's");
	mget_mine = 0;
	free(tab[1].key);

	{
		unsigned long long sent = 9, local = 9;

		pc_proto_hint_stats(&sent, &local);
		CHK(sent == 0 && local == 0, "E: no holder hints asked - none counted");
	}

	/* F: data-verb frames (PARK_BIN) - the fixed layouts, the error frames, the trailers */
	{
		static const char found[] = { 1, 30, 0, 0, 0, 'h', 'e', 'l', 'l', 'o' };
		static const char rl[] = { 7, 0, 0, 0, 0, 0, 0, 0, 1 }, v42[] = { 42, 0, 0, 0, 0, 0, 0, 0 };
		static const char v9[] = { 9, 0, 0, 0, 0, 0, 0, 0 }, zero[] = { 0 }, one[] = { 1 };
		static const char moved[] = { 1, 0, 0, 0, 2, 0, 0, 0 }, hint4[] = { 4, 0, 0, 0, 30, 0, 0, 0 };
		static const char hint6[] = { 6, 0, 0, 0, (char)0xff, (char)0xff, (char)0xff, (char)0xff };
		unsigned long long sent = 0, local = 0;
		int n0;

		parkf(41, PARK_BIN);
		done(41, PC_DONE_PULL, 1, 0, 0, "hello", 0, 0);
		CHK(pay_is(found, sizeof found) && rep_id == 0x0102030405060708ull && rep_flags == 0 &&
			rep_tn == 0 && frame_released(),
			"F: found - [1][ttl 30][value] under the frame's id, the park released");
		n0 = neg_sets;
		parkf(42, PARK_BIN);
		done(42, PC_DONE_PULL, 0, 0, 0, NULL, 0, 0);
		CHK(pay_is(zero, 1) && neg_sets == n0 + 1, "F: a miss - [0], remembered");
		parkf(43, PARK_BIN);
		done(43, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
		CHK(pay_is(zero, 1) && neg_sets == n0 + 1,
			"F: S536 store, nobody answered in time - [0], a miss not remembered (never busy)");
		shard_on = 1;
		unav_n = 6;
		parkf(143, PARK_BIN);
		done(143, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
		CHK(err_is("owner unavailable (node 6)") && neg_sets == n0 + 1,
			"F: S536 shard, the owner silent - the error frame 'owner unavailable (node 6)'");
		shard_on = 0;
		unasked_n = 1;
		parkf(144, PARK_BIN);
		done(144, PC_DONE_FWD_ADD, 0, 0, 1, NULL, 0, 0);
		CHK(err_is("owner unavailable (node 6)"), "F: S536 an add to a marked owner - the same");
		unasked_n = unav_n = 0;
		uplost = "up failed";
		parkf(44, PARK_BIN);
		done(44, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
		CHK(err_is("up failed"), "F: the owner's upstream failed - its error");
		uplost = NULL;
		strict_on = 1;
		parkf(45, PARK_BIN);
		done(45, PC_DONE_PULL, 1, 0, 0, "{}", PCACHE_F_JSON, 0);
		CHK(err_is(pc_wrongtype_msg), "F: a document for a string get, types strict - WRONGTYPE");
		strict_on = 0;
		parkf(46, PARK_BIN);
		done(46, PC_DONE_FWD_SET, 0, 1, 0, NULL, 0, 0);
		CHK(pay_is(one, 1), "F: a forwarded set landed - [1]");
		parkf(47, PARK_BIN);
		done(47, PC_DONE_FWD_SET, 0, 0, 0, NULL, 0, 0);
		CHK(pay_is(zero, 1), "F: ...rejected - [0], not an error frame");
		parkf(48, PARK_BIN);
		done(48, PC_DONE_FWD_SETCOND, 0, 1, 0, NULL, 0, 0);
		CHK(pay_is(zero, 1), "F: a conditional set not applied - [0]");
		parkf(49, PARK_BIN);
		done(49, PC_DONE_FWD_SETCOND, 0, 1, 0, NULL, 1, 0);
		CHK(pay_is(one, 1), "F: ...applied - [1]");
		parkf(50, PARK_BIN);
		done_n(50, PC_DONE_JSON, 0, 0, 0, NULL, 7, PC_JOP_RLHIT, 1);
		CHK(pay_is(rl, sizeof rl), "F: a rate-limit hit - [count i64 7][allowed 1]");
		parkf(51, PARK_BIN);
		done(51, PC_DONE_JSON, 0, 3, 0, NULL, 0, PC_JOP_RLHIT);
		CHK(err_is(pc_wrongtype_msg), "F: ...on a document - WRONGTYPE");
		parkf(52, PARK_BIN);
		done(52, PC_DONE_JSON, 0, 2, 1, NULL, 0, PC_JOP_RLHIT);
		CHK(err_is("holder timed out"), "F: ...timed out, a write - not busy: holder timed out");
		parkf(53, PARK_BIN);
		unav_n = 4;
		done(53, PC_DONE_JSON, 0, 2, 1, NULL, 0, PC_JOP_GET);
		CHK(err_is("owner unavailable (node 4)"),
			"F: S536 a document read its owner did not answer - owner unavailable, never busy");
		unav_n = 0;
		parkf(54, PARK_BIN);
		done(54, PC_DONE_FWD_ADD, 0, 1, 0, NULL, 42, 0);
		CHK(pay_is(v42, sizeof v42), "F: a forwarded add - [value i64 42]");
		parkf(55, PARK_BIN);
		done(55, PC_DONE_FWD_ADD, 0, 0, 0, NULL, PC_FWD_E_TYPE, 0);
		CHK(err_is(pc_wrongtype_msg), "F: ...on another type - WRONGTYPE");
		parkf(56, PARK_BIN);
		done(56, PC_DONE_FWD_ADD, 0, 0, 1, NULL, 0, 0);
		CHK(err_is("holder timed out"), "F: ...timed out - holder timed out");
		parkf(57, PARK_BIN);
		done(57, PC_DONE_SET_RESUME, 0, 0, 0, NULL, 0, 2);
		CHK(err_is("cluster busy"), "F: the probe timed out on an add - busy");
		parkf(58, PARK_BIN);
		done(58, PC_DONE_SET_RESUME, 0, 0, 0, NULL, 0, 1);
		CHK(pay_is(zero, 1), "F: ...on a set - [0]");
		parkf(59, PARK_BIN);
		done(59, PC_DONE_SET_RESUME, 0, 1, 0, NULL, 0, 3);
		CHK(pay_is(zero, 1), "F: a re-arm nobody holds - [0]");
		parkf(60, PARK_BIN);
		done(60, PC_DONE_SET_RESUME, 0, 1, 0, NULL, 9, 2);
		CHK(pay_is(v9, sizeof v9), "F: an add replayed here - [value i64 9]");
		set_resume_rc = PC_OP_OK;
		parkf(61, PARK_BIN);
		done(61, PC_DONE_SET_RESUME, 0, 1, 0, "v", 0, 1);
		CHK(pay_is(one, 1), "F: a set replayed here - [1]");
		set_resume_rc = PC_OP_ERR_FULL;
		parkf(62, PARK_BIN);
		done(62, PC_DONE_SET_RESUME, 0, 1, 0, "v", 0, 1);
		CHK(err_is("cache full"), "F: ...the arena full - cache full");
		set_resume_rc = -77;
		parkf(63, PARK_BIN);
		done(63, PC_DONE_SET_RESUME, 0, 1, 0, "v", 0, 1);
		CHK(err_is("value too large"), "F: ...refused otherwise - value too large");
		parkf(64, PARK_BIN);
		done(64, PC_DONE_POSSESS, 0, 1, 0, NULL, 0, 0);
		CHK(err_is("protocol"), "F: a kind no data verb parks - protocol");

		shard_on = 1;
		parkf(65, PARK_BIN);
		done(65, PC_DONE_PULL, 0, 0, 0, NULL, 0, 0);
		CHK(pay_is(zero, 1) && rep_flags == PC_BIN_F_MOVED && rep_tn == 8 &&
			!memcmp(rep_trail, moved, 8), "F: shard - MOVED with the map stamp (term 1, seq 2)");
		shard_on = 0;
		proxy_on = 1;
		parkf(66, PARK_BIN)->hint = 1;
		done(66, PC_DONE_PULL, 1, 0, 0, "hello", 0, 0);
		CHK(pay_is(found, sizeof found) && rep_flags == PC_BIN_F_HINT && rep_tn == 8 &&
			!memcmp(rep_trail, hint4, 8), "F: proxy, a hint asked - the node that had it (4) and its ttl");
		parkf(67, PARK_BIN);
		tab[1].hint = 1;
		tab[1].target = 6;
		done(67, PC_DONE_FWD_SET, 0, 1, 0, NULL, 0, 0);
		CHK(pay_is(one, 1) && rep_flags == PC_BIN_F_HINT && rep_tn == 8 && !memcmp(rep_trail, hint6, 8),
			"F: a forward landed - the node it went to (6), ttl unknown");
		parkf(68, PARK_BIN)->hint = 1;
		done(68, PC_DONE_FWD_ADD, 0, 0, 0, NULL, 0, 0);
		CHK(err_is("holder rejected"), "F: an error frame carries no hint");
		replicas = 2;
		parkf(69, PARK_BIN)->hint = 1;
		done(69, PC_DONE_PULL, 1, 0, 0, "hello", 0, 0);
		CHK(rep_flags == (PC_BIN_F_MOVED | PC_BIN_F_HINT) && rep_tn == 16 &&
			!memcmp(rep_trail, moved, 8) && !memcmp(rep_trail + 8, hint4, 8),
			"F: spread and proxy - the stamp first, then the hint");
		replicas = 0;
		proxy_on = 0;
		parkf(70, PARK_BIN)->hint = 1;
		done(70, PC_DONE_PULL, 1, 0, 0, "hello", 0, 0);
		CHK(rep_flags == 0 && rep_tn == 0, "F: a hint asked of a store collection - none given");
		pc_proto_hint_stats(&sent, &local);
		CHK(sent == 3, "F: the three hints given counted (%llu)", sent);
	}

	/* G: CMD frames (PARK_CMD) - the reply tree, a holder's refusal as {error}, busy as a frame */
	{
		char wt[160], jwt[96];

		snprintf(wt, sizeof wt, "{\"error\":\"%s\"}", pc_wrongtype_msg);
		snprintf(jwt, sizeof jwt, "{\"error\":\"%s\"}", pc_json_wrongtype_msg);
		parkf(71, PARK_CMD);
		done(71, PC_DONE_FWD_SET, 0, 1, 0, NULL, 0, 0);
		CHK(!strcmp(tree(), "{\"stored\":true}") && rep_id == 0x0102030405060708ull &&
			rep_flags == 0 && frame_released(), "G: a set landed - %s", tree());
		parkf(72, PARK_CMD);
		done(72, PC_DONE_FWD_DEL, 0, 0, 0, NULL, 0, 0);
		CHK(!strcmp(tree(), "{\"deleted\":false}"), "G: a delete not done - %s", tree());
		parkf(73, PARK_CMD);
		done(73, PC_DONE_FWD_TOUCH, 0, 1, 0, NULL, 0, 0);
		CHK(!strcmp(tree(), "{\"updated\":true}"), "G: a re-arm - %s", tree());
		parkf(74, PARK_CMD);
		done(74, PC_DONE_FWD_SETCOND, 0, 0, 0, NULL, PC_FWD_E_TYPE, 0);
		CHK(!strcmp(tree(), wt), "G: a conditional set on another type - {error: WRONGTYPE}");
		parkf(75, PARK_CMD);
		done(75, PC_DONE_FWD_SETCOND, 0, 1, 0, NULL, 1, 0);
		CHK(!strcmp(tree(), "{\"stored\":true}"), "G: ...applied - %s", tree());
		parkf(76, PARK_CMD);
		done(76, PC_DONE_FWD_DELCOND, 0, 1, 0, NULL, 0, 0);
		CHK(!strcmp(tree(), "{\"deleted\":false}"), "G: a conditional delete not matched - %s", tree());
		parkf(77, PARK_CMD);
		done(77, PC_DONE_FWD_DELCOND, 0, 0, 0, NULL, PC_FWD_E_TYPE, 0);
		CHK(!strcmp(tree(), "{\"error\":\"Key should be of string type if conditions are specified\"}"),
			"G: ...on another type - Redis's words");
		parkf(78, PARK_CMD);
		done(78, PC_DONE_FWD_DELCOND, 0, 0, 1, NULL, 0, 0);
		CHK(!strcmp(tree(), "{\"error\":\"holder timed out\"}"), "G: ...timed out - %s", tree());
		parkf(79, PARK_CMD);
		done(79, PC_DONE_FWD_ADD, 0, 1, 0, NULL, 42, 0);
		CHK(!strcmp(tree(), "{\"value\":42}"), "G: an add - %s", tree());
		parkf(80, PARK_CMD);
		done(80, PC_DONE_SET_RESUME, 0, 0, 0, NULL, 0, 2);
		CHK(!strcmp(tree(), "{\"error\":\"cluster busy\"}"),
			"G: the probe timed out on an add - a result {error}, not an error frame");
		parkf(81, PARK_CMD);
		done(81, PC_DONE_SET_RESUME, 0, 0, 0, NULL, 0, 4);
		CHK(!strcmp(tree(), "{\"deleted\":false}"), "G: ...on a delete - %s", tree());
		parkf(82, PARK_CMD);
		done(82, PC_DONE_SET_RESUME, 0, 0, 0, NULL, 0, 1);
		CHK(!strcmp(tree(), "{\"stored\":false}"), "G: ...on a set - %s", tree());
		parkf(83, PARK_CMD);
		done(83, PC_DONE_SET_RESUME, 0, 1, 0, NULL, 0, 3);
		CHK(!strcmp(tree(), "{\"updated\":false}"), "G: a re-arm nobody holds - %s", tree());
		parkf(84, PARK_CMD);
		done(84, PC_DONE_SET_RESUME, 0, 1, 0, NULL, 9, 2);
		CHK(!strcmp(tree(), "{\"value\":9}"), "G: an add replayed here - %s", tree());
		set_resume_rc = PC_OP_OK;
		parkf(85, PARK_CMD);
		done(85, PC_DONE_SET_RESUME, 0, 1, 0, "v", 0, 1);
		CHK(!strcmp(tree(), "{\"stored\":true}"), "G: a set replayed here - %s", tree());
		set_resume_rc = PC_OP_ERR_FULL;
		parkf(86, PARK_CMD);
		done(86, PC_DONE_SET_RESUME, 0, 1, 0, "v", 0, 1);
		CHK(!strcmp(tree(), "{\"error\":\"cache full\"}"), "G: ...the arena full - %s", tree());
		parkf(87, PARK_CMD);
		done(87, PC_DONE_JSON, 0, 3, 0, NULL, 0, PC_JOP_RLHIT);
		CHK(!strcmp(tree(), wt), "G: a rate-limit hit on a document - the string op's WRONGTYPE");
		parkf(88, PARK_CMD);
		done(88, PC_DONE_JSON, 0, 3, 0, NULL, 0, PC_JOP_SET);
		CHK(!strcmp(tree(), jwt), "G: a JSON set on a string - the JSON wrong-type words");
		parkf(89, PARK_CMD);
		done(89, PC_DONE_JSON, 0, 0, 0, NULL, 0, PC_JOP_SET);
		CHK(!strcmp(tree(), "{\"set\":true}"), "G: a JSON set - %s", tree());
		parkf(90, PARK_CMD);
		done(90, PC_DONE_JSON, 0, 1, 0, NULL, 0, PC_JOP_DEL);
		CHK(!strcmp(tree(), "{\"deleted\":false}"), "G: a JSON delete of nothing - %s", tree());
		parkf(91, PARK_CMD);
		done(91, PC_DONE_JSON, 0, 0, 0, NULL, 5, PC_JOP_INCR);
		CHK(!strcmp(tree(), "{\"value\":5}"), "G: a JSON incr - %s", tree());
		parkf(92, PARK_CMD);
		done(92, PC_DONE_JSON, 0, 2, 0, NULL, 0, PC_JOP_INCR);
		CHK(!strcmp(tree(), "{\"error\":\"holder rejected\"}"), "G: ...rejected - %s", tree());
		parkf(93, PARK_CMD);
		done_n(93, PC_DONE_JSON, 0, 0, 0, NULL, 0, PC_JOP_APPEND, 3);
		CHK(!strcmp(tree(), "{\"count\":3}"), "G: a JSON append - %s", tree());
		parkf(94, PARK_CMD);
		done_n(94, PC_DONE_JSON, 0, 0, 0, NULL, 7, PC_JOP_RLHIT, 1);
		CHK(!strcmp(tree(), "{\"count\":7,\"allowed\":true}"), "G: a rate-limit hit - %s", tree());
		parkf(95, PARK_CMD);
		done(95, PC_DONE_JSON, 0, 0, 0, "[1]", 0, PC_JOP_GET);
		CHK(!strcmp(tree(), "{\"found\":true,\"value\":\"[1]\"}"), "G: a JSON get - %s", tree());
		parkf(96, PARK_CMD);
		done(96, PC_DONE_JSON, 0, 1, 0, NULL, 0, PC_JOP_GET);
		CHK(!strcmp(tree(), "{\"found\":false}"), "G: ...of nothing - %s", tree());
		parkf(97, PARK_CMD);
		unav_n = 4;
		done(97, PC_DONE_JSON, 0, 2, 1, NULL, 0, PC_JOP_GET);
		CHK(err_is("owner unavailable (node 4)"), "G: S536 ...timed out - owner unavailable");
		unav_n = 0;
		parkf(98, PARK_CMD);
		done(98, PC_DONE_PULL, 1, 0, 0, "hi", 0, 0);
		CHK(!strcmp(tree(), "{\"found\":true,\"source\":\"cluster\",\"value\":\"hi\",\"ttl\":30}"),
			"G: a get found - %s", tree());
		parkf(100, PARK_CMD);
		done(100, PC_DONE_PULL, 0, 0, 0, NULL, 0, 0);
		CHK(!strcmp(tree(), "{\"found\":false}"), "G: a get missed - %s", tree());
		parkf(101, PARK_CMD);
		done(101, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
		CHK(!strcmp(tree(), "{\"found\":false}"),
			"G: S536 store, nobody answered in time - found false, never busy");
		proxy_on = 1;
		unav_n = 2;
		parkf(105, PARK_CMD);
		done(105, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
		CHK(err_is("owner unavailable (node 2)"),
			"G: S536 proxy, the holder silent - the error frame owner unavailable");
		proxy_on = unav_n = 0;
		uplost = "up failed";
		parkf(102, PARK_CMD);
		done(102, PC_DONE_PULL, 0, 0, 1, NULL, 0, 0);
		CHK(err_is("up failed"), "G: ...the owner's upstream failed - its error frame");
		uplost = NULL;
		strict_on = 1;
		parkf(103, PARK_CMD);
		done(103, PC_DONE_PULL, 1, 0, 0, "{}", PCACHE_F_JSON, 0);
		CHK(!strcmp(tree(), wt), "G: a document for a string get, types strict - {error: WRONGTYPE}");
		strict_on = 0;
		shard_on = 1;
		parkf(104, PARK_CMD);
		done(104, PC_DONE_PULL, 0, 0, 0, NULL, 0, 0);
		CHK(!strcmp(tree(), "{\"found\":false}") && rep_flags == PC_BIN_F_MOVED && rep_tn == 8,
			"G: shard - MOVED with the stamp after the tree");
		shard_on = 0;
	}

	free(up_held);
	free(up_frames);
	printf("%s\n", fails ? "pulldonetest: FAILED" : "pulldonetest: passed");
	return fails != 0;
}

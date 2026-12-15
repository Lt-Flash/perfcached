/* mgetaggtest.c - one mget waiting on several remote lookups (mgetfan.c), with the cluster and the
 * store stubbed and the clock faked. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "json.h"
#include "ptree.h"
#include "cluster.h"
#include "store.h"
#include "proto.h"
#include "clpend.h"
#include "mgetfan.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs ---------------------------------------------------------- */
static unsigned int now_ticks = 1000;
static long long now_ms = 50000, cap_ms, cap_seen;
static int pend_cap = 64, pend_free = 64, strict, shard, proxy, grace;
static int begins, cancels, neg_sets, loc_clears, keeps, targets[1 << 16];
static uint32_t next_req = PEND_TAG | (1u << 16) | 1, cancelled[2048];
static char fake_ht;

unsigned int compat_ticks(void) { return now_ticks; }
int pc_cluster_pend_cap(void) { return pend_cap; }
int pc_cluster_pend_free(void) { return pend_free; }
long long pc_pull_deadline_ms(const char *col, size_t collen)
{ (void)col; (void)collen; return now_ms + 300; }
long long pc_cluster_now_ms(void) { return now_ms; }
void pc_pull_cap_deadline(long long at_ms) { cap_ms = at_ms; }
void pc_pull_cancel(uint32_t req) { cancelled[cancels++ % 2048] = req; }
uint32_t pc_pull_begin(const char *col, size_t collen, const char *key,
		size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	begins++;
	cap_seen = cap_ms;
	return next_req++;
}
int pc_fwd_target_of(uint32_t req, unsigned int *ttl)
{
	*ttl = 0;
	return targets[req & 0xffff];
}
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{ (void)name; (void)nlen; return (pcache_htable_t *)(void *)&fake_ht; }
int pc_store_types_strict(pcache_htable_t *ht) { (void)ht; return strict; }
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return shard; }
int pc_store_proxy_enabled(pcache_htable_t *ht) { (void)ht; return proxy; }
int pc_shard_grace(void) { return grace; }
void pc_pull_found_keep(const char *col, size_t collen, const char *key,
		size_t klen, const struct pc_pull_done *d)
{ (void)col; (void)collen; (void)key; (void)klen; (void)d; keeps++; }
void pc_loc_clear(const char *col, size_t collen, const char *key, size_t klen)
{ (void)col; (void)collen; (void)key; (void)klen; loc_clears++; }
void pc_neg_set(const char *col, size_t collen, const char *key, size_t klen,
		int ms)
{ (void)col; (void)collen; (void)key; (void)klen; (void)ms; neg_sets++; }
int pc_cluster_neg_ms(void) { return 2000; }
/* S536: spread's K, its next holder, a unicast pull to it, an owner's lost upstream fetch */
static int replicas, pick_next, at_begins, at_node, up_lost;
int pc_cluster_replicas(void) { return replicas; }
int pc_spread_pick_peer(unsigned slot, int k) { (void)slot; (void)k; return pick_next; }
uint32_t pc_pull_begin_at(const char *col, size_t collen, const char *key,
		size_t klen, int holder_node)
{
	(void)col; (void)collen; (void)key; (void)klen;
	at_begins++;
	at_node = holder_node;
	targets[next_req & 0xffff] = holder_node;
	return next_req++;
}
const char *pc_upstream_pull_lost(const char *col, size_t collen,
		const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return up_lost ? "the upstream fetch failed" : NULL;
}

/* ---- helpers ------------------------------------------------------------ */
static char conn_a, conn_b;
static unsigned char tbuf[1 << 16];
static char jbuf[1 << 16];

static char *dupz(const char *s)
{
	char *p = malloc(strlen(s) + 1);

	strcpy(p, s);
	return p;
}

static uint32_t wait_key(struct pc_mget *m, unsigned int i, const char *k)
{
	const char *why = NULL;
	uint32_t req = next_req++;

	if (pc_mget_wait(m, i, k, strlen(k), req, &why) != 0) {
		printf("  FAIL wait refused: %s\n", why);
		fails++;
	}
	return req;
}

/* an answer: found (val), absent, or timed out */
static struct pc_mget *answer(uint32_t req, const char *val, int timedout,
		long long type, int *taken)
{
	struct pc_pull_done d;
	struct pc_mget *done = NULL;
	char vb[64];

	memset(&d, 0, sizeof d);
	d.req = req;
	d.kind = PC_DONE_PULL;
	d.timedout = timedout;
	if (val) {
		snprintf(vb, sizeof vb, "%s", val);
		d.found = 1;
		d.val = vb;
		d.vlen = (int)strlen(val);
		d.ttl_left = 30;
		d.newval = type;
	}
	*taken = pc_mget_pull_done(&d, &done);
	if (val)
		memset(vb, 'X', sizeof vb);   /* the mget must have copied it */
	return done;
}

/* S536: an answer no READY node gave - @timedout (node @node silent at the deadline), @unasked
 * (it was not asked: marked or not serving, completed at once, timedout too), or @unconfirmed
 * (every node asked said no, @node skipped for its mark) */
static struct pc_mget *silent(uint32_t req, int timedout, int unasked, int unconfirmed, int node,
		int *taken)
{
	struct pc_pull_done d;
	struct pc_mget *done = NULL;

	memset(&d, 0, sizeof d);
	d.req = req;
	d.kind = PC_DONE_PULL;
	d.timedout = (unsigned char)(timedout || unasked);
	d.unasked = (unsigned char)unasked;
	d.unconfirmed = (unsigned char)unconfirmed;
	d.unavail_node = node;
	*taken = pc_mget_pull_done(&d, &done);
	return done;
}

static const char *tree_json(const struct pc_mget *m)
{
	static char out[1 << 16];
	struct pc_tw w;
	struct pc_jw j;

	pc_tw_init(&w, tbuf, sizeof tbuf);
	pc_mget_tree(m, &w);
	if (pc_tw_done(&w) != 0)
		return "(tree not done)";
	pc_jw_init(&j, out, sizeof out - 1);
	if (pc_tree_json(&j, w.b, w.n) != w.n)
		return "(tree unreadable)";
	out[j.len] = 0;
	return out;
}

static const char *resp(const struct pc_mget *m)
{
	struct pc_jw w;

	pc_jw_init(&w, jbuf, sizeof jbuf - 1);
	pc_mget_resp(m, &w);
	jbuf[w.len] = 0;
	return jbuf;
}

int main(void)
{
	struct pc_mget *m, *done;
	unsigned long long f, u, r;
	uint32_t r1, r2, r3;
	const char *why;
	int taken, i;

	/* A: an mget answered by the node alone - the native tree's shape and the RESP array */
	m = pc_mget_new("c", 1, 3);
	pc_mget_hit(m, 0, dupz("v0"), 2, now_ticks + 10);
	pc_mget_absent(m, 1);
	pc_mget_hit(m, 2, dupz("v2"), 2, 0);
	CHK(pc_mget_waiting(m) == 0 && pc_mget_deadline(m) == now_ms + 300,
		"A: nothing to wait on; the deadline is one pull's, begun now");
	CHK(!strcmp(tree_json(m), "{\"values\":[{\"found\":true,\"value\":\"v0\","
		"\"ttl\":10},{\"found\":false},{\"found\":true,\"value\":\"v2\","
		"\"ttl\":-1}]}"), "A: the native shape: %s", tree_json(m));
	CHK(!strcmp(resp(m), "*3\r\n$2\r\nv0\r\n$-1\r\n$2\r\nv2\r\n"),
		"A: the RESP array");
	pc_mget_free(m);
	/* A2: hits one tick and two ticks past their expiry - ttl 0, never -1 (no expiry) */
	m = pc_mget_new("c", 1, 2);
	pc_mget_hit(m, 0, dupz("a"), 1, now_ticks - 1);
	pc_mget_hit(m, 1, dupz("b"), 1, now_ticks - 2);
	CHK(!strcmp(tree_json(m), "{\"values\":[{\"found\":true,\"value\":\"a\","
		"\"ttl\":0},{\"found\":true,\"value\":\"b\",\"ttl\":0}]}"),
		"A2: expired by one tick or two - ttl 0: %s", tree_json(m));
	pc_mget_free(m);

	/* B: lookups - the last answer hands the mget back; under store a timed-out key is a miss
	 * nobody confirmed (S536): nil beside the values, never cached */
	m = pc_mget_new("c", 1, 4);
	pc_mget_hit(m, 0, dupz("here"), 4, 0);
	r1 = wait_key(m, 1, "k1");
	r2 = wait_key(m, 2, "k2");
	r3 = wait_key(m, 3, "k3");
	CHK(pc_mget_waiting(m) == 3 && pc_mget_attach(m, &conn_a,
		PC_MGET_DOOR_CMD, "IDIDIDID") == 0 && pc_mget_conn(m) == &conn_a &&
		pc_mget_door(m) == PC_MGET_DOOR_CMD &&
		!memcmp(pc_mget_id(m), "IDIDIDID", 8),
		"B: three lookups waiting; attached to its connection and frame");
	done = answer(r2, "remote2", 0, 0, &taken);
	CHK(taken && !done && pc_mget_waiting(m) == 2 && keeps == 1,
		"B: the first answer taken (and kept as its mode keeps it), the "
		"mget still waiting");
	neg_sets = loc_clears = 0;
	done = answer(r1, NULL, 1, 0, &taken);
	CHK(taken && !done && !neg_sets && !loc_clears,
		"B: a timeout taken - no negative entry, no holder forgotten");
	done = answer(r3, "remote3", 0, 0, &taken);
	CHK(taken && done == m && pc_mget_waiting(m) == 0,
		"B: the last answer hands the mget back");
	CHK(!strcmp(tree_json(m), "{\"values\":[{\"found\":true,\"value\":"
		"\"here\",\"ttl\":-1},{\"found\":false},"
		"{\"found\":true,\"value\":\"remote2\",\"ttl\":30},{\"found\":true,"
		"\"value\":\"remote3\",\"ttl\":30}]}"),
		"B: the values copied, the ttl carried, the timeout a plain miss: %s",
		tree_json(m));
	CHK(!strcmp(resp(m), "*4\r\n$4\r\nhere\r\n$-1\r\n$7\r\nremote2\r\n"
		"$7\r\nremote3\r\n"), "B: RESP: the answered values and a nil, not -TRYAGAIN: %s",
		jbuf);
	CHK(!pc_mget_unavail(m, &i), "B: store: no silent owner fails it");
	pc_mget_stats(0, &f, &u, &r);
	CHK(f == 1 && u == 1 && r == 0, "B: counted - 1 fanned out, 1 with a key unanswered");
	pc_mget_free(m);

	/* C: a found document under redis_types = strict answers as absent */
	strict = 1;
	m = pc_mget_new("c", 1, 1);
	r1 = wait_key(m, 0, "doc");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	done = answer(r1, "{}", 0, PCACHE_F_JSON, &taken);
	CHK(done == m && !strcmp(resp(m), "*1\r\n$-1\r\n"),
		"C: a document under strict: nil (%s)", jbuf);
	pc_mget_free(m);

	/* I */
	m = pc_mget_new("c", 1, 4);
	pc_mget_set_count(m);
	pc_mget_hit(m, 0, NULL, 0, 0);
	pc_mget_absent(m, 1);
	r1 = wait_key(m, 2, "doc");
	r2 = wait_key(m, 3, "gone");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	done = answer(r1, "{}", 0, PCACHE_F_JSON, &taken);
	CHK(taken && !done, "I: EXISTS of four, a document found elsewhere");
	done = answer(r2, NULL, 0, 0, &taken);
	CHK(done == m && !strcmp(resp(m), ":2\r\n"),
		"I: the number found, the document under strict among them (%s)", jbuf);
	pc_mget_free(m);
	m = pc_mget_new("c", 1, 2);
	pc_mget_set_count(m);
	pc_mget_hit(m, 0, NULL, 0, 0);
	r1 = wait_key(m, 1, "slow");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	done = answer(r1, NULL, 1, 0, &taken);
	CHK(done == m && !strcmp(resp(m), ":1\r\n"),
		"I: store, a key not answered: not counted, no -TRYAGAIN (%s)", jbuf);
	pc_mget_free(m);
	strict = 0;

	/* D: shard - an owner's miss is absent; inside the reshard grace everyone is asked once */
	shard = 1;
	m = pc_mget_new("c", 1, 2);
	r1 = wait_key(m, 0, "s1");
	r2 = wait_key(m, 1, "s2");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	neg_sets = begins = 0;
	done = answer(r1, NULL, 0, 0, &taken);
	CHK(taken && !done && !begins && !neg_sets,
		"D: shard, an owner's miss: absent, nobody else asked, nothing "
		"remembered");
	grace = 1;
	done = answer(r2, NULL, 0, 0, &taken);
	CHK(taken && !done && begins == 1 && cap_seen == pc_mget_deadline(m) &&
		cap_ms == 0 && pc_mget_waiting(m) == 1,
		"D: inside the grace: everyone asked once, the pull capped at the "
		"mget's deadline (and the cap cleared)");
	done = answer(next_req - 1, NULL, 0, 0, &taken);
	CHK(done == m && !strcmp(resp(m), "*2\r\n$-1\r\n$-1\r\n") && begins == 1,
		"D: and the broadcast's miss is final: absent, not asked again");
	pc_mget_free(m);
	m = pc_mget_new("c", 1, 1);
	r1 = wait_key(m, 0, "s3");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	now_ms += 299;                         /* 1 ms left */
	done = answer(r1, NULL, 0, 0, &taken);
	CHK(done == m && begins == 1 &&
		!strcmp(resp(m), "-TRYAGAIN mget: 1 key(s) not answered\r\n"),
		"D: no time left: nobody asked, unanswered");
	pc_mget_free(m);
	shard = grace = 0;

	/* E: proxy - a miss forgets the locator and asks everyone; store - a miss is remembered */
	proxy = 1;
	m = pc_mget_new("c", 1, 2);
	targets[next_req & 0xffff] = 7;        /* r1 went where the locator said */
	r1 = wait_key(m, 0, "p1");
	r2 = wait_key(m, 1, "p2");             /* r2 was a broadcast */
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	begins = loc_clears = neg_sets = 0;
	done = answer(r1, NULL, 0, 0, &taken);
	CHK(!done && begins == 1 && loc_clears == 1 && !neg_sets,
		"E: proxy, a miss where the locator pointed: forgotten, everyone "
		"asked");
	done = answer(r2, NULL, 0, 0, &taken);
	CHK(!done && begins == 1 && neg_sets == 1,
		"E: a broadcast's miss: absent, remembered");
	done = answer(next_req - 1, "found", 0, 0, &taken);
	CHK(done == m && !strcmp(resp(m), "*2\r\n$5\r\nfound\r\n$-1\r\n"),
		"E: the retry finds it where it moved");
	pc_mget_free(m);
	proxy = 0;

	/* F: the pending map - a slot reused, stray answers not taken, frees and closes cancel */
	m = pc_mget_new("c", 1, 2);
	r1 = PEND_TAG | (5u << 16) | 9;        /* slot 9, an old generation */
	r2 = PEND_TAG | (6u << 16) | 9;        /* slot 9 again */
	CHK(pc_mget_wait(m, 0, "f1", 2, r1, &why) == 0 &&
		pc_mget_wait(m, 1, "f2", 2, r2, &why) == 0, "F: two requests on slot 9");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	done = answer(r2, "second", 0, 0, &taken);
	CHK(taken && !done, "F: the newer found its key");
	done = answer(r1, NULL, 1, 0, &taken);
	CHK(taken && done == m && !strcmp(resp(m),
		"*2\r\n$-1\r\n$6\r\nsecond\r\n"),
		"F: the older (expired) found its own (%s)", jbuf);
	pc_mget_free(m);
	done = answer(PEND_TAG | (7u << 16) | 3, "x", 0, 0, &taken);
	CHK(!taken && !done, "F: an answer nobody waits on: not taken");
	m = pc_mget_new("c", 1, 1);
	r1 = wait_key(m, 0, "gone");
	pc_mget_attach(m, &conn_b, PC_MGET_DOOR_RESP, NULL);
	cancels = 0;
	pc_mget_drop_conn(&conn_a);
	CHK(cancels == 0, "F: another connection's close leaves it");
	pc_mget_drop_conn(&conn_b);
	CHK(cancels == 1 && cancelled[0] == r1, "F: its own close cancels its pull");
	done = answer(r1, "late", 0, 0, &taken);
	CHK(!taken, "F: and the late answer is not taken");

	/* J: S536 eager and store - a key no READY node answered is nil, the rest come back, and
	 * nothing is remembered: the next mget asks again and reads the key once its node answers */
	m = pc_mget_new("c", 1, 4);
	r1 = wait_key(m, 0, "late");
	r2 = wait_key(m, 1, "marked");
	r3 = wait_key(m, 2, "skipped");
	pc_mget_hit(m, 3, dupz("mine"), 4, 0);
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	neg_sets = loc_clears = begins = at_begins = 0;
	done = silent(r1, 1, 0, 0, 3, &taken);
	CHK(taken && !done, "J: store, node 3 silent at the deadline: taken, the mget waits on");
	done = silent(r2, 0, 1, 0, 3, &taken);
	CHK(taken && !done, "J: node 3 marked, not asked (completed at once): taken");
	done = silent(r3, 0, 0, 1, 3, &taken);
	CHK(taken && done == m && !strcmp(resp(m), "*4\r\n$-1\r\n$-1\r\n$-1\r\n$4\r\nmine\r\n") &&
		!pc_mget_unavail(m, &i),
		"J: every other node said no, node 3 skipped: three nils beside the value (%s)", jbuf);
	CHK(!neg_sets && !loc_clears && !begins && !at_begins,
		"J: none of the three cached as absent, no holder forgotten, nobody asked again");
	pc_mget_free(m);
	m = pc_mget_new("c", 1, 1);
	r1 = wait_key(m, 0, "late");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	done = answer(r1, "back", 0, 0, &taken);
	CHK(done == m && !strcmp(resp(m), "*1\r\n$4\r\nback\r\n"),
		"J: the next mget of the key, its node answering again: the value (%s)", jbuf);
	pc_mget_free(m);
	up_lost = 1;
	m = pc_mget_new("c", 1, 1);
	r1 = wait_key(m, 0, "through");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	done = answer(r1, NULL, 1, 0, &taken);
	CHK(done == m && !strcmp(resp(m), "-TRYAGAIN mget: 1 key(s) not answered\r\n"),
		"J: a key whose owner's upstream fetch was lost: still -TRYAGAIN, not a miss (%s)",
		jbuf);
	pc_mget_free(m);
	up_lost = 0;

	/* K: S536 shard - a key only its silent owner can hold fails the WHOLE mget with the single
	 * GET's error, at once: no waiting on the other lookups, which are dropped */
	shard = 1;
	m = pc_mget_new("c", 1, 3);
	targets[next_req & 0xffff] = 5;
	r1 = wait_key(m, 0, "on5");
	targets[next_req & 0xffff] = 6;
	r2 = wait_key(m, 1, "on6");
	pc_mget_hit(m, 2, dupz("mine"), 4, 0);
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	neg_sets = cancels = 0;
	done = answer(r1, NULL, 1, 0, &taken);
	CHK(taken && done == m && pc_mget_waiting(m) == 1,
		"K: shard, owner 5 silent at the deadline: the mget handed back with a lookup still out");
	CHK(!strcmp(resp(m), "-CLUSTERDOWN Hash slot not served (owner node 5 unavailable)\r\n") &&
		pc_mget_unavail(m, &i) == 1 && i == 5 && !neg_sets,
		"K: RESP -CLUSTERDOWN naming node 5; the CMD door's error names it too; nothing cached "
		"(%s)", jbuf);
	pc_mget_free(m);
	CHK(cancels == 1 && cancelled[0] == r2, "K: the lookup still out is cancelled with it");
	done = answer(r2, "late", 0, 0, &taken);
	CHK(!taken, "K: and its late answer is not taken");
	m = pc_mget_new("c", 1, 2);
	r1 = wait_key(m, 0, "ok");
	r2 = wait_key(m, 1, "marked");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	done = silent(r2, 0, 1, 0, 9, &taken);
	CHK(done == m && pc_mget_unavail(m, &i) == 1 && i == 9 &&
		!strcmp(resp(m), "-CLUSTERDOWN Hash slot not served (owner node 9 unavailable)\r\n"),
		"K: owner 9 already marked (not asked, completed at once): the mget fails at once, "
		"before the other key answers (%s)", jbuf);
	pc_mget_free(m);
	m = pc_mget_new("c", 1, 2);
	pc_mget_set_count(m);
	targets[next_req & 0xffff] = 4;
	r1 = wait_key(m, 0, "on4");
	pc_mget_hit(m, 1, NULL, 0, 0);
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	done = answer(r1, NULL, 1, 0, &taken);
	CHK(done == m && !strcmp(resp(m),
		"-CLUSTERDOWN Hash slot not served (owner node 4 unavailable)\r\n"),
		"K: a multi-key EXISTS the same (%s)", jbuf);
	pc_mget_free(m);
	shard = 0;

	/* L: proxy - the holder the locator named is the only one: the same */
	proxy = 1;
	m = pc_mget_new("c", 1, 1);
	targets[next_req & 0xffff] = 7;
	r1 = wait_key(m, 0, "p7");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	begins = loc_clears = 0;
	done = answer(r1, NULL, 1, 0, &taken);
	CHK(done == m && !begins && !loc_clears && !strcmp(resp(m),
		"-CLUSTERDOWN Hash slot not served (owner node 7 unavailable)\r\n"),
		"L: proxy, holder 7 silent: unavailable, nobody else asked, the holder kept (%s)", jbuf);
	pc_mget_free(m);
	proxy = 0;

	/* M: spread K=2 - a silent holder is not all of them: the other is asked, and one confirmed
	 * absence is a miss; only when both are silent does the mget fail */
	replicas = 2;
	m = pc_mget_new("c", 1, 1);
	targets[next_req & 0xffff] = 3;
	r1 = wait_key(m, 0, "sp");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	at_begins = 0;
	pick_next = 4;
	done = silent(r1, 1, 0, 0, 3, &taken);
	CHK(taken && !done && at_begins == 1 && at_node == 4 && pc_mget_waiting(m) == 1,
		"M: spread, holder 3 silent: holder 4 asked, the mget waits on it");
	done = answer(next_req - 1, NULL, 0, 0, &taken);
	CHK(done == m && !strcmp(resp(m), "*1\r\n$-1\r\n"),
		"M: holder 4 says no: a miss (%s)", jbuf);
	pc_mget_free(m);
	m = pc_mget_new("c", 1, 1);
	targets[next_req & 0xffff] = 3;
	r1 = wait_key(m, 0, "sp");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	at_begins = 0;
	done = silent(r1, 1, 0, 0, 3, &taken);
	done = silent(next_req - 1, 1, 0, 0, 4, &taken);
	CHK(done == m && at_begins == 1 && !strcmp(resp(m),
		"-CLUSTERDOWN Hash slot not served (owner node 4 unavailable)\r\n"),
		"M: both holders silent: unavailable, naming the last asked; K - 1 retries only (%s)",
		jbuf);
	pc_mget_free(m);
	m = pc_mget_new("c", 1, 1);
	r1 = wait_key(m, 0, "sp");
	pc_mget_attach(m, &conn_a, PC_MGET_DOOR_RESP, NULL);
	at_begins = 0;
	done = silent(r1, 0, 1, 0, 3, &taken);
	CHK(done == m && !at_begins && pc_mget_unavail(m, &i) == 1 && i == 3,
		"M: no holder may be asked (3 marked, completed at once): unavailable at once, no retry");
	pc_mget_free(m);
	replicas = pick_next = 0;

	/* G: the guard - the 1,001st lookup refused, and one leaving under a quarter of it free */
	m = pc_mget_new("c", 1, PC_MGET_MAX_REMOTE + 1);
	pend_cap = 8192;
	pend_free = 8192;
	for (i = 0; i < PC_MGET_MAX_REMOTE; i++)
		if (pc_mget_wait(m, (unsigned int)i, "g", 1, next_req++, &why) != 0)
			break;
	CHK(i == PC_MGET_MAX_REMOTE && pc_mget_wait(m, (unsigned int)i, "g", 1,
		next_req++, &why) == PC_MGET_E_CAP &&
		!strcmp(why, "mget needs more than 1000 remote lookups - split it"),
		"G: 1,000 lookups wait, the 1,001st refused: %s", why);
	cancels = 0;
	pc_mget_free(m);
	CHK(cancels == PC_MGET_MAX_REMOTE,
		"G: an mget given up cancels every pull it waited on (%d)", cancels);
	m = pc_mget_new("c", 1, 1);
	pend_free = 8192 / 4 - 1;
	CHK(pc_mget_wait(m, 0, "b", 1, next_req++, &why) == PC_MGET_E_BUSY &&
		pc_mget_waiting(m) == 0,
		"G: less than a quarter of the table free: refused, busy (%s)", why);
	pend_free = 8192 / 4;
	CHK(pc_mget_wait(m, 0, "b", 1, next_req++, &why) == 0,
		"G: a quarter free exactly: it waits");
	pc_mget_free(m);

	/* I: the hits an mget keeps are held to the reply's ceiling - past it the mget is void
	 * (the verb refuses it), not 1.5 MB of copies for a reply that cannot carry them */
	{
		struct pc_tw hw;
		struct pc_jw jw;
		static char big[2 << 20];
		unsigned int bi;

		m = pc_mget_new("c", 1, 5);
		for (bi = 0; bi < 5; bi++) {
			char *val = malloc(300000);

			memset(val, 'v', 300000);
			pc_mget_hit(m, bi, val, 300000, 0);
		}
		pc_tw_init(&hw, NULL, 0);
		pc_mget_tree(m, &hw);
		CHK(hw.over, "I: five 300 KB hits (past the 1 MB reply ceiling): the tree "
			"is void (%zu bytes rendered)", hw.n);
		pc_tw_free(&hw);
		pc_jw_init(&jw, big, sizeof big);
		pc_mget_resp(m, &jw);
		CHK(jw.overflow, "I: and so is the RESP reply (%zu bytes)", jw.len);
		pc_mget_free(m);
	}

	/* H: the counters from the last stats reset, and from the start */
	pc_mget_count_refused();
	pc_mget_stats(1, &f, &u, &r);
	CHK(r == 1, "H: a refusal counted");
	pc_mget_stats_reset();
	pc_mget_count_refused();
	pc_mget_stats(1, &f, &u, &r);
	CHK(f == 0 && u == 0 && r == 1, "H: since the reset: only what came after");
	pc_mget_stats(0, &f, &u, &r);
	CHK(f >= 6 && u >= 3 && r == 2,
		"H: from the start (/metrics): %llu fanned out, %llu unanswered, "
		"%llu refused", f, u, r);

	printf("mgetaggtest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

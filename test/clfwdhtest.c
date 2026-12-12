/* clfwdhtest.c - forwarded writes (clfwdh.c): handle_fwd_op's op 0-9 to the store calls and the
 * ack each gets, the through path, a remove's two tables, a demote, the JSON forward's status
 * and reply cap, and the acks retiring their requests, over a logging stub store. */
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
#include "events.h"
#include "verbs.h"
#include "cluster.h"
#include "clfwd.h"
#include "clmsg.h"
#include "clpend.h"
#include "clsend.h"
#include "clstate.h"
#include "clreq.h"
#include "clfwdh.h"

/* S537: an ack counts as its node's answer (clreq.c); not this test's subject */
void cl_answer_heard(int node)
{
	(void)node;
}

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

void pc_delete_originate(const char *col, size_t collen, const char *key, size_t klen,
		unsigned long long ver, int removed);
void pc_wal_upsert(const char *, const char *, int, const char *, int, unsigned int,
		unsigned long long);

/* ---- the stubs: a store that logs each call, the acks captured ---- */
struct cl_state cl_C;
__thread int pcache_last_del_dead;
__thread unsigned long long pcache_last_ver;
const char pc_json_wrongtype_msg[] = "WRONGTYPE";
int compat_log_level = L_NOTICE;

static char calls[512];
static char ht_live[8], ht_other[8];
static int resize, shard, proxy, strict, through, rc_store, rc_remove = 1, rc_op, typed;
static unsigned long long fetched_ver;
static unsigned char sent[24 + PC_MAX_FWD_VAL];
static size_t sent_n;
static int retire_ok = 1, retire_kind, done_ok, done_kind, done_found, json_rc, frag_len;
static long long done_newval;
static int acks_queued;
static const char *json_emsg;
static char frag[PC_MAX_FWD_VAL + 2];

static void logc(const char *what)
{
	strncat(calls, what, sizeof calls - strlen(calls) - 1);
	strncat(calls, ";", sizeof calls - strlen(calls) - 1);
}

unsigned int compat_ticks(void) { return 1000; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	return nlen == 1 && name[0] == 'c' ? (pcache_htable_t *)ht_live : NULL;
}
pcache_htable_t *pc_store_del_order(pcache_htable_t *ht, pcache_htable_t **second)
{
	*second = resize ? (pcache_htable_t *)ht_other : NULL;
	return ht;
}
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return shard; }
int pc_store_proxy_enabled(pcache_htable_t *ht) { (void)ht; return proxy; }
int pc_store_types_strict(pcache_htable_t *ht) { (void)ht; return strict; }
int pc_upstream_fwd_through(const char *col, size_t collen, int op, const char *key, size_t klen,
		const char *val, size_t vlen, unsigned int ttl_rel, long long delta, uint32_t addr,
		uint16_t port, uint32_t req)
{
	(void)col; (void)collen; (void)op; (void)key; (void)klen; (void)val; (void)vlen;
	(void)ttl_rel; (void)delta; (void)addr; (void)port; (void)req;
	return through;
}
int pc_upstream_fwd_ack_take(uint32_t *addr, uint16_t *port, uint32_t *req, int *ok,
		long long *newval)
{
	if (!acks_queued)
		return 0;
	acks_queued--;
	*addr = htonl(0x0a000007u);
	*port = htons(6480);
	*req = 55;
	*ok = 1;
	*newval = 9;
	return 1;
}
int pcache_ht_store(pcache_htable_t *ht, const str *key, const str *val, unsigned int expires)
{
	char t[48];

	(void)ht; (void)key; (void)val;
	snprintf(t, sizeof t, "store@%u", expires);
	logc(t);
	pcache_last_ver = 31;
	return rc_store;
}
int pcache_ht_remove(pcache_htable_t *ht, const str *key)
{
	(void)key;
	logc((char *)ht == ht_other ? "rm2" : "rm");
	return rc_remove;
}
int pcache_ht_remove_ver(pcache_htable_t *ht, const str *key, unsigned long long *ver)
{
	(void)ht; (void)key;
	logc("rmver");
	*ver = 44;
	return rc_remove;
}
int pcache_ht_getflags(pcache_htable_t *ht, const str *key, unsigned char *rflags)
{
	(void)ht; (void)key;
	*rflags = typed ? PCACHE_F_JSON : 0;
	return 0;
}
int pcache_ht_add_ex(pcache_htable_t *ht, const str *key, long long delta, unsigned int expires,
		long long *new_val, unsigned int *eff_expires)
{
	char t[48];

	(void)ht; (void)key;
	snprintf(t, sizeof t, "add%lld@%u", delta, expires);
	logc(t);
	*new_val = 100 + delta;
	*eff_expires = 777;
	return 0;
}
int pcache_ht_fetch_ver(pcache_htable_t *ht, const str *key, str *val, unsigned int *expires,
		unsigned long long *ver)
{
	(void)ht; (void)key;
	val->s = malloc(1);
	val->len = 1;
	*expires = 0;
	*ver = fetched_ver;
	return 0;
}
void pc_ev_applied(pcache_htable_t *ht, const str *key) { (void)ht; (void)key; logc("ev"); }
void pc_wal_upsert(const char *col, const char *key, int klen, const char *val, int vlen,
		unsigned int exp, unsigned long long ver)
{
	char t[64];

	(void)key; (void)klen;
	snprintf(t, sizeof t, "wal(%s,%.*s,%u,%llu)", col, vlen, val, exp, ver);
	logc(t);
}
void pc_wal_del(const char *col, const char *key, int klen) { (void)col; (void)key; (void)klen; logc("waldel"); }
void pc_neg_clear(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	logc("negclr");
}
void pc_neg_set(const char *col, size_t collen, const char *key, size_t klen, int ms)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)ms;
	logc("negset");
}
void pc_delete_originate(const char *col, size_t collen, const char *key, size_t klen,
		unsigned long long ver, int removed)
{
	char t[48];

	(void)col; (void)collen; (void)key; (void)klen;
	snprintf(t, sizeof t, "tomb%llu/%d", ver, removed);
	logc(t);
}
void pc_loc_set(const char *col, size_t collen, const char *key, size_t klen, int node)
{
	char t[32];

	(void)col; (void)collen; (void)key; (void)klen;
	snprintf(t, sizeof t, "loc%d", node);
	logc(t);
}
int pc_op_expire_apply(const char *col, size_t collen, const char *key, size_t klen,
		unsigned int exp)
{
	char t[32];

	(void)col; (void)collen; (void)key; (void)klen;
	snprintf(t, sizeof t, "expire@%u", exp);
	logc(t);
	return rc_op;
}
int pc_op_setcond_apply(const char *col, size_t collen, const char *key, size_t klen,
		const char *val, size_t vlen, long long ttl, int cond)
{
	char t[48];

	(void)col; (void)collen; (void)key; (void)klen; (void)val;
	snprintf(t, sizeof t, "setcond%d,%zu,%lld", cond, vlen, ttl);
	logc(t);
	return rc_op;
}
int pc_op_cmp_apply(const char *col, size_t collen, const char *key, size_t klen, const char *cmp,
		size_t cmplen, const char *val, size_t vlen, long long ttl, int kind)
{
	char t[64];

	(void)col; (void)collen; (void)key; (void)klen;
	snprintf(t, sizeof t, "cmp%d(%.*s,%.*s,%lld)", kind, (int)cmplen, cmp, (int)vlen, val, ttl);
	logc(t);
	return rc_op;
}
int pc_json_rmw(pcache_htable_t *ht, const char *key, int klen, int op, const char *path, int plen,
		const char *val, int vlen, long long by, int have_ttl, long long ttl, int nx, int xx,
		int mkpath, char **frag_out, int *fraglen_out, long long *newval, int *count_out,
		const char **errmsg)
{
	char t[64];

	(void)ht; (void)key; (void)klen; (void)val; (void)vlen; (void)by; (void)ttl;
	snprintf(t, sizeof t, "json%d(%.*s,%d%d%d%d)", op, plen, path, have_ttl, nx, xx, mkpath);
	logc(t);
	*frag_out = frag;
	*fraglen_out = frag_len;
	*newval = 3;
	*count_out = 2;
	*errmsg = json_emsg;
	return json_rc;
}
int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	(void)to;
	memcpy(sent, pt, n);
	sent_n = n;
	return 0;
}
int clpend_retire(struct clpend *p, uint32_t req, int only_unanswered, int *worker, int *kind)
{
	char t[32];

	(void)p;
	snprintf(t, sizeof t, "retire%u/%d", req, only_unanswered);
	logc(t);
	*worker = 2;
	*kind = retire_kind;
	return retire_ok;
}
void post_done_ex(int worker, uint32_t req, int kind, int found, int ok, long long newval,
		int from_node, unsigned int ttl_left, const unsigned char *val, int vlen, int jop,
		int count, unsigned long long ver, int timedout)
{
	(void)worker; (void)req; (void)from_node; (void)ttl_left; (void)val; (void)vlen; (void)jop;
	(void)count; (void)ver; (void)timedout;
	done_kind = kind;
	done_found = found;
	done_ok = ok;
	done_newval = newval;
	logc("done");
}

static pc_addr from;

/* a forwarded op with @val (vlen bytes) to collection c, key "k"; the ack as parsed */
static struct clfwd_ack op(int o, unsigned int ttl_rel, long long delta, const char *val,
		size_t vlen)
{
	unsigned char m[256];
	size_t n = clfwd_op_frame(m, 9, 4, o, ttl_rel, delta, "c", 1, "k", 1, val, vlen);
	struct clfwd_ack a;

	calls[0] = 0;
	sent_n = 0;
	handle_fwd_op(m, n, &from);
	memset(&a, 0, sizeof a);
	a.req = sent_n && clfwd_ack_parse(sent, sent_n, &a) ? a.req : 0;
	return a;
}

int main(void)
{
	struct clfwd_ack a;
	unsigned char m[256];
	size_t n;

	pc_addr_from_v4(&from, htonl(0x0a000002u), 6480);
	C.node_id = 3;

	printf("--- A: ops 0-3\n");
	a = op(0, 0, 0, "v1", 2);
	CHK(a.req == 9 && a.ok && C.px.fwd_served == 1 &&
		!strcmp(calls, "store@0;ev;wal(c,v1,0,31);negclr;"), "SET: stored, the event, the WAL "
		"at the store's version, the negative cleared (%s)", calls);
	a = op(0, 30, 0, "v1", 2);
	CHK(!strncmp(calls, "store@1030;", 11), "a TTL: expiry at now + ttl (%s)", calls);
	rc_store = -1;
	a = op(0, 0, 0, "v1", 2);
	CHK(a.req == 9 && !a.ok && !strcmp(calls, "store@0;"),
		"a refused store: acked not ok, nothing else (%s)", calls);
	rc_store = 0;
	a = op(1, 0, 0, NULL, 0);
	CHK(a.ok && !strcmp(calls, "rmver;negset;tomb44/1;"), "DEL eager: removed with its version, "
		"the negative set, a tombstone numbered from here (%s)", calls);
	proxy = 1;
	a = op(1, 0, 0, NULL, 0);
	CHK(!strcmp(calls, "rmver;negset;waldel;"), "DEL in proxy: one copy, the remove is the "
		"delete (%s)", calls);
	proxy = 0;
	pcache_last_del_dead = 1;
	a = op(1, 0, 0, NULL, 0);
	CHK(!a.ok && !strcmp(calls, "rmver;negset;tomb44/1;"), "past its deadline: removed, acked "
		"as absent");
	pcache_last_del_dead = 0;
	rc_remove = 0;
	a = op(1, 0, 0, NULL, 0);
	CHK(!a.ok && !strcmp(calls, "rmver;"), "nothing to remove: not ok");
	rc_remove = 1;
	resize = 1;
	a = op(1, 0, 0, NULL, 0);
	CHK(!strncmp(calls, "rmver;rm2;", 10), "a resize's other table: removed after (%s)", calls);
	resize = 0;
	a = op(2, PCACHE_EXP_PRESERVE, 5, NULL, 0);
	CHK(a.ok && a.newval == 105 && !strcmp(calls, "add5@4294967295;wal(c,105,777,31);"),
		"INCR keeping the expiry: the new value logged at the effective expiry (%s)", calls);
	strict = typed = 1;
	a = op(2, 0, 5, NULL, 0);
	CHK(!a.ok && a.newval == PC_FWD_E_TYPE && calls[0] == 0, "INCR on a document under strict "
		"types: WRONGTYPE, nothing applied");
	strict = typed = 0;
	rc_op = 1;
	a = op(3, 60, 0, NULL, 0);
	CHK(a.ok && !strcmp(calls, "expire@1060;"), "EXPIRE: re-armed at now + 60");
	rc_op = 0;
	a = op(3, 60, 0, NULL, 0);
	CHK(!a.ok, "no such key: not ok");

	printf("--- B: ops 4-9\n");
	rc_op = 1;
	a = op(4, 0, 0, "vv", 2);
	CHK(a.ok && a.newval == 1 && !strcmp(calls, "setcond1,2,0;"), "SET NX stored: ok, 1");
	rc_op = 0;
	a = op(5, PCACHE_EXP_PRESERVE, 0, "vv", 2);
	CHK(a.ok && a.newval == 0 && !strcmp(calls, "setcond2,2,0;"), "SET XX not held: ok, 0; "
		"PRESERVE is no TTL");
	rc_op = -1;
	a = op(4, 9, 0, "vv", 2);
	CHK(!a.ok && !strcmp(calls, "setcond1,2,9;"), "refused: not ok");
	{
		static const char cmp[] = { 3, 0, 0, 0, 'o', 'l', 'd', 'n', 'e', 'w' };

		rc_op = 1;
		a = op(6, 0, 0, cmp, sizeof cmp);
		CHK(a.ok && a.newval == 1 && !strcmp(calls, "cmp1(old,new,0);"),
			"SET IFEQ: [cmplen LE][cmp][new], kind 1 (%s)", calls);
		a = op(9, 7, 0, cmp, sizeof cmp);
		CHK(!strcmp(calls, "cmp4(old,new,7);"), "DELEX IFNE: kind 4");
		rc_op = PC_OP_ERR_TYPE;
		a = op(7, 0, 0, cmp, sizeof cmp);
		CHK(!a.ok && a.newval == PC_FWD_E_TYPE, "another type: WRONGTYPE");
		rc_op = 1;
		a = op(8, 0, 0, cmp, 3);
		CHK(!a.ok && calls[0] == 0, "a value under 4 bytes: not applied");
	}
	{
		static const char bad[] = { 9, 0, 0, 0, 'x' };

		a = op(6, 0, 0, bad, sizeof bad);
		CHK(!a.ok && calls[0] == 0, "a compare length past the value: not applied");
	}
	a = op(10, 0, 0, NULL, 0);
	CHK(a.req == 9 && !a.ok && calls[0] == 0, "an op this build does not know: acked not ok");

	printf("--- C: through, no collection, a cut frame\n");
	through = 1;
	a = op(0, 0, 0, "v", 1);
	CHK(a.req == 0 && calls[0] == 0 && C.st.fwd_through == 1, "a through key: the master decides, "
		"no ack now");
	through = -1;
	a = op(0, 0, 0, "v", 1);
	CHK(a.req == 9 && !a.ok && calls[0] == 0, "its queue full: refused at once");
	through = 0;
	n = clfwd_op_frame(m, 9, 4, 0, 0, 0, "x", 1, "k", 1, "v", 1);
	calls[0] = 0;
	sent_n = 0;
	handle_fwd_op(m, n, &from);
	CHK(sent_n && calls[0] == 0, "no such collection: acked not ok");
	sent_n = 0;
	handle_fwd_op(m, 5, &from);
	CHK(sent_n == 0, "a cut frame: dropped, no ack");
	acks_queued = 2;
	fwd_ack_tick();
	CHK(acks_queued == 0 && C.st.fwd_through_acked == 2 && clfwd_ack_parse(sent, sent_n, &a) &&
		a.req == 55 && a.ok && a.newval == 9, "the master's decisions acked from the tick");

	printf("--- D: the asker's acks\n");
	{
		struct clfwd_ack k = { 70, 1, 12 };

		n = clfwd_ack_build(m, M_FWD_ACK, &k);
		calls[0] = 0;
		handle_fwd_ack(m, n);
		CHK(!strcmp(calls, "retire70/1;done;") && done_ok == 1 && done_newval == 12,
			"retired only if unanswered, completed with ok and the value");
		retire_ok = 0;
		calls[0] = 0;
		handle_fwd_ack(m, n);
		CHK(!strcmp(calls, "retire70/1;"), "answered already: nothing posted");
		retire_ok = 1;
	}

	printf("--- E: a demote\n");
	{
		struct clfwd_key fk = { "c", 1, "k", 1 };

		n = clfwd_demote_build(m, M_DEMOTE, 6, &fk, 50);
		fetched_ver = 51;
		calls[0] = 0;
		handle_demote(m, n);
		CHK(!strcmp(calls, "loc6;") && C.px.demotes_kept == 1, "a newer write here: kept, the "
			"winner remembered");
		fetched_ver = 50;
		calls[0] = 0;
		handle_demote(m, n);
		CHK(!strcmp(calls, "rm;waldel;loc6;") && C.px.demotes_applied == 2, "the copy the race "
			"found: removed and logged (%s)", calls);
		n = clfwd_demote_build(m, M_DEMOTE, 6, &fk, 0);
		fetched_ver = 99;
		calls[0] = 0;
		handle_demote(m, n);
		CHK(!strcmp(calls, "rm;waldel;loc6;"), "an older sender's (version 0): removed "
			"unconditionally");
	}

	printf("--- F: the JSON forward\n");
	{
		struct clfwd_json j = { 21, 4, 3, 1 | 4 | 8, 0, 0, "c", 1, "k", 1, "$.a", 3, "1", 1 };
		struct clfwd_jack k;

		memset(frag, 'f', sizeof frag);
		frag_len = 5;
		n = clfwd_json_build(m, M_FWD_JSON, &j);
		calls[0] = 0;
		handle_fwd_json(m, n, &from);
		CHK(!strcmp(calls, "json3($.a,1101);") && clfwd_jack_parse(sent, sent_n, &k) &&
			k.req == 21 && k.st == 0 && k.cnt == 2 && k.newval == 3 && k.fraglen == 5,
			"run under the flags (ttl, nx, mkpath), acked st 0 with the fragment (%s)", calls);
		json_rc = 1;
		handle_fwd_json(m, n, &from);
		CHK(clfwd_jack_parse(sent, sent_n, &k) && k.st == 1, "rc 1: st 1");
		json_rc = -1;
		json_emsg = pc_json_wrongtype_msg;
		handle_fwd_json(m, n, &from);
		CHK(clfwd_jack_parse(sent, sent_n, &k) && k.st == 3, "a string key: st 3");
		json_emsg = "other";
		handle_fwd_json(m, n, &from);
		CHK(clfwd_jack_parse(sent, sent_n, &k) && k.st == 2, "any other error: st 2");
		json_rc = 0;
		frag_len = PC_MAX_FWD_VAL + 1;
		handle_fwd_json(m, n, &from);
		CHK(clfwd_jack_parse(sent, sent_n, &k) && k.st == 2 && k.fraglen == 0 &&
			C.st.fwd_reply_too_big == 1, "a fragment over the ack ceiling: refused, st 2");
		frag_len = PC_MAX_FWD_VAL;
		handle_fwd_json(m, n, &from);
		CHK(clfwd_jack_parse(sent, sent_n, &k) && k.st == 0 && k.fraglen == PC_MAX_FWD_VAL,
			"exactly at it: shipped");
		frag_len = 0;
		j.col = "x";
		n = clfwd_json_build(m, M_FWD_JSON, &j);
		calls[0] = 0;
		handle_fwd_json(m, n, &from);
		CHK(calls[0] == 0 && clfwd_jack_parse(sent, sent_n, &k) && k.st == 2,
			"no such collection: st 2");
		k.req = 22;
		k.st = 0;
		k.fraglen = 0;
		k.frag = NULL;
		n = clfwd_jack_build(m, M_FWD_JACK, &k);
		retire_kind = PC_DONE_JSON;
		calls[0] = 0;
		handle_fwd_jack(m, n);
		CHK(!strcmp(calls, "retire22/0;done;") && done_kind == PC_DONE_JSON && done_found == 1,
			"the JSON ack retires whether answered or not, and completes a JSON request");
		retire_kind = PC_DONE_PULL;
		calls[0] = 0;
		handle_fwd_jack(m, n);
		CHK(!strcmp(calls, "retire22/0;"), "a request of another kind: not completed");
	}

	printf("clfwdhtest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

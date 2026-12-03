/* verbbintest.c - the binary codec (verbbin.c) on crafted frames with the op cores stubbed: the
 * frame checks and their texts, the unknown verb by its pointer, the readiness gate, and each
 * verb routed to its core with the key, ttl and value it carries, and its reply shape. */
#include <stdio.h>
#include <string.h>
#include "store.h"
#include "ptree.h"
#include "json.h"
#include "proto.h"
#include "presence.h"
#include "upstream.h"
#include "verbs.h"
#include "verbsint.h"
#include "hcmd.h"
#include "upgatev.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: each core notes its call and answers @rc_next ---------------------------- */
static pcache_htable_t T;
static char called[32], key[64], val[64];
static long long arg_ttl, arg_by;
static int denied, rc_next = PC_OP_OK, have_col = 1;
static char gbuf[VAL_MAX];

static void note(const char *op, const str *k, long long ttl)
{
	snprintf(called, sizeof called, "%s", op);
	snprintf(key, sizeof key, "%.*s", k->len, k->s);
	arg_ttl = ttl;
}
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	(void)name;
	return have_col && nlen ? &T : NULL;
}
int serving_denied(void) { return denied; }
char *get_buf(void) { return gbuf; }
int op_get_buf(pcache_htable_t *ht, str *k, char *buf, unsigned int cap,
		unsigned int *vlen, unsigned int *exp, unsigned int *park)
{
	(void)ht; (void)cap; (void)park;
	note("get", k, 0);
	memcpy(buf, "val", 3);
	*vlen = 3;
	*exp = 0;
	return rc_next;
}
int op_set(pcache_htable_t *ht, str *k, str *v, long long ttl,
		unsigned int *park, int probed)
{
	(void)ht; (void)park; (void)probed;
	note("set", k, ttl);
	snprintf(val, sizeof val, "%.*s", v->len, v->s);
	return rc_next;
}
int op_setcond(pcache_htable_t *ht, str *k, str *v, long long ttl, int cond,
		unsigned int *park)
{
	(void)ht; (void)park; (void)v;
	note(cond == 1 ? "setnx" : "setxx", k, ttl);
	return rc_next;
}
int op_del(pcache_htable_t *ht, str *k, unsigned int *park) { (void)ht; (void)park; note("del", k, 0); return rc_next; }
int op_expire(pcache_htable_t *ht, str *k, long long ttl, unsigned int *park)
{
	(void)ht; (void)park;
	note("expire", k, ttl);
	return rc_next;
}
int op_addsub(pcache_htable_t *ht, str *k, long long by, long long ttl,
		long long *nv, unsigned int *park, int probed)
{
	(void)ht; (void)park; (void)probed;
	note("addsub", k, ttl);
	arg_by = by;
	*nv = 42;
	return rc_next;
}
int op_rlhit(pcache_htable_t *ht, str *k, long long window_ms, long long limit,
		long long *count, int *allowed, unsigned int *park, int *lacking)
{
	(void)ht; (void)limit; (void)park; (void)lacking;
	note("rlhit", k, window_ms);
	*count = 1;
	*allowed = 1;
	return rc_next;
}
int op_hcmd(pcache_htable_t *ht, int ci, int argc,
		const char *const *argv, const size_t *argl, struct pc_tw *t,
		unsigned int *park, int *lacking)
{
	str k = { (char *)argv[1], (int)argl[1] };

	(void)ht; (void)ci; (void)argc; (void)park; (void)lacking;
	note("hcmd", &k, 0);
	pc_tw_i64(t, 1);
	return rc_next;
}
void pc_pres_verb(pcache_htable_t *ht, str *k, int kind, struct pc_jw *out,
		unsigned int *park)
{
	(void)ht; (void)kind; (void)out; (void)park;
	note("pres", k, 0);
}
int hcmd_find(const char *name, size_t n) { return n == 4 && !memcmp(name, "HGET", 4) ? 3 : -1; }
int hcmd_arity_ok(int ci, int argc) { (void)ci; return argc == 3; }
unsigned int rd_u32(const unsigned char *p)
{
	return (unsigned int)p[0] | (unsigned int)p[1] << 8 |
		(unsigned int)p[2] << 16 | (unsigned int)p[3] << 24;
}
const char *op_fail_text(int rc) { return rc == PC_OP_ERR_FWD ? "forward failed" : NULL; }
const char *hc_gate_text(int lacking) { (void)lacking; return "gate"; }
const char hc_mode_msg[] = "mode";
const char *rl_gate_text(int lacking) { (void)lacking; return "gate"; }
const char rl_mode_msg[] = "mode", setcond_mode_msg[] = "mode";
const char pc_wrongtype_msg[] = "WRONGTYPE";
const char *wr_refused_msg(void) { return "refused"; }
void pc_upstream_test_pause(void) { }
int up_get_lost(pcache_htable_t *ht, const str *k, int *tries) { (void)ht; (void)k; (void)tries; return 0; }
int up_bin_gate(pcache_htable_t *ht, unsigned int verb,
		const char *pl, size_t plen, size_t koff, size_t klen,
		const char **errmsg, struct up_ans *ans)
{
	(void)ht; (void)verb; (void)pl; (void)plen; (void)koff; (void)klen; (void)errmsg; (void)ans;
	return PC_UPG_PROCEED;
}

/* ---- frames ---------------------------------------------------------------------------- */
static char fr[256], obuf[1024];
static size_t fl;
static struct pc_jw out;
static const char *emsg;
static int flags;

static void w64(long long v)
{
	int i;

	for (i = 0; i < 8; i++)
		fr[fl++] = (char)((unsigned long long)v >> (8 * i));
}

/* [verb][collen][keylen u16] then the verb's i64s, the collection, the key, the rest */
static void frame(int verb, const char *col, const char *k, int n64, long long a,
		long long b, const char *rest, size_t rl)
{
	fl = 0;
	fr[fl++] = (char)verb;
	fr[fl++] = (char)strlen(col);
	fr[fl++] = (char)strlen(k);
	fr[fl++] = 0;
	if (n64 > 0)
		w64(a);
	if (n64 > 1)
		w64(b);
	memcpy(fr + fl, col, strlen(col));
	fl += strlen(col);
	memcpy(fr + fl, k, strlen(k));
	fl += strlen(k);
	memcpy(fr + fl, rest, rl);
	fl += rl;
}

static int run(void)
{
	const char *colp = NULL, *keyp = NULL;
	size_t coll = 0, klen = 0;
	unsigned int park = 0;
	int rc;

	pc_jw_init(&out, obuf, sizeof obuf);
	emsg = NULL;
	flags = 0;
	called[0] = 0;
	rc = pc_verb_bin(fr, fl, &out, &flags, &park, &colp, &coll, &keyp, &klen, &emsg, NULL);
	return rc;
}

int main(void)
{
	static const char hc[] = { 2, 0, 4, 0, 0, 0, 'H', 'G', 'E', 'T', 1, 0, 0, 0, 'f' };
	static const char hc2[] = { 3, 0, 4, 0, 0, 0, 'H', 'G', 'E', 'T', 1, 0, 0, 0, 'f' };

	printf("verbbintest\n");
	fl = 0;
	CHK(run() == -1 && !strcmp(emsg, "empty request"), "an empty frame refused");
	memcpy(fr, "\001abc", 4);
	fl = 4;
	CHK(run() == 0 && out.len == 3 && !memcmp(obuf, "abc", 3), "PING echoes its bytes");
	fr[0] = 99;
	CHK(run() == -1 && emsg == pc_bin_unknown_verb, "an unknown verb: pc_bin_unknown_verb itself");
	frame(PC_VERB_GET, "c", "k", 0, 0, 0, "", 0);
	denied = 1;
	CHK(run() == -1 && !strcmp(emsg, PC_NOTREADY_MSG), "a node not READY refuses");
	denied = 0;
	fl = 3;
	CHK(run() == -1 && !strcmp(emsg, "short request"), "a frame under its header: short");
	frame(PC_VERB_SET, "c", "k", 1, 0, 0, "", 0);
	fl -= 3;
	CHK(run() == -1 && !strcmp(emsg, "short request"), "a frame under its lengths: short");
	frame(PC_VERB_GET, "c", "", 0, 0, 0, "", 0);
	CHK(run() == -1 && !strcmp(emsg, "missing or bad key"), "an empty key refused");
	frame(PC_VERB_SET, "c", "k", 1, PC_TTL_MAX + 1, 0, "v", 1);
	CHK(run() == -1 && !strcmp(emsg, PC_TTL_MSG), "a ttl past PC_TTL_MAX refused");
	have_col = 0;
	frame(PC_VERB_GET, "c", "k", 0, 0, 0, "", 0);
	CHK(run() == -1 && !strcmp(emsg, "no such collection"), "an unknown collection refused");
	have_col = 1;

	frame(PC_VERB_GET, "c", "key1", 0, 0, 0, "", 0);
	CHK(run() == 0 && !strcmp(called, "get") && !strcmp(key, "key1") && out.len == 8 &&
		obuf[0] == 1 && !memcmp(obuf + 5, "val", 3), "GET: [1][ttl u32][value]");
	rc_next = PC_OP_ABSENT;
	CHK(run() == 0 && out.len == 1 && obuf[0] == 0, "GET miss: [0]");
	rc_next = PC_OP_OK;
	frame(PC_VERB_SET, "c", "k", 1, 30, 0, "hello", 5);
	CHK(run() == 0 && !strcmp(called, "set") && arg_ttl == 30 && !strcmp(val, "hello"),
		"SET: the core gets the ttl and the value");
	frame(PC_VERB_SETNX, "c", "k", 1, 5, 0, "v", 1);
	CHK(run() == 0 && !strcmp(called, "setnx") && arg_ttl == 5, "SETNX routed");
	frame(PC_VERB_DEL, "c", "k", 0, 0, 0, "", 0);
	CHK(run() == 0 && !strcmp(called, "del") && out.len == 1 && obuf[0] == 1, "DEL: [1]");
	rc_next = PC_OP_ERR_FWD;
	CHK(run() == -1 && !strcmp(emsg, "forward failed"), "DEL not forwarded: its text");
	rc_next = PC_OP_OK;
	frame(PC_VERB_EXPIRE, "c", "k", 1, 9, 0, "", 0);
	CHK(run() == 0 && !strcmp(called, "expire") && arg_ttl == 9, "EXPIRE routed");
	frame(PC_VERB_ADD, "c", "k", 2, 3, 7, "", 0);
	CHK(run() == 0 && !strcmp(called, "addsub") && arg_by == 3 && arg_ttl == 7 &&
		out.len == 8 && obuf[0] == 42, "ADD: by and ttl, the value as i64");
	frame(PC_VERB_SUB, "c", "k", 2, 3, 0, "", 0);
	CHK(run() == 0 && arg_by == -3, "SUB negates by");
	frame(PC_VERB_SUB, "c", "k", 2, (long long)(-9223372036854775807LL - 1), 0, "", 0);
	CHK(run() == -1 && !strcmp(emsg, "sub: by out of range"), "SUB of LLONG_MIN refused");
	frame(PC_VERB_EXISTS, "c", "k", 0, 0, 0, "", 0);
	CHK(run() == 0 && !strcmp(called, "pres"), "EXISTS goes to presence");
	frame(PC_VERB_HCMD, "c", "hk", 0, 0, 0, hc, sizeof hc);
	CHK(run() == 0 && !strcmp(called, "hcmd") && !strcmp(key, "hk") && out.len > 0,
		"HCMD: the name and args around the key, the tree as the reply");
	frame(PC_VERB_HCMD, "c", "hk", 0, 0, 0, hc2, sizeof hc2);
	CHK(run() == -1 && !strcmp(emsg, "short request"), "HCMD with an arg missing: short");

	printf(fails ? "verbbintest: %d FAILED\n" : "verbbintest: all passed\n", fails);
	return fails != 0;
}

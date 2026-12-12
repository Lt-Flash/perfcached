/* upgatevtest.c - the native doors' upstream gate (upgatev.c): each binary verb and CMD method
 * classed and, on a write-through collection, turned into the Redis command it means (SET NX/EX,
 * PERSIST, INCRBY + EXPIRE, JSON.SET + EXPIRE, an H write as itself, one MSET + EXPIREs); the
 * held frame parked with its mark, the lost read armed, Redis's answers mapped, the refusals.
 * The write gate is stubbed; params are real ptrees (ptree.o). */
#include <ctype.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "store.h"
#include "ptree.h"
#include "upstream.h"
#include "proto.h"
#include "verbs.h"
#include "verbsint.h"
#include "hcmd.h"
#include "upgatev.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the verbs helpers, the H table, the connection, the write gate ------------- */
const char pc_wrongtype_msg[] = "WRONGTYPE Operation against a key holding the wrong kind of value";
const char *col_name_of(pcache_htable_t *ht) { (void)ht; return "c"; }
int m_is(const char *method, size_t mlen, const char *name)
{
	return strlen(name) == mlen && !memcmp(method, name, mlen);
}
int get_bytes(const struct pc_tv *v, int map, const char *key, const char **p, size_t *n,
		size_t cap)
{
	int k = pc_tv_get(v, map, key);

	if (k < 0 || v->n[k].type != 'b' || v->n[k].len > cap)
		return -1;
	*p = (const char *)v->n[k].p;
	*n = v->n[k].len;
	return 0;
}
long long br_i64(const char *p)
{
	unsigned long long v = 0;
	int i;

	for (i = 0; i < 8; i++)
		v |= (unsigned long long)(unsigned char)p[i] << (8 * i);
	return (long long)v;
}
unsigned int rd_u32(const unsigned char *p)
{
	return (unsigned int)p[0] | (unsigned int)p[1] << 8 |
		(unsigned int)p[2] << 16 | (unsigned int)p[3] << 24;
}

const struct hcmd_spec hcmds[] = {
	{ "HSET", "hset", 4, -1, 1 }, { "HGET", "hget", 3, 3, 0 },
};
int hcmd_find(const char *name, size_t n)
{
	int i;

	for (i = 0; i < 2; i++)
		if (strlen(hcmds[i].name) == n && !strncasecmp(hcmds[i].name, name, n))
			return i;
	return -1;
}
int hcmd_arity_ok(int ci, int argc)
{
	return argc >= hcmds[ci].min && (hcmds[ci].max < 0 || argc <= hcmds[ci].max);
}

static int trees;
void up_reply_tree(struct pc_tw *t, const struct pc_upg *g) { (void)t; (void)g; trees++; }

static int verdict = PC_UPV_NONE, parked, regates;
static unsigned long long park_mark, frame_mark = 21;
int pc_conn_upstream_frame_verdict(void) { return verdict; }
void pc_conn_upstream_park_frame(unsigned int req) { parked = (int)req; }
void pc_conn_upstream_park_frame_mark(unsigned long long m) { park_mark = m; }
unsigned long long pc_conn_upstream_frame_mark(void) { return frame_mark; }
void pc_conn_upstream_frame_regate(void) { regates++; }

static int through, lost_rc, spent, refused;
static unsigned long long armed = 0;
static char refused_what[24];
int pc_upstream_through(const char *col, size_t collen) { (void)col; (void)collen; return through; }
unsigned long long pc_upstream_rm_mark(const char *col, size_t collen)
{
	(void)col; (void)collen;
	return 13;
}
void pc_upstream_lost_arm(const char *col, size_t collen, unsigned long long end0)
{
	(void)col; (void)collen;
	armed = end0;
}
int pc_upstream_lost(pcache_htable_t *ht, const char *col, size_t collen,
		const char *const *keys, const size_t *kl, int n)
{
	(void)ht; (void)col; (void)collen; (void)keys; (void)kl; (void)n;
	return lost_rc;
}
void pc_upstream_lost_spent(void) { spent++; }
int pc_upstream_allowed(const char *col, size_t collen, const char *k, size_t kl)
{
	(void)col; (void)collen;
	return !(kl && k[0] == 'x');
}
void pc_upstream_wt_refused(const char *col, size_t collen, const char *what, size_t wl,
		const char *msg)
{
	(void)col; (void)collen; (void)msg;
	refused++;
	snprintf(refused_what, sizeof refused_what, "%.*s", (int)wl, what);
}
int pc_upstream_cmd_class(const char *c, size_t cl, char *const *argv,
		const size_t *argl, int nargs, int *del, int *all)
{
	(void)argv; (void)argl; (void)nargs;
	*del = 0;
	*all = 0;
	if (cl == 4 && !strncasecmp(c, "HSET", 4))
		return PC_UPC_MUTATE;
	if (cl == 4 && !strncasecmp(c, "HGET", 4))
		return PC_UPC_READ;
	return PC_UPC_NONE;
}

/* the write gate: what it was handed, and what it answers */
static int g_rc, g_calls, g_cls, g_del, g_nkeys, g_hasfw, g_done, g_wrongtype;
static long long g_ival;
static const char *g_rerr, *g_err;
static char fw1[128], fw2[96], fw_refuse_what[24];
static int fw_guess, fw_json, fw_n2, fw_nk, fw_refuse;

static void words(char *d, size_t dn, int n, const char *const *av, const size_t *al)
{
	size_t at = 0;
	int i;

	d[0] = 0;
	for (i = 0; i < n && at < dn; i++)
		at += (size_t)snprintf(d + at, dn - at, "%s%.*s", i ? " " : "", (int)al[i], av[i]);
}

int pc_upstream_gate_fw(pcache_htable_t *ht, const char *col, size_t collen,
		int cls, int del, const char *const *keys, const size_t *kl,
		int nkeys, int vd, struct pc_upg *g, const struct pc_upfw *fw)
{
	(void)ht; (void)col; (void)collen; (void)keys; (void)kl; (void)vd;
	g_calls++;
	g_cls = cls;
	g_del = del;
	g_nkeys = nkeys;
	g_hasfw = fw != NULL;
	fw1[0] = fw2[0] = fw_refuse_what[0] = 0;
	fw_refuse = 0;
	if (fw) {
		int i, nc = fw->n2 ? fw->n2 : (fw->argc2 ? 1 : 0);
		size_t at = 0;

		words(fw1, sizeof fw1, fw->argc, fw->argv, fw->argl);
		/* argv2 holds nc commands of argc2 words, shown apart by " | " */
		for (i = 0; i < nc && at < sizeof fw2; i++) {
			if (i)
				at += (size_t)snprintf(fw2 + at, sizeof fw2 - at, " | ");
			words(fw2 + at, sizeof fw2 - at, fw->argc2, fw->argv2 + i * fw->argc2,
				fw->argl2 + i * fw->argc2);
			at = strlen(fw2);
		}
		fw_guess = fw->guess;
		fw_json = fw->json;
		fw_n2 = fw->n2;
		fw_nk = fw->nk;
		fw_refuse = fw->refuse != NULL;
		if (fw->what)
			snprintf(fw_refuse_what, sizeof fw_refuse_what, "%.*s", (int)fw->whatlen,
				fw->what);
	}
	memset(g, 0, sizeof *g);
	g->req = 31;
	g->done = g_done;
	g->ival = g_ival;
	g->rerr = g_rerr;
	g->err = g_err;
	g->wrongtype = g_wrongtype;
	return g_rc;
}

/* ---- the harness ------------------------------------------------------- */
static char htd;
#define HT ((pcache_htable_t *)&htd)
static const char *em;
static struct up_ans ans;

static void le64(unsigned char *p, long long v)
{
	int i;

	for (i = 0; i < 8; i++)
		p[i] = (unsigned char)((unsigned long long)v >> (8 * i));
}

/* a verb's payload: [4 bytes][i64 a][i64 b] then the key, then the value */
static int bin(unsigned int verb, long long a, long long b, const char *key, const char *val)
{
	static unsigned char pl[256];
	size_t kl = strlen(key), vl = val ? strlen(val) : 0;

	memset(pl, 0, 20);
	le64(pl + 4, a);
	le64(pl + 12, b);
	memcpy(pl + 20, key, kl);
	if (vl)
		memcpy(pl + 20 + kl, val, vl);
	memset(&ans, 0, sizeof ans);
	em = NULL;
	return up_bin_gate(HT, verb, (const char *)pl, 20 + kl + vl, 20, kl, &em, &ans);
}

/* an HCMD payload: the key, then [argc u16][(len u32)(bytes)]... the name first */
static int bin_h(int argc, const char *const *args, size_t cut)
{
	static unsigned char pl[256];
	size_t o = 20 + 1;
	int i;

	memset(pl, 0, 20);
	pl[20] = 'k';
	pl[o++] = (unsigned char)argc;
	pl[o++] = 0;
	for (i = 0; i < argc; i++) {
		unsigned int l = (unsigned int)strlen(args[i]);

		pl[o++] = (unsigned char)l;
		pl[o++] = 0;
		pl[o++] = 0;
		pl[o++] = 0;
		memcpy(pl + o, args[i], l);
		o += l;
	}
	memset(&ans, 0, sizeof ans);
	em = NULL;
	return up_bin_gate(HT, PC_VERB_HCMD, (const char *)pl, o - cut, 20, 1, &em, &ans);
}

/* a CMD method's params, built as a ptree map and parsed back */
static struct pc_tv tv;
static unsigned char tbuf[1024];

static int cmd(const char *method, void (*build)(struct pc_tw *))
{
	struct pc_tw w;

	pc_tw_init(&w, tbuf, sizeof tbuf);
	pc_tw_map(&w);
	build(&w);
	pc_tw_end(&w);
	pc_tv_free(&tv);
	memset(&tv, 0, sizeof tv);
	if (pc_tv_parse(&tv, w.b, w.n) != 0)
		return -100;
	memset(&ans, 0, sizeof ans);
	em = NULL;
	return up_cmd_gate(HT, method, strlen(method), &tv, 0, &em, &ans);
}

static void p_key(struct pc_tw *w) { pc_tw_key(w, "key"); pc_tw_str(w, "k"); }
static void p_set(struct pc_tw *w)
{
	p_key(w);
	pc_tw_key(w, "value"); pc_tw_str(w, "v");
	pc_tw_key(w, "ttl"); pc_tw_i64(w, 5);
}
static void p_jset_path(struct pc_tw *w)
{
	p_key(w);
	pc_tw_key(w, "path"); pc_tw_str(w, "$.a");
	pc_tw_key(w, "val"); pc_tw_str(w, "1");
	pc_tw_key(w, "ttl"); pc_tw_i64(w, 9);
}
static void p_jset_nx(struct pc_tw *w)
{
	p_key(w);
	pc_tw_key(w, "val"); pc_tw_str(w, "1");
	pc_tw_key(w, "nx"); pc_tw_bool(w, 1);
}
static void p_jset_root(struct pc_tw *w)
{
	p_key(w);
	pc_tw_key(w, "val"); pc_tw_str(w, "1");
	pc_tw_key(w, "ttl"); pc_tw_i64(w, 0);
}
static void p_add(struct pc_tw *w) { p_key(w); }
static void p_sub(struct pc_tw *w)
{
	p_key(w);
	pc_tw_key(w, "by"); pc_tw_i64(w, 4);
	pc_tw_key(w, "ttl"); pc_tw_i64(w, 30);
}
static void p_expire0(struct pc_tw *w) { p_key(w); pc_tw_key(w, "ttl"); pc_tw_i64(w, 0); }
static void p_hcmd(struct pc_tw *w)
{
	p_key(w);
	pc_tw_key(w, "cmd"); pc_tw_str(w, "hset");
	pc_tw_key(w, "args");
	pc_tw_arr(w);
	pc_tw_str(w, "f");
	pc_tw_str(w, "v");
	pc_tw_end(w);
}
static void p_mget(struct pc_tw *w)
{
	pc_tw_key(w, "keys");
	pc_tw_arr(w);
	pc_tw_str(w, "a");
	pc_tw_str(w, "b");
	pc_tw_end(w);
}
static const char *ms_k2 = "b";
static void p_mset(struct pc_tw *w)
{
	pc_tw_key(w, "items");
	pc_tw_arr(w);
	pc_tw_map(w);
	pc_tw_key(w, "key"); pc_tw_str(w, "a");
	pc_tw_key(w, "value"); pc_tw_str(w, "1");
	pc_tw_end(w);
	pc_tw_map(w);
	pc_tw_key(w, "key"); pc_tw_str(w, ms_k2);
	pc_tw_key(w, "value"); pc_tw_str(w, "2");
	pc_tw_key(w, "ttl"); pc_tw_i64(w, 5);
	pc_tw_end(w);
	pc_tw_map(w);
	pc_tw_key(w, "value"); pc_tw_str(w, "nokey");
	pc_tw_end(w);
	pc_tw_end(w);
}
static void p_none(struct pc_tw *w) { (void)w; }

int main(void)
{
	/* A: a read on a read-through collection - parked with its mark, or the lost read armed */
	g_rc = PC_UPG_HELD;
	CHK(bin(PC_VERB_GET, 0, 0, "k", NULL) == PC_UPG_HELD && g_cls == PC_UPC_READ && !g_hasfw &&
		parked == 31 && park_mark == 13, "A: get held - the frame parked under 31, mark 13");
	g_rc = PC_UPG_PROCEED;
	CHK(bin(PC_VERB_EXISTS, 0, 0, "k", NULL) == PC_UPG_PROCEED && g_cls == PC_UPC_PROBE &&
		armed == 13, "A: exists proceeds - the lost read armed from now (13)");
	verdict = PC_UPV_OK;
	armed = 0;
	bin(PC_VERB_TTL, 0, 0, "k", NULL);
	CHK(armed == 21, "A: the re-run - armed from the parked frame's mark (21)");
	verdict = PC_UPV_ERROR;
	armed = 0;
	bin(PC_VERB_GET, 0, 0, "k", NULL);
	CHK(armed == 0, "A: after a failed fetch - not armed");
	verdict = PC_UPV_NONE;
	CHK(bin(PC_VERB_DEL, 0, 0, "k", NULL) == PC_UPG_PROCEED && g_cls == PC_UPC_MUTATE && g_del &&
		!g_hasfw, "A: del on a read-through collection - a deleting mutation, no forward");
	CHK(bin(PC_VERB_RLHIT, 0, 0, "k", NULL) == PC_UPG_PROCEED, "A: rlhit there - proceeds");

	/* B: the binary verbs on a write-through collection */
	through = 1;
	bin(PC_VERB_SET, 10, 0, "k", "v");
	CHK(!strcmp(fw1, "SET k v EX 10") && fw_guess == PC_UPFW_STRING && fw_nk == 1 &&
		g_cls == PC_UPC_PLAIN, "B: set ttl 10 - SET k v EX 10 (%s)", fw1);
	bin(PC_VERB_SETNX, 0, 0, "k", "v");
	CHK(!strcmp(fw1, "SET k v NX") && g_cls == PC_UPC_MUTATE, "B: setnx - SET k v NX");
	bin(PC_VERB_SETXX, -1, 0, "k", "v");
	CHK(!strcmp(fw1, "SET k v XX"), "B: setxx, no ttl - SET k v XX");
	bin(PC_VERB_DEL, 0, 0, "k", NULL);
	CHK(!strcmp(fw1, "DEL k") && fw_guess == PC_UPFW_GONE, "B: del - DEL k, read back as gone");
	bin(PC_VERB_EXPIRE, 0, 0, "k", NULL);
	CHK(!strcmp(fw1, "PERSIST k"), "B: expire 0 - PERSIST k");
	bin(PC_VERB_EXPIRE, 60, 0, "k", NULL);
	CHK(!strcmp(fw1, "EXPIRE k 60"), "B: expire 60 - EXPIRE k 60");
	bin(PC_VERB_ADD, 5, -1, "k", NULL);
	CHK(!strcmp(fw1, "INCRBY k 5") && !fw2[0], "B: add 5, ttl kept - INCRBY k 5 alone");
	bin(PC_VERB_SUB, 3, 0, "k", NULL);
	CHK(!strcmp(fw1, "DECRBY k 3") && !strcmp(fw2, "PERSIST k"), "B: sub 3, ttl 0 - then PERSIST");
	bin(PC_VERB_ADD, 1, 7, "k", NULL);
	CHK(!strcmp(fw2, "EXPIRE k 7"), "B: add, ttl 7 - then EXPIRE k 7 (%s)", fw2);
	CHK(bin(PC_VERB_RLHIT, 0, 0, "k", NULL) == PC_UPG_ANSWERED && em &&
		strstr(em, "does not forward this verb") && !strcmp(refused_what, "bin:rlhit"),
		"B: rlhit - refused, never guessed at");

	/* C: the write gate's answers mapped */
	g_rc = PC_UPG_ANSWERED;
	g_done = 1;
	g_ival = 6;
	CHK(bin(PC_VERB_ADD, 1, -1, "k", NULL) == UPG_REPLY && ans.ival == 6,
		"C: Redis applied it - UPG_REPLY with its number");
	g_rerr = "ERR value is not an integer";
	CHK(bin(PC_VERB_ADD, 1, -1, "k", NULL) == PC_UPG_ANSWERED && em == g_rerr,
		"C: Redis refused - its text");
	g_rerr = NULL;
	g_done = 0;
	g_wrongtype = 1;
	CHK(bin(PC_VERB_GET, 0, 0, "k", NULL) == PC_UPG_ANSWERED && em == pc_wrongtype_msg,
		"C: wrong type - the WRONGTYPE text");
	g_wrongtype = 0;
	g_err = "queue full";
	CHK(bin(PC_VERB_SET, 0, 0, "k", "v") == PC_UPG_ANSWERED && !strcmp(em, "queue full"),
		"C: the gate's own error");
	g_err = NULL;

	/* D: an H write as itself; a read classed; a malformed frame left to the codec */
	{
		static const char *const hs[3] = { "HSET", "f", "v" };
		static const char *const hg[2] = { "HGET", "f" };
		static const char *const hb[2] = { "HSET", "f" };

		g_done = 1;
		CHK(bin_h(3, hs, 0) == UPG_TREE && !strcmp(fw1, "HSET k f v") &&
			fw_guess == PC_UPFW_HASH && trees == 1 && ans.want_tree,
			"D: HSET f v - forwarded as HSET k f v, Redis's reply as the tree");
		g_done = 0;
		g_rc = PC_UPG_PROCEED;
		g_calls = 0;
		CHK(bin_h(3, hs, 1) == PC_UPG_PROCEED && g_calls == 0,
			"D: an argument cut short - proceeds, the codec refuses it");
		CHK(bin_h(2, hb, 0) == PC_UPG_PROCEED && g_calls == 0,
			"D: HSET with too few arguments - the handler refuses it");
		CHK(bin_h(2, hg, 0) == PC_UPG_PROCEED && g_calls == 1 && g_cls == PC_UPC_READ && !g_hasfw,
			"D: HGET - a read, gated without a forward");
	}

	/* E: the CMD methods on a write-through collection */
	CHK(cmd("get", p_key) == PC_UPG_PROCEED && g_cls == PC_UPC_READ && !g_hasfw, "E: get - a read");
	cmd("set", p_set);
	CHK(!strcmp(fw1, "SET k v EX 5") && g_cls == PC_UPC_PLAIN, "E: set ttl 5 - SET k v EX 5");
	cmd("jset", p_jset_path);
	CHK(!strcmp(fw1, "JSON.SET k $.a 1") && !strcmp(fw2, "EXPIRE k 9") && fw_json &&
		fw_guess == PC_UPFW_JSON && g_cls == PC_UPC_MUTATE,
		"E: jset at $.a, ttl 9 - JSON.SET then EXPIRE, a mutation (%s / %s)", fw1, fw2);
	cmd("jset", p_jset_nx);
	CHK(!strcmp(fw1, "JSON.SET k $ 1 NX") && !fw2[0] && g_cls == PC_UPC_MUTATE,
		"E: jset nx, no path - at the root with NX");
	cmd("jset", p_jset_root);
	CHK(!strcmp(fw1, "JSON.SET k $ 1") && !strcmp(fw2, "PERSIST k") && g_cls == PC_UPC_PLAIN,
		"E: jset at the root, ttl 0 - plain, then PERSIST");
	cmd("jdel", p_key);
	CHK(!strcmp(fw1, "JSON.DEL k $") && g_del, "E: jdel - JSON.DEL k $");
	cmd("add", p_add);
	CHK(!strcmp(fw1, "INCRBY k 1") && !strcmp(fw2, "PERSIST k"),
		"E: add with the defaults (by 1, ttl 0) - INCRBY k 1, PERSIST");
	cmd("sub", p_sub);
	CHK(!strcmp(fw1, "DECRBY k 4") && !strcmp(fw2, "EXPIRE k 30"), "E: sub by 4 ttl 30");
	cmd("expire", p_expire0);
	CHK(!strcmp(fw1, "PERSIST k"), "E: expire 0 - PERSIST");
	cmd("setifeq", p_set);
	CHK(fw_refuse && !strcmp(fw_refuse_what, "cmd:setifeq"),
		"E: setifeq - refused by the spec, named cmd:setifeq");
	g_done = 1;
	g_rc = PC_UPG_ANSWERED;
	CHK(cmd("hcmd", p_hcmd) == UPG_TREE && !strcmp(fw1, "HSET k f v"),
		"E: hcmd hset f v - HSET k f v, the tree");
	g_done = 0;
	g_rc = PC_UPG_PROCEED;
	CHK(cmd("rlhit", p_key) == PC_UPG_ANSWERED && !strcmp(refused_what, "cmd:rlhit"),
		"E: rlhit - refused");
	CHK(cmd("set", p_none) == PC_UPG_PROCEED, "E: no key - left to the method");
	CHK(cmd("lpush", p_key) == PC_UPG_PROCEED, "E: an unknown method - proceeds");
	CHK(cmd("mget", p_mget) == PC_UPG_PROCEED && g_nkeys == 2 && g_cls == PC_UPC_READ,
		"E: mget a b - a read of two keys");
	cmd("mset", p_mset);
	CHK(!strcmp(fw1, "MSET a 1 b 2") && fw_n2 == 1 && !strcmp(fw2, "EXPIRE b 5") && fw_nk == 2 &&
		ans.stored == 2 && ans.dropped == 1,
		"E: mset - one MSET, an EXPIRE for the item with a ttl, the keyless item dropped (%s / %s)",
		fw1, fw2);
	ms_k2 = "xb";
	g_calls = 0;
	CHK(cmd("mset", p_mset) == PC_UPG_ANSWERED && strstr(em, "mixes keys") && g_calls == 0,
		"E: mset inside and outside the prefixes - refused");
	through = 0;
	CHK(cmd("mset", p_mset) == PC_UPG_PROCEED && g_calls == 1 && g_cls == PC_UPC_PLAIN &&
		!g_hasfw, "E: mset on a read-through collection - gated plain, no forward");
	CHK(cmd("rlhit", p_key) == PC_UPG_PROCEED, "E: rlhit there - proceeds");

	/* F: a native get that missed - gated again twice at most */
	{
		str k = { "k", 1 };
		int tries = 0;

		CHK(up_get_lost(HT, &k, &tries) == 0 && tries == 0, "F: not lost - 0");
		lost_rc = 1;
		CHK(up_get_lost(HT, &k, &tries) == 1 && up_get_lost(HT, &k, &tries) == 1 &&
			tries == 2 && regates == 2, "F: lost - re-gated, twice");
		CHK(up_get_lost(HT, &k, &tries) == 0 && spent == 1, "F: a third time - spent, answered");
	}

	pc_tv_free(&tv);
	printf("%s\n", fails ? "upgatevtest: FAILED" : "upgatevtest: passed");
	return fails != 0;
}

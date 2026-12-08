/* uprtgatetest.c - the read gate (uprtgate.c): pc_upstream_cmd_class over up_cmds (SET and JSON.SET
 * refined by their options), gate_rt's route per key state (local, owned, copy, markers, unknown,
 * a delete's ownership check, a re-run's verdict), the RESP gate's forward spec and answers, and
 * the lost-read check with PERFCACHED_TEST_LOST_OFF (in a child).  The tables are stubbed. */
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "json.h"
#include "upstream.h"
#include "upstreamint.h"
#include "upstate.h"
#include "uprtgate.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the keys' states -------------------------------------------------- */
struct kst {
	const char *k;
	int local;                         /* in the collection itself */
	int sh;                            /* the shadow peek's rc */
	unsigned char fl, mark;
	int nofall, bare_t;
	char nfmark;
};
static const struct kst keys_tab[] = {
	{ "loc", 1, -1, 0, 0, 0, 0, 0 },
	{ "new", 0, -1, 0, 0, 0, 0, 0 },
	{ "cpy", 0, 0, 0, 0, 0, 0, 0 },
	{ "abs", 0, 0, PCACHE_F_UPMARK, PCACHE_UPMARK_ABSENT, 0, 0, 0 },
	{ "wty", 0, 0, PCACHE_F_UPMARK, PCACHE_UPMARK_WRONGTYPE, 0, 0, 0 },
	{ "big", 0, 0, PCACHE_F_UPMARK, PCACHE_UPMARK_TOOBIG, 0, 0, 0 },
	{ "pre", 0, 0, PCACHE_F_UPMARK, PCACHE_UPMARK_PRESENT, 0, 0, 0 },
	{ "own", 0, -1, 0, 0, 1, 0, '1' },
	{ "bar", 0, -1, 0, 0, 1, 1, 't' },
	{ "ldl", 1, -1, 0, 0, 0, 0, 0 },
	{ "lda", 1, 0, PCACHE_F_UPMARK, PCACHE_UPMARK_ABSENT, 0, 0, 0 },
	{ "ldp", 1, 0, 0, 0, 0, 0, 0 },
	{ "tmk", 0, -1, 0, 0, 0, 0, 't' },
	{ "gmk", 0, -1, 0, 0, 0, 0, 'g' },
};

static const struct kst *kfind(const char *k, size_t kl)
{
	size_t i;

	for (i = 0; i < sizeof keys_tab / sizeof keys_tab[0]; i++)
		if (strlen(keys_tab[i].k) == kl && !memcmp(keys_tab[i].k, k, kl))
			return &keys_tab[i];
	return NULL;
}

/* ---- upstream.c's state and the stubs ---------------------------------- */
struct up_col up_cols[UP_MAX_COLS];
static struct up_col *uc = &up_cols[0];
int ncols;
unsigned int next_id = 1;
const char pc_wrongtype_msg[] = "WRONGTYPE Operation against a key holding the wrong kind of value";

int compat_log_level = L_NOTICE;
void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)level; (void)tag; (void)fmt;
}

struct up_col *col_of(const char *col, size_t collen)
{
	return collen == 1 && col[0] == 'c' ? uc : NULL;
}

int allowed(const struct up_col *c, const char *k, size_t kl)
{
	(void)c;
	return !(kl && k[0] == 'x');
}

int through_elsewhere(pcache_htable_t *ht, const char *col, size_t collen,
		const char *key, size_t kl)
{
	(void)ht; (void)col; (void)collen;
	return kl == 3 && !memcmp(key, "far", 3);
}

int deletes_key(const char *c, size_t cl)
{
	return name_is(c, cl, "DEL") || name_is(c, cl, "UNLINK") ||
		name_is(c, cl, "DELEX") || name_is(c, cl, "HDEL") ||
		name_is(c, cl, "JSON.DEL") || name_is(c, cl, "EXPIRE") ||
		name_is(c, cl, "PEXPIRE") || name_is(c, cl, "EXPIREAT") ||
		name_is(c, cl, "PEXPIREAT");
}

int pcache_ht_probe_main(pcache_htable_t *ht, const str *key, unsigned char *rflags)
{
	const struct kst *s = kfind(key->s, (size_t)key->len);

	(void)ht; (void)rflags;
	return s && s->local ? 0 : -1;
}

int pcache_ht_shadow_peek(pcache_htable_t *ht, const str *key,
		unsigned char *rflags, unsigned char *mark, unsigned int *exp)
{
	const struct kst *s = kfind(key->s, (size_t)key->len);

	(void)ht;
	if (!s || s->sh)
		return -1;
	*rflags = s->fl;
	*mark = s->mark;
	*exp = 0;
	return 0;
}

int nofall_has(struct up_col *c, const str *k)
{
	const struct kst *s = kfind(k->s, (size_t)k->len);

	(void)c;
	return s && s->nofall;
}
int nofall_bare_t(struct up_col *c, const str *k)
{
	const struct kst *s = kfind(k->s, (size_t)k->len);

	(void)c;
	return s && s->bare_t;
}
int nofall_mark(struct up_col *c, const str *k)
{
	const struct kst *s = kfind(k->s, (size_t)k->len);

	(void)c;
	return s ? s->nfmark : 0;
}
static int nf_puts;
int nofall_put(struct up_col *c, const str *k, unsigned int exp)
{
	(void)c; (void)k; (void)exp;
	nf_puts++;
	return 0;
}
void bare_test_gap(void) {}
static int promote_rc, relay_promote_rc, promotes;
int promote(struct up_col *c, pcache_htable_t *ht, const str *k)
{
	(void)c; (void)ht; (void)k;
	promotes++;
	return promote_rc;
}
int relay_promote(struct up_col *c, pcache_htable_t *ht, const str *k)
{
	(void)c; (void)ht; (void)k;
	return relay_promote_rc;
}
const struct pcache_relay *relay_of(const str *k) { (void)k; return NULL; }
static int drops;
void relay_drop(void) { drops++; }
int pc_worker_id(void) { return 2; }

static int joins, join_own, join_full, join_req;
int join_key(struct up_col *c, const char *k, size_t kl,
		struct up_req *r, int own, int own_worker, int full)
{
	(void)c; (void)k; (void)kl; (void)own_worker;
	joins++;
	join_own = own;
	join_full = full;
	join_req = r != NULL;
	if (r)
		r->left++;
	return 0;
}

static int refusals;
void wt_refused_note(struct up_col *c, const char *what, size_t wl, const char *msg)
{
	(void)c; (void)what; (void)wl; (void)msg;
	refusals++;
}

/* the connection's side */
static int verdict, hold_req, set_mark_n;
static unsigned long long set_mark_v, conn_mark = 77;
int pc_conn_upstream_verdict(void *conn) { (void)conn; return verdict; }
void pc_conn_upstream_hold(void *conn, unsigned int req) { (void)conn; hold_req = (int)req; }
void pc_conn_upstream_set_mark(void *conn, unsigned long long m)
{
	(void)conn;
	set_mark_n++;
	set_mark_v = m;
}
unsigned long long pc_conn_upstream_mark(void *conn) { (void)conn; return conn_mark; }

/* the write gate, as the RESP gate hands it on */
static int gate_rc, gate_calls, fw_calls;
static char fw_cmd[96], fw_cmd2[64];
static int fw_nk, fw_kidx1, fw_guess, fw_json, gate_nkeys;
static const char *gate_err;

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
	(void)ht; (void)col; (void)collen; (void)cls; (void)del; (void)keys; (void)kl; (void)vd;
	fw_calls++;
	memset(g, 0, sizeof *g);
	gate_nkeys = nkeys;
	words(fw_cmd, sizeof fw_cmd, fw->argc, fw->argv, fw->argl);
	words(fw_cmd2, sizeof fw_cmd2, fw->argc2, fw->argv2, fw->argl2);
	fw_nk = fw->nk;
	fw_kidx1 = fw->nk ? fw->kidx[fw->nk - 1] : -1;
	fw_guess = fw->guess;
	fw_json = fw->json;
	g->req = 55;
	g->err = gate_err;
	return gate_rc;
}

int pc_upstream_gate(pcache_htable_t *ht, const char *col, size_t collen,
		int cls, int del, const char *const *keys, const size_t *kl,
		int nkeys, int vd, struct pc_upg *g)
{
	(void)ht; (void)col; (void)collen; (void)cls; (void)del; (void)keys; (void)kl; (void)vd;
	gate_calls++;
	memset(g, 0, sizeof *g);
	gate_nkeys = nkeys;
	g->req = 66;
	g->err = gate_err;
	return gate_rc;
}

void pc_jw_raw_slow(struct pc_jw *w, const char *s, size_t n)
{
	(void)s; (void)n;
	w->overflow = 1;
}

/* ---- the harness ------------------------------------------------------- */
static char ht_dummy;
#define HT ((pcache_htable_t *)&ht_dummy)
static char obuf[512];
static struct pc_jw out;

static void out_reset(void)
{
	memset(&out, 0, sizeof out);
	out.buf = obuf;
	out.cap = sizeof obuf - 1;
}

static const char *out_str(void)
{
	obuf[out.len] = 0;
	return obuf;
}

static int cls_of(const char *line, int *del, int *all)
{
	static char buf[128];
	char *av[8];
	size_t al[8];
	int n = 0;
	char *w;

	snprintf(buf, sizeof buf, "%s", line);
	for (w = strtok(buf, " "); w && n < 8; w = strtok(NULL, " ")) {
		av[n] = w;
		al[n++] = strlen(w);
	}
	return pc_upstream_cmd_class(av[0], al[0], av, al, n, del, all);
}

static int rt(int cls, int del, const char *k, int vd, struct pc_upg *g)
{
	const char *keys[1] = { k };
	size_t kl[1] = { strlen(k) };

	return gate_rt(HT, "c", 1, cls, del, keys, kl, 1, vd, g);
}

/* the RESP gate over a command line */
static int resp(const char *line)
{
	static char buf[160];
	char *av[10];
	size_t al[10];
	int n = 0;
	char *w;

	snprintf(buf, sizeof buf, "%s", line);
	for (w = strtok(buf, " "); w && n < 10; w = strtok(NULL, " ")) {
		av[n] = w;
		al[n++] = strlen(w);
	}
	out_reset();
	return pc_upstream_resp_gate(HT, "c", 1, av, al, n, &out, &ht_dummy);
}

static int resp_lost(const char *line)
{
	static char buf[64];
	char *av[6];
	size_t al[6];
	int n = 0;
	char *w;

	snprintf(buf, sizeof buf, "%s", line);
	for (w = strtok(buf, " "); w && n < 6; w = strtok(NULL, " ")) {
		av[n] = w;
		al[n++] = strlen(w);
	}
	return pc_upstream_resp_lost(HT, "c", 1, av, al, n);
}

int main(void)
{
	struct pc_upg g;
	int del, all;

	memcpy(uc->name, "c", 2);
	uc->nlen = 1;
	pthread_mutex_init(&uc->mx, NULL);

	/* G: PERFCACHED_TEST_LOST_OFF, read once per process - in a child forked before any read */
	{
		pid_t pid;
		int st = 0;

		fflush(stdout);
		pid = fork();
		if (pid == 0) {
			const char *ks[1] = { "new" };
			size_t kl[1] = { 3 };

			setenv("PERFCACHED_TEST_LOST_OFF", "1", 1);
			ncols = 1;
			uc->rm_begin = 1;
			pc_upstream_lost_arm("c", 1, 0);
			_exit(pc_upstream_lost(HT, "c", 1, ks, kl, 1) == 0 ? 0 : 1);
		}
		CHK(pid > 0 && waitpid(pid, &st, 0) == pid && WIFEXITED(st) && WEXITSTATUS(st) == 0,
			"G: PERFCACHED_TEST_LOST_OFF - a lost key answers what it read");
	}

	/* A: the classes */
	CHK(cls_of("get k", &del, &all) == UPC_READ && !del && !all, "A: get - a read, one key");
	CHK(cls_of("MGET a b", &del, &all) == UPC_READ && all, "A: MGET - a read, every argument");
	CHK(cls_of("EXISTS a b", &del, &all) == UPC_PROBE && all, "A: EXISTS - a probe");
	CHK(cls_of("SET k v EX 10", &del, &all) == UPC_PLAIN, "A: SET with EX - plain");
	CHK(cls_of("SET k v nx", &del, &all) == UPC_MUTATE && cls_of("SET k v GET", &del, &all) ==
		UPC_MUTATE && cls_of("SET k v KEEPTTL", &del, &all) == UPC_MUTATE &&
		cls_of("SET k v IFEQ x", &del, &all) == UPC_MUTATE,
		"A: SET with NX, GET, KEEPTTL or IFEQ - a mutation");
	CHK(cls_of("JSON.SET k $ 1", &del, &all) == UPC_PLAIN &&
		cls_of("JSON.SET k . 1", &del, &all) == UPC_PLAIN &&
		cls_of("JSON.SET k $.a 1", &del, &all) == UPC_MUTATE &&
		cls_of("JSON.SET k $ 1 XX", &del, &all) == UPC_MUTATE,
		"A: JSON.SET at the root plain; a path or XX a mutation");
	CHK(cls_of("DEL a b", &del, &all) == UPC_MUTATE && del && all &&
		cls_of("EXPIRE k 5", &del, &all) == UPC_MUTATE && del && !all &&
		cls_of("HDEL k f", &del, &all) == UPC_MUTATE && del,
		"A: DEL, EXPIRE, HDEL - mutations that delete or re-arm");
	CHK(cls_of("INCR k", &del, &all) == UPC_MUTATE && !del, "A: INCR - a mutation");
	CHK(cls_of("LPUSH k v", &del, &all) == UPC_NONE && cls_of("EVAL x 0", &del, &all) == UPC_NONE,
		"A: commands not in the table - none");
	CHK(pc_upstream_cmd_class("SET", 3, NULL, NULL, 0, &del, &all) == UPC_PLAIN,
		"A: SET with no argv (an hcmd) - the table's class");

	/* B: gate_rt per key state */
	CHK(rt(UPC_READ, 0, "new", PC_UPV_NONE, &g) == PC_UPG_PROCEED, "B: ncols 0 - proceed");
	ncols = 1;
	CHK(rt(UPC_NONE, 0, "new", PC_UPV_NONE, &g) == PC_UPG_PROCEED, "B: class none - proceed");
	uc->refuse = 1;
	memcpy(uc->refuse_msg, "refused here", 13);
	CHK(rt(UPC_PLAIN, 0, "new", PC_UPV_NONE, &g) == PC_UPG_ANSWERED &&
		g.err == uc->refuse_msg && uc->writes_refused == 1 &&
		rt(UPC_READ, 0, "new", PC_UPV_NONE, &g) == PC_UPG_HELD,
		"B: refuse - a write answered with its message, a read still fetched");
	uc->refuse = 0;
	joins = 0;
	CHK(rt(UPC_READ, 0, "loc", PC_UPV_NONE, &g) == PC_UPG_PROCEED &&
		rt(UPC_READ, 0, "xk", PC_UPV_NONE, &g) == PC_UPG_PROCEED &&
		rt(UPC_READ, 0, "far", PC_UPV_NONE, &g) == PC_UPG_PROCEED && joins == 0,
		"B: a local key, one outside the prefixes, another node's - proceed");
	CHK(rt(UPC_READ, 0, "new", PC_UPV_NONE, &g) == PC_UPG_HELD && joins == 1 && join_full &&
		!join_own && join_req && g.req && uc->held == 2, "B: unknown - fetched, held (id %u)", g.req);
	CHK(rt(UPC_PROBE, 0, "new", PC_UPV_NONE, &g) == PC_UPG_HELD && !join_full,
		"B: a probe of an unknown key - fetched without the value");
	CHK(rt(UPC_READ, 0, "own", PC_UPV_NONE, &g) == PC_UPG_PROCEED && uc->nofall_hits == 1,
		"B: the fleet's own - no fall-through");
	CHK(rt(UPC_READ, 0, "bar", PC_UPV_NONE, &g) == PC_UPG_HELD,
		"B: a bare t mark - not the fleet's, fetched");
	CHK(rt(UPC_READ, 0, "cpy", PC_UPV_NONE, &g) == PC_UPG_PROCEED && uc->shadow_hits == 1,
		"B: a fetched copy - read from it");
	nf_puts = 0;
	CHK(rt(UPC_PLAIN, 0, "cpy", PC_UPV_NONE, &g) == PC_UPG_PROCEED && nf_puts == 1,
		"B: a plain write over a copy - owned");
	CHK(rt(UPC_MUTATE, 0, "cpy", PC_UPV_NONE, &g) == PC_UPG_PROCEED && promotes == 1,
		"B: a mutation of a copy - taken over first");
	promote_rc = -1;
	CHK(rt(UPC_MUTATE, 0, "cpy", PC_UPV_NONE, &g) == PC_UPG_ANSWERED && strstr(g.err, "take the"),
		"B: the take-over failed - answered");
	promote_rc = 0;
	CHK(rt(UPC_READ, 0, "abs", PC_UPV_NONE, &g) == PC_UPG_PROCEED && uc->neg_hits == 1,
		"B: an absent marker - a negative hit");
	CHK(rt(UPC_READ, 0, "wty", PC_UPV_NONE, &g) == PC_UPG_ANSWERED && g.wrongtype,
		"B: a wrong-type marker - WRONGTYPE");
	CHK(rt(UPC_READ, 0, "big", PC_UPV_NONE, &g) == PC_UPG_ANSWERED && strstr(g.err, "larger"),
		"B: a too-big marker - answered");
	nf_puts = 0;
	CHK(rt(UPC_PLAIN, 0, "wty", PC_UPV_NONE, &g) == PC_UPG_PROCEED && nf_puts == 1,
		"B: a plain write over a marker - owned");
	CHK(rt(UPC_PROBE, 0, "pre", PC_UPV_NONE, &g) == PC_UPG_PROCEED && uc->present_hits == 1,
		"B: a present marker answers a probe");
	CHK(rt(UPC_READ, 0, "pre", PC_UPV_NONE, &g) == PC_UPG_HELD, "B: ...a read fetches the value");
	uc->on_error = PC_UP_ON_ERROR_ERROR;
	CHK(rt(UPC_READ, 0, "pre", PC_UPV_ERROR, &g) == PC_UPG_ANSWERED && strstr(g.err, "fetch failed"),
		"B: its fetch failed, on_error error - answered");
	uc->on_error = PC_UP_ON_ERROR_ERROR + 1;
	CHK(rt(UPC_READ, 0, "pre", PC_UPV_ERROR, &g) == PC_UPG_PROCEED &&
		rt(UPC_MUTATE, 0, "pre", PC_UPV_ERROR, &g) == PC_UPG_ANSWERED,
		"B: another on_error - a read proceeds, a mutation never runs on a guess");
	CHK(rt(UPC_READ, 0, "new", PC_UPV_OK, &g) == PC_UPG_PROCEED,
		"B: the re-run, still unknown - not fetched again");
	relay_promote_rc = -1;
	CHK(rt(UPC_MUTATE, 0, "new", PC_UPV_OK, &g) == PC_UPG_ANSWERED && strstr(g.err, "no room"),
		"B: a mutation's fetched value with no room - answered");
	relay_promote_rc = 0;
	{
		unsigned long long oc = uc->own_checks;

		joins = 0;
		CHK(rt(UPC_PLAIN, 0, "new", PC_UPV_NONE, &g) == PC_UPG_PROCEED && joins == 1 &&
			join_own && !join_req && uc->own_checks == oc + 1,
			"B: a plain write of an unknown key - runs, its ownership checked behind it");
		uc->own_bg = 4096;
		nf_puts = 0;
		CHK(rt(UPC_PLAIN, 0, "new", PC_UPV_NONE, &g) == PC_UPG_PROCEED && joins == 1 &&
			nf_puts == 1, "B: 4096 checks in flight - owned at once");
		uc->own_bg = 0;
	}
	CHK(rt(UPC_MUTATE, 1, "ldl", PC_UPV_NONE, &g) == PC_UPG_HELD && join_own,
		"B: deleting a local key never decided - its ownership asked first");
	CHK(rt(UPC_MUTATE, 1, "lda", PC_UPV_NONE, &g) == PC_UPG_PROCEED,
		"B: ...one known absent upstream - deleted at once");
	nf_puts = 0;
	CHK(rt(UPC_MUTATE, 1, "ldp", PC_UPV_NONE, &g) == PC_UPG_PROCEED && nf_puts == 1,
		"B: ...one known present - owned, deleted");
	uc->on_error = PC_UP_ON_ERROR_ERROR;
	CHK(rt(UPC_MUTATE, 1, "ldl", PC_UPV_ERROR, &g) == PC_UPG_ANSWERED &&
		strstr(g.err, "ownership check"), "B: the ownership check failed - not deleted");

	/* C: the answers on the RESP door */
	out_reset();
	memset(&g, 0, sizeof g);
	g.done = 1;
	g.raw = ":1\r\n";
	g.rawlen = 4;
	resp_answer(&out, &g);
	CHK(!strcmp(out_str(), ":1\r\n"), "C: Redis's reply as it came");
	out_reset();
	memset(&g, 0, sizeof g);
	g.wrongtype = 1;
	resp_answer(&out, &g);
	CHK(!strncmp(out_str(), "-WRONGTYPE Operation", 20), "C: WRONGTYPE");
	out_reset();
	g.wrongtype = 0;
	g.err = "boom";
	resp_answer(&out, &g);
	CHK(!strcmp(out_str(), "-ERR boom\r\n"), "C: an error - -ERR and its text");

	/* D: the RESP gate on a through collection: the forward spec */
	uc->through = 1;
	CHK(resp("EVAL x 0") == PC_UPG_ANSWERED && refusals == 1 &&
		!strcmp(out_str(), "-ERR upstream_writes = through: EVAL is not forwarded - it "
		"writes perfcached only\r\n"), "D: EVAL - refused, perfcached's own write");
	CHK(resp("PING x") == PC_UPG_PROCEED && fw_calls == 0, "D: another unclassed - proceeds");
	gate_rc = PC_UPG_HELD;
	CHK(resp("SET k v") == PC_UPG_HELD && hold_req == 55 && !strcmp(fw_cmd, "SET k v") &&
		fw_nk == 1 && fw_kidx1 == 1 && fw_guess == PC_UPFW_STRING && !fw_json,
		"D: SET k v - forwarded, key 1, read back by GET, held");
	resp("DEL a b c");
	CHK(fw_nk == 3 && fw_kidx1 == 3 && gate_nkeys == 3 && fw_guess == PC_UPFW_GONE,
		"D: DEL a b c - three keys, read back as gone");
	resp("HSET k f v");
	CHK(fw_guess == PC_UPFW_HASH && fw_nk == 1, "D: HSET - HGETALL");
	resp("JSON.SET k $ 1 EX 10");
	CHK(!strcmp(fw_cmd, "JSON.SET k $ 1") && !strcmp(fw_cmd2, "EXPIRE k 10") && fw_json &&
		fw_guess == PC_UPFW_JSON, "D: JSON.SET ... EX 10 - the document, then EXPIRE (%s / %s)",
		fw_cmd, fw_cmd2);
	CHK(resp("JSON.SET k $ 1 EX 1x") == PC_UPG_ANSWERED &&
		!strcmp(out_str(), "-ERR invalid expire time in 'json.set' command\r\n"),
		"D: a bad EX - the door's own error, not forwarded");
	gate_rc = PC_UPG_ANSWERED;
	gate_err = "queue full";
	CHK(resp("SET k v") == PC_UPG_ANSWERED && !strcmp(out_str(), "-ERR queue full\r\n"),
		"D: the write gate answers - its error written");
	gate_err = NULL;

	/* E: the RESP gate on a read-through collection; the lost read armed */
	uc->through = 0;
	uc->rm_end = 9;
	gate_rc = PC_UPG_HELD;
	CHK(resp("GET k") == PC_UPG_HELD && hold_req == 66 && set_mark_n == 1 && set_mark_v == 9,
		"E: a read held - the removals' mark (9) kept on the connection");
	CHK(resp("LPUSH k v") == PC_UPG_PROCEED && gate_calls == 1, "E: unclassed - proceeds");
	gate_rc = PC_UPG_PROCEED;
	uc->rm_begin = 9;
	resp("GET new");
	CHK(resp_lost("GET new") == 0, "E: proceeded, nothing removed meanwhile - not lost");
	resp("GET new");
	uc->rm_begin = 10;
	CHK(resp_lost("GET new") == 1 && uc->read_lost == 1, "E: a removal overlapped and the key "
		"is unknown now - lost");
	pc_upstream_lost_spent();
	CHK(uc->read_lost_spent == 1, "E: spent - counted once");
	pc_upstream_lost_spent();
	CHK(uc->read_lost_spent == 1, "E: spent again - nothing pending");
	CHK(resp_lost("GET new") == 0, "E: taken once - not armed any more");
	verdict = PC_UPV_OK;
	conn_mark = 10;
	resp("GET new");
	CHK(resp_lost("GET new") == 0, "E: the re-run armed from the parked mark (10) - not lost");
	verdict = PC_UPV_ERROR;
	uc->rm_begin = 11;
	resp("GET new");
	CHK(resp_lost("GET new") == 0, "E: after a failed fetch - never armed");
	verdict = PC_UPV_NONE;

	/* F: lost_keys - known here in any form, or lost */
	{
		const char *ks[3] = { "loc", "gmk", "tmk" };
		size_t kl[3] = { 3, 3, 3 };

		CHK(pc_upstream_rm_mark("c", 1) == 9 && pc_upstream_rm_mark("d", 1) == 0,
			"F: rm_mark - the collection's removals done");
		pc_upstream_lost_arm("c", 1, 0);
		CHK(pc_upstream_lost(HT, "c", 1, ks, kl, 2) == 0,
			"F: a local key and a g mark - known, the answer stands");
		pc_upstream_lost_arm("c", 1, 0);
		CHK(pc_upstream_lost(HT, "c", 1, ks, kl, 3) == 1,
			"F: a t mark alone - lost (an echo dropping the record)");
		pc_upstream_lost_spent();
		resp("MGET loc new");
		CHK(resp_lost("MGET loc new") == 1, "F: MGET - every key checked, new lost");
		pc_upstream_lost_spent();
		resp("DEL new");
		CHK(resp_lost("DEL new") == 0, "F: a delete - not a lost read");
	}

	printf("%s\n", fails ? "uprtgatetest: FAILED" : "uprtgatetest: passed");
	return fails != 0;
}

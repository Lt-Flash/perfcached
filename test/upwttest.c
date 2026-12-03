/* upwttest.c - write-through's shared helpers (upwt.c): the byte buffer, printable names, the
 * error ring, the by-command rows (the last row "other"), a write's completion and failure, the
 * read-back sent and read per type (asked again on a wrong guess, released when it cannot be held),
 * the master found by ROLE and the replicas' votes, and PERFCACHED_TEST_WT_OWNED_MS.
 * The connection is stubbed: send_cmd records, read_reply parses the next scripted reply. */
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "compat/dprint.h"
#include "core/pcache_arena.h"
#include "core/pcache_htable.h"
#include "uprespc.h"
#include "upstream.h"
#include "upstreamint.h"
#include "upstate.h"
#include "upwt.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- upstream.c's state and the stubs ---------------------------------- */
struct up_col up_cols[UP_MAX_COLS];
static struct up_col *uc = &up_cols[0];
int ncols;
const char *const upws_name[] = { "ok", "starting", "no master", "two masters", "down" };

int compat_log_level = L_NOTICE;
void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)level; (void)tag; (void)fmt;
}

unsigned int compat_ticks(void) { return 1000; }
long long now_ms(void) { return 0; }
static long long us_now;
long long now_us(void) { return us_now; }

struct up_col *col_of(const char *col, size_t collen)
{
	return collen == 1 && col[0] == 'c' ? uc : NULL;
}

unsigned int pttl_ticks(long long ms) { return (unsigned int)(ms / 1000); }

int up_refused(const struct rv *v)
{
	return (v->t == '-' || v->t == '!') &&
		!(v->s && v->len >= 9 && !strncmp(v->s, "WRONGTYPE", 9));
}

long hash_record(const struct rv *v, unsigned char **out)
{
	*out = malloc(4);
	memcpy(*out, "HREC", 4);
	return v->nel == 2 ? 4 : -1;
}

static struct up_done last_done;
static int dones;
void post_done(int worker, const struct up_done *d)
{
	(void)worker;
	free(last_done.val);
	last_done = *d;
	dones++;
}

/* the connection: the commands sent, and the replies scripted */
static char sent[16][48];
static int nsent, connects, connect_fail_srv = -1;
static const char *replies[16];
static int nrep, atrep;
static char rbufs[16][256];

int uc_connect(struct uconn *c, long long dl)
{
	(void)dl;
	if (c->s && c->s->idx == connect_fail_srv)
		return -1;
	connects++;
	c->fd = 4;
	return 0;
}

void uc_close(struct uconn *c) { c->fd = -1; }

int send_cmd(struct uconn *c, long long dl, int argc,
		const char *const *av, const size_t *al)
{
	size_t o = 0;
	int i;

	(void)c; (void)dl;
	if (nsent == 16)
		return 0;
	for (i = 0; i < argc && o < sizeof sent[0]; i++)
		o += (size_t)snprintf(sent[nsent] + o, sizeof sent[0] - o, "%s%.*s",
			i ? " " : "", al[i] > 16 ? 16 : (int)al[i], av[i]);
	nsent++;
	return 0;
}

int read_reply(struct uconn *c, struct rv *v, long long dl)
{
	char *b;
	size_t pos = 0, n;

	(void)c; (void)dl;
	if (atrep >= nrep)
		return -1;
	b = rbufs[atrep % 16];
	n = strlen(replies[atrep]);
	memcpy(b, replies[atrep++], n);
	return rv_parse(b, n, &pos, v, 0) == 1 ? 0 : -1;
}

static void script(int n, ...)
{
	va_list ap;
	int i;

	va_start(ap, n);
	for (i = 0; i < n; i++)
		replies[i] = va_arg(ap, const char *);
	va_end(ap);
	nrep = n;
	atrep = 0;
	nsent = 0;
}

/* ---- the harness ------------------------------------------------------- */
static struct up_rb rb;

static int readback(const char *k, int guess)
{
	struct uconn c;

	memset(&c, 0, sizeof c);
	c.uc = uc;
	free(rb.key);
	free(rb.val);
	memset(&rb, 0, sizeof rb);
	return rb_read(&c, 0, k, strlen(k), guess, &rb);
}

static int rbval(const char *v)
{
	return rb.what == UPRB_VALUE && rb.vlen == strlen(v) && !memcmp(rb.val, v, rb.vlen);
}

static struct up_wjob mkjob(char **argv, size_t *argl, int argc)
{
	struct up_wjob j;

	memset(&j, 0, sizeof j);
	j.argv = argv;
	j.argl = argl;
	j.argc = argc;
	return j;
}

int main(void)
{
	int i;

	memcpy(uc->name, "c", 2);
	uc->nlen = 1;
	pthread_mutex_init(&uc->mx, NULL);
	for (i = 0; i < PC_UP_MAX_SRV; i++) {
		uc->srv[i].idx = i;
		pthread_mutex_init(&uc->srv[i].run_mx, NULL);
	}

	/* A: the owned walk's period - the test override, read once */
	setenv("PERFCACHED_TEST_WT_OWNED_MS", "1500", 1);
	CHK(wt_owned_ms() == 1500, "A: PERFCACHED_TEST_WT_OWNED_MS=1500 - 1500");
	setenv("PERFCACHED_TEST_WT_OWNED_MS", "9", 1);
	CHK(wt_owned_ms() == 1500, "A: read once - still 1500");

	/* B: the byte buffer grows from 256 by doubling; printable names */
	{
		struct wbuf b = { NULL, 0, 0 };
		char big[300], d[8];

		memset(big, 'z', sizeof big);
		CHK(wb_put(&b, "ab", 2) == 0 && b.cap == 256 && b.n == 2, "B: the first put - 256");
		CHK(wb_put(&b, big, sizeof big) == 0 && b.cap == 512 && b.n == 302 &&
			!memcmp(b.p, "ab", 2) && b.p[301] == 'z', "B: past it - 512, the bytes kept");
		free(b.p);
		wt_asc(d, sizeof d, "a\tb\xc3\xa9", 5);
		CHK(!strcmp(d, "a?b??"), "B: control and UTF-8 bytes - '?' (%s)", d);
		wt_asc(d, sizeof d, "0123456789", 10);
		CHK(!strcmp(d, "0123456"), "B: cut to the buffer");
		wt_asc(d, sizeof d, NULL, 4);
		CHK(!d[0], "B: NULL - empty");
	}

	/* C: the error ring - the command folded, the line ends trimmed, WT_NERR kept */
	wt_err_add(uc, "redis", "SET", 3, "k1", 2, "ERR bad\r\n", 9);
	CHK(uc->werr_n == 1 && !strcmp(uc->werr[0].kind, "redis") && !strcmp(uc->werr[0].cmd, "set") &&
		!strcmp(uc->werr[0].key, "k1") && !strcmp(uc->werr[0].msg, "ERR bad"),
		"C: one row - redis, set, k1, the message without CRLF");
	for (i = 0; i < WT_NERR; i++)
		wt_err_add(uc, "failed", "DEL", 3, "k", 1, "x", 1);
	CHK(uc->werr_n == WT_NERR + 1 && !strcmp(uc->werr[0].kind, "failed") &&
		!strcmp(uc->werr[0].cmd, "del"), "C: %d more - the ring wrapped over the first",
		WT_NERR);

	/* D: the rows by command - the writer's only, timed unless failed, errors kept */
	{
		char *av[3] = { "SET", "key", "v" };
		size_t al[3] = { 3, 3, 1 };
		int kidx[1] = { 1 };
		struct up_wjob j = mkjob(av, al, 3);
		unsigned int n0 = uc->werr_n;

		j.tq = 100;
		us_now = 350;
		wt_note(uc, &j, WC_OK, NULL, 0);
		CHK(uc->nwcmd == 0, "D: not on the writer thread - not counted");
		wt_is_writer = 1;
		wt_note(uc, &j, WC_OK, NULL, 0);
		av[0] = "set";
		wt_note(uc, &j, WC_NIL, NULL, 0);
		CHK(uc->nwcmd == 1 && !strcmp(uc->wcmd[0].name, "set") && uc->wcmd[0].c[WC_OK] == 1 &&
			uc->wcmd[0].c[WC_NIL] == 1 && uc->wcmd[0].c[WC_TN] == 2 &&
			uc->wcmd[0].c[WC_US] == 500, "D: SET and set - one row, both timed 250 us");
		j.nkeys = 1;
		j.kidx = kidx;
		wt_note(uc, &j, WC_RERR, "ERR x", 5);
		CHK(uc->werr_n == n0 + 1 && !strcmp(uc->werr[n0 % WT_NERR].kind, "redis") &&
			!strcmp(uc->werr[n0 % WT_NERR].key, "key") && uc->wcmd[0].c[WC_TN] == 3,
			"D: a Redis error - timed, kept with its key");
		wt_note(uc, &j, WC_FAIL, "lost", 4);
		CHK(uc->werr_n == n0 + 2 && !strcmp(uc->werr[(n0 + 1) % WT_NERR].kind, "failed") &&
			uc->wcmd[0].c[WC_TN] == 3 && uc->wcmd[0].c[WC_FAIL] == 1,
			"D: a failure - counted, not timed, kept");
		for (i = 0; i < WT_NCMD + 3; i++) {
			char nm[8];

			snprintf(nm, sizeof nm, "c%d", i);
			av[0] = nm;
			al[0] = strlen(nm);
			wt_note(uc, &j, WC_OK, NULL, 0);
		}
		CHK(uc->nwcmd == WT_NCMD && !strcmp(uc->wcmd[WT_NCMD - 1].name, "other") &&
			uc->wcmd[WT_NCMD - 1].c[WC_OK] == 5 && !strcmp(uc->wcmd[WT_NCMD - 2].name, "c21"),
			"D: past %d commands - the last row \"other\" takes the rest", WT_NCMD);
		wt_is_writer = 0;
	}

	/* E: refused before any round trip */
	{
		unsigned int n0 = uc->werr_n;

		pc_upstream_wt_refused("c", 1, "SET", 3, "no master");
		CHK(uc->wt_refused == 0, "E: no collections - nothing");
		ncols = 1;
		pc_upstream_wt_refused("c", 1, "SET", 3, "no master");
		CHK(uc->wt_refused == 0, "E: not write-through - nothing");
		uc->through = 1;
		pc_upstream_wt_refused("c", 1, "SET", 3, "no master");
		CHK(uc->wt_refused == 1 && uc->werr_n == n0 + 1 &&
			!strcmp(uc->werr[n0 % WT_NERR].kind, "refused") &&
			!strcmp(uc->werr[n0 % WT_NERR].msg, "no master"), "E: through - counted and kept");
	}

	/* F: a write's completion and failure, posted to its worker */
	{
		struct up_wjob *j = calloc(1, sizeof *j);
		struct up_fwd *f = calloc(1, sizeof *f);
		char *av[2] = { "DEL", "k" };
		size_t al[2] = { 3, 1 };

		j->id = 77;
		j->fwd = f;
		j->argv = av;
		j->argl = al;
		j->argc = 2;
		wt_finish(uc, j, UPW_R_DONE, ":1\r\n", 4, 1, NULL, 0);
		CHK(dones == 1 && last_done.kind == UPD_WT && last_done.id == 77 &&
			last_done.fwd == f && !j->fwd && last_done.wseq == 1 && last_done.ival == 1 &&
			last_done.vlen == 4 && !strcmp(last_done.val, ":1\r\n"),
			"F: done - UPD_WT, the asker handed over, the reply copied, wseq 1");
		free(f);
		j->upfill = 1;
		wt_fail(uc, j, "boom");
		CHK(last_done.wst == UPW_R_ERR && !strcmp(last_done.val, "boom") && last_done.wseq == 2 &&
			uc->wt_failed == 1 && uc->upf_errors == 1 && uc->upf_answered == 1,
			"F: failed - an error reply, counted, an upfill's answered as an error");
		wt_job_free(j);
		uc->timeout_ms = 1000;
		CHK(wt_need_ms(uc) == 250, "F: a quarter of upstream_timeout_ms left to send");
		uc->timeout_ms = 10;
		CHK(wt_need_ms(uc) == 5, "F: at least 5 ms");
	}

	/* G: the read-back sent - TYPE, PTTL and the guess */
	{
		struct uconn c;

		memset(&c, 0, sizeof c);
		nsent = 0;
		rb_send(&c, 0, "k", 1, UPWG_HASH);
		CHK(nsent == 3 && !strcmp(sent[0], "TYPE k") && !strcmp(sent[1], "PTTL k") &&
			!strcmp(sent[2], "HGETALL k"), "G: a hash guessed - TYPE, PTTL, HGETALL");
		nsent = 0;
		rb_send(&c, 0, "k", 1, UPWG_GONE);
		CHK(nsent == 2, "G: a delete - TYPE and PTTL only");
	}

	/* H: the read-back read per type */
	script(3, "+string\r\n", ":5000\r\n", "$2\r\nsv\r\n");
	CHK(readback("k", UPWG_STRING) == 0 && rbval("sv") && rb.exp == 5 && rb.fl == 0 &&
		rb.klen == 1 && rb.key[0] == 'k', "H: a string guessed right - the value, 5 s");
	script(4, "+hash\r\n", ":-1\r\n", "$-1\r\n", "*2\r\n$1\r\nf\r\n$1\r\nv\r\n");
	CHK(readback("k", UPWG_STRING) == 0 && rbval("HREC") && rb.fl == PCACHE_F_HASH &&
		rb.exp == 0 && nsent == 1 && !strcmp(sent[0], "HGETALL k"),
		"H: a hash where a string was guessed - asked again with HGETALL");
	script(3, "+ReJSON-RL\r\n", ":-1\r\n", "$7\r\n{\"a\":1}\r\n");
	CHK(readback("k", UPWG_JSON) == 0 && rbval("{\"a\":1}") && rb.fl == PCACHE_F_JSON,
		"H: a document - JSON");
	script(3, "+none\r\n", ":-2\r\n", "$-1\r\n");
	CHK(readback("k", UPWG_STRING) == 0 && rb.what == UPRB_GONE, "H: none - gone");
	script(2, "+string\r\n", ":-2\r\n");
	CHK(readback("k", UPWG_GONE) == 0 && rb.what == UPRB_GONE && atrep == 2,
		"H: a delete's read-back - PTTL -2, gone, no value read");
	script(3, "+list\r\n", ":-1\r\n", "$-1\r\n");
	CHK(readback("k", UPWG_STRING) == 0 && rb.what == UPRB_RELEASE, "H: a list - released");
	script(3, "+string\r\n", "-NOPERM no\r\n", "$1\r\nv\r\n");
	CHK(readback("k", UPWG_STRING) == 0 && rb.what == UPRB_RELEASE,
		"H: PTTL refused - released, not answered");
	script(3, "+string\r\n", ":-1\r\n", "*1\r\n$1\r\nv\r\n");
	CHK(readback("k", UPWG_STRING) == 0 && rb.what == UPRB_GONE,
		"H: a string's GET not a bulk - changed meanwhile, gone");
	script(4, "+hash\r\n", ":-1\r\n", "$-1\r\n", "*0\r\n");
	CHK(readback("k", UPWG_STRING) == 0 && rb.what == UPRB_GONE, "H: an empty hash - gone");
	script(4, "+hash\r\n", ":-1\r\n", "$-1\r\n", "+string\r\n");
	CHK(readback("k", UPWG_STRING) == 0 && rb.what == UPRB_GONE,
		"H: the second ask not an aggregate - gone");
	{
		char *lk = malloc(70000);

		memset(lk, 'k', 69999);
		lk[69999] = 0;
		script(3, "+string\r\n", ":-1\r\n", "$1\r\nv\r\n");
		CHK(readback(lk, UPWG_STRING) == 0 && rb.what == UPRB_RELEASE && !rb.val &&
			rb.klen == 69999, "H: past a record (a 69999-byte key) - released, no value");
		free(lk);
	}
	script(1, "+string\r\n");
	CHK(readback("k", UPWG_STRING) == -1, "H: the connection failed mid-read - its code");
	{
		size_t rvm = rv_max;

		rv_max = 16;
		script(3, "+string\r\n", ":-1\r\n", "$20\r\n01234567890123456789\r\n");
		CHK(readback("k", UPWG_STRING) == 0 && rbval("01234567890123456789") && rv_max == 16,
			"H: rv_max below a record raised for the read-back, then restored");
		rv_max = rvm;
	}
	CHK(rec_fits(10, 10) && !rec_fits(0x10000, 1) && !rec_fits(1, PCACHE_CELL_MAX),
		"H: rec_fits - a small one fits; a 64 KiB key or a cell-sized value does not");

	/* I: the number a native verb answers */
	{
		struct rv v;

		memset(&v, 0, sizeof v);
		v.t = ':';
		v.n = -4;
		CHK(reply_ival(&v) == -4, "I: an integer - itself");
		v.t = '+';
		CHK(reply_ival(&v) == 1, "I: OK - 1");
		v.t = '_';
		CHK(reply_ival(&v) == 0, "I: nil - 0");
	}

	/* J: the master by ROLE - one, the replicas' vote, a tie, none; the sentinels' word */
	{
		struct uconn c;

		memset(&c, 0, sizeof c);
		c.fd = -1;
		uc->nsrv = 3;
		for (i = 0; i < 3; i++) {
			snprintf(uc->srv[i].host, sizeof uc->srv[i].host, "127.0.0.%d", i + 1);
			uc->srv[i].port = 6379;
			snprintf(uc->srv[i].addr, sizeof uc->srv[i].addr, "127.0.0.%d:6379", i + 1);
		}
		uc->srv[0].role = UPR_REPLICA;
		uc->srv[1].role = UPR_MASTER;
		uc->srv[2].role = UPR_REPLICA;
		uc->w_master = -1;
		uc->w_json = -1;
		script(1, "*2\r\n*0\r\n*0\r\n");
		CHK(wt_discover(uc, &c) == 0 && uc->w_master == 1 && uc->w_state == UPWS_OK &&
			uc->w_json == 1 && c.s == &uc->srv[1] && c.fd >= 0 && c.wr && c.wcred,
			"J: one master - picked, connected, RedisJSON found");
		uc->srv[0].role = UPR_MASTER;
		snprintf(uc->srv[2].mhost, sizeof uc->srv[2].mhost, "127.0.0.1");
		uc->srv[2].mport = 6379;
		script(1, "*2\r\n$-1\r\n$-1\r\n");
		CHK(wt_discover(uc, &c) == 0 && uc->w_master == 0 && uc->w_json == 0,
			"J: two masters - the one the replica follows (no RedisJSON there)");
		uc->srv[2].role = UPR_MASTER;
		script(0);
		CHK(wt_discover(uc, &c) == -1 && uc->w_master == -1 && uc->w_state == UPWS_AMBIG &&
			!strcmp(uc->w_why, "two masters"), "J: three masters, no vote - ambiguous");
		uc->srv[0].role = uc->srv[1].role = uc->srv[2].role = UPR_REPLICA;
		CHK(wt_discover(uc, &c) == -1 && uc->w_state == UPWS_NOMASTER, "J: none - no master");
		uc->srv[0].role = uc->srv[2].role = UPR_MASTER;
		uc->sen_started = 1;
		uc->sen_master = 2;
		script(1, "*2\r\n*0\r\n*0\r\n");
		CHK(wt_discover(uc, &c) == 0 && uc->w_master == 2 && !wt_sen_moved(uc, &uc->srv[2]) &&
			wt_sen_moved(uc, &uc->srv[0]), "J: the sentinels name 2 - it, no vote asked");
		script(0);
		CHK(wt_discover(uc, &c) == -1 && uc->w_state == UPWS_DOWN,
			"J: the master's RedisJSON check fails - down");
		uc->sen_started = 0;
		CHK(!wt_sen_moved(uc, &uc->srv[0]), "J: no sentinels - never moved");
	}

	free(rb.key);
	free(rb.val);
	free(last_done.val);
	printf("%s\n", fails ? "upwttest: FAILED" : "upwttest: passed");
	return fails != 0;
}

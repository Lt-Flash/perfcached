/* upwritertest.c - the writer's one-job path and the apply (upwriter.c): wt_run's quarter rule, its
 * commands on the wire and their answers (applied, nil, refused, READONLY, MOVED/ASK, a trailing
 * EXPIRE after the first's answer only, an upfill's declined NX handed off, a read-back over the
 * ceiling, the connection lost or timed out), and wt_apply per read-back with the order guard.
 * Linked with upwt.o and uprespc.o: the connection is scripted RESP read by the real parser. */
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "uprespc.h"
#include "upstream.h"
#include "upstreamint.h"
#include "upstate.h"
#include "upunk.h"
#include "upwt.h"
#include "upwgate.h"
#include "upwriter.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- upstream.c's state and the stubs ---------------------------------- */
struct up_col up_cols[UP_MAX_COLS];
static struct up_col *uc = &up_cols[0];
int ncols = 1;
const char *const upws_name[] = { "ok", "starting", "no master", "two masters", "down" };

int compat_log_level = L_NOTICE;
void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)level; (void)tag; (void)fmt;
}

unsigned int compat_ticks(void) { return 1000; }
static long long now;
long long now_ms(void) { return now; }
long long now_us(void) { return now * 1000; }
struct up_col *col_of(const char *col, size_t collen) { (void)col; (void)collen; return uc; }
unsigned int pttl_ticks(long long ms) { return (unsigned int)(ms / 1000); }
unsigned int ttl_ticks(long long ms) { return (unsigned int)(ms / 1000); }
int up_refused(const struct rv *v)
{
	return (v->t == '-' || v->t == '!') &&
		!(v->s && v->len >= 9 && !strncmp(v->s, "WRONGTYPE", 9));
}
long hash_record(const struct rv *v, unsigned char **out) { (void)v; *out = NULL; return -1; }
void pc_qs_attach(void) {}
int role_check(struct uconn *c, long long dl) { (void)c; (void)dl; return 0; }
int cl_redirect_to(struct up_col *c, const char *host, int port)
{
	(void)c; (void)host; (void)port;
	return -1;
}
void wt_count_owned(struct up_col *c) { (void)c; }
int wt_unknown(struct up_col *c, struct uconn *cn, struct uk_cache *uk, struct up_wjob *j)
{
	(void)c; (void)cn; (void)uk; (void)j;
	return 0;
}

static int kicks, handoffs;
void cl_kick(struct up_col *c) { (void)c; kicks++; }
void upf_handoff(struct up_col *c, const struct up_wjob *j, const struct up_rb *rb)
{
	(void)c; (void)j;
	if (rb && rb->key)
		handoffs++;
}

/* the completion posted for the worker */
static struct { int n, wst, nrb, what0; long long ival; char val[64], why[200]; } done;
void post_done(int worker, const struct up_done *d)
{
	(void)worker;
	done.n++;
	done.wst = d->wst;
	done.ival = d->ival;
	done.nrb = d->nrb;
	done.what0 = d->nrb ? d->rb[0].what : -1;
	snprintf(done.val, sizeof done.val, "%.*s", (int)d->vlen, d->val ? d->val : "");
	if (d->wst == UPW_R_ERR)
		snprintf(done.why, sizeof done.why, "%s", d->val ? d->val : "");
	free(d->val);
	rb_free(d->rb, d->nrb);
}

/* the apply's table calls */
static char ht_main, ht_nf;
static int store_rc, stored, removed_ht, removed_nf, rm_b, rm_e, shrm, echoes;
static char mark[4];
static unsigned int mark_exp;
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	if (nlen == 1)
		return (pcache_htable_t *)&ht_main;
	(void)name;
	return (pcache_htable_t *)&ht_nf;
}
int pc_verb_store_local(pcache_htable_t *ht, const str *k, const char *v, size_t vl,
		unsigned int exp, unsigned char fl)
{
	(void)ht; (void)k; (void)v; (void)vl; (void)exp; (void)fl;
	stored++;
	return store_rc;
}
void pc_verb_remove_local(pcache_htable_t *ht, const str *k)
{
	(void)k;
	if (ht == (pcache_htable_t *)&ht_main)
		removed_ht++;
	else
		removed_nf++;
}
int nofall_put_m(struct up_col *c, const str *k, unsigned int exp, const char *m)
{
	(void)c; (void)k;
	snprintf(mark, sizeof mark, "%s", m);
	mark_exp = exp;
	return 0;
}
void echo_note(struct up_col *c, const char *k, size_t kl) { (void)c; (void)k; (void)kl; echoes++; }
uint64_t echo_hash(const char *k, size_t kl) { return kl ? (uint64_t)(unsigned char)k[0] : 0; }
void sh_remove(struct up_col *c, const str *k) { (void)c; (void)k; shrm++; }
void rm_begin(struct up_col *c) { (void)c; rm_b++; }
void rm_end(struct up_col *c) { (void)c; rm_e++; }

/* the connection: what went out, and the replies in order */
static char sent[16][48];
static int nsent, closes;
static const char *replies[16];
static int nrep, atrep, fail_rc;
static char rbufs[16][256];

int uc_connect(struct uconn *c, long long dl) { (void)dl; c->fd = 4; return 0; }
void uc_close(struct uconn *c) { if (c->fd >= 0) closes++; c->fd = -1; }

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
			i ? " " : "", (int)al[i], av[i]);
	nsent++;
	return 0;
}

static int next_reply(char *b, size_t cap, struct rv *v, size_t *ep)
{
	size_t pos = 0, n;
	int r;

	if (atrep >= nrep)
		return fail_rc ? fail_rc : -1;
	n = strlen(replies[atrep]);
	if (n > cap)
		return -1;
	memcpy(b, replies[atrep++], n);
	if ((r = rv_parse(b, n, &pos, v, 0)) != 1)
		return r == -3 ? -3 : -1;
	*ep = pos;
	return 0;
}

int read_reply(struct uconn *c, struct rv *v, long long dl)
{
	size_t ep;

	(void)c; (void)dl;
	return next_reply(rbufs[atrep % 16], sizeof rbufs[0], v, &ep);
}

int read_reply_span(struct uconn *c, struct rv *v, long long dl, size_t *sp, size_t *ep)
{
	(void)dl;
	if (!c->buf) {
		c->buf = malloc(256);
		c->cap = 256;
	}
	*sp = 0;
	return next_reply(c->buf, c->cap, v, ep);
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
	fail_rc = 0;
	memset(&done, 0, sizeof done);
}

/* ---- the harness ------------------------------------------------------- */
static struct uconn conn;
static struct up_wjob job;
static char *jav[8];
static size_t jal[8];
static int jkidx[2] = { 1, 2 };

/* a job of @argc words, then @n2 trailing commands of @argc2 words */
static struct up_wjob *mk(int argc, int argc2, int n2, int nk, const char *w, ...)
{
	va_list ap;
	int i;

	memset(&job, 0, sizeof job);
	va_start(ap, w);
	for (i = 0; i < argc + argc2 * n2; i++) {
		jav[i] = (char *)(i ? va_arg(ap, const char *) : w);
		jal[i] = strlen(jav[i]);
	}
	va_end(ap);
	job.argc = argc;
	job.argc2 = argc2;
	job.n2 = n2;
	job.argv = jav;
	job.argl = jal;
	job.nkeys = nk;
	job.kidx = jkidx;
	job.t0 = now;
	job.id = 9;
	conn.fd = 4;
	return &job;
}

static int run(struct up_wjob *j)
{
	return wt_run(uc, &conn, j, j->kidx, j->nkeys);
}

int main(void)
{
	memcpy(uc->name, "c", 2);
	uc->nlen = 1;
	memcpy(uc->nf, "c.nofall", 9);
	uc->nflen = 8;
	uc->timeout_ms = 1000;
	pthread_mutex_init(&uc->mx, NULL);
	conn.uc = uc;
	conn.s = &uc->srv[0];
	snprintf(uc->srv[0].host, sizeof uc->srv[0].host, "10.0.0.1");
	now = 10000;

	/* A: waited all but a quarter of its deadline - failed, never sent */
	script(0);
	mk(3, 0, 0, 1, "SET", "k", "v")->t0 = now - 800;
	CHK(run(&job) == 0 && nsent == 0 && uc->wt_qexpired == 1 && done.wst == UPW_R_ERR &&
		strstr(done.why, "waited too long"), "A: 200 ms of 1000 left - expired, not sent");

	/* B: applied - the write, then TYPE PTTL GET of its key in one go; the reply relayed */
	script(4, "+OK\r\n", "+string\r\n", ":-1\r\n", "$1\r\nv\r\n");
	CHK(run(mk(3, 0, 0, 1, "SET", "k", "v")) == 0 && nsent == 4 &&
		!strcmp(sent[0], "SET k v") && !strcmp(sent[1], "TYPE k") && !strcmp(sent[3], "GET k") &&
		done.wst == UPW_R_DONE && !strcmp(done.val, "+OK\r\n") && done.ival == 1 &&
		done.nrb == 1 && done.what0 == UPRB_VALUE && uc->wt_ok == 1 && uc->wt_rb_value == 1 &&
		uc->wt_fwd == 1 && uc->wt_n == 1,
		"B: SET k v - +OK relayed as it came, the key read back as a value");

	/* C: not applied (nil) or refused - the fleet keeps what it had */
	script(4, "$-1\r\n", "+string\r\n", ":-1\r\n", "$1\r\nw\r\n");
	CHK(run(mk(4, 0, 0, 1, "SET", "k", "v", "NX")) == 0 && done.nrb == 0 && uc->wt_nil == 1 &&
		done.ival == 0, "C: SET NX nil - no read-back applied, counted nil");
	script(4, "-ERR syntax\r\n", "+string\r\n", ":-1\r\n", "$1\r\nw\r\n");
	CHK(run(mk(3, 0, 0, 1, "SET", "k", "v")) == 0 && done.nrb == 0 && uc->wt_rerr == 1 &&
		!strcmp(done.val, "-ERR syntax\r\n"), "C: an error - relayed, nothing applied");

	/* D: READONLY - the master stepped down */
	script(1, "-READONLY You can't write against a read only replica.\r\n");
	uc->w_master = 0;
	CHK(run(mk(3, 0, 0, 1, "SET", "k", "v")) == -1 && uc->w_master == -1 &&
		uc->w_state == UPWS_DOWN && strstr(done.why, "stepped down") && conn.fd < 0,
		"D: READONLY - failed, no master, the connection closed");

	/* E: a Redis Cluster's MOVED: the job's other replies skipped, re-run where it says */
	uc->cluster = 1;
	script(4, "-MOVED 3999 10.0.0.2:6380\r\n", "-MOVED 3999 10.0.0.2:6380\r\n",
		"-MOVED 3999 10.0.0.2:6380\r\n", "-MOVED 3999 10.0.0.2:6380\r\n");
	CHK(run(mk(3, 0, 0, 1, "SET", "k", "v")) == -5 && atrep == 4 && job.moved == 1 &&
		!strcmp(job.mhost, "10.0.0.2") && job.mport == 6380 && uc->cl_moved == 1 && kicks == 1 &&
		done.n == 0, "E: MOVED - not answered, the target kept (%s:%d)", job.mhost, job.mport);
	script(4, "-MOVED 3999 :6381\r\n", "-x\r\n", "-x\r\n", "-x\r\n");
	CHK(run(mk(3, 0, 0, 1, "SET", "k", "v")) == -5 && !strcmp(job.mhost, "10.0.0.1") &&
		job.mport == 6381, "E: MOVED with no host - the same host, the new port");
	script(4, "-MOVED 3999 10.0.0.2:6380\r\n", "-x\r\n", "-x\r\n", "-x\r\n");
	mk(3, 0, 0, 1, "SET", "k", "v")->moved = 2;
	CHK(run(&job) == 0 && strstr(done.why, "moved the key's slot again"),
		"E: moved a second time - failed, not followed");
	script(4, "-ASK 3999 10.0.0.2:6380\r\n", "-x\r\n", "-x\r\n", "-x\r\n");
	CHK(run(mk(3, 0, 0, 1, "SET", "k", "v")) == 0 && strstr(done.why, "migrating"),
		"E: ASK - refused (migrating)");
	uc->cluster = 0;

	/* F: a trailing EXPIRE goes only after the first's answer, and only if it applied */
	script(5, "+OK\r\n", "-ERR bad expire\r\n", "+string\r\n", ":5000\r\n", "$1\r\nv\r\n");
	CHK(run(mk(4, 3, 1, 1, "SET", "k", "v", "NX", "PEXPIRE", "k", "5000")) == 0 &&
		nsent == 5 && !strcmp(sent[0], "SET k v NX") && !strcmp(sent[1], "PEXPIRE k 5000") &&
		!strcmp(sent[2], "TYPE k") && done.what0 == UPRB_VALUE &&
		!strcmp(uc->werr[(uc->werr_n - 1) % WT_NERR].msg, "ERR bad expire"),
		"F: applied - PEXPIRE sent after +OK, its refusal kept, the key read back");
	script(4, "$-1\r\n", "+string\r\n", ":-1\r\n", "$1\r\nw\r\n");
	CHK(run(mk(4, 3, 1, 1, "SET", "k", "v", "NX", "PEXPIRE", "k", "5000")) == 0 &&
		nsent == 4 && !strcmp(sent[1], "TYPE k"), "F: nil - no PEXPIRE, Redis's expiry stands");

	/* G: an upfill's NX Redis declined - read back all the same, compared on the sweep */
	script(4, "$-1\r\n", "+string\r\n", ":-1\r\n", "$1\r\nw\r\n");
	mk(4, 0, 0, 1, "SET", "k", "v", "NX")->upfill = 1;
	CHK(run(&job) == 0 && uc->upf_kept == 1 && handoffs == 1 && uc->upf_answered == 1 &&
		done.nrb == 1 && done.what0 == UPRB_VALUE,
		"G: declined - kept, handed off, Redis's value applied");
	script(4, "+OK\r\n", "+string\r\n", ":-1\r\n", "$1\r\nv\r\n");
	mk(3, 0, 0, 1, "SET", "k", "v")->upfill = 1;
	CHK(run(&job) == 0 && uc->upf_written == 1 && handoffs == 1, "G: applied - written");

	/* H: a read-back over the ceiling - every key from it released; answered, then closed */
	{
		size_t was = rv_max;

		rv_max = 0;                    /* rb_read raises it to a record */
		script(7, "+OK\r\n", "+string\r\n", ":-1\r\n", "$1\r\na\r\n",
			"+string\r\n", ":-1\r\n", "$300000\r\n");
		CHK(run(mk(5, 0, 0, 2, "MSET", "k", "q", "x", "y")) == -1 && done.nrb == 2 &&
			done.wst == UPW_R_DONE && conn.fd < 0 && uc->wt_rb_value >= 1 &&
			uc->wt_rb_release == 1, "H: the second key's value past a record - released");
		rv_max = was;
	}

	/* I: the connection lost, or the deadline passed, before the answer */
	script(0);
	CHK(run(mk(3, 0, 0, 1, "SET", "k", "v")) == -1 && strstr(done.why, "connection to the master") &&
		conn.fd < 0, "I: lost - may or may not have been applied, closed");
	script(0);
	fail_rc = -2;
	CHK(run(mk(3, 0, 0, 1, "SET", "k", "v")) == -1 && strstr(done.why, "timed out") &&
		uc->wt_timeouts == 1, "I: timed out - counted");

	/* J: a JSON write refused as unknown - no RedisJSON there now */
	uc->w_json = 1;
	script(4, "-ERR unknown command 'JSON.SET'\r\n", "+none\r\n", ":-2\r\n", "$-1\r\n");
	mk(4, 0, 0, 1, "JSON.SET", "k", "$", "1")->json = 1;
	CHK(run(&job) == 0 && uc->w_json == 0, "J: unknown command - RedisJSON marked missing");

	/* K: the apply - a value held and marked t, gone marked g, Redis's own type dropped */
	{
		struct up_rb rb[3];
		struct up_done d;

		memset(rb, 0, sizeof rb);
		memset(&d, 0, sizeof d);
		rb[0].what = UPRB_VALUE;
		rb[0].key = "a";
		rb[0].klen = 1;
		rb[0].val = "v";
		rb[0].vlen = 1;
		rb[0].exp = 1500;
		rb[1].what = UPRB_GONE;
		rb[1].key = "b";
		rb[1].klen = 1;
		rb[2].what = UPRB_RELEASE;
		rb[2].key = "c";
		rb[2].klen = 1;
		d.rb = rb;
		d.nrb = 1;
		wt_apply(uc, &d);
		CHK(stored == 1 && !strcmp(mark, "t") && mark_exp == 1500 && echoes == 1 && shrm == 1 &&
			removed_ht == 0, "K: a value - stored, marked t with its expiry, the copies gone");
		store_rc = -1;
		wt_apply(uc, &d);
		CHK(removed_ht == 1 && removed_nf == 1 && rm_b == 1 && rm_e == 1,
			"K: not held (the arena full) - record and mark removed, inside rm_begin/rm_end");
		store_rc = 0;
		d.rb = &rb[1];
		uc->max_lag_ms = 0;
		wt_apply(uc, &d);
		CHK(!strcmp(mark, "g") && mark_exp == 2 && removed_ht == 2 && echoes == 2,
			"K: gone - removed, marked g for 2 s (the cover's floor)");
		uc->max_lag_ms = 5000;
		wt_apply(uc, &d);
		CHK(mark_exp == 5, "K: gone with max_lag 5 s - covered 5 s");
		d.rb = &rb[2];
		wt_apply(uc, &d);
		CHK(removed_ht == 4 && removed_nf == 2, "K: another type - record and mark dropped");

		/* the order guard: a read-back older than one applied is skipped */
		uc->order = calloc(UP_ORDER_N, sizeof *uc->order);
		for (int i = 0; i < UP_ORDER_LOCKS; i++)
			pthread_mutex_init(&uc->order_mx[i], NULL);
		d.rb = rb;
		d.wseq = 5;
		wt_apply(uc, &d);
		d.wseq = 4;
		wt_apply(uc, &d);
		CHK(stored == 3 && uc->wt_stale == 1, "K: seq 5 applied, then seq 4 - stale, skipped");
		d.wseq = 6;
		wt_apply(uc, &d);
		CHK(stored == 4, "K: seq 6 - applied");
		free(uc->order);
		uc->order = NULL;
	}

	free(conn.buf);
	printf("%s\n", fails ? "upwritertest: FAILED" : "upwritertest: passed");
	return fails != 0;
}

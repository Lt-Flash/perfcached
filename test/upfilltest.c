/* upfilltest.c - upfill (upfill.c): the fleet-owned keys picked (live, inside the prefixes, no
 * companion "t"/"g"), the owned count across two walks, the start's refusals and its test wait,
 * a run's NX commands per type and its verdict counters, a check's reads, the write refusal.
 * The tables, the writer and the connection are stubbed; the sweep runs on its own thread. */
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "upstream.h"
#include "upstreamint.h"
#include "upstate.h"
#include "updrain.h"
#include "upfcmp.h"
#include "upwt.h"
#include "upwgate.h"
#include "upfill.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the collection's table and its companion -------------------------- */
struct rec {
	const char *k, *v;
	unsigned int exp;
	unsigned char fl;
	const char *mark;                  /* the companion's value, NULL none */
	int gone;                          /* walked, then gone before its fetch */
};
static const struct rec *tab;
static int ntab;
static char ht_main, ht_nf;

static const struct rec *find(const str *k)
{
	int i;

	for (i = 0; i < ntab; i++)
		if ((int)strlen(tab[i].k) == k->len && !memcmp(tab[i].k, k->s, (size_t)k->len))
			return &tab[i];
	return NULL;
}

/* ---- the stubs ---------------------------------------------------------- */
int compat_log_level = L_NOTICE;
void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)level; (void)tag; (void)fmt;
}

unsigned int compat_ticks(void) { return 1000; }
long long now_ms(void) { return 0; }

static int naps3, naps250;
void nap_ms(int ms)
{
	if (ms == 3)
		naps3++;
	if (ms == 250)
		naps250++;
}

struct up_col up_cols[UP_MAX_COLS];
int ncols;
unsigned int next_id = 1;
const char *const updr_name[] = { "idle", "running", "done", "stopped", "failed" };

struct up_col *col_of(const char *col, size_t collen)
{
	return collen == 1 && col[0] == 'c' ? &up_cols[0] : NULL;
}

int allowed(const struct up_col *uc, const char *k, size_t kl)
{
	(void)uc;
	return !(kl && k[0] == 'x');
}

pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	if (nlen == 1 && name[0] == 'c')
		return (pcache_htable_t *)&ht_main;
	if (nlen == 9 && !memcmp(name, "c.nofall", 8))
		return (pcache_htable_t *)&ht_nf;
	return NULL;
}

int pcache_ht_iter_meta(pcache_htable_t *ht, pcache_iter_meta_cb cb, void *ctx)
{
	int i;

	if (ht != (pcache_htable_t *)&ht_main)
		return 0;
	for (i = 0; i < ntab; i++) {
		str k = { (char *)tab[i].k, (int)strlen(tab[i].k) };
		str v = { (char *)tab[i].v, (int)strlen(tab[i].v) };
		struct pcache_rec_meta mt = { tab[i].exp, 0, tab[i].fl, 0 };

		cb(&k, &v, &mt, ctx);
	}
	return 0;
}

int pcache_ht_fetch_ex(pcache_htable_t *ht, const str *key, str *val,
		unsigned int *expires, unsigned char *rflags)
{
	const struct rec *r = find(key);
	const char *v;

	if (!r)
		return -1;
	if (ht == (pcache_htable_t *)&ht_nf) {
		if (!r->mark)
			return -1;
		v = r->mark;
		*expires = 0;
		*rflags = 0;
	} else {
		if (r->gone)
			return -1;
		v = r->v;
		*expires = r->exp;
		*rflags = r->fl;
	}
	val->len = (int)strlen(v);
	val->s = malloc((size_t)val->len + 1);
	memcpy(val->s, v, (size_t)val->len + 1);
	return 0;
}

int qs_in(void) { return 0; }
void qs_out(int entered) { (void)entered; }
void pc_qs_attach(void) {}
void pc_qs_detach(void) {}
int inv_worker(void) { return 1; }
long long sweep_due(const struct up_col *uc, long long t0, long long done, long long bytes)
{
	(void)uc; (void)t0; (void)done; (void)bytes;
	return 0;
}
void upf_nap(struct up_col *uc, int ms) { (void)uc; (void)ms; }
void upf_drain_q(struct up_col *uc, int judge) { (void)uc; (void)judge; }
void up_json_release(void) {}

/* the writer: each job's commands as words; it answers every one at once */
static char cmd1[4][96], cmd2[4][96];
static struct up_wjob jobs[4];
static int njobs, jfreed, judged, judged_json;

static void words(char *d, size_t dn, int n, const char *const *av, const size_t *al)
{
	size_t at = 0;
	int i;

	d[0] = 0;
	for (i = 0; i < n && at < dn; i++)
		at += (size_t)snprintf(d + at, dn - at, "%s%.*s", i ? " " : "", (int)al[i], av[i]);
}

struct up_wjob *wt_job_new(const struct pc_upfw *fw)
{
	if (njobs == 4)
		return NULL;
	words(cmd1[njobs], sizeof cmd1[0], fw->argc, fw->argv, fw->argl);
	words(cmd2[njobs], sizeof cmd2[0], fw->argc2, fw->argv2, fw->argl2);
	memset(&jobs[njobs], 0, sizeof jobs[0]);
	jobs[njobs].json = fw->json;
	jobs[njobs].guess = fw->guess;
	return &jobs[njobs++];
}

void wt_queue(struct up_col *uc, struct up_wjob *j)
{
	(void)j;
	ST_ADD(uc->upf_answered, 1);
}

void wt_job_free(struct up_wjob *j) { (void)j; jfreed++; }

/* the check's read of the master: "j" fails, the rest read a value */
int uc_connect(struct uconn *c, long long dl) { (void)dl; c->fd = 3; return 0; }
void uc_close(struct uconn *c) { c->fd = -1; }
int rb_send(struct uconn *c, long long dl, const char *k, size_t kl, int guess)
{
	(void)c; (void)dl; (void)k; (void)kl; (void)guess;
	return 0;
}
int rb_read(struct uconn *c, long long dl, const char *k, size_t kl,
		int guess, struct up_rb *rb)
{
	(void)c; (void)dl; (void)guess;
	if (kl == 1 && k[0] == 'j')
		return -1;
	rb->what = UPRB_VALUE;
	return 0;
}

void upf_judge(struct up_col *uc, const char *k, size_t kl,
		const char *v, size_t vl, int json, unsigned int exp,
		const struct up_rb *rb)
{
	(void)uc; (void)k; (void)kl; (void)v; (void)vl; (void)exp; (void)rb;
	judged++;
	judged_json += json;
}

/* ---- the harness ------------------------------------------------------- */
static struct up_col *uc = &up_cols[0];

static void fresh(void)
{
	free(uc->own_prev);
	memset(uc, 0, sizeof *uc);
	memcpy(uc->name, "c", 2);
	uc->nlen = 1;
	memcpy(uc->nf, "c.nofall", 9);
	uc->nflen = 9;
	pthread_mutex_init(&uc->mx, NULL);
	pthread_mutex_init(&uc->own_mx, NULL);
}

static int ctl(int stop, int check, const char **msg)
{
	return pc_upstream_upfill_ctl("c", 1, stop, check, msg);
}

static void wait_sweep(void)
{
	pthread_join(uc->upf_thr, NULL);
	uc->upf_joinable = 0;
}

/* the sweep's end seen without joining it: the next start joins it */
static void wait_done(void)
{
	int i;

	for (i = 0; i < 5000 && uc->upf_state == UPDR_RUNNING; i++)
		usleep(1000);
}

int main(void)
{
	const char *msg = NULL;

	/* A: the owned count - live, inside the prefixes, companion none or "1" */
	{
		static const struct rec a[] = {
			{ "a", "v", 0, 0, NULL, 0 }, { "b", "v", 900, 0, NULL, 0 },
			{ "xa", "v", 0, 0, NULL, 0 }, { "t1", "v", 0, 0, "t", 0 },
			{ "g1", "v", 0, 0, "g", 0 }, { "o1", "v", 0, 0, "1", 0 },
			{ "n", "v", 2000, 0, NULL, 0 },
		};
		static const struct rec a2[] = {
			{ "o1", "v", 0, 0, "1", 0 }, { "n", "v", 0, 0, NULL, 0 },
			{ "new", "v", 0, 0, NULL, 0 },
		};

		fresh();
		tab = a;
		ntab = 7;
		wt_count_owned(uc);
		CHK(uc->wt_owned == 3 && uc->own_seen == 1 && uc->own_prev_n == 3,
			"A: a, o1(\"1\"), n owned; expired b, outside xa, t1 and g1 not (%lld)",
			uc->wt_owned);
		wt_count_owned(uc);
		CHK(uc->wt_owned == 3, "A: the same walk again - all three in both walks");
		tab = a2;
		ntab = 3;
		wt_count_owned(uc);
		CHK(uc->wt_owned == 2 && uc->own_prev_n == 3,
			"A: a gone, new appeared - only o1 and n unmarked in both walks (%lld)",
			uc->wt_owned);
	}

	/* B: what a start or a stop refuses */
	fresh();
	CHK(pc_upstream_upfill_ctl("zz", 2, 0, 0, &msg) == -1 && strstr(msg, "no upstream"),
		"B: an unknown collection - refused");
	CHK(ctl(1, 0, &msg) == -1 && strstr(msg, "no upfill sweep is running"),
		"B: stop with none running - refused");
	CHK(ctl(0, 0, &msg) == -1 && strstr(msg, "upstream_writes = through"),
		"B: not write-through - refused");
	uc->through = 1;
	uc->upf_state = UPDR_RUNNING;
	CHK(ctl(0, 0, &msg) == -1 && strstr(msg, "already running"), "B: one running - refused");
	CHK(ctl(1, 0, &msg) == 0 && uc->upf_stop == 1 && !strcmp(msg, "stopping"),
		"B: stop while running - the flag set, \"stopping\"");
	uc->upf_state = UPDR_DONE;
	uc->cluster = 1;
	CHK(ctl(0, 1, &msg) == -1 && strstr(msg, "Redis Cluster"), "B: check on a cluster - refused");
	uc->cluster = 0;
	uc->w_master = -1;
	CHK(ctl(0, 1, &msg) == -1 && strstr(msg, "writer has none"),
		"B: check with no master - refused");

	/* C: a run - SET/JSON.SET NX with the remaining expiry, hashes skipped, gone counted */
	{
		static const struct rec c[] = {
			{ "s", "sv", 0, 0, NULL, 0 },
			{ "j", "{}", 1005, PCACHE_F_JSON, "1", 0 },
			{ "h", "x", 0, PCACHE_F_HASH, NULL, 0 },
			{ "gone", "x", 0, 0, NULL, 1 },
			{ "tt", "x", 0, 0, "t", 0 },
		};

		tab = c;
		ntab = 5;
		uc->wq_max = 64;
		uc->upf_stop = 1;
		uc->upf_queued = 9;
		setenv("PERFCACHED_TEST_UPFILL_CTL_MS", "3", 1);
		CHK(ctl(0, 0, &msg) == 0 && !strcmp(msg, "started") && uc->upf_joinable &&
			naps3 == 1, "C: started, after the test wait of 3 ms");
		wait_done();
		CHK(uc->upf_state == UPDR_DONE && uc->upf_stop == 0 && uc->upf_found == 4 &&
			uc->upf_queued == 2 && uc->upf_skipped == 1 && uc->upf_gone == 1 &&
			uc->upf_errors == 0 && uc->upf_bytes == 4,
			"C: done - 4 found, 2 queued, 1 skipped, 1 gone, 4 bytes offered");
		CHK(!strcmp(cmd1[0], "SET s sv NX") && !cmd2[0][0] && jobs[0].upfill &&
			jobs[0].upf_vi == 2 && jobs[0].upf_exp == 0 && jobs[0].worker == 1 &&
			jobs[0].id && jobs[0].guess == PC_UPFW_STRING,
			"C: a string - SET s sv NX, the value at 2, read back by GET (%s)", cmd1[0]);
		CHK(!strcmp(cmd1[1], "JSON.SET j $ {} NX") && !strcmp(cmd2[1], "PEXPIRE j 5000") &&
			jobs[1].json && jobs[1].upf_vi == 3 && jobs[1].upf_exp == 1005 &&
			jobs[1].guess == PC_UPFW_JSON,
			"C: a document with 5 s left - JSON.SET j $ {} NX, then PEXPIRE j 5000");
		CHK(uc->wt_owned == 4, "C: the count after the run - s, j, h, gone (%lld)",
			uc->wt_owned);
	}

	/* D: a check - read from the master and judged; a failed read an error and a pause */
	uc->w_master = 0;
	CHK(ctl(0, 1, &msg) == 0 && !strcmp(msg, "checking") && naps3 == 2,
		"D: check started (the run's thread joined first)");
	wait_sweep();
	CHK(uc->upf_state == UPDR_DONE && uc->upf_kept == 1 && judged == 1 && judged_json == 0 &&
		uc->upf_errors == 1 && naps250 == 1 && uc->upf_skipped == 1 && uc->upf_gone == 1 &&
		uc->upf_queued == 0 && njobs == 2,
		"D: s judged, j's read failed (an error, a pause), h skipped, gone gone, nothing queued");

	/* E: the write refusal */
	ncols = 0;
	uc->refuse = 1;
	memcpy(uc->refuse_msg, "no writes", 10);
	CHK(!pc_upstream_write_refusal("c", 1) && !pc_upstream_refuses_writes("c", 1),
		"E: no collections - every write taken");
	ncols = 1;
	CHK(pc_upstream_write_refusal("c", 1) == uc->refuse_msg && uc->writes_refused == 1 &&
		pc_upstream_refuses_writes("c", 1) && uc->writes_refused == 1,
		"E: refuse - the message, counted; the digest's ask not counted");
	uc->refuse = 0;
	CHK(!pc_upstream_write_refusal("c", 1) && !pc_upstream_refuses_writes("c", 1) &&
		!pc_upstream_write_refusal("zz", 2), "E: taking writes, or unknown - NULL");

	fresh();
	printf("%s\n", fails ? "upfilltest: FAILED" : "upfilltest: passed");
	return fails != 0;
}

/* updraintest.c - the drain sweep (updrain.c): sweep_due's schedule under the key and byte caps,
 * the start's refusals, and a sweep over a scripted upstream - SCAN pages, keys held elsewhere
 * skipped, each type read and posted (or counted absent, wrong type, too big), the connection
 * given up after ten failures, and PERFCACHED_TEST_DRAIN_UNAPPLIED's post nobody applies. */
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
#include "updrain.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- upstream.c's state and the stubs ---------------------------------- */
struct up_col up_cols[UP_MAX_COLS];
static struct up_col *uc = &up_cols[0];
static struct up_wq wqs[2];
struct up_wq *wq = wqs;
int wq_n = 2;
__thread int fill_capped, fill_gen_set;
const char *const updr_name[] = { "idle", "running", "done", "stopped", "failed" };

int compat_log_level = L_NOTICE;
void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)level; (void)tag; (void)fmt;
}

long long now_ms(void) { return 0; }
void nap_ms(int ms) { (void)ms; }
void pc_qs_attach(void) {}
void pc_qs_detach(void) {}
int qs_in(void) { return 0; }
void qs_out(int entered) { (void)entered; }

struct up_col *col_of(const char *col, size_t collen)
{
	return collen == 1 && col[0] == 'c' ? uc : NULL;
}

struct up_srv *pick(struct up_col *c, const struct up_srv *not)
{
	(void)not;
	return &c->srv[0];
}

struct up_srv *pick_in(struct up_col *c, const struct up_srv *not, uint32_t allow)
{
	(void)c; (void)not; (void)allow;
	return NULL;
}

static char ht_dummy;
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	(void)name; (void)nlen;
	return (pcache_htable_t *)&ht_dummy;
}

/* "far" belongs to another node */
int through_elsewhere(pcache_htable_t *ht, const char *col,
		size_t collen, const char *key, size_t kl)
{
	(void)ht; (void)col; (void)collen;
	return kl == 3 && !memcmp(key, "far", 3);
}

unsigned int pttl_ticks(long long ms) { return (unsigned int)(ms / 1000); }

long hash_record(const struct rv *v, unsigned char **out)
{
	(void)v;
	*out = malloc(3);
	memcpy(*out, "HRC", 3);
	return 3;
}

/* the workers: each post recorded, applied at once */
struct post {
	int w;
	char key[8], val[8];
	unsigned int exp;
	unsigned char fl;
};
static struct post posts[8];
static int nposts;

void post_done(int worker, const struct up_done *d)
{
	if (nposts < 8) {
		struct post *p = &posts[nposts++];

		p->w = worker;
		snprintf(p->key, sizeof p->key, "%.*s", (int)d->klen, d->key);
		snprintf(p->val, sizeof p->val, "%.*s", (int)d->vlen, d->val);
		p->exp = d->exp;
		p->fl = d->fl;
	}
	free(d->key);
	free(d->val);
	__atomic_sub_fetch(&uc->drain_inflight, 1, __ATOMIC_RELAXED);
}

/* ---- the scripted upstream: the replies in the order they are read ------- */
struct step {
	char t;                            /* '+', ':', '$', '_' nil, 'S' a SCAN page, 0 rc */
	long long n;
	const char *s;                     /* the text; a SCAN page: "cursor k1 k2 ..." */
	int rc;
};
static const struct step *script;
static int at, connects, closes, connect_fail;
static char sent[16][64];
static int nsent;

int uc_connect(struct uconn *c, long long dl)
{
	(void)dl;
	if (connect_fail)
		return -1;
	connects++;
	c->fd = 3;
	return 0;
}

void uc_close(struct uconn *c)
{
	if (c->fd >= 0)
		closes++;
	c->fd = -1;
}

int send_cmd(struct uconn *c, long long dl, int argc,
		const char *const *av, const size_t *al)
{
	size_t o = 0;
	int i;

	(void)c; (void)dl;
	if (nsent < 16 && !strcmp(av[0], "SCAN")) {
		for (i = 0; i < argc; i++)
			o += (size_t)snprintf(sent[nsent] + o, sizeof sent[0] - o, "%s%.*s",
				i ? " " : "", (int)al[i], av[i]);
		nsent++;
	}
	return 0;
}

static struct rv page_el[2], page_keys[8];
static char page_buf[128];

int read_reply(struct uconn *c, struct rv *v, long long dl)
{
	const struct step *s = &script[at++];

	(void)c; (void)dl;
	memset(v, 0, sizeof *v);
	if (s->rc)
		return s->rc;
	v->t = s->t;
	v->n = s->n;
	if (s->t == 'S') {
		char *w;
		int n = 0;

		snprintf(page_buf, sizeof page_buf, "%s", s->s);
		w = strtok(page_buf, " ");
		memset(page_el, 0, sizeof page_el);
		page_el[0].t = '$';
		page_el[0].s = w;
		page_el[0].len = strlen(w);
		while ((w = strtok(NULL, " ")) && n < 8) {
			memset(&page_keys[n], 0, sizeof page_keys[0]);
			page_keys[n].t = '$';
			page_keys[n].s = w;
			page_keys[n++].len = strlen(w);
		}
		page_el[1].t = '*';
		page_el[1].el = page_keys;
		page_el[1].nel = n;
		v->t = '*';
		v->el = page_el;
		v->nel = 2;
	} else if (s->s) {
		v->s = (char *)s->s;
		v->len = strlen(s->s);
		v->nel = s->t == '*' ? 2 : 0;
	}
	return 0;
}

void rv_free(struct rv *v) { (void)v; }

/* ---- the harness ------------------------------------------------------- */
static void fresh(void)
{
	memset(uc, 0, sizeof *uc);
	memcpy(uc->name, "c", 2);
	uc->nlen = 1;
	uc->nsrv = 1;
	uc->pat[0] = "p*";
	uc->patlen[0] = 2;
	uc->npat = 1;
	pthread_mutex_init(&uc->mx, NULL);
}

static int ctl(int stop, const char **msg)
{
	return pc_upstream_drain_ctl("c", 1, stop, msg);
}

static void join(void)
{
	pthread_join(uc->drain_thr, NULL);
	uc->drain_joinable = 0;
}

int main(void)
{
	const char *msg = NULL;

	/* A: sweep_due - the later of the key and byte caps; 0 for either is none */
	fresh();
	CHK(sweep_due(uc, 100, 50, 1 << 20) == 0, "A: no caps - go now (0)");
	uc->drain_rate = 100;
	CHK(sweep_due(uc, 100, 50, 0) == 600, "A: 50 keys at 100/s from t0 100 - 600");
	uc->drain_mb_rate = 1;
	CHK(sweep_due(uc, 100, 50, 2 << 20) == 2100,
		"A: 2 MB at 1 MB/s outweighs the keys - 2100");
	uc->drain_rate = 0;
	CHK(sweep_due(uc, 0, 1000000, 1 << 19) == 500, "A: the byte cap alone - 500");

	/* B: what a start or a stop refuses */
	fresh();
	CHK(pc_upstream_drain_ctl("zz", 2, 0, &msg) == -1 && strstr(msg, "no upstream"),
		"B: an unknown collection - refused");
	CHK(ctl(1, &msg) == -1 && strstr(msg, "no drain sweep is running"),
		"B: stop with none running - refused");
	uc->refuse = 1;
	CHK(ctl(0, &msg) == -1 && strstr(msg, "refuses writes"), "B: refuse - refused");
	uc->refuse = 0;
	uc->drain_state = UPDR_RUNNING;
	CHK(ctl(0, &msg) == -1 && strstr(msg, "already running"), "B: one running - refused");
	CHK(ctl(1, &msg) == 0 && uc->drain_stop == 1 && !strcmp(msg, "stopping"),
		"B: stop while running - the flag set");
	uc->drain_state = UPDR_DONE;
	uc->cluster = 1;
	CHK(ctl(0, &msg) == -1 && strstr(msg, "not mapped yet"),
		"B: a Redis Cluster with no slot map yet - refused");
	uc->cluster = 0;

	/* C: a sweep - two SCAN pages, every type, one too big, one another node's */
	{
		static const struct step c[] = {
			{ 'S', 0, "5 n s far", 0 },
			{ '+', 0, "none", 0 }, { ':', -2, NULL, 0 }, { '_', 0, NULL, 0 },
			{ '+', 0, "string", 0 }, { ':', 5000, NULL, 0 }, { '$', 0, "sv", 0 },
			{ 'S', 0, "0 big h l j", 0 },
			{ '+', 0, "string", 0 }, { ':', -1, NULL, 0 }, { 0, 0, NULL, -3 },
			{ '+', 0, "hash", 0 }, { ':', -1, NULL, 0 }, { '_', 0, NULL, 0 },
			{ '+', 0, "list", 0 }, { ':', -1, NULL, 0 }, { '_', 0, NULL, 0 },
			{ '+', 0, "ReJSON-RL", 0 }, { ':', 10000, NULL, 0 }, { '_', 0, NULL, 0 },
			{ '*', 0, "f", 0 },
			{ '$', 0, "{}", 0 },
		};

		script = c;
		wqs[0].efd = -1;
		wqs[1].efd = 5;
		uc->drain_stop = 1;
		uc->dr_errors = 7;
		uc->stop = 1;                  /* the end does not wait for the unapplied post */
		setenv("PERFCACHED_TEST_DRAIN_UNAPPLIED", "1", 1);
		CHK(ctl(0, &msg) == 0 && !strcmp(msg, "started") && uc->drain_joinable,
			"C: started");
		join();
		CHK(uc->drain_state == UPDR_DONE && at == (int)(sizeof c / sizeof c[0]) &&
			nsent == 2 && !strcmp(sent[0], "SCAN 0 MATCH p* COUNT 256") &&
			!strcmp(sent[1], "SCAN 5 MATCH p* COUNT 256"),
			"C: done - both pages read, the cursor carried (%s | %s)", sent[0], sent[1]);
		CHK(uc->dr_scanned == 5 && uc->dr_absent == 1 && uc->dr_wrongtype == 1 &&
			uc->dr_toobig == 1 && uc->dr_elsewhere == 1 && uc->dr_errors == 0,
			"C: 5 read, n absent, l a list, big too big, far elsewhere, no errors");
		CHK(connects == 2 && closes >= 1,
			"C: the connection closed after the too-big reply and dialled again");
		CHK(nposts == 3 && !strcmp(posts[0].key, "s") && !strcmp(posts[0].val, "sv") &&
			posts[0].exp == 5 && posts[0].fl == 0 &&
			!strcmp(posts[1].key, "h") && !strcmp(posts[1].val, "HRC") &&
			posts[1].fl == PCACHE_F_HASH &&
			!strcmp(posts[2].key, "j") && !strcmp(posts[2].val, "{}") &&
			posts[2].exp == 10 && posts[2].fl == PCACHE_F_JSON &&
			posts[0].w == 1 && posts[1].w == 1 && posts[2].w == 1,
			"C: s, h (its record), j posted with their expiries, to the one live worker");
		CHK(uc->dr_bytes == 7, "C: the bytes read - 2 + 3 + 2 (%lld)", uc->dr_bytes);
		CHK(uc->drain_inflight == 1,
			"C: PERFCACHED_TEST_DRAIN_UNAPPLIED - one post left unapplied");
	}

	/* D: an upstream that never answers - given up after ten failures running */
	uc->drain_inflight = 0;
	connect_fail = 1;
	CHK(ctl(0, &msg) == 0, "D: started");
	join();
	CHK(uc->drain_state == UPDR_FAILED && uc->dr_errors == 11 && uc->dr_scanned == 0,
		"D: failed after 11 errors, nothing read (%llu)", uc->dr_errors);

	printf("%s\n", fails ? "updraintest: FAILED" : "updraintest: passed");
	return fails != 0;
}

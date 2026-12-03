/* uprewarmtest.c - the re-warm (uprewarm.c): a gap's 't' names queued newest first and bounded, a
 * re-queued name copied, the pacer's budget and skips, and the held names saved and loaded back
 * in a temp dir (format, newest-first order, the bound, one shot).  The tables are stubbed. */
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
#include "uprewarm.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: what uprewarm.c calls ---------------------------------- */
int compat_log_level = L_NOTICE;
void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)level; (void)tag; (void)fmt;
}

static long long now;
long long now_ms(void) { return now; }

static int posted_all;
int inv_worker(void) { return 0; }
void inv_post_all(struct up_col *uc) { (void)uc; posted_all++; }
int qs_in(void) { return 7; }
void qs_out(int entered) { (void)entered; }

static char dummy_ht;
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	(void)name; (void)nlen;
	return (pcache_htable_t *)&dummy_ht;
}

static int tracked = 1;
struct up_srv *pick_rw(struct up_col *uc, uint32_t allow)
{
	(void)allow;
	return tracked ? &uc->srv[0] : NULL;
}

/* a read already brought "b" back; every other name is still missing */
int pcache_ht_shadow_peek(pcache_htable_t *ht, const str *key,
		unsigned char *rflags, unsigned char *mark, unsigned int *exp)
{
	(void)ht; (void)rflags; (void)mark; (void)exp;
	return key->len == 1 && key->s[0] == 'b' ? 0 : -1;
}

static char joined[16];
static int njoined, dispatch_seen;
int join_key(struct up_col *uc, const char *k, size_t kl,
		struct up_req *r, int own, int own_worker, int full)
{
	(void)r; (void)own; (void)own_worker; (void)full;
	if (njoined < (int)sizeof joined - 1 && kl == 1)
		joined[njoined++] = k[0];
	dispatch_seen += uc->rw_dispatch;
	return 0;
}

/* a shadow's copies: three with write ticks, one a marker */
int pcache_ht_iter_meta(pcache_htable_t *ht, pcache_iter_meta_cb cb, void *ctx)
{
	static const struct { const char *k; unsigned int wt; unsigned char fl; } recs[] = {
		{ "old", 10, 0 }, { "new", 30, 0 }, { "marker", 40, PCACHE_F_UPMARK }, { "mid", 20, 0 },
	};
	size_t i;

	(void)ht;
	for (i = 0; i < sizeof recs / sizeof recs[0]; i++) {
		str k = { (char *)recs[i].k, (int)strlen(recs[i].k) };
		struct pcache_rec_meta mt = { 0, recs[i].wt, recs[i].fl, 0 };

		if (cb(&k, NULL, &mt, ctx))
			break;
	}
	return 0;
}

/* upstream.c's own two helpers, as they are */
int rw_cmp_desc(const void *a, const void *b)
{
	unsigned int x = *(const unsigned int *)a, y = *(const unsigned int *)b;

	return x < y ? 1 : x > y ? -1 : 0;
}

int rw_room(struct up_col *uc)
{
	int nc;
	str *nr;

	if (uc->rw_n < uc->rw_cap)
		return 0;
	if (uc->rw_head && uc->rw_head >= uc->rw_n / 2) {
		memmove(uc->rw, uc->rw + uc->rw_head,
			(size_t)(uc->rw_n - uc->rw_head) * sizeof *uc->rw);
		uc->rw_n -= uc->rw_head;
		uc->rw_head = 0;
		return 0;
	}
	nc = uc->rw_cap ? uc->rw_cap * 2 : 1024;
	if (!(nr = realloc(uc->rw, (size_t)nc * sizeof *nr)))
		return -1;
	uc->rw = nr;
	uc->rw_cap = nc;
	return 0;
}

/* ---- the harness ------------------------------------------------------- */
static struct up_col uc;

static void fresh(void)
{
	int i;

	for (i = uc.rw_head; i < uc.rw_n; i++)
		free(uc.rw[i].s);
	free(uc.rw);
	memset(&uc, 0, sizeof uc);
	memcpy(uc.name, "c", 2);
	uc.nlen = 1;
	pthread_mutex_init(&uc.mx, NULL);
}

static int rw_is(int at, const char *s)
{
	return at < uc.rw_n && uc.rw[at].s && uc.rw[at].len == (int)strlen(s) &&
		!memcmp(uc.rw[at].s, s, strlen(s));
}

static void push_name(const char *s)
{
	rw_room(&uc);
	uc.rw[uc.rw_n].s = strdup(s);
	uc.rw[uc.rw_n].len = (int)strlen(s);
	uc.rw_n++;
}

static long fsize(const char *p)
{
	FILE *f = fopen(p, "rb");
	long n;

	if (!f)
		return -1;
	fseek(f, 0, SEEK_END);
	n = ftell(f);
	fclose(f);
	return n;
}

static void put_raw(const char *p, const unsigned char *b, size_t n)
{
	FILE *f = fopen(p, "wb");

	if (f) {
		fwrite(b, 1, n, f);
		fclose(f);
	}
}

int main(void)
{
	char dir[] = "/tmp/uprewarmtest.XXXXXX", path[256];

	if (!mkdtemp(dir)) {
		printf("  FAIL no temp dir\nuprewarmtest: FAILED\n");
		return 1;
	}
	snprintf(path, sizeof path, "%s/upstream-rewarm-c", dir);

	/* A: a gap's names - only the 't' ones, newest write first, at most rewarm_max */
	{
		str k[4] = { { strdup("x"), 1 }, { strdup("y"), 1 }, { strdup("z"), 1 }, { strdup("w"), 1 } };
		char mk[4] = { 't', 'g', 't', 't' };
		unsigned int wt[4] = { 5, 9, 7, 1 };
		struct inv_keys ik = { k, mk, wt, 4, 4 };
		int i;

		fresh();
		uc.rewarm_max = 2;
		now = 500;
		rewarm_queue(&uc, &ik);
		CHK(uc.rw_n == 2 && rw_is(0, "z") && rw_is(1, "x"),
			"A: t marks z(7) x(5) w(1), g y - z then x queued (%d)", uc.rw_n);
		CHK(uc.rw_dropped == 1 && uc.rw_runs == 1 && uc.rw_last_ms == 500,
			"A: w over rewarm_max - dropped; a run started; the pacer's clock set");
		CHK(!k[0].s && !k[2].s && k[1].s && k[3].s,
			"A: the queued names moved out of the gap's list, the rest left to free");
		for (i = 0; i < 4; i++)
			free(k[i].s);
	}

	/* B: one name re-queued - copied, counted; off or full - dropped */
	{
		char nm[] = "kk";

		fresh();
		CHK(rewarm_add_locked(&uc, nm, 2) == 0 && uc.rw_dropped == 1 && uc.rw_n == 0,
			"B: upstream_rewarm_max 0 - not queued, dropped");
		uc.rewarm_max = 2;
		CHK(rewarm_add_locked(&uc, nm, 2) == 1 && rw_is(0, "kk") && uc.rw[0].s != nm &&
			uc.rw_requeued == 1 && uc.rw_runs == 1,
			"B: queued as a copy - requeued 1, a run started");
		CHK(rewarm_add_locked(&uc, "q", 1) == 1 && uc.rw_runs == 1 &&
			rewarm_add_locked(&uc, "r", 1) == 0 && uc.rw_dropped == 2,
			"B: a second joins the run; a third over the bound - dropped");
	}

	/* C: the pacer - drain_rate a second, a name a read brought back skipped, the run reset */
	{
		fresh();
		uc.rewarm_max = 100;
		uc.drain_rate = 2;
		uc.nsrv = 1;
		uc.inv_all_pending = 1;
		push_name("a"); push_name("b"); push_name("c"); push_name("d");
		now = 1000;
		uc.rw_last_ms = 0;
		rewarm_tick(&uc);
		CHK(posted_all == 1 && uc.inv_all_pending == 0,
			"C: a gap pending from the start - applied by the tick");
		CHK(njoined == 2 && !memcmp(joined, "ac", 2) && uc.rw_head == 3 &&
			uc.rw_started == 2 && uc.rw_skipped == 1 && dispatch_seen == 2 &&
			uc.rw_dispatch == 0,
			"C: budget 2 - a and c fetched (routed to a tracked server), b skipped");
		rewarm_tick(&uc);
		CHK(njoined == 2, "C: no time passed - no budget, nothing fetched");
		tracked = 0;
		now = 2000;
		rewarm_tick(&uc);
		CHK(njoined == 2 && uc.rw_head == 3, "C: no server's tracking up - waits");
		tracked = 1;
		uc.srv[0].queued = 511;
		push_name("e");
		rewarm_tick(&uc);
		CHK(njoined == 3 && joined[2] == 'd' && uc.rw_head == 4,
			"C: 511 fetches queued - one more fits under the cap of 512");
		uc.srv[0].queued = 0;
		now = 3000;
		rewarm_tick(&uc);
		CHK(njoined == 4 && joined[3] == 'e' && uc.rw_n == 0 && uc.rw_head == 0,
			"C: the last fetched - the run is over, the list reset");
	}

	/* D: saved on a clean stop - the shadows' copies newest first, the queue's after, no marker */
	{
		fresh();
		uc.through = 1;
		uc.rewarm_max = 10;
		uc.nsrv = 1;
		uc.srv[0].shadow = (pcache_htable_t *)&dummy_ht;
		push_name("queued");
		rewarm_save(&uc, dir);
		/* 4-byte little-endian lengths: new mid old queued */
		CHK(fsize(path) == 4 * 4 + 3 + 3 + 3 + 6,
			"D: four names saved, the marker not (%ld bytes)", fsize(path));
		fresh();
		uc.through = 1;
		uc.rewarm_max = 10;
		now = 4000;
		rewarm_load(&uc, dir);
		CHK(uc.rw_n == 4 && rw_is(0, "new") && rw_is(1, "mid") && rw_is(2, "old") &&
			rw_is(3, "queued"),
			"D: loaded back newest first: new mid old, then the queue's name");
		CHK(uc.rw_runs == 1 && uc.rw_last_ms == 4000 && access(path, F_OK) != 0,
			"D: a run started, the file deleted (one shot)");
	}

	/* E: the bound, nothing held, and what is not ours */
	{
		static const unsigned char zero[] = { 0, 0, 0, 0 };
		static const unsigned char big[] = { 1, 0, 0, 0, 'k', 0x70, 0x11, 0x01, 0, 'z' };

		fresh();
		uc.through = 1;
		uc.rewarm_max = 2;
		uc.nsrv = 1;
		uc.srv[0].shadow = (pcache_htable_t *)&dummy_ht;
		rewarm_save(&uc, dir);
		CHK(fsize(path) == 4 * 2 + 3 + 3, "E: rewarm_max 2 - the two newest saved");
		fresh();
		uc.through = 1;
		uc.rewarm_max = 10;
		rewarm_save(&uc, dir);
		CHK(access(path, F_OK) != 0, "E: nothing held - the old file removed");
		uc.through = 0;
		put_raw(path, big, sizeof big);
		rewarm_load(&uc, dir);
		CHK(uc.rw_n == 0 && access(path, F_OK) == 0, "E: not write-through - not loaded");
		uc.through = 1;
		rewarm_load(&uc, dir);
		CHK(uc.rw_n == 1 && rw_is(0, "k") && access(path, F_OK) != 0,
			"E: a length past 64 KiB - the names before it kept, the rest not ours");
		fresh();
		uc.through = 1;
		uc.rewarm_max = 10;
		put_raw(path, zero, sizeof zero);
		rewarm_load(&uc, dir);
		CHK(uc.rw_n == 0 && uc.rw_runs == 0, "E: a zero length - nothing loaded, no run");
		uc.rewarm_max = 0;
		put_raw(path, big, sizeof big);
		rewarm_load(&uc, dir);
		CHK(uc.rw_n == 0 && access(path, F_OK) != 0,
			"E: the re-warm off - the file still deleted, nothing queued");
	}

	fresh();
	unlink(path);
	rmdir(dir);
	printf("%s\n", fails ? "uprewarmtest: FAILED" : "uprewarmtest: passed");
	return fails != 0;
}

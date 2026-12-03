/* uppasstest.c - the pass reader (uppass.c): pr_queue's bound and FIFO hand-off, and pr_main's
 * verdicts per job (no replica, an off one, waited too long, no answer, relayed, too large) with
 * its connection kept, closed after a failure and re-dialled when the slot's address moves.
 * pr_main runs on this thread; the connection and the writer's helpers are stubbed. */
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "uprespc.h"
#include "upstream.h"
#include "upstreamint.h"
#include "upwt.h"
#include "uppass.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the script: one row per job pr_main takes, in order --------------- */
struct step {
	int no_pick, off, connect_fail, rc;
};
static const struct step script[] = {
	{ 1, 0, 0, 0 },                    /* 1: no replica serves */
	{ 0, 1, 0, 0 },                    /* 2: the one picked is off */
	{ 0, 0, 0, 0 },                    /* 3: queued too long ago */
	{ 0, 0, 1, 0 },                    /* 4: the replica does not answer */
	{ 0, 0, 0, 0 },                    /* 5: relayed */
	{ 0, 0, 0, -3 },                   /* 6: the reply too large */
	{ 0, 0, 0, 0 },                    /* 7: relayed, a new connection */
	{ 0, 0, 0, 0 },                    /* 8: relayed, the slot's address moved first */
};
#define NJOBS (int)(sizeof script / sizeof script[0])

static struct up_col uc;
static struct up_wjob jobs[NJOBS + 3];
static int step_at = -1, freed, connects, closes, closes_at6;
static char outcome[NJOBS + 3][96];
static int job_no(const struct up_wjob *j) { return (int)(j - jobs); }

/* ---- the stubs ---------------------------------------------------------- */
__thread size_t rv_max;
static long long now;
long long now_ms(void) { return now; }

struct up_srv *pick(struct up_col *c, const struct up_srv *not)
{
	(void)not;
	step_at++;
	return script[step_at].no_pick ? NULL : &c->srv[0];
}

int srv_state(const struct up_srv *s)
{
	(void)s;
	return script[step_at].off ? PC_UPS_OFF : PC_UPS_SERVE;
}

long long wt_need_ms(const struct up_col *c) { (void)c; return 250; }

int uc_connect(struct uconn *c, long long dl)
{
	(void)dl;
	if (script[step_at].connect_fail)
		return -1;
	connects++;
	c->fd = 9;
	c->incarn = c->s->incarn;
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
	(void)c; (void)dl; (void)argc; (void)av; (void)al;
	return 0;
}

int read_reply_span(struct uconn *c, struct rv *v, long long dl,
		size_t *sp, size_t *ep)
{
	(void)dl;
	if (!c->buf) {
		c->buf = malloc(16);
		c->cap = 16;
	}
	memcpy(c->buf, "xx:7\r\n", 6);
	memset(v, 0, sizeof *v);
	v->t = ':';
	v->n = 7;
	*sp = 2;
	*ep = 6;
	return script[step_at].rc;
}

void rv_free(struct rv *v) { (void)v; }
long long reply_ival(const struct rv *v) { return v->n; }

void wt_fail(struct up_col *c, struct up_wjob *j, const char *msg)
{
	(void)c;
	snprintf(outcome[job_no(j)], sizeof outcome[0], "fail %s", msg);
}

void wt_finish(struct up_col *c, struct up_wjob *j, int wst,
		const char *val, size_t vlen, long long ival, struct up_rb *rb,
		int nrb)
{
	(void)c; (void)rb; (void)nrb;
	snprintf(outcome[job_no(j)], sizeof outcome[0], "done %d %.*s|%lld", wst,
		(int)vlen - 2, val, ival);
}

/* the last job freed ends the loop; the 7th moves the slot to another address */
void wt_job_free(struct up_wjob *j)
{
	freed++;
	if (job_no(j) == 5)
		closes_at6 = closes;
	if (job_no(j) == 6)
		uc.srv[0].incarn++;
	if (freed == NJOBS)
		uc.stop = 1;
}

static int has(int n, const char *s) { return strstr(outcome[n], s) != NULL; }

int main(void)
{
	int i;

	memcpy(uc.name, "c", 2);
	uc.nlen = 1;
	pthread_mutex_init(&uc.mx, NULL);
	pthread_cond_init(&uc.prcv, NULL);

	/* A: queued in order up to wq_max; one more is answered full, not queued */
	uc.wq_max = 2;
	pr_queue(&uc, &jobs[NJOBS + 1]);
	pr_queue(&uc, &jobs[NJOBS + 2]);
	CHK(uc.pr_n == 2 && uc.pr_head == &jobs[NJOBS + 1] && uc.pr_tail == &jobs[NJOBS + 2] &&
		jobs[NJOBS + 1].next == &jobs[NJOBS + 2] && !jobs[NJOBS + 2].next,
		"A: two queued, first in first");
	pr_queue(&uc, &jobs[NJOBS]);
	CHK(uc.pr_n == 2 && uc.wt_qfull == 1 && freed == 1 && has(NJOBS, "queue is full"),
		"A: a third over wq_max - answered full, freed, counted");

	/* B: pr_main takes each job in turn */
	uc.pr_head = uc.pr_tail = NULL;
	uc.pr_n = 0;
	freed = 0;
	uc.wq_max = 64;
	uc.timeout_ms = 1000;
	uc.pass_max = 4096;
	now = 10000;
	for (i = 1; i <= NJOBS; i++) {
		jobs[i - 1].t0 = i == 3 ? now - 800 : now;
		pr_queue(&uc, &jobs[i - 1]);
	}
	pr_main(&uc);
	CHK(rv_max == 4096, "B: the replies bounded by upstream_pass_max_kb");
	CHK(has(0, "no upstream serves reads") && has(1, "no upstream serves reads"),
		"B: no replica picked, or one off - not passed");
	CHK(has(2, "waited too long") && uc.wt_qexpired == 1,
		"B: queued 800 ms ago of 1000 - under the quarter left, expired");
	CHK(has(3, "did not answer"), "B: the connect failed - not passed");
	CHK(!strcmp(outcome[4], "done 0 :7|7"),
		"B: relayed - DONE with the reply's own bytes and its number (%s)", outcome[4]);
	CHK(has(5, "larger than upstream_pass_max_kb") && closes_at6 == 1,
		"B: a reply over the bound - failed, the connection closed");
	CHK(!strcmp(outcome[6], "done 0 :7|7") && !strcmp(outcome[7], "done 0 :7|7") &&
		connects == 3 && closes == 3,
		"B: re-dialled after the close and after the address moved (connects %d, closes %d)",
		connects, closes);
	CHK(uc.pr_n == 0 && !uc.pr_head && !uc.pr_tail && freed == NJOBS,
		"B: every job taken and freed, the queue empty");

	printf("%s\n", fails ? "uppasstest: FAILED" : "uppasstest: passed");
	return fails != 0;
}

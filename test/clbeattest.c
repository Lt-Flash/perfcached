/* clbeattest.c - the heartbeat watchdog (clbeat.c), its thread driven step by step on a fake clock
 * (nanosleep overridden): the overdue re-send (BEAT_OVERDUE_MS), the apply stall and its recovery,
 * the grace after the process was stopped, an apply ring busy or backlogged. */
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include "compat/dprint.h"
#include "cluster.h"
#include "clapply.h"
#include "clmemb.h"
#include "clwire.h"
#include "clstate.h"
#include "clbeat.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock, the beat frames, the node's state, the apply backlog ---- */
struct cl_state cl_C;
static long long now = 10000000, step = 250, sent_ms;
static volatile int stop;
static int left, stalled, n_patch, n_alive, n_malive;
static size_t alen = 40, mlen = 30;
static unsigned int backlog;
static char logbuf[4096];
int compat_log_level = L_NOTICE;

long long cl_now_ms(void) { return now; }
int pc_node_stalled(void) { return stalled; }
void pc_node_set_stalled(int on) { stalled = on; }
int pc_node_state(void) { return PC_NST_READY; }
int pc_node_reason(void) { return 0; }
const char *pc_node_state_name(int st) { (void)st; return "READY"; }
unsigned int clapply_backlog(const struct clapply *a, int idx) { (void)a; (void)idx; return backlog; }
long long clwire_sent_ms(const struct clwire *w) { (void)w; return sent_ms; }
void clwire_mark_sent(struct clwire *w, long long t) { (void)w; sent_ms = t; }
void clwire_beat_take(struct clwire *w, unsigned char *a, size_t *al, unsigned char *ma, size_t *ml)
{
	(void)w;
	memset(a, 'a', alen);
	memset(ma, 'm', mlen);
	*al = alen;
	*ml = mlen;
}
int clmemb_alive_patch_state(unsigned char *buf, size_t len, int nstate, int nreason)
{
	(void)buf; (void)len; (void)nstate; (void)nreason;
	n_patch++;
	return 0;
}
int ctl_send(const unsigned char *pt, size_t n)
{
	(void)n;
	n_alive += pt[0] == 'a';
	n_malive += pt[0] == 'm';
	return 0;
}
void compat_log(int level, const char *tag, const char *fmt, ...)
{
	size_t w = strlen(logbuf);
	va_list ap;

	(void)level; (void)tag;
	if (w + 512 > sizeof logbuf)
		return;
	va_start(ap, fmt);
	vsnprintf(logbuf + w, sizeof logbuf - w, fmt, ap);
	va_end(ap);
}

/* the thread's 250 ms sleep: the clock moves a step, and the n-th step is the last pass */
int nanosleep(const struct timespec *req, struct timespec *rem)
{
	(void)req; (void)rem;
	now += step;
	if (--left <= 0)
		stop = 1;
	return 0;
}

static void run(int n)
{
	n_patch = n_alive = n_malive = 0;
	left = n;
	stop = 0;
	pc_cluster_beat_thread(&stop);
}

/* the cluster thread stamped its progress @idle ms before the next pass */
static void progress(long long idle) { C.prog_ms = now + step - idle; }

int main(void)
{
	long long t;
	int i;

	/* ---- A: the overdue re-send - the last stored beat, both frames, counted */
	sent_ms = now;
	run(6);
	CHK(n_alive == 0, "A: 1500 ms since the last beat: nothing re-sent");
	run(1);
	CHK(n_alive == 1 && n_malive == 1 && n_patch == 0 && C.st.hb_watchdog == 1 && sent_ms == now,
		"A: 1750 ms (past %d): the alive and the master's beat re-sent, counted, the send stamped", 1600);
	sent_ms = now + step - 1599;
	run(1);
	CHK(n_alive == 0, "A: 1599 ms: not overdue");
	sent_ms = now + step - 1600;
	run(1);
	CHK(n_alive == 1, "A: 1600 ms: overdue");
	alen = 0;
	sent_ms = 0;
	run(1);
	CHK(n_alive == 0 && C.st.hb_watchdog == 2, "A: nothing built yet (joining): nothing sent, not counted");
	alen = 40;

	/* ---- B: the apply stall - the detector off, the limit, the beat that says so at once */
	sent_ms = now;
	progress(100000);
	run(1);
	CHK(!stalled, "B: apply_stall_ms 0: the detector is off");
	pc_cluster_set_apply_stall_ms(2000);
	sent_ms = now;
	progress(1999);
	run(1);
	CHK(!stalled && n_alive == 0, "B: no progress for 1999 ms: not stalled");
	t = now + step - 2000;
	progress(2000);
	sent_ms = now;
	run(1);
	CHK(stalled && C.stall_since_ms == t && C.st.apply_stalls == 1 && n_alive == 1 && n_patch == 1 && n_malive == 0,
		"B: 2000 ms: STALLED - the beat goes now (patched), not the master's claim");
	CHK(strstr(logbuf, "no progress for 2000 ms (last seen between duties)") != NULL,
		"B: said once, with what the thread was doing");
	C.prog_what = PC_PROG_DGRAM;
	sent_ms = now + step;
	run(1);
	CHK(stalled && n_alive == 0 && C.st.apply_stalls == 1 && C.st.apply_stall_ms_max == 2250,
		"B: still stalled: no extra beat, counted once, the longest 2250 ms");

	/* ---- C: moving again - released after the limit steady */
	C.prog_ms = now + 1000000;
	sent_ms = now + 100000;
	run(7);
	CHK(stalled, "C: moving for 1750 ms: still STALLED (the limit is 2000)");
	run(1);
	CHK(!stalled && strstr(logbuf, "moving again - stalled for 2250 ms, steady for 2000 ms"),
		"C: 2000 ms steady: released, and said");

	/* ---- D: the beat thread itself away over 1 s - a second's grace */
	logbuf[0] = 0;
	C.prog_ms = now - 100000;
	step = 1500;
	run(1);
	CHK(!stalled, "D: this thread was away 1500 ms (the process was stopped): not judged");
	step = 250;
	run(3);
	CHK(!stalled, "D: 750 ms into the grace: still not judged");
	run(1);
	CHK(stalled, "D: the grace over: STALLED");
	C.prog_ms = now + 1000000;
	run(9);
	CHK(!stalled, "D: (moving again)");

	/* ---- E: one apply ring on one item too long, or a backlog it never takes */
	C.ap.n = 1;
	t = now + step - 2000;
	C.ap.ring[0].busy_since_ms = t;
	logbuf[0] = 0;
	run(1);
	CHK(stalled && C.stall_since_ms == t && strstr(logbuf, "(last seen an apply thread with records queued)"),
		"E: a ring busy on one item 2000 ms, the receiver fine: STALLED, named the apply thread");
	C.ap.ring[0].busy_since_ms = 0;
	run(9);
	CHK(!stalled, "E: (the ring moved)");
	backlog = 3;
	run(1);
	t = now;
	CHK(!stalled && C.ap.ring[0].wait_since_ms == t, "E: a backlog first seen: stamped, not judged");
	for (i = 0; i < 7; i++)
		run(1);
	CHK(!stalled, "E: untaken for 1750 ms: not yet");
	run(1);
	CHK(stalled && C.stall_since_ms == t, "E: untaken for 2000 ms: STALLED from the first sighting");
	backlog = 0;
	run(1);
	CHK(C.ap.ring[0].wait_since_ms == 0, "E: the ring empty: the sighting cleared");

	printf("clbeattest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

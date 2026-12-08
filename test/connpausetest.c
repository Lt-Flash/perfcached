/* connpausetest.c - the held-back connection lists (connpause.c): paused publishers, output-paused
 * readers, writers held on a full WAL ring and replies held for a WAL sync - each list's link
 * (never twice), unlink, resume (served in order, closed on a protocol or write error, on a quit
 * with nothing left, as a slow consumer past output_stall_s, on a failed sync) and its counters.
 * The worker's calls (take, serve, flush, destroy, epoll) and the WAL and pub/sub gauges are stubbed. */
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include "compat/dprint.h"
#include "obs.h"
#include "proto.h"
#include "protoint.h"
#include "protostate.h"
#include "pubsub.h"
#include "wal.h"
#include "connacc.h"
#include "connpause.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs --------------------------------------------------------- */
#define NC 4
static struct pc_conn conns[NC];
static int idx(const struct pc_conn *c) { return (int)(c - conns); }

int compat_log_level = L_NOTICE;
static int notices;
void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)tag; (void)fmt;
	if (level == L_NOTICE)
		notices++;
}

__thread unsigned int conn_now;
__thread unsigned long long pc_wal_tl_seq;
static long long now_us;
long long deny_now(void) { return now_us; }
int conn_log_ok(void) { return 1; }
const char *pc_obs_conn_addr(void *row) { (void)row; return "10.0.0.9:5000"; }

static int pressed[NC];                /* 1: its queues still pressed */
static int pause_notes;
int pc_pubsub_pressure_take(uint64_t *mask)
{
	if (mask)
		mask[0] = 0;
	return 0;
}
static int pressing = 1;               /* what a new pause's first wait sees */
int pc_pubsub_pressure_wait(const uint64_t *mask)
{
	/* mask[0] names its connection once paused (set by the test) */
	if (!mask[0])
		return !pressing;
	return !pressed[mask[0] - 1];
}
void pc_pubsub_pause_note(void) { pause_notes++; }

static int tight, sync_mode, wal_failed, kicks;
static unsigned long long synced_low;
int pc_wal_tight(int resume) { (void)resume; return tight; }
int pc_wal_sync_mode(void) { return sync_mode; }
unsigned long long pc_wal_synced_low(void) { return synced_low; }
int pc_wal_failed(void) { return wal_failed; }
void pc_wal_kick_wanted(void) { kicks++; }

static int take_rc[NC], plain_rc[NC], flush_rc[NC];
static char served[16], taken[16], destroyed[16];
static const char *why[NC];
static int ep_mods, ep_last_in, ur_ev;

static void note(char *s, size_t n, const struct pc_conn *c)
{
	size_t l = strlen(s);

	if (l < n - 1)
		s[l] = (char)('a' + idx(c));
}
int conn_take(struct pc_conn *c, const char *buf, size_t n)
{
	(void)buf; (void)n;
	note(taken, sizeof taken, c);
	return take_rc[idx(c)];
}
int process_plaintext(struct pc_conn *c)
{
	note(served, sizeof served, c);
	return plain_rc[idx(c)];
}
int conn_flush(struct pc_conn *c) { return flush_rc[idx(c)]; }
void conn_destroy(struct pc_conn *c)
{
	note(destroyed, sizeof destroyed, c);
	why[idx(c)] = c->why;
	c->dead = 1;
}
int epoll_ctl(int epfd, int op, int fd, struct epoll_event *event)
{
	(void)epfd; (void)fd;
	if (op == EPOLL_CTL_MOD) {
		ep_mods++;
		ep_last_in = (event->events & EPOLLIN) != 0;
	}
	return 0;
}
void ur_events(struct pc_conn *c) { (void)c; ur_ev++; }

/* ---- the harness ------------------------------------------------------- */
static struct pc_conn *C(int i)
{
	struct pc_conn *c = &conns[i];

	memset(c, 0, sizeof *c);
	c->ep = 3;
	c->fd = 20 + i;
	take_rc[i] = plain_rc[i] = flush_rc[i] = 0;
	why[i] = NULL;
	return c;
}

static void clear_logs(void)
{
	served[0] = taken[0] = destroyed[0] = 0;
}

int main(void)
{
	struct pc_conn *a, *b, *c, *d;

	/* A: paused publishers */
	a = C(0);
	b = C(1);
	c = C(2);
	CHK(conn_pause(a) == 1 && a->ps_paused && a->pause_mask && pc_conn_paused_open() == 1 &&
		ep_mods == 1 && !ep_last_in && pause_notes == 1,
		"A: paused - listed, its input off, counted");
	a->pause_mask[0] = 1;
	CHK(conn_pause(a) == 1 && pc_conn_paused_open() == 1, "A: paused again - never listed twice");
	pressing = 0;
	CHK(conn_pause(b) == 0 && !b->ps_paused && pc_conn_paused_open() == 1,
		"A: drained while answered - not paused");
	pressing = 1;
	conn_pause(b);
	b->pause_mask[0] = 2;
	conn_pause(c);
	c->pause_mask[0] = 3;
	pause_unlink(b);
	CHK(!b->ps_paused && !b->pause_mask && pc_conn_paused_open() == 2, "A: b unlinked");
	pause_unlink(b);
	CHK(pc_conn_paused_open() == 2, "A: unlinked twice - counted once");
	pressed[0] = 1;
	pressed[2] = 0;
	c->close_after = 1;
	clear_logs();
	pc_conn_resume_paused();
	CHK(a->ps_paused && !c->ps_paused && !c->pause_mask && pc_conn_paused_open() == 1 &&
		!strcmp(served, "c") && ep_last_in == 1 && !strcmp(destroyed, "c") &&
		!strcmp(why[2], "quit"),
		"A: a still pressed stays; c drained - input on, served, closed (quit, nothing left)");
	pressed[0] = 0;
	a->ep = -1;
	take_rc[0] = -1;
	clear_logs();
	pc_conn_resume_paused();
	CHK(!strcmp(taken, "a") && !served[0] && !strcmp(why[0], "protocol error") &&
		pc_conn_paused_open() == 0 && ur_ev == 1,
		"A: io_uring - re-armed, its held input taken; a protocol error closes it");

	/* B: output-paused readers */
	a = C(0);
	b = C(1);
	c = C(2);
	conn_now = 100;
	a->out_len = 5u << 20;
	out_pause(a);
	out_pause(a);
	CHK(a->out_paused && a->out_pauses_n == 1 && a->out_progress == 100 && notices == 1 &&
		pc_conn_out_paused_open() == 1, "B: paused once - said once, its progress clock set");
	out_pause(b);
	out_pause(c);
	{
		struct pc_out_pause_stats st;

		pc_conn_out_pause_stats(&st);
		CHK(st.paused_now == 3 && st.pauses == 3 && st.stall_kills == 0, "B: stats - 3 now, 3 in all");
	}
	out_unlink(c);
	CHK(pc_conn_out_paused_open() == 2 && !c->out_paused, "B: c unlinked");
	b->out_len = 100;
	b->close_after = 0;
	conn_now = 110;
	clear_logs();
	pc_conn_resume_out();
	CHK(a->out_paused && !b->out_paused && !strcmp(taken, "b") && pc_conn_out_paused_open() == 1,
		"B: a still past PC_OUT_RESUME_AT inside the stall window stays; b drained - served");
	conn_now = 100 + (unsigned int)pc_output_stall_s;
	clear_logs();
	pc_conn_resume_out();
	{
		struct pc_out_pause_stats st;

		pc_conn_out_pause_stats(&st);
		CHK(!strcmp(destroyed, "a") && strstr(why[0], "slow consumer") && st.stall_kills == 1 &&
			st.paused_now == 0 && pc_conn_out_paused_open() == 0,
			"B: output_stall_s with no progress - closed as a slow consumer");
	}
	b = C(1);
	out_pause(b);
	flush_rc[1] = -1;
	clear_logs();
	pc_conn_resume_out();
	CHK(!strcmp(destroyed, "b") && !strcmp(why[1], "write error"), "B: the flush failed - closed");

	/* C: writers held on a full WAL ring */
	a = C(0);
	b = C(1);
	c = C(2);
	wal_pause(a);
	wal_pause(b);
	wal_pause(a);
	wal_pause(c);
	CHK(pc_conn_wal_paused_open() == 3, "C: three held (twice is once)");
	wal_unlink(b);
	{
		unsigned long long now, pauses;

		pc_conn_wal_pause_stats(&now, &pauses);
		CHK(now == 2 && pauses == 3, "C: stats - 2 held now, 3 in all");
	}
	tight = 1;
	clear_logs();
	pc_conn_resume_wal();
	CHK(!served[0] && pc_conn_wal_paused_open() == 2, "C: the ring still tight - none resumed");
	tight = 0;
	c->dead = 1;
	plain_rc[0] = 0;
	pc_conn_resume_wal();
	CHK(!strcmp(served, "a") && !a->wal_paused && pc_conn_wal_paused_open() == 0 && !c->wal_paused,
		"C: room again - a served; dead c off the list and the count at once");
	wal_unlink(c);
	CHK(pc_conn_wal_paused_open() == 0, "C: its destroy's unlink then takes nothing more - 0");

	/* D: replies held for a WAL sync */
	a = C(0);
	b = C(1);
	c = C(2);
	d = C(3);
	sync_mode = 0;
	a->sync_want = 10;
	sync_note(a);
	CHK(!a->sync_held, "D: no fsync = sync - never held");
	sync_mode = 1;
	synced_low = 10;
	sync_note(a);
	CHK(!a->sync_held, "D: already synced past it - not held");
	synced_low = 5;
	now_us = 1000;
	a->out_len = 33;
	sync_note(a);
	CHK(a->sync_held && a->sync_seq == 10 && a->sync_from == 33 && kicks == 1 &&
		pc_conn_sync_held_open() == 1, "D: held from byte 33 until seq 10, a sync kicked");
	pc_wal_tl_seq = 12;
	sync_note(a);
	CHK(a->sync_seq == 12 && a->sync_from == 33 && pc_conn_sync_held_open() == 1,
		"D: a later write by a completion - its seq raised, still one hold");
	pc_wal_tl_seq = 0;
	b->sync_want = 20;
	sync_note(b);
	c->sync_want = 8;
	sync_note(c);
	d->sync_want = 9;
	sync_note(d);
	synced_low = 12;
	clear_logs();
	c->close_after = 1;
	pc_conn_resume_sync();
	CHK(!strcmp(destroyed, "c") && !strcmp(why[2], "quit") && b->sync_held,
		"D: synced to 12 - a, c, d flushed (c quits), b still held");
	sync_unlink(a);
	sync_unlink(c);
	now_us = 1500;
	sync_unlink(d);
	{
		unsigned long long now, holds, ms;

		pc_conn_sync_stats(&now, &holds, &ms);
		CHK(now == 1 && holds == 4 && ms == 500 &&
			pc_conn_sync_held_open() == 1,
			"D: stats - 1 held, 4 in all, the held time summed: 0 + 0 + 500 (%llu)", ms);
	}
	wal_failed = 1;
	clear_logs();
	pc_conn_resume_sync();
	CHK(!strcmp(destroyed, "b") && strstr(why[1], "storage failed") && kicks >= 5,
		"D: the WAL failed short of b's writes - closed, its replies never sent");

	printf("%s\n", fails ? "connpausetest: FAILED" : "connpausetest: passed");
	return fails != 0;
}

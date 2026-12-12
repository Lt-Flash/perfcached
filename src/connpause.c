/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* connpause.c - moved out of proto.c: the connections a worker holds back - paused publishers,
 * replies outrunning the socket, writers held on a full WAL ring, replies held for a sync -
 * each a list with its link, unlink and once-a-turn resume pass.  Worker thread only. */
#include <stdlib.h>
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

/* ---- a connection whose replies outrun its socket ----------------------
 * input is OFF while paused for output or for a full pub/sub queue: see conn_input_off */
static __thread struct pc_conn *outp_head;
static __thread int outp_here;
static unsigned long long outp_now_all, outp_pauses_all, outp_stalls_all;
/* writers held while this worker's WAL ring is nearly full */
static __thread struct pc_conn *walp_head;
static __thread int walp_here;
static __thread struct pc_conn *synch_head;
static __thread int synch_here;
static unsigned long long synch_now_all, synch_holds_all, synch_ms_all;
static unsigned long long walp_now_all, walp_pauses_all;
int pc_output_stall_s = 30;

/* paused publishers (pubsub.h): a command that left a worker's queue at half its cap stops
 * its connection's input until every queue it pressed is below a quarter (50 ms re-check) */
static __thread struct pc_conn *paused_head;
static __thread int paused_here;

void pause_set_events(struct pc_conn *c)
{
	struct epoll_event ev;

	if (c->ep < 0) {                   /* io_uring: cancel or re-arm */
		ur_events(c);
		return;
	}
	ev.events = conn_ev_in(c) | (c->want_write ? EPOLLOUT : 0);
	ev.data.ptr = c;
	epoll_ctl(c->ep, EPOLL_CTL_MOD, c->fd, &ev);
}

int conn_pause(struct pc_conn *c)
{
	uint64_t *mask;

	if (c->ps_paused) {                /* already waiting: never listed twice */
		pc_pubsub_pressure_take(NULL);
		return 1;
	}
	mask = malloc(PC_PS_MASK_WORDS * sizeof *mask);
	if (!mask) {
		pc_pubsub_pressure_take(NULL); /* the cap still bounds it */
		return 0;
	}
	pc_pubsub_pressure_take(mask);
	if (pc_pubsub_pressure_wait(mask)) {
		free(mask);                    /* drained while it was answered */
		return 0;
	}
	c->pause_mask = mask;
	c->ps_paused = 1;
	c->pause_next = paused_head;
	paused_head = c;
	paused_here++;
	pause_set_events(c);
	pc_pubsub_pause_note();
	return 1;
}

void pause_unlink(struct pc_conn *c)
{
	struct pc_conn **pp;

	if (!c->ps_paused)
		return;
	for (pp = &paused_head; *pp; pp = &(*pp)->pause_next)
		if (*pp == c) {
			*pp = c->pause_next;
			break;
		}
	c->pause_next = NULL;
	c->ps_paused = 0;
	free(c->pause_mask);
	c->pause_mask = NULL;
	paused_here--;
}

int pc_conn_paused_open(void)
{
	return paused_here;
}

void pc_conn_resume_paused(void)
{
	struct pc_conn *c, *next, *list = paused_head;

	/* taken whole: a connection resumed below can pause again, onto a
	 * list this walk is no longer reading */
	paused_head = NULL;
	for (c = list; c; c = next) {
		next = c->pause_next;
		c->pause_next = NULL;
		if (!pc_pubsub_pressure_wait(c->pause_mask)) {
			c->pause_next = paused_head;
			paused_head = c;
			continue;
		}
		c->ps_paused = 0;
		free(c->pause_mask);
		c->pause_mask = NULL;
		paused_here--;
		pause_set_events(c);
		/* serve what it sent while paused, in order; conn_take first opens raw records an
		 * io_uring receive delivered before its cancel took */
		if ((c->ep < 0 ? conn_take(c, NULL, 0) : process_plaintext(c)) < 0) {
			c->why = "protocol error";
			conn_destroy(c);
			continue;
		}
		if (conn_flush(c) < 0) {
			c->why = "write error";
			conn_destroy(c);
			continue;
		}
		if (c->close_after && !c->out_len && c->wire_off >= c->wire_len) {
			if (!c->why)
				c->why = "quit";
			conn_destroy(c);
		}
	}
}

/* off the output-paused list (a destroy, or the resume pass) */
void out_unlink(struct pc_conn *c)
{
	struct pc_conn **pp;

	if (!c->out_paused)
		return;
	for (pp = &outp_head; *pp; pp = &(*pp)->outp_next)
		if (*pp == c) {
			*pp = c->outp_next;
			break;
		}
	c->outp_next = NULL;
	c->out_paused = 0;
	outp_here--;
	__atomic_sub_fetch(&outp_now_all, 1, __ATOMIC_RELAXED);
}

void out_pause(struct pc_conn *c)
{
	if (c->out_paused)
		return;
	/* the first time a connection is held back is said - once, within the
	 * connection-log budget; how often is in its disconnect line */
	if (!c->out_pauses_n++ && conn_log_ok())
		LM_NOTICE("throttling client %s: %u MB of replies unread - its "
			"further requests wait until they drain\n",
			pc_obs_conn_addr(c->obs),
			(unsigned int)(out_pending(c) >> 20));
	c->out_paused = 1;
	c->out_progress = conn_now;
	c->outp_next = outp_head;
	outp_head = c;
	outp_here++;
	__atomic_add_fetch(&outp_now_all, 1, __ATOMIC_RELAXED);
	__atomic_add_fetch(&outp_pauses_all, 1, __ATOMIC_RELAXED);
	pause_set_events(c);               /* input off: no EPOLLIN, receive cancelled */
}

int pc_conn_out_paused_open(void)
{
	return outp_here;
}

/* a writer held until this worker's WAL ring has room again */
void wal_pause(struct pc_conn *c)
{
	if (c->wal_paused)
		return;
	c->wal_paused = 1;
	c->walp_next = walp_head;
	walp_head = c;
	walp_here++;
	__atomic_add_fetch(&walp_now_all, 1, __ATOMIC_RELAXED);
	__atomic_add_fetch(&walp_pauses_all, 1, __ATOMIC_RELAXED);
	pause_set_events(c);               /* input off */
}

void wal_unlink(struct pc_conn *c)
{
	struct pc_conn **pp;

	if (!c->wal_paused)
		return;
	for (pp = &walp_head; *pp; pp = &(*pp)->walp_next)
		if (*pp == c) {
			*pp = c->walp_next;
			break;
		}
	c->walp_next = NULL;
	c->wal_paused = 0;
	walp_here--;
	__atomic_sub_fetch(&walp_now_all, 1, __ATOMIC_RELAXED);
}

int pc_conn_wal_paused_open(void)
{
	return walp_here;
}

void pc_conn_wal_pause_stats(unsigned long long *now, unsigned long long *pauses)
{
	*now = __atomic_load_n(&walp_now_all, __ATOMIC_RELAXED);
	*pauses = __atomic_load_n(&walp_pauses_all, __ATOMIC_RELAXED);
}

/* once a turn, with the ring half free: every writer it held is served from where it
 * stopped; the list is taken whole, as one served here can pause again */
void pc_conn_resume_wal(void)
{
	struct pc_conn *c, *next, *list = walp_head;

	if (!list || pc_wal_tight(1))
		return;
	walp_head = NULL;
	for (c = list; c; c = next) {
		next = c->walp_next;
		c->walp_next = NULL;
		if (!c->wal_paused)
			continue;
		c->wal_paused = 0;
		walp_here--;
		__atomic_sub_fetch(&walp_now_all, 1, __ATOMIC_RELAXED);
		if (c->dead)
			continue;              /* off the list and the count; destroyed later */
		/* what it sent meanwhile first: a receive armed before it could
		 * pause again would add to the held input every round (io_uring) */
		if ((c->ep < 0 ? conn_take(c, NULL, 0) : process_plaintext(c)) < 0) {
			c->why = "protocol error";
			conn_destroy(c);
			continue;
		}
		pause_set_events(c);
		if (conn_flush(c) < 0) {
			c->why = "write error";
			conn_destroy(c);
			continue;
		}
		if (c->close_after && !c->out_len && c->wire_off >= c->wire_len) {
			if (!c->why)
				c->why = "quit";
			conn_destroy(c);
		}
	}
}

/* fsync = sync: a reply staged after a write this connection logged, or one this worker logged
 * outside any connection's turn, waits with all after it until the device has synced it */
void sync_note(struct pc_conn *c)
{
	unsigned long long w = c->sync_want;

	if (pc_wal_tl_seq > w)             /* a completion's write: whose reply is not known */
		w = pc_wal_tl_seq;
	if (w <= c->sync_seq || !pc_wal_sync_mode() || w <= pc_wal_synced_low())
		return;
	if (!c->sync_held) {
		c->sync_held = 1;
		c->sync_from = c->out_len;
		c->sync_t0_us = deny_now();
		c->sync_next = synch_head;
		synch_head = c;
		synch_here++;
		__atomic_add_fetch(&synch_now_all, 1, __ATOMIC_RELAXED);
		__atomic_add_fetch(&synch_holds_all, 1, __ATOMIC_RELAXED);
	}
	c->sync_seq = w;
	pc_wal_kick_wanted();
}

void sync_unlink(struct pc_conn *c)
{
	struct pc_conn **pp;

	if (!c->sync_held)
		return;
	for (pp = &synch_head; *pp; pp = &(*pp)->sync_next)
		if (*pp == c) {
			*pp = c->sync_next;
			break;
		}
	c->sync_next = NULL;
	c->sync_held = 0;
	synch_here--;
	__atomic_sub_fetch(&synch_now_all, 1, __ATOMIC_RELAXED);
	__atomic_add_fetch(&synch_ms_all, (unsigned long long)(deny_now() -
		c->sync_t0_us), __ATOMIC_RELAXED);
}

int pc_conn_sync_held_open(void)
{
	return synch_here;
}

void pc_conn_sync_stats(unsigned long long *now, unsigned long long *holds,
		unsigned long long *hold_ms)
{
	*now = __atomic_load_n(&synch_now_all, __ATOMIC_RELAXED);
	*holds = __atomic_load_n(&synch_holds_all, __ATOMIC_RELAXED);
	*hold_ms = __atomic_load_n(&synch_ms_all, __ATOMIC_RELAXED);
}

/* once a turn: a connection whose held writes are synced sends its replies; if the device
 * refused, no held reply is ever sent - the connection closes, its writes uncertain */
void pc_conn_resume_sync(void)
{
	struct pc_conn *c, *next;
	unsigned long long lo;

	if (!synch_head)
		return;
	lo = pc_wal_synced_low();
	for (c = synch_head; c; c = next) {
		next = c->sync_next;
		if (c->dead)
			continue;
		if (pc_wal_failed() && lo < c->sync_seq) {
			c->why = "the WAL's storage failed before its writes were synced";
			conn_destroy(c);
			continue;
		}
		if (lo < c->sync_seq)
			continue;
		if (conn_flush(c) < 0) {
			c->why = "write error";
			conn_destroy(c);
			continue;
		}
		if (c->close_after && !c->out_len && c->wire_off >= c->wire_len) {
			if (!c->why)
				c->why = "quit";
			conn_destroy(c);
		}
	}
	if (synch_head)
		pc_wal_kick_wanted();          /* a sync short of them: the next one kicks again */
}

void pc_conn_out_pause_stats(struct pc_out_pause_stats *st)
{
	st->paused_now = __atomic_load_n(&outp_now_all, __ATOMIC_RELAXED);
	st->pauses = __atomic_load_n(&outp_pauses_all, __ATOMIC_RELAXED);
	st->stall_kills = __atomic_load_n(&outp_stalls_all, __ATOMIC_RELAXED);
}

/* once a turn: a paused connection drained below PC_OUT_RESUME_AT is served again, one
 * stalled for output_stall_s is closed as a slow consumer; the list is taken whole */
void pc_conn_resume_out(void)
{
	struct pc_conn *c, *next, *list = outp_head;

	outp_head = NULL;
	for (c = list; c; c = next) {
		next = c->outp_next;
		c->outp_next = NULL;
		if (!c->out_paused || c->dead)
			continue;              /* destroyed meanwhile: counted out */
		if (out_pending(c) >= PC_OUT_RESUME_AT) {
			if (conn_now - c->out_progress < (unsigned int)pc_output_stall_s) {
				c->outp_next = outp_head;   /* still draining */
				outp_head = c;
				continue;
			}
			out_unlink(c);
			__atomic_add_fetch(&outp_stalls_all, 1, __ATOMIC_RELAXED);
			if (!c->why)
				c->why = "slow consumer: replies unread, no output "
					"progress within output_stall_s";
			conn_destroy(c);
			continue;
		}
		/* drained: input on, and what it sent meanwhile is served now, in order */
		c->out_paused = 0;
		outp_here--;
		__atomic_sub_fetch(&outp_now_all, 1, __ATOMIC_RELAXED);
		pause_set_events(c);
		if (conn_take(c, NULL, 0) < 0) {
			if (!c->why)
				c->why = "protocol error";
			conn_destroy(c);
			continue;
		}
		if (conn_flush(c) < 0) {
			if (!c->why)
				c->why = "write error";
			conn_destroy(c);
			continue;
		}
		if (c->close_after && !c->out_len && !c->ur_send &&
		    c->wire_off >= c->wire_len) {
			if (!c->why)
				c->why = "quit";
			conn_destroy(c);
		}
	}
}

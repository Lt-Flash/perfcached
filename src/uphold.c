/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* uphold.c - read-through holds, moved out of proto.c: the connections and the native frames
 * a worker keeps while an upstream fetch is out, and the verb-side accessors. */
#include <stdlib.h>
#include <string.h>

#include "compat/dprint.h"
#include "proto.h"
#include "protoint.h"
#include "uphold.h"

/* ---- connections held on a read-through fetch (this worker's) --------- */

__thread struct pc_conn **up_held;
__thread int up_held_n;
static __thread int up_held_cap;

void up_unhold(struct pc_conn *c)
{
	int i;

	for (i = 0; i < up_held_n; i++)
		if (up_held[i] == c) {
			up_held[i] = up_held[--up_held_n];
			break;
		}
	c->up_hold = 0;
}

void pc_conn_upstream_hold(void *conn, unsigned int req)
{
	struct pc_conn *c = conn;

	if (up_held_n == up_held_cap) {
		int nc = up_held_cap ? up_held_cap * 2 : 64;
		struct pc_conn **n = realloc(up_held, (size_t)nc * sizeof *n);

		if (!n) {
			/* not remembered: the completion would never find it,
			 * so better the command runs now, as a miss */
			LM_ERR("upstream: no memory to hold a connection\n");
			return;
		}
		up_held = n;
		up_held_cap = nc;
	}
	up_held[up_held_n++] = c;
	c->up_hold = req;
}

int pc_conn_upstream_verdict(void *conn)
{
	return conn ? ((struct pc_conn *)conn)->up_verdict : 0;
}

/* pc_conn_upstream_retry: a gated read lost its key before the handler read it - 1: gate
 * it again, verdict cleared so it fetches; 0: twice already, the answer stands */
void pc_conn_upstream_set_mark(void *conn, unsigned long long m)
{
	if (conn)
		((struct pc_conn *)conn)->up_mark = m;
}

unsigned long long pc_conn_upstream_mark(void *conn)
{
	return conn ? ((struct pc_conn *)conn)->up_mark : 0;
}

int pc_conn_upstream_retry(void *conn)
{
	struct pc_conn *c = conn;

	if (!c || c->up_lost >= 2)
		return 0;
	c->up_lost++;
	c->up_verdict = 0;
	return 1;
}

__thread unsigned int up_frame_pending;   /* set by the verb */
__thread int up_frame_verdict;            /* on a re-dispatch */
static __thread unsigned long long up_frame_pmark;
__thread unsigned long long up_frame_mark;
__thread struct up_frame *up_frames;
__thread int up_frames_n;
static __thread int up_frames_cap;

void pc_conn_upstream_park_frame(unsigned int req)
{
	up_frame_pending = req;
}

/* CLIENT SETNAME perfcached-readthrough: another perfcached's fetch connection.  A miss is
 * a miss, never a fetch onward, so a key crosses at most one hop and no ring forms */
void pc_conn_set_rt_fetcher(void *conn)
{
	if (conn)
		((struct pc_conn *)conn)->rt_fetcher = 1;
}

int pc_conn_rt_fetcher(void *conn)
{
	return conn && ((struct pc_conn *)conn)->rt_fetcher;
}

int pc_conn_upstream_frame_verdict(void)
{
	return up_frame_verdict;
}

void pc_conn_upstream_park_frame_mark(unsigned long long m)
{
	up_frame_pmark = m;
}

unsigned long long pc_conn_upstream_frame_mark(void)
{
	return up_frame_mark;
}

void pc_conn_upstream_frame_regate(void)
{
	up_frame_verdict = 0;
}

/* park the frame at @base (@plen payload bytes) under the pending id:
 * 0 parked, -1 not (no memory - the caller answers "busy") */
int up_frame_park(struct pc_conn *c, const char *base, size_t plen,
		int cmd)
{
	unsigned int req = up_frame_pending;
	char *cp;

	up_frame_pending = 0;
	if (up_frames_n == up_frames_cap) {
		int nc = up_frames_cap ? up_frames_cap * 2 : 64;
		struct up_frame *n = realloc(up_frames, (size_t)nc * sizeof *n);

		if (!n)
			return -1;
		up_frames = n;
		up_frames_cap = nc;
	}
	cp = malloc(PC_BIN_HDR + plen);
	if (!cp)
		return -1;
	memcpy(cp, base, PC_BIN_HDR + plen);
	up_frames[up_frames_n].req = req;
	up_frames[up_frames_n].c = c;
	up_frames[up_frames_n].frame = cp;
	up_frames[up_frames_n].len = PC_BIN_HDR + plen;
	up_frames[up_frames_n].cmd = cmd;
	up_frames[up_frames_n].mark = up_frame_pmark;
	up_frame_pmark = 0;
	up_frames_n++;
	return 0;
}

void up_frames_drop(struct pc_conn *c)
{
	int i = 0;

	while (i < up_frames_n)
		if (up_frames[i].c == c) {
			free(up_frames[i].frame);
			up_frames[i] = up_frames[--up_frames_n];
		} else {
			i++;
		}
}

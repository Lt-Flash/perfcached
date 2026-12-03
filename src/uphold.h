/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* uphold.h - read-through holds: this worker's held connections and parked frames, shared
 * with proto.c's frame path and its completion.  Worker thread only, all thread-local. */
#ifndef PC_UPHOLD_H
#define PC_UPHOLD_H

#include <stddef.h>

struct pc_conn;

/* the native doors: a FRAME parks, not the connection (frames carry ids) */
struct up_frame {
	unsigned int req;
	struct pc_conn *c;
	char *frame;                       /* header + payload, a copy */
	size_t len;
	int cmd;                           /* a CMD method, else a data verb */
	unsigned long long mark;           /* the removal count when it parked */
};

extern __thread struct pc_conn **up_held;
extern __thread int up_held_n;
extern __thread unsigned int up_frame_pending;
extern __thread int up_frame_verdict;
extern __thread unsigned long long up_frame_mark;
extern __thread struct up_frame *up_frames;
extern __thread int up_frames_n;

/* conn_destroy and pc_proto_upstream_complete */
void up_unhold(struct pc_conn *c);
/* cmd_frame and bin_dispatch: 0 parked, -1 not */
int up_frame_park(struct pc_conn *c, const char *base, size_t plen,
		int cmd);
/* conn_destroy */
void up_frames_drop(struct pc_conn *c);

#endif /* PC_UPHOLD_H */

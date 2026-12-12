/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clrecwalk.h - the reconcile: what cluster.c's loop, membership, dispatch and the modules that
 * answer its probes call.  Peer thread unless said; gap_floor_over is clstate.h's. */
#ifndef PC_CLRECWALK_H
#define PC_CLRECWALK_H

#include <stddef.h>

#include "pcaddr.h"

struct peer;
struct clpend_ans_out;

#define ALIVE_STAMP_BEATS  10          /* ~10 s: bounds the error on death */

/* any thread: is a record written at @wtick recovered and still unruled (eager only) */
int rec_held(unsigned int wtick);
/* nobody in the fleet holds the key: it was deleted while this node was down - drop it */
void reconcile_drop(const struct clpend_ans_out *a);
/* @p is a witness: up WITNESS_GRACE_MS before this node died */
int is_witness(const struct peer *p);
/* the beat: the alive stamp touched */
void alive_stamp_touch(void);
/* a live peer back empty (or not yet heard) */
int any_live_peer_cold(void);
/* M_REBUILD_ASK / M_REBUILD_FLOOR from a peer */
void handle_rebuild(const unsigned char *pt, size_t n,
		const pc_addr *from);
/* the witnesses: the sole one (or none or many), their count and the lowest id, any live */
int rec_sole_witness(void);
int rec_witness_count(int *id);
int reconcile_witness_live(void);
/* init thread: when this node died, on the monotonic clock */
long long reconcile_death_mono(void);
/* the walk's further slices between beats, and the beat's tick */
void reconcile_pump(long long now);
void reconcile_tick(void);
/* would a restart of this node now be witnessed, and when (C.st) */
void restart_witness_note(void);

#endif /* PC_CLRECWALK_H */

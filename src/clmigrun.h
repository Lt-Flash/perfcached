/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clmigrun.h - the migration walk: what cluster.c's rebalance, sweep and repair call.
 * Peer thread. */
#ifndef PC_CLMIGRUN_H
#define PC_CLMIGRUN_H

#include "core/pcache_htable.h"
#include "pcaddr.h"

struct peer;

/* the slots the running repair walk is confined to (NULL when the cycle is not gated), and a
 * diff walk's flag: both set by the sweep around a run */
extern const unsigned char *sg_walk_filter;
extern int mig_diff_walk;

/* one walk slice over @ht from *@cursor */
int cl_walk(pcache_htable_t *ht, unsigned int *cursor, pcache_iter_meta_cb cb, void *ctx);
/* @p no longer the node or address a slot was sent to */
int mig_slot_moved(const struct peer *p, int node0, const pc_addr *to0);
/* one migration run to @to within @budget bytes */
int run_migration(struct peer *to, long long budget, int mode,
		unsigned int since, const char *only_col, int *clean,
		unsigned int *cursor, int incl_passive);

#endif /* PC_CLMIGRUN_H */

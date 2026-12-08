/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clrebal.h - placement maintenance: what cluster.c's loop, answers and stats call.
 * pc_cluster_rebalance, pc_cluster_replicas_short and pc_rebalance_tick are cluster.h's. */
#ifndef PC_CLREBAL_H
#define PC_CLREBAL_H

#include <stddef.h>
#include <stdint.h>

#include "clspread.h"                /* struct clspread_short */

/* `replicas` against the live members: the warning's state (peer thread writes, stats read) */
extern struct clspread_short replicas_short;

/* peer thread: ask ONE designated holder whether it HAS @key, over the ordinary pull with its
 * own completion kind; only a positive counts - silence and "no" are NOT-KNOWN, never delete */
uint32_t possess_probe(const char *col, size_t collen,
		const char *key, size_t klen, int holder_node);
/* peer thread, every beat: the replicas-short warning */
void replicas_short_tick(long long now);
/* peer thread: surplus copies reclaimed, once the fleet has settled */
void spread_reclaim_tick(void);

#endif /* PC_CLREBAL_H */

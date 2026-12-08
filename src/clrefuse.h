/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clrefuse.h - the peers this node refuses at the door (interchange config differs): who, since
 * when, and whether one speaks as a master of this cluster.  Fed by every refusal, whatever the
 * transport (multicast group or unicast seeds), read by the alerts, /stats and the founding guard. */
#ifndef PC_CLREFUSE_H
#define PC_CLREFUSE_H

#include <stddef.h>
#include <stdint.h>

#include "pcaddr.h"
#include "cluster.h"

/* a refusal heard this long ago still counts: a refused peer retries every beat */
#define CLREFUSE_FRESH_MS 15000

/* @master: the frame was a master's (its keepalive or its map) */
void clrefuse_note(const pc_addr *from, int master, uint64_t theirs,
		uint64_t ours, long long now);
/* a map from @from, not admitted: a peer refused within the window speaks as a master */
void clrefuse_map_seen(const pc_addr *from, long long now);
/* refused within @fresh_ms, up to @max into @out, the latest first; returns how many */
int clrefuse_list(struct pc_refused_peer *out, int max, long long now,
		long long fresh_ms);
/* a master of this cluster refused within @fresh_ms: 1, its address into @addr */
int clrefuse_master_fresh(long long now, long long fresh_ms, char *addr,
		size_t cap);

#endif

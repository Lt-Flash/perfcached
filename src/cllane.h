/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cllane.h - the frame lane's glue: what cluster.c's loop, election and dispatch call.
 * The setter and the figures are cluster.h's. */
#ifndef PC_CLLANE_H
#define PC_CLLANE_H

#include "pcaddr.h"

/* peer thread: 1 = TCP says @a lives (or may), keep it although silent for @silent_ms */
int lane_keeps(const pc_addr *a, long long silent_ms,
		long long now);
/* peer thread, every tick: the forced peers probed by plain UDP, every lane_retry_s */
void lane_retry_tick(long long now);
/* peer thread: M_LANE_PROBE, M_LANE_PROBE_R and M_LANE_FORCE */
void handle_lane_probe(const pc_addr *from);
void handle_lane_probe_r(const pc_addr *from);
void handle_lane_force(const pc_addr *from);
/* 1 while the frame being dispatched came by the TCP lane (cluster.c's drain_lane sets it) */
extern int rx_via_lane;

#endif /* PC_CLLANE_H */

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clmprobe.h - the master probe: what cluster.c's dispatch and election call.
 * pc_cluster_mprobe_holds is cluster.h's. */
#ifndef PC_CLMPROBE_H
#define PC_CLMPROBE_H

#include <stddef.h>

#include "pcaddr.h"

/* the longest the election is held for a member that hears the master */
#define MPROBE_HOLD_MS  30000

/* peer thread: an M_MPROBE (does this node hear the master?) and its answer */
void handle_mprobe(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_mprobe_r(const unsigned char *pt, size_t n,
		const pc_addr *from);
/* peer thread: 1 = hold the election, another member hears the master */
int mprobe_holds_election(long long now);
/* the probe's first ask, 0 = none; the election clears it when the master is heard again */
extern long long mprobe_first_ms;

#endif /* PC_CLMPROBE_H */

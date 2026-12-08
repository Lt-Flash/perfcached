/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clmember.h - the membership core: what cluster.c's dispatch and loop call.
 * pc_cluster_self_late is cluster.h's.  Peer thread. */
#ifndef PC_CLMEMBER_H
#define PC_CLMEMBER_H

#include <stddef.h>

#include "pcaddr.h"

/* M_ALIVE from a peer, M_MASTER_ALIVE from a master */
void handle_alive(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_master_alive(const unsigned char *pt, size_t n,
		const pc_addr *from);
/* every beat: failover, the election, the purge, this node's lateness */
void membership_tick(void);

#endif /* PC_CLMEMBER_H */

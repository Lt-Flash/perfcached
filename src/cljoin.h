/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cljoin.h - joining: what cluster.c's dispatch and election call.  join_again,
 * handle_join_req and joined_state are clstate.h's; the member limit's setter is cluster.h's.
 * Peer thread. */
#ifndef PC_CLJOIN_H
#define PC_CLJOIN_H

#include <stddef.h>

#include "pcaddr.h"

/* master: the lowest unused node id, @preferred when free (rejoiners keep theirs) */
int alloc_node_id(int preferred);
/* M_ASSIGN, M_JOIN_REJ and M_JOIN_WAIT from a master */
void handle_assign(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_join_rej(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_join_wait(const unsigned char *pt, size_t n,
		const pc_addr *from);

#endif /* PC_CLJOIN_H */

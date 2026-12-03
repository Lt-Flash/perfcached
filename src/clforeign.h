/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clforeign.h - the cluster id at the door: what cluster.c's dispatch, election and lane call.
 * pc_cluster_foreign_list and pc_cluster_cid_info are cluster.h's. */
#ifndef PC_CLFOREIGN_H
#define PC_CLFOREIGN_H

#include <pthread.h>

#include "clwire.h"                    /* CLWIRE_CID_LEN */
#include "pcaddr.h"

/* peer thread: may this datagram be handled (clcid.h)?  1 = yes */
int cid_admit(const unsigned char *buf, int type,
		const pc_addr *from);
/* peer thread: about to join this datagram's sender - drop a provisional id of another cluster */
void cid_follow_foreign(void);
/* peer thread: 1 if a datagram from @a was refused as another cluster's at or after @since */
int frx_since(const pc_addr *a, long long since);

/* the id a node with none last heard on a live member's beat (cid_admit writes it, the
 * promotion reads it), under cid_heard_mx */
extern pthread_mutex_t cid_heard_mx;
extern unsigned char cid_heard[CLWIRE_CID_LEN];
extern long long cid_heard_ms;
#define CID_HEARD_FRESH_MS 3000

#endif /* PC_CLFOREIGN_H */

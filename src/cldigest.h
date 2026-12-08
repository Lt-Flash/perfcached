/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cldigest.h - the config identity: what cluster.c's keepalives and membership call.
 * pc_cluster_set_config and pc_cluster_refused are cluster.h's. */
#ifndef PC_CLDIGEST_H
#define PC_CLDIGEST_H

#include <stdint.h>

#include "pcaddr.h"

/* any thread: the digest of every name in the registry, runtime creates included */
uint64_t config_digest(void);
/* any thread: the digest of the config's collection set alone */
uint64_t config_digest2(void);
/* peer thread: 1 if a peer's interchange config differs from ours; @ours gets the one compared */
int digest_differs(int have2, uint64_t theirs2, uint64_t theirs, uint64_t *ours);
/* peer thread: the refusal said loudly, once per peer address */
void shout_mismatch(const pc_addr *from, int their_mode,
		int their_eager, uint64_t theirs, uint64_t ours, int their_wal);

#endif /* PC_CLDIGEST_H */

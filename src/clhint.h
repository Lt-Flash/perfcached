/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clhint.h - discovery = unicast, the hints: what cluster.c's loop and dispatch call.
 * pc_cluster_discovery_info is cluster.h's. */
#ifndef PC_CLHINT_H
#define PC_CLHINT_H

#include <stddef.h>

#include "pcaddr.h"

/* peer thread: a control frame of @type heard from @from (on trial until confirmed) */
void mesh_note(const pc_addr *from, int type, int trial);
/* peer thread, once a second: the known addresses the map does not name, to the master */
void mesh_hint_tick(long long now);
/* peer thread: an M_PEER_HINT */
void handle_peer_hint(const unsigned char *pt, size_t n,
		const pc_addr *from);

#endif /* PC_CLHINT_H */

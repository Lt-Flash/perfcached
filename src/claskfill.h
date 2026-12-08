/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* claskfill.h - a collection asked for whole: what cluster.c's loop and dispatch call.
 * pc_cluster_ask_fill is cluster.h's. */
#ifndef PC_CLASKFILL_H
#define PC_CLASKFILL_H

#include <stddef.h>

#include "pcaddr.h"

/* peer thread, every tick: the armed asks that are due, to the live peers */
void askfill_tick(long long now);
/* peer thread: an M_ASKFILL from a peer */
void handle_askfill(const unsigned char *pt, size_t n, const pc_addr *from);

#endif /* PC_CLASKFILL_H */

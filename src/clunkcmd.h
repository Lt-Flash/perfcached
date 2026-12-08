/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clunkcmd.h - unknown commands, fleet-wide: what cluster.c's loop and dispatch call.
 * The fold and the figures are cluster.h's. */
#ifndef PC_CLUNKCMD_H
#define PC_CLUNKCMD_H

#include <stddef.h>

#include "pcaddr.h"

/* peer thread, every loop pass: our table to the live peers when it changed or is due */
void unk_tick(long long now);
/* peer thread: an M_UNKCMD from a peer */
void handle_unkcmd(const unsigned char *pt, size_t n,
		const pc_addr *from);

#endif /* PC_CLUNKCMD_H */

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clholdq.h - the reconcile's hold-check: what cluster.c's reconcile walk and dispatch call. */
#ifndef PC_CLHOLDQ_H
#define PC_CLHOLDQ_H

#include <stddef.h>

#include "pcaddr.h"

/* peer thread: the batch the walk is filling, to every live peer */
void hq_flush(void);
/* peer thread: one key into the batch with its own pending slot; 1 asked, 0 not */
int hq_add(const char *col, size_t collen, const char *key,
		size_t klen);
/* peer thread: M_HOLD_Q answered, M_HOLD_A taken into the slots */
void handle_hold_q(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_hold_a(const unsigned char *pt, size_t n);

#endif /* PC_CLHOLDQ_H */

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clbye.h - the goodbyes: what cluster.c's dispatch and the fleet stop call. */
#ifndef PC_CLBYE_H
#define PC_CLBYE_H

#include <stddef.h>

#include "pcaddr.h"

/* the goodbyes' count (any thread reads it) and whether @node said one since the count read
 * @mark */
extern unsigned int bye_n;
int bye_since(int node, unsigned int mark);
/* peer thread: an M_GOODBYE */
void handle_goodbye(const unsigned char *pt, size_t n,
		const pc_addr *from);

#endif /* PC_CLBYE_H */

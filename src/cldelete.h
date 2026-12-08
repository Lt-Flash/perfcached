/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cldelete.h - the deletes on the peer plane: what cluster.c's dispatch and the fast path call.
 * pc_delete_originate, pc_cluster_note_expired and the setter are cluster.h's. */
#ifndef PC_CLDELETE_H
#define PC_CLDELETE_H

#include <stddef.h>

/* peer thread: a peer's tombstone applied; 1 when it removed this node's copy */
int handle_tombstone(const unsigned char *pt, size_t n);

#endif /* PC_CLDELETE_H */

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clspack.h - the write-path push's acks, holders and flush: what cluster.c's loop and the
 * placement maintenance call.  Peer thread. */
#ifndef PC_CLSPACK_H
#define PC_CLSPACK_H

struct clpush_ack;

#define SPREAD_ACK_WAIT_MS 2000

/* a holder's ack of a group: a full ack drops this node's non-holder copies in it */
void spread_ack_drop(struct clpush_ack *a, unsigned int stored);
/* the live holders of @slot, in peer order: the first (@after 0) or the one after @after; 0 =
 * none left, -1 = @after is no holder now */
int spread_next_holder(unsigned int slot, int k, int after);
/* the cluster loop's timer: every thread asked to flush its groups, at most once per
 * REPL_FLUSH_MS */
void repl_flush_due(long long now);

#endif /* PC_CLSPACK_H */

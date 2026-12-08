/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clbeat.h - the heartbeat watchdog and the progress clock it reads.  The beat thread and the
 * apply_stall_ms setter are cluster.h's; prog() stays with the cluster thread's loop. */
#ifndef PC_CLBEAT_H
#define PC_CLBEAT_H

/* ---- the progress clock: stamped wherever the cluster thread moves, read by the heartbeat
 * thread; no stamp for apply_stall_ms is STALLED, patched into the re-sent frames ---------- */
#define PC_PROG_LOOP    0
#define PC_PROG_TICK    1              /* the 1 Hz duties */
#define PC_PROG_REBAL   2              /* the rebalance / repair sweep */
#define PC_PROG_DGRAM   3              /* handling a datagram */
#define PC_PROG_FLUSH   4              /* flushing a push group */
#define PC_PROG_PUMP    5              /* a long duty, saying so */
#define PC_PROG_APPLY   6              /* an apply thread, not the receiver */

#endif /* PC_CLBEAT_H */

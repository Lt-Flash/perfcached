/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clbulkio.h - the bulk TCP plane: what cluster.c's loop calls.  pc_bulk_thread and
 * pc_cluster_stage_relay are cluster.h's. */
#ifndef PC_CLBULKIO_H
#define PC_CLBULKIO_H

/* peer thread, every tick: the bootstrap pull's decision, handed to the bulk thread */
void boot_tick(long long now);

#endif /* PC_CLBULKIO_H */

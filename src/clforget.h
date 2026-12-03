/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clforget.h - the operator's forget: what cluster.c's beat calls.
 * pc_cluster_forget and pc_cluster_forget_gen are cluster.h's. */
#ifndef PC_CLFORGET_H
#define PC_CLFORGET_H

/* peer thread, every beat: the queued ids dropped from the reservations */
void forget_tick(void);

#endif /* PC_CLFORGET_H */

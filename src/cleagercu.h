/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cleagercu.h - when an eager miss is final: what cluster.c's tick calls.
 * pc_cluster_eager_miss_final and pc_cluster_eager_doubt_one are cluster.h's. */
#ifndef PC_CLEAGERCU_H
#define PC_CLEAGERCU_H

/* peer thread, every tick: the settle time, the doubted peers, the catch-up and the asks */
void eager_settle_tick(long long now);

#endif /* PC_CLEAGERCU_H */

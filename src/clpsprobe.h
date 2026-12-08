/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clpsprobe.h - the relay port probe: what cluster.c's loop calls.
 * pc_cluster_pubsub_rx_open is cluster.h's. */
#ifndef PC_CLPSPROBE_H
#define PC_CLPSPROBE_H

/* peer thread, once a second: each live peer's relay port probed, a change said */
void ps_probe_tick(long long now);

#endif /* PC_CLPSPROBE_H */

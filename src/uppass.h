/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* uppass.h - the pass reader: unknown reads on a replica, on their own thread */
#ifndef PC_UPPASS_H
#define PC_UPPASS_H

#include "upstreamint.h"

/* the writer hands a read over (the reader owns it then) */
void pr_queue(struct up_col *uc, struct up_wjob *j);
/* the reader thread, started by pc_upstream_init */
void *pr_main(void *arg);

#endif

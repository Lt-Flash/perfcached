/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upwgate.h - the write gate: client writes queued for the collection's writer */
#ifndef PC_UPWGATE_H
#define PC_UPWGATE_H

#include "uprespc.h"
#include "upstreamint.h"
#include "upunk.h"

/* the writer thread: an unknown command classed and run */
int wt_unknown(struct up_col *uc, struct uconn *c, struct uk_cache *uk,
		struct up_wjob *j);
/* the gate on a worker, a forwarded op, upfill: a job for the writer */
void wt_queue(struct up_col *uc, struct up_wjob *j);
struct up_wjob *wt_job_new(const struct pc_upfw *fw);

#endif

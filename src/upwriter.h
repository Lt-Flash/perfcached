/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upwriter.h - the writer thread, and the apply of its read-backs on the workers */
#ifndef PC_UPWRITER_H
#define PC_UPWRITER_H

#include "uprespc.h"
#include "upstreamint.h"

/* the writer thread, started by pc_upstream_init */
void *wr_main(void *arg);
/* the writer thread: one job written and read back (wt_unknown's too) */
int wt_run(struct up_col *uc, struct uconn *c, struct up_wjob *j,
		const int *kidx, int nk);
/* pc_upstream_drain, on the worker that queued the write */
void wt_apply(struct up_col *uc, const struct up_done *d);

#endif

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* updrain.h - the drain sweep: the upstream's keys read and held here, on its own thread */
#ifndef PC_UPDRAIN_H
#define PC_UPDRAIN_H

#include "upstreamint.h"

/* the drain and upfill threads: when a sweep may go on, under its rate caps */
long long sweep_due(const struct up_col *uc, long long t0,
		long long done, long long bytes);

#endif

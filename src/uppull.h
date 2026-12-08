/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* uppull.h - the pull answers and forwarded-write acks queued for the cluster thread */
#ifndef PC_UPPULL_H
#define PC_UPPULL_H

#include "upstreamint.h"

/* a connection thread: a pull's fetch is done */
void pa_push(struct up_pull *p);
/* pc_upstream_drain, on a worker: a forwarded write is done */
void fa_push(struct up_fwd *f, const struct up_done *d);

#endif

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upfill.h - upfill: the fleet's own keys written to the master as NX, through the writer */
#ifndef PC_UPFILL_H
#define PC_UPFILL_H

#include "upstreamint.h"

/* the writer thread, every wt_owned_ms(): the fleet's own keys counted */
void wt_count_owned(struct up_col *uc);

#endif

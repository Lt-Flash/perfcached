/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* uprewarm.h - the re-warm list and its pacer, and the held names across a clean restart */
#ifndef PC_UPREWARM_H
#define PC_UPREWARM_H

#include <stddef.h>

#include "upstreamint.h"

struct inv_keys;

/* inv_apply_all, a tracking gap's drop */
void rewarm_queue(struct up_col *uc, struct inv_keys *ik);
/* under uc->mx: tracking_moved, and conn_main after a fetch */
int rewarm_add_locked(struct up_col *uc, const char *k, size_t kl);
/* inv_loop, once a loop */
void rewarm_tick(struct up_col *uc);
/* pc_upstream_init and pc_upstream_shutdown */
void rewarm_save(struct up_col *uc, const char *state_dir);
void rewarm_load(struct up_col *uc, const char *state_dir);

#endif

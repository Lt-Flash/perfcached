/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* uprtgate.h - the read gate: client commands classed and routed on the workers */
#ifndef PC_UPRTGATE_H
#define PC_UPRTGATE_H

#include <stddef.h>

#include "upstreamint.h"

/* the read this worker's gate last let through (pc_upstream_resp_lost takes it once) */
extern __thread struct up_col *lost_uc;

/* a command name against @b, case-blind */
int name_is(const char *a, size_t al, const char *b);
/* the workers: the WRONGTYPE answer, the gate's route, and its answer */
void wrongtype(struct pc_jw *out);
int gate_rt(pcache_htable_t *ht, const char *col, size_t collen,
		int cls, int del, const char *const *keys, const size_t *kl,
		int nkeys, int verdict, struct pc_upg *g);
void resp_answer(struct pc_jw *out, const struct pc_upg *g);

#endif

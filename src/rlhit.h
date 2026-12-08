/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* rlhit.h - RL.HIT: one sliding-window hit on a record of hit times, decided as SET NX is under
 * the key's json path stripe.  op_rlhit and the refusal texts are in verbsint.h; daemon-internal. */
#ifndef PC_RLHIT_H
#define PC_RLHIT_H

#include "core/pcache_htable.h"     /* pcache_htable_t */

/* the record's little-endian u64s (the lock record of slock.c shares them) */
void rl_w64(unsigned char *p, unsigned long long v);
unsigned long long rl_r64(const unsigned char *p);
/* the wall clock in ms the rate limiter, the lock record and the ENABLE lockout read (any thread) */
long long rl_now_ms(void);
/* one hit on the local record: 0 ok (*count, *allowed set), -1 refused (*errmsg); a worker's,
 * or the deciding node's for a forwarded hit */
int rl_hit_local(pcache_htable_t *ht, const char *key, int klen,
		long long window_ms, long long limit, long long *count,
		int *allowed, const char **errmsg);

#endif

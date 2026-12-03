/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* slock.h - Symfony Lock's (RedisStore) fixed Lua scripts, approved by body SHA1 and run as C on
 * one lock record, decided as RL.HIT is.  op_slock and the refusal texts are in verbsint.h;
 * daemon-internal. */
#ifndef PC_SLOCK_H
#define PC_SLOCK_H

#include <stddef.h>

#include "core/pcache_htable.h"     /* pcache_htable_t */

/* run one script on THIS node's table: 0 with *result (1 true, 0 false), -1 with *errmsg
 * (pc_json_wrongtype_msg for a key of another type); a worker's, or the deciding node's */
int slock_local(pcache_htable_t *ht, const char *key, int klen,
		int script, long long now_arg, long long ttl_ms,
		const char *tok, size_t toklen, int *result,
		const char **errmsg);

#endif

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* opcore.h - the dialect-neutral data-verb cores (op_*, declared in verbsint.h for the doors):
 * the helpers of theirs the native verbs also call; daemon-internal. */
#ifndef PC_OPCORE_H
#define PC_OPCORE_H

#include "core/pcache_htable.h"     /* pcache_htable_t */

struct pc_tv;

/* a test's pause between a probe's run and the read of its result (PERFCACHED_TEST_PROBE_GAP_MS) */
long long probe_gap_ms(void);
/* a native request's collection, or NULL with *errmsg (a worker thread's) */
pcache_htable_t *get_col(const struct pc_tv *v, int params,
		const char **errmsg);
/* a delete that reaches the table a resize is filling too; _ver stamps the delete's version */
int store_remove(pcache_htable_t *ht, const str *k);
int store_remove_ver(pcache_htable_t *ht, const str *k,
		unsigned long long *ver);
/* an unconditional set on THIS node's table: PC_OP_OK or PC_OP_ERR_FULL / 2BIG */
int set_local(pcache_htable_t *ht, const str *k, const str *v,
		long long ttl);

#endif

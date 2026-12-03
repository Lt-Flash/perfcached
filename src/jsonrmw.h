/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* jsonrmw.h - the JSON read-modify-write (pc_json_rmw, in verbs.h) and a JSON.GET's pull park:
 * the per-thread buffers and the park arguments the hash family shares; daemon-internal. */
#ifndef PC_JSONRMW_H
#define PC_JSONRMW_H

#include <stddef.h>

#include "core/pcache_htable.h"     /* pcache_htable_t */

/* a forwarded read's encoded arguments, left for the door's park entry (same thread, the door
 * parks right after PARKED); pc_hcmd_take_park_args takes and clears them */
extern __thread unsigned char *hcmd_park_args_v;
extern __thread size_t hcmd_park_argl_v;
/* the read-modify-write's two per-thread VAL_MAX buffers (record, result); a fragment handed
 * back from jr_out is borrowed until the thread's next call */
extern __thread char *jr_doc, *jr_out;

/* make this thread's two buffers: 0, or -1 out of memory */
int jr_scratch(void);
/* the node a read pulls the record from to render here, or 0 (a worker thread's) */
int read_pull_peer(pcache_htable_t *ht, const char *cn, int shard,
		int owner, const char *key, size_t klen);

#endif

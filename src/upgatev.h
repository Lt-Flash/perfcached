/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upgatev.h - read-through and write-through on the native doors (a worker thread's): the gate a
 * native method (up_cmd_gate) or binary verb (up_bin_gate) passes before its op core, and what a
 * write forwarded to the upstream answers with; daemon-internal. */
#ifndef PC_UPGATEV_H
#define PC_UPGATEV_H

#include <stddef.h>

#include "ptree.h"                  /* struct pc_tw */
#include "core/pcache_htable.h"     /* pcache_htable_t */

/* what a native verb written through answers with */
struct up_ans {
	long long ival;                /* Redis's number: OK 1, an integer, nil 0 */
	int stored, dropped;           /* mset: the items sent, the ones refused */
	int want_tree;                 /* hcmd: the reply is a tree (UPG_TREE) */
	struct pc_tw tree;
};
int up_cmd_gate(pcache_htable_t *ht, const char *method, size_t mlen,
		const struct pc_tv *v, int params, const char **errmsg,
		struct up_ans *ans);
int up_get_lost(pcache_htable_t *ht, const str *k, int *tries);
/* the gate answered a write-through write with Redis's success; the
 * door renders the verb's own reply from ans->ival */
#define UPG_REPLY 3
/* the gate built the verb's reply in ans->tree (hcmd: Redis's reply,
 * an error too, as the tree the hash core builds) */
#define UPG_TREE 4
int up_bin_gate(pcache_htable_t *ht, unsigned int verb,
		const char *pl, size_t plen, size_t koff, size_t klen,
		const char **errmsg, struct up_ans *ans);

#endif

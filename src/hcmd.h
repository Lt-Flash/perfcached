/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* hcmd.h - the hash commands: a hash is ONE record (hashrec.c), edited where the cluster decides
 * the key (op_hcmd), its reply a ptree that forwards unchanged.  pc_hcmd_render_read and
 * pc_hcmd_take_park_args are in verbs.h; daemon-internal. */
#ifndef PC_HCMD_H
#define PC_HCMD_H

#include <stddef.h>

#include "verbsint.h"               /* struct resp_ctx, pcache_htable_t */

/* the hash command table (name, lowercase name, argc bounds, write) and its lookups: the row
 * of a name in any case or -1, and is @argc right for row @ci */
struct hcmd_spec {
	const char *name, *lower;
	int min, max, write;           /* argc bounds incl. name and key; -1 = any */
};
extern const struct hcmd_spec hcmds[];
int hcmd_find(const char *name, size_t n);
int hcmd_arity_ok(int ci, int argc);
/* the little-endian u32 a forwarded command's and the HCMD frame's lengths are read with */
unsigned int rd_u32(const unsigned char *p);
/* a hash command run where the cluster decides it: PC_OP_OK (the reply in @t), PARKED, or
 * PC_OP_ERR_*; the refusals' texts (a worker thread's) */
int op_hcmd(pcache_htable_t *ht, int ci, int argc,
		const char *const *argv, const size_t *argl, struct pc_tw *t,
		unsigned int *park, int *lacking);
const char *hc_gate_text(int lacking);
extern const char hc_mode_msg[];
/* a forwarded hash command's arguments: decode ([argc u16][(len u32)(bytes)] x argc; -1 =
 * malformed), encode on the heap, and the deciding node's run of one (0 ok, -1 a bad frame) */
int hcmd_decode(const unsigned char *p, size_t vlen,
		const char **argv, size_t *argl, int *argc_out);
unsigned char *hcmd_enc_heap(int argc, const char *const *argv,
		const size_t *argl, size_t *need_out);
int hcmd_remote(pcache_htable_t *ht, const char *val, int vlen,
		char **frag_out, int *fraglen_out);
/* every H command over RESP: the reply tree rendered as RESP (a worker thread's) */
int rh_hash(struct resp_ctx *c);

#endif

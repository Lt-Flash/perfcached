/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clrdg.h - the reconcile's digest round: what cluster.c's reconcile walk and the sweep's
 * answer handler call.  Peer thread. */
#ifndef PC_CLRDG_H
#define PC_CLRDG_H

#include <stdint.h>

#include "compat/str.h"
#include "pcaddr.h"

/* 0 not asked, 1 asked, 2 narrowed, 3 probe everything (a rebuild resets it) */
extern int rdg_phase;
/* the round's per-collection answers dropped */
void rdg_drop(void);
/* the answer to one part of the round's question; 1 = it was ours */
int rdg_answer(uint32_t req, unsigned int part,
		const unsigned char *slots, unsigned int cnt, const pc_addr *from);
/* 1 = probe now (narrowed, or everything), 0 = still waiting */
int reconcile_digest_step(void);
/* the slots of collection @c the probe walk is confined to, or NULL */
const unsigned char *reconcile_digest_filter(int c);
/* 1 = @key's slot matched the witness's digest: nothing to ask */
int reconcile_digest_same(const unsigned char *diff, const str *key);

#endif /* PC_CLRDG_H */

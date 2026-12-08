/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clfastp.h - the reconcile's fast path: what cluster.c's reconcile, dispatch and loop call.
 * pc_cluster_set_reconcile_fast is cluster.h's.  Peer thread unless said. */
#ifndef PC_CLFASTP_H
#define PC_CLFASTP_H

#include <stddef.h>
#include <stdint.h>

#include "pcaddr.h"

/* any thread: a 32-bit big-endian field */
void fp_put32(unsigned char *p, uint32_t v);
uint32_t fp_get32(const unsigned char *p);
/* the returning node's half: give up the fast path (@why logged), step it, finish it */
void fp_fall_back(const char *why);
int fp_step(void);
void fp_finish(void);
/* M_TOMB_RPL and M_TOMB_DONE from the witness */
void handle_tomb_rpl(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_tomb_done(const unsigned char *pt, size_t n,
		const pc_addr *from);
/* the witness's half: M_TOMB_REQ, and the replay's tick */
void handle_tomb_req(const unsigned char *pt, size_t n,
		const pc_addr *from);
void fp_replay_tick(void);

#endif /* PC_CLFASTP_H */

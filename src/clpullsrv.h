/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clpullsrv.h - the PULL plane: what cluster.c's dispatch, loop and the modules that probe
 * call.  The pc_pull_* deadline API is cluster.h's.  Peer thread unless said. */
#ifndef PC_CLPULLSRV_H
#define PC_CLPULLSRV_H

#include <stddef.h>
#include <stdint.h>

#include "pcaddr.h"

/* any thread: a pull frame for @key into @msg, its length */
size_t build_pull_req(unsigned char *msg, size_t cap, uint32_t req,
		const char *col, size_t collen, const char *key, size_t klen);
/* any live collection eager: anything to pull at all */
int any_eager(void);
/* M_PULL_REQ served, M_PULL_RSP taken */
void handle_pull_req(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_pull_rsp(const unsigned char *pt, size_t n);
/* the through-fetches' deferred answers, every pass */
void pull_answer_tick(void);

#endif /* PC_CLPULLSRV_H */

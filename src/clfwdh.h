/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clfwdh.h - forwarded writes: what cluster.c's dispatch and loop, and the modules that remove a
 * record, call.  Peer thread unless said. */
#ifndef PC_CLFWDH_H
#define PC_CLFWDH_H

/* the cluster's own store_remove, distinct from the other module's (clstate.h has it too) */
#define store_remove cl_store_remove
#include <stddef.h>
#include <stdint.h>

#include "compat/str.h"
#include "core/pcache_htable.h"
#include "pcaddr.h"

/* any thread: a forwarded op's frame into @msg, its length */
size_t build_fwd_op(unsigned char *msg, uint32_t req, int op,
		unsigned int ttl_rel, long long delta, const char *col,
		size_t collen, const char *key, size_t klen, const char *val,
		size_t vlen);
/* a record removed, a resize's filling table included; 1 when one went */
int store_remove(pcache_htable_t *ht, const str *k);
/* the acks of forwarded ops the master decided, every pass */
void fwd_ack_tick(void);
/* M_FWD_OP applied, M_FWD_ACK taken, M_DEMOTE obeyed */
void handle_fwd_op(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_fwd_ack(const unsigned char *pt, size_t n);
void handle_demote(const unsigned char *pt, size_t n);
/* M_FWD_JSON applied, M_FWD_JACK taken */
void handle_fwd_json(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_fwd_jack(const unsigned char *pt, size_t n);

#endif /* PC_CLFWDH_H */

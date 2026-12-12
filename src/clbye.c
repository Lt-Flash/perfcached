/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clbye.c - the goodbyes: a member's clean leave taken, and the ring of ids that said one, so a
 * fleet stop calls a peer STOPPED, not gone.  The peer thread writes; the fleet stop reads. */
#include <stddef.h>

#include "compat/dprint.h"
#include "cluster.h"
#include "clmemb.h"                  /* the keepalive frame layouts */
#include "clpeers.h"
#include "clres.h"                   /* the id reservations */
#include "clstate.h"
#include "clpeerg.h"
#include "clbye.h"

/* the node ids that said GOODBYE, newest last, so a fleet stop calls a peer STOPPED, not gone;
 * one writer (the peer thread): the id is stored before the count is released */
static int bye_ids[PC_CL_MAXPEER];
unsigned int bye_n;

static void bye_record(int node)
{
	unsigned int n = __atomic_load_n(&bye_n, __ATOMIC_RELAXED);

	__atomic_store_n(&bye_ids[n % PC_CL_MAXPEER], node, __ATOMIC_RELAXED);
	__atomic_store_n(&bye_n, n + 1, __ATOMIC_RELEASE);
}

/* did @node say goodbye since the count read @mark? */
int bye_since(int node, unsigned int mark)
{
	unsigned int n = __atomic_load_n(&bye_n, __ATOMIC_ACQUIRE), k;

	if (n - mark > PC_CL_MAXPEER)
		mark = n - PC_CL_MAXPEER;      /* older entries were overwritten */
	for (k = mark; k != n; k++)
		if (__atomic_load_n(&bye_ids[k % PC_CL_MAXPEER],
		        __ATOMIC_RELAXED) == node)
			return 1;
	return 0;
}

void handle_goodbye(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct peer *p;
	unsigned int incarn;
	int i, node, said, have_incarn;

	if (addr_eq(from, &C.self_addr) ||
	        !clmemb_goodbye_parse(pt, n, &said, &incarn, &have_incarn))
		return;
	for (i = 0; i < C.pt.n_peers; i++) {
		p = &C.pt.peers[i];
		if (addr_eq(&p->addr, from)) {
			node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);
			/* only the node at this address in this run: a replayed goodbye would
			 * expel whatever runs there now; an unknown incarnation cannot compare */
			if (!node || said != node ||
			    (have_incarn && p->incarn && incarn != p->incarn)) {
				C.st.goodbye_refused++;
				return;
			}
			bye_record(node);
			peer_gone(p, CLRES_GONE_GOODBYE);
			break;
		}
	}
	if (C.role != PC_ROLE_MASTER && addr_eq(from, &C.master_addr) &&
	        said == C.master_id)
		C.master_seen_ms = 0;          /* master left: elect at once */
}

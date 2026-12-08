/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clforget.c - the operator's forget: a worker's verb queues departed ids, the peer thread's
 * beat drops them from the reservations. */
#include "compat/dprint.h"
#include "cluster.h"
#include "clres.h"
#include "clstate.h"
#include "clforget.h"

/* the operator's forget: ids queued by the verb, dropped from the reservations on the beat */
static unsigned long long forget_q[(PC_CL_NODE_MAX + 64) / 64];
static unsigned int forget_gen;

const char *pc_cluster_forget(int node)
{
	if (!C.enabled)
		return "this node is not clustered";
	if (node < 1 || node > PC_CL_NODE_MAX)
		return "forget wants {\"node\": <a departed member's node id>}";
	if (node == C.node_id)
		return "that is this node";
	if (peer_by_node(node))
		return "a member here now - stop it, and forget it once it has left";
	if (!clres_holds(&reserved, node, cl_now_ms()))
		return "no departed member holds that id here";
	__atomic_fetch_or(&forget_q[node / 64], 1ULL << (node % 64),
		__ATOMIC_RELEASE);
	return NULL;
}

unsigned int pc_cluster_forget_gen(void)
{
	return __atomic_load_n(&forget_gen, __ATOMIC_ACQUIRE);
}

void forget_tick(void)
{
	unsigned int w;
	int b, id;

	for (w = 0; w < sizeof forget_q / sizeof forget_q[0]; w++) {
		unsigned long long q = __atomic_exchange_n(&forget_q[w], 0,
			__ATOMIC_ACQ_REL);

		for (b = 0; q && b < 64; b++) {
			if (!(q & (1ULL << b)))
				continue;
			id = (int)(w * 64 + (unsigned int)b);
			if (peer_by_node(id) || !clres_drop(&reserved, id))
				continue;              /* back since the ask */
			LM_NOTICE("cluster: node %d forgotten by the operator - its id is "
				"free and it is no longer listed\n", id);
			__atomic_add_fetch(&forget_gen, 1, __ATOMIC_RELEASE);
		}
	}
}

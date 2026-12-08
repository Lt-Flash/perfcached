/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clhint.c - discovery = unicast, the hints: a member tells its master of the addresses it
 * hears, a joiner shares them directly.  Peer thread; /stats reads the two counters. */
#include <string.h>

#include "cluster.h"
#include "clmesh.h"
#include "clmsg.h"
#include "clsend.h"
#include "pcaddr.h"
#include "clstate.h"
#include "clmaster.h"
#include "clhint.h"

static unsigned long long mesh_hints_sent, mesh_hints_recv;

/* the target set learns from CONTROL frames only (1 Hz per peer, so its lock is cheap); a member
 * hearing an unknown address tells its master, which then beats at the joiner */
/* tell the master about @a, at most once per @every_ms per address */
static void mesh_hint(const pc_addr *a, long long now,
		long long every_ms)
{
	unsigned char m[8];

	if (C.role != PC_ROLE_MEMBER || !pc_addr_port(&C.master_addr) ||
	        pc_addr_eq(&C.master_addr, a) ||
	        !clmesh_hint_due(a, now, every_ms))
		return;
	m[0] = M_PEER_HINT;
	memcpy(m + 1, &a->in4.sin_addr.s_addr, 4);
	memcpy(m + 5, &a->in4.sin_port, 2);
	if (clsend_seal(&C.master_addr, m, 7) == 0)
		mesh_hints_sent++;
}

static void hint_to(const pc_addr *to, const pc_addr *a)
{
	unsigned char m[8];

	m[0] = M_PEER_HINT;
	memcpy(m + 1, &a->in4.sin_addr.s_addr, 4);
	memcpy(m + 5, &a->in4.sin_port, 2);
	if (clsend_seal(to, m, 7) == 0)
		mesh_hints_sent++;
}

static void mesh_share(const pc_addr *nw, long long now)
{
	static __thread pc_addr kn[CLMESH_MAX_KNOWN];
	int i, k = clmesh_known(kn, CLMESH_MAX_KNOWN, now);

	for (i = 0; i < k; i++) {
		if (pc_addr_eq(&kn[i], nw) || pc_addr_eq(&kn[i], &C.self_addr))
			continue;
		hint_to(&kn[i], nw);
		hint_to(nw, &kn[i]);
	}
}

void mesh_note(const pc_addr *from, int type, int trial)
{
	long long now = cl_now_ms();
	int isnew;

	if (type != M_ALIVE && type != M_MASTER_ALIVE && type != M_JOIN_REQ &&
	        type != M_CLMAP && type != M_PEER_HINT)
		return;
	isnew = clmesh_heard(from, now, trial);
	/* a JOINING node is no one's member, so it shares directly, newcomer to each known
	 * address and back: two nodes seeded with a third find each other, and one founds */
	if (isnew && C.role == PC_ROLE_JOINING)
		mesh_share(from, now);
	/* a JOIN request is a node looking for the master now: passed on every time (1 s apart at
	 * most), not only when new - this member may have heard it first while still joining */
	if (type == M_JOIN_REQ)
		mesh_hint(from, now, 1000);
	else if (isnew)
		mesh_hint(from, now, 10000);
}

/* once a second: every known address the map does not name goes to the master (10 s apart per
 * address) - heard before this node was a member, or from a member the master cannot reach */
void mesh_hint_tick(long long now)
{
	static __thread pc_addr kn[CLMESH_MAX_KNOWN];
	int i, k;
	unsigned int j;

	if (!cl_unicast || C.role != PC_ROLE_MEMBER || !C.map_valid)
		return;
	k = clmesh_known(kn, CLMESH_MAX_KNOWN, now);
	for (i = 0; i < k; i++) {
		int named = pc_addr_eq(&kn[i], &C.self_addr);

		for (j = 0; j < C.map.nnodes && !named; j++)
			named = C.map.node[j].addr == kn[i].in4.sin_addr.s_addr &&
				C.map.node[j].cluster_port == kn[i].in4.sin_port;
		if (!named)
			mesh_hint(&kn[i], now, 10000);
	}
}

void handle_peer_hint(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	pc_addr a;

	if (n < 7 || !cl_unicast)
		return;
	memset(&a, 0, sizeof a);
	a.in4.sin_family = AF_INET;
	memcpy(&a.in4.sin_addr.s_addr, pt + 1, 4);
	memcpy(&a.in4.sin_port, pt + 5, 2);
	if (!a.in4.sin_addr.s_addr || !a.in4.sin_port ||
	        (a.in4.sin_addr.s_addr == C.self_addr.in4.sin_addr.s_addr &&
	         a.in4.sin_port == C.self_addr.in4.sin_port))
		return;
	mesh_hints_recv++;
	clmesh_heard(&a, cl_now_ms(), 1);         /* a hint is on trial */
	/* a master answers a hinted address at once, for a joiner's fast path - but only a
	 * member's hint, or any sender could aim the master's beacon anywhere */
	if (C.role == PC_ROLE_MASTER && sender_admitted(from))
		send_master_alive_to(&a);
}

void pc_cluster_discovery_info(const char **mode, int *seeds,
		int *seeds_resolved, int *known, unsigned long long *resolve_fail,
		unsigned long long *hints_sent, unsigned long long *hints_recv)
{
	*mode = cl_unicast ? "unicast" : "multicast";
	clmesh_figures(seeds, seeds_resolved, known, resolve_fail);
	*hints_sent = mesh_hints_sent;
	*hints_recv = mesh_hints_recv;
}

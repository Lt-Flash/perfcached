/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clpeerg.h - the peer table's glue: what cluster.c's membership, map and loop call.
 * peer_by_node, peer_upsert, peer_publish and member_digest are clstate.h's; the gates, the
 * preference verb and pc_start_kind_name are cluster.h's.  Peer thread. */
#ifndef PC_CLPEERG_H
#define PC_CLPEERG_H

#include "pcaddr.h"

struct peer;

/* the operator's preferred next master (0 = none) and since when; the map reads them */
extern int prefer_id;
extern long long prefer_ms;
void prefer_clear(void);

/* this node's own clients told a member joined or left */
void clients_membership(const char *event, struct peer *p, int node);
/* this node's state, told to its clients when it changed */
void self_state_tick(void);
/* every pass of the cluster loop: the joiner link checks, and a change of this node's state
 * told AT ONCE (S536 rule 2) - an ALIVE to every peer, a state push to its own clients */
void loop_tick(long long now);
/* a peer gone (@why: CLRES_GONE_*), or forgotten by address */
void peer_gone(struct peer *p, int why);
void peer_forget(const pc_addr *from);
/* the locator's holders at @node forgotten (@why logged) */
void holders_forget(int node, const char *why);

#endif /* PC_CLPEERG_H */

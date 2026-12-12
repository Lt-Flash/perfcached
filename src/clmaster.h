/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clmaster.h - mastership: what cluster.c's receive path, map and election call.  Peer thread;
 * sender_admitted and sender_gate run for every datagram. */
#ifndef PC_CLMASTER_H
#define PC_CLMASTER_H

#include <stddef.h>

#include "pcaddr.h"

/* @from is admitted: a member by id, or the master we follow */
int sender_admitted(const pc_addr *from);
/* may a datagram of @type from @from be handled at all */
int sender_gate(int type, const pc_addr *from);
/* @ident (at @incarn) is a live member at another address than @from */
int ident_elsewhere(const unsigned char *ident, unsigned int incarn,
		const pc_addr *from);
/* a term above everything seen, persisted; 0 while it cannot be */
int claim_term(void);
/* this node takes mastership (@founded: it founds the cluster) */
void become_master(int founded);
/* give up mastership and re-join through @to, or follow @from's claim */
void yield_mastership(const pc_addr *to);
void yield_follow(const pc_addr *from, int their_id);
/* the handover to the synced standby: its tick, and M_HANDOVER taken */
void handover_tick(long long now);
void handle_handover(const unsigned char *pt, size_t n,
		const pc_addr *from);
/* a member's tick: a handover taken while its term was not yet on disk is tried again */
void handover_taken_tick(long long now);

#endif /* PC_CLMASTER_H */

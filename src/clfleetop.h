/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clfleetop.h - fleet-wide operations: what cluster.c's dispatch and loop call.
 * The senders, setters, the mailer and the fleet stop are cluster.h's. */
#ifndef PC_CLFLEETOP_H
#define PC_CLFLEETOP_H

#include <stddef.h>

#include "pcaddr.h"

/* peer thread: M_STATS_RESET, M_ALERT_RELAY and M_FLEETSTOP from a peer */
void handle_statsreset(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_alertrelay(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_fleetstop(const unsigned char *pt, size_t n,
		const pc_addr *from);
/* peer thread: a member asks this node to install a build (M_UPG_SWITCH), and its answer */
void handle_upg_switch(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_upg_ack(const unsigned char *pt, size_t n,
		const pc_addr *from);
/* peer thread, every beat: an upgrade answer to send, an ask to send */
void upg_msg_tick(void);

#endif /* PC_CLFLEETOP_H */

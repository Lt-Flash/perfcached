/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clalive.h - what this node says about itself: what cluster.c's membership, loop and members
 * reply call.  send_alive, send_master_alive_to and beat_pump are clstate.h's; the cfgsig
 * setters and pc_member_fact are cluster.h's.  Peer thread unless said. */
#ifndef PC_CLALIVE_H
#define PC_CLALIVE_H

#include <stdint.h>

#include "cluster.h"                 /* struct pc_cfgsig */
#include "pcaddr.h"

/* the settings the fleet must agree on (set before the threads start; the members reply reads
 * them) */
extern struct pc_cfgsig cfgsig[PC_CFGSIG_MAX];
extern int ncfgsig;

/* a JOIN_REQ to @to (NULL: the fleet) */
void send_join_req(const pc_addr *to);
/* how this node started: PC_START_* */
int self_start_kind(void);
/* the master's beacon to the fleet */
void send_master_alive(void);
/* leave cleanly: peers purge now */
void send_goodbye(void);
/* any thread: the facts a keepalive or members reply carries, from @at, and this node's
 * feature bits */
int put_facts(uint32_t *name, uint32_t *val, int at, int cap, int features);
int self_features(void);

#endif /* PC_CLALIVE_H */

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cldegr.h - S537 in the running node: the pair states from what this node loses, the loss list
 * its beats carry, the reports its peers' beats carry, the fleet's verdict and what it moves
 * (the master's handover, the standby's pick).  clloss.h holds the arithmetic.  Peer thread
 * unless said. */
#ifndef PC_CLDEGR_H
#define PC_CLDEGR_H

#include "clmemb.h"
#include "clpeers.h"

/* a peer's ALIVE arrived: count its beat by number, keep its loss list */
void cldeg_heard(struct peer *p, const struct clmemb_alive *a, long long now);
/* when the cluster starts: the degraded timeout from pull_timeout_ms, the report table */
void cldeg_init(int pull_timeout_ms);
/* this beat's slice of this node's loss list, at most @room entries; *@total all of them */
int cldeg_beat_list(struct clmemb_loss *out, int room, int *total);
/* every beat: the pair states, the reports' expiry, the verdict and what it moves */
void cldeg_tick(long long now);
/* the verdict on this node itself (any thread) */
int cldeg_self_degraded(void);
/* a standby or handover candidate no healthy observer reports lossy */
int cldeg_seen_lossy(int node);
/* the reports on @node (any observer), for the least lossy when none is healthy */
int cldeg_reported_by(int node);
/* pick_backup found no healthy standby and kept the least lossy (or found a healthy one again) */
void cldeg_note_standby(int none_healthy, int kept);
/* the master's pick of a standby (S537 rule 9), 0 = none; master only */
int cldeg_pick_backup(void);

#endif /* PC_CLDEGR_H */

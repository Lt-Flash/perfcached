/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* connpause.h - the held-back connection lists proto.c links and unlinks: paused publishers,
 * output pauses, WAL pauses and sync holds.  Resume passes and stats are in proto.h. */
#ifndef PC_CONNPAUSE_H
#define PC_CONNPAUSE_H

struct pc_conn;

/* the epoll read interest after a hold began or ended */
void pause_set_events(struct pc_conn *c);
/* plaintext_drain, a pressed pub/sub queue: 1 paused */
int conn_pause(struct pc_conn *c);
/* plaintext_drain: replies past PC_OUT_PAUSE_AT; a writer on a full WAL ring */
void out_pause(struct pc_conn *c);
void wal_pause(struct pc_conn *c);
/* out_append: a reply that waits for a WAL sync */
void sync_note(struct pc_conn *c);
/* conn_destroy and the drain: off each list */
void pause_unlink(struct pc_conn *c);
void out_unlink(struct pc_conn *c);
void wal_unlink(struct pc_conn *c);
void sync_unlink(struct pc_conn *c);

#endif /* PC_CONNPAUSE_H */

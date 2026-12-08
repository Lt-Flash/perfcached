/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* connnotify.h - pub/sub pushes onto a worker's connections and the parked handshakes.  The
 * public entry points are in proto.h; these are the ones conn_destroy needs.  Worker thread. */
#ifndef PC_CONNNOTIFY_H
#define PC_CONNNOTIFY_H

struct pc_conn;

/* conn_destroy: off the staged-push list, off the parked-handshake list */
void push_unstage(struct pc_conn *c);
void hs_unlink(struct pc_conn *c);

#endif /* PC_CONNNOTIFY_H */

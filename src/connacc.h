/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* connacc.h - the accept side's helpers proto.c still calls: the connect/disconnect log's rate
 * limit.  The public entry points are in proto.h and daemon.h. */
#ifndef PC_CONNACC_H
#define PC_CONNACC_H

struct pc_conn;

/* 1: log this connection event; 0: over the burst, counted.  Any worker, unlocked */
int conn_log_ok(void);
/* the first byte settled the dialect: the obs row and the "connected" line */
void conn_log_open(struct pc_conn *c, const char *dialect);

#endif /* PC_CONNACC_H */

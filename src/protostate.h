/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* protostate.h - internal to the files proto.c is split into: the connection state helpers and
 * the io_uring entry points they share.  Worker thread only. */
#ifndef PC_PROTOSTATE_H
#define PC_PROTOSTATE_H

#include <stddef.h>
#include <stdint.h>
#include <sys/epoll.h>

#include "protoint.h"

/* a hold (a KEYS walk, a read-through fetch, a parked RESP command) serves nothing behind it, so
 * its input waits in the socket as a pause's does */
static inline int conn_input_off(const struct pc_conn *c)
{
	return c->ps_paused || c->out_paused || c->wal_paused ||
		c->enum_active || c->up_hold || c->park_hold;
}

/* the epoll read interest: none while input is off or a handshake is parked */
static inline uint32_t conn_ev_in(const struct pc_conn *c)
{
	return conn_input_off(c) || c->hs_parked ? 0 : EPOLLIN;
}

static inline size_t out_pending(const struct pc_conn *c)
{
	return c->out_len + (c->wire_len - c->wire_off);
}

/* a parked pull: proto.c parks it, pulldone.c completes it */
struct parked {
	struct pc_conn *conn;          /* NULL = free */
	unsigned int req;
	int bin;                       /* PARK_* */
	int retried;                   /* shard grace: one broadcast retry */
	char id[8];                    /* the frame id, 8 LE bytes as it sat
	                                * on the wire (zeros for RESP) */
	char col[40];
	size_t collen;
	char *key;
	size_t klen;
	/* a holder hint was asked for (PC_BIN_F_HINT); the node a forward or unicast pull went to
	 * (0: broadcast or unknown) and a forward's ttl_rel, where a proxy miss is retried */
	int hint;
	int target;
	unsigned int target_ttl;
	/* a forwarded hash READ's encoded arguments (op_hcmd's), to
	 * render its reply over the record the owner answers with */
	unsigned char *hargs;
	size_t hargl;
	int pres;                      /* an EXISTS/TYPE/TTL's PC_PRES_*, else 0 */
};

/* this worker's park table (proto.c); hint-asking requests answered locally (pulldone.c) */
extern __thread struct parked *parks;
extern __thread int parks_cap;
extern unsigned long long hint_local_n;

/* the worker's tick as of its last wake (proto.c) */
extern __thread unsigned int conn_now;
/* this worker's HTTP connections, counted at make and destroy */
extern __thread int http_open_here;

/* proto.c's io_uring side: re-arm a connection's events; serve held input */
void ur_events(struct pc_conn *c);
void ur_serve(struct pc_conn *c, const char *buf, size_t n);
/* one chunk of input taken in and served: -1 drop, 1 handshake needs more, 0 done */
int conn_take(struct pc_conn *c, const char *buf, size_t n);

/* proto.c's binary frame path, re-entered by a completed park */
int bin_reply_ex(struct pc_conn *c, uint64_t id, int flags,
		const char *payload, size_t n, const char *trail, size_t tn);
int bin_reply(struct pc_conn *c, uint64_t id, int flags,
		const char *payload, size_t n);
int cmd_frame(struct pc_conn *c, const char *base, uint64_t id,
		const char *pl, size_t plen);
int bin_dispatch(struct pc_conn *c, char *base, uint64_t id, char *pl,
		uint32_t plen);

#endif /* PC_PROTOSTATE_H */

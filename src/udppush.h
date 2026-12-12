/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* udppush.h - pub/sub pushes over UDP: the per-connection stream, its doors and counters.
 * Every entry point runs on the worker thread that owns the connection. */
#ifndef PC_UDPPUSH_H
#define PC_UDPPUSH_H

#include <stddef.h>
#include <stdint.h>

#include "pcaddr.h"
#include "psudp.h"

struct pc_conn;

struct pc_udp {
	struct psu_stream st;
	uint64_t confirmed_seq;            /* the last sequence before messages */
	unsigned char key[PFP_KEY];
	unsigned char cookie[PFP_COOKIE];
	pc_addr dst;
	int fd;
};

/* pc_conn_pubsub_push: 0 sent (or refused by the socket - a gap), 1 too large: use TCP */
int udp_push(struct pc_udp *u, const char *pat, size_t plen,
		const char *chan, size_t clen, const char *data, size_t dlen);
/* conn_destroy and the stream's own teardown */
void udp_free(struct pc_conn *c);

#endif /* PC_UDPPUSH_H */

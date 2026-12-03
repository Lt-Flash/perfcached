/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clresync.h - resync and rejoin: what cluster.c's reconcile, membership and bulk pull call.
 * Peer thread unless said. */
#ifndef PC_CLRESYNC_H
#define PC_CLRESYNC_H

#include <stdint.h>

struct peer;

#define DECIDE_MAX_MS 10000

/* the members a survivor's marks name, for peer_short (spcs_cb fills it) */
struct spcs { struct { uint64_t oid; uint32_t incarn; } v[256]; int n; };

/* RECOVERING ends: the open pass ruled (@why logged, or NULL) */
void decide_end(const char *why);
/* -1/0/1: whether @p is short of a delete the marks in @s say this node needs */
int peer_short(const struct peer *p, const struct spcs *s, long long now,
		int final);
/* a rejoin's copy from survivor @s begins, is lost (@why), or is verified */
void rejoin_begin(const struct peer *s, int whole);
void rejoin_lost(const char *why);
void rejoin_verify(void);
/* a resync from @src begins (@why logged) */
void resync_begin(const struct peer *src, const char *why);
/* a live READY peer that can stand for the fleet, or NULL */
struct peer *resync_source(long long now);
/* every tick while a resync runs */
void resync_step(long long now);
/* the marks' iterator callback that fills a struct spcs (any thread) */
int spcs_cb(uint64_t member, uint32_t incarn, uint64_t oid,
		uint32_t sincarn, uint64_t mark, void *ctx);
/* the survivor a rejoin copies from, or NULL (*@whole, *@wait set) */
struct peer *survivor(long long now, int *whole, int *wait);

#endif /* PC_CLRESYNC_H */

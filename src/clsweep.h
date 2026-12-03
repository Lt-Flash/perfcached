/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clsweep.h - the eager sweep and its digest gate: what cluster.c's loop, membership and
 * dispatch call, and the slot bitmaps, digest walk and ask the reconcile's digest round shares.
 * pc_cluster_set_sweep_digests is cluster.h's.  Peer thread. */
#ifndef PC_CLSWEEP_H
#define PC_CLSWEEP_H

#include <stddef.h>
#include <stdint.h>

#include "compat/str.h"
#include "core/pcache_htable.h"        /* struct pcache_rec_meta */
#include "pcaddr.h"

/* a slot bitmap */
#define SG_BIT(b, i)   ((b)[(i) >> 3] & (1u << ((i) & 7)))
#define SG_SET(b, i)   ((b)[(i) >> 3] |= (unsigned char)(1u << ((i) & 7)))
#define SG_UNSET(b, i) ((b)[(i) >> 3] &= (unsigned char)~(1u << ((i) & 7)))

#define SG_PER_DGRAM   4000
#define SG_TIMEOUT_MS  8000
#define SG_FAILS       3
#define SG_OFF_MS      (10LL * 60 * 1000)

enum { SG_OFF, SG_SKIP, SG_WAIT, SG_WALK };

struct sg_walk {
	uint64_t *dig;
	unsigned char *has;            /* slots holding a record here */
	unsigned char *cand;           /* sender: authored above the mark */
	unsigned char *ungated;        /* sender: a slot not ours to gate */
	int peer;                      /* sender: the peer; 0 = peer side */
	int kk;
	unsigned int now, mark;
	unsigned scanned;
};

/* the digest walk's callback over one collection (pcache_ht_iter_meta) */
int sg_walk_cb(const str *key, const str *val,
		const struct pcache_rec_meta *mt, void *arg);
/* ask @to for its digests of the @ask slots, SG_PER_DGRAM per part; the req id and *parts,
 * 0 when nothing or too much to ask */
uint32_t sg_ask(const pc_addr *to, const char *col,
		size_t cl, const uint64_t *dig, const unsigned char *ask,
		unsigned int want, unsigned int *parts_out);
extern int pc_sweep_digests;                   /* [cluster] sweep_digests */

struct pc_clmap;
/* a member admitted and live at @now */
int admitted_peer_live(long long now);
/* the eager sweep's cycle, every REPL_SWEEP_BEATS beats */
void eager_repl_tick(void);
/* M_SWEEP_DIG answered, M_SWEEP_DIG_R taken */
void handle_sweep_dig(const unsigned char *pt, size_t n,
		const pc_addr *from);
void handle_sweep_dig_r(const unsigned char *pt, size_t n,
		const pc_addr *from);
/* spread: the slots a member missed, and a new placeable set noted */
void spread_missed_tick(void);
void spread_note_placeable(const struct pc_clmap *m);

#endif /* PC_CLSWEEP_H */

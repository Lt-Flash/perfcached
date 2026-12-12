/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clfigs.h - the fleet's figures: what cluster.c's beat and members list call.
 * The fleet columns and the plane figures are cluster.h's. */
#ifndef PC_CLFIGS_H
#define PC_CLFIGS_H

struct peer;
struct clmemb_col;

/* peer thread: a beat's window of @p's collections, each kept until unsaid for COLS_STALE_MS */
void cols_merge(struct peer *p, const struct clmemb_col *c, int n,
		long long now);
/* any thread: this node's live collections' blocks (at most CLMEMB_COLS_MAX) and their count */
void self_cols(struct clmemb_col *cols, int *ncols, int *ntotal);
/* any thread: the records this node holds, all collections, capped at 32 bits */
unsigned int self_entries(void);

#endif /* PC_CLFIGS_H */

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* mgetfan.h - one client mget waiting on the remote lookups of the keys this node does not
 * hold, all at once under one deadline.  Worker-thread state: an mget completes where taken. */
#ifndef PC_MGETFAN_H
#define PC_MGETFAN_H

#include <stddef.h>
#include <stdint.h>

struct pc_pull_done;
struct pc_tw;
struct pc_jw;
struct pc_mget;

/* the most remote lookups one mget may wait on; more is refused - split
 * the mget */
#define PC_MGET_MAX_REMOTE 1000
/* the value bytes one mget may hold: a reply's payload ceiling (PC_MAX_REQ) */
#define PC_MGET_MAX_BYTES (1u << 20)

#define PC_MK_ABSENT      0
#define PC_MK_HIT         1
#define PC_MK_WAIT        2
#define PC_MK_UNANSWERED  3
#define PC_MK_UNAVAIL     4            /* its only holder(s) silent: the mget fails */

#define PC_MGET_DOOR_CMD  1            /* a CMD frame: a tree, by frame id */
#define PC_MGET_DOOR_RESP 2            /* RESP: an array, in pipeline order */

/* an mget of @n keys of collection @col; NULL on no memory.  Its deadline
 * is a pull's, begun now. */
struct pc_mget *pc_mget_new(const char *col, size_t collen, unsigned int n);
/* a multi-key EXISTS: a found key of any type is a hit, kept without its
 * value, and RESP's answer is the number of hits */
void pc_mget_set_count(struct pc_mget *m);

/* key @i settled locally: a hit (@val malloc'd - the mget takes it, frees
 * it), or absent */
void pc_mget_hit(struct pc_mget *m, unsigned int i, char *val, int vlen,
		unsigned int exp);
void pc_mget_absent(struct pc_mget *m, unsigned int i);
/* its hits passed PC_MGET_MAX_BYTES: their values are dropped, the reply renders
 * overflowed and the verb refuses it */
int pc_mget_over(const struct pc_mget *m);

/* key @i waits on pull @req (key copied): 0, or _CAP (split it), _BUSY (the pending table is
 * at its reserve), _NOMEM, text in *@why - the caller then cancels @req and refuses the mget */
#define PC_MGET_E_CAP   (-1)
#define PC_MGET_E_BUSY  (-2)
#define PC_MGET_E_NOMEM (-3)
int pc_mget_wait(struct pc_mget *m, unsigned int i, const char *key,
		size_t klen, uint32_t req, const char **why);

/* the lookups it waits on; its deadline (the monotonic ms clock) */
unsigned int pc_mget_waiting(const struct pc_mget *m);
long long pc_mget_deadline(const struct pc_mget *m);

/* the reply, in the door's shape: {values: [...]} into @w, or a RESP array.  A key no READY
 * node answered is nil under eager and store (S536); under shard, proxy and spread the whole
 * mget fails - RESP -CLUSTERDOWN naming the node (the CMD door asks pc_mget_unavail first).
 * -TRYAGAIN is left for a key whose owner's upstream fetch was lost */
void pc_mget_tree(const struct pc_mget *m, struct pc_tw *w);
void pc_mget_resp(const struct pc_mget *m, struct pc_jw *w);

/* done with it: lookups still waiting are cancelled, everything freed */
void pc_mget_free(struct pc_mget *m);

/* ---- the park --------------------------------------------------------- */

/* the verb hands a waiting mget to its door through this thread: _park
 * by the verb, _take by the door right after (NULL: nothing parked) */
void pc_mget_park(struct pc_mget *m);
struct pc_mget *pc_mget_take(void);
/* whether one is parked and not taken yet - a verb that would run a
 * command again must not, its reply is the mget's */
int pc_mget_parked(void);

/* the door: whose it is - the connection, the door, a CMD frame's 8 wire id bytes (NULL for
 * RESP).  0, or -1 on no memory (the caller answers an error and frees it) */
int pc_mget_attach(struct pc_mget *m, void *conn, int door, const char *id);
void *pc_mget_conn(const struct pc_mget *m);
int pc_mget_door(const struct pc_mget *m);
const char *pc_mget_id(const struct pc_mget *m);
/* 1 when a key's only holder(s) did not answer, so the whole mget fails "owner unavailable
 * (node *@node)" (0 when that node is not known); else 0 */
int pc_mget_unavail(const struct pc_mget *m, int *node);

/* a pull's answer: 0 when not an mget's, 1 when it was (taken); *@done is set to the mget
 * when that was its last key, or when a silent owner failed it - the door answers it and frees
 * it (what it still waited on is cancelled) */
int pc_mget_pull_done(const struct pc_pull_done *d, struct pc_mget **done);

/* a connection closed: its mgets are dropped, their lookups cancelled */
void pc_mget_drop_conn(void *conn);

/* ---- counters (any thread) ------------------------------------------- */

/* mgets that waited on remote lookups, those that ended with a key no READY node answered (a nil
 * left unconfirmed, a silent owner, a lost upstream fetch), those refused;
 * @since_reset: from the last stats reset (/stats), else from the start (/metrics) */
void pc_mget_stats(int since_reset, unsigned long long *fanout,
		unsigned long long *unanswered, unsigned long long *refused);
void pc_mget_stats_reset(void);
void pc_mget_count_refused(void);

#endif /* PC_MGETFAN_H */

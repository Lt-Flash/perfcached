/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upstate.h - upstream.c's file state and helpers that the modules cut from it share (internal:
 * only the read-through's own files include it; the types are in upstreamint.h) */
#ifndef PC_UPSTATE_H
#define PC_UPSTATE_H

#include <stddef.h>
#include <stdint.h>

#include "upstreamint.h"

/* defined in upstream.c */
extern struct up_wq *wq;
extern int wq_n;
extern int ncols;
extern unsigned int next_id;
extern __thread int fill_capped;
extern __thread int fill_gen_set;
extern __thread struct up_done *wt_cur;
extern __thread struct pcache_relay *rl_cur;
extern __thread struct pcache_relay *rl_live;

/* command classes (upstream.h: PC_UPC_*) */
#define UPC_NONE   PC_UPC_NONE
#define UPC_READ   PC_UPC_READ
#define UPC_MUTATE PC_UPC_MUTATE
#define UPC_PLAIN  PC_UPC_PLAIN
#define UPC_PROBE  PC_UPC_PROBE

struct inv_keys {
	str *k;
	char *mk;                          /* the mark, 't' or 'g' */
	unsigned int *wt;                  /* the record's last write tick */
	int n, cap;
};

int inv_worker(void);
void inv_post_all(struct up_col *uc);
int qs_in(void);
void qs_out(int entered);
int rw_cmp_desc(const void *a, const void *b);
int rw_room(struct up_col *uc);
struct up_srv *pick_rw(struct up_col *uc, uint32_t allow);
int join_key(struct up_col *uc, const char *k, size_t kl,
		struct up_req *r, int own, int own_worker, int full);

struct up_srv *pick(struct up_col *uc, const struct up_srv *not);

int allowed(const struct up_col *uc, const char *k, size_t kl);
void relay_free(struct pcache_relay *r);
int through_elsewhere(pcache_htable_t *ht, const char *col,
		size_t collen, const char *key, size_t kl);

void post_done(int worker, const struct up_done *d);
struct up_srv *pick_in(struct up_col *uc, const struct up_srv *not,
		uint32_t allow);
unsigned int pttl_ticks(long long ms);
long hash_record(const struct rv *v, unsigned char **out);

int up_refused(const struct rv *v);

void relay_drop(void);
void sh_remove(struct up_col *uc, const str *k);

uint64_t echo_hash(const char *k, size_t kl);
void rm_begin(struct up_col *uc);
void rm_end(struct up_col *uc);
void echo_note(struct up_col *uc, const char *k, size_t kl);
int nofall_put_m(struct up_col *uc, const str *k, unsigned int exp,
		const char *m);
unsigned int ttl_ticks(long long ms);

int nofall_mark(struct up_col *uc, const str *k);
int nofall_bare_t(struct up_col *uc, const str *k);
void bare_test_gap(void);
int nofall_has(struct up_col *uc, const str *k);
int nofall_put(struct up_col *uc, const str *k, unsigned int exp);
int promote(struct up_col *uc, pcache_htable_t *ht, const str *k);
const struct pcache_relay *relay_of(const str *k);
int relay_promote(struct up_col *uc, pcache_htable_t *ht, const str *k);
int deletes_key(const char *c, size_t cl);
int fetch(struct uconn *c, struct up_key *e);

#endif

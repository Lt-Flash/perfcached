/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upwt.h - write-through's shared helpers: used by the writer, the pass reader, upfill, the gate
 * and the workers' apply */
#ifndef PC_UPWT_H
#define PC_UPWT_H

#include <stddef.h>

#include "uprespc.h"
#include "upstreamint.h"

#define WT_BATCH       32              /* writes per pipelined round */
#define WT_ROLE_MS     10000           /* the master's ROLE, while idle */
#define WT_BACKOFF_MAX 10000
#define WT_JSON_MS     60000           /* RedisJSON missing: asked again */
#define WT_OWNED_MS    60000           /* the fleet's own keys counted */

/* a growing byte buffer (a relayed reply, a job's copy) */
struct wbuf {
	char *p;
	size_t n, cap;
};

/* wr_main sets it on the writer thread */
extern __thread int wt_is_writer;

long long wt_owned_ms(void);
int wb_put(struct wbuf *b, const void *p, size_t n);
void wt_note(struct up_col *uc, const struct up_wjob *j, int what,
		const char *msg, size_t ml);
void wt_refused_note(struct up_col *uc, const char *what, size_t wl,
		const char *msg);
int wt_json_check(struct uconn *c);
int wt_sen_moved(struct up_col *uc, const struct up_srv *s);
int wt_discover(struct up_col *uc, struct uconn *c);
int rec_fits(size_t kl, size_t vl);
void rb_free(struct up_rb *rb, int n);
void wt_err_add(struct up_col *uc, const char *kind, const char *cmd,
		size_t cl, const char *key, size_t kl, const char *msg, size_t ml);
void wt_finish(struct up_col *uc, struct up_wjob *j, int wst,
		const char *val, size_t vlen, long long ival, struct up_rb *rb,
		int nrb);
void wt_fail(struct up_col *uc, struct up_wjob *j, const char *msg);
long long wt_need_ms(const struct up_col *uc);
void wt_job_free(struct up_wjob *j);
int rb_send(struct uconn *c, long long dl, const char *k, size_t kl,
		int guess);
int rb_read(struct uconn *c, long long dl, const char *k, size_t kl,
		int guess, struct up_rb *rb);
long long reply_ival(const struct rv *v);
void wt_asc(char *d, size_t dn, const char *s, size_t n);

#endif

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clreq.h - the parked request table and the completion queues: what cluster.c's handlers,
 * loop and accessors call.  The pc_neg_*, pc_loc_* and pc_cluster_* entry points are
 * cluster.h's. */
#ifndef PC_CLREQ_H
#define PC_CLREQ_H

/* the cluster's own post_done, distinct from the other module's (clstate.h has it too) */
#define post_done cl_post_done
#include <stdint.h>

struct pending;
struct clfwd_tomb_num;

/* any thread: a numbered delete planted and retained with its number, and a replayed expiry
 * planted and retained as the expiry the peer kept */
void neg_set_ver_num(const char *col, size_t cn, const char *key,
		size_t kn, int ms, unsigned long long ver,
		const struct clfwd_tomb_num *num);
void neg_set_ver_expiry(const char *col, size_t cn, const char *key,
		size_t kn, int ms, unsigned long long ver, int keep);

/* any thread: a completion posted to @worker's queue */
void post_done_ex(int worker, uint32_t req, int kind, int found,
		int ok, long long newval, int from_node, unsigned int ttl_left,
		const unsigned char *val, int vlen, int jop, int count,
		unsigned long long ver, int timedout);
void post_done(int worker, uint32_t req, int found,
		unsigned int ttl_left, const unsigned char *val, int vlen);
/* S536: a completion whose answer is not the fleet's - node @node did not answer, or was not
 * asked for its mark (unconfirmed set; @timedout as the case was) */
void post_done_unconfirmed(int worker, uint32_t req, int kind, int node,
		int jop, int timedout);
/* S537: node @node answered a request in time - its answer share counts it (0 = unknown).  The
 * unanswered ones are counted by the deadline sweep.  Peer thread */
void cl_answer_heard(int node);
/* the only release of a parked slot; the clpend lock must be held */
void pend_release(struct pending *p);
/* the calling thread's: a parked slot, 0 and cl_fail set when none */
uint32_t pend_alloc(int kind, int expect, int extra_ms,
		struct pending **out);
/* peer thread: the pending table's timeouts */
void expire_pending(void);
/* the calling thread's failure reason beside a 0 from a begin() (PC_CLFAIL_*) */
extern __thread int cl_fail;
/* the calling thread's cap on a pull's deadline, 0 = none (pc_pull_cap_deadline) */
extern __thread long long pend_cap_ms;

#endif /* PC_CLREQ_H */

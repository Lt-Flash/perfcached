/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clholdq.c - the reconcile's hold-check: the batch the walk fills and sends, a peer's batch
 * answered and the answers taken into their slots.  Peer thread. */
#include <stdint.h>

#include "compat/compat.h"             /* the Lamport clock */
#include "core/pcache_htable.h"
#include "store.h"
#include "cluster.h"
#include "clhold.h"                    /* the hold-check frames */
#include "clpeers.h"
#include "clpend.h"
#include "clsend.h"
#include "clstate.h"
#include "clholdq.h"
#include "clrecwalk.h"

/* ---- the hold-check: "held, and at which version?" for a batch of keys,
 * never a value (M_HOLD_Q / M_HOLD_A; the frames are clhold.c's) ---------- */

/* a key's slot times from when it joins the batch (pull_timeout_ms): a batch must go this
 * soon after its first key, or a slow walk lets its first slots expire unsent */
#define HQ_HOLD_MS 10

static unsigned char hq_msg[CLHOLD_MAX];   /* the batch the walk is filling */
static struct clhold_qw hq;
static long long hq_t0;                /* when its first key joined */

/* the batch to every live peer: a batch never outlives the walk's slice or spans two collections */
void hq_flush(void)
{
	size_t n;

	if (!hq.n)
		return;
	n = clhold_q_end(&hq);
	(void)clsend_live(&C.pt, hq_msg, n, cl_now_ms());
	hq.n = 0;
}

/* one key in, with its own pending slot as a pull's probe has (same outcome).  1 asked; 0 not:
 * no live peer or no slot (a full pending table keeps the key, as for an unasked pull) */
int hq_add(const char *col, size_t collen, const char *key,
		size_t klen)
{
	struct pending *slot = NULL;
	uint32_t req;
	int up = clpeers_count_live(&C.pt, cl_now_ms());

	if (!up || collen > 255 || klen > 4096 ||
	    4 + collen + 2 + 6 + klen > CLHOLD_MAX)
		return 0;
	if (hq.n && (!clhold_q_fits(&hq, klen) ||
	    !clhold_q_is_col(&hq, col, collen) ||
	    cl_now_ms() - hq_t0 >= HQ_HOLD_MS))
		hq_flush();
	req = cl_pend_alloc(PC_DONE_RECONCILE, up, 0, &slot);
	if (!req)
		return 0;
	{
		struct clpend_fill f = { .col = col, .collen = collen, .key = key, .klen = klen };

		if (!clpend_fill(&C.pd, slot, req, &f))
			return 0;
	}
	if (!hq.n) {
		hq_t0 = cl_now_ms();
		(void)clhold_q_begin(&hq, hq_msg, sizeof hq_msg,
			(unsigned int)C.node_id, col, collen);
	}
	(void)clhold_q_add(&hq, req, key, klen);
	return 1;
}

/* answer a hold-check as pull_serve reads; a key this node cannot speak for is left out
 * (the asker's slot times out and keeps the key) */
void handle_hold_q(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	unsigned char ans[CLHOLD_A_HDR + CLHOLD_MAXN * CLHOLD_A_ENTRY];
	pcache_htable_t *ht;
	struct clhold_qr q;
	const char *key;
	size_t an, kl;
	unsigned int out = 0;
	uint32_t req;

	if (self_no_holdq || clhold_q_open(&q, pt, n) != 0)
		return;                    /* the test flag: as an older build */
	/* a RECOVERING node's store is incomplete: silence, as its pulls get
	 * (handle_pull_req) - a "no" from it would authorise a drop */
	if (pc_node_state() == PC_NST_RECOVERING)
		return;
	ht = pc_store_find(q.col, q.collen);
	an = clhold_a_begin(ans, (unsigned int)C.node_id);
	while (out < CLHOLD_MAXN && clhold_q_next(&q, &req, &key, &kl)) {
		unsigned long long ver = 0;
		unsigned int wt = 0;
		int held = 0;
		str k;

		k.s = (char *)key;
		k.len = (int)kl;
		/* the version alone, as pull_serve's one read gives it with
		 * the value; an expired record reads as absent there too */
		if (ht && pcache_ht_getmeta(ht, &k, &ver, &wt) == 0) {
			held = 1;
			/* a recovered record the fleet has not ruled on yet is no answer */
			if (C.rec_hold && C.cfg_eager && rec_held(wt)) {
				C.st.pull_held_recovered++;
				continue;
			}
		}
		an = clhold_a_put(ans, an, req, held, ver);
		out++;
	}
	if (!out)
		return;
	clhold_a_end(ans, out);
	C.st.holdq_served += out;
	clsend_seal(from, ans, an);
}

/* a peer's answers to this node's hold-check - each into its key's slot, as
 * a pull's answer goes (handle_pull_rsp): every peer held-not or a race */
void handle_hold_a(const unsigned char *pt, size_t n)
{
	unsigned int node, cnt, i;

	if (clhold_a_open(pt, n, &node, &cnt) != 0)
		return;
	for (i = 0; i < cnt; i++) {
		struct clpend_ans_out a;
		unsigned long long ver;
		uint32_t req;
		int held;

		if (!clhold_a_get(pt, n, i, &req, &held, &ver))
			break;
		if (held)
			pc_lamport_observe(ver);
		switch (clpend_answer(&C.pd, req, held, (int)node, ver, 0, 0, &a)) {
		case CLPEND_ANS_RACE:
			birth_race(&a);
			break;
		case CLPEND_ANS_RECONCILE:
			reconcile_drop(&a);
			break;
		default:
			break;     /* held (HIT, SAME): kept; WAIT and IGNORE */
		}
	}
}

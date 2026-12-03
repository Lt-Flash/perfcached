/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clmprobe.c - the master probe: a member whose master went silent asks other members whether
 * they hear it, and holds the election while one does.  Peer thread; the hold counter is read
 * by /stats. */
#include <stdint.h>

#include "compat/dprint.h"
#include "cluster.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clsend.h"
#include "clstate.h"
#include "clmprobe.h"

/* a member whose master went silent asks up to MPROBE_ASK peers if they hear it; if one does,
 * only this node's path is broken and it holds the election, at most MPROBE_HOLD_MS */
#define MPROBE_ASK      3
#define MPROBE_FRESH_MS 2000
long long mprobe_first_ms;
static long long mprobe_ok_ms, mprobe_said_ms;
static int mprobe_ok_from;
static unsigned long long mprobe_holds;

static void mprobe_ask(long long now)
{
	unsigned char m[3];
	int i, asked = 0;

	m[0] = M_MPROBE;
	m[1] = (unsigned char)(C.master_id >> 8);
	m[2] = (unsigned char)C.master_id;
	for (i = 0; i < C.pt.n_peers && asked < MPROBE_ASK; i++) {
		struct peer *p = &C.pt.peers[i];

		if (!p->node || p->node == C.master_id || !clpeers_live(p, now))
			continue;
		if (clsend_seal(&p->addr, m, sizeof m) == 0)
			asked++;
	}
}

void handle_mprobe(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	unsigned char r[7];
	uint32_t ago = 0xFFFFFFFFu;
	int id;

	if (n < 3)
		return;
	id = (pt[1] << 8) | pt[2];
	if (C.role == PC_ROLE_MASTER && id == C.node_id)
		ago = 0;
	else if (C.role == PC_ROLE_MEMBER && id == C.master_id &&
	        C.master_seen_ms) {
		long long a = cl_now_ms() - C.master_seen_ms;

		ago = a < 0 ? 0 : a > 0x7FFFFFFF ? 0x7FFFFFFFu : (uint32_t)a;
	}
	r[0] = M_MPROBE_R;
	r[1] = pt[1];
	r[2] = pt[2];
	r[3] = (unsigned char)(ago >> 24);
	r[4] = (unsigned char)(ago >> 16);
	r[5] = (unsigned char)(ago >> 8);
	r[6] = (unsigned char)ago;
	clsend_seal(from, r, sizeof r);
}

void handle_mprobe_r(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	uint32_t ago;
	struct peer *p;

	if (n < 7 || ((pt[1] << 8) | pt[2]) != C.master_id)
		return;
	ago = ((uint32_t)pt[3] << 24) | ((uint32_t)pt[4] << 16) |
		((uint32_t)pt[5] << 8) | pt[6];
	if (ago < MPROBE_FRESH_MS) {
		mprobe_ok_ms = cl_now_ms();
		p = peer_upsert(from);
		mprobe_ok_from = p ? p->node : 0;
	}
}

/* 1 = hold the election: another member hears the master */
int mprobe_holds_election(long long now)
{
	if (!mprobe_first_ms) {
		mprobe_first_ms = now;
		mprobe_ok_ms = 0;
		mprobe_ask(now);
		return 1;                      /* one tick for the answers */
	}
	if (now - mprobe_first_ms >= MPROBE_HOLD_MS)
		return 0;
	if (now - mprobe_ok_ms < MPROBE_FRESH_MS + 1000) {
		mprobe_ask(now);
		if (now - mprobe_said_ms >= 10000) {
			LM_WARN("cluster: master node %d is silent here but node %d "
				"hears it - this node's path to the master is broken, "
				"not the master; holding the election (up to %d s)\n",
				C.master_id, mprobe_ok_from, MPROBE_HOLD_MS / 1000);
			mprobe_said_ms = now;
			mprobe_holds++;
		}
		return 1;
	}
	return 0;                          /* nobody hears it: elect */
}

unsigned long long pc_cluster_mprobe_holds(void)
{
	return mprobe_holds;
}

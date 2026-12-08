/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clbeat.c - the heartbeat watchdog: the beat thread re-sends the cluster thread's last stored
 * keepalive when it is overdue, and reads the progress clock for an apply stall. */
#include <time.h>

#include "compat/dprint.h"
#include "cluster.h"
#include "clapply.h"
#include "clmemb.h"
#include "clwire.h"
#include "clstate.h"
#include "clbeat.h"

/* ---- the heartbeat watchdog: keeps a busy node audible (silence reads as death); emission only.
 * The frames cross threads under a seqlock; sendto is atomic, C.psk/C.mcast_dst fixed at init */
#define BEAT_OVERDUE_MS 1600

static const char *prog_name(int what)
{
	switch (what) {
	case PC_PROG_TICK:  return "the 1 Hz membership duties";
	case PC_PROG_REBAL: return "the rebalance / repair sweep";
	case PC_PROG_DGRAM: return "handling a datagram";
	case PC_PROG_FLUSH: return "flushing a push group";
	case PC_PROG_PUMP:  return "a long duty (migration, a victim walk)";
	case PC_PROG_APPLY: return "an apply thread with records queued";
	default:            return "between duties";
	}
}

void pc_cluster_set_apply_stall_ms(int ms)
{
	C.apply_stall_ms = ms;
}

/* heartbeat thread, 4 Hz.  Returns 1 while the overlay is up. */
static int stall_check(long long now)
{
	static long long last_check_ms, grace_until_ms;
	long long seen = __atomic_load_n(&C.prog_ms, __ATOMIC_RELAXED);
	int limit = C.apply_stall_ms;
	long long idle = now - seen;
	int what = -1;                     /* -1 = the receiver's own stamp */

	if (limit <= 0 || !seen)
		return 0;                  /* off, or the thread has not started */
	/* this thread wakes at 4 Hz: if IT was away over a second, the whole process was
	 * stopped (SIGSTOP, VM pause), not wedged - give the cluster thread a second */
	if (last_check_ms && now - last_check_ms > 1000)
		grace_until_ms = now + 1000;
	last_check_ms = now;
	if (now < grace_until_ms)
		return pc_node_stalled();
	/* an apply thread on ONE item for the limit stalls 1/N of the keyspace, and must
	 * be as visible as a stall of all of it */
	{
		int i;

		for (i = 0; i < C.ap.n; i++) {
			struct clapply_ring *rg = &C.ap.ring[i];
			long long b = __atomic_load_n(&rg->busy_since_ms,
				__ATOMIC_RELAXED);
			long long w = __atomic_load_n(&rg->wait_since_ms,
				__ATOMIC_RELAXED);

			/* on one item too long */
			if (b && now - b > idle) {
				idle = now - b;
				seen = b;
				what = PC_PROG_APPLY;
			}
			/* or an untouched backlog: stamp the first sighting; every take
			 * and an empty ring clear it, as a sighting can land after a take */
			if (clapply_backlog(&C.ap, i) == 0) {
				if (w)
					__atomic_store_n(&rg->wait_since_ms, 0LL,
						__ATOMIC_RELAXED);
				continue;
			}
			if (!w) {
				__atomic_store_n(&rg->wait_since_ms, now,
					__ATOMIC_RELAXED);
				continue;
			}
			if (now - w > idle) {
				idle = now - w;
				seen = w;
				what = PC_PROG_APPLY;
			}
		}
	}
	if (idle >= limit) {
		C.stall_last_ms = now;
		if (!pc_node_stalled()) {
			C.stall_since_ms = seen;
			C.st.apply_stalls++;
			pc_node_set_stalled(1);
			LM_WARN("cluster: the cluster thread has made no "
				"progress for %lld ms (last seen %s) - this "
				"node reports STALLED: replication, pulls and "
				"the control plane are not being served here, "
				"and clients are steered to other members "
				"until it moves again\n", idle,
				prog_name(what >= 0 ? what
					: __atomic_load_n(&C.prog_what,
						__ATOMIC_RELAXED)));
		}
		if ((unsigned long long)(now - C.stall_since_ms) >
		        C.st.apply_stall_ms_max)
			C.st.apply_stall_ms_max =
				(unsigned long long)(now - C.stall_since_ms);
		return 1;
	}
	if (pc_node_stalled() &&
	        now - C.stall_last_ms >= limit) {
		pc_node_set_stalled(0);
		LM_NOTICE("cluster: the cluster thread is moving again - "
			"stalled for %lld ms, steady for %d ms since; this "
			"node reports %s\n",
			C.stall_last_ms - C.stall_since_ms, limit,
			pc_node_state_name(pc_node_state()));
	}
	return pc_node_stalled();
}

void pc_cluster_beat_thread(volatile int *stop)
{
	while (!*stop) {
		struct timespec ts = { 0, 250L * 1000000 };
		unsigned char a[sizeof C.wr.alive], ma[sizeof C.wr.malive];
		size_t alen, mlen;

		int stalled, was = pc_node_stalled();

		nanosleep(&ts, NULL);
		stalled = stall_check(cl_now_ms());
		/* the beat that says STALLED goes out NOW, not when
		 * the overdue window next comes round */
		if (cl_now_ms() - clwire_sent_ms(&C.wr) < BEAT_OVERDUE_MS &&
		        !(stalled && !was))
			continue;
		clwire_beat_take(&C.wr, a, &alen, ma, &mlen);
		if (!alen)
			continue;              /* nothing built yet (joining) */
		/* the LAST frame the cluster thread built; this thread corrects only
		 * the state, through the same overlay, so a node not READY keeps its own */
		if (stalled)
			(void)clmemb_alive_patch_state(a, alen, pc_node_state(),
				pc_node_reason());
		ctl_send(a, alen);
		/* a stalled MASTER's claim is not re-sent: it would hold the fleet to a master
		 * that admits nobody; silence lets MASTER_DEAD_MS elect */
		if (mlen && !stalled)
			ctl_send(ma, mlen);
		C.st.hb_watchdog++;
		/* rate-limited: these lines tell "the peer thread starved its beats" from "the
		 * beats flowed but a peer went deaf" */
		{
			static long long logged_ms;
			long long nl = cl_now_ms();

			/* !logged_ms: the clock counts from boot, so the interval
			 * alone would silence the first line */
			if (!logged_ms || nl - logged_ms >= 10000) {
				logged_ms = nl;
				LM_NOTICE("cluster: heartbeat watchdog "
					"covering for a stalled peer thread "
					"(%llu total)\n",
					(unsigned long long)C.st.hb_watchdog);
			}
		}
		clwire_mark_sent(&C.wr, cl_now_ms());
	}
}

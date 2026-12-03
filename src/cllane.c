/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cllane.c - the frame lane's glue: the TCP probe before a silent peer is given up, the forced
 * lane and its retry by UDP.  Peer thread; /stats reads the counters. */
#include "compat/dprint.h"
#include "cluster.h"
#include "cladmit.h"
#include "clane.h"
#include "clprobe.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clsend.h"
#include "logrl.h"
#include "pcaddr.h"
#include "clstate.h"
#include "clforeign.h"
#include "cllane.h"

/* a forced lane is not for ever - see lane_retry_tick */
static long long cl_lane_retry_ms = 30000;
static unsigned long long lane_restored;

void pc_cluster_set_lane_retry(int s)
{
	cl_lane_retry_ms = s > 0 ? (long long)s * 1000 : 30000;
}

unsigned long long pc_cluster_lane_restored(void)
{
	return lane_restored;
}

/* before a peer silent on UDP is purged or a master declared dead, ask whether TCP still reaches
 * it; alive on TCP means UDP is blocked on this path: force the lane both ways (unicast only) */
#define LANE_PROBE_MS 3000
/* TCP alone may be a new process on the old address: a UDP probe answered inside this says so.
 * Asked again every LANE_RESEND_MS: a process still starting may drop the first ask unseen */
#define LANE_ASK_MS 3000
#define LANE_RESEND_MS 250
static struct clprobe_tab lane_probes;

/* 1 = TCP says it lives (or may - the probe is still out): keep it */
int lane_keeps(const pc_addr *a, long long silent_ms,
		long long now)
{
	long long age;
	struct lprobe *pm;
	int st;

	if (!cl_unicast || cl_max_dgram <= 0 || frx_since(a, now - silent_ms))
		return 0;
	st = clane_tcp_state(a, &age);
	pm = clprobe_slot(&lane_probes, a, 1, now);
	if (st == CLANE_TCP_UP) {
		pm->ms = 0;
		if (!clane_forced(a)) {
			unsigned char m = M_LANE_FORCE;

			/* asked inside this silence and answered by UDP: the path works, the silence
			 * is the incarnation we knew - it is gone, whatever now listens on TCP */
			if (pm->ask_ms >= now - silent_ms && pm->heard_ms >= pm->ask_ms)
				return 0;
			if (pm->ask_ms < now - silent_ms) {
				m = M_LANE_PROBE;
				pm->ask_ms = pm->sent_ms = now;
				(void)clsend_seal_udp(a, &m, 1);
				return 1;
			}
			if (now - pm->ask_ms < LANE_ASK_MS) {
				if (now - pm->sent_ms >= LANE_RESEND_MS) {
					m = M_LANE_PROBE;
					pm->sent_ms = now;
					(void)clsend_seal_udp(a, &m, 1);
				}
				return 1;
			}
			clane_force(a, 1);
			clsend_seal(a, &m, 1);       /* forced: it goes by the lane */
			lane_probes.saves++;
			if (pc_logrl_ok(LRL_LANE_FORCE, a))
				LM_ERR("cluster: %s:%d has sent no UDP for %lld s but answers "
					"on TCP - UDP is blocked or lost on this path; "
					"everything between the two now goes over the TCP "
					"lane\n", pc_addr_str(a), pc_addr_port(a),
					silent_ms / 1000);
		}
		return 1;
	}
	if (!pm->ms) {
		pm->ms = now;                  /* ask once */
		clane_probe(a);
		return 1;
	}
	return now - pm->ms < LANE_PROBE_MS && st == CLANE_TCP_PENDING;
}

/* whether the frame being dispatched came by the TCP lane - set by
 * drain_lane around its dispatch, so a lane frame never counts as UDP */
int rx_via_lane;

/* every lane_retry_s, probe each peer this node forced to the lane by plain UDP; the answer comes
 * by UDP too, proving both directions, and only then is the force lifted (lane_probe_r) */
void lane_retry_tick(long long now)
{
	static long long last;
	unsigned char m = M_LANE_PROBE;
	int i;

	if (!cl_unicast || cl_max_dgram <= 0 || now - last < cl_lane_retry_ms)
		return;
	last = now;
	for (i = 0; i < C.pt.n_peers; i++)
		if (C.pt.peers[i].node && clane_forced(&C.pt.peers[i].addr))
			(void)clsend_seal_udp(&C.pt.peers[i].addr, &m, 1);
}

void handle_lane_probe(const pc_addr *from)
{
	unsigned char m = M_LANE_PROBE_R;

	if (!rx_via_lane)
		(void)clsend_seal_udp(from, &m, 1);
}

void handle_lane_probe_r(const pc_addr *from)
{
	struct lprobe *pm;

	if (!rx_via_lane && (pm = clprobe_slot(&lane_probes, from, 0, cl_now_ms())))
		pm->heard_ms = cl_now_ms();
	if (!rx_via_lane)
		cladmit_probe_answered(clpeers_by_addr(&C.pt, from), cl_now_ms());
	if (rx_via_lane || !clane_forced(from))
		return;
	clane_force(from, 0);
	lane_restored++;
	if (pc_logrl_ok(LRL_LANE_BACK, from))
		LM_NOTICE("cluster: UDP to and from %s:%d works again - frames to it go "
			"by UDP, the TCP lane is the fallback again\n",
			pc_addr_str(from), pc_addr_port(from));
}

void handle_lane_force(const pc_addr *from)
{
	if (!cl_unicast || cl_max_dgram <= 0 || clane_forced(from))
		return;
	clane_force(from, 1);
	LM_WARN("cluster: %s:%d asks for TCP - it hears none of this node's "
		"UDP; everything to it now goes over the lane\n",
		pc_addr_str(from), pc_addr_port(from));
}

unsigned long long pc_cluster_lane_saves(void)
{
	return lane_probes.saves;
}

void pc_cluster_lane_info(struct clane_figs *f, int *max_dgram,
		int *lane_port)
{
	clane_figures(f);
	*max_dgram = cl_unicast ? cl_max_dgram : 0;
	*lane_port = cl_unicast && cl_max_dgram ? cl_lane_port : 0;
}

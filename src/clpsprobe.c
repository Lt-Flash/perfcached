/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clpsprobe.c - the pub/sub relay plane: decided in clps.c, said here.  The relay port's open
 * (init) and the peer thread's probe of each peer's relay port. */
#include <string.h>

#include "compat/dprint.h"
#include "cluster.h"
#include "clpeers.h"
#include "clps.h"
#include "clrp.h"
#include "psrelay.h"
#include "pcaddr.h"
#include "clstate.h"
#include "clpsprobe.h"

int pc_cluster_pubsub_rx_open(int port, int threads)
{
	int why, err, n = clps_rx_open(port, threads, &why, &err);

	if (why == CLPS_RX_TAKEN)
		LM_WARN("cluster: pub/sub relay port %s:%d is taken - relays stay on "
			"the cluster socket (set [cluster] pubsub_port, or "
			"pubsub_rx_threads = 0 to silence this)\n",
			pc_addr_str(&C.self_addr), port);
	else if (why == CLPS_RX_BIND)
		LM_WARN("cluster: cannot bind pub/sub relay port %s:%d (%s) - "
			"relays stay on the cluster socket\n",
			pc_addr_str(&C.self_addr), port, strerror(err));
	else if (why == CLPS_RX_OPEN)
		LM_NOTICE("cluster: pub/sub relays on %s:%d, %d receive thread(s)%s\n",
			pc_addr_str(&C.self_addr), port, n, n < 2 ? "" :
			clps_rx_lanes() ? ", one per sending lane" :
			", spread by the kernel's hash (no lane filter)");
	return n;
}

/* the cluster thread, once a second: probe each live peer's relay port
 * until it answers, re-confirm while it does, and say so on a change */
void ps_probe_tick(long long now)
{
	int i;

	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		switch (clps_probe_peer(p, now)) {
		case CLPS_EV_DIRECT:
			LM_NOTICE("cluster: pub/sub relays to node %d now use its relay "
				"port %u\n", p->node, (unsigned)p->ps.port);
			break;
		case CLPS_EV_STOPPED:
			LM_WARN("cluster: node %d stopped answering on relay port %u - "
				"relays to it fall back to the cluster socket\n",
				p->node, (unsigned)p->ps.port);
			break;
		case CLPS_EV_SILENT:
			LM_WARN("cluster: node %d advertises pub/sub relay port %u but "
				"has not answered there in 10 s - relays to it stay on the "
				"cluster socket (a firewall between the nodes?)\n",
				p->node, (unsigned)p->ps.port);
			break;
		}
		/* replication's own answer on the same port */
		switch (clrp_probe_peer(p, now)) {
		case CLPS_EV_DIRECT:
			LM_NOTICE("cluster: replication to node %d now uses its relay "
				"port %u\n", p->node, (unsigned)p->rp.port);
			break;
		case CLPS_EV_STOPPED:
			LM_WARN("cluster: node %d stopped answering replication probes "
				"on relay port %u - replication to it falls back to the "
				"cluster socket\n", p->node, (unsigned)p->rp.port);
			break;
		case CLPS_EV_SILENT:
			if (psr_path_direct(&p->ps, now))
				LM_NOTICE("cluster: node %d takes relays on port %u but "
					"not replication (an older build, or apply_threads) - "
					"replication to it stays on the cluster socket\n", p->node,
					(unsigned)p->rp.port);
			break;
		}
	}
}

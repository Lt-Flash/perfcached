/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cldigest.c - the config identity: the digest of the interchange config every keepalive
 * carries, the comparison with a peer's and the shout when they differ.  The setter runs
 * before the threads start; the rest on the peer thread, the refused list on a worker. */
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "compat/dprint.h"
#include "config.h"                    /* PC_MAX_COLLECTIONS */
#include "store.h"
#include "upstream.h"
#include "cluster.h"
#include "clinit.h"
#include "clrefuse.h"
#include "logrl.h"
#include "pcaddr.h"
#include "clstate.h"
#include "cldigest.h"

/* ---- the config identity: every ALIVE carries a digest of the interchange config (mode, its
 * parameters, the collection SET); disagreeing nodes never exchange.  Local sizing is not in it */
static uint64_t digest_of(int cfg_only)
{
	const char *names[PC_MAX_COLLECTIONS];
	char ro[PC_MAX_COLLECTIONS][PC_COL_NAME_MAX + 4];
	struct clinit_digest_in in;
	int i, k = 0, n = pc_store_count();

	/* a mismatch would fold a different number of collections on one side of an
	 * upgrade and refuse every join */
	_Static_assert(CLINIT_MAX_NAMES == PC_MAX_COLLECTIONS,
		"clinit's name bound must match the store's");

	/* zeroed first: an unset field is not a wrong digest but a RANDOM one - every
	 * join refused, looking like a network fault */
	memset(&in, 0, sizeof in);
	if (n > PC_MAX_COLLECTIONS)
		n = PC_MAX_COLLECTIONS;
	/* upstream_writes = refuse must be agreed on, so a refusing collection is
	 * digested as <name>!ro; without the flag the digest is unchanged */
	for (i = 0; i < n; i++) {
		const char *nm = cfg_only ? pc_store_cfg_name(i) : pc_store_name(i);

		if (cfg_only && !nm)
			continue;
		/* a dropped collection's slot keeps its name until a restart: folded, it refused
		 * every restarted peer for good (prod, 12-01) */
		if (!cfg_only && !pc_store_live(i))
			continue;
		names[k] = nm;
		if (nm && pc_upstream_refuses_writes(nm, strlen(nm))) {
			snprintf(ro[k], sizeof ro[k], "%s!ro", nm);
			names[k] = ro[k];
		}
		k++;
	}
	in.mode = C.cfg_mode;
	in.eager = C.cfg_eager;
	in.replicas = C.cfg_replicas;
	in.wal = C.cfg_wal;
	in.route_algo = PC_ROUTE_ALGO;
	in.names = names;
	in.n_names = k;
	return clinit_config_digest(&in);
}

/* every name in the registry, runtime creates included: what a 0.7.5 peer compares */
uint64_t config_digest(void)
{
	return digest_of(0);
}

/* the config's collection set alone: a runtime create is agreed by its announce, and folding it
 * here split the fleet while the announce was on its way (cfg2 on the wire) */
uint64_t config_digest2(void)
{
	return digest_of(1);
}

int pc_cluster_refused(struct pc_refused_peer *out, int max, long long fresh_ms)
{
	long long now = cl_now_ms();
	int i, n = clrefuse_list(out, max, now, fresh_ms);

	for (i = 0; i < n; i++) {
		out[i].since_ms = now - out[i].since_ms;
		out[i].last_ms = now - out[i].last_ms;
	}
	return n;
}

/* a peer's interchange config differs from ours: by the config's set when it sends one, else
 * (an older build) by the digest that folds every name; @ours gets the one compared */
int digest_differs(int have2, uint64_t theirs2, uint64_t theirs, uint64_t *ours)
{
	static int full = -1;

	/* PERFCACHED_TEST_FULL_DIGEST: compare as a 0.7.5 node does, by the digest of every name */
	if (full < 0)
		full = getenv("PERFCACHED_TEST_FULL_DIGEST") != NULL;
	if (full)
		have2 = 0;
	*ours = have2 ? config_digest2() : config_digest();
	return (have2 ? theirs2 : theirs) != *ours;
}

void pc_cluster_set_config(int mode, int eager,
		int authoritative, int client_port, int resp_port,
		int http_port, int wal, int replicas)
{
	C.cfg_mode = mode;
	C.cfg_eager = eager;
	C.cfg_replicas = mode == PC_MODE_SPREAD ? replicas : 0;
	C.cfg_authoritative = authoritative;
	C.cfg_client_port = client_port;
	C.cfg_resp_port = resp_port;
	C.cfg_http_port = http_port;
	C.cfg_wal = wal != 0;
}

/* Loud, but once per peer address: a mismatching node retries its ALIVE
 * every second and must not turn the log into a flood. */
void shout_mismatch(const pc_addr *from, int their_mode,
		int their_eager, uint64_t theirs, uint64_t ours, int their_wal)
{
	int i, slot = -1;

	for (i = 0; i < PC_CL_MAXPEER; i++) {
		if (pc_addr_is_empty(&C.cfg_shouted[i])) {
			if (slot < 0)
				slot = i;
		} else if (pc_addr_eq_host(&C.cfg_shouted[i], from)) {
			return;
		}
	}
	if (slot >= 0)
		C.cfg_shouted[slot] = *from;
	else if (!pc_logrl_ok(LRL_CFG_MISMATCH, from))
		return;                /* table full: the shared rate limit */
	/* the keepalive carries only the peer's mode and eager, so print ALL our digest inputs to
	 * compare with this line on the other node */
	{
		char cols[256];
		int i, n = pc_store_count(), off = 0;

		cols[0] = 0;
		for (i = 0; i < n && off < (int)sizeof cols - 2; i++)
			if (pc_store_live(i))
				off += snprintf(cols + off, sizeof cols - (size_t)off,
					"%s%s", off ? "," : "", pc_store_name(i));
		LM_ERR("cluster: REFUSING peer %s - our full interchange "
			"config: mode=%s eager=%d wal=%s replicas=%d "
			"placement=%s collections=%s.%s\n",
			pc_addr_str(from),
			C.cfg_mode == PC_MODE_PROXY ? "proxy" :
			C.cfg_mode == PC_MODE_SPREAD ? "spread" :
			C.cfg_mode == PC_MODE_SHARD ? "shard" : "store",
			C.cfg_eager, C.cfg_wal ? "on" : "off", C.cfg_replicas,
			PC_ROUTE_ALGO, cols,
			their_mode == C.cfg_mode && their_eager == C.cfg_eager
			? "  Mode and eager MATCH, so the digests differ in the "
			  "WAL posture, replicas, placement or the collection "
			  "set - compare with this line on the refused node." : "");
	}
	LM_ERR("cluster: REFUSING peer %s - its interchange config differs "
		"from ours.  It runs mode=%s eager=%d (digest "
		"%016llx); we run mode=%s eager=%d placement=%s (digest "
		"%016llx).  A cluster is ONE mode over ONE collection set "
		"with ONE placement function - members that disagree would "
		"lose data silently, so this peer is not joined.  Fix "
		"[cluster] mode/collections to match, upgrade the peer if "
		"its build places keys differently, or run it on its own "
		"multicast group.%s%s\n",
		pc_addr_str(from),
		their_mode == PC_MODE_PROXY ? "proxy" :
		their_mode == PC_MODE_SPREAD ? "spread" :
		their_mode == PC_MODE_SHARD ? "shard" : "store",
		their_eager, (unsigned long long)theirs,
		C.cfg_mode == PC_MODE_PROXY ? "proxy" :
		C.cfg_mode == PC_MODE_SPREAD ? "spread" :
		C.cfg_mode == PC_MODE_SHARD ? "shard" : "store",
		C.cfg_eager, PC_ROUTE_ALGO,
		(unsigned long long)ours,
		C.cfg_authoritative ? "" :
		"  (neither side declares [cluster] collections - without it "
		"nothing can be checked beyond this digest)",
		/* when the peer said its posture and it is the
		 * difference, say so - the digest alone cannot */
		!their_wal || (their_wal == 2) == (C.cfg_wal != 0) ? "" :
		C.cfg_wal
		? "  The WAL posture differs: it runs WITHOUT a WAL and we "
		  "log one - a fleet is uniform, give every node a [wal] or "
		  "none (S73b)."
		: "  The WAL posture differs: it logs a WAL and we run without "
		  "one - a fleet is uniform, give every node a [wal] or none "
		  "(S73b).");
}

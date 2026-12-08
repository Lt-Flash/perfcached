/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clforeign.c - the cluster id at the door: which datagrams a node's cluster id admits, the
 * foreign clusters it hears and the id a node with none last heard.  The peer thread writes;
 * /stats reads the lists under their locks. */
#include <pthread.h>
#include <stdio.h>
#include <string.h>

#include "compat/dprint.h"
#include "cluster.h"
#include "clcid.h"
#include "clmsg.h"
#include "clwire.h"
#include "logrl.h"
#include "pcaddr.h"
#include "clstate.h"
#include "clforeign.h"
#include "clhint.h"

static unsigned long long cid_foreign_seen;

/* every OTHER established cluster this node hears (same seeds or group): which, from where, how
 * recently, and an ERROR the first time; never a merge.  Cluster thread writes, /stats reads */
#define FOREIGN_MAX     16
#define FOREIGN_KEEP_MS (5 * 60 * 1000)
static pthread_mutex_t foreign_mx = PTHREAD_MUTEX_INITIALIZER;
static struct {
	unsigned char cid[16];
	pc_addr a;              /* the last sender */
	long long first_ms, last_ms;
	unsigned long long frames;
} foreign[FOREIGN_MAX];
static int foreign_n;

static void foreign_note(const unsigned char *cid, const unsigned char *mine,
		const pc_addr *from, long long now)
{
	int i, slot = -1, oldest = 0;
	char a[37], b[37];

	pthread_mutex_lock(&foreign_mx);
	for (i = 0; i < foreign_n; i++) {
		if (!memcmp(foreign[i].cid, cid, 16)) {
			slot = i;
			break;
		}
		if (foreign[i].last_ms < foreign[oldest].last_ms)
			oldest = i;
	}
	if (slot >= 0 && now - foreign[slot].last_ms < FOREIGN_KEEP_MS) {
		foreign[slot].a = *from;
		foreign[slot].last_ms = now;
		foreign[slot].frames++;
		pthread_mutex_unlock(&foreign_mx);
		return;
	}
	if (slot < 0)
		slot = foreign_n < FOREIGN_MAX ? foreign_n++ : oldest;
	memcpy(foreign[slot].cid, cid, 16);
	foreign[slot].a = *from;
	foreign[slot].first_ms = foreign[slot].last_ms = now;
	foreign[slot].frames = 1;
	pthread_mutex_unlock(&foreign_mx);
	pc_cid_str(cid, a);
	pc_cid_str(mine, b);
	LM_ERR("cluster: a SECOND cluster is on this network - %s:%d belongs "
		"to cluster %s, this node to %s.  Nothing is exchanged with it "
		"and the two never merge; if one fleet was meant, a node has "
		"another cluster's id in its state directory (or its pin "
		"differs)\n", pc_addr_str(from), pc_addr_port(from),
		a, b);
}

/* the last datagram each sender had refused as another cluster's: UDP reaches us from it, so a
 * silence it shows is no blocked path (a cold-start race), and the lane is not forced for it */
#define FRX_MAX 16
static pthread_mutex_t frx_mx = PTHREAD_MUTEX_INITIALIZER;
static struct { pc_addr a; long long ms; } frx[FRX_MAX];
static int frx_n;

static void frx_note(const pc_addr *a, long long now)
{
	int i, old = 0;

	pthread_mutex_lock(&frx_mx);
	for (i = 0; i < frx_n && !addr_eq(&frx[i].a, a); i++)
		if (frx[i].ms < frx[old].ms)
			old = i;
	if (i == frx_n)
		i = frx_n < FRX_MAX ? frx_n++ : old;
	frx[i].a = *a;
	frx[i].ms = now;
	pthread_mutex_unlock(&frx_mx);
}

int frx_since(const pc_addr *a, long long since)
{
	int i, r = 0;

	pthread_mutex_lock(&frx_mx);
	for (i = 0; i < frx_n && !r; i++)
		r = addr_eq(&frx[i].a, a) && frx[i].ms >= since;
	pthread_mutex_unlock(&frx_mx);
	return r;
}

int pc_cluster_foreign_list(char *ids, int cap_ids, char addrs[][24],
		long long *ago_ms, unsigned long long *frames, int cap)
{
	long long now = cl_now_ms();
	int i, n = 0;

	pthread_mutex_lock(&foreign_mx);
	for (i = 0; i < foreign_n && n < cap && n < cap_ids; i++) {
		if (now - foreign[i].last_ms >= FOREIGN_KEEP_MS)
			continue;
		pc_cid_str(foreign[i].cid, ids + n * 37);
		snprintf(addrs[n], 24, "%s:%d",
			pc_addr_str(&foreign[i].a),
			pc_addr_port(&foreign[i].a));
		ago_ms[n] = now - foreign[i].last_ms;
		frames[n] = foreign[i].frames;
		n++;
	}
	pthread_mutex_unlock(&foreign_mx);
	return n;
}

/* the id a node with NONE last heard on a live member's beat, so it founds INTO that cluster, not
 * under an id its old members would refuse; written only while id-less, so the lock is free */
pthread_mutex_t cid_heard_mx = PTHREAD_MUTEX_INITIALIZER;
unsigned char cid_heard[CLWIRE_CID_LEN];
long long cid_heard_ms;

/* may this datagram be handled (clcid.h)?  No id yet or the same id: all; zero id: no authority
 * kinds; foreign: refused, but a provisional non-member hears a foreign master (cold start) */
int cid_admit(const unsigned char *buf, int type,
		const pc_addr *from)
{
	unsigned char mine[16], z[16];
	const unsigned char *theirs = CLWIRE_HDR_CID(buf);
	int st = clwire_cid(mine);
	long long now;
	char a[37], b[37];

	memset(z, 0, sizeof z);
	if (st == CLWIRE_CID_NONE) {
		if ((type == M_ALIVE || type == M_MASTER_ALIVE) &&
		        memcmp(theirs, z, 16) != 0) {
			pthread_mutex_lock(&cid_heard_mx);
			memcpy(cid_heard, theirs, 16);
			cid_heard_ms = cl_now_ms();
			pthread_mutex_unlock(&cid_heard_mx);
		}
		return 1;
	}
	if (!memcmp(theirs, mine, 16))
		return 1;
	/* a zero id is a node that has joined nothing (restarted without state, still
	 * owning keys): its data plane flows, but a blank node is never a master */
	if (!memcmp(theirs, z, 16))
		return type != M_MASTER_ALIVE && type != M_CLMAP &&
			type != M_ASSIGN && type != M_JOIN_REJ &&
			type != M_JOIN_WAIT && type != M_CLSYNC &&
			type != M_CLSYNC_ACK && type != M_DEMOTE &&
			type != M_FLEETSTOP && type != M_COL_SET &&
			type != M_STATS_RESET && type != M_ALERT_RELAY;
	if (st == CLWIRE_CID_PROVISIONAL && C.role != PC_ROLE_MEMBER &&
	        type == M_MASTER_ALIVE)
		return 1;
	/* our provisional cluster's master now speaks for another: it yielded inside its grace, and
	 * a member left behind would wait for ever in a cluster nobody else is in - follow it */
	if (st == CLWIRE_CID_PROVISIONAL && C.role == PC_ROLE_MEMBER &&
	        (type == M_ALIVE || type == M_MASTER_ALIVE) && addr_eq(from, &C.master_addr)) {
		pc_cid_str(theirs, a);
		LM_WARN("cluster: master %s now speaks for cluster %s - it yielded while ours was "
			"provisional; re-joining through it\n", pc_addr_str(from), a);
		pc_cid_drop();
		C.master_id = 0;               /* a member there now: the winner's beacon is joined */
		C.master_seen_ms = 0;
		join_again(NULL);
		return 0;
	}
	__atomic_fetch_add(&cid_foreign_seen, 1, __ATOMIC_RELAXED);
	frx_note(from, cl_now_ms());
	/* in unicast mode a refused PROVISIONAL founder is still passed to the master, or
	 * two founders of a cold start never meet; never an established foreigner */
	if (cl_unicast && (CLWIRE_HDR_FLAGS(buf) & CLWIRE_F_PROVISIONAL))
		mesh_note(from, type, 1);
	/* once a minute per sender, and only between established clusters:
	 * a provisional foreigner is a founder about to yield */
	if ((CLWIRE_HDR_FLAGS(buf) & CLWIRE_F_PROVISIONAL) ||
	        st != CLWIRE_CID_ESTABLISHED)
		return 0;
	now = cl_now_ms();
	foreign_note(theirs, mine, from, now);
	if (!pc_logrl_ok(LRL_FOREIGN_CID, from))
		return 0;
	pc_cid_str(theirs, a);
	pc_cid_str(mine, b);
	LM_WARN("cluster: ignoring %s - it belongs to cluster %s, this node "
		"to cluster %s; clusters never merge, nothing is exchanged "
		"with it (foreign_seen %llu)\n", pc_addr_str(from), a,
		b, __atomic_load_n(&cid_foreign_seen, __ATOMIC_RELAXED));
	return 0;
}

/* about to join this datagram's sender: drop a provisional id only if it is ANOTHER cluster (a
 * cold-start race); a step-down inside this one keeps it, or its own members refuse a new id */
void cid_follow_foreign(void)
{
	unsigned char mine[CLWIRE_CID_LEN];

	if (rx_hdr && clwire_cid(mine) == CLWIRE_CID_PROVISIONAL &&
	        memcmp(CLWIRE_HDR_CID(rx_hdr), mine, CLWIRE_CID_LEN) != 0)
		pc_cid_drop();
}

void pc_cluster_cid_info(char out[37], const char **state,
		unsigned long long *foreign)
{
	unsigned char c[16];
	int st = pc_cid_get(c);

	pc_cid_str(st ? c : NULL, out);
	*state = pc_cid_state_name(st);
	*foreign = __atomic_load_n(&cid_foreign_seen, __ATOMIC_RELAXED);
}

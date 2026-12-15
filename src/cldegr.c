/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* cldegr.c - S537: a lossy link makes a peer DEGRADED, not up or down.  Two layers (DESIGN 12on):
 * per pair, this node's own figures decide whom its own requests wait for (rule 6, at once, no
 * agreement); the verdict, from the loss lists every beat carries, decides roles, the dashboard
 * and what clients are told (rule 7).  The peer thread runs all of it; the snapshot the stats and
 * the alerts read is copied under a lock once a beat. */
#include <pthread.h>
#include <stdio.h>
#include <string.h>
#include <time.h>

#include "compat/dprint.h"
#include "cluster.h"
#include "clloss.h"
#include "clpeers.h"
#include "clstate.h"
#include "clpeerg.h"                 /* prefer_id: the handover */
#include "cldegr.h"

/* [cluster] degraded_enter_pct / degraded_leave_pct / degraded_timeout_ms (0 = auto) */
static int enter_pct = 10, leave_pct = 2, timeout_cfg;

static struct clloss_mx mx;
static struct clloss_verdict V;        /* the last verdict, peer thread */
static int self_deg;
static long long self_since_ms, self_clear_ms, last_handover_ms;
static unsigned rot;                   /* the rotating window of this node's list */
static int no_healthy_standby, standby_kept;
static long long nostandby_said_ms, nohand_said_ms;

/* what the stats and the alerts read */
static pthread_mutex_t snap_mx = PTHREAD_MUTEX_INITIALIZER;
static struct pc_cl_degraded snap;
/* per degraded node, who sees it lossy: "node 1 (28%), node 2 (31%)" */
static char snap_who[16][160];
static unsigned long long n_entered, n_left, n_handovers;

static long long wall_ms(long long mono_then, long long mono_now)
{
	struct timespec ts;

	clock_gettime(CLOCK_REALTIME, &ts);
	return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000 - (mono_now - mono_then);
}

void pc_cluster_set_degraded(int e, int l, int timeout_ms)
{
	enter_pct = e;
	leave_pct = l;
	timeout_cfg = timeout_ms;
}

/* the short per-request timeout a degraded holder gets in shard/proxy/spread: what a pull to it
 * is cut by.  Set when the cluster starts, from pull_timeout_ms */
void cldeg_init(int pull_timeout_ms)
{
	int t = timeout_cfg > 0 ? timeout_cfg : pull_timeout_ms / 4;

	if (t < 1)
		t = 1;
	clpeers_degraded_cut_ms = t < pull_timeout_ms ? pull_timeout_ms - t : 0;
}

int cldeg_self_degraded(void)
{
	return __atomic_load_n(&self_deg, __ATOMIC_RELAXED);
}

void cldeg_heard(struct peer *p, const struct clmemb_alive *a, long long now)
{
	if (a->have & CLMEMB_A_SEQ)
		clloss_pair_beat(&p->loss, a->beat_seq, now,
			clloss_silence_gap(clpeers_suspect_ms));
	if (a->have & CLMEMB_A_LOSS) {
		struct clloss_ent e[CLMEMB_LOSS_MAX];
		int i;

		for (i = 0; i < a->nloss; i++) {
			e[i].node = a->loss[i].node;
			e[i].pct = a->loss[i].pct;
		}
		(void)clloss_mx_report(&mx, a->node, a->loss_total, e, a->nloss, now, 1000);
	} else if (a->have & CLMEMB_A_SEQ) {
		/* a new build with no list: it sees no loss */
		clloss_mx_forget(&mx, a->node);
	}
}

/* this node's own list: every peer DEGRADED from here, with its worse share */
static int self_list(struct clloss_ent *all)
{
	long long now = cl_now_ms();
	int i, n = 0;

	for (i = 0; i < C.pt.n_peers && n < PC_CL_MAXPEER; i++) {
		struct peer *p = &C.pt.peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!node || !clpeers_live(p, now) || !p->loss.degraded)
			continue;
		all[n].node = (uint16_t)node;
		all[n].pct = (uint8_t)clloss_pair_report(&p->loss);
		n++;
	}
	return n;
}

int cldeg_beat_list(struct clmemb_loss *out, int room, int *total)
{
	struct clloss_ent all[PC_CL_MAXPEER], pick[CLLOSS_LIST_MAX];
	int n = self_list(all), k, i;

	*total = n;
	k = clloss_list_pick(all, n, rot++, room, pick);
	for (i = 0; i < k; i++) {
		out[i].node = pick[i].node;
		out[i].pct = pick[i].pct;
	}
	return k;
}

int cldeg_seen_lossy(int node)
{
	return node > 0 && node < CLLOSS_NODES && (V.flag[node] & (CLLOSS_V_SEEN | CLLOSS_V_DEG));
}

int cldeg_reported_by(int node)
{
	return node > 0 && node < CLLOSS_NODES ? mx.cnt[node] : 0;
}

void cldeg_note_standby(int none_healthy, int kept)
{
	no_healthy_standby = none_healthy;
	standby_kept = kept;
}

/* a verdict that stops holding goes after CLLOSS_VERDICT_GRACE_MS: one observer's report lost on
 * its own lossy link does not flip the node out and back in */
static int verdict_step(int now_deg, unsigned char *deg, long long *since, long long *clear,
		long long now)
{
	if (now_deg) {
		*clear = 0;
		if (!*deg) {
			*deg = 1;
			*since = now;
			return 1;
		}
		return 0;
	}
	if (!*deg)
		return 0;
	if (!*clear)
		*clear = now;
	if (now - *clear < CLLOSS_VERDICT_GRACE_MS)
		return 0;
	*deg = 0;
	*since = *clear = 0;
	return -1;
}

/* the candidates for a handover: every live member but this node, as the verdict sees it */
static int candidates(struct clloss_cand *c, long long now)
{
	int i, n = 0;

	for (i = 0; i < C.pt.n_peers && n < PC_CL_MAXPEER; i++) {
		struct peer *p = &C.pt.peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!node || !clpeers_live(p, now))
			continue;
		c[n].node = node;
		c[n].ok = clpeers_usable(p, now) && p->nstate == PC_NST_READY;
		c[n].flag = node < CLLOSS_NODES ? V.flag[node] : 0;
		if (p->deg_verdict)
			c[n].flag |= CLLOSS_V_DEG;
		c[n].by = node < CLLOSS_NODES ? mx.cnt[node] : 0;
		n++;
	}
	return n;
}

/* rule 9: a master the fleet finds DEGRADED hands over - the master_prefer handover, no
 * election - once the verdict held a minute, once in five minutes at most, to the standby when
 * it is healthy, never to a node a healthy observer reports lossy, never when the network is the
 * lossy one */
static void roles_tick(long long now)
{
	struct clloss_cand c[PC_CL_MAXPEER];
	int to;

	if (C.role != PC_ROLE_MASTER ||
	    !clloss_handover_due(self_deg, V.network, __atomic_load_n(&prefer_id, __ATOMIC_ACQUIRE),
	        self_since_ms, last_handover_ms, now))
		return;
	to = clloss_handover_pick(c, candidates(c, now), C.backup_id);
	if (!to) {
		if (now - nohand_said_ms >= 60000) {
			nohand_said_ms = now;
			LM_WARN("cluster: this master is DEGRADED (its peers lose its packets) but no "
				"healthy member can take over - it stays master\n");
		}
		return;
	}
	last_handover_ms = now;
	n_handovers++;
	prefer_ms = now;
	__atomic_store_n(&prefer_id, to, __ATOMIC_RELEASE);
	LM_WARN("cluster: this master is DEGRADED for %lld s (a majority of its peers lose its "
		"packets) - handing mastership to node %d, a healthy member\n",
		(now - self_since_ms) / 1000, to);
}

/* "node 1 (28%), node 2 (31%)": who sees @t lossy, and how much */
static void who_sees(int t, const int *mem, int nmem, char *out, size_t cap)
{
	size_t o = 0;
	int i;

	out[0] = 0;
	for (i = 0; i < nmem && o < cap; i++) {
		int pct = clloss_mx_get(&mx, mem[i], t);

		if (pct)
			o += (size_t)snprintf(out + o, cap - o, "%snode %d (%d%%)", o ? ", " : "",
				mem[i], pct);
	}
}

void cldeg_tick(long long now)
{
	int mem[PC_CL_MAXPEER + 1], nmem = 0, i, r;
	struct clloss_ent own[PC_CL_MAXPEER];
	int nown;

	static int inited;

	if (!inited) {
		cldeg_init(C.pull_timeout_ms);
		inited = 1;
	}
	if (!C.node_id)
		return;
	/* the pair states: this node's own figures, acted on at once */
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!node)
			continue;
		if (!clpeers_live(p, now)) {
			/* gone for 10 s: what was measured of it is stale when it returns */
			if (p->loss.degraded || p->deg_verdict || p->loss.seq_on)
				clpeers_loss_reset(p);
			continue;
		}
		mem[nmem++] = node;
		r = clloss_pair_tick(&p->loss, now, enter_pct, leave_pct);
		if (r > 0) {
			n_entered++;
			LM_NOTICE("cluster: node %d (%s) is DEGRADED from this node - %d%% of its "
				"beats lost, %d%% of the answers late or lost; requests do not wait "
				"for it\n", node, pc_addr_str(&p->addr), p->loss.beats_pct < 0 ? 0
				: p->loss.beats_pct, p->loss.answers_pct < 0 ? 0 : p->loss.answers_pct);
		} else if (r < 0) {
			n_left++;
			LM_NOTICE("cluster: node %d (%s) is no longer DEGRADED from this node - "
				"under %d%% lost for %d s\n", node, pc_addr_str(&p->addr), leave_pct,
				CLLOSS_WIN_S);
		}
	}
	mem[nmem++] = C.node_id;
	/* this node's own list goes into the matrix as any observer's does */
	nown = self_list(own);
	(void)clloss_mx_report(&mx, C.node_id, nown, own, nown, now, 1000);
	clloss_mx_expire(&mx, now);
	/* under the lock: pc_cluster_peer_loss reads its counts from another thread */
	pthread_mutex_lock(&snap_mx);
	clloss_verdict(&mx, mem, nmem, &V);
	pthread_mutex_unlock(&snap_mx);
	/* the verdicts, with their grace */
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!node || !clpeers_live(p, now))
			continue;
		r = verdict_step((V.flag[node] & CLLOSS_V_DEG) != 0, &p->deg_verdict,
			&p->deg_verdict_since_ms, &p->deg_clear_ms, now);
		if (r > 0)
			LM_WARN("cluster: node %d (%s) is DEGRADED - a majority of the fleet "
				"loses its packets (reported by %d member(s), worst %d%%)\n", node,
				pc_addr_str(&p->addr), V.by[node], V.worst[node]);
		else if (r < 0)
			LM_NOTICE("cluster: node %d (%s) is no longer DEGRADED by the fleet's "
				"reports\n", node, pc_addr_str(&p->addr));
	}
	{
		unsigned char d = (unsigned char)self_deg;

		r = verdict_step((V.flag[C.node_id] & CLLOSS_V_DEG) != 0, &d, &self_since_ms,
			&self_clear_ms, now);
		__atomic_store_n(&self_deg, d, __ATOMIC_RELAXED);
		if (r > 0)
			LM_WARN("cluster: THIS node is DEGRADED - a majority of its peers lose its "
				"packets (reported by %d member(s), worst %d%%); look at its NIC, cable "
				"and switch port\n", V.by[C.node_id], V.worst[C.node_id]);
		else if (r < 0)
			LM_NOTICE("cluster: this node is no longer DEGRADED\n");
	}
	roles_tick(now);
	if (no_healthy_standby && C.role == PC_ROLE_MASTER && now - nostandby_said_ms >= 60000) {
		nostandby_said_ms = now;
		LM_WARN("cluster: no healthy standby - every candidate is DEGRADED; node %d, the "
			"least lossy, stays the standby\n", standby_kept);
	}
	/* the snapshot */
	pthread_mutex_lock(&snap_mx);
	memset(&snap, 0, sizeof snap);
	snap.self = self_deg;
	snap.self_since_wall_ms = self_deg ? wall_ms(self_since_ms, now) : 0;
	snap.self_reported_by = V.by[C.node_id];
	snap.self_worst_pct = V.worst[C.node_id];
	snap.network = V.network;
	snap.nmem = nmem;
	for (i = 0; i < nmem; i++) {
		int t = mem[i];
		int deg = t == C.node_id ? self_deg : 0;

		if (t != C.node_id) {
			struct peer *p = clpeers_by_id_live(&C.pt, t, now);

			deg = p && p->deg_verdict;
		}
		if (deg && snap.ndeg < PC_CL_DEG_MAX) {
			snap.deg[snap.ndeg] = t;
			who_sees(t, mem, nmem, snap_who[snap.ndeg], sizeof snap_who[0]);
			snap.ndeg++;
		}
	}
	snap.npath = V.npath;
	snap.path_more = V.path_more;
	for (i = 0; i < V.npath; i++) {
		snap.path_a[i] = V.path[i].a;
		snap.path_b[i] = V.path[i].b;
		snap.path_pct[i] = V.path[i].pct;
	}
	snap.no_healthy_standby = C.role == PC_ROLE_MASTER && no_healthy_standby;
	snap.standby_kept = standby_kept;
	snap.handovers = n_handovers;
	snap.entered = n_entered;
	snap.left = n_left;
	snap.enter_pct = enter_pct;
	snap.leave_pct = leave_pct;
	snap.timeout_ms = C.pull_timeout_ms - clpeers_degraded_cut_ms;
	snap.reports = mx.entries;
	pthread_mutex_unlock(&snap_mx);
}

void pc_cluster_degraded(struct pc_cl_degraded *out)
{
	pthread_mutex_lock(&snap_mx);
	*out = snap;
	pthread_mutex_unlock(&snap_mx);
}

void pc_cluster_peer_loss(int node, struct pc_cl_loss_peer *out)
{
	long long now = cl_now_ms();
	int i;

	memset(out, 0, sizeof *out);
	out->beats_pct = out->answers_pct = -1;
	for (i = 0; node && i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		if (__atomic_load_n(&p->node, __ATOMIC_ACQUIRE) != node)
			continue;
		out->beats_pct = p->loss.beats_pct;
		out->answers_pct = p->loss.answers_pct;
		out->pair = clpeers_pair_degraded(p);
		{
			long long s = p->loss.since_ms;

			out->pair_since_wall_ms = out->pair && s ? wall_ms(s, now) : 0;
		}
		out->verdict = p->deg_verdict;
		{
			long long s = p->deg_verdict_since_ms;

			out->verdict_since_wall_ms = out->verdict && s ? wall_ms(s, now) : 0;
		}
		break;
	}
	pthread_mutex_lock(&snap_mx);
	if (node > 0 && node < CLLOSS_NODES) {
		out->reported_by = V.by[node];
		out->worst_pct = V.worst[node];
	}
	pthread_mutex_unlock(&snap_mx);
}

int pc_cluster_member_degraded(int node)
{
	long long now = cl_now_ms();
	struct peer *p;

	if (!C.enabled || node <= 0)
		return 0;
	if (node == C.node_id)
		return cldeg_self_degraded();
	p = clpeers_by_id_live(&C.pt, node, now);
	return p && p->deg_verdict;
}

int pc_cluster_degraded_alert(int which, char *t, size_t n)
{
	int on = 0, i;
	size_t o = 0;

	t[0] = 0;
	pthread_mutex_lock(&snap_mx);
	switch (which) {
	case PC_DEG_AL_PEER:
		on = snap.ndeg > 0;
		for (i = 0; i < snap.ndeg && o < n; i++)
			o += (size_t)snprintf(t + o, n - o, "%snode %d is DEGRADED%s - lossy from %s",
				i ? "; " : "", snap.deg[i], snap.deg[i] == C.node_id
				? " (this node)" : "", snap_who[i][0] ? snap_who[i] : "its own end");
		break;
	case PC_DEG_AL_PATH:
		on = snap.npath > 0 && !snap.network;
		for (i = 0; i < snap.npath && o < n; i++)
			o += (size_t)snprintf(t + o, n - o, "%snode %d<->node %d (%d%%)",
				i ? ", " : "one lossy path, no node degraded: ", snap.path_a[i],
				snap.path_b[i], snap.path_pct[i]);
		if (snap.path_more && o < n)
			(void)snprintf(t + o, n - o, " and %d more", snap.path_more);
		break;
	case PC_DEG_AL_NETWORK:
		on = snap.network;
		if (on)
			snprintf(t, n, "a majority of the %d members report loss to the others - the "
				"network is lossy, no node is degraded and no role moves", snap.nmem);
		break;
	case PC_DEG_AL_STANDBY:
		on = snap.no_healthy_standby;
		if (on)
			snprintf(t, n, "every standby candidate is DEGRADED - node %d, the least "
				"lossy, is kept", snap.standby_kept);
		break;
	}
	pthread_mutex_unlock(&snap_mx);
	return on;
}

/* the master's standby (moved from cluster.c with S537's rule 9: the 0.7.5.8 size budget): the usable
 * peer the operator prefers, else the highest address - stalled, passed-over and verdict-DEGRADED
 * peers skipped, the least lossy DEGRADED one kept when no healthy candidate is left */
int cldeg_pick_backup(void)
{
	long long now = cl_now_ms();
	const pc_addr *best_addr = NULL;
	unsigned int i;
	int best = 0, best_pref = -1;

	if (C.role != PC_ROLE_MASTER)
		return 0;
	int least = 0, least_by = 0;

	for (i = 0; i < (unsigned int)C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int id = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);
		int pref = id == __atomic_load_n(&prefer_id, __ATOMIC_RELAXED);

		if (!id || id == C.node_id || !clpeers_usable(p, now) ||
		    p->nstate == PC_NST_STALLED)   /* the election skips it too */
			continue;
		if (id == C.passed_over_id && now < C.passed_over_until_ms)
			continue;          /* it let a stage time out */
		/* S537 rule 9: the fleet's verdict passes a DEGRADED one over as it passes a stalled
		 * one; the least lossy is kept in mind for a fleet with no healthy candidate */
		if (p->deg_verdict) {
			int by = cldeg_reported_by(id);

			if (!least || by < least_by) {
				least = id;
				least_by = by;
			}
			continue;
		}
		if (pref > best_pref || (pref == best_pref &&
		        (!best || addr_cmp(&p->addr, best_addr) > 0))) {
			best_pref = pref;
			best = id;
			best_addr = &p->addr;
		}
	}
	cldeg_note_standby(!best && least, least);
	return best ? best : least;
}

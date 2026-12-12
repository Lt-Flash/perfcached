/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clfleetop.c - fleet-wide operations: the stats reset, the alert relay and the mailer, the fleet
 * stop and a member's ask to install a build.  The senders run on a worker (the verb), the
 * handlers and the upgrade tick on the peer thread. */
#include <stdint.h>
#include <string.h>
#include <unistd.h>
#include <arpa/inet.h>

#include "compat/dprint.h"
#include "upgrade.h"
#include "cluster.h"
#include "clmemb.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clsend.h"
#include "clterm.h"
#include "logrl.h"
#include "pcaddr.h"
#include "clstate.h"
#include "clfleetop.h"
#include "clfastp.h"
#include "clbye.h"

/* a fleet stop: believed only from a live member not below our term, it raises SIGTERM a moment
 * later (the originator sends three copies; an exiting node cannot answer the first) */
static void schedule_self_stop(long long delay_ms)
{
	long long at = cl_now_ms() + delay_ms, cur = 0;

	(void)__atomic_compare_exchange_n(&C.stop_self_at_ms, &cur, at, 0,
		__ATOMIC_RELEASE, __ATOMIC_RELAXED);
}

/* a fleet-wide stats reset: every live peer resets with the SENDER's time, so all count from one
 * moment; sent twice (lane, else UDP) and de-duplicated by the time */
static void (*stats_reset_cb)(long long at);
static long long stats_reset_seen;     /* the cluster thread's only */

void pc_cluster_set_stats_reset_cb(void (*cb)(long long at))
{
	stats_reset_cb = cb;
}

int pc_cluster_stats_reset_send(long long at)
{
	unsigned char msg[11];
	int i, sent = 0;

	if (!C.enabled)
		return 0;
	msg[0] = M_STATS_RESET;
	msg[1] = (unsigned char)(C.node_id >> 8);
	msg[2] = (unsigned char)C.node_id;
	for (i = 0; i < 8; i++)
		msg[3 + i] = (unsigned char)((unsigned long long)at >> (56 - 8 * i));
	for (i = 0; i < 2; i++)
		sent = clsend_live(&C.pt, msg, sizeof msg, cl_now_ms());
	return sent;
}

void handle_statsreset(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);
	unsigned long long at = 0;
	int i, node;

	if (n < 11 || !p || !__atomic_load_n(&p->node, __ATOMIC_ACQUIRE))
		return;                    /* not a member we know: ignored */
	node = (pt[1] << 8) | pt[2];
	for (i = 0; i < 8; i++)
		at = (at << 8) | pt[3 + i];
	if ((long long)at == stats_reset_seen)
		return;                    /* the second copy */
	stats_reset_seen = (long long)at;
	if (pc_logrl_ok(LRL_STATS_RESET, from))
		LM_NOTICE("cluster: statistics reset by node %d - the fleet's figures "
			"count from %lld\n", node, (long long)at);
	if (stats_reset_cb)
		stats_reset_cb((long long)at);
}

/* alerts go to a member that can mail: a node with [mail] advertises CLMEMB_FEAT_MAILER, and one
 * without relays its alert there (M_ALERT_RELAY) rather than hold another's SMTP password */
void pc_cluster_set_can_mail(int can)
{
	__atomic_store_n(&self_can_mail, can ? 1 : 0, __ATOMIC_RELAXED);
}

/* the lowest live READY member id that can mail, this node included: computed alike everywhere,
 * so a fleet agreeing on membership agrees on the mailer */
int pc_cluster_mailer(int *is_self)
{
	long long now = cl_now_ms();
	int i, best = 0, self = 0;

	if (is_self)
		*is_self = 0;
	if (!C.enabled)
		return 0;
	if (__atomic_load_n(&self_can_mail, __ATOMIC_RELAXED) && C.node_id > 0 &&
	        pc_node_state() == PC_NST_READY) {
		best = C.node_id;
		self = 1;
	}
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!node || !clpeers_live(p, now) ||
		        !(p->features & CLMEMB_FEAT_MAILER) ||
		        p->nstate != PC_NST_READY)
			continue;
		if (!best || node < best) {
			best = node;
			self = 0;
		}
	}
	if (is_self)
		*is_self = self;
	return best;
}

static void (*alert_relay_cb)(const struct pc_alert_relay *r);
/* the last relays heard, (node, seq): the second copy of each is dropped
 * here.  The cluster thread's only. */
static struct { int node; uint32_t seq; } relay_seen[32];
static int relay_seen_i;

void pc_cluster_set_alert_relay_cb(void (*cb)(const struct pc_alert_relay *r))
{
	alert_relay_cb = cb;
}

int pc_cluster_alert_relay_send(int to, const struct pc_alert_relay *r)
{
	unsigned char msg[16 + sizeof r->key + sizeof r->host + sizeof r->text];
	size_t kl = strnlen(r->key, sizeof r->key - 1);
	size_t hl = strnlen(r->host, sizeof r->host - 1);
	size_t tl = strnlen(r->text, sizeof r->text - 1);
	size_t n = 0;
	int i, sent = 0;

	if (!C.enabled || to <= 0 || to == C.node_id || C.node_id <= 0)
		return -1;
	msg[n++] = M_ALERT_RELAY;
	msg[n++] = (unsigned char)(C.node_id >> 8);
	msg[n++] = (unsigned char)C.node_id;
	for (i = 0; i < 4; i++)
		msg[n++] = (unsigned char)(r->seq >> (24 - 8 * i));
	msg[n++] = (unsigned char)r->level;
	msg[n++] = r->cleared ? 1 : 0;
	msg[n++] = (unsigned char)kl;
	memcpy(msg + n, r->key, kl);
	n += kl;
	msg[n++] = (unsigned char)hl;
	memcpy(msg + n, r->host, hl);
	n += hl;
	msg[n++] = (unsigned char)(tl >> 8);
	msg[n++] = (unsigned char)tl;
	memcpy(msg + n, r->text, tl);
	n += tl;
	/* twice, as the stats reset is sent: one lost datagram would lose
	 * the alert, and the pair de-duplicates on arrival */
	for (i = 0; i < 2; i++)
		if (clsend_to_node(&C.pt, to, msg, n, cl_now_ms()) == 0)
			sent++;
	return sent ? 0 : -1;
}

/* a relayed field into @dst (@cap with its NUL), any control byte made a
 * '?' - the text reaches a log line and a mail's Subject */
static void relay_field(char *dst, size_t cap, const unsigned char *src, size_t n)
{
	size_t i;

	if (n > cap - 1)
		n = cap - 1;
	for (i = 0; i < n; i++)
		dst[i] = (src[i] < 0x20 || src[i] == 0x7f) ? '?' : (char)src[i];
	dst[n] = 0;
}

void handle_alertrelay(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);
	struct pc_alert_relay r;
	size_t o = 9, kl, hl, tl;
	int i, node;

	if (n < 13 || !p)
		return;
	node = (pt[1] << 8) | pt[2];
	/* believed only from the member it says it is */
	if (!node || __atomic_load_n(&p->node, __ATOMIC_ACQUIRE) != node)
		return;
	memset(&r, 0, sizeof r);
	r.node = node;
	for (i = 0; i < 4; i++)
		r.seq = (r.seq << 8) | pt[3 + i];
	r.level = pt[7];
	r.cleared = pt[8] & 1;
	kl = pt[o++];
	if (o + kl + 1 > n)
		return;
	relay_field(r.key, sizeof r.key, pt + o, kl);
	o += kl;
	hl = pt[o++];
	if (o + hl + 2 > n)
		return;
	relay_field(r.host, sizeof r.host, pt + o, hl);
	o += hl;
	tl = ((size_t)pt[o] << 8) | pt[o + 1];
	o += 2;
	if (o + tl > n)
		return;
	relay_field(r.text, sizeof r.text, pt + o, tl);
	for (i = 0; i < 32; i++)
		if (relay_seen[i].node == node && relay_seen[i].seq == r.seq)
			return;
	relay_seen[relay_seen_i].node = node;
	relay_seen[relay_seen_i].seq = r.seq;
	relay_seen_i = (relay_seen_i + 1) % 32;
	if (alert_relay_cb)
		alert_relay_cb(&r);
}

void handle_fleetstop(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);
	uint32_t their_term, ours;
	int node;

	if (n < 7 || !p || !__atomic_load_n(&p->node, __ATOMIC_ACQUIRE))
		return;
	node = (pt[1] << 8) | pt[2];
	their_term = ((uint32_t)pt[3] << 24) | ((uint32_t)pt[4] << 16) |
		((uint32_t)pt[5] << 8) | pt[6];
	/* against the term of the map this node FOLLOWS, not its own claim, which a healed
	 * isolated node holds above it; a replayed stop is still below the current map's */
	ours = C.map_valid ? C.map.term : pc_term_current();
	if (pc_term_cmp(ours, their_term) == PC_TERM_STALE) {
		if (pc_logrl_ok(LRL_FLEETSTOP, from))
			LM_WARN("cluster: IGNORING a fleet stop from node %d at term %u "
				"- the fleet's map is at term %u, so it is from a fleet "
				"that has since moved on\n", node, their_term, ours);
		return;
	}
	if (__atomic_load_n(&C.stop_self_at_ms, __ATOMIC_ACQUIRE))
		return;                    /* already going: a retransmit */
	LM_NOTICE("cluster: FLEET STOP requested by node %d - stopping "
		"cleanly: draining, then a snapshot, then goodbye\n", node);
	schedule_self_stop(300);
}

/* ---- a member asks this node to install a build; the asking side ---------- */
_Static_assert(UPGSW_ACCEPTED == 0 && UPGSW_NOT_STAGED == 1 &&
	UPGSW_UNVERIFIED == 2 && UPGSW_NO_HELPER == 3 && UPGSW_BUSY == 4 &&
	UPGSW_OTHER == 5, "upgrade.c's copies of UPGSW_*");

void handle_upg_switch(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	struct peer *p = clpeers_by_addr(&C.pt, from);

	if (n < 1 + 4 + 32 || !p || !__atomic_load_n(&p->node, __ATOMIC_ACQUIRE))
		return;                        /* a member we know, or nobody */
	LM_NOTICE("upgrade: node %d asks this node to install a staged build\n",
		p->node);
	pc_upg_switch_ask(from->in4.sin_addr.s_addr, from->in4.sin_port,
		fp_get32(pt + 1), pt + 5);
}

void handle_upg_ack(const unsigned char *pt, size_t n,
		const pc_addr *from)
{
	if (n < 1 + 4 + 1)
		return;
	pc_upg_ask_acked(from->in4.sin_addr.s_addr, fp_get32(pt + 1), pt[5]);
}

/* every beat: an answer to send, an ask to send */
void upg_msg_tick(void)
{
	pc_addr to;
	unsigned char m[1 + 4 + 32];
	unsigned int st;
	uint32_t req, a;
	uint16_t port;

	if (pc_upg_switch_answer(&a, &port, &req, &st)) {
		struct peer *p;

		memset(&to, 0, sizeof to);
		pc_addr_from_v4(&to, a, ntohs(port));
		p = clpeers_by_addr(&C.pt, &to);   /* as fp_wire_done answers */
		m[0] = M_UPG_ACK;
		fp_put32(m + 1, req);
		m[5] = (unsigned char)st;
		(void)clsend_seal(p ? &p->addr : &to, m, 6);
	}
	if (pc_upg_ask_take(&a, &req, m + 5)) {
		struct peer *p;

		memset(&to, 0, sizeof to);
		pc_addr_from_v4(&to, a, pc_addr_port(&C.mcast_dst));   /* the cluster port */
		p = clpeers_by_addr(&C.pt, &to);
		m[0] = M_UPG_SWITCH;
		fp_put32(m + 1, req);
		(void)clsend_seal(p ? &p->addr : &to, m, sizeof m);
	}
}

int pc_cluster_fleet_stop(long long timeout_ms, int *gone, int *ngone,
		int *still, int *nstill, int *lost, int *nlost, int cap)
{
	unsigned int bye_mark = __atomic_load_n(&bye_n, __ATOMIC_ACQUIRE);
	struct clpeers *pt = &C.pt;
	unsigned char msg[8];
	int targets[PC_CL_MAXPEER], nt = 0, i, k, sent = 0;
	long long now = cl_now_ms(), until;
	uint32_t term = pc_term_current();

	*ngone = *nstill = *nlost = 0;
	if (!C.enabled)
		return -1;
	/* the targets are fixed now: a node joining mid-stop is not waited for, and one that
	 * leaves on its own is still accounted for */
	for (i = 0; i < pt->n_peers && nt < PC_CL_MAXPEER; i++) {
		int node = __atomic_load_n(&pt->peers[i].node, __ATOMIC_ACQUIRE);

		if (node && clpeers_live(&pt->peers[i], now))
			targets[nt++] = node;
	}
	msg[0] = M_FLEETSTOP;
	msg[1] = (unsigned char)(C.node_id >> 8);
	msg[2] = (unsigned char)C.node_id;
	msg[3] = (unsigned char)(term >> 24);
	msg[4] = (unsigned char)(term >> 16);
	msg[5] = (unsigned char)(term >> 8);
	msg[6] = (unsigned char)term;
	LM_NOTICE("cluster: FLEET STOP - asking %d peer(s) to stop cleanly; "
		"this node follows once they have gone\n", nt);
	for (k = 0; k < 3; k++) {        /* one datagram each: send it thrice */
		sent = clsend_live(pt, msg, 7, cl_now_ms());
		usleep(150000);
	}
	(void)sent;
	/* wait for them to leave - a clean stop ends in a goodbye, which
	 * takes a node out of the live set at once */
	until = cl_now_ms() + timeout_ms;
	for (;;) {
		int up = 0;

		now = cl_now_ms();
		for (i = 0; i < nt; i++)
			if (clpeers_by_id_live(pt, targets[i], now))
				up++;
		if (!up || now >= until)
			break;
		usleep(100000);
	}
	now = cl_now_ms();
	for (i = 0; i < nt; i++) {
		if (clpeers_by_id_live(pt, targets[i], now)) {
			if (*nstill < cap)
				still[(*nstill)++] = targets[i];
		} else if (bye_since(targets[i], bye_mark)) {
			if (*ngone < cap)
				gone[(*ngone)++] = targets[i];
		} else if (*nlost < cap)
			lost[(*nlost)++] = targets[i];
	}
	if (*nstill)
		LM_WARN("cluster: FLEET STOP - %d peer(s) did not go within "
			"%lld ms; they are still up and still serving\n",
			*nstill, timeout_ms);
	/* gone from the live set is not stopped: only a goodbye says it stopped */
	if (*nlost)
		LM_WARN("cluster: FLEET STOP - %d peer(s) left without a "
			"goodbye; nothing says they stopped\n", *nlost);
	schedule_self_stop(500);         /* after the reply has gone out */
	return nt;
}

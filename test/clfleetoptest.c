/* clfleetoptest.c - fleet-wide operations (clfleetop.c): the stats reset frame and its dedupe, the
 * mailer's pick, the alert relay's frame, field cleaning and 32-entry dedupe ring, the fleet stop's
 * term check and schedule, the upgrade messages, and pc_cluster_fleet_stop's accounting. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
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

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock (usleep moves it), the node, goodbyes, the upgrade queues - */
struct cl_state cl_C;
int self_can_mail;
unsigned int bye_n;
static long long now = 10000000;
static int nst = PC_NST_READY, bye_from[300];
int compat_log_level = L_ERR;

long long cl_now_ms(void) { return now; }
int pc_node_state(void) { return nst; }
int pc_logrl_ok(int reason, const pc_addr *src) { (void)reason; (void)src; return 1; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
int bye_since(int node, unsigned int mark) { (void)mark; return bye_from[node]; }
void fp_put32(unsigned char *p, uint32_t v)
{
	p[0] = (unsigned char)(v >> 24);
	p[1] = (unsigned char)(v >> 16);
	p[2] = (unsigned char)(v >> 8);
	p[3] = (unsigned char)v;
}
uint32_t fp_get32(const unsigned char *p)
{
	return ((uint32_t)p[0] << 24) | ((uint32_t)p[1] << 16) | ((uint32_t)p[2] << 8) | p[3];
}

static uint32_t ask_addr, ask_req, ack_addr, ack_req;
static uint16_t ask_port;
static unsigned char ask_sha[32];
static unsigned int ack_st;
static int have_answer, have_ask;

void pc_upg_switch_ask(uint32_t addr_be, uint16_t port_be, uint32_t req, const unsigned char *sha)
{
	ask_addr = addr_be;
	ask_port = port_be;
	ask_req = req;
	memcpy(ask_sha, sha, 32);
}
void pc_upg_ask_acked(uint32_t addr_be, uint32_t req, unsigned int status)
{
	ack_addr = addr_be;
	ack_req = req;
	ack_st = status;
}
int pc_upg_switch_answer(uint32_t *addr_be, uint16_t *port_be, uint32_t *req, unsigned int *status)
{
	if (!have_answer)
		return 0;
	have_answer = 0;
	*addr_be = htonl(0x0a00000bu);
	*port_be = htons(6480);
	*req = 0x01020304;
	*status = UPGSW_BUSY;
	return 1;
}
int pc_upg_ask_take(uint32_t *addr_be, uint32_t *req, unsigned char *sha)
{
	if (!have_ask)
		return 0;
	have_ask = 0;
	*addr_be = htonl(0x0a00000cu);
	*req = 0x0a0b0c0d;
	memset(sha, 0xEE, 32);
	return 1;
}

/* the sends: the last frame and where it went */
static unsigned char last[400];
static size_t last_n;
static int n_live, n_seal, n_node, to_node;
static pc_addr last_to;

static void keep(const unsigned char *m, size_t n)
{
	last_n = n < sizeof last ? n : sizeof last;
	memcpy(last, m, last_n);
}
int clsend_live(struct clpeers *pt, const unsigned char *m, size_t n, long long t)
{
	(void)pt; (void)t;
	n_live++;
	keep(m, n);
	return 3;
}
int clsend_seal(const pc_addr *to, const unsigned char *m, size_t n)
{
	n_seal++;
	last_to = *to;
	keep(m, n);
	return 0;
}
int clsend_to_node(struct clpeers *pt, int node, const unsigned char *m, size_t n, long long t)
{
	(void)pt; (void)t;
	n_node++;
	to_node = node;
	keep(m, n);
	return 0;
}

/* the peers the fleet stop watches: 11 leaves with a goodbye at +200 ms of waiting, 12 drops out
 * without one at +300, 13 stays */
static long long wait_from;

int usleep(useconds_t us)
{
	int i;

	now += us / 1000;
	for (i = 0; i < C.pt.n_peers; i++) {
		struct peer *p = &C.pt.peers[i];

		if (!wait_from || p->node == 13 || (p->node == 11 && now < wait_from + 200) ||
		    (p->node == 12 && now < wait_from + 300))
			if (p->last_seen_ms > 0)
				p->last_seen_ms = now;
		if (wait_from && p->node == 11 && now >= wait_from + 200)
			p->last_seen_ms = 1;
		if (wait_from && p->node == 12 && now >= wait_from + 300)
			p->last_seen_ms = 1;
	}
	return 0;
}

static struct peer *add_peer(int node, int live, unsigned features, int nstate)
{
	struct peer *p = &C.pt.peers[C.pt.n_peers++];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)node), 6480);
	p->node = node;
	p->last_seen_ms = live ? now : 0;
	p->features = (unsigned char)features;
	p->nstate = nstate;
	return p;
}

static int seen_cb, cb_n;
static long long cb_at;
static struct pc_alert_relay got;

static void on_reset(long long at) { cb_n++; cb_at = at; }
static void on_relay(const struct pc_alert_relay *r) { seen_cb++; got = *r; }

static size_t relay_frame(unsigned char *m, int node, uint32_t seq, const char *key, const char *host,
		const char *text)
{
	size_t n = 0, kl = strlen(key), hl = strlen(host), tl = strlen(text);

	m[n++] = M_ALERT_RELAY;
	m[n++] = (unsigned char)(node >> 8);
	m[n++] = (unsigned char)node;
	fp_put32(m + n, seq);
	n += 4;
	m[n++] = 2;
	m[n++] = 0;
	m[n++] = (unsigned char)kl;
	memcpy(m + n, key, kl);
	n += kl;
	m[n++] = (unsigned char)hl;
	memcpy(m + n, host, hl);
	n += hl;
	m[n++] = (unsigned char)(tl >> 8);
	m[n++] = (unsigned char)tl;
	memcpy(m + n, text, tl);
	return n + tl;
}

int main(void)
{
	struct peer *p11, *p12, *p13;
	struct pc_alert_relay r;
	unsigned char m[400], sha[32];
	pc_addr stranger, a;
	int self, i, gone[8], still[8], lost[8], ng, ns, nl, nt;
	size_t n;

	pc_addr_from_v4(&stranger, htonl(0x0a000063u), 6480);
	p11 = add_peer(11, 1, CLMEMB_FEAT_MAILER, PC_NST_READY);
	p12 = add_peer(12, 1, CLMEMB_FEAT_MAILER, PC_NST_READY + 1);
	p13 = add_peer(13, 1, 0, PC_NST_READY);
	add_peer(9, 0, CLMEMB_FEAT_MAILER, PC_NST_READY);

	/* ---- A: the stats reset - [type][node BE16][at BE64], twice; taken once per time */
	CHK(pc_cluster_stats_reset_send(5) == 0 && n_live == 0, "A: not clustered: nothing sent");
	C.enabled = 1;
	C.node_id = 0x0102;
	CHK(pc_cluster_stats_reset_send(0x1122334455667788LL) == 3 && n_live == 2 && last_n == 11 &&
		last[0] == M_STATS_RESET && last[1] == 1 && last[2] == 2 && last[3] == 0x11 && last[10] == 0x88,
		"A: sent twice to the live peers: node and time big-endian, 11 bytes");
	pc_cluster_set_stats_reset_cb(on_reset);
	memcpy(m, last, 11);
	handle_statsreset(m, 11, &stranger);
	handle_statsreset(m, 10, &p11->addr);
	CHK(cb_n == 0, "A: from a stranger, or short: ignored");
	handle_statsreset(m, 11, &p11->addr);
	handle_statsreset(m, 11, &p12->addr);
	CHK(cb_n == 1 && cb_at == 0x1122334455667788LL, "A: taken once at the sender's time; the second copy dropped");
	m[10] = 0x89;
	handle_statsreset(m, 11, &p11->addr);
	CHK(cb_n == 2, "A: another time: taken");

	/* ---- B: the mailer - the lowest live READY member that can mail, this node included */
	CHK(pc_cluster_mailer(&self) == 11 && !self, "B: 11 (12 not READY, 9 silent, 13 cannot mail): 11");
	pc_cluster_set_can_mail(1);
	C.node_id = 5;
	CHK(pc_cluster_mailer(&self) == 5 && self, "B: we can mail and are 5: us");
	nst = PC_NST_READY + 1;
	CHK(pc_cluster_mailer(&self) == 11 && !self, "B: ... not while we are not READY");
	nst = PC_NST_READY;
	C.node_id = 20;
	CHK(pc_cluster_mailer(NULL) == 11, "B: we are 20: 11 is lower");
	pc_cluster_set_can_mail(0);

	/* ---- C: the alert relay - the frame, the receive, cleaning, the dedupe ring */
	memset(&r, 0, sizeof r);
	r.seq = 0xA0B0C0D0;
	r.level = 2;
	r.cleared = 1;
	snprintf(r.key, sizeof r.key, "disk");
	snprintf(r.host, sizeof r.host, "h1");
	snprintf(r.text, sizeof r.text, "full");
	CHK(pc_cluster_alert_relay_send(20, &r) == -1 && pc_cluster_alert_relay_send(0, &r) == -1,
		"C: to ourselves or to nobody: refused");
	C.node_id = 11;
	CHK(pc_cluster_alert_relay_send(20, &r) == 0 && n_node == 2 && to_node == 20 && last_n == 9 + 1 + 4 + 1 + 2 + 2 + 4 &&
		last[0] == M_ALERT_RELAY && last[2] == 11 && last[3] == 0xA0 && last[7] == 2 && last[8] == 1 &&
		last[9] == 4 && !memcmp(last + 10, "disk", 4), "C: sent twice to node 20: node, seq BE, level, cleared, key...");
	C.node_id = 20;
	pc_cluster_set_alert_relay_cb(on_relay);
	memcpy(m, last, last_n);
	n = last_n;
	handle_alertrelay(m, n, &p12->addr);
	CHK(seen_cb == 0, "C: claimed by node 11 but from 12's address: ignored");
	handle_alertrelay(m, n, &p11->addr);
	CHK(seen_cb == 1 && got.node == 11 && got.seq == 0xA0B0C0D0 && got.level == 2 && got.cleared == 1 &&
		!strcmp(got.key, "disk") && !strcmp(got.host, "h1") && !strcmp(got.text, "full"), "C: from 11: every field back");
	handle_alertrelay(m, n, &p11->addr);
	CHK(seen_cb == 1, "C: the second copy (same node, seq): dropped");
	handle_alertrelay(m, n - 1, &p11->addr);
	n = relay_frame(m, 11, 1, "k\x01y", "h\x7f", "t\nx");
	handle_alertrelay(m, n, &p11->addr);
	CHK(seen_cb == 2 && !strcmp(got.key, "k?y") && !strcmp(got.host, "h?") && !strcmp(got.text, "t?x"),
		"C: control bytes become '?' (the text reaches a log and a Subject); a short text refused");
	m[9] = 200;
	handle_alertrelay(m, n, &p11->addr);
	CHK(seen_cb == 2, "C: a key length past the frame: refused");
	for (i = 2; i < 33; i++) {
		n = relay_frame(m, 11, (uint32_t)i, "k", "h", "t");
		handle_alertrelay(m, n, &p11->addr);
	}
	n = relay_frame(m, 11, 2, "k", "h", "t");
	handle_alertrelay(m, n, &p11->addr);
	CHK(seen_cb == 33, "C: seq 2 again among the last 32: dropped");
	n = relay_frame(m, 11, 0xA0B0C0D0, "k", "h", "t");
	handle_alertrelay(m, n, &p11->addr);
	CHK(seen_cb == 34, "C: the first seq, 33 relays ago: out of the ring, taken again");

	/* ---- D: the fleet stop - not from a stale term, scheduled once 300 ms out */
	C.map_valid = 1;
	C.map.term = 10;
	m[0] = M_FLEETSTOP;
	m[1] = 0;
	m[2] = 11;
	fp_put32(m + 3, 9);
	handle_fleetstop(m, 7, &p11->addr);
	CHK(C.stop_self_at_ms == 0, "D: at term 9, our map at 10: ignored");
	fp_put32(m + 3, 10);
	handle_fleetstop(m, 7, &stranger);
	handle_fleetstop(m, 6, &p11->addr);
	CHK(C.stop_self_at_ms == 0, "D: from a stranger, or short: ignored");
	handle_fleetstop(m, 7, &p11->addr);
	CHK(C.stop_self_at_ms == now + 300, "D: at our term: SIGTERM scheduled 300 ms out");
	now += 50;
	fp_put32(m + 3, 11);
	handle_fleetstop(m, 7, &p11->addr);
	CHK(C.stop_self_at_ms == now - 50 + 300, "D: a retransmit does not move it");

	/* ---- E: the upgrade messages */
	m[0] = M_UPG_SWITCH;
	fp_put32(m + 1, 0x55667788);
	memset(sha, 0xAB, 32);
	memcpy(m + 5, sha, 32);
	handle_upg_switch(m, 36, &p11->addr);
	handle_upg_switch(m, 37, &stranger);
	CHK(ask_req == 0, "E: a short switch ask, or a stranger's: ignored");
	handle_upg_switch(m, 37, &p11->addr);
	CHK(ask_req == 0x55667788 && ask_addr == p11->addr.in4.sin_addr.s_addr && ask_port == htons(6480) &&
		!memcmp(ask_sha, sha, 32), "E: a member's ask: queued with its address, port, req and sha");
	m[0] = M_UPG_ACK;
	m[5] = UPGSW_NO_HELPER;
	handle_upg_ack(m, 6, &p12->addr);
	CHK(ack_req == 0x55667788 && ack_st == UPGSW_NO_HELPER && ack_addr == p12->addr.in4.sin_addr.s_addr,
		"E: an ack: its req and status handed on");
	n_seal = 0;
	upg_msg_tick();
	CHK(n_seal == 0, "E: nothing queued: nothing sent");
	have_answer = 1;
	have_ask = 1;
	pc_addr_from_v4(&C.mcast_dst, htonl(0xef000001u), 6480);
	upg_msg_tick();
	a = p12->addr;
	CHK(n_seal == 2 && last_n == 37 && last[0] == M_UPG_SWITCH && fp_get32(last + 1) == 0x0a0b0c0d &&
		last[5] == 0xEE && pc_addr_eq(&last_to, &a), "E: the tick sends the answer, then the ask to 12 by its peer address");

	/* ---- F: pc_cluster_fleet_stop - the targets fixed, gone vs lost vs still up */
	C.stop_self_at_ms = 0;
	bye_from[11] = 1;
	(void)p13;
	wait_from = 0;
	{
		long long t0 = now;

		wait_from = t0 + 450;
		nt = pc_cluster_fleet_stop(1000, gone, &ng, still, &ns, lost, &nl, 8);
		CHK(nt == 3 && n_live >= 3, "F: 11, 12, 13 live (9 silent): 3 targets, asked thrice");
		CHK(ng == 1 && gone[0] == 11 && nl == 1 && lost[0] == 12 && ns == 1 && still[0] == 13,
			"F: 11 left with a goodbye (gone), 12 without one (lost), 13 still up after the timeout");
		CHK(now >= t0 + 450 + 1000 && C.stop_self_at_ms == now + 500, "F: waited the timeout, then our own stop 500 ms out");
	}
	C.enabled = 0;
	CHK(pc_cluster_fleet_stop(1000, gone, &ng, still, &ns, lost, &nl, 8) == -1 && ng == 0,
		"F: not clustered: -1");

	printf("clfleetoptest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* udppush.c - pub/sub pushes over UDP, moved out of proto.c: the stream per connection, the
 * doors' shared UDP sockets, the probe, confirm, ack and prune cycle and its counters. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sodium.h>

#include "compat/dprint.h"
#include "ptree.h"
#include "proto.h"
#include "protoint.h"
#include "pubsub.h"
#include "psudp.h"
#include "udppush.h"

/* ---- pub/sub pushes over UDP (lib/perfd_push.h): a stream is one worker's, no lock;
 * datagrams go only to the TCP peer's address, from the door's shared UDP socket */
#define PC_UDP_DOORS 16
static struct { uint32_t addr; uint16_t port; int fd; } udp_doors[PC_UDP_DOORS];
static int n_udp_doors;
static long udp_streams;                                /* atomic */
static unsigned long long udp_probes, udp_confirmed, udp_expired, udp_pushed,
	udp_oversized, udp_send_errors, udp_acks, udp_pruned_silent,
	udp_pruned_stalled;                                 /* atomic */
static __thread int udp_open_here;     /* this worker's streams */

#define UDP_COUNT(x) __atomic_add_fetch(&(x), 1, __ATOMIC_RELAXED)

void pc_udp_door_add(uint32_t addr_be, uint16_t port, int fd)
{
	if (n_udp_doors < PC_UDP_DOORS) {
		udp_doors[n_udp_doors].addr = addr_be;
		udp_doors[n_udp_doors].port = port;
		udp_doors[n_udp_doors].fd = fd;
		n_udp_doors++;
	}
}

static long long udp_now_ms(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

/* the UDP socket of the door this connection came in on: its local port,
 * on its local address or on a wildcard bind */
static int udp_door_fd(struct pc_conn *c)
{
	pc_addr me;
	socklen_t ml = sizeof me;
	int i, wild = -1;

	if (getsockname(c->fd, &me.sa, &ml) != 0 ||
	    pc_addr_family(&me) != AF_INET)
		return -1;
	for (i = 0; i < n_udp_doors; i++) {
		if (udp_doors[i].port != pc_addr_port(&me))
			continue;
		if (udp_doors[i].addr == pc_addr_v4(&me))
			return udp_doors[i].fd;
		if (udp_doors[i].addr == htonl(INADDR_ANY))
			wild = udp_doors[i].fd;
	}
	return wild;
}

static int udp_seal_send(struct pc_udp *u, unsigned type, uint64_t seq,
		const unsigned char *pt, size_t n)
{
	unsigned char dg[PFP_MAX + PFP_HDR + PFP_TAG], nonce[12];
	unsigned long long clen = 0;

	if (PFP_HDR + n + PFP_TAG > sizeof dg)
		return -1;
	pfp_header(dg, type, u->st.id, seq);
	pfp_nonce(nonce, seq);
	crypto_aead_chacha20poly1305_ietf_encrypt(dg + PFP_HDR, &clen, pt, n,
		dg, PFP_HDR, NULL, nonce, u->key);
	if (sendto(u->fd, dg, PFP_HDR + (size_t)clen, MSG_DONTWAIT,
	        &u->dst.sa, pc_addr_len(&u->dst)) < 0) {
		UDP_COUNT(udp_send_errors);
		return -1;
	}
	return 0;
}

static void udp_probe(struct pc_udp *u, long long now)
{
	uint64_t seq = psu_probe_sent(&u->st, now);

	UDP_COUNT(udp_probes);
	udp_seal_send(u, PFP_PROBE, seq, u->cookie, sizeof u->cookie);
}

/* 0 sent (or refused by the socket - a gap), 1 too large: use TCP */
int udp_push(struct pc_udp *u, const char *pat, size_t plen,
		const char *chan, size_t clen, const char *data, size_t dlen)
{
	unsigned char pt[PFP_MAX], *w = pt;
	size_t n;

	if (!pat)
		plen = 0;                      /* a message, not a pmessage */
	n = 1 + 2 + plen + 2 + clen + 4 + dlen;
	if (PFP_HDR + n + PFP_TAG > PFP_MAX || plen > 0xffff || clen > 0xffff) {
		UDP_COUNT(udp_oversized);
		return 1;
	}
	*w++ = pat ? 1 : 0;
	pfp_put16(w, (unsigned)plen);
	w += 2;
	if (plen)
		memcpy(w, pat, plen);
	w += plen;
	pfp_put16(w, (unsigned)clen);
	w += 2;
	memcpy(w, chan, clen);
	w += clen;
	pfp_put32(w, (uint32_t)dlen);
	w += 4;
	if (dlen)
		memcpy(w, data, dlen);
	if (udp_seal_send(u, PFP_MESSAGE, psu_message_sent(&u->st, udp_now_ms()),
	        pt, n) == 0)
		UDP_COUNT(udp_pushed);
	return 0;
}

void udp_free(struct pc_conn *c)
{
	sodium_memzero(c->udp, sizeof *c->udp);
	free(c->udp);
	c->udp = NULL;
	udp_open_here--;
	__atomic_sub_fetch(&udp_streams, 1, __ATOMIC_RELAXED);
}

int pc_conn_udp_on(void *conn, int port, uint64_t *stream, char *key_hex,
		const char **err)
{
	struct pc_conn *c = conn;
	pc_addr peer;
	socklen_t pl = sizeof peer;
	struct pc_udp *u;
	int fd;

	if (!c || c->resp_only || c->http_only) {
		*err = "UDP pushes are for native connections";
		return -1;
	}
	if (!port) {
		if (c->udp)
			udp_free(c);
		return 1;
	}
	if (port < 1 || port > 65535) {
		*err = "port must be 1..65535, or 0 to stop";
		return -1;
	}
	/* the destination is this connection's peer and nothing else */
	if (getpeername(c->fd, &peer.sa, &pl) != 0 ||
	    pc_addr_family(&peer) != AF_INET) {
		*err = "UDP pushes need an IPv4 connection";
		return -1;
	}
	fd = udp_door_fd(c);
	if (fd < 0) {
		*err = "this door sends no UDP pushes (pubsub_udp = no, or its "
			"UDP port was taken)";
		return -1;
	}
	u = c->udp;
	if (!u) {
		u = calloc(1, sizeof *u);
		if (!u) {
			*err = "out of memory";
			return -1;
		}
		c->udp = u;
		udp_open_here++;
		__atomic_add_fetch(&udp_streams, 1, __ATOMIC_RELAXED);
	}
	/* a new call is a new stream: new key, cookie and sequence */
	randombytes_buf(u->key, sizeof u->key);
	randombytes_buf(u->cookie, sizeof u->cookie);
	do
		randombytes_buf(stream, sizeof *stream);
	while (!*stream);
	u->dst = peer;
	pc_addr_set_port(&u->dst, (uint16_t)port);
	u->fd = fd;
	psu_start(&u->st, *stream, udp_now_ms());
	udp_probe(u, u->st.started_ms);
	sodium_bin2hex(key_hex, 2 * PFP_KEY + 1, u->key, sizeof u->key);
	return 0;
}

int pc_conn_udp_confirm(void *conn, const char *cookie_hex, size_t n,
		uint64_t *seq, const char **err)
{
	struct pc_conn *c = conn;
	unsigned char ck[PFP_COOKIE];
	size_t got = 0;

	if (!c || !c->udp) {
		*err = "no UDP stream on this connection (pubsub_udp first)";
		return -1;
	}
	if (n != 2 * sizeof ck || sodium_hex2bin(ck, sizeof ck, cookie_hex, n,
	        NULL, &got, NULL) != 0 || got != sizeof ck ||
	    sodium_memcmp(ck, c->udp->cookie, sizeof ck) != 0) {
		*err = "that is not this stream's cookie";
		return -1;
	}
	if (!c->udp->st.active) {
		psu_confirm(&c->udp->st, udp_now_ms());
		c->udp->confirmed_seq = c->udp->st.seq;
		UDP_COUNT(udp_confirmed);
	}
	/* every message after this carries a higher sequence: the client's
	 * gap count starts here, whatever probes it did or did not see */
	*seq = c->udp->confirmed_seq;
	return 0;
}

int pc_conn_udp_ack(void *conn, uint64_t seq, const char **err)
{
	struct pc_conn *c = conn;

	if (!c || !c->udp || !c->udp->st.active) {
		*err = "no confirmed UDP stream on this connection";
		return -1;
	}
	if (psu_ack(&c->udp->st, seq, udp_now_ms()) != 0) {
		*err = "seq is beyond the last datagram sent";
		return -1;
	}
	UDP_COUNT(udp_acks);
	return 0;
}

/* the client stopped acknowledging: every subscription on the connection
 * goes, and the connection is told why */
static void udp_prune(struct pc_conn *c, int why)
{
	const char *reason = why == PSU_PRUNE_SILENT ? "no ack" : "no progress";
	unsigned char msg[160];
	char sid[17];
	struct pc_tw w;

	/* the stream id as the 16 hex characters pubsub_udp answered, so lib/perfd_push.h's
	 * consumers match it as text; built before udp_free, since the id lives in the stream */
	snprintf(sid, sizeof sid, "%016llx", (unsigned long long)c->udp->st.id);
	pc_tw_init(&w, msg, sizeof msg);
	pc_tw_map(&w);
	pc_tw_key(&w, "method");
	pc_tw_str(&w, "pubsub_udp_pruned");
	pc_tw_key(&w, "params");
	pc_tw_map(&w);
	pc_tw_key(&w, "stream");
	pc_tw_bulk(&w, sid, 16);
	pc_tw_key(&w, "reason");
	pc_tw_str(&w, reason);
	pc_tw_end(&w);
	pc_tw_end(&w);

	UDP_COUNT(*(why == PSU_PRUNE_SILENT ? &udp_pruned_silent
		: &udp_pruned_stalled));
	LM_NOTICE("pub/sub: UDP pushes to %s pruned (%s) - the connection's "
		"subscriptions are dropped\n", pc_addr_str(&c->udp->dst),
		reason);
	udp_free(c);
	if (c->ps_used)
		pc_pubsub_conn_closed(c);
	if (pc_tw_done(&w) == 0)
		pc_conn_notify(c, (const char *)w.b, w.n);
}

int pc_conn_udp_open(void)
{
	return udp_open_here;
}

int pc_conn_sweep_udp(struct pc_conn **list)
{
	static __thread long long last;
	struct pc_conn *c, *next;
	long long now;

	if (!udp_open_here)
		return 0;
	now = udp_now_ms();
	if (now - last < 250)
		return udp_open_here;
	last = now;
	for (c = *list; c; c = next) {
		int due;

		next = c->next;
		if (!c->udp)
			continue;
		due = psu_due(&c->udp->st, now);
		if (due == PSU_PROBE) {
			udp_probe(c->udp, now);
		} else if (due == PSU_EXPIRE) {
			UDP_COUNT(udp_expired);
			udp_free(c);
		} else if (due == PSU_PRUNE_SILENT || due == PSU_PRUNE_STALLED) {
			udp_prune(c, due);
		}
	}
	return udp_open_here;
}

void pc_conn_udp_figures(struct pc_udp_figures *f)
{
	f->streams = __atomic_load_n(&udp_streams, __ATOMIC_RELAXED);
	f->probes = __atomic_load_n(&udp_probes, __ATOMIC_RELAXED);
	f->confirmed = __atomic_load_n(&udp_confirmed, __ATOMIC_RELAXED);
	f->expired = __atomic_load_n(&udp_expired, __ATOMIC_RELAXED);
	f->pushed = __atomic_load_n(&udp_pushed, __ATOMIC_RELAXED);
	f->oversized = __atomic_load_n(&udp_oversized, __ATOMIC_RELAXED);
	f->send_errors = __atomic_load_n(&udp_send_errors, __ATOMIC_RELAXED);
	f->acks = __atomic_load_n(&udp_acks, __ATOMIC_RELAXED);
	f->pruned_no_ack = __atomic_load_n(&udp_pruned_silent, __ATOMIC_RELAXED);
	f->pruned_no_progress = __atomic_load_n(&udp_pruned_stalled,
		__ATOMIC_RELAXED);
}

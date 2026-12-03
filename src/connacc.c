/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* connacc.c - moved out of proto.c: accepting a client (allow-lists, max_clients, the memory
 * guard, keepalive), refused peers drained to a FIN, the connect log's rate limit and the
 * door totals' 64-bit fold.  pc_conn_accept runs on the worker that owns the listener. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <time.h>
#include <pthread.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <netinet/in.h>
#include <netinet/tcp.h>

#include "compat/dprint.h"
#include "compat/timer.h"
#include "daemon.h"
#include "memguard.h"
#include "obs.h"
#include "pcaddr.h"
#include "proto.h"
#include "protoint.h"
#include "protostate.h"
#include "tls.h"
#include "connacc.h"

unsigned int pc_resp_conns, pc_resp_rejected, pc_resp_authfail;
unsigned int pc_resp_slots_hits, pc_resp_slots_builds;
unsigned int pc_resp_reqs, pc_nat_conns, pc_nat_bin_conns,
	pc_nat_resp_conns, pc_nat_bin_reqs, pc_nat_resp_reqs,
	pc_nat_bin_records, pc_nat_plain_conns, pc_nat_plain_refused;
unsigned int pc_resp_open, pc_nat_bin_open, pc_nat_resp_open;
int pc_max_clients;                             /* 0 = no limit */
const char *pc_max_clients_basis = "descriptors";  /* or memory, configured */
int pc_keepalive_s;                             /* 0 = off */
unsigned int pc_clients_open;
unsigned long long pc_clients_refused;
static int clients_full_logged;                 /* one line per transition */
/* the door totals are 64-bit on the read side: workers keep 32-bit relaxed increments, and
 * each read folds the distance since the last (safe across one wrap; read every second) */
static unsigned int *const dw_src[PC_DW_N] = {
	&pc_resp_conns, &pc_resp_rejected, &pc_resp_authfail, &pc_resp_reqs,
	&pc_resp_slots_hits, &pc_resp_slots_builds, &pc_nat_conns,
	&pc_nat_bin_conns, &pc_nat_resp_conns, &pc_nat_bin_reqs,
	&pc_nat_resp_reqs, &pc_nat_bin_records, &pc_nat_plain_conns,
	&pc_nat_plain_refused
};
static unsigned int dw_last[PC_DW_N];
static unsigned long long dw_total[PC_DW_N], dw_base[PC_DW_N];
static pthread_mutex_t dw_mx = PTHREAD_MUTEX_INITIALIZER;

static void dw_fold(void)                      /* under dw_mx */
{
	int i;

	for (i = 0; i < PC_DW_N; i++) {
		unsigned int cur = __atomic_load_n(dw_src[i], __ATOMIC_RELAXED);

		dw_total[i] += (unsigned int)(cur - dw_last[i]);
		dw_last[i] = cur;
	}
}

void pc_doors_widen(void)
{
	pthread_mutex_lock(&dw_mx);
	dw_fold();
	pthread_mutex_unlock(&dw_mx);
}

unsigned long long pc_door_since(enum pc_door_ctr c)
{
	unsigned long long v;

	pthread_mutex_lock(&dw_mx);
	dw_fold();
	v = dw_total[c] - dw_base[c];
	pthread_mutex_unlock(&dw_mx);
	return v;
}

void pc_doors_test_start(unsigned int v)
{
	int i;

	pthread_mutex_lock(&dw_mx);
	for (i = 0; i < PC_DW_N; i++) {
		__atomic_store_n(dw_src[i], v, __ATOMIC_RELAXED);
		dw_last[i] = v;
	}
	pthread_mutex_unlock(&dw_mx);
}

/* the running totals restart from here (see daemon.h), based on the 64-bit totals, so a
 * counter that wraps after the reset still counts up from it */
void pc_doors_reset(void)
{
	pthread_mutex_lock(&dw_mx);
	dw_fold();
	memcpy(dw_base, dw_total, sizeof dw_base);
	pthread_mutex_unlock(&dw_mx);
}

/* connect/disconnect lines: at most CONN_LOG_BURST per CONN_LOG_WIN_S, then one count, so a
 * reconnect loop stays visible but bounded.  Unlocked: a torn count mis-limits one line */
#define CONN_LOG_BURST 20
#define CONN_LOG_WIN_S 10
static unsigned int conn_log_win, conn_log_n, conn_log_dropped;

int conn_log_ok(void)
{
	unsigned int now = get_ticks();

	if (now - conn_log_win >= CONN_LOG_WIN_S) {
		if (conn_log_dropped)
			LM_NOTICE("clients: %u more connection events in the "
				"last %u s not logged\n", conn_log_dropped,
				CONN_LOG_WIN_S);
		conn_log_win = now;
		conn_log_n = 0;
		conn_log_dropped = 0;
	}
	if (conn_log_n < CONN_LOG_BURST) {
		conn_log_n++;
		return 1;
	}
	conn_log_dropped++;
	return 0;
}

/* @dialect: "binary" or "resp" - what the first byte settled */
void conn_log_open(struct pc_conn *c, const char *dialect)
{
	pc_obs_conn_door(c->obs, NULL, c->resp_only ? "resp" : dialect,
		c->encrypted);
	if (c->http_only || !conn_log_ok())
		return;
	LM_NOTICE("client %s connected (%s, %s)\n", pc_obs_conn_addr(c->obs),
		dialect, c->encrypted ? "encrypted" : c->plain_auth ?
		"authenticated, plaintext" : "plaintext");
}

/* refused peers, the refusal sent and write side shut, drained a turn at a time so close() sends
 * a FIN, not a RST that loses it; closed at EOF or after DENY_MS.  Per worker, no lock */
#define DENY_MAX 32
#define DENY_MS  1000
static __thread struct { int fd; long long until; } deny_q[DENY_MAX];
static __thread int deny_n;

long long deny_now(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

int pc_conn_deny_open(void)
{
	return deny_n;
}

void pc_conn_sweep_deny(void)
{
	long long now = deny_now();
	char sink[512];
	int i = 0, k, done;
	ssize_t r;

	while (i < deny_n) {
		done = now >= deny_q[i].until;
		for (k = 0; k < 8 && !done; k++) {   /* 4 KB a turn, at most */
			r = recv(deny_q[i].fd, sink, sizeof sink, MSG_DONTWAIT);
			if (r > 0)
				continue;
			if (r == 0 || (errno != EAGAIN && errno != EWOULDBLOCK &&
			    errno != EINTR))
				done = 1;              /* its end, or an error */
			break;
		}
		if (done) {
			close(deny_q[i].fd);
			deny_q[i] = deny_q[--deny_n];
		} else
			i++;
	}
}

static void deny_park(int fd)
{
	if (deny_n == DENY_MAX) {              /* full: the oldest goes now */
		int o = 0, i;

		for (i = 1; i < deny_n; i++)
			if (deny_q[i].until < deny_q[o].until)
				o = i;
		close(deny_q[o].fd);
		deny_q[o] = deny_q[--deny_n];
	}
	deny_q[deny_n].fd = fd;
	deny_q[deny_n].until = deny_now() + DENY_MS;
	deny_n++;
	pc_conn_sweep_deny();                  /* its request may be here already */
}

int pc_conn_accept(int ep, int lfd, int plaintext_ok, int kind,
		const struct pc_psk_ctx *psk, struct pc_conn **list)
{
	struct epoll_event ev;
	struct pc_conn *c;
	int tls = kind & PC_LK_TLS;
	pc_addr peer;
	socklen_t plen;
	int fd, one = 1, refused, taken = 0;

	kind &= ~PC_LK_TLS;
	for (;;) {
		/* at most PC_ACCEPT_PER_TURN a turn; the rest wait in the
		 * backlog and the level-triggered listener returns next turn */
		if (taken++ >= PC_ACCEPT_PER_TURN)
			return 1;              /* more may be waiting */
		plen = sizeof peer;
		/* the peer, for every connection: CLIENT LIST shows it */
		fd = accept(lfd, &peer.sa, &plen);
		if (fd < 0)
			return 0;
		if (kind == PC_LK_RESP && !pc_resp_peer_allowed(&peer, plen)) {
			/* refused BEFORE a byte is read: a RESP listener has
			 * no handshake, so the allow-list is the door */
			PC_RESP_BUMP(pc_resp_rejected);
			close(fd);
			continue;
		}
		if (kind == PC_LK_HTTP &&
		    !pc_http_peer_allowed(&peer, plen)) {
			/* a 403, not a silent close (a browser shows that as a
			 * dead daemon); the body names the mechanism, nothing more */
			static const char body[] =
				"perfcached: this address is not in http_allow\n";
			char deny[256];
			int dn = snprintf(deny, sizeof deny,
				"HTTP/1.0 403 Forbidden\r\nContent-Type: text/plain\r\n"
				"Content-Length: %zu\r\nConnection: close\r\n\r\n%s",
				sizeof body - 1, body);

			(void)send(fd, deny, (size_t)dn, MSG_NOSIGNAL | MSG_DONTWAIT);
			shutdown(fd, SHUT_WR);
			/* parked, not drained here: a worker never waits on a refused peer */
			deny_park(fd);
			continue;
		}
		if (kind == PC_LK_HTTP && !http_rate_ok(&peer)) {
			/* over http_rate: answered, never read */
			static const char body[] = "perfcached: too many requests "
				"from this address - see http_rate\n";
			char head[320];
			int hn = snprintf(head, sizeof head,
				"HTTP/1.0 429 Too Many Requests\r\nRetry-After: 1\r\n"
				"Content-Type: text/plain\r\nContent-Length: %zu\r\n"
				"Connection: close\r\n\r\n%s", sizeof body - 1, body);

			(void)send(fd, head, (size_t)hn, MSG_NOSIGNAL | MSG_DONTWAIT);
			shutdown(fd, SHUT_WR);
			deny_park(fd);
			continue;
		}
		fcntl(fd, F_SETFL, O_NONBLOCK);
		setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
		/* data links are never idle-swept: keepalive finds a peer that died
		 * silently - probes after keepalive_s idle, a third of that apart, 3 misses */
		if (pc_keepalive_s > 0 && kind != PC_LK_HTTP) {
			int ka = pc_keepalive_s, iv = ka / 3 > 0 ? ka / 3 : 1, cnt = 3;

			setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof one);
			setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &ka, sizeof ka);
			setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &iv, sizeof iv);
			setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &cnt, sizeof cnt);
		}
		/* ask for 1 MB, the kernel clamps to net.core.wmem_max: pipelined GET
		 * replies outgrow the 16 KB default, SET replies never do */
		{
			int sndbuf = 1 << 20;

			setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sndbuf,
				sizeof sndbuf);
		}

		/* max_clients counts the data doors only (HTTP answers at the limit); RESP is told
		 * Redis's text now, a plaintext native client at its first request */
		/* past max_clients the memory guard takes one connection from its
		 * budget (memguard.h); an empty budget is the same refusal */
		/* an encrypted native client is refused here with the RESP text, before the
		 * Noise handshake; its msg1 is drained first so the close is a FIN, not a reset */
		refused = 0;
		if (kind != PC_LK_HTTP) {
			int full = pc_max_clients > 0 &&
				(int)PC_RESP_READ(pc_clients_open) >= pc_max_clients;
			int lowmem = !full && !pc_memguard_admit();

			if (full || lowmem) {
				__atomic_fetch_add(&pc_clients_refused, 1,
					__ATOMIC_RELAXED);
				if (full && !__atomic_exchange_n(&clients_full_logged, 1,
				        __ATOMIC_RELAXED))
					LM_WARN("clients: max_clients %d reached - "
						"refusing new connections until one "
						"closes\n", pc_max_clients);
				if (kind == PC_LK_RESP || plaintext_ok != PC_DOOR_PLAIN) {
					static const char full[] =
						"-ERR max number of clients reached\r\n";
					char sink[512];

					if (kind != PC_LK_RESP)    /* its msg1 */
						(void)recv(fd, sink, sizeof sink,
							MSG_DONTWAIT);
					if (write(fd, full, sizeof full - 1) < 0)
						{ /* the close is the message */ }
					/* parked as the HTTP refusals are: bytes the client sends
					 * after a plain close would turn it into a reset */
					shutdown(fd, SHUT_WR);
					deny_park(fd);
					continue;
				}
				refused = full ? 1 : 2;
			} else if (__atomic_load_n(&clients_full_logged,
			        __ATOMIC_RELAXED) &&
			        __atomic_exchange_n(&clients_full_logged, 0,
			                __ATOMIC_RELAXED)) {
				LM_NOTICE("clients: below max_clients %d again\n",
					pc_max_clients);
			}
		}
		c = calloc(1, sizeof *c);
		if (c && tls && !(c->tls = pc_tls_new())) {
			free(c);                   /* no session, no connection */
			c = NULL;
		}
		if (!c) {
			close(fd);
			continue;
		}
		c->refused = refused;
		if (kind != PC_LK_HTTP && !refused) {
			PC_RESP_BUMP(pc_clients_open);
			c->client_counted = 1;
		}
		c->obs = pc_obs_conn_add(&peer.sa, plen,
			fd, kind == PC_LK_RESP);
		pc_obs_conn_door(c->obs, kind == PC_LK_RESP ? "resp"
			: kind == PC_LK_HTTP ? "http" : "native",
			kind == PC_LK_RESP ? "resp" : "?", plaintext_ok != PC_DOOR_PLAIN);
		c->fd = fd;
		c->ep = ep;
		c->list = list;
		c->resp_col[0] = '0';          /* RESP db 0 = collection "0" */
		c->resp_collen = 1;
		c->resp_only = kind == PC_LK_RESP;
		c->http_only = kind == PC_LK_HTTP;
		c->peer_loop = pc_addr_is_loopback(&peer);
		c->http_loop = c->http_only &&    /* ::1 too */
			pc_addr_is_loopback(&peer);
		if (c->http_only)
			http_open_here++;
		c->born = get_ticks();
		c->last_io = conn_now;
		if (kind == PC_LK_RESP) {
			c->dialect = PC_D_RESP;   /* pinned: no sniff, ever */
			/* unauthenticated until AUTH when a password is set */
			c->resp_authed = !pc_resp_password_set();
			PC_RESP_BUMP(pc_resp_conns);
			PC_RESP_BUMP(pc_resp_open);
			c->open_counted = 1;
		} else {
			c->resp_authed = 1;
			if (kind == PC_LK_NATIVE)
				PC_RESP_BUMP(pc_nat_conns);
		}
		if (plaintext_ok != PC_DOOR_PLAIN) {
			c->encrypted = 1;
			c->pa_ok = plaintext_ok == PC_DOOR_AUTH;
			/* the CURRENT table - a reload of [secrets] client
			 * publishes a new one for connections accepted after it */
			c->psk = psk ? (pc_psk_current() ? pc_psk_current() : psk) : NULL;
		}
		if (kind == PC_LK_RESP)
			conn_log_open(c, "resp door");   /* pinned, known now */
		c->next = *list;
		if (c->next)
			c->next->prev = c;
		*list = c;

		if (ep < 0) {                  /* an io_uring worker */
			ur_events(c);
			continue;
		}
		ev.events = EPOLLIN;
		ev.data.ptr = c;
		/* no event could ever name it, so nothing would close it */
		if (epoll_ctl(ep, EPOLL_CTL_ADD, fd, &ev) != 0) {
			c->why = "epoll registration failed";
			conn_destroy(c);
		}
	}
}

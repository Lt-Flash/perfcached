/* SPDX-License-Identifier: MIT
 * Copyright (c) 2026 Yury Kirsanov
 * Part of libperfd - see lib/LICENSE.  This file must stay
 * free of src/core includes; tools/sync-libperfd.sh exports
 * exactly the MIT set to consumers. */
/* perfd-connect.inc - connect and free, #included by perfd.c (one translation unit, never
 * compiled alone): the Noise handshake, socket setup and the handle lifecycle. */
/* ---- notifications ------------------------------------------------------ */

void perfd_set_notify(perfd_t *p, perfd_notify_cb cb, void *ctx)
{
	p->ncb = cb;
	p->nctx = ctx;
}

/* ---- connect / free ----------------------------------------------------- */

static int psk_for(const char *secret, uint8_t out[PC_NOISE_KEYLEN]);

/* the switch record, after a msg2 that granted plaintext: proof this
 * end holds the session keys; the channel is plaintext from here */
static int plain_switch_rec(perfd_t *p, uint8_t rec[2 + PC_HS_SWITCH_LEN + PC_NOISE_TAGLEN])
{
	int n = pc_transport_encrypt(&p->cs_send, (const uint8_t *)PC_HS_SWITCH,
		PC_HS_SWITCH_LEN, rec + 2);

	if (n < 0)
		return -1;
	rec[0] = (uint8_t)n;
	rec[1] = (uint8_t)(n >> 8);
	p->encrypted = 0;
	return 2 + n;
}

/* a node refusing before the handshake writes "-ERR <why>" and closes (max_clients, memory):
 * 1 and the text in @why when @b starts it */
static int hs_refusal(const uint8_t *b, size_t n, char *why, size_t wcap)
{
	size_t i = 4, e;

	if (n < 4 || memcmp(b, "-ERR", 4))
		return 0;
	while (i < n && b[i] == ' ')
		i++;
	for (e = i; e < n && b[e] != '\r' && b[e] != '\n'; e++)
		;
	snprintf(why, wcap, "%.*s", (int)(e - i), (const char *)b + i);
	return 1;
}

/* 0 established; -1 failed (transport, or a secret the node does not hold); -2 a local key or
 * crypto failure; -3 the node refused the connection (@why) */
static int noise_handshake(perfd_t *p, const char *secret, char *why, size_t wcap)
{
	uint8_t psk[PC_NOISE_KEYLEN], prologue[1] = { PC_PRIN_CLIENT };
	uint8_t ver[2] = { PC_CLIENT_VER, PC_HS_PLAIN };
	struct pc_handshake hs;
	uint8_t msg[3 + PERFD_HS_MAX], m2[PERFD_HS_MAX], hdr[2];
	uint8_t pay[PERFD_HS_MAX], rec[2 + PC_HS_SWITCH_LEN + PC_NOISE_TAGLEN];
	int rl;
	size_t mlen = 0, plen = 0, cl;
	int rc = -1;

	/* from the process-wide cache: deriving (Argon2id, ~100 ms of CPU and a
	 * 64 MiB mapping) on every connect, standby and reconnect is too dear */
	if (psk_for(secret, psk) != 0)
		return -2;
	pc_hs_init_initiator(&hs, prologue, 1);
	if (pc_hs_write_msg1(&hs, psk, ver, p->want_enc ? 1 : 2, msg + 3, &mlen) != 0) {
		rc = -2;
		goto out;
	}
	msg[0] = (uint8_t)(1 + mlen);
	msg[1] = (uint8_t)((1 + mlen) >> 8);
	msg[2] = PC_PRIN_CLIENT;
	if (io_all(p, 1, msg, 3 + mlen) != 0)
		goto out;
	if (io_all(p, 0, hdr, 2) != 0)
		goto out;
	if (hdr[0] == '-' && hdr[1] == 'E') {
		uint8_t t[128];
		size_t n = 2;

		t[0] = hdr[0];
		t[1] = hdr[1];
		while (n < sizeof t - 1 && io_all(p, 0, t + n, 1) == 0 && t[n] != '\n')
			n++;
		if (hs_refusal(t, n, why, wcap)) {
			rc = -3;
			goto out;
		}
	}
	cl = (size_t)hdr[0] | ((size_t)hdr[1] << 8);
	if (cl == 0 || cl > sizeof m2 || io_all(p, 0, m2, cl) != 0)
		goto out;
	if (pc_hs_read_msg2(&hs, m2, cl, pay, &plen, &p->cs_send,
	        &p->cs_recv) != 0)
		goto out;
	p->encrypted = 1;
	if (!p->want_enc && plen >= 2 && pay[1] == PC_HS_PLAIN &&
	    ((rl = plain_switch_rec(p, rec)) < 0 || io_all(p, 1, rec, (size_t)rl) != 0))
		goto out;
	rc = 0;
out:
	/* the ephemeral private key and the chaining key: done with, on success or not */
	sodium_memzero(&hs, sizeof hs);
	sodium_memzero(psk, sizeof psk);
	return rc;
}

/* the kernel probes after @idle_s of silence, every ten seconds, three times: a
 * peer gone without a FIN fails the next send, and a middlebox sees traffic */
static void sock_keepalive(int fd, int idle_s)
{
	int one = 1, intvl = idle_s < 10 ? (idle_s > 0 ? idle_s : 1) : 10,
	    cnt = 3;

	if (idle_s <= 0)
		return;
	setsockopt(fd, SOL_SOCKET, SO_KEEPALIVE, &one, sizeof one);
#ifdef TCP_KEEPIDLE
	setsockopt(fd, IPPROTO_TCP, TCP_KEEPIDLE, &idle_s, sizeof idle_s);
	setsockopt(fd, IPPROTO_TCP, TCP_KEEPINTVL, &intvl, sizeof intvl);
	setsockopt(fd, IPPROTO_TCP, TCP_KEEPCNT, &cnt, sizeof cnt);
#endif
}

/* a connect bounded by @timeout_ms (a dropped SYN otherwise holds ~127 s of kernel retries);
 * blocking again after, as callers expect.  0 or an fcntl failure: a plain connect. */
static int connect_bounded(int fd, const struct sockaddr *sa, socklen_t sl,
		int timeout_ms)
{
	int fl = fcntl(fd, F_GETFL, 0), rc, err = 0;
	socklen_t el = sizeof err;

	if (timeout_ms <= 0 || fl < 0 || fcntl(fd, F_SETFL, fl | O_NONBLOCK) != 0)
		return connect(fd, sa, sl);
	rc = connect(fd, sa, sl);
	if (rc != 0 && errno == EINPROGRESS) {
		struct pollfd pf;
		long long until = now_ms_lib() + timeout_ms, left;

		pf.fd = fd;
		pf.events = POLLOUT;
		for (;;) {
			left = until - now_ms_lib();
			if (left <= 0) {
				rc = 0;
				break;
			}
			pf.revents = 0;
			rc = poll(&pf, 1, (int)left);
			if (rc >= 0 || errno != EINTR)
				break;
		}
		if (rc == 0) {
			errno = ETIMEDOUT;
			rc = -1;
		} else if (rc > 0) {
			if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &el) != 0)
				rc = -1;
			else if (err) {
				errno = err;
				rc = -1;
			} else
				rc = 0;
		}
	}
	err = errno;
	(void)fcntl(fd, F_SETFL, fl);
	errno = err;
	return rc;
}

static int sock_connect(const char *host, int port, const char *unixp,
		int timeout_ms)
{
	int fd = -1;

	if (unixp) {
		struct sockaddr_un sa;

		fd = pd_socket(AF_UNIX, SOCK_STREAM);
		if (fd < 0)
			return -1;
		memset(&sa, 0, sizeof sa);
		sa.sun_family = AF_UNIX;
		snprintf(sa.sun_path, sizeof sa.sun_path, "%s", unixp);
		if (connect(fd, (struct sockaddr *)&sa, sizeof sa) != 0) {
			close(fd);
			return -1;
		}
		return fd;
	}
	{
		struct addrinfo hints, *res, *ai;
		char ps[16];
		int one = 1;

		/* 0 = the documented 5000 (perfd.h) */
		if (timeout_ms <= 0)
			timeout_ms = DEF_TIMEOUT_MS;
		memset(&hints, 0, sizeof hints);
		hints.ai_family = pc_resolve_family();   /* no AAAA without IPv6 */
		hints.ai_socktype = SOCK_STREAM;
		snprintf(ps, sizeof ps, "%d", port);
		if (getaddrinfo(host, ps, &hints, &res) != 0)
			return -1;
		for (ai = res; ai; ai = ai->ai_next) {
			fd = pd_socket(ai->ai_family, ai->ai_socktype);
			if (fd < 0)
				continue;
			if (connect_bounded(fd, ai->ai_addr, ai->ai_addrlen,
			        timeout_ms) == 0)
				break;
			close(fd);
			fd = -1;
		}
		freeaddrinfo(res);
		if (fd >= 0)
			setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one,
				sizeof one);
		return fd;
	}
}

/* learn the fleet, open the standbys, settle on the member the policy prefers;
 * best effort - no members or an unreachable peer leave the handle working */
static perfd_t *conn_ready(perfd_t *p, long long dial_ms)
{
	long long wait_ms = dial_ms * 10;

	/* a policy can only move to a standby that is up, so the healthy ones are
	 * waited for, a few times what this dial took, and the rest come up behind it */
	if (wait_ms < DIAL_SETTLE_MIN_MS)
		wait_ms = DIAL_SETTLE_MIN_MS;
	if (wait_ms > REDIAL_CONNECT_MS)
		wait_ms = REDIAL_CONNECT_MS;
	if (p->o_connect_ms > 0 && wait_ms > p->o_connect_ms)
		wait_ms = p->o_connect_ms;
	if (p->is_child || !p->want_spares)
		return p;
	/* an independent random start per client is what makes
	 * round-robin spread without any coordination */
	p->rr = (unsigned int)(now_ms_lib() ^ (long long)(uintptr_t)p ^
		((long long)getpid() << 7));
	if (learn_members(p) > 0) {
		/* parse_members set active_node from the "self" flag: the
		 * node answering us is the one we are on */
		warm_spares(p, 0);
		dials_run(p, (int)wait_ms);
		apply_policy(p);
	}
	return p;
}

static void free_now(perfd_t *p);

/* S536: how long a member marked silent stays marked - DEF_UNAV_MS, or PERFD_UNAVAILABLE_MS from
 * the environment (0 = never mark: every call goes out as before).  An environment word, not an
 * option: perfd_opts cannot grow a field without changing its layout */
static int unav_ms_env(void)
{
	const char *e = getenv("PERFD_UNAVAILABLE_MS");
	char *end;
	long v;

	if (!e || !*e)
		return DEF_UNAV_MS;
	v = strtol(e, &end, 10);
	if (*end || v < 0 || v > 600000)
		return DEF_UNAV_MS;            /* not a number of ms: the default, not a surprise */
	return (int)v;
}

/* shared by the blocking and the event-loop connect so the two cannot
 * drift on what an option means */
static perfd_t *pd_alloc(const perfd_opts *opts)
{
	static const perfd_opts defaults = { 0 };
	const perfd_opts *o = opts ? opts : &defaults;
	int nsec = 0, i;
	perfd_t *p;

	if (sodium_init() < 0) {
		errk(NULL, PERFD_E_NOMEM, "libsodium init failed");
		return NULL;
	}
	while (o->secrets && o->secrets[nsec])
		nsec++;
	/* the handle keeps eight for its standbys and re-dials: a ninth that let the first dial in
	 * would fail every later one, so more are refused here, not cut */
	if (nsec > PERFD_MAX_SECRETS) {
		errk(NULL, PERFD_E_ARG, "at most %d secrets (%d given)", PERFD_MAX_SECRETS, nsec);
		return NULL;
	}

	p = calloc(1, sizeof *p);
	if (!p) {
		errk(NULL, PERFD_E_NOMEM, "out of memory");
		return NULL;
	}
	pthread_once(&g_fork_once, fork_gen_once);
	p->fork_gen = g_fork_gen;
	p->io_ms = o->io_timeout_ms > 0 ? o->io_timeout_ms : DEF_TIMEOUT_MS;
	p->call_ms = o->call_timeout_ms > 0 ? o->call_timeout_ms :
		o->call_timeout_ms < 0 ? 0 : 4 * p->io_ms;
	p->eager_push = o->eager_push != 0;
	p->want_enc = o->encrypt > 0;
	p->conn_name = o->name && *o->name ? strdup(o->name) : NULL;
	p->name_due = p->conn_name != NULL;
	p->fd = -1;
	/* remember how to open standbys (secrets COPIED - the
	 * caller's array need not outlive the handle) */
	p->pin = o->pin != 0;
	p->policy = p->pin ? PERFD_POLICY_FAILOVER : o->policy;
	/* the default is every member (0 and -1 alike); only
	 * PERFD_SPARES_NONE asks for the bare handle */
	p->spread_left = -1;
	p->want_spares = o->spares == PERFD_SPARES_NONE ? 0 :
		o->spares == 0 ? -1 : o->spares;
	/* 0 = the default, -1 = off, else as given */
	p->keepalive_s = o->keepalive_s > 0 ? o->keepalive_s :
		o->keepalive_s < 0 ? 0 : DEF_KEEPALIVE_S;
	p->idle_ping_ms = o->idle_ping_ms > 0 ? o->idle_ping_ms :
		o->idle_ping_ms < 0 ? 0 : DEF_IDLE_PING_MS;
	p->route_want = p->pin ? 0 : o->route_keys;
	/* the holder table, once; without it the option is off */
	if (o->route_hints && !p->pin) {
		p->hints = calloc(HINT_SLOTS, sizeof *p->hints);
		p->route_hints = p->want_hh = p->hints != NULL;
	}
	p->ignore_push = o->ignore_member_push != 0;
	p->worker_bal = o->worker_balance >= 0;
	p->refresh_ms = o->refresh_ms > 0 ? o->refresh_ms : 30000;
	p->unav_ms = unav_ms_env();
	p->o_connect_ms = o->connect_timeout_ms;
	p->o_io_ms = o->io_timeout_ms;
	/* every one or none: a gap would shift the list, and hand the children a NULL - plaintext -
	 * where a secret was */
	for (i = 0; i < nsec; i++) {
		if (!(p->sec[i] = strdup(o->secrets[i]))) {
			free_now(p);
			errk(NULL, PERFD_E_NOMEM, "out of memory");
			return NULL;
		}
		p->nsec++;
	}
	return p;
}

/* dial and handshake, the handle not yet ready (no members, no standbys) */
static perfd_t *dial_one(const char *host, int port, const char *unixp,
		const perfd_opts *opts)
{
	static const perfd_opts defaults = { 0 };
	const perfd_opts *o = opts ? opts : &defaults;
	int io_ms = o->io_timeout_ms > 0 ? o->io_timeout_ms : DEF_TIMEOUT_MS;
	int hs_ms = o->connect_timeout_ms > 0 ? o->connect_timeout_ms : DEF_TIMEOUT_MS;
	int nsec = 0, i, hr;
	char why[128] = "";
	perfd_t *p;

	while (o->secrets && o->secrets[nsec])
		nsec++;
	p = pd_alloc(opts);
	if (!p)
		return NULL;

	/* the secret LIST: try each in order on a fresh connection -
	 * rotation is add-new/drain-old with no client downtime */
	for (i = 0; i < (nsec ? nsec : 1); i++) {
		struct timeval tv = { io_ms / 1000, (io_ms % 1000) * 1000L };
		struct timeval hs;

		/* the handshake is part of connecting: a frozen node's kernel takes the TCP */
		if (hs_ms > io_ms)
			hs_ms = io_ms;
		hs.tv_sec = hs_ms / 1000;
		hs.tv_usec = (hs_ms % 1000) * 1000L;
		p->fd = sock_connect(host, port, unixp,
			o->connect_timeout_ms);
		if (p->fd < 0) {
			errk(NULL, PERFD_E_TRANSPORT, "cannot connect: %s",
				strerror(errno));
			perfd_free(p);
			return NULL;
		}
		setsockopt(p->fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
		setsockopt(p->fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
		sock_keepalive(p->fd, p->keepalive_s);
		if (!nsec)
			return p;              /* plaintext */
		setsockopt(p->fd, SOL_SOCKET, SO_RCVTIMEO, &hs, sizeof hs);
		setsockopt(p->fd, SOL_SOCKET, SO_SNDTIMEO, &hs, sizeof hs);
		hr = noise_handshake(p, o->secrets[i], why, sizeof why);
		if (hr == 0) {
			setsockopt(p->fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
			setsockopt(p->fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof tv);
			p->hs_sec = i;
			return p;
		}
		close(p->fd);
		p->fd = -1;
		p->poisoned = 0;
		if (hr == -2 || hr == -3) {
			if (hr == -2)
				errk(NULL, PERFD_E_NOMEM, "handshake: key derivation or crypto failed");
			else
				errk(NULL, PERFD_E_REFUSED, "refused by the node: %s", why);
			perfd_free(p);
			return NULL;
		}
		if (p->io_silent) {            /* no answer says nothing of the secret */
			errk(NULL, PERFD_E_TRANSPORT, "handshake: no answer in %d ms", hs_ms);
			perfd_free(p);
			return NULL;
		}
	}
	errk(NULL, PERFD_E_AUTH,
		"handshake failed with every secret (%d tried)", nsec);
	perfd_free(p);
	return NULL;
}

/* where this connection landed - its worker's live native connections,
 * the least any worker holds, and how many workers; -1 from a daemon without conninfo */
static int conn_where(perfd_t *p, int *mine, int *least, int *workers, int *serving)
{
	struct pc_tv v;
	long long m, l, w;
	char *res = NULL, st[16] = "";
	size_t n = 0;
	int own = p->own_reply, rc, sl = -1;

	p->own_reply = 1;
	rc = roundtrip_once(p, "conninfo", NULL, 0, &res, &n);
	p->own_reply = own;
	if (rc != 0)
		return -1;
	memset(&v, 0, sizeof v);
	rc = pc_tv_parse(&v, (const unsigned char *)res, n) == 0 && v.n[0].type == 'm' &&
		pc_tv_get_int(&v, 0, "mine", &m) == 0 && pc_tv_get_int(&v, 0, "least", &l) == 0 &&
		pc_tv_get_int(&v, 0, "workers", &w) == 0 ? 0 : -1;
	if (rc == 0)                       /* a daemon older than the field serves */
		sl = state_word(&v, 0, st, sizeof st - 1);
	pc_tv_free(&v);
	free(res);
	if (rc == 0) {
		*mine = (int)m;
		*least = (int)l;
		*workers = (int)w;
		if (serving)
			*serving = state_usable(st, sl);
	}
	return rc;
}

/* the kernel hashes a connection to a worker; while this one's worker holds
 * more than one beyond the least-loaded, try fresh connections and keep a good one */
static perfd_t *balance_worker(perfd_t *p, const char *host, int port,
		const char *unixp, const perfd_opts *o)
{
	int mine, least, workers, tries;

	if (!p->worker_bal || unixp || conn_where(p, &mine, &least, &workers, NULL) != 0 ||
	    workers < 2 || mine - 1 <= least)
		return p;
	for (tries = 0; tries < 8 * workers && tries < 64; tries++) {
		perfd_t *q = dial_one(host, port, unixp, o);

		if (!q)
			break;
		if (conn_where(q, &mine, &least, &workers, NULL) == 0 && mine - 1 <= least) {
			perfd_free(p);
			return q;
		}
		perfd_free(q);
	}
	return p;
}

static perfd_t *do_connect(const char *host, int port, const char *unixp,
		const perfd_opts *opts)
{
	static const perfd_opts defaults = { 0 };
	long long t0 = now_ms_lib();
	perfd_t *p = dial_one(host, port, unixp, opts);

	if (!p)
		return NULL;
	p = balance_worker(p, host, port, unixp, opts ? opts : &defaults);
	return conn_ready(p, now_ms_lib() - t0);
}

/* the caller's options as this library's layout - only the bytes the
 * caller's struct has (opts->size; 0 = this header's), the rest 0 */
static const perfd_opts *opts_norm(const perfd_opts *opts, perfd_opts *oc)
{
	size_t n;

	if (!opts)
		return NULL;
	memset(oc, 0, sizeof *oc);
	n = opts->size;
	if (n == 0 || n > sizeof *oc)
		n = sizeof *oc;
	memcpy(oc, opts, n);
	/* a caller built before encrypt existed stays encrypted, as its own library did */
	if (n <= offsetof(perfd_opts, encrypt))
		oc->encrypt = 1;
	oc->size = sizeof *oc;
	return oc;
}

perfd_t *perfd_connect(const char *host, int port, const perfd_opts *opts)
{
	perfd_opts oc;

	return do_connect(host, port, NULL, opts_norm(opts, &oc));
}

perfd_t *perfd_connect_unix(const char *path, const perfd_opts *opts)
{
	perfd_opts oc;

	return do_connect(NULL, 0, path, opts_norm(opts, &oc));
}

void perfd_opts_init_sz(perfd_opts *o, size_t size)
{
	if (!o || size < sizeof o->size)
		return;
	if (size > sizeof *o)
		size = sizeof *o;
	memset(o, 0, size);
	o->size = size;
}

/* the struct as libperfd.so.0 first froze it, through route_hints */
void (perfd_opts_init)(perfd_opts *o)
{
	perfd_opts_init_sz(o, offsetof(perfd_opts, name));
}

void perfd_free_value(void *buf)
{
	free(buf);
}

static void free_now(perfd_t *p)
{
	int i;

	if (!p)
		return;
	sec_free(p->enable_sec);
	free(p->conn_name);
	for (i = 0; i < p->nspare; i++)      /* standbys go too */
		perfd_free(p->spare[i]);
	p->nspare = 0;
	for (i = 0; i < p->ndial; i++)
		perfd_free(p->dial[i].c);
	p->ndial = 0;
	for (i = 0; i < p->nsec; i++)
		/* the lib re-derives the PSK per handshake, so the
		 * raw copies must live until close - which is now */
		sec_free(p->sec[i]);
	if (p->udp) {
		udp_drop(p, 0);
		free(p->udp->tree);
		free(p->udp);
	}
	if (p->fd >= 0)
		close(p->fd);
	early_free(p);
	free(p->rbuf);
	free(p->xbuf);
	free(p->rsc);
	free(p->wsc);
	free(p->tvn);
	free(p->hints);
	/* the queue keeps every frame it sent, an enable's secret among them */
	if (p->q)
		sodium_memzero(p->q, p->qcap);
	free(p->q);
	free(p->ids);
	if (p->w_secret) {             /* an enable frame not yet drained */
		if (p->w)
			sodium_memzero(p->w, p->wcap);
		if (p->wst)
			sodium_memzero(p->wst, p->wstcap);
	}
	free(p->w);
	free(p->wst);
	free(p->cin);
	free(p->calls);
	free(p->nj);
	/* the session keys, and whatever the handshake left, go with the handle */
	sodium_memzero(&p->cs_send, sizeof p->cs_send);
	sodium_memzero(&p->cs_recv, sizeof p->cs_recv);
	sodium_memzero(&p->hs, sizeof p->hs);
	free(p);
}

/* a child forked inside a callback may never return to the dispatcher that would free its copy,
 * and every other call on that copy is refused: its sockets close now, so the daemon sees EOF when
 * the parent closes.  The struct stays for a dispatcher the child does return to, which sees
 * free_req, stops, and frees the rest (free_now finds fd -1 and no standbys) */
static void child_close(perfd_t *p)
{
	int i;

	for (i = 0; i < p->nspare; i++)
		perfd_free(p->spare[i]);
	p->nspare = 0;
	for (i = 0; i < p->ndial; i++)
		perfd_free(p->dial[i].c);
	p->ndial = 0;
	udp_drop(p, 0);
	if (p->fd >= 0)
		close(p->fd);
	p->fd = -1;
}

void perfd_free(perfd_t *p)
{
	if (p && p->disp > 0) {
		p->free_req = 1;
		if (p->fork_gen != g_fork_gen)
			child_close(p);
		return;
	}
	free_now(p);
}

/* ==== the event-loop surface: the consumer's loop watches perfd_fd() for perfd_events();
 * the library starts no thread and never calls back from one ==== */

/* PSKs cached per process by secret: Argon2id (~100 ms) per reconnect stalls an event loop.
 * Single-flight: the first caller derives outside the lock, the same secret's others wait. */
#define PSK_FREE     0
#define PSK_READY    1
#define PSK_DERIVING 2
static pthread_mutex_t g_psk_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_psk_cond = PTHREAD_COND_INITIALIZER;
static pthread_once_t g_psk_once = PTHREAD_ONCE_INIT;
static struct psk_ent {
	char sec[192];
	uint8_t psk[PC_NOISE_KEYLEN];
	int used;                              /* PSK_* */
} g_psk[8];

/* a child forked mid-derive would wait for good on a PSK_DERIVING entry: the lock is held
 * across fork() and the child frees those; READY keys are inherited (perfd_psk_prepare) */
static void psk_atfork_prepare(void)
{
	pthread_mutex_lock(&g_psk_lock);
}

static void psk_atfork_parent(void)
{
	pthread_mutex_unlock(&g_psk_lock);
}

static void psk_atfork_child(void)
{
	int i;

	for (i = 0; i < (int)(sizeof g_psk / sizeof g_psk[0]); i++)
		if (g_psk[i].used == PSK_DERIVING) {
			g_psk[i].used = PSK_FREE;
			g_psk[i].sec[0] = 0;
		}
	pthread_mutex_init(&g_psk_lock, NULL);
	pthread_cond_init(&g_psk_cond, NULL);
}

static void psk_once(void)
{
	pthread_atfork(psk_atfork_prepare, psk_atfork_parent,
		psk_atfork_child);
}

static int psk_for(const char *secret, uint8_t out[PC_NOISE_KEYLEN])
{
	int i, slot, rc;
	size_t n = strlen(secret);

	if (n >= sizeof g_psk[0].sec)          /* too long to cache; derive */
		return pc_psk_derive(secret, n, PC_PRIN_CLIENT, out);

	pthread_once(&g_psk_once, psk_once);
	pthread_mutex_lock(&g_psk_lock);
	for (;;) {
		int busy = 0;

		slot = -1;
		for (i = 0; i < (int)(sizeof g_psk / sizeof g_psk[0]); i++) {
			if (g_psk[i].used != PSK_FREE &&
			    !strcmp(g_psk[i].sec, secret)) {
				if (g_psk[i].used == PSK_READY) {
					memcpy(out, g_psk[i].psk,
						PC_NOISE_KEYLEN);
					pthread_mutex_unlock(&g_psk_lock);
					return 0;
				}
				busy = 1;              /* being derived */
			} else if (g_psk[i].used == PSK_FREE && slot < 0) {
				slot = i;
			}
		}
		if (!busy)
			break;
		pthread_cond_wait(&g_psk_cond, &g_psk_lock);
	}
	/* this caller derives; a full cache derives without keeping it */
	if (slot >= 0) {
		snprintf(g_psk[slot].sec, sizeof g_psk[slot].sec, "%s", secret);
		g_psk[slot].used = PSK_DERIVING;
	}
	pthread_mutex_unlock(&g_psk_lock);

	rc = pc_psk_derive(secret, n, PC_PRIN_CLIENT, out);

	if (slot >= 0) {
		pthread_mutex_lock(&g_psk_lock);
		if (rc == 0) {
			memcpy(g_psk[slot].psk, out, PC_NOISE_KEYLEN);
			g_psk[slot].used = PSK_READY;
		} else {                       /* a waiter will try again */
			g_psk[slot].used = PSK_FREE;
			g_psk[slot].sec[0] = 0;
		}
		pthread_cond_broadcast(&g_psk_cond);
		pthread_mutex_unlock(&g_psk_lock);
	}
	return rc == 0 ? 0 : -1;
}

int perfd_psk_prepare(const char *const *secrets)
{
	uint8_t k[PC_NOISE_KEYLEN];
	int rc = 0;

	for (; secrets && *secrets; secrets++) {
		if (strlen(*secrets) >= sizeof g_psk[0].sec)
			continue;                  /* never cached: nothing to prepare */
		if (psk_for(*secrets, k) != 0)
			rc = -1;
	}
	sodium_memzero(k, sizeof k);
	return rc;
}


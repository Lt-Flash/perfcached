/* SPDX-License-Identifier: MIT
 * Copyright (c) 2026 Yury Kirsanov
 * Part of libperfd - see lib/LICENSE.  This file must stay
 * free of src/core includes; tools/sync-libperfd.sh exports
 * exactly the MIT set to consumers. */
/* perfd-async.inc - the async API, #included by perfd.c (one translation unit, never compiled
 * alone): output buffering, input path, id -> callback table, readiness-driven handshake. */
/* ---- output buffering -------------------------------------------------- */

static int wbuf_room(perfd_t *p, size_t more)
{
	size_t cap = p->wcap;
	void *nb;

	if (p->wlen + more <= cap)
		return 0;
	while (cap < p->wlen + more)
		cap = cap ? cap * 2 : 65536;
	nb = grow_wiped(p->w, p->wlen, p->wcap, cap, p->w_secret);
	if (!nb) {
		p->poisoned = 1;
		return errk(p, PERFD_E_NOMEM, "out of memory");
	}
	p->w = nb;
	p->wcap = cap;
	return 0;
}

/* stage plaintext for the socket; on a sealed channel it waits in wst and
 * wbuf_push seals it all at once, not a record per request */
static int wbuf_put(perfd_t *p, const char *b, size_t n)
{
	if (!p->encrypted) {
		if (wbuf_room(p, n) != 0)
			return -1;
		memcpy(p->w + p->wlen, b, n);
		p->wlen += n;
		return 0;
	}
	if (p->wstlen + n > p->wstcap) {
		size_t cap = p->wstcap ? p->wstcap : 65536;
		void *nb;

		while (cap < p->wstlen + n)
			cap *= 2;
		nb = grow_wiped(p->wst, p->wstlen, p->wstcap, cap, p->w_secret);
		if (!nb) {
			p->poisoned = 1;
			return errk(p, PERFD_E_NOMEM, "out of memory");
		}
		p->wst = nb;
		p->wstcap = cap;
	}
	memcpy(p->wst + p->wstlen, b, n);
	p->wstlen += n;
	return 0;
}

/* what is staged, sealed into records of up to PC_NOISE_MAXPT after what w
 * still owes; the server reads a record's contents as a stream */
static int wbuf_seal(perfd_t *p)
{
	const char *b = p->wst;
	size_t n = p->wstlen;

	while (n) {
		size_t chunk = n > PC_NOISE_MAXPT ? PC_NOISE_MAXPT : n;
		int cl;

		if (wbuf_room(p, 2 + chunk + PC_NOISE_TAGLEN) != 0)
			return -1;
		cl = pc_transport_encrypt(&p->cs_send, (const uint8_t *)b,
			chunk, (uint8_t *)p->w + p->wlen + 2);
		if (cl < 0) {
			p->poisoned = 1;
			return errk(p, PERFD_E_TRANSPORT, "transport encrypt failed");
		}
		p->w[p->wlen] = (char)(unsigned char)cl;
		p->w[p->wlen + 1] = (char)(unsigned char)(cl >> 8);
		p->wlen += 2 + (size_t)cl;
		b += chunk;
		n -= chunk;
	}
	p->wstlen = 0;
	return 0;
}

/* 0 = buffer drained, 1 = partial (watch for writability), -1 = failed */
static int wbuf_push(perfd_t *p)
{
	if (p->wstlen && wbuf_seal(p) != 0)   /* one seal a push */
		return -1;
	while (p->woff < p->wlen) {
		ssize_t r = send(p->fd, p->w + p->woff, p->wlen - p->woff, MSG_NOSIGNAL);

		if (r > 0) {
			p->woff += (size_t)r;
			continue;
		}
		if (r < 0 && errno == EINTR)
			continue;
		if (r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
			return 1;
		p->poisoned = 1;
		errk(p, PERFD_E_TRANSPORT, "connection %s (%s)", r == 0 ? "closed" : "failed",
			r == 0 ? "EOF" : strerror(errno));
		return -1;
	}
	p->woff = p->wlen = 0;
	/* all sent, and sealed before that: an enable frame's plaintext goes from both buffers */
	if (p->w_secret) {
		sodium_memzero(p->w, p->wcap);
		if (p->wst)
			sodium_memzero(p->wst, p->wstcap);
		p->w_secret = 0;
	}
	return 0;
}

/* ---- input: socket -> ciphertext -> rbuf ------------------------------- */

/* read whatever the socket has.  1 = bytes arrived, 0 = would block,
 * -1 = closed or failed. */
static int cin_pull(perfd_t *p)
{
	int got = 0;

	for (;;) {
		ssize_t r;

		if (p->cinlen + 65536 > p->cincap) {
			size_t cap = p->cincap ? p->cincap * 2 : 131072;

			while (cap < p->cinlen + 65536)
				cap *= 2;
			{
				void *nb = realloc(p->cin, cap);

				if (!nb) {
					p->poisoned = 1;
					return errk(p, PERFD_E_NOMEM, "out of memory");
				}
				p->cin = nb;
			}
			p->cincap = cap;
		}
		r = read(p->fd, p->cin + p->cinlen, p->cincap - p->cinlen);
		if (r > 0) {
			p->cinlen += (size_t)r;
			got = 1;
			continue;
		}
		if (r < 0 && errno == EINTR)
			continue;
		if (r < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
			return got;
		p->poisoned = 1;
		errk(p, PERFD_E_TRANSPORT, "connection %s", r == 0 ? "closed" : strerror(errno));
		return -1;
	}
}

/* move complete records out of cin into rbuf as plaintext; a record split
 * across reads waits in cin, which is why the blocking fill() cannot serve */
static int cin_drain(perfd_t *p)
{
	if (!p->encrypted) {
		if (!p->cinlen)
			return 0;
		if (rbuf_reserve(p, p->cinlen) != 0)
			return -1;
		memcpy(p->rbuf + p->rlen, p->cin, p->cinlen);
		p->rlen += p->cinlen;
		p->cinlen = 0;
		return 0;
	}
	for (;;) {
		size_t cl;
		int pl;

		if (p->cinlen < 2)
			return 0;
		cl = (size_t)(unsigned char)p->cin[0] |
			((size_t)(unsigned char)p->cin[1] << 8);
		if (cl < PC_NOISE_TAGLEN || cl > PC_NOISE_MAXMSG) {
			p->poisoned = 1;
			return errk(p, PERFD_E_PROTOCOL, "bad transport record");
		}
		if (p->cinlen < 2 + cl)
			return 0;
		if (rbuf_reserve(p, cl) != 0)
			return -1;
		pl = pc_transport_decrypt(&p->cs_recv,
			(const uint8_t *)p->cin + 2, cl,
			(uint8_t *)p->rbuf + p->rlen);
		if (pl < 0) {
			p->poisoned = 1;
			return errk(p, PERFD_E_TRANSPORT, "transport decrypt failed");
		}
		p->rlen += (size_t)pl;
		memmove(p->cin, p->cin + 2 + cl, p->cinlen - 2 - cl);
		p->cinlen -= 2 + cl;
	}
}

/* the fleet is learned through the handle's own pipeline (learn_members() blocks); route_ok
 * stays 0 until this lands.  Standbys are not opened: the caller would never poll them. */
static void members_learned(char *result, size_t len, const char *errmsg,
		void *ctx)
{
	perfd_t *p = ctx;

	p->learning = 0;
	if (!errmsg && result)         /* the raw reply tree: never rendered */
		parse_members(p, (const unsigned char *)result, len);
	free(result);                  /* the async contract: callee owns it */
}

static int learn_members_async(perfd_t *p)
{
	if (p->is_child || p->learning ||
	    (p->learned_async && now_ms_lib() < p->async_learn_ms))
		return 0;
	if (!p->route_want)            /* nobody asked to route */
		return 0;
	p->learning = 1;
	p->learned_async = 1;          /* a failure is not fatal; again at refresh_ms */
	p->async_learn_ms = now_ms_lib() + (p->refresh_ms > 0 ? p->refresh_ms : 30000);
	if (submit_tree(p, "members", NULL, 0, members_learned, p, 0) != 0) {
		p->learning = 0;
		return -1;
	}
	return 0;
}

/* ---- id -> callback ---------------------------------------------------- */

static int call_add(perfd_t *p, unsigned long long id, perfd_reply_cb cb,
		void *ctx, int render)
{
	if (p->ncalls == p->callcap) {
		int cap = p->callcap ? p->callcap * 2 : 64;
		struct pd_call *n = realloc(p->calls, (size_t)cap * sizeof *n);

		if (!n) {
			p->poisoned = 1;
			return errk(p, PERFD_E_NOMEM, "out of memory");
		}
		p->calls = n;
		p->callcap = cap;
	}
	p->calls[p->ncalls].id = id;
	p->calls[p->ncalls].cb = cb;
	p->calls[p->ncalls].ctx = ctx;
	p->calls[p->ncalls].render = render;
	p->ncalls++;
	return 0;
}

/* the outermost library call that ran callbacks frees a handle perfd_free was called on meanwhile */
static int disp_leave(perfd_t *p, int rc)
{
	if (--p->disp == 0 && p->free_req)
		free_now(p);
	return rc;
}

/* arrival order, not request order: a slow KEYS must not hold up the gets behind it.
 * A perfd_submit() caller (render) gets the reply tree as NUL-terminated JSON. */
static void call_fire(perfd_t *p, unsigned long long id, char *result,
		size_t rlen, const char *errmsg)
{
	int i;

	for (i = 0; i < p->ncalls; i++)
		if (p->calls[i].id == id) {
			perfd_reply_cb cb = p->calls[i].cb;
			void *ctx = p->calls[i].ctx;
			int render = p->calls[i].render;

			p->calls[i] = p->calls[--p->ncalls];
			p->fire_id = id;
			if (!cb) {
				free(result);
				return;
			}
			if (render && result) {
				char *js = tree_to_json(p, (unsigned char *)result,
					rlen, &rlen);

				free(result);
				if (!js) {
					cb(NULL, 0, p->err, ctx);
					return;
				}
				result = js;
			}
			cb(result, rlen, errmsg, ctx);
			return;
		}
	free(result);              /* a reply nobody is waiting for */
}

/* the connection died: tell every caller still waiting, so a consumer
 * never silently loses a request it issued */
static void call_fail_all(perfd_t *p, const char *why)
{
	while (p->ncalls && !p->free_req) {
		struct pd_call c = p->calls[--p->ncalls];

		p->fire_id = c.id;
		if (c.cb)
			c.cb(NULL, 0, why, c.ctx);
	}
}

/* ---- handshake, driven by readiness ------------------------------------ */

static int hs_build_msg1(perfd_t *p)
{
	uint8_t psk[PC_NOISE_KEYLEN], prologue[1] = { PC_PRIN_CLIENT };
	uint8_t ver[2] = { PC_CLIENT_VER, PC_HS_PLAIN }, msg[3 + PERFD_HS_MAX];
	size_t mlen = 0;

	if (psk_for(p->sec[p->hs_sec], psk) != 0)
		return errk(p, PERFD_E_NOMEM, "key derivation failed");
	pc_hs_init_initiator(&p->hs, prologue, 1);
	if (pc_hs_write_msg1(&p->hs, psk, ver, p->want_enc ? 1 : 2, msg + 3, &mlen) != 0) {
		sodium_memzero(psk, sizeof psk);
		sodium_memzero(&p->hs, sizeof p->hs);
		return errk(p, PERFD_E_NOMEM, "handshake build failed");
	}
	sodium_memzero(psk, sizeof psk);
	msg[0] = (uint8_t)(1 + mlen);
	msg[1] = (uint8_t)((1 + mlen) >> 8);
	msg[2] = PC_PRIN_CLIENT;
	if (wbuf_room(p, 3 + mlen) != 0)
		return -1;
	memcpy(p->w + p->wlen, msg, 3 + mlen);
	p->wlen += 3 + mlen;
	p->hs_stage = PD_HS_SEND;
	return 0;
}

/* consume msg2 if it has all arrived.  1 = established, 0 = need more,
 * -1 = failed. */
static int hs_take_msg2(perfd_t *p)
{
	uint8_t m2[PERFD_HS_MAX], pay[PERFD_HS_MAX];
	uint8_t rec[2 + PC_HS_SWITCH_LEN + PC_NOISE_TAGLEN];
	size_t cl, plen = 0;
	int rl, hr;

	if (p->cinlen < 2)
		return 0;
	if (p->cin[0] == '-' && p->cin[1] == 'E') {
		char why[128];

		if (!memchr(p->cin, '\n', p->cinlen) && p->cinlen < sizeof why)
			return 0;              /* the rest of the line, or the close */
		if (hs_refusal((const uint8_t *)p->cin, p->cinlen, why, sizeof why)) {
			p->poisoned = 1;
			return errk(p, PERFD_E_REFUSED, "refused by the node: %s", why);
		}
	}
	cl = (size_t)(unsigned char)p->cin[0] |
		((size_t)(unsigned char)p->cin[1] << 8);
	if (cl == 0 || cl > sizeof m2) {
		p->poisoned = 1;
		return errk(p, PERFD_E_PROTOCOL, "bad handshake frame");
	}
	if (p->cinlen < 2 + cl)
		return 0;
	memcpy(m2, p->cin + 2, cl);
	memmove(p->cin, p->cin + 2 + cl, p->cinlen - 2 - cl);
	p->cinlen -= 2 + cl;
	hr = pc_hs_read_msg2(&p->hs, m2, cl, pay, &plen, &p->cs_send, &p->cs_recv);
	/* the handshake state (ephemeral key, chaining key) is done with either way: the handle
	 * lives on for the connection's life and must not carry it */
	sodium_memzero(&p->hs, sizeof p->hs);
	if (hr != 0) {
		p->poisoned = 1;
		return errk(p, PERFD_E_AUTH, "handshake failed (wrong secret?)");
	}
	p->encrypted = 1;
	/* plaintext granted - the switch record leads the first push */
	if (!p->want_enc && plen >= 2 && pay[1] == PC_HS_PLAIN) {
		if ((rl = plain_switch_rec(p, rec)) < 0 || wbuf_room(p, (size_t)rl) != 0) {
			p->poisoned = 1;
			return errk(p, PERFD_E_AUTH, "handshake: the switch record failed");
		}
		memcpy(p->w + p->wlen, rec, (size_t)rl);
		p->wlen += (size_t)rl;
	}
	p->hs_stage = PD_HS_DONE;
	p->st = PERFD_ST_READY;
	learn_members_async(p);        /* async fleet discovery; see above */
	return 1;
}

/* ---- public ------------------------------------------------------------ */

int perfd_fd(const perfd_t *p)
{
	return p ? p->fd : -1;
}

int perfd_state(const perfd_t *p)
{
	if (!p)
		return PERFD_ST_FAILED;
	return p->poisoned ? PERFD_ST_FAILED : p->st;
}

int perfd_events(const perfd_t *p)
{
	int ev = PERFD_EV_READ;

	if (!p || p->fd < 0)
		return 0;
	/* the TCP connect completes as writability, as does a partial write:
	 * not constant, re-read after every entry point */
	if (p->hs_stage == PD_HS_TCP || p->woff < p->wlen || p->wstlen)
		ev |= PERFD_EV_WRITE;
	return ev;
}

int perfd_secret_index(const perfd_t *p)
{
	return p && p->nsec ? p->hs_sec : -1;
}

int perfd_inflight(const perfd_t *p)
{
	return p ? p->ncalls : 0;
}

perfd_t *perfd_connect_async(const char *host, int port,
		const perfd_opts *opts)
{
	perfd_opts oc;
	perfd_t *p = pd_alloc(opts_norm(opts, &oc));
	struct addrinfo hints, *res, *ai;
	char ps[16];
	int one = 1, fl;

	if (!p)
		return NULL;
	p->async = 1;
	p->st = PERFD_ST_CONNECTING;
	p->hs_stage = PD_HS_TCP;
	p->hs_sec = 0;
	snprintf(p->ahost, sizeof p->ahost, "%s", host ? host : "");
	p->aport = port;

	memset(&hints, 0, sizeof hints);
	hints.ai_family = pc_resolve_family();     /* no AAAA without IPv6 */
	hints.ai_socktype = SOCK_STREAM;
	snprintf(ps, sizeof ps, "%d", port);
	if (getaddrinfo(host, ps, &hints, &res) != 0) {
		errk(NULL, PERFD_E_TRANSPORT, "cannot resolve %s", host ? host : "(null)");
		perfd_free(p);
		return NULL;
	}
	for (ai = res; ai; ai = ai->ai_next) {
		p->fd = pd_socket(ai->ai_family, ai->ai_socktype);
		if (p->fd < 0)
			continue;
		fl = fcntl(p->fd, F_GETFL, 0);
		fcntl(p->fd, F_SETFL, (fl < 0 ? 0 : fl) | O_NONBLOCK);
		setsockopt(p->fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof one);
		sock_keepalive(p->fd, p->keepalive_s);
		if (connect(p->fd, ai->ai_addr, ai->ai_addrlen) == 0 ||
		        errno == EINPROGRESS)
			break;
		close(p->fd);
		p->fd = -1;
	}
	freeaddrinfo(res);
	if (p->fd < 0) {
		errk(NULL, PERFD_E_TRANSPORT, "cannot connect: %s", strerror(errno));
		perfd_free(p);
		return NULL;
	}
	return p;
}

/* hand the frame just built in p->q (id = p->next_id) to the async write
 * buffer, correlated by callback; the blocking collector's FIFO is untouched */
static int submit_framed(perfd_t *p, perfd_reply_cb cb, void *ctx,
		int render)
{
	if (call_add(p, p->next_id, cb, ctx, render) != 0) {
		p->qlen = 0;
		q_wipe(p);
		return -1;
	}
	/* an enable frame moves on to the write buffers, wiped there once they drain */
	p->w_secret |= p->q_secret;
	if (wbuf_put(p, p->q, p->qlen) != 0) {
		p->qlen = 0;
		q_wipe(p);
		p->ncalls--;           /* the -1 reports this one */
		return -1;
	}
	p->qlen = 0;
	q_wipe(p);
	if (!p->eager_push)
		return 0;              /* batched; goes out on write-readiness */
	if (wbuf_push(p) < 0) {
		p->ncalls--;
		p->st = PERFD_ST_FAILED;
		p->disp++;
		call_fail_all(p, p->err);
		return disp_leave(p, -1);
	}
	return 0;
}

static int submit_ok(perfd_t *p)
{
	if (!p->async)
		return errk(p, PERFD_E_STATE, "not an async handle");
	if (pd_forked(p))
		return -1;
	if (p->poisoned)
		return errk(p, PERFD_E_TRANSPORT, "connection poisoned");
	if (p->st != PERFD_ST_READY)
		return errk(p, PERFD_E_STATE, "connection not ready");
	return 0;
}

/* a CMD submit with the parameters already a tree; @render = the
 * callback wants JSON text (the public perfd_submit), 0 = the tree */
static int submit_tree(perfd_t *p, const char *method,
		const unsigned char *tree, size_t tlen, perfd_reply_cb cb,
		void *ctx, int render)
{
	if (submit_ok(p) != 0)
		return -1;
	if (enqueue_cmd(p, method, tree, tlen) != 0)
		return -1;
	return submit_framed(p, cb, ctx, render);
}

int perfd_submit(perfd_t *p, const char *method, const char *params_json,
		perfd_reply_cb cb, void *ctx)
{
	struct pc_tw w;
	int rc;

	if (submit_ok(p) != 0)
		return -1;
	if (json_to_tree(p, params_json, &w) != 0)
		return -1;
	rc = submit_tree(p, method, w.b, w.n, cb, ctx, 1);
	if (w.b && method && !strcmp(method, "enable"))
		sodium_memzero(w.b, w.n);      /* the params tree holds the secret */
	pc_tw_free(&w);
	return rc;
}

/* S536: a key only marked members can answer (see unav_refused) is refused at the submit, nothing
 * queued and no callback; the pushes that end a mark are the caller's to read (perfd_read_ready) */
static int unav_submit_refused(perfd_t *p, const char *col, const char *key)
{
	const struct pd_member *m;
	int node;

	if (!unav_any(p) || unav_holder(p, col, key, &node) != -2 || !(m = member_of(p, node)))
		return 0;
	return unav_fail(p, p, m);
}

int perfd_submit_kv(perfd_t *p, int verb, const char *col, const char *key,
		const void *val, size_t vlen, long long by, long long ttl,
		perfd_reply_cb cb, void *ctx)
{
	if (submit_ok(p) != 0 || unav_submit_refused(p, col, key) != 0)
		return -1;
	if (enqueue_bin(p, verb, col, key, val, vlen, by, ttl) != 0)
		return -1;
	return submit_framed(p, cb, ctx, 0);
}

/* NOT perfd_flush, which is the SYNC path's (p->q, send_bytes); this
 * pushes the async write buffer */
static int perfd_push_in(perfd_t *p)
{
	if (!p->async)
		return errk(p, PERFD_E_STATE, "not an async handle");
	if (p->poisoned) {
		p->st = PERFD_ST_FAILED;
		call_fail_all(p, p->err);
		return -1;
	}
	if (p->woff >= p->wlen && !p->wstlen)
		return 0;                      /* nothing queued */
	if (wbuf_push(p) < 0) {
		call_fail_all(p, p->err);
		p->st = PERFD_ST_FAILED;
		return -1;
	}
	return 0;
}

static int perfd_write_ready_in(perfd_t *p)
{
	if (!p->async)
		return errk(p, PERFD_E_STATE, "not an async handle");
	if (p->poisoned) {
		p->st = PERFD_ST_FAILED;
		call_fail_all(p, p->err);
		return -1;
	}
	if (p->hs_stage == PD_HS_TCP) {
		int se = 0;
		socklen_t sl = sizeof se;

		if (getsockopt(p->fd, SOL_SOCKET, SO_ERROR, &se, &sl) != 0 ||
		        se != 0) {
			p->poisoned = 1;
			p->st = PERFD_ST_FAILED;
			errk(p, PERFD_E_TRANSPORT, "connect failed: %s", strerror(se ? se : errno));
			call_fail_all(p, p->err);
			return -1;
		}
		if (!p->nsec) {                /* plaintext: nothing to do */
			p->hs_stage = PD_HS_DONE;
			p->st = PERFD_ST_READY;
			learn_members_async(p);
			return 0;
		}
		if (hs_build_msg1(p) != 0) {
			p->poisoned = 1;
			p->st = PERFD_ST_FAILED;
			return -1;
		}
	}
	if (wbuf_push(p) < 0) {
		p->st = PERFD_ST_FAILED;
		call_fail_all(p, p->err);
		return -1;
	}
	if (p->hs_stage == PD_HS_SEND && p->woff == p->wlen)
		p->hs_stage = PD_HS_WAIT;
	return 0;
}

static int perfd_read_ready_in(perfd_t *p)
{
	int rc;

	if (!p->async)
		return errk(p, PERFD_E_STATE, "not an async handle");
	if (p->poisoned) {
		p->st = PERFD_ST_FAILED;
		call_fail_all(p, p->err);
		return -1;
	}
	if (cin_pull(p) < 0) {
		/* a node drops a msg1 its secrets cannot open, as the blocking dial reads it too */
		char why[128];

		if (p->hs_stage == PD_HS_WAIT && p->err_kind == PERFD_E_TRANSPORT &&
		    hs_refusal((const uint8_t *)p->cin, p->cinlen, why, sizeof why))
			errk(p, PERFD_E_REFUSED, "refused by the node: %s", why);
		else if (p->hs_stage == PD_HS_WAIT && p->err_kind == PERFD_E_TRANSPORT)
			errk(p, PERFD_E_AUTH, "handshake refused with secrets[%d] (wrong or retired?) - "
				"dial again from the next", p->hs_sec);
		p->st = PERFD_ST_FAILED;
		call_fail_all(p, p->err);
		return -1;
	}
	if (p->hs_stage == PD_HS_WAIT) {
		rc = hs_take_msg2(p);
		if (rc < 0) {
			p->st = PERFD_ST_FAILED;
			call_fail_all(p, p->err);
			return -1;
		}
		if (rc == 0)
			return 0;              /* msg2 still incomplete */
	}
	if (p->hs_stage != PD_HS_DONE)
		return 0;
	if (cin_drain(p) != 0) {
		if (p->free_req)
			return 0;
		p->st = PERFD_ST_FAILED;
		call_fail_all(p, p->err);
		return -1;
	}
	for (;;) {
		unsigned long long got;
		char *result, ebuf[256];
		size_t rlen;

		rc = take_msg(p, &got, &result, &rlen, ebuf, sizeof ebuf);
		if (rc == 0)
			break;
		if (rc == 2)
			continue;
		if (rc < 0) {
			p->st = PERFD_ST_FAILED;
			call_fail_all(p, p->err);
			return -1;
		}
		/* S536: a reply naming a silent owner marks it on this handle, as on a blocking one */
		if (!result && server_kind(ebuf) == PERFD_E_UNAVAILABLE)
			unav_mark(p, unav_node(ebuf));
		/* call_fire owns and frees its reply; result points into rbuf */
		if (result && !(result = dup_reply(p, result, rlen))) {
			p->poisoned = 1;       /* this reply is lost to its callback */
			p->st = PERFD_ST_FAILED;
			call_fail_all(p, p->err);
			return -1;
		}
		call_fire(p, got, result, rlen, result ? NULL : ebuf);
		if (p->free_req)
			return 0;
	}
	learn_members_async(p);        /* due at refresh_ms, or now after a push counted another fleet */
	return 0;
}

/* a forked child's readiness call touches neither the parent's socket nor its callbacks */
int perfd_push(perfd_t *p)
{
	if (pd_forked(p))
		return -1;
	p->disp++;
	return disp_leave(p, perfd_push_in(p));
}

int perfd_write_ready(perfd_t *p)
{
	if (pd_forked(p))
		return -1;
	p->disp++;
	return disp_leave(p, perfd_write_ready_in(p));
}

int perfd_read_ready(perfd_t *p)
{
	if (pd_forked(p))
		return -1;
	p->disp++;
	return disp_leave(p, perfd_read_ready_in(p));
}

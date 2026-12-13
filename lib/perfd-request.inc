/* SPDX-License-Identifier: MIT
 * Copyright (c) 2026 Yury Kirsanov
 * Part of libperfd - see lib/LICENSE.  This file must stay
 * free of src/core includes; tools/sync-libperfd.sh exports
 * exactly the MIT set to consumers. */
/* perfd-request.inc - part of perfd.c, #included in order (one translation unit, never compiled
 * alone): the JSON edge (params text <-> trees) and the request encoders. */
/* ---- the JSON edge ----------------------------------------------------- */

/* params JSON text -> a request tree in a heap writer the caller frees; NULL/empty = none.
 * A value under a DOC_KEYS key is kept as its JSON text in one bulk. */
static int json_to_tree(perfd_t *p, const char *json, struct pc_tw *w)
{
	const char *why = "malformed";

	pc_tw_init(w, NULL, 0);
	if (!json || !*json)
		return 0;
	if (pc_tree_from_json(json, strlen(json), w, DOC_KEYS, &why) != 0 ||
	        pc_tw_done(w) != 0) {
		pc_tw_free(w);
		return errk(p, PERFD_E_ARG, "bad params JSON: %s", why);
	}
	return 0;
}

/* a reply tree -> malloc'd NUL-terminated JSON (*lenout without the NUL).  Non-UTF-8 bytes
 * render as U+FFFD, lossy by design; a byte-exact caller takes the tree form. */
static char *tree_to_json(perfd_t *p, const unsigned char *tree, size_t n,
		size_t *lenout)
{
	struct pc_jw w;
	char *buf = malloc(32 + 6 * n), *fit;

	if (!buf) {
		errk(p, PERFD_E_NOMEM, "out of memory");
		return NULL;
	}
	pc_jw_init(&w, buf, 32 + 6 * n);
	if (pc_tree_json(&w, tree, n) != n || w.overflow) {
		free(buf);
		errk(p, PERFD_E_PROTOCOL, "bad reply");
		return NULL;
	}
	buf[w.len] = 0;
	if (lenout)
		*lenout = w.len;
	/* the bound above is six times the tree: give the slack back */
	fit = realloc(buf, w.len + 1);
	return fit ? fit : buf;
}

/* give the node array back to the handle for the next parse (pc_tv_parse
 * keeps and grows it) - in place of pc_tv_free */
static void tv_put(perfd_t *p, struct pc_tv *v)
{
	if ((size_t)v->cap * sizeof *v->n > PERFD_KEEP_BUF) {
		if (v->n != p->tvn)            /* one large reply's array is not kept */
			free(v->n);
	} else if (!p->tvn || p->tvcap < v->cap) {
		free(p->tvn);
		p->tvn = v->n;
		p->tvcap = v->cap;
	} else if (v->n != p->tvn) {
		free(v->n);
	}
	v->n = NULL;
	v->nn = v->cap = 0;
}

/* a reply tree indexed for reading; -1 with p->err when it is not a map */
static int tv_root(perfd_t *p, struct pc_tv *v, const unsigned char *tree,
		size_t n, const char *what)
{
	memset(v, 0, sizeof *v);
	/* parse into the handle's node array; tv_put returns it */
	v->n = p->tvn;
	v->cap = p->tvcap;
	p->tvn = NULL;
	p->tvcap = 0;
	if (pc_tv_parse(v, tree, n) != 0 || v->n[0].type != 'm') {
		tv_put(p, v);
		return errk(p, PERFD_E_PROTOCOL, "bad %s reply", what);
	}
	return 0;
}

/* node @k, a bulk, copied into a malloc'd buffer with a NUL after it (the
 * length is authoritative; the terminator is a courtesy to C callers) */
static int tv_bulk_dup(const struct pc_tv *v, int k, void **out, size_t *len)
{
	char *b;

	if (k < 0 || k >= v->nn || v->n[k].type != 'b')
		return -1;
	b = malloc((size_t)v->n[k].len + 1);
	if (!b)
		return -1;
	memcpy(b, v->n[k].p, v->n[k].len);
	b[v->n[k].len] = 0;
	*out = b;
	*len = v->n[k].len;
	return 0;
}

/* ---- request building -------------------------------------------------- */

static int push_id(perfd_t *p, unsigned long long id)
{
	/* the collected head goes before the array grows: a pipeline kept one deep never runs
	 * empty, and would otherwise keep every id of the connection's life */
	if (p->nids == p->idcap && p->idhead > 0) {
		memmove(p->ids, p->ids + p->idhead, sizeof *p->ids * (size_t)(p->nids - p->idhead));
		p->nids -= p->idhead;
		p->idhead = 0;
	}
	if (p->nids == p->idcap) {
		int nc = p->idcap ? p->idcap * 2 : 64;
		unsigned long long *ni = realloc(p->ids,
			sizeof *ni * (size_t)nc);

		if (!ni)
			return errk(p, PERFD_E_NOMEM, "out of memory");
		p->ids = ni;
		p->idcap = nc;
	}
	p->ids[p->nids++] = id;
	return 0;
}

/* the queue's bytes stay after they are sent: one that held an enable frame is wiped, all of it */
static void q_wipe(perfd_t *p)
{
	if (p->q_secret && p->q)
		sodium_memzero(p->q, p->qcap);
	p->q_secret = 0;
}

/* realloc for a buffer that may hold an enable frame (@secret): a block that moved would go back to
 * the allocator with the secret in it, so the copy is made here and the old block wiped */
static void *grow_wiped(void *b, size_t used, size_t oldcap, size_t cap, int secret)
{
	void *nb;

	if (!secret)
		return realloc(b, cap);
	nb = malloc(cap);
	if (nb && b) {
		memcpy(nb, b, used);
		sodium_memzero(b, oldcap);
		free(b);
	}
	return nb;
}

/* room for @need more bytes in the request queue; nothing was framed or sent yet, so a failure is
 * NOMEM with the link still usable (and the capacity left as it was) */
static int queue_room(perfd_t *p, size_t need)
{
	size_t cap = p->qcap;
	void *nb;

	if (p->qlen + need <= cap)
		return 0;
	while (cap < p->qlen + need)
		cap = cap ? cap * 2 : 65536;
	nb = grow_wiped(p->q, p->qlen, p->qcap, cap, p->q_secret);
	if (!nb)
		return errk(p, PERFD_E_NOMEM, "out of memory");
	p->q = nb;
	p->qcap = cap;
	return 0;
}

/* frame + queue one CMD request: [BV_CMD][mlen u8][method] then
 * the parameters as ONE tree item (@tree, @tlen bytes), or none. */
static int enqueue_cmd(perfd_t *p, const char *method,
		const unsigned char *tree, size_t tlen)
{
	size_t mlen = method ? strlen(method) : 0, plen, need;
	unsigned char *at;

	if (pd_forked(p))
		return -1;
	if (p->poisoned)
		return errk(p, PERFD_E_TRANSPORT, "connection poisoned");
	if (!mlen || mlen > 255)
		return errk(p, PERFD_E_ARG, "bad method name");
	plen = 2 + mlen + tlen;
	if (plen > (1u << 20))
		return errk(p, PERFD_E_ARG, "request too large");
	need = BIN_HDR + plen;
	if (queue_room(p, need) != 0)
		return -1;
	at = (unsigned char *)p->q + p->qlen;
	at[0] = BIN_MAGIC;
	at[1] = BIN_VER;
	at[2] = BIN_REQ;
	at[3] = 0;
	wle32(at + 4, (unsigned int)plen);
	wle64(at + 8, ++p->next_id);
	at += BIN_HDR;
	*at++ = BV_CMD;
	*at++ = (unsigned char)mlen;
	memcpy(at, method, mlen);
	if (tlen)
		memcpy(at + mlen, tree, tlen);
	/* the enable secret is in the queue now: wiped once the frame is sent or dropped */
	if (mlen == 6 && !memcmp(method, "enable", 6))
		p->q_secret = 1;
	/* the in-order FIFO is the blocking collector's; an async handle correlates by callback
	 * and would otherwise grow this array for the life of the connection */
	if (!p->async && push_id(p, p->next_id) != 0)
		return -1;
	p->qlen += need;
	return 0;
}

/* frame + queue one binary data-verb request (layouts: src/proto.h).
 * @val doubles as the ping echo payload. */
static int enqueue_bin(perfd_t *p, int verb, const char *col,
		const char *key, const void *val, size_t vlen,
		long long by, long long ttl)
{
	size_t cn = col ? strlen(col) : 0, kn = key ? strlen(key) : 0;
	size_t fixed = 0, plen, need;
	unsigned char *at;

	if (pd_forked(p))
		return -1;
	if (p->poisoned)
		return errk(p, PERFD_E_TRANSPORT, "connection poisoned");
	if (verb != BV_PING) {
		if (!cn || cn > 255)
			return errk(p, PERFD_E_ARG, "bad collection name");
		if (!kn || kn > KEY_MAX)
			return errk(p, PERFD_E_ARG, "bad key");
		fixed = 3;
		if (verb == BV_EXPIRE || verb == BV_SET || verb == BV_SETNX ||
		        verb == BV_SETXX)
			fixed += 8;
		else if (verb == BV_ADD || verb == BV_SUB || verb == BV_RLHIT)
			fixed += 16;
	}
	/* the daemon drops a link whose frame is over PC_MAX_REQ; and the length is 32 bits */
	if (vlen > (1u << 20) || (plen = 1 + fixed + cn + kn + vlen) > (1u << 20))
		return errk(p, PERFD_E_ARG, "request too large");
	need = BIN_HDR + plen;
	if (queue_room(p, need) != 0)
		return -1;
	at = (unsigned char *)p->q + p->qlen;
	at[0] = BIN_MAGIC;
	at[1] = BIN_VER;
	at[2] = BIN_REQ;
	at[3] = p->want_hh ? BIN_F_HINT : 0;
	wle32(at + 4, (unsigned int)plen);
	wle64(at + 8, ++p->next_id);
	at += BIN_HDR;
	*at++ = (unsigned char)verb;
	if (verb != BV_PING) {
		*at++ = (unsigned char)cn;
		wle16(at, (unsigned int)kn);
		at += 2;
		if (verb == BV_EXPIRE || verb == BV_SET || verb == BV_SETNX ||
		        verb == BV_SETXX) {
			wle64(at, (unsigned long long)ttl);
			at += 8;
		} else if (verb == BV_ADD || verb == BV_SUB ||
		        verb == BV_RLHIT) {
			wle64(at, (unsigned long long)by);
			at += 8;
			wle64(at, (unsigned long long)ttl);
			at += 8;
		}
		memcpy(at, col, cn);
		at += cn;
		memcpy(at, key, kn);
		at += kn;
	}
	if (vlen)
		memcpy(at, val, vlen);
	if (!p->async && push_id(p, p->next_id) != 0)   /* as enqueue_cmd */
		return -1;
	p->qlen += need;
	return 0;
}


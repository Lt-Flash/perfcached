/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* connnotify.c - moved out of proto.c: pub/sub pushes and NOTIFY frames onto a worker's own
 * connections, staged per turn, and the handshakes a turn put off.  Worker thread only. */
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>

#include "obs.h"
#include "proto.h"
#include "protoint.h"
#include "protostate.h"
#include "pubsub.h"
#include "tls.h"
#include "udppush.h"
#include "connnotify.h"

/* ---- notifications ----------------------------------------------------- */

/* a pub/sub frame goes onto a connection THIS thread owns, appended and flushed on the
 * owner's turn; a refused append is the output cap, and the engine kills the connection */
static int push_flush(struct pc_conn *c);   /* with pc_conn_notify */
static int push_stage(struct pc_conn *c);   /* staged per worker turn */

int pc_conn_pubsub_push(void *conn, const char *pat, size_t plen,
		const char *chan, size_t clen, const char *data, size_t dlen,
		const char *resp_frame, size_t flen, struct pc_ps_note *note)
{
	struct pc_conn *c = conn;
	int rc;

	if (c->encrypted && !c->established)
		return PC_PS_PUSH_NOMEM;           /* not yet a channel: skip */
	if (c->dialect == PC_D_RESP) {
		rc = out_append(c, resp_frame, flen);
		return rc < 0 ? rc : push_stage(c);
	}
	/* a confirmed UDP stream takes what fits a datagram.  A send the
	 * socket refused is a gap the client counts, not a reason for TCP */
	if (c->udp && c->udp->st.active &&
	    udp_push(c->udp, pat, plen, chan, clen, data, dlen) <= 0)
		return 0;
	if (c->dialect != PC_D_BIN)
		return 0;                      /* still sniffing: nothing to frame it in yet */
	/* a native subscriber gets a NOTIFY tree {method: "message"|"pmessage", params: {pattern?,
	 * channel, payload}}, built once into the caller's note for every native subscriber */
	if (!note->state) {
		size_t cap = 128 + plen + clen + dlen;   /* the tags are ~100 */
		struct pc_tw w;

		note->state = -1;
		note->buf = malloc(cap);
		if (!note->buf)
			return PC_PS_PUSH_NOMEM;
		pc_tw_init(&w, (unsigned char *)note->buf, cap);
		pc_tw_map(&w);
		pc_tw_key(&w, "method");
		pc_tw_str(&w, pat ? "pmessage" : "message");
		pc_tw_key(&w, "params");
		pc_tw_map(&w);
		if (pat) {
			pc_tw_key(&w, "pattern");
			pc_tw_bulk(&w, pat, plen);
		}
		pc_tw_key(&w, "channel");
		pc_tw_bulk(&w, chan, clen);
		pc_tw_key(&w, "payload");
		pc_tw_bulk(&w, data, dlen);
		pc_tw_end(&w);
		pc_tw_end(&w);
		if (pc_tw_done(&w) != 0)
			return PC_PS_PUSH_NOMEM;       /* state stays -1: every one skips */
		note->len = w.n;
		note->state = 1;
	}
	if (note->state < 0)
		return PC_PS_PUSH_NOMEM;
	return pc_conn_notify(c, note->buf, note->len);
}

/* the row's subscription count, kept by the engine's bookkeeping */
void pc_conn_subs_note(void *conn, int n)
{
	struct pc_conn *c = conn;

	c->ps_used = 1;
	pc_obs_conn_subs(c->obs, n);
}

/* a push was staged: send what the socket takes; a failure at the output cap is the slow
 * consumer, otherwise a broken socket (closed and counted differently) */
static int push_flush(struct pc_conn *c)
{
	if (conn_flush(c) == 0)
		return 0;
	return c->out_failed == 1 ||
		c->out_len + (c->wire_len - c->wire_off) >= PC_MAX_OUTQ
		? PC_PS_PUSH_SLOW : PC_PS_PUSH_BROKEN;
}

/* staged pushes, written once per worker turn (pc_conn_flush_pushes); past PUSH_FLUSH_AT, or
 * off a worker (nothing there would flush), a push writes at once */
#define PUSH_FLUSH_AT (64u << 10)
static __thread struct pc_conn *push_dirty;
static __thread int push_batching;

static int push_stage(struct pc_conn *c)
{
	if (!push_batching || c->out_len >= PUSH_FLUSH_AT)
		return push_flush(c);
	if (!c->push_staged) {
		c->push_staged = 1;
		c->push_next = push_dirty;
		push_dirty = c;
	}
	return 0;
}

void push_unstage(struct pc_conn *c)
{
	struct pc_conn **pp;

	if (!c->push_staged)
		return;
	for (pp = &push_dirty; *pp; pp = &(*pp)->push_next)
		if (*pp == c) {
			*pp = c->push_next;
			break;
		}
	c->push_staged = 0;
	c->push_next = NULL;
}

void pc_conn_push_batching(void)
{
	push_batching = 1;
}

void pc_conn_flush_pushes(void)
{
	struct pc_conn *c;
	int rc;

	while ((c = push_dirty) != NULL) {
		push_dirty = c->push_next;
		c->push_next = NULL;
		c->push_staged = 0;
		if (c->ps_killed)
			continue;                  /* closing: the loop tears it down */
		rc = push_flush(c);
		if (rc != 0)
			pc_pubsub_push_failed(c, rc);
	}
}

int pc_conn_notify(struct pc_conn *c, const char *payload, size_t n)
{
	char hdr[PC_BIN_HDR];
	size_t at;
	int rc;

	if (c->encrypted && !c->established)
		return PC_PS_PUSH_NOMEM;           /* not yet a channel: skip */
	if (c->dialect != PC_D_BIN)
		return PC_PS_PUSH_NOMEM;       /* nothing to frame it in: skip */
	hdr[0] = (char)PC_BIN_MAGIC;
	hdr[1] = PC_BIN_VER;
	hdr[2] = PC_BIN_NOTIFY;
	hdr[3] = 0;
	put32(hdr + 4, (uint32_t)n);
	put64(hdr + 8, 0);
	at = c->out_len;
	rc = out_append(c, hdr, sizeof hdr);
	if (rc == 0)
		rc = out_append(c, payload, n);
	if (rc < 0) {
		c->out_len = at;               /* never a header alone */
		return rc;                     /* SLOW at the cap, NOMEM */
	}
	return push_stage(c);
}

void pc_conn_notify_all(struct pc_conn *list, const char *payload, size_t n)
{
	struct pc_conn *c;

	for (c = list; c; c = c->next) {
		if (c->resp_only || c->http_only)
			continue;
		if (c->dialect != PC_D_BIN)
			continue;                  /* RESP or still sniffing */
		pc_conn_notify(c, payload, n);
	}
}

/* connections whose handshake a turn put off, oldest first.  Parked, they ask epoll for
 * nothing, so none stands in the ready list ahead of an established client's request */
static __thread struct pc_conn *hs_head, *hs_tail;
static __thread int hs_parked_here;

void hs_unlink(struct pc_conn *c)
{
	if (!c->hs_parked)
		return;
	if (c->hs_prev)
		c->hs_prev->hs_next = c->hs_next;
	else
		hs_head = c->hs_next;
	if (c->hs_next)
		c->hs_next->hs_prev = c->hs_prev;
	else
		hs_tail = c->hs_prev;
	c->hs_next = c->hs_prev = NULL;
	c->hs_parked = 0;
	hs_parked_here--;
}

static unsigned long long hs_deferred_all;

void pc_conn_hs_park(struct pc_conn *c)
{
	struct epoll_event ev;

	if (c->hs_parked || c->dead)
		return;
	c->hs_parked = 1;
	if (c->ep >= 0) {
		/* its bytes wait in the socket; staged output still goes */
		ev.events = conn_ev_in(c) | (c->want_write ? EPOLLOUT : 0);
		ev.data.ptr = c;
		epoll_ctl(c->ep, EPOLL_CTL_MOD, c->fd, &ev);
	}
	c->hs_next = NULL;
	c->hs_prev = hs_tail;
	if (hs_tail)
		hs_tail->hs_next = c;
	else
		hs_head = c;
	hs_tail = c;
	hs_parked_here++;
	if (c->ep < 0)                     /* io_uring: its receive is cancelled; */
		ur_events(c);              /* what came is held in raw */
}

int pc_conn_hs_run(int budget)
{
	struct epoll_event ev;
	struct pc_conn *c;
	int n = 0;

	while (n < budget && (c = hs_head) != NULL) {
		hs_unlink(c);
		if (c->ep < 0) {               /* io_uring: its bytes are held here */
			ur_events(c);
			ur_serve(c, NULL, 0);
			n++;
			continue;
		}
		ev.events = conn_ev_in(c) | (c->want_write ? EPOLLOUT : 0);
		ev.data.ptr = c;
		epoll_ctl(c->ep, EPOLL_CTL_MOD, c->fd, &ev);
		pc_conn_event(c, EPOLLIN);     /* may destroy it: not touched after */
		n++;
	}
	return n;
}

int pc_conn_hs_parked(void)
{
	return hs_parked_here;
}

void pc_conn_hs_deferred(unsigned int n)
{
	__atomic_add_fetch(&hs_deferred_all, n, __ATOMIC_RELAXED);
}

unsigned long long pc_conn_hs_deferred_total(void)
{
	return __atomic_load_n(&hs_deferred_all, __ATOMIC_RELAXED);
}

int pc_conn_hs_pending(const struct pc_conn *c, uint32_t events)
{
	return ((c->encrypted && !c->established) || (c->tls && !pc_tls_up(c->tls))) &&
		!c->dead && (events & EPOLLIN) && !(events & (EPOLLHUP | EPOLLERR));
}

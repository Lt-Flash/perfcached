/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* proto.c - connections and the two framers, binary frames (src/ptree.h) and RESP2, written
 * once for the plaintext and the encrypted planes.  The wire contract is in proto.h. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <poll.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <pthread.h>
#include <sodium.h>

#include "iostat.h"
#include "uring.h"
#include "compat/dprint.h"
#include "json.h"                      /* the HTTP bodies, the RESP writer */
#include "ptree.h"                     /* the native door's codec */
#include "metrics.h"
#include "pc_noise.h"
#include "verbs.h"
#include "obs.h"
#include "clunk.h"
#include "store.h"
#include "events.h"
#include <arpa/inet.h>
#include "pc_slot.h"     /* pc_key_slot, for the spread holder test */
#include "core/pcache_htable.h"
#include "compat/timer.h"
#include "daemon.h"
#include "pcaddr.h"
#include "proto.h"
#include "resident.h"
#include "pubsub.h"
#include "psudp.h"
#include "udppush.h"
#include "uphold.h"
#include "connnotify.h"
#include "protostate.h"
#include "connacc.h"
#include "connpause.h"
#include "memguard.h"
#include "protoint.h"
#include "tls.h"
#include "upstream.h"                /* pc_upstream_copy_exp */
#include "mgetfan.h"
#include "presence.h"
#include "wal.h"                     /* the writer pause */
#include <sodium.h>
#include <time.h>


/* the event log's origin: the door is the dialect, known only at the dispatch site; the peer
 * is read once per connection */
void ev_origin(struct pc_conn *c, const char *door)
{
	if (!c->peer[0]) {
		pc_addr sa;
		socklen_t sl = sizeof sa;

		if (getpeername(c->fd, &sa.sa, &sl) == 0 &&
		        (pc_addr_family(&sa) == AF_INET ||
		         pc_addr_family(&sa) == AF_INET6))
			pc_addr_ntop_port(&sa, c->peer, sizeof c->peer);
		else
			snprintf(c->peer, sizeof c->peer, "-");
	}
	pc_ev_set_origin(door, c->peer);
}

/* ---- growable buffers -------------------------------------------------- */

/* connections of THIS worker holding a buffer (its wait stays bounded so the idle sweep runs),
 * the node's total for /stats, and the worker's tick as of its last wake */
static __thread int bufs_held_here;
static int bufs_held_all;
__thread unsigned int conn_now;

static inline void bufs_mark(struct pc_conn *c)
{
	/* an HTTP connection is one-shot and swept on its own clock */
	if (!c->bufs_held && !c->http_only) {
		c->bufs_held = 1;
		bufs_held_here++;
		__atomic_add_fetch(&bufs_held_all, 1, __ATOMIC_RELAXED);
	}
}

static int buf_reserve(char **b, size_t *cap, size_t have, size_t need,
		size_t limit)
{
	size_t want = have + need, c = *cap;
	char *nb;

	if (want > limit)
		return -1;
	if (want <= c)
		return 0;
	while (c < want)
		c = c ? c * 2 : 4096;
	nb = realloc(*b, c);
	if (!nb)
		return -2;                     /* out of memory, not over the limit */
	*b = nb;
	*cap = c;
	return 0;
}

/* records io_uring held through a pause or hold (ur_hold) decrypt into c->in under the hold's
 * limit, as a plaintext connection's held bytes do, not one request's */
static __thread int in_hold_serve;

int in_append(struct pc_conn *c, const char *p, size_t n)
{
	/* a zero-length memcpy to a NULL buffer is undefined */
	if (!n)
		return 0;
	/* a whole read (at most one Noise record) lands before the parse: room for it behind
	 * the largest request, which may arrive with the head of the next one */
	if (buf_reserve(&c->in, &c->in_cap, c->in_len, n, in_hold_serve ?
	        PC_MAX_REQ + 4 * PC_NOISE_MAXMSG + PC_UR_HOLD_MAX :
	        PC_MAX_REQ + PC_BIN_HDR + PC_NOISE_MAXMSG) < 0)
		return -1;
	bufs_mark(c);
	memcpy(c->in + c->in_len, p, n);
	c->in_len += n;
	return 0;
}

/* the output cap; a test lowers it (PERFCACHED_TEST_OUTQ) to reach it with small replies */
static size_t outq_max(void)
{
	static size_t m;

	if (!m) {
		const char *e = getenv("PERFCACHED_TEST_OUTQ");
		long long v = e ? atoll(e) : 0;

		m = v > 0 && v < PC_MAX_OUTQ ? (size_t)v : PC_MAX_OUTQ;
	}
	return m;
}

int out_append(struct pc_conn *c, const char *p, size_t n)
{
	int rc;

	/* a command parked on a read-through fetch answers nothing yet, and a connection with no
	 * answer has no buffer: a zero-length memcpy to NULL is undefined */
	if (!n)
		return 0;
	/* an io_uring send's unsent part is still backlog: the cap covers both, as on epoll, so
	 * the send's completion merges them within PC_MAX_OUTQ */
	if (c->ur_send &&
	    c->out_len + n + (c->wire_len - c->wire_off) > outq_max()) {
		if (!c->out_failed)
			c->out_failed = 1;
		return -1;
	}
	rc = buf_reserve(&c->out, &c->out_cap, c->out_len, n, outq_max());

	if (rc < 0) {                  /* -1 at the cap, -2 out of memory */
		if (!c->out_failed)
			c->out_failed = rc == -1 ? 1 : 2;
		return rc;
	}
	bufs_mark(c);
	sync_note(c);
	memcpy(c->out + c->out_len, p, n);
	c->out_len += n;
	return 0;
}

/* room for @n more bytes at c->wire + c->wire_len, nothing written: 0, or -1 */
static int wire_reserve(struct pc_conn *c, size_t n)
{
	const size_t limit = PC_MAX_OUTQ + (PC_MAX_OUTQ >> 4);

	/* a send in flight reads c->wire: never move or grow it.  conn_flush keeps replies in
	 * c->out meanwhile and the handshake appends before any send, so this cannot happen */
	if (c->ur_send)
		return -1;
	/* the limit is on what is PENDING, [wire_off, wire_len): the buffer resets only when it
	 * drains, so slide the pending tail to the front when the written head is in the way */
	if (c->wire_off &&
	    (c->wire_len + n > c->wire_cap || c->wire_len + n > limit)) {
		c->wire_len -= c->wire_off;
		memmove(c->wire, c->wire + c->wire_off, c->wire_len);
		c->wire_off = 0;
	}
	if (buf_reserve(&c->wire, &c->wire_cap, c->wire_len, n, limit) < 0)
		return -1;
	bufs_mark(c);
	return 0;
}

int wire_append(struct pc_conn *c, const char *p, size_t n)
{
	if (wire_reserve(c, n) < 0)
		return -1;
	memcpy(c->wire + c->wire_len, p, n);
	c->wire_len += n;
	return 0;
}

/* ---- parked pulls (thread-local: worker-owned) -------------------------- */

/* each worker's table holds the cluster's whole pending capacity ([cluster] max_pending): a
 * worker that out-parks the pending table answers "busy" before the retryable TRYAGAIN can */
#define PARK_FALLBACK 1024            /* cluster off: parking is unused */

__thread struct parked *parks;
__thread int parks_cap;

static int parks_ready(void)
{
	if (parks)
		return 1;
	parks_cap = pc_cluster_pend_cap();
	if (parks_cap < 1)
		parks_cap = PARK_FALLBACK;
	parks = calloc((size_t)parks_cap, sizeof *parks);
	return parks != NULL;
}

/* @id: the frame's 8 id bytes, or NULL (RESP: replies are ordered) */
int park_add(struct pc_conn *c, unsigned int req, const char *id,
		const char *col, size_t collen, const char *key, size_t klen,
		int bin, int hint)
{
	int i, pres = pc_pres_park_take(req);

	if (!parks_ready()) {
		free(pc_hcmd_take_park_args(NULL));
		return -1;
	}
	for (i = 0; i < parks_cap; i++)
		if (!parks[i].conn) {
			parks[i].conn = c;
			parks[i].req = req;
			parks[i].bin = bin;
			parks[i].hint = hint;
			parks[i].target_ttl = 0;
			parks[i].target = pc_fwd_target_of(req,
				&parks[i].target_ttl);
			parks[i].retried = 0;
			if (id)
				memcpy(parks[i].id, id, sizeof parks[i].id);
			else
				memset(parks[i].id, 0, sizeof parks[i].id);
			parks[i].collen = collen < sizeof parks[i].col ? collen : 0;
			memcpy(parks[i].col, col, parks[i].collen);
			parks[i].key = malloc(klen);
			if (!parks[i].key) {
				parks[i].conn = NULL;
				free(pc_hcmd_take_park_args(NULL));
				return -1;
			}
			memcpy(parks[i].key, key, klen);
			parks[i].klen = klen;
			/* NULL unless the verb left a hash read's arguments */
			parks[i].hargs = pc_hcmd_take_park_args(&parks[i].hargl);
			parks[i].pres = pres;
			return 0;
		}
	free(pc_hcmd_take_park_args(NULL));
	return -1;
}

static void park_drop_conn(struct pc_conn *c)
{
	int i;

	if (!parks)
		return;
	for (i = 0; i < parks_cap; i++)
		if (parks[i].conn == c) {
			free(parks[i].key);
			parks[i].key = NULL;
			free(parks[i].hargs);
			parks[i].hargs = NULL;
			parks[i].conn = NULL;
		}
}

/* ---- lifecycle --------------------------------------------------------- */

/* this worker's HTTP connections, counted at make and destroy: the wait reads this, not
 * the sweep's last answer, which predates the turn's accepts */
__thread int http_open_here;
/* destroyed connections, closed and marked dead but not freed: an event later in the same
 * epoll batch may still name one.  pc_conn_reap() frees them before the next wait */
static __thread struct pc_conn *graveyard;

/* ---- the io_uring backend, the connection side (c->ep < 0) -------------
 * the kernel reads c->wire while a send is in flight: nothing appends to, moves or frees it */
static __thread struct pc_ur *ur_ring;
static __thread struct pc_conn *ur_limbo;   /* dead, completions due: the last one frees it */
static __thread struct pc_conn *ur_starved_head;  /* no SQE to arm with */

#define UR_OP_MASK      15ULL
#define UR_OP_RECV      1ULL
#define UR_OP_POLLOUT   2ULL
#define UR_OP_SEND      3ULL
#define UR_UD(c, op)    ((uint64_t)(uintptr_t)(c) | (op))

void pc_conn_uring_attach(struct pc_ur *r)
{
	ur_ring = r;
}

static struct pc_ur_sqe *ur_sqe(void)
{
	struct pc_ur_sqe *s = pc_ur_sqe(ur_ring);

	if (!s) {                          /* full: hand the batch over */
		pc_ur_submit(ur_ring, 0, 0);
		PC_IOSTAT_ADD(ur_enters, 1);
		s = pc_ur_sqe(ur_ring);
	}
	return s;
}

/* no SQE to arm with (the kernel refused a submit): try again next turn */
static void ur_starve(struct pc_conn *c)
{
	if (c->ur_starved)
		return;
	c->ur_starved = 1;
	c->ur_starved_next = ur_starved_head;
	ur_starved_head = c;
}

/* off that list: a destroyed connection may be freed before the next retry walks it */
static void ur_unstarve(struct pc_conn *c)
{
	struct pc_conn **pp = &ur_starved_head;

	if (!c->ur_starved)
		return;
	while (*pp && *pp != c)
		pp = &(*pp)->ur_starved_next;
	if (*pp)
		*pp = c->ur_starved_next;
	c->ur_starved = 0;
	c->ur_starved_next = NULL;
}

/* the requests in flight, brought in line with what the connection wants */
void ur_events(struct pc_conn *c)
{
	struct pc_ur_sqe *s;
	int in = !conn_input_off(c) && !c->hs_parked && !c->dead;

	if (in && !c->ur_recv) {
		if (!(s = ur_sqe())) {
			ur_starve(c);
			return;
		}
		pc_ur_prep_recv_multi(s, c->fd, PC_UR_BGID, UR_UD(c, UR_OP_RECV));
		c->ur_recv = 1;
		c->ur_inflight++;
	} else if (!in && c->ur_recv && !c->ur_cancel) {
		if (!(s = ur_sqe())) {
			ur_starve(c);
			return;
		}
		pc_ur_prep_cancel(s, UR_UD(c, UR_OP_RECV), PC_UR_UD_IGNORE);
		c->ur_cancel = 1;
	}
	/* in && ur_recv && ur_cancel: the receive is ending - its last
	 * completion arms it again (pc_conn_ur_complete) */
	if (c->want_write && !c->ur_pollout && !c->dead) {
		if (!(s = ur_sqe())) {
			ur_starve(c);
			return;
		}
		pc_ur_prep_poll(s, c->fd, POLLOUT, UR_UD(c, UR_OP_POLLOUT));
		c->ur_pollout = 1;
		c->ur_inflight++;
	}
}

/* the worker's turn: whatever starved is armed now */
void pc_conn_ur_retry(void)
{
	struct pc_conn *c, *next;

	c = ur_starved_head;
	ur_starved_head = NULL;
	for (; c; c = next) {
		next = c->ur_starved_next;
		c->ur_starved = 0;
		c->ur_starved_next = NULL;
		if (!c->dead)
			ur_events(c);
	}
}

/* the destroy, before its close(): end what is in flight */
static void ur_drop(struct pc_conn *c)
{
	struct pc_ur_sqe *s;

	if (c->ur_recv && !c->ur_cancel && (s = ur_sqe()) != NULL) {
		pc_ur_prep_cancel(s, UR_UD(c, UR_OP_RECV), PC_UR_UD_IGNORE);
		c->ur_cancel = 1;
	}
	if (c->ur_pollout && (s = ur_sqe()) != NULL)
		pc_ur_prep_cancel(s, UR_UD(c, UR_OP_POLLOUT), PC_UR_UD_IGNORE);
	if (c->ur_send && (s = ur_sqe()) != NULL)
		pc_ur_prep_cancel(s, UR_UD(c, UR_OP_SEND), PC_UR_UD_IGNORE);
	/* submit before the close: a queued SQE names the fd NUMBER, taken only at submit.  Closed
	 * first, the number can go to the next accept and the SEND or receive hits THAT socket */
	pc_ur_submit(ur_ring, 0, 0);
	PC_IOSTAT_ADD(ur_enters, 1);
	shutdown(c->fd, SHUT_RDWR);        /* ends them regardless */
}

/* a dead connection whose last completion has come: free it, unless the
 * graveyard still holds it (then the reap frees it) */
static void ur_settle(struct pc_conn *c)
{
	if (!c->dead || c->ur_inflight > 0 || !c->ur_in_limbo)
		return;
	if (c->prev)
		c->prev->next = c->next;
	else
		ur_limbo = c->next;
	if (c->next)
		c->next->prev = c->prev;
	free(c);
}

void conn_destroy(struct pc_conn *c)
{
	if (c->dead)                       /* once, whoever asks */
		return;
	/* a reply that did not fit is why, unless something named a reason first */
	if (!c->why && c->out_failed)
		c->why = c->out_failed == 1 ? "slow consumer: replies past the "
			"8 MB output cap, unread" : "out of memory for its replies";
	/* only a connection the pub/sub engine has seen takes the engine's lock */
	if (c->ps_used)
		pc_pubsub_conn_closed(c);
	push_unstage(c);
	pause_unlink(c);
	out_unlink(c);
	wal_unlink(c);
	sync_unlink(c);
	hs_unlink(c);
	if (c->udp)
		udp_free(c);
	if (c->http_only)
		http_open_here--;
	if (c->client_counted) {
		PC_RESP_DEC(pc_clients_open);
		c->client_counted = 0;
	}
	/* out of the open-connections gauge, by the open_counted memo that counted it in */
	if (c->open_counted) {
		if (c->resp_only)
			PC_RESP_DEC(pc_resp_open);
		else if (c->dialect == PC_D_BIN)
			PC_RESP_DEC(pc_nat_bin_open);
		else if (c->dialect == PC_D_RESP)
			PC_RESP_DEC(pc_nat_resp_open);
		c->open_counted = 0;
	}
	/* a connection that settled a protocol says goodbye; one that never sent a byte (a port
	 * probe) stays silent unless it died for a reason, e.g. a handshake that never happened */
	if (!c->http_only && (c->dialect != PC_D_SNIFF || c->why) &&
	    conn_log_ok()) {
		char thr[40] = "";

		if (c->out_pauses_n)
			snprintf(thr, sizeof thr, ", throttled %u time%s",
				c->out_pauses_n, c->out_pauses_n == 1 ? "" : "s");
		LM_NOTICE("client %s disconnected (%s) after %us, %llu "
			"requests%s\n", pc_obs_conn_addr(c->obs),
			c->why ? c->why : "peer closed",
			(unsigned)(get_ticks() - c->born),
			pc_obs_conn_cmds(c->obs), thr);
	}
	pc_obs_conn_del(c->obs);
	enum_abort(c);
	park_drop_conn(c);
	pc_mget_drop_conn(c);
	up_unhold(c);
	up_frames_drop(c);
	if (c->prev)
		c->prev->next = c->next;
	else if (c->list)
		*c->list = c->next;
	if (c->next)
		c->next->prev = c->prev;
	if (c->ep < 0) {
		ur_unstarve(c);
		ur_drop(c);
	}
	if (c->ur_send) {                  /* the kernel still reads it: */
		c->ur_wire_hold = c->wire; /* the send's completion frees it */
		c->wire = NULL;
	}
	close(c->fd);
	if (c->bufs_held) {
		bufs_held_here--;
		__atomic_sub_fetch(&bufs_held_all, 1, __ATOMIC_RELAXED);
		c->bufs_held = 0;
	}
	pc_memguard_freed(c->in_cap + c->out_cap + c->wire_cap + c->raw_cap +
		sizeof *c, 0);
	free(c->in);
	free(c->out);
	free(c->wire);
	free(c->raw);
	c->in = c->out = NULL;
	c->wire = c->raw = NULL;
	pc_tls_free(c->tls);
	c->tls = NULL;
	sodium_memzero(&c->hs, sizeof c->hs);
	sodium_memzero(&c->send_cs, sizeof c->send_cs);
	sodium_memzero(&c->recv_cs, sizeof c->recv_cs);
	c->dead = 1;
	c->prev = NULL;
	c->list = NULL;
	c->next = graveyard;
	graveyard = c;
}

void pc_conn_reap(void)
{
	struct pc_conn *c;

	while ((c = graveyard) != NULL) {
		graveyard = c->next;
		if (c->ur_inflight > 0) {      /* completions still due */
			c->ur_in_limbo = 1;
			c->prev = NULL;
			c->next = ur_limbo;
			if (ur_limbo)
				ur_limbo->prev = c;
			ur_limbo = c;
			continue;
		}
		free(c);
	}
}

void pc_conn_destroy_all(struct pc_conn **list)
{
	/* conn_destroy advances the head through c->list - aliasing the
	 * analyzer cannot track; each iteration reads a FRESH head */
	/* NOLINTNEXTLINE(clang-analyzer-unix.Malloc) */
	while (*list)
		conn_destroy(*list); /* NOLINT(clang-analyzer-unix.Malloc) */
	pc_conn_reap();
}

/* an IDLE connection's buffers go back once it has been quiet PC_IDLE_RELEASE_S with nothing
 * buffered or in flight, so busy ones do not churn; every call stamps the worker's tick */
#define PC_IDLE_RELEASE_S 2

int pc_conn_bufs_held(void)
{
	return bufs_held_here;
}

int pc_conn_bufs_held_all(void)
{
	return __atomic_load_n(&bufs_held_all, __ATOMIC_RELAXED);
}

void pc_conn_sweep_idle(struct pc_conn **list)
{
	static __thread unsigned int last;
	struct pc_conn *c;
	unsigned int now = get_ticks();

	conn_now = now;
	if (!bufs_held_here || now == last)
		return;
	last = now;
	for (c = *list; c; c = c->next) {
		size_t b;

		if (!c->bufs_held || c->http_only || c->dead ||
		    now - c->last_io < PC_IDLE_RELEASE_S)
			continue;
		if (c->in_len || c->out_len || c->wire_off < c->wire_len ||
		    c->raw_len || c->enum_active || c->up_hold ||
		    c->want_write || c->close_after || c->ur_send)
			continue;
		b = c->in_cap + c->out_cap + c->wire_cap + c->raw_cap;
		free(c->in);
		free(c->out);
		free(c->wire);
		free(c->raw);
		c->in = c->out = c->wire = c->raw = NULL;
		c->in_cap = c->out_cap = c->wire_cap = c->raw_cap = 0;
		c->wire_off = c->wire_len = 0;
		c->bufs_held = 0;
		bufs_held_here--;
		__atomic_sub_fetch(&bufs_held_all, 1, __ATOMIC_RELAXED);
		pc_memguard_freed(b, 1);
	}
}

/* this worker's open HTTP connections: whether it must keep waking to sweep them */
int pc_conn_http_open(void)
{
	return http_open_here;
}

/* HTTP only, against a request head that never arrives; native and RESP links are long-lived
 * by design and never swept.  Once a tick: the timeout is whole seconds */
int pc_conn_sweep_http(struct pc_conn **list, int timeout_s)
{
	static __thread unsigned int last;
	struct pc_conn *c, *next;
	unsigned int now;
	int open = 0;

	if (!http_open_here)
		return 0;
	now = get_ticks();
	if (now == last)
		return http_open_here;
	last = now;
	for (c = *list; c; c = next) {
		next = c->next;
		if (!c->http_only)
			continue;
		if (timeout_s > 0 && now - c->born >= (unsigned int)timeout_s) {
			LM_DBG("metrics connection idle %us without a complete "
				"request - closing\n", now - c->born);
			conn_destroy(c);
			continue;
		}
		open++;
	}
	return open;
}

/* ---- output: stage plaintext, then flush (encrypting if needed) -------- */

static int tls_wire(void *ctx, const char *p, size_t n);

static int encrypt_pending(struct pc_conn *c)
{
	size_t nrec = (c->out_len + PC_NOISE_MAXPT - 1) / PC_NOISE_MAXPT, off = 0;

	/* room for every record first: one sealed and not queued would put the nonces out of
	 * step, and the plaintext left in c->out would be sealed again */
	if (wire_reserve(c, c->out_len + nrec * (2 + PC_NOISE_TAGLEN)) < 0)
		return -1;
	while (off < c->out_len) {
		size_t chunk = c->out_len - off;
		uint8_t *rec = (uint8_t *)c->wire + c->wire_len;
		int cl;

		if (chunk > PC_NOISE_MAXPT)
			chunk = PC_NOISE_MAXPT;
		cl = pc_transport_encrypt(&c->send_cs,
			(const uint8_t *)c->out + off, chunk, rec + 2);
		if (cl < 0) {
			/* what was sealed is queued: a re-run seals only the rest */
			memmove(c->out, c->out + off, c->out_len - off);
			c->out_len -= off;
			return -1;
		}
		put16(rec, (uint16_t)cl);
		c->wire_len += 2 + (size_t)cl;
		off += chunk;
	}
	c->out_len = 0;
	return 0;
}

/* hand [wire_off, wire_len) to the ring; its completion (pc_conn_ur_complete) advances
 * wire_off and flushes again.  -1: no SQE - the caller writes it now instead */
static int ur_send_wire(struct pc_conn *c)
{
	struct pc_ur_sqe *s = ur_sqe();

	if (!s)
		return -1;
	pc_ur_prep_send(s, c->fd, c->wire + c->wire_off,
		c->wire_len - c->wire_off, UR_UD(c, UR_OP_SEND));
	c->ur_send = 1;
	c->ur_inflight++;
	PC_IOSTAT_ADD(ur_sends, 1);
	return 0;
}

int conn_flush(struct pc_conn *c)
{
	struct epoll_event ev;
	size_t keep = 0, front;
	ssize_t n;

	/* a reply that did not fit was lost: the stream is out of step, the caller closes it */
	if (c->out_failed)
		return -1;
	/* a send in flight owns c->wire: staged replies wait in c->out for its completion,
	 * and CLIENT LIST sees them pending */
	if (c->ur_send) {
		size_t p = c->out_len + (c->wire_len - c->wire_off);

		if (p != c->obs_pending) {
			c->obs_pending = p;
			pc_obs_conn_pending(c->obs, p);
		}
		return 0;
	}
	/* records OpenSSL wrote while a send was in flight (a KeyUpdate's answer) */
	if (c->tls && !c->out_len && pc_tls_flush(c->tls, tls_wire, c) < 0)
		return -1;
	/* fsync = sync: what was staged from the first held reply on stays until its write is synced */
	if (c->sync_held) {
		if (pc_wal_synced_low() >= c->sync_seq)
			sync_unlink(c);
		else
			keep = c->out_len - (c->sync_from < c->out_len ? c->sync_from : c->out_len);
	}
	front = c->out_len -= keep;
	/* move staged plaintext into the socket buffer */
	if (c->out_len) {
		if (c->encrypted) {
			if (!c->established) {
				c->out_len = 0;        /* no app data before handshake */
			} else if (encrypt_pending(c) < 0) {
				return -1;
			}
		} else if (c->tls) {           /* held until the handshake is done */
			if (pc_tls_up(c->tls)) {
				if (pc_tls_output(c->tls, c->out, c->out_len, tls_wire, c) < 0)
					return -1;
				c->out_len = 0;
			}
		} else {
			if (wire_append(c, c->out, c->out_len) < 0)
				return -1;
			c->out_len = 0;
		}
	}
	if (keep) {                        /* the held tail, to the front once the rest left */
		if (!c->out_len) {
			memmove(c->out, c->out + front, keep);
			c->sync_from = 0;
		}
		c->out_len += keep;
	}

	if (c->ep < 0 && c->wire_off < c->wire_len && ur_send_wire(c) == 0)
		return 0;                  /* it leaves with the wait */
	while (c->wire_off < c->wire_len) {
		n = write(c->fd, c->wire + c->wire_off, c->wire_len - c->wire_off);
		PC_IOSTAT_ADD(writes, 1);
		if (n > 0) {
			c->wire_off += (size_t)n;
			c->out_progress = conn_now;
			continue;
		}
		if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
			if (!c->want_write && c->ep < 0) {
				c->want_write = 1;
				ur_events(c);
			} else if (!c->want_write) {
				ev.events = conn_ev_in(c) | EPOLLOUT;
				ev.data.ptr = c;
				epoll_ctl(c->ep, EPOLL_CTL_MOD, c->fd, &ev);
				c->want_write = 1;
			}
			/* what the socket would not take - the figure that
			 * predicts a slow-consumer kill at PC_MAX_OUTQ */
			c->obs_pending = c->out_len + (c->wire_len - c->wire_off);
			pc_obs_conn_pending(c->obs, c->obs_pending);
			return 0;
		}
		return -1;
	}
	c->wire_off = c->wire_len = 0;
	if (c->obs_pending) {
		c->obs_pending = 0;
		pc_obs_conn_pending(c->obs, 0);
	}
	if (c->want_write && c->ep < 0)    /* its poll may still fire, */
		c->want_write = 0;         /* and finds nothing to write */
	else if (c->want_write) {
		ev.events = conn_ev_in(c);
		ev.data.ptr = c;
		epoll_ctl(c->ep, EPOLL_CTL_MOD, c->fd, &ev);
		c->want_write = 0;
	}
	return 0;
}

/* ---- the reply scratch ------------------------------------------------- */

/* per-thread reply scratch, never freed (workers live as long as the daemon): a 1 MB malloc
 * per request is an mmap cycle under a non-caching allocator.  0: the reply, 1: RESP assembly */
static __thread char *jw_scratch[2];

char *scratch_buf(int i)
{
	if (!jw_scratch[i]) {
		jw_scratch[i] = malloc(JW_REPLY_CAP);
		/* resident whole, not as far as the largest reply */
		pc_touch_pages(jw_scratch[i], JW_REPLY_CAP);
	}
	return jw_scratch[i];
}

/* the clock carried from one request's end to the next one's start within a drain: one read
 * a request.  Zeroed per drain; the RESP wrapper refreshes it too */
__thread unsigned long long obs_carry;

/* ---- binary frames ----------------------------------------------------- */

/* a response frame.  @trail rides after the payload under PC_BIN_F_MOVED: the routing map's
 * stamp, [term u32][seq u32], so a client holding another stamp re-learns the map */
int bin_reply_ex(struct pc_conn *c, uint64_t id, int flags,
		const char *payload, size_t n, const char *trail, size_t tn)
{
	char hdr[PC_BIN_HDR];
	size_t at = c->out_len;

	hdr[0] = (char)PC_BIN_MAGIC;
	hdr[1] = PC_BIN_VER;
	hdr[2] = PC_BIN_RSP;
	hdr[3] = (char)flags;
	put32(hdr + 4, (uint32_t)(n + tn));
	put64(hdr + 8, id);
	/* all of the frame or none of it: a lone header would frame what follows */
	if (out_append(c, hdr, sizeof hdr) < 0 || out_append(c, payload, n) < 0 ||
	        (tn && out_append(c, trail, tn) < 0)) {
		c->out_len = at;
		return -1;
	}
	return 0;
}

int bin_reply(struct pc_conn *c, uint64_t id, int flags,
		const char *payload, size_t n)
{
	return bin_reply_ex(c, id, flags, payload, n, NULL, 0);
}

/* a 'b' node's bytes under @key in map @map, when there is one */
static void tv_span(const struct pc_tv *v, int map, const char *key,
		const char **p, size_t *n)
{
	int k = pc_tv_get(v, map, key);

	if (k >= 0 && v->n[k].type == 'b') {
		*p = (const char *)v->n[k].p;
		*n = v->n[k].len;
	}
}

/* one PC_VERB_CMD request: [verb 19][mlen u8][method][params tree?] -> one tree item or an
 * error frame.  The params index is per worker and only grows.  Bytes consumed, -1 fatal */
int cmd_frame(struct pc_conn *c, const char *base, uint64_t id,
		const char *pl, size_t plen)
{
	static __thread struct pc_tv tv;
	struct pc_tw tw;
	const char *method, *errmsg = "error", *col = NULL, *key = NULL;
	size_t mlen, collen = 0, klen = 0;
	unsigned char *resbuf;
	unsigned int park_req = 0;
	int params = -1, rc, outcome = 0;

	mlen = plen >= 2 ? (unsigned char)pl[1] : 0;
	if (!mlen || 2 + mlen > plen) {
		if (bin_reply(c, id, PC_BIN_F_ERR, "invalid request", 15) < 0)
			return -1;
		return (int)(PC_BIN_HDR + plen);
	}
	method = pl + 2;
	if (plen > 2 + mlen) {
		/* the parameters: ONE map, or nothing at all */
		if (pc_tv_parse(&tv, (const unsigned char *)pl + 2 + mlen,
		        plen - 2 - mlen) != 0 || tv.n[0].type != 'm') {
			if (bin_reply(c, id, PC_BIN_F_ERR, "bad params", 10) < 0)
				return -1;
			return (int)(PC_BIN_HDR + plen);
		}
		params = 0;
	} else {
		tv.nn = 0;                     /* no parameters: no nodes to read */
	}

	resbuf = (unsigned char *)scratch_buf(0);
	if (!resbuf)
		return -1;
	pc_tw_init(&tw, resbuf, JW_REPLY_CAP);
	{
		/* timed and counted like a RESP command, as cmd:<method>; the parameter
		 * lookups below run only for a slow-log or query-log entry */
		unsigned long long qt0 = obs_carry ? obs_carry : pc_obs_usec_now(), qdt;
		int qlog = pc_obs_qlog_on();

		/* counted on every door; the METHOD, so last_cmd reads `ping`, not `cmd` */
		pc_obs_conn_touch(c->obs, method, mlen, get_ticks());
		ev_origin(c, "binary");
		rc = pc_verb_cmd(method, mlen, &tv, params, &tw, &errmsg,
			&park_req, &c->privileged, &outcome, c);
		if (rc < 0 && errmsg == pc_unknown_method)
			pc_obs_unknown(CLUNK_BIN, method, mlen, NULL, 0, c->obs);
		obs_carry = pc_obs_usec_now();
		qdt = obs_carry - qt0;
		/* a parked frame runs again on completion and is counted then, not twice */
		if (!up_frame_pending) {
			/* "cmd:", a COLON: a RESP name may hold a dot (JSON.GET),
			 * never a colon; not bin:, so method `get` keeps its own row */
			char cn[32] = "cmd:";      /* length-counted, never a C string */
			size_t ml = mlen;

			if (ml > sizeof cn - 5)
				ml = sizeof cn - 5;
			/* the row slot of the last method on this worker: a door
			 * serves one or two, so the hash is paid on a change only */
			static __thread char lm[32];
			static __thread size_t lml;
			static __thread void *lslot;

			memcpy(cn + 4, method, ml);
			if (lml != 4 + ml || memcmp(lm, cn, 4 + ml)) {
				lml = 4 + ml;
				memcpy(lm, cn, lml);
				lslot = pc_obs_cmd_slot(cn, lml);
			}
			pc_obs_cmd_at(lslot, qdt);
			if (pc_obs_slow_would(qdt)) {
				char *av[3];
				size_t al[3];
				int na = 1;

				tv_span(&tv, params, "col", &col, &collen);
				tv_span(&tv, params, "key", &key, &klen);
				av[0] = cn;
				al[0] = 4 + ml;
				if (col) {
					av[na] = (char *)col;
					al[na++] = collen;
				}
				if (key) {
					av[na] = (char *)key;
					al[na++] = klen;
				}
				pc_obs_slow(av, al, na, qdt, c->obs);
			}
		}
		if (qlog && !up_frame_pending) {
			tv_span(&tv, params, "col", &col, &collen);
			tv_span(&tv, params, "key", &key, &klen);
			pc_obs_qlog("bin", c->obs, method, mlen, col, collen, key,
				klen, rc < 0 ? "err"
				: outcome == PC_OUT_HIT ? "hit"
				: outcome == PC_OUT_MISS ? "miss" : "ok", qdt);
		}
	}
	{
		/* an mget waits on lookups of keys on other nodes - the
		 * frame's reply comes when they answer, under its id */
		struct pc_mget *mg = pc_mget_take();

		if (mg) {
			pc_tw_free(&tw);
			if (pc_mget_attach(mg, c, PC_MGET_DOOR_CMD, base + 8) == 0)
				return (int)(PC_BIN_HDR + plen);
			pc_mget_free(mg);
			if (bin_reply(c, id, PC_BIN_F_ERR, "out of memory", 13) < 0)
				return -1;
			return (int)(PC_BIN_HDR + plen);
		}
	}
	if (up_frame_pending) {
		/* waiting on a read-through fetch - the frame parks */
		pc_tw_free(&tw);
		if (rc == 0 && up_frame_park(c, base, plen, 1) == 0)
			return (int)(PC_BIN_HDR + plen);
		up_frame_pending = 0;
		rc = -1;
		errmsg = "busy";
	}
	if (rc == 0 && park_req) {
		/* deferred to a cluster pull/forward: the 8 id bytes park as
		 * they sit on the wire (LE), the reply comes as a tree */
		tv_span(&tv, params, "col", &col, &collen);
		tv_span(&tv, params, "key", &key, &klen);
		if (col && key && park_add(c, park_req, base + 8, col, collen,
		        key, klen, PARK_CMD, 0) == 0) {
			pc_tw_free(&tw);       /* no-op unless a verb grew one */
			return (int)(PC_BIN_HDR + plen);
		}
		/* could not park: the verb pre-wrote its OWN failure shape
		 * (a set answers stored:false); one that wrote nothing is refused */
		if (!tw.n) {
			rc = -1;
			errmsg = "busy";
		}
	}
	if (rc < 0)
		rc = bin_reply(c, id, PC_BIN_F_ERR, errmsg, strlen(errmsg));
	else if (tw.over)
		rc = bin_reply(c, id, PC_BIN_F_ERR, "reply too large", 15);
	else if (!tw.n || pc_tw_done(&tw) != 0)
		rc = bin_reply(c, id, PC_BIN_F_ERR, "malformed reply", 15);
	else
		rc = bin_reply(c, id, 0, (const char *)tw.b, tw.n);
	/* a method whose reply a request does not bound (dump)
	 * switched the writer to a heap buffer; out_append copied it */
	pc_tw_free(&tw);
	return rc < 0 ? -1 : (int)(PC_BIN_HDR + plen);
}

/* one frame at in+off: bytes consumed, 0 = need more, -1 fatal; the caller compacts once
 * per drain.  A PC_VERB_CMD frame goes to cmd_frame. */
static int bin_frame(struct pc_conn *c, size_t off)
{
	char *base = c->in + off;
	size_t avail = c->in_len - off;
	uint32_t plen;
	uint64_t id;
	char *pl;

	if (avail < PC_BIN_HDR)
		return 0;
	if ((unsigned char)base[0] != PC_BIN_MAGIC || base[1] != PC_BIN_VER)
		return -1;
	plen = get32(base + 4);
	if (plen > PC_MAX_REQ)
		return -1;
	if (avail < PC_BIN_HDR + plen)
		return 0;
	if (base[2] != PC_BIN_REQ)
		return -1;
	id = get64(base + 8);
	pl = base + PC_BIN_HDR;
	/* a method by name: counted per method there, never on a catch-all row here */
	if (plen && (unsigned char)pl[0] == PC_VERB_CMD)
		return cmd_frame(c, base, id, pl, plen);
	return bin_dispatch(c, base, id, pl, plen);
}

/* a data verb's frame at @base, from the input buffer or a parked copy dispatched again:
 * bytes consumed, -1 fatal */
int bin_dispatch(struct pc_conn *c, char *base, uint64_t id, char *pl,
		uint32_t plen)
{
	char *resbuf;
	struct pc_jw rw;
	const char *errmsg = "error", *col = NULL, *key = NULL;
	size_t collen = 0, klen = 0;
	unsigned int park_req = 0;
	int flags = 0, rc;

	resbuf = scratch_buf(0);
	if (!resbuf)
		return -1;
	pc_jw_init(&rw, resbuf, JW_REPLY_CAP);
	{
		/* timed and counted like a RESP command, as bin:<verb>; 10-14
		 * are unassigned (pub/sub runs as methods): the catch-all row */
		unsigned long long qt0 = obs_carry ? obs_carry : pc_obs_usec_now(), qdt;
		static const char *const names[] = { "?", "ping", "get",
			"set", "del", "exists", "ttl", "expire", "add", "sub",
			"?", "?", "?", "?", "?", "setnx", "setxx", "rlhit", "hcmd",
			"cmd" };
		/* a colon, as for cmd:, so both doors name their rows one way */
		static const char *const bnames[] = { "bin:?", "bin:ping",
			"bin:get", "bin:set", "bin:del", "bin:exists", "bin:ttl",
			"bin:expire", "bin:add", "bin:sub", "bin:?", "bin:?",
			"bin:?", "bin:?", "bin:?", "bin:setnx", "bin:setxx",
			"bin:rlhit", "bin:hcmd", "cmd:?" };
		unsigned int vb = plen ? (unsigned char)pl[0] : 0;
		const char *vn = vb < sizeof names / sizeof names[0]
			? names[vb] : "?";
		const char *bn = vb < sizeof bnames / sizeof bnames[0]
			? bnames[vb] : "bin:?";

		pc_obs_conn_touch(c->obs, vn, strlen(vn), get_ticks());
	ev_origin(c, "binary");
	rc = pc_verb_bin(pl, plen, &rw, &flags, &park_req,
		&col, &collen, &key, &klen, &errmsg, c);
		if (rc < 0 && errmsg == pc_bin_unknown_verb) {
			char vnum[8];
			int vl = snprintf(vnum, sizeof vnum, "%u", vb);

			pc_obs_unknown(CLUNK_BIN, "verb", 4, vnum, (size_t)vl,
				c->obs);
		}
		obs_carry = pc_obs_usec_now();
		qdt = obs_carry - qt0;
		if (!up_frame_pending) {           /* parked: counted when it runs again */
			/* a row per named verb plus the catch-all, resolved once per worker; sized
			 * from the table so a new verb cannot share the catch-all's row */
			static __thread void *slot[sizeof bnames / sizeof bnames[0] + 1];
			unsigned int nb = sizeof bnames / sizeof bnames[0];
			unsigned int si = vb < nb ? vb : nb;

			if (!slot[si])
				slot[si] = pc_obs_cmd_slot(bn, strlen(bn));
			pc_obs_cmd_at(slot[si], qdt);
		}
		if (!up_frame_pending && pc_obs_slow_would(qdt)) {
			char *av[3];
			size_t al[3];
			int na = 1;

			av[0] = (char *)bn;
			al[0] = strlen(bn);
			if (col) {
				av[na] = (char *)col;
				al[na++] = collen;
			}
			if (key) {
				av[na] = (char *)key;
				al[na++] = klen;
			}
			pc_obs_slow(av, al, na, qdt, c->obs);
		}
		if (!up_frame_pending && pc_obs_qlog_on()) {
			pc_obs_qlog("bin", c->obs, vn, strlen(vn), col, collen, key,
				klen, rc < 0 || (flags & PC_BIN_F_ERR) ? "err"
				: strcmp(vn, "get") == 0 ? (rw.len ? "hit" : "miss")
				: "ok", qdt);
		}
	}
	if (rc == 0 && !park_req && (base[3] & PC_BIN_F_HINT) && col) {
		/* answered here, where the client's hint sent it */
		pcache_htable_t *hht = pc_store_find(col, collen);

		if (hht && pc_store_proxy_enabled(hht))
			__atomic_fetch_add(&hint_local_n, 1, __ATOMIC_RELAXED);
	}
	if (up_frame_pending) {
		/* waiting on a read-through fetch - the frame parks */
		if (rc == 0 && up_frame_park(c, base, plen, 0) == 0)
			goto consume;
		up_frame_pending = 0;
		rc = -1;
		errmsg = "busy";
	}
	if (rc == 0 && park_req) {
		/* deferred to a cluster pull/forward: the 8 id bytes park as
		 * they sit on the wire (LE) */
		if (col && key && park_add(c, park_req, base + 8,
		        col, collen, key, klen, PARK_BIN,
		        (base[3] & PC_BIN_F_HINT) != 0) == 0)
			goto consume;          /* reply comes later */
		/* could not park: the codec pre-wrote its own failure shape */
	}
	if (rc < 0)
		rc = bin_reply(c, id, PC_BIN_F_ERR, errmsg, strlen(errmsg));
	else if (rw.overflow)
		rc = bin_reply(c, id, PC_BIN_F_ERR, "reply too large", 15);
	else
		rc = bin_reply(c, id, flags, rw.buf, rw.len);
	if (rc < 0)
		return -1;
consume:
	return (int)(PC_BIN_HDR + plen);
}

/* ---- a connection's buffered requests, each on its first byte ---------- */

/* each message self-describes on its first byte (0x9E binary, '*' or a letter RESP);
 * c->dialect keeps the first one's, which picks push framing (RESP clients get none) */
/* pipelined RESP lookahead: resp_peek parses the frames already in c->in (key only, never
 * run; 0 = not all here, -1 = stop) to prefetch bucket and record PF_D2 / PF_D frames ahead */
#define PF_D   4
#define PF_D2  (2 * PF_D)

static int resp_peek(const char *p, size_t avail, unsigned int *hash,
		int *has_key, const char **kp, int *kl)
{
	size_t pos;
	long long n, bl;
	const char *nl;
	int i;

	*has_key = 0;
	if (!avail || p[0] != '*')
		return -1;
	nl = memchr(p, '\n', avail < 16 ? avail : 16);
	if (!nl)
		return 0;
	if (resp_ll_span(p + 1, (size_t)(nl - p) - (nl[-1] == '\r' ? 2 : 1),
	        &n) < 0 || n < 0 || n > PC_RESP_MAXARGS)
		return -1;
	pos = (size_t)(nl - p) + 1;
	for (i = 0; i < (int)n; i++) {
		if (pos >= avail)
			return 0;
		if (p[pos] != '$')
			return -1;
		nl = memchr(p + pos, '\n', (avail - pos) < 16 ? (avail - pos) : 16);
		if (!nl)
			return 0;
		if (resp_ll_span(p + pos + 1, (size_t)(nl - (p + pos)) -
		        (nl[-1] == '\r' ? 2 : 1), &bl) < 0 || bl < 0 ||
		        bl > (long long)PC_MAX_REQ)
			return -1;
		pos = (size_t)(nl - p) + 1;
		if (avail - pos < (size_t)bl + 2)
			return 0;
		if (i == 1) {
			str k;

			k.s = (char *)p + pos;
			k.len = (int)bl;
			*hash = pcache_key_hash(&k);
			*has_key = 1;
			*kp = k.s;
			*kl = k.len;
		}
		pos += (size_t)bl + 2;
	}
	return pos > (size_t)0x7fffffff ? -1 : (int)pos;
}

/* below [daemon] prefetch_min_keys the table is cache-resident and the lookahead pure cost;
 * the entry count reads every worker's stat line, so a worker keeps its answer for a second */
int pc_prefetch_min_keys = 65536;
static __thread pcache_htable_t *pf_gate_ht;
static __thread unsigned int pf_gate_tick;
static __thread int pf_gate_on;

static int pf_gate(pcache_htable_t *ht)
{
	unsigned int now = get_ticks();

	if (!pc_prefetch_min_keys)
		return 1;
	if (ht != pf_gate_ht || now != pf_gate_tick) {
		pf_gate_ht = ht;
		pf_gate_tick = now;
		pf_gate_on = pcache_ht_entries(ht) >=
			(unsigned long)pc_prefetch_min_keys;
	}
	return pf_gate_on;
}

static int plaintext_drain(struct pc_conn *c);

/* the drain, then input on or off as a hold began or ended in it; records io_uring held
 * through the hold (ur_hold) are served once it is over */
int process_plaintext(struct pc_conn *c)
{
	int rc = plaintext_drain(c), h;

	if (rc < 0 || c->dead)
		return rc;
	h = c->enum_active || c->up_hold || c->park_hold;
	if (h == c->in_held)
		return rc;
	c->in_held = h;
	pause_set_events(c);
	if (!h && c->ep < 0 && c->raw_len && (c->encrypted || c->tls))
		return conn_take(c, NULL, 0);
	return rc;
}

static int plaintext_drain(struct pc_conn *c)
{
	size_t off = 0;
	int rc = 0;
	/* the lookahead: hashes (and key spans) of the frames parsed ahead of `off`,
	 * oldest (the next to run) at pf_head */
	pcache_htable_t *pf_ht = NULL;
	unsigned int pf_hash[PF_D2];
	unsigned char pf_has[PF_D2];
	const char *pf_kp[PF_D2];
	int pf_kl[PF_D2];
	size_t pf_off = 0;
	int pf_head = 0, pf_n = 0, pf_on = 0;

	if (c->resp_only || c->dialect == PC_D_RESP) {
		pf_ht = pc_store_find(c->resp_col, c->resp_collen);
		pf_on = pf_ht != NULL && pf_gate(pf_ht);
	}

	obs_carry = 0;                     /* a fresh clock per drain */
	if (pc_ps_pressed)
		pc_pubsub_pressure_take(NULL); /* not ours: nothing waits on it */

	pc_wal_wrote = &c->wal_writer;     /* cleared on every way out */
	pc_wal_conn_seq = pc_wal_sync_mode() ? &c->sync_want : NULL;
	while (off < c->in_len) {
		/* a cooperative walk's reply must precede any later request's (RESP replies are
		 * ordered): the rest stays buffered until the walk completes */
		if (c->enum_active)
			break;
		/* a command waits on a read-through fetch: it and all
		 * that follows stay buffered until the completion */
		if (c->up_hold)
			break;
		/* a RESP command waits on the cluster - what
		 * follows waits for its reply */
		if (c->park_hold)
			break;
		/* a refusal has been answered: nothing more is served, or a
		 * second event would answer the same bytes a second time */
		if (c->close_after)
			break;
		/* its replies outrun its socket - the rest of its requests
		 * wait, unread, until they drain (pc_conn_resume_out) */
		if (c->out_paused)
			break;
		if (out_pending(c) >= PC_OUT_PAUSE_AT) {
			out_pause(c);
			break;
		}
		/* a writer and this worker's WAL ring in its last quarter: the rest waits unread
		 * (pc_conn_resume_wal), so its other connections are not held in the ring wait */
		if (c->wal_writer && pc_wal_tight(0)) {
			wal_pause(c);
			break;
		}
		unsigned char f = (unsigned char)c->in[off];

		if (c->refused && !c->http_only && !c->resp_only) {
			/* the refusal as an error frame, with the request's id when a whole
			 * header is here (0 otherwise: the close that follows says the rest) */
			uint64_t id = c->in_len - off >= PC_BIN_HDR
				? get64((const unsigned char *)c->in + off + 8) : 0;

			bin_reply(c, id, PC_BIN_F_ERR,
				"max number of clients reached", 29);
			c->close_after = 1;
			c->why = c->refused == 2 ? "memory floor" : "max_clients";
			break;
		}
		if (pf_on && f == '*') {
			/* keep PF_D2 frames parsed ahead; stage 2 for the
			 * one PF_D ahead, whose bucket stage 1 fetched earlier */
			if (pf_off < off || !pf_n) {
				pf_off = off;
				pf_n = 0;
				pf_head = 0;
			}
			while (pf_n < PF_D2 && pf_off < c->in_len) {
				unsigned int h = 0;
				const char *kp = NULL;
				int kl = 0, hk, fl = resp_peek(c->in + pf_off,
					c->in_len - pf_off, &h, &hk, &kp, &kl);

				if (fl <= 0)
					break;
				pf_hash[(pf_head + pf_n) % PF_D2] = h;
				pf_has[(pf_head + pf_n) % PF_D2] = (unsigned char)hk;
				pf_kp[(pf_head + pf_n) % PF_D2] = kp;
				pf_kl[(pf_head + pf_n) % PF_D2] = kl;
				if (hk)
					pcache_ht_prefetch_hashed(pf_ht, h, 1);
				pf_off += (size_t)fl;
				pf_n++;
			}
			if (pf_n > PF_D && pf_has[(pf_head + PF_D) % PF_D2])
				pcache_ht_prefetch_hashed(pf_ht,
					pf_hash[(pf_head + PF_D) % PF_D2], 2);
			/* hash once: hand the table the hash taken when this frame
			 * was parsed ahead, if the ring's head IS this frame */
			if (pf_n && pf_off > off && pf_has[pf_head] &&
			    pf_kp[pf_head] > c->in + off &&
			    pf_kp[pf_head] < c->in + pf_off) {
				pcache_hh_s = pf_kp[pf_head];
				pcache_hh_len = pf_kl[pf_head];
				pcache_hh_h = pf_hash[pf_head];
			}
		}
		if (c->http_only) {
			rc = http_one(c, off);
		} else if (c->resp_only) {
			/* pinned at accept: RESP and NOTHING else, so the native
			 * protocol and its admin verbs are unreachable here */
			if (f != '*' && !(f >= 'A' && f <= 'Z') &&
			        !(f >= 'a' && f <= 'z') &&
			        f != '\r' && f != '\n') {
				pc_wal_wrote = NULL;
				pc_wal_conn_seq = NULL;
				return -1;
			}
			rc = resp_one(c, off);
			if (rc > 0)
				PC_RESP_BUMP(pc_resp_reqs);
		} else if (f == PC_BIN_MAGIC) {
			if (c->dialect == PC_D_SNIFF) {
				c->dialect = PC_D_BIN;
				PC_RESP_BUMP(pc_nat_bin_conns);
				PC_RESP_BUMP(pc_nat_bin_open);
				c->open_counted = 1;
				conn_log_open(c, "binary");
			}
			rc = bin_frame(c, off);
			if (rc > 0)
				PC_RESP_BUMP(pc_nat_bin_reqs);
		} else if (f == '*' || (f >= 'A' && f <= 'Z') ||
		        (f >= 'a' && f <= 'z')) {
			if (c->dialect == PC_D_SNIFF) {
				c->dialect = PC_D_RESP;
				PC_RESP_BUMP(pc_nat_resp_conns);
				PC_RESP_BUMP(pc_nat_resp_open);
				c->open_counted = 1;
				conn_log_open(c, "resp");
			}
			rc = resp_one(c, off);
			if (rc > 0)
				PC_RESP_BUMP(pc_nat_resp_reqs);
		} else {
			/* neither a frame nor RESP: one plain line naming the door,
			 * then the close - a silent drop reads as a dead daemon */
			static const char gone[] =
				"perfcached: this door speaks binary frames or RESP "
				"- the JSON-RPC dialect was removed in 0.4.5\n";

			out_append(c, gone, sizeof gone - 1);
			c->close_after = 1;
			c->why = "not a frame or RESP (JSON-RPC was removed in 0.4.5)";
			break;
		}
		pcache_hh_s = NULL;            /* the hint ends with its frame */
		if (rc <= 0)
			break;
		off += (size_t)rc;
		if (pf_n) {                    /* that frame has run */
			pf_head = (pf_head + 1) % PF_D2;
			pf_n--;
		}
		if (c->close_after)
			break;                 /* QUIT answered: drop the rest */
		if (pc_ps_pressed && conn_pause(c))
			break;                 /* a queue it feeds is full: the rest waits */
	}
	pc_wal_wrote = NULL;
	pc_wal_conn_seq = NULL;
	if (rc < 0)
		return -1;
	if (off) {
		c->in_len -= off;
		memmove(c->in, c->in + off, c->in_len);
	}
	return 0;
}

/* ---- the encrypted input (the Noise channel itself: noisechan.c) --------- */

static int raw_append(struct pc_conn *c, const char *p, size_t n)
{
	if (buf_reserve(&c->raw, &c->raw_cap, c->raw_len, n,
	        PC_MAX_REQ + 4 * PC_NOISE_MAXMSG) < 0)
		return -1;
	bufs_mark(c);
	memcpy(c->raw + c->raw_len, p, n);
	c->raw_len += n;
	return 0;
}

int pc_conn_kill(void *conn, const char *why)
{
	struct pc_conn *c = conn;

	if (c->ps_killed)
		return 0;                      /* already closing: not a second kill */
	c->ps_killed = 1;
	c->why = why;
	shutdown(c->fd, SHUT_RDWR);        /* the event loop tears it down */
	return 1;
}

/* ---- the event pump ---------------------------------------------------- */

/* a secret this connection carries stays off the network: TLS, or a loopback peer */
int pc_conn_secure(const void *conn)
{
	const struct pc_conn *c = conn;

	return c && (c->tls || c->peer_loop);
}

/* the TLS layer's two outlets */
static int tls_plain(void *ctx, const char *p, size_t n)
{
	return in_append(ctx, p, n);
}

static int tls_wire(void *ctx, const char *p, size_t n)
{
	const struct pc_conn *c = ctx;

	if (!n)                            /* asked first: 1 = a send in flight, leave them */
		return c->ur_send ? 1 : 0;
	return wire_append(ctx, p, n);
}

/* one chunk of input (an epoll read or an io_uring receive) taken in and served; @n == 0
 * serves what is buffered.  -1 drop (c->why says why), 1 handshake needs more, 0 done */
int conn_take(struct pc_conn *c, const char *buf, size_t n)
{
	int tls_closed = 0;

	if (c->encrypted) {
		int st;

		if (n && raw_append(c, buf, n) < 0)
			return -1;
		while (!c->established) {
			st = channel_handshake(c);
			if (st < 0) {
				/* no Noise handshake opens with '*' or a letter: a RESP
				 * client on the native door, the commonest mistake */
				unsigned char f = c->raw_len
					? (unsigned char)c->raw[0] : 0;

				if (f == '*' || (f >= 'A' && f <= 'Z') ||
				    (f >= 'a' && f <= 'z')) {
					pc_addr me;
					socklen_t ml = sizeof me;
					int lp = getsockname(c->fd,
						&me.sa, &ml) == 0
						? pc_addr_port(&me) : 0;

					if (conn_log_ok())
						LM_NOTICE("client %s sent a RESP "
							"command to the native door on "
							"port %d, which speaks the native "
							"protocol (Noise) - the RESP door "
							"is %s\n", pc_obs_conn_addr(c->obs),
							lp, pc_resp_door()
							? pc_resp_door()
							: "not configured");
					c->why = "RESP on the native door";
				} else if (f == PC_BIN_MAGIC) {
					/* a native client that has no
					 * secret: it skipped the handshake */
					if (conn_log_ok())
						LM_NOTICE("client %s sent a request "
							"in the clear to the native door, "
							"which needs the Noise handshake "
							"first - the client was given no "
							"client secret\n",
							pc_obs_conn_addr(c->obs));
					c->why = "request in the clear - no client secret";
				} else
					c->why = "handshake failed - no or wrong client secret";
				return -1;
			}
			if (st == 0)            /* need more handshake bytes */
				return 1;
			if (conn_flush(c) < 0)   /* send msg2 now */
				return -1;
			if (st == 2 && !c->raw_len)  /* msg2 out, the switch record due */
				return 1;
		}
		if (!c->encrypted) {         /* switched: the rest is plaintext */
			if (c->raw_len && in_append(c, c->raw, c->raw_len) < 0)
				return -1;
			c->raw_len = 0;
		} else {
			int rc;

			in_hold_serve = !n && c->ep < 0;
			rc = channel_records(c);
			in_hold_serve = 0;
			if (rc < 0)
				return -1;
		}
	} else if (c->tls) {               /* records in, plaintext to the parser */
		int rc;

		if (c->raw_len) {          /* records held while paused or parked (ur_hold) */
			size_t hl = c->raw_len;

			c->raw_len = 0;
			in_hold_serve = c->ep < 0;
			rc = pc_tls_input(c->tls, c->raw, hl, tls_plain, tls_wire, c, &c->why);
			in_hold_serve = 0;
			if (rc < 0)
				return -1;
			tls_closed = rc > 0;
		}
		rc = pc_tls_input(c->tls, buf, n, tls_plain, tls_wire, c, &c->why);
		if (rc < 0)
			return -1;
		tls_closed |= rc > 0;
		if (c->wire_off < c->wire_len && conn_flush(c) < 0)
			return -1;
		if (!pc_tls_up(c->tls))
			return 1;
	} else {
		if (n && in_append(c, buf, n) < 0)
			return -1;
	}
	if (process_plaintext(c) < 0)
		return -1;
	/* the client's close_notify: what it sent before is served, then the connection goes */
	if (tls_closed)
		c->close_after = 1;
	return 0;
}

/* an io_uring connection's input, served as the epoll loop serves a read; a QUIT closes
 * once its reply is out, @n == 0 serves what is held */
void ur_serve(struct pc_conn *c, const char *buf, size_t n)
{
	if (conn_take(c, buf, n) < 0)
		goto drop;
	if (conn_flush(c) < 0)
		goto drop;
	if (c->close_after && !c->out_len && c->wire_off >= c->wire_len) {
		if (!c->why)
			c->why = "quit";
		goto drop;
	}
	return;
drop:
	conn_destroy(c);
}

/* hold all a receive delivered to a paused or parked connection before its cancel took,
 * which can be more than one request's worth */
static int ur_hold(struct pc_conn *c, const char *buf, size_t n)
{
	int rec = c->encrypted || c->tls;  /* TLS bytes are records: raw, not input */
	char **b = rec ? &c->raw : &c->in;
	size_t *cap = rec ? &c->raw_cap : &c->in_cap;
	size_t *len = rec ? &c->raw_len : &c->in_len;
	int rc = buf_reserve(b, cap, *len, n, PC_MAX_REQ + 4 * PC_NOISE_MAXMSG +
	        PC_UR_HOLD_MAX);

	if (rc < 0) {
		c->why = rc == -2 ? "out of memory holding its input"
			: "input held while paused past its limit";
		return -1;
	}
	bufs_mark(c);
	memcpy(*b + *len, buf, n);
	*len += n;
	return 0;
}

/* one io_uring completion from the worker's loop; past PC_HS_PER_TURN (@hs) a handshake's
 * bytes are held and the connection parked, as epoll parks one, counted in @hs_deferred */
void pc_conn_ur_complete(uint64_t ud, int res, uint32_t flags, int *hs,
		unsigned int *hs_deferred)
{
	struct pc_conn *c = (struct pc_conn *)(uintptr_t)(ud & ~UR_OP_MASK);
	int more = (flags & PC_UR_CQE_F_MORE) != 0;

	if ((ud & UR_OP_MASK) == UR_OP_SEND) {
		c->ur_send = 0;
		c->ur_inflight--;
		if (c->dead) {                 /* the kernel is done with it */
			free(c->ur_wire_hold);
			c->ur_wire_hold = NULL;
		} else if (res < 0) {
			/* a kill (a slow subscriber) shuts the socket down, and the
			 * send in flight then fails: the kill's reason stands */
			if (!c->why)
				c->why = "write error";
			conn_destroy(c);
		} else {
			c->wire_off += (size_t)res;
			if (res > 0)
				c->out_progress = conn_now;
			if (c->wire_off >= c->wire_len) {
				c->wire_off = c->wire_len = 0;
				if (c->obs_pending) {
					c->obs_pending = 0;
					pc_obs_conn_pending(c->obs, 0);
				}
			}
			/* the rest, and whatever was staged meanwhile; a QUIT
			 * closes once all of it is out */
			if (conn_flush(c) < 0) {
				if (!c->why)
					c->why = "write error";
				conn_destroy(c);
			} else if (c->close_after && !c->out_len && !c->ur_send &&
			    c->wire_off >= c->wire_len) {
				if (!c->why)
					c->why = "quit";
				conn_destroy(c);
			}
		}
		ur_settle(c);
		return;
	}
	if ((ud & UR_OP_MASK) == UR_OP_POLLOUT) {
		c->ur_pollout = 0;
		c->ur_inflight--;
		/* poll's revents are epoll's bits; input is the receive's */
		if (!c->dead)
			pc_conn_event(c, res < 0 ? (uint32_t)EPOLLERR :
				(uint32_t)res & ~(uint32_t)EPOLLIN);
		ur_settle(c);
		return;
	}
	if (!more) {                       /* the receive has ended */
		c->ur_recv = 0;
		c->ur_cancel = 0;
		c->ur_inflight--;
	}
	if (res > 0 && (flags & PC_UR_CQE_F_BUFFER)) {
		uint16_t bid = PC_UR_CQE_BID(flags);
		const char *b = pc_ur_buf(ur_ring, bid);

		PC_IOSTAT_ADD(ur_recvs, 1);
		if (!c->dead) {
			c->last_io = conn_now;
			if (conn_input_off(c) || c->hs_parked) {
				if (ur_hold(c, b, (size_t)res) < 0)
					conn_destroy(c);
			} else if (pc_conn_hs_pending(c, EPOLLIN) &&
			    (*hs)++ >= PC_HS_PER_TURN) {
				if (ur_hold(c, b, (size_t)res) < 0)
					conn_destroy(c);
				else {
					pc_conn_hs_park(c);
					(*hs_deferred)++;
				}
			} else
				ur_serve(c, b, (size_t)res);
		}
		pc_ur_buf_return(ur_ring, bid);
	} else if (res == 0) {
		if (!c->dead)
			conn_destroy(c);       /* the peer closed */
	} else if (res < 0 && res != -ECANCELED && res != -ENOBUFS) {
		if (!c->dead) {
			c->why = "read error";
			conn_destroy(c);
		}
	}
	/* ended but wanted (out of buffers, a resume before the cancel's
	 * completion): armed again */
	if (!more && !c->dead)
		ur_events(c);
	ur_settle(c);
}

int pc_conn_event(struct pc_conn *c, uint32_t events)
{
	ssize_t n;
	char tmp[16384];
	int st;

	/* destroyed earlier in this turn, its event still in the batch */
	if (c->dead)
		return -1;
	c->last_io = conn_now;             /* not idle this second */
	if (events & (EPOLLHUP | EPOLLERR))
		goto drop;
	if (c->ep < 0)                     /* io_uring: its receive owns the input */
		events &= ~(uint32_t)EPOLLIN;

	if (events & EPOLLIN) {
		for (;;) {
			if (conn_input_off(c))
				break;                 /* its input waits in the socket */
			n = read(c->fd, tmp, sizeof tmp);
			PC_IOSTAT_ADD(reads, 1);
			if (n == 0)
				goto drop;
			if (n < 0) {
				if (errno == EAGAIN || errno == EWOULDBLOCK)
					break;
				c->why = "read error";
				goto drop;
			}
			st = conn_take(c, tmp, (size_t)n);
			if (st < 0)
				goto drop;
			if (st > 0) {              /* need more handshake bytes */
				if ((size_t)n < sizeof tmp)
					break;     /* none yet: they wake us */
				continue;
			}
			/* a short read took all the socket held, and the sockets are level-
			 * triggered: reading on for the EAGAIN costs every request a 2nd read() */
			if ((size_t)n < sizeof tmp)
				break;
		}
	}
	if (conn_flush(c) < 0)
		goto drop;
	if (c->close_after && !c->out_len && c->wire_off >= c->wire_len) {
		/* QUIT: reply flushed, close - unless a refusal already named the
		 * reason (max_clients, the not-a-frame line) */
		if (!c->why)
			c->why = "quit";
		goto drop;
	}
	return 0;
drop:
	conn_destroy(c);
	return -1;
}

/* the connection named by a verb - the same row CLIENT SETNAME fills */
void pc_conn_set_name(void *conn, const char *name, size_t n)
{
	struct pc_conn *c = conn;

	if (c && c->obs)
		pc_obs_conn_name(c->obs, name, n);
}

const char *pc_conn_who(void *conn, char *buf, size_t cap)
{
	struct pc_conn *c = conn;
	const char *addr = c && c->obs ? pc_obs_conn_addr(c->obs) : NULL;
	const char *nm = "";
	size_t nl = 0;

	if (c && c->obs)
		nm = pc_obs_conn_name_get(c->obs, &nl);
	if (nl)
		snprintf(buf, cap, "%.*s@%s", (int)nl, nm, addr ? addr : "?");
	else
		snprintf(buf, cap, "%s", addr ? addr : "a client");
	return buf;
}

int pc_conn_plain_auth(const void *conn)
{
	const struct pc_conn *c = conn;

	return c && c->plain_auth;
}

/* the peer of @conn as the CLIENT LIST row renders it */
const char *pc_conn_peer_text(void *conn)
{
	struct pc_conn *c = conn;

	return c && c->obs ? pc_obs_conn_addr(c->obs) : NULL;
}

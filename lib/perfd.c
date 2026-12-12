/* SPDX-License-Identifier: MIT
 * Copyright (c) 2026 Yury Kirsanov
 * Part of libperfd - see lib/LICENSE.  This file must stay
 * free of src/core includes; tools/sync-libperfd.sh exports
 * exactly the MIT set to consumers. */
/* perfd.c - libperfd (contract in perfd.h): replies go out in request order from a FIFO of ids,
 * out-of-order arrivals parked; JSON text exists only at the API edge, never on the wire. */
#include <errno.h>
#include <stdarg.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <arpa/inet.h>
#include <stdint.h>
#include <unistd.h>
#include <netdb.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/un.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <fcntl.h>
#include <pthread.h>
#include <sodium.h>

/* a handshake message's ceiling - the daemon refuses a larger frame (proto.c PC_HS_MAXFRAME); not
 * PC_NOISE_MAXMSG: two 64 KB stack buffers overflowed a musl thread's 128 KB stack */
#define PERFD_HS_MAX   2048
#define PERFD_XBUF     (2 + PC_NOISE_MAXPT + PC_NOISE_TAGLEN)

#include "../src/json.h"
#include "../src/ptree.h"             /* the tree codec, both ways */
#include "../src/pc_noise.h"
#include "perfd.h"
#include "perfd_push.h"                /* the UDP push datagram */
#include "../src/pc_slot.h"           /* the ONE key->slot function */
#include "../src/pc_mix.h"            /* ...and the ONE rendezvous mix */
#include "../src/pcaddr.h"            /* the ONE address type */

#define DEF_TIMEOUT_MS 5000
#define DEF_KEEPALIVE_S   30       /* TCP keepalive idle */
#define DEF_IDLE_PING_MS  30000    /* ping a standby idle this long */
#define DEF_UNAV_MS       2000     /* S536: a member marked silent stays so this long */
#define LOOK_QUIET_MS     100      /* look at a link this quiet before sending */
#define KEY_MAX  4096
/* no value ceiling here: the daemon is the authority on it, and a stale copy is how a client
 * starts refusing what the server accepts */

/* the binary frame constants, pinned to src/proto.h: the daemon is the authority, and the lib
 * includes no daemon-internal headers beyond json/ptree/noise */
#define BIN_MAGIC   0x9E
#define BIN_VER     0x01
#define BIN_REQ     1
#define BIN_RSP     2
#define BIN_NOTIFY  3
#define BIN_F_ERR   0x01
#define BIN_F_MOVED 0x02               /* [term u32][seq u32] trail the tree */
#define BIN_F_HINT  0x04               /* request: send a holder hint;
                                        * reply: [node u32][ttl u32] last */
#define HINT_TTL_UNKNOWN 0xFFFFFFFFu
#define HINT_SLOTS  4096               /* the holder table: */
#define HINT_WAYS   4                  /* 1024 sets of 4 */
#define BIN_HDR     16
#define BV_PING     1
#define BV_GET      2
#define BV_SET      3
#define BV_DEL      4
#define BV_EXISTS   5
#define BV_TTL      6
#define BV_EXPIRE   7
#define BV_ADD      8
#define BV_SUB      9
#define BV_SETNX    15
#define BV_SETXX    16
#define BV_RLHIT    17                 /* ADD's layout, never replayed */
#define BV_HCMD     18                 /* any H command, never replayed */
#define BV_CMD      19                 /* [mlen u8][method][tree?] */
#define BIN_MAX_RSP (16u << 20)        /* reply payload sanity ceiling */
#define PERFD_KEEP_BUF (1u << 20)      /* a reply buffer larger than this is not kept */

/* the keys whose JSON value is a DOCUMENT at the API edge: it travels as one bulk of its JSON
 * text, whatever its type (jset's and jarrappend's val) */
static const char *const DOC_KEYS[] = { "val", NULL };

struct early {
	unsigned long long id;
	char *result;                  /* NULL = the error below applies */
	size_t rlen;                   /* payload length (a tree is not NUL-safe) */
	char err[256];
	struct early *next;
};

/* bounded by construction: a 50-node fleet with 1000 clients must not
 * become 50k sockets, so a client keeps a SUBSET */
#define PERFD_MAX_MEMBERS 64
#define PERFD_MAX_SPARES  8
#define PERFD_MAX_SECRETS 8
/* the owner-selection contract this client implements; a mismatch with the daemon's turns
 * routing OFF rather than routing wrongly */
#define PERFD_ROUTE_ALGO "hrw-slot16k-v1"   /* must equal PC_ROUTE_ALGO */
/* must equal PC_CL_EPOCH: a daemon announcing another epoch may mean something else by the same
 * bytes, so routing turns OFF and the daemon forwards; only 4 is routed by */
#define PERFD_WIRE_EPOCH 4

/* one entry of the holder table - which node answered for a key
 * (by a 64-bit hash of collection and key), until when (ms, 0 = no TTL) */
struct hint_e {
	unsigned long long h;
	long long deadline_ms;
	int node;
};

struct perfd {
	int fd;
	int encrypted;
	int want_enc;                  /* opts.encrypt - never ask for plaintext */
	int poisoned;
	int eager_push;                /* opts.eager_push: write per submit */
	char *enable_sec;              /* the privilege secret this
	                                * handle raised with, NULL = none */
	int enable_due;                /* ...to raise again before the next
	                                * call: the connection changed */
	int in_replay;                 /* that raise is in progress */
	char *conn_name;               /* opts.name, NULL = unnamed */
	int name_due;                  /* ...to send before the next call */
	int io_ms;
	int call_ms;                   /* opts.call_timeout_ms normalised, 0 = no bound */
	long long deadline_ms;         /* the blocking collect's, 0 = none running */
	struct pc_cipherstate cs_send, cs_recv;
	char err[256];
	int err_kind;                  /* PERFD_E_* of err */

	unsigned long long next_id;

	char *rbuf;                    /* the decrypted/received stream */
	size_t rlen, rcap;
	/* one transport record's scratch (fill's ciphertext or send_bytes' record, never both): 64 KB
	 * on the heap at the first encrypted transfer - on the stack it overflowed musl's */
	uint8_t *xbuf;
	size_t roff;                    /* consumed prefix; see take_msg */
	/* a blocking call's reply is BORROWED from rsc until the next collect, so a warm call allocates
	 * nothing; own_reply wants a malloc'd copy (learn_members runs mid-call); wsc: request scratch */
	char *rsc;
	size_t rscap;
	int own_reply;
	unsigned char *wsc;
	size_t wscap;
	struct pc_tn *tvn;             /* the reply reader's node array, lent */
	int tvcap;                     /* to each parse and taken back */

	char *q;                       /* queued (pipelined) request bytes */
	size_t qlen, qcap;
	int q_secret;                  /* q holds an enable frame: wiped once it is sent or dropped */
	unsigned long long *ids;       /* FIFO of ids awaiting replies */
	int nids, idhead, idcap;

	struct early *early;
	unsigned long long stray_replies;      /* replies no request waited for, dropped */

	perfd_notify_cb ncb;
	void *nctx;
	int in_call;                   /* a blocking call is running */
	int hook_refuses;              /* the hook runs inside one: calls back are refused */
	char *nj;                      /* the hook's JSON, rendered from the
	                                * NOTIFY tree; reused */
	size_t njcap;

	/* cluster awareness: a SPARE is a fully-formed handle, so a failover adopts its connection - no
	 * reconnect, no handshake.  Children carry none of this. */
	int is_child;
	int worker_bal;                /* redial off a crowded worker */
	int pin;                       /* never moves off the dialled node */
	int policy;
	int want_spares;
	int refresh_ms;
	long long next_refresh_ms;
	struct pd_member {
		char addr[46];
		int port, node, master, free_mb, total_mb;
		int down;              /* failed: do not re-pick immediately */
		/* a node still replaying its WAL may hold keys deleted while it was down, so it refuses data and
		 * is skipped; 1 for a daemon too old to send the field, as the peer plane reads READY */
		int ready;
		int draining;          /* ready, but being emptied: no new traffic */
		/* S537: the fleet's verdict finds its link lossy - still READY and serving, so
		 * routed to for the keys only it holds, but the last choice where there is one */
		int degraded;
		int returning;         /* was down, then answered as not serving: a recovery when it serves */
		char why[64];          /* this handle's last failed dial to it, "" = none */
		/* S536: silent until then (ms clock, 0 = not marked) - a reply naming it "owner
		 * unavailable", or a call whose link to it died: its keys fail at once, nothing sent */
		long long unav_until_ms;
		long long retry_ms;    /* next background re-dial */
		int backoff_ms;        /* 1 s doubling to 30 s */
	} mem[PERFD_MAX_MEMBERS];
	long long next_recover_ms;     /* the recovery scan runs <= 1/s */
	int active_stale;              /* the active member was expelled -
	                                * fail over before the next request */
	unsigned long long recovered;  /* members brought back */
	/* a spreading handle's move to a member that came up, drawn once */
	int spread_due, spread_node, spread_drawn, spread_left;
	long long spread_next_ms, spread_until_ms, spread_drawn_ms;
	int ps_subs;                   /* the daemon's count: subscribed here, so it stays */
	int nmem;
	int active_node;
	perfd_t *spare[PERFD_MAX_SPARES];
	int nspare;
	/* standbys being dialled; no caller waits for them */
	struct pd_dial {
		perfd_t *c;
		int node, arm, tries, secn;
		long long until_ms;
	} dial[PERFD_MAX_SPARES];
	int ndial;
	char srv_version[32];          /* from the members reply, "" = not learned */
	unsigned int rr;               /* round-robin cursor (random start) */
	unsigned long long failovers;
	/* liveness */
	int keepalive_s, idle_ping_ms;     /* 0 = off, after normalisation */
	long long last_reply_ms;           /* this link's last accepted reply */
	long long next_ping_ms;            /* the idle-ping scan runs <= 1/s */
	unsigned long long pings, pings_failed;
	int io_silent;                     /* a read or write ran out its timeout */
	int reply_late;                    /* the last one-shot went out and its reply did not come */
	/* per-key routing: route_ok only when the cluster declared an algorithm we implement AND
	 * a mode worth routing */
	int route_ok, route_want, route_cport;
	int route_epoch;              /* what the daemon last announced */
	/* the stamp of the map the member list was learned under,
	 * and the stamp the last forwarded reply on THIS link carried */
	unsigned int map_term, map_seq, hint_term, hint_seq;
	int map_known, hint_seen, ignore_push;
	long long hint_next_ms;
	unsigned long long moved_hints;
	int learning, learned_async;   /* async fleet discovery */
	long long async_learn_ms;      /* the next one, at refresh_ms */
	unsigned long long route_missed;   /* owner known, not connected */
	/* proxy holder hints: hh_* is what the LAST reply on this link carried, hints the per-key table
	 * (the parent's, route_hints only), want_hh asks the daemon for hints */
	int route_hints, want_hh, hh_got, hh_node;
	unsigned int hh_ttl;
	struct hint_e *hints;
	unsigned long long hint_hits, hint_stale;
	int hinted;                        /* the node route_pick chose by a
	                                    * hint for the current call, or 0 */
	int route_k;                       /* the fleet's copy factor (routing.replicas); 1 for
	                                    * shard and for a daemon that does not publish it */
	int route_strict;                  /* shard or spread: only a key's holders can answer it */
	/* S536: how long a mark lasts (0 = never marked), the latest mark's end (0 = none live, so a
	 * call looks no further), the member whose link died under the call now running, and the
	 * calls failed at once on a mark */
	int unav_ms;
	long long unav_max;
	int unav_dead;
	unsigned long long unav_fast;
	/* the options spares are opened with - the secrets are copied, so
	 * the caller's array need not outlive the handle */
	char *sec[PERFD_MAX_SECRETS + 1];
	int nsec;
	int o_connect_ms, o_io_ms;

	/* event-loop surface: on every handle, inert unless perfd_connect_async() made it */
	int async;
	int st;                        /* enum perfd_state */
	int hs_stage;                  /* see PD_HS_* */
	int hs_sec;                    /* which secret is being tried */
	struct pc_handshake hs;
	char *w;                       /* bytes owed to the socket */
	size_t wlen, wcap, woff;
	char *wst;                     /* plaintext staged for one seal a push */
	size_t wstlen, wstcap;
	int w_secret;                  /* w or wst holds an enable frame's plaintext until it drains */
	char *cin;                     /* ciphertext not yet a whole record */
	size_t cinlen, cincap;
	struct pd_call {               /* id -> who asked */
		unsigned long long id;
		perfd_reply_cb cb;
		void *ctx;
		int render;            /* 1 = the reply tree goes to the callback as
		                        * JSON text (perfd_submit); 0 = the raw payload */
	} *calls;
	int ncalls, callcap;
	unsigned long long fire_id;    /* the request whose callback runs now: a callback the
	                                * library shares between requests tells them apart by it */
	/* library calls under way that can run the caller's callbacks; perfd_free inside one only marks */
	int disp, free_req;
	char ahost[256];
	int aport;
	struct pd_udp *udp;            /* pushes over UDP, or NULL */
	/* a call never replayed on a failover whatever its method (a conditional jset) */
	int once;
	/* the member list's fingerprint, and the count of its changes (perfd_fleet_changes) */
	unsigned long long fleet_fp, fleet_changes;
	unsigned int fork_gen;         /* g_fork_gen when made: see pd_forked */
};

/* usable = reachable AND willing: `down` is what THIS client saw, `ready` what the fleet says;
 * both gate every selection, so a recovering node is skipped rather than dialled and refused */
static int pd_usable(const struct pd_member *m)
{
	return !m->down && m->ready;
}

/* where a spreading handle may go: known members in any other state stay known */
static int pd_spreadable(const struct pd_member *m)
{
	return pd_usable(m) && !m->draining;
}

/* where a choice goes first (S537): a serving member the fleet does not find lossy.  A degraded
 * one is still taken when no other serving member is there to take */
static int pd_preferred(const struct pd_member *m)
{
	return pd_spreadable(m) && !m->degraded;
}

static struct pd_member *member_of(perfd_t *p, int node)
{
	int i;

	for (i = 0; i < p->nmem; i++)
		if (p->mem[i].node == node)
			return &p->mem[i];
	return NULL;
}

static void notify_internal(perfd_t *p, const unsigned char *tree, size_t n);
static void notify_hook(perfd_t *p, const unsigned char *tree, size_t n);
static int failover(perfd_t *p);
static void spread_arm(perfd_t *p, const struct pd_member *m);
static int spare_for(perfd_t *p, int node);
static int conn_where(perfd_t *p, int *mine, int *least, int *workers, int *serving);
static int state_usable(const char *s, int sl);
static void spread_leave(perfd_t *p);
static void udp_drop(perfd_t *p, int pruned);
static void udp_lost(perfd_t *p);
static void fleet_seen(perfd_t *p);
static long long now_ms_lib(void);
static int async_refused(perfd_t *p);
/* async connect/handshake progression */
#define PD_HS_TCP     0            /* connect() outstanding */
#define PD_HS_SEND    1            /* msg1 built, still going out */
#define PD_HS_WAIT    2            /* msg1 sent, msg2 not yet complete */
#define PD_HS_DONE    3

/* perfd_error(NULL) and perfd_error_kind(NULL), one per thread: a handle's own re-dials write them
 * too, and two threads re-dialling at once must not read each other's text */
static __thread char g_connect_err[256];
static __thread int g_connect_kind;

const char *perfd_version(void)
{
	return PERFD_VERSION;
}

/* every error says what KIND it is (PERFD_E_*): callers and bindings branch on that, never on
 * the text */
static int errk(perfd_t *p, int kind, const char *fmt, ...)
{
	va_list ap;

	va_start(ap, fmt);
	/* textbook va_start/vsnprintf/va_end; the checker misfires on the
	 * ternary in the first argument */
	/* NOLINTNEXTLINE(clang-analyzer-valist.Uninitialized) */
	vsnprintf(p ? p->err : g_connect_err,
		sizeof ((perfd_t *)0)->err, fmt, ap);
	va_end(ap);
	if (p)
		p->err_kind = kind;
	else
		g_connect_kind = kind;
	return -1;
}

/* a secret's heap copy, wiped before it goes back to the allocator: a later block, or a core
 * file, must not hold it */
static void sec_free(char *s)
{
	if (s) {
		sodium_memzero(s, strlen(s));
		free(s);
	}
}

/* every socket the library opens is close-on-exec: a program that execs must not hand its
 * connections (and the daemon's client slots behind them) to whatever it runs */
static int pd_socket(int family, int type)
{
#ifdef SOCK_CLOEXEC
	return socket(family, type | SOCK_CLOEXEC, 0);
#else
	int fd = socket(family, type, 0);

	if (fd >= 0)
		(void)fcntl(fd, F_SETFD, FD_CLOEXEC);
	return fd;
#endif
}

/* a fork() child shares the parent's sockets and its Noise nonce counters: both would seal with the
 * same nonces and read each other's replies.  A handle keeps the fork generation it was made in, and
 * a call from a later one - a forked child - is refused; perfd_free there only lets go of the copy.
 * A counter bumped by an atfork handler, not getpid(), which is a system call on every request */
static unsigned int g_fork_gen;
static pthread_once_t g_fork_once = PTHREAD_ONCE_INIT;

static void fork_gen_child(void)
{
	g_fork_gen++;
}

static void fork_gen_once(void)
{
	pthread_atfork(NULL, NULL, fork_gen_child);
}

static int pd_forked(perfd_t *p)
{
	if (p->fork_gen == g_fork_gen)
		return 0;
	return errk(p, PERFD_E_STATE, "this handle belongs to the process that opened it - a forked "
		"child dials its own (perfd_free on the inherited one is safe)");
}

/* the daemon's words when the only node that can hold a key is silent (S536): "owner unavailable
 * (node N)" */
#define UNAV_WORDS "owner unavailable (node "
/* a mark the fleet pushed ("state unavailable"): held until the fleet says the node serves */
#define UNAV_PUSHED 0x7fffffffffffffffLL

/* a daemon's error frame: refusals a client may retry later or elsewhere are REFUSED, the rest
 * SERVER; "forward failed" is answered before the forward is sent - nothing applied.  A silent
 * owner is UNAVAILABLE: retried elsewhere it would only be refused again, nobody else holds it */
static int server_kind(const char *msg)
{
	static const char *const refusals[] = {
		"max number of clients", "node is not READY", "refuses writes",
		"cluster busy", "parked-request table full", "node is FAILED",
		"node is HEALING", "forward failed", NULL };
	int i;

	if (msg && !strncmp(msg, UNAV_WORDS, sizeof UNAV_WORDS - 1))
		return PERFD_E_UNAVAILABLE;
	for (i = 0; msg && refusals[i]; i++)
		if (strstr(msg, refusals[i]))
			return PERFD_E_REFUSED;
	return PERFD_E_SERVER;
}

const char *perfd_error(const perfd_t *p)
{
	return p ? p->err : g_connect_err;
}

int perfd_error_kind(const perfd_t *p)
{
	return p ? p->err_kind : g_connect_kind;
}

/* the body lives in parts, one translation unit, included in this order */
#include "perfd-io.inc"
#include "perfd-request.inc"
#include "perfd-fleet.inc"
#include "perfd-members.inc"
#include "perfd-call.inc"
#include "perfd-pubsub.inc"
#include "perfd-verbs.inc"
#include "perfd-connect.inc"
#include "perfd-async.inc"
#include "perfd-url.inc"
#include "perfd-fleetinfo.inc"
#include "perfd-exec.inc"

#include "perfd-apool.inc"

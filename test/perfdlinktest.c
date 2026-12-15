/* SPDX-License-Identifier: GPL-2.0-or-later */
/* perfdlinktest.c - libperfd's per-connection state, from inside (perfd.c compiled in): what a
 * replaced link leaves behind, what an async handle keeps, what one frame may carry, what a
 * refused async handshake says, a node's refusal before the handshake, a silent owner's mark, a
 * degraded member's place (S537). */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <sys/resource.h>
#include <signal.h>
#include <unistd.h>
#ifdef __GLIBC__
#include <malloc.h>
#endif
#include <pthread.h>
#include <sodium.h>
/* the seams for an allocation that fails: perfd.c's reallocs, or its mallocs, while the flag is set */
static int realloc_fails, malloc_fails;
static void *test_realloc(void *q, size_t n)
{
	return realloc_fails ? NULL : realloc(q, n);
}
static void *test_malloc(size_t n)
{
	return malloc_fails ? NULL : malloc(n);
}
/* the seam for what a freed block still holds: a block the test names is copied as perfd.c frees it */
static const void *free_watch[2];
static unsigned char *free_snap[2];
static size_t free_snaplen[2];
static void test_free(void *q)
{
	int i;

	for (i = 0; q && i < 2; i++)
		if (q == free_watch[i] && free_snap[i]) {
			memcpy(free_snap[i], q, free_snaplen[i]);
			free_watch[i] = NULL;
		}
	free(q);
}
#define realloc(q, n) test_realloc((q), (n))
#define malloc(n) test_malloc(n)
#define free(q) test_free(q)
#include "perfd.c"
#undef realloc
#undef malloc
#undef free

/* keep a copy of block @q's first @n bytes as it is freed, in slot @i */
static void watch(int i, const void *q, size_t n)
{
	free(free_snap[i]);
	free_snap[i] = calloc(1, n);
	free_snaplen[i] = free_snap[i] ? n : 0;
	free_watch[i] = q;
}

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

static int holds(const char *b, size_t n, const char *s)
{
	size_t l = strlen(s), i;

	for (i = 0; i + l <= n; i++)
		if (!memcmp(b + i, s, l))
			return 1;
	return 0;
}

static void cb_count(char *result, size_t len, const char *errmsg, void *ctx)
{
	(void)len;
	(void)errmsg;
	free(result);
	(*(int *)ctx)++;
}

/* one wire frame into @b: header, then @n bytes of body */
static size_t frame(unsigned char *b, int type, unsigned long long id, const void *body, size_t n)
{
	b[0] = BIN_MAGIC;
	b[1] = BIN_VER;
	b[2] = (unsigned char)type;
	b[3] = 0;
	wle32(b + 4, (unsigned int)n);
	wle64(b + 8, id);
	memcpy(b + BIN_HDR, body, n);
	return BIN_HDR + n;
}

struct hk {
	perfd_t *p;
	int calls, depth, rc, kind;
};

/* a pub/sub handler that uses the handle it was called from */
static void hook_calls_back(const char *json, size_t len, void *ctx)
{
	struct hk *h = ctx;

	(void)json;
	(void)len;
	h->calls++;
	if (h->depth)
		return;                        /* the test's own stop to an unbounded recursion */
	h->depth++;
	h->rc = perfd_ping(h->p);
	h->kind = perfd_error_kind(h->p);
	h->depth--;
}

struct hg {
	perfd_t *p;
	int n, rc;
	char f2[8];
};

/* a field callback that looks something up on the handle it was called from */
static int hg_calls_back(void *ctx, const char *f, size_t fl, const void *v, size_t vl)
{
	struct hg *h = ctx;

	(void)v;
	(void)vl;
	if (++h->n == 1)
		h->rc = perfd_get(h->p, "c", "other", NULL, NULL, NULL);
	else if (fl < sizeof h->f2) {
		memcpy(h->f2, f, fl);
		h->f2[fl] = 0;
	}
	return 0;
}

static void on_alarm(int sig)
{
	(void)sig;
}

struct hget {
	perfd_t *p;
	int calls, rc, kind;
};

/* a pub/sub handler that reads a key on the handle it was called from */
static void hook_gets(const char *json, size_t len, void *ctx)
{
	struct hget *h = ctx;
	void *v = NULL;
	size_t vl = 0;

	(void)json;
	(void)len;
	if (h->calls++)
		return;
	h->rc = perfd_get(h->p, "c", "nested", &v, &vl, NULL);
	h->kind = perfd_error_kind(h->p);
	free(v);
}

/* a TCP listener on 127.0.0.1 and its port: a connect to it starts (and lands) at once */
static int listen_local(int *port)
{
	struct sockaddr_in sa;
	socklen_t sl = sizeof sa;
	int fd = socket(AF_INET, SOCK_STREAM, 0);

	memset(&sa, 0, sizeof sa);
	sa.sin_family = AF_INET;
	sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	if (fd < 0 || bind(fd, (struct sockaddr *)&sa, sizeof sa) != 0 || listen(fd, 16) != 0 ||
	    getsockname(fd, (struct sockaddr *)&sa, &sl) != 0) {
		if (fd >= 0)
			close(fd);
		return -1;
	}
	*port = ntohs(sa.sin_port);
	return fd;
}

/* a membership push, as the daemon sends it */
static void push_member(perfd_t *p, const char *ev, const char *addr, int port, int node,
		const char *st)
{
	struct pc_tw w;

	pc_tw_init(&w, NULL, 0);
	pc_tw_map(&w);
	pc_tw_key(&w, "notify");
	pc_tw_str(&w, "membership");
	pc_tw_key(&w, "event");
	pc_tw_str(&w, ev);
	pc_tw_key(&w, "addr");
	pc_tw_str(&w, addr);
	pc_tw_key(&w, "port");
	pc_tw_i64(&w, port);
	pc_tw_key(&w, "node");
	pc_tw_i64(&w, node);
	pc_tw_key(&w, "state");
	pc_tw_str(&w, st);
	pc_tw_end(&w);
	notify_internal(p, w.b, w.n);
	pc_tw_free(&w);
}

/* a members reply: @nfill items that are not members, then nodes @nodes[0..nn) at 10.9.0.<node>,
 * each in state @st */
static void members_tree(struct pc_tw *w, int nfill, const int *nodes, int nn, const char *st)
{
	int i;

	pc_tw_init(w, NULL, 0);
	pc_tw_map(w);
	pc_tw_key(w, "version");
	pc_tw_str(w, "0.7.5");
	pc_tw_key(w, "members");
	pc_tw_arr(w);
	for (i = 0; i < nfill; i++)
		pc_tw_i64(w, i);
	for (i = 0; i < nn; i++) {
		char a[32];

		snprintf(a, sizeof a, "10.9.0.%d", nodes[i]);
		pc_tw_map(w);
		pc_tw_key(w, "addr");
		pc_tw_str(w, a);
		pc_tw_key(w, "port");
		pc_tw_i64(w, 7000 + nodes[i]);
		pc_tw_key(w, "node");
		pc_tw_i64(w, nodes[i]);
		pc_tw_key(w, "state");
		pc_tw_str(w, st);
		pc_tw_end(w);
	}
	pc_tw_end(w);
	pc_tw_end(w);
}

/* S536: a stub node on the far end of a link - reads one request frame, answers it with @body
 * (@flags: BIN_F_ERR for an error frame), and says it saw one */
struct stub {
	int fd, flags, got;
	const char *body;
	size_t n;
};

static int read_all(int fd, unsigned char *b, size_t n)
{
	while (n) {
		ssize_t r = read(fd, b, n);

		if (r <= 0)
			return -1;
		b += r;
		n -= (size_t)r;
	}
	return 0;
}

static void *stub_answer(void *arg)
{
	struct stub *s = arg;
	unsigned char h[BIN_HDR], b[4096], out[512];
	unsigned int pl;
	size_t w;

	if (read_all(s->fd, h, BIN_HDR) != 0)
		return NULL;
	pl = rle32((const char *)h + 4);
	if (pl > sizeof b || read_all(s->fd, b, pl) != 0)
		return NULL;
	s->got = 1;
	w = frame(out, BIN_RSP, rle64((const char *)h + 8), s->body, s->n);
	out[3] = (unsigned char)s->flags;
	if (write(s->fd, out, w) != (ssize_t)w)
		s->got = -1;
	return NULL;
}

/* nothing waiting at @fd: a call that was refused sent no byte */
static int quiet(int fd)
{
	char c;

	return recv(fd, &c, 1, MSG_DONTWAIT | MSG_PEEK) == -1 && (errno == EAGAIN || errno == EWOULDBLOCK);
}

/* a routing shard handle on node 1 of three (10.9.0.1-3, client ports 7001-7003) */
static void shard3(perfd_t *p)
{
	int i;

	p->route_ok = 1;
	p->route_strict = 1;
	p->route_k = 1;
	p->route_cport = 7000;
	p->nmem = 3;
	for (i = 0; i < 3; i++) {
		snprintf(p->mem[i].addr, sizeof p->mem[i].addr, "10.9.0.%d", i + 1);
		p->mem[i].port = 7001 + i;
		p->mem[i].node = i + 1;
		p->mem[i].ready = 1;
	}
	p->active_node = 1;
}

/* a key whose owner is node @node, into @k */
static int key_of(perfd_t *p, int node, char *k, size_t cap)
{
	int i, o;

	for (i = 0; i < 1000; i++) {
		snprintf(k, cap, "k%d", i);
		o = route_rank_nth(p, "c", k, 0);
		if (o >= 0 && p->mem[o].node == node)
			return 0;
	}
	return -1;
}

/* a membership push as a NOTIFY frame on the wire, into @b */
static size_t push_frame(unsigned char *b, size_t cap, const char *ev, const char *addr, int port,
		int node, const char *st)
{
	struct pc_tw w;
	size_t n = 0;

	pc_tw_init(&w, NULL, 0);
	pc_tw_map(&w);
	pc_tw_key(&w, "notify");
	pc_tw_str(&w, "membership");
	pc_tw_key(&w, "event");
	pc_tw_str(&w, ev);
	pc_tw_key(&w, "addr");
	pc_tw_str(&w, addr);
	pc_tw_key(&w, "port");
	pc_tw_i64(&w, port);
	pc_tw_key(&w, "node");
	pc_tw_i64(&w, node);
	pc_tw_key(&w, "members");
	pc_tw_i64(&w, 3);
	pc_tw_key(&w, "state");
	pc_tw_str(&w, st);
	pc_tw_end(&w);
	if (pc_tw_done(&w) == 0 && BIN_HDR + w.n <= cap)
		n = frame(b, BIN_NOTIFY, 0, w.b, w.n);
	pc_tw_free(&w);
	return n;
}

static void cb_err(char *result, size_t len, const char *errmsg, void *ctx)
{
	char *e = ctx;

	(void)len;
	free(result);
	snprintf(e, 128, "%s", errmsg ? errmsg : "");
}

/* a failed connect's reason, written from another thread */
static void *other_thread_fails(void *arg)
{
	(void)arg;
	errk(NULL, PERFD_E_AUTH, "the other thread's failure");
	return NULL;
}

static perfd_t *mk(void)
{
	perfd_opts o = PERFD_OPTS_INIT;

	o.spares = PERFD_SPARES_NONE;
	return pd_alloc(&o);
}

int main(void)
{
	printf("--- A. a replaced connection takes the replies parked on it along\n");
	{
		perfd_t *p = mk(), *s = mk();
		char *out = NULL;
		size_t n = 0;
		int rc;

		/* a pipeline on the old link: 5002 and 5003 overtook 5001 and were parked, then it died */
		p->next_id = 5100;
		push_id(p, 5002);
		push_id(p, 5003);
		park_msg(p, 5002, "stale-5002", 10, "");
		park_msg(p, 5003, "stale-5003", 10, "");
		s->next_id = 2;                /* the standby's counter: a ping and a conninfo */
		adopt_conn(p, s);
		CHK(p->early == NULL, "A1 no reply parked on the dead link survives adopt_conn");
		CHK(p->next_id >= 5100, "A2 the id counter does not go back below the dead link's (%llu)",
			p->next_id);
		/* the new link's request that gets the number 5002 is not answered from the dead link */
		push_id(p, 5002);
		rc = collect_head(p, &out, &n);
		CHK(rc != 0 || n != 10 || memcmp(out, "stale-5002", 10),
			"A3 a request numbered 5002 on the new link is not handed the old link's reply");
		perfd_free(s);
		perfd_free(p);
	}

	printf("--- B. an async handle keeps no blocking FIFO\n");
	{
		perfd_t *p = mk();
		int i, ok = 0;

		p->async = 1;                  /* as perfd_connect_async makes it */
		for (i = 0; i < 1000; i++) {
			if (enqueue_bin(p, BV_GET, "c", "k", NULL, 0, 0, 0) == 0)
				ok++;
			p->qlen = 0;           /* as submit_framed hands the frame on */
		}
		CHK(ok == 1000, "B1 1000 binary requests framed on an async handle");
		CHK(p->nids == 0, "B2 none of them is on the blocking collector's id FIFO (%d are)",
			p->nids);
		for (i = 0; i < 10; i++) {
			enqueue_cmd(p, "ping", NULL, 0);
			p->qlen = 0;
		}
		CHK(p->nids == 0, "B3 nor a command request (%d)", p->nids);
		perfd_free(p);
	}

	printf("--- C. a ping on a route_hints handle\n");
	{
		perfd_opts o = PERFD_OPTS_INIT;
		perfd_t *p;
		pid_t pid;
		int st = -1;

		o.route_hints = 1;
		p = pd_alloc(&o);
		CHK(p && p->route_hints, "C1 the handle keeps a holder table");
		/* what bin_roundtrip does after the pong: PING carries neither collection nor key */
		fflush(stdout);
		pid = fork();
		if (pid == 0) {
			hint_after(p, p, BV_PING, NULL, NULL, 0, "\x01", 1);
			_exit(0);
		}
		if (pid > 0)
			waitpid(pid, &st, 0);
		CHK(pid > 0 && WIFEXITED(st) && WEXITSTATUS(st) == 0,
			"C2 the reply to a ping is not hashed as a key (signal %d)",
			pid > 0 && WIFSIGNALED(st) ? WTERMSIG(st) : 0);
		perfd_free(p);
	}

	printf("--- D. one frame is at most the daemon's 1 MiB (PC_MAX_REQ)\n");
	{
		perfd_t *p = mk();
		size_t fixed = 1 + 3 + 8 + 1 + 1;      /* verb, cn/kn, ttl, "c", "k" */
		size_t at = (1u << 20) - fixed;
		char *v = calloc(1, at + 2);
		unsigned long long id0;

		CHK(v && enqueue_bin(p, BV_SET, "c", "k", v, at, 0, 0) == 0,
			"D1 a SET whose frame is exactly 1 MiB is framed");
		p->qlen = 0;
		p->nids = p->idhead = 0;
		id0 = p->next_id;
		CHK(v && enqueue_bin(p, BV_SET, "c", "k", v, at + 1, 0, 0) != 0 &&
			perfd_error_kind(p) == PERFD_E_ARG,
			"D2 one byte more is refused as an argument error, not sent to cost the link (%s)",
			perfd_error(p));
		CHK(p->qlen == 0 && p->nids == 0 && !p->poisoned && p->next_id == id0,
			"D3 and nothing of it was queued, numbered or poisoned");
		free(v);
		perfd_free(p);
	}

	printf("--- E. the enable secret never crosses a plaintext link\n");
	{
		static const char *const secs[] = { "client-secret", NULL };
		perfd_opts o = PERFD_OPTS_INIT;
		perfd_t *p;
		struct pc_tw w;
		char *out = NULL, seen[4096];
		size_t n = 0;
		ssize_t got;
		int sv[2] = { -1, -1 }, rc;

		o.spares = PERFD_SPARES_NONE;
		o.secrets = secs;
		p = pd_alloc(&o);
		/* a link authenticated by the handshake and then granted plaintext (encrypted 0): what a
		 * failover can adopt, or what perfd_command("enable") is called on */
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "E1 a plaintext link");
		p->fd = sv[0];
		shutdown(sv[1], SHUT_WR);              /* the peer answers nothing */
		CHK(json_to_tree(p, "{\"secret\":\"the-enable-secret\"}", &w) == 0, "E2 the params");
		rc = roundtrip_once(p, "enable", w.b, w.n, &out, &n);
		fcntl(sv[1], F_SETFL, O_NONBLOCK);
		got = read(sv[1], seen, sizeof seen);
		CHK(rc != 0 && perfd_error_kind(p) == PERFD_E_STATE,
			"E3 enable on it is refused as a state error (%s)", perfd_error(p));
		CHK(got <= 0 || !holds(seen, (size_t)got, "the-enable-secret"),
			"E4 and the secret was not written to the link (%zd bytes were)", got);
		pc_tw_free(&w);
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- F. an async handshake the daemon drops is an auth failure, not a transport one\n");
	{
		static const char *const secs[] = { "old-secret", "new-secret", NULL };
		perfd_opts o = PERFD_OPTS_INIT;
		perfd_t *p, *q;
		int sv[2] = { -1, -1 }, rc;

		o.spares = PERFD_SPARES_NONE;
		o.secrets = secs;
		p = pd_alloc(&o);
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "F1 a link");
		/* what perfd_connect_async leaves once msg1 is out: waiting for msg2 */
		p->async = 1;
		p->st = PERFD_ST_CONNECTING;
		p->hs_stage = PD_HS_WAIT;
		p->fd = sv[0];
		fcntl(sv[0], F_SETFL, O_NONBLOCK);
		close(sv[1]);                  /* the daemon closes on a msg1 its secrets cannot open */
		rc = perfd_read_ready(p);
		CHK(rc == -1 && perfd_state(p) == PERFD_ST_FAILED && perfd_error_kind(p) == PERFD_E_AUTH,
			"F2 the handle fails as PERFD_E_AUTH (kind %d: %s)", perfd_error_kind(p), perfd_error(p));
		CHK(p->hs_sec == 0, "F3 having tried secret 0 (%d)", p->hs_sec);
		CHK(perfd_secret_index(p) == 0, "F3b perfd_secret_index says so (%d)", perfd_secret_index(p));
		/* the caller's next dial: the list from the secret after the one tried */
		o.secrets = secs + perfd_secret_index(p) + 1;
		q = pd_alloc(&o);
		CHK(q && q->nsec == 1 && !strcmp(q->sec[0], "new-secret"), "F4 the next dial tries new-secret");
		perfd_free(q);
		perfd_free(p);

		o.secrets = secs;
		p = pd_alloc(&o);
		sv[0] = sv[1] = -1;
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "F5 a link");
		p->async = 1;
		p->st = PERFD_ST_READY;        /* past the handshake a close is the link's */
		p->hs_stage = PD_HS_DONE;
		p->fd = sv[0];
		fcntl(sv[0], F_SETFL, O_NONBLOCK);
		close(sv[1]);
		rc = perfd_read_ready(p);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_TRANSPORT,
			"F6 a ready link the daemon closes stays PERFD_E_TRANSPORT (kind %d)", perfd_error_kind(p));
		perfd_free(p);
	}

	printf("--- G. an async write to a peer that closed fails the handle, it does not raise SIGPIPE\n");
	{
		perfd_t *p = mk();
		int sv[2] = { -1, -1 }, st = -1;
		pid_t pid;

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "G1 a link");
		p->async = 1;
		p->st = PERFD_ST_READY;
		p->hs_stage = PD_HS_DONE;
		p->fd = sv[0];
		close(sv[1]);
		fflush(stdout);
		pid = fork();
		if (pid == 0) {
			signal(SIGPIPE, SIG_DFL);      /* a host program that never ignored it */
			_exit(wbuf_put(p, "x", 1) == 0 && wbuf_push(p) < 0 ? 0 : 1);
		}
		if (pid > 0)
			waitpid(pid, &st, 0);
		CHK(pid > 0 && WIFEXITED(st) && WEXITSTATUS(st) == 0,
			"G2 wbuf_push returns the error and the process lives (signal %d)",
			pid > 0 && WIFSIGNALED(st) ? WTERMSIG(st) : 0);
		perfd_free(p);
	}

	printf("--- H. a submit that fails reports its request once: by -1, or by its callback\n");
	{
		perfd_t *p = mk();
		int sv[2] = { -1, -1 }, first = 0, second = 0, third = 0, rc;

		signal(SIGPIPE, SIG_IGN);
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "H1 a link");
		p->async = 1;
		p->st = PERFD_ST_READY;
		p->hs_stage = PD_HS_DONE;
		p->fd = sv[0];
		rc = perfd_submit_kv(p, BV_GET, "c", "k1", NULL, 0, 0, 0, cb_count, &first);
		CHK(rc == 0 && first == 0, "H2 a request batched, its callback pending");
		close(sv[1]);
		p->eager_push = 1;
		rc = perfd_submit_kv(p, BV_GET, "c", "k2", NULL, 0, 0, 0, cb_count, &second);
		CHK(rc == -1, "H3 an eager push to the closed peer fails (%s)", perfd_error(p));
		CHK(second == 0, "H4 and that request's callback was not called too (%d calls)", second);
		CHK(first == 1, "H5 the request already in flight is failed through its callback (%d)", first);
		perfd_free(p);

		p = mk();
		p->async = 1;
		p->st = PERFD_ST_READY;
		p->hs_stage = PD_HS_DONE;
		call_add(p, 7, cb_count, &third, 0);
		p->poisoned = 1;               /* as a failed allocation leaves it */
		rc = perfd_read_ready(p);
		CHK(rc == -1 && third == 1,
			"H6 an entry point that finds the handle poisoned fails the calls in flight (%d)", third);
		perfd_free(p);
	}

	printf("--- I. a named handle that only uses typed verbs sends its name\n");
	{
		perfd_opts o = PERFD_OPTS_INIT;
		perfd_t *p;
		char seen[4096];
		ssize_t got;
		int sv[2] = { -1, -1 }, rc;

		o.spares = PERFD_SPARES_NONE;
		o.name = "named-by-opts";
		p = pd_alloc(&o);
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "I1 a link");
		p->fd = sv[0];
		shutdown(sv[1], SHUT_WR);              /* the peer answers nothing */
		rc = perfd_set(p, "c", "k", "v", 1, 0);
		(void)rc;                              /* the peer answers nothing */
		fcntl(sv[1], F_SETFL, O_NONBLOCK);
		got = read(sv[1], seen, sizeof seen);
		CHK(got > 0 && holds(seen, (size_t)got, "named-by-opts"),
			"I2 opts.name went out before the set (%zd bytes, %s)", got,
			got > 0 && holds(seen, (size_t)got, "named-by-opts") ? "named" : "no name");
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- J. a notify hook that calls its own handle\n");
	{
		perfd_t *p = mk();
		unsigned char tb[128], wire[512];
		struct pc_tw w;
		struct hk h = { NULL, 0, 0, -1, 0 };
		size_t n;
		int sv[2] = { -1, -1 };

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "J1 a link");
		p->fd = sv[0];
		h.p = p;
		perfd_set_notify(p, hook_calls_back, &h);
		pc_tw_init(&w, tb, sizeof tb);
		pc_tw_map(&w);
		pc_tw_key(&w, "notify");
		pc_tw_str(&w, "message");
		pc_tw_key(&w, "channel");
		pc_tw_str(&w, "ch");
		pc_tw_end(&w);
		p->next_id = 40;
		/* a delivery read between calls, then the pong to the hook's ping (id 41) */
		n = frame(wire, BIN_NOTIFY, 0, tb, w.n);
		n += frame(wire + n, BIN_RSP, 41, "perfd", 5);
		CHK(write(sv[1], wire, n) == (ssize_t)n, "J2 the node sent a message and a pong");
		drain_link(p);
		CHK(h.calls == 1, "J3 the hook ran once for the one message (%d)", h.calls);
		CHK(h.rc == 0, "J4 its ping on the handle was answered (%s)", perfd_error(p));
		CHK(p->roff <= p->rlen && !p->poisoned,
			"J5 the stream is intact after it (roff %zu, rlen %zu, poisoned %d)",
			p->roff, p->rlen, p->poisoned);
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- K. a failover is bounded in total, not per standby\n");
	{
		perfd_t *p = mk();
		int sv[PERFD_MAX_SPARES][2], i, rc;
		long long t0, took;

		p->io_ms = 300;
		p->active_node = 1;
		for (i = 0; i < PERFD_MAX_SPARES; i++) {
			perfd_t *c = mk();

			sv[i][0] = sv[i][1] = -1;
			if (!c || socketpair(AF_UNIX, SOCK_STREAM, 0, sv[i]) != 0)
				break;
			c->fd = sv[i][0];          /* a standby whose node went silent */
			c->is_child = 1;
			c->io_ms = 300;
			c->active_node = i + 2;
			p->spare[p->nspare++] = c;
		}
		CHK(p->nspare == PERFD_MAX_SPARES, "K1 %d silent standbys", p->nspare);
		t0 = now_ms_lib();
		rc = failover(p);
		took = now_ms_lib() - t0;
		CHK(rc != 0 && took < 1000,
			"K2 the failover gives up within about the call's io timeout of 300 ms (%lld ms)", took);
		for (i = 0; i < PERFD_MAX_SPARES; i++)
			if (sv[i][1] >= 0)
				close(sv[i][1]);
		perfd_free(p);
	}

	printf("--- L. a blocking write to a peer that closed fails the handle, it does not raise SIGPIPE\n");
	{
		perfd_t *p = mk();
		int sv[2] = { -1, -1 }, st = -1;
		pid_t pid;

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "L1 a link");
		p->fd = sv[0];
		close(sv[1]);
		fflush(stdout);
		pid = fork();
		if (pid == 0) {
			signal(SIGPIPE, SIG_DFL);
			_exit(io_all(p, 1, "x", 1) != 0 && p->poisoned ? 0 : 1);
		}
		if (pid > 0)
			waitpid(pid, &st, 0);
		CHK(pid > 0 && WIFEXITED(st) && WEXITSTATUS(st) == 0,
			"L2 io_all returns the error and the process lives (signal %d)",
			pid > 0 && WIFSIGNALED(st) ? WTERMSIG(st) : 0);
		perfd_free(p);
	}

	printf("--- M. only a reply some request waits for is parked\n");
	{
		perfd_t *p = mk();
		unsigned char wire[512];
		struct early *e;
		char *out = NULL;
		size_t n = 0, w = 0;
		int sv[2] = { -1, -1 }, rc, parked = 0;

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "M1 a link");
		p->fd = sv[0];
		push_id(p, 10);
		push_id(p, 11);
		push_id(p, 12);
		w = frame(wire, BIN_RSP, 99, "stray", 5);      /* never issued */
		w += frame(wire + w, BIN_RSP, 12, "twelve", 6);
		w += frame(wire + w, BIN_RSP, 12, "again!", 6); /* a duplicate */
		w += frame(wire + w, BIN_RSP, 10, "ten", 3);
		CHK(write(sv[1], wire, w) == (ssize_t)w, "M2 the node sent four replies");
		rc = collect_head(p, &out, &n);
		CHK(rc == 0 && n == 3 && !memcmp(out, "ten", 3), "M3 the head's reply is collected");
		for (e = p->early; e; e = e->next)
			parked++;
		CHK(parked == 1 && p->early && p->early->id == 12,
			"M4 only the one reply to 12 is parked, not 99's nor the duplicate (%d parked)", parked);
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- N. an hgetall callback that calls its handle\n");
	{
		static const unsigned char hash[] = { 'a', 4, 0, 0, 0,
			'b', 2, 0, 0, 0, 'f', '1', 'b', 2, 0, 0, 0, 'v', '1',
			'b', 2, 0, 0, 0, 'f', '2', 'b', 2, 0, 0, 0, 'v', '2' };
		unsigned char miss[sizeof hash], wire[512];
		perfd_t *p = mk();
		struct hg h = { NULL, 0, -1, "" };
		size_t w;
		int sv[2] = { -1, -1 }, rc;

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "N1 a link");
		p->fd = sv[0];
		h.p = p;
		p->next_id = 60;
		memset(miss, 'X', sizeof miss);        /* a GET reply as long as the hash's */
		miss[0] = 0;
		w = frame(wire, BIN_RSP, 61, hash, sizeof hash);
		w += frame(wire + w, BIN_RSP, 62, miss, sizeof miss);
		CHK(write(sv[1], wire, w) == (ssize_t)w, "N2 the node sent the hash and the get's miss");
		rc = perfd_hgetall(p, "c", "h", hg_calls_back, &h);
		CHK(h.rc == 0, "N3 the callback's get was answered (%s)", perfd_error(p));
		CHK(rc == 2 && h.n == 2 && !strcmp(h.f2, "f2"),
			"N4 hgetall still hands both fields over (rc %d, %d calls, second field '%s': %s)",
			rc, h.n, h.f2, rc < 0 ? perfd_error(p) : "");
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- O. a signal while a plaintext call waits for its reply\n");
	{
		struct sigaction sa, old;
		struct itimerval it;
		struct timeval tv = { 0, 100000 };
		unsigned char wire[64];
		perfd_t *p = mk();
		char *out = NULL;
		size_t n = 0, w;
		int sv[2] = { -1, -1 }, rc, st;
		pid_t pid;

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "O1 a link");
		p->fd = sv[0];
		push_id(p, 5);
		memset(&sa, 0, sizeof sa);
		sa.sa_handler = on_alarm;              /* no SA_RESTART: the read returns EINTR */
		sigaction(SIGALRM, &sa, &old);
		w = frame(wire, BIN_RSP, 5, "late", 4);
		fflush(stdout);
		pid = fork();
		if (pid == 0) {
			usleep(300000);
			_exit(write(sv[1], wire, w) == (ssize_t)w ? 0 : 1);
		}
		memset(&it, 0, sizeof it);
		it.it_value.tv_usec = 100000;
		setitimer(ITIMER_REAL, &it, NULL);
		rc = collect_head(p, &out, &n);
		if (pid > 0)
			waitpid(pid, &st, 0);
		sigaction(SIGALRM, &old, NULL);
		CHK(rc == 0 && n == 4 && !memcmp(out, "late", 4) && !p->poisoned,
			"O2 the signal does not poison the link: the reply is read (%s)", rc ? perfd_error(p) : "ok");
		close(sv[1]);
		perfd_free(p);

		p = mk();
		sv[0] = sv[1] = -1;
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "O3 a link");
		p->fd = sv[0];
		setsockopt(sv[0], SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
		push_id(p, 6);
		rc = collect_head(p, &out, &n);
		CHK(rc != 0 && p->io_silent, "O4 a reply that never comes is a silent link, as io_all says (io_silent %d)",
			p->io_silent);
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- P. a failed dial frees what the handle had made\n");
	{
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 33))
		static const char *const secs[] = { "s1", "s2", NULL };
		static const char *const nowhere = "/nonexistent/perfdlinktest.sock";
		perfd_opts o = PERFD_OPTS_INIT;
		struct mallinfo2 a, b;
		perfd_t *q;
		int i, got = 0;

		o.route_hints = 1;                     /* a 98 KB holder table a handle */
		o.name = "leaky";
		o.secrets = secs;
		q = dial_one(NULL, 0, nowhere, &o);    /* warm the allocator */
		a = mallinfo2();
		for (i = 0; i < 40; i++)
			if ((q = dial_one(NULL, 0, nowhere, &o)) != NULL)
				got++;
		b = mallinfo2();
		CHK(!got && b.uordblks < a.uordblks + 100000,
			"P1 forty failed dials leave nothing allocated (%zu bytes more in use)",
			b.uordblks > a.uordblks ? b.uordblks - a.uordblks : 0);
		(void)q;
#else
		printf("  skip P: no mallinfo2 here\n");
#endif
	}

	printf("--- Q. a failed async connect leaves its reason where perfd_error(NULL) reads\n");
	{
		pid_t pid;
		int st = -1;

		fflush(stdout);
		pid = fork();
		if (pid == 0) {
			struct rlimit rl;
			perfd_opts o = PERFD_OPTS_INIT;
			perfd_t *q;
			int fd;

			errk(NULL, PERFD_E_NONE, "an older failure");
			for (fd = 3; fd < 1024; fd++)
				close(fd);
			getrlimit(RLIMIT_NOFILE, &rl);
			rl.rlim_cur = 3;               /* no socket can be made */
			setrlimit(RLIMIT_NOFILE, &rl);
			q = perfd_connect_async("127.0.0.1", 1, &o);
			_exit(!q && strstr(perfd_error(NULL), "cannot") &&
				perfd_error_kind(NULL) == PERFD_E_TRANSPORT ? 0 : 1);
		}
		if (pid > 0)
			waitpid(pid, &st, 0);
		CHK(pid > 0 && WIFEXITED(st) && WEXITSTATUS(st) == 0,
			"Q1 perfd_connect_async returns NULL with its own reason, not an older one (exit %d)",
			pid > 0 && WIFEXITED(st) ? WEXITSTATUS(st) : -1);
	}

	printf("--- R. the UDP window drops what has left it\n");
	{
		struct pd_udp u;
		uint64_t seq;

		memset(&u, 0, sizeof u);
		for (seq = 1; seq <= 100; seq++)
			udp_window(&u, seq);
		CHK(udp_window(&u, 100) == 0, "R1 a repeat inside the window is a duplicate");
		CHK(udp_window(&u, 37) == 0, "R2 a datagram 63 behind the highest, seen, is a duplicate");
		CHK(udp_window(&u, 10) == 0, "R3 one 90 behind the highest is not delivered again");
		CHK(udp_window(&u, 101) == 1, "R4 the next one is new");
	}

	printf("--- S. perfd_ttl's no expiry after maintenance inside the call failed\n");
	{
		unsigned char wire[64], v[8];
		perfd_t *p = mk();
		long long t;
		size_t w;
		int sv[2] = { -1, -1 };

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "S1 a link");
		p->fd = sv[0];
		p->next_id = 70;
		wle64(v, (unsigned long long)-1LL);    /* the key has no expiry */
		w = frame(wire, BIN_RSP, 71, v, sizeof v);
		CHK(write(sv[1], wire, w) == (ssize_t)w, "S2 the node answered -1");
		shutdown(sv[1], SHUT_WR);              /* and closed: the drain after the reply fails */
		t = perfd_ttl(p, "c", "k");
		CHK(t == -1 && perfd_error_kind(p) == PERFD_E_NONE,
			"S3 -1 with the kind NONE: the answer, not an error (%lld, kind %d: %s)",
			t, perfd_error_kind(p), perfd_error(p));
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- T. perfd_jset_ex refuses flags it does not know before any I/O\n");
	{
		perfd_t *p = mk();

		CHK(p && perfd_jset_ex(p, "c", "k", "$", "1", 0, PERFD_JSET_NX | PERFD_JSET_XX) == -1 &&
			perfd_error_kind(p) == PERFD_E_ARG, "T1 NX and XX together: PERFD_E_ARG");
		CHK(p && perfd_jset_ex(p, "c", "k", "$", "1", 0, 4) == -1 &&
			perfd_error_kind(p) == PERFD_E_ARG, "T2 an unknown flag: PERFD_E_ARG");
		perfd_free(p);
	}

	printf("--- U. perfd_fleet_changes moves with the member list and a member's state; perfd_describe\n");
	{
		perfd_t *p = mk();
		struct pc_tw w;
		char line[160], small[12];
		unsigned long long c0;
		int i, n;

		pc_tw_init(&w, NULL, 0);
		pc_tw_map(&w);
		pc_tw_key(&w, "version");
		pc_tw_str(&w, "0.7.5");
		pc_tw_key(&w, "members");
		pc_tw_arr(&w);
		for (i = 1; i <= 2; i++) {
			pc_tw_map(&w);
			pc_tw_key(&w, "addr");
			pc_tw_str(&w, i == 1 ? "10.9.0.1" : "10.9.0.2");
			pc_tw_key(&w, "port");
			pc_tw_i64(&w, 7000 + i);
			pc_tw_key(&w, "node");
			pc_tw_i64(&w, i);
			pc_tw_key(&w, "state");
			pc_tw_str(&w, "ready");
			pc_tw_key(&w, "self");
			pc_tw_bool(&w, i == 1);
			pc_tw_end(&w);
		}
		pc_tw_end(&w);
		pc_tw_end(&w);
		c0 = perfd_fleet_changes(p);
		CHK(c0 == 0 && parse_members(p, w.b, w.n) == 2 && perfd_fleet_changes(p) == 1,
			"U1 the first member list learned is a change (%llu)", perfd_fleet_changes(p));
		CHK(parse_members(p, w.b, w.n) == 2 && perfd_fleet_changes(p) == 1,
			"U2 the same list again is not (%llu)", perfd_fleet_changes(p));
		pc_tw_free(&w);

		/* membership pushes, as the daemon sends them */
#define PUSH(ev, node, st) do { pc_tw_init(&w, NULL, 0); pc_tw_map(&w); \
		pc_tw_key(&w, "notify"); pc_tw_str(&w, "membership"); \
		pc_tw_key(&w, "event"); pc_tw_str(&w, ev); \
		pc_tw_key(&w, "addr"); pc_tw_str(&w, "10.9.0.3"); \
		pc_tw_key(&w, "port"); pc_tw_i64(&w, 7003); \
		pc_tw_key(&w, "node"); pc_tw_i64(&w, node); \
		pc_tw_key(&w, "state"); pc_tw_str(&w, st); pc_tw_end(&w); \
		notify_internal(p, w.b, w.n); pc_tw_free(&w); } while (0)
		PUSH("state", 2, "recovering");
		CHK(perfd_fleet_changes(p) == 2, "U3 a member's state pushed (%llu)", perfd_fleet_changes(p));
		PUSH("state", 2, "recovering");
		CHK(perfd_fleet_changes(p) == 2, "U4 the same state again counts nothing");
		PUSH("joined", 3, "starting");
		CHK(perfd_fleet_changes(p) == 3 && p->nmem == 3, "U5 a member joined (%llu, %d)",
			perfd_fleet_changes(p), p->nmem);
		PUSH("expelled", 3, "ready");
		CHK(perfd_fleet_changes(p) == 4 && p->nmem == 2, "U6 a member expelled (%llu)",
			perfd_fleet_changes(p));
#undef PUSH
		member_down(p, 2, "", "no answer");
		CHK(perfd_fleet_changes(p) == 5, "U7 a member this handle found down (%llu)",
			perfd_fleet_changes(p));
		member_down(p, 2, "", "no answer again");
		CHK(perfd_fleet_changes(p) == 5, "U8 found down again: no change");

		n = perfd_describe(p, line, sizeof line);
		CHK(!strcmp(line, "perfcached 0.7.5, 2 members, routing off, 0 standbys") &&
			n == (int)strlen(line), "U9 described: %s", line);
		CHK(perfd_describe(p, small, sizeof small) == n && strlen(small) == sizeof small - 1,
			"U10 a short buffer: cut and terminated, the length it needed returned");
		p->srv_version[0] = 0;
		p->nmem = 1;
		p->route_ok = 1;
		perfd_describe(p, line, sizeof line);
		CHK(!strcmp(line, "perfcached (version unknown), 1 member, routing on, 0 standbys"),
			"U11 %s", line);
		CHK(perfd_describe(NULL, line, sizeof line) == -1 && perfd_fleet_changes(NULL) == 0,
			"U12 a NULL handle");
		perfd_free(p);
	}

	printf("--- V. a submit whose frame cannot be buffered takes its request back out\n");
	{
		perfd_t *p = mk();
		int a = 0, b = 0, rc;

		p->async = 1;
		p->st = PERFD_ST_READY;
		p->hs_stage = PD_HS_DONE;
		rc = perfd_submit_kv(p, BV_GET, "c", "k1", NULL, 0, 0, 0, cb_count, &a);
		CHK(rc == 0 && p->ncalls == 1, "V1 one request buffered");
		/* a full write buffer whose growth fails */
		{
			size_t had = p->wlen;

			p->wlen = p->wcap;
			realloc_fails = 1;
			rc = perfd_submit_kv(p, BV_GET, "c", "k2", NULL, 0, 0, 0, cb_count, &b);
			realloc_fails = 0;
			p->wlen = had;
		}
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_NOMEM, "V2 the second submit fails (%s)",
			perfd_error(p));
		CHK(p->ncalls == 1 && p->calls[0].ctx == &a, "V3 and its entry is gone, the first's kept");
		rc = perfd_read_ready(p);
		CHK(rc == -1 && a == 1 && b == 0,
			"V4 the poisoned handle fails the first through its callback, never the second (%d, %d)",
			a, b);
		perfd_free(p);
	}

	printf("--- W. a notify hook that calls its own handle inside a call is refused\n");
	{
		perfd_t *p = mk();
		unsigned char tb[128], wire[512];
		struct pc_tw w;
		struct hk h = { NULL, 0, 0, -1, 0 };
		size_t n;
		int sv[2] = { -1, -1 }, rc;

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "W1 a link");
		p->fd = sv[0];
		h.p = p;
		perfd_set_notify(p, hook_calls_back, &h);
		pc_tw_init(&w, tb, sizeof tb);
		pc_tw_map(&w);
		pc_tw_key(&w, "notify");
		pc_tw_str(&w, "message");
		pc_tw_key(&w, "channel");
		pc_tw_str(&w, "ch");
		pc_tw_end(&w);
		p->next_id = 80;
		/* a delivery that overtakes the pong to the caller's own ping (id 81) */
		n = frame(wire, BIN_NOTIFY, 0, tb, w.n);
		n += frame(wire + n, BIN_RSP, 81, "perfd", 5);
		CHK(write(sv[1], wire, n) == (ssize_t)n, "W2 the node sent a message and the pong");
		shutdown(sv[1], SHUT_WR);              /* nothing more comes */
		rc = perfd_ping(p);
		CHK(h.calls == 1, "W3 the hook ran once (%d)", h.calls);
		CHK(h.rc != 0 && h.kind == PERFD_E_STATE,
			"W4 its ping on the handle, inside the caller's ping, is refused as a state error (rc %d, kind %d)",
			h.rc, h.kind);
		CHK(rc == 0, "W5 the caller's ping still gets its own pong (%s)", rc ? perfd_error(p) : "ok");
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- X. a notify hook run in the drain after a call's reply may not call its handle\n");
	{
		static const unsigned char outer[] = { 1, 0, 0, 0, 0, 'o', 'u', 't', 'e', 'r' };
		static const unsigned char nested[] = { 1, 0, 0, 0, 0, 'n', 'e', 's', 't', 'd' };
		perfd_t *p = mk();
		unsigned char tb[128], wire[256];
		struct pc_tw w;
		struct hget h = { NULL, 0, -1, 0 };
		void *v = NULL;
		size_t n, vl = 0;
		int sv[2] = { -1, -1 }, rc, ok = 1;

		/* SEQPACKET: one read takes one frame, so the delivery is left for the drain to read */
		CHK(p && socketpair(AF_UNIX, SOCK_SEQPACKET, 0, sv) == 0, "X1 a link");
		p->fd = sv[0];
		h.p = p;
		perfd_set_notify(p, hook_gets, &h);
		pc_tw_init(&w, tb, sizeof tb);
		pc_tw_map(&w);
		pc_tw_key(&w, "notify");
		pc_tw_str(&w, "message");
		pc_tw_key(&w, "channel");
		pc_tw_str(&w, "ch");
		pc_tw_end(&w);
		p->next_id = 90;
		n = frame(wire, BIN_RSP, 91, outer, sizeof outer);
		ok &= write(sv[1], wire, n) == (ssize_t)n;
		n = frame(wire, BIN_NOTIFY, 0, tb, w.n);
		ok &= write(sv[1], wire, n) == (ssize_t)n;
		n = frame(wire, BIN_RSP, 92, nested, sizeof nested);    /* for a nested get, if sent */
		ok &= write(sv[1], wire, n) == (ssize_t)n;
		CHK(ok, "X2 the node sent the reply, then a message, then a second reply");
		rc = perfd_get(p, "c", "k", &v, &vl, NULL);
		CHK(h.calls == 1, "X3 the hook ran in the drain after the reply (%d)", h.calls);
		CHK(h.rc != 0 && h.kind == PERFD_E_STATE,
			"X4 its get on the handle is refused as a state error (rc %d, kind %d)", h.rc, h.kind);
		CHK(rc == 1 && vl == 5 && !memcmp(v, "outer", 5),
			"X5 the caller's get returns its own value, not the nested call's ('%.*s')",
			rc == 1 ? (int)vl : 0, rc == 1 ? (const char *)v : "");
		free(v);
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- Y. a node that refuses the connection before the handshake is a refusal, not auth\n");
	{
		static const char *const secs[] = { "a-secret", NULL };
		static const char full[] = "-ERR max number of clients reached\r\n";
		perfd_opts o = PERFD_OPTS_INIT;
		perfd_t *p;
		char why[128] = "";
		int sv[2] = { -1, -1 }, rc, k;

		o.spares = PERFD_SPARES_NONE;
		o.secrets = secs;
		for (k = 0; k < 2; k++) {      /* the line then the close; the line alone */
			p = pd_alloc(&o);
			sv[0] = sv[1] = -1;
			CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "Y%d a link", 1 + 3 * k);
			p->async = 1;
			p->st = PERFD_ST_CONNECTING;
			p->hs_stage = PD_HS_WAIT;
			p->fd = sv[0];
			fcntl(sv[0], F_SETFL, O_NONBLOCK);
			CHK(write(sv[1], full, sizeof full - 1) == (ssize_t)(sizeof full - 1),
				"Y%d the node writes its refusal%s", 2 + 3 * k, k ? ", the link left open" : " and closes");
			if (!k)
				close(sv[1]);
			rc = perfd_read_ready(p);
			CHK(rc == -1 && perfd_state(p) == PERFD_ST_FAILED &&
				perfd_error_kind(p) == PERFD_E_REFUSED && strstr(perfd_error(p), "max number of clients"),
				"Y%d async: PERFD_E_REFUSED with the node's words (kind %d: %s)", 3 + 3 * k,
				perfd_error_kind(p), perfd_error(p));
			if (k)
				close(sv[1]);
			perfd_free(p);
		}
		p = pd_alloc(&o);
		sv[0] = sv[1] = -1;
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "Y7 a link");
		if (p && sv[0] >= 0) {
			p->fd = sv[0];
			if (write(sv[1], full, sizeof full - 1) < 0)
				fails++;
			shutdown(sv[1], SHUT_WR);      /* the close a reader sees; msg1 still lands */
			rc = noise_handshake(p, secs[0], why, sizeof why);
			close(sv[1]);
			CHK(rc == -3 && !strcmp(why, "max number of clients reached"),
				"Y8 blocking: the handshake says refused, with the node's words (%d, '%s')", rc, why);
		}
		perfd_free(p);
	}

	printf("--- Z. a pipeline kept one request deep does not grow the id FIFO\n");
	{
		perfd_t *p = mk();
		unsigned long long i;

		push_id(p, 0);
		for (i = 1; i <= 100000; i++) {
			push_id(p, i);         /* append the next one ... */
			p->idhead++;           /* ... and collect the one before it */
		}
		CHK(p->nids - p->idhead == 1 && p->ids[p->idhead] == 100000,
			"Z1 one request is pending, the last one appended");
		CHK(p->idcap <= 128, "Z2 the array stayed small: %d slots for 100001 requests", p->idcap);
		perfd_free(p);
	}

	printf("--- AA. route_missed counts a known owner that is not connected, nothing else\n");
	{
		perfd_t *p = mk();
		int i, owner;

		CHK(route_pick(p, "c", "k") == p && perfd_route_missed(p) == 0,
			"AA1 a handle that does not route misses nothing (%llu)", perfd_route_missed(p));
		p->route_ok = 1;
		p->route_k = 1;
		p->route_cport = 7000;
		p->nmem = 2;
		for (i = 0; i < 2; i++) {
			snprintf(p->mem[i].addr, sizeof p->mem[i].addr, "10.9.0.%d", i + 1);
			p->mem[i].port = 7001 + i;
			p->mem[i].node = i + 1;
			p->mem[i].ready = 1;
		}
		CHK(route_pick(p, NULL, NULL) == p && perfd_route_missed(p) == 0,
			"AA2 nor does a keyless call on a routing one (%llu)", perfd_route_missed(p));
		owner = route_rank_nth(p, "c", "k", 0);
		p->active_node = owner == 0 ? 2 : 1;   /* on the other member, no standby to the owner */
		CHK(owner >= 0 && route_pick(p, "c", "k") == p && perfd_route_missed(p) == 1,
			"AA3 a key whose owner is known and not connected counts once (%llu)",
			perfd_route_missed(p));
		perfd_free(p);
	}

	printf("--- AB. WEIGHTED: free_mb summing to 2^32 does not divide by zero\n");
	{
		static const int mb[3] = { 2147483647, 2147483647, 2 };
		perfd_t *p = mk();
		int i, st = -1;
		pid_t pid;

		p->policy = PERFD_POLICY_WEIGHTED;
		p->nmem = 3;
		for (i = 0; i < 3; i++) {
			snprintf(p->mem[i].addr, sizeof p->mem[i].addr, "10.9.0.%d", i + 1);
			p->mem[i].port = 7001 + i;
			p->mem[i].node = i + 1;
			p->mem[i].ready = 1;
			p->mem[i].free_mb = mb[i];
		}
		p->active_node = 1;
		fflush(stdout);
		pid = fork();
		if (pid == 0) {
			for (i = 0; i < 100; i++)
				apply_policy(p);
			_exit(0);
		}
		if (pid > 0)
			waitpid(pid, &st, 0);
		CHK(pid > 0 && WIFEXITED(st) && WEXITSTATUS(st) == 0,
			"AB1 the draw lives (signal %d)", pid > 0 && WIFSIGNALED(st) ? WTERMSIG(st) : 0);
		perfd_free(p);
	}

	printf("--- AC. a bare handle (PERFD_SPARES_NONE) dials no member it is told about, and takes a "
		"down one back on the fleet's word\n");
	{
		perfd_t *p = mk();
		struct pd_member *m;
		int lport = 0, lfd = listen_local(&lport);

		CHK(lfd >= 0 && p && !p->want_spares, "AC1 a member that would answer, a bare handle");
		p->nmem = 1;
		snprintf(p->mem[0].addr, sizeof p->mem[0].addr, "10.9.0.1");
		p->mem[0].port = 7001;
		p->mem[0].node = 1;
		p->mem[0].ready = 1;
		p->active_node = 1;
		push_member(p, "joined", "127.0.0.1", lport, 3, "ready");
		m = member_of(p, 3);
		CHK(m && p->ndial == 0 && !m->down && !m->why[0],
			"AC2 a member that joined ready is learned, not dialled (%d dials)", p->ndial);
		push_member(p, "joined", "127.0.0.1", lport, 4, "starting");
		push_member(p, "state", "127.0.0.1", lport, 4, "ready");
		m = member_of(p, 4);
		CHK(m && m->ready && p->ndial == 0,
			"AC3 nor one that became ready (%d dials)", p->ndial);
		m = member_of(p, 3);
		if (m) {
			m->down = 1;
			m->retry_ms = 0;
			m->backoff_ms = 4000;
			snprintf(m->why, sizeof m->why, "found down");
		}
		p->next_recover_ms = 0;
		maybe_recover(p);
		CHK(m && p->ndial == 0 && !strcmp(m->why, "found down"),
			"AC4 nor one found down, at the recovery scan (%d dials)", p->ndial);
		push_member(p, "state", "127.0.0.1", lport, 3, "ready");
		CHK(m && p->ndial == 0 && !m->down && !m->why[0] && !m->backoff_ms &&
			perfd_recovered(p) == 1,
			"AC5 the fleet saying it serves brings it back, still without a dial (%d dials, "
			"down %d, recovered %llu)", p->ndial, m ? m->down : -1, perfd_recovered(p));
		perfd_free(p);
		if (lfd >= 0)
			close(lfd);
	}

	printf("--- AD. the blocking surface refuses an event-loop handle\n");
	{
		perfd_t *p = mk();
		int sv[2] = { -1, -1 }, rc;
		char *js, seen[256];
		ssize_t got;

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AD1 a link");
		p->async = 1;
		p->st = PERFD_ST_READY;
		p->hs_stage = PD_HS_DONE;
		p->fd = sv[0];
		fcntl(sv[0], F_SETFL, O_NONBLOCK);
		fcntl(sv[1], F_SETFL, O_NONBLOCK);
		rc = perfd_maintain(p);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_STATE,
			"AD2 perfd_maintain: PERFD_E_STATE (%d, %s)", rc, perfd_error(p));
		rc = perfd_ping(p);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_STATE,
			"AD3 a typed verb: PERFD_E_STATE (%d, %s)", rc, perfd_error(p));
		js = perfd_command(p, "ping", NULL);
		CHK(!js && perfd_error_kind(p) == PERFD_E_STATE,
			"AD4 perfd_command: PERFD_E_STATE (%s)", perfd_error(p));
		free(js);
		got = read(sv[1], seen, sizeof seen);
		CHK(got <= 0, "AD5 and none of them wrote to the link (%zd bytes)", got);
		p->poisoned = 1;
		rc = perfd_redial(p);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_STATE,
			"AD6 perfd_redial on a failed one: PERFD_E_STATE, it is not revived (%d, %s)", rc,
			perfd_error(p));
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- AE. a spreading handle retires a standby that fails its probe\n");
	{
		perfd_opts o = PERFD_OPTS_INIT;
		perfd_t *p, *c = mk();
		struct pd_member *m;
		int sv[2] = { -1, -1 }, i;

		o.policy = PERFD_POLICY_ROUND_ROBIN;
		p = pd_alloc(&o);
		CHK(p && c && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AE1 a standby whose node has gone");
		p->nmem = 2;
		for (i = 0; i < 2; i++) {
			snprintf(p->mem[i].addr, sizeof p->mem[i].addr, "10.9.0.%d", i + 1);
			p->mem[i].port = 7001 + i;
			p->mem[i].node = i + 1;
			p->mem[i].ready = 1;
		}
		p->active_node = 1;
		c->fd = sv[0];
		close(sv[1]);
		c->is_child = 1;
		c->active_node = 2;
		p->spare[p->nspare++] = c;
		p->spread_due = 1;                     /* drawn to move to node 2 */
		p->spread_node = 2;
		p->spread_next_ms = 0;
		p->spread_until_ms = now_ms_lib() + 300000;
		spread_apply(p);
		m = member_of(p, 2);
		CHK(p->nspare == 0, "AE2 the dead standby left the table (%d held)", p->nspare);
		CHK(m && m->down && strstr(m->why, "probe: "),
			"AE3 its member is marked down, the probe's error kept (%s)", m ? m->why : "?");
		CHK(p->active_node == 1, "AE4 the handle stayed where it was");
		perfd_free(p);
	}

	printf("--- AF. a typed call mid-pipeline is refused before an expelled node's failover\n");
	{
		perfd_t *p = mk();
		struct pd_member *m;
		int rc;

		p->nmem = 1;
		snprintf(p->mem[0].addr, sizeof p->mem[0].addr, "127.0.0.1");
		p->mem[0].port = 1;
		p->mem[0].node = 1;
		p->mem[0].ready = 1;
		p->active_node = 1;
		p->active_stale = 1;           /* an "expelled" push was read while collecting */
		push_id(p, 7);                 /* a reply the application has not collected */
		rc = perfd_ping(p);
		m = member_of(p, 1);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_STATE && strstr(perfd_error(p), "pipeline"),
			"AF1 a data verb: pipeline in progress (%s)", perfd_error(p));
		CHK(p->active_stale && m && !m->down && perfd_pending(p) == 1,
			"AF2 no failover ran: still due, the member not marked down, the reply still pending");
		rc = perfd_jdel(p, "c", "k", NULL);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_STATE && p->active_stale &&
			perfd_pending(p) == 1, "AF3 a JSON verb the same (%s)", perfd_error(p));
		perfd_free(p);
	}

	printf("--- AG. the member list: one walk, dial state by node, a state word too long\n");
	{
		static const int ab[2] = { 1, 2 }, ba[2] = { 2, 1 };
		perfd_t *p = mk();
		struct pc_tw w;
		struct pd_member *m;
		long long t0, took;
		int n;

		members_tree(&w, 200000, ab, 2, "ready");
		t0 = now_ms_lib();
		n = parse_members(p, w.b, w.n);
		took = now_ms_lib() - t0;
		pc_tw_free(&w);
		CHK(n == 2 && took < 1500,
			"AG1 200000 items before the members cost one walk: %d members in %lld ms", n, took);

		m = member_of(p, 2);
		if (m) {
			m->backoff_ms = 30000;
			m->retry_ms = 123456;
			snprintf(m->why, sizeof m->why, "re-dial: node 2's failure");
		}
		members_tree(&w, 0, ba, 2, "ready");  /* the same members, the other order */
		n = parse_members(p, w.b, w.n);
		pc_tw_free(&w);
		m = member_of(p, 2);
		CHK(n == 2 && m && m->backoff_ms == 30000 && m->retry_ms == 123456 &&
			!strcmp(m->why, "re-dial: node 2's failure"),
			"AG2 after a re-learn that reorders the list node 2 keeps its own backoff (%d)",
			m ? m->backoff_ms : -1);
		m = member_of(p, 1);
		CHK(m && m->backoff_ms == 0 && !m->why[0],
			"AG3 and node 1 does not inherit it (%d, '%s')", m ? m->backoff_ms : -1, m ? m->why : "");

		members_tree(&w, 0, ab, 2, "ready-but-a-word-too-long");
		n = parse_members(p, w.b, w.n);
		pc_tw_free(&w);
		CHK(n == 2 && !p->mem[0].ready && !p->mem[1].ready,
			"AG4 a state word that does not fit is not read as ready");
		members_tree(&w, 0, ab, 2, "ready");
		n = parse_members(p, w.b, w.n);
		pc_tw_free(&w);
		p->active_node = 1;
		push_member(p, "state", "10.9.0.2", 7002, 2, "ready-but-a-word-too-long");
		m = member_of(p, 2);
		CHK(n == 2 && m && !m->ready, "AG5 nor in a pushed state change");
		perfd_free(p);
	}

	printf("--- AH. an allocation that fails with the stream in step is NOMEM, not a dead link\n");
	{
		perfd_t *p = mk();
		unsigned char wire[256];
		struct pd_member *m;
		char *out = NULL, *frag = NULL;
		void *v = NULL;
		size_t n = 0, vl = 0, w;
		int sv[2] = { -1, -1 }, rc;

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AH1 a link");
		p->fd = sv[0];
		rbuf_reserve(p, 65536);        /* the read buffer exists: only the reply's copy grows */
		push_id(p, 41);
		w = frame(wire, BIN_RSP, 41, "value-41", 8);
		if (write(sv[1], wire, w) != (ssize_t)w)
			fails++;
		realloc_fails = 1;
		rc = collect_head(p, &out, &n);
		realloc_fails = 0;
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_NOMEM && !p->poisoned,
			"AH2 the reply's copy fails: NOMEM, the link not poisoned (%s)", perfd_error(p));
		push_id(p, 42);
		w = frame(wire, BIN_RSP, 42, "value-42", 8);
		if (write(sv[1], wire, w) != (ssize_t)w)
			fails++;
		rc = collect_head(p, &out, &n);
		CHK(rc == 0 && n == 8 && !memcmp(out, "value-42", 8),
			"AH3 and the next reply on it is read in step (%s)", rc ? perfd_error(p) : "ok");

		/* a data call on a handle with members: no failover moves it off a healthy node */
		p->nmem = 1;
		snprintf(p->mem[0].addr, sizeof p->mem[0].addr, "127.0.0.1");
		p->mem[0].port = 1;
		p->mem[0].node = 1;
		p->mem[0].ready = 1;
		p->active_node = 1;
		p->last_reply_ms = now_ms_lib();       /* not quiet: no look before the send */
		free(p->rsc);                          /* the reply copy must grow again */
		p->rsc = NULL;
		p->rscap = 0;
		queue_room(p, 1);
		w = frame(wire, BIN_RSP, p->next_id + 1, "\x01\0\0\0\0val", 8);
		if (write(sv[1], wire, w) != (ssize_t)w)
			fails++;
		realloc_fails = 1;
		rc = perfd_get(p, "c", "k", &v, &vl, NULL);
		realloc_fails = 0;
		m = member_of(p, 1);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_NOMEM && !p->poisoned && m && !m->down &&
			perfd_failovers(p) == 0,
			"AH4 a get whose reply cannot be copied: NOMEM, its node not marked down (%s)",
			perfd_error(p));
		free(v);

		/* the request scratch and the request queue, before anything is sent */
		free(p->wsc);
		p->wsc = NULL;
		p->wscap = 0;
		realloc_fails = 1;
		rc = perfd_jget(p, "c", "k", NULL, &frag);
		realloc_fails = 0;
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_NOMEM && !p->poisoned,
			"AH5 a JSON verb's request scratch: NOMEM, not poisoned (%s)", perfd_error(p));
		free(p->q);
		p->q = NULL;
		p->qcap = 0;
		realloc_fails = 1;
		rc = perfd_append(p, "ping", NULL);
		realloc_fails = 0;
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_NOMEM && !p->poisoned && p->qcap == 0,
			"AH6 the request queue: NOMEM, not poisoned, its capacity as it was (%zu)", p->qcap);
		CHK(perfd_append(p, "ping", NULL) == 0 && p->qlen > 0, "AH7 and the next append queues");
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- AI. perfd_keys fails whole when a key cannot be read or copied\n");
	{
		perfd_t *p = mk();
		unsigned char wire[256];
		struct pc_tw t;
		char **keys = NULL;
		size_t w;
		int sv[2] = { -1, -1 }, rc, k;

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AI1 a link");
		p->fd = sv[0];
		for (k = 0; k < 2; k++) {
			pc_tw_init(&t, NULL, 0);
			pc_tw_map(&t);
			pc_tw_key(&t, "keys");
			pc_tw_arr(&t);
			pc_tw_str(&t, "a");
			if (k)
				pc_tw_str(&t, "b");
			else
				pc_tw_i64(&t, 5);      /* not a key */
			pc_tw_end(&t);
			pc_tw_end(&t);
			w = frame(wire, BIN_RSP, p->next_id + 1, t.b, t.n);
			pc_tw_free(&t);
			if (write(sv[1], wire, w) != (ssize_t)w)
				fails++;
			keys = NULL;
			malloc_fails = k;              /* the second: no key can be copied */
			rc = perfd_keys(p, "c", NULL, 0, &keys);
			malloc_fails = 0;
			if (!k)
				CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_PROTOCOL && !keys,
					"AI2 a key that is not a bulk: -1, PERFD_E_PROTOCOL, no short list (%d)", rc);
			else
				CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_NOMEM && !keys,
					"AI3 a key that cannot be copied: -1, PERFD_E_NOMEM (%d)", rc);
			if (rc > 0)
				perfd_free_keys(keys, rc);
		}
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- AJ. a NULL argument is PERFD_E_ARG on every verb, never a crash\n");
	{
		perfd_t *p;
		unsigned char wire[64];
		void *v;
		size_t vl, w;
		int sv[2] = { -1, -1 }, st = -1, rc;
		pid_t pid;

		fflush(stdout);
		pid = fork();
		if (pid == 0) {
			static const char *const nokey[1] = { NULL }, *const onekey[1] = { "k" };
			char *frag = NULL, **ks = NULL, buf[16];
			void *vals[1], *hv = NULL;
			size_t vls[1], hl = 0;
			long long ll = 0;
			int bad = 0;

			p = mk();
#define ARGK(call) do { if ((call) != -1 || perfd_error_kind(p) != PERFD_E_ARG) bad++; } while (0)
			ARGK(perfd_jget(p, NULL, "k", NULL, &frag));
			ARGK(perfd_jget(p, "c", NULL, NULL, &frag));
			ARGK(perfd_jget_buf(p, NULL, "k", NULL, buf, sizeof buf, &hl));
			ARGK(perfd_jset(p, "c", "k", NULL, NULL, 0));
			ARGK(perfd_jset_ex(p, NULL, "k", NULL, "1", 0, 0));
			ARGK(perfd_jdel(p, "c", NULL, NULL));
			ARGK(perfd_jincr(p, NULL, "k", NULL, 1, &ll));
			ARGK(perfd_hset(p, "c", "k", NULL, "v", 1));
			ARGK(perfd_hsetnx(p, "c", "k", NULL, "v", 1));
			ARGK(perfd_hdel(p, "c", "k", NULL));
			ARGK(perfd_hexists(p, "c", "k", NULL));
			ARGK(perfd_hincrby(p, "c", "k", NULL, 1, &ll));
			ARGK(perfd_hget(p, "c", "k", NULL, &hv, &hl));
			ARGK(perfd_hget_buf(p, "c", "k", NULL, buf, sizeof buf, &hl));
			ARGK(perfd_mget(p, NULL, onekey, 1, vals, vls));
			ARGK(perfd_mget(p, "c", nokey, 1, vals, vls));
			ARGK(perfd_keys(p, NULL, NULL, 0, &ks));
			ARGK(perfd_publish(p, NULL, "x", 1));
			ARGK(perfd_subscribe(p, NULL));
			ARGK(perfd_psubscribe(p, NULL));
			ARGK(perfd_append(p, NULL, NULL));
#undef ARGK
			if (perfd_command(p, NULL, NULL) || perfd_error_kind(p) != PERFD_E_ARG)
				bad++;
			if (perfd_upgrade_switch(p, NULL, 0) || perfd_error_kind(p) != PERFD_E_ARG)
				bad++;
			if (hv || frag)
				bad++;
			perfd_free(p);
			_exit(bad > 100 ? 100 : bad);
		}
		if (pid > 0)
			waitpid(pid, &st, 0);
		CHK(pid > 0 && WIFEXITED(st) && WEXITSTATUS(st) == 0,
			"AJ1 23 calls with a NULL name or text: each -1, PERFD_E_ARG (%d wrong, signal %d)",
			pid > 0 && WIFEXITED(st) ? WEXITSTATUS(st) : -1,
			pid > 0 && WIFSIGNALED(st) ? WTERMSIG(st) : 0);

		p = mk();
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AJ2 a link");
		p->fd = sv[0];
		w = frame(wire, BIN_RSP, p->next_id + 1, "\0", 1);    /* a miss */
		if (write(sv[1], wire, w) != (ssize_t)w)
			fails++;
		v = &w;
		vl = 9;
		rc = perfd_get(p, "c", "k", &v, &vl, NULL);
		CHK(rc == 0 && v == NULL && vl == 0,
			"AJ3 perfd_get's miss leaves *val NULL and *vlen 0, as hget's and jget's do (%d)", rc);
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- AK. error kinds say what happened\n");
	{
		static const char *const onekey[1] = { "k" };
		perfd_t *p = mk();
		unsigned char wire[256];
		struct pc_tw t;
		char lng[1200], *js, *frag = NULL, tmpl[] = "/tmp/perfdlinktest-XXXXXX";
		void *vals[1] = { NULL };
		size_t vls[1], w;
		int sv[2] = { -1, -1 }, rc, tfd;

		memset(lng, 'c', sizeof lng - 1);
		lng[sizeof lng - 1] = 0;
		js = perfd_stats(p, lng);
		CHK(!js && perfd_error_kind(p) == PERFD_E_ARG,
			"AK1 an admin request that does not fit is the caller's: PERFD_E_ARG (%d)", perfd_error_kind(p));
		free(js);
		js = perfd_create(p, lng, 0);
		CHK(!js && perfd_error_kind(p) == PERFD_E_ARG,
			"AK2 an operations request too: PERFD_E_ARG (%d)", perfd_error_kind(p));
		free(js);
		CHK(perfd_enable(p, NULL) == -1 && perfd_error_kind(p) == PERFD_E_ARG,
			"AK3 enable without a secret: PERFD_E_ARG (%d)", perfd_error_kind(p));

		CHK(socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AK4 a link");
		p->fd = sv[0];
		/* mget: a key found without a bulk value */
		pc_tw_init(&t, NULL, 0);
		pc_tw_map(&t);
		pc_tw_key(&t, "values");
		pc_tw_arr(&t);
		pc_tw_map(&t);
		pc_tw_key(&t, "found");
		pc_tw_bool(&t, 1);
		pc_tw_key(&t, "value");
		pc_tw_i64(&t, 5);
		pc_tw_end(&t);
		pc_tw_end(&t);
		pc_tw_end(&t);
		w = frame(wire, BIN_RSP, p->next_id + 1, t.b, t.n);
		pc_tw_free(&t);
		if (write(sv[1], wire, w) != (ssize_t)w)
			fails++;
		rc = perfd_mget(p, "c", onekey, 1, vals, vls);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_PROTOCOL && !vals[0],
			"AK5 mget: a found key whose value is not a bulk is PERFD_E_PROTOCOL, not NOMEM (%d)",
			perfd_error_kind(p));
		/* jget: the fragment cannot be copied */
		pc_tw_init(&t, NULL, 0);
		pc_tw_map(&t);
		pc_tw_key(&t, "found");
		pc_tw_bool(&t, 1);
		pc_tw_key(&t, "value");
		pc_tw_str(&t, "1");
		pc_tw_end(&t);
		w = frame(wire, BIN_RSP, p->next_id + 1, t.b, t.n);
		pc_tw_free(&t);
		if (write(sv[1], wire, w) != (ssize_t)w)
			fails++;
		malloc_fails = 1;
		rc = perfd_jget(p, "c", "k", NULL, &frag);
		malloc_fails = 0;
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_NOMEM && !frag,
			"AK6 jget: a fragment that cannot be copied is PERFD_E_NOMEM, not PROTOCOL (%d)",
			perfd_error_kind(p));
		/* upgrade_stage: the begin is answered, then the link closes under the chunk */
		pc_tw_init(&t, NULL, 0);
		pc_tw_map(&t);
		pc_tw_key(&t, "id");
		pc_tw_str(&t, "st1");
		pc_tw_end(&t);
		w = frame(wire, BIN_RSP, p->next_id + 1, t.b, t.n);
		pc_tw_free(&t);
		if (write(sv[1], wire, w) != (ssize_t)w)
			fails++;
		shutdown(sv[1], SHUT_WR);
		js = perfd_upgrade_stage(p, "0123456789", 10, "1.0", NULL, NULL, NULL);
		CHK(!js && perfd_error_kind(p) == PERFD_E_TRANSPORT && strstr(perfd_error(p), "chunk at 0"),
			"AK7 a chunk lost with the link is PERFD_E_TRANSPORT, not SERVER (%d: %s)",
			perfd_error_kind(p), perfd_error(p));
		free(js);
		close(sv[1]);
		perfd_free(p);

		/* upgrade_stage_file: no memory for the file is not a bad path */
		p = mk();
		tfd = mkstemp(tmpl);
		CHK(tfd >= 0 && write(tfd, "artifact", 8) == 8, "AK8 a file of 8 bytes");
		if (tfd >= 0)
			close(tfd);
		malloc_fails = 1;
		js = perfd_upgrade_stage_file(p, tmpl, "1.0", NULL, NULL, NULL);
		malloc_fails = 0;
		CHK(!js && perfd_error_kind(p) == PERFD_E_NOMEM,
			"AK9 stage_file: no memory for its bytes is PERFD_E_NOMEM, not ARG (%d)", perfd_error_kind(p));
		free(js);
		unlink(tmpl);
		perfd_free(p);
	}

	printf("--- AL. key material does not outlive its use\n");
	{
		perfd_t *p = mk();
		unsigned char m2[2 + 48];
		size_t sl;
		int sv[2] = { -1, -1 }, rc;

		/* a freed handle: its session keys, handshake state and enable secret are wiped */
		memset(&p->cs_send, 0x5a, sizeof p->cs_send);
		memset(&p->cs_recv, 0x5a, sizeof p->cs_recv);
		memset(&p->hs, 0x5a, sizeof p->hs);
		p->enable_sec = strdup("al-enable-secret");
		sl = strlen(p->enable_sec);
		watch(0, p, sizeof *p);
		watch(1, p->enable_sec, sl);
		perfd_free(p);
		CHK(free_snap[0] && !free_watch[0] &&
			sodium_is_zero(free_snap[0] + offsetof(perfd_t, cs_send), sizeof p->cs_send) &&
			sodium_is_zero(free_snap[0] + offsetof(perfd_t, cs_recv), sizeof p->cs_recv) &&
			sodium_is_zero(free_snap[0] + offsetof(perfd_t, hs), sizeof p->hs),
			"AL1 perfd_free wipes cs_send, cs_recv and hs before the handle is freed");
		CHK(free_snap[1] && !free_watch[1] && !holds((char *)free_snap[1], sl, "al-enable-secret"),
			"AL2 and the enable secret's copy");

		/* an async handshake: the state is wiped once msg2 is read, here one that fails */
		p = mk();
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AL3 a link");
		p->async = 1;
		p->st = PERFD_ST_CONNECTING;
		p->hs_stage = PD_HS_WAIT;
		p->fd = sv[0];
		fcntl(sv[0], F_SETFL, O_NONBLOCK);
		memset(&p->hs, 0x5a, sizeof p->hs);    /* as msg1 left it: an ephemeral key */
		memset(m2, 0, sizeof m2);
		m2[0] = 48;                            /* a msg2 frame no key opens */
		if (write(sv[1], m2, sizeof m2) != (ssize_t)sizeof m2)
			fails++;
		rc = perfd_read_ready(p);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_AUTH &&
			sodium_is_zero((const unsigned char *)&p->hs, sizeof p->hs),
			"AL4 the handshake state is wiped after msg2 (kind %d)", perfd_error_kind(p));
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- AM. the enable secret's copies are wiped\n");
	{
		perfd_t *p = mk();
		unsigned char wire[64];
		char seen[256];
		struct pc_tw t;
		size_t w, sl, qcap;
		ssize_t got;
		int sv[2] = { -1, -1 }, rc, rc2, n = 0;

		p->enable_sec = strdup("am-old-secret");
		watch(0, p->enable_sec, 13);
		priv_keep(p, "disable", NULL, 0);
		CHK(!p->enable_sec && free_snap[0] && !free_watch[0] &&
			!holds((char *)free_snap[0], 13, "am-old-secret"), "AM1 a disable wipes the kept secret");
		p->enable_sec = strdup("am-old-secret");
		watch(0, p->enable_sec, 13);
		pc_tw_init(&t, NULL, 0);
		pc_tw_map(&t);
		pc_tw_key(&t, "secret");
		pc_tw_str(&t, "am-new-secret");
		pc_tw_end(&t);
		priv_keep(p, "enable", t.b, t.n);
		pc_tw_free(&t);
		CHK(p->enable_sec && !strcmp(p->enable_sec, "am-new-secret") && !free_watch[0] &&
			!holds((char *)free_snap[0], 13, "am-old-secret"),
			"AM2 an enable with another secret wipes the one it replaces");

		CHK(socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AM3 a link");
		p->fd = sv[0];
		pc_tw_init(&t, NULL, 0);
		pc_tw_map(&t);
		pc_tw_end(&t);
		w = frame(wire, BIN_RSP, p->next_id + 1, t.b, t.n);
		pc_tw_free(&t);
		if (write(sv[1], wire, w) != (ssize_t)w)
			fails++;
		rc = perfd_enable(p, "am-enable-secret");
		CHK(rc == 0 && p->enable_sec && !strcmp(p->enable_sec, "am-enable-secret"),
			"AM4 enable answered and kept (%s)", rc ? perfd_error(p) : "ok");
		CHK(p->q && !holds(p->q, p->qcap, "am-enable-secret"),
			"AM5 the request queue no longer holds the secret it sent");
		/* the watch is the block's own length: a failed AM4 leaves a shorter one here, and a
		 * watch past its end would copy out of bounds where a "FAIL" line is due */
		sl = p->enable_sec ? strlen(p->enable_sec) : 0;
		if (sl)
			watch(0, p->enable_sec, sl);
		close(sv[1]);
		perfd_free(p);
		CHK(sl == 16 && !free_watch[0] && !holds((char *)free_snap[0], sl, "am-enable-secret"),
			"AM6 nor does the kept copy once the handle is freed");
		free_watch[0] = NULL;          /* a watch left set would copy from the next block there */

		/* a pipelined enable: the queue is wiped once flushed, and a queued one at the free */
		p = mk();
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AM7 a link");
		p->fd = sv[0];
		rc = perfd_append(p, "enable", "{\"secret\":\"am-pipe-secret\"}");
		rc2 = perfd_flush(p);
		CHK(rc == 0 && rc2 == 0 && p->q && !holds(p->q, p->qcap, "am-pipe-secret"),
			"AM8 perfd_append(\"enable\") + perfd_flush leave no secret in the queue (%d %d)",
			rc, rc2);
		rc = perfd_append(p, "enable", "{\"secret\":\"am-held-secret\"}");
		qcap = p->qcap;
		watch(0, p->q, qcap);
		close(sv[1]);
		perfd_free(p);
		CHK(rc == 0 && !free_watch[0] && !holds((char *)free_snap[0], qcap, "am-held-secret"),
			"AM9 an enable still queued is wiped when the handle is freed");
		free_watch[0] = NULL;

		/* an async enable: the queue at once, the write buffer once it is sent */
		p = mk();
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AM10 a link");
		p->async = 1;
		p->st = PERFD_ST_READY;
		p->hs_stage = PD_HS_DONE;
		p->fd = sv[0];
		fcntl(sv[0], F_SETFL, O_NONBLOCK);
		rc = perfd_submit(p, "enable", "{\"secret\":\"am-async-secret\"}", cb_count, &n);
		CHK(rc == 0 && p->q && !holds(p->q, p->qcap, "am-async-secret"),
			"AM11 perfd_submit(\"enable\") leaves no secret in the queue (%s)",
			rc ? perfd_error(p) : "ok");
		rc = perfd_push(p);
		fcntl(sv[1], F_SETFL, O_NONBLOCK);
		got = read(sv[1], seen, sizeof seen);
		CHK(rc == 0 && got > 0 && holds(seen, (size_t)got, "am-async-secret") &&
			p->w && !holds(p->w, p->wcap, "am-async-secret"),
			"AM12 nor in the write buffer once it went out (%d, %zd bytes sent)", rc, got);
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- AN. sockets are close-on-exec; a forked child cannot use its parent's handle\n");
	{
		perfd_opts o = PERFD_OPTS_INIT;
		struct sockaddr_un su;
		struct pollfd pf;
		perfd_t *p, *q;
		unsigned char wire[64];
		char upath[64], seen[64];
		struct timeval tv = { 0, 200000 };
		size_t w;
		ssize_t got;
		int lport = 0, lfd = listen_local(&lport), ufd, fd, sv[2] = { -1, -1 }, st = -1, rc;
		pid_t pid;

#define CLOEXEC(f) ((f) >= 0 && (fcntl((f), F_GETFD) & FD_CLOEXEC))
		fd = sock_connect("127.0.0.1", lport, NULL, 1000);
		CHK(lfd >= 0 && CLOEXEC(fd), "AN1 a TCP dial's socket is close-on-exec");
		if (fd >= 0)
			close(fd);
		snprintf(upath, sizeof upath, "/tmp/perfdlinktest-%d.sock", (int)getpid());
		unlink(upath);
		memset(&su, 0, sizeof su);
		su.sun_family = AF_UNIX;
		snprintf(su.sun_path, sizeof su.sun_path, "%s", upath);
		ufd = socket(AF_UNIX, SOCK_STREAM, 0);
		if (ufd < 0 || bind(ufd, (struct sockaddr *)&su, sizeof su) != 0 || listen(ufd, 4) != 0)
			fails++;
		fd = sock_connect(NULL, 0, upath, 0);
		CHK(CLOEXEC(fd), "AN2 a Unix-socket dial's too");
		if (fd >= 0)
			close(fd);
		if (ufd >= 0)
			close(ufd);
		unlink(upath);
		o.spares = PERFD_SPARES_NONE;
		q = perfd_connect_async("127.0.0.1", lport, &o);
		CHK(q && CLOEXEC(q->fd), "AN3 an async dial's too");
		if (q) {
			pf.fd = q->fd;
			pf.events = POLLOUT;
			poll(&pf, 1, 1000);            /* the loopback connect lands */
			q->st = PERFD_ST_READY;
			q->hs_stage = PD_HS_DONE;
			rc = perfd_pubsub_udp(q, 0, 1000);
			CHK(rc == 0 && CLOEXEC(perfd_pubsub_udp_fd(q)),
				"AN4 and the UDP stream's (%d, %s)", rc, rc ? perfd_error(q) : "ok");
			perfd_free(q);
		}
#undef CLOEXEC
		if (lfd >= 0)
			close(lfd);

		p = mk();
		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AN5 a link");
		p->fd = sv[0];
		setsockopt(sv[0], SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
		fflush(stdout);
		pid = fork();
		if (pid == 0) {
			int ok = perfd_ping(p) == -1 && perfd_error_kind(p) == PERFD_E_STATE;

			perfd_free(p);                 /* the inherited copy goes; the parent's stays */
			_exit(ok ? 0 : 1);
		}
		if (pid > 0)
			waitpid(pid, &st, 0);
		CHK(pid > 0 && WIFEXITED(st) && WEXITSTATUS(st) == 0,
			"AN6 the child's call on the parent's handle is PERFD_E_STATE (status %d)", st);
		fcntl(sv[1], F_SETFL, O_NONBLOCK);
		got = read(sv[1], seen, sizeof seen);
		CHK(got < 0, "AN7 and nothing went out on the parent's link (%zd bytes)", got);
		w = frame(wire, BIN_RSP, p->next_id + 1, "perfd", 5);
		if (write(sv[1], wire, w) != (ssize_t)w)
			fails++;
		rc = perfd_ping(p);
		CHK(rc == 0, "AN8 the parent's handle still works (%s)", rc ? perfd_error(p) : "ok");
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- AO. async: the reply to an abandoned pubsub_udp setup is not the new stream's\n");
	{
		perfd_opts o = PERFD_OPTS_INIT;
		unsigned char wire[256], sid[2][8] = { { 0 } }, key[2][PFP_KEY] = { { 0 } };
		char hex[2 * PFP_KEY + 1];
		unsigned long long id[2] = { 0, 0 };
		struct pollfd pf;
		struct pc_tw t;
		perfd_t *q;
		size_t w;
		int lport = 0, lfd = listen_local(&lport), sfd = -1, k, rc = -1;

		o.spares = PERFD_SPARES_NONE;
		q = lfd >= 0 ? perfd_connect_async("127.0.0.1", lport, &o) : NULL;
		if (q) {
			pf.fd = q->fd;
			pf.events = POLLOUT;
			poll(&pf, 1, 1000);
			sfd = accept(lfd, NULL, NULL);
			q->st = PERFD_ST_READY;
			q->hs_stage = PD_HS_DONE;
		}
		CHK(q && sfd >= 0, "AO1 an async handle on a TCP link");
		for (k = 0; q && k < 2; k++) {     /* asked, then asked again before the reply */
			rc = perfd_pubsub_udp(q, 0, 1000);
			id[k] = q->next_id;
			memset(sid[k], 0x11 * (k + 1), sizeof sid[k]);
			memset(key[k], 0x21 * (k + 1), sizeof key[k]);
		}
		CHK(rc == 0 && perfd_push(q) == 0, "AO2 two setups sent (%d)", rc);
		for (k = 0; q && sfd >= 0 && k < 2; k++) {
			pc_tw_init(&t, NULL, 0);
			pc_tw_map(&t);
			pc_tw_key(&t, "stream");
			sodium_bin2hex(hex, sizeof hex, sid[k], sizeof sid[k]);
			pc_tw_str(&t, hex);
			pc_tw_key(&t, "key");
			sodium_bin2hex(hex, sizeof hex, key[k], sizeof key[k]);
			pc_tw_str(&t, hex);
			pc_tw_end(&t);
			w = frame(wire, BIN_RSP, id[k], t.b, t.n);
			pc_tw_free(&t);
			if (write(sfd, wire, w) != (ssize_t)w)
				fails++;
		}
		if (q) {
			pf.fd = q->fd;
			pf.events = POLLIN;
			poll(&pf, 1, 1000);
			rc = perfd_read_ready(q);
		}
		CHK(q && rc == 0 && q->udp && q->udp->stream == pfp_get64(sid[1]) &&
			!memcmp(q->udp->key, key[1], PFP_KEY),
			"AO3 the stream and key are the second setup's, the first's reply ignored");
		perfd_free(q);
		if (sfd >= 0)
			close(sfd);
		if (lfd >= 0)
			close(lfd);
	}

	printf("--- AP. an adopted link drops the old one's subscriptions and UDP stream, and says so\n");
	{
		perfd_t *p = mk(), *s = mk();
		int sv[2] = { -1, -1 }, rc;

		p->udp = calloc(1, sizeof *p->udp);
		CHK(p->udp && s && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AP1 a stream, a new link");
		if (p->udp) {
			p->udp->fd = socket(AF_INET, SOCK_DGRAM, 0);
			fcntl(p->udp->fd, F_SETFL, O_NONBLOCK);
			p->udp->state = PD_UDP_ACTIVE;
			p->udp->ack_due_ms = now_ms_lib() + 60000;
		}
		p->ps_subs = 3;                        /* subscribed on the old connection */
		s->fd = sv[0];
		adopt_conn(p, s);                      /* what failover, a re-dial and a move all do */
		perfd_free(s);
		CHK(p->ps_subs == 0, "AP2 the subscriptions count is the new connection's: none (%d)", p->ps_subs);
		CHK(perfd_pubsub_udp_fd(p) < 0, "AP3 the stream is dropped");
		rc = perfd_pubsub_udp_ready(p);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_TRANSPORT,
			"AP4 the next _ready says it ended (%d: %s)", rc, perfd_error(p));
		CHK(perfd_pubsub_udp_ready(p) == 0, "AP5 once");
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- AQ. more than eight secrets are refused, not cut to eight\n");
	{
		static const char *const nine[] = { "s1", "s2", "s3", "s4", "s5", "s6", "s7", "s8", "s9",
			NULL };
		static const char *const host[1] = { "127.0.0.1" };
		static const int port[1] = { 1 };
		perfd_opts o = PERFD_OPTS_INIT;
		perfd_apool *pool;
		perfd_t *q;

		o.spares = PERFD_SPARES_NONE;
		o.secrets = nine;
		errk(NULL, PERFD_E_NONE, "");
		q = perfd_connect_async("127.0.0.1", 1, &o);
		CHK(!q && perfd_error_kind(NULL) == PERFD_E_ARG,
			"AQ1 nine secrets: no handle, PERFD_E_ARG (%d: %s)", perfd_error_kind(NULL), perfd_error(NULL));
		perfd_free(q);
		errk(NULL, PERFD_E_NONE, "");
		q = perfd_connect("127.0.0.1", 1, &o);
		CHK(!q && perfd_error_kind(NULL) == PERFD_E_ARG,
			"AQ2 the blocking connect the same, before any dial (%d)", perfd_error_kind(NULL));
		perfd_free(q);
		pool = perfd_apool_new_seeds(host, port, 1, "c", &o, 4);
		CHK(!pool && perfd_error_kind(NULL) == PERFD_E_ARG, "AQ3 and the async pool (%d)",
			perfd_error_kind(NULL));
		perfd_apool_free(pool);
		o.secrets = nine + 1;                  /* eight */
		q = pd_alloc(&o);
		CHK(q && q->nsec == 8 && !strcmp(q->sec[7], "s9"), "AQ4 eight are kept, all of them");
		perfd_free(q);
	}

	printf("--- AR. perfd_error(NULL) is each thread's own\n");
	{
		pthread_t t;
		int ok;

		errk(NULL, PERFD_E_ARG, "this thread's failure");
		ok = pthread_create(&t, NULL, other_thread_fails, NULL) == 0;
		if (ok)
			pthread_join(t, NULL);
		CHK(ok && !strcmp(perfd_error(NULL), "this thread's failure") &&
			perfd_error_kind(NULL) == PERFD_E_ARG,
			"AR1 another thread's failed connect does not overwrite it (%s)", perfd_error(NULL));
	}

	printf("--- AS. a child forked inside a callback frees its copy's sockets at perfd_free\n");
	{
		perfd_t *p = mk();
		int sv[2] = { -1, -1 }, st = -1, ufd = -1;
		pid_t pid;

		CHK(p && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AS1 a link and a UDP stream");
		p->fd = sv[0];
		p->udp = calloc(1, sizeof *p->udp);
		if (p->udp) {
			p->udp->fd = ufd = socket(AF_INET, SOCK_DGRAM, 0);
			p->udp->state = PD_UDP_ACTIVE;
		}
		p->disp = 1;                           /* the parent is inside a callback */
		fflush(stdout);
		pid = fork();
		if (pid == 0) {
			int bad = 0;

			/* refused like every other call on the inherited copy, and nothing touched */
			if (!(perfd_pubsub_udp_off(p) == -1 && perfd_error_kind(p) == PERFD_E_STATE))
				bad |= 1;
			if (!(perfd_pubsub_udp(p, 0, 100) == -1 && perfd_error_kind(p) == PERFD_E_STATE))
				bad |= 2;
			/* the child never returns to the dispatcher: its free must close the sockets now */
			perfd_free(p);
			if (!(fcntl(sv[0], F_GETFD) == -1 && errno == EBADF))
				bad |= 4;
			if (!(ufd >= 0 && fcntl(ufd, F_GETFD) == -1 && errno == EBADF))
				bad |= 8;
			_exit(bad);
		}
		if (pid > 0)
			waitpid(pid, &st, 0);
		CHK(pid > 0 && WIFEXITED(st) && !(WEXITSTATUS(st) & 12),
			"AS2 the child's perfd_free closed its copies of the link and the stream (status %d)",
			st);
		CHK(pid > 0 && WIFEXITED(st) && !(WEXITSTATUS(st) & 3),
			"AS3 perfd_pubsub_udp_off and perfd_pubsub_udp there are PERFD_E_STATE (status %d)", st);
		CHK(fcntl(sv[0], F_GETFD) != -1 && ufd >= 0 && fcntl(ufd, F_GETFD) != -1 && !p->free_req,
			"AS4 the parent's link, stream and handle are untouched");
		p->disp = 0;
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- AT. S536: a silent owner - marked from its reply, failed at once with nothing sent, "
		"cleared by READY or by time; a dead link marks too\n");
	{
		static const char miss[1] = { 0 };
		static const char unav[] = "owner unavailable (node 2)";
		perfd_t *p = mk(), *t = mk();
		int sv[2] = { -1, -1 }, tv2[2] = { -1, -1 }, rc;
		char k2[16], k2b[16], k1[16], k3[16], why[64];
		struct stub st;
		int i;
		pthread_t th;
		unsigned char wire[512];
		size_t w;
		struct timeval tmo = { 0, 300000 };
		long long nv = 0;

		CHK(p && t && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AT1 a link");
		/* a call the old code sends would otherwise wait for ever on a stub that is not there */
		setsockopt(sv[0], SOL_SOCKET, SO_RCVTIMEO, &tmo, sizeof tmo);
		p->fd = sv[0];
		shard3(p);
		k2b[0] = 0;
		for (i = 0; i < 1000 && !k2b[0]; i++) {    /* a second key of node 2's */
			int o;

			snprintf(k2b, sizeof k2b, "q%d", i);
			o = route_rank_nth(p, "c", k2b, 0);
			if (o < 0 || p->mem[o].node != 2)
				k2b[0] = 0;
		}
		CHK(key_of(p, 2, k2, sizeof k2) == 0 && k2b[0] && key_of(p, 1, k1, sizeof k1) == 0 &&
			key_of(p, 3, k3, sizeof k3) == 0,
			"AT2 two keys node 2 owns (%s, %s), one of node 1's (%s), one of node 3's (%s)",
			k2, k2b, k1, k3);

		memset(&st, 0, sizeof st);
		st.fd = sv[1];
		st.flags = BIN_F_ERR;
		st.body = unav;
		st.n = sizeof unav - 1;
		pthread_create(&th, NULL, stub_answer, &st);
		rc = perfd_get(p, "c", k2, NULL, NULL, NULL);
		pthread_join(th, NULL);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_UNAVAILABLE && st.got == 1,
			"AT3 the daemon's \"owner unavailable (node 2)\" is PERFD_E_UNAVAILABLE (%d: %s)",
			perfd_error_kind(p), perfd_error(p));
		CHK(!strcmp(perfd_member_state(p, 1, why, sizeof why), "unavailable") &&
			strstr(why, "ms left"),
			"AT4 and marks node 2: perfd_member_state says unavailable (%s, %s)",
			perfd_member_state(p, 1, NULL, 0), why);

		rc = perfd_get(p, "c", k2, NULL, NULL, NULL);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_UNAVAILABLE && quiet(sv[1]) &&
			p->unav_fast == 1 && strstr(perfd_error(p), "owner unavailable (node 2)"),
			"AT5 the next call on node 2's key fails at once, nothing sent (%d, %llu: %s)",
			perfd_error_kind(p), p->unav_fast, perfd_error(p));
		rc = perfd_get(p, "c", k2b, NULL, NULL, NULL);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_UNAVAILABLE && quiet(sv[1]) &&
			p->unav_fast == 2,
			"AT5a and so does another key node 2 owns: two keys of the silent node, ONE request "
			"sent (%d: %s)", perfd_error_kind(p), perfd_error(p));
		{
			/* S536, 12-12 ("mget per mode"): an mget holding one of the marked node's keys fails
			 * whole, at once, nothing sent - as a get of that key does */
			const char *mk2[2] = { k1, k2 };
			void *mv[2] = { (void *)1, (void *)1 };
			size_t ml[2] = { 9, 9 };
			int mst[2] = { -1, -1 };

			rc = perfd_mget(p, "c", mk2, 2, mv, ml);
			CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_UNAVAILABLE && quiet(sv[1]) &&
				p->unav_fast == 3 && strstr(perfd_error(p), "owner unavailable (node 2)") &&
				!mv[0] && !mv[1],
				"AT5b an mget of node 1's and node 2's keys fails at once, PERFD_E_UNAVAILABLE "
				"naming node 2, nothing sent (%d, %llu: %s)", perfd_error_kind(p), p->unav_fast,
				perfd_error(p));
			rc = perfd_mget_ex(p, "c", mk2, 2, mv, ml, mst);
			CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_UNAVAILABLE && quiet(sv[1]) &&
				p->unav_fast == 4,
				"AT5c perfd_mget_ex the same - no per-key status for a silent owner (%d: %s)",
				perfd_error_kind(p), perfd_error(p));
		}

		memset(&st, 0, sizeof st);
		st.fd = sv[1];
		st.body = miss;
		st.n = 1;
		pthread_create(&th, NULL, stub_answer, &st);
		rc = perfd_get(p, "c", k1, NULL, NULL, NULL);
		pthread_join(th, NULL);
		CHK(rc == 0 && st.got == 1, "AT6 a key another node owns still goes out (%d: %s)", rc,
			perfd_error(p));

		/* node 2's READY arrives on the link: read before the call is refused, so it goes out */
		w = push_frame(wire, sizeof wire, "state", "10.9.0.2", 7002, 2, "ready");
		CHK(w && write(sv[1], wire, w) == (ssize_t)w, "AT7 a state push: node 2 is ready");
		memset(&st, 0, sizeof st);
		st.fd = sv[1];
		st.body = miss;
		st.n = 1;
		pthread_create(&th, NULL, stub_answer, &st);
		rc = perfd_get(p, "c", k2, NULL, NULL, NULL);
		pthread_join(th, NULL);
		CHK(rc == 0 && st.got == 1 && strcmp(perfd_member_state(p, 1, NULL, 0), "unavailable"),
			"AT8 READY ends the mark at once: the next call on node 2's key reaches it (%d: %s)",
			rc, perfd_error(p));

		/* the mark runs out by itself */
		p->unav_ms = 40;
		memset(&st, 0, sizeof st);
		st.fd = sv[1];
		st.flags = BIN_F_ERR;
		st.body = unav;
		st.n = sizeof unav - 1;
		pthread_create(&th, NULL, stub_answer, &st);
		(void)perfd_get(p, "c", k2, NULL, NULL, NULL);
		pthread_join(th, NULL);
		CHK(!strcmp(perfd_member_state(p, 1, NULL, 0), "unavailable"), "AT9 marked again");
		usleep(60000);
		memset(&st, 0, sizeof st);
		st.fd = sv[1];
		st.body = miss;
		st.n = 1;
		pthread_create(&th, NULL, stub_answer, &st);
		rc = perfd_get(p, "c", k2, NULL, NULL, NULL);
		pthread_join(th, NULL);
		CHK(rc == 0 && st.got == 1, "AT10 past its time the call goes out again (%d: %s)", rc,
			perfd_error(p));
		{
			/* the daemon fails a whole mget "owner unavailable (node 2)": marked as a get's */
			const char *mk1[1] = { k1 };
			void *mv[1] = { NULL };
			size_t ml[1] = { 0 };

			memset(&st, 0, sizeof st);
			st.fd = sv[1];
			st.flags = BIN_F_ERR;
			st.body = unav;
			st.n = sizeof unav - 1;
			pthread_create(&th, NULL, stub_answer, &st);
			rc = perfd_mget(p, "c", mk1, 1, mv, ml);
			pthread_join(th, NULL);
			CHK(rc == -1 && st.got == 1 && perfd_error_kind(p) == PERFD_E_UNAVAILABLE &&
				!strcmp(perfd_member_state(p, 1, NULL, 0), "unavailable"),
				"AT10a an mget the daemon fails \"owner unavailable (node 2)\" is "
				"PERFD_E_UNAVAILABLE and marks node 2 (%d %s: %s)", perfd_error_kind(p),
				perfd_member_state(p, 1, NULL, 0), perfd_error(p));
			usleep(60000);                 /* AT12 marks node 2 afresh */
		}

		/* a routed call whose link to node 2 dies under it, and that is not carried elsewhere */
		p->unav_ms = 2000;
		CHK(socketpair(AF_UNIX, SOCK_STREAM, 0, tv2) == 0, "AT11 a standby on node 2, its node gone");
		close(tv2[1]);
		t->fd = tv2[0];
		t->is_child = 1;
		t->active_node = 2;
		t->last_reply_ms = now_ms_lib();       /* not looked at first: the call finds it dead */
		p->spare[0] = t;
		p->nspare = 1;
		rc = perfd_add(p, "c", k2, 1, 0, &nv);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_TRANSPORT && p->nspare == 0 &&
			!strcmp(perfd_member_state(p, 1, NULL, 0), "unavailable"),
			"AT12 an add whose link to node 2 died (not replayed) marks node 2 (%d %s: %s)",
			perfd_error_kind(p), perfd_member_state(p, 1, NULL, 0), perfd_error(p));
		rc = perfd_get(p, "c", k2, NULL, NULL, NULL);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_UNAVAILABLE && quiet(sv[1]),
			"AT13 so a read of its key fails at once, nothing sent (%d: %s)",
			perfd_error_kind(p), perfd_error(p));
		/* a joined for it ends the mark too */
		push_member(p, "joined", "10.9.0.2", 7002, 2, "ready");
		CHK(strcmp(perfd_member_state(p, 1, NULL, 0), "unavailable") != 0,
			"AT14 a joined for node 2 ends its mark (%s)", perfd_member_state(p, 1, NULL, 0));

		/* rule 7: the fleet pushes "state unavailable" for node 3 - marked until it says ready,
		 * not for the 2 s */
		p->unav_ms = 40;
		push_member(p, "state", "10.9.0.3", 7003, 3, "unavailable");
		rc = perfd_get(p, "c", k3, NULL, NULL, NULL);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_UNAVAILABLE && quiet(sv[1]) &&
			!strcmp(perfd_member_state(p, 2, why, sizeof why), "unavailable") &&
			strstr(why, "fleet"),
			"AT15 a pushed \"state unavailable\" fails node 3's key at once, nothing sent (%s: %s)",
			why, perfd_error(p));
		usleep(60000);
		rc = perfd_get(p, "c", k3, NULL, NULL, NULL);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_UNAVAILABLE && quiet(sv[1]),
			"AT16 and still past the time a mark of the handle's own would last (%d: %s)",
			perfd_error_kind(p), perfd_error(p));
		push_member(p, "state", "10.9.0.3", 7003, 3, "ready");
		memset(&st, 0, sizeof st);
		st.fd = sv[1];
		st.body = miss;
		st.n = 1;
		pthread_create(&th, NULL, stub_answer, &st);
		rc = perfd_get(p, "c", k3, NULL, NULL, NULL);
		pthread_join(th, NULL);
		CHK(rc == 0 && st.got == 1, "AT17 its \"state ready\" ends it: the call reaches node 3 (%d: %s)",
			rc, perfd_error(p));
		close(sv[1]);
		perfd_free(p);
	}

	printf("--- AU. S536: never a member not ready, nor one marked silent - a hint, a fresh joined\n");
	{
		perfd_t *p = mk(), *t = mk();
		unsigned long long h;
		char k3[16];
		int o;

		shard3(p);
		p->route_ok = 0;                       /* proxy: no map, the holder table */
		p->hints = calloc(HINT_SLOTS, sizeof *p->hints);
		p->route_hints = p->hints != NULL;
		t->is_child = 1;
		t->active_node = 3;
		p->spare[0] = t;
		p->nspare = 1;
		snprintf(k3, sizeof k3, "hk");
		h = hint_hash("c", k3);
		hint_put(p, h, 3, 0);
		CHK(p->route_hints && route_pick(p, "c", k3) == t, "AU1 a hint to node 3 goes to its standby");
		push_member(p, "state", "10.9.0.3", 7003, 3, "recovering");
		hint_put(p, h, 3, 0);
		CHK(route_pick(p, "c", k3) == p,
			"AU2 not once node 3 recovers: the hint is dropped, the call goes the default way");
		push_member(p, "state", "10.9.0.3", 7003, 3, "ready");
		hint_put(p, h, 3, 0);
		unav_mark(p, 3);
		CHK(route_pick(p, "c", k3) == p, "AU3 nor while node 3 is marked silent");
		perfd_free(p);

		/* a member admitted while it still recovers is learned and never routed to; a joined ends a
		 * mark but leaves it out by its state */
		p = mk();
		shard3(p);
		unav_mark(p, 3);
		push_member(p, "joined", "10.9.0.3", 7003, 3, "recovering");
		CHK(!strcmp(perfd_member_state(p, 2, NULL, 0), "not-ready"),
			"AU4 a joined still recovering: no mark, not ready (%s)",
			perfd_member_state(p, 2, NULL, 0));
		for (o = 0; o < 200; o++) {
			char k[16];
			int r;

			snprintf(k, sizeof k, "z%d", o);
			r = route_rank_nth(p, "c", k, 0);
			if (r >= 0 && p->mem[r].node == 3)
				break;
		}
		CHK(o == 200, "AU5 and no key of 200 is routed to it");
		perfd_free(p);
	}

	printf("--- AV. S536: the event-loop handle and the async pool keep the same mark\n");
	{
		static const char unav[] = "owner unavailable (node 2)";
		perfd_t *p = mk();
		perfd_apool *pool = calloc(1, sizeof *pool);
		struct pd_aslot sl;
		int sv[2] = { -1, -1 }, rc, fired = 0, port = 0;
		char k2[16], err[128] = "", host[46];
		unsigned char wire[512];
		size_t w;

		CHK(p && pool && socketpair(AF_UNIX, SOCK_STREAM, 0, sv) == 0, "AV1 an event-loop handle");
		fcntl(sv[0], F_SETFL, O_NONBLOCK);
		p->fd = sv[0];
		p->async = 1;
		p->st = PERFD_ST_READY;
		p->hs_stage = PD_HS_DONE;
		shard3(p);
		key_of(p, 2, k2, sizeof k2);
		rc = perfd_submit_kv(p, PERFD_V_GET, "c", k2, NULL, 0, 0, 0, cb_err, err);
		w = frame(wire, BIN_RSP, p->next_id, unav, sizeof unav - 1);
		wire[3] = BIN_F_ERR;
		CHK(rc == 0 && perfd_push(p) == 0 && write(sv[1], wire, w) == (ssize_t)w &&
			perfd_read_ready(p) == 0 && strstr(err, "owner unavailable"),
			"AV2 a get answered \"owner unavailable (node 2)\" (%s)", err);
		while (!quiet(sv[1])) {                /* the request */
			char c;

			if (read(sv[1], &c, 1) != 1)
				break;
		}
		CHK(!strcmp(perfd_member_state(p, 1, NULL, 0), "unavailable"), "AV3 marks node 2 on the handle");
		rc = perfd_submit_kv(p, PERFD_V_GET, "c", k2, NULL, 0, 0, 0, cb_count, &fired);
		CHK(rc == -1 && perfd_error_kind(p) == PERFD_E_UNAVAILABLE && perfd_inflight(p) == 0 &&
			perfd_push(p) == 0 && quiet(sv[1]) && !fired,
			"AV4 a submit of its key is -1 PERFD_E_UNAVAILABLE: nothing queued, no callback (%s)",
			perfd_error(p));
		w = push_frame(wire, sizeof wire, "state", "10.9.0.2", 7002, 2, "draining");
		CHK(w && write(sv[1], wire, w) == (ssize_t)w && perfd_read_ready(p) == 0 &&
			!p->mem[1].ready && p->mem[1].draining,
			"AV5a a draining push does not make it routable (S536: only READY is asked)");
		w = push_frame(wire, sizeof wire, "state", "10.9.0.2", 7002, 2, "ready");
		CHK(w && write(sv[1], wire, w) == (ssize_t)w && perfd_read_ready(p) == 0 &&
			perfd_submit_kv(p, PERFD_V_GET, "c", k2, NULL, 0, 0, 0, cb_count, &fired) == 0,
			"AV5 its ready push ends the mark: the submit is queued");
		(void)perfd_push(p);                   /* out, so the pool's look below sends nothing */

		/* the pool: the router keeps the marks a get finds */
		pool->pid = getpid();
		pool->route = 1;
		pool->max = 2;
		pool->slot = calloc(2, sizeof *pool->slot);
		snprintf(pool->col, sizeof pool->col, "c");
		p->learned_async = 1;                  /* no members request: this list is the router's */
		p->async_learn_ms = now_ms_lib() + 600000;
		pool->router = p;
		memset(&sl, 0, sizeof sl);
		sl.pool = pool;
		apool_unav(&sl, unav);
		CHK(!strcmp(perfd_member_state(p, 1, NULL, 0), "unavailable"),
			"AV6 a pool get answered \"owner unavailable (node 2)\" marks it on the router");
		while (!quiet(sv[1])) {
			char c;

			if (read(sv[1], &c, 1) != 1)
				break;
		}
		rc = perfd_apool_get(pool, k2, cb_count, &fired);
		CHK(rc == -1 && perfd_error_kind(NULL) == PERFD_E_UNAVAILABLE && pool->n == 0 &&
			pool->st.dials == 0 && quiet(sv[1]),
			"AV7 so a get of its key fails at once: no handle, no dial, nothing sent (%d: %s)",
			perfd_error_kind(NULL), perfd_error(NULL));
		/* a slot pinned to node 3 whose link died under its get */
		sl.pd = mk();
		snprintf(sl.host, sizeof sl.host, "10.9.0.3");
		sl.port = 7003;
		errk(sl.pd, PERFD_E_TRANSPORT, "connection closed");
		apool_unav(&sl, "connection closed");
		CHK(!strcmp(perfd_member_state(p, 2, NULL, 0), "unavailable"),
			"AV8 a pool handle on node 3 that died under its get marks node 3");
		perfd_free(sl.pd);
		push_member(p, "state", "10.9.0.2", 7002, 2, "ready");
		CHK(apool_owner(pool, k2, host, &port) == 0 && !strcmp(host, "10.9.0.2") && port == 7002,
			"AV9 node 2's READY on the router: its keys go to it again (%s:%d)", host, port);
		close(sv[1]);
		perfd_apool_free(pool);
	}

	printf("--- AW. S537: a degraded member - still routed to for its own keys, the last choice "
		"wherever there is another, said by perfd_member_state, cleared by its ready push\n");
	{
		perfd_t *p = mk(), *t2 = mk(), *t3 = mk(), *q = mk(), *r = mk();
		char k2[16], ks[16], why[96], was[16] = "";
		struct pc_tw w;
		int i, o, node = 0, nodes[3] = { 1, 2, 3 }, lfd[3], lport[3];
		long long now = now_ms_lib();

		shard3(p);
		t2->is_child = t3->is_child = 1;
		t2->active_node = 2;
		t3->active_node = 3;
		p->spare[0] = t2;
		p->spare[1] = t3;
		p->nspare = 2;
		i = key_of(p, 2, k2, sizeof k2);
		push_member(p, "state", "10.9.0.2", 7002, 2, "degraded");
		o = route_rank_nth(p, "c", k2, 0);
		CHK(i == 0 && p->mem[1].ready && p->mem[1].degraded && !unav_live(&p->mem[1]) && o == 1 &&
			route_pick(p, "c", k2) == t2 && unav_holder(p, "c", k2, &node) == 1,
			"AW1 a \"state degraded\" push leaves node 2 ready and unmarked: its own shard key "
			"still ranks to it, goes to its standby, and the async pool's owner is still node 2 "
			"(ready %d, rank %d)", p->mem[1].ready, o);
		snprintf(was, sizeof was, "%s", perfd_member_state(p, 1, why, sizeof why));
		unav_mark(p, 2);
		o = !strcmp(perfd_member_state(p, 1, NULL, 0), "unavailable");
		unav_clear(p, &p->mem[1]);
		CHK(!strcmp(was, "degraded") && strstr(why, "lossy") && o &&
			!strcmp(perfd_member_state(p, 1, NULL, 0), "degraded"),
			"AW2 perfd_member_state says degraded (%s: %s); a mark of silence wins over it, "
			"and when it ends degraded again", was, why);

		/* spread, K = 2: a key node 2 ranks first for and node 3 second */
		p->route_k = 2;
		ks[0] = 0;
		for (i = 0; i < 4000 && !ks[0]; i++) {
			int a, b;

			snprintf(ks, sizeof ks, "s%d", i);
			a = route_rank_nth(p, "c", ks, 0);
			b = route_rank_nth(p, "c", ks, 1);
			if (a != 1 || b != 2)
				ks[0] = 0;
		}
		CHK(ks[0] && route_pick(p, "c", ks) == t3 && unav_holder(p, "c", ks, &node) == 2,
			"AW3 spread: of a key's holders, degraded node 2 first by the map (%s), the call "
			"and the async pool's dial go to its co-holder node 3", ks);
		p->nspare = 1;                         /* node 3's standby out of reach */
		CHK(ks[0] && route_pick(p, "c", ks) == t2,
			"AW4 with no other holder connected, the degraded one still takes it, not the forward");
		p->nspare = 2;

		/* failover: the standby the fleet does not find lossy first, the degraded one before a
		 * member that does not serve */
		t2->last_reply_ms = now;
		t3->last_reply_ms = now - 1000;
		o = pick_spare(p);
		push_member(p, "state", "10.9.0.3", 7003, 3, "recovering");
		t2->last_reply_ms = now - 1000;
		t3->last_reply_ms = now;
		i = pick_spare(p);
		CHK(o == 1 && i == 0, "AW5 failover takes node 3's standby over degraded node 2's, though "
			"node 2's answered last (%d), and node 2's over a node 3 not serving (%d)", o, i);
		push_member(p, "state", "10.9.0.3", 7003, 3, "ready");

		/* a re-dial: three members on local listeners, node 1 the dead one, node 2 degraded - the
		 * first link the plaintext dial lands is adopted */
		for (i = 0; i < 3; i++)
			lfd[i] = listen_local(&lport[i]);
		q->nmem = 3;
		for (i = 0; i < 3; i++) {
			snprintf(q->mem[i].addr, sizeof q->mem[i].addr, "127.0.0.1");
			q->mem[i].port = lport[i];
			q->mem[i].node = i + 1;
			q->mem[i].ready = 1;
		}
		q->active_node = 1;
		q->o_connect_ms = 300;
		q->o_io_ms = 100;                      /* the landed link's worker look, unanswered */
		push_member(q, "state", "127.0.0.1", lport[1], 2, "degraded");
		CHK(lfd[0] >= 0 && lfd[1] >= 0 && lfd[2] >= 0 && redial_any(q, 0) == 0 &&
			q->active_node == 3,
			"AW6 a re-dial goes to node 3, not to degraded node 2 listed before it (node %d)",
			q->active_node);

		/* a spreading handle on a member that turns degraded moves off it, which stays ready */
		r->want_spares = -1;
		r->policy = PERFD_POLICY_ROUND_ROBIN;
		r->nmem = 2;
		for (i = 0; i < 2; i++) {
			snprintf(r->mem[i].addr, sizeof r->mem[i].addr, "10.9.0.%d", i + 1);
			r->mem[i].port = 7001 + i;
			r->mem[i].node = i + 1;
			r->mem[i].ready = 1;
		}
		r->active_node = 1;
		push_member(r, "state", "10.9.0.1", 7001, 1, "degraded");
		CHK(r->spread_due && r->spread_node == -1 && r->mem[0].ready && r->mem[0].degraded,
			"AW7 a spreading handle whose member turns degraded is due to move off it, the "
			"member still ready (due %d, ready %d)", r->spread_due, r->mem[0].ready);

		/* the member list's word, and the conninfo look's */
		members_tree(&w, 0, nodes, 3, "degraded");
		perfd_free(r);
		r = mk();
		CHK(parse_members(r, w.b, w.n) == 3 && r->mem[1].ready &&
			r->mem[1].degraded && !strcmp(perfd_member_state(r, 1, NULL, 0), "degraded") &&
			state_usable("degraded", 8),
			"AW8 a member listed \"degraded\", or a conninfo saying so, is ready (serving), and "
			"degraded (%s)", perfd_member_state(r, 1, NULL, 0));
		pc_tw_free(&w);

		/* its ready push ends it */
		push_member(p, "state", "10.9.0.2", 7002, 2, "ready");
		t2->last_reply_ms = now;
		t3->last_reply_ms = now - 1000;
		CHK(!strcmp(was, "degraded") && !p->mem[1].degraded &&
			!strcmp(perfd_member_state(p, 1, NULL, 0), "standby") &&
			route_pick(p, "c", ks) == t2 && pick_spare(p) == 0,
			"AW9 \"state ready\" clears degraded: standby again, its spread key and the failover "
			"go to it first (%s)", perfd_member_state(p, 1, NULL, 0));
		p->spare[0] = p->spare[1] = NULL;
		p->nspare = 0;
		perfd_free(t2);
		perfd_free(t3);
		perfd_free(p);
		perfd_free(q);
		perfd_free(r);
		for (i = 0; i < 3; i++)
			if (lfd[i] >= 0)
				close(lfd[i]);
	}

	printf("perfdlinktest: %s\n", fails ? "FAILED" : "all passed");
	return fails ? 1 : 0;
}

/* connnotifytest.c - pub/sub pushes and parked handshakes (connnotify.c): a NOTIFY frame's header
 * and payload (never a header alone), the staged-push list across stage, unstage and the turn's
 * flush (once per connection, killed ones skipped, a failure SLOW or BROKEN), the native note
 * built once for every subscriber, and handshakes parked and run oldest first under a budget.
 * The output, flush, epoll and event calls are stubbed; the note is a real ptree. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include "obs.h"
#include "proto.h"
#include "protoint.h"
#include "protostate.h"
#include "ptree.h"
#include "pubsub.h"
#include "tls.h"
#include "udppush.h"
#include "connnotify.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs --------------------------------------------------------- */
#define NC 6
static struct pc_conn conns[NC];
static char outb[NC][512];
static int append_fail_at = -1, appends;
static int flush_rc, flushes;
static char flush_order[16];
static char ev_order[16];
static int epoll_mods, ur_ev, ur_sv, push_failed_rc, push_failed_n, udp_rc = 1, udp_calls;

static int idx(const struct pc_conn *c) { return (int)(c - conns); }

int out_append(struct pc_conn *c, const char *p, size_t n)
{
	if (appends++ == append_fail_at)
		return PC_PS_PUSH_SLOW;
	/* the bytes kept while they fit the test's buffer; the length always counts */
	if (c->out_len + n <= sizeof outb[0])
		memcpy(outb[idx(c)] + c->out_len, p, n);
	c->out_len += n;
	return 0;
}

int conn_flush(struct pc_conn *c)
{
	size_t l = strlen(flush_order);

	if (l < sizeof flush_order - 1)
		flush_order[l] = (char)('a' + idx(c));
	flushes++;
	return flush_rc;
}

int epoll_ctl(int epfd, int op, int fd, struct epoll_event *event)
{
	(void)epfd; (void)fd; (void)event;
	if (op == EPOLL_CTL_MOD)
		epoll_mods++;
	return 0;
}

int pc_conn_event(struct pc_conn *c, uint32_t events)
{
	size_t l = strlen(ev_order);

	(void)events;
	if (l < sizeof ev_order - 1)
		ev_order[l] = (char)('a' + idx(c));
	return 0;
}

void ur_events(struct pc_conn *c) { (void)c; ur_ev++; }
void ur_serve(struct pc_conn *c, const char *buf, size_t n) { (void)c; (void)buf; (void)n; ur_sv++; }
void pc_obs_conn_subs(void *row, int n) { (void)row; (void)n; }
void pc_pubsub_push_failed(void *conn, int rc) { (void)conn; push_failed_rc = rc; push_failed_n++; }
int pc_tls_up(const struct pc_tls *t) { return t == NULL; }
int udp_push(struct pc_udp *u, const char *pat, size_t plen, const char *chan, size_t clen,
		const char *data, size_t dlen)
{
	(void)u; (void)pat; (void)plen; (void)chan; (void)clen; (void)data; (void)dlen;
	udp_calls++;
	return udp_rc;
}

/* ---- the harness ------------------------------------------------------- */
static struct pc_conn *C(int i, int dialect)
{
	struct pc_conn *c = &conns[i];

	memset(c, 0, sizeof *c);
	c->dialect = dialect;
	c->fd = 10 + i;
	c->ep = 3;
	return c;
}

static void reset_flush(void)
{
	memset(flush_order, 0, sizeof flush_order);
	flushes = 0;
}

int main(void)
{
	struct pc_conn *a, *b, *c, *d;

	/* A: one NOTIFY frame - header then payload, flushed at once off a turn */
	a = C(0, PC_D_BIN);
	CHK(pc_conn_notify(a, "hello", 5) == 0 && a->out_len == PC_BIN_HDR + 5 &&
		(unsigned char)outb[0][0] == PC_BIN_MAGIC && outb[0][1] == PC_BIN_VER &&
		outb[0][2] == PC_BIN_NOTIFY && outb[0][3] == 0 && outb[0][4] == 5 && outb[0][5] == 0 &&
		outb[0][8] == 0 && !memcmp(outb[0] + PC_BIN_HDR, "hello", 5) && flushes == 1,
		"A: header (magic, version, NOTIFY, length 5, id 0) then the payload, flushed");
	b = C(1, PC_D_RESP);
	CHK(pc_conn_notify(b, "x", 1) == PC_PS_PUSH_NOMEM && b->out_len == 0,
		"A: a RESP connection - nothing to frame it in");
	a->encrypted = 1;
	CHK(pc_conn_notify(a, "x", 1) == PC_PS_PUSH_NOMEM, "A: encrypted, not established - skipped");
	a->encrypted = 0;
	a->out_len = 0;
	append_fail_at = appends + 1;
	CHK(pc_conn_notify(a, "hello", 5) == PC_PS_PUSH_SLOW && a->out_len == 0,
		"A: the payload refused - the header taken back, never alone");
	append_fail_at = -1;

	/* B: staged per turn - once per connection, flushed in the list's order */
	reset_flush();
	pc_conn_push_batching();
	a = C(0, PC_D_BIN);
	b = C(1, PC_D_BIN);
	c = C(2, PC_D_BIN);
	pc_conn_notify(a, "1", 1);
	pc_conn_notify(b, "2", 1);
	pc_conn_notify(a, "3", 1);
	pc_conn_notify(c, "4", 1);
	CHK(flushes == 0 && a->push_staged && b->push_staged && c->push_staged &&
		a->out_len == 2 * (PC_BIN_HDR + 1), "B: four pushes on three - staged, none flushed");
	push_unstage(b);
	CHK(!b->push_staged && !b->push_next, "B: b unstaged (its connection going)");
	pc_conn_flush_pushes();
	CHK(!strcmp(flush_order, "ca") && !a->push_staged && !c->push_staged,
		"B: the turn's flush - c then a, each once (%s)", flush_order);
	pc_conn_flush_pushes();
	CHK(!strcmp(flush_order, "ca"), "B: flushed again - nothing staged");
	reset_flush();
	pc_conn_notify(a, "5", 1);
	pc_conn_notify(b, "6", 1);
	b->ps_killed = 1;
	flush_rc = -1;
	a->out_failed = 1;
	pc_conn_flush_pushes();
	CHK(!strcmp(flush_order, "a") && push_failed_n == 1 && push_failed_rc == PC_PS_PUSH_SLOW,
		"B: a killed connection skipped; a failure at the cap - SLOW (%s)", flush_order);
	a->out_failed = 0;
	pc_conn_notify(a, "7", 1);
	pc_conn_flush_pushes();
	CHK(push_failed_n == 2 && push_failed_rc == PC_PS_PUSH_BROKEN,
		"B: a failure below the cap - BROKEN");
	flush_rc = 0;
	reset_flush();
	a->out_len = 64u << 10;
	CHK(pc_conn_notify(a, "8", 1) == 0 && flushes == 1 && !a->push_staged,
		"B: 64 KiB pending - written at once, not staged");
	a->out_len = 0;

	/* C: pub/sub pushes - RESP framed by the caller, native as a NOTIFY note built once */
	reset_flush();
	{
		struct pc_ps_note note = { NULL, 0, 0 };
		struct pc_tv tv;
		char pat[16], chan[16];
		int params;

		b = C(1, PC_D_RESP);
		CHK(pc_conn_pubsub_push(b, NULL, 0, "ch", 2, "d", 1, "*3\r\n", 4, &note) == 0 &&
			b->out_len == 4 && b->push_staged && !note.state,
			"C: RESP - the caller's frame staged, no note built");
		a = C(0, PC_D_BIN);
		c = C(2, PC_D_BIN);
		CHK(pc_conn_pubsub_push(a, "p*", 2, "ch", 2, "data", 4, "x", 1, &note) == 0 &&
			note.state == 1 && note.buf && a->out_len == PC_BIN_HDR + note.len,
			"C: native - the note built and framed");
		{
			char *was = note.buf;

			pc_conn_pubsub_push(c, "p*", 2, "ch", 2, "data", 4, "x", 1, &note);
			CHK(note.buf == was && c->out_len == a->out_len, "C: the next subscriber - the same note");
		}
		memset(&tv, 0, sizeof tv);
		CHK(pc_tv_parse(&tv, (const unsigned char *)note.buf, note.len) == 0 &&
			pc_tv_get_str(&tv, 0, "method", pat, sizeof pat - 1) == 8 && !memcmp(pat, "pmessage", 8) &&
			(params = pc_tv_get(&tv, 0, "params")) >= 0 &&
			pc_tv_get_str(&tv, params, "pattern", pat, sizeof pat - 1) == 2 &&
			pc_tv_get_str(&tv, params, "channel", chan, sizeof chan - 1) == 2 &&
			pc_tv_get(&tv, params, "payload") >= 0,
			"C: the note - {method: pmessage, params: {pattern, channel, payload}}");
		pc_tv_free(&tv);
		free(note.buf);
		d = C(3, PC_D_BIN);
		d->udp = calloc(1, sizeof *d->udp);
		d->udp->st.active = 1;
		udp_rc = 1;
		note.state = 0;
		note.buf = NULL;
		CHK(pc_conn_pubsub_push(d, NULL, 0, "ch", 2, "d", 1, "x", 1, &note) == 0 &&
			udp_calls == 1 && d->out_len > 0, "C: a confirmed UDP stream says too large - TCP");
		udp_rc = 0;
		d->out_len = 0;
		CHK(pc_conn_pubsub_push(d, NULL, 0, "ch", 2, "d", 1, "x", 1, &note) == 0 &&
			udp_calls == 2 && d->out_len == 0, "C: UDP sent - not on TCP too");
		free(note.buf);
		free(d->udp);
		d->udp = NULL;
		d = C(3, PC_D_SNIFF);
		CHK(pc_conn_pubsub_push(d, NULL, 0, "ch", 2, "d", 1, "x", 1, &note) == 0 && d->out_len == 0,
			"C: still sniffing - nothing");
		pc_conn_subs_note(d, 3);
		CHK(d->ps_used == 1, "C: a subscription noted - the connection uses pub/sub");
		pc_conn_flush_pushes();
	}

	/* D: notify every native connection of a list */
	a = C(0, PC_D_BIN);
	b = C(1, PC_D_BIN);
	c = C(2, PC_D_RESP);
	d = C(3, PC_D_BIN);
	a->next = b;
	b->next = c;
	c->next = d;
	b->resp_only = 1;
	pc_conn_notify_all(a, "z", 1);
	CHK(a->out_len && !b->out_len && !c->out_len && d->out_len,
		"D: notify_all - native ones only, a resp_only door skipped");
	pc_conn_flush_pushes();

	/* E: handshakes parked and run oldest first */
	ev_order[0] = 0;
	a = C(0, PC_D_BIN);
	b = C(1, PC_D_BIN);
	c = C(2, PC_D_BIN);
	d = C(3, PC_D_BIN);
	pc_conn_hs_park(a);
	pc_conn_hs_park(b);
	pc_conn_hs_park(a);
	pc_conn_hs_park(c);
	d->dead = 1;
	pc_conn_hs_park(d);
	CHK(pc_conn_hs_parked() == 3 && a->hs_parked && !d->hs_parked && epoll_mods == 3,
		"E: three parked (twice is once, a dead one never), their read interest off");
	CHK(conn_ev_in(a) == 0, "E: a parked handshake asks for no input");
	hs_unlink(b);
	CHK(pc_conn_hs_parked() == 2 && !b->hs_parked, "E: b unlinked from the middle");
	CHK(pc_conn_hs_run(1) == 1 && !strcmp(ev_order, "a") && !a->hs_parked && pc_conn_hs_parked() == 1,
		"E: a budget of 1 - the oldest (a) runs");
	b->ep = -1;
	pc_conn_hs_park(b);
	CHK(ur_ev == 1, "E: an io_uring connection parked - its receive re-armed off");
	CHK(pc_conn_hs_run(5) == 2 && !strcmp(ev_order, "ac") && ur_ev == 2 && ur_sv == 1 &&
		pc_conn_hs_parked() == 0, "E: the rest - c by its event, b served from what it holds");
	CHK(pc_conn_hs_run(5) == 0, "E: none parked - nothing run");

	/* F: a pending handshake, and the deferred count */
	a = C(0, PC_D_BIN);
	a->encrypted = 1;
	CHK(pc_conn_hs_pending(a, EPOLLIN) && !pc_conn_hs_pending(a, EPOLLIN | EPOLLHUP) &&
		!pc_conn_hs_pending(a, EPOLLOUT), "F: encrypted, not established, input - pending");
	a->established = 1;
	CHK(!pc_conn_hs_pending(a, EPOLLIN), "F: established - not pending");
	a->tls = (struct pc_tls *)&conns[5];
	CHK(pc_conn_hs_pending(a, EPOLLIN), "F: TLS not up - pending");
	a->dead = 1;
	CHK(!pc_conn_hs_pending(a, EPOLLIN), "F: dead - never");
	pc_conn_hs_deferred(3);
	pc_conn_hs_deferred(4);
	CHK(pc_conn_hs_deferred_total() == 7, "F: deferred - 7 in all");

	printf("%s\n", fails ? "connnotifytest: FAILED" : "connnotifytest: passed");
	return fails != 0;
}

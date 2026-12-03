/* connacctest.c - the accept side (connacc.c): the door totals folded to 64 bits across a 32-bit
 * wrap and reset, the connection log's burst window, and pc_conn_accept over socketpairs handed out
 * by a stubbed accept(): the RESP allow-list, the HTTP 403 and 429 parked and drained, max_clients
 * (RESP told, a plaintext native client admitted marked refused), the memory guard, each door's
 * connection fields and the per-turn cap. */
#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#include "compat/dprint.h"
#include "daemon.h"
#include "memguard.h"
#include "obs.h"
#include "pcaddr.h"
#include "proto.h"
#include "protoint.h"
#include "protostate.h"
#include "tls.h"
#include "connacc.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs --------------------------------------------------------- */
int compat_log_level = L_NOTICE;
static int warns, notices;
static char last_log[256];
void compat_log(int level, const char *tag, const char *fmt, ...)
{
	va_list ap;

	(void)tag;
	va_start(ap, fmt);
	vsnprintf(last_log, sizeof last_log, fmt, ap);
	va_end(ap);
	if (level == L_WARN)
		warns++;
	if (level == L_NOTICE)
		notices++;
}

static unsigned int ticks = 1000;
unsigned int compat_ticks(void) { return ticks; }
__thread unsigned int conn_now;
__thread int http_open_here;

static int resp_allow = 1, http_allow = 1, http_rate = 1, admit = 1, pw_set, ep_fail;
static int destroyed, ur_ev, doors;
static const char *door_dialect;
static const char *destroy_why;
int pc_resp_peer_allowed(const pc_addr *sa, unsigned int len) { (void)sa; (void)len; return resp_allow; }
int pc_http_peer_allowed(const pc_addr *sa, unsigned int len) { (void)sa; (void)len; return http_allow; }
int http_rate_ok(const pc_addr *sa) { (void)sa; return http_rate; }
int pc_memguard_admit(void) { return admit; }
int pc_resp_password_set(void) { return pw_set; }
static char obs_row;
void *pc_obs_conn_add(const struct sockaddr *sa, socklen_t slen, int fd, int resp_only)
{
	(void)sa; (void)slen; (void)fd; (void)resp_only;
	return &obs_row;
}
const char *pc_obs_conn_addr(void *row) { (void)row; return "10.0.0.1:1"; }
void pc_obs_conn_door(void *row, const char *door, const char *dialect, int encrypted)
{
	(void)row; (void)door; (void)encrypted;
	doors++;
	door_dialect = dialect;
}
static const struct pc_psk_ctx *psk_now;
const struct pc_psk_ctx *pc_psk_current(void) { return psk_now; }
struct pc_tls *pc_tls_new(void) { return NULL; }
void conn_destroy(struct pc_conn *c) { destroyed++; destroy_why = c->why; }
void ur_events(struct pc_conn *c) { (void)c; ur_ev++; }
int epoll_ctl(int epfd, int op, int fd, struct epoll_event *event)
{
	(void)epfd; (void)op; (void)fd; (void)event;
	return ep_fail ? -1 : 0;
}

/* accept(): the next queued socketpair end, from a 10.0.0.x peer (127.0.0.1 when asked) */
static int q_fd[128], q_lo[128], q_n, q_at;
int accept(int fd, struct sockaddr *restrict addr, socklen_t *restrict len)
{
	struct sockaddr_in *in = (struct sockaddr_in *)addr;

	(void)fd;
	if (q_at >= q_n) {
		errno = EAGAIN;
		return -1;
	}
	memset(in, 0, sizeof *in);
	in->sin_family = AF_INET;
	in->sin_port = htons(40000);
	in->sin_addr.s_addr = q_lo[q_at] ? htonl(0x7f000001) : htonl(0x0a000000 | (unsigned)q_at);
	*len = sizeof *in;
	return q_fd[q_at++];
}

/* ---- the harness ------------------------------------------------------- */
static int peer_end[128];

/* one connection waiting: the module gets one end, the test keeps the other */
static int queue(int lo)
{
	int sv[2];

	if (socketpair(AF_UNIX, SOCK_STREAM, 0, sv) != 0)
		return -1;
	q_fd[q_n] = sv[0];
	q_lo[q_n] = lo;
	peer_end[q_n] = sv[1];
	return q_n++;
}

static int got(int i, char *buf, size_t cap)
{
	ssize_t n = recv(peer_end[i], buf, cap - 1, MSG_DONTWAIT);

	buf[n > 0 ? n : 0] = 0;
	return (int)n;
}

static struct pc_conn *list;

static void free_list(void)
{
	while (list) {
		struct pc_conn *n = list->next;

		close(list->fd);
		free(list);
		list = n;
	}
}

int main(void)
{
	char buf[512];
	int i, k;

	/* A: the door totals - 64 bits across a 32-bit wrap, reset to zero */
	pc_doors_test_start(0xFFFFFFF0u);
	for (i = 0; i < 0x20; i++)
		PC_RESP_BUMP(pc_resp_reqs);
	CHK(pc_door_since(PC_DW_resp_reqs) == 0x20 && pc_door_since(PC_DW_nat_conns) == 0,
		"A: 32 requests across the wrap - 32, other counters 0");
	pc_doors_widen();
	pc_doors_reset();
	PC_RESP_BUMP(pc_resp_reqs);
	CHK(pc_door_since(PC_DW_resp_reqs) == 1, "A: reset - counted from there");
	pc_doors_test_start(0);

	/* B: the connection log - 20 lines a 10 s window, then the rest counted and said once */
	for (i = 0, k = 0; i < 25; i++)
		k += conn_log_ok();
	CHK(k == 20, "B: 25 events in a window - 20 logged (%d)", k);
	ticks += 10;
	notices = 0;
	CHK(conn_log_ok() == 1 && notices == 1 && strstr(last_log, "5 more connection events"),
		"B: the next window - its first logged, the 5 dropped said once");

	/* C: the RESP door's allow-list - refused before a byte is read */
	resp_allow = 0;
	i = queue(0);
	CHK(pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_RESP, NULL, &list) == 0 && !list &&
		pc_resp_rejected == 1 && got(i, buf, sizeof buf) == 0,
		"C: a peer outside resp_allow - closed, counted rejected");
	resp_allow = 1;

	/* D: the HTTP door's refusals - answered, the write side shut, parked, then drained */
	http_allow = 0;
	i = queue(0);
	pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_HTTP, NULL, &list);
	CHK(!list && got(i, buf, sizeof buf) > 0 && !strncmp(buf, "HTTP/1.0 403 Forbidden", 22) &&
		strstr(buf, "http_allow") && pc_conn_deny_open() == 1,
		"D: outside http_allow - a 403, parked for its FIN");
	http_allow = 1;
	http_rate = 0;
	k = queue(0);
	pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_HTTP, NULL, &list);
	CHK(got(k, buf, sizeof buf) > 0 && !strncmp(buf, "HTTP/1.0 429 Too Many Requests", 30) &&
		strstr(buf, "Retry-After: 1") && pc_conn_deny_open() == 2, "D: over http_rate - a 429");
	http_rate = 1;
	pc_conn_sweep_deny();
	CHK(pc_conn_deny_open() == 2, "D: the peers still open - both stay parked");
	close(peer_end[i]);
	pc_conn_sweep_deny();
	CHK(pc_conn_deny_open() == 1, "D: one peer closed - its fd closed, the other kept");
	close(peer_end[k]);
	pc_conn_sweep_deny();
	CHK(pc_conn_deny_open() == 0, "D: both - none parked");

	/* E: the doors' connections */
	pw_set = 1;
	i = queue(0);
	pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_RESP, NULL, &list);
	CHK(list && list->resp_only && list->dialect == PC_D_RESP && !list->resp_authed &&
		list->open_counted && list->client_counted && pc_clients_open == 1 && pc_resp_conns == 1 &&
		list->resp_collen == 1 && list->resp_col[0] == '0' && ur_ev == 1 &&
		door_dialect && !strcmp(door_dialect, "resp"),
		"E: RESP - pinned RESP, unauthenticated with a password, db 0, on the ring");
	pw_set = 0;
	{
		static char psk_a, psk_b;

		psk_now = (const struct pc_psk_ctx *)&psk_b;
		queue(1);
		pc_conn_accept(-1, 99, PC_DOOR_AUTH, PC_LK_NATIVE, (const struct pc_psk_ctx *)&psk_a,
			&list);
		CHK(list->resp_authed && list->encrypted && list->pa_ok && list->peer_loop &&
			list->psk == (const struct pc_psk_ctx *)&psk_b && pc_nat_conns == 1 &&
			pc_clients_open == 2 && list->next && list->next->prev == list,
			"E: native, Noise or plaintext hello - encrypted, the current PSK, from loopback");
		psk_now = NULL;
		queue(0);
		pc_conn_accept(-1, 99, 0, PC_LK_NATIVE, (const struct pc_psk_ctx *)&psk_a, &list);
		CHK(list->encrypted && !list->pa_ok && list->psk == (const struct pc_psk_ctx *)&psk_a,
			"E: Noise only, no reload - the listener's PSK");
	}
	queue(0);
	pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_HTTP, NULL, &list);
	CHK(list->http_only && !list->client_counted && pc_clients_open == 3 &&
		http_open_here == 1, "E: HTTP - not a client by max_clients, counted as HTTP");
	ep_fail = 1;
	queue(0);
	pc_conn_accept(5, 99, PC_DOOR_PLAIN, PC_LK_NATIVE, NULL, &list);
	CHK(destroyed == 1 && destroy_why && strstr(destroy_why, "epoll registration failed"),
		"E: epoll refuses it - destroyed at once");
	ep_fail = 0;

	/* F: max_clients and the memory guard */
	pc_max_clients = (int)pc_clients_open;
	warns = 0;
	i = queue(0);
	pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_RESP, NULL, &list);
	CHK(got(i, buf, sizeof buf) > 0 && !strcmp(buf, "-ERR max number of clients reached\r\n") &&
		pc_clients_refused == 1 && warns == 1 && pc_conn_deny_open() == 1,
		"F: RESP at max_clients - Redis's text, refused, said once, parked");
	queue(0);
	pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_NATIVE, NULL, &list);
	CHK(list->refused == 1 && !list->client_counted && pc_clients_refused == 2 && warns == 1,
		"F: a plaintext native client - admitted marked refused, told at its first request");
	pc_max_clients = 0;
	admit = 0;
	queue(0);
	pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_NATIVE, NULL, &list);
	CHK(list->refused == 2 && pc_clients_refused == 3, "F: the memory guard says no - refused 2");
	admit = 1;
	notices = 0;
	queue(0);
	pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_NATIVE, NULL, &list);
	CHK(!list->refused && notices == 1 && strstr(last_log, "below max_clients"),
		"F: room again - admitted, the recovery said once");
	close(peer_end[i]);
	pc_conn_sweep_deny();

	/* G: at most PC_ACCEPT_PER_TURN a turn */
	free_list();
	for (i = 0; i < PC_ACCEPT_PER_TURN + 2; i++)
		queue(0);
	k = q_at;
	CHK(pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_NATIVE, NULL, &list) == 1 &&
		q_at - k == PC_ACCEPT_PER_TURN, "G: %d waiting - %d taken, more may wait (1)",
		PC_ACCEPT_PER_TURN + 2, PC_ACCEPT_PER_TURN);
	CHK(pc_conn_accept(-1, 99, PC_DOOR_PLAIN, PC_LK_NATIVE, NULL, &list) == 0 && q_at == q_n,
		"G: the next turn - the rest, then the backlog empty (0)");
	free_list();

	printf("%s\n", fails ? "connacctest: FAILED" : "connacctest: passed");
	return fails != 0;
}

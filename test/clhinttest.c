/* clhinttest.c - discovery hints (clhint.c) over a real clmesh table: which frames teach it, a
 * member's hint to its master and its rate, a joiner's fan-out, the tick's unnamed addresses, a
 * received hint's checks and the master's answer, the counters. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "cluster.h"
#include "clmesh.h"
#include "clmsg.h"
#include "clsend.h"
#include "pcaddr.h"
#include "clstate.h"
#include "clmaster.h"
#include "clhint.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock, admission, the master's beacon, the sends --------------- */
struct cl_state cl_C;
int cl_unicast;
static long long now = 10000000;
static int admitted, n_beacon;
static pc_addr beacon_to;

int compat_log_level = L_ERR;

long long cl_now_ms(void) { return now; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
int sender_admitted(const pc_addr *from) { (void)from; return admitted; }
void send_master_alive_to(const pc_addr *to) { n_beacon++; beacon_to = *to; }

/* every hint sent: to whom, about whom */
static struct { pc_addr to, about; } sent[32];
static int n_sent;

int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	if (n == 7 && pt[0] == M_PEER_HINT && n_sent < 32) {
		memset(&sent[n_sent], 0, sizeof sent[0]);
		sent[n_sent].to = *to;
		sent[n_sent].about.in4.sin_family = AF_INET;
		memcpy(&sent[n_sent].about.in4.sin_addr.s_addr, pt + 1, 4);
		memcpy(&sent[n_sent].about.in4.sin_port, pt + 5, 2);
	}
	n_sent++;
	return 0;
}

static pc_addr A(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

static int was_sent(int to, int about)
{
	pc_addr t = A(to), b = A(about);
	int i;

	for (i = 0; i < n_sent && i < 32; i++)
		if (pc_addr_eq(&sent[i].to, &t) && pc_addr_eq(&sent[i].about, &b))
			return 1;
	return 0;
}

static size_t hint(unsigned char *m, const pc_addr *a)
{
	m[0] = M_PEER_HINT;
	memcpy(m + 1, &a->in4.sin_addr.s_addr, 4);
	memcpy(m + 5, &a->in4.sin_port, 2);
	return 7;
}

static int known(void)
{
	static pc_addr kn[CLMESH_MAX_KNOWN];

	return clmesh_known(kn, CLMESH_MAX_KNOWN, now);
}

int main(void)
{
	pc_addr self = A(1), master = A(2), a11 = A(11), a12 = A(12), a13 = A(13), a14 = A(14), z;
	unsigned char m[8];
	unsigned long long hs, hr, rf;
	const char *mode;
	int seeds, resolved, nk;

	C.self_addr = self;
	C.master_addr = master;
	cl_unicast = 1;

	/* ---- A: only the control frames teach the table */
	mesh_note(&a11, M_MIGRATE, 0);
	mesh_note(&a11, M_TOMBSTONE, 0);
	CHK(known() == 0, "A: data frames teach nothing");

	/* ---- B: a member tells its master of a new address, at most every 10 s (a JOIN_REQ 1 s) */
	C.role = PC_ROLE_MEMBER;
	mesh_note(&a11, M_ALIVE, 0);
	CHK(known() == 1 && n_sent == 1 && was_sent(2, 11), "B: a member hears 11's beat first: the master is told");
	mesh_note(&a11, M_ALIVE, 0);
	CHK(n_sent == 1, "B: heard again: not new, nothing sent");
	now += 500;
	mesh_note(&a11, M_JOIN_REQ, 1);
	CHK(n_sent == 1, "B: 11's JOIN_REQ 500 ms after the hint: not yet");
	now += 500;
	mesh_note(&a11, M_JOIN_REQ, 1);
	CHK(n_sent == 2 && was_sent(2, 11), "B: 1 s after: passed on again (a join is looking for the master now)");
	mesh_note(&master, M_MASTER_ALIVE, 0);
	CHK(n_sent == 2 && known() == 2, "B: the master's own address: learned, never hinted to itself");
	C.master_addr.in4.sin_port = 0;
	mesh_note(&a12, M_CLMAP, 0);
	CHK(n_sent == 2 && known() == 3, "B: no master address yet: 12 learned, nobody told");
	C.master_addr = master;
	C.role = PC_ROLE_MASTER;
	mesh_note(&a13, M_PEER_HINT, 1);
	CHK(n_sent == 2 && known() == 4, "B: a master hints nobody");

	/* ---- C: a joiner shares a newcomer with every known address, and back */
	C.role = PC_ROLE_JOINING;
	clmesh_heard(&self, now, 0);
	n_sent = 0;
	mesh_note(&a14, M_JOIN_REQ, 1);
	CHK(n_sent == 8 && was_sent(11, 14) && was_sent(14, 11) && was_sent(2, 14) && was_sent(14, 2) &&
		was_sent(12, 14) && was_sent(13, 14) && !was_sent(1, 14) && !was_sent(14, 14),
		"C: a joiner hears 14: 14 told to 11, 2, 12, 13 and each told to 14 - never to itself (%d)", n_sent);
	n_sent = 0;
	mesh_note(&a14, M_JOIN_REQ, 1);
	CHK(n_sent == 0, "C: heard again: no second fan-out");

	/* ---- D: the member's tick - every known address the map does not name */
	C.role = PC_ROLE_MEMBER;
	C.map_valid = 1;
	C.map.nnodes = 2;
	C.map.node[0].addr = a11.in4.sin_addr.s_addr;
	C.map.node[0].cluster_port = a11.in4.sin_port;
	C.map.node[1].addr = master.in4.sin_addr.s_addr;
	C.map.node[1].cluster_port = master.in4.sin_port;
	now += 10000;
	n_sent = 0;
	mesh_hint_tick(now);
	CHK(n_sent == 3 && was_sent(2, 12) && was_sent(2, 13) && was_sent(2, 14),
		"D: 12, 13, 14 are not in the map: hinted; 11, the master and self are not (%d)", n_sent);
	n_sent = 0;
	now += 9999;
	mesh_hint_tick(now);
	CHK(n_sent == 0, "D: 9999 ms later: none due");
	cl_unicast = 0;
	now += 1;
	mesh_hint_tick(now);
	CHK(n_sent == 0, "D: multicast discovery: no tick");
	cl_unicast = 1;
	C.map_valid = 0;
	mesh_hint_tick(now);
	CHK(n_sent == 0, "D: no map yet: no tick");
	C.map_valid = 1;
	mesh_hint_tick(now);
	CHK(n_sent == 3, "D: 10 s after: all three again");

	/* ---- E: a received hint */
	nk = known();
	z = A(20);
	cl_unicast = 0;
	handle_peer_hint(m, hint(m, &z), &a11);
	cl_unicast = 1;
	handle_peer_hint(m, 6, &a11);
	z.in4.sin_addr.s_addr = 0;
	handle_peer_hint(m, hint(m, &z), &a11);
	z = A(20);
	z.in4.sin_port = 0;
	handle_peer_hint(m, hint(m, &z), &a11);
	handle_peer_hint(m, hint(m, &self), &a11);
	pc_cluster_discovery_info(&mode, &seeds, &resolved, &nk, &rf, &hs, &hr);
	CHK(hr == 0 && known() == nk, "E: multicast mode, short, zero address, zero port, our own: all ignored");
	z = A(20);
	C.role = PC_ROLE_MEMBER;
	handle_peer_hint(m, hint(m, &z), &a11);
	CHK(known() == nk + 1 && n_beacon == 0, "E: a member takes the hinted address (on trial), no beacon");
	C.role = PC_ROLE_MASTER;
	z = A(21);
	handle_peer_hint(m, hint(m, &z), &a11);
	CHK(n_beacon == 0, "E: a master, the hint from a sender not admitted: no beacon");
	admitted = 1;
	z = A(22);
	handle_peer_hint(m, hint(m, &z), &a11);
	CHK(n_beacon == 1 && pc_addr_eq(&beacon_to, &z), "E: a member's hint: the master beacons at 10.0.0.22 at once");

	/* ---- F: the figures */
	pc_cluster_discovery_info(&mode, &seeds, &resolved, &nk, &rf, &hs, &hr);
	CHK(!strcmp(mode, "unicast") && hr == 3 && hs == 2 + 8 + 3 + 3 && nk == 9,
		"F: unicast, 3 hints taken, %llu sent, %d known", hs, nk);
	cl_unicast = 0;
	pc_cluster_discovery_info(&mode, &seeds, &resolved, &nk, &rf, &hs, &hr);
	CHK(!strcmp(mode, "multicast"), "F: multicast named so");

	printf("clhinttest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

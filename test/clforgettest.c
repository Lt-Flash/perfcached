/* clforgettest.c - the operator's forget (clforget.c): the verb's refusals, the queue up to node
 * PC_CL_NODE_MAX, the tick dropping the reservations (real clres) and the generation's steps. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "cluster.h"
#include "clres.h"
#include "clstate.h"
#include "clforget.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the reservations, the clock, the members here ---------------------- */
struct cl_state cl_C;
struct clres reserved;
static long long now = 1000000;
static int here_node;
static struct peer here_peer;
int compat_log_level = L_NOTICE;

long long cl_now_ms(void) { return now; }
struct peer *peer_by_node(int node) { return node && node == here_node ? &here_peer : NULL; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }

static void reserve(int id)
{
	struct in_addr a;
	unsigned char ident[CLRES_IDENT_LEN];

	a.s_addr = htonl(0x0a000000u | (unsigned)(id & 0xff));
	memset(ident, id & 0xff, sizeof ident);
	clres_note(&reserved, id, a, htons((uint16_t)(6000 + id)), ident, 1, now, RESERVE_MS);
}

int main(void)
{
	const char *e;
	unsigned int g0;

	/* ---- A: the verb's refusals */
	CHK((e = pc_cluster_forget(5)) && strstr(e, "not clustered"), "A: not clustered: \"%s\"", e);
	C.enabled = 1;
	C.node_id = 1;
	CHK((e = pc_cluster_forget(0)) && strstr(e, "forget wants"), "A: node 0: refused");
	CHK((e = pc_cluster_forget(PC_CL_NODE_MAX + 1)) && strstr(e, "forget wants"), "A: node %d: refused",
		PC_CL_NODE_MAX + 1);
	CHK((e = pc_cluster_forget(1)) && strstr(e, "this node"), "A: our own id: refused");
	here_node = 7;
	reserve(7);
	CHK((e = pc_cluster_forget(7)) && strstr(e, "a member here now"), "A: a member here now: refused");
	CHK((e = pc_cluster_forget(8)) && strstr(e, "no departed member"), "A: an id nobody holds: refused");

	/* ---- B: queued, dropped on the tick; the generation steps once per id dropped */
	reserve(8);
	reserve(64);
	reserve(PC_CL_NODE_MAX);
	g0 = pc_cluster_forget_gen();
	CHK(!pc_cluster_forget(8) && !pc_cluster_forget(64) && !pc_cluster_forget(PC_CL_NODE_MAX),
		"B: 8, 64 and %d (the last id, the bitset's top word) queued", PC_CL_NODE_MAX);
	CHK(pc_cluster_forget_gen() == g0 && clres_holds(&reserved, 8, now), "B: nothing happens before the tick");
	forget_tick();
	CHK(pc_cluster_forget_gen() == g0 + 3 && !clres_holds(&reserved, 8, now) && !clres_holds(&reserved, 64, now) &&
		!clres_holds(&reserved, PC_CL_NODE_MAX, now), "B: the tick drops all three: gen +3");
	forget_tick();
	CHK(pc_cluster_forget_gen() == g0 + 3, "B: the queue is empty after: a second tick changes nothing");

	/* ---- C: back since the ask, or already gone: not counted */
	reserve(9);
	reserve(10);
	CHK(!pc_cluster_forget(9) && !pc_cluster_forget(10) && !pc_cluster_forget(9), "C: 9 (twice) and 10 queued");
	here_node = 9;
	clres_drop(&reserved, 10);
	forget_tick();
	CHK(pc_cluster_forget_gen() == g0 + 3 && clres_holds(&reserved, 9, now),
		"C: 9 came back before the tick, 10's reservation already gone: neither counted, 9 kept");
	here_node = 0;
	forget_tick();
	CHK(pc_cluster_forget_gen() == g0 + 3 && clres_holds(&reserved, 9, now), "C: the dropped ask is not retried");

	printf("clforgettest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

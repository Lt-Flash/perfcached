/* clunkcmdtest.c - unknown commands fleet-wide (clunkcmd.c): unk_tick's send cadence (1 s floor,
 * a new table, a changed live set, a new peer, the 30 s refresh), handle_unkcmd's checks and the
 * /stats fold with its staleness cut. */
#include <arpa/inet.h>
#include <stdio.h>
#include <string.h>
#include "cluster.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clsend.h"
#include "clunk.h"
#include "obs.h"
#include "clstate.h"
#include "clunkcmd.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock, obs.c's table, the sends -------------------------------- */
struct cl_state cl_C;
static long long now = 100000;
static unsigned long long obs_gen = 1;
static struct clunk_table local;

long long cl_now_ms(void) { return now; }
unsigned long long pc_obs_unknown_gen(void) { return obs_gen; }
void pc_obs_unknown_local(struct clunk_table *out) { *out = local; }

static int n_sent, sent_node[16], sent_ok;
static pc_addr sent_to[16];

int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	static struct clunk_table t;
	unsigned node = 0;

	if (n_sent < 16) {
		sent_to[n_sent] = *to;
		sent_node[n_sent] = n > 1 && pt[0] == M_UNKCMD && !clunk_parse(pt + 1, n - 1, &node, &t) ? (int)node : -1;
		sent_ok = t.n == 1 && !memcmp(t.rows[0].name, "FOO", 3) && t.rows[0].count == 3;
	}
	n_sent++;
	return 0;
}

static pc_addr addr(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

/* a silent peer is not refreshed by beat() */
static int silent[PC_CL_MAXPEER];

static struct peer *add_peer(int last, int live)
{
	struct peer *p = &C.pt.peers[C.pt.n_peers];

	silent[C.pt.n_peers++] = !live;
	memset(p, 0, sizeof *p);
	p->addr = addr(last);
	p->node = last;
	p->last_seen_ms = live ? now : now - 2 * PEER_UP_MS;
	return p;
}

static void beat(void)
{
	int i;

	for (i = 0; i < C.pt.n_peers; i++)
		if (!silent[i])
			C.pt.peers[i].last_seen_ms = now;
}

static size_t frame(unsigned char *buf, size_t cap, const struct clunk_table *t, unsigned node)
{
	size_t n;

	buf[0] = M_UNKCMD;
	n = clunk_write(t, node, buf + 1, cap - 1);
	return n ? n + 1 : 0;
}

static const struct clunk_row *row(const struct clunk_table *t, const char *name)
{
	int i;

	for (i = 0; i < t->n; i++)
		if (t->rows[i].nlen == strlen(name) && !memcmp(t->rows[i].name, name, t->rows[i].nlen))
			return &t->rows[i];
	return NULL;
}

int main(void)
{
	static unsigned char buf[1 + CLUNK_FRAME_MAX];
	static struct clunk_table t11, t12, self, out;
	unsigned long long recv, bad;
	struct peer *p13;
	const struct clunk_row *r;
	pc_addr a11 = addr(11), a12 = addr(12);
	int members, reporting, i;
	size_t n;

	clunk_note(&local, CLUNK_RESP, "FOO", 3, 50, "1.2.3.4:5", NULL);
	clunk_note(&local, CLUNK_RESP, "FOO", 3, 60, "1.2.3.4:5", NULL);
	clunk_note(&local, CLUNK_RESP, "FOO", 3, 70, "1.2.3.4:5", NULL);
	add_peer(11, 1);
	add_peer(12, 1);
	p13 = add_peer(13, 0);

	/* ---- A: unk_tick - who it goes to and when */
	unk_tick(now);
	CHK(n_sent == 0, "A: no node id yet: nothing sent");
	C.node_id = 1;
	unk_tick(now);
	CHK(n_sent == 2 && sent_node[0] == 1 && sent_node[1] == 1 && sent_ok &&
		pc_addr_eq(&sent_to[0], &a11) && pc_addr_eq(&sent_to[1], &a12),
		"A: the first tick: our table (FOO x3, node 1) to the two live peers, not the silent 13");
	n_sent = 0;
	now += 500;
	obs_gen++;
	unk_tick(now);
	CHK(n_sent == 0, "A: 500 ms later, even with a new table: not yet (1 s floor)");
	now += 500;
	unk_tick(now);
	CHK(n_sent == 2, "A: 1 s after the last send, a new table: sent");
	n_sent = 0;
	now += 5000;
	beat();
	unk_tick(now);
	CHK(n_sent == 0, "A: nothing new 5 s on: nothing sent");
	silent[2] = 0;
	now += 1000;
	beat();
	unk_tick(now);
	CHK(n_sent == 3, "A: node 13 became live: sent at once, to all three (%d)", n_sent);
	n_sent = 0;
	now += 29999;
	beat();
	unk_tick(now);
	CHK(n_sent == 0, "A: 29999 ms on: no refresh yet");
	now += 1;
	beat();
	unk_tick(now);
	CHK(n_sent == 3, "A: 30 s on: the refresh goes to all three");

	/* ---- B: handle_unkcmd - frames refused, a frame stored, a first word answered */
	clunk_note(&t11, CLUNK_RESP, "FOO", 3, 200, "9.9.9.9:1", "c11");
	clunk_note(&t11, CLUNK_RESP, "FOO", 3, 200, "9.9.9.9:1", "c11");
	clunk_note(&t11, CLUNK_RESP, "BAR", 3, 150, NULL, NULL);
	clunk_note(&t12, CLUNK_BIN, "BAZ", 3, 10, NULL, NULL);
	handle_unkcmd(buf, 0, &a11);
	memset(buf, 0xff, 8);
	handle_unkcmd(buf, 8, &a11);
	pc_cluster_unknown_figures(&recv, &bad);
	CHK(recv == 0 && bad == 2, "B: an empty frame and a garbled one: 2 bad, none taken");
	n = frame(buf, sizeof buf, &t11, 11);
	handle_unkcmd(buf, n, &a12);
	n = frame(buf, sizeof buf, &t11, 14);
	handle_unkcmd(buf, n, &a11);
	pc_cluster_unknown_figures(&recv, &bad);
	CHK(recv == 0 && bad == 2, "B: node 11's table from 12's address, and an unknown node 14: dropped, not bad");
	n_sent = 0;
	now += 1000;
	beat();
	n = frame(buf, sizeof buf, &t11, 11);
	handle_unkcmd(buf, n, &a11);
	pc_cluster_unknown_figures(&recv, &bad);
	CHK(recv == 1, "B: node 11's table from its address: taken");
	unk_tick(now);
	CHK(n_sent == 3, "B: its first word makes the next tick answer with ours at once");
	n_sent = 0;
	handle_unkcmd(buf, n, &a11);
	now += 1000;
	beat();
	unk_tick(now);
	CHK(n_sent == 0, "B: a second frame from the same node does not");

	/* ---- C: the fold */
	n = frame(buf, sizeof buf, &t12, 12);
	handle_unkcmd(buf, n, &a12);
	clunk_note(&self, CLUNK_RESP, "FOO", 3, 100, NULL, NULL);
	clunk_note(&self, CLUNK_RESP, "FOO", 3, 100, NULL, NULL);
	clunk_note(&self, CLUNK_RESP, "FOO", 3, 100, NULL, NULL);
	clunk_note(&self, CLUNK_RESP, "MINE", 4, 300, NULL, NULL);
	CHK(pc_cluster_unknown_fleet(&self, &out, &members, &reporting) == 0 && members == 1 && reporting == 1 &&
		out.n == 2 && row(&out, "MINE")->node == 0,
		"C: the cluster off: our own table only, 1 member reporting, rows unattributed");
	C.enabled = 1;
	pc_cluster_unknown_fleet(&self, &out, &members, &reporting);
	CHK(members == 4 && reporting == 3, "C: on: 4 members (us + 3 live), 3 reporting (us, 11, 12)");
	r = row(&out, "FOO");
	CHK(r && r->count == 5 && r->here == 3 && r->node == 11 && !strcmp(r->client, "c11"),
		"C: FOO summed (3 here + 2 at 11), the newest sighting 11's, with its client");
	r = row(&out, "MINE");
	CHK(r && r->node == 1 && r->here == 1, "C: a name only we saw is attributed to us (node 1)");
	CHK(row(&out, "BAZ") && row(&out, "BAZ")->node == 12 && out.n == 4 &&
		out.rows[0].last_s >= out.rows[1].last_s, "C: 12's BAZ folded, the rows newest first");
	now += 95000 - 2000;
	beat();
	pc_cluster_unknown_fleet(&self, &out, &members, &reporting);
	CHK(reporting == 3, "C: 93 s after 12's table: still counted");
	now += 1000;
	beat();
	n = frame(buf, sizeof buf, &t11, 11);
	handle_unkcmd(buf, n, &a11);
	now += 1000;
	beat();
	pc_cluster_unknown_fleet(&self, &out, &members, &reporting);
	CHK(members == 4 && reporting == 2 && !row(&out, "BAZ"),
		"C: 95 s after 12's table: a member, but stale - not reporting, BAZ gone");
	C.pt.peers[0].node = 21;
	pc_cluster_unknown_fleet(&self, &out, &members, &reporting);
	CHK(members == 4 && reporting == 1 && row(&out, "FOO")->count == 3,
		"C: 11's slot now holds node 21: its table is not 21's");
	silent[2] = 1;
	p13->last_seen_ms = now - PEER_UP_MS;
	pc_cluster_unknown_fleet(&self, &out, &members, &reporting);
	CHK(members == 3, "C: a peer not live is not a member");
	for (i = 0; i < out.n; i++)
		if (!out.rows[i].node)
			break;
	CHK(i == out.n, "C: no row is left with node 0 while on");

	printf("clunkcmdtest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

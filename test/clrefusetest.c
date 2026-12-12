/* clrefusetest.c - the peers refused at the door (clrefuse.c): episodes, the master flag, the list's
 * order and bound, the master guard and the full table giving up its stalest entry. */
#include <arpa/inet.h>
#include <stdio.h>
#include <string.h>
#include "clrefuse.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

static pc_addr addr(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

static struct pc_refused_peer out[64];

static int listed(int n, const char *want)
{
	int i;

	for (i = 0; i < n; i++)
		if (!strcmp(out[i].addr, want))
			return i;
	return -1;
}

int main(void)
{
	pc_addr a2 = addr(2), a3 = addr(3), a4 = addr(4), a5 = addr(5), a9 = addr(9), x;
	char m[64];
	int n, i;

	/* ---- A: one refusal is listed with what both sides hold */
	clrefuse_note(&a2, 0, 0x1111, 0x2222, 1000);
	n = clrefuse_list(out, 8, 1000, CLREFUSE_FRESH_MS);
	CHK(n == 1 && !strcmp(out[0].addr, "10.0.0.2:6480") && !out[0].master && out[0].since_ms == 1000 &&
		out[0].last_ms == 1000 && out[0].theirs == 0x1111 && out[0].ours == 0x2222 && out[0].frames == 1,
		"A: one refusal listed: 10.0.0.2:6480, since 1000, theirs/ours kept, 1 frame (%d)", n);
	CHK(clrefuse_list(out, 0, 1000, CLREFUSE_FRESH_MS) == 0, "A: a list of room 0 gets none");

	/* ---- B: retries inside the window are one episode; silence past it starts another */
	clrefuse_note(&a2, 0, 0x1111, 0x3333, 5000);
	n = clrefuse_list(out, 8, 5000, CLREFUSE_FRESH_MS);
	CHK(n == 1 && out[0].since_ms == 1000 && out[0].last_ms == 5000 && out[0].frames == 2 &&
		out[0].ours == 0x3333, "B: a retry 4 s later: same episode (since 1000), 2 frames, ours updated");
	clrefuse_note(&a2, 0, 0x1111, 0x3333, 5000 + CLREFUSE_FRESH_MS);
	n = clrefuse_list(out, 8, 5000 + CLREFUSE_FRESH_MS, CLREFUSE_FRESH_MS);
	CHK(n == 1 && out[0].since_ms == 1000, "B: a retry exactly %d ms after keeps the episode", CLREFUSE_FRESH_MS);
	clrefuse_note(&a2, 0, 0x1111, 0x3333, 5000 + 2 * CLREFUSE_FRESH_MS + 1);
	n = clrefuse_list(out, 8, 5000 + 2 * CLREFUSE_FRESH_MS + 1, CLREFUSE_FRESH_MS);
	CHK(n == 1 && out[0].since_ms == 5000 + 2 * CLREFUSE_FRESH_MS + 1 && out[0].frames == 4,
		"B: one ms past the window: a new episode (since moves), frames keep counting (%llu)",
		n ? out[0].frames : 0);
	CHK(clrefuse_list(out, 8, 5000 + 3 * CLREFUSE_FRESH_MS + 2, CLREFUSE_FRESH_MS) == 0,
		"B: heard more than the window ago: not listed");

	/* ---- C: a map from a refused peer marks it a master, for the window only */
	clrefuse_note(&a3, 0, 1, 2, 100000);
	CHK(!clrefuse_master_fresh(100000, CLREFUSE_FRESH_MS, m, sizeof m), "C: refused, no map yet: no master");
	clrefuse_map_seen(&a9, 101000);
	CHK(!clrefuse_master_fresh(101000, CLREFUSE_FRESH_MS, m, sizeof m),
		"C: a map from a peer never refused marks nothing");
	clrefuse_map_seen(&a3, 110000);
	m[0] = 0;
	CHK(clrefuse_master_fresh(110000, CLREFUSE_FRESH_MS, m, sizeof m) && !strcmp(m, "10.0.0.3:6480"),
		"C: its map 10 s after the refusal: a master of this cluster refused, at %s", m);
	n = clrefuse_list(out, 8, 110000, CLREFUSE_FRESH_MS);
	CHK(n == 1 && out[0].master, "C: ... and listed as a master");
	CHK(!clrefuse_master_fresh(110000 + CLREFUSE_FRESH_MS + 1, CLREFUSE_FRESH_MS, NULL, 0),
		"C: one ms past the window from the map: no master");
	clrefuse_note(&a4, 0, 1, 2, 300000);
	clrefuse_map_seen(&a4, 300000 + CLREFUSE_FRESH_MS + 1);
	CHK(!clrefuse_master_fresh(300000 + CLREFUSE_FRESH_MS + 1, CLREFUSE_FRESH_MS, NULL, 0),
		"C: a map arriving after the refusal went stale marks nothing");
	clrefuse_note(&a5, 1, 1, 2, 400000);
	n = clrefuse_list(out, 8, 400000, CLREFUSE_FRESH_MS);
	CHK(n == 1 && out[0].master && clrefuse_master_fresh(400000, CLREFUSE_FRESH_MS, NULL, 0),
		"C: a refused master keepalive is a master at once");
	clrefuse_note(&a5, 0, 1, 2, 400000 + CLREFUSE_FRESH_MS + 1);
	n = clrefuse_list(out, 8, 400000 + CLREFUSE_FRESH_MS + 1, CLREFUSE_FRESH_MS);
	CHK(n == 1 && !out[0].master, "C: its later non-master frames past the window: no longer a master");

	/* ---- D: latest first; a full list keeps the latest */
	clrefuse_note(&a2, 0, 1, 2, 500100);
	clrefuse_note(&a3, 0, 1, 2, 500300);
	clrefuse_note(&a4, 0, 1, 2, 500200);
	n = clrefuse_list(out, 8, 500300, 1000);
	CHK(n == 3 && out[0].last_ms == 500300 && out[1].last_ms == 500200 && out[2].last_ms == 500100,
		"D: three refused: listed latest first (300, 200, 100)");
	n = clrefuse_list(out, 2, 500300, 1000);
	CHK(n == 2 && !strcmp(out[0].addr, "10.0.0.3:6480") && !strcmp(out[1].addr, "10.0.0.4:6480"),
		"D: room for 2: the two latest (.3, .4), the oldest dropped");

	/* ---- E: 32 held; the 33rd takes the stalest slot */
	for (i = 0; i < 28; i++) {
		x = addr(10 + i);
		clrefuse_note(&x, 0, 1, 2, 600000 + i);
	}
	x = addr(200);
	clrefuse_note(&x, 0, 1, 2, 700000);
	n = clrefuse_list(out, 64, 700000, 1000000000LL);
	CHK(n == 32 && listed(n, "10.0.0.5:6480") < 0 && listed(n, "10.0.0.200:6480") >= 0 &&
		listed(n, "10.0.0.2:6480") >= 0,
		"E: a full table (32) gives the stalest (.5, last 415001) to the new peer (%d)", n);
	clrefuse_note(&a5, 0, 1, 2, 700001);
	n = clrefuse_list(out, 64, 700001, 1000000000LL);
	i = listed(n, "10.0.0.5:6480");
	CHK(n == 32 && i >= 0 && out[i].frames == 1 && out[i].since_ms == 700001 && listed(n, "10.0.0.2:6480") < 0,
		"E: .5 back: a fresh record (1 frame), and now .2 (the stalest) went");

	printf("clrefusetest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

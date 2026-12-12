/* clackftest.c - the members' announced marks (clackf.c): the lowest over members, incarnations,
 * keepalives, forgetting, bounds, walking, when a member was heard or a mark moved, and when it has
 * sent its marks round. */
#include <stdio.h>
#include <stdlib.h>
#include "../src/clackf.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

static int count_cb(uint64_t member, uint32_t incarn, uint64_t oid,
		uint32_t sincarn, uint64_t mark, void *ctx)
{
	(void)member; (void)incarn; (void)oid; (void)sincarn; (void)mark;
	(*(unsigned int *)ctx)++;
	return 0;
}

int main(void)
{
	struct clackf *f = clackf_new();
	struct clackf_stats st;
	uint64_t two[2] = { 0xA, 0xB }, three[3] = { 0xA, 0xB, 0xC }, v = 0;
	unsigned int i, n = 0;

	/* ---- A: two members, one space - the min is the lower; one not reporting makes it 0 */
	clackf_member(f, 0xA, 1);
	clackf_member(f, 0xB, 1);
	clackf_report(f, 0xA, 0x1111, 7, 100, 0);
	clackf_report(f, 0xB, 0x1111, 7, 80, 0);
	CHK(clackf_min(f, 0x1111, 7, two, 2) == 80, "A: A says 100, B says 80: the lowest is 80");
	CHK(clackf_mark(f, 0xA, 0x1111, 7, &v) && v == 100, "A: A's own mark is 100");
	clackf_member(f, 0xC, 1);
	CHK(clackf_min(f, 0x1111, 7, three, 3) == 0, "A: C has not reported the space: nothing is confirmed (0)");
	CHK(clackf_min(f, 0x1111, 8, two, 2) == 0, "A: another incarnation of the origin is another space: 0");
	CHK(clackf_min(f, 0x1111, 7, two, 0) == 0, "A: no members: 0");

	/* ---- B: a new incarnation forgets what the old one said */
	{
		uint32_t inc = 0;

		CHK(clackf_incarn(f, 0xB, &inc) && inc == 1 && !clackf_incarn(f, 0xEE, &inc),
			"B: the incarnation B's marks belong to is 1; an unknown member has none");
	}
	CHK(clackf_member(f, 0xB, 1) == 0 && clackf_mark(f, 0xB, 0x1111, 7, &v),
		"B: the same incarnation again keeps its marks");
	CHK(clackf_member(f, 0xB, 2) == 1 && !clackf_mark(f, 0xB, 0x1111, 7, &v) &&
		clackf_min(f, 0x1111, 7, two, 2) == 0,
		"B: B restarted (incarnation 2): its marks are gone, nothing confirmed");
	{
		uint32_t inc = 0;

		CHK(clackf_incarn(f, 0xB, &inc) && inc == 2,
			"B: ... and the incarnation its marks belong to is now 2, before it reports any");
	}
	clackf_report(f, 0xB, 0x1111, 7, 90, 0);
	CHK(clackf_min(f, 0x1111, 7, two, 2) == 90, "B: it reports again (90): the lowest is 90");

	/* ---- C: a mark that goes DOWN is taken, and counted */
	CHK(clackf_report(f, 0xA, 0x1111, 7, 50, 0) == 1 && clackf_min(f, 0x1111, 7, two, 2) == 50,
		"C: A goes down to 50 (a state older than it said): taken, the lowest follows");
	clackf_get_stats(f, &st);
	CHK(st.lowered == 1 && st.resets == 1, "C: counted - lowered %llu, resets %llu", st.lowered, st.resets);

	/* ---- D: a keepalive without the group clears the member's marks */
	clackf_clear(f, 0xA);
	CHK(!clackf_mark(f, 0xA, 0x1111, 7, &v) && clackf_min(f, 0x1111, 7, two, 2) == 0,
		"D: A's keepalive comes without the group: its marks cleared, nothing confirmed");

	/* ---- E: a member forgotten is not counted; asking with it gives 0 */
	clackf_forget(f, 0xC);
	clackf_get_stats(f, &st);
	CHK(st.members == 2 && clackf_min(f, 0x1111, 7, three, 3) == 0,
		"E: C forgotten - 2 members held; a list that still names it gives 0");
	CHK(clackf_report(f, 0xC, 0x1111, 7, 5, 0) == -1, "E: a report from a member not announced is refused");
	clackf_free(f);

	/* ---- F: the bounds - CLACKF_MEMBERS members, CLACKF_SPACES spaces each */
	f = clackf_new();
	for (i = 0; i < CLACKF_MEMBERS; i++)
		clackf_member(f, 1000 + i, 1);
	CHK(clackf_member(f, 99999, 1) == -1, "F: %d members held, the next refused", CLACKF_MEMBERS);
	for (i = 0; i < CLACKF_SPACES; i++)
		clackf_report(f, 1000, 5000 + i, 1, i + 1, 0);
	CHK(clackf_report(f, 1000, 99999, 1, 1, 0) == -1 && clackf_mark(f, 1000, 5000 + CLACKF_SPACES - 1, 1, &v) &&
		v == CLACKF_SPACES, "F: %d spaces for one member, the next refused", CLACKF_SPACES);
	clackf_get_stats(f, &st);
	CHK(st.refused == 2 && st.marks == CLACKF_SPACES, "F: refused %llu, marks %u", st.refused, st.marks);

	/* ---- G: each walks every mark */
	clackf_report(f, 1001, 1, 1, 1, 0);
	clackf_report(f, 1002, 1, 1, 1, 0);
	clackf_each(f, count_cb, &n);
	CHK(n == CLACKF_SPACES + 2, "G: each walks all %u marks", n);
	clackf_free(f);

	/* ---- H: each keepalive's stamp returns the one before */
	f = clackf_new();
	CHK(clackf_heard(f, 0xA, 1000) == 0, "H: a member not in the table: 0, and nothing kept");
	clackf_member(f, 0xA, 1);
	CHK(clackf_heard(f, 0xA, 1000) == 0 && clackf_heard(f, 0xA, 2000) == 1000 &&
		clackf_heard(f, 0xA, 37000) == 2000, "H: each keepalive returns the one before (0, 1000, 2000)");
	clackf_member(f, 0xA, 2);
	CHK(clackf_heard(f, 0xA, 38000) == 37000, "H: a new incarnation keeps the stamp");
	clackf_member(f, 0xB, 1);
	clackf_heard(f, 0xB, 7);
	clackf_forget(f, 0xA);
	CHK(clackf_heard(f, 0xB, 9) == 7, "H: the member moved into a forgotten one's slot keeps its own (7)");
	clackf_free(f);

	/* ---- I: when a mark moved, the head, the stuck members */
	{
		uint64_t m3[3] = { 0xA, 0xB, 0xC };
		struct clackf_stuck sk[2];
		long long mv = -1;
		int k;

		f = clackf_new();
		for (i = 0; i < 3; i++)
			clackf_member(f, m3[i], 1);
		clackf_report(f, 0xA, 0x77, 1, 10, 1000);
		clackf_report(f, 0xB, 0x77, 1, 10, 1000);
		clackf_report(f, 0xC, 0x77, 1, 10, 1000);
		clackf_report(f, 0xA, 0x77, 1, 10, 5000);      /* unchanged: no move */
		CHK(clackf_moved(f, 0xA, 0x77, 1, &mv) && mv == 1000 && !clackf_moved(f, 0xA, 0x88, 1, &mv),
			"I: a mark reported again unchanged keeps its moved time (1000); an unreported space: 0");
		/* A and B move on, C stays */
		clackf_report(f, 0xA, 0x77, 1, 60, 50000);
		clackf_report(f, 0xB, 0x77, 1, 55, 52000);
		CHK(clackf_max(f, 0x77, 1, m3, 3) == 60, "I: the head among the three is 60");
		CHK(clackf_stuck(f, 0x77, 1, m3, 3, 60, 0, 53000, 30000, 0, sk, 2) == 0,
			"I: C first seen below the head at 53000: not stuck yet");
		CHK(clackf_stuck(f, 0x77, 1, m3, 3, 60, 0, 70000, 30000, 0, sk, 2) == 0,
			"I: C behind 17 s is not stuck, though its mark has not moved since 1000 (a quiet space)");
		k = clackf_stuck(f, 0x77, 1, m3, 3, 60, 0, 84000, 30000, 0, sk, 2);
		CHK(k == 1 && sk[0].member == 0xC && sk[0].mark == 10 && sk[0].moved == 53000,
			"I: C - behind since 53000 while A and B moved - is stuck at 84000, B (behind but moving) is not (%d)", k);
		clackf_report(f, 0xB, 0x77, 1, 60, 85000);
		clackf_report(f, 0xC, 0x77, 1, 60, 85000);
		CHK(clackf_stuck(f, 0x77, 1, m3, 3, 60, 0, 86000, 30000, 0, sk, 2) == 0,
			"I: B and C caught up: none stuck");
		clackf_report(f, 0xA, 0x77, 1, 70, 90000);
		CHK(clackf_stuck(f, 0x77, 1, m3, 3, 70, 0, 91000, 30000, 0, sk, 2) == 0 &&
			clackf_stuck(f, 0x77, 1, m3, 3, 70, 0, 120000, 30000, 0, sk, 2) == 0,
			"I: the next burst restarts C's clock (behind since 91000): not stuck at 120000");
		/* nobody moved after C: not stuck, only quiet */
		clackf_report(f, 0xA, 0x99, 1, 5, 1000);
		clackf_report(f, 0xC, 0x99, 1, 3, 1000);
		CHK(clackf_stuck(f, 0x99, 1, m3, 3, 5, 0, 90000, 30000, 0, sk, 2) == 0 &&
			clackf_stuck(f, 0x99, 1, m3, 3, 5, 0, 130000, 30000, 0, sk, 2) == 0,
			"I: a member behind on a space nobody has moved on since is quiet, not stuck");
		CHK(clackf_stuck(f, 0x99, 1, m3, 3, 5, 80000, 130000, 30000, 0, sk, 2) == 1 && sk[0].member == 0xC,
			"I: ... unless the caller's own mark moved since (also = 80000) - a two-node fleet");
		/* the list keeps the longest-still first, and only max of them */
		clackf_report(f, 0xA, 0xAA, 1, 9, 1000);
		clackf_report(f, 0xB, 0xAA, 1, 2, 3000);
		clackf_report(f, 0xC, 0xAA, 1, 1, 2000);
		clackf_report(f, 0xA, 0xAA, 1, 20, 60000);
		(void)clackf_stuck(f, 0xAA, 1, m3, 3, 20, 0, 61000, 30000, 0, sk, 1);
		clackf_report(f, 0xB, 0xAA, 1, 3, 62000);
		clackf_report(f, 0xA, 0xAA, 1, 21, 62500);
		(void)clackf_stuck(f, 0xAA, 1, m3, 3, 21, 0, 63000, 30000, 0, sk, 1);
		k = clackf_stuck(f, 0xAA, 1, m3, 3, 21, 0, 100000, 30000, 0, sk, 1);
		CHK(k == 2 && sk[0].member == 0xC && sk[0].moved == 61000,
			"I: two stuck, one kept: the longer behind (C, since 61000; B since 63000) (%d)", k);
		clackf_free(f);
	}

	/* ---- J: a member just restarted (a new incarnation) catches up before it can be stuck; the same
	 * history with no grace is the control */
	{
		uint64_t m3[3] = { 0xA, 0xB, 0xC };
		struct clackf_stuck sk[2];
		long long g;

		for (g = 180000; g >= 0; g -= 180000) {
			f = clackf_new();
			for (i = 0; i < 3; i++) {
				clackf_member(f, m3[i], 1);
				clackf_heard(f, m3[i], 1000);
			}
			clackf_report(f, 0xA, 0x55, 1, 10, 1000);
			clackf_report(f, 0xC, 0x55, 1, 10, 1000);
			clackf_member(f, 0xC, 2);                      /* C restarts */
			clackf_heard(f, 0xC, 200000);
			clackf_report(f, 0xC, 0x55, 1, 4, 200000);     /* it comes back behind */
			clackf_report(f, 0xA, 0x55, 1, 40, 205000);
			(void)clackf_stuck(f, 0x55, 1, m3, 3, 40, 0, 206000, 30000, g, sk, 2);
			if (g) {
				CHK(clackf_stuck(f, 0x55, 1, m3, 3, 40, 0, 300000, 30000, g, sk, 2) == 0,
					"J: C behind 94 s, 100 s after its restart: inside the 180 s grace, not stuck");
				(void)clackf_stuck(f, 0x55, 1, m3, 3, 40, 0, 381000, 30000, g, sk, 2);
				CHK(clackf_stuck(f, 0x55, 1, m3, 3, 40, 0, 412000, 30000, g, sk, 2) == 1 &&
					sk[0].member == 0xC && sk[0].moved == 381000,
					"J: past the grace its clock starts afresh (381000) and it is stuck 31 s later");
			} else
				CHK(clackf_stuck(f, 0x55, 1, m3, 3, 40, 0, 300000, 30000, 0, sk, 2) == 1 &&
					sk[0].member == 0xC && sk[0].moved == 206000,
					"J: control - the same history with no grace: stuck at 300000, behind since 206000");
			clackf_free(f);
		}
	}

	/* ---- K: a member has sent its marks round twice (plus two beats) in slices: 25 spaces in slices
	 * of 10 = 3 a round, so 8 beats; a new incarnation or a keepalive without marks starts over */
	{
		struct clackf *g = clackf_new();

		clackf_member(g, 0xD, 1);
		CHK(!clackf_rotated(g, 0xD, 10) && !clackf_rotated(g, 0xE, 10),
			"K: no beat yet, and an unknown member: not round");
		for (i = 0; i < 7; i++)
			clackf_beat(g, 0xD, 25);
		CHK(!clackf_rotated(g, 0xD, 10), "K: 7 beats of 25 spaces: not round twice");
		clackf_beat(g, 0xD, 25);
		CHK(clackf_rotated(g, 0xD, 10), "K: the 8th: round twice");
		CHK(!clackf_rotated(g, 0xD, 0), "K: a slice of 0 never rounds");
		clackf_member(g, 0xD, 2);
		CHK(!clackf_rotated(g, 0xD, 10), "K: a new incarnation starts over");
		clackf_beat(g, 0xD, 0);
		clackf_beat(g, 0xD, 0);
		CHK(clackf_rotated(g, 0xD, 10), "K: holding nothing: round after 2 beats");
		clackf_clear(g, 0xD);
		CHK(!clackf_rotated(g, 0xD, 10), "K: a keepalive without the marks starts over");
		clackf_free(g);
	}

	printf("clackftest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

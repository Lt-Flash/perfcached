/* clpendtest.c - parked requests and the completion queues: the id is a handle (ABA-guarded),
 * occupancy exact, no completion dropped, expiry on an injected clock, and the answer path. */
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "../src/clpend.h"

static int pass, fail;
static void chk(int cond, const char *what)
{
	if (cond) { pass++; return; }
	fail++;
	printf("  FAIL %s\n", what);
}

static struct clpend P;
#define CAP 64
#define TMO 50

static uint32_t park(int expect, int extra, int worker, long long now,
		struct pending **out)
{
	int reason = -1;

	return clpend_alloc(&P, PC_DONE_PULL, expect, extra, worker, now,
		TMO, out, &reason);
}

static uint32_t park_rec(long long now, struct pending **out)
{
	int reason = -1;

	return clpend_alloc(&P, PC_DONE_RECONCILE, 1, 0, 0, now, TMO, out, &reason);
}

/* clpend_expire_cb's silent-node callback: the nodes, in the order told */
static int sil_n;
static void silent_note(int node, void *ctx)
{
	int *v = ctx;

	if (sil_n < 8)
		v[sil_n] = node;
	sil_n++;
}

struct racer { int n; };
static void *race_alloc(void *arg)
{
	struct racer *r = arg;
	struct pending *sl;
	int reason;

	for (;;) {
		if (!clpend_alloc(&P, PC_DONE_PULL, 1, 0, 0, 1000, TMO, &sl,
		        &reason))
			break;
		r->n++;
	}
	return NULL;
}
static void *race_churn(void *arg)
{
	struct pending *sl;
	int reason, i;

	(void)arg;
	for (i = 0; i < 5000; i++)
		if (clpend_alloc(&P, PC_DONE_PULL, 1, 0, 0, 1000, TMO, &sl,
		        &reason))
			clpend_release(&P, sl);
	return NULL;
}

int main(void)
{
	struct pending *sl, *sl2;
	struct pc_pull_done d[4];
	uint32_t req, old;
	int i, n;
	long long now = 1000;

	printf("=== clpendtest ===\n");
	chk(clpend_init(&P, CAP) == CAP, "init returns the cap it used");

	/* ---- A. handle encoding ---------------------------------------- */
	req = park(1, 0, 3, now, &sl);
	chk(req && (req & PEND_TAG), "A1 a handle carries the tag");
	chk((req & PEND_SLOT_MASK) < (uint32_t)CAP, "A1 its slot is in range");
	chk(clpend_find(&P, req) == sl && sl->req == req, "A2 find returns the slot");
	chk(!clpend_find(&P, req & ~PEND_TAG), "A3 an untagged id never finds");
	old = req;
	clpend_release(&P, sl);
	req = park(1, 0, 3, now, &sl2);
	chk(sl2 == sl, "A4 the freed slot is the next one taken");
	chk(req != old, "A4 but its handle differs");
	chk(!clpend_find(&P, old), "A4 the OLD handle no longer finds - the ABA guard");
	chk(clpend_find(&P, req) == sl2, "A4 the new one does");
	clpend_release(&P, sl2);
	for (i = 0; i < 300; i++) {           /* A5: gen never lands on 0 */
		req = park(1, 0, 0, now, &sl);
		chk((req >> PEND_GEN_SHIFT) & (PEND_GEN_MASK >> PEND_GEN_SHIFT) ?
			1 : 0, "A5 every recycled handle has a non-zero generation");
		clpend_release(&P, sl);
	}
	chk(!clpend_find(&P, PEND_TAG | (1u << PEND_GEN_SHIFT) | (CAP + 5)),
		"A6 a slot index beyond cap finds nothing");

	/* ---- B. occupancy and peak -------------------------------------- */
	chk(clpend_used(&P) == 0, "B1 used is zero when nothing is parked");
	for (i = 0; i < CAP; i++)
		chk(park(1, 0, 0, now, &sl) != 0, "B fill parks");
	chk(clpend_used(&P) == CAP, "B1 used counts every parked slot");
	chk(clpend_peak(&P) == CAP, "B2 peak CAN reach cap");
	req = park(1, 0, 0, now, &sl);
	chk(req == 0, "B4 a full table refuses");
	{
		int r2 = -1;
		unsigned long long ex = clpend_exhausted(&P);

		clpend_alloc(&P, PC_DONE_PULL, 1, 0, 0, now, TMO, &sl, &r2);
		chk(r2 == PC_CLFAIL_BUSY, "B4 and reports BUSY as the reason");
		chk(clpend_exhausted(&P) > ex, "B4 exhausted counts the refusal");
	}
	sl = clpend_find(&P, PEND_TAG | (1u << PEND_GEN_SHIFT) | 0u);
	if (!sl)
		for (i = 0; i < CAP; i++)
			if (P.pend[i].req) { sl = &P.pend[i]; break; }
	n = clpend_used(&P);
	clpend_release(&P, sl);
	chk(clpend_used(&P) == n - 1, "B3 release decrements once");
	clpend_release(&P, sl);
	chk(clpend_used(&P) == n - 1, "B3 a second release is a no-op");
	chk(park(1, 0, 0, now, &sl) != 0, "B5 after a release the next alloc succeeds");
	chk(clpend_peak(&P) == CAP, "B5 and peak is unchanged");
	clpend_fini(&P);

	/* ---- B6. occupancy by kind -------------------------------------- */
	clpend_init(&P, CAP);
	{
		struct pending *r1, *r2, *r3;
		int why;

		chk(clpend_used_kind(&P, PC_DONE_RECONCILE) == 0, "B6 no reconcile probes: 0");
		clpend_alloc(&P, PC_DONE_RECONCILE, 1, 0, -1, now, TMO, &r1, &why);
		clpend_alloc(&P, PC_DONE_RECONCILE, 1, 0, -1, now, TMO, &r2, &why);
		clpend_alloc(&P, PC_DONE_PULL, 1, 0, 0, now, TMO, &r3, &why);
		chk(clpend_used_kind(&P, PC_DONE_RECONCILE) == 2 &&
			clpend_used_kind(&P, PC_DONE_PULL) == 1 && clpend_used(&P) == 3,
			"B6 two reconcile probes and one pull: the gauge counts by kind");
		clpend_release(&P, r1);
		chk(clpend_used_kind(&P, PC_DONE_RECONCILE) == 1, "B6 a release takes one off its kind");
		clpend_release(&P, r1);
		chk(clpend_used_kind(&P, PC_DONE_RECONCILE) == 1, "B6 a second release of the same slot is a no-op for the kind too");
		clpend_expire(&P, now + TMO + 1);
		chk(clpend_used_kind(&P, PC_DONE_RECONCILE) == 0 &&
			clpend_used_kind(&P, PC_DONE_PULL) == 0,
			"B6 expiry releases by kind as well");
		chk(clpend_used_kind(&P, 99) == 0 && clpend_used_kind(&P, -1) == 0,
			"B6 a kind outside the table reads 0");
	}
	clpend_fini(&P);

	/* ---- C. alloc fields -------------------------------------------- */
	clpend_init(&P, CAP);
	req = park(3, 700, 7, 1000, &sl);
	chk(sl->kind == PC_DONE_PULL && sl->expect == 3 && sl->worker == 7,
		"C1 kind, expect and worker are stored as given");
	chk(sl->deadline_ms == 1000 + TMO + 700,
		"C2 deadline is now + pull_timeout + extra");
	chk(!sl->answered && !sl->first_node && !sl->probe_op && !sl->stash &&
		!sl->collen && !sl->klen,
		"C3 every other field starts zeroed");
	{
		struct clpend_fill f = { .col = "c", .collen = 1, .key = "kk", .klen = 2, .jop = 5 };
		struct pending *s2;
		uint32_t r2;

		chk(clpend_fill(&P, sl, req, &f) == 1 && sl->collen == 1 && sl->klen == 2 &&
			!memcmp(sl->key, "kk", 2) && sl->jop == 5,
			"C4 the request's fields are stored into its own slot");
		/* the slot expired and went to another request before the first filled it */
		clpend_release(&P, sl);
		r2 = park(1, 0, 8, 1000, &s2);
		f.jop = 9;
		chk(s2 == sl && r2 != req && clpend_fill(&P, sl, req, &f) == 0 &&
			s2->jop == 0 && !s2->klen,
			"C4 a slot that is another request's now is left alone");
		clpend_release(&P, s2);
	}

	/* ---- D. completion queue ---------------------------------------- */
	chk(clpend_cq_drain(&P, 0, d, 4) == 0, "D4 before register, drain is empty");
	clpend_cq_post(&P, 0, 1, PC_DONE_PULL, 1, 1, 0, 2, 0, NULL, 0, 0, 0, 0, 0);
	chk(clpend_cq_drain(&P, 0, d, 4) == 0, "D4 and a post before register is a safe no-op");
	chk(clpend_cq_dropped(&P) == 1, "D4 and counted as dropped");
	chk(clpend_cq_register(&P, 0, -1) == 0, "D4 registering a worker allocates its queue");
	clpend_cq_post(&P, 0, 42, PC_DONE_PULL, 1, 1, 99, 5, 7, NULL, 0, 0, 0, 0, 0);
	n = clpend_cq_drain(&P, 0, d, 4);
	chk(n == 1 && d[0].req == 42 && d[0].found == 1 && d[0].newval == 99 &&
		d[0].from_node == 5 && d[0].ttl_left == 7, "D1 a posted completion drains intact");
	chk(clpend_cq_drain(&P, 0, d, 4) == 0, "D1 and the queue is then empty");
	clpend_cq_register(&P, 1, -1);
	clpend_cq_post(&P, 0, 7, PC_DONE_PULL, 1, 1, 0, 0, 0, NULL, 0, 0, 0, 0, 0);
	chk(clpend_cq_drain(&P, 1, d, 4) == 0, "D3 a post to worker 0 does not reach worker 1");
	(void)clpend_cq_drain(&P, 0, d, 4);
	for (i = 0; i < CAP; i++)
		clpend_cq_post(&P, 0, (uint32_t)i, PC_DONE_PULL, 1, 1, 0, 0, 0,
			NULL, 0, 0, 0, 0, 0);
	{
		unsigned long long dr = clpend_cq_dropped(&P);

		clpend_cq_post(&P, 0, 9999, PC_DONE_PULL, 1, 1, 0, 0, 0, NULL, 0, 0, 0, 0, 0);
		chk(clpend_cq_dropped(&P) == dr + 1, "D2a a post into a full ring is counted as dropped");
	}
	{
		int total = 0, saw_over = 0, k;

		while ((n = clpend_cq_drain(&P, 0, d, 4)) > 0) {
			for (k = 0; k < n; k++)
				if (d[k].req == 9999)
					saw_over = 1;
			total += n;
		}
		chk(total == CAP, "D2a the ring holds exactly cap completions");
		chk(!saw_over, "D2a the one past cap is DROPPED, never written over "
			"a live entry - this is what makes the silent drop unreachable");
	}
	{
		const unsigned char v[] = "hello";

		clpend_cq_post(&P, 0, 5, PC_DONE_PULL, 1, 1, 0, 0, 0, v, 5, 0, 0, 0, 0);
		chk(clpend_cq_drain(&P, 0, d, 1) == 1 && d[0].vlen == 5 &&
			d[0].val && d[0].val != (char *)v &&
			!memcmp(d[0].val, v, 5), "D5 the value is copied, not aliased");
		free(d[0].val);
	}
	clpend_fini(&P);

	/* ---- E. expiry, clock injected ---------------------------------- */
	clpend_init(&P, CAP);
	clpend_cq_register(&P, 0, -1);
	req = park(1, 0, 0, 1000, &sl);
	chk(clpend_expire(&P, 1000 + TMO - 1) == 0, "E1 before the deadline nothing expires");
	chk(clpend_find(&P, req) == sl, "E1 and the slot is still live");
	chk(clpend_expire(&P, 1000 + TMO) == 1, "E2 at the deadline it times out");
	chk(!clpend_find(&P, req) && clpend_used(&P) == 0, "E2 the slot is freed");
	n = clpend_cq_drain(&P, 0, d, 4);
	chk(n == 1 && d[0].req == req && d[0].timedout == 1,
		"E2 a timeout completion is posted");
	req = park(1, 0, 0, 1000, &sl);
	sl->answered = 1;
	chk(clpend_expire(&P, 9999) == 0, "E3 an answered slot times out silently");
	chk(clpend_cq_drain(&P, 0, d, 4) == 0, "E3 with no second completion");
	req = park(1, 0, 0, 1000, &sl);
	sl->probe_op = 1;
	sl->stash = malloc(16);              /* E4: ASan sees the leak if kept */
	sl->stash_len = 16;
	chk(clpend_expire(&P, 9999) == 1, "E4 a probe times out");
	n = clpend_cq_drain(&P, 0, d, 4);
	chk(n == 1 && d[0].kind == PC_DONE_SET_RESUME && d[0].timedout == 1,
		"E4 as an honest refusal, not a fork");
	req = park_rec(1000, &sl);
	chk(clpend_expire(&P, 9999) == 1 && P.reconcile_expired == 1,
		"E5 a reconcile slot with no verdict is counted as one");
	req = park_rec(1000, &sl);
	sl->answered = 1;
	chk(clpend_expire(&P, 9999) == 0 && P.reconcile_expired == 1,
		"E5 one a peer said it holds has its verdict");
	req = park(1, 0, 0, 1000, &sl);
	chk(clpend_expire(&P, 9999) == 1 && P.reconcile_expired == 1,
		"E5 another kind's timeout is not one");
	(void)clpend_cq_drain(&P, 0, d, 4);
	clpend_fini(&P);

	/* ---- F. concurrency --------------------------------------------- */
	clpend_init(&P, CAP);
	{
		pthread_t t1, t2;
		struct racer r1 = { 0 }, r2 = { 0 };

		pthread_create(&t1, NULL, race_alloc, &r1);
		pthread_create(&t2, NULL, race_alloc, &r2);
		pthread_join(t1, NULL);
		pthread_join(t2, NULL);
		chk(r1.n + r2.n == CAP, "F1 two threads allocating share exactly cap slots");
		chk(clpend_used(&P) == CAP, "F1 and used agrees");
	}
	clpend_fini(&P);
	clpend_init(&P, CAP);
	{
		pthread_t t1, t2;

		pthread_create(&t1, NULL, race_churn, NULL);
		pthread_create(&t2, NULL, race_churn, NULL);
		pthread_join(t1, NULL);
		pthread_join(t2, NULL);
		chk(clpend_used(&P) == 0, "F2 alloc/release churn leaks no slot");
	}
	clpend_fini(&P);

	/* ---- G. init clamps ---------------------------------------------- */
	chk(clpend_init(&P, 1) == PEND_MIN, "G1 a tiny cap is raised to PEND_MIN");
	clpend_fini(&P);
	chk(clpend_init(&P, PEND_LIMIT + 1000) == PEND_LIMIT,
		"G2 a cap above the id's reach is clamped to PEND_LIMIT");
	clpend_fini(&P);
	chk(clpend_init(&P, 0) == PEND_DEFAULT, "G1 zero means the default");
	clpend_fini(&P);

	/* ---- H. the answer path ------------------------------------------- */
	clpend_init(&P, CAP);
	{
		struct clpend_ans_out a;
		struct pending *sl, *sl2;
		uint32_t req, req2;
		int r;

		/* H1  expect 3: the first positive completes, once */
		req = park(3, 0, 7, 1000, &sl);
		r = clpend_answer(&P, req, 1, 42, 0, 0, 9999, &a);
		chk(r == CLPEND_ANS_HIT, "H1 the first positive is a hit");
		chk(a.worker == 7, "H1 it names the worker to wake");
		chk(a.from_node == 42, "H1 and the node that answered");
		chk(sl->answered == 1 && sl->first_node == 42,
			"H1 the slot records that it was answered, and by whom");
		chk(clpend_find(&P, req) == sl,
			"H1 the slot LINGERS so a second positive can be seen");

		/* H1b  a later positive posts NO second completion: the tree demotes rather than
		 * ignores (doc/MODULARITY.md) */
		r = clpend_answer(&P, req, 1, 9, 0, 0, 9999, &a);
		chk(r == CLPEND_ANS_RACE,
			"H1 a second positive is a birth race, not a completion");
		chk(a.winner == 9 && a.loser == 42,
			"H1 the lower node id wins and the other is demoted");

		/* ---- H1c  two holders is not a conflict by itself: in EAGER mode every key is on
		 * every node, so only the version tells one record from a disagreement ---- */
		req = park(3, 0, 2, 1000, &sl);
		chk(clpend_answer(&P, req, 1, 42, 7000, 0, 0, &a) == CLPEND_ANS_HIT,
			"H1c the first positive is still a hit");
		r = clpend_answer(&P, req, 1, 9, 7000, 0, 0, &a);
		chk(r == CLPEND_ANS_SAME,
			"H1c a second holder at the SAME version is the same "
			"record, not a race - this is the normal eager state "
			"and demoting on it destroys redundancy on recovery");

		/* a real disagreement resolves to the NEWER write; the newer version sits on the
		 * HIGHER node id on purpose, so resolving by id alone cannot pass */
		req = park(3, 0, 2, 1000, &sl);
		chk(clpend_answer(&P, req, 1, 9, 7000, 0, 0, &a) == CLPEND_ANS_HIT,
			"H1c setup: node 9 (lower id) holds the OLDER version");
		r = clpend_answer(&P, req, 1, 42, 8000, 0, 0, &a);
		chk(r == CLPEND_ANS_RACE,
			"H1c holders at DIFFERENT versions are still a race");
		chk(a.winner == 42 && a.loser == 9,
			"H1c the NEWER version wins even though its node id is "
			"HIGHER - resolving by id would pick 9 here");
		chk(a.loser_ver == 7000,
			"H1c CH-16: the demote names the loser's copy (7000)");

		/* and the other way round, so the answer cannot depend on
		 * which holder happened to reply first */
		req = park(3, 0, 2, 1000, &sl);
		chk(clpend_answer(&P, req, 1, 42, 8000, 0, 0, &a) == CLPEND_ANS_HIT,
			"H1c setup: the NEWER version answers first this time");
		r = clpend_answer(&P, req, 1, 9, 7000, 0, 0, &a);
		chk(r == CLPEND_ANS_RACE, "H1c still a race the other way");
		chk(a.winner == 42 && a.loser == 9,
			"H1c and the newer version still wins, regardless of "
			"arrival order");
		chk(a.loser_ver == 7000,
			"H1c CH-16: and the loser's copy is still 7000, the "
			"second answer's this time");

		/* a peer too old to report a version cannot prove the two
		 * copies match, so it must still resolve - by id, as before */
		req = park(3, 0, 2, 1000, &sl);
		chk(clpend_answer(&P, req, 1, 42, 0, 0, 0, &a) == CLPEND_ANS_HIT,
			"H1c setup: a holder with no version");
		r = clpend_answer(&P, req, 1, 9, 0, 0, 0, &a);
		chk(r == CLPEND_ANS_RACE,
			"H1c version 0 means UNKNOWN, not equal - it must not "
			"silently suppress a real conflict");
		chk(a.winner == 9 && a.loser == 42,
			"H1c and with no versions to compare it falls back to "
			"the lower id, as it always did");
		chk(a.loser_ver == 0,
			"H1c CH-16: no version to name - 0, the loser removes "
			"as before");

		/* ---- H1d  equal versions, different bytes: a version names no writer, so equal
		 * versions are one record only when the value checksums agree too ---- */
		req = park(3, 0, 2, 1000, &sl);
		chk(clpend_answer(&P, req, 1, 42, 7000, 0xAAAA, 0, &a) == CLPEND_ANS_HIT,
			"H1d setup: node 42 holds version 7000, bytes A");
		r = clpend_answer(&P, req, 1, 9, 7000, 0xBBBB, 0, &a);
		chk(r == CLPEND_ANS_RACE,
			"H1d the same version with DIFFERENT bytes is a race");
		chk(a.winner == 9 && a.loser == 42 && a.loser_ver == 7000,
			"H1d a tie: the lower id wins, whichever answered first");
		req = park(3, 0, 2, 1000, &sl);
		chk(clpend_answer(&P, req, 1, 9, 7000, 0xBBBB, 0, &a) == CLPEND_ANS_HIT,
			"H1d setup: the other way round - node 9 answers first");
		r = clpend_answer(&P, req, 1, 42, 7000, 0xAAAA, 0, &a);
		chk(r == CLPEND_ANS_RACE && a.winner == 9 && a.loser == 42,
			"H1d and node 9 still wins - two askers demote the SAME copy");
		req = park(3, 0, 2, 1000, &sl);
		chk(clpend_answer(&P, req, 1, 42, 7000, 0xAAAA, 0, &a) == CLPEND_ANS_HIT,
			"H1d setup: bytes A again");
		chk(clpend_answer(&P, req, 1, 9, 7000, 0xAAAA, 0, &a) == CLPEND_ANS_SAME,
			"H1d the same version and the same bytes: the same record");
		req = park(3, 0, 2, 1000, &sl);
		chk(clpend_answer(&P, req, 1, 42, 7000, 0xAAAA, 0, &a) == CLPEND_ANS_HIT,
			"H1d setup: bytes A, then an answer without a checksum");
		chk(clpend_answer(&P, req, 1, 9, 7000, 0, 0, &a) == CLPEND_ANS_SAME,
			"H1d no checksum to compare: equal versions stay the same "
			"record (H1c's protection for eager recovery holds)");

		/* H2  expect 3, three negatives: WAIT, WAIT, miss */
		req = park(3, 0, 3, 1000, &sl);
		chk(clpend_answer(&P, req, 0, 1, 0, 0, 0, &a) == CLPEND_ANS_WAIT,
			"H2 a negative with answers still due waits");
		chk(clpend_answer(&P, req, 0, 2, 0, 0, 0, &a) == CLPEND_ANS_WAIT,
			"H2 and so does the second");
		r = clpend_answer(&P, req, 0, 3, 0, 0, 0, &a);
		chk(r == CLPEND_ANS_MISS, "H2 the last negative is a miss");
		chk(a.worker == 3, "H2 the miss names the worker to wake");
		chk(!clpend_find(&P, req), "H2 and the slot is freed");

		/* H2b  the same node's negative twice (a duplicated datagram) counts once */
		req = park(3, 0, 3, 1000, &sl);
		chk(clpend_answer(&P, req, 0, 1, 0, 0, 0, &a) == CLPEND_ANS_WAIT,
			"H2b a first negative waits");
		chk(clpend_answer(&P, req, 0, 1, 0, 0, 0, &a) == CLPEND_ANS_IGNORE,
			"H2b the same node's negative again is ignored");
		chk(clpend_answer(&P, req, 0, 2, 0, 0, 0, &a) == CLPEND_ANS_WAIT,
			"H2b so a second node's negative still waits for the third");
		chk(clpend_answer(&P, req, 0, 3, 0, 0, 0, &a) == CLPEND_ANS_MISS,
			"H2b and the third node's is the miss");

		/* H3  a late positive after the miss */
		chk(clpend_answer(&P, req, 1, 5, 0, 0, 0, &a) == CLPEND_ANS_IGNORE,
			"H3 a positive arriving after the miss is ignored");

		/* H4  an answer for a stale generation (A4 through answer) */
		req = park(1, 0, 0, 1000, &sl);
		clpend_release(&P, sl);
		req2 = park(1, 0, 0, 1000, &sl2);
		chk(sl2 == sl && req2 != req,
			"H4 the next park reuses the slot with a new generation");
		chk(clpend_answer(&P, req, 1, 1, 0, 0, 0, &a) == CLPEND_ANS_IGNORE,
			"H4 an answer for the stale handle is ignored");
		chk(clpend_find(&P, req2) == sl2,
			"H4 and the live request is untouched by it");
		clpend_release(&P, sl2);

		/* H5  everything the answer hands back is copied out of the slot: reuse the
		 * slot and the copy must not move */
		req = park(1, 0, 0, 1000, &sl);
		sl->kind = PC_DONE_RECONCILE;
		memcpy(sl->col, "orders", 6);
		sl->collen = 6;
		memcpy(sl->key, "k1", 2);
		sl->klen = 2;
		r = clpend_answer(&P, req, 0, 1, 0, 0, 0, &a);
		chk(r == CLPEND_ANS_RECONCILE,
			"H5 a lone negative on a reconcile drops the record");
		chk(a.collen == 6 && !memcmp(a.col, "orders", 6),
			"H5 the collection comes back copied");
		chk(a.klen == 2 && !memcmp(a.key, "k1", 2),
			"H5 and so does the key");
		req2 = park(1, 0, 0, 1000, &sl2);
		chk(sl2 == sl, "H5 the next park reuses that very slot");
		memcpy(sl2->col, "XXXXXX", 6);
		sl2->collen = 6;
		chk(!memcmp(a.col, "orders", 6),
			"H5 and reusing the slot does NOT change the answer");
		clpend_release(&P, sl2);

		/* H6  a probe that missed fleet-wide hands the stash over */
		req = park(1, 0, 4, 1000, &sl);
		sl->probe_op = 1;
		sl->stash = malloc(4);
		memcpy(sl->stash, "abc", 4);
		sl->stash_len = 4;
		r = clpend_answer(&P, req, 0, 1, 0, 0, 0, &a);
		chk(r == CLPEND_ANS_RESUME,
			"H6 a probe nobody holds resumes the write");
		chk(a.stash && a.stash_len == 4 && !memcmp(a.stash, "abc", 4),
			"H6 the stash travels with the answer");
		chk(!sl->stash, "H6 and the slot no longer owns it");
		free(a.stash);

		/* H7  a probe HIT transforms the park into a forward */
		req = park(1, 0, 4, 1000, &sl);
		sl->probe_op = 2;
		memcpy(sl->col, "c", 1);
		sl->collen = 1;
		memcpy(sl->key, "k", 1);
		sl->klen = 1;
		r = clpend_answer(&P, req, 1, 11, 0, 0, 555555, &a);
		chk(r == CLPEND_ANS_PROBE_FWD,
			"H7 a probe hit becomes a forward to the holder");
		chk(sl->probe_fwd == 1 && sl->probe_op == 0,
			"H7 the slot is a forward now, not a probe");
		chk(sl->answered == 0,
			"H7 answered stays 0 - the holder's ack completes it");
		chk(sl->deadline_ms == 555555,
			"H7 the deadline is the caller's, not a stored clock");
		chk(sl->expect > (1 << 20),
			"H7 a stray negative cannot free it under the ack");
		chk(a.kind == PC_DONE_FWD_ADD, "H7 probe_op 2 becomes FWD_ADD");
		chk(clpend_find(&P, req) == sl,
			"H7 the same req still finds it, for the ack");
	}
	clpend_fini(&P);

	/* ---- I. clpend_retire, the forward-ack completion: the FWD ack refuses a request
	 * already answered, the JSON ack does not --------------------------- */
	clpend_init(&P, CAP);
	{
		struct pending *sl;
		uint32_t req;
		int w = -1, kd = -1;

		/* I1. an unanswered request retires and names its worker */
		req = park(1, 0, 9, 1000, &sl);
		sl->kind = PC_DONE_FWD_SET;
		chk(clpend_retire(&P, req, 1, &w, &kd) == 1,
			"I1 an unanswered request retires");
		chk(w == 9, "I1 and names the worker to wake");
		chk(kd == PC_DONE_FWD_SET, "I1 and the kind it was parked as");
		chk(!clpend_find(&P, req), "I1 the slot is freed");

		/* I2. a DUPLICATE ack retires nothing */
		w = -1;
		chk(clpend_retire(&P, req, 1, &w, &kd) == 0,
			"I2 a duplicate ack retires nothing");
		chk(w == -1, "I2 and leaves the caller's worker untouched");

		/* I3. only_unanswered refuses an answered request, so a stray second ack cannot
		 * complete a probe-forward twice */
		req = park(1, 0, 3, 1000, &sl);
		sl->answered = 1;
		chk(clpend_retire(&P, req, 1, &w, &kd) == 0,
			"I3 only_unanswered refuses an ANSWERED request");
		chk(clpend_find(&P, req) == sl, "I3 and leaves the slot alone");

		/* I4. ... and the JSON path, which does not check, retires it */
		chk(clpend_retire(&P, req, 0, &w, &kd) == 1,
			"I4 without only_unanswered it retires anyway");
		chk(w == 3, "I4 naming the worker");
		chk(!clpend_find(&P, req), "I4 and frees the slot");

		/* I5. an ack for something never parked */
		chk(clpend_retire(&P, 0x7fffffff, 1, &w, &kd) == 0,
			"I5 an ack for an unknown request retires nothing");

		/* I6. a stale generation - the slot was reused */
		req = park(1, 0, 5, 1000, &sl);
		clpend_release(&P, sl);
		{
			struct pending *sl2;
			uint32_t req2 = park(1, 0, 6, 1000, &sl2);

			chk(sl2 == sl && req2 != req, "I6 the slot is reused");
			chk(clpend_retire(&P, req, 1, &w, &kd) == 0,
				"I6 an ack for the STALE handle retires nothing");
			chk(clpend_find(&P, req2) == sl2,
				"I6 and the live request is untouched");
		}
	}
	clpend_fini(&P);

	/* ---- J. the completion ring across its counters' wrap ------------- */
	/* the counters only grow: seeded 3 short of 2^32 (as int, -3), six posts must still land in
	 * the array and come out in order - a signed index writes below it from 2^31 on */
	clpend_init(&P, CAP);
	clpend_cq_register(&P, 0, -1);
	P.cq[0].head = P.cq[0].tail = 0u - 3u;
	for (i = 0; i < 6; i++)
		clpend_cq_post(&P, 0, (uint32_t)(101 + i), PC_DONE_PULL, 1, 1, 0, 0, 0,
			NULL, 0, 0, 0, 0, 0);
	{
		int found = 0, k, inorder = 1, got = 0;

		for (k = 0; k < CAP; k++)
			if (P.cq[0].q[k].req >= 101 && P.cq[0].q[k].req <= 106)
				found++;
		chk(found == 6, "J1 six posts across the wrap all land inside the ring");
		while ((n = clpend_cq_drain(&P, 0, d, 4)) > 0)
			for (k = 0; k < n; k++, got++)
				if (d[k].req != (uint32_t)(101 + got))
					inorder = 0;
		chk(got == 6 && inorder, "J2 and drain in the order posted");
	}
	clpend_fini(&P);

	/* ---- K. S536: who was asked, who answered, who was silent ------------ */
	clpend_init(&P, CAP);
	clpend_cq_register(&P, 0, -1);
	{
		uint64_t ask[CLPEND_NODE_WORDS];
		struct clpend_ans_out a;
		struct pc_pull_done kd[4];
		int sil[8], ns = 0, k;

		memset(ask, 0, sizeof ask);
		ask[0] = 1ull << 5 | 1ull << 7;
		ask[1] = 1ull << (70 - 64);
		req = park(3, 0, 0, 1000, &sl);
		clpend_asked(&P, sl, req, ask, 0);
		chk(clpend_answer(&P, req, 0, 5, 0, 0, 0, &a) == CLPEND_ANS_WAIT,
			"K1 node 5 says no: still waiting");
		chk(clpend_answer(&P, req, 0, 5, 0, 0, 0, &a) == CLPEND_ANS_IGNORE,
			"K1 its duplicate is one answer");
		sil_n = 0;
		n = clpend_expire_cb(&P, 1000 + TMO, silent_note, sil);
		ns = sil_n;
		chk(n == 1 && ns == 2 && sil[0] == 7 && sil[1] == 70,
			"K2 at the deadline: the two asked that never answered (7, 70) are named, the one "
			"that said no (5) is not");
		k = clpend_cq_drain(&P, 0, kd, 4);
		chk(k == 1 && kd[0].req == req && kd[0].timedout && !kd[0].found &&
			kd[0].unavail_node == 7 && !kd[0].unasked,
			"K3 the timeout completion names the lowest silent node (7)");

		/* a yes is an answer too: the node that answered is not silent */
		sil_n = 0;
		req = park(2, 0, 0, 2000, &sl);
		memset(ask, 0, sizeof ask);
		ask[0] = 1ull << 5 | 1ull << 7;
		clpend_asked(&P, sl, req, ask, 0);
		chk(clpend_answer(&P, req, 1, 5, 9, 0, 0, &a) == CLPEND_ANS_HIT,
			"K4 node 5 has it: a hit");
		n = clpend_expire_cb(&P, 2000 + TMO, silent_note, sil);
		chk(n == 0 && sil_n == 1 && sil[0] == 7 && clpend_cq_drain(&P, 0, kd, 4) == 0,
			"K4 at the deadline: no timeout (answered), but node 7's silence is still told");

		/* every node asked said no, one serving node was skipped for its mark */
		sil_n = 0;
		req = park(1, 0, 0, 3000, &sl);
		memset(ask, 0, sizeof ask);
		ask[0] = 1ull << 5;
		clpend_asked(&P, sl, req, ask, 9);
		chk(clpend_answer(&P, req, 0, 5, 0, 0, 0, &a) == CLPEND_ANS_MISS &&
			a.unavail_node == 9,
			"K5 a miss with node 9 skipped for its mark: unconfirmed, node 9 named");
		req = park(1, 0, 0, 3000, &sl);
		clpend_asked(&P, sl, req, ask, 0);
		chk(clpend_answer(&P, req, 0, 5, 0, 0, 0, &a) == CLPEND_ANS_MISS &&
			a.unavail_node == 0, "K5 the same miss with nobody skipped: confirmed");

		/* a probe whose fleet-wide no left a node out: the write must not replay */
		req = park(1, 0, 0, 3000, &sl);
		{
			struct clpend_fill f = { .col = "c", .collen = 1, .key = "k", .klen = 1,
				.probe_op = 1 };

			clpend_fill(&P, sl, req, &f);
		}
		clpend_asked(&P, sl, req, ask, 9);
		chk(clpend_answer(&P, req, 0, 5, 0, 0, 0, &a) == CLPEND_ANS_RESUME &&
			a.unavail_node == 9, "K6 a probe's no with node 9 skipped: RESUME names node 9 "
			"(the caller refuses the write)");
		free(a.stash);

		/* a timed-out request nobody recorded as asked: no node named */
		sil_n = 0;
		req = park(1, 0, 0, 4000, &sl);
		n = clpend_expire_cb(&P, 4000 + TMO, silent_note, sil);
		k = clpend_cq_drain(&P, 0, kd, 4);
		chk(n == 1 && sil_n == 0 && k == 1 && kd[0].unavail_node == 0,
			"K7 a request with no asked set (a reconcile probe): timed out, nobody marked");

		/* a request skipped a marked node and the rest never answered: the silent one first */
		sil_n = 0;
		req = park(1, 0, 0, 5000, &sl);
		memset(ask, 0, sizeof ask);
		ask[0] = 1ull << 12;
		clpend_asked(&P, sl, req, ask, 3);
		n = clpend_expire_cb(&P, 5000 + TMO, silent_note, sil);
		k = clpend_cq_drain(&P, 0, kd, 4);
		chk(n == 1 && sil_n == 1 && sil[0] == 12 && k == 1 && kd[0].unavail_node == 12,
			"K8 silent (12) and skipped (3): the silent node is named, and only it marked");
		sil_n = 0;
		req = park(1, 0, 0, 6000, &sl);
		memset(ask, 0, sizeof ask);
		clpend_asked(&P, sl, req, ask, 3);
		n = clpend_expire_cb(&P, 6000 + TMO, silent_note, sil);
		k = clpend_cq_drain(&P, 0, kd, 4);
		chk(sil_n == 0 && k == 1 && kd[0].unavail_node == 3,
			"K8 only the skipped one: it is named, nobody newly marked");

		/* the filled-in post carries the S536 fields through the ring */
		{
			struct pc_pull_done pd;

			memset(&pd, 0, sizeof pd);
			pd.req = 77;
			pd.kind = PC_DONE_PULL;
			pd.unconfirmed = 1;
			pd.unasked = 1;
			pd.unavail_node = 44;
			pd.val = "xy";
			pd.vlen = 2;
			clpend_cq_post_d(&P, 0, &pd);
			k = clpend_cq_drain(&P, 0, kd, 4);
			chk(k == 1 && kd[0].req == 77 && kd[0].unconfirmed && kd[0].unasked &&
				kd[0].unavail_node == 44 && kd[0].val && kd[0].val != pd.val &&
				!memcmp(kd[0].val, "xy", 2), "K9 post_d: the fields intact, the value copied");
			free(kd[0].val);
		}
	}
	clpend_fini(&P);

	/* ---- L. S537: asked but not waited for (degraded from here), the retired node --------- */
	clpend_init(&P, CAP);
	clpend_cq_register(&P, 0, -1);
	{
		uint64_t ask[CLPEND_NODE_WORDS], nw[CLPEND_NODE_WORDS];
		struct clpend_ans_out a;
		struct pc_pull_done kd[4];
		int w, k;

		/* 5 and 7 healthy, 9 degraded: the slot waits for two */
		memset(ask, 0, sizeof ask);
		memset(nw, 0, sizeof nw);
		ask[0] = 1ull << 5 | 1ull << 7 | 1ull << 9;
		nw[0] = 1ull << 9;
		req = park(2, 0, 0, 7000, &sl);
		clpend_asked(&P, sl, req, ask, 0);
		clpend_nowait(&P, sl, req, nw);
		chk(clpend_answer(&P, req, 0, 9, 0, 0, 0, &a) == CLPEND_ANS_WAIT,
			"L1 the degraded node's no counts down nothing - still waiting");
		chk(clpend_answer(&P, req, 0, 5, 0, 0, 0, &a) == CLPEND_ANS_WAIT &&
			clpend_answer(&P, req, 0, 7, 0, 0, 0, &a) == CLPEND_ANS_MISS &&
			a.unavail_node == 0,
			"L1 the two healthy nos decide the miss - confirmed, the degraded one said no too");
		/* its silence: the healthy decide, the miss is unconfirmed naming it */
		req = park(2, 0, 0, 7000, &sl);
		clpend_asked(&P, sl, req, ask, 0);
		clpend_nowait(&P, sl, req, nw);
		chk(clpend_answer(&P, req, 0, 5, 0, 0, 0, &a) == CLPEND_ANS_WAIT &&
			clpend_answer(&P, req, 0, 7, 0, 0, 0, &a) == CLPEND_ANS_MISS &&
			a.unavail_node == 9,
			"L2 the degraded node not heard: the miss is the healthy nodes', unconfirmed (node 9)");
		/* its yes first is taken, and the slot still waits for the healthy ones */
		req = park(2, 0, 0, 7000, &sl);
		clpend_asked(&P, sl, req, ask, 0);
		clpend_nowait(&P, sl, req, nw);
		chk(clpend_answer(&P, req, 1, 9, 3, 0, 0, &a) == CLPEND_ANS_HIT && a.from_node == 9,
			"L3 the degraded node's yes, first: a hit from it");
		chk(clpend_answer(&P, req, 0, 5, 0, 0, 0, &a) == CLPEND_ANS_WAIT,
			"L3 and its yes counted down nothing: still waiting on node 7");
		(void)clpend_expire(&P, 7000 + TMO);
		while (clpend_cq_drain(&P, 0, kd, 4) > 0)
			;
		/* the retired node: a forward's ack names no sender - the slot does */
		req = park(1, 0, 0, 8000, &sl);
		memset(ask, 0, sizeof ask);
		ask[1] = 1ull << (77 - 64);
		clpend_asked(&P, sl, req, ask, 0);
		chk(clpend_retire(&P, req, 1, &w, &k) == 1 && P.retired_node == 77,
			"L4 a retired forward names the node it was sent to (77)");
		chk(clpend_retire(&P, req, 1, &w, &k) == 0 && P.retired_node == 0,
			"L4 a stray second ack retires nothing and names nobody");
	}
	printf("--- M. S536: a node that stops serving holds no request\n");
	{
		struct pending *sl;
		uint64_t ask[CLPEND_NODE_WORDS];
		uint32_t req;

		/* asked 5 and 9, both awaited: 9 leaves - 5 is still waited for, 9 no longer */
		req = park(2, 0, 0, 9000, &sl);
		memset(ask, 0, sizeof ask);
		ask[0] = (1ull << 5) | (1ull << 9);
		clpend_asked(&P, sl, req, ask, 0);
		chk(clpend_node_gone(&P, 9, 9010) == 1 && sl->expect == 1 &&
			(sl->nowait[0] & (1ull << 9)) && sl->deadline_ms > 9010,
			"M1 one of two awaited leaves: it no longer counts, the request waits for the other");
		/* now 5 leaves too: nobody else is awaited - the request ends at the next sweep */
		chk(clpend_node_gone(&P, 5, 9020) == 1 && sl->deadline_ms == 9020,
			"M2 the last awaited node leaves: the request's deadline is now");
		chk(clpend_node_gone(&P, 5, 9030) == 0 && clpend_node_gone(&P, 11, 9030) == 0,
			"M3 a node already released, or never asked, changes nothing");
		(void)clpend_expire(&P, 9020);
		chk(!clpend_find(&P, req), "M4 the sweep ends it then - not after the pull timeout");
		{
			struct pc_pull_done md[4];

			while (clpend_cq_drain(&P, 0, md, 4) > 0)
				;
		}
		/* an answered node is not released again */
		req = park(2, 0, 0, 9100, &sl);
		memset(ask, 0, sizeof ask);
		ask[0] = (1ull << 5) | (1ull << 9);
		clpend_asked(&P, sl, req, ask, 0);
		sl->neg_from[0] |= 1ull << 9;
		sl->expect = 1;
		chk(clpend_node_gone(&P, 9, 9110) == 0 && sl->expect == 1 && sl->deadline_ms > 9110,
			"M5 a node that already said no is not counted twice");
		clpend_release(&P, sl);
	}
	clpend_fini(&P);

	printf("clpendtest: %d passed, %d failed\n", pass, fail);
	return fail ? 1 : 0;
}

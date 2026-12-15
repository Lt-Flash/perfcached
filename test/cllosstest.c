/* cllosstest.c - S537's arithmetic (src/clloss.c): the 30 s window, the beat numbers counted into
 * it, the enter/leave hysteresis, the loss list a beat carries (cap, worst first, rotation), the
 * reports kept per observer (expiry after 3 missed refreshes, a whole list replacing), the
 * majority verdict (one node's end, one path, the whole network, a two-node fleet, the observer
 * that sees everyone lossy) and the role guards (60 s hold, one handover in 5 min, never to a
 * lossy node, the least lossy standby).  Every clock is passed in. */
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "../src/clloss.h"

static int checks, bad;
#define CHK(c, ...) do { checks++; if (!(c)) { bad++; printf("  FAIL " __VA_ARGS__); printf("\n"); } } while (0)

#define T0 1000000000LL                 /* a clock far from 0 */

static int lose_3_of_10(int i) { return i % 10 == 2 || i % 10 == 5 || i % 10 == 8; }
static int lose_7_of_10(int i) { return i % 10 != 0 && i % 10 != 4 && i % 10 != 7; }
static int lose_1_of_50(int i) { return i % 50 == 25; }
static int lose_none(int i) { (void)i; return 0; }
/* a flapping link: lossy for 4 s of every 10 */
static int lose_flap(int i) { return i % 10 < 4 && i % 2 == 0; }
/* a clean link cut for 6 s (partitiontest's cut: the peer purged, then back) */
static int lose_cut(int i) { return i >= 30 && i < 36; }
/* and cut twice inside one window */
static int lose_cut2(int i) { return (i >= 30 && i < 36) || (i >= 48 && i < 54); }
/* netcutshim's 70%: 7 of every 10 datagrams on the link dropped evenly - with two other datagrams
 * beside each beat, the beats keep 3 and lose the next 7 in a row, every run as long as a cut */
static int lose_shim_70(int i)
{
	unsigned int c = 3u * (unsigned int)i;

	return (c + 1) * 70 / 100 > c * 70 / 100;
}
/* 70% at random: runs of 3 and more come often */
static uint32_t rng;
static int lose_rand_70(int i)
{
	(void)i;
	rng = rng * 1103515245u + 12345u;
	return (rng >> 16) % 100 < 70;
}
/* S536's default peer_suspect_ms: runs of over 2 missing beats are silence */
#define SIL clloss_silence_gap(2500)

static int run_until(struct clloss_pair *p, uint32_t *seq, long long *now, int secs,
		int (*lose)(int i), int want)
{
	int s;

	for (s = 0; s < secs; s++) {
		++*seq;
		if (!lose(s))
			clloss_pair_beat(p, *seq, *now, SIL);
		*now += 1000;
		if (clloss_pair_tick(p, *now, 10, 2) == want)
			return s + 1;
	}
	return -1;
}

static struct clloss_mx MX;

static void rep(int obs, long long now, int n, ...)
{
	struct clloss_ent e[64];
	int i;
	va_list ap;

	va_start(ap, n);
	for (i = 0; i < n; i++) {
		e[i].node = (uint16_t)va_arg(ap, int);
		e[i].pct = 30;
	}
	va_end(ap);
	clloss_mx_report(&MX, obs, n, e, n, now, 1000);
}

int main(void)
{
	printf("--- A: the window\n");
	{
		struct clloss_win w;
		unsigned long ok, bd;
		long long now = T0;
		int i;

		memset(&w, 0, sizeof w);
		CHK(clloss_win_pct(&w, now) == -1, "an empty window says nothing (-1)");
		for (i = 0; i < 9; i++)
			clloss_win_add(&w, now + i * 1000, 0, 1);
		CHK(clloss_win_pct(&w, now + 9000) == -1,
			"9 samples, all lost: still under CLLOSS_MIN_SAMPLES - nothing said");
		clloss_win_add(&w, now + 9000, 1, 0);
		CHK(clloss_win_pct(&w, now + 9000) == 90, "the tenth sample: 9 of 10 lost = 90%%");
		clloss_win_sum(&w, now + 29000, &ok, &bd);
		CHK(ok == 1 && bd == 9, "29 s from the first: all ten still in the window (%lu/%lu)",
			ok, bd);
		clloss_win_sum(&w, now + 30000, &ok, &bd);
		CHK(bd == 8 && ok == 1, "at 30 s the first second has slid out (%lu lost)", bd);
		clloss_win_sum(&w, now + 9000 + 30000, &ok, &bd);
		CHK(ok == 0 && bd == 0, "30 s after the last: the window is empty");
		/* a lap later a bucket is reused, not added to */
		clloss_win_add(&w, now + 60000, 5, 0);
		clloss_win_sum(&w, now + 60000, &ok, &bd);
		CHK(ok == 5 && bd == 0, "a bucket a lap old is this second's, cleared (%lu/%lu)", ok, bd);
	}

	printf("--- B: beats counted by number\n");
	{
		struct clloss_pair p;
		unsigned long ok, bd;
		long long now = T0;

		clloss_pair_reset(&p);
		clloss_pair_beat(&p, 0, now, CLLOSS_GAP_SILENCE);
		clloss_win_sum(&p.beats, now, &ok, &bd);
		CHK(!p.seq_on && ok == 0 && bd == 0,
			"number 0 - an older peer with no number: not measured by beats");
		clloss_pair_beat(&p, 5, now, CLLOSS_GAP_SILENCE);
		clloss_pair_beat(&p, 5, now, CLLOSS_GAP_SILENCE);   /* the watchdog's re-send */
		clloss_pair_beat(&p, 6, now, CLLOSS_GAP_SILENCE);
		clloss_pair_beat(&p, 9, now, CLLOSS_GAP_SILENCE);   /* 7 and 8 lost */
		clloss_pair_beat(&p, 8, now, CLLOSS_GAP_SILENCE);   /* late: counts nothing */
		clloss_win_sum(&p.beats, now, &ok, &bd);
		CHK(ok == 3 && bd == 2, "5, 5 again, 6, 9, then a late 8: 3 heard, 2 lost (%lu/%lu)",
			ok, bd);
		clloss_pair_beat(&p, 9 + CLLOSS_GAP_SILENCE + 5, now, CLLOSS_GAP_SILENCE);
		clloss_win_sum(&p.beats, now, &ok, &bd);
		CHK(ok == 4 && bd == 2, "a gap over CLLOSS_GAP_SILENCE is silence (S536), not loss");
		clloss_pair_beat(&p, 1, now, CLLOSS_GAP_SILENCE);   /* it restarted */
		clloss_pair_beat(&p, 2, now, CLLOSS_GAP_SILENCE);
		clloss_win_sum(&p.beats, now, &ok, &bd);
		CHK(ok == 6 && bd == 2 && p.last_seq == 2,
			"a number far below the last: a restart, counted from there with no loss");
		/* the suspect mark's interval: more beats missing than peer_suspect_ms spans is the
		 * silence it acted on, not loss */
		CHK(SIL == 2 && clloss_silence_gap(3000) == 3 &&
		    clloss_silence_gap(0) == CLLOSS_GAP_SILENCE && clloss_silence_gap(500) == 1 &&
		    clloss_silence_gap(60000) == CLLOSS_GAP_SILENCE,
			"the silence gap: 2 beats at peer_suspect_ms 2500, 3 at 3000, CLLOSS_GAP_SILENCE "
			"with the mark off, never under 1 nor over CLLOSS_GAP_SILENCE");
		clloss_pair_beat(&p, 5, now, SIL);      /* 3 and 4 lost: counted */
		clloss_pair_beat(&p, 12, now, SIL);     /* 6..11 - a 6 s cut: silence */
		clloss_win_sum(&p.beats, now, &ok, &bd);
		CHK(ok == 8 && bd == 4,
			"at peer_suspect_ms 2500: 2 beats missing are loss, 6 (a cut) are silence (%lu/%lu)",
			ok, bd);
		clloss_pair_answer(&p, 1, now);
		clloss_pair_answer(&p, 0, now);
		clloss_win_sum(&p.answers, now, &ok, &bd);
		CHK(ok == 1 && bd == 1, "an answer in time and one left at its deadline");
	}

	printf("--- C: entering and leaving DEGRADED\n");
	{
		struct clloss_pair p;
		uint32_t seq = 0;
		long long now = T0;
		int s;

		clloss_pair_reset(&p);
		s = run_until(&p, &seq, &now, 60, lose_3_of_10, 1);
		CHK(s > 0 && s <= 30, "3 of 10 beats lost: DEGRADED within the window (after %d s)", s);
		CHK(p.beats_pct >= 25 && p.beats_pct <= 35 && p.since_ms,
			"its beat share is the loss (%d%%), since set", p.beats_pct);
		CHK(clloss_pair_report(&p) == p.beats_pct, "the figure a beat reports: the worse share");
		/* the loss stops: it leaves once the whole 30 s are under 2%, not before */
		{
			long long stop = now;

			s = run_until(&p, &seq, &now, 120, lose_none, -1);
			CHK(s >= 28 && s <= 32,
				"the loss stopped: it leaves %d s later (the window under 2%%), not at once",
				s);
			CHK(!p.degraded && !p.since_ms && now - stop >= CLLOSS_HOLD_MS - 2000,
				"and is healthy again");
		}
		clloss_pair_reset(&p);
		seq = 0;
		s = run_until(&p, &seq, &now, 60, lose_7_of_10, 1);
		CHK(s > 0 && s <= 30, "7 of 10 beats lost: DEGRADED too (after %d s)", s);
		/* a clean link cut for 6 s and back (a partition healed): silence, not a lossy link -
		 * counted as loss it held the pair DEGRADED 30 s after the heal */
		clloss_pair_reset(&p);
		seq = 0;
		s = run_until(&p, &seq, &now, 90, lose_cut, 1);
		CHK(s < 0 && !p.degraded, "a 6 s cut in a clean link: never DEGRADED (entered after %d s)",
			s);
		/* but a run that long is not always a cut: a heavy loss drops runs too, and a link that
		 * falls silent again within the window is losing them */
		clloss_pair_reset(&p);
		seq = 0;
		s = run_until(&p, &seq, &now, 90, lose_cut2, 1);
		CHK(s > 0, "two 6 s cuts 12 s apart: DEGRADED (after %d s) - a second silence in the "
			"window is loss", s);
		clloss_pair_reset(&p);
		seq = 0;
		s = run_until(&p, &seq, &now, 60, lose_shim_70, 1);
		CHK(s > 0 && s <= 30, "70%% dropped evenly by netcutshim, the beats losing 7 in a row: "
			"DEGRADED within the window (after %d s)", s);
		CHK(p.beats_pct >= 60, "its beat share counts the runs (%d%%)", p.beats_pct);
		{
			int worst = 0, never = 0;
			uint32_t seed;

			for (seed = 1; seed <= 20; seed++) {
				rng = seed;
				clloss_pair_reset(&p);
				seq = 0;
				s = run_until(&p, &seq, &now, 60, lose_rand_70, 1);
				if (s < 0)
					never = 1;
				else if (s > worst)
					worst = s;
			}
			CHK(!never && worst <= 35, "70%% lost at random, 20 seeds: each DEGRADED within the "
				"window and a few beats (the slowest after %d s)", never ? -1 : worst);
		}
		clloss_pair_reset(&p);
		seq = 0;
		s = run_until(&p, &seq, &now, 300, lose_1_of_50, 1);
		CHK(s < 0, "1 in 50 lost (2%%): never DEGRADED in 5 minutes");
		/* a flapping link stays DEGRADED - no flip every few seconds */
		clloss_pair_reset(&p);
		seq = 0;
		s = run_until(&p, &seq, &now, 60, lose_flap, 1);
		CHK(s > 0, "a link lossy 4 s in 10: DEGRADED (after %d s)", s);
		s = run_until(&p, &seq, &now, 180, lose_flap, -1);
		CHK(s < 0, "and it stays DEGRADED while it flaps (3 minutes, no leave)");
		/* the answers alone */
		clloss_pair_reset(&p);
		{
			int i, r = 0;

			for (i = 0; i < 20 && r <= 0; i++) {
				clloss_pair_answer(&p, i % 5 != 0, now);
				r = clloss_pair_tick(&p, now, 10, 2);
			}
			CHK(r > 0 && p.answers_pct >= 10 && p.beats_pct == -1,
				"1 answer in 5 lost, no beats measured: DEGRADED on its answers (%d%%)",
				p.answers_pct);
		}
		/* the hysteresis' floor: entered, the loss gone at once - still 30 s at least */
		clloss_pair_reset(&p);
		p.degraded = 1;
		p.since_ms = now;
		CHK(clloss_pair_tick(&p, now + 10000, 10, 2) == 0 && p.degraded,
			"an empty window 10 s after entering: it holds CLLOSS_HOLD_MS");
		CHK(clloss_pair_tick(&p, now + CLLOSS_HOLD_MS, 10, 2) == -1,
			"and leaves at CLLOSS_HOLD_MS");
	}

	printf("--- D: the list a beat carries\n");
	{
		struct clloss_ent all[200], out[CLLOSS_LIST_MAX];
		int seen[200], i, r, n, rounds, ok = 1;

		for (i = 0; i < 3; i++) {
			all[i].node = (uint16_t)(10 + i);
			all[i].pct = (uint8_t)(20 + i * 10);
		}
		n = clloss_list_pick(all, 3, 0, 64, out);
		CHK(n == 3 && out[0].node == 12 && out[0].pct == 40 && out[2].node == 10,
			"three entries: all of them, worst first");
		CHK(clloss_list_pick(all, 0, 0, 64, out) == 0, "a healthy node: an empty list (0 bytes)");
		for (i = 0; i < 200; i++) {
			all[i].node = (uint16_t)(i + 1);
			all[i].pct = (uint8_t)(1 + i % 100);
		}
		n = clloss_list_pick(all, 200, 0, 500, out);
		CHK(n == CLLOSS_LIST_MAX, "200 lossy links: 64 entries at most (%d)", n);
		CHK(out[0].pct == 100 && out[63].pct >= out[0].pct - 40,
			"round 0 carries the worst (%d%% first)", out[0].pct);
		memset(seen, 0, sizeof seen);
		rounds = (200 + 63) / 64;
		for (r = 0; r < rounds; r++) {
			n = clloss_list_pick(all, 200, (unsigned)r, 64, out);
			for (i = 0; i < n; i++)
				seen[out[i].node - 1]++;
		}
		for (i = 0; i < 200; i++)
			ok &= seen[i] >= 1;
		CHK(ok, "every one of 200 rides once in ceil(200/64) = %d beats", rounds);
		CHK(clloss_list_pick(all, 200, 0, 10, out) == 10,
			"a smaller room (max_datagram): that many");
	}

	printf("--- E: the reports and their expiry\n");
	{
		struct clloss_ent e[64];
		long long now = T0;
		int i;

		clloss_mx_init(&MX);
		e[0].node = 3; e[0].pct = 30;
		e[1].node = 4; e[1].pct = 12;
		clloss_mx_report(&MX, 1, 2, e, 2, now, 1000);
		CHK(MX.cnt[3] == 1 && MX.cnt[4] == 1 && clloss_mx_get(&MX, 1, 3) == 30 &&
			MX.entries == 2, "node 1 reports 3 and 4: one counter per target");
		clloss_mx_report(&MX, 1, 1, e, 1, now + 1000, 1000);
		CHK(MX.cnt[3] == 1 && MX.cnt[4] == 0 && MX.entries == 1,
			"its next whole list names 3 only: 4 drops at once");
		clloss_mx_expire(&MX, now + 1000 + 3000);
		CHK(MX.cnt[3] == 1, "3 missed beats (3 s): still held (half a beat of jitter)");
		clloss_mx_expire(&MX, now + 1000 + 3500);
		CHK(MX.cnt[3] == 0 && MX.entries == 0, "past 3 missed refreshes: expired, no stale lossy");
		/* a rotating list: each entry refreshes once a rotation, so 3 rotations hold it */
		for (i = 0; i < 64; i++) {
			e[i].node = (uint16_t)(100 + i);
			e[i].pct = 50;
		}
		clloss_mx_report(&MX, 2, 128, e, 64, now, 1000);
		clloss_mx_expire(&MX, now + 5000);
		CHK(MX.cnt[100] == 1, "128 entries in rotations of 64: one held past 3 beats");
		clloss_mx_expire(&MX, now + 6500);
		CHK(MX.cnt[100] == 0, "and gone after 3 rotations (6 beats)");
		e[0].node = 2; e[0].pct = 9;      /* itself */
		e[1].node = 0; e[1].pct = 9;
		clloss_mx_report(&MX, 2, 2, e, 2, now, 1000);
		CHK(MX.entries == 0, "a report on itself or on node 0 is not kept");
		clloss_mx_fini(&MX);
	}

	printf("--- F: the verdict\n");
	{
		struct clloss_verdict *v = calloc(1, sizeof *v);
		int four[] = { 1, 2, 3, 4 }, two[] = { 1, 2 }, three[] = { 1, 2, 3 };
		long long now = T0;

		/* C (3) loses at its end: 1, 2, 4 see it lossy, it sees all three */
		clloss_mx_init(&MX);
		rep(1, now, 1, 3);
		rep(2, now, 1, 3);
		rep(4, now, 1, 3);
		rep(3, now, 3, 1, 2, 4);
		clloss_verdict(&MX, four, 4, v);
		CHK((v->flag[3] & CLLOSS_V_DEG) && v->ndeg == 1 && !v->network && v->npath == 0 &&
			!(v->flag[1] & CLLOSS_V_DEG) && v->by[3] == 3,
			"node 3's NIC: node 3 DEGRADED, nobody else, no path alert (ndeg %d, paths %d)",
			v->ndeg, v->npath);
		clloss_mx_fini(&MX);
		/* one path, 1<->3 only */
		rep(1, now, 1, 3);
		rep(3, now, 1, 1);
		clloss_verdict(&MX, four, 4, v);
		CHK(v->ndeg == 0 && !v->network && v->npath == 1 && v->path[0].a == 1 &&
			v->path[0].b == 3, "only 1<->3 lossy: no node degraded, one path named 1<->3");
		clloss_mx_fini(&MX);
		/* everyone lossy to everyone */
		rep(1, now, 3, 2, 3, 4);
		rep(2, now, 3, 1, 3, 4);
		rep(3, now, 3, 1, 2, 4);
		rep(4, now, 3, 1, 2, 3);
		clloss_verdict(&MX, four, 4, v);
		CHK(v->network && v->ndeg == 0 && v->npath == 0 && !(v->flag[1] & CLLOSS_V_DEG),
			"everyone lossy: the network - no node degraded");
		clloss_mx_fini(&MX);
		/* the observer that sees everyone lossy while the others see each other clean */
		rep(2, now, 3, 1, 3, 4);
		clloss_verdict(&MX, four, 4, v);
		CHK((v->flag[2] & CLLOSS_V_DEG) && v->ndeg == 1 && !(v->flag[1] & CLLOSS_V_DEG) &&
			!(v->flag[3] & CLLOSS_V_DEG) && v->npath == 0,
			"node 2 sees everyone lossy, the others see each other clean: node 2 is the "
			"degraded one");
		clloss_mx_fini(&MX);
		/* a minority of observers: no verdict */
		rep(1, now, 1, 3);
		clloss_verdict(&MX, four, 4, v);
		CHK(v->ndeg == 0 && (v->flag[3] & CLLOSS_V_SEEN) && v->npath == 1,
			"one observer of three: no verdict, the path named, 3 seen lossy (never a target)");
		rep(2, now, 1, 3);
		clloss_verdict(&MX, four, 4, v);
		CHK((v->flag[3] & CLLOSS_V_DEG) && v->ndeg == 1,
			"two of the three others: a majority - node 3 DEGRADED");
		clloss_mx_fini(&MX);
		/* two nodes: no majority, alerts only */
		rep(1, now, 1, 2);
		rep(2, now, 1, 1);
		clloss_verdict(&MX, two, 2, v);
		CHK(v->ndeg == 0 && !v->network && v->npath == 1,
			"a two-node fleet: no verdict, the lossy pair named");
		clloss_mx_fini(&MX);
		/* three nodes, one bad */
		rep(1, now, 1, 3);
		rep(2, now, 1, 3);
		rep(3, now, 2, 1, 2);
		clloss_verdict(&MX, three, 3, v);
		CHK((v->flag[3] & CLLOSS_V_DEG) && v->ndeg == 1 && !v->network,
			"three nodes, node 3's end: node 3 DEGRADED");
		/* a non-member's report counts for nothing */
		clloss_mx_fini(&MX);
		rep(9, now, 1, 3);
		rep(1, now, 1, 3);
		clloss_verdict(&MX, three, 3, v);
		CHK(v->ndeg == 0, "a report from a node not in the fleet does not make a majority");
		clloss_mx_fini(&MX);
		free(v);
	}

	printf("--- G: the roles\n");
	{
		long long now = T0;
		struct clloss_cand c[3] = {
			{ .node = 2, .ok = 1 }, { .node = 3, .ok = 1 }, { .node = 4, .ok = 1 },
		};

		CHK(!clloss_handover_due(1, 0, 0, now, 0, now + 59000),
			"a degraded master: no handover before the verdict held 60 s");
		CHK(clloss_handover_due(1, 0, 0, now, 0, now + 60000), "at 60 s: due");
		CHK(!clloss_handover_due(1, 1, 0, now, 0, now + 60000),
			"the network lossy (a majority degraded): no role moves");
		CHK(!clloss_handover_due(1, 0, 1, now, 0, now + 60000),
			"a handover already under way: not another");
		CHK(!clloss_handover_due(1, 0, 0, now, now + 10000, now + 70000) &&
			!clloss_handover_due(1, 0, 0, now, now + 10000, now + 10000 + 299000),
			"one handover in 5 minutes at most");
		CHK(clloss_handover_due(1, 0, 0, now, now + 10000, now + 10000 + 300000),
			"and the next one 5 minutes after");
		CHK(!clloss_handover_due(0, 0, 0, now, 0, now + 600000), "a healthy master stays");
		CHK(clloss_handover_pick(c, 3, 3) == 3, "the backup when it is healthy");
		c[1].flag = CLLOSS_V_DEG;
		CHK(clloss_handover_pick(c, 3, 3) == 2,
			"master and backup degraded: a healthy third (the lowest id)");
		c[0].flag = CLLOSS_V_SEEN;
		CHK(clloss_handover_pick(c, 3, 3) == 4,
			"never to a node a healthy observer reports lossy");
		c[2].ok = 0;
		CHK(clloss_handover_pick(c, 3, 3) == 0, "nobody healthy and READY: no handover");
		c[0].by = 2; c[1].by = 1; c[2].by = 0;
		CHK(clloss_least_lossy(c, 3) == 3,
			"no healthy standby: the least lossy READY one is kept (node 3, 1 report)");
	}

	printf("cllosstest: %d checks, %d failed\n", checks, bad);
	return bad ? 1 : 0;
}

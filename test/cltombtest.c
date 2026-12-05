/* cltombtest.c - the tombstone plane (cltomb.c) over real clretain, ackstate and clpeers: frozen
 * marks, the bootstrap floors, a gap request's answer (floor, rebuild, re-sends), the origin's floor,
 * the rebuild frame and its retries, and the back-from-silence check. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "fnv1a.h"
#include "cluster.h"
#include "ackstate.h"
#include "clcodec.h"
#include "clfwd.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clres.h"
#include "clretain.h"
#include "clstate.h"
#include "cltomb.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: clstate.h's accessors and counters, recovery, the sends -------------- */
static struct clpeers PT;
static long long now = 1000000;
static unsigned char self_id[16] = { 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
static int no_acks, gap_no_copies, resync_floor, resync_cleared;
static long recovered;
static unsigned long long n_floors, n_asked, n_floored, n_resent, n_served, n_tail, n_rebuild;

struct clpeers *cl_peers(void) { return &PT; }
long long cl_now_ms(void) { return now; }
int cl_enabled(void) { return 1; }
int cl_node_id(void) { return 1; }
const unsigned char *cl_self_ident(void) { return self_id; }
static struct clres RS;
const struct clres *cl_reserved(void) { return &RS; }
long long cl_reserve_ms(void) { return 60000; }
long long cl_witness_grace_ms(void) { return 5000; }
long long cl_acks_stuck_ms(void) { return 30000; }
int cl_self_no_acks(void) { return no_acks; }
int cl_self_gap_no_copies(void) { return gap_no_copies; }
int cl_resync_floor(void) { return resync_floor; }
void cl_resync_floor_clear(void) { resync_cleared++; resync_floor = 0; }
void cl_st_acks_floors(void) { n_floors++; }
unsigned long long cl_st_acks_floors_read(void) { return n_floors; }
static unsigned long long n_forgot;
void cl_st_tomb_forgotten(unsigned long long n) { n_forgot += n; }
void cl_st_gap_asked(void) { n_asked++; }
void cl_st_gap_tail(void) { n_tail++; }
void cl_st_gap_resent(void) { n_resent++; }
void cl_st_gap_floored(void) { n_floored++; }
void cl_st_gap_served(void) { n_served++; }
void cl_st_rebuild_sent(void) { n_rebuild++; }
static struct pc_ack_hole over_h;
static int n_over;
void gap_floor_over(const struct pc_ack_hole *h, long long death) { (void)death; over_h = *h; n_over++; }
int pc_cluster_acks_gate(int *lack, int max, int *nlack) { (void)lack; (void)max; if (nlack) *nlack = 0; return 1; }
int pc_cluster_eager(void) { return 0; }
unsigned int pc_cluster_incarnation(void) { return 7; }
long pc_recovered_records(void) { return recovered; }
unsigned long long pc_recovered_snapshot_wall(void) { return 0; }
int compat_log_level = L_NOTICE;

void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)level; (void)tag; (void)fmt;
}

/* every frame sealed: its type, the rebuild's, gap request's or floor's fields, a tombstone's seq */
static struct sent { pc_addr to; int type, kind; uint32_t age; uint64_t oid, floor, seq;
	uint32_t incarn; size_t n; } sent[64];
static int n_sent;

int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	struct sent *s = &sent[n_sent < 64 ? n_sent++ : 63];
	struct pc_rcur c;

	memset(s, 0, sizeof *s);
	s->to = *to;
	s->n = n;
	s->type = n ? pt[0] : -1;
	pc_rcur_init(&c, pt, n);
	(void)pc_ru8(&c);
	if (s->type == M_REBUILD) {
		s->kind = pc_ru8(&c);
		s->age = pc_ru32(&c);
	} else if (s->type == M_GAP_REQ) {   /* oid, incarn, lo in floor, hi in seq */
		s->oid = pc_ru64(&c);
		s->incarn = pc_ru32(&c);
		s->floor = pc_ru64(&c);
		s->seq = pc_ru64(&c);
	} else if (s->type == M_GAP_FLOOR) {
		s->oid = pc_ru64(&c);
		s->incarn = pc_ru32(&c);
		s->floor = pc_ru64(&c);
	} else if (s->type == M_TOMBSTONE) {
		struct clfwd_key k;
		struct clfwd_tomb_num num;
		uint64_t ver;
		unsigned int fl;

		memset(&num, 0, sizeof num);
		if (clfwd_tomb_parse_n(pt, n, &k, &ver, &fl, &num))
			s->seq = num.seq;
		s->oid = num.oid;
		s->incarn = num.incarn;
	}
	return 0;
}

static int count(int type)
{
	int i, k = 0;

	for (i = 0; i < n_sent; i++)
		k += sent[i].type == type;
	return k;
}

/* the tombstones re-sent, their seqs ascending in a bit set over 1..63 */
static uint64_t seqs(void)
{
	uint64_t b = 0;
	int i;

	for (i = 0; i < n_sent; i++)
		if (sent[i].type == M_TOMBSTONE && sent[i].seq < 64)
			b |= 1ull << sent[i].seq;
	return b;
}

static struct sent *first(int type)
{
	int i;

	for (i = 0; i < n_sent; i++)
		if (sent[i].type == type)
			return &sent[i];
	return NULL;
}

static struct peer *add_peer(int last, int acks, unsigned int incarn)
{
	struct peer *p = &PT.peers[PT.n_peers++];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)last), 6480);
	p->node = last;
	p->last_seen_ms = now;
	p->has_ident = 1;
	memset(p->ident, last, sizeof p->ident);
	p->incarn = incarn;
	p->acks = (unsigned char)acks;
	return p;
}

static size_t gap_req(unsigned char *m, uint64_t oid, uint32_t incarn, uint64_t lo, uint64_t hi)
{
	struct pc_wcur c;

	pc_wcur_init(&c, m, M_GAP_REQ_LEN);
	pc_w8(&c, M_GAP_REQ);
	pc_w64(&c, oid);
	pc_w32(&c, incarn);
	pc_w64(&c, lo);
	pc_w64(&c, hi);
	return M_GAP_REQ_LEN;
}

static size_t gap_floor(unsigned char *m, uint64_t oid, uint32_t incarn, uint64_t floor)
{
	struct pc_wcur c;

	pc_wcur_init(&c, m, M_GAP_FLOOR_LEN);
	pc_w8(&c, M_GAP_FLOOR);
	pc_w64(&c, oid);
	pc_w32(&c, incarn);
	pc_w64(&c, floor);
	return M_GAP_FLOOR_LEN;
}

static void note_own(uint64_t oid, uint64_t seq)
{
	char key[16];

	snprintf(key, sizeof key, "k%llu", (unsigned long long)seq);
	clretain_note_n("c", 1, key, strlen(key), 100 + seq, 1000, oid, 7, seq);
}

int main(void)
{
	uint64_t own = fnv1a64(self_id, 16), m11, m12, oth = 0xABCDEF;
	unsigned char m[64];
	struct peer *p11, *p12, *p13, *pz;
	struct pc_tomb_alert ta;
	pc_addr stranger;
	int i, ids[2];
	unsigned int k;

	clretain_init(100, 640);
	if (pc_ack_init(0)) {
		printf("  FAIL pc_ack_init\n");
		return 1;
	}
	p11 = add_peer(11, 1, 3);
	p12 = add_peer(12, 1, 3);
	p13 = add_peer(13, 0, 3);
	m11 = fnv1a64(p11->ident, 16);
	m12 = fnv1a64(p12->ident, 16);
	pc_addr_from_v4(&stranger, htonl(0x0a000063u), 6480);

	/* ---- A: freeze_mark - the first mark of a space holds; 64 spaces at most */
	CHK(freeze_mark(0x10, 1, 50) == 50 && freeze_mark(0x10, 1, 90) == 50,
		"A: a space's first mark (50) is frozen: asked again with 90, still 50");
	CHK(freeze_mark(0x10, 2, 70) == 70, "A: another incarnation of the origin is another space (70)");
	for (k = 0; k < 62; k++)
		(void)freeze_mark(0x100 + k, 1, k + 1);
	CHK(freeze_mark(0x100, 1, 999) == 1 && freeze_mark(0x9999, 1, 5) == 5 &&
		freeze_mark(0x9999, 1, 6) == 6, "A: 64 spaces held; the 65th is not frozen (5, then 6)");

	/* ---- B: rebuild_send - [M_REBUILD][kind][age LE32], the age clamped; only an ask counts */
	n_sent = 0;
	rebuild_send(&p11->addr, M_REBUILD_ASK, 12345);
	rebuild_send(&p11->addr, M_REBUILD_ASK, 0x1ffffffffLL);
	rebuild_send(&p11->addr, M_REBUILD_TAKEN, 0);
	CHK(n_sent == 3 && sent[0].n == M_REBUILD_LEN && sent[0].kind == M_REBUILD_ASK && sent[0].age == 12345,
		"B: an ask 12345 ms back: %d bytes, kind ASK, age 12345", M_REBUILD_LEN);
	CHK(sent[1].age == 0xffffffffu, "B: an age past 32 bits is clamped to 0xffffffff");
	CHK(sent[2].kind == M_REBUILD_TAKEN && n_rebuild == 2, "B: TAKEN is sent but not counted (asks %llu)", n_rebuild);

	/* ---- C: acks_boot_floors - each space at the lowest mark every candidate announced */
	pc_ack_fleet_member(m11, 3);
	pc_ack_fleet_member(m12, 3);
	pc_ack_fleet_report(m11, 0xA1, 1, 40, now);
	pc_ack_fleet_report(m12, 0xA1, 1, 30, now);
	pc_ack_fleet_report(m11, 0xA2, 1, 20, now);
	recovered = 5;
	ids[0] = 11; ids[1] = 12;
	resync_cleared = 0;
	acks_boot_floors(ids, 2);
	CHK(n_floors == 0 && pc_ack_floor(0xA1, 1, 1) == CLACK_NEW && resync_cleared == 1,
		"C: a node that replayed records (not back empty, no resync) floors nothing; the pick clears the flag all the same");
	ids[1] = 13;
	resync_floor = 1;
	resync_cleared = 0;
	acks_boot_floors(ids, 2);
	CHK(n_floors == 0 && resync_floor == 0 && resync_cleared == 1,
		"C: a resync's candidate announcing no marks (13): nothing floored, and the flag does not outlive the pick");
	recovered = 0;
	ids[1] = 12;
	resync_cleared = 0;
	acks_boot_floors(ids, 2);
	CHK(n_floors == 1 && pc_ack_floor(0xA1, 1, 30) == CLACK_DUP && pc_ack_floor(0xA1, 1, 31) == CLACK_NEW,
		"C: back empty: 0xA1 floored at 30 (the lower of 40 and 30) - %llu floor", n_floors);
	CHK(pc_ack_floor(0xA2, 1, 1) == CLACK_NEW && resync_cleared == 1,
		"C: 0xA2, which only one candidate announced, is not floored; the resync flag cleared once");
	recovered = 5;
	resync_floor = 1;
	pc_ack_fleet_report(m11, 0xA3, 1, 9, now);
	pc_ack_fleet_report(m12, 0xA3, 1, 8, now);
	acks_boot_floors(ids, 2);
	CHK(pc_ack_floor(0xA3, 1, 8) == CLACK_DUP && resync_floor == 0,
		"C: a resync floors as a back-empty node does (0xA3 at 8), and the flag clears");

	/* ---- D: handle_gap_req - validation */
	note_own(own, 5); note_own(own, 6); note_own(own, 7); note_own(own, 8);
	n_sent = 0;
	handle_gap_req(m, gap_req(m, own, 7, 5, 8), &stranger);
	handle_gap_req(m, gap_req(m, own, 7, 5, 8) - 1, &p11->addr);
	handle_gap_req(m, gap_req(m, own, 7, 0, 8), &p11->addr);
	handle_gap_req(m, gap_req(m, own, 7, 8, 5), &p11->addr);
	handle_gap_req(m, gap_req(m, own, 7, 1, 4097), &p11->addr);
	CHK(n_sent == 0 && n_served == 0,
		"D: a stranger, a short frame, lo 0, hi below lo, a span of 4096: all ignored");

	/* ---- E: the own space - held from lo: re-sent; below it: a floor first */
	handle_gap_req(m, gap_req(m, own, 7, 5, 8), &p11->addr);
	CHK(n_served == 1 && count(M_GAP_FLOOR) == 0 && count(M_TOMBSTONE) == 4 && seqs() == 0x1e0 &&
		first(M_TOMBSTONE)->oid == own && first(M_TOMBSTONE)->incarn == 7,
		"E: [5,8], all held: served, seqs 5-8 re-sent numbered, no floor");
	n_sent = 0;
	handle_gap_req(m, gap_req(m, own, 7, 2, 6), &p11->addr);
	CHK(count(M_GAP_FLOOR) == 1 && first(M_GAP_FLOOR)->floor == 4 && first(M_GAP_FLOOR)->oid == own &&
		count(M_REBUILD) == 0 && seqs() == 0x60 && n_served == 2,
		"E: [2,6], first held 5: floor at 4, no rebuild (nothing lost), then 5-6 re-sent");
	n_sent = 0;
	handle_gap_req(m, gap_req(m, own, 7, 1, 3), &p11->addr);
	CHK(count(M_GAP_FLOOR) == 1 && first(M_GAP_FLOOR)->floor == 3 && count(M_TOMBSTONE) == 0 && n_served == 2,
		"E: [1,3], nothing held: floor at 3 and nothing served");
	CHK(clretain_forget(own, 7, 6, 1000) == 2, "E: (setup) the marks forget 5 and 6");
	n_sent = 0;
	handle_gap_req(m, gap_req(m, own, 7, 5, 8), &p11->addr);
	{
		struct sent *r = first(M_REBUILD);

		CHK(count(M_GAP_FLOOR) == 1 && first(M_GAP_FLOOR)->floor == 6 && r && r->kind == M_REBUILD_ASK &&
			r->age == M_REBUILD_FLOOR && seqs() == 0x180,
			"E: [5,8] after 5-6 forgot: floor 6, a rebuild asked (age FLOOR), 7-8 re-sent");
	}
	n_sent = 0;
	handle_gap_req(m, gap_req(m, own, 6, 7, 8), &p11->addr);
	CHK(count(M_GAP_FLOOR) == 0 && count(M_TOMBSTONE) == 0 && n_served == 4,
		"E: the own identity at an old incarnation is not the own space: served, nothing held");

	/* ---- F: another origin's space: re-sent, unless this node keeps no copies */
	clretain_note_n("c", 1, "x", 1, 9, 1000, oth, 2, 3);
	n_sent = 0;
	gap_no_copies = 1;
	handle_gap_req(m, gap_req(m, oth, 2, 1, 10), &p11->addr);
	CHK(n_sent == 0 && n_served == 4, "F: another origin's space with gap_no_copies: ignored");
	gap_no_copies = 0;
	handle_gap_req(m, gap_req(m, oth, 2, 1, 10), &p11->addr);
	CHK(n_sent == 1 && seqs() == 0x8 && count(M_GAP_FLOOR) == 0 && n_served == 5,
		"F: ... without it: its seq 3 re-sent, never a floor (only the origin floors)");

	/* ---- G: handle_gap_floor - only the origin of the space, at its incarnation */
	{
		unsigned long long f0 = n_floors;

		handle_gap_floor(m, gap_floor(m, m11, 3, 50), &stranger);
		handle_gap_floor(m, gap_floor(m, m12, 3, 50), &p11->addr);
		handle_gap_floor(m, gap_floor(m, m11, 4, 50), &p11->addr);
		handle_gap_floor(m, gap_floor(m, m11, 3, 50) - 1, &p11->addr);
		no_acks = 1;
		handle_gap_floor(m, gap_floor(m, m11, 3, 50), &p11->addr);
		no_acks = 0;
		CHK(n_floors == f0 && pc_ack_floor(m11, 3, 1) == CLACK_NEW,
			"G: a stranger, another's space, another incarnation, short, acks off: none floors");
		handle_gap_floor(m, gap_floor(m, m11, 3, 50), &p11->addr);
		CHK(n_floors == f0 + 1 && pc_ack_floor(m11, 3, 50) == CLACK_DUP,
			"G: node 11 floors its own space (3) at 50: the mark is there, counted");
		handle_gap_floor(m, gap_floor(m, m11, 3, 40), &p11->addr);
		CHK(n_floors == f0 + 1, "G: a lower floor after is a DUP: not counted");
	}

	/* ---- H: acks_back_check - an ask only when something it missed is gone */
	pz = add_peer(14, 1, 1);
	n_sent = 0;
	pc_ack_fleet_member(fnv1a64(pz->ident, 16), 1);
	pc_ack_fleet_report(fnv1a64(pz->ident, 16), own, 7, 6, now);
	acks_back_check(pz, fnv1a64(pz->ident, 16), now - 60000, now);
	CHK(n_sent == 0 && pz->rb_state == 0, "H: its mark (6) covers what was forgotten (6): no rebuild");
	acks_back_check(p13, m11 ^ 1, now - 60000, now);
	CHK(n_sent == 1 && sent[0].type == M_REBUILD && sent[0].age == 60000 && p13->rb_state == 1 &&
		p13->rb_tries == 1 && p13->rb_from_ms == now - 60000 && p13->rb_sent_ms == now,
		"H: a member with no mark for a space past its forget: rebuild asked (60 s), state 1, 1 try");
	CHK(pc_cluster_tomb_alert(&ta) == 1 && ta.gaps == 1 && strstr(ta.gap_text[0], "node 13 back after 60 s"),
		"H: the alert carries one gap: \"%.40s\"", ta.gap_text[0]);

	/* ---- I: acks_rebuild_tick - every 2 s, up to 5 asks, then given up */
	{
		long long t0 = now;
		int asks = 0;

		n_sent = 0;
		now = t0 + 1999;
		p13->last_seen_ms = now;
		acks_rebuild_tick(now);
		CHK(n_sent == 0, "I: 1999 ms after the ask: not yet");
		for (i = 1; i <= 6; i++) {
			now = t0 + 2000LL * i;
			p13->last_seen_ms = now;
			acks_rebuild_tick(now);
		}
		for (i = 0; i < n_sent; i++)
			asks += sent[i].type == M_REBUILD;
		CHK(asks == 4 && p13->rb_state == 0 && p13->rb_tries == 5 && sent[0].age == 62000,
			"I: four more asks every 2 s (the first 62 s back), then given up at 5 tries (%d)", asks);
		p12->rb_state = 1;
		p12->rb_tries = 1;
		p12->rb_sent_ms = 0;
		p12->last_seen_ms = now - PEER_UP_MS;
		n_sent = 0;
		acks_rebuild_tick(now);
		CHK(n_sent == 0 && p12->rb_tries == 1, "I: a member not live is not asked");
	}

	/* ---- J: this node's own finished run, confirmed here below what the members confirm (T605):
	 * a tail asked of the members, then floored once nobody resends it; the current run and a run
	 * the members confirm no higher than here are not holes */
	{
		long long t0 = now;
		int asked = 0, other = 0;

		CHK(pc_ack_floor(own, 5, 397) == CLACK_NEW && pc_ack_floor(own, 4, 90) == CLACK_NEW,
			"J: (setup) own run 5 confirmed here to 397, own run 4 to 90");
		pc_ack_fleet_report(m11, own, 5, 2186, now);
		pc_ack_fleet_report(m12, own, 5, 2186, now);
		pc_ack_fleet_report(m11, own, 4, 90, now);
		pc_ack_fleet_report(m11, own, 7, 50, now);
		n_over = 0;
		for (i = 0; i <= 40; i++) {
			now = t0 + 1000LL * i;
			for (k = 0; k < (unsigned int)PT.n_peers; k++)
				PT.peers[k].last_seen_ms = now;
			n_sent = 0;
			acks_gap_tick(now);
			for (k = 0; k < (unsigned int)n_sent; k++)
				if (sent[k].type == M_GAP_REQ) {
					if (sent[k].oid == own && sent[k].incarn == 5 && sent[k].floor == 398 &&
					    sent[k].seq == 2186)
						asked++;
					else if (sent[k].oid == own)
						other++;
				}
			if (i == 1)
				CHK(asked >= 1, "J: own run 5 (397 here, 2186 confirmed by 11 and 12): 398..2186 asked of the members after 1 s (%d request(s))", asked);
			if (n_over)
				break;
		}
		CHK(n_over == 1 && over_h.oid == own && over_h.incarn == 5 && over_h.from == 398 && over_h.to == 2186,
			"J: nobody resent it: floored over 398..2186 after %d s (from %llu to %llu)", i,
			(unsigned long long)over_h.from, (unsigned long long)over_h.to);
		CHK(i >= 30, "J: not before the run had been asked for 30 s (%d s)", i);
		{
			uint64_t ap = 0, hi = 0;

			CHK(pc_ack_known(own, 4, &ap, &hi) && ap == 90,
				"J: own run 4, which the members confirm no higher (90), is left as it is");
		}
		CHK(n_over == 1 && other == 0,
			"J: neither the current run 7 (a member announcing 50 of it) nor run 4 is asked for or floored");
	}

	/* ---- K: acks_forget_tick - a member silent on a run that is over holds none of its deletes
	 * here once it is live, READY, past its catch-up and has sent its marks round twice: the
	 * origin of its own old run (T606), and a member that dropped another origin's run (or never
	 * had it) all the same; before that, its silence is still read as confirming none */
	{
		uint64_t oth3 = 0x5151;
		unsigned long long f0;
		char key[16];

		for (k = 0; k < (unsigned int)PT.n_peers; k++)
			PT.peers[k].last_seen_ms = now;
		acks_forget_tick(1001);            /* the spaces of A-J settle first */
		CHK(pc_ack_floor(m12, 2, 20) == CLACK_NEW && pc_ack_floor(oth3, 1, 10) == CLACK_NEW,
			"K: (setup) node 12's finished run 2 held here whole to 20, origin 0x5151's run to 10");
		for (k = 1; k <= 20; k++) {
			snprintf(key, sizeof key, "o%u", k);
			clretain_note_n("c", 1, key, strlen(key), 200 + k, 1000, m12, 2, k);
		}
		for (k = 1; k <= 10; k++) {
			snprintf(key, sizeof key, "q%u", k);
			clretain_note_n("c", 1, key, strlen(key), 300 + k, 1000, oth3, 1, k);
		}
		/* every other member confirms both runs whole; node 12 reports nothing of its own run 2,
		 * nor of 0x5151's - of which it is not the origin */
		pc_ack_fleet_member(fnv1a64(p13->ident, 16), 3);
		pc_ack_fleet_report(m11, m12, 2, 20, now);
		pc_ack_fleet_report(m11, oth3, 1, 10, now);
		pc_ack_fleet_report(fnv1a64(p13->ident, 16), m12, 2, 20, now);
		pc_ack_fleet_report(fnv1a64(p13->ident, 16), oth3, 1, 10, now);
		pc_ack_fleet_report(fnv1a64(pz->ident, 16), m12, 2, 20, now);
		pc_ack_fleet_report(fnv1a64(pz->ident, 16), oth3, 1, 10, now);
		p12->last_seen_ms = now;
		p12->nstate = PC_NST_READY;
		p12->boot_ms = now - 10000;        /* up 10 s */
		f0 = n_forgot;
		acks_forget_tick(1001);
		CHK(n_forgot == f0,
			"K: node 12 up 10 s and silent on both runs: kept for it");
		p12->boot_ms = now - 120000;       /* up 2 min, but no keepalive of its marks counted */
		acks_forget_tick(1001);
		CHK(n_forgot == f0,
			"K: node 12 up 2 min, its marks not yet sent round twice: kept for it");
		for (k = 0; k < 4; k++)            /* 3 spaces in slices of 10: one beat a round */
			pc_ack_fleet_beat(m12, 3);
		p12->reconciling = 1;
		acks_forget_tick(1001);
		CHK(n_forgot == f0,
			"K: node 12 round twice but still reconciling (its catch-up reads them): kept for it");
		p12->reconciling = 0;
		p12->nstate = 1;
		acks_forget_tick(1001);
		CHK(n_forgot == f0, "K: node 12 not READY: kept for it");
		p12->nstate = PC_NST_READY;
		acks_forget_tick(1001);
		CHK(n_forgot - f0 == 30,
			"K: node 12 settled and silent: its own run 2's 20 and 0x5151's 10 forgotten here (%llu)",
			n_forgot - f0);
		CHK(clretain_forget(oth3, 1, 10, 1001) == 0, "K: nothing of 0x5151's run kept any more");
		pc_ack_fleet_member(m12, 4);       /* a new incarnation counts its rounds afresh */
		CHK(!pc_ack_fleet_rotated(m12, 10), "K: node 12 restarted: not round yet");
		pc_ack_fleet_member(m12, 3);
		for (k = 0; k < 4; k++)
			pc_ack_fleet_beat(m12, 3);
	}

	/* ---- L: space_drop_ok - a finished run held here whole but below the fleet's mark is not
	 * dropped (staging .246: run 3767910244 dropped at 397 of 2186, the others then held 2186 for
	 * its last report for good); floored to the fleet's mark, it is */
	{
		uint64_t oth4 = 0x6161, ap = 0, hi = 0, s;

		for (s = 1; s <= 397; s++)
			pc_ack_applied(oth4, 1, s, 0);
		pc_ack_fleet_report(m11, oth4, 1, 2186, now);
		pc_ack_fleet_report(fnv1a64(p13->ident, 16), oth4, 1, 2186, now);
		pc_ack_fleet_report(fnv1a64(pz->ident, 16), oth4, 1, 2186, now);
		acks_forget_tick(1010);
		now += 200000;                     /* past retain_s (100 s) */
		for (k = 0; k < (unsigned int)PT.n_peers; k++)
			PT.peers[k].last_seen_ms = now;
		acks_forget_tick(1020);
		CHK(pc_ack_known(oth4, 1, &ap, &hi) && ap == 397,
			"L: held whole at 397 while the members confirm 2186: not dropped (applied %llu)",
			(unsigned long long)ap);
		CHK(pc_ack_floor(oth4, 1, 2186) == CLACK_NEW, "L: floored to 2186");
		acks_forget_tick(1030);            /* its mark moved: the time rule starts again */
		now += 200000;
		for (k = 0; k < (unsigned int)PT.n_peers; k++)
			PT.peers[k].last_seen_ms = now;
		acks_forget_tick(1040);
		CHK(!pc_ack_known(oth4, 1, &ap, &hi), "L: at the fleet's mark and stood retain_s: dropped");
	}

	printf("cltombtest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

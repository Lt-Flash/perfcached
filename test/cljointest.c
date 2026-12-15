/* cljointest.c - joining (cljoin.c) on the real clpeers, clres and clmemb codec: the id the master
 * hands out, its answer to a join request (assign, reject, wait) on crafted frames, the member
 * limit, the joiner's side of a wait and an ASSIGN, and the state a new member takes. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include <sodium.h>
#include "compat/dprint.h"
#include "cluster.h"
#include "cladmit.h"
#include "clboot.h"
#include "clcid.h"
#include "clepoch.h"
#include "clfound.h"
#include "clmemb.h"
#include "clmesh.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clrefuse.h"
#include "clres.h"
#include "clsend.h"
#include "clwire.h"
#include "logrl.h"
#include "clstate.h"
#include "clalive.h"
#include "cldigest.h"
#include "clforeign.h"
#include "clident.h"
#include "clpeerg.h"
#include "clmaster.h"
#include "cljoin.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

void pc_cluster_set_max_members(int n);

/* ---- the stubs: the clock, the gates join_req passes, the replies captured ---- */
struct cl_state cl_C;
struct clres reserved;
const unsigned char pd_noident[16];
__thread const unsigned char *rx_hdr;
int cl_unicast, self_test_reconcile;
int compat_log_level = L_NOTICE;

static long long now = 900000000;
static int epoch_good = 1, differs, held_by_admit, elsewhere, forgets, refuse_notes;
static int assigned_id, member_lists, electings, found_notes, found_waits, joinreqs, alives;
static int node_st, bootstrap, boot_arms, connects, assign_parts, adopts, beats, meshes;
static int rand_calls;
static unsigned char sent[64];
static size_t sent_n;

long long cl_now_ms(void) { return now; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
int addr_eq(const pc_addr *a, const pc_addr *b) { return !memcmp(a, b, sizeof *a); }
int epoch_ok(int theirs, const pc_addr *from, const char *what) { (void)theirs; (void)from; (void)what; return epoch_good; }
int digest_differs(int have2, uint64_t theirs2, uint64_t theirs, uint64_t *ours)
{
	(void)have2; (void)theirs2; (void)theirs;
	*ours = 1;
	return differs;
}
void shout_mismatch(const pc_addr *from, int their_mode, int their_eager, uint64_t theirs,
		uint64_t ours, int their_wal)
{
	(void)from; (void)their_mode; (void)their_eager; (void)theirs; (void)ours; (void)their_wal;
}
void clrefuse_note(const pc_addr *from, int master, uint64_t theirs, uint64_t ours, long long t)
{
	(void)from; (void)master; (void)theirs; (void)ours; (void)t;
	refuse_notes++;
}
void peer_forget(const pc_addr *from) { (void)from; forgets++; }
int cladmit_hold(const unsigned char *pt, size_t n, const pc_addr *from, uint64_t tok)
{
	(void)pt; (void)n; (void)from; (void)tok;
	return held_by_admit;
}
int ident_elsewhere(const unsigned char *ident, unsigned int incarn, const pc_addr *from)
{
	(void)ident; (void)incarn; (void)from;
	return elsewhere;
}
int pc_logrl_ok(int reason, const pc_addr *src) { (void)reason; (void)src; return 0; }
void ident_hex(const unsigned char *id, char *out) { (void)id; out[0] = 0; }
struct peer *peer_upsert(const pc_addr *addr)
{
	int created;

	return clpeers_upsert(&C.pt, addr, now, &created);
}
void peer_publish(struct peer *p, int node, unsigned int free_mb, unsigned int total_mb,
		unsigned int live_kb, const unsigned char *ident, unsigned int incarn,
		unsigned int entries, int start)
{
	(void)free_mb; (void)total_mb; (void)live_kb; (void)ident; (void)incarn; (void)entries;
	(void)start;
	p->node = node;
	p->last_seen_ms = now;
}
void send_member_list(unsigned char type, const pc_addr *to, uint64_t tok, int your_id)
{
	(void)to; (void)tok;
	if (type == M_ASSIGN)
		assigned_id = your_id;
	member_lists++;
}
int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	(void)to;
	memcpy(sent, pt, n < sizeof sent ? n : sizeof sent);
	sent_n = n;
	return 0;
}
void cladmit_electing(const pc_addr *from, uint64_t tok, long long seen)
{
	(void)from; (void)tok; (void)seen;
	electings++;
}
void clfound_note(const pc_addr *a, const unsigned char *ident, long long t)
{
	(void)a; (void)ident; (void)t;
	found_notes++;
}
long long clfound_wait(const struct clmemb_wait *w, const pc_addr *from, long long t)
{
	(void)w; (void)from;
	found_waits++;
	return t + 3000;
}
void clfound_window_open(long long t) { (void)t; }
void send_join_req(const pc_addr *to) { (void)to; joinreqs++; }
void send_alive(void) { alives++; }
void pc_node_state_set(int st) { node_st = st; }
int cl_will_bootstrap(void) { return bootstrap; }
void clboot_arm(struct clboot *b, long long t) { (void)b; (void)t; boot_arms++; }
long pc_recovered_records(void) { return 0; }
void cladmit_connect_begin(long long t, uint64_t tok) { (void)t; (void)tok; connects++; }
void cladmit_assign_part(const unsigned char *pt, size_t n, const struct clmemb_assign *as,
		const pc_addr *from)
{
	(void)pt; (void)n; (void)as; (void)from;
	assign_parts++;
}
void pc_cid_adopt(const unsigned char cid[16], long long t) { (void)cid; (void)t; adopts++; }
int clmesh_heard(const pc_addr *a, long long t, int trial) { (void)a; (void)t; (void)trial; meshes++; return 0; }
void clwire_beat_store(struct clwire *w, int which, const unsigned char *src, size_t n)
{
	(void)w; (void)which; (void)src; (void)n;
	beats++;
}
/* the first token drawn is 0, the next ones not */
void randombytes_buf(void * const buf, const size_t size)
{
	memset(buf, 0, size);
	if (rand_calls++)
		memset(buf, 0x5a + rand_calls, size < 2 ? size : 2);
}

static pc_addr addr(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

/* a JOIN_REQ from 10.0.0.@last with token 0x77, proposing @prop, identity @id0 at @incarn */
static void join(int last, int prop, int id0, unsigned int incarn)
{
	unsigned char m[128], ident[16] = { 0 };
	struct clmemb_joinreq q;
	pc_addr from = addr(last);

	memset(&q, 0, sizeof q);
	ident[0] = (unsigned char)id0;
	q.tok = 0x77;
	q.mode = 1;
	q.cfg_digest = 5;
	q.ident = ident;
	q.proposed = prop;
	q.incarn = incarn;
	q.wal = 1;
	q.epoch = 1;
	sent_n = 0;
	assigned_id = 0;
	handle_join_req(m, clmemb_joinreq_write(m, sizeof m, M_JOIN_REQ, &q), &from);
}

static int rej_reason(void)
{
	uint64_t tok;
	int reason, have;

	return sent_n && sent[0] == M_JOIN_REJ && clmemb_rej_parse(sent, sent_n, &tok, &reason, &have) &&
		tok == 0x77 && have ? reason : -1;
}

/* an ASSIGN for token @tok: you are @you, the master @master, members @nm of @mem */
static size_t assign(unsigned char *m, uint64_t tok, int you, int master,
		const struct clmemb_member *mem, int nm, int connect)
{
	struct clmemb_assign as = { tok, you, master, nm };
	size_t n = clmemb_assign_hdr_write(m, 256, M_ASSIGN, &as);
	int i;

	for (i = 0; i < nm; i++)
		n += clmemb_member_write(m + n, 256 - n, &mem[i]);
	if (connect) {
		struct clmemb_trailer t = { CLMEMB_ASSIGN_CONNECT, 0, 1 };

		n += clmemb_trailer_write(m + n, 256 - n, &t);
	}
	return n;
}

int main(void)
{
	pc_addr master = addr(1);
	unsigned char m[256], ident[16] = { 0x33 };
	struct peer *p;
	int i;

	C.node_id = 1;
	C.self_addr = master;
	C.self_ident[0] = 0x11;

	printf("--- A: the id the master hands out\n");
	CHK(alloc_node_id(7) == 7, "a free proposal: taken");
	CHK(alloc_node_id(1) == 2, "its own id: the lowest free instead");
	p = peer_upsert(&(pc_addr){ .in4 = addr(2).in4 });
	p->node = 2;
	CHK(alloc_node_id(2) == 3 && alloc_node_id(0) == 3, "a member's: the lowest free; no "
		"proposal: the same");
	clres_note(&reserved, 3, addr(3).in4.sin_addr, addr(3).in4.sin_port, ident, 1, now, RESERVE_MS);
	CHK(alloc_node_id(3) == 4 && alloc_node_id(PC_CL_NODE_MAX + 1) == 4,
		"one reserved for a departed member, or past PC_CL_NODE_MAX: the lowest free");
	CHK(alloc_node_id(PC_CL_NODE_MAX) == PC_CL_NODE_MAX, "PC_CL_NODE_MAX itself: taken");

	printf("--- B: a join request, as master\n");
	C.role = PC_ROLE_MASTER;
	{
		unsigned char z[4] = { M_JOIN_REQ };

		handle_join_req(z, 4, &(pc_addr){ .in4 = addr(5).in4 });
		CHK(member_lists == 0 && sent_n == 0, "a cut frame: nothing");
	}
	join(1, 7, 9, 1);
	CHK(member_lists == 0 && sent_n == 0, "its own, looped back: nothing");
	epoch_good = 0;
	join(5, 7, 9, 1);
	CHK(C.st.epoch_refused == 1 && forgets == 1 && !assigned_id, "another wire epoch: refused "
		"and forgotten");
	epoch_good = 1;
	differs = 1;
	join(5, 7, 9, 1);
	CHK(assigned_id == 7 && member_lists == 1 && C.cfg_refused == 0 && forgets == 1,
		"a config that differs on a non-authoritative master: the join goes on, assigned its "
		"proposal (7)");
	C.cfg_authoritative = 1;
	join(6, 7, 9, 1);
	CHK(!assigned_id && C.cfg_refused == 1 && refuse_notes == 1 && forgets == 2,
		"an authoritative master: refused, no id");
	C.cfg_authoritative = 0;
	differs = 0;
	held_by_admit = 1;
	join(6, 7, 9, 1);
	CHK(!assigned_id && member_lists == 1, "held in the admission queue: no answer yet");
	held_by_admit = 0;
	elsewhere = 1;
	join(6, 7, 9, 1);
	CHK(!assigned_id && C.st.sender_refused == 1, "its identity live at another address: refused");
	elsewhere = 0;

	printf("--- C: the answer\n");
	CHK(C.pt.peers[1].node == 7 && C.st.assigns == 1, "(10.0.0.5 was assigned its proposal, 7)");
	join(6, 7, 9, 1);
	CHK(assigned_id == 4, "a proposal taken: the lowest free (4)");
	{
		pc_addr a6 = addr(6);

		/* its slot still says READY (from before a crash, or a goodbye that came with
		 * DRAINING): a joining node is asked nothing until its own heartbeat says READY */
		p = clpeers_by_addr(&C.pt, &a6);
		if (p)
			p->nstate = PC_NST_READY;
		join(6, 50, 9, 1);
		CHK(assigned_id == 4, "a member re-joining keeps its id over a new proposal");
		CHK(p && p->nstate == PC_NST_STARTING && !clpeers_askable(p, now),
			"S536: and its slot is published STARTING, not the READY it held - not askable "
			"before its own READY");
	}
	join(3, 50, 0x33, 2);
	CHK(assigned_id == 3, "a departed identity returns as its reserved id (3)");
	C.pt.peers[0].has_ident = 1;
	C.pt.peers[0].incarn = 5;
	C.pt.peers[0].ident[0] = 0x44;
	C.pt.peers[0].last_seen_ms = now;
	join(8, 9, 0x44, 5);
	CHK(assigned_id == 9, "member 2's identity at its incarnation from elsewhere: the same process "
		"re-joining, assigned");
	join(10, 11, 0x44, 6);
	CHK(!assigned_id && sent_n && sent[0] == M_JOIN_WAIT, "another run claiming a live member's "
		"identity: held (JOIN_WAIT)");
	for (i = 0; i < 30; i++) {
		now += 1000;
		C.pt.peers[0].last_seen_ms = now;
		join(10, 11, 0x44, 6);
	}
	CHK(rej_reason() == PC_REJ_DUP_IDENT && C.st.joins_rejected == 1, "still claimed after "
		"DUP_GRACE_MS of knocking: refused as a clone");
	join(11, 0, 0x11, 3);
	CHK(sent_n && sent[0] == M_JOIN_WAIT, "the master's own identity from elsewhere: held");

	printf("--- D: the member limit\n");
	pc_cluster_set_max_members(3);
	join(12, 20, 0x60, 1);
	CHK(rej_reason() == PC_REJ_FULL && C.st.joins_rejected == 2, "members 1, 2, 7, 4, 3, 9 and a "
		"limit of 3: a new one refused (FULL)");
	join(5, 20, 0x61, 1);
	CHK(assigned_id == 7, "an existing member re-joining is never counted");
	pc_cluster_set_max_members(10000);
	join(12, 20, 0x60, 1);
	CHK(assigned_id == 20, "the limit clamped to %d: room again", PC_CL_MAXPEER + 1);
	pc_cluster_set_max_members(0);

	printf("--- E: as a member, as a joiner\n");
	C.role = PC_ROLE_MEMBER;
	join(13, 0, 0x70, 1);
	CHK(electings == 1 && !assigned_id, "a member: told a fleet without a master");
	C.role = PC_ROLE_JOINING;
	join(13, 0, 0x70, 1);
	CHK(found_notes == 1, "a joiner: noted for founding");

	printf("--- F: the joiner's side\n");
	join_again(&master);
	CHK(C.role == PC_ROLE_JOINING && beats == 2 && joinreqs == 1 && C.join_deadline_ms ==
		now + JOIN_WAIT_MS && !C.join_held, "joining again: the beats cleared, asked, %d ms",
		JOIN_WAIT_MS);
	{
		struct clmemb_wait w = { CLMEMB_WAIT_HELD, 0, 0, 0 };
		size_t n;

		C.join_tok = 0x77;
		n = clmemb_wait_write(m, sizeof m, M_JOIN_WAIT, 0x78, &w);
		handle_join_wait(m, n, &master);
		CHK(C.join_deadline_ms == now + JOIN_WAIT_MS, "another join's wait: ignored");
		n = clmemb_wait_write(m, sizeof m, M_JOIN_WAIT, 0x77, &w);
		handle_join_wait(m, n, &master);
		CHK(C.join_deadline_ms == now + 5000 && C.join_held, "held: 5 s more");
		w.reason = CLMEMB_WAIT_QUEUED;
		n = clmemb_wait_write(m, sizeof m, M_JOIN_WAIT, 0x77, &w);
		handle_join_wait(m, n, &master);
		CHK(found_waits == 1 && C.join_deadline_ms == now + 5000, "queued: the founding window's "
			"3 s, never shortening the deadline");
		C.role = PC_ROLE_MEMBER;
		w.reason = CLMEMB_WAIT_HELD;
		now += 10000;
		n = clmemb_wait_write(m, sizeof m, M_JOIN_WAIT, 0x77, &w);
		handle_join_wait(m, n, &master);
		CHK(C.join_deadline_ms == now - 10000 + 5000, "a member: ignored");
		n = clmemb_rej_write(m, sizeof m, M_JOIN_REJ, 0x77, PC_REJ_FULL);
		handle_join_rej(m, n, &master);
		C.role = PC_ROLE_JOINING;
		n = clmemb_rej_write(m, sizeof m, M_JOIN_REJ, 0x78, PC_REJ_FULL);
		handle_join_rej(m, n, &master);
		CHK(1, "a refusal to a member, or to another join: no shutdown (still running)");
	}

	printf("--- G: an ASSIGN taken\n");
	{
		struct clmemb_member mem[3] = {
			{ 2, addr(2).in4.sin_addr, addr(2).in4.sin_port, 10, 100, 1000 },
			{ 30, addr(30).in4.sin_addr, addr(30).in4.sin_port, 10, 100, 1000 },
			{ 3, addr(31).in4.sin_addr, addr(31).in4.sin_port, 10, 100, 1000 } };
		pc_addr me = addr(31), m2 = addr(2);
		size_t n;

		C.self_addr = me;
		C.node_id = 0;
		C.join_tok = 0x77;
		rand_calls = 0;
		n = assign(m, 0x76, 3, 2, mem, 3, 0);
		handle_assign(m, n, &m2);
		CHK(C.node_id == 0, "another join's ASSIGN: ignored");
		n = assign(m, 0x77, 0, 2, mem, 3, 0);
		handle_assign(m, n, &m2);
		n = assign(m, 0x77, 3, PC_CL_NODE_MAX + 1, mem, 3, 0);
		handle_assign(m, n, &m2);
		CHK(C.node_id == 0, "an id or master outside 1..PC_CL_NODE_MAX: ignored");
		bootstrap = 0;
		node_st = 0;
		cl_unicast = 1;
		n = assign(m, 0x77, 3, 2, mem, 3, 0);
		handle_assign(m, n, &m2);
		CHK(C.node_id == 3 && C.st.node_id == 3 && C.master_id == 2 && addr_eq(&C.master_addr, &m2) &&
			C.master_seen_ms == now && C.role == PC_ROLE_MEMBER && node_st == PC_NST_READY &&
			alives == 1 && adopts == 0, "assigned 3 under master 2: a member, READY, "
			"announced at once");
		p = clpeers_by_addr(&C.pt, &(pc_addr){ .in4 = addr(30).in4 });
		CHK(p && p->node == 30 && meshes == 2, "the members listed are its peers now, never "
			"itself (unicast: the master's word heard)");
		CHK(C.join_tok != 0 && rand_calls == 2, "the token spent: a fresh one, never 0 (drawn "
			"twice)");
		handle_assign(m, n, &m2);
		CHK(assign_parts == 1, "an ASSIGN to a member: a later part of its own");
	}
	{
		struct clmemb_member none[1] = { { 0 } };
		static unsigned char hdr[HDR_LEN];
		size_t n;

		C.role = PC_ROLE_JOINING;
		C.join_tok = 0x77;
		rx_hdr = hdr;
		n = assign(m, 0x77, 4, 2, none, 0, 1);
		handle_assign(m, n, &master);
		CHK(node_st == PC_NST_CONNECTING && connects == 1 && adopts == 1,
			"the CONNECT trailer: CONNECTING first; the master's cluster id adopted");
		rx_hdr = NULL;
	}

	printf("--- H: the state a new member takes\n");
	bootstrap = 1;
	joined_state(3);
	CHK(node_st == PC_NST_RECOVERING && boot_arms == 1, "holding nothing, eager: a bootstrap");
	bootstrap = 0;
	C.reconcile_on = C.cfg_eager = 1;
	node_st = 0;
	joined_state(3);
	CHK(node_st == PC_NST_RECOVERING && C.decide_on && C.decide_ms == now,
		"a reconcile open: RECOVERING until it rules");
	C.st.resyncing = 1;
	node_st = 0;
	joined_state(3);
	CHK(node_st == 0, "a copy under way: its pull reports");

	printf("cljointest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

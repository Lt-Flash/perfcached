/* clmastertest.c - mastership (clmaster.c): the sender gate's table, an identity claimed at
 * another address, the term claim and its owed retry, becoming master and what blocks it, and
 * the handover to the synced standby, on the real clpeers and clsync. */
#include <arpa/inet.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "cluster.h"
#include "cladmit.h"
#include "clboot.h"
#include "clcid.h"
#include "clcodec.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clrefuse.h"
#include "clsend.h"
#include "clsync.h"
#include "clterm.h"
#include "clstate.h"
#include "clalive.h"
#include "clfigs.h"
#include "clforeign.h"
#include "cljoin.h"
#include "clpeerg.h"
#include "clpullsrv.h"
#include "clsweep.h"
#include "clmaster.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, the term store, the cluster id, what becoming master calls ---- */
struct cl_state cl_C;
const unsigned char pd_noident[16];
int claim_owed, prefer_id;
long long prefer_ms;
pthread_mutex_t cid_heard_mx = PTHREAD_MUTEX_INITIALIZER;
unsigned char cid_heard[CLWIRE_CID_LEN];
long long cid_heard_ms;
int compat_log_level = L_NOTICE;

static long long now = 800000000;
static uint32_t term_next = 12, unsaved;
static int claim_ready = 1, refused_master, node_st, eager, entries, recovered, boot_done;
static int joins, follows, stages, master_alives, map_sets, placeables, adopts, mints, arms, admits;
static int seals;
static unsigned char sent[16];
static const pc_addr *sent_to;

long long cl_now_ms(void) { return now; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
int addr_eq(const pc_addr *a, const pc_addr *b) { return !memcmp(a, b, sizeof *a); }
void prefer_clear(void) { prefer_id = 0; }
void cid_follow_foreign(void) { follows++; }
void join_again(const pc_addr *to) { (void)to; joins++; }
uint32_t pc_term_claim(void) { return term_next; }
uint32_t pc_term_unpersisted(void) { return unsaved; }
int pc_term_store_errno(void) { return 5; }
int pc_term_claim_ready(void) { return claim_ready; }
int clrefuse_master_fresh(long long t, long long fresh_ms, char *addr, size_t cap)
{
	(void)t; (void)fresh_ms;
	snprintf(addr, cap, "10.0.0.66");
	return refused_master;
}
int alloc_node_id(int preferred) { return preferred ? preferred : 0; }
void pc_cid_adopt(const unsigned char cid[16], long long t) { (void)cid; (void)t; adopts++; }
void pc_cid_mint(long long t) { (void)t; mints++; }
void cladmit_master_begin(long long t) { (void)t; admits++; }
int any_eager(void) { return eager; }
unsigned int self_entries(void) { return (unsigned int)entries; }
long pc_recovered_records(void) { return recovered; }
int clboot_done(const struct clboot *b) { (void)b; return boot_done; }
void clboot_arm(struct clboot *b, long long t) { (void)b; (void)t; arms++; }
int pc_node_state(void) { return node_st; }
void pc_node_state_set(int st) { node_st = st; }
void send_master_alive(void) { master_alives++; }
void clmap_stage(void) { stages++; }
void map_set(const struct pc_clmap *m) { (void)m; map_sets++; }
void spread_note_placeable(const struct pc_clmap *m) { (void)m; placeables++; }
struct peer *peer_by_node(int node) { return clpeers_by_id_live(&C.pt, node, now); }
int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	memcpy(sent, pt, n < sizeof sent ? n : sizeof sent);
	sent_to = to;
	seals++;
	return 0;
}

static pc_addr addr(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

static struct peer *peer(int i, int node)
{
	struct peer *p = &C.pt.peers[i];

	memset(p, 0, sizeof *p);
	p->addr = addr(i + 2);
	p->node = node;
	p->last_seen_ms = now;
	if (C.pt.n_peers <= i)
		C.pt.n_peers = i + 1;
	return p;
}

static void handover_frame(unsigned char *m, uint32_t term)
{
	m[0] = M_HANDOVER;
	m[1] = (unsigned char)term;
	m[2] = (unsigned char)(term >> 8);
	m[3] = (unsigned char)(term >> 16);
	m[4] = (unsigned char)(term >> 24);
}

int main(void)
{
	pc_addr member, purged, master, stranger, backup;
	unsigned char id[16] = { 0x42 }, m[M_HANDOVER_LEN];
	struct peer *p;

	C.self_addr = addr(1);
	C.self_incarn = 9;
	C.self_ident[0] = 0x11;
	peer(0, 2);                        /* 10.0.0.2: member 2 */
	peer(1, 0);                        /* 10.0.0.3: a purged slot */
	peer(2, 4);                        /* 10.0.0.4: member 4, the backup */
	member = addr(2);
	purged = addr(3);
	backup = addr(4);
	master = addr(5);
	stranger = addr(9);
	C.master_id = 5;
	C.master_addr = master;
	C.role = PC_ROLE_MEMBER;

	printf("--- A: the sender gate\n");
	CHK(sender_gate(M_COL_SET, &member) && sender_gate(M_HOLD_Q, &master) &&
		!sender_gate(M_SWEEP_DIG, &purged) && !sender_gate(M_MPROBE, &stranger),
		"admission-gated: a member or the master, not a purged slot or a stranger");
	CHK(sender_gate(M_PULL_REQ, &purged) && sender_gate(M_FWD_OP, &master) &&
		!sender_gate(M_MIGRATE_MANY, &stranger), "the data plane: any known address");
	CHK(sender_gate(M_LANE_PROBE, &purged) && !sender_gate(M_LANE_FORCE, &stranger),
		"a lane ask: a known address");
	C.role = PC_ROLE_JOINING;
	CHK(sender_gate(M_PULL_REQ, &stranger) && sender_gate(M_LANE_PROBE, &stranger) &&
		!sender_gate(M_COL_SET, &stranger), "a joiner takes the data plane and lane asks from "
		"anyone, never an admission-gated one");
	C.role = PC_ROLE_MEMBER;
	CHK(!sender_gate(M_TOMBSTONE, &stranger) && sender_gate(M_TOMBSTONE, &C.self_addr),
		"its own delete looped back by the group is let through");
	CHK(!sender_gate(M_CLSYNC_ACK, &backup), "a sync ack with no backup chosen: refused");
	C.backup_id = 4;
	CHK(sender_gate(M_CLSYNC_ACK, &backup) && !sender_gate(M_CLSYNC_ACK, &member),
		"only from the backup's address");
	CHK(sender_gate(M_GOODBYE, &stranger), "an ungated type: anyone");
	C.master_id = 0;
	CHK(!sender_admitted(&master) && sender_admitted(&member), "no master followed: its "
		"address admits nothing");
	C.master_id = 5;

	printf("--- B: an identity claimed elsewhere\n");
	CHK(!ident_elsewhere(id, 0, &stranger) && !ident_elsewhere(pd_noident, 3, &stranger),
		"an older build (no incarnation, no identity): nothing to compare");
	CHK(!ident_elsewhere(C.self_ident, 9, &C.self_addr) &&
		ident_elsewhere(C.self_ident, 9, &stranger), "this node's own run from another "
		"address: a replay");
	p = &C.pt.peers[0];
	p->has_ident = 1;
	p->incarn = 3;
	memcpy(p->ident, id, 16);
	CHK(ident_elsewhere(id, 3, &stranger) && !ident_elsewhere(id, 3, &member) &&
		!ident_elsewhere(id, 4, &stranger), "a live member's run from another address: yes; "
		"from its own, or another incarnation: no");
	p->last_seen_ms = now - PEER_UP_MS;
	CHK(!ident_elsewhere(id, 3, &stranger), "a slot not live: no");
	p->last_seen_ms = now;

	printf("--- C: the term claim\n");
	term_next = 0;
	CHK(claim_term() == 0 && claim_owed == 1, "the term cannot be stored: owed, no map");
	term_next = 12;
	C.held_valid = 1;
	C.held_hist.n = 7;
	pc_clsync_hold(&C.sync, 11, 30);
	CHK(claim_term() == 1 && claim_owed == 0 && C.hist.n == 7 && C.sync.term == 12 &&
		map_sets == 1 && placeables == 1 && C.map_valid,
		"claimed 12: the handed history taken, the committed change republished");
	CHK(claim_term() == 1 && map_sets == 1, "nothing owed after: no republish");

	printf("--- D: becoming master\n");
	C.role = PC_ROLE_MEMBER;
	unsaved = 11;
	C.join_deadline_ms = 0;
	become_master(1);
	CHK(C.role == PC_ROLE_MEMBER && C.join_deadline_ms == now + 1000,
		"the followed term not on disk: not taken; a founder re-announces");
	unsaved = 0;
	refused_master = 1;
	C.join_deadline_ms = 0;
	become_master(0);
	CHK(C.role == PC_ROLE_MEMBER && C.join_deadline_ms == 0,
		"a refused master is alive: not taken");
	refused_master = 0;
	claim_ready = 0;
	become_master(0);
	CHK(C.role == PC_ROLE_MEMBER, "the next term not stored yet: not taken");
	claim_ready = 1;
	C.node_id = 0;
	C.proposed_id = 0;
	node_st = 0;
	cid_heard_ms = now - 1;
	become_master(0);
	CHK(C.role == PC_ROLE_MASTER && C.node_id == 1 && C.master_id == 1 &&
		addr_eq(&C.master_addr, &C.self_addr) && node_st == PC_NST_READY &&
		C.st.elections == 1 && master_alives == 1 && stages == 1 && admits == 1 &&
		adopts == 1 && mints == 1, "elected: id 1 with no proposal, READY, a keepalive and a "
		"map staged at once, the fleet's cluster id adopted");
	C.role = PC_ROLE_MEMBER;
	C.node_id = 0;
	C.proposed_id = 6;
	eager = 1;
	cid_heard_ms = 0;
	become_master(1);
	CHK(C.node_id == 6 && node_st == PC_NST_RECOVERING && arms == 1 && adopts == 1,
		"founding as its proposed id with live peers while holding nothing: it pulls first");
	C.role = PC_ROLE_MEMBER;
	entries = 1;
	node_st = 0;
	become_master(1);
	CHK(node_st == PC_NST_READY && arms == 1, "holding records: READY");
	C.role = PC_ROLE_MEMBER;
	node_st = PC_NST_RECOVERING;
	C.bt.pick_ms = now;
	become_master(0);
	CHK(node_st == PC_NST_RECOVERING, "elected mid-bootstrap: still RECOVERING");
	C.bt.pick_ms = 0;
	node_st = 0;
	C.st.resyncing = 1;
	become_master(0);
	CHK(node_st == 0, "a resync's copy under way: its pull reports ready");
	C.st.resyncing = 0;

	printf("--- E: the handover\n");
	C.role = PC_ROLE_MASTER;
	seals = 0;
	handover_tick(now);
	CHK(seals == 0, "nobody named: nothing");
	prefer_id = 4;
	prefer_ms = now;
	C.map_valid = 1;
	C.map.backup_id = 2;
	stages = 0;
	handover_tick(now);
	CHK(seals == 0 && stages == 1, "the map does not name it standby yet: a map staged");
	C.map.backup_id = 4;
	C.map.term = 0x01020304u;
	handover_tick(now + 999);
	CHK(seals == 0, "within a second of the last try: wait");
	handover_tick(now + 1000);
	CHK(seals == 1 && sent_to == &C.pt.peers[2].addr && sent[0] == M_HANDOVER &&
		sent[1] == 0x04 && sent[4] == 0x01, "named as standby: told, with the map's term (LE)");
	handover_tick(now + 20001);
	CHK(prefer_id == 0 && seals == 1, "past 20 s: given up");

	printf("--- F: told to take over\n");
	C.role = PC_ROLE_MEMBER;
	C.master_id = 5;                   /* D left this node as master: it follows 10.0.0.5 */
	C.master_addr = master;
	C.node_id = 4;
	C.map.backup_id = 4;
	C.map.term = 77;
	handover_frame(m, 76);
	handle_handover(m, sizeof m, &master);
	CHK(C.role == PC_ROLE_MEMBER, "an older map's term: a replay, ignored");
	handover_frame(m, 77);
	handle_handover(m, sizeof m, &stranger);
	CHK(C.role == PC_ROLE_MEMBER, "not from the master: ignored");
	handle_handover(m, sizeof m - 1, &master);
	CHK(C.role == PC_ROLE_MEMBER, "short: ignored");
	C.map.backup_id = 2;
	handle_handover(m, sizeof m, &master);
	CHK(C.role == PC_ROLE_MEMBER, "not this node's standby map: ignored");
	/* S537: a lossy master's broadcast of the map naming this standby is lost, its sync got
	 * through - the acked map counts, unless a later broadcast at that term names another */
	C.held_term = 77;
	C.held_seq = 5;
	C.held_map.backup_id = 4;
	C.map.seq = 6;
	handle_handover(m, sizeof m, &master);
	CHK(C.role == PC_ROLE_MEMBER, "a later broadcast names another standby: ignored");
	C.map.seq = 4;
	handle_handover(m, sizeof m, &master);
	CHK(C.role == PC_ROLE_MASTER && C.master_id == 4, "the broadcast it holds is older, the sync "
		"it acked names it: it takes mastership");
	C.role = PC_ROLE_MEMBER;
	C.master_id = 5;
	C.master_addr = master;
	C.held_map.backup_id = 0;
	C.map.seq = 0;
	C.map.backup_id = 4;
	/* S537: the first M_HANDOVER often arrives before the next term is on disk; the master's
	 * re-sends ride a lossy link and none may follow before its 20 s give-up */
	claim_ready = 0;
	handle_handover(m, sizeof m, &master);
	CHK(C.role == PC_ROLE_MEMBER, "the next term not on disk yet: not master at once");
	handover_taken_tick(now + 500);
	CHK(C.role == PC_ROLE_MEMBER, "still not on disk: still waiting");
	claim_ready = 1;
	C.map.term = 78;
	handover_taken_tick(now + 1000);
	CHK(C.role == PC_ROLE_MEMBER, "a newer map meanwhile: the handover it took is dropped");
	C.map.term = 77;
	handover_taken_tick(now + 1500);
	CHK(C.role == PC_ROLE_MEMBER, "and stays dropped when the term comes back");
	claim_ready = 0;
	handle_handover(m, sizeof m, &master);
	claim_ready = 1;
	handover_taken_tick(now + 20001);
	CHK(C.role == PC_ROLE_MEMBER, "past the master's 20 s give-up: not taken");
	claim_ready = 0;
	handle_handover(m, sizeof m, &master);
	claim_ready = 1;
	handover_taken_tick(now + 1000);
	CHK(C.role == PC_ROLE_MASTER && C.master_id == 4, "the term on disk a tick later: it takes "
		"the handover it was told, with no second M_HANDOVER");
	C.role = PC_ROLE_MEMBER;
	C.master_id = 5;
	C.master_addr = master;
	handle_handover(m, sizeof m, &master);
	CHK(C.role == PC_ROLE_MASTER && C.master_id == 4, "the standby named, the term current: "
		"it takes mastership");

	printf("--- G: yielding\n");
	prefer_id = 4;
	yield_follow(&member, 2);
	CHK(prefer_id == 0 && C.st.demotions == 1 && follows == 1 && joins == 1 &&
		C.master_id == 2 && addr_eq(&C.master_addr, &member) && C.master_seen_ms == now,
		"yields through the one path and follows the winner at once");

	printf("clmastertest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

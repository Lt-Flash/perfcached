/* clmembertest.c - the membership core (clmember.c): a member's keepalive gated and taken into its
 * peer slot, the master's beacon followed, adopted, yielded to or refused, and the tick's failover,
 * bounded deferral, standby preference, purge, joining and own-lateness hold, on the real clpeers. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/compat.h"
#include "compat/dprint.h"
#include "ackstate.h"
#include "cluster.h"
#include "cladmit.h"
#include "clcid.h"
#include "clepoch.h"
#include "clfound.h"
#include "clinit.h"
#include "clmemb.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clps.h"
#include "clrefuse.h"
#include "clres.h"
#include "clterm.h"
#include "cltomb.h"
#include "clwire.h"
#include "logrl.h"
#include "clstate.h"
#include "clalive.h"
#include "clbulkio.h"
#include "cldigest.h"
#include "cleagercu.h"
#include "clfigs.h"
#include "clforeign.h"
#include "clhint.h"
#include "cljoin.h"
#include "cllane.h"
#include "clmaster.h"
#include "clmprobe.h"
#include "clpeerg.h"
#include "clrecwalk.h"
#include "clsweep.h"
#include "clmember.h"
#include "cldegr.h"

/* S537: the loss counting is cldegr's (cllosstest); here only that the ALIVE reaches it */
static int deg_heard;
void cldeg_heard(struct peer *p, const struct clmemb_alive *a, long long now)
{
	(void)p;
	(void)a;
	(void)now;
	deg_heard++;
}

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the parsers hand back what the test set, every call is counted ---- */
struct cl_state cl_C;
const unsigned char pd_noident[16];
__thread const unsigned char *rx_hdr;
int self_no_promote;
long long mprobe_first_ms;
unsigned long long pc_term_rejected;
int compat_log_level = L_NOTICE;

static long long now = 900000000;
static struct clmemb_alive next_a;
static struct clmemb_malive next_m;
static int parse_ok = 1, epoch_pass = 1, ident_other, plausible = 1, node_st = PC_NST_READY;
static int lane_keep, mprobe_hold, gate_blocks, admitted_live, rs_member, report_ret[2];
static long long heard_ret, settle_at;
static int forgets, refuse_notes, refuse_master, shouts, joins, adopts, adopted, yields, yield_id;
static int term_seens, members_checks, follows, join_reqs, alive_sends, malive_sends, boots;
static int becomes, become_founded, gones, gone_why, col_syncs, stages, admit_ticks, admit_alives;
static int publishes, pub_node, pub_start, holders, holder_node, clients, ack_clears, ack_reports;
static int back_checks, lamports, reconciles, ack_beats;
static unsigned int beat_nspaces;
static unsigned int pub_total, pub_live, pub_incarn;
static const unsigned char *pub_ident;
static const pc_addr *join_to;
static struct peer *gone_p;
static uint64_t refuse_theirs, check_digest;
static long long back_was;
static char client_ev[16];

long long cl_now_ms(void) { return now; }
/* S536: who stopped serving, as clpend_node_gone was told */
static int gone_node, gone_calls;
struct clpend *cl_pend(void) { return NULL; }
int clpend_node_gone(struct clpend *pd, int node, long long at)
{
	(void)pd; (void)at;
	gone_node = node;
	gone_calls++;
	return 0;
}
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
int pc_logrl_ok(int reason, const pc_addr *src) { (void)reason; (void)src; return 0; }
int addr_eq(const pc_addr *a, const pc_addr *b) { return !memcmp(a, b, sizeof *a); }
int addr_cmp(const pc_addr *a, const pc_addr *b) { return pc_addr_cmp(a, b); }
uint64_t clinit_fnv1a64(const unsigned char *p, size_t n) { return n ? p[0] : 0; }
int clmemb_alive_parse(const unsigned char *p, size_t n, struct clmemb_alive *out)
{
	(void)p; (void)n;
	if (!parse_ok)
		return 0;
	*out = next_a;
	return 1;
}
int clmemb_malive_parse(const unsigned char *p, size_t n, struct clmemb_malive *out)
{
	(void)p; (void)n;
	if (!parse_ok)
		return 0;
	*out = next_m;
	return 1;
}
int epoch_ok(int theirs, const pc_addr *from, const char *what) { (void)theirs; (void)from; (void)what; return epoch_pass; }
void epoch_adopt(int epoch) { adopts++; adopted = epoch; }
int pc_cluster_epoch(void) { return PC_CL_EPOCH_MIN; }
int pc_cluster_epoch_max(void) { return PC_CL_EPOCH_MIN + 1; }
void peer_forget(const pc_addr *from) { (void)from; forgets++; }
int ident_elsewhere(const unsigned char *ident, unsigned int incarn, const pc_addr *from)
{
	(void)ident; (void)incarn; (void)from;
	return ident_other;
}
int digest_differs(int have2, uint64_t theirs2, uint64_t theirs, uint64_t *ours)
{
	*ours = 0x77;
	return (have2 ? theirs2 : theirs) != 0x77;
}
void shout_mismatch(const pc_addr *from, int their_mode, int their_eager, uint64_t theirs,
		uint64_t ours, int their_wal)
{
	(void)from; (void)their_mode; (void)their_eager; (void)theirs; (void)ours; (void)their_wal;
	shouts++;
}
void clrefuse_note(const pc_addr *from, int master, uint64_t theirs, uint64_t ours, long long t)
{
	(void)from; (void)ours; (void)t;
	refuse_notes++;
	refuse_master = master;
	refuse_theirs = theirs;
}
void join_again(const pc_addr *to) { join_to = to; joins++; }
struct peer *peer_upsert(const pc_addr *addr)
{
	struct peer *p = clpeers_by_addr(&C.pt, addr);

	if (!p) {
		p = &C.pt.peers[C.pt.n_peers++];
		memset(p, 0, sizeof *p);
		p->addr = *addr;
	}
	p->last_seen_ms = now;
	return p;
}
void peer_publish(struct peer *p, int node, unsigned int free_mb, unsigned int total_mb,
		unsigned int live_kb, const unsigned char *ident, unsigned int incarn,
		unsigned int entries, int start)
{
	(void)free_mb; (void)entries;
	p->node = node;
	publishes++;
	pub_node = node;
	pub_total = total_mb;
	pub_live = live_kb;
	pub_ident = ident;
	pub_incarn = incarn;
	pub_start = start;
}
void pc_lamport_observe(unsigned long long seen) { (void)seen; lamports++; }
void holders_forget(int node, const char *why) { (void)why; holders++; holder_node = node; }
int pc_ack_fleet_member(uint64_t member, uint32_t incarn) { (void)member; (void)incarn; return rs_member; }
long long pc_ack_fleet_heard(uint64_t member, long long t) { (void)member; (void)t; return heard_ret; }
void acks_back_check(struct peer *p, uint64_t member, long long was, long long t)
{
	(void)p; (void)member; (void)t;
	back_checks++;
	back_was = was;
}
void pc_ack_fleet_clear(uint64_t member) { (void)member; ack_clears++; }
void pc_ack_fleet_beat(uint64_t member, unsigned int nspaces) { (void)member; ack_beats++; beat_nspaces = nspaces; }
int pc_ack_fleet_report(uint64_t member, uint64_t oid, uint32_t sincarn, uint64_t mark, long long t)
{
	(void)member; (void)oid; (void)sincarn; (void)mark; (void)t;
	return report_ret[ack_reports++ % 2];
}
void cols_merge(struct peer *p, const struct clmemb_col *c, int n, long long t)
{
	(void)c; (void)t;
	p->ncols = (unsigned char)n;
}
int clps_heard(struct peer *p, uint16_t port, uint64_t interest, long long t)
{
	(void)p; (void)port; (void)interest; (void)t;
	return 0;
}
void clients_membership(const char *event, struct peer *p, int node)
{
	(void)p; (void)node;
	snprintf(client_ev, sizeof client_ev, "%s", event);
	clients++;
}
void cladmit_alive(long long t) { (void)t; admit_alives++; }
void cladmit_members_check(uint64_t theirs, const pc_addr *master) { (void)master; members_checks++; check_digest = theirs; }
long long cladmit_online_ms(void) { return 0; }
void cladmit_tick(long long t) { (void)t; admit_ticks++; }
int clwire_cid(unsigned char out[CLWIRE_CID_LEN]) { memset(out, 0, CLWIRE_CID_LEN); return 0; }
void pc_cid_str(const unsigned char cid[16], char out[37]) { (void)cid; out[0] = 0; }
void pc_cid_tick(long long now_ms) { (void)now_ms; }
void yield_follow(const pc_addr *from, int their_id) { (void)from; yields++; yield_id = their_id; }
int pc_term_plausible(uint32_t seen) { (void)seen; return plausible; }
void term_seen(uint32_t t) { (void)t; term_seens++; }
uint32_t pc_term_current(void) { return 10; }
int pc_term_cmp(uint32_t mine, uint32_t theirs)
{
	return theirs < mine ? PC_TERM_STALE : theirs == mine ? PC_TERM_SAME : PC_TERM_AHEAD;
}
int pc_term_must_stepdown(int is_master, uint32_t mine, uint32_t theirs) { return is_master && theirs > mine; }
int pc_term_retry(void) { return 0; }
uint32_t pc_term_unpersisted(void) { return 0; }
int pc_term_store_errno(void) { return 0; }
void cid_follow_foreign(void) { follows++; }
void send_join_req(const pc_addr *to) { join_reqs++; join_to = to; }
void send_alive(void) { alive_sends++; }
void send_master_alive(void) { malive_sends++; }
void boot_tick(long long t) { (void)t; boots++; }
int pc_node_state(void) { return node_st; }
int admitted_peer_live(long long t) { (void)t; return admitted_live; }
int lane_keeps(const pc_addr *a, long long silent_ms, long long t) { (void)a; (void)silent_ms; (void)t; return lane_keep; }
void lane_retry_tick(long long t) { (void)t; }
void mesh_hint_tick(long long t) { (void)t; }
void eager_settle_tick(long long t) { (void)t; }
int mprobe_holds_election(long long t) { (void)t; return mprobe_hold; }
int clfound_gate_blocks(long long t) { (void)t; return gate_blocks; }
long long clfound_settle_at(long long t) { (void)t; return settle_at; }
void become_master(int founded) { becomes++; become_founded = founded; C.role = PC_ROLE_MASTER; }
void peer_gone(struct peer *p, int why) { gones++; gone_p = p; gone_why = why; p->node = 0; }
struct peer *peer_by_node(int node) { return clpeers_by_id_live(&C.pt, node, now); }
void col_sync_peer(struct peer *p) { (void)p; col_syncs++; }
void clmap_tick(long long t) { (void)t; }
void handover_tick(long long t) { (void)t; }
void handover_taken_tick(long long t) { (void)t; }
int clmap_membership_moved(void) { return 0; }
void clmap_stage(void) { stages++; }
void clmap_recheck_usable(void) {}
void reconcile_tick(void) { reconciles++; }
void restart_witness_note(void) {}

static pc_addr addr(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

static struct peer *peer(int i, int node, int last)
{
	struct peer *p = &C.pt.peers[i];

	memset(p, 0, sizeof *p);
	p->addr = addr(last);
	p->node = node;
	p->nstate = PC_NST_READY;
	p->last_seen_ms = now;
	if (C.pt.n_peers <= i)
		C.pt.n_peers = i + 1;
	return p;
}

static void counters_reset(void)
{
	forgets = refuse_notes = refuse_master = shouts = joins = adopts = adopted = yields = 0;
	yield_id = term_seens = members_checks = follows = join_reqs = alive_sends = 0;
	malive_sends = boots = becomes = become_founded = gones = gone_why = col_syncs = 0;
	stages = admit_ticks = admit_alives = publishes = pub_node = pub_start = holders = 0;
	holder_node = clients = ack_clears = ack_reports = back_checks = lamports = reconciles = 0;
	ack_beats = 0;
	beat_nspaces = 0;
	pub_total = pub_live = pub_incarn = 0;
	pub_ident = NULL;
	join_to = NULL;
	gone_p = NULL;
	refuse_theirs = check_digest = 0;
	back_was = 0;
	memset(client_ev, 0, sizeof client_ev);
}

/* every precondition a section reads, set at its start */
static void world(int role, int self_last)
{
	memset(&C.pt, 0, sizeof C.pt);
	memset(&C.st, 0, sizeof C.st);
	memset(&next_a, 0, sizeof next_a);
	memset(&next_m, 0, sizeof next_m);
	C.role = role;
	C.node_id = 1;
	C.self_addr = addr(self_last);
	memset(&C.master_addr, 0, sizeof C.master_addr);
	C.master_id = 0;
	C.master_seen_ms = now;
	C.map_valid = 0;
	memset(&C.map, 0, sizeof C.map);
	C.sync.term = 0;
	C.cfg_authoritative = 0;
	C.cfg_eager = 0;
	C.cfg_refused = 0;
	C.map_pub_ms = now;
	memset(C.self_ident, 0, sizeof C.self_ident);
	parse_ok = epoch_pass = plausible = 1;
	ident_other = lane_keep = mprobe_hold = gate_blocks = admitted_live = rs_member = 0;
	self_no_promote = 0;
	node_st = PC_NST_READY;
	heard_ret = 0;
	report_ret[0] = 1;
	report_ret[1] = 0;
	counters_reset();
}

/* one beat, 1 s after the last: every peer in @fresh's mask is heard this beat */
static void tick(unsigned fresh)
{
	int i;

	now += 1000;
	for (i = 0; i < C.pt.n_peers; i++)
		if (fresh & (1u << i))
			C.pt.peers[i].last_seen_ms = now;
	membership_tick();
}

int main(void)
{
	static const unsigned char id3[16] = { 3 }, id0[16] = { 0 }, frame[4];
	pc_addr from3 = addr(3), from4 = addr(4), from9 = addr(9), stranger = addr(20);
	struct peer *p;
	int k;

	printf("--- A: a keepalive's gates\n");
	world(PC_ROLE_MEMBER, 1);
	next_a.node = 3;
	handle_alive(frame, sizeof frame, &C.self_addr);
	CHK(C.st.hb_seen == 0 && publishes == 0, "one from this node's own address is dropped");
	parse_ok = 0;
	handle_alive(frame, sizeof frame, &from3);
	CHK(C.st.hb_seen == 0 && publishes == 0, "an unparsable one is dropped");
	parse_ok = 1;
	epoch_pass = 0;
	handle_alive(frame, sizeof frame, &from3);
	CHK(C.st.epoch_refused == 1 && forgets == 1 && C.st.hb_seen == 0 && publishes == 0,
		"a refused epoch: counted, the sender forgotten, not seen");
	epoch_pass = 1;
	next_a.node = 0;
	handle_alive(frame, sizeof frame, &from3);
	next_a.node = PC_CL_NODE_MAX + 1;
	handle_alive(frame, sizeof frame, &from3);
	CHK(C.st.hb_seen == 2 && C.st.sender_refused == 2 && publishes == 0,
		"node 0 and node %d: seen, refused as ids no master hands out", PC_CL_NODE_MAX + 1);
	next_a.node = 3;
	next_a.have = CLMEMB_A_IDENT;
	next_a.ident = id3;
	ident_other = 1;
	handle_alive(frame, sizeof frame, &from3);
	CHK(C.st.sender_refused == 3 && publishes == 0, "an identity live at another address is refused");
	ident_other = 0;

	world(PC_ROLE_MEMBER, 1);
	peer(0, 3, 4);                     /* node 3 is live at 10.0.0.4 */
	next_a.node = 3;
	handle_alive(frame, sizeof frame, &from3);
	CHK(C.st.id_collisions == 1 && publishes == 1 && pub_node == 3,
		"an id live at another address: counted, still taken");

	world(PC_ROLE_MEMBER, 1);
	C.cfg_authoritative = 1;
	next_a.node = 3;
	next_a.have = CLMEMB_A_CFG;
	next_a.cfg_digest = 0x55;
	handle_alive(frame, sizeof frame, &from3);
	CHK(C.cfg_refused == 1 && shouts == 1 && refuse_notes == 1 && refuse_master == 0 &&
		refuse_theirs == 0x55 && forgets == 1 && publishes == 0,
		"a differing config digest at an authoritative node: refused as a member (0x%llx)",
		(unsigned long long)refuse_theirs);
	next_a.have = CLMEMB_A_CFG | CLMEMB_A_CFG2;
	next_a.cfg_digest = 0x77;
	next_a.cfg_digest2 = 0x66;
	handle_alive(frame, sizeof frame, &from3);
	CHK(C.cfg_refused == 2 && refuse_theirs == 0x66, "with cfg2 the second digest is the one judged");
	next_a.have = CLMEMB_A_CFG;
	next_a.cfg_digest = 0x77;
	handle_alive(frame, sizeof frame, &from3);
	CHK(C.cfg_refused == 2 && publishes == 1, "a matching digest is taken");
	C.cfg_authoritative = 0;
	next_a.cfg_digest = 0x55;
	handle_alive(frame, sizeof frame, &from3);
	CHK(C.cfg_refused == 2 && publishes == 2, "a node that declared no collections enforces nothing");
	CHK(deg_heard == 3, "S537: each ALIVE taken (3) reaches the loss count, none refused does (%d)",
		deg_heard);

	world(PC_ROLE_MEMBER, 1);
	next_a.node = 3;
	next_a.have = CLMEMB_A_CFGSIG;
	next_a.ncfg = 2;
	next_a.cfg_name[0] = 0x1234;
	next_a.cfg_val[0] = 0;
	next_a.cfg_name[1] = PC_FACT_EPOCHS;
	next_a.cfg_val[1] = (uint32_t)(PC_CL_EPOCH_MIN + 1) << 8 | (PC_CL_EPOCH_MIN + 2);
	handle_alive(frame, sizeof frame, &from3);
	CHK(C.st.epoch_refused == 1 && forgets == 1 && publishes == 0,
		"epochs %d..%d without the fleet's %d: refused by name", PC_CL_EPOCH_MIN + 1,
		PC_CL_EPOCH_MIN + 2, PC_CL_EPOCH_MIN);
	next_a.cfg_val[1] = (uint32_t)PC_CL_EPOCH_MIN << 8 | (PC_CL_EPOCH_MIN + 1);
	handle_alive(frame, sizeof frame, &from3);
	p = clpeers_by_addr(&C.pt, &from3);
	CHK(publishes == 1 && p && p->ncfg == 2 && p->cfg_name[1] == PC_FACT_EPOCHS,
		"epochs that include it: taken, its settings copied");

	printf("--- B: a keepalive taken\n");
	world(PC_ROLE_MEMBER, 1);
	next_a.node = 3;
	next_a.free_mb = 10;
	handle_alive(frame, sizeof frame, &from3);
	p = clpeers_by_addr(&C.pt, &from3);
	CHK(C.st.hb_seen == 1 && publishes == 1 && pub_node == 3 && pub_total == 0 && pub_live == 0 &&
		pub_ident == pd_noident && pub_incarn == 0 && pub_start == PC_START_UNKNOWN,
		"a bare one: published as node 3, no memory, no identity, start unknown");
	CHK(p && p->nstate == PC_NST_READY && p->sole_witness == -1 && !p->acks &&
		p->nreason == PC_NRE_NONE && p->link_pct == -1 && p->http_port == 0 &&
		p->boot_ms == 0 && p->features == 0 && p->ncfg == 0 && !p->reconciling,
		"absent fields: READY, witness unknown (-1), no acks, no link (-1), no doors");
	CHK(holders == 1 && holder_node == 3, "first heard READY: the holders learned meanwhile forgotten");
	CHK(clients == 0 && admit_alives == 0 && lamports == 0 && ack_clears == 0,
		"no client port: clients are not told; a member admits nothing");

	next_a.have = CLMEMB_A_MEM | CLMEMB_A_CLIPORT | CLMEMB_A_IDENT | CLMEMB_A_STATE |
		CLMEMB_A_SOLEWIT | CLMEMB_A_FEAT32 | CLMEMB_A_MARKS | CLMEMB_A_HTTP |
		CLMEMB_A_LINK | CLMEMB_A_STARTKIND | CLMEMB_A_LAMPORT;
	next_a.total_mb = 200;
	next_a.live_kb = 300;
	next_a.client_port = 7000;
	next_a.ident = id3;
	next_a.incarn = 5;
	next_a.nstate = PC_NST_READY;
	next_a.sole_witness = 2;
	next_a.features32 = CLMEMB_F32_ACKS;
	next_a.nmarks = 2;
	next_a.nspaces = 25;
	next_a.http_port = 8080;
	next_a.uptime_s = 30;
	next_a.link_pct = 40;
	next_a.link_level = 1;
	next_a.start_kind = PC_START_RECOVERED;
	next_a.lamport = 99;
	counters_reset();
	handle_alive(frame, sizeof frame, &from3);
	CHK(publishes == 1 && pub_total == 200 && pub_live == 300 && pub_ident == id3 &&
		pub_incarn == 5 && pub_start == PC_START_RECOVERED,
		"a full one: memory, identity and incarnation, start kind published");
	CHK(p->client_port == 7000 && p->sole_witness == 2 && p->acks == 1 && p->http_port == 8080 &&
		p->boot_ms == now - 30000 && p->link_pct == 40 && p->link_level == 1 && lamports == 1,
		"its port, witness, acks, HTTP door, boot time (heard - uptime), link, the Lamport clock");
	CHK(holders == 0, "READY again: nothing forgotten");
	CHK(ack_reports == 2 && C.st.acks_lowered == 1 && ack_clears == 0 && back_checks == 0,
		"its two marks reported, the one that went down counted");
	CHK(ack_beats == 1 && beat_nspaces == 25,
		"one beat of its marks counted, with the 25 spaces it holds (%d, %u)", ack_beats, beat_nspaces);
	CHK(clients == 1 && !strcmp(client_ev, "joined") && p->clients_told && p->told_node == 3 &&
		p->told_state == PC_NST_READY, "a client port and ONLINE: clients told it joined (%s)",
		client_ev);

	next_a.nstate = PC_NST_RECOVERING;
	counters_reset();
	gone_calls = gone_node = 0;
	handle_alive(frame, sizeof frame, &from3);
	CHK(clients == 1 && !strcmp(client_ev, "state") && p->told_state == PC_NST_RECOVERING &&
		holders == 0, "RECOVERING: clients told the state, holders kept");
	CHK(gone_calls == 1 && gone_node == 3,
		"READY -> RECOVERING: no request waits for node 3 any more (S536; %d call(s), node %d)",
		gone_calls, gone_node);
	next_a.nstate = PC_NST_READY;
	counters_reset();
	handle_alive(frame, sizeof frame, &from3);
	CHK(holders == 1 && clients == 1 && !strcmp(client_ev, "state"),
		"back to READY: holders forgotten, the state told again");
	CHK(gone_calls == 1, "back to READY: nothing more released (%d call(s))", gone_calls);

	C.cfg_eager = 1;
	heard_ret = now - PEER_PURGE_MS - 1000;
	counters_reset();
	handle_alive(frame, sizeof frame, &from3);
	CHK(back_checks == 1 && back_was == now - PEER_PURGE_MS - 1000,
		"eager, back after a purge's silence with its incarnation: the cut-off check runs");
	heard_ret = now - PEER_PURGE_MS + 1000;
	counters_reset();
	handle_alive(frame, sizeof frame, &from3);
	CHK(back_checks == 0, "silent less than a purge: no check");
	rs_member = 1;
	heard_ret = now - PEER_PURGE_MS - 1000;
	counters_reset();
	handle_alive(frame, sizeof frame, &from3);
	CHK(back_checks == 0 && ack_reports == 2, "a new incarnation: no cut-off check, marks reported");
	rs_member = -1;
	counters_reset();
	handle_alive(frame, sizeof frame, &from3);
	CHK(back_checks == 0 && ack_reports == 0 && ack_clears == 0, "not a fleet member: no mark kept");
	rs_member = 0;
	heard_ret = 0;
	C.cfg_eager = 0;
	next_a.have &= ~(CLMEMB_A_FEAT32 | CLMEMB_A_MARKS);
	counters_reset();
	handle_alive(frame, sizeof frame, &from3);
	CHK(!p->acks && ack_clears == 1 && ack_reports == 0 && ack_beats == 0,
		"no acks feature: its marks cleared, no beat counted");

	world(PC_ROLE_MEMBER, 1);
	C.master_addr = from4;
	next_a.node = 1;
	handle_alive(frame, sizeof frame, &from4);
	CHK(joins == 1 && join_to == &C.master_addr, "this node's id from its master: re-join for one of its own");
	world(PC_ROLE_MEMBER, 1);
	C.master_addr = from4;
	C.self_ident[0] = 9;
	next_a.node = 1;
	next_a.have = CLMEMB_A_IDENT;
	next_a.ident = id3;
	handle_alive(frame, sizeof frame, &from3);
	CHK(joins == 1, "this node's id from a lower identity: this node, the higher, re-joins");
	world(PC_ROLE_MEMBER, 1);
	C.master_addr = from4;
	next_a.node = 1;
	next_a.have = CLMEMB_A_IDENT;
	next_a.ident = id3;
	handle_alive(frame, sizeof frame, &from3);
	CHK(joins == 0, "this node's id from a higher identity: it keeps its id");
	world(PC_ROLE_MASTER, 1);
	next_a.node = 1;
	next_a.ident = id0;
	handle_alive(frame, sizeof frame, &from3);
	CHK(joins == 0 && admit_alives == 1, "a master keeps its id; its admission hears the keepalive");

	printf("--- C: a master's beacon\n");
	world(PC_ROLE_MEMBER, 1);
	next_m.node = 3;
	next_m.members = 0;
	handle_master_alive(frame, sizeof frame, &from3);
	next_m.members = PC_CL_MAXPEER + 2;
	handle_master_alive(frame, sizeof frame, &from3);
	next_m.members = 2;
	next_m.node = PC_CL_NODE_MAX + 1;
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(C.st.sender_refused == 3 && C.master_id == 0, "0 members, %d members, node %d: refused",
		PC_CL_MAXPEER + 2, PC_CL_NODE_MAX + 1);
	next_m.node = 3;
	epoch_pass = 0;
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(C.st.epoch_refused == 1 && forgets == 1 && C.master_id == 0, "a refused epoch: forgotten");
	epoch_pass = 1;

	world(PC_ROLE_MEMBER, 1);
	C.master_addr = from3;
	next_m.node = 3;
	next_m.members = 2;
	next_m.have = CLMEMB_M_COMMIT;
	next_m.committed = PC_CL_EPOCH_MIN + 1;
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(adopts == 1 && adopted == PC_CL_EPOCH_MIN + 1, "a committed epoch this build speaks: adopted");
	next_m.committed = PC_CL_EPOCH_MIN + 5;
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(adopts == 1, "one it does not speak: not adopted");
	C.map_valid = 1;
	C.map.master_id = 7;
	next_m.committed = PC_CL_EPOCH_MIN + 1;
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(adopts == 1, "from a node other than the map's master: not adopted");
	C.map.master_id = 3;
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(adopts == 2, "from the map's master: adopted");
	C.map_valid = 0;
	C.role = PC_ROLE_MASTER;
	C.self_addr = addr(30);
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(adopts == 2, "a master adopts no beacon's epoch");

	world(PC_ROLE_MEMBER, 1);
	C.cfg_authoritative = 1;
	next_m.node = 3;
	next_m.members = 2;
	next_m.have = CLMEMB_M_CFG;
	next_m.cfg_digest = 0x55;
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(C.cfg_refused == 1 && refuse_notes == 1 && refuse_master == 1 && forgets == 1 &&
		C.master_id == 0, "a master with a differing digest is not followed (noted as a master)");

	world(PC_ROLE_MASTER, 1);
	next_m.node = 9;
	next_m.members = 2;
	handle_master_alive(frame, sizeof frame, &from9);
	CHK(yields == 1 && yield_id == 9, "two masters, no term: the higher address wins - this one yields");
	world(PC_ROLE_MASTER, 5);
	next_m.node = 3;
	next_m.members = 2;
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(yields == 0, "the lower address yields, not this one");
	world(PC_ROLE_MASTER, 5);
	C.map.term = 10;
	C.sync.term = 8;
	next_m.node = 3;
	next_m.members = 2;
	next_m.have = CLMEMB_M_TERM;
	next_m.term = 12;
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(yields == 1 && term_seens == 1, "a higher term from a lower address: step down (term seen)");
	counters_reset();
	next_m.node = 9;
	next_m.term = 8;
	handle_master_alive(frame, sizeof frame, &from9);
	CHK(yields == 0, "a lower term from a higher address: kept");
	next_m.term = 10;
	handle_master_alive(frame, sizeof frame, &from9);
	CHK(yields == 1, "an equal term falls to the address");
	C.sync.term = 11;
	counters_reset();
	handle_master_alive(frame, sizeof frame, &from9);
	CHK(yields == 0, "a promoted master's claimed term (sync 11 over map 10) outranks 10");
	plausible = 0;
	next_m.term = 50;
	counters_reset();
	handle_master_alive(frame, sizeof frame, &from9);
	CHK(yields == 0 && term_seens == 0, "an implausible term: ignored, not seen");

	world(PC_ROLE_MEMBER, 1);
	C.master_addr = from4;
	C.master_id = 4;
	next_m.node = 9;
	next_m.members = 2;
	handle_master_alive(frame, sizeof frame, &stranger);
	CHK(C.st.sender_refused == 1 && C.master_id == 4 && addr_eq(&C.master_addr, &from4),
		"a member does not follow a stranger");
	peer(0, 9, 9);
	C.pt.peers[0].last_seen_ms = now - 100000;
	C.master_seen_ms = 5;
	next_m.member_digest = 0xd1;
	next_m.free_mb = 11;
	next_m.have = CLMEMB_M_MEM;
	next_m.total_mb = 400;
	handle_master_alive(frame, sizeof frame, &from9);
	CHK(C.master_id == 9 && addr_eq(&C.master_addr, &from9) && C.master_seen_ms == now &&
		members_checks == 1 && check_digest == 0xd1 && publishes == 1 && pub_node == 9 &&
		pub_total == 400 && pub_ident == pd_noident,
		"a node it knows by that id there (live or not): followed, published, digest checked");
	C.map.term = 10;
	next_m.have = CLMEMB_M_TERM;
	next_m.term = 9;
	C.master_seen_ms = 5;
	handle_master_alive(frame, sizeof frame, &from9);
	CHK(C.st.sender_refused == 2 && C.master_seen_ms == 5, "a beacon below the map's term is not followed");
	world(PC_ROLE_JOINING, 1);
	next_m.node = 3;
	next_m.members = 2;
	handle_master_alive(frame, sizeof frame, &from3);
	CHK(C.master_id == 3 && follows == 1 && join_reqs == 1 && join_to == &from3 && members_checks == 0,
		"a joiner follows any master and asks it to join");

	printf("--- D: the tick - failover\n");
	world(PC_ROLE_MEMBER, 9);
	peer(0, 2, 2);
	C.master_id = 7;
	C.master_addr = addr(7);
	mprobe_first_ms = 5;
	tick(1);
	CHK(alive_sends == 1 && boots == 1 && becomes == 0 && mprobe_first_ms == 0 && reconciles == 1,
		"a member with its master heard: beats, no election, the probe's first-miss cleared");
	CHK(C.pt.peers[0].col_synced && col_syncs == 1, "a peer first seen is sent the created set");
	CHK(C.st.role == PC_ROLE_MEMBER && C.st.node_id == 1 && C.st.master_id == 7 &&
		C.st.state == PC_NST_READY, "the published copy: member, node 1, master 7, READY");
	counters_reset();
	for (k = 0; k < 5; k++)
		tick(1);
	CHK(col_syncs == 1, "the set re-sent once in five beats");

	C.master_seen_ms = now + 1000 - 8000 + 1;
	counters_reset();
	tick(1);
	CHK(becomes == 0, "the master silent 7.999 s: no election");
	C.master_seen_ms = now + 1000 - 8000;
	lane_keep = 1;
	tick(1);
	CHK(becomes == 0, "8 s, but the lane still keeps it: no election");
	lane_keep = 0;
	mprobe_hold = 1;
	C.master_seen_ms = now + 1000 - 8000;
	tick(1);
	CHK(becomes == 0, "8 s, a probe holds the election: none");
	mprobe_hold = 0;
	self_no_promote = 1;
	C.master_seen_ms = now + 1000 - 8000;
	tick(1);
	CHK(becomes == 0, "8 s, NO_PROMOTE: none");
	self_no_promote = 0;
	C.master_seen_ms = now + 1000 - 8000;
	tick(1);
	CHK(becomes == 1 && become_founded == 0 && C.st.role == PC_ROLE_MASTER && C.st.master_id == 1,
		"8 s, the highest live address: promotes (not founded); published as master 1");

	world(PC_ROLE_MEMBER, 9);
	peer(0, 2, 2);
	C.master_id = 7;
	C.master_addr = addr(7);
	C.master_seen_ms = 0;
	lane_keep = 1;
	tick(1);
	CHK(becomes == 1, "the master's GOODBYE (seen 0): elects at once, the lane not asked");

	world(PC_ROLE_MEMBER, 9);
	peer(0, 2, 2);
	C.master_id = 7;
	node_st = PC_NST_CONNECTING;
	admitted_live = 1;
	C.master_seen_ms = now + 1000 - 8000;
	tick(1);
	CHK(becomes == 0 && joins == 0 && C.master_id == 7, "CONNECTING, an admitted peer live: waits");
	admitted_live = 0;
	C.master_seen_ms = now + 1000 - 8000;
	tick(1);
	CHK(becomes == 0 && joins == 1 && join_to == NULL && C.master_id == 0 && C.master_seen_ms == 0,
		"CONNECTING, master lost and no admitted peer: joins again, never promotes");

	printf("--- E: the tick - deferral and the standby\n");
	world(PC_ROLE_MEMBER, 1);
	peer(0, 2, 2);                     /* 10.0.0.2 is higher than this node */
	C.master_id = 7;
	C.master_seen_ms = now + 1000 - 8000;
	tick(1);
	CHK(becomes == 0 && C.master_seen_ms == now - 8000 + 1000,
		"a live higher address: defers, re-checks in a second");
	for (k = 1; k < 38; k++)
		tick(1);
	CHK(becomes == 0, "deferred 37 s: still waiting");
	tick(1);
	CHK(becomes == 1, "deferred 38 s (probe hold + master death) to one that never beacons: promotes");

	world(PC_ROLE_MEMBER, 1);
	peer(0, 2, 2);
	C.pt.peers[0].nstate = PC_NST_STALLED;
	C.master_seen_ms = now + 1000 - 8000;
	tick(1);
	CHK(becomes == 1, "the only higher one STALLED: not a candidate, this node promotes");

	world(PC_ROLE_MEMBER, 9);
	peer(0, 2, 2);
	C.map_valid = 1;
	C.map.backup_id = 2;
	C.master_seen_ms = now + 1000 - 8000;
	tick(1);
	CHK(becomes == 0 && C.master_seen_ms == now - 8000 + 1000,
		"the map's live standby is the candidate, though this address is higher");
	C.pt.peers[0].nstate = PC_NST_CONNECTING;
	tick(1);
	CHK(becomes == 1, "a CONNECTING standby is none: the highest address promotes");
	world(PC_ROLE_MEMBER, 1);
	peer(0, 2, 2);
	C.map_valid = 1;
	C.map.backup_id = 1;
	C.master_seen_ms = now + 1000 - 8000;
	tick(1);
	CHK(becomes == 1, "this node the standby: promotes over a higher address");

	/* /stats cluster.role says backup from this flag: it must be /members' test exactly -
	 * the valid map naming this node - never the node's own pick or a stale map */
	world(PC_ROLE_MEMBER, 9);
	peer(0, 2, 2);
	C.master_id = 7;
	C.master_addr = addr(7);
	C.map_valid = 1;
	C.map.backup_id = 1;
	tick(1);
	CHK(C.st.role == PC_ROLE_MEMBER && C.st.self_backup == 1,
		"the published copy: a member the valid map names as standby is the backup");
	C.map.backup_id = 2;
	C.master_seen_ms = now + 1000;
	tick(1);
	CHK(C.st.self_backup == 0, "the map names another node: not the backup");
	C.map_valid = 0;
	C.map.backup_id = 1;
	C.backup_id = 1;
	C.master_seen_ms = now + 1000;
	tick(1);
	CHK(C.st.self_backup == 0, "no valid map: not the backup, whatever the node's own pick says");
	C.backup_id = 0;

	printf("--- F: the tick - purge, master, joining\n");
	world(PC_ROLE_MASTER, 1);
	peer(0, 2, 2);
	peer(1, 3, 3);
	C.pt.peers[1].last_seen_ms = now + 1000 - PEER_PURGE_MS + 1;
	C.map_pub_ms = now + 1000 - 4999;
	tick(1);
	CHK(gones == 0 && stages == 0 && alive_sends == 1 && malive_sends == 1 && admit_ticks == 1 &&
		boots == 1, "a master beats both frames; 5.999 s silent kept, a map 4.999 s old not restaged");
	tick(1);
	CHK(gones == 1 && gone_p == &C.pt.peers[1] && gone_why == CLRES_GONE_SILENT && stages == 1 &&
		C.st.master_id == 1, "6 s silent: purged as silent; the map restaged at 5 s");
	C.pt.peers[1].node = 3;
	lane_keep = 1;
	counters_reset();
	tick(1);
	CHK(gones == 0, "silent, but its lane keeps it: kept");
	lane_keep = 0;

	world(PC_ROLE_JOINING, 1);
	C.join_deadline_ms = now;
	gate_blocks = 1;
	tick(0);
	CHK(join_reqs == 1 && join_to == NULL && C.join_deadline_ms == now + 1000 && becomes == 0,
		"a blank unicast node at its deadline: re-announces, a second more");
	gate_blocks = 0;
	C.master_id = 4;
	C.master_addr = from4;
	C.master_seen_ms = now;
	tick(0);
	CHK(join_reqs == 2 && join_to == &C.master_addr && becomes == 0,
		"a master beacons: ask it, do not found beside it");
	C.master_id = 0;
	settle_at = now + 1000 + 3000;
	tick(0);
	CHK(becomes == 0 && C.join_deadline_ms == settle_at, "a lower identity may found first: waits for it");
	settle_at = now + 1000;
	C.join_deadline_ms = now + 1000;
	tick(0);
	CHK(becomes == 1 && become_founded == 1, "nobody else: founds");
	world(PC_ROLE_JOINING, 1);
	C.join_deadline_ms = now + 10000;
	C.join_last_ms = now + 1000 - 1000;
	tick(0);
	CHK(join_reqs == 1 && join_to == NULL, "waiting, a second since the last ask: re-announces");

	printf("--- G: this node's own lateness\n");
	world(PC_ROLE_MEMBER, 9);
	peer(0, 2, 2);
	C.pt.peers[0].last_seen_ms = now - 100000;
	C.master_seen_ms = now;
	{
		unsigned long long late = pc_cluster_self_late();

		now += 4000;               /* + tick's 1 s: the loop ran 5 s late */
		C.master_seen_ms = now + 1000;
		tick(0);
		CHK(pc_cluster_self_late() == late + 1 && gones == 0,
			"a 5 s stall: counted, and a long-silent peer is not purged");
		for (k = 0; k < 4; k++) {
			C.master_seen_ms = now + 1000;
			tick(0);
		}
		CHK(gones == 0 && pc_cluster_self_late() == late + 1, "held for the stall's length");
		C.master_seen_ms = now + 1000;
		tick(0);
		CHK(gones == 1, "the hold run out: purged");
	}

	printf("%s (%d failure%s)\n", fails ? "FAIL" : "PASS", fails, fails == 1 ? "" : "s");
	return fails ? 1 : 0;
}

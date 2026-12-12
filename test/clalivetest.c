/* clalivetest.c - what this node says about itself (clalive.c): the feature bits each test hook
 * clears, the facts after the settings, the start kind's COLD window, and the ALIVE, MASTER_ALIVE,
 * JOIN_REQ and GOODBYE it sends, read back through the real clmemb parser. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/compat.h"
#include "compat/dprint.h"
#include "core/pcache_mem.h"
#include "alerts.h"
#include "ackstate.h"
#include "daemon.h"
#include "metrics.h"
#include "proto.h"
#include "pubsub.h"
#include "rdb.h"
#include "recover.h"
#include "store.h"
#include "upgrade.h"
#include "version.h"
#include "wal.h"
#include "cluster.h"
#include "clboot.h"
#include "clmemb.h"
#include "clmsg.h"
#include "clmesh.h"
#include "clpeers.h"
#include "clps.h"
#include "clsend.h"
#include "clterm.h"
#include "cltomb.h"
#include "clwire.h"
#include "clstate.h"
#include "clbeat.h"
#include "cldigest.h"
#include "clfigs.h"
#include "clrecwalk.h"
#include "clalive.h"
#include "cldegr.h"

/* S537: this node's loss list - deg_n entries, node 100 + i at 90 - i % 80 %, worst first as
 * cldeg_beat_list gives them (cllosstest covers the pick itself); the room it was offered */
static int deg_n, deg_room = -1, max_dgram;
int cldeg_beat_list(struct clmemb_loss *out, int room, int *total)
{
	int i, k = deg_n < room ? deg_n : room;

	deg_room = room;
	for (i = 0; i < k; i++) {
		out[i].node = (uint16_t)(100 + i);
		out[i].pct = (uint8_t)(90 - i % 80);
	}
	*total = deg_n;
	return k < 0 ? 0 : k;
}
int cl_max_datagram(void) { return max_dgram; }

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

extern int self_can_mail;
int put_facts(uint32_t *name, uint32_t *val, int at, int cap, int features);
int self_features(void);

/* ---- the stubs: every input the frames carry, each a distinct value ---- */
struct cl_state cl_C;
struct pcache_mem_info pcache_mem = { .tier = PCACHE_MEM_THP_ADVISE };
unsigned int pc_clients_open = 11, pc_resp_open = 12, pc_nat_bin_open = 13, pc_nat_resp_open = 14;
unsigned int self_entries_bias = 5;
int cl_unicast, self_freeze_marks, self_no_acks, self_no_autoscale, self_no_holdq, self_no_respmap;
int compat_log_level = L_NOTICE;

static long long now = 70000000, sent_ms;
static int recovered, boot_done, node_st = PC_NST_READY, acks_on = 1, resolves, progs;
static int beats_alive, beats_malive, marks_sent;
static unsigned long long durable;
static unsigned char last[CLMEMB_ALIVE_BUF];
static size_t last_n;
static int ctl_sends, seals;

long long cl_now_ms(void) { return now; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
long pc_recovered_records(void) { return recovered; }
int clboot_done(const struct clboot *b) { (void)b; return boot_done; }
int pc_node_state(void) { return node_st; }
int pc_node_reason(void) { return 3; }
uint64_t config_digest(void) { return 0x1111222233334444ull; }
uint64_t config_digest2(void) { return 0x5555666677778888ull; }
int pc_cluster_epoch(void) { return 2; }
int pc_cluster_epoch_max(void) { return 3; }
uint32_t pc_upg_fact(void) { return 0xabcd; }
uint32_t pc_store_autoscale_sig(int *n) { (void)n; return 0x5151; }
unsigned int self_free_mb(void) { return 101; }
unsigned int self_total_mb(void) { return 202; }
unsigned int self_live_kb(void) { return 303; }
unsigned int self_entries(void) { return 40; }
unsigned long long pc_lamport_now(void) { return 0x0102030405ull; }
int rec_sole_witness(void) { return 6; }
void pc_alerts_link_state(int *pct, int *level) { *pct = 42; *level = 1; }
long pc_metrics_uptime(void) { return 3600; }
int clps_rx_port(void) { return 7001; }
uint64_t pc_pubsub_interest_version(void) { return 77; }
void self_cols(struct clmemb_col *cols, int *ncols, int *ntotal) { (void)cols; *ncols = 0; *ntotal = 0; }
unsigned long long pc_rdb_safe_marker(void) { return 9; }
unsigned long long pc_wal_durable_seq(unsigned long long marker) { return marker * 10; }
void pc_ack_synced(uint64_t d) { durable = d; }
int pc_ack_enabled(void) { return acks_on; }
int pc_ack_slice(uint64_t *oid, uint32_t *incarn, uint64_t *mark, int max, int *nspaces)
{
	(void)max;
	oid[0] = 0xaa;
	incarn[0] = 2;
	mark[0] = 500;
	*nspaces = 4;
	marks_sent++;
	return 1;
}
uint64_t freeze_mark(uint64_t oid, uint32_t incarn, uint64_t mark) { (void)oid; (void)incarn; (void)mark; return 1; }
uint32_t pc_term_current(void) { return 17; }
uint64_t member_digest(void) { return 0xd1d2d3d4ull; }
void clmesh_resolve_soon(void) { resolves++; }
void prog(int what) { progs += what == PC_PROG_PUMP; }
long long clwire_sent_ms(const struct clwire *w) { (void)w; return sent_ms; }
void clwire_mark_sent(struct clwire *w, long long t) { (void)w; sent_ms = t; }
void clwire_beat_store(struct clwire *w, int which, const unsigned char *src, size_t n)
{
	(void)w; (void)n;
	if (which == CLWIRE_ALIVE)
		beats_alive += src != NULL;
	else
		beats_malive += src ? 1 : -100;
}
int ctl_send(const unsigned char *pt, size_t n)
{
	memcpy(last, pt, n < sizeof last ? n : sizeof last);
	last_n = n;
	ctl_sends++;
	return 0;
}
int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	(void)to;
	memcpy(last, pt, n < sizeof last ? n : sizeof last);
	last_n = n;
	seals++;
	return 0;
}

static int fact(const uint32_t *name, const uint32_t *val, int n, uint32_t key, uint32_t *out)
{
	int i;

	for (i = 0; i < n; i++)
		if (name[i] == key) {
			*out = val[i];
			return 1;
		}
	return 0;
}

/* the test's own reading of PC_BUILD_REV: 7 hex digits, or none */
static int rev_hex(void)
{
	const char *r = PC_BUILD_REV;
	int i;

	for (i = 0; i < 7; i++)
		if (!((r[i] >= '0' && r[i] <= '9') || (r[i] >= 'a' && r[i] <= 'f')))
			return 0;
	return 1;
}

int main(void)
{
	static const int base = CLMEMB_FEAT_TYPES2 | CLMEMB_FEAT_HREAD | CLMEMB_FEAT_SLOCK |
		CLMEMB_FEAT_STAGE;
	uint32_t name[16], val[16], v;
	struct clmemb_alive a;
	struct pc_cfgsig sig[2];
	int n;

	printf("--- A: the feature bits\n");
	CHK(self_features() == (base | CLMEMB_FEAT_RESPMAP | CLMEMB_FEAT_HOLDQ | CLMEMB_FEAT_AUTOSCALE),
		"types2, hread, slock, stage, respmap, holdq, autoscale (0x%x)", self_features());
	self_no_respmap = 1;
	CHK(!(self_features() & CLMEMB_FEAT_RESPMAP), "NO_RESPMAP clears respmap");
	self_no_respmap = 0;
	self_no_holdq = 1;
	CHK(!(self_features() & CLMEMB_FEAT_HOLDQ), "NO_HOLDQ clears holdq");
	self_no_holdq = 0;
	self_no_autoscale = 1;
	CHK(self_features() == (base | CLMEMB_FEAT_RESPMAP | CLMEMB_FEAT_HOLDQ),
		"NO_AUTOSCALE clears autoscale, nothing else");
	self_no_autoscale = 0;
	self_can_mail = 1;
	CHK(self_features() & CLMEMB_FEAT_MAILER, "a node that can mail says so");
	self_can_mail = 0;

	printf("--- B: the facts\n");
	n = put_facts(name, val, 2, 16, self_features());
	CHK(n == 2 + PC_CL_NFACTS + 1 + rev_hex() && name[2] == PC_FACT_VERSION &&
		val[2] == ((uint32_t)PC_VERSION_TWEAK << 24 | (uint32_t)PC_VERSION_MAJOR << 16 |
		(uint32_t)PC_VERSION_MINOR << 8 | (uint32_t)PC_VERSION_PATCH),
		"after the settings: the version first (%d facts)", n - 2);
	CHK(fact(name, val, n, PC_FACT_EPOCHS, &v) && v == ((uint32_t)PC_CL_EPOCH_MIN << 8 | 3) &&
		fact(name, val, n, PC_FACT_FEATURES, &v) && v == (uint32_t)self_features() &&
		fact(name, val, n, PC_FACT_UPGRADE, &v) && v == 0xabcd &&
		fact(name, val, n, PC_FACT_AUTOSCALE, &v) && v == 0x5151,
		"the epochs (oldest << 8 | newest), the features, the upgrade word, the autoscale digest");
	CHK(!rev_hex() || (fact(name, val, n, PC_FACT_REV, &v) && v < (1u << 28)),
		"the build's 7-hex-digit rev as a word, when it has one");
	n = put_facts(name, val, 0, 16, base);
	CHK(!fact(name, val, n, PC_FACT_AUTOSCALE, &v), "no autoscale feature: no digest");
	n = put_facts(name, val, 12, 16, self_features());
	CHK(n == 12 + PC_CL_NFACTS && name[15] == PC_FACT_UPGRADE, "the four facts fill the frame: "
		"no spare slot, no digest or rev");
	CHK(put_facts(name, val, 13, 16, base) == 13, "no room for the four: none at all");

	printf("--- C: the start kind\n");
	node_st = PC_NST_RECOVERING;
	CHK(self_start_kind() == PC_START_COLD && C.ready_ms == 0, "not READY yet: COLD");
	node_st = PC_NST_READY;
	CHK(self_start_kind() == PC_START_COLD && C.ready_ms == now, "READY: still COLD, the "
		"window starts");
	now += BACKFILL_SENDER_HOLDOFF_MS - 1;
	CHK(self_start_kind() == PC_START_COLD, "1 ms before BACKFILL_SENDER_HOLDOFF_MS: COLD");
	now += 1;
	CHK(self_start_kind() == PC_START_ESTABLISHED, "then ESTABLISHED");
	C.ready_ms = 0;
	boot_done = 1;
	CHK(self_start_kind() == PC_START_ESTABLISHED, "a bootstrap pulled and READY: ESTABLISHED");
	recovered = 1;
	CHK(self_start_kind() == PC_START_RECOVERED, "a WAL replayed: RECOVERED, whatever else");
	recovered = 0;

	printf("--- D: the ALIVE\n");
	C.node_id = 7;
	C.cfg_mode = 2;
	C.cfg_eager = 1;
	C.cfg_client_port = 6379;
	C.cfg_resp_port = 6380;
	C.cfg_http_port = 8080;
	C.self_incarn = 0x99;
	C.self_ident[0] = 0x5e;
	C.role = PC_ROLE_MEMBER;
	memset(sig, 0, sizeof sig);
	snprintf(sig[0].name, sizeof sig[0].name, "wal.fsync");
	sig[0].name_h = 0x100;
	sig[0].val_h = 0x200;
	snprintf(sig[1].name, sizeof sig[1].name, "x.writes");
	sig[1].name_h = 0x101;
	sig[1].val_h = 0x201;
	pc_cluster_set_cfgsig(sig, 2);
	send_alive();
	memset(&a, 0, sizeof a);
	CHK(ctl_sends == 1 && last[0] == M_ALIVE && clmemb_alive_parse(last, last_n, &a),
		"sent to the fleet, %zu bytes, parsed back", last_n);
	CHK(a.node == 7 && a.free_mb == 101 && a.total_mb == 202 && a.live_kb == 303 && a.mode == 2 &&
		a.eager == 1 && a.cfg_digest == 0x1111222233334444ull && a.client_port == 6379,
		"its id, sizes, collection config and client port");
	CHK(a.ident && a.ident[0] == 0x5e && a.incarn == 0x99 && a.entries == 45 &&
		a.lamport == 0x0102030405ull && a.nstate == PC_NST_READY && a.epoch == 2 &&
		a.sole_witness == 6, "identity, incarnation, entries with the test bias, the clock, "
		"state, epoch, sole witness");
	CHK(a.features == self_features() && (a.have & CLMEMB_A_FEAT32) && a.features32 == ((uint32_t)a.features |
		CLMEMB_F32_ACKS) && a.nmarks == 1 && a.nspaces == 4 && a.marks[0].oid == 0xaa &&
		a.marks[0].mark == 500 && a.link_pct == 42 && a.link_level == 1,
		"features, the ACKS bit and a slice of marks, the link");
	CHK(a.nreason == 3 && a.mem_tier == PCACHE_MEM_THP_ADVISE && a.resp_port == 6380 &&
		a.start_kind == PC_START_ESTABLISHED && a.http_port == 8080 && a.uptime_s == 3600 &&
		a.cl_open == 11 && a.cl_resp == 12 && a.cl_bin == 13 && a.cl_nresp == 14 &&
		a.ps_port == 7001 && a.ps_interest == 77 && a.cfg_digest2 == 0x5555666677778888ull,
		"reason, memory tier, doors, start kind, uptime, open clients, the relay port, "
		"the second digest");
	CHK(a.ncfg >= 2 + PC_CL_NFACTS && a.cfg_name[0] == 0x100 && a.cfg_val[1] == 0x201 &&
		a.cfg_name[2] == PC_FACT_VERSION, "the settings, then the facts");
	CHK(durable == 90 && beats_alive == 1 && beats_malive == -100 && sent_ms == now &&
		C.st.hb_sent == 1, "the durable point confirmed first; the watchdog's copy kept, a "
		"member's stale beacon cleared");
	self_no_acks = 1;
	send_alive();
	clmemb_alive_parse(last, last_n, &a);
	CHK((a.have & CLMEMB_A_FEAT32) && !(a.features32 & CLMEMB_F32_ACKS) && a.nmarks == 0 && marks_sent == 1,
		"NO_ACKS: the ext group without ACKS or marks");
	self_no_acks = 0;
	self_freeze_marks = 1;
	send_alive();
	clmemb_alive_parse(last, last_n, &a);
	CHK(a.marks[0].mark == 1, "FREEZE_MARKS: the frozen mark sent");
	self_freeze_marks = 0;
	{
		struct pc_cfgsig e = sig[1];

		e.val_h = 0x999;
		pc_cluster_set_cfgsig_one(&e);
		snprintf(e.name, sizeof e.name, "nope");
		e.val_h = 0x111;
		pc_cluster_set_cfgsig_one(&e);
		send_alive();
		clmemb_alive_parse(last, last_n, &a);
		CHK(a.cfg_val[1] == 0x999 && a.cfg_val[0] == 0x200, "a reloaded setting: its value "
			"replaced in place; an unknown name changes nothing");
	}

	printf("--- E: the beacon, the join, the goodbye\n");
	C.role = PC_ROLE_MASTER;
	{
		struct clmemb_malive mm;
		pc_addr to;

		ctl_sends = 0;
		beats_malive = 0;              /* D's four member beats cleared it four times */
		send_master_alive();
		memset(&mm, 0, sizeof mm);
		CHK(ctl_sends == 1 && last[0] == M_MASTER_ALIVE && clmemb_malive_parse(last, last_n, &mm) &&
			mm.node == 7 && mm.members == 1 && mm.member_digest == 0xd1d2d3d4ull &&
			mm.term == 17 && mm.epoch == 2 && mm.committed == 2 && mm.free_mb == 101 &&
			mm.cfg_digest2 == 0x5555666677778888ull && beats_malive == 1,
			"the master's beacon: id, members, digest, term, epochs; kept for the watchdog");
		pc_addr_from_v4(&to, htonl(0x0a000009u), 6480);
		send_master_alive_to(&to);
		CHK(seals == 1 && ctl_sends == 1 && beats_malive == 1, "to one joiner: sealed to it, "
			"not kept");
	}
	{
		struct clmemb_joinreq jq;

		C.join_tok = 0x4242;
		C.proposed_id = 12;
		C.cfg_wal = 1;
		cl_unicast = 1;
		send_join_req(NULL);
		CHK(ctl_sends == 2 && resolves == 1 && C.st.joins == 1 && C.join_last_ms == now &&
			clmemb_joinreq_parse(last, last_n, &jq) && jq.tok == 0x4242 && jq.proposed == 12 &&
			jq.incarn == 0x99 && jq.wal == 2 && jq.epoch == 2 && jq.mode == 2 &&
			jq.cfg_digest2 == 0x5555666677778888ull && jq.ident[0] == 0x5e,
			"a join to the fleet: unicast re-resolves its seeds; token, proposal, incarnation, "
			"WAL posture, epoch, both digests");
		C.cfg_wal = 0;
		send_join_req(&C.self_addr);
		clmemb_joinreq_parse(last, last_n, &jq);
		CHK(seals == 2 && jq.wal == 1, "to one address: sealed to it; no WAL says 1");
	}
	{
		int node, have;
		unsigned int inc;

		send_goodbye();
		CHK(last[0] == M_GOODBYE && clmemb_goodbye_parse(last, last_n, &node, &inc, &have) &&
			node == 7 && inc == 0x99 && have, "the goodbye: its id and incarnation");
	}

	printf("--- F: the beat between long duties\n");
	ctl_sends = 0;
	sent_ms = now - 999;
	beat_pump();
	CHK(ctl_sends == 0 && progs == 1, "under a second since the last: the progress clock only");
	sent_ms = now - 1000;
	beat_pump();
	CHK(ctl_sends == 2, "a master: its ALIVE and its beacon");
	C.role = PC_ROLE_MEMBER;
	sent_ms = now - 1000;
	beat_pump();
	CHK(ctl_sends == 3, "a member: its ALIVE");
	C.role = PC_ROLE_JOINING;
	sent_ms = now - 1000;
	beat_pump();
	CHK(ctl_sends == 3, "a joiner: nothing");

	printf("--- G: S537 - the beat's number and the loss list, inside max_datagram\n");
	{
		uint32_t s1;
		size_t l0;
		int big;

		C.role = PC_ROLE_MEMBER;
		deg_n = 0;
		ctl_sends = 0;
		send_alive();
		memset(&a, 0, sizeof a);
		CHK(clmemb_alive_parse(last, last_n, &a) && (a.have & CLMEMB_A_SEQ) && a.beat_seq &&
			(a.have & CLMEMB_A_LOSS) && a.nloss == 0 && a.loss_total == 0,
			"a beat carries its number (%u) and an empty loss list on a healthy fleet",
			a.beat_seq);
		s1 = a.beat_seq;
		l0 = last_n;
		send_alive();
		CHK(clmemb_alive_parse(last, last_n, &a) && a.beat_seq == s1 + 1,
			"the next beat's number is one up (%u -> %u): a peer counts the gaps", s1,
			a.beat_seq);
		deg_n = 3;
		send_alive();
		CHK(clmemb_alive_parse(last, last_n, &a) && a.nloss == 3 && a.loss_total == 3 &&
			a.loss[0].node == 100 && a.loss[0].pct == 90 && a.loss[2].node == 102,
			"three lossy peers: three entries of 3 bytes, worst first");
		/* everything lossy: 200 peers - the list is clipped to what fits sealed in the default
		 * 1,232 bytes, and never past 64 */
		deg_n = 200;
		max_dgram = 0;
		send_alive();
		big = clmemb_alive_parse(last, last_n, &a);
		CHK(big && a.loss_total == 200 && a.nloss <= 64 && a.nloss > 0 &&
			last_n + CLMEMB_SEALED_OVER <= 1232,
			"200 lossy peers: %d entries ride (of 200), the frame %zu bytes + %d sealed <= 1232",
			a.nloss, last_n, CLMEMB_SEALED_OVER);
		/* room for exactly ten entries past the empty-list frame (l0, below) */
		max_dgram = (int)l0 + CLMEMB_SEALED_OVER + 10 * CLMEMB_LOSS_LEN + 2;
		send_alive();
		CHK(clmemb_alive_parse(last, last_n, &a) &&
			last_n + CLMEMB_SEALED_OVER <= (size_t)max_dgram && a.loss_total == 200 &&
			a.nloss == 10,
			"max_datagram %d: %d entries (10 fit), %zu + %d inside it - the beat never needs "
			"the lane", max_dgram, a.nloss, last_n, CLMEMB_SEALED_OVER);
		max_dgram = (int)l0 + CLMEMB_SEALED_OVER - 1;
		send_alive();
		CHK(clmemb_alive_parse(last, last_n, &a) && a.nloss == 0 && a.loss_total == 200,
			"no room at all: no entry rides, the total still says 200");
		max_dgram = 9000;
		send_alive();
		CHK(clmemb_alive_parse(last, last_n, &a) && a.nloss == 64 && deg_room == 64,
			"a large max_datagram: still 64 at most (offered %d)", deg_room);
		deg_n = 0;
		max_dgram = 0;
	}

	printf("clalivetest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

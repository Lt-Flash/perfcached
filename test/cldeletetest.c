/* cldeletetest.c - the deletes on the peer plane (cldelete.c): a delete's numbering, the group
 * or per-peer send and its size bound, and a peer's tombstone applied, over stubbed store calls. */
#include <arpa/inet.h>
#include <stdio.h>
#include <string.h>
#include "compat/compat.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "wal.h"
#include "ackstate.h"
#include "fnv1a.h"
#include "cluster.h"
#include "clfwd.h"
#include "clmsg.h"
#include "clorder.h"
#include "clretain.h"
#include "clsend.h"
#include "clwire.h"
#include "clstate.h"
#include "clreq.h"
#include "cldelete.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

void pc_cluster_set_data_multicast(int on);
void pc_delete_originate(const char *col, size_t collen, const char *key,
		size_t klen, unsigned long long ver, int removed);
void pc_cluster_note_expired(int slot, const char *key, int klen,
		unsigned long long ver, int keep);

/* ---- the stubs: the cluster's globals, the store, the WAL, the sends ---- */
struct cl_state cl_C;
int cl_unicast, cl_max_dgram;

static unsigned long long lamport = 1000, observed;
static int acks_gate = 1, seal_fail_mcast, seals_mcast, seals_peer, removes;
static int wal_dels, wal_dels_n, acks, neg_num, neg_exp, neg_plain, neg_keep, expiries;
static unsigned long long last_ver, last_seq, last_ws_acked, wal_seq = 40;
static uint64_t last_oid;
static uint32_t last_incarn;
static char last_col[300];
static unsigned char sent[CLFWD_TOMB_MAX];
static size_t sent_n;
static char fake_ht[8];

unsigned long long pc_lamport_tick(void) { return ++lamport; }
void pc_lamport_observe(unsigned long long seen) { observed = seen; }
long long cl_now_ms(void) { return 5000000; }
int pc_cluster_acks_gate(int *lack, int max, int *nlack)
{
	(void)lack; (void)max; (void)nlack;
	return acks_gate;
}

int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	if (to == &C.mcast_dst) {
		seals_mcast++;
		if (seal_fail_mcast)
			return -1;
	} else
		seals_peer++;
	memcpy(sent, pt, n);
	sent_n = n;
	return 0;
}

void neg_set_ver_num(const char *col, size_t cn, const char *key, size_t kn, int ms,
		unsigned long long ver, const struct clfwd_tomb_num *num)
{
	(void)col; (void)cn; (void)key; (void)kn; (void)ms;
	neg_num++;
	last_ver = ver;
	last_seq = num ? num->seq : 0;
}

void neg_set_ver_expiry(const char *col, size_t cn, const char *key, size_t kn, int ms,
		unsigned long long ver, int keep)
{
	(void)col; (void)cn; (void)key; (void)kn; (void)ms; (void)ver;
	neg_exp++;
	neg_keep = keep;
}

void pc_neg_set_ver(const char *col, size_t cn, const char *key, size_t kn, int ms,
		unsigned long long ver)
{
	(void)col; (void)cn; (void)key; (void)kn; (void)ms; (void)ver;
	neg_plain++;
}

int pc_ack_applied(uint64_t oid, uint32_t incarn, uint64_t seq, uint64_t walseq)
{
	acks++;
	last_oid = oid;
	last_incarn = incarn;
	last_seq = seq;
	last_ws_acked = walseq;
	return 0;
}

unsigned long long pc_wal_del_n(const char *col, const char *key, int klen,
		unsigned long long ver, uint64_t oid, uint32_t incarn, uint64_t seq)
{
	(void)key; (void)klen; (void)ver; (void)oid; (void)incarn; (void)seq;
	snprintf(last_col, sizeof last_col, "%s", col);
	wal_dels_n++;
	return ++wal_seq;
}

void pc_wal_del(const char *col, const char *key, int klen)
{
	(void)key; (void)klen;
	snprintf(last_col, sizeof last_col, "%s", col);
	wal_dels++;
}

pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	return nlen == 3 && !memcmp(name, "col", 3) ? (pcache_htable_t *)fake_ht : NULL;
}

pcache_htable_t *pc_store_del_order(pcache_htable_t *ht, pcache_htable_t **second)
{
	*second = NULL;
	return ht;
}

int clorder_del(pcache_htable_t *ht, pcache_htable_t *shadow, const str *k,
		unsigned long long ver)
{
	(void)ht; (void)shadow; (void)k; (void)ver;
	return removes;
}

int pc_store_count(void) { return 2; }
int pc_store_live(int i) { return i == 1; }
pcache_htable_t *pc_store_ht(int i) { (void)i; return (pcache_htable_t *)fake_ht; }
int pc_store_eager_enabled(pcache_htable_t *ht) { (void)ht; return 1; }
const char *pc_store_name(int i) { (void)i; return "col"; }

void clretain_note_expiry(const char *col, size_t cn, const char *key, size_t kn,
		uint64_t ver, unsigned int now_s, int keep)
{
	(void)col; (void)cn; (void)key; (void)kn; (void)keep;
	expiries++;
	last_ver = ver;
	CHK(now_s == 5000, "the expiry is stamped in seconds of the cluster clock (%u)", now_s);
}

/* a tombstone as a peer would send it */
static size_t tomb(unsigned char *buf, const char *col, const char *key, uint64_t ver,
		unsigned int flags, uint64_t seq)
{
	struct clfwd_key k = { col, (unsigned int)strlen(col), key, (unsigned int)strlen(key) };
	struct clfwd_tomb_num num = { 0xabcdull, 7, seq };

	return clfwd_tomb_build_n(buf, M_TOMBSTONE, &k, ver, flags, &num);
}

int main(void)
{
	static char big[2000];
	unsigned char buf[CLFWD_TOMB_MAX];
	struct clfwd_key fk;
	struct clfwd_tomb_num num;
	uint64_t ver;
	unsigned int tf;
	size_t n;
	int i;

	memset(big, 'k', sizeof big);
	for (i = 0; i < 16; i++)
		C.self_ident[i] = (unsigned char)(i + 1);
	C.self_incarn = 9;
	C.tombstone_ms = 60000;
	C.pt.n_peers = 3;
	for (i = 0; i < 3; i++)
		pc_addr_from_v4(&C.pt.peers[i].addr, htonl(0x0a000001u + (unsigned)i), 6480);

	printf("--- A: a delete with the cluster off\n");
	pc_delete_originate("col", 3, "k", 1, 0, 1);
	CHK(wal_dels == 1 && wal_dels_n == 0 && C.tomb_seq == 0 && seals_peer + seals_mcast == 0,
		"logged as an unnumbered delete, nothing numbered or sent");
	pc_delete_originate("col", 3, "k", 1, 0, 0);
	CHK(wal_dels == 1, "nothing removed: nothing logged");

	printf("--- B: numbering, and the group send\n");
	C.enabled = 1;
	pc_delete_originate("col", 3, "k1", 2, 0, 1);
	CHK(C.tomb_seq == 1 && last_seq == 1 && last_incarn == 9 &&
		last_oid == fnv1a64(C.self_ident, 16), "seq 1 in (identity hash, incarnation 9)");
	CHK(wal_dels_n == 1 && last_ws_acked == wal_seq && acks == 1,
		"logged with its number, and acked at the WAL seq the log returned (%llu)",
		last_ws_acked);
	CHK(seals_mcast == 1 && seals_peer == 0 && C.st.tomb_group == 1 && C.st.tomb_dgrams == 1 &&
		C.st.tomb_sent == 1, "once to the group: group 1, datagrams 1, sent 1");
	CHK(clfwd_tomb_parse_n(sent, sent_n, &fk, &ver, &tf, &num) && ver == lamport &&
		num.seq == 1 && num.incarn == 9 && (tf & CLFWD_TOMB_F_NUMBERED),
		"the frame: a fresh tick (%llu), numbered seq 1", (unsigned long long)ver);
	pc_delete_originate("col", 3, "k1", 2, 77, 1);
	CHK(C.tomb_seq == 2 && last_seq == 2 && last_ver == 77,
		"the next is seq 2, and a given version is kept (%llu)", last_ver);

	printf("--- C: when it goes one copy a peer\n");
	seals_mcast = seals_peer = 0;
	pc_delete_originate("c", 1, big, 1287, 5, 1);
	CHK(seals_mcast == 1 && seals_peer == 0, "33 + 1 + 1287 = 1321 bytes + header and tag "
		"fill 1400 exactly: the group (%zu)", sent_n);
	pc_delete_originate("c", 1, big, 1288, 5, 1);
	CHK(seals_mcast == 1 && seals_peer == 3 && C.st.tomb_dgrams == 2 + 1 + 3,
		"one byte more: one copy to each of the 3 peers (dgrams %llu)",
		(unsigned long long)C.st.tomb_dgrams);
	cl_max_dgram = 9000;
	seals_peer = 0;
	pc_delete_originate("c", 1, big, 1288, 5, 1);
	CHK(seals_mcast == 2 && seals_peer == 0, "with max_datagram 9000 the same goes to the group");
	cl_max_dgram = 0;
	acks_gate = 0;
	pc_delete_originate("col", 3, "k", 1, 5, 1);
	CHK(seals_mcast == 2 && seals_peer == 3, "the fleet not confirming: per peer");
	acks_gate = 1;
	seal_fail_mcast = 1;
	seals_peer = 0;
	pc_delete_originate("col", 3, "k", 1, 5, 1);
	CHK(seals_mcast == 3 && seals_peer == 3, "the group seal failing: per peer too");
	seal_fail_mcast = 0;
	pc_cluster_set_data_multicast(0);
	seals_peer = 0;
	pc_delete_originate("col", 3, "k", 1, 5, 1);
	CHK(seals_mcast == 3 && seals_peer == 3, "data_multicast off: per peer");
	pc_cluster_set_data_multicast(1);
	cl_unicast = 1;
	seals_peer = 0;
	pc_delete_originate("col", 3, "k", 1, 5, 1);
	CHK(seals_mcast == 3 && seals_peer == 3, "unicast discovery: per peer");
	cl_unicast = 0;
	n = C.tomb_seq;
	pc_delete_originate("col", 256, "k", 1, 5, 1);
	CHK(C.tomb_seq == n && wal_dels == 2, "a name over 255: not numbered, logged plain");

	printf("--- D: a peer's tombstone applied\n");
	wal_dels = wal_dels_n = acks = neg_num = 0;
	memset(buf, 0, sizeof buf);
	CHK(handle_tombstone(buf, 2) == 0 && C.st.tomb_applied == 0, "a cut frame: nothing applied");
	removes = 1;
	n = tomb(buf, "col", "key", 500, 0, 0);
	CHK(handle_tombstone(buf, n) == 1 && neg_plain == 1 && observed == 500 && wal_dels == 1 &&
		!strcmp(last_col, "col") && C.st.tomb_applied == 1,
		"unnumbered, a copy went: plain mark, version observed, logged, 1");
	removes = 0;
	CHK(handle_tombstone(buf, n) == 0 && wal_dels == 1, "unnumbered, no copy: not logged, 0");
	removes = 1;
	n = tomb(buf, "col", "key", 600, 0, 3);
	CHK(handle_tombstone(buf, n) == 0 && neg_num == 1 && wal_dels_n == 1 && acks == 1 &&
		last_seq == 3 && last_oid == 0xabcd && last_incarn == 7 && last_ws_acked == wal_seq,
		"numbered: numbered mark, logged and acked with the origin's number, 0 even with a "
		"copy removed");
	removes = 0;
	n = tomb(buf, "zzz", "key", 601, 0, 4);
	CHK(handle_tombstone(buf, n) == 0 && wal_dels_n == 2 && acks == 2 && !strcmp(last_col, "zzz"),
		"numbered, no such collection: still logged and acked");
	n = tomb(buf, "col", "key", 700, CLFWD_TOMB_F_EXPIRY | CLFWD_TOMB_F_KEEP, 0);
	CHK(handle_tombstone(buf, n) == 0 && neg_exp == 1 && neg_keep == 1,
		"an expiry with KEEP: the expiry mark, keep 1");
	observed = 0;
	n = tomb(buf, "col", "key", 0, CLFWD_TOMB_F_EXPIRY, 0);
	CHK(handle_tombstone(buf, n) == 0 && neg_exp == 2 && neg_keep == 0 && observed == 0,
		"an expiry without, version 0: keep 0, nothing observed");

	printf("--- E: an expiry retained\n");
	C.cfg_eager = 1;
	pc_cluster_note_expired(1, "k", 1, 900, 0);
	CHK(expiries == 1 && last_ver == 900, "eager, live slot: retained at the reaped version");
	pc_cluster_note_expired(0, "k", 1, 900, 0);
	pc_cluster_note_expired(2, "k", 1, 900, 0);
	pc_cluster_note_expired(1, "k", 1, 0, 0);
	C.cfg_eager = 0;
	pc_cluster_note_expired(1, "k", 1, 900, 0);
	CHK(expiries == 1, "a dead slot, a slot past the end, version 0, or not eager: nothing");

	printf("cldeletetest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

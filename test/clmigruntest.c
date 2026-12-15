/* clmigruntest.c - the migration's walk (clmigrun.c): the coldest-first age threshold, the shard
 * cursor per peer slot, the repair copy's filters, the bulk offer, what "clean" says, and what
 * the pump's ack window still does while a target never acks. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include "compat/compat.h"
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "store.h"
#include "cluster.h"
#include "clane.h"
#include "clbulk.h"
#include "clpeers.h"
#include "clstate.h"
#include "clmigrun.h"
#include "clrecwalk.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, three collections, the records the walk hands ---- */
struct cl_state cl_C;
unsigned int self_mig_scan_recs;
long long self_walk_nomem_until;
int compat_log_level = L_NOTICE;

struct rec { const char *key; int vlen; unsigned int wtick, expires; unsigned char rflags; };
static struct rec recs[8];
static int nrecs, walks_from, walks_plain, removes, offers, accept_offer, offer_kind;
static unsigned int cursor_in, cursor_out, offer_recs;
static long long now = 7000000;
static int clock_step, drains, expires;
static char hts[3];
static char big[PC_MAX_FWD_VAL + 100];
static char walked[64];

/* the pump's section lets the clock run: each read moves it on, so the window's deadline comes */
long long cl_now_ms(void) { return now += clock_step; }
unsigned int compat_ticks(void) { return 10000; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
void beat_pump(void) {}
int drain_dgrams(void) { drains++; return 0; }
void expire_pending(void) { expires++; }
int drain_lane(void) { return 0; }
int clane_rx_fd(void) { return -1; }
int addr_eq(const pc_addr *a, const pc_addr *b) { return !memcmp(a, b, sizeof *a); }
int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n) { (void)to; (void)pt; (void)n; return 0; }
int rec_held(unsigned int wtick) { return wtick == 4444; }
int pc_cluster_replicas(void) { return 0; }
int pc_spread_in_set(unsigned slot, int node_id, int k) { (void)slot; (void)node_id; (void)k; return 1; }
int pc_shard_owner(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)klen;
	return key[0] == 'a' ? 3 : 9;
}
void pc_loc_set(const char *col, size_t collen, const char *key, size_t klen, int node)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)node;
}
void pc_wal_del(const char *col, const char *key, int klen) { (void)col; (void)key; (void)klen; }
int pcache_ht_remove(pcache_htable_t *ht, const str *key) { (void)ht; (void)key; removes++; return 0; }

/* collection 0 "p": proxy and eager; 1 "s": shard; 2 "q": proxy, not live */
int pc_store_count(void) { return 3; }
int pc_store_live(int i) { return i != 2; }
pcache_htable_t *pc_store_ht(int i) { return (pcache_htable_t *)&hts[i]; }
pcache_htable_t *pc_store_find(const char *name, size_t nlen) { (void)name; (void)nlen; return (pcache_htable_t *)&hts[0]; }
const char *pc_store_name(int i) { static const char *n[] = { "p", "s", "q" }; return n[i]; }
int pc_store_proxy_enabled(pcache_htable_t *ht) { return (char *)ht != &hts[1]; }
int pc_store_shard_enabled(pcache_htable_t *ht) { return (char *)ht == &hts[1]; }
int pc_store_eager_enabled(pcache_htable_t *ht) { return (char *)ht == &hts[0]; }

int clbulk_offer(struct clbulk *b, unsigned char *buf, size_t len, unsigned int n, int kind,
		const pc_addr *to)
{
	(void)b; (void)len; (void)to;
	offers++;
	offer_recs = n;
	offer_kind = kind;
	if (accept_offer)
		free(buf);
	return accept_offer;
}

static int hand(pcache_htable_t *ht, pcache_iter_meta_cb cb, void *ctx)
{
	size_t w = strlen(walked);
	int i;

	walked[w] = "psq"[(char *)ht - hts];
	walked[w + 1] = 0;
	for (i = 0; i < nrecs; i++) {
		struct pcache_rec_meta mt = { recs[i].expires, recs[i].wtick, recs[i].rflags, 1 };
		str k = { (char *)recs[i].key, (int)strlen(recs[i].key) };
		str v = { big, recs[i].vlen };

		if (cb(&k, &v, &mt, ctx) < 0)
			break;
	}
	return 0;
}

int pcache_ht_iter_meta(pcache_htable_t *ht, pcache_iter_meta_cb cb, void *ctx)
{
	walks_plain++;
	return hand(ht, cb, ctx);
}

int pcache_ht_iter_meta_from(pcache_htable_t *ht, unsigned int *cursor, pcache_iter_meta_cb cb,
		void *ctx)
{
	walks_from++;
	cursor_in = *cursor;
	*cursor = cursor_out;
	return hand(ht, cb, ctx);
}

static void set(int i, const char *key, int vlen, unsigned int wtick, unsigned int expires,
		unsigned char rflags)
{
	recs[i].key = key;
	recs[i].vlen = vlen;
	recs[i].wtick = wtick;
	recs[i].expires = expires;
	recs[i].rflags = rflags;
}

static void reset(void)
{
	walks_from = walks_plain = removes = offers = 0;
	walked[0] = 0;
}

int main(void)
{
	struct peer *to = &C.pt.peers[0], other;
	unsigned int cur = 0;
	int clean = -1;

	pc_addr_from_v4(&to->addr, htonl(0x0a000003u), 6480);
	to->node = 3;
	C.pt.n_peers = 1;

	printf("--- A: the walk and the slot\n");
	other = *to;
	CHK(!mig_slot_moved(to, 3, &other.addr), "the same node at the same address: not moved");
	CHK(mig_slot_moved(to, 4, &other.addr), "another node in the slot: moved");
	other.addr.in4.sin_port = htons(6481);
	CHK(mig_slot_moved(to, 3, &other.addr), "the same node at another address: moved");
	CHK(cl_walk((pcache_htable_t *)hts, &cur, NULL, NULL) == 0 && walks_from == 1 &&
		cl_walk((pcache_htable_t *)hts, NULL, NULL, NULL) == 0 && walks_plain == 1,
		"a cursor resumes, none walks whole");
	self_walk_nomem_until = now + 1;
	CHK(cl_walk((pcache_htable_t *)hts, &cur, NULL, NULL) == -1 && walks_from == 1,
		"the no-memory hook: -1, nothing walked");
	self_walk_nomem_until = 0;

	printf("--- B: coldest first\n");
	/* ages 3, 1000 and 9999 ticks, 100 bytes each with the record header */
	set(0, "a", 88, 10000 - 3, 0, 0);
	set(1, "b", 88, 10000 - 1000, 0, 0);
	set(2, "c", 88, 1, 0, 0);
	nrecs = 3;
	reset();
	CHK(run_migration(to, 150, 0, 0, NULL, &clean, NULL, 0) == 0 && removes == 2 && clean == 1 &&
		!strcmp(walked, "pp"), "budget 150: the threshold is 512 ticks - the two older "
		"records are taken; only the live proxy collection walked (%s), clean", walked);
	reset();
	run_migration(to, 50, 0, 0, NULL, &clean, NULL, 0);
	CHK(removes == 1, "budget 50: 8192 ticks, only the coldest");
	reset();
	run_migration(to, 1000, 0, 0, NULL, &clean, NULL, 0);
	CHK(removes == 3, "a budget everything fits: no threshold");
	set(2, "c", 88, 0, 0, 0);
	reset();
	run_migration(to, 50, 0, 0, NULL, &clean, NULL, 0);
	CHK(removes == 1, "a never-written record counts as the coldest and is always taken");
	set(2, "c", 88, 1, 0, 0);
	set(1, "b", 88, 10000 - 1000, 10000 + 60, 0);
	reset();
	run_migration(to, 1000, 0, 0, NULL, &clean, NULL, 0);
	CHK(removes == 2, "a record expiring within 60 s is not worth moving");
	set(1, "b", 88, 10000 - 1000, 0, 0);
	reset();
	run_migration(to, 1000, 0, 0, "s", &clean, NULL, 0);
	CHK(walks_from == 0 && walks_plain == 0, "only_col names a shard collection: nothing walked");

	printf("--- C: the shard cursor\n");
	reset();
	cursor_out = 7;
	CHK(run_migration(to, 1000, 1, 0, NULL, &clean, NULL, 0) == 1 && removes == 1 &&
		cursor_in == 0 && !strcmp(walked, "s"), "only the keys this peer owns; the walk left "
		"mid-table, so it moved (the shard grace stays open)");
	cursor_out = 0;
	CHK(run_migration(to, 1000, 1, 0, NULL, &clean, NULL, 0) == 0 && cursor_in == 7,
		"the next tick resumes at 7, reaches the end: not moved");
	cursor_out = 9;
	run_migration(to, 1000, 1, 0, NULL, &clean, NULL, 0);
	to->node = 5;
	run_migration(to, 1000, 1, 0, NULL, &clean, NULL, 0);
	CHK(cursor_in == 0, "a slot that changed hands starts over");
	to->node = 3;
	cursor_out = 0;
	cur = 11;
	run_migration(to, 1000, 1, 0, NULL, &clean, &cur, 0);
	CHK(cursor_in == 11 && clean == 1, "a caller's cursor is used, and clean = nothing lost");

	printf("--- D: the repair copy\n");
	set(0, "a", 10, 500, 0, PCACHE_F_PASSIVE);
	set(1, "b", 10, 50, 0, 0);
	set(2, "c", 10, 4444, 0, 0);
	set(3, "d", 10, 600, 10000 + REPL_SWEEP_BEATS, 0);
	set(4, "e", PC_MAX_FWD_VAL + 1, 700, 0, 0);
	nrecs = 5;
	reset();
	accept_offer = 0;
	CHK(run_migration(to, 1000000, 2, 100, NULL, &clean, NULL, 0) == 1 && walks_plain == 1 &&
		walks_from == 0 && removes == 0, "the eager collection walked whole, nothing removed");
	CHK(C.st.repl_held_recovered == 1 && C.px.repl_skipped_dying == 1 && C.px.repl_out == 1,
		"a received copy and one older than since skipped; the recovered one held; the dying "
		"one skipped; one sent");
	CHK(offers == 1 && offer_recs == 1 && offer_kind == CLBULK_KIND_REPLICA &&
		C.px.repl_bulk_lost == 1 && clean == 0 && C.bulkb_len == 0 && C.bulkb != NULL,
		"above the datagram ceiling it goes by bulk; refused: counted, and not clean");
	set(0, "a", PC_MAX_FWD_VAL + 1, 500, 0, PCACHE_F_PASSIVE);
	set(1, "b", PC_MAX_FWD_VAL + 1, 50, 0, 0);
	nrecs = 2;
	reset();
	run_migration(to, 1000000, 2, 100, NULL, &clean, NULL, 1);
	CHK(C.px.repl_out == 1 + 1 && offer_recs == 1, "a backfill sends a received copy too, "
		"above since");
	reset();
	run_migration(to, 1000000, 2, 0, NULL, &clean, NULL, 1);
	CHK(C.px.repl_out == 2 + 2 && offer_recs == 2, "and since 0 is no lower bound");
	accept_offer = 1;
	set(4, "e", 10, 700, 0, 0);
	set(0, "a", PC_MAX_FWD_VAL + 1, 500, 0, 0);
	set(1, "b", 10, 50, 0, PCACHE_F_PASSIVE);
	nrecs = 2;
	reset();
	run_migration(to, 1000000, 0, 0, NULL, &clean, NULL, 0);
	CHK(removes == 2 && offers == 0, "a migration's record not removed here is not sent");

	printf("--- E: what stops a walk\n");
	set(0, "a", 10, 1, 0, 0);
	set(1, "b", 10, 1, 0, 0);
	nrecs = 2;
	self_mig_scan_recs = 1;
	reset();
	run_migration(to, 1000, 0, 0, NULL, &clean, NULL, 0);
	CHK(removes == 1 && clean == 0, "the scan-records hook: stopped after one, not clean");
	self_mig_scan_recs = 0;
	reset();
	run_migration(to, 0, 0, 0, NULL, &clean, NULL, 0);
	CHK(walks_from == 0 && walks_plain == 0 && clean == 1, "no budget: nothing walked");
	self_walk_nomem_until = now + 1;
	reset();
	run_migration(to, 1000, 2, 0, NULL, &clean, NULL, 0);
	CHK(walks_plain == 0 && clean == 0, "a walk that could not run: not clean");
	self_walk_nomem_until = 0;

	printf("--- F: the ack window while the target never acks\n");
	{
		/* the cluster socket quiet, a peer's beat waiting on the multicast socket */
		int qp[2], mp[2];

		if (pipe(qp) != 0 || pipe(mp) != 0 || write(mp[1], "b", 1) != 1) {
			CHK(0, "pipes for the sockets");
			return 1;
		}
		C.fd = qp[0];
		C.mfd = mp[0];
		set(0, "a", 10, 500, 0, 0);
		nrecs = 1;
		reset();
		drains = expires = 0;
		{
			unsigned long long lost0 = C.px.migrate_lost;
			long long t0 = now;

			clock_step = 50;
			run_migration(to, 1000000, 2, 0, NULL, &clean, NULL, 0);
			clock_step = 0;
			CHK(C.px.migrate_lost == lost0 + 1 && clean == 0 && now - t0 >= 3000,
				"one record never acked: lost after its re-sends, not clean");
		}
		/* a repair window to a frozen node holds the peer thread 5 s: unread, the beats left
		 * every other holder suspect, and a pull parked meanwhile waited the whole window */
		CHK(drains > 0, "the multicast socket is read inside the window: the peers' beats "
			"(%d drains)", drains);
		CHK(expires > 0, "the pending table's timeouts run inside the window: a pull parked "
			"meanwhile gives up at its own deadline (%d sweeps)", expires);
		close(qp[0]); close(qp[1]); close(mp[0]); close(mp[1]);
		C.fd = C.mfd = -1;
	}

	printf("clmigruntest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

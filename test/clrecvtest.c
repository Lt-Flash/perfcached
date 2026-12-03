/* clrecvtest.c - replication receive (clrecv.c) over a stubbed store and order layer: apply_rec's
 * outcome table, the tombstone and drop-floor refusals, the gathered group's walk and ack, the single
 * migration and the group ack. */
#include <stdio.h>
#include <string.h>
#include "compat/compat.h"
#include "core/pcache_htable.h"
#include "quiesce.h"
#include "store.h"
#include "upstream.h"
#include "events.h"
#include "wal.h"
#include "cluster.h"
#include "clstate.h"
#include "clsend.h"
#include "clmsg.h"
#include "clmig.h"
#include "clapply.h"
#include "clorder.h"
#include "clloc.h"
#include "clpush.h"
#include "clrecv.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: one collection "users", a tombstone on "dead" at 500 ------------------ */
static char users_ht[64];
#define HT ((pcache_htable_t *)(void *)users_ht)
static struct clapply AP;
static int order_rc, store_rc, drop_rc, shard_on;
static int n_order, n_store, n_wal, n_walfl, n_locclr, n_shard, n_note, n_ev, n_prefetch, n_drop;
static unsigned char last_fl, last_walfl;
static unsigned int last_exp;
static unsigned long long last_ver, lamport, walver;
static unsigned long long px_in, px_in_plain, px_nomem, px_older, px_tomb, px_below, px_stale;
__thread unsigned long long pcache_last_ver;

pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	return nlen == 5 && !memcmp(name, "users", 5) ? HT : NULL;
}

int pc_neg_ver(const char *col, size_t cn, const char *key, size_t kn, unsigned long long *ver)
{
	(void)col; (void)cn;
	if (kn == 4 && !memcmp(key, "dead", 4)) {
		*ver = 500;
		return 1;
	}
	*ver = 0;
	return 0;
}

/* a key starting 'o' is held newer here; the refusal hook runs first, as clorder_set's does */
int clorder_set(pcache_htable_t *ht, const str *k, const str *v, unsigned int exp,
		unsigned char fl, unsigned long long ver, const struct clorder_tomb *t)
{
	(void)ht; (void)v;
	n_order++;
	last_fl = fl;
	last_ver = ver;
	last_exp = exp;
	if (t && t->refuse(t->arg, ver))
		return CLORDER_REFUSED;
	if (k->len && k->s[0] == 'o')
		return PCACHE_E_OLDER;
	return order_rc;
}

int pcache_ht_store_ver(pcache_htable_t *ht, const str *key, const str *val,
		unsigned int expires, unsigned char rflags, unsigned long long ver)
{
	(void)ht; (void)key; (void)val; (void)rflags; (void)ver;
	n_store++;
	last_exp = expires;
	pcache_last_ver = 4242;
	return store_rc;
}

int pcache_ht_drop_older(pcache_htable_t *ht, const str *key, unsigned long long ver)
{
	(void)ht; (void)key; (void)ver;
	n_drop++;
	return drop_rc;
}

void pcache_ht_prefetch(pcache_htable_t *ht, const str *key) { (void)ht; (void)key; n_prefetch++; }
void pc_wal_upsert(const char *col, const char *key, int klen, const char *val, int vlen,
		unsigned int expires_ticks, unsigned long long ver)
{
	(void)col; (void)key; (void)klen; (void)val; (void)vlen; (void)expires_ticks;
	n_wal++;
	walver = ver;
}
void pc_wal_upsert_fl(const char *col, const char *key, int klen, const char *val, int vlen,
		unsigned int expires_ticks, unsigned long long ver, unsigned char flags)
{
	(void)key; (void)klen; (void)val; (void)vlen; (void)expires_ticks; (void)ver;
	if (!strcmp(col, "users"))
		n_walfl++;
	last_walfl = flags;
}
void pc_loc_clear(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	n_locclr++;
}
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return shard_on; }
void cl_shard_note_change(void) { n_shard++; }
unsigned int pc_upstream_copy_exp(const char *col, size_t collen, unsigned int ttl)
{
	(void)col; (void)collen;
	return ttl ? 1000 + ttl : 0;
}
void pc_upstream_note_copy(const char *col, size_t collen, const char *k, size_t kl,
		unsigned int exp, unsigned long long ver)
{
	(void)col; (void)collen; (void)k; (void)kl; (void)exp; (void)ver;
	n_note++;
}
void pc_ev_applied(pcache_htable_t *ht, const str *key) { (void)ht; (void)key; n_ev++; }
void pc_store_hot_note(pcache_htable_t *ht, const char *k, size_t kl) { (void)ht; (void)k; (void)kl; }
void pc_lamport_observe(unsigned long long seen) { if (seen > lamport) lamport = seen; }
void pc_qs_enter(void) { }
void pc_qs_exit(void) { }
long long cl_now_ms(void) { return 1000; }
struct clapply *cl_ap(void) { return &AP; }
void cl_px_migrated_in(void) { px_in++; }
void cl_px_migrated_in_plain(void) { px_in_plain++; }
void cl_px_recv_nomem(void) { px_nomem++; }
void cl_px_recv_older(void) { px_older++; }
void cl_px_recv_tombstoned(void) { px_tomb++; }
void cl_px_recv_below_dropped(void) { px_below++; }
void cl_px_recv_stale_dropped(void) { px_stale++; }

/* the apply rings are off (AP.n 0): none of these is reached */
struct clapply_grp *clapply_open(struct clapply *a, const pc_addr *from, uint32_t req)
{
	(void)a; (void)from; (void)req;
	return NULL;
}
int clapply_push(struct clapply *a, const struct clapply_rec *r, struct clapply_grp *g)
{
	(void)a; (void)r; (void)g;
	return -1;
}
void clapply_close(struct clapply *a, struct clapply_grp *g) { (void)a; (void)g; }
int clapply_take(struct clapply *a, int idx, volatile int *stop, struct clapply_item *it,
		long long now_ms)
{
	(void)a; (void)idx; (void)stop; (void)it; (void)now_ms;
	return 0;
}
void clapply_done(struct clapply *a, int idx, struct clapply_item *it) { (void)a; (void)idx; (void)it; }

/* every ack sent: parsed back */
static int n_ack, ack_ok;
static uint32_t ack_req;
static unsigned int ack_stored;
static size_t ack_len;

int clsend_seal(const pc_addr *to, const unsigned char *pt, size_t n)
{
	(void)to;
	n_ack++;
	ack_len = n;
	if (n < 1 || pt[0] != M_MIGRATE_ACK || !clmig_ack_parse(pt, n, &ack_req, &ack_ok, &ack_stored))
		ack_req = 0xdead;
	return 0;
}

static void reset(void)
{
	n_order = n_store = n_wal = n_walfl = n_locclr = n_shard = n_note = n_ev = n_prefetch = n_drop = 0;
	n_ack = 0;
	order_rc = store_rc = drop_rc = 0;
	last_fl = 0;
}

static struct clapply_rec rec(const char *col, const char *key, unsigned long long ver, int passive,
		unsigned char flags)
{
	struct clapply_rec r;

	memset(&r, 0, sizeof r);
	r.col = (const unsigned char *)col;
	r.collen = (unsigned int)strlen(col);
	r.key = (const unsigned char *)key;
	r.klen = (unsigned int)strlen(key);
	r.val = (const unsigned char *)"v";
	r.vlen = 1;
	r.ttl_left = 30;
	r.ver = ver;
	r.passive = passive;
	r.flags = flags;
	return r;
}

/* a gathered group: records (col, key) at versions 100, 101, ... */
static size_t group(unsigned char *buf, size_t cap, uint32_t req, int n, const char *const *cols,
		const char *const *keys)
{
	size_t off = clmig_group_hdr(buf, cap, M_REPL_MANY, req, 3, (unsigned int)n);
	int i;

	for (i = 0; i < n; i++) {
		struct clmig_rec r;

		memset(&r, 0, sizeof r);
		r.col = cols[i];
		r.collen = (unsigned int)strlen(cols[i]);
		r.key = keys[i];
		r.klen = (unsigned int)strlen(keys[i]);
		r.val = "val";
		r.vlen = 3;
		r.ttl_left = 0;
		r.ver = 100 + (unsigned long long)i;
		clmig_rec_write(buf + off, &r);
		off += clmig_rec_size(r.collen, r.klen, r.vlen);
	}
	return off;
}

int main(void)
{
	pc_addr from;
	struct clapply_rec r;
	unsigned char buf[2048];
	size_t n;
	str k;

	memset(&from, 0, sizeof from);

	/* ---- A: apply_rec's outcomes */
	reset();
	r = rec("nope", "k", 50, 0, 0);
	CHK(apply_rec(&r, NULL) == 0 && n_order == 0 && lamport == 50,
		"A: an unknown collection: 0, nothing stored (the sender's clock still observed: 50)");
	reset();
	shard_on = 1;
	r = rec("users", "k1", 60, 0, 0);
	CHK(apply_rec(&r, NULL) == 1 && !(last_fl & PCACHE_F_PASSIVE) && last_ver == 60 && last_exp == 1030 &&
		n_walfl == 1 && n_locclr == 1 && n_shard == 1 && n_note == 1 && n_ev == 0 && px_in == 1,
		"A: a migrated record stored: 1, not passive, WAL written, locator cleared, shard noted, no event");
	reset();
	shard_on = 0;
	r = rec("users", "k2", 61, 1, PCACHE_F_JSON);
	CHK(apply_rec(&r, HT) == 1 && (last_fl & PCACHE_F_PASSIVE) && (last_fl & PCACHE_F_JSON) && n_walfl == 0 &&
		n_locclr == 0 && n_ev == 1 && n_note == 1 && px_in == 2,
		"A: an eager replica: PASSIVE with its type, off the WAL, no locator clear, an applied event");
	reset();
	r = rec("users", "k3", 62, 1, CLMIG_F_HANDOFF | PCACHE_F_JSON);
	CHK(apply_rec(&r, HT) == 1 && !(last_fl & PCACHE_F_PASSIVE) && n_walfl == 1 && last_walfl == PCACHE_F_JSON &&
		n_locclr == 1 && n_ev == 1,
		"A: a non-holder's handoff is this node's write: not passive, WAL (type kept), event still");
	reset();
	r = rec("users", "old", 63, 1, 0);
	CHK(apply_rec(&r, HT) == 2 && px_older == 1 && n_note == 0, "A: held newer here: 2, counted older");
	reset();
	order_rc = CLORDER_TAKEN;
	r = rec("users", "k4", 64, 1, 0);
	CHK(apply_rec(&r, HT) == 2 && px_tomb == 1 && n_note == 0, "A: stored then taken back by a delete: 2, tombstoned");
	reset();
	order_rc = -1;
	CHK(apply_rec(&r, HT) == 0 && n_drop == 0 && px_in == 3, "A: a store error: 0, nothing counted");

	/* ---- B: the tombstone refusal - a copy at or below the delete's version */
	reset();
	r = rec("users", "dead", 500, 1, 0);
	CHK(apply_rec(&r, HT) == 2 && px_tomb == 2, "B: a copy at the delete's version (500): refused (2), tombstoned");
	r = rec("users", "dead", 501, 1, 0);
	CHK(apply_rec(&r, HT) == 1, "B: a copy newer than the delete (501): stored");

	/* ---- C: the arena ceiling - drop the older copy, then refuse older copies of it */
	reset();
	k.s = "big";
	k.len = 3;
	CHK(dropfloor_refuses("users", 5, "big", 3, 1) == 0, "C: no floor yet: nothing refused");
	nomem_drop(HT, "users", 5, &k, 900);
	CHK(px_nomem == 1 && px_stale == 0 && dropfloor_refuses("users", 5, "big", 3, 1) == 0,
		"C: nothing held to drop: counted nomem, no floor");
	drop_rc = 1;
	nomem_drop(HT, "users", 5, &k, 900);
	CHK(px_stale == 1 && dropfloor_refuses("users", 5, "big", 3, 899) == 1 && px_below == 1 &&
		dropfloor_refuses("users", 5, "big", 3, 900) == 0 && dropfloor_refuses("users", 5, "bog", 3, 1) == 0,
		"C: the older copy dropped for 900: 899 refused (counted), 900 not, another key not");
	nomem_drop(HT, "users", 5, &k, 800);
	CHK(dropfloor_refuses("users", 5, "big", 3, 850) == 1, "C: a later drop for 800 does not lower the floor (850 refused)");
	reset();
	order_rc = -2;
	drop_rc = 1;
	r = rec("users", "nm", 70, 1, 0);
	CHK(apply_rec(&r, HT) == 0 && n_drop == 1 && px_nomem == 4 && dropfloor_refuses("users", 5, "nm", 2, 69) == 1,
		"C: apply_rec at the ceiling (-2): 0, the older copy dropped, 69 now refused");
	reset();
	r = rec("users", "big", 899, 1, 0);
	CHK(apply_rec(&r, HT) == 2, "C: apply_rec of a copy below the drop floor: refused (2)");

	/* ---- D: handle_migrate_many inline - the walk, the prefetch, the ack */
	{
		const char *cols[4] = { "users", "users", "users", "other" };
		const char *keys[4] = { "a", "old", "", "b" };

		reset();
		n = group(buf, sizeof buf, 5, 4, cols, keys);
		handle_migrate_many(buf, n, &from, 1, 0);
		CHK(n_order == 2 && n_ack == 1 && ack_req == 5 && ack_ok == 1 && ack_stored == 1 &&
			ack_len == CLMIG_ACK_LEN,
			"D: a, old (newer here), an empty key (skipped), another collection: 1 stored, acked (req 5, 1)");
		CHK(n_prefetch == 2, "D: the next record prefetched while in the same collection (a -> old -> the empty key)");
		reset();
		n = group(buf, sizeof buf, 5 | CLPUSH_ACK_TAG, 4, cols, keys);
		handle_migrate_many(buf, n, &from, 1, 0);
		CHK(n_ack == 1 && ack_stored == 2, "D: a push's req (ack tag): this-version-or-newer counts too (2)");
		reset();
		n = group(buf, sizeof buf, 0, 4, cols, keys);
		handle_migrate_many(buf, n, &from, 1, 0);
		CHK(n_order == 2 && n_ack == 0, "D: req 0 (a write-path push): applied, no ack");
		reset();
		n = group(buf, sizeof buf, 9, 2, cols, keys);
		handle_migrate_many(buf, n - 1, &from, 0, 0);
		CHK(n_order == 1 && n_ack == 1 && ack_req == 9 && ack_stored == 1,
			"D: the second record truncated: the walk stops, the first still acked");
		reset();
		order_rc = -1;
		n = group(buf, sizeof buf, 9, 1, cols, keys);
		handle_migrate_many(buf, n, &from, 0, 0);
		CHK(n_ack == 1 && ack_ok == 0 && ack_stored == 0, "D: nothing stored: acked not ok, 0");
		reset();
		handle_migrate_many(buf, CLMIG_GHDR - 1, &from, 0, 0);
		CHK(n_order == 0 && n_ack == 0, "D: shorter than the group header: ignored");
		reset();
		n = group(buf, sizeof buf, 9, 1, cols, keys);
		cl_repl_apply_group(buf, n, &from);
		CHK(n_order == 1 && (last_fl & PCACHE_F_PASSIVE), "D: the relay port's group applies passive");
	}

	/* ---- E: handle_migrate - one record, no version */
	{
		struct clmig_single s;

		memset(&s, 0, sizeof s);
		s.req = 77;
		s.node = 3;
		s.ttl_left = 20;
		s.col = "users";
		s.collen = 5;
		s.key = "m1";
		s.klen = 2;
		s.val = "vv";
		s.vlen = 2;
		reset();
		shard_on = 1;
		n = clmig_single_write(buf, sizeof buf, M_MIGRATE, &s);
		handle_migrate(buf, n, &from);
		CHK(n_store == 1 && last_exp == 1020 && n_wal == 1 && walver == 4242 && n_locclr == 1 && n_shard == 1 &&
			px_in_plain == 1 && n_ack == 1 && ack_req == 77 && ack_ok == 1 && ack_len == CLMIG_ACK_MIN,
			"E: stored: WAL at the store's version, locator cleared, acked ok (6 bytes)");
		reset();
		shard_on = 0;
		s.key = "dead";
		s.klen = 4;
		n = clmig_single_write(buf, sizeof buf, M_MIGRATE, &s);
		handle_migrate(buf, n, &from);
		CHK(n_store == 0 && n_ack == 1 && ack_ok == 0, "E: a key with a delete seen: not stored, acked not ok");
		reset();
		s.col = "nope";
		s.collen = 4;
		s.key = "m1";
		s.klen = 2;
		n = clmig_single_write(buf, sizeof buf, M_MIGRATE, &s);
		handle_migrate(buf, n, &from);
		CHK(n_store == 0 && n_ack == 1 && ack_ok == 0, "E: an unknown collection: acked not ok");
		reset();
		s.col = "users";
		s.collen = 5;
		store_rc = -1;
		n = clmig_single_write(buf, sizeof buf, M_MIGRATE, &s);
		handle_migrate(buf, n, &from);
		CHK(n_store == 1 && n_wal == 0 && px_in_plain == 1 && ack_ok == 0, "E: the store refuses: no WAL, acked not ok");
		reset();
		handle_migrate(buf, CLMIG_SHDR - 1, &from);
		CHK(n_ack == 0, "E: a frame too short to parse: no ack");
	}

	/* ---- F: ack_group - the stored count, ok when any */
	{
		struct clapply_grp g;

		memset(&g, 0, sizeof g);
		g.req = 31;
		g.stored = 3;
		reset();
		ack_group(&g, NULL);
		CHK(n_ack == 1 && ack_req == 31 && ack_ok == 1 && ack_stored == 3 && ack_len == CLMIG_ACK_LEN,
			"F: a group of 3 stored: acked ok with 3");
		g.stored = 0;
		ack_group(&g, NULL);
		CHK(ack_ok == 0 && ack_stored == 0, "F: none stored: acked not ok, 0");
	}

	printf("clrecvtest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

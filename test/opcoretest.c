/* opcoretest.c - the dialect-neutral data-verb cores (opcore.c) against a small fake table and a
 * stubbed cluster: op_set (stored, logged, full, too big, refused), SET NX/XX decided here or
 * forwarded to the owner, op_del (removed with its version, absent, past its deadline, the owner's),
 * op_addsub (the WAL row, overflow, not an integer, a typed record), op_cmp IFEQ/IFNE and its
 * forward encoding, op_expire, and the small helpers (ttl_to_abs, op_fail_text, col_name_of). */
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "store.h"
#include "cluster.h"
#include "events.h"
#include "wal.h"
#include "mgetfan.h"
#include "ptree.h"
#include "verbs.h"
#include "verbsint.h"
#include "core/pcache_htable.h"
#include "opcore.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the fake table: a few records ------------------------------------- */
struct rec {
	int used;
	char k[32], v[64];
	int vl;
	unsigned int exp;
	unsigned char fl;
};
static struct rec recs[8];
static char ht_a, ht_b;
#define HT ((pcache_htable_t *)&ht_a)
static int store_rc;                   /* a forced pcache_ht_store result, 0 none */
static unsigned long long ver_seq = 100;
__thread int pcache_last_del_dead;
__thread unsigned long long pcache_last_ver;

static struct rec *rfind(const str *k)
{
	int i;

	for (i = 0; i < 8; i++)
		if (recs[i].used && (int)strlen(recs[i].k) == k->len &&
		    !memcmp(recs[i].k, k->s, (size_t)k->len))
			return &recs[i];
	return NULL;
}

/* the record of @k, made or replaced */
static struct rec *rput_n(const char *k, int kl, const char *v, int vl, unsigned char fl)
{
	str ks = { (char *)k, kl };
	struct rec *r = rfind(&ks);
	int i;

	for (i = 0; !r && i < 8; i++)
		if (!recs[i].used)
			r = &recs[i];
	if (!r)
		r = &recs[7];                  /* full: the last one reused */
	memset(r, 0, sizeof *r);
	r->used = 1;
	snprintf(r->k, sizeof r->k, "%.*s", kl, k);
	r->vl = vl;
	memcpy(r->v, v, (size_t)vl);
	r->fl = fl;
	return r;
}

static struct rec *rput(const char *k, const char *v, unsigned char fl)
{
	return rput_n(k, (int)strlen(k), v, (int)strlen(v), fl);
}

int pcache_ht_store(pcache_htable_t *ht, const str *key, const str *val, unsigned int expires)
{
	struct rec *r;

	(void)ht;
	if (store_rc)
		return store_rc;
	r = rput_n(key->s, key->len, val->s, val->len, 0);
	r->exp = expires;
	pcache_last_ver = ++ver_seq;
	return 0;
}

int pcache_ht_probe(pcache_htable_t *ht, const str *key, unsigned int *vlen,
		unsigned int *expires, int *is_counter)
{
	struct rec *r = rfind(key);

	(void)ht; (void)is_counter;
	if (!r)
		return -2;
	if (vlen)
		*vlen = (unsigned int)r->vl;
	if (expires)
		*expires = r->exp;
	return 0;
}

int pcache_ht_fetch_buf_fl(pcache_htable_t *ht, const str *key, char *buf,
		unsigned int buflen, unsigned int *vlen, unsigned int *needed,
		unsigned int *expires, unsigned char *rflags)
{
	struct rec *r = rfind(key);

	(void)ht; (void)buflen; (void)needed;
	if (!r)
		return -2;
	memcpy(buf, r->v, (size_t)r->vl);
	*vlen = (unsigned int)r->vl;
	if (expires)
		*expires = r->exp;
	if (rflags)
		*rflags = r->fl;
	return 0;
}

int pcache_ht_remove(pcache_htable_t *ht, const str *key)
{
	struct rec *r = rfind(key);

	(void)ht;
	if (!r)
		return 0;
	r->used = 0;
	return 1;
}

int pcache_ht_remove_ver(pcache_htable_t *ht, const str *key, unsigned long long *ver)
{
	*ver = ++ver_seq;
	return pcache_ht_remove(ht, key);
}

static int add_rc;
int pcache_ht_add_ex(pcache_htable_t *ht, const str *key, long long delta,
		unsigned int expires, long long *new_val, unsigned int *eff_expires)
{
	struct rec *r = rfind(key);
	long long cur = r ? atoll(r->v) : 0;
	char b[24];

	(void)ht;
	if (add_rc)
		return add_rc;
	*new_val = cur + delta;
	snprintf(b, sizeof b, "%lld", *new_val);
	{
		unsigned int was = r ? r->exp : 0;

		r = rput_n(key->s, key->len, b, (int)strlen(b), 0);
		r->exp = was;
	}
	if (expires != PCACHE_EXP_PRESERVE)
		r->exp = expires;
	*eff_expires = r->exp;
	pcache_last_ver = ++ver_seq;
	return 0;
}

int pcache_ht_getflags(pcache_htable_t *ht, const str *key, unsigned char *rflags)
{
	struct rec *r = rfind(key);

	(void)ht;
	if (!r)
		return -2;
	*rflags = r->fl;
	return 0;
}

static int touch_rc = 1;
int pcache_ht_touch_adopt(pcache_htable_t *ht, const str *key, unsigned int expires,
		int *was_passive)
{
	struct rec *r = rfind(key);

	(void)ht;
	*was_passive = 0;
	if (touch_rc != 1)
		return touch_rc;
	if (!r)
		return 0;
	r->exp = expires;
	pcache_last_ver = ++ver_seq;
	return 1;
}

int pcache_ht_fetch_full(pcache_htable_t *ht, const str *key, str *val,
		unsigned int *expires, unsigned char *rflags, unsigned long long *ver)
{
	struct rec *r = rfind(key);

	(void)ht;
	if (!r)
		return -2;
	val->s = malloc((size_t)r->vl + 1);
	memcpy(val->s, r->v, (size_t)r->vl);
	val->len = r->vl;
	*expires = r->exp;
	*rflags = r->fl;
	*ver = ver_seq;
	return 0;
}

int pcache_ht_fetch_ex(pcache_htable_t *ht, const str *key, str *val,
		unsigned int *expires, unsigned char *rflags)
{
	unsigned long long v;

	return pcache_ht_fetch_full(ht, key, val, expires, rflags, &v);
}
int pcache_ht_probe_present(pcache_htable_t *ht, const str *key, unsigned int *expires,
		unsigned char *tflags)
{
	(void)ht; (void)key; (void)expires; (void)tflags;
	return -2;
}
pcache_htable_t *pcache_ht_write_target(pcache_htable_t *ht) { return ht; }

/* ---- the store, the WAL, the events ------------------------------------ */
static int shard_on, proxy_on, eager_on, strict_on, refused_on;
unsigned int compat_ticks(void) { return 1000; }
int pc_store_count(void) { return 2; }
int pc_store_live(int i) { return i == 1; }
pcache_htable_t *pc_store_ht(int i) { return i == 1 ? HT : (pcache_htable_t *)&ht_b; }
const char *pc_store_name(int i) { return i == 1 ? "col" : "other"; }
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	return nlen == 3 && !memcmp(name, "col", 3) ? HT : NULL;
}
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return shard_on; }
int pc_store_proxy_enabled(pcache_htable_t *ht) { (void)ht; return proxy_on; }
int pc_store_eager_enabled(pcache_htable_t *ht) { (void)ht; return eager_on; }
int pc_store_pull_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
int pc_store_types_strict(pcache_htable_t *ht) { (void)ht; return strict_on; }
pcache_htable_t *pc_store_del_order(pcache_htable_t *ht, pcache_htable_t **second)
{
	*second = NULL;
	return ht;
}
void pc_store_hot_note(pcache_htable_t *ht, const char *k, size_t kl) { (void)ht; (void)k; (void)kl; }
static int notes_set;
void pc_store_note_set(pcache_htable_t *ht, size_t klen, size_t vlen)
{
	(void)ht; (void)klen; (void)vlen;
	notes_set++;
}
void pc_store_test_del_pause(const str *key) { (void)key; }
void pc_store_test_set_pause(const str *key) { (void)key; }
int op_refused(pcache_htable_t *ht) { (void)ht; return refused_on; }
int op_refused_col(const char *cn, size_t cl) { (void)cn; (void)cl; return refused_on; }
const char *wr_refused_msg(void) { return "writes refused"; }

static pthread_mutex_t jmu = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t *jp_lock(const char *key, int klen) { (void)key; (void)klen; return &jmu; }
static int hash_drops;
void hash_drop_local(pcache_htable_t *ht, const str *k)
{
	hash_drops++;
	pcache_ht_remove(ht, k);
}

static int wal_ups, wal_dels, wal_touches, evs, removes_ev, del_origs, repl_pushes;
static char wal_val[32];
static unsigned int wal_exp;
static unsigned long long wal_ver, del_ver;
void pc_wal_upsert(const char *col, const char *key, int klen, const char *val, int vlen,
		unsigned int expires_ticks, unsigned long long ver)
{
	(void)col; (void)key; (void)klen;
	wal_ups++;
	snprintf(wal_val, sizeof wal_val, "%.*s", vlen, val);
	wal_exp = expires_ticks;
	wal_ver = ver;
}
void pc_wal_upsert_fl(const char *col, const char *key, int klen, const char *val, int vlen,
		unsigned int expires_ticks, unsigned long long ver, unsigned char flags)
{
	(void)flags;
	pc_wal_upsert(col, key, klen, val, vlen, expires_ticks, ver);
}
void pc_wal_del(const char *col, const char *key, int klen) { (void)col; (void)key; (void)klen; wal_dels++; }
void pc_wal_touch(const char *col, const char *key, int klen, unsigned int expires_ticks,
		unsigned long long ver)
{
	(void)col; (void)key; (void)klen; (void)ver;
	wal_touches++;
	wal_exp = expires_ticks;
}
void pc_ev_store(pcache_htable_t *ht, const str *key, unsigned int bytes, unsigned int ttl)
{
	(void)ht; (void)key; (void)bytes; (void)ttl;
	evs++;
}
void pc_ev_remove(pcache_htable_t *ht, const str *key) { (void)ht; (void)key; removes_ev++; }
void pc_ev_miss(pcache_htable_t *ht, const str *key, int expired) { (void)ht; (void)key; (void)expired; }

/* ---- the cluster ------------------------------------------------------- */
static int cl_on, owner, fwd_req, last_fail, fwd_op, fwd_calls;
static size_t fwd_vlen;
static unsigned char fwd_val[128];
static unsigned int fwd_ttl_seen;
int pc_cluster_enabled(void) { return cl_on; }
int pc_cluster_last_fail(void) { return last_fail; }
int pc_cluster_replicas(void) { return 0; }
int pc_cluster_eager_doubt_one(void) { return 0; }
int pc_cluster_eager_miss_final(void) { return 0; }
int pc_shard_owner(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return owner;
}
int pc_shard_grace(void) { return 0; }
uint32_t pc_fwd_begin(int node, int op, const char *col, size_t collen,
		const char *key, size_t klen, const char *val, size_t vlen,
		unsigned int ttl_rel, long long delta)
{
	(void)node; (void)col; (void)collen; (void)key; (void)klen; (void)delta;
	fwd_calls++;
	fwd_op = op;
	fwd_vlen = vlen;
	if (val && vlen <= sizeof fwd_val)
		memcpy(fwd_val, val, vlen);
	fwd_ttl_seen = ttl_rel;
	return (uint32_t)fwd_req;
}
uint32_t pc_probe_fwd_begin(int op, const char *col, size_t collen, const char *key,
		size_t klen, const char *val, size_t vlen, unsigned int ttl_rel, long long by)
{
	(void)op; (void)col; (void)collen; (void)key; (void)klen; (void)val; (void)vlen;
	(void)ttl_rel; (void)by;
	return 0;
}
void pc_delete_originate(const char *col, size_t collen, const char *key, size_t klen,
		unsigned long long ver, int removed)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)removed;
	del_origs++;
	del_ver = ver;
}
int pc_repl_push(const char *col, size_t collen, const char *key, size_t klen,
		const char *val, size_t vlen, unsigned int exp, unsigned long long ver,
		unsigned char type)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)val; (void)vlen; (void)exp;
	(void)ver; (void)type;
	repl_pushes++;
	return 0;
}
void pc_loc_clear(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
}
int pc_loc_get(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return 0;
}
static int neg_clears;
void pc_neg_clear(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	neg_clears++;
}
int pc_neg_hit(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return 0;
}
int pc_neg_ver(const char *col, size_t cn, const char *key, size_t kn, unsigned long long *ver)
{
	(void)col; (void)cn; (void)key; (void)kn; (void)ver;
	return 0;
}
int pc_place(void) { return 0; }
uint32_t pc_pull_begin(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return 0;
}
/* S536: a pull_at refused with last_fail as given, the unavailable node it names, and the
 * fail-fast park it may turn into */
static int unav_node, unav_calls, unav_kind, unav_req;
uint32_t pc_pull_begin_at(const char *col, size_t collen, const char *key, size_t klen,
		int holder_node)
{
	(void)col; (void)collen; (void)key; (void)klen;
	if (last_fail == PC_CLFAIL_NOTREADY || last_fail == PC_CLFAIL_UNAVAIL)
		unav_node = holder_node;
	return 0;
}
int pc_cluster_last_unavail(void) { return unav_node; }
uint32_t pc_unavail_begin(int kind, int node)
{
	unav_calls++;
	unav_kind = kind;
	unav_node = node;
	return (uint32_t)unav_req;
}
int pc_spread_pick_unavail(unsigned slot, int k) { (void)slot; (void)k; return 0; }
void pc_pull_cancel(uint32_t req) { (void)req; }
void pc_pull_cap_deadline(long long at_ms) { (void)at_ms; }
int pc_spread_pick_peer(unsigned slot, int k) { (void)slot; (void)k; return 0; }
int pc_spread_pick_peer_except(unsigned slot, int k, int except)
{
	(void)slot; (void)k; (void)except;
	return 0;
}

/* the mget fan: not exercised here */
void pc_mget_absent(struct pc_mget *m, unsigned int i) { (void)m; (void)i; }
void pc_mget_count_refused(void) {}
long long pc_mget_deadline(const struct pc_mget *m) { (void)m; return 0; }
void pc_mget_free(struct pc_mget *m) { (void)m; }
void pc_mget_hit(struct pc_mget *m, unsigned int i, char *val, int vlen, unsigned int exp)
{
	(void)m; (void)i; (void)val; (void)vlen; (void)exp;
}
struct pc_mget *pc_mget_new(const char *col, size_t collen, unsigned int n)
{
	(void)col; (void)collen; (void)n;
	return NULL;
}
int pc_mget_over(const struct pc_mget *m) { (void)m; return 0; }
void pc_mget_set_count(struct pc_mget *m) { (void)m; }
int pc_mget_wait(struct pc_mget *m, unsigned int i, const char *key, size_t klen,
		uint32_t req, const char **why)
{
	(void)m; (void)i; (void)key; (void)klen; (void)req; (void)why;
	return -1;
}
int pc_tv_get(const struct pc_tv *v, int map, const char *key)
{
	(void)v; (void)map; (void)key;
	return -1;
}

/* ---- the harness ------------------------------------------------------- */
static str S(const char *s) { str x = { (char *)s, (int)strlen(s) }; return x; }

static const char *val_of(const char *k)
{
	static char b[64];
	str ks = S(k);
	struct rec *r = rfind(&ks);

	if (!r)
		return NULL;
	snprintf(b, sizeof b, "%.*s", r->vl, r->v);
	return b;
}

int main(void)
{
	unsigned int park = 0;
	str k, v;
	long long nv = 0;

	/* A: the helpers */
	CHK(ttl_to_abs(0) == 0 && ttl_to_abs(-5) == 0 && ttl_to_abs(10) == 1010 &&
		ttl_to_abs(PC_TTL_MAX + 100) == 1000u + (unsigned int)PC_TTL_MAX,
		"A: ttl_to_abs - 0 and negative never, 10 s from tick 1000, capped at PC_TTL_MAX");
	CHK(!strcmp(op_fail_text(PC_OP_ERR_BUSY), "parked-request table full - retry") &&
		!strcmp(op_fail_text(PC_OP_ERR_FWD), "forward failed") &&
		!strcmp(op_fail_text(PC_OP_ERR_WRFAIL), "writes refused") && !op_fail_text(PC_OP_OK),
		"A: op_fail_text - busy, forward, refused; NULL otherwise");
	CHK(!strcmp(col_name_of(HT), "col") && !strcmp(col_name_of((pcache_htable_t *)&ht_b), "?"),
		"A: col_name_of - a live table's name, '?' for none");
	last_fail = PC_CLFAIL_BUSY;
	CHK(fwd_fail_code() == PC_OP_ERR_BUSY, "A: a full parked table - busy");
	last_fail = 0;
	CHK(fwd_fail_code() == PC_OP_ERR_FWD, "A: else - forward failed");

	/* B: op_set on this node */
	k = S("a");
	v = S("hello");
	CHK(op_set(HT, &k, &v, 30, &park, 0) == PC_OP_OK && !strcmp(val_of("a"), "hello") &&
		wal_ups == 1 && !strcmp(wal_val, "hello") && wal_exp == 1030 && wal_ver == ver_seq &&
		evs == 1 && notes_set == 1 && repl_pushes == 0,
		"B: stored - the WAL row with its expiry (1030) and version, an event");
	store_rc = -2;
	CHK(op_set(HT, &k, &v, 0, &park, 0) == PC_OP_ERR_FULL, "B: the arena full - FULL");
	store_rc = -3;
	CHK(op_set(HT, &k, &v, 0, &park, 0) == PC_OP_ERR_2BIG, "B: any other refusal - 2BIG");
	store_rc = 0;
	refused_on = 1;
	CHK(op_set(HT, &k, &v, 0, &park, 0) == PC_OP_ERR_WRFAIL && wal_ups == 1,
		"B: writes refused - WRFAIL, nothing logged");
	refused_on = 0;
	cl_on = eager_on = 1;
	CHK(op_set(HT, &k, &v, 0, &park, 0) == PC_OP_OK && repl_pushes == 1 && neg_clears == 1,
		"B: eager in a cluster - pushed to the fleet, the negative entry cleared");
	eager_on = 0;
	shard_on = 1;
	owner = 3;
	fwd_req = 41;
	CHK(op_set(HT, &k, &v, 20, &park, 0) == PC_OP_PARKED && park == 41 && fwd_op == 0 &&
		fwd_ttl_seen == 20, "B: shard, another owner - forwarded (op 0, ttl 20), parked");
	fwd_req = 0;
	CHK(op_set(HT, &k, &v, 0, &park, 0) == PC_OP_ERR_FWD, "B: the forward not begun - FWD");
	{
		static char big[PC_MAX_FWD_VAL + 1];
		str bv = { big, (int)sizeof big };

		CHK(op_set(HT, &k, &bv, 0, &park, 0) == PC_OP_ERR_2BIG,
			"B: past the forward ceiling - 2BIG, never stored here");
	}
	owner = 0;
	CHK(op_set(HT, &k, &v, 0, &park, 0) == PC_OP_OK, "B: self-owned - stored here");

	/* C: SET NX / XX */
	cl_on = shard_on = 0;
	k = S("nx");
	v = S("1");
	CHK(op_setcond(HT, &k, &v, 0, PC_SETCOND_NX, &park) == PC_OP_OK && val_of("nx"),
		"C: NX, absent - stored");
	v = S("2");
	CHK(op_setcond(HT, &k, &v, 0, PC_SETCOND_NX, &park) == PC_OP_ABSENT &&
		!strcmp(val_of("nx"), "1"), "C: NX, present - not stored");
	CHK(op_setcond(HT, &k, &v, 0, PC_SETCOND_XX, &park) == PC_OP_OK &&
		!strcmp(val_of("nx"), "2"), "C: XX, present - stored");
	k = S("xx");
	CHK(op_setcond(HT, &k, &v, 0, PC_SETCOND_XX, &park) == PC_OP_ABSENT && !val_of("xx"),
		"C: XX, absent - not stored");
	cl_on = proxy_on = 1;
	CHK(op_setcond(HT, &k, &v, 0, PC_SETCOND_NX, &park) == PC_OP_ERR_MODE,
		"C: proxy in a cluster - no deciding node (MODE)");
	proxy_on = 0;
	CHK(op_setcond(HT, &k, &v, 0, PC_SETCOND_NX, &park) == PC_OP_ERR_MODE,
		"C: neither shard nor eager - MODE");
	shard_on = 1;
	owner = 2;
	fwd_req = 7;
	CHK(op_setcond(HT, &k, &v, 0, PC_SETCOND_XX, &park) == PC_OP_PARKED && fwd_op == 5 &&
		op_setcond(HT, &k, &v, 0, PC_SETCOND_NX, &park) == PC_OP_PARKED && fwd_op == 4,
		"C: the owner elsewhere - forwarded as op 4 (NX) / 5 (XX)");
	last_fail = PC_CLFAIL_BUSY;
	fwd_req = 0;
	CHK(op_setcond(HT, &k, &v, 0, PC_SETCOND_NX, &park) == PC_OP_ERR_BUSY,
		"C: not begun, the parked table full - BUSY");
	last_fail = 0;
	owner = 0;
	cl_on = shard_on = 0;

	/* D: op_del */
	rput("d", "x", 0);
	k = S("d");
	CHK(op_del(HT, &k, &park) == PC_OP_OK && !val_of("d") && del_origs == 1 &&
		del_ver == ver_seq && removes_ev == 1,
		"D: present - removed, the delete originated with its version");
	CHK(op_del(HT, &k, &park) == PC_OP_ABSENT && del_origs == 1, "D: absent - ABSENT");
	rput("d", "x", 0);
	pcache_last_del_dead = 1;
	CHK(op_del(HT, &k, &park) == PC_OP_ABSENT && !val_of("d") && del_origs == 2,
		"D: past its deadline - removed, answered absent");
	pcache_last_del_dead = 0;
	cl_on = shard_on = 1;
	owner = 4;
	fwd_req = 9;
	CHK(op_del(HT, &k, &park) == PC_OP_PARKED && park == 9 && fwd_op == 1,
		"D: shard, another owner - forwarded (op 1)");
	owner = 0;
	rput("d", "x", 0);
	CHK(op_del(HT, &k, &park) == PC_OP_OK && wal_dels == 1 && del_origs == 2,
		"D: shard, self-owned - removed and logged, no tombstone plane");
	cl_on = shard_on = 0;
	refused_on = 1;
	CHK(op_del(HT, &k, &park) == PC_OP_ERR_WRFAIL, "D: refused - WRFAIL");
	refused_on = 0;

	/* E: op_addsub */
	k = S("n");
	CHK(op_addsub(HT, &k, 5, 0, &nv, &park, 0) == PC_OP_OK && nv == 5 &&
		!strcmp(wal_val, "5") && wal_exp == 0, "E: +5 on none - 5, the WAL row the value");
	rfind(&k)->exp = 1500;
	CHK(op_addsub(HT, &k, -2, -1, &nv, &park, 0) == PC_OP_OK && nv == 3 && wal_exp == 1500,
		"E: -2, ttl kept - 3, the row with the record's effective expiry");
	add_rc = -3;
	CHK(op_addsub(HT, &k, 1, 0, &nv, &park, 0) == PC_OP_ERR_OVF, "E: overflow - OVF");
	add_rc = -1;
	CHK(op_addsub(HT, &k, 1, 0, &nv, &park, 0) == PC_OP_ERR_NOTINT, "E: not an integer - NOTINT");
	add_rc = 0;
	rput("doc", "{}", PCACHE_F_JSON);
	k = S("doc");
	strict_on = 1;
	CHK(op_addsub(HT, &k, 1, 0, &nv, &park, 0) == PC_OP_ERR_TYPE,
		"E: a document, types strict - WRONGTYPE, not 'not an integer'");
	strict_on = 0;
	cl_on = shard_on = 1;
	owner = 2;
	fwd_req = 5;
	k = S("n");
	CHK(op_addsub(HT, &k, 1, -1, &nv, &park, 0) == PC_OP_PARKED && fwd_op == 2 &&
		fwd_ttl_seen == PCACHE_EXP_PRESERVE, "E: the owner elsewhere - op 2, the ttl preserved");
	owner = 0;
	cl_on = shard_on = 0;

	/* F: op_cmp IFEQ / IFNE */
	rput("c", "old", 0);
	k = S("c");
	v = S("new");
	CHK(op_cmp(HT, &k, "old", 3, &v, 0, PC_CMP_SET_IFEQ, &park) == PC_OP_OK &&
		!strcmp(val_of("c"), "new"), "F: SET IFEQ equal - stored");
	CHK(op_cmp(HT, &k, "old", 3, &v, 0, PC_CMP_SET_IFEQ, &park) == PC_OP_ABSENT,
		"F: SET IFEQ not equal - not stored");
	v = S("third");
	CHK(op_cmp(HT, &k, "old", 3, &v, 0, PC_CMP_SET_IFNE, &park) == PC_OP_OK &&
		!strcmp(val_of("c"), "third"), "F: SET IFNE not equal - stored");
	CHK(op_cmp(HT, &k, "x", 1, NULL, 0, PC_CMP_DEL_IFEQ, &park) == PC_OP_ABSENT &&
		op_cmp(HT, &k, "third", 5, NULL, 0, PC_CMP_DEL_IFNE, &park) == PC_OP_ABSENT,
		"F: DEL IFEQ unequal, DEL IFNE equal - kept");
	CHK(op_cmp(HT, &k, "third", 5, NULL, 0, PC_CMP_DEL_IFEQ, &park) == PC_OP_OK &&
		hash_drops == 1 && !val_of("c"), "F: DEL IFEQ equal - dropped");
	CHK(op_cmp(HT, &k, "x", 1, NULL, 0, PC_CMP_DEL_IFNE, &park) == PC_OP_ABSENT &&
		op_cmp(HT, &k, "", 0, &v, 0, PC_CMP_SET_IFNE, &park) == PC_OP_OK,
		"F: absent - DEL IFNE keeps nothing to delete; SET IFNE stores");
	k = S("doc");
	CHK(op_cmp(HT, &k, "{}", 2, &v, 0, PC_CMP_SET_IFEQ, &park) == PC_OP_ERR_TYPE,
		"F: a document - a type error");
	cl_on = shard_on = 1;
	owner = 6;
	fwd_req = 3;
	k = S("c");
	v = S("vv");
	CHK(op_cmp(HT, &k, "abc", 3, &v, 10, PC_CMP_SET_IFNE, &park) == PC_OP_PARKED &&
		fwd_op == PC_CMP_FWD_OP(PC_CMP_SET_IFNE) && fwd_vlen == 4 + 3 + 2 &&
		fwd_val[0] == 3 && fwd_val[1] == 0 && !memcmp(fwd_val + 4, "abcvv", 5) &&
		fwd_ttl_seen == 10, "F: the owner elsewhere - [len u32][cmp][value], op 7");
	owner = 0;
	cl_on = shard_on = 0;
	CHK(pc_op_cmp_apply("col", 3, "zz", 2, "", 0, "v", 1, 0, 99) == PC_OP_ERR_GET &&
		pc_op_cmp_apply("nope", 4, "zz", 2, "", 0, "v", 1, 0, PC_CMP_SET_IFNE) == PC_OP_ERR_GET,
		"F: the forwarded apply - a bad kind or an unknown collection refused");

	/* H: S536 - a shard owner that may not be asked fails the read at once: the fail-fast park
	 * (pc_unavail_begin, the owner named), not an answer of "absent" */
	cl_on = shard_on = 1;
	owner = 5;
	unav_req = 77;
	last_fail = PC_CLFAIL_UNAVAIL;
	park = 0;
	k = S("gone");
	CHK(op_get_miss(HT, &k, &park) == PC_OP_PARKED && park == 77 && unav_calls == 1 &&
		unav_kind == PC_DONE_PULL && unav_node == 5,
		"H: shard, the owner marked silent - parked on the fail-fast request naming node 5");
	last_fail = PC_CLFAIL_NOTREADY;
	CHK(op_get_miss(HT, &k, &park) == PC_OP_PARKED && unav_calls == 2 && unav_node == 5,
		"H: shard, the owner not serving (recovering) - the same");
	last_fail = PC_CLFAIL_ROUTE;
	CHK(op_get_miss(HT, &k, &park) == PC_OP_ABSENT && unav_calls == 2,
		"H: shard, the owner gone from the table - absent as before, no fail-fast");
	last_fail = PC_CLFAIL_NONE;
	owner = 0;
	unav_req = 0;
	cl_on = shard_on = 0;

	/* G: op_expire */
	rput("e", "x", 0);
	k = S("e");
	CHK(op_expire(HT, &k, 60, &park) == PC_OP_OK && rfind(&k)->exp == 1060 && wal_touches == 1 &&
		wal_exp == 1060, "G: present - re-armed to 1060, logged as a touch");
	k = S("none");
	CHK(op_expire(HT, &k, 60, &park) == PC_OP_ABSENT, "G: absent - ABSENT");
	touch_rc = -2;
	CHK(op_expire(HT, &k, 60, &park) == PC_OP_ERR_FULL, "G: the arena full - FULL");
	touch_rc = 1;
	CHK(pc_op_expire_apply("col", 3, "e", 1, 2000) == 1 && pc_op_expire_apply("x", 1, "e", 1, 5) == 0,
		"G: the forwarded re-arm - 1 here, 0 for an unknown collection");

	printf("%s\n", fails ? "opcoretest: FAILED" : "opcoretest: passed");
	return fails != 0;
}

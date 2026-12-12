/* slocktest.c - Symfony Lock's scripts as C (slock.c) on one lock record: a write lock taken,
 * refused to another token, refreshed, released; shared read locks; expiry on a fake clock; an
 * old-format string lock and another type; op_slock's gates.  Over a one-record stub store. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "store.h"
#include "events.h"
#include "wal.h"
#include "cluster.h"
#include "hashrec.h"
#include "verbs.h"
#include "verbsint.h"
#include "rlhit.h"
#include "slock.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, a one-record store, the cluster, the verbs helpers ------------- */
static long long now_ms = 1700000000000LL;
static char rec[VAL_MAX];
static int rec_len = -1, drops, refused, fleet_ok = 1;
static unsigned char rec_fl;
static unsigned int rec_exp;
static pcache_htable_t T;
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
static char getb[VAL_MAX];
static unsigned char hrb[PC_HR_MAX + 64];
__thread unsigned long long pcache_last_ver;

long long rl_now_ms(void) { return now_ms; }
void rl_w64(unsigned char *p, unsigned long long v)
{
	int i;

	for (i = 0; i < 8; i++)
		p[i] = (unsigned char)(v >> (8 * i));
}
unsigned long long rl_r64(const unsigned char *p)
{
	unsigned long long v = 0;
	int i;

	for (i = 7; i >= 0; i--)
		v = (v << 8) | p[i];
	return v;
}
int pcache_ht_fetch_buf_fl(pcache_htable_t *ht, const str *key, char *buf,
		unsigned int buflen, unsigned int *vlen, unsigned int *needed,
		unsigned int *expires, unsigned char *rflags)
{
	(void)ht; (void)key; (void)buflen; (void)needed;
	if (rec_len < 0)
		return -2;
	memcpy(buf, rec, (size_t)rec_len);
	*vlen = (unsigned int)rec_len;
	*expires = rec_exp;
	*rflags = rec_fl;
	return 0;
}
int pcache_ht_store_ex(pcache_htable_t *ht, const str *key, const str *val,
		unsigned int expires, unsigned char rflags)
{
	(void)ht; (void)key;
	memcpy(rec, val->s, (size_t)val->len);
	rec_len = val->len;
	rec_exp = expires;
	rec_fl = rflags;
	return 0;
}
void hash_drop_local(pcache_htable_t *ht, const str *k) { (void)ht; (void)k; rec_len = -1; drops++; }
char *get_buf(void) { return getb; }
unsigned char *hr_buf(void) { return hrb; }
void pc_store_hot_note(pcache_htable_t *ht, const char *k, size_t kl) { (void)ht; (void)k; (void)kl; }
int pc_store_proxy_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return 1; }
int pc_store_eager_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
void pc_ev_store(pcache_htable_t *ht, const str *key, unsigned int bytes,
		unsigned int ttl) { (void)ht; (void)key; (void)bytes; (void)ttl; }
void pc_wal_upsert_fl(const char *col, const char *key, int klen,
		const char *val, int vlen, unsigned int expires_ticks,
		unsigned long long ver, unsigned char flags)
{
	(void)col; (void)key; (void)klen; (void)val; (void)vlen;
	(void)expires_ticks; (void)ver; (void)flags;
}
int pc_cluster_enabled(void) { return 0; }
void pc_neg_clear(const char *col, size_t collen, const char *key,
		size_t klen) { (void)col; (void)collen; (void)key; (void)klen; }
int pc_cluster_fleet_has(int feat, int *lacking)
{
	(void)feat;
	if (!fleet_ok && lacking)
		*lacking = 4;
	return fleet_ok;
}
int pc_shard_owner(const char *col, size_t collen, const char *key,
		size_t klen) { (void)col; (void)collen; (void)key; (void)klen; return 0; }
uint32_t pc_fwd_json_begin(int node, int jop, const char *col,
		size_t collen, const char *key, size_t klen,
		const char *path, size_t plen, const char *val, size_t vlen,
		long long by, int have_ttl, long long ttl, int nx, int xx,
		int mkpath)
{
	(void)node; (void)jop; (void)col; (void)collen; (void)key; (void)klen; (void)path;
	(void)plen; (void)val; (void)vlen; (void)by; (void)have_ttl; (void)ttl;
	(void)nx; (void)xx; (void)mkpath;
	return 0;
}
unsigned int ttl_to_abs(long long ttl) { return (unsigned int)ttl; }
void eager_push(pcache_htable_t *ht, const str *k, const char *val,
		size_t vlen, unsigned int exp, unsigned long long ver,
		unsigned char type)
{
	(void)ht; (void)k; (void)val; (void)vlen; (void)exp; (void)ver; (void)type;
}
int fwd_fail_code(void) { return PC_OP_ERR_FWD; }
int op_refused(pcache_htable_t *ht) { (void)ht; return refused; }
const char *col_name_of(pcache_htable_t *ht) { (void)ht; return "c"; }
pthread_mutex_t *jp_lock(const char *key, int klen) { (void)key; (void)klen; return &mu; }
const char pc_json_wrongtype_msg[] = "Existing key has wrong Redis type";

static int run(int script, long long ttl, const char *tok)
{
	const char *e = NULL;
	int res = -1;

	if (slock_local(&T, "lk", 2, script, -1, ttl, tok, strlen(tok), &res, &e) != 0)
		return -1;
	return res;
}

int main(void)
{
	const char *e = NULL;
	char big[5000];
	int res = 0, lacking = 0;
	unsigned int park = 0;
	str k = { "lk", 2 };

	printf("slocktest\n");
	CHK(run(PC_SLOCK_PROBE, 0, "") == 1 && rec_len < 0, "the probe answers true and keeps nothing");
	CHK(run(PC_SLOCK_EXISTS, 0, "a") == 0, "no record: a's lock does not exist");
	CHK(run(PC_SLOCK_SAVE, 30000, "a") == 1, "a takes the write lock");
	CHK(rec_fl == PCACHE_F_LOCK && rec[0] == 1 && rec[4] == 2,
		"the record: version 1, a and the write marker, the lock flag");
	CHK(rec_exp == 30, "its ttl is the lock's, in seconds");
	CHK(run(PC_SLOCK_EXISTS, 0, "a") == 1, "a's lock exists");
	CHK(run(PC_SLOCK_SAVE, 30000, "b") == 0, "b is refused the write lock a holds");
	CHK(run(PC_SLOCK_READ, 30000, "b") == 0, "b is refused a read lock under a's write lock");
	CHK(run(PC_SLOCK_SAVE, 30000, "a") == 1, "a takes its write lock again");
	CHK(run(PC_SLOCK_REFRESH, 60000, "b") == 0, "b cannot refresh a's lock");
	CHK(run(PC_SLOCK_REFRESH, 60000, "a") == 1 && rec_exp == 60, "a refreshes it");
	CHK(run(PC_SLOCK_RELEASE, 0, "b") == 0, "b cannot release a's lock");
	CHK(run(PC_SLOCK_RELEASE, 0, "a") == 1 && rec_len < 0 && drops == 1,
		"a releases it and the emptied record is no key");

	/* read locks share */
	CHK(run(PC_SLOCK_READ, 30000, "r1") == 1 && run(PC_SLOCK_READ, 30000, "r2") == 1,
		"two read locks share the key");
	CHK(run(PC_SLOCK_SAVE, 30000, "w") == 0, "a write lock is refused while read locks are held");
	CHK(run(PC_SLOCK_SAVE, 30000, "r1") == 0, "r1 cannot upgrade beside r2");
	run(PC_SLOCK_RELEASE, 0, "r2");
	CHK(run(PC_SLOCK_SAVE, 30000, "r1") == 1, "r1 alone upgrades to the write lock");

	/* expiry */
	now_ms += 30001;
	CHK(run(PC_SLOCK_EXISTS, 0, "r1") == 0, "past its expiry the lock is gone");
	CHK(run(PC_SLOCK_SAVE, 1000, "c") == 1, "another token takes the expired lock");

	/* the refusals */
	memset(big, 'x', sizeof big - 1);
	big[sizeof big - 1] = 0;
	CHK(slock_local(&T, "lk", 2, PC_SLOCK_SAVE, -1, 1000, big, strlen(big), &res, &e) == -1,
		"a token over the limit is refused");
	CHK(slock_local(&T, "lk", 2, 99, -1, 1000, "c", 1, &res, &e) == -1, "an unknown script refused");
	rec_len = 3;
	memcpy(rec, "old", 3);
	rec_fl = 0;
	CHK(run(PC_SLOCK_SAVE, 1000, "c") == 0 && rec_len == 3,
		"an old-format string lock: false, untouched");
	rec_fl = PCACHE_F_HASH;
	CHK(slock_local(&T, "lk", 2, PC_SLOCK_SAVE, -1, 1000, "c", 1, &res, &e) == -1 &&
		e == pc_json_wrongtype_msg, "a hash in the key: the wrong type");
	rec_fl = PCACHE_F_LOCK;
	rec[0] = 9;
	CHK(slock_local(&T, "lk", 2, PC_SLOCK_SAVE, -1, 1000, "c", 1, &res, &e) == -1,
		"a corrupt lock record refused");
	rec_len = -1;

	/* op_slock's gates */
	CHK(op_slock(&T, &k, PC_SLOCK_PROBE, -1, 0, "", 0, &res, &park, &lacking) == PC_OP_OK &&
		res == 1, "op_slock: the probe needs no gate");
	refused = 1;
	CHK(op_slock(&T, &k, PC_SLOCK_SAVE, -1, 1000, "a", 1, &res, &park, &lacking) ==
		PC_OP_ERR_WRFAIL, "a refused write: WRFAIL");
	refused = 0;
	fleet_ok = 0;
	CHK(op_slock(&T, &k, PC_SLOCK_SAVE, -1, 1000, "a", 1, &res, &park, &lacking) ==
		PC_OP_ERR_GATE && lacking == 4, "an older member: GATE, naming it");
	fleet_ok = 1;
	CHK(op_slock(&T, &k, PC_SLOCK_SAVE, -1, 1000, big, strlen(big), &res, &park, &lacking) ==
		PC_OP_ERR_2BIG, "a token over the limit: 2BIG");
	CHK(op_slock(&T, &k, PC_SLOCK_SAVE, -1, 1000, "a", 1, &res, &park, &lacking) == PC_OP_OK &&
		res == 1, "answered here");

	printf(fails ? "slocktest: %d FAILED\n" : "slocktest: all passed\n", fails);
	return fails != 0;
}

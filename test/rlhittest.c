/* rlhittest.c - RL.HIT (rlhit.c): the sliding window over one record on a fake clock - hits
 * counted, the oldest falling out, the limit, the wrong type, the clock never going back for a
 * key - and op_rlhit's gates, over a one-record stub store and a stubbed cluster. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include "store.h"
#include "events.h"
#include "wal.h"
#include "cluster.h"
#include "verbs.h"
#include "verbsint.h"
#include "rlhit.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the wall clock, a one-record store, the cluster, the verbs helpers ---------- */
static long long now_ms = 1700000000000LL;
static unsigned char rec[16 + 8 * (PC_RL_MAX + 1)];
static int rec_len = -1, strict, refused, fleet_ok = 1, cl_on, owner;
static unsigned char rec_fl;
static unsigned int rec_exp, fwd_req;
static pcache_htable_t T;
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
__thread unsigned long long pcache_last_ver;

int clock_gettime(clockid_t c, struct timespec *ts)
{
	(void)c;
	ts->tv_sec = now_ms / 1000;
	ts->tv_nsec = (now_ms % 1000) * 1000000;
	return 0;
}

int pcache_ht_fetch_ex(pcache_htable_t *ht, const str *key, str *val,
		unsigned int *expires, unsigned char *rflags)
{
	(void)ht; (void)key;
	if (rec_len < 0)
		return -2;
	val->s = malloc((size_t)rec_len + 1);
	memcpy(val->s, rec, (size_t)rec_len);
	val->len = rec_len;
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
	pcache_last_ver++;
	return 0;
}

int pc_store_types_strict(pcache_htable_t *ht) { (void)ht; return strict; }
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
int pc_cluster_enabled(void) { return cl_on; }
void pc_neg_clear(const char *col, size_t collen, const char *key,
		size_t klen) { (void)col; (void)collen; (void)key; (void)klen; }
int pc_cluster_fleet_has(int feat, int *lacking)
{
	(void)feat;
	if (!fleet_ok && lacking)
		*lacking = 3;
	return fleet_ok;
}
int pc_shard_owner(const char *col, size_t collen, const char *key,
		size_t klen) { (void)col; (void)collen; (void)key; (void)klen; return owner; }
uint32_t pc_fwd_json_begin(int node, int jop, const char *col,
		size_t collen, const char *key, size_t klen,
		const char *path, size_t plen, const char *val, size_t vlen,
		long long by, int have_ttl, long long ttl, int nx, int xx,
		int mkpath)
{
	(void)node; (void)col; (void)collen; (void)key; (void)klen; (void)path;
	(void)plen; (void)val; (void)vlen; (void)by; (void)have_ttl; (void)ttl;
	(void)nx; (void)xx; (void)mkpath;
	return jop == PC_JOP_RLHIT ? fwd_req : 0;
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

static int hit(long long win, long long lim, long long *cnt, int *al)
{
	const char *e = NULL;

	return rl_hit_local(&T, "k", 1, win, lim, cnt, al, &e);
}

int main(void)
{
	unsigned char b[8];
	long long cnt = 0;
	int al = 0, i, lacking = 0;
	unsigned int park = 0;
	const char *e = NULL;
	str k = { "k", 1 };

	printf("rlhittest\n");
	rl_w64(b, 0x0102030405060708ULL);
	CHK(b[0] == 8 && b[7] == 1 && rl_r64(b) == 0x0102030405060708ULL,
		"the record's u64 is little-endian and reads back");

	CHK(hit(1000, 3, &cnt, &al) == 0 && cnt == 1 && al, "the first hit: 1, allowed");
	now_ms += 100;
	hit(1000, 3, &cnt, &al);
	now_ms += 100;
	hit(1000, 3, &cnt, &al);
	CHK(cnt == 3 && al, "the third hit inside the window: 3, allowed");
	now_ms += 100;
	hit(1000, 3, &cnt, &al);
	CHK(cnt == 4 && !al, "the fourth: 4, refused (it is still recorded)");
	CHK(rec_fl == PCACHE_F_RL && rec_len == 8 + 8 * 4 && rec[0] == 1 && rec[4] == 4,
		"the record: version 1, four times, the RL flag");
	CHK(rec_exp == 1000 / 1000 + 2, "its ttl outlives the window");
	now_ms += 700;
	hit(1000, 3, &cnt, &al);
	CHK(cnt == 4 && !al, "the first hit falls out of the window at 1000 ms");
	now_ms += 1000;
	hit(1000, 3, &cnt, &al);
	CHK(cnt == 1 && al, "past the window: only the new hit counts");
	now_ms -= 5000;
	hit(1000, 3, &cnt, &al);
	CHK(cnt == 2, "a clock going back counts at the key's last time");
	hit(1000, 0, &cnt, &al);
	CHK(al, "limit 0: always allowed");

	/* the record holds at most PC_RL_MAX: the oldest goes */
	rec_len = -1;
	for (i = 0; i < PC_RL_MAX + 5; i++)
		hit(10000000, 0, &cnt, &al);
	CHK(cnt == PC_RL_MAX, "the record caps at PC_RL_MAX hits");

	/* a string in the key: loose replaces it, strict refuses */
	rec_len = 3;
	rec_fl = 0;
	memcpy(rec, "abc", 3);
	strict = 1;
	CHK(rl_hit_local(&T, "k", 1, 1000, 3, &cnt, &al, &e) == -1 &&
		e == pc_json_wrongtype_msg, "strict types: a string refused as the wrong type");
	strict = 0;
	CHK(hit(1000, 3, &cnt, &al) == 0 && cnt == 1, "loose types: the string is replaced");

	/* op_rlhit's gates */
	refused = 1;
	CHK(op_rlhit(&T, &k, 1000, 3, &cnt, &al, &park, &lacking) == PC_OP_ERR_WRFAIL,
		"a refused write: WRFAIL");
	refused = 0;
	fleet_ok = 0;
	CHK(op_rlhit(&T, &k, 1000, 3, &cnt, &al, &park, &lacking) == PC_OP_ERR_GATE &&
		lacking == 3, "a member without the type: GATE, naming it");
	fleet_ok = 1;
	cl_on = 1;
	owner = 2;
	fwd_req = 77;
	CHK(op_rlhit(&T, &k, 1000, 3, &cnt, &al, &park, &lacking) == PC_OP_PARKED &&
		park == 77, "another node decides: forwarded and parked");
	fwd_req = 0;
	CHK(op_rlhit(&T, &k, 1000, 3, &cnt, &al, &park, &lacking) == PC_OP_ERR_FWD,
		"a forward not begun: its failure code");
	owner = 0;
	CHK(op_rlhit(&T, &k, 1000, 3, &cnt, &al, &park, &lacking) == PC_OP_OK,
		"this node decides: answered here");
	CHK(strstr(rl_gate_text(5), "node 5") != NULL, "the gate text names the member");

	printf(fails ? "rlhittest: %d FAILED\n" : "rlhittest: all passed\n", fails);
	return fails != 0;
}

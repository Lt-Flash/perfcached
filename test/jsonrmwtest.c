/* jsonrmwtest.c - the JSON read-modify-write (jsonrmw.c) on a one-record stub store with the real
 * jsonpath: GET's fragment is borrowed from the thread's buffer, SET creates and edits, DEL, INCR,
 * the wrong type, the refused write; the key stripe; a JSON.GET pull park's arguments. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "store.h"
#include "events.h"
#include "wal.h"
#include "cluster.h"
#include "jsonpath.h"
#include "upstream.h"
#include "verbs.h"
#include "verbsint.h"
#include "hcmd.h"
#include "rlhit.h"
#include "slock.h"
#include "jsonrmw.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: a one-record store, the cluster, the verbs helpers ----------------------- */
static char rec[VAL_MAX + 1];
static int rec_len = -1, strict, refused, cl_on, owner, stores;
static unsigned char rec_fl;
static unsigned int rec_exp, pull_req;
static pcache_htable_t T;
__thread unsigned long long pcache_last_ver;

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
	rec[val->len] = 0;
	rec_len = val->len;
	rec_exp = expires;
	rec_fl = rflags;
	stores++;
	return 0;
}
int pcache_ht_getmeta(pcache_htable_t *ht, const str *key,
		unsigned long long *ver, unsigned int *wtick)
{
	(void)ht; (void)key; (void)ver; (void)wtick;
	return rec_len < 0 ? -2 : 0;
}
int pc_store_types_strict(pcache_htable_t *ht) { (void)ht; return strict; }
void pc_store_hot_note(pcache_htable_t *ht, const char *k, size_t kl) { (void)ht; (void)k; (void)kl; }
int pc_store_proxy_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return 1; }
int pc_store_pull_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
pcache_htable_t *pc_store_find(const char *name, size_t nlen) { (void)name; (void)nlen; return &T; }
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
int pc_cluster_replicas(void) { return 0; }
void pc_neg_clear(const char *col, size_t collen, const char *key,
		size_t klen) { (void)col; (void)collen; (void)key; (void)klen; }
int pc_neg_hit(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return 0;
}
int pc_spread_in_set(unsigned slot, int node_id, int k) { (void)slot; (void)node_id; (void)k; return 1; }
int pc_spread_pick_peer(unsigned slot, int k) { (void)slot; (void)k; return 0; }
int pc_upstream_allowed(const char *col, size_t collen, const char *k,
		size_t kl) { (void)col; (void)collen; (void)k; (void)kl; return 1; }
int pc_shard_owner(const char *col, size_t collen, const char *key,
		size_t klen) { (void)col; (void)collen; (void)key; (void)klen; return owner; }
uint32_t pc_pull_begin_at(const char *col, size_t collen, const char *key,
		size_t klen, int node)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)node;
	return pull_req;
}
unsigned int ttl_to_abs(long long ttl) { return (unsigned int)ttl; }
void eager_push(pcache_htable_t *ht, const str *k, const char *val,
		size_t vlen, unsigned int exp, unsigned long long ver,
		unsigned char type)
{
	(void)ht; (void)k; (void)val; (void)vlen; (void)exp; (void)ver; (void)type;
}
int op_refused(pcache_htable_t *ht) { (void)ht; return refused; }
const char *wr_refused_msg(void) { return "writes refused"; }
const char *col_name_of(pcache_htable_t *ht) { (void)ht; return "c"; }
const char pc_json_wrongtype_msg[] = "Existing key has wrong Redis type";
unsigned long long rl_r64(const unsigned char *p) { (void)p; return 0; }
int rl_hit_local(pcache_htable_t *ht, const char *key, int klen,
		long long window_ms, long long limit, long long *count,
		int *allowed, const char **errmsg)
{
	(void)ht; (void)key; (void)klen; (void)window_ms; (void)limit; (void)errmsg;
	*count = 9;
	*allowed = 1;
	return 0;
}
int slock_local(pcache_htable_t *ht, const char *key, int klen,
		int script, long long now_arg, long long ttl_ms,
		const char *tok, size_t toklen, int *result,
		const char **errmsg)
{
	(void)ht; (void)key; (void)klen; (void)now_arg; (void)ttl_ms; (void)tok;
	(void)toklen; (void)errmsg;
	*result = script == 5;
	return 0;
}
int hcmd_remote(pcache_htable_t *ht, const char *val, int vlen,
		char **frag_out, int *fraglen_out)
{
	(void)ht; (void)val; (void)vlen;
	*frag_out = jr_out;
	*fraglen_out = 0;
	return 0;
}
/* the forward encoding, as verbs.c's: [argc u16][(len u32)(bytes)] x argc */
unsigned char *hcmd_enc_heap(int argc, const char *const *argv,
		const size_t *argl, size_t *need_out)
{
	size_t need = 2, o = 2;
	unsigned char *enc;
	int i;

	for (i = 0; i < argc; i++)
		need += 4 + argl[i];
	enc = malloc(need);
	enc[0] = (unsigned char)argc;
	enc[1] = (unsigned char)(argc >> 8);
	for (i = 0; i < argc; i++) {
		enc[o] = (unsigned char)argl[i];
		enc[o + 1] = enc[o + 2] = enc[o + 3] = 0;
		memcpy(enc + o + 4, argv[i], argl[i]);
		o += 4 + argl[i];
	}
	*need_out = need;
	return enc;
}
int hcmd_decode(const unsigned char *p, size_t vlen,
		const char **argv, size_t *argl, int *argc_out)
{
	size_t o = 2;
	int i, n = p[0] | p[1] << 8;

	for (i = 0; i < n; i++) {
		argl[i] = p[o];
		argv[i] = (const char *)p + o + 4;
		o += 4 + argl[i];
	}
	*argc_out = n;
	return o == vlen ? 0 : -1;
}

static int rmw(int op, const char *path, const char *val, char **frag, int *fl,
		long long *nv, const char **e)
{
	return pc_json_rmw(&T, "doc", 3, op, path, (int)strlen(path), val,
		val ? (int)strlen(val) : 0, 1, 0, 0, 0, 0, 0, frag, fl, nv, NULL, e);
}

int main(void)
{
	char *frag = NULL;
	int fl = 0, sh;
	long long nv = 0;
	const char *e = NULL;
	unsigned int park = 0;

	printf("jsonrmwtest\n");
	CHK(jp_lock("abc", 3) == jp_lock("abc", 3), "one key, one stripe");
	CHK(!strcmp(jp_strerror(PC_JP_E_PATH), "bad path") &&
		!strcmp(jp_strerror(-999), "json path error"), "the path error texts");

	CHK(rmw(PC_JOP_GET, "$", NULL, &frag, &fl, &nv, &e) == 1, "GET of an absent key: 1");
	CHK(rmw(PC_JOP_DEL, "$.a", NULL, &frag, &fl, &nv, &e) == 1, "DEL of an absent key: 1");
	CHK(rmw(PC_JOP_SET, "$.a", "1", &frag, &fl, &nv, &e) == -1 &&
		!strcmp(e, "no such key"), "SET of a path on an absent key: no such key");
	CHK(rmw(PC_JOP_SET, "$", "{\"a\":1,\"b\":[1,2]}", &frag, &fl, &nv, &e) == 0 &&
		rec_fl == PCACHE_F_JSON && stores == 1, "SET $ creates the document");
	CHK(rmw(PC_JOP_GET, "$.b", NULL, &frag, &fl, &nv, &e) == 0 && frag == jr_out &&
		fl == 5 && !memcmp(frag, "[1,2]", 5), "GET's fragment is borrowed from jr_out");
	CHK(rmw(PC_JOP_SET, "$.a", "7", &frag, &fl, &nv, &e) == 0 &&
		strstr(rec, "\"a\":7") != NULL, "SET of a path edits the document");
	CHK(rmw(PC_JOP_INCR, "$.a", NULL, &frag, &fl, &nv, &e) == 0 && nv == 8,
		"INCR by 1: 8");
	CHK(rmw(PC_JOP_DEL, "$.b", NULL, &frag, &fl, &nv, &e) == 0 &&
		strstr(rec, "\"b\"") == NULL, "DEL removes the member");
	CHK(rmw(PC_JOP_DEL, "$.zz", NULL, &frag, &fl, &nv, &e) == 1, "DEL of no such member: 1");
	CHK(rmw(PC_JOP_GET, "$.zz", NULL, &frag, &fl, &nv, &e) == 1, "GET of no such member: 1");
	refused = 1;
	CHK(rmw(PC_JOP_SET, "$.a", "1", &frag, &fl, &nv, &e) == -1 &&
		!strcmp(e, "writes refused"), "a refused write says so");
	CHK(rmw(PC_JOP_GET, "$.a", NULL, &frag, &fl, &nv, &e) == 0, "a read is not refused");
	refused = 0;

	/* a string in the key */
	memcpy(rec, "plain", 5);
	rec_len = 5;
	rec_fl = 0;
	strict = 1;
	CHK(rmw(PC_JOP_GET, "$", NULL, &frag, &fl, &nv, &e) == -1 &&
		e == pc_json_wrongtype_msg, "strict: GET of a string is the wrong type");
	CHK(rmw(PC_JOP_SET, "$", "1", &frag, &fl, &nv, &e) == -1 &&
		e == pc_json_wrongtype_msg, "strict: SET over a string is the wrong type");
	strict = 0;

	/* the other ops through the same entry */
	CHK(rmw(PC_JOP_RLHIT, "", NULL, &frag, &fl, &nv, &e) == 0 && nv == 9,
		"RLHIT runs the rate limiter");
	CHK(pc_json_rmw(&T, "doc", 3, PC_JOP_SLOCK, "", 0, "short", 5, 0, 0, 0, 0, 0, 0,
		&frag, &fl, &nv, NULL, &e) == -1, "a short lock request is refused");
	rec_fl = PCACHE_F_JSON;
	CHK(rmw(PC_JOP_HCMD_READ, "", NULL, &frag, &fl, &nv, &e) == -1 &&
		e == pc_json_wrongtype_msg, "a hash read of a document: the wrong type");

	/* a JSON.GET's pull park */
	CHK(pc_jget_park(&T, "doc", 3, "$.a", 3, 2, &park) == 0, "no cluster: no park");
	cl_on = 1;
	owner = 3;
	pull_req = 41;
	CHK(pc_jget_park(&T, "doc", 3, "$.a", 3, 2, &park) == 1 && park == 41 &&
		hcmd_park_args_v != NULL, "an owner elsewhere: parked on a pull, the args left");
	sh = pc_jget_park_shape(hcmd_park_args_v, hcmd_park_argl_v);
	CHK(sh == 2, "the shape reads back from the park args");
	CHK(pc_jget_render_pull(hcmd_park_args_v, hcmd_park_argl_v, "c", 1,
		"{\"a\":5}", 7, 1, PCACHE_F_JSON, &frag, &fl) == 0 && fl == 1 && frag[0] == '5',
		"the pulled record renders the path");
	CHK(pc_jget_render_pull(hcmd_park_args_v, hcmd_park_argl_v, "c", 1,
		NULL, 0, 0, 0, &frag, &fl) == 1, "a pulled miss: 1");

	printf(fails ? "jsonrmwtest: %d FAILED\n" : "jsonrmwtest: all passed\n", fails);
	return fails != 0;
}

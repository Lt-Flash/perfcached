/* hcmdtest.c - the hash commands (hcmd.c) on the real hashrec over a one-record stub store, cluster
 * off: the table and its arity rules, the forward encoding round trip, HSET/HGET/HMGET/HDEL/HLEN/
 * HINCRBY/HGETALL replies rendered as RESP, the wrong type, the refused write and the gate. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "store.h"
#include "cluster.h"
#include "hashrec.h"
#include "ptree.h"
#include "json.h"
#include "verbs.h"
#include "verbsint.h"
#include "jsonrmw.h"
#include "hcmd.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: a one-record store, the cluster off, the verbs helpers ------------------- */
static pcache_htable_t T;
static char rec[VAL_MAX], getb[VAL_MAX];
static unsigned char hrb[PC_HR_MAX + 64];
static int rec_len = -1, refused, fleet_ok = 1;
static unsigned char rec_fl;
static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
__thread unsigned char *hcmd_park_args_v;
__thread size_t hcmd_park_argl_v;
__thread char *jr_doc, *jr_out;

int pcache_ht_fetch_buf_fl(pcache_htable_t *ht, const str *key, char *buf,
		unsigned int buflen, unsigned int *vlen, unsigned int *needed,
		unsigned int *expires, unsigned char *rflags)
{
	(void)ht; (void)key; (void)buflen; (void)needed;
	if (rec_len < 0)
		return -2;
	memcpy(buf, rec, (size_t)rec_len);
	*vlen = (unsigned int)rec_len;
	if (expires)
		*expires = 0;
	if (rflags)
		*rflags = rec_fl;
	return 0;
}
int hash_store_local(pcache_htable_t *ht, const str *k,
		const unsigned char *r, size_t n, unsigned int exp)
{
	(void)ht; (void)k; (void)exp;
	memcpy(rec, r, n);
	rec_len = (int)n;
	rec_fl = PCACHE_F_HASH;
	return 0;
}
void hash_drop_local(pcache_htable_t *ht, const str *k) { (void)ht; (void)k; rec_len = -1; }
char *get_buf(void) { return getb; }
unsigned char *hr_buf(void) { return hrb; }
pthread_mutex_t *jp_lock(const char *key, int klen) { (void)key; (void)klen; return &mu; }
const char *col_name_of(pcache_htable_t *ht) { (void)ht; return "c"; }
int fwd_fail_code(void) { return PC_OP_ERR_FWD; }
int op_refused(pcache_htable_t *ht) { (void)ht; return refused; }
const char *wr_refused_msg(void) { return "writes refused"; }
int pc_cluster_enabled(void) { return 0; }
int pc_cluster_fleet_has(int feat, int *lacking)
{
	(void)feat;
	if (!fleet_ok && lacking)
		*lacking = 2;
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
uint32_t pc_pull_begin_at(const char *col, size_t collen, const char *key,
		size_t klen, int holder_node)
{
	(void)col; (void)collen; (void)key; (void)klen; (void)holder_node;
	return 0;
}
int read_pull_peer(pcache_htable_t *ht, const char *cn, int shard,
		int owner, const char *key, size_t klen)
{
	(void)ht; (void)cn; (void)shard; (void)owner; (void)key; (void)klen;
	return 0;
}
int pc_store_proxy_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return 1; }
int pc_store_eager_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
void pc_store_hot_note(pcache_htable_t *ht, const char *k, size_t kl) { (void)ht; (void)k; (void)kl; }

/* ---- one command, its reply as RESP text ------------------------------------------------- */
static char resp[4096];

static int cmd(const char *line)
{
	char buf[512], *p, *save = NULL;
	const char *argv[16];
	size_t argl[16];
	int argc = 0, ci, rc, lacking = 0;
	unsigned int park = 0;
	struct pc_tw t;
	struct pc_jw w;

	snprintf(buf, sizeof buf, "%s", line);
	for (p = strtok_r(buf, " ", &save); p && argc < 16; p = strtok_r(NULL, " ", &save)) {
		argv[argc] = p;
		argl[argc++] = strlen(p);
	}
	resp[0] = 0;
	ci = hcmd_find(argv[0], argl[0]);
	if (ci < 0 || !hcmd_arity_ok(ci, argc))
		return -100;
	pc_tw_init(&t, NULL, 0);
	rc = op_hcmd(&T, ci, argc, argv, argl, &t, &park, &lacking);
	if (rc == PC_OP_OK && pc_tw_done(&t) == 0) {
		pc_jw_init(&w, resp, sizeof resp - 1);
		pc_tree_resp(&w, t.b, t.n);
		resp[w.len] = 0;
	}
	pc_tw_free(&t);
	return rc;
}

int main(void)
{
	static const char *const names[] = { "HSET", "HSETNX", "HMSET", "HGET", "HMGET",
		"HDEL", "HEXISTS", "HLEN", "HSTRLEN", "HKEYS", "HVALS", "HGETALL", "HINCRBY",
		"HINCRBYFLOAT", "HRANDFIELD", "HSCAN" };
	const char *av[3] = { "HGET", "key", "field" }, *dv[16];
	size_t al[3] = { 4, 3, 5 }, dl[16], need = 0;
	unsigned char *enc;
	int i, ok = 1, dc = 0;
	char lc[32];

	printf("hcmdtest\n");
	for (i = 0; i < 16; i++) {
		size_t j, n = strlen(names[i]);

		for (j = 0; j <= n; j++)
			lc[j] = (char)(names[i][j] >= 'A' && names[i][j] <= 'Z' ?
				names[i][j] + 32 : names[i][j]);
		if (hcmd_find(names[i], n) != i || hcmd_find(lc, n) != i ||
		        strcmp(hcmds[i].name, names[i]) || strcmp(hcmds[i].lower, lc))
			ok = 0;
	}
	CHK(ok, "all 16 hash commands in their rows, found in either case");
	CHK(hcmd_find("HFOO", 4) < 0 && hcmd_find("HGE", 3) < 0, "unknown names are not found");
	CHK(hcmds[hcmd_find("HSET", 4)].write && !hcmds[hcmd_find("HGET", 4)].write,
		"HSET writes, HGET reads");
	CHK(hcmd_arity_ok(hcmd_find("HSET", 4), 4) && !hcmd_arity_ok(hcmd_find("HSET", 4), 5) &&
		hcmd_arity_ok(hcmd_find("HSET", 4), 6), "HSET takes field-value pairs");
	CHK(hcmd_arity_ok(hcmd_find("HGET", 4), 3) && !hcmd_arity_ok(hcmd_find("HGET", 4), 4) &&
		!hcmd_arity_ok(hcmd_find("HGET", 4), 2), "HGET takes exactly a field");
	CHK(!hcmd_arity_ok(hcmd_find("HRANDFIELD", 10), 5), "HRANDFIELD at most 4 arguments");

	enc = hcmd_enc_heap(3, av, al, &need);
	CHK(enc && need == 2 + 3 * 4 + 12 && hcmd_decode(enc, need, dv, dl, &dc) == 0 && dc == 3 &&
		dl[2] == 5 && !memcmp(dv[2], "field", 5), "the forward encoding round-trips");
	CHK(hcmd_decode(enc, need - 1, dv, dl, &dc) != 0, "a cut encoding is refused");
	CHK(rd_u32((const unsigned char *)"\x01\x02\x00\x00") == 0x201, "rd_u32 is little-endian");
	free(enc);

	CHK(cmd("HGET k f") == PC_OP_OK && !strcmp(resp, "$-1\r\n"), "HGET on no key: nil");
	CHK(cmd("HSET k f v g w") == PC_OP_OK && !strcmp(resp, ":2\r\n"), "HSET of two new fields: 2");
	CHK(cmd("HGET k f") == PC_OP_OK && !strcmp(resp, "$1\r\nv\r\n"), "HGET: the value");
	CHK(cmd("HSET k f x") == PC_OP_OK && !strcmp(resp, ":0\r\n"), "HSET over a field: 0");
	CHK(cmd("HMGET k f zz") == PC_OP_OK && !strcmp(resp, "*2\r\n$1\r\nx\r\n$-1\r\n"),
		"HMGET: a value and a nil");
	CHK(cmd("HLEN k") == PC_OP_OK && !strcmp(resp, ":2\r\n"), "HLEN: 2");
	CHK(cmd("HINCRBY k n 5") == PC_OP_OK && !strcmp(resp, ":5\r\n"), "HINCRBY of a new field: 5");
	CHK(cmd("HINCRBY k f 1") == PC_OP_OK && !strncmp(resp, "-ERR", 4),
		"HINCRBY of a non-integer: an error");
	CHK(cmd("HDEL k f g n") == PC_OP_OK && !strcmp(resp, ":3\r\n") && rec_len < 0,
		"HDEL of every field: 3, and the empty hash is no key");
	CHK(cmd("HSET k f") == -100, "a short HSET is refused by the table");

	memcpy(rec, "str", 3);
	rec_len = 3;
	rec_fl = 0;
	CHK(cmd("HGET k f") == PC_OP_OK && !strncmp(resp, "-WRONGTYPE", 10), "a string key: WRONGTYPE");
	rec_len = -1;
	refused = 1;
	CHK(cmd("HSET k f v") == PC_OP_ERR_WRFAIL, "a refused write: WRFAIL");
	CHK(cmd("HGET k f") == PC_OP_OK, "a read is not refused");
	refused = 0;
	fleet_ok = 0;
	CHK(cmd("HGET k f") == PC_OP_ERR_GATE && strstr(hc_gate_text(2), "node 2") != NULL,
		"a member without the type: GATE, naming it");
	fleet_ok = 1;

	printf(fails ? "hcmdtest: %d FAILED\n" : "hcmdtest: all passed\n", fails);
	return fails != 0;
}

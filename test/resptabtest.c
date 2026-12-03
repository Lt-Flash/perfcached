/* resptabtest.c - the RESP command table (resptab.c): every command reaches its handler in any
 * case, before and after the index is built; unknown names refused; the auth, LOADING and
 * subscribed gates; the resp_collections parsers.  Handlers and the planes around are stubbed. */
#include <stdio.h>
#include <string.h>
#include "store.h"
#include "cluster.h"
#include "upstream.h"
#include "json.h"
#include "respout.h"
#include "verbs.h"
#include "verbsint.h"
#include "hcmd.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the handlers: each notes its name ----------------------------------------------------- */
static const char *last;
#define H(n) int n(struct resp_ctx *c) { (void)c; last = #n; return 0; }
H(rh_auth) H(rh_client) H(rh_cluster) H(rh_command) H(rh_config) H(rh_dbsize) H(rh_del)
H(rh_delex) H(rh_echo) H(rh_eval) H(rh_exists) H(rh_expire) H(rh_flush) H(rh_get) H(rh_hash)
H(rh_hello) H(rh_incr) H(rh_info) H(rh_json) H(rh_json_debug) H(rh_keys) H(rh_memory) H(rh_mget)
H(rh_ping) H(rh_psubscribe) H(rh_publish) H(rh_pubsub) H(rh_punsubscribe) H(rh_quit) H(rh_reset)
H(rh_rlhit) H(rh_scan) H(rh_script) H(rh_select) H(rh_set) H(rh_slowlog) H(rh_subscribe)
H(rh_time) H(rh_ttl) H(rh_type) H(rh_unsubscribe)

/* ---- the planes around the door ------------------------------------------------------------ */
static pcache_htable_t T;
static const char *colls;
static int denied, subscribed;

const char *pc_resp_collections(void) { return colls; }
int serving_denied(void) { return denied; }
int pc_pubsub_count(void *conn) { (void)conn; return subscribed; }
pcache_htable_t *pc_store_find(const char *name, size_t nlen) { (void)name; (void)nlen; return &T; }
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return 0; }
const char *col_name_of(pcache_htable_t *ht) { (void)ht; return "0"; }
struct pc_member *members_scratch(void) { return NULL; }
int pc_cluster_enabled(void) { return 0; }
int pc_cluster_members(struct pc_member *out, int max) { (void)out; (void)max; return 0; }
int pc_cluster_replicas(void) { return 0; }
int pc_shard_owner(const char *col, size_t collen, const char *key,
		size_t klen) { (void)col; (void)collen; (void)key; (void)klen; return 0; }
int pc_spread_in_set(unsigned slot, int node_id, int k) { (void)slot; (void)node_id; (void)k; return 1; }
int pc_spread_pick_peer(unsigned slot, int k) { (void)slot; (void)k; return 0; }
int pc_conn_rt_fetcher(void *conn) { (void)conn; return 0; }
int pc_conn_upstream_retry(void *conn) { (void)conn; return 0; }
int pc_mget_parked(void) { return 0; }
void pc_obs_unknown(int dialect, const char *cmd, size_t clen,
		const char *sub, size_t slen, void *connrow)
{
	(void)dialect; (void)cmd; (void)clen; (void)sub; (void)slen; (void)connrow;
}
void pc_obs_unknown_preauth(int dialect) { (void)dialect; }
int pc_upstream_any(void) { return 0; }
void pc_upstream_chain_note(const char *col, size_t collen) { (void)col; (void)collen; }
void pc_upstream_lost_spent(void) { }
void pc_upstream_test_pause(void) { }
int pc_upstream_resp_pass(const char *col, size_t collen, char *const *argv,
		const size_t *argl, int nargs, struct pc_jw *out, void *conn)
{
	(void)col; (void)collen; (void)argv; (void)argl; (void)nargs; (void)out; (void)conn;
	return PC_UPG_PROCEED;
}
int pc_upstream_resp_gate(pcache_htable_t *ht, const char *col, size_t collen,
		char *const *argv, const size_t *argl, int nargs,
		struct pc_jw *out, void *conn)
{
	(void)ht; (void)col; (void)collen; (void)argv; (void)argl; (void)nargs; (void)out;
	(void)conn;
	return PC_UPG_PROCEED;
}
int pc_upstream_resp_lost(pcache_htable_t *ht, const char *col, size_t collen,
		char *const *argv, const size_t *argl, int nargs)
{
	(void)ht; (void)col; (void)collen; (void)argv; (void)argl; (void)nargs;
	return 0;
}

/* the table as it stands: every name, the handler it reaches */
static const char *const rows[][2] = {
	{ "PING", "rh_ping" }, { "ECHO", "rh_echo" }, { "QUIT", "rh_quit" },
	{ "AUTH", "rh_auth" }, { "HELLO", "rh_hello" }, { "SUBSCRIBE", "rh_subscribe" },
	{ "UNSUBSCRIBE", "rh_unsubscribe" }, { "PSUBSCRIBE", "rh_psubscribe" },
	{ "PUNSUBSCRIBE", "rh_punsubscribe" }, { "PUBLISH", "rh_publish" },
	{ "PUBSUB", "rh_pubsub" }, { "RESET", "rh_reset" }, { "COMMAND", "rh_command" },
	{ "CONFIG", "rh_config" }, { "CLUSTER", "rh_cluster" }, { "CLIENT", "rh_client" },
	{ "SLOWLOG", "rh_slowlog" }, { "SELECT", "rh_select" }, { "INFO", "rh_info" },
	{ "DBSIZE", "rh_dbsize" }, { "TIME", "rh_time" }, { "FLUSHDB", "rh_flush" },
	{ "FLUSHALL", "rh_flush" }, { "GET", "rh_get" }, { "SET", "rh_set" },
	{ "SETEX", "rh_set" }, { "PSETEX", "rh_set" }, { "DEL", "rh_del" }, { "UNLINK", "rh_del" },
	{ "DELEX", "rh_delex" }, { "EVAL", "rh_eval" }, { "EVALSHA", "rh_eval" },
	{ "SCRIPT", "rh_script" }, { "EXISTS", "rh_exists" }, { "TYPE", "rh_type" },
	{ "EXPIRE", "rh_expire" }, { "PEXPIRE", "rh_expire" }, { "EXPIREAT", "rh_expire" },
	{ "PEXPIREAT", "rh_expire" }, { "TTL", "rh_ttl" }, { "PTTL", "rh_ttl" },
	{ "INCR", "rh_incr" }, { "DECR", "rh_incr" }, { "INCRBY", "rh_incr" },
	{ "DECRBY", "rh_incr" }, { "MGET", "rh_mget" }, { "KEYS", "rh_keys" }, { "SCAN", "rh_scan" },
	{ "MEMORY", "rh_memory" }, { "JSON.SET", "rh_json" }, { "JSON.GET", "rh_json" },
	{ "RL.HIT", "rh_rlhit" }, { "HSET", "rh_hash" }, { "HSETNX", "rh_hash" },
	{ "HMSET", "rh_hash" }, { "HGET", "rh_hash" }, { "HMGET", "rh_hash" }, { "HDEL", "rh_hash" },
	{ "HEXISTS", "rh_hash" }, { "HLEN", "rh_hash" }, { "HSTRLEN", "rh_hash" },
	{ "HKEYS", "rh_hash" }, { "HVALS", "rh_hash" }, { "HGETALL", "rh_hash" },
	{ "HINCRBY", "rh_hash" }, { "HINCRBYFLOAT", "rh_hash" }, { "HRANDFIELD", "rh_hash" },
	{ "HSCAN", "rh_hash" }, { "JSON.DEL", "rh_json" }, { "JSON.NUMINCRBY", "rh_json" },
	{ "JSON.ARRAPPEND", "rh_json" }, { "JSON.DEBUG", "rh_json_debug" },
};
#define NROWS ((int)(sizeof rows / sizeof rows[0]))

static char obuf[4096];
static struct pc_jw out;

/* one command through the door; the handler it reached, or NULL with the reply in obuf */
static const char *door(const char *name, int authed)
{
	char cmd[64], cur[16] = "0";
	char *argv[2] = { cmd, (char *)"k" };
	size_t argl[2] = { strlen(name), 1 }, cl = 1, klen = 0, coll = 0;
	const char *colp = NULL, *keyp = NULL;
	unsigned int park = 0;
	int quit = 0;

	snprintf(cmd, sizeof cmd, "%s", name);
	pc_jw_init(&out, obuf, sizeof obuf - 1);
	last = NULL;
	pc_verb_resp(argv, argl, 2, &out, NULL, 0, &park, &colp, &coll, &keyp, &klen,
		cur, &cl, &quit, &authed, NULL, NULL, NULL);
	obuf[out.len] = 0;
	return last;
}

static void lower(char *d, const char *s)
{
	for (; *s; s++)
		*d++ = (char)(*s >= 'A' && *s <= 'Z' ? *s + 32 : *s);
	*d = 0;
}

int main(void)
{
	char lc[64], nm[64];
	int i, bad = 0, pass;

	printf("resptabtest\n");
	/* the first lookups scan the table and build the index; then the index answers */
	for (pass = 0; pass < 2; pass++) {
		bad = 0;
		for (i = 0; i < NROWS; i++) {
			const char *h = door(rows[i][0], 1);

			lower(lc, rows[i][0]);
			if (!h || strcmp(h, rows[i][1]) || !pc_verb_resp_known(lc, strlen(lc)) ||
			        !pc_verb_resp_known(rows[i][0], strlen(rows[i][0]))) {
				printf("    %s -> %s\n", rows[i][0], h ? h : "(none)");
				bad++;
			}
		}
		CHK(!bad, "pass %d: all %d commands reach their handler, in either case", pass, NROWS);
	}
	CHK(!pc_verb_resp_known("NOPE", 4) && !pc_verb_resp_known("", 0) &&
		!pc_verb_resp_known("GETX", 4) && !pc_verb_resp_known("GE", 2),
		"unknown names are not known");
	CHK(!door("NOPE", 1) && !strncmp(obuf, "-ERR unknown command 'NOPE'", 27),
		"an unknown command: -ERR unknown command");
	CHK(!door("GET", 0) && !strncmp(obuf, "-NOAUTH", 7), "before AUTH: -NOAUTH");
	CHK(door("AUTH", 0) != NULL, "AUTH answers before AUTH");
	denied = 1;
	CHK(!door("GET", 1) && !strncmp(obuf, "-LOADING", 8), "a node not READY: -LOADING");
	CHK(door("PING", 1) != NULL, "the connection plane answers while not READY");
	denied = 0;
	subscribed = 1;
	CHK(!door("GET", 1) && strstr(obuf, "only (P|S)SUBSCRIBE") != NULL,
		"subscribed: a data command refused");
	CHK(door("PING", 1) != NULL, "subscribed: PING answers");
	subscribed = 0;

	/* resp_collections */
	colls = "0:main, 1:aux ,side";
	CHK(resp_map_index("1", 1, nm, sizeof nm) == 3 && !strcmp(nm, "aux"), "SELECT 1 lands on aux");
	CHK(resp_map_index("side", 4, nm, sizeof nm) == 4 && !strcmp(nm, "side"),
		"a bare name is addressed by itself");
	CHK(resp_index_for("main", 4, nm, sizeof nm) == 1 && !strcmp(nm, "0"), "main is index 0");
	CHK(resp_index_for("other", 5, nm, sizeof nm) == 5 && !strcmp(nm, "other"),
		"a name with no index reported as itself");
	CHK(resp_col_allowed("aux", 3) && resp_col_allowed("side", 4) &&
		!resp_col_allowed("other", 5) && !resp_col_allowed("1", 1), "the allow-list");
	colls = "*";
	CHK(resp_col_allowed("other", 5), "* allows every name");
	colls = NULL;
	CHK(resp_col_allowed("other", 5), "no list allows every name");

	printf(fails ? "resptabtest: %d FAILED\n" : "resptabtest: all passed\n", fails);
	return fails != 0;
}

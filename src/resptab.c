/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* resptab.c - the RESP2 door: the command table and its index, the collection a RESP client
 * selects, the -MOVED redirect, and pc_verb_resp, which answers each command from its row. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>

#include <arpa/inet.h>

#include "store.h"
#include "cluster.h"
#include "clunk.h"
#include "upstream.h"
#include "pubsub.h"
#include "obs.h"
#include "daemon.h"                    /* pc_resp_collections */
#include "proto.h"
#include "pc_slot.h"
#include "mgetfan.h"
#include "json.h"
#include "respout.h"
#include "verbs.h"
#include "verbsint.h"
#include "hcmd.h"

/* [listen] resp_redirect - see pc_verb_resp */
static int resp_redirect_moved;

void pc_verb_set_resp_redirect(int moved)
{
	resp_redirect_moved = moved;
}

/* ---- RESP2 dialect: Redis clients answer through the SAME op cores as the native door,
 * so cluster semantics cannot drift; unsupported commands and options refuse with -ERR */

/* a resp_collections entry `INDEX:NAME` makes NAME the collection SELECT INDEX lands on;
 * a bare NAME is allowed and addressed by itself.  Resolved once per command */
size_t resp_map_index(const char *sel, size_t sl, char *out, size_t cap)
{
	const char *list = pc_resp_collections(), *p;

	if (list)
		for (p = list; *p; ) {
			const char *e, *colon;
			size_t len;

			while (*p == ' ' || *p == ',' || *p == '\t')
				p++;
			e = p;
			while (*e && *e != ',')
				e++;
			len = (size_t)(e - p);
			while (len && (p[len - 1] == ' ' || p[len - 1] == '\t'))
				len--;
			colon = memchr(p, ':', len);
			if (colon && (size_t)(colon - p) == sl &&
			        !memcmp(p, sel, sl)) {
				size_t nl = len - (size_t)(colon - p) - 1;

				if (nl && nl < cap) {
					memcpy(out, colon + 1, nl);
					out[nl] = 0;
					return nl;
				}
			}
			p = e;
		}
	if (sl >= cap)
		sl = cap - 1;
	memcpy(out, sel, sl);
	out[sl] = 0;
	return sl;
}

/* the index a RESP client selects to reach @name, for INFO keyspace; a collection with
 * no index entry is reported under its own name */
size_t resp_index_for(const char *name, size_t nl, char *out, size_t cap)
{
	const char *list = pc_resp_collections(), *p;

	if (list)
		for (p = list; *p; ) {
			const char *e, *colon;
			size_t len;

			while (*p == ' ' || *p == ',' || *p == '\t')
				p++;
			e = p;
			while (*e && *e != ',')
				e++;
			len = (size_t)(e - p);
			while (len && (p[len - 1] == ' ' || p[len - 1] == '\t'))
				len--;
			colon = memchr(p, ':', len);
			if (colon) {
				size_t off = (size_t)(colon - p) + 1;

				if (len - off == nl &&
				        !memcmp(colon + 1, name, nl)) {
					size_t il = (size_t)(colon - p);

					if (il && il < cap) {
						memcpy(out, p, il);
						out[il] = 0;
						return il;
					}
				}
			}
			p = e;
		}
	if (nl >= cap)
		nl = cap - 1;
	memcpy(out, name, nl);
	out[nl] = 0;
	return nl;
}

/* is @name inside the RESP allow-list (resp_collections, NULL = all)?  SELECT maps a db
 * index onto a collection NAME, so without it any name is reachable */
int resp_col_allowed(const char *name, size_t n)
{
	const char *list = pc_resp_collections(), *p;

	if (!list)
		return 1;
	for (p = list; *p; ) {
		const char *e;
		size_t len;

		while (*p == ' ' || *p == ',' || *p == '\t')
			p++;
		e = p;
		while (*e && *e != ',')
			e++;
		len = (size_t)(e - p);
		while (len && (p[len - 1] == ' ' || p[len - 1] == '\t'))
			len--;
		{
			const char *colon = memchr(p, ':', len);

			/* `INDEX:NAME` allows NAME: the index is how a RESP client asks */
			if (colon) {
				size_t off = (size_t)(colon - p) + 1;

				if (len - off == n &&
				    !memcmp(colon + 1, name, n))
					return 1;
			} else if (len == 1 && *p == '*') {
				return 1;      /* no list in the file: every name visible */
			} else if (len == n && !memcmp(p, name, n)) {
				return 1;
			}
		}
		p = e;
	}
	return 0;
}

/* the selected collection, or an -ERR written into @out */
pcache_htable_t *resp_col(struct pc_jw *out, const char *cur_col,
		size_t cur_collen)
{
	pcache_htable_t *ht;
	char nm[64];
	size_t nl = resp_map_index(cur_col, cur_collen, nm, sizeof nm);

	cur_col = nm;
	cur_collen = nl;
	if (!resp_col_allowed(cur_col, cur_collen)) {
		resp_err(out, "DB index is out of range");
		return NULL;
	}
	ht = pc_store_find(cur_col, cur_collen);
	if (!ht)
		resp_err(out, "no such collection (name one after the RESP "
			"db index, e.g. [collection 0])");
	return ht;
}

/* the ONE answer to "is this a cluster" that INFO server, INFO cluster and CLUSTER INFO
 * all derive from: cluster-aware clients trust INFO, so they must never disagree */
int resp_cluster_on(void)
{
	return pc_cluster_enabled();
}

/* ---- the command table: the one list of the RESP commands this door answers */
/* the plane: which side of the readiness gate and the collection resolution answers a
 * command - not interchangeable (a RECOVERING node owes FLUSHDB -LOADING) */
#define RESP_CONN   0x01               /* before the readiness gate */
#define RESP_READY  0x02               /* past it, before the collection */
#define RESP_DATA   0x04               /* past both: needs the collection */
#define RESP_KEYED  0x10               /* argv[1] is THE key (of several, the first) */

struct resp_cmd {
	const char *name;
	unsigned flags;
	int (*fn)(struct resp_ctx *);
};

/* a subcommand this door does not implement, counted by name -
 * the command and the subcommand, never an argument after them */
void unk_sub(const struct resp_ctx *c)
{
	if (c->nargs >= 2)
		pc_obs_unknown(CLUNK_RESP, c->argv[0], c->argl[0], c->argv[1],
			c->argl[1], c->obs);
}

static const struct resp_cmd resp_cmds[] = {
	{ "PING", RESP_CONN, rh_ping }, { "ECHO", RESP_CONN, rh_echo },
	{ "QUIT", RESP_CONN, rh_quit },
	{ "AUTH", RESP_CONN, rh_auth }, { "HELLO", RESP_CONN, rh_hello },
	/* pub/sub lives on the connection plane - a subscriber is a
	 * socket, and a publish touches no collection */
	{ "SUBSCRIBE", RESP_CONN, rh_subscribe },
	{ "UNSUBSCRIBE", RESP_CONN, rh_unsubscribe },
	{ "PSUBSCRIBE", RESP_CONN, rh_psubscribe },
	{ "PUNSUBSCRIBE", RESP_CONN, rh_punsubscribe },
	{ "PUBLISH", RESP_CONN, rh_publish },
	{ "PUBSUB", RESP_CONN, rh_pubsub },
	{ "RESET", RESP_CONN, rh_reset },
	{ "COMMAND", RESP_CONN, rh_command },
	{ "CONFIG", RESP_CONN, rh_config },
	{ "CLUSTER", RESP_CONN, rh_cluster },
	{ "CLIENT", RESP_CONN, rh_client },
	{ "SLOWLOG", RESP_CONN, rh_slowlog },
	{ "SELECT", RESP_CONN, rh_select }, { "INFO", RESP_CONN, rh_info },
	{ "DBSIZE", RESP_READY, rh_dbsize }, { "TIME", RESP_READY, rh_time },
	{ "FLUSHDB", RESP_READY, rh_flush },
	{ "FLUSHALL", RESP_READY, rh_flush },
	{ "GET", RESP_DATA | RESP_KEYED, rh_get }, { "SET", RESP_DATA | RESP_KEYED, rh_set },
	{ "SETEX", RESP_DATA | RESP_KEYED, rh_set }, { "PSETEX", RESP_DATA | RESP_KEYED, rh_set },
	{ "DEL", RESP_DATA | RESP_KEYED, rh_del }, { "UNLINK", RESP_DATA | RESP_KEYED, rh_del },
	{ "DELEX", RESP_DATA | RESP_KEYED, rh_delex },
	{ "EVAL", RESP_DATA, rh_eval }, { "EVALSHA", RESP_DATA, rh_eval },
	{ "SCRIPT", RESP_DATA, rh_script },
	{ "EXISTS", RESP_DATA | RESP_KEYED, rh_exists }, { "TYPE", RESP_DATA | RESP_KEYED, rh_type },
	{ "EXPIRE", RESP_DATA | RESP_KEYED, rh_expire }, { "PEXPIRE", RESP_DATA | RESP_KEYED, rh_expire },
	{ "EXPIREAT", RESP_DATA | RESP_KEYED, rh_expire }, { "PEXPIREAT", RESP_DATA | RESP_KEYED, rh_expire },
	{ "TTL", RESP_DATA | RESP_KEYED, rh_ttl }, { "PTTL", RESP_DATA | RESP_KEYED, rh_ttl },
	{ "INCR", RESP_DATA | RESP_KEYED, rh_incr }, { "DECR", RESP_DATA | RESP_KEYED, rh_incr },
	{ "INCRBY", RESP_DATA | RESP_KEYED, rh_incr }, { "DECRBY", RESP_DATA | RESP_KEYED, rh_incr },
	{ "MGET", RESP_DATA, rh_mget }, { "KEYS", RESP_DATA, rh_keys },
	{ "SCAN", RESP_DATA, rh_scan }, { "MEMORY", RESP_DATA, rh_memory },
	{ "JSON.SET", RESP_DATA | RESP_KEYED, rh_json }, { "JSON.GET", RESP_DATA | RESP_KEYED, rh_json },
	{ "RL.HIT", RESP_DATA | RESP_KEYED, rh_rlhit },
	{ "HSET", RESP_DATA | RESP_KEYED, rh_hash }, { "HSETNX", RESP_DATA | RESP_KEYED, rh_hash },
	{ "HMSET", RESP_DATA | RESP_KEYED, rh_hash }, { "HGET", RESP_DATA | RESP_KEYED, rh_hash },
	{ "HMGET", RESP_DATA | RESP_KEYED, rh_hash }, { "HDEL", RESP_DATA | RESP_KEYED, rh_hash },
	{ "HEXISTS", RESP_DATA | RESP_KEYED, rh_hash }, { "HLEN", RESP_DATA | RESP_KEYED, rh_hash },
	{ "HSTRLEN", RESP_DATA | RESP_KEYED, rh_hash }, { "HKEYS", RESP_DATA | RESP_KEYED, rh_hash },
	{ "HVALS", RESP_DATA | RESP_KEYED, rh_hash }, { "HGETALL", RESP_DATA | RESP_KEYED, rh_hash },
	{ "HINCRBY", RESP_DATA | RESP_KEYED, rh_hash }, { "HINCRBYFLOAT", RESP_DATA | RESP_KEYED, rh_hash },
	{ "HRANDFIELD", RESP_DATA | RESP_KEYED, rh_hash }, { "HSCAN", RESP_DATA | RESP_KEYED, rh_hash },
	{ "JSON.DEL", RESP_DATA | RESP_KEYED, rh_json },
	{ "JSON.NUMINCRBY", RESP_DATA | RESP_KEYED, rh_json },
	{ "JSON.ARRAPPEND", RESP_DATA | RESP_KEYED, rh_json },
	{ "JSON.DEBUG", RESP_DATA, rh_json_debug }
};

/* -MOVED <slot> <ip>:<port> for a key @node owns; 0 when the member cannot be named and
 * the caller forwards - a redirect must never turn a servable request into an error */
static int resp_moved(struct pc_jw *out, int node, unsigned int slot)
{
	struct pc_member *mem = members_scratch();
	char ip[INET_ADDRSTRLEN];
	int n = mem ? pc_cluster_members(mem, PC_CL_MAXMEMBERS) : 0, i;

	for (i = 0; i < n; i++) {
		int port;

		if (mem[i].node != node)
			continue;
		port = mem[i].resp_port ? mem[i].resp_port : mem[i].client_port;
		if (port <= 0 || !inet_ntop(AF_INET, &mem[i].addr, ip, sizeof ip))
			return 0;
		pc_jw_lit(out, "-MOVED ");
		pc_jw_i64(out, (long long)slot);
		pc_jw_lit(out, " ");
		pc_jw_raw(out, ip, strlen(ip));
		pc_jw_lit(out, ":");
		pc_jw_i64(out, port);
		pc_jw_lit(out, "\r\n");
		return 1;
	}
	return 0;
}

/* the command table as an open-addressed index over the case-folded name, built once by
 * the worker that claims it (CAS, release store); until then a caller scans the table */
#define RESP_IDX_SLOTS 256                      /* power of two, > 2x the rows */
#define RESP_NAME_MAX  32
static unsigned short resp_idx[RESP_IDX_SLOTS]; /* row + 1; 0 = empty */
static int resp_idx_state;                      /* 0 none, 1 building, 2 ready */

static unsigned int resp_name_hash(const char *s, size_t n)
{
	unsigned int h = 2166136261u;
	size_t i;

	for (i = 0; i < n; i++) {
		unsigned char ch = (unsigned char)s[i];

		if (ch >= 'a' && ch <= 'z')
			ch -= 32;
		h = (h ^ ch) * 16777619u;
	}
	return h;
}

static void resp_idx_build(void)
{
	size_t i, nrows = sizeof resp_cmds / sizeof resp_cmds[0];

	for (i = 0; i < nrows; i++) {
		unsigned int j = resp_name_hash(resp_cmds[i].name,
			strlen(resp_cmds[i].name)) & (RESP_IDX_SLOTS - 1);

		while (resp_idx[j])
			j = (j + 1) & (RESP_IDX_SLOTS - 1);
		resp_idx[j] = (unsigned short)(i + 1);
	}
}

static const struct resp_cmd *resp_cmd_find(const char *cmd, size_t cl)
{
	size_t i;

	if (__atomic_load_n(&resp_idx_state, __ATOMIC_ACQUIRE) == 2) {
		unsigned int j;

		if (cl == 0 || cl > RESP_NAME_MAX)
			return NULL;
		j = resp_name_hash(cmd, cl) & (RESP_IDX_SLOTS - 1);
		while (resp_idx[j]) {
			const struct resp_cmd *r = &resp_cmds[resp_idx[j] - 1];

			if (resp_is(cmd, cl, r->name))
				return r;
			j = (j + 1) & (RESP_IDX_SLOTS - 1);
		}
		return NULL;
	} else {
		int none = 0;

		if (__atomic_compare_exchange_n(&resp_idx_state, &none, 1, 0,
		        __ATOMIC_ACQ_REL, __ATOMIC_RELAXED)) {
			resp_idx_build();
			__atomic_store_n(&resp_idx_state, 2, __ATOMIC_RELEASE);
		}
	}
	for (i = 0; i < sizeof resp_cmds / sizeof resp_cmds[0]; i++)
		if (resp_is(cmd, cl, resp_cmds[i].name))
			return &resp_cmds[i];
	return NULL;
}

int pc_verb_resp_known(const char *cmd, size_t cl)
{
	return resp_cmd_find(cmd, cl) != NULL;
}

int pc_verb_resp(char *const *argv, const size_t *argl, int nargs,
		struct pc_jw *out, char *scratch, size_t scratch_cap,
		unsigned int *park_req, const char **colp, size_t *collenp,
		const char **keyp, size_t *klenp, char *cur_col,
		size_t *cur_collen, int *quit, int *authed,
		struct pc_enum_start *es, void *obs, void *conn)
{
	pcache_htable_t *ht;
	const struct resp_cmd *row;
	const char *cmd;
	size_t cl;

	if (nargs < 1)
		return 0;                      /* empty inline line: no reply */
	cmd = argv[0];
	cl = argl[0];

	/* unauthenticated: only greet, authenticate and hang up - Redis's requirepass
	 * behaviour, PING included, so stock clients need no special-casing */
	if (!*authed && !resp_is(cmd, cl, "AUTH") &&
	        !resp_is(cmd, cl, "HELLO") && !resp_is(cmd, cl, "QUIT")) {
		/* an unknown command before AUTH is counted, never
		 * named - that is where port scanners live */
		if (!resp_cmd_find(cmd, cl))
			pc_obs_unknown_preauth(CLUNK_RESP);
		pc_jw_lit(out, "-NOAUTH Authentication required.\r\n");
		return 0;
	}
	/* SUBSCRIBED MODE, exactly redis's gate - predis's pubSubLoop
	 * breaks on anything else answering on a subscribed connection */
	if (pc_pubsub_count(conn) > 0 &&
	    !resp_is(cmd, cl, "SUBSCRIBE") && !resp_is(cmd, cl, "UNSUBSCRIBE") &&
	    !resp_is(cmd, cl, "PSUBSCRIBE") && !resp_is(cmd, cl, "PUNSUBSCRIBE") &&
	    !resp_is(cmd, cl, "PING") && !resp_is(cmd, cl, "QUIT") &&
	    !resp_is(cmd, cl, "RESET")) {
		char lc[64];
		size_t i, n = cl < sizeof lc - 1 ? cl : sizeof lc - 1;

		/* a control byte in the name would split the one-line error */
		for (i = 0; i < n; i++)
			lc[i] = (unsigned char)cmd[i] < 0x20 || cmd[i] == 0x7f ? ' '
				: (char)tolower((unsigned char)cmd[i]);
		lc[n] = 0;
		pc_jw_lit(out, "-ERR Can't execute '");
		pc_jw_lit(out, lc);
		pc_jw_lit(out, "': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / "
			"PING / QUIT / RESET are allowed in this context\r\n");
		return 0;
	}

	/* ---- connection plane: a command is answered only from its row's side of BOTH gates
	 * (readiness, collection); the row is looked up once and read by every site below */
	row = resp_cmd_find(cmd, cl);
	{
		if (row && row->fn && (row->flags & RESP_CONN)) {
			struct resp_ctx c = { argv, argl, nargs, out, scratch,
				scratch_cap, park_req, colp, collenp, keyp,
				klenp, cur_col, cur_collen, quit, authed, es,
				obs, NULL, cmd, cl, conn };

			return row->fn(&c);
		}
	}

	/* Redis's own -LOADING, via resp_err_code (resp_err would send -ERR LOADING):
	 * clients already recognise it and retry rather than failing hard */
	if (serving_denied()) {
		resp_err_code(out, "LOADING", PC_NOTREADY_MSG);
		return 0;
	}

	/* ---- ready plane: past the readiness gate, before any collection - DBSIZE reports
	 * the keyspace, FLUSHDB would destroy it, TIME is still owed the gate */
	{
		if (row && row->fn && (row->flags & RESP_READY)) {
			struct resp_ctx c = { argv, argl, nargs, out, scratch,
				scratch_cap, park_req, colp, collenp, keyp,
				klenp, cur_col, cur_collen, quit, authed, es,
				obs, NULL, cmd, cl, conn };

			return row->fn(&c);
		}
	}

	/* ---- data plane: recognise the command BEFORE resolving the collection - an unknown
	 * command answers "unknown command" even with no collection named "0" */
	{
		if (!row || !(row->flags & RESP_DATA)) {
			char nb[64];
			size_t n = cl < sizeof nb - 1 ? cl : sizeof nb - 1;

			/* upstream_unknown = pass: an unknown command on a write-through collection
			 * goes to the upstream as Redis's COMMAND INFO classes it */
			if (!row && conn && pc_upstream_any()) {
				char upnm[64];
				size_t upl = resp_map_index(cur_col, *cur_collen, upnm,
					sizeof upnm);

				if (pc_upstream_resp_pass(upnm, upl, argv, argl, nargs,
				        out, conn) != PC_UPG_PROCEED)
					return 0;
			}
			{
				size_t i;

				/* a control byte in the name would split the one-line error */
				for (i = 0; i < n; i++)
					nb[i] = (unsigned char)cmd[i] < 0x20 || cmd[i] == 0x7f
						? ' ' : cmd[i];
			}
			nb[n] = 0;
			pc_obs_unknown(CLUNK_RESP, cmd, cl, NULL, 0, obs);
			pc_jw_lit(out, "-ERR unknown command '");
			pc_jw_raw(out, nb, n);
			pc_jw_lit(out, "'\r\n");
			return 0;
		}
	}
	ht = resp_col(out, cur_col, *cur_collen);
	if (!ht)
		return 0;
	/* the table's own name: cur_col may be a SELECT index the door would park with */
	*colp = col_name_of(ht);
	*collenp = strlen(*colp);

	{
		/* resp_redirect = moved: cluster clients refresh their slot map only on -MOVED,
		 * so a key owned elsewhere is redirected, not forwarded, when the owner is known */
		if (resp_redirect_moved && row && (row->flags & RESP_KEYED) &&
		        nargs >= 2 && argl[1] && pc_cluster_enabled()) {
			unsigned int slot = pc_key_slot(argv[1], argl[1]);
			int target = 0;

			if (pc_store_shard_enabled(ht))
				target = pc_shard_owner(*colp, *collenp,
					argv[1], argl[1]);
			else if (pc_cluster_replicas() &&
			         !pc_spread_in_set(slot, 0, pc_cluster_replicas()))
				target = pc_spread_pick_peer(slot,
					pc_cluster_replicas());
			if (target && resp_moved(out, target, slot))
				return 0;
		}
		if (row && row->fn && (row->flags & RESP_DATA)) {
			struct resp_ctx c = { argv, argl, nargs, out, scratch,
				scratch_cap, park_req, colp, collenp, keyp,
				klenp, cur_col, cur_collen, quit, authed, es,
				obs, ht, cmd, cl, conn };

			/* read-through: a key to fetch first parks the command; the gate takes the
			 * COLLECTION's name - cur_col may be a SELECT index (resp_collections) */
			/* never for another perfcached's fetcher: a daisy-chain cut, counted for
			 * this node's alert and page */
			if (ht->shadow && conn) {
				char upnm[64];
				size_t upl = resp_map_index(cur_col, *cur_collen,
					upnm, sizeof upnm);
				size_t at = out->len;
				int rc;

				if (pc_conn_rt_fetcher(conn)) {
					pc_upstream_chain_note(upnm, upl);
					return row->fn(&c);
				}
				/* a pure read whose key went between the gate and the handler
				 * answered nil: dropped and gated again (fetches), twice at most */
				for (;;) {
					if (pc_upstream_resp_gate(ht, upnm, upl, argv,
					        argl, nargs, out, conn) != PC_UPG_PROCEED)
						return 0;
					pc_upstream_test_pause();
					rc = row->fn(&c);
					if (rc < 0 || (park_req && *park_req) ||
					    pc_mget_parked() ||
					    (es && es->start) || out->owned ||
					    !pc_upstream_resp_lost(ht, upnm, upl, argv,
					        argl, nargs))
						return rc;
					if (!pc_conn_upstream_retry(conn)) {
						pc_upstream_lost_spent();
						return rc;
					}
					out->len = at;
					out->overflow = 0;
				}
			}
			return row->fn(&c);
		}
	}

	/* unreachable: the data-plane pre-check answered unknown commands */
	resp_err(out, "protocol");
	return 0;
}

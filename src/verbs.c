/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* verbs.c - the verb set: PC_VERB_CMD methods (pc_verb_cmd), the fixed-layout binary verbs
 * (pc_verb_bin) and RESP (pc_verb_resp), all through the same dialect-neutral op cores. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <strings.h>                        /* strncasecmp */
#include <time.h>

#include <pthread.h>
#include <unistd.h>
#include <arpa/inet.h>

#include "reload.h"
#include "compat/dprint.h"
#include "compat/timer.h"
#include "json.h"
#include "jsonpath.h"
#include "hashrec.h"
#include "sha1.h"
#include "store.h"
#include "colname.h"
#include "winctr_tw.h"
#include "events.h"
#include "config.h"        /* PC_MAX_COLLECTIONS */
#include "verbs.h"
#include "upstream.h"
#include "respout.h"                    /* the RESP reply writers */
#include "verbsint.h"                   /* the families' shared interface */
#include "pcglob.h"                     /* pc_glob */
#include "upgrade.h"
#include <sodium.h>
#include "mail.h"
#include "core/pcache_htable.h"
#include "core/pcache_arena.h"
#include "wal.h"
#include "rdb.h"
#include "recover.h"
#include "compat/compat.h"
#include "cluster.h"
#include "clcol.h"          /* CLCOL_OP_* for the DDL announce */
#include "pc_slot.h"                   /* the shared key->slot */
#include "obs.h"                       /* the Grafana surfaces */
#include "proto.h"                     /* PC_VERB_* / PC_BIN_F_ERR */
#include "../lib/perfd_push.h"         /* PFP_* */
#include "pubsub.h"
#include "daemon.h"                    /* pc_worker_id, pc_wal_reprobe */
#include "version.h"
#include "respmap.h"                   /* map, unmap, maps */
#include "mgetfan.h"
#include "presence.h"
#include "verbenable.h"
#include "rlhit.h"
#include "slock.h"
#include "jsonrmw.h"
#include "hcmd.h"
#include "upgatev.h"
#include "opcore.h"

/* a method's failure: the message becomes the error frame's payload (no code) */
#define ERR(msg) do { *errmsg = (msg); return -1; } while (0)
#define JW_REPLY_INIT (1u << 20)           /* dump's heap reply, grows to PT_HEAP_MAX */

/* ---- scan/keys walker callbacks ---------------------------------------- */

struct scan_ctx {
	struct pc_tw *w;
	const char *pat;
	int patlen;                        /* <0 = no pattern */
	int values;
	int emitted;                       /* keys: against the limit */
	int limit;                         /* keys verb only */
	int stopped;                       /* keys: limit reached mid-walk */
	unsigned int now;
};

static long long rel_ttl(unsigned int expires, unsigned int now)
{
	if (!expires)
		return -1;
	return expires <= now ? 0 : (long long)expires - now;
}

/* dump's first pass: a scan chunk's keys as u32 length + bytes, by Redis slot; keys that overflow
 * one reply refuse the chunk ("halve count") rather than cut mid-bucket and repeat */
struct dump_keys {
	char *buf;
	size_t len, cap;
	/* the old table's keys, first in buf, end here */
	size_t nold;
	unsigned int slo, shi, now;
	int full;
};
static int dump_key_cb(const str *key, const str *val, unsigned int exp,
		void *p)
{
	struct dump_keys *dk = p;
	uint32_t kl = (uint32_t)key->len;
	unsigned int slot;

	(void)val;
	if (exp && exp <= dk->now)
		return 0;                      /* expired-as-absent */
	slot = pc_key_slot(key->s, (size_t)key->len);
	if (slot < dk->slo || slot > dk->shi)
		return 0;
	if (dk->len + 4 + kl > dk->cap) {
		dk->full = 1;
		return -1;
	}
	memcpy(dk->buf + dk->len, &kl, 4);
	memcpy(dk->buf + dk->len + 4, key->s, kl);
	dk->len += 4 + kl;
	return 0;
}

/* scan: {k, v?, ttl} per live matching entry - keys and values are bytes */
static int scan_cb(const str *key, const str *val, unsigned int exp,
		void *p)
{
	struct scan_ctx *sc = p;

	if (exp && exp <= sc->now)
		return 0;                      /* expired-as-absent */
	if (sc->pat && !pc_glob(sc->pat, sc->patlen, key->s, key->len))
		return 0;
	if (sc->w->over)
		return -1;                     /* stop early: reply already dead */
	pc_tw_map(sc->w);
	pc_tw_key(sc->w, "k");
	pc_tw_bulk(sc->w, key->s, (size_t)key->len);
	if (sc->values) {
		pc_tw_key(sc->w, "v");
		pc_tw_bulk(sc->w, val->s, (size_t)val->len);
	}
	pc_tw_key(sc->w, "ttl");
	pc_tw_i64(sc->w, rel_ttl(exp, sc->now));
	pc_tw_end(sc->w);
	return 0;
}

/* what keys writes after its last key: the closing fields and, for a collection glob, a
 * header and a truncated entry for every other collection */
#define KEYS_TAIL (256 + PC_MAX_COLLECTIONS * 2 * (PC_COL_NAME_MAX + 16))

/* keys: a flat array of keys, each as its bytes */
static int keys_cb(const str *key, const str *val, unsigned int exp,
		void *p)
{
	struct scan_ctx *sc = p;

	(void)val;
	if (exp && exp <= sc->now)
		return 0;
	if (sc->pat && !pc_glob(sc->pat, sc->patlen, key->s, key->len))
		return 0;
	if (sc->w->over)
		return -1;
	/* a key that would leave no room for the reply's tail stops the walk: truncated, not
	 * "reply too large" */
	if (sc->emitted >= sc->limit || sc->w->n + (size_t)key->len + 16 +
	        KEYS_TAIL > (sc->w->owned ? PT_HEAP_MAX : sc->w->cap)) {
		sc->stopped = 1;
		return -1;
	}
	sc->emitted++;
	pc_tw_bulk(sc->w, key->s, (size_t)key->len);
	return 0;
}

/* the empty hash deletes its key, as Redis does, by the delete's road: a shard owner's plain
 * remove, or a tombstone so every eager node drops it too */
void hash_drop_local(pcache_htable_t *ht, const str *k)
{
	const char *cn = col_name_of(ht);
	unsigned long long dver = 0;

	if (pc_store_shard_enabled(ht) && pc_cluster_enabled()) {
		if (store_remove(ht, k) == 1)
			pc_wal_del(cn, k->s, k->len);
		return;
	}
	if (store_remove_ver(ht, k, &dver) == 1)
		pc_delete_originate(cn, strlen(cn), k->s, (size_t)k->len,
			dver, 1);
}

/* a key removed as a client delete would be, tombstone included even when not held here: Redis
 * is the record, and a peer's eager push of it may still be on its way */
void pc_verb_remove_local(pcache_htable_t *ht, const str *k)
{
	const char *cn = col_name_of(ht);
	unsigned long long dver = 0;

	if (pc_store_shard_enabled(ht) && pc_cluster_enabled()) {
		hash_drop_local(ht, k);        /* one owner: absent is absent */
		return;
	}
	if (store_remove_ver(ht, k, &dver) == 1)
		pc_delete_originate(cn, strlen(cn), k->s, (size_t)k->len,
			dver, 1);
	else if (pc_cluster_enabled() && pc_store_eager_enabled(ht))
		pc_delete_originate(cn, strlen(cn), k->s, (size_t)k->len,
			0, 0);                     /* a fresh tick, numbered too */
}

/* a record dropped because Redis said the key changed (every node hears that itself): table and
 * WAL, no push; a local mark refuses the same version from a peer, never replayed as a delete */
void pc_verb_forget_local(pcache_htable_t *ht, const str *k)
{
	const char *cn = col_name_of(ht);
	unsigned long long dver = 0;

	if (store_remove_ver(ht, k, &dver) == 1) {
		pc_wal_del(cn, k->s, k->len);
		if (pc_cluster_enabled() && dver)
			pc_neg_set_ver_local(cn, strlen(cn), k->s, (size_t)k->len,
				2000, dver);
	}
}

void pc_verb_forget_unguarded(pcache_htable_t *ht, const str *k)
{
	const char *cn = col_name_of(ht);
	unsigned long long dver = 0;

	if (store_remove_ver(ht, k, &dver) == 1)
		pc_wal_del(cn, k->s, k->len);
}

/* pc_verb_forget_local of the record at @ver or older only: one stored since then stays */
void pc_verb_forget_upto(pcache_htable_t *ht, const str *k,
		unsigned long long ver)
{
	const char *cn = col_name_of(ht);
	pcache_htable_t *sh = pc_store_resize_shadow(ht);
	int rs = sh ? pcache_ht_remove_upto(sh, k, ver) : 0;

	if (pcache_ht_remove_upto(ht, k, ver) == 1 || rs == 1) {
		pc_ev_remove(ht, k);
		pc_wal_del(cn, k->s, k->len);
		if (pc_cluster_enabled())
			pc_neg_set_ver_local(cn, strlen(cn), k->s, (size_t)k->len,
				2000, ver);
	}
}

/* a record written here as a client write would be (table, WAL, eager push), for read-through's
 * promoted copies and no-fall entries; @fl its TYPE bits */
int pc_verb_store_local(pcache_htable_t *ht, const str *k, const char *v,
		size_t n, unsigned int exp, unsigned char fl)
{
	const char *cn = col_name_of(ht);
	str nv;

	nv.s = (char *)v;
	nv.len = (int)n;
	fl &= PCACHE_F_TYPES;
	if (pcache_ht_store_ex(ht, k, &nv, exp, fl) != 0)
		return -1;
	pc_ev_store(ht, k, (unsigned int)n, 0);
	pc_wal_upsert_fl(cn, k->s, k->len, nv.s, nv.len, exp,
		pcache_last_ver, fl);
	eager_push(ht, k, nv.s, n, exp, pcache_last_ver, fl);
	if (pc_cluster_enabled())
		pc_neg_clear(cn, strlen(cn), k->s, (size_t)k->len);
	return 0;
}

/* the record goes in via the store's own copy and the WAL/push read the scratch after: the cell's
 * version is stamped only at publish, and a published cell may be replaced and freed at once */
int hash_store_local(pcache_htable_t *ht, const str *k,
		const unsigned char *rec, size_t n, unsigned int exp)
{
	const char *cn = col_name_of(ht);
	str nv;

	nv.s = (char *)rec;
	nv.len = (int)n;
	if (pcache_ht_store_ex(ht, k, &nv, exp, PCACHE_F_HASH) != 0)
		return -1;
	pc_ev_store(ht, k, (unsigned int)n, 0);
	pc_wal_upsert_fl(cn, k->s, k->len, nv.s, nv.len, exp,
		pcache_last_ver, PCACHE_F_HASH);
	eager_push(ht, k, nv.s, n, exp, pcache_last_ver, PCACHE_F_HASH);
	if (pc_cluster_enabled())
		pc_neg_clear(cn, strlen(cn), k->s, (size_t)k->len);
	return 0;
}

/* a collection change written to the collections file: 0 when it could not be - logged, and the
 * verb's reply says persisted false */
static int col_persist(const char *nm, const char *what)
{
	if (pc_store_persist() == 0)
		return 1;
	LM_ERR("collection '%s' %s, but the collections file could not be written to the state "
		"dir - a restart may not keep the change\n", nm, what);
	return 0;
}

/* the {found:true, value, ttl} shape shared by get and mget */
static void write_hit(struct pc_tw *w, const char *v, size_t vn,
		unsigned int expires)
{
	long long ttl = rel_ttl(expires, get_ticks());

	pc_tw_map(w);
	pc_tw_key(w, "found");
	pc_tw_bool(w, 1);
	pc_tw_key(w, "value");
	pc_tw_bulk(w, v, vn);
	pc_tw_key(w, "ttl");
	pc_tw_i64(w, ttl);
	pc_tw_end(w);
}

/* a RECOVERING node may serve a key deleted while it was down - a WRONG answer - so it refuses
 * data verbs; STARTING (empty: truthful) and DRAINING serve, unlike pc_clsel_eligible on purpose */
int serving_denied(void)
{
	return pc_nst_refuses(pc_node_state());   /* CONNECTING too */
}

/* FAILED refuses WRITES only: its data is still correct, so refusing reads would turn a durability
 * fault into an availability one.  Every dialect's mutation funnels through the op_ cores. */
int writes_denied(void)
{
	int st = pc_node_state();

	/* HEALING refuses writes too and serves reads, for the same reason FAILED does */
	return st == PC_NST_FAILED || st == PC_NST_HEALING;
}

#define PC_WRFAIL_MSG "node is FAILED (its WAL cannot honour the writes it "\
	"acknowledges) - reads still served here, send writes to another member"
#define PC_WRHEAL_MSG "node is HEALING (its WAL lost acknowledged writes and "\
	"a snapshot is making them durable) - reads still served here, send "\
	"writes to another member or retry shortly"

/* why this thread's last mutation was refused when the reason is the collection (upstream_writes
 * = refuse), not the node; every dialect says it through wr_refused_msg() */
static __thread const char *wr_reason;

const char *wr_refused_msg(void)
{
	const char *m = wr_reason;

	if (m) {
		wr_reason = NULL;
		return m;
	}
	return pc_node_state() == PC_NST_HEALING ? PC_WRHEAL_MSG : PC_WRFAIL_MSG;
}

/* every mutation asks this: the node refusing (FAILED, HEALING), or the collection - by name,
 * so a forwarded apply asks too */
int op_refused_col(const char *cn, size_t cl)
{
	wr_reason = NULL;
	if (writes_denied())
		return 1;
	if (pc_upstream_any() && cn &&
	    (wr_reason = pc_upstream_write_refusal(cn, cl)) != NULL)
		return 1;
	return 0;
}

int op_refused(pcache_htable_t *ht)
{
	const char *cn = col_name_of(ht);

	return op_refused_col(cn, cn ? strlen(cn) : 0);
}

#define PC_COL_DEFAULT_LOG2 12         /* 4,096 buckets: ~1.5 MB of index,
                                        * and the splitter grows it */
#define PC_NOCREATE_MSG "creating and dropping collections is not enabled "\
	"here - set [daemon] allow_create = yes on this node"
#define PC_RENAME_BOUND_MSG "a read-through collection and its .nofall "\
	"companion are not renamed live - their upstream is bound to the name "\
	"in the config: rename it there and restart every node at once"
#define PC_RENAME_INTO_BOUND_MSG "the new name is a read-through "\
	"collection's (or its .nofall companion's) in the config - a rename "\
	"into it would bind this collection to that upstream"

/* allow_create asks may this NODE originate DDL, the link's privilege bit may THIS LINK (the
 * shared client secret cannot); privileged by blast radius: create/drop/resize/rename, restore */
#define PC_NOPRIV_MSG "this operation needs a privileged connection - "\
	"call enable with the [secrets] enable value first"
#define PC_NOENABLE_MSG "no [secrets] enable is configured on this node, "\
	"so privilege cannot be raised and this operation is unreachable"

/* why a table could not be built: the detailed message when the arena ceiling (checked by the
 * core before it carves) is the cause, else NULL; a resize's old table is already in `held` */
static __thread char index_fit_msg[224];

static const char *index_ceiling_msg(int bl)
{
	unsigned long want = pcache_htable_index_bytes((unsigned int)bl);
	unsigned long held = pcache_arena_held_bytes();
	unsigned long mx = pcache_arena_max_bytes;

	if (!mx || !want || held + want <= mx)
		return NULL;
	snprintf(index_fit_msg, sizeof index_fit_msg,
		"a table of 2^%d buckets needs %lu MB of index and the arena "
		"holds %lu MB of its %lu MB ceiling - raise [memory] arena_mb "
		"(or arena_cap_mb), or ask for fewer buckets",
		bl, want >> 20, held >> 20, mx >> 20);
	return index_fit_msg;
}

/* the member list (PC_CL_MAXMEMBERS x ~1 KB) is too big for a stack: one buffer per thread,
 * made on first use, never freed; only the entries a call fills are touched */
struct pc_member *members_scratch(void)
{
	static __thread struct pc_member *buf;

	if (!buf)
		buf = malloc(sizeof *buf * PC_CL_MAXMEMBERS);
	return buf;
}

const char pc_unknown_method[] = "method not found";

int pc_verb_cmd(const char *method, size_t mlen, const struct pc_tv *v,
		int params, struct pc_tw *out, const char **errmsg,
		unsigned int *park_req, int *privileged, int *outcome,
		void *conn)
{
	pcache_htable_t *ht;
	str k, v_;
	long long by, ttl;
	int rc, lost_tries = 0;
	unsigned int exp;

	*outcome = 0;
	/* every accessor answers "absent" for params -1, so a method that
	 * takes no parameters and one called without them read alike */
	/* keys, values and payloads are used where they lie in the request tree: the op
	 * cores take spans, and nothing below outlives the request */
#define NEEDKEY() do { \
	const char *kp_; size_t kn_; \
	if (get_bytes(v, params, "key", &kp_, &kn_, KEY_MAX) != 0 || !kn_) \
		ERR("missing or bad key"); \
	k.s = (char *)kp_; k.len = (int)kn_; } while (0)

	/* ---- conninfo: the worker this connection is on and every worker's live native
	 * connections, so a client can move off a crowded one */
	if (m_is(method, mlen, "conninfo")) {
		int c[256], n = pc_obs_worker_conns(c, 256), me = pc_worker_id(), i, least = -1;

		for (i = 0; i < n; i++)
			if (least < 0 || c[i] < least)
				least = c[i];
		pc_tw_map(out);
		pc_tw_key(out, "worker");
		pc_tw_i64(out, me - 1);
		pc_tw_key(out, "workers");
		pc_tw_i64(out, n);
		pc_tw_key(out, "mine");
		pc_tw_i64(out, me >= 1 && me <= n ? c[me - 1] : 0);
		pc_tw_key(out, "least");
		pc_tw_i64(out, least < 0 ? 0 : least);
		/* a client's standby dial asks whether this node serves before it counts it as come up */
		pc_tw_key(out, "state");
		pc_tw_str(out, pc_node_state_name(pc_node_state()));
		pc_tw_key(out, "conns");
		pc_tw_arr(out);
		for (i = 0; i < n; i++)
			pc_tw_i64(out, c[i]);
		pc_tw_end(out);
		pc_tw_end(out);
		return 0;
	}

	/* ---- ping {echo?} : also the transport/codec diagnostic -------- */
	if (m_is(method, mlen, "ping")) {
		int te = pc_tv_get(v, params, "echo");

		pc_tw_map(out);
		pc_tw_key(out, "pong");
		pc_tw_bool(out, 1);
		if (te >= 0 && v->n[te].type == 'b') {
			pc_tw_key(out, "echo");
			pc_tw_bulk(out, v->n[te].p, v->n[te].len);
		}
		pc_tw_end(out);
		return 0;
	}

	/* ---- pub/sub: deliveries are NOTIFY frames (proto.c builds them), so a blocking get
	 * keeps waiting for its own id - the connection stays multiplexed */
	if (m_is(method, mlen, "subscribe") ||
	    m_is(method, mlen, "psubscribe") ||
	    m_is(method, mlen, "unsubscribe") ||
	    m_is(method, mlen, "punsubscribe")) {
		int pat = method[0] == 'p';
		int un = method[pat ? 1 : 0] == 'u';
		char name[4096];
		int nlen = pc_tv_get_str(v, params, pat ? "pattern" : "channel",
			name, sizeof name);
		int n;

		if (!un) {
			if (nlen <= 0)
				ERR(pat ? "missing or bad pattern"
					: "missing or bad channel");
			n = pc_pubsub_subscribe(conn, pc_worker_id(), name,
				(size_t)nlen, pat);
			if (n < 0)
				ERR("cannot subscribe");
		} else if (nlen > 0) {
			n = pc_pubsub_unsubscribe(conn, name, (size_t)nlen, pat);
		} else {
			size_t l;
			int left;

			while (pc_pubsub_pop(conn, pat, name, sizeof name, &l, &left))
				;
			n = pc_pubsub_count(conn);
		}
		pc_tw_map(out);
		pc_tw_key(out, "subscribed");
		pc_tw_i64(out, n);
		pc_tw_end(out);
		return 0;
	}
	if (m_is(method, mlen, "publish")) {
		static __thread char why[64];
		char chan[4096];
		const char *pay;
		size_t plen;
		int clen;

		if (params < 0)
			ERR("missing params");
		clen = pc_tv_get_str(v, params, "channel", chan, sizeof chan);
		if (clen <= 0)
			ERR("missing or bad channel");
		if (pc_pubsub_reserved(chan, (size_t)clen)) {
			snprintf(why, sizeof why, "channel prefix %s is reserved",
				pc_pubsub_reserved(chan, (size_t)clen));
			ERR(why);
		}
		if (get_bytes(v, params, "payload", &pay, &plen, VAL_MAX) != 0)
			ERR("missing or bad payload");
		pc_tw_map(out);
		pc_tw_key(out, "receivers");
		pc_tw_i64(out, pc_pubsub_publish(chan, (size_t)clen, pay, plen,
			0));
		pc_tw_end(out);
		return 0;
	}
	/* pushes over UDP to this connection's own address (lib/perfd_push.h); stream, key
	 * and the cookie stay HEX TEXT, as that header's consumers read them */
	if (m_is(method, mlen, "pubsub_udp")) {
		long long port;
		uint64_t stream;
		char key[2 * PFP_KEY + 1], sid[20];
		int rc;

		if (pc_tv_get_int(v, params, "port", &port) != 0 || port < 0 ||
		        port > 65535)
			ERR("missing or bad port (1..65535, or 0 to stop)");
		rc = pc_conn_udp_on(conn, (int)port, &stream, key, errmsg);
		if (rc < 0)
			return -1;
		if (rc == 1) {
			pc_tw_map(out);
			pc_tw_key(out, "udp");
			pc_tw_bool(out, 0);
			pc_tw_end(out);
			return 0;
		}
		snprintf(sid, sizeof sid, "%016llx", (unsigned long long)stream);
		pc_tw_map(out);
		pc_tw_key(out, "stream");
		pc_tw_bulk(out, sid, 16);
		pc_tw_key(out, "key");
		pc_tw_bulk(out, key, 2 * PFP_KEY);
		pc_tw_key(out, "max_datagram");
		pc_tw_i64(out, PFP_MAX);
		pc_tw_key(out, "ack_every");
		pc_tw_i64(out, PFP_ACK_EVERY);
		pc_tw_key(out, "ack_ms");
		pc_tw_i64(out, PFP_ACK_MS);
		pc_tw_key(out, "prune_ms");
		pc_tw_i64(out, PFP_PRUNE_MS);
		pc_tw_end(out);
		return 0;
	}
	if (m_is(method, mlen, "pubsub_udp_confirm")) {
		char ck[64];
		int n = pc_tv_get_str(v, params, "cookie", ck, sizeof ck);
		uint64_t seq;

		if (n != 2 * PFP_COOKIE)
			ERR("missing or bad cookie (32 hex digits)");
		if (pc_conn_udp_confirm(conn, ck, (size_t)n, &seq, errmsg) != 0)
			return -1;
		pc_tw_map(out);
		pc_tw_key(out, "udp");
		pc_tw_bool(out, 1);
		pc_tw_key(out, "seq");
		pc_tw_i64(out, (long long)seq);
		pc_tw_end(out);
		return 0;
	}
	if (m_is(method, mlen, "pubsub_udp_ack")) {
		long long seq;

		if (pc_tv_get_int(v, params, "seq", &seq) != 0 || seq < 0)
			ERR("missing or bad seq");
		if (pc_conn_udp_ack(conn, (uint64_t)seq, errmsg) != 0)
			return -1;
		pc_tw_map(out);
		pc_tw_key(out, "acked");
		pc_tw_i64(out, seq);
		pc_tw_end(out);
		return 0;
	}
	/* sketch: a collection's distinct-key HyperLogLog from its last held walk (base64 of
	 * PC_HLL_M one-byte registers, fnv1a64 + fmix64), for the dashboard to merge */
	if (m_is(method, mlen, "sketch")) {
		const char *em = NULL;
		pcache_htable_t *sht = get_col(v, params, &em);
		unsigned char regs[PC_HLL_M];
		char b64[sodium_base64_ENCODED_LEN(PC_HLL_M, sodium_base64_VARIANT_ORIGINAL)];
		unsigned int at = 0;
		int si, sidx = -1;

		if (!sht)
			ERR(em);
		for (si = 0; si < pc_store_count(); si++)
			if (pc_store_ht(si) == sht)
				sidx = si;
		if (sidx < 0 || pc_store_sketch(sidx, regs, &at) != 0)
			ERR("no held walk of this collection yet (since a start, a create or a stats reset) - one comes within a minute");
		sodium_bin2base64(b64, sizeof b64, regs, sizeof regs,
			sodium_base64_VARIANT_ORIGINAL);
		pc_tw_map(out);
		pc_tw_key(out, "p");
		pc_tw_i64(out, PC_HLL_P);
		pc_tw_key(out, "hash");
		pc_tw_str(out, "fnv1a64+fmix64");
		pc_tw_key(out, "walked_at");
		pc_tw_i64(out, (long long)at);
		pc_tw_key(out, "registers");
		pc_tw_str(out, b64);
		pc_tw_end(out);
		return 0;
	}
	/* reload this node's configuration file now, answered when it is
	 * done - the same run SIGHUP and `systemctl reload` make */
	if (m_is(method, mlen, "reload")) {
		char rm[512];
		int rrc;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		rrc = pc_reload_run(rm, sizeof rm);
		pc_tw_map(out);
		pc_tw_key(out, "applied");
		pc_tw_bool(out, rrc == 0);
		pc_tw_key(out, "message");
		pc_tw_str(out, rm);
		pc_tw_end(out);
		return 0;
	}
	/* ---- fleetstop {timeout_ms?}: privileged - nothing has a larger blast radius.  Each peer
	 * stops as SIGTERM stops it; this node waits, reports who went, then stops itself last */
	if (m_is(method, mlen, "fleetstop")) {
		int gone[64], still[64], lost[64], ng = 0, ns = 0, nl = 0,
			nt, j;
		long long tmo = 30000;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		if (!pc_cluster_enabled())
			ERR("this node is not clustered - stop it with "
				"SIGTERM, which takes a snapshot on the way down");
		pc_tv_get_int(v, params, "timeout_ms", &tmo);
		if (tmo < 1000)
			tmo = 1000;
		if (tmo > 120000)
			tmo = 120000;
		nt = pc_cluster_fleet_stop(tmo, gone, &ng, still, &ns, lost,
			&nl, 64);
		if (nt < 0)
			ERR("this node is not clustered");
		pc_tw_map(out);
		pc_tw_key(out, "stopping");
		pc_tw_bool(out, 1);
		pc_tw_key(out, "asked");
		pc_tw_i64(out, nt);
		pc_tw_key(out, "stopped");
		pc_tw_arr(out);
		for (j = 0; j < ng; j++)
			pc_tw_i64(out, gone[j]);
		pc_tw_end(out);
		pc_tw_key(out, "still_up");
		pc_tw_arr(out);
		for (j = 0; j < ns; j++)
			pc_tw_i64(out, still[j]);
		pc_tw_end(out);
		/* left the live set without a goodbye */
		pc_tw_key(out, "lost");
		pc_tw_arr(out);
		for (j = 0; j < nl; j++)
			pc_tw_i64(out, lost[j]);
		pc_tw_end(out);
		pc_tw_end(out);
		return 0;
	}
	/* forget {node}: a member removed for good - its reserved id released here, its card and
	 * fleet.node warning gone; each node holds its own reservations */
	if (m_is(method, mlen, "forget")) {
		long long node = 0;
		const char *why;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		if (pc_tv_get_int(v, params, "node", &node) != 0)
			ERR("forget wants {\"node\": <a departed member's node id>}");
		if ((why = pc_cluster_forget(node < 1 || node > PC_CL_NODE_MAX ?
		        -1 : (int)node)))
			ERR(why);
		pc_tw_map(out);
		pc_tw_key(out, "forgotten");
		pc_tw_i64(out, node);
		pc_tw_end(out);
		return 0;
	}
	/* master_prefer {node} on the master hands mastership to that
	 * member once it is the synced standby; master_auto (node 0) cancels */
	if (m_is(method, mlen, "master_prefer") || m_is(method, mlen, "master_auto")) {
		long long node = 0;
		const char *why;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		if (m_is(method, mlen, "master_prefer") &&
		    (pc_tv_get_int(v, params, "node", &node) != 0 || node < 1 ||
		     node > PC_CL_NODE_MAX))
			ERR("master_prefer wants {\"node\": <a member's node id>}");
		if ((why = pc_cluster_master_prefer((int)node)))
			ERR(why);
		pc_tw_map(out);
		pc_tw_key(out, "handover_to");
		pc_tw_i64(out, node);
		pc_tw_end(out);
		return 0;
	}

	/* ---- save : request an RDB snapshot ---------------------------- */
	if (m_is(method, mlen, "save")) {
		struct pc_rdb_stats rs;

		pc_rdb_get_stats(&rs);
		if (!rs.enabled)
			ERR("persistence is not configured");
		pc_tw_map(out);
		pc_tw_key(out, "started");
		if (pc_rdb_request_save() == 0) {
			pc_tw_bool(out, 1);
		} else {
			pc_tw_bool(out, 0);
			pc_tw_key(out, "reason");
			pc_tw_str(out, "already running");
		}
		pc_tw_end(out);
		return 0;
	}

	/* ---- sync {timeout_ms?} : WAL barrier - block until everything
	 * appended so far is on the platter ------------------------------ */
	if (m_is(method, mlen, "sync")) {
		long long tmo = 0;
		int rc2;

		pc_tv_get_int(v, params, "timeout_ms", &tmo);
		/* the wait holds this worker: a stalled device never holds it longer than 10 s */
		if (tmo < 0 || tmo > 10000)
			tmo = tmo < 0 ? 0 : 10000;
		rc2 = pc_wal_sync((int)tmo);
		if (rc2 == 1)
			ERR("persistence is not configured");
		if (rc2 == -2)
			ERR("the WAL's storage failed - what was "
				"written after the last good sync is not on "
				"the device, and will not be synced by this "
				"process");
		if (rc2 < 0)
			ERR("sync timed out");
		{
			struct pc_wal_stats ws;

			pc_wal_get_stats(&ws);
			/* a ring-full drop discards a record that already holds a
			 * sequence number: `dropped` tells a partial barrier from a full one */
			pc_tw_map(out);
			pc_tw_key(out, "synced");
			pc_tw_bool(out, 1);
			pc_tw_key(out, "seq");
			pc_tw_i64(out, (long long)ws.synced_seq);
			pc_tw_key(out, "dropped");
			pc_tw_i64(out, (long long)ws.dropped);
			pc_tw_end(out);
		}
		return 0;
	}

	/* ---- load : import the current snapshot ADDITIVELY (existing
	 * keys win; expired records dropped); privileged ------------------ */
	if (m_is(method, mlen, "load")) {
		long ld = 0, se = 0, sx = 0;
		int rc2;

		if (!pc_rdb_dir()[0])
			ERR("persistence is not configured");
		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		rc2 = pc_rdb_import(pc_rdb_dir(), &ld, &se, &sx);
		if (rc2 == -2)
			ERR("a load is already running");
		if (rc2 != 0)
			ERR("no readable snapshot");
		pc_tw_map(out);
		pc_tw_key(out, "loaded");
		pc_tw_i64(out, ld);
		pc_tw_key(out, "skipped_existing");
		pc_tw_i64(out, se);
		pc_tw_key(out, "skipped_expired");
		pc_tw_i64(out, sx);
		pc_tw_end(out);
		return 0;
	}

	/* ---- create {col, buckets_log2?} / drop {col, force?}: [daemon] allow_create gates
	 * only ORIGINATION - a create reaches every member, and takes the cluster's mode */
	if (m_is(method, mlen, "create")) {
		char nm[PC_COL_NAME_MAX];
		long long bl = PC_COL_DEFAULT_LOG2;
		unsigned long long gen;
		int nl, rc2, saved;

		if (!allow_create)
			ERR(PC_NOCREATE_MSG);
		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		if (writes_denied())
			ERR(PC_NOTREADY_MSG);
		nl = pc_tv_get_str(v, params, "col", nm, sizeof nm - 1);
		if (nl <= 0)
			ERR("missing col");
		nm[nl] = '\0';
		/* a client names a collection as the config does */
		if (!pc_col_name_ok(nm, (size_t)nl))
			ERR(PC_COL_NAME_RULE);
		pc_tv_get_int(v, params, "buckets_log2", &bl);
		if (bl < 4 || bl > 24)
			ERR("buckets_log2 is 4..24");
		gen = pc_lamport_tick();
		rc2 = pc_store_create_gen(nm, (size_t)nl, (int)bl, gen);
		if (rc2 == -2)
			ERR("the collection limit is reached");
		if (rc2 == -3) {
			const char *why = index_ceiling_msg((int)bl);

			ERR(why ? why : "the table could not be created "
				"- the arena has no room for its index");
		}
		if (rc2 != 0)
			ERR("a collection of that name already exists");
		/* the WAL first, then the file: both are read at startup and
		 * the WAL's ordering settles a disagreement between them */
		pc_wal_col_create(nm, (int)bl);
		saved = col_persist(nm, "created");
		pc_cluster_col_announce_gen(nm, (size_t)nl, (int)bl, CLCOL_OP_SET, gen);
		LM_NOTICE("collection '%s' created by a client: 2^%d buckets, "
			"%s mode\n", nm, (int)bl, pc_cluster_mode_name());
		pc_tw_map(out);
		pc_tw_key(out, "created");
		pc_tw_bool(out, 1);
		pc_tw_key(out, "col");
		pc_tw_bulk(out, nm, (size_t)nl);
		pc_tw_key(out, "buckets");
		pc_tw_i64(out, 1LL << bl);
		if (!saved) {
			pc_tw_key(out, "persisted");
			pc_tw_bool(out, 0);
		}
		pc_tw_end(out);
		return 0;
	}
	if (m_is(method, mlen, "drop")) {
		char nm[PC_COL_NAME_MAX];
		pcache_ht_totals_t tot;
		unsigned long long gen;
		long long n = 0;
		int nl, force, saved;

		if (!allow_create)
			ERR(PC_NOCREATE_MSG);
		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		if (writes_denied())
			ERR(PC_NOTREADY_MSG);
		nl = pc_tv_get_str(v, params, "col", nm, sizeof nm - 1);
		if (nl <= 0)
			ERR("missing col");
		nm[nl] = '\0';
		force = pc_tv_get_bool(v, params, "force");
		ht = pc_store_find(nm, (size_t)nl);
		if (!ht)
			ERR("no such collection");
		pcache_ht_totals(ht, &tot);
		if (tot.entries && !force) {
			pc_tw_map(out);
			pc_tw_key(out, "dropped");
			pc_tw_bool(out, 0);
			pc_tw_key(out, "entries");
			pc_tw_i64(out, (long long)tot.entries);
			pc_tw_key(out, "why");
			pc_tw_str(out, "the collection is not empty - pass force to drop it with its records");
			pc_tw_end(out);
			return 0;
		}
		gen = pc_lamport_tick();
		n = pc_store_drop_gen(nm, (size_t)nl, gen);
		if (n < 0)
			ERR("no such collection");
		pc_wal_col_drop(nm);
		saved = col_persist(nm, "dropped");
		pc_cluster_col_announce_gen(nm, (size_t)nl, 0, CLCOL_OP_DROP, gen);
		LM_NOTICE("collection '%s' dropped by a client: %lld record(s) "
			"freed\n", nm, n);
		pc_tw_map(out);
		pc_tw_key(out, "dropped");
		pc_tw_bool(out, 1);
		pc_tw_key(out, "col");
		pc_tw_bulk(out, nm, (size_t)nl);
		pc_tw_key(out, "records");
		pc_tw_i64(out, n);
		if (!saved) {
			pc_tw_key(out, "persisted");
			pc_tw_bool(out, 0);
		}
		pc_tw_end(out);
		return 0;
	}

	/* ---- rename {col, to}: one pointer swap, persisted at once.  A load maps the snapshot's and
	 * the WAL's older name through the WAL's rename records (recover.c) */
	if (m_is(method, mlen, "rename")) {
		char nm[PC_COL_NAME_MAX], to[PC_COL_NAME_MAX];
		int nl, tl, rc2, saved;

		if (!allow_create)
			ERR(PC_NOCREATE_MSG);
		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		if (writes_denied())
			ERR(PC_NOTREADY_MSG);
		nl = pc_tv_get_str(v, params, "col", nm, sizeof nm - 1);
		tl = pc_tv_get_str(v, params, "to", to, sizeof to - 1);
		if (nl <= 0 || tl <= 0)
			ERR("rename takes col and to");
		nm[nl] = '\0';
		to[tl] = '\0';
		/* only the new name must follow the rule: a rename is how an
		 * older name gets one */
		if (!pc_col_name_ok(to, (size_t)tl))
			ERR(PC_COL_NAME_RULE);
		/* an upstream binds a collection (and its .nofall companion) by its config
		 * name: a bound name moves only by config and a restart of every node */
		if (pc_upstream_binds(nm, (size_t)nl))
			ERR(PC_RENAME_BOUND_MSG);
		if (pc_upstream_binds(to, (size_t)tl))
			ERR(PC_RENAME_INTO_BOUND_MSG);
		rc2 = pc_store_rename(nm, (size_t)nl, to, (size_t)tl,
			pc_lamport_tick());
		if (rc2 == -1)
			ERR("no such collection");
		if (rc2 == -2)
			ERR("a collection of the new name already exists");
		if (rc2 != 0)
			ERR("the rename failed");
		pc_wal_col_rename(nm, to);
		saved = col_persist(to, "renamed");
		pc_cluster_col_announce2(nm, (size_t)nl, to, (size_t)tl);
		LM_NOTICE("collection '%s' renamed to '%s' by a client\n", nm, to);
		pc_tw_map(out);
		pc_tw_key(out, "renamed");
		pc_tw_bool(out, 1);
		pc_tw_key(out, "col");
		pc_tw_bulk(out, nm, (size_t)nl);
		pc_tw_key(out, "to");
		pc_tw_bulk(out, to, (size_t)tl);
		if (!saved) {
			pc_tw_key(out, "persisted");
			pc_tw_bool(out, 0);
		}
		pc_tw_end(out);
		return 0;
	}

	/* ---- map {index, col} / unmap {index}: the RESP door's DB-index map, fleet state by
	 * Lamport generation - refused while a live member predates it; gated as rename is */
	if (m_is(method, mlen, "map") || m_is(method, mlen, "unmap")) {
		static __thread char why[192];
		char col[PC_COL_NAME_MAX] = "", was[PC_COL_NAME_MAX];
		int set = m_is(method, mlen, "map"), cl = 0, lacking = 0, r;
		long long idx = -1;
		uint64_t gen;
		const char *who = conn ? pc_conn_peer_text(conn) : NULL;

		if (!allow_create)
			ERR("changing the RESP DB-index map is not enabled here - set "
				"[daemon] allow_create = yes on this node (the gate of "
				"every collection change)");
		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		if (writes_denied())
			ERR(PC_NOTREADY_MSG);
		if (pc_tv_get_int(v, params, "index", &idx) != 0 ||
		        idx < 0 || idx >= PC_RESPMAP_MAX) {
			snprintf(why, sizeof why, "%s takes index (0..%d)%s",
				set ? "map" : "unmap", PC_RESPMAP_MAX - 1,
				set ? " and col" : "");
			ERR(why);
		}
		if (set) {
			cl = pc_tv_get_str(v, params, "col", col, sizeof col - 1);
			if (cl <= 0)
				ERR("map takes index and col");
			col[cl] = '\0';
			if (!pc_store_find(col, (size_t)cl))
				ERR("no such collection");
		} else if (pc_respmap_resolve((int)idx, was, sizeof was) !=
		        PC_RESPMAP_RUNTIME) {
			snprintf(why, sizeof why, "DB index %lld is not mapped at "
				"runtime - it answers as resp_collections maps it",
				idx);
			ERR(why);
		}
		if (!pc_cluster_fleet_has(PC_FEAT_RESPMAP, &lacking)) {
			snprintf(why, sizeof why, "every member must run 0.7.1 or "
				"later to map a RESP index at runtime - node %d is "
				"older", lacking);
			ERR(why);
		}
		gen = pc_lamport_tick();
		r = pc_respmap_apply((int)idx, col, (size_t)cl, gen, set, was,
			sizeof was);
		if (r == -2)
			ERR("out of memory - the map is unchanged");
		if (r < 0)
			ERR("a collection name the RESP map cannot hold (',', ':', "
				"'*' or a space)");
		if (r == 0)
			ERR("a newer change to this index is already held - read "
				"maps and retry");
		if (pc_respmap_persist() != 0)
			LM_ERR("resp: the runtime map could not be written to the "
				"state dir - it holds until a restart\n");
		pc_cluster_respmap_announce((int)idx, col, gen, set);
		if (set)
			LM_NOTICE("resp: DB index %lld mapped to collection '%s' by "
				"%s (was '%s')\n", idx, col, who && *who ? who : "a client",
				was[0] ? was : "-");
		else
			LM_NOTICE("resp: DB index %lld unmapped by %s (was '%s'): it "
				"answers as resp_collections maps it\n", idx,
				who && *who ? who : "a client", was[0] ? was : "-");
		pc_tw_map(out);
		pc_tw_key(out, set ? "mapped" : "unmapped");
		pc_tw_bool(out, 1);
		pc_tw_key(out, "index");
		pc_tw_i64(out, idx);
		pc_tw_key(out, "col");
		{
			char now[PC_COL_NAME_MAX];

			pc_respmap_resolve((int)idx, now, sizeof now);
			pc_tw_str(out, now);
		}
		pc_tw_key(out, "was");
		pc_tw_str(out, was);
		pc_tw_end(out);
		return 0;
	}
	/* maps: every index the door answers, what it reaches and who put it there; ungated */
	if (m_is(method, mlen, "maps")) {
		pc_tw_map(out);
		pc_tw_key(out, "config");
		if (pc_respmap_config())
			pc_tw_str(out, pc_respmap_config());
		else
			pc_tw_nil(out);             /* no list: every collection */
		pc_tw_key(out, "overrides");
		pc_tw_i64(out, pc_respmap_overrides());
		pc_tw_key(out, "maps");
		respmap_rows(out);
		pc_tw_end(out);
		return 0;
	}

	/* ---- mailtest: one mail now, holding this worker for the SMTP answer; a refused mail
	 * is a RESULT ({sent: false, reply}), not an error - the reply is what was asked for */
	if (m_is(method, mlen, "mailtest")) {
		static __thread char mail_err[PC_MAIL_REPLY_MAX];
		char reply[PC_MAIL_REPLY_MAX];
		int r;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		r = pc_mail_test(reply, sizeof reply);
		if (r < 0) {
			snprintf(mail_err, sizeof mail_err, "%s", reply);
			ERR(mail_err);
		}
		pc_tw_map(out);
		pc_tw_key(out, "sent");
		pc_tw_bool(out, r == 1);
		pc_tw_key(out, "reply");
		pc_tw_str(out, reply);
		pc_tw_end(out);
		return 0;
	}

	if (m_is(method, mlen, "cluster_epoch_commit")) {
		/* the refusal's words outlive this frame: the door strlen()s
		 * errmsg after the verb returns */
		static __thread char why[200];
		char who[160];
		long long epoch = 0;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		if (pc_tv_get_int(v, params, "epoch", &epoch) != 0 || epoch <= 0 ||
		    epoch > 255)
			ERR("missing epoch");
		if (pc_cluster_epoch_commit((int)epoch, why, sizeof why) != 0)
			ERR(why);
		LM_NOTICE("cluster: wire epoch %lld committed - by %s\n", epoch,
			pc_conn_who(conn, who, sizeof who));
		pc_tw_map(out);
		pc_tw_key(out, "committed");
		pc_tw_i64(out, epoch);
		pc_tw_end(out);
		return 0;
	}
	/* ---- updrain {col, stop?}: take over every key the upstream holds that the fleet lacks;
	 * privileged - it reads a whole keyspace from what may be a production server */
	if (m_is(method, mlen, "updrain")) {
		char nm[PC_COL_NAME_MAX];
		const char *msg = "";
		int nl, st;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		nl = pc_tv_get_str(v, params, "col", nm, sizeof nm - 1);
		if (nl <= 0)
			ERR("missing col");
		nm[nl] = '\0';
		st = pc_tv_get_bool(v, params, "stop") > 0;
		if (pc_upstream_drain_ctl(nm, (size_t)nl, st, &msg) != 0)
			ERR(msg);
		{
			char who[160];

			LM_NOTICE("collection '%.*s': updrain%s %s - by %s\n", nl, nm,
				st ? " stop" : "", msg, pc_conn_who(conn, who, sizeof who));
		}
		pc_tw_map(out);
		pc_tw_key(out, "col");
		pc_tw_bulk(out, nm, (size_t)nl);
		pc_tw_key(out, "drain");
		pc_tw_str(out, msg);
		pc_tw_end(out);
		return 0;
	}

	/* ---- upfill {col, stop?, check?}: keys the fleet owned before upstream_writes = through,
	 * written with NX to the master - privileged: it may be a production server */
	if (m_is(method, mlen, "upfill")) {
		char nm[PC_COL_NAME_MAX];
		const char *msg = "";
		int nl, st;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		nl = pc_tv_get_str(v, params, "col", nm, sizeof nm - 1);
		if (nl <= 0)
			ERR("missing col");
		nm[nl] = '\0';
		st = pc_tv_get_bool(v, params, "stop") > 0;
		/* check compares with Redis, writing nothing */
		if (pc_upstream_upfill_ctl(nm, (size_t)nl, st,
		        pc_tv_get_bool(v, params, "check") > 0, &msg) != 0)
			ERR(msg);
		{
			char who[160];

			LM_NOTICE("collection '%.*s': upfill%s %s - by %s\n", nl, nm,
				pc_tv_get_bool(v, params, "check") > 0 ? " check" : "",
				msg, pc_conn_who(conn, who, sizeof who));
		}
		pc_tw_map(out);
		pc_tw_key(out, "col");
		pc_tw_bulk(out, nm, (size_t)nl);
		pc_tw_key(out, "upfill");
		pc_tw_str(out, msg);
		pc_tw_end(out);
		return 0;
	}

	/* ---- upgrade_stage {op: begin|chunk|end|abort, ...}: a build staged on this node.
	 * Chunks are written in order as they arrive; end verifies the whole file first */
	if (m_is(method, mlen, "upgrade_stage")) {
		char op[8], id[33], sha[65], sx[2 * PC_UPG_SIG_LEN + 1], ver[48];
		char who[96];
		unsigned char sig[PC_UPG_SIG_LEN];
		const char *e = "";
		long long n = 0;
		int l;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		l = pc_tv_get_str(v, params, "op", op, sizeof op - 1);
		if (l <= 0)
			ERR("missing op: begin, chunk, end or abort");
		op[l] = '\0';
		if (!strcmp(op, "begin")) {
			size_t bl = 0;
			int hs;

			if (pc_tv_get_int(v, params, "size", &n) != 0)
				ERR("missing size");
			l = pc_tv_get_str(v, params, "sha256", sha, sizeof sha - 1);
			sha[l > 0 ? l : 0] = '\0';
			l = pc_tv_get_str(v, params, "version", ver, sizeof ver - 1);
			ver[l > 0 ? l : 0] = '\0';
			l = pc_tv_get_str(v, params, "sig", sx, sizeof sx - 1);
			hs = l > 0;
			if (hs && (l != 2 * PC_UPG_SIG_LEN || sodium_hex2bin(sig,
			        sizeof sig, sx, (size_t)l, NULL, &bl, NULL) != 0 ||
			        bl != PC_UPG_SIG_LEN))
				ERR("sig must be the signature as 128 hex characters");
			if (pc_upg_stage_begin(n, sha, hs ? sig : NULL, ver, id,
			        sizeof id, &e) != 0)
				ERR(e);
			pc_tw_map(out);
			pc_tw_key(out, "id");
			pc_tw_str(out, id);
			pc_tw_key(out, "chunk_max");
			pc_tw_i64(out, PC_UPG_CHUNK_MAX);
			pc_tw_end(out);
			return 0;
		}
		l = pc_tv_get_str(v, params, "id", id, sizeof id - 1);
		if (l <= 0)
			ERR("missing id");
		id[l] = '\0';
		if (!strcmp(op, "chunk")) {
			long long off = -1, got = 0;
			unsigned char *raw;
			size_t rl = 0;
			int k = pc_tv_get(v, params, "data"), r;

			if (pc_tv_get_int(v, params, "off", &off) != 0)
				ERR("missing off");
			if (k < 0 || v->n[k].type != 'b' || !v->n[k].len)
				ERR("missing data (base64)");
			raw = malloc(PC_UPG_CHUNK_MAX);
			if (!raw)
				ERR("out of memory");
			if (sodium_base642bin(raw, PC_UPG_CHUNK_MAX,
			        (const char *)v->n[k].p, v->n[k].len, "\r\n", &rl,
			        NULL, sodium_base64_VARIANT_ORIGINAL) != 0) {
				free(raw);
				ERR("data is not base64, or decodes past 256 KB");
			}
			r = pc_upg_stage_chunk(id, off, raw, rl, &got, &e);
			free(raw);
			if (r != 0)
				ERR(e);
			pc_tw_map(out);
			pc_tw_key(out, "got");
			pc_tw_i64(out, got);
			pc_tw_end(out);
			return 0;
		}
		if (!strcmp(op, "end")) {
			int rl, older = 0;

			if (pc_upg_stage_end(id, sha, sizeof sha, who, sizeof who,
			        &e) != 0)
				ERR(e);
			/* then to every member that takes one; each verifies it
			 * itself, and answers in upgrade_status's relay */
			rl = pc_upg_relay_staged(sha, &older);
			pc_tw_map(out);
			pc_tw_key(out, "sha256");
			pc_tw_str(out, sha);
			pc_tw_key(out, "signer");
			pc_tw_str(out, who);
			pc_tw_key(out, "relayed_to");
			pc_tw_i64(out, rl);
			pc_tw_key(out, "older_members");
			pc_tw_i64(out, older);
			pc_tw_end(out);
			return 0;
		}
		if (!strcmp(op, "abort")) {
			if (pc_upg_stage_abort(id, &e) != 0)
				ERR(e);
			pc_tw_map(out);
			pc_tw_key(out, "aborted");
			pc_tw_bool(out, 1);
			pc_tw_end(out);
			return 0;
		}
		ERR("op: begin, chunk, end or abort");
	}
	/* ---- upgrade_switch {sha256, force?}: the host's root helper installs a build staged
	 * here, restarting this node into it; its word is upgrade_status.requested.result */
	if (m_is(method, mlen, "upgrade_switch")) {
		char sha[65], id[33], ver[48];
		const char *e = "";
		int l;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		l = pc_tv_get_str(v, params, "sha256", sha, sizeof sha - 1);
		if (l <= 0)
			ERR("missing sha256");
		sha[l] = '\0';
		{
			/* {member: "a.b.c.d"} asks that member instead
			 * (M_UPG_SWITCH); its answer is upgrade_status.asked */
			char mb[INET_ADDRSTRLEN];
			struct in_addr ma;

			l = pc_tv_get_str(v, params, "member", mb, sizeof mb - 1);
			if (l > 0) {
				mb[l] = '\0';
				if (inet_pton(AF_INET, mb, &ma) != 1)
					ERR("member must be an IPv4 address");
				if (pc_upg_ask_member(ma.s_addr, sha, &e) != 0)
					ERR(e);
				pc_tw_map(out);
				pc_tw_key(out, "asked");
				pc_tw_str(out, mb);
				pc_tw_end(out);
				return 0;
			}
		}
		if (pc_upg_switch(sha, pc_tv_get_bool(v, params, "force") > 0, id,
		        sizeof id, ver, sizeof ver, &e) != 0)
			ERR(e);
		pc_tw_map(out);
		pc_tw_key(out, "request");
		pc_tw_str(out, id);
		pc_tw_key(out, "version");
		pc_tw_str(out, ver);
		pc_tw_key(out, "helper");
		pc_tw_str(out, pc_upg_helper_state());
		pc_tw_end(out);
		return 0;
	}
	/* ---- upgrade_revert {force?}: the helper switches this node back to the prefix it
	 * kept before its last switch - a failed gate's revert, the driver's rollback */
	if (m_is(method, mlen, "upgrade_revert")) {
		char id[33], to[200], who[160];
		const char *e = "";
		int force = pc_tv_get_bool(v, params, "force") > 0;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		if (pc_upg_revert(force, id, sizeof id, to, sizeof to, &e) != 0)
			ERR(e);
		LM_NOTICE("upgrade: revert to %s requested (%s) by %s\n", to, id,
			pc_conn_who(conn, who, sizeof who));
		pc_tw_map(out);
		pc_tw_key(out, "request");
		pc_tw_str(out, id);
		pc_tw_key(out, "to");
		pc_tw_str(out, to);
		pc_tw_key(out, "helper");
		pc_tw_str(out, pc_upg_helper_state());
		pc_tw_end(out);
		return 0;
	}

	/* ---- upgrade_status: what is staged here and the upload in progress; unprivileged */
	if (m_is(method, mlen, "upgrade_status")) {
		pc_upg_status_tree(out);
		return 0;
	}

	/* ---- autoscale {col, mode}: persisted, outranking the config; fleet state ordered by
	 * generation, refused while a member predates it - auto sizes each member's share */
	if (m_is(method, mlen, "autoscale")) {
		static __thread char why[96];
		char nm[PC_COL_NAME_MAX], md[16];
		int nl, ml, mode, lacking = 0, rc, was = -1;
		unsigned long long gen;

		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		nl = pc_tv_get_str(v, params, "col", nm, sizeof nm - 1);
		if (nl <= 0)
			ERR("missing col");
		nm[nl] = '\0';
		ml = pc_tv_get_str(v, params, "mode", md, sizeof md - 1);
		if (ml <= 0)
			ERR("missing mode (auto|floor|warn|off)");
		md[ml] = '\0';
		if ((mode = pc_autoscale_parse(md)) < 0)
			ERR("mode is auto, floor, warn or off");
		/* a member that cannot take it would keep its own: one collection sized two ways */
		if (!pc_cluster_fleet_has(PC_FEAT_AUTOSCALE, &lacking)) {
			snprintf(why, sizeof why, "every member must run 0.7.2 or "
				"later to set autoscale - node %d is older", lacking);
			ERR(why);
		}
		gen = pc_lamport_tick();
		rc = pc_store_autoscale_apply(nm, (size_t)nl, mode, gen, &was);
		if (rc < 0)
			ERR("no such collection");
		if (rc == 0)
			ERR("a newer autoscale change to this collection is already "
				"held - read stats and retry");
		(void)pc_store_persist();
		pc_cluster_autoscale_announce(nm, (size_t)nl, mode, gen);
		LM_NOTICE("collection '%s': autoscale = %s, set by a client "
			"(was %s)\n", nm, md, pc_autoscale_name(was));
		pc_tw_map(out);
		pc_tw_key(out, "col");
		pc_tw_bulk(out, nm, (size_t)nl);
		pc_tw_key(out, "autoscale");
		pc_tw_str(out, pc_autoscale_name(mode));
		pc_tw_end(out);
		return 0;
	}
	/* ---- resize {col, buckets_log2}: runs on the maintenance thread in bounded passes and
	 * returns once started; `stats` carries the progress */
	if (m_is(method, mlen, "resize")) {
		char nm[PC_COL_NAME_MAX];
		long long bl = 0;
		int nl, rc2;

		if (!allow_create)
			ERR(PC_NOCREATE_MSG);
		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		if (writes_denied())
			ERR(PC_NOTREADY_MSG);
		nl = pc_tv_get_str(v, params, "col", nm, sizeof nm - 1);
		if (nl <= 0)
			ERR("missing col");
		nm[nl] = '\0';
		if (pc_tv_get_int(v, params, "buckets_log2", &bl) != 0)
			ERR("missing buckets_log2");
		rc2 = pc_store_resize_start(nm, (size_t)nl, (int)bl);
		if (rc2 == -1)
			ERR("no such collection");
		if (rc2 == -2)
			ERR("a resize of that collection is already running");
		if (rc2 == -3)
			ERR("buckets_log2 is 4..24, and not below what "
				"the collection already holds - the splitter would "
				"grow it straight back");
		if (rc2 == -4) {
			const char *why = index_ceiling_msg((int)bl);

			ERR(why ? why : "the new table could not be "
				"created - the arena has no room for its index");
		}
		if (rc2 == -5)
			ERR("the collection is already that size");
		/* this node's own resize is the newest it has seen */
		pc_store_resize_gen_note(nm, (size_t)nl, pc_cluster_col_announce(
			nm, (size_t)nl, (int)bl, CLCOL_OP_RESIZE));
		LM_NOTICE("collection '%s': resize to 2^%d buckets started by a "
			"client\n", nm, (int)bl);
		pc_store_set_floor(nm, (size_t)nl, (int)bl);
		pc_tw_map(out);
		pc_tw_key(out, "resizing");
		pc_tw_bool(out, 1);
		pc_tw_key(out, "col");
		pc_tw_bulk(out, nm, (size_t)nl);
		pc_tw_key(out, "buckets");
		pc_tw_i64(out, 1LL << bl);
		pc_tw_end(out);
		return 0;
	}

	/* ---- enable / disable: native door only (@privileged NULL elsewhere) - the RESP door
	 * may run plaintext off-box, and this secret grants keyspace deletion */
	if (m_is(method, mlen, "enable")) {
		char sec[256], who[160];
		int sl;

		if (!privileged)
			ERR("enable is available on the native door only");
		/* the privilege secret never crosses the network in the clear */
		if (pc_conn_plain_auth(conn))
			ERR("enable needs an encrypted connection - this one is "
				"authenticated but plaintext (libperfd: perfd_opts.encrypt "
				"= 1; perfcli: --encrypt, which -E and -e imply)");
		if (!pc_enable_configured()) {
			enable_fail++;
			ERR(PC_NOENABLE_MSG);
		}
		sl = pc_tv_get_str(v, params, "secret", sec, sizeof sec - 1);
		if (sl <= 0) {
			enable_fail++;
			ERR("missing secret");
		}
		sec[sl] = 0;
		if (en_locked(conn))
			ERR("too many wrong enable secrets from this address - "
				"try again later");
		if (!pc_enable_secret_ok(sec, (size_t)sl)) {
			enable_fail++;
			/* counted and said, the way resp_authfail is: a
			 * privilege secret being guessed should be visible */
			LM_NOTICE("%s offered a wrong enable secret "
				"(%llu failed so far)\n", pc_conn_who(conn, who, sizeof who),
				(unsigned long long)enable_fail);
			en_wrong(conn);
			ERR("wrong enable secret");
		}
		en_right(conn);
		*privileged = 1;
		LM_NOTICE("%s raised privilege with enable\n",
			pc_conn_who(conn, who, sizeof who));
		pc_tw_map(out);
		pc_tw_key(out, "privileged");
		pc_tw_bool(out, 1);
		pc_tw_end(out);
		return 0;
	}
	/* name this connection - CLIENT SETNAME's native form, shown in `clients` and
	 * carried by the enable, sweep and reset log lines */
	if (m_is(method, mlen, "name")) {
		char nm[PC_OBS_NAME + 32];       /* room to see a too-long one */
		int nl, i;

		nl = pc_tv_get_str(v, params, "name", nm, sizeof nm - 1);
		if (nl <= 0)
			ERR("missing name");
		if (nl >= PC_OBS_NAME)
			ERR("name: at most 47 characters");
		for (i = 0; i < nl; i++) {
			unsigned char ch = (unsigned char)nm[i];

			if (ch <= ' ' || ch >= 0x7f || ch == '"' || ch == '\\')
				ERR("name: printable ASCII without spaces or quotes, under "
					"the row's length");
		}
		nm[nl] = 0;
		pc_conn_set_name(conn, nm, (size_t)nl);
		pc_tw_map(out);
		pc_tw_key(out, "named");
		pc_tw_str(out, nm);
		pc_tw_end(out);
		return 0;
	}

	if (m_is(method, mlen, "disable")) {
		if (!privileged)
			ERR("disable is available on the native door only");
		*privileged = 0;
		pc_tw_map(out);
		pc_tw_key(out, "privileged");
		pc_tw_bool(out, 0);
		pc_tw_end(out);
		return 0;
	}

	if (m_is(method, mlen, "reset_stats")) {
		char who[160];
		/* this node's running totals, live gauges untouched; {fleet: true} resets
		 * every live peer too.  CONFIG RESETSTAT on the RESP door is the same call */
		int fleet = pc_tv_get_bool(v, params, "fleet") > 0;

		LM_NOTICE("stats reset%s by %s\n", fleet ? " (the fleet)" : "",
			pc_conn_who(conn, who, sizeof who));
		pc_tw_map(out);
		pc_tw_key(out, "reset");
		pc_tw_bool(out, 1);
		pc_tw_key(out, "at");
		pc_tw_i64(out, fleet ? pc_stats_reset_fleet() : pc_stats_reset());
		pc_tw_end(out);
		return 0;
	}

	/* ---- probe {secs?}: re-measure the WAL storage, blocking this worker for the probe;
	 * its I/O shares the device with the live pump, so fsync latency is perturbed */
	if (m_is(method, mlen, "probe")) {
		static pthread_mutex_t probe_mu = PTHREAD_MUTEX_INITIALIZER;
		struct pc_wal_policy pol;
		struct pc_wal_probe got;
		const struct pc_wal_probe *pr = &got;
		long long secs = 0;
		int prc;

		pc_tv_get_int(v, params, "secs", &secs);
		if (secs < 0)
			secs = 0;
		if (secs > 30)
			ERR("secs is capped at 30");
		/* one probe at a time; its result is copied before another can start */
		if (pthread_mutex_trylock(&probe_mu) != 0)
			ERR("a probe is already running - retry when it ends");
		prc = pc_wal_reprobe((int)secs, &pol);
		if (prc == 0 && probe_gap_ms())
			usleep((useconds_t)probe_gap_ms() * 1000);
		if (prc == 0 && pc_wal_probe_result())
			got = *pc_wal_probe_result();
		else
			prc = -1;
		pthread_mutex_unlock(&probe_mu);
		if (prc != 0)
			ERR("wal is not configured or the probe failed");
		pc_tw_map(out);
		pc_tw_key(out, "cached");
		pc_tw_bool(out, 0);
		pc_tw_key(out, "sync_bs");
		pc_tw_i64(out, PC_WPROBE_SYNC_BS);
		pc_tw_key(out, "qd");
		pc_tw_i64(out, PC_WPROBE_QD);
		pc_tw_key(out, "seq_bs");
		pc_tw_i64(out, PC_WPROBE_SEQ_BS);
		pc_tw_key(out, "seq_mb_s");
		pc_tw_i64(out, (long long)(pr->seq_mb_s + 0.5));
		pc_tw_key(out, "fsync_p50_us");
		pc_tw_i64(out, pr->fsync_p50_us);
		pc_tw_key(out, "fsync_p99_us");
		pc_tw_i64(out, pr->fsync_p99_us);
		pc_tw_key(out, "sync_iops");
		pc_tw_i64(out, pr->sync_iops);
		pc_tw_key(out, "probed_secs");
		pc_tw_i64(out, pr->probed_secs);
		pc_tw_key(out, "recommend");
		pc_tw_map(out);
		pc_tw_key(out, "fsync");
		pc_tw_str(out, pol.fsync_recommend);
		pc_tw_key(out, "max_durable_wps");
		pc_tw_i64(out, pol.max_durable_wps);
		/* a burst ceiling over the probe's volume, not a sustained rate */
		pc_tw_key(out, "max_durable_wps_is_upper_bound");
		pc_tw_bool(out, 1);
		{
			/* and what the fsyncs are ACTUALLY costing - the only
			 * figure taken under real load rather than at start */
			struct pc_wal_fsync_obs ob;

			pc_wal_fsync_observed(&ob);
			pc_tw_key(out, "observed");
			pc_tw_map(out);
			pc_tw_key(out, "fsync_n");
			pc_tw_i64(out, (long long)ob.fsync_n);
			pc_tw_key(out, "fsync_avg_us");
			pc_tw_i64(out, (long long)ob.avg_us);
			pc_tw_key(out, "fsync_max_us");
			pc_tw_i64(out, (long long)ob.max_us);
			pc_tw_key(out, "probe_underestimated");
			pc_tw_bool(out, (ob.probe_underestimated));
			pc_tw_end(out);
		}
		pc_tw_key(out, "probe_sync_kb");
		pc_tw_i64(out, pr->sync_bytes >> 10);
		pc_tw_key(out, "segment_mb");
		pc_tw_i64(out, pol.segment_mb);
		{
			/* size: the worst snapshot gap at the lifetime-average write rate, x3;
			 * every input is reported beside the number */
			struct pc_wal_stats ws2;
			long long up = (long long)get_ticks();
			long long ckpt = pc_rdb_max_interval_s();
			long long avg, wps, need_mb, segs;

			pc_wal_get_stats(&ws2);
			if (ws2.appended > 0 && up > 0 && ckpt > 0) {
				avg = (long long)(ws2.bytes / ws2.appended);
				wps = (long long)ws2.appended / up;
				if (wps < 1)
					wps = 1;
				need_mb = wps * (avg + 32) * ckpt * 3
					/ (1024LL * 1024);
				segs = (need_mb + pol.segment_mb - 1)
					/ pol.segment_mb;
				if (segs < 4)
					segs = 4;
				pc_tw_key(out, "wal_total_mb");
				pc_tw_i64(out, segs * pol.segment_mb);
				pc_tw_key(out, "segments");
				pc_tw_i64(out, segs);
				pc_tw_key(out, "basis");
				pc_tw_map(out);
				pc_tw_key(out, "observed_wps");
				pc_tw_i64(out, wps);
				pc_tw_key(out, "avg_record_b");
				pc_tw_i64(out, avg);
				pc_tw_key(out, "checkpoint_s");
				pc_tw_i64(out, ckpt);
				pc_tw_key(out, "safety");
				pc_tw_i64(out, 3);
				pc_tw_key(out, "uptime_s");
				pc_tw_i64(out, up);
				pc_tw_end(out);
			} else {
				pc_tw_key(out, "wal_total_mb");
				pc_tw_nil(out);
				pc_tw_key(out, "basis");
				pc_tw_str(out, "no observed traffic or no snapshot rules yet");
			}
		}
		pc_tw_end(out);
		pc_tw_end(out);
		return 0;
	}

	/* ---- members: addresses, client ports, load and the routing contract; a client that
	 * does not know the algorithm version spreads plainly - ownership is re-checked here */
	if (m_is(method, mlen, "members")) {
		pc_members_tree(out);
		return 0;
	}

	/* ---- clients {cap?}: what /clients renders, for a dashboard on the native door */
	if (m_is(method, mlen, "clients")) {
		long long cap = 0;

		pc_tv_get_int(v, params, "cap", &cap);
		pc_obs_clients_tree(out, get_ticks(),
			cap <= 0 ? 200 : cap > 4096 ? 4096 : (int)cap);
		return 0;
	}

	/* ---- collections -> [{name, mode, entries, buckets}] */
	if (m_is(method, mlen, "collections")) {
		int i;

		pc_tw_map(out);
		pc_tw_key(out, "collections");
		pc_tw_arr(out);
		for (i = 0; i < pc_store_count(); i++) {
			if (!pc_store_live(i))
				continue;
			pcache_htable_t *cht = pc_store_ht(i);
			pcache_ht_totals_t tot;

			pcache_ht_totals(cht, &tot);
			pc_tw_map(out);
			pc_tw_key(out, "name");
			pc_tw_bulk(out, pc_store_name(i), strlen(pc_store_name(i)));
			pc_tw_key(out, "mode");
			pc_tw_str(out, pc_cluster_replicas() ? "spread"
				: pc_store_shard_enabled(cht) ? "shard"
				: pc_store_proxy_enabled(cht) ? "proxy"
				: pc_store_eager_enabled(cht) ? "eager" : "store");
			pc_tw_key(out, "entries");
			pc_tw_i64(out, (long long)tot.entries);
			pc_tw_key(out, "buckets");
			pc_tw_i64(out, pcache_ht_nbuckets(cht));
			pc_tw_end(out);
		}
		pc_tw_end(out);
		pc_tw_end(out);
		return 0;
	}
	if (m_is(method, mlen, "stats")) {
		char colbuf[128];
		const char *only = NULL;
		int cl;

		/* pc_tv_get_str does not terminate, and pc_stats_tree takes a C string */
		cl = pc_tv_get_str(v, params, "col", colbuf, sizeof colbuf - 1);
		if (cl >= 0) {
			colbuf[cl] = '\0';
			only = colbuf;
		}
		pc_stats_tree(out, only);
		return 0;
	}

	/* everything below needs a collection - but an UNKNOWN method must
	 * report method-not-found, not a missing collection */
	{
		static const char *cv[] = { "get", "set", "setnx", "setxx",
			"del", "exists",
			"expire", "ttl", "add", "sub", "mget", "mset", "keys",
			"scan", "jget", "jset", "jdel", "jincr",
			"jarrappend", "dump", "restore", "rlhit",
			"hcmd",
			"setifeq", "setifne", "delifeq", "delifne" };
		size_t i;
		int known = 0;

		for (i = 0; i < sizeof cv / sizeof cv[0]; i++)
			if (m_is(method, mlen, cv[i])) {
				known = 1;
				break;
			}
		if (!known)
			ERR(pc_unknown_method);    /* proto counts it by this pointer */
	}
	/* every verb below this line touches collection data */
	if (serving_denied())
		ERR(PC_NOTREADY_MSG);
	/* ---- dump {col, cursor?, count?, end?, slot_lo?, slot_hi?, table?}: records for
	 * perfdump.  `count` is BUCKETS: a bucket-bounded key scan never repeats a record */
	if (m_is(method, mlen, "dump")) {
		struct dump_keys dk;
		pcache_htable_t *old = NULL;
		long long cur = 0, count = 1024, slo = 0, shi = PC_SLOTS - 1, endb = -1;
		unsigned int cursor;
		size_t off;
		struct pc_tw_mark mark;
		int n = 0, big = 0;
		unsigned long long tpub = 0;
		long long want = -1;
		int tcol = pc_tv_get(v, params, "col");

		if (tcol < 0 || v->n[tcol].type != 'b')
			ERR("missing col");
		/* the table AND its generation, as one pair (see store.c) */
		ht = pc_store_find_pub((const char *)v->n[tcol].p,
			v->n[tcol].len, &tpub);
		if (!ht)
			ERR("no such collection");
		/* a cursor is a BUCKET index: after a resize it walks another shape (duplicates,
		 * silent misses), so a caller handing `table` back is refused once republished */
		if (!pc_tv_get_int(v, params, "table", &want) &&
		        (want < 0 || (unsigned long long)want != tpub))
			ERR("table resized during the dump: restart this "
				"collection from cursor 0");
		pc_tv_get_int(v, params, "cursor", &cur);
		if (cur < 0 || cur > 0xFFFFFFFFLL)
			ERR("bad cursor");
		pc_tv_get_int(v, params, "count", &count);
		if (count < 1 || count > 16384)
			ERR("count out of range");
		/* `end`: the first bucket this walker does NOT own - several connections on one
		 * node each walk their own buckets (a slot range scans every bucket) */
		pc_tv_get_int(v, params, "end", &endb);
		if (endb < -1 || endb > 0xFFFFFFFFLL)
			ERR("bad end");
		pc_tv_get_int(v, params, "slot_lo", &slo);
		pc_tv_get_int(v, params, "slot_hi", &shi);
		if (slo < 0 || shi >= PC_SLOTS || slo > shi)
			ERR("bad slot range");
		memset(&dk, 0, sizeof dk);
		dk.slo = (unsigned int)slo;
		dk.shi = (unsigned int)shi;
		dk.now = get_ticks();
		dk.cap = PC_MAX_REQ;
		dk.buf = malloc(dk.cap);
		if (!dk.buf)
			ERR("out of memory");
		/* one cursor space: the overflow leg (PCACHE_CURSOR_OVF) comes FIRST, at cursor 0,
		 * so the walker whose range starts at bucket 0 carries it */
		{
			unsigned int nb = pcache_ht_nbuckets(ht);
			unsigned int take = (unsigned int)count;
			int bounded = endb >= 0 && (unsigned long long)endb < (unsigned long long)nb;

			cursor = (unsigned int)cur;
			if (nb == 0) {
				free(dk.buf);
				ERR("empty table");
			}
			if (bounded && !(cursor & PCACHE_CURSOR_OVF) &&
			        cursor >= (unsigned int)endb) {
				free(dk.buf);
				ERR("cursor at or past end");
			}
			if (bounded && !(cursor & PCACHE_CURSOR_OVF) &&
			        take > (unsigned int)endb - cursor)
				take = (unsigned int)endb - cursor;
			/* the walker at bucket 0 first takes what only a draining resize's old table
			 * holds; a key the live table has by then is left to the live walk */
			old = cur == 0 ? pc_store_draining(ht) : NULL;
			if (old) {
				unsigned int oc = 0;
				size_t ro, wo = 0;

				do {
					rc = pcache_ht_scan_ex(old, &oc, 4096,
						PCACHE_SCAN_NOVAL, dump_key_cb, &dk);
				} while (rc == 0 && oc && !dk.full);
				if (rc < 0 || dk.full) {
					free(dk.buf);
					ERR("a draining resize holds too much for one "
						"chunk: retry the collection in a moment");
				}
				for (ro = 0; ro < dk.len; ) {
					unsigned long long hv;
					uint32_t kl;
					str rk;

					memcpy(&kl, dk.buf + ro, 4);
					rk.s = dk.buf + ro + 4;
					rk.len = (int)kl;
					if (pcache_ht_getver_here(ht, &rk, &hv) != 0) {
						memmove(dk.buf + wo, dk.buf + ro, 4 + kl);
						wo += 4 + kl;
					}
					ro += 4 + kl;
				}
				dk.len = dk.nold = wo;
			}
			rc = pcache_ht_scan_ex(ht, &cursor, take, PCACHE_SCAN_NOVAL,
				dump_key_cb, &dk);
			if (rc < 0 || dk.full) {
				free(dk.buf);
				if (old)
					ERR("a draining resize holds too much for one "
						"chunk: retry the collection in a moment");
				ERR("count too large for this table: halve it");
			}
			if (bounded && (cursor == 0 ||
			        (!(cursor & PCACHE_CURSOR_OVF) &&
			         cursor >= (unsigned int)endb)))
				cursor = 0;            /* a bounded range: done at its end */
		}
		/* the reply may grow: a chunk is bounded by buckets, not bytes,
		 * and the dispatcher frees a heap buffer a verb swapped in */
		if (out->n == 0 && !out->owned)
			(void)pc_tw_to_heap(out, JW_REPLY_INIT);
		mark = pc_tw_mark(out);
		pc_tw_map(out);
		pc_tw_key(out, "records");
		pc_tw_arr(out);
		for (off = 0; off < dk.len && !out->over && !big; ) {
			str rk, rv;
			unsigned int rexp = 0;
			unsigned long long ver = 0;
			unsigned char fl = 0;
			uint32_t kl;
			int frc;

			memcpy(&kl, dk.buf + off, 4);
			rk.s = dk.buf + off + 4;
			rk.len = (int)kl;
			off += 4 + kl;
			/* through the live table: it reads the drained one's copy too, the newer */
			frc = pcache_ht_fetch_full(ht, &rk, &rv, &rexp, &fl, &ver);
			/* the closing drain unhooks the old table before it moves its records */
			if (frc == -2 && off - 4 - kl < dk.nold)
				frc = pcache_ht_fetch_full(old, &rk, &rv, &rexp, &fl, &ver);
			if (frc == -2)
				continue;              /* gone since the scan */
			if (frc != 0) {
				/* a record that could not be read is never left out silently */
				free(dk.buf);
				pc_tw_rollback(out, mark);
				ERR("out of memory reading a record: retry the chunk");
			}
			if (rexp && rexp <= dk.now) {
				free(rv.s);
				continue;
			}
			n++;
			pc_tw_map(out);
			pc_tw_key(out, "k");
			pc_tw_bulk(out, rk.s, (size_t)rk.len);
			pc_tw_key(out, "v");
			pc_tw_bulk(out, rv.s, (size_t)rv.len);
			pc_tw_key(out, "ttl");
			pc_tw_i64(out, rel_ttl(rexp, dk.now));
			pc_tw_key(out, "ver");
			pc_tw_i64(out, (long long)ver);
			if (fl & PCACHE_F_JSON) {
				pc_tw_key(out, "t");
				pc_tw_str(out, "json");
			} else if (fl & PCACHE_F_RL) {
				pc_tw_key(out, "t");
				pc_tw_str(out, "rl");
			} else if (fl & PCACHE_F_HASH) {
				pc_tw_key(out, "t");
				pc_tw_str(out, "hash");
			} else if (fl & PCACHE_F_LOCK) {
				pc_tw_key(out, "t");
				pc_tw_str(out, "lock");
			}
			pc_tw_end(out);
			free(rv.s);
			/* the door queues at most PC_MAX_OUTQ, header and trailer included */
			big = out->n > PC_MAX_OUTQ - 65536;
		}
		free(dk.buf);
		if (out->over || big) {
			/* roll the partial reply back to its last whole part -
			 * counts included - before the error frame goes */
			pc_tw_rollback(out, mark);
			ERR("chunk exceeds the reply: halve count");
		}
		pc_tw_end(out);
		pc_tw_key(out, "cursor");
		pc_tw_i64(out, cursor);
		pc_tw_key(out, "more");
		pc_tw_bool(out, (cursor));
		pc_tw_key(out, "n");
		pc_tw_i64(out, n);
		/* the table this chunk walked: hand it back as `table` */
		pc_tw_key(out, "table");
		pc_tw_i64(out, (long long)tpub);
		pc_tw_key(out, "buckets");
		pc_tw_i64(out, (long long)pcache_ht_nbuckets(ht));
		pc_tw_end(out);
		return 0;
	}
	/* ---- restore {col, policy?, records: [{k, v, exp?, ver, t?}]}: perfload's batch - each
	 * record keeps ITS version and expiry and goes through the write path */
	if (m_is(method, mlen, "restore")) {
		const char *em = "missing col";
		/* privileged by blast radius (policy:overwrite rolls a fleet back), but not
		 * gated on allow_create: that is about originating DDL */
		if (!privileged || !*privileged)
			ERR(pc_enable_configured() ? PC_NOPRIV_MSG
				: PC_NOENABLE_MSG);
		int trec, tpol, policy = 0;      /* 0 newer, 1 skip, 2 overwrite */
		unsigned int i, nrec;
		int r;
		long long stored = 0, older = 0, existing = 0, expired = 0, refused = 0, bad = 0;
		unsigned long long now_ms;
		unsigned int now_t = get_ticks();
		struct timespec tw;

		ht = get_col(v, params, &em);
		if (!ht)
			ERR(em);
		if (writes_denied())
			ERR(PC_NOTREADY_MSG);
		/* a restore writes every record it carries */
		if (op_refused(ht))
			ERR(wr_refused_msg());
		tpol = pc_tv_get(v, params, "policy");
		if (tpol >= 0) {
			if (pc_tv_streq(v, tpol, "newer"))
				policy = 0;
			else if (pc_tv_streq(v, tpol, "skip"))
				policy = 1;
			else if (pc_tv_streq(v, tpol, "overwrite"))
				policy = 2;
			else
				ERR("policy: newer, skip or overwrite");
		}
		trec = pc_tv_get(v, params, "records");
		if (trec < 0 || v->n[trec].type != 'a')
			ERR("missing records");
		nrec = v->n[trec].len;
		clock_gettime(CLOCK_REALTIME, &tw);
		now_ms = (unsigned long long)tw.tv_sec * 1000ULL + (unsigned long long)tw.tv_nsec / 1000000ULL;
		/* the reply opens with the misrouted list: [index, node] pairs
		 * the loader re-sends to the node named; the counts follow */
		pc_tw_map(out);
		pc_tw_key(out, "misrouted");
		pc_tw_arr(out);
		for (i = 0, r = trec + 1; i < nrec; i++, r = v->n[r].next) {
			int tt, rc2;
			const char *kp, *vp;
			size_t kl, vl;
			unsigned char rtype;
			str rk, rv;
			long long expms = 0, ver = 0;
			unsigned int exp;
			unsigned long long ver_used, held_ver = 0;

			if (r < 0 || v->n[r].type != 'm') {
				bad++;
				continue;
			}
			if (get_bytes(v, r, "k", &kp, &kl, KEY_MAX) != 0 ||
			        !kl ||
			        get_bytes(v, r, "v", &vp, &vl, PCACHE_CELL_MAX) != 0 ||
			        pc_tv_get_int(v, r, "ver", &ver) != 0) {
				bad++;
				continue;
			}
			pc_tv_get_int(v, r, "exp", &expms);
			tt = pc_tv_get(v, r, "t");
			rtype = tt < 0 ? 0 :
				pc_tv_streq(v, tt, "json") ? PCACHE_F_JSON :
				pc_tv_streq(v, tt, "rl") ? PCACHE_F_RL :
				pc_tv_streq(v, tt, "hash") ? PCACHE_F_HASH :
				pc_tv_streq(v, tt, "lock") ? PCACHE_F_LOCK : 0;
			/* a hash record is stored as the hash commands will read it: a corrupt or
			 * over-ceiling one is refused here, not discovered by the first HGET */
			if (rtype == PCACHE_F_HASH &&
			        !pc_hr_valid((const unsigned char *)vp, vl, NULL)) {
				bad++;
				continue;
			}
			if (expms > 0 && (unsigned long long)expms <= now_ms) {
				expired++;
				continue;
			}
			/* past what the tick expiry holds: refused, as a ttl past PC_TTL_MAX is */
			if (expms > 0 && ((unsigned long long)expms - now_ms + 999ULL) / 1000ULL >
			        (unsigned long long)PC_TTL_MAX) {
				bad++;
				continue;
			}
			exp = expms > 0 ? now_t + (unsigned int)(((unsigned long long)expms - now_ms + 999ULL) / 1000ULL) : 0;
			rk.s = (char *)kp; rk.len = (int)kl;
			rv.s = (char *)vp; rv.len = (int)vl;
			/* a key another node owns (shard) or is known to hold
			 * (proxy): refused and NAMED, never forwarded */
			if (pc_cluster_enabled()) {
				const char *cn = col_name_of(ht);
				int node = 0;

				if (pc_store_shard_enabled(ht))
					node = pc_shard_owner(cn, strlen(cn), rk.s, (size_t)rk.len);
				else if (pc_store_proxy_enabled(ht) &&
				         pcache_ht_getver(ht, &rk, &held_ver) != 0)
					node = pc_loc_get(cn, strlen(cn), rk.s, (size_t)rk.len);
				if (node) {
					pc_tw_arr(out);
					pc_tw_i64(out, (long long)i);
					pc_tw_i64(out, node);
					pc_tw_end(out);
					refused++;
					continue;
				}
			}
			/* getver, not probe: the probe misreports a record in the
			 * overflow leg as absent */
			if (policy == 1 && pcache_ht_getver(ht, &rk, &held_ver) == 0) {
				existing++;
				continue;
			}
			if (policy == 2) {
				rc2 = pcache_ht_store_ex(ht, &rk, &rv, exp, rtype);
				ver_used = pcache_last_ver;
			} else {
				rc2 = pcache_ht_store_ver(ht, &rk, &rv, exp, rtype, (unsigned long long)ver);
				ver_used = (unsigned long long)ver;
			}
			if (rc2 == PCACHE_E_OLDER) {
				older++;
				continue;
			}
			if (rc2 != 0) {
				refused++;                 /* full, or an oversized record */
				continue;
			}
			{
				const char *cn = col_name_of(ht);

				pc_wal_upsert_fl(cn, rk.s, rk.len, rv.s, rv.len, exp, ver_used,
					rtype);
				eager_push(ht, &rk, rv.s, (size_t)rv.len, exp, ver_used, rtype);
				if (pc_cluster_enabled())
					pc_neg_clear(cn, strlen(cn), rk.s, (size_t)rk.len);
				pc_store_note_set(ht, (size_t)rk.len, (size_t)rv.len);
			}
			stored++;
		}
		pc_tw_end(out);
		pc_tw_key(out, "stored");
		pc_tw_i64(out, stored);
		pc_tw_key(out, "older");
		pc_tw_i64(out, older);
		pc_tw_key(out, "existing");
		pc_tw_i64(out, existing);
		pc_tw_key(out, "expired");
		pc_tw_i64(out, expired);
		pc_tw_key(out, "refused");
		pc_tw_i64(out, refused);
		pc_tw_key(out, "bad");
		pc_tw_i64(out, bad);
		pc_tw_end(out);
		return 0;
	}
	/* ---- keys {col: <glob>|absent, match?, limit?}: grouped by collection, `limit` PER
	 * collection; each that hit it is named in truncated_collections */
	if (m_is(method, mlen, "keys")) {
		int tc = pc_tv_get(v, params, "col");
		const char *cg = "*";
		size_t cgl = 1;

		if (tc >= 0 && v->n[tc].type == 'b') {
			cg = (const char *)v->n[tc].p;
			cgl = v->n[tc].len;
		}
		if (tc < 0 || memchr(cg, '*', cgl) || memchr(cg, '?', cgl) ||
		    memchr(cg, '[', cgl)) {
			struct scan_ctx sc;
			char pat[256];
			long long limit = 100;
			int trunc[PC_MAX_COLLECTIONS];
			int i, matched = 0, ntrunc = 0;

			memset(&sc, 0, sizeof sc);
			sc.w = out;
			sc.patlen = -1;
			if (pc_tv_get(v, params, "match") >= 0) {
				sc.patlen = pc_tv_get_str(v, params, "match", pat,
					sizeof pat);
				if (sc.patlen < 0)
					ERR("bad match pattern");
			}
			sc.pat = sc.patlen >= 0 ? pat : NULL;
			sc.now = get_ticks();
			pc_tv_get_int(v, params, "limit", &limit);
			if (limit < 1 || limit > 100000)
				ERR("limit out of range");
			pc_tw_map(out);
			pc_tw_key(out, "collections");
			pc_tw_map(out);
			for (i = 0; i < pc_store_count() && !out->over; i++) {
				if (!pc_store_live(i))
					continue;
				const char *nm = pc_store_name(i);
				unsigned int cursor = 0;
				int rc2;

				if (!pc_glob(cg, (int)cgl, nm, (int)strlen(nm)))
					continue;
				matched++;
				pc_tw_keyn(out, nm, strlen(nm));
				pc_tw_arr(out);
				sc.emitted = 0;
				sc.stopped = 0;
				sc.limit = (int)limit;
				do {
					rc2 = pc_store_scan(pc_store_ht(i), &cursor,
						1024, PCACHE_SCAN_NOVAL, keys_cb, &sc);
				} while (rc2 == 0 && cursor && !out->over);
				pc_tw_end(out);
				if (sc.stopped && ntrunc < PC_MAX_COLLECTIONS)
					trunc[ntrunc++] = i;
			}
			pc_tw_end(out);
			pc_tw_key(out, "truncated");
			pc_tw_bool(out, ((ntrunc || out->over)));
			pc_tw_key(out, "truncated_collections");
			pc_tw_arr(out);
			for (i = 0; i < ntrunc; i++) {
				const char *tn = pc_store_name(trunc[i]);

				pc_tw_bulk(out, tn, strlen(tn));
			}
			pc_tw_end(out);
			pc_tw_key(out, "matched");
			pc_tw_i64(out, matched);
			pc_tw_end(out);
			return 0;
		}
	}
	ht = get_col(v, params, errmsg);
	if (!ht)
		return -1;
	ttl = 0;
	if (pc_tv_get_int(v, params, "ttl", &ttl) == 0 && ttl > PC_TTL_MAX)
		ERR(PC_TTL_MSG);
	/* an upstream-backed collection: the gate may park the frame, refuse it, or answer
	 * with Redis's reply */
regate:
	if (ht->shadow && conn) {
		struct up_ans ans;
		int g;

		memset(&ans, 0, sizeof ans);
		pc_tw_init(&ans.tree, NULL, 0);
		g = up_cmd_gate(ht, method, mlen, v, params, errmsg, &ans);
		if (g == UPG_TREE) {
			/* hcmd written through - the tree goes as the reply */
			if (pc_tw_done(&ans.tree) != 0 || !ans.tree.n) {
				pc_tw_free(&ans.tree);
				ERR("internal reply error");
			}
			pc_tw_raw(out, ans.tree.b, ans.tree.n);
			pc_tw_free(&ans.tree);
			return 0;
		}
		pc_tw_free(&ans.tree);
		if (g == PC_UPG_HELD)
			return 0;
		if (g == PC_UPG_ANSWERED)
			return -1;
		if (g == UPG_REPLY && (m_is(method, mlen, "add") ||
		    m_is(method, mlen, "sub"))) {
			pc_tw_map(out);                /* Redis's new value */
			pc_tw_key(out, "value");
			pc_tw_i64(out, ans.ival);
			pc_tw_end(out);
			return 0;
		}
		if (g == UPG_REPLY && m_is(method, mlen, "mset")) {
			pc_tw_map(out);                /* one MSET, applied */
			pc_tw_key(out, "stored");
			pc_tw_i64(out, ans.ival > 0 ? ans.stored : 0);
			pc_tw_key(out, "dropped");
			pc_tw_i64(out, ans.dropped);
			pc_tw_end(out);
			return 0;
		}
		if (g == UPG_REPLY) {
			/* written through - the verb's reply from Redis's */
			const char *rk = m_is(method, mlen, "del") ||
				m_is(method, mlen, "jdel") ? "deleted" :
				m_is(method, mlen, "expire") ? "updated" :
				m_is(method, mlen, "jset") ? "set" : "stored";

			pc_tw_map(out);
			pc_tw_key(out, rk);
			pc_tw_bool(out, ans.ival > 0);
			pc_tw_end(out);
			return 0;
		}
	}

	if (m_is(method, mlen, "get")) {
		NEEDKEY();
		{
			char *gb = get_buf();
			unsigned int gl = 0;

			if (!gb)
				ERR("get failed");
			if (ht->shadow && conn)
				pc_upstream_test_pause();
			rc = op_get_buf(ht, &k, gb, VAL_MAX, &gl, &exp,
				park_req);
			if (rc == PC_OP_OK) {
				write_hit(out, gb, (size_t)gl, exp);
				*outcome = PC_OUT_HIT;
				return 0;
			}
		}
		if (rc == PC_OP_ERR_TYPE)
			ERR(pc_wrongtype_msg);
		if (rc != PC_OP_ERR_GET && ht->shadow && conn &&
		    !(park_req && *park_req) && up_get_lost(ht, &k, &lost_tries))
			goto regate;
		if (rc == PC_OP_ERR_GET) {
			ERR("get failed");
		} else {
			/* a miss, and the fallback if the proto layer cannot park: it must be
			 * THIS verb's shape */
			pc_tw_map(out);
			pc_tw_key(out, "found");
			pc_tw_bool(out, 0);
			pc_tw_end(out);
			*outcome = PC_OUT_MISS;
		}
		return 0;
	}

	/* ---- exists {col,key} : {exists, ver} ; ttl {col,key} : -2 absent,
	 * -1 no expiry, else seconds - a key elsewhere asked of its node */
	if (m_is(method, mlen, "exists") || m_is(method, mlen, "ttl")) {
		NEEDKEY();
		pc_pres_cmd(ht, &k, method[0] == 'e' ? PC_PRES_EXISTS : PC_PRES_TTL,
			out, park_req);
		return 0;
	}

	if (m_is(method, mlen, "del")) {
		NEEDKEY();
		rc = op_del(ht, &k, park_req);
		if (op_fail_text(rc))
			ERR(op_fail_text(rc));
		pc_tw_map(out);
		pc_tw_key(out, "deleted");
		pc_tw_bool(out, rc == PC_OP_OK);   /* parked falls back to false */
		pc_tw_end(out);
		return 0;
	}

	/* ---- expire {col,key,ttl} : re-arm without rewriting ----------- */
	if (m_is(method, mlen, "expire")) {
		NEEDKEY();
		if (pc_tv_get_int(v, params, "ttl", &ttl) != 0)
			ERR("missing ttl");
		rc = op_expire(ht, &k, ttl, park_req);
		if (op_fail_text(rc))
			ERR(op_fail_text(rc));
		if (rc == PC_OP_ERR_FULL)
			ERR("cache full");
		pc_tw_map(out);
		pc_tw_key(out, "updated");
		pc_tw_bool(out, rc == PC_OP_OK);   /* parked falls back to false */
		pc_tw_end(out);
		return 0;
	}

	/* ---- add/sub {col,key,by?,ttl?} -> {value:n} ------------------- */
	if (m_is(method, mlen, "add") || m_is(method, mlen, "sub")) {
		long long nv = 0;

		NEEDKEY();
		if (pc_tv_get_int(v, params, "by", &by) != 0)
			by = 1;
		ttl = 0;
		pc_tv_get_int(v, params, "ttl", &ttl);
		if (method[0] == 's' && by == LLONG_MIN)
			ERR("sub: by out of range");
		if (method[0] == 's')
			by = -by;
		rc = op_addsub(ht, &k, by, ttl, &nv, park_req, 0);
		if (rc == PC_OP_PARKED) {
			/* the park fallback is a RESULT, not a failure */
			pc_tw_map(out);
			pc_tw_key(out, "error");
			pc_tw_str(out, "cluster busy");
			pc_tw_end(out);
			return 0;
		}
		if (rc == PC_OP_ERR_BUSY)
			ERR("parked-request table full - retry");
		if (rc == PC_OP_ERR_FWD)
			ERR("forward failed");
		if (rc == PC_OP_ERR_TYPE)
			ERR(pc_wrongtype_msg);
		if (rc == PC_OP_ERR_NOTINT)
			ERR("value is not an integer");
		if (rc == PC_OP_ERR_OVF)
			ERR(PC_OVF_MSG);
		if (rc == PC_OP_ERR_WRFAIL)    /* refused: nv was never written */
			ERR(wr_refused_msg());
		pc_tw_map(out);
		pc_tw_key(out, "value");
		pc_tw_i64(out, nv);
		pc_tw_end(out);
		return 0;
	}

	/* ---- setifeq / setifne {col,key,value,cmp,ttl?}, delifeq / delifne {col,key,cmp}: Redis
	 * 8.4's SET/DELEX IFEQ/IFNE - methods, as an older daemon ignores an unknown param */
	if (m_is(method, mlen, "setifeq") || m_is(method, mlen, "setifne") ||
	        m_is(method, mlen, "delifeq") || m_is(method, mlen, "delifne")) {
		int kind = m_is(method, mlen, "setifeq") ? PC_CMP_SET_IFEQ :
			m_is(method, mlen, "setifne") ? PC_CMP_SET_IFNE :
			m_is(method, mlen, "delifeq") ? PC_CMP_DEL_IFEQ :
			PC_CMP_DEL_IFNE;
		int isset = kind == PC_CMP_SET_IFEQ || kind == PC_CMP_SET_IFNE;
		const char *cp, *vp = NULL;
		size_t cl, vl = 0;

		NEEDKEY();
		if (get_bytes(v, params, "cmp", &cp, &cl, (size_t)-1) != 0)
			ERR("missing cmp");
		ttl = 0;
		if (isset) {
			if (get_bytes(v, params, "value", &vp, &vl, (size_t)-1) != 0)
				ERR("missing or oversized value");
			pc_tv_get_int(v, params, "ttl", &ttl);
		}
		v_.s = (char *)vp;
		v_.len = (int)vl;
		rc = op_cmp(ht, &k, cp, cl, isset ? &v_ : NULL, ttl, kind,
			park_req);
		if (rc == PC_OP_OK || rc == PC_OP_ABSENT || rc == PC_OP_PARKED) {
			pc_tw_map(out);
			pc_tw_key(out, isset ? "stored" : "deleted");
			pc_tw_bool(out, rc == PC_OP_OK);   /* parked: the fallback */
			pc_tw_end(out);
		} else if (rc == PC_OP_ERR_TYPE)
			ERR(isset ? pc_wrongtype_msg : delex_type_msg);
		else if (rc == PC_OP_ERR_MODE)
			ERR(cmp_mode_msg);
		else if (rc == PC_OP_ERR_BUSY)
			ERR("parked-request table full - retry");
		else if (rc == PC_OP_ERR_WRFAIL)
			ERR(wr_refused_msg());
		else if (rc == PC_OP_ERR_FULL)
			ERR("cache full");
		else if (rc == PC_OP_ERR_2BIG)
			ERR("value too large");
		else
			ERR("forward failed");
		return 0;
	}

	/* ---- set / setnx / setxx {col,key,value,ttl?}: methods, not params - an older daemon
	 * would ignore an unknown param and store unconditionally */
	if (m_is(method, mlen, "set") || m_is(method, mlen, "setnx") ||
	        m_is(method, mlen, "setxx")) {
		int cond = m_is(method, mlen, "setnx") ? PC_SETCOND_NX :
			m_is(method, mlen, "setxx") ? PC_SETCOND_XX : 0;
		const char *vp;
		size_t vl;

		NEEDKEY();
		if (get_bytes(v, params, "value", &vp, &vl, (size_t)-1) != 0)
			ERR("missing or oversized value");
		ttl = 0;
		pc_tv_get_int(v, params, "ttl", &ttl);
		v_.s = (char *)vp; v_.len = (int)vl;
		if (cond) {
			rc = op_setcond(ht, &k, &v_, ttl, cond, park_req);
			if (rc == PC_OP_ABSENT) {
				pc_tw_map(out);
				pc_tw_key(out, "stored");
				pc_tw_bool(out, 0);
				pc_tw_end(out);
				return 0;
			}
			if (rc == PC_OP_ERR_MODE)
				ERR(setcond_mode_msg);
		} else
			rc = op_set(ht, &k, &v_, ttl, park_req, 0);
		if (rc == PC_OP_OK || rc == PC_OP_PARKED) {
			pc_tw_map(out);
			pc_tw_key(out, "stored");
			pc_tw_bool(out, rc == PC_OP_OK);   /* parked: the fallback */
			pc_tw_end(out);
		} else if (rc == PC_OP_ERR_BUSY)
			ERR("parked-request table full - retry");
		else if (rc == PC_OP_ERR_FWD)
			ERR("forward failed");
		else if (rc == PC_OP_ERR_WRFAIL)
			ERR(wr_refused_msg());
		else if (rc == PC_OP_ERR_FULL)
			ERR("cache full");
		else
			ERR("value too large");
		return 0;
	}

	/* ---- hcmd {col, key, cmd, args?: [..]}: any H command, e.g. {cmd: "HSET", args:
	 * ["f", "v"]}; the reply is its Redis reply as the hash core's tree */
	if (m_is(method, mlen, "hcmd")) {
		const char *argv[PC_HCMD_MAXARGS];
		size_t argl[PC_HCMD_MAXARGS];
		char cmd[16];
		int argc, ci, ta, lacking = 0, cl;
		struct pc_tw t;

		NEEDKEY();
		cl = pc_tv_get_str(v, params, "cmd", cmd, sizeof cmd - 1);
		if (cl < 0)
			ERR("missing cmd");
		ci = hcmd_find(cmd, (size_t)cl);
		if (ci < 0)
			ERR("cmd is not a hash command");
		argv[0] = hcmds[ci].name;
		argl[0] = strlen(hcmds[ci].name);
		argv[1] = k.s;
		argl[1] = (size_t)k.len;
		argc = 2;
		ta = pc_tv_get(v, params, "args");
		if (ta >= 0) {
			unsigned int ai;

			if (v->n[ta].type != 'a')
				ERR("args must be an array of strings");
			for (ai = 0; ai < v->n[ta].len; ai++) {
				int an = pc_tv_at(v, ta, ai);

				if (an < 0 || v->n[an].type != 'b' || argc >= PC_HCMD_MAXARGS)
					ERR("args must be an array of strings");
				argv[argc] = (const char *)v->n[an].p;
				argl[argc++] = v->n[an].len;
			}
		}
		if (!hcmd_arity_ok(ci, argc))
			ERR("wrong number of args for this cmd");
		pc_tw_init(&t, NULL, 0);
		rc = op_hcmd(ht, ci, argc, argv, argl, &t, park_req, &lacking);
		if (rc == PC_OP_OK) {
			/* the hash core's tree is a ptree item: it goes as the
			 * reply, bytes unchanged */
			if (pc_tw_done(&t) != 0 || !t.n) {
				pc_tw_free(&t);
				ERR("internal reply error");
			}
			pc_tw_raw(out, t.b, t.n);
			pc_tw_free(&t);
			return 0;
		}
		pc_tw_free(&t);
		if (rc == PC_OP_PARKED) {
			pc_tw_map(out);
			pc_tw_key(out, "error");
			pc_tw_str(out, "cluster busy");
			pc_tw_end(out);
			return 0;
		}
		if (rc == PC_OP_ERR_GATE)
			ERR(hc_gate_text(lacking));
		if (rc == PC_OP_ERR_MODE)
			ERR(hc_mode_msg);
		if (rc == PC_OP_ERR_2BIG)
			ERR("hash command too large: its arguments exceed 58000 bytes");
		if (rc == PC_OP_ERR_BUSY)
			ERR("parked-request table full - retry");
		if (rc == PC_OP_ERR_WRFAIL)
			ERR(wr_refused_msg());
		ERR("hash command failed");
	}
	/* rlhit {col,key,window_ms,limit?} -> {count: N, allowed: b} */
	if (m_is(method, mlen, "rlhit")) {
		long long win = 0, lim = 0, cnt = 0;
		int al = 0, lacking = 0;

		NEEDKEY();
		if (pc_tv_get_int(v, params, "window_ms", &win) != 0 ||
		        win < 1 || win > 86400000LL)
			ERR("window_ms: 1..86400000");
		pc_tv_get_int(v, params, "limit", &lim);
		if (lim < 0 || lim >= PC_RL_MAX)
			ERR("limit: 0 (none) .. 5999");
		rc = op_rlhit(ht, &k, win, lim, &cnt, &al, park_req, &lacking);
		if (rc == PC_OP_OK) {
			pc_tw_map(out);
			pc_tw_key(out, "count");
			pc_tw_i64(out, cnt);
			pc_tw_key(out, "allowed");
			pc_tw_bool(out, al);
			pc_tw_end(out);
			return 0;
		}
		if (rc == PC_OP_PARKED) {
			pc_tw_map(out);
			pc_tw_key(out, "error");
			pc_tw_str(out, "cluster busy");
			pc_tw_end(out);
			return 0;
		}
		if (rc == PC_OP_ERR_GATE)
			ERR(rl_gate_text(lacking));
		if (rc == PC_OP_ERR_MODE)
			ERR(rl_mode_msg);
		if (rc == PC_OP_ERR_TYPE)
			ERR(pc_wrongtype_msg);
		if (rc == PC_OP_ERR_BUSY)
			ERR("parked-request table full - retry");
		if (rc == PC_OP_ERR_WRFAIL)
			ERR(wr_refused_msg());
		ERR("rate-limit hit failed");
	}
	/* ---- jget/jset/jdel/jincr/jarrappend: documents are JSON text spliced under the key's
	 * mutex stripe (pc_json_rmw); `val` and jget's `value` are JSON text, strings quoted */
	if (m_is(method, mlen, "jget") || m_is(method, mlen, "jset") ||
	        m_is(method, mlen, "jdel") ||
	        m_is(method, mlen, "jincr") ||
	        m_is(method, mlen, "jarrappend")) {
		char path[JP_NAME_PARAM];
		const char *fmsg = NULL, *sval = NULL;
		char *frag = NULL;
		size_t svlen = 0;
		long long by = 1, ttl2 = 0, nv = 0;
		int plen, rc2, fraglen = 0, cnt = 0, have_ttl, nx = 0, xx = 0;
		int mk = 0, op;

		if (m_is(method, mlen, "jget"))
			op = PC_JOP_GET;
		else if (m_is(method, mlen, "jset"))
			op = PC_JOP_SET;
		else if (m_is(method, mlen, "jdel"))
			op = PC_JOP_DEL;
		else if (m_is(method, mlen, "jincr"))
			op = PC_JOP_INCR;
		else
			op = PC_JOP_APPEND;

		NEEDKEY();
		plen = pc_tv_get_str(v, params, "path", path, sizeof path);
		if (plen < 0) {
			if (pc_tv_get(v, params, "path") >= 0)
				ERR("bad path");
			path[0] = '$';
			plen = 1;              /* default: the root */
		}
		if (op == PC_JOP_SET || op == PC_JOP_APPEND) {
			/* the path layer validates the document's JSON text */
			if (get_bytes(v, params, "val", &sval, &svlen,
			        (size_t)-1) != 0)
				ERR("missing val");
		}
		if (op == PC_JOP_INCR)
			pc_tv_get_int(v, params, "by", &by);
		have_ttl = pc_tv_get_int(v, params, "ttl", &ttl2) == 0;
		nx = pc_tv_get_bool(v, params, "nx");
		xx = pc_tv_get_bool(v, params, "xx");
		mk = pc_tv_get_bool(v, params, "mkpath");

		/* jdel at the ROOT removes the key, as RESP JSON.DEL key does (pc_jp_del cannot
		 * delete the root); del's own call, so it forwards and parks as del does */
		if (op == PC_JOP_DEL && plen == 1 && path[0] == '$') {
			unsigned char fl = 0;

			/* a string is refused (Redis 8's JSON.DEL wrong-type error); only a record
			 * held HERE can be checked - a shard non-owner forwards the delete */
			if (pc_store_types_strict(ht) &&
			        pcache_ht_getflags(ht, &k, &fl) == 0 &&
			        !(fl & PCACHE_F_JSON))
				ERR(pc_json_wrongtype_msg);
			rc = op_del(ht, &k, park_req);
			if (op_fail_text(rc))
				ERR(op_fail_text(rc));
			pc_tw_map(out);
			pc_tw_key(out, "deleted");
			pc_tw_bool(out, rc == PC_OP_OK);
			pc_tw_end(out);
			return 0;
		}

		/* a read-through key's owner, or a spread holder, is
		 * pulled from as a hash read is; the path is taken here */
		if (op == PC_JOP_GET && pc_jget_park(ht, k.s, (size_t)k.len, path,
		        (size_t)plen, 0, park_req)) {
			pc_tw_map(out);                /* the park's fallback */
			pc_tw_key(out, "found");
			pc_tw_bool(out, 0);
			pc_tw_end(out);
			*outcome = PC_OUT_MISS;
			return 0;
		}

		/* a proxy non-holder or shard non-owner forwards the whole op; a shard owner is
		 * deterministic, so it needs no locator and no placement */
		if ((pc_store_proxy_enabled(ht) &&
		        pcache_ht_probe(ht, &k, NULL, NULL, NULL) != 0) ||
		        pc_store_shard_enabled(ht)) {
		    if (pc_cluster_enabled()) {
			const char *cn = col_name_of(ht);
			int shard = pc_store_shard_enabled(ht);
			int target;
			unsigned int req;

			if (shard) {
				target = pc_shard_owner(cn, strlen(cn), k.s,
					(size_t)k.len);
				if (!target)
					goto jlocal;   /* self-owned */
			} else {
				target = pc_loc_get(cn, strlen(cn), k.s,
					(size_t)k.len);
				if (!target)
					target = pc_place();
			}
			if (target) {
				/* remember the holder-to-be: later ops on this
				 * key forward sticky instead of re-guessing placement */
				pc_loc_set(cn, strlen(cn), k.s,
					(size_t)k.len, target);
				req = pc_fwd_json_begin(target, op, cn,
					strlen(cn), k.s, (size_t)k.len,
					path, (size_t)plen, sval, svlen, by,
					have_ttl, ttl2, nx, xx, mk);
				if (req) {
					/* park-failure fallback per op */
					switch (op) {
					case PC_JOP_SET:
						pc_tw_map(out);
						pc_tw_key(out, "set");
						pc_tw_bool(out, 0);
						pc_tw_end(out);
						break;
					case PC_JOP_DEL:
						pc_tw_map(out);
						pc_tw_key(out, "deleted");
						pc_tw_bool(out, 0);
						pc_tw_end(out);
						break;
					case PC_JOP_GET:
						pc_tw_map(out);
						pc_tw_key(out, "found");
						pc_tw_bool(out, 0);
						pc_tw_end(out);
						*outcome = PC_OUT_MISS;
						break;
					default:
						pc_tw_map(out);
						pc_tw_key(out, "error");
						pc_tw_str(out, "cluster busy");
						pc_tw_end(out);
					}
					*park_req = req;
					return 0;
				}
			}
			if (op == PC_JOP_GET) {
				pc_tw_map(out);
				pc_tw_key(out, "found");
				pc_tw_bool(out, 0);
				pc_tw_end(out);
				*outcome = PC_OUT_MISS;
				return 0;
			}
			if (op == PC_JOP_DEL) {
				pc_tw_map(out);
				pc_tw_key(out, "deleted");
				pc_tw_bool(out, 0);
				pc_tw_end(out);
				return 0;
			}
			ERR("no holder reachable");
		    }
		}

jlocal:
		rc2 = pc_json_rmw(ht, k.s, k.len, op, path, plen, sval,
			(int)svlen, by, have_ttl, ttl2, nx, xx, mk,
			&frag, &fraglen, &nv, &cnt, &fmsg);
		if (rc2 < 0)
			ERR(fmsg);
		switch (op) {
		case PC_JOP_GET:
			pc_tw_map(out);
			pc_tw_key(out, "found");
			if (rc2 == 1) {
				pc_tw_bool(out, 0);
				*outcome = PC_OUT_MISS;
			} else {
				pc_tw_bool(out, 1);
				pc_tw_key(out, "value");
				pc_tw_bulk(out, frag, (size_t)fraglen);
				*outcome = PC_OUT_HIT;
			}
			pc_tw_end(out);                /* frag is borrowed */
			break;
		case PC_JOP_SET:
			pc_tw_map(out);
			pc_tw_key(out, "set");
			pc_tw_bool(out, 1);
			pc_tw_end(out);
			break;
		case PC_JOP_DEL:
			pc_tw_map(out);
			pc_tw_key(out, "deleted");
			pc_tw_bool(out, rc2 != 1);
			pc_tw_end(out);
			break;
		case PC_JOP_INCR:
			pc_tw_map(out);
			pc_tw_key(out, "value");
			pc_tw_i64(out, nv);
			pc_tw_end(out);
			break;
		default:                       /* APPEND */
			pc_tw_map(out);
			pc_tw_key(out, "count");
			pc_tw_i64(out, cnt);
			pc_tw_end(out);
		}
		return 0;
	}

	/* ---- scan {col,cursor?,match?,count?,values?} / keys {col,match?,limit?} */
	if (m_is(method, mlen, "scan") || m_is(method, mlen, "keys")) {
		struct scan_ctx sc;
		char pat[256];
		long long cur = 0, count = 0, limit = 10000;
		unsigned int cursor;
		int is_keys = m_is(method, mlen, "keys");

		memset(&sc, 0, sizeof sc);
		sc.w = out;
		sc.patlen = -1;
		if (pc_tv_get(v, params, "match") >= 0) {
			sc.patlen = pc_tv_get_str(v, params, "match", pat,
				sizeof pat);
			if (sc.patlen < 0)
				ERR("bad match pattern");
		}
		sc.pat = sc.patlen >= 0 ? pat : NULL;
		sc.now = get_ticks();

		if (is_keys) {
			pc_tv_get_int(v, params, "limit", &limit);
			if (limit < 1 || limit > 100000)
				ERR("limit out of range");
			sc.limit = (int)limit;
			/* name the collection, so a key pastes back into get, and flag ONE node's
			 * share of a placement-spread collection */
			{
				const char *cn = col_name_of(ht);

				pc_tw_map(out);
				pc_tw_key(out, "collection");
				pc_tw_bulk(out, cn, strlen(cn));
				pc_tw_key(out, "complete");
				/* a member that is down still holds its share */
				pc_tw_bool(out, !(pc_cluster_enabled() &&
					pc_cluster_peers_known() > 0 &&
					!pc_store_eager_enabled(ht)));
				pc_tw_key(out, "scope");
				pc_tw_str(out, "node");
				pc_tw_key(out, "keys");
				pc_tw_arr(out);
			}
			cursor = 0;
			do {
				rc = pc_store_scan(ht, &cursor, 1024,
					PCACHE_SCAN_NOVAL, keys_cb, &sc);
			} while (rc == 0 && cursor && !out->over);
			pc_tw_end(out);
			pc_tw_key(out, "truncated");
			pc_tw_bool(out, (sc.stopped));
			pc_tw_end(out);
			return 0;
		}

		pc_tv_get_int(v, params, "cursor", &cur);
		if (cur < 0 || cur > 0xFFFFFFFFLL)
			ERR("bad cursor");
		pc_tv_get_int(v, params, "count", &count);
		if (count < 0 || count > 16384)
			ERR("count out of range");
		sc.values = pc_tv_get_bool(v, params, "values");
		cursor = (unsigned int)cur;
		pc_tw_map(out);
		pc_tw_key(out, "items");
		pc_tw_arr(out);
		/* values requested = copy them out; otherwise keys-only, which
		 * skips the value memcpy AND its cold cachelines */
		pc_store_scan(ht, &cursor, (unsigned int)count,
			sc.values ? 0 : PCACHE_SCAN_NOVAL, scan_cb, &sc);
		pc_tw_end(out);
		pc_tw_key(out, "cursor");
		pc_tw_i64(out, cursor);
		pc_tw_key(out, "more");
		pc_tw_bool(out, (cursor));
		pc_tw_end(out);
		return 0;
	}

	if (m_is(method, mlen, "mget")) {
		int tk = pc_tv_get(v, params, "keys"), kn;
		unsigned int i;

		if (tk < 0 || v->n[tk].type != 'a')
			ERR("missing keys array");
		if (v->n[tk].len > MULTI_MAX)
			ERR("too many keys - mget takes at most 65536, split it");
		if (mget_fans(ht)) {
			/* a key on another node is looked up, never a silent miss; the keys as
			 * the loop below takes them: non-bytes skipped, a long one absent */
			const char **ks;
			size_t *kl;
			struct pc_mget *mg;
			const char *code, *why = "out of memory";
			unsigned int nk = 0;
			int frc = -1;

			ks = malloc((v->n[tk].len + 1) * sizeof *ks);
			kl = malloc((v->n[tk].len + 1) * sizeof *kl);
			if (ks && kl) {
				for (i = 0, kn = tk + 1; i < v->n[tk].len;
				        i++, kn = v->n[kn].next) {
					if (v->n[kn].type != 'b')
						continue;
					ks[nk] = (const char *)v->n[kn].p;
					kl[nk++] = v->n[kn].len;
				}
				frc = op_mget_fan(ht, ks, kl, nk, 0, &mg, &code, &why);
			}
			free(ks);
			free(kl);
			if (frc < 0)
				ERR(why);
			if (pc_mget_waiting(mg)) {
				pc_mget_park(mg);  /* the door attaches it */
				return 0;
			}
			pc_mget_tree(mg, out);
			pc_mget_free(mg);
			return 0;
		}
		pc_tw_map(out);
		pc_tw_key(out, "values");
		pc_tw_arr(out);
		for (i = 0, kn = tk + 1; i < v->n[tk].len && !out->over;
		        i++, kn = v->n[kn].next) {
			/* an element that is not bytes is skipped, not counted */
			if (v->n[kn].type != 'b')
				continue;
			if (v->n[kn].len > KEY_MAX) {
				pc_tw_map(out);
				pc_tw_key(out, "found");
				pc_tw_bool(out, 0);
				pc_tw_end(out);
				continue;
			}
			k.s = (char *)v->n[kn].p; k.len = (int)v->n[kn].len;
			HOT(ht, k.s, k.len);
			{
				unsigned char fl = 0;

				rc = pcache_ht_fetch_ex(ht, &k, &v_, &exp, &fl);
				/* as RESP MGET: a document answers as a
				 * miss under strict, not as an error */
				if (rc == 0 && (fl & PCACHE_F_TYPES) &&
				        pc_store_types_strict(ht)) {
					free(v_.s);
					rc = -2;
				}
			}
			if (rc == 0) {
				write_hit(out, v_.s, (size_t)v_.len, exp);
				free(v_.s);
			} else {
				pc_tw_map(out);
				pc_tw_key(out, "found");
				pc_tw_bool(out, 0);
				pc_tw_end(out);
			}
		}
		pc_tw_end(out);
		pc_tw_end(out);
		return 0;
	}

	if (m_is(method, mlen, "mset")) {
		int ti = pc_tv_get(v, params, "items");
		int stored = 0, dropped = 0, it;
		unsigned int i;

		if (ti < 0 || v->n[ti].type != 'a')
			ERR("missing items array");
		if (v->n[ti].len > MULTI_MAX)
			ERR("too many items - mset takes at most 65536, split it");
		if (pc_store_shard_enabled(ht))
			ERR("mset on a shard collection is not "
				"supported yet - use pipelined set");
		if (op_refused(ht))
			ERR(wr_refused_msg());
		for (i = 0, it = ti + 1; i < v->n[ti].len;
		        i++, it = v->n[it].next) {
			const char *kp, *vp;
			size_t kl, vl;

			if (v->n[it].type != 'm')
				continue;
			if (get_bytes(v, it, "key", &kp, &kl, KEY_MAX) != 0 || !kl ||
			        get_bytes(v, it, "value", &vp, &vl, VAL_MAX) != 0) {
				dropped++;
				continue;
			}
			ttl = 0;
			if (pc_tv_get_int(v, it, "ttl", &ttl) == 0 &&
			        ttl > PC_TTL_MAX) {
				dropped++;
				continue;
			}
			k.s = (char *)kp; k.len = (int)kl;
			v_.s = (char *)vp; v_.len = (int)vl;
			/* the same local write a set makes - WAL, event, eager push */
			if (set_local(ht, &k, &v_, ttl) == PC_OP_OK)
				stored++;
			else
				dropped++;
		}
		pc_tw_map(out);
		pc_tw_key(out, "stored");
		pc_tw_i64(out, stored);
		pc_tw_key(out, "dropped");
		pc_tw_i64(out, dropped);
		pc_tw_end(out);
		return 0;
	}

	/* a name the gate above admitted that no branch took: unreachable,
	 * and said the same way as an unknown method if it ever is */
	ERR(pc_unknown_method);
#undef NEEDKEY
}

/* ---- probe-resume replays (proto.c, PC_DONE_SET_RESUME): the key is absent fleet-wide,
 * so the deferred write runs the normal core with the probe off - it may still forward */

int pc_op_set_resume(const char *col, size_t collen, const char *key,
		size_t klen, const char *val, int vlen, long long ttl,
		unsigned int *park)
{
	pcache_htable_t *ht = pc_store_find(col, collen);
	str k, v;

	if (!ht)
		return PC_OP_ERR_GET;
	k.s = (char *)key;
	k.len = (int)klen;
	v.s = (char *)val;
	v.len = vlen;
	return op_set(ht, &k, &v, ttl, park, 1);
}

int pc_op_add_resume(const char *col, size_t collen, const char *key,
		size_t klen, long long by, long long ttl, long long *nv,
		unsigned int *park)
{
	pcache_htable_t *ht = pc_store_find(col, collen);
	str k;

	if (!ht)
		return PC_OP_ERR_GET;
	k.s = (char *)key;
	k.len = (int)klen;
	return op_addsub(ht, &k, by, ttl, nv, park, 1);
}

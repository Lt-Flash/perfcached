/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* opcore.c - the dialect-neutral data-verb cores every door answers through (get, mget, set,
 * set NX/XX, compare, delete, expire, add/sub) and their applies on the deciding node.  See
 * opcore.h. */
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

/* a probe that also takes an upstream PRESENT marker as the key (EXISTS / TTL / TYPE behind a
 * miss); rc and outputs as pcache_ht_probe's, for a value-less record */
int probe_or_present(pcache_htable_t *ht, const str *k,
		unsigned int *vln, unsigned int *exp, int *is_ctr,
		unsigned char *tflags)
{
	int rc = pcache_ht_probe(ht, k, vln, exp, is_ctr);

	if (rc != -2)
		return rc;
	if (pcache_ht_probe_present(ht, k, exp, tflags) != 0)
		return -2;
	if (vln)
		*vln = 0;
	if (is_ctr)
		*is_ctr = 0;
	return 0;
}
/* per-thread READ scratch, never freed (workers live as long as the daemon); VAL_MAX-sized, so
 * PCACHE_E_TOOSMALL cannot happen for a stored value */
static __thread char *get_scratch_v;

char *get_buf(void)
{
	if (!get_scratch_v)
		get_scratch_v = malloc(VAL_MAX);
	return get_scratch_v;
}

/* the hash edit scratch: an edit reads get_buf() and writes this (the largest record plus hashrec's
 * room).  Per thread, any thread running hash commands, never freed; HRANDFIELD borrows it too. */
static __thread unsigned char *hr_scratch_v;

unsigned char *hr_buf(void)
{
	if (!hr_scratch_v)
		hr_scratch_v = malloc(PC_HR_MAX + 64);
	return hr_scratch_v;
}

/* a hash entry is at least 7 bytes and pc_hr_valid caps every record hcmd_exec reads at
 * PC_HR_MAX, so HRANDFIELD's index array (one u32 per field) fits the scratch it borrows */
_Static_assert((PC_HR_MAX - PC_HR_HDR) / 7 * sizeof(unsigned int) <=
	PC_HR_MAX + 64, "HRANDFIELD's index array must fit the edit scratch");
/* and a forwarded hash command's encoding, capped at the forward ceiling
 * (op_hcmd), borrows it too */
_Static_assert(PC_MAX_FWD_VAL <= PC_HR_MAX + 64,
	"a forwarded hash command must fit the edit scratch");

/* a test's pause between a probe's run and the read of its result */
long long probe_gap_ms(void)
{
	static long long ms = -1;

	if (ms < 0) {
		const char *e = getenv("PERFCACHED_TEST_PROBE_GAP_MS");

		ms = e ? atoll(e) : 0;
		if (ms < 0)
			ms = 0;
	}
	return ms;
}

/* a delete or expire that did not happen: set's words for it, NULL otherwise */
const char *op_fail_text(int rc)
{
	if (rc == PC_OP_ERR_BUSY)
		return "parked-request table full - retry";
	if (rc == PC_OP_ERR_FWD)
		return "forward failed";
	if (rc == PC_OP_ERR_WRFAIL)
		return wr_refused_msg();
	return NULL;
}

/* relative seconds -> absolute ticks (0 stays 0 = never); the doors refuse past PC_TTL_MAX */
unsigned int ttl_to_abs(long long ttl)
{
	if (ttl <= 0)
		return 0;
	if (ttl > PC_TTL_MAX)
		ttl = PC_TTL_MAX;
	return get_ticks() + (unsigned int)ttl;
}

/* a relative ttl as a forward carries it (0 = none): never past PC_TTL_MAX, so never
 * PCACHE_EXP_PRESERVE - the doors refuse longer ones, this holds behind them */
static unsigned int fwd_ttl(long long ttl)
{
	return ttl <= 0 ? 0 : ttl > PC_TTL_MAX ? (unsigned int)PC_TTL_MAX : (unsigned int)ttl;
}

/* a bytes parameter read IN PLACE (its span in the request tree, no copy).  -1 = absent, not a
 * 'b', or over @cap */
int get_bytes(const struct pc_tv *v, int map, const char *key,
		const char **p, size_t *n, size_t cap)
{
	int k = pc_tv_get(v, map, key);

	if (k < 0 || v->n[k].type != 'b' || v->n[k].len > cap)
		return -1;
	*p = (const char *)v->n[k].p;
	*n = v->n[k].len;
	return 0;
}

int m_is(const char *method, size_t mlen, const char *name)
{
	return strlen(name) == mlen && !memcmp(method, name, mlen);
}

/* reverse lookup: the WAL logs by collection NAME */
const char *col_name_of(pcache_htable_t *ht)
{
	int i;

	/* a resize's old table names the collection its writes now land in */
	ht = pcache_ht_write_target(ht);
	for (i = 0; i < pc_store_count(); i++)
		if (pc_store_live(i) && pc_store_ht(i) == ht)
			return pc_store_name(i);
	return "?";
}

pcache_htable_t *get_col(const struct pc_tv *v, int params,
		const char **errmsg)
{
	int tc = pc_tv_get(v, params, "col");
	pcache_htable_t *ht;

	if (tc < 0 || v->n[tc].type != 'b') {
		*errmsg = "missing col";
		return NULL;
	}
	ht = pc_store_find((const char *)v->n[tc].p, v->n[tc].len);
	if (!ht)
		*errmsg = "no such collection";
	return ht;
}

/* ---- dialect-neutral data-verb cores: every codec answers through these, so the cluster
 * semantics cannot drift; a codec owns only the reply shape (its park-failure one too) */


const char pc_wrongtype_msg[] =
	"WRONGTYPE Operation against a key holding the wrong kind of value";
const char pc_json_wrongtype_msg[] = "Existing key has wrong Redis type";

/* only a full parked-request table (PC_CLFAIL_BUSY) is backpressure worth a client's retry; the
 * other reasons a pc_*_begin() returns 0 are "forward failed" */
int fwd_fail_code(void)
{
	return pc_cluster_last_fail() == PC_CLFAIL_BUSY
		? PC_OP_ERR_BUSY : PC_OP_ERR_FWD;
}

/* a fleet probe not begun because the parked-request table is full: refused for a retry, not
 * read as "no live peer", which places the key here or answers absent */
static int probe_busy(void)
{
	return pc_cluster_last_fail() == PC_CLFAIL_BUSY;
}

/* the last begin refused its target as one that may not be asked (S536) */
static int owner_unavailable(void)
{
	return pc_cluster_last_fail() == PC_CLFAIL_NOTREADY ||
		pc_cluster_last_fail() == PC_CLFAIL_UNAVAIL;
}

/* defined beside serving_denied(), where the two gates are explained */
int writes_denied(void);
/* each data-verb core is a hot-key sample point (store.c keeps 1 in pc_store_hot_rate()); a SET
 * or INCR resumed after a park (pc_op_*_resume) was counted when it came in */

int op_refused(pcache_htable_t *ht);
int op_refused_col(const char *cn, size_t cl);

/* The miss tail, shared by both get flavours: everything that happens
 * once the local table has said "absent". */
int op_get_miss(pcache_htable_t *ht, str *k, unsigned int *park)
{
	if (pc_store_shard_enabled(ht)) {
		/* ownership: unicast the owner; its miss is AUTHORITATIVE (no broadcast, no
		 * negative cache) except in the reshard grace, when one broadcast covers it */
		if (pc_cluster_enabled()) {
			const char *cn = col_name_of(ht);
			int owner = pc_shard_owner(cn, strlen(cn), k->s,
				(size_t)k->len);
			unsigned int req = 0;

			if (owner) {
				req = pc_pull_begin_at(cn, strlen(cn), k->s,
					(size_t)k->len, owner);
				/* an owner that may not be asked (not serving, or
				 * silent a moment ago): the read fails at once, S536 */
				if (!req && owner_unavailable())
					req = pc_unavail_begin(PC_DONE_PULL,
						pc_cluster_last_unavail());
			} else if (pc_shard_grace())
				req = pc_pull_begin(cn, strlen(cn), k->s,
					(size_t)k->len);
			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
		}
		return PC_OP_ABSENT;
	}
	/* EAGER: every node holds every record, so a READY node's miss is final, no pull
	 * (pc_cluster_eager_miss_final).  A value over PC_MAX_FWD_VAL misses until a sweep. */
	if (pc_store_eager_enabled(ht) && !pc_cluster_replicas() &&
	        pc_cluster_eager_miss_final())
		return PC_OP_ABSENT;
	/* a local miss asks the cluster - broadcast (store), locator unicast first (proxy) -
	 * unless the negative cache already heard "no" */
	/* spread: only K of P nodes hold it, so unicast the best-ranked live holder; with none
	 * live the broadcast below still runs (mid membership change the set may be stale) */
	{
		int kk = pc_cluster_replicas();

		if (kk && pc_cluster_enabled() && pc_store_pull_enabled(ht)) {
			const char *cn = col_name_of(ht);

			if (!pc_neg_hit(cn, strlen(cn), k->s, (size_t)k->len)) {
				unsigned slot = pc_key_slot(k->s, (size_t)k->len);
				int h = pc_spread_pick_peer(slot, kk);
				unsigned int req = 0;

				if (h)
					req = pc_pull_begin_at(cn, strlen(cn), k->s,
						(size_t)k->len, h);
				/* no holder may be asked, but one is live: it fails at once
				 * rather than a broadcast non-holders all answer no to */
				else if ((h = pc_spread_pick_unavail(slot, kk)) != 0)
					req = pc_unavail_begin(PC_DONE_PULL, h);
				if (req) {
					*park = req;
					return PC_OP_PARKED;
				}
			}
		}
	}
	if (pc_cluster_enabled() && pc_store_pull_enabled(ht)) {
		const char *cn = col_name_of(ht);

		if (!pc_neg_hit(cn, strlen(cn), k->s, (size_t)k->len)) {
			unsigned int req = 0;
			int holder = pc_store_proxy_enabled(ht) ?
				pc_loc_get(cn, strlen(cn), k->s, (size_t)k->len) : 0;

			if (!holder && pc_store_eager_enabled(ht))
				holder = pc_cluster_eager_doubt_one();

			if (holder)
				req = pc_pull_begin_at(cn, strlen(cn), k->s,
					(size_t)k->len, holder);
			/* S536: a remembered proxy holder that is not serving is no holder (forget it,
			 * ask the fleet); one silent a moment ago fails the read at once.  Eager's
			 * doubted peer is only a first guess: the fleet is asked */
			if (holder && !req && pc_store_proxy_enabled(ht)) {
				if (pc_cluster_last_fail() == PC_CLFAIL_NOTREADY)
					pc_loc_clear(cn, strlen(cn), k->s,
						(size_t)k->len);
				else if (pc_cluster_last_fail() == PC_CLFAIL_UNAVAIL)
					req = pc_unavail_begin(PC_DONE_PULL,
						pc_cluster_last_unavail());
			}
			if (!req)
				req = pc_pull_begin(cn, strlen(cn), k->s,
					(size_t)k->len);
			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
		}
	}
	return PC_OP_ABSENT;
}

/* as op_get, but the value lands in @buf (valid until this thread's next get), nothing is
 * allocated; @cap must be VAL_MAX so a stored value always fits */
int op_get_buf(pcache_htable_t *ht, str *k, char *buf, unsigned int cap,
		unsigned int *vlen, unsigned int *exp, unsigned int *park)
{
	unsigned int needed = 0;
	unsigned char fl = 0;
	int rc = pcache_ht_fetch_buf_fl(ht, k, buf, cap, vlen, &needed, exp,
		&fl);
	HOT(ht, k->s, k->len);

	if (rc == 0) {
		/* a document is not a string, nor is any typed record */
		if ((fl & PCACHE_F_TYPES) && pc_store_types_strict(ht)) {
			*vlen = 0;
			return PC_OP_ERR_TYPE;
		}
		return PC_OP_OK;
	}
	if (rc != -2)
		return PC_OP_ERR_GET;   /* TOOSMALL lands here too: cap is VAL_MAX */
	/* the core reports a past expiry on a miss: the event says expired vs never there */
	pc_ev_miss(ht, k, exp && *exp ? 1 : 0);
	return op_get_miss(ht, k, park);
}

/* may a local miss in @ht be looked up on another node - the test op_get_miss makes before it
 * asks anyone */
int mget_fans(pcache_htable_t *ht)
{
	if (!ht || !pc_cluster_enabled())
		return 0;
	if (pc_store_shard_enabled(ht))
		return 1;
	if (pc_store_eager_enabled(ht) && !pc_cluster_replicas() &&
	        pc_cluster_eager_miss_final())
		return 0;
	return pc_store_pull_enabled(ht);
}

/* an mget's @n keys; each not held here is looked up as op_get_miss would, all at once, one
 * deadline.  0: *@mp set (park it unless pc_mget_waiting() is 0); -1: *@code and *@why set */
int op_mget_fan(pcache_htable_t *ht, const char *const *keys,
		const size_t *klens, unsigned int n, int count, struct pc_mget **mp,
		const char **code, const char **why)
{
	const char *cn = col_name_of(ht);
	struct pc_mget *m = pc_mget_new(cn, strlen(cn), n);
	unsigned int i;

	*mp = NULL;
	*code = "ERR";
	if (!m) {
		*why = "out of memory";
		return -1;
	}
	if (count)
		pc_mget_set_count(m);
	for (i = 0; i < n; i++) {
		unsigned char fl = 0;
		unsigned int exp = 0, req = 0;
		str k, v;
		int rc;

		if (!keys[i] || klens[i] == 0 || klens[i] > KEY_MAX) {
			pc_mget_absent(m, i);
			continue;
		}
		k.s = (char *)keys[i];
		k.len = (int)klens[i];
		HOT(ht, k.s, k.len);           /* each key of the MGET */
		rc = count ? probe_or_present(ht, &k, NULL, NULL, NULL, NULL) :
			pcache_ht_fetch_ex(ht, &k, &v, &exp, &fl);
		if (rc == 0 && count) {
			pc_mget_hit(m, i, NULL, 0, 0);
			continue;
		}
		if (rc == 0) {
			/* under strict a document answers an mget as a miss - it is here, so
			 * nobody else is asked */
			if ((fl & PCACHE_F_TYPES) && pc_store_types_strict(ht)) {
				free(v.s);
				pc_mget_absent(m, i);
			} else {
				pc_mget_hit(m, i, v.s, v.len, exp);
				if (pc_mget_over(m)) {
					pc_mget_free(m);
					pc_mget_count_refused();
					*why = "reply too large - split the mget";
					return -1;
				}
			}
			continue;
		}
		if (rc != -2) {
			pc_mget_absent(m, i);
			continue;
		}
		pc_pull_cap_deadline(pc_mget_deadline(m));
		rc = op_get_miss(ht, &k, &req);
		pc_pull_cap_deadline(0);
		if (rc != PC_OP_PARKED) {
			pc_mget_absent(m, i);
			continue;
		}
		rc = pc_mget_wait(m, i, k.s, (size_t)k.len, req, why);
		if (rc < 0) {
			pc_pull_cancel(req);
			pc_mget_free(m);
			if (rc != PC_MGET_E_NOMEM)
				pc_mget_count_refused();
			if (rc == PC_MGET_E_BUSY)
				*code = "TRYAGAIN";
			return -1;
		}
	}
	*mp = m;
	return 0;
}

/* eager: a write goes to every live peer as it lands (fire-and-forget, the sweep repairs).  Only
 * records this node AUTHORED: a pushed-back copy would echo around the fleet. */
void eager_push(pcache_htable_t *ht, const str *k, const char *val,
		size_t vlen, unsigned int exp, unsigned long long ver,
		unsigned char type)
{
	const char *cn;

	if (!pc_cluster_enabled() || !pc_store_eager_enabled(ht))
		return;
	cn = col_name_of(ht);
	/* a spread non-holder must not keep a copy, but not before a holder has it: the
	 * holder's ACK of the push group drops it (M_MIGRATE_ACK), whatever this returns */
	(void)pc_repl_push(cn, strlen(cn), k->s, (size_t)k->len, val, vlen,
		exp, ver, (unsigned char)(type & PCACHE_F_TYPES));  /* every type */
}

/* a TTL re-arm (client's or forwarded) that ADOPTS a passive copy: it goes to the WAL whole and
 * travels as authored, bytes, expiry and version from one read.  1 = re-armed, 0 = absent,
 * -2 = the arena is full */
static int op_expire_local(pcache_htable_t *ht, const str *k,
		unsigned int exp)
{
	const char *cn = col_name_of(ht);
	str val;
	unsigned int e = 0;
	unsigned char fl = 0;
	unsigned long long ver = 0, tver;
	int was_passive = 0, rc;

	rc = pcache_ht_touch_adopt(ht, k, exp, &was_passive);
	if (rc != 1)
		return rc == -2 ? -2 : 0;
	/* the touch's OWN version, stamped under the bucket lock: a SET landing before the unlocked
	 * fetch below must not lend the touch its version, or replay refuses the SET as older */
	tver = pcache_last_ver;
	/* logged before the read: an EXPIRE 1 can lapse by the fetch, which then returns early */
	if (!was_passive)
		pc_wal_touch(cn, k->s, k->len, exp, tver);
	if (pcache_ht_fetch_full(ht, k, &val, &e, &fl, &ver) != 0)
		return 1;                      /* re-armed, then gone */
	if (was_passive)
		pc_wal_upsert_fl(cn, k->s, k->len, val.s, val.len, e, ver, fl);
	eager_push(ht, k, val.s, (size_t)val.len, e, ver, fl);
	/* the fetch hands back a copy the caller owns */
	free(val.s);
	return 1;
}

int pc_op_expire_apply(const char *col, size_t collen, const char *key,
		size_t klen, unsigned int exp)
{
	pcache_htable_t *ht = pc_store_find(col, collen);
	str k;

	if (!ht)
		return 0;
	k.s = (char *)key;
	k.len = (int)klen;
	return op_expire_local(ht, &k, exp);
}

/* a delete reaches the table a resize is filling too: a key the copier already carried
 * across would come back at the swap */
int store_remove(pcache_htable_t *ht, const str *k)
{
	pcache_htable_t *o, *f;
	int rc, rs;

	pc_store_test_del_pause(k);
	f = pc_store_del_order(ht, &o);

	rs = pcache_ht_remove(f, k);                    /* the copier's source first */
	rc = (o ? pcache_ht_remove(o, k) : 0) == 1 || rs == 1;
	if (rc == 1)
		pc_ev_remove(ht, k);
	return rc;
}

/* as store_remove, with the delete's version stamped under the live table's bucket lock, for
 * the tombstone that follows */
int store_remove_ver(pcache_htable_t *ht, const str *k,
		unsigned long long *ver)
{
	pcache_htable_t *o, *f;
	int rc, rs = 0;

	pc_store_test_del_pause(k);
	f = pc_store_del_order(ht, &o);

	if (f != ht)                                    /* the copier's source first */
		rs = pcache_ht_remove(f, k);
	rc = pcache_ht_remove_ver(ht, k, ver) == 1;
	if (f == ht && o)
		rs = pcache_ht_remove(o, k);
	rc = rc || rs == 1;
	if (rc == 1)
		pc_ev_remove(ht, k);
	return rc;
}

int op_del(pcache_htable_t *ht, str *k, unsigned int *park)
{
	const char *cn;
	unsigned long long dver = 0;
	int rc, dead;
	HOT(ht, k->s, k->len);

	if (op_refused(ht))
		return PC_OP_ERR_WRFAIL;

	if (pc_store_shard_enabled(ht) && pc_cluster_enabled()) {
		int owner;

		cn = col_name_of(ht);
		owner = pc_shard_owner(cn, strlen(cn), k->s, (size_t)k->len);
		if (owner) {
			unsigned int req = pc_fwd_begin(owner, 1, cn,
				strlen(cn), k->s, (size_t)k->len, NULL, 0, 0, 0);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			return fwd_fail_code();   /* the owner may hold it: not "absent" */
		}
		/* self-owned: the local remove is the whole story - one
		 * owner means no tombstone plane */
		rc = store_remove(ht, k);
		dead = rc == 1 && pcache_last_del_dead;
		if (rc == 1)
			pc_wal_del(cn, k->s, k->len);
		return rc == 1 && !dead ? PC_OP_OK : PC_OP_ABSENT;
	}
	if (pc_store_proxy_enabled(ht) && pc_cluster_enabled() &&
	        pcache_ht_probe(ht, k, NULL, NULL, NULL) != 0) {
		int target;

		cn = col_name_of(ht);
		target = pc_loc_get(cn, strlen(cn), k->s, (size_t)k->len);
		if (target) {
			unsigned int req = pc_fwd_begin(target, 1, cn,
				strlen(cn), k->s, (size_t)k->len, NULL, 0, 0, 0);

			if (req) {
				pc_loc_clear(cn, strlen(cn), k->s,
					(size_t)k->len);
				*park = req;
				return PC_OP_PARKED;
			}
		}
		/* unknown holder: ask the fleet - a tombstone under THIS node's clock can be older
		 * than the holder's record; a positive answer becomes the forward */
		{
			unsigned int req = pc_probe_fwd_begin(1, cn, strlen(cn),
				k->s, (size_t)k->len, NULL, 0, 0, 0);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			if (probe_busy())
				return PC_OP_ERR_BUSY;
		}
		return PC_OP_ABSENT;
	}
	/* key not HERE: a write acked elsewhere may still be batched toward it, so the holder
	 * deletes under its own clock; only an UNVERSIONED negative entry skips the probe */
	if (pc_cluster_enabled() && !pc_store_proxy_enabled(ht) &&
	        pcache_ht_probe(ht, k, NULL, NULL, NULL) != 0) {
		unsigned long long tv = 0;

		cn = col_name_of(ht);
		if (pc_cluster_replicas()) {
			unsigned kslot = pc_key_slot(k->s, (size_t)k->len);
			int h = pc_spread_pick_peer(kslot, pc_cluster_replicas());
			int tries;

			/* the best-ranked holder can be one the send fails to (cut off,
			 * not yet declared gone): try the next live holder before "absent" */
			for (tries = 0; h && tries < pc_cluster_replicas();
			        tries++) {
				unsigned int req = pc_fwd_begin(h, 1, cn,
					strlen(cn), k->s, (size_t)k->len, NULL, 0,
					0, 0);

				if (req) {
					*park = req;
					return PC_OP_PARKED;
				}
				h = pc_spread_pick_peer_except(kslot,
					pc_cluster_replicas(), h);
			}
			/* no holder may be asked but one is live (S536): the delete fails at
			 * once naming it - "absent" would leave its copy undeleted, unsaid */
			if (!tries && (h = pc_spread_pick_unavail(kslot,
			        pc_cluster_replicas())) != 0) {
				unsigned int req = pc_unavail_begin(PC_DONE_FWD_DEL, h);

				if (req) {
					*park = req;
					return PC_OP_PARKED;
				}
			}
			return tries ? fwd_fail_code() : PC_OP_ABSENT;
		}
		if (pc_store_pull_enabled(ht) &&
		        !(pc_neg_ver(cn, strlen(cn), k->s, (size_t)k->len, &tv)
		          && !tv)) {
			unsigned int req = pc_probe_fwd_begin(1, cn, strlen(cn),
				k->s, (size_t)k->len, NULL, 0, 0, 0);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			if (probe_busy())
				return PC_OP_ERR_BUSY;
		}
		return PC_OP_ABSENT;
	}
	rc = store_remove_ver(ht, k, &dver);
	dead = rc == 1 && pcache_last_del_dead;   /* past its deadline: removed, answered absent */
	if (rc == 1) {
		cn = col_name_of(ht);
		/* logged, and with a cluster numbered and sent */
		pc_delete_originate(cn, strlen(cn), k->s, (size_t)k->len,
			dver, 1);
	}
	return rc == 1 && !dead ? PC_OP_OK : PC_OP_ABSENT;
}

/* a re-arm takes the write's road: shard -> owner, proxy -> holder (locator, else probe; never
 * places), spread -> best live holder; store and eager have nobody to forward to */
int op_expire(pcache_htable_t *ht, str *k, long long ttl,
		unsigned int *park)
{
	unsigned int ttl_rel = fwd_ttl(ttl);
	const char *cn;
	int rc;
	HOT(ht, k->s, k->len);

	if (op_refused(ht))
		return PC_OP_ERR_WRFAIL;
	if (pc_store_shard_enabled(ht) && pc_cluster_enabled()) {
		int owner;

		cn = col_name_of(ht);
		owner = pc_shard_owner(cn, strlen(cn), k->s, (size_t)k->len);
		if (owner) {
			unsigned int req = pc_fwd_begin(owner, 3, cn,
				strlen(cn), k->s, (size_t)k->len, NULL, 0,
				ttl_rel, 0);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			return fwd_fail_code();
		}
		/* self-owned: fall through to the local re-arm */
	} else if (pc_store_proxy_enabled(ht) && pc_cluster_enabled() &&
	        pcache_ht_probe(ht, k, NULL, NULL, NULL) != 0) {
		int target;

		cn = col_name_of(ht);
		target = pc_loc_get(cn, strlen(cn), k->s, (size_t)k->len);
		if (target) {
			unsigned int req = pc_fwd_begin(target, 3, cn,
				strlen(cn), k->s, (size_t)k->len, NULL, 0,
				ttl_rel, 0);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
		} else if (!pc_neg_hit(cn, strlen(cn), k->s, (size_t)k->len)) {
			unsigned int req = pc_probe_fwd_begin(3, cn, strlen(cn),
				k->s, (size_t)k->len, NULL, 0, ttl_rel, 0);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			if (probe_busy())
				return PC_OP_ERR_BUSY;
		}
		return PC_OP_ABSENT;
	} else if (pc_cluster_replicas() && pc_cluster_enabled() &&
	        pcache_ht_probe(ht, k, NULL, NULL, NULL) != 0) {
		unsigned kslot = pc_key_slot(k->s, (size_t)k->len);
		int h = pc_spread_pick_peer(kslot, pc_cluster_replicas());

		cn = col_name_of(ht);
		if (h) {
			unsigned int req = pc_fwd_begin(h, 3, cn, strlen(cn),
				k->s, (size_t)k->len, NULL, 0, ttl_rel, 0);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
		} else if ((h = pc_spread_pick_unavail(kslot,
		        pc_cluster_replicas())) != 0) {
			/* as the delete: a holder known silent fails it at once (S536) */
			unsigned int req = pc_unavail_begin(PC_DONE_FWD_TOUCH, h);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
		}
		return PC_OP_ABSENT;
	}
	rc = op_expire_local(ht, k, ttl_to_abs(ttl));
	return rc == -2 ? PC_OP_ERR_FULL : rc ? PC_OP_OK : PC_OP_ABSENT;
}

/* add/sub (by pre-negated for sub): PC_OP_OK fills *nv */
int op_addsub(pcache_htable_t *ht, str *k, long long by, long long ttl,
		long long *nv, unsigned int *park, int probed)
{
	if (!probed)                         /* a resume was counted */
		HOT(ht, k->s, k->len);

	if (op_refused(ht))
		return PC_OP_ERR_WRFAIL;
	if (pc_store_shard_enabled(ht) && pc_cluster_enabled()) {
		const char *cn = col_name_of(ht);
		int owner = pc_shard_owner(cn, strlen(cn), k->s,
			(size_t)k->len);

		if (owner) {
			unsigned int req = pc_fwd_begin(owner, 2, cn,
				strlen(cn), k->s, (size_t)k->len, NULL, 0,
				ttl < 0 ? PCACHE_EXP_PRESERVE :
				fwd_ttl(ttl), by);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			return fwd_fail_code();
		}
		/* self-owned: the owner serializes - fall through local */
	}
	if (pc_store_proxy_enabled(ht) && pc_cluster_enabled() &&
	        pcache_ht_probe(ht, k, NULL, NULL, NULL) != 0) {
		const char *cn = col_name_of(ht);
		int target = pc_loc_get(cn, strlen(cn), k->s, (size_t)k->len);

		if (!target && !probed &&
		        !pc_neg_hit(cn, strlen(cn), k->s, (size_t)k->len)) {
			/* same probe gate as op_set: a counter re-write must
			 * find its holder, not re-place */
			unsigned int req = pc_probe_fwd_begin(2, cn,
				strlen(cn), k->s, (size_t)k->len, NULL, 0,
				ttl < 0 ? PCACHE_EXP_PRESERVE :
				fwd_ttl(ttl), by);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			if (probe_busy())
				return PC_OP_ERR_BUSY;
		}
		if (!target)
			target = pc_place();
		if (target) {
			unsigned int req = pc_fwd_begin(target, 2, cn,
				strlen(cn), k->s, (size_t)k->len, NULL, 0,
				ttl < 0 ? PCACHE_EXP_PRESERVE :
				fwd_ttl(ttl), by);

			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			return fwd_fail_code();
		}
	}
	{
		unsigned int eff = 0;
		unsigned char fl = 0;
		int r;

		/* INCR on a document is WRONGTYPE, not "not an integer" */
		if (pc_store_types_strict(ht) &&
		        pcache_ht_getflags(ht, k, &fl) == 0 &&
		        (fl & PCACHE_F_TYPES))
			return PC_OP_ERR_TYPE;
		r = pcache_ht_add_ex(ht, k, by,
			ttl < 0 ? PCACHE_EXP_PRESERVE : ttl_to_abs(ttl), nv, &eff);
		if (r == -3)
			return PC_OP_ERR_OVF;
		if (r < 0)
			return PC_OP_ERR_NOTINT;
		/* replay is idempotent: the WAL row is the resulting value and, under preserve
		 * (ttl < 0, Redis's INCR), the record's EFFECTIVE expiry */
		{
			char nvbuf[24];
			int nvl = snprintf(nvbuf, sizeof nvbuf, "%lld", *nv);

			pc_wal_upsert(col_name_of(ht), k->s, k->len, nvbuf,
				nvl, eff, pcache_last_ver);
			eager_push(ht, k, nvbuf, (size_t)nvl, eff,
				pcache_last_ver, 0);
		}
	}
	return PC_OP_OK;
}

int set_local(pcache_htable_t *ht, const str *k, const str *v,
		long long ttl);

int op_set(pcache_htable_t *ht, str *k, str *v, long long ttl,
		unsigned int *park, int probed)
{
	if (op_refused(ht))
		return PC_OP_ERR_WRFAIL;
	if (!probed)                         /* a resume was counted */
		HOT(ht, k->s, k->len);

	if (pc_store_shard_enabled(ht) && pc_cluster_enabled()) {
		const char *cn = col_name_of(ht);
		int owner = pc_shard_owner(cn, strlen(cn), k->s,
			(size_t)k->len);

		if (owner) {
			unsigned int req;

			if (v->len > PC_MAX_FWD_VAL)
				return PC_OP_ERR_2BIG; /* the forward plane's ceiling: a
				                        * local store would break ownership */
			req = pc_fwd_begin(owner, 0, cn, strlen(cn), k->s,
				(size_t)k->len, v->s, (size_t)v->len,
				fwd_ttl(ttl), 0);
			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			return fwd_fail_code();
		}
		/* self-owned: fall through to the local store */
	}
	/* proxy mode: the holder serializes - forward unless we hold it
	 * (or placement keeps the new key local) */
	else if (pc_store_proxy_enabled(ht) && pc_cluster_enabled() &&
	        pcache_ht_probe(ht, k, NULL, NULL, NULL) != 0) {
		const char *cn = col_name_of(ht);
		int target = pc_loc_get(cn, strlen(cn), k->s, (size_t)k->len);

		if (v->len > PC_MAX_FWD_VAL) {
			/* too big to forward to a remote holder: only a key the fleet
			 * recently confirmed ABSENT may be born here (bulk plane migrates it) */
			if (target ||
			        !pc_neg_hit(cn, strlen(cn), k->s, (size_t)k->len))
				return PC_OP_ERR_2BIG;
			/* fleet-confirmed absent: fall through to the birth */
		} else {
			if (!target && !probed &&
			        !pc_neg_hit(cn, strlen(cn), k->s, (size_t)k->len)) {
				/* holder unknown, not confirmed absent: probe the fleet
				 * BEFORE placement can fork a key (the locator is a cache) */
				unsigned int req = pc_probe_fwd_begin(0, cn,
					strlen(cn), k->s, (size_t)k->len, v->s,
					(size_t)v->len,
					fwd_ttl(ttl), 0);

				if (req) {
					*park = req;
					return PC_OP_PARKED;
				}
				if (probe_busy())
					return PC_OP_ERR_BUSY;
				/* no peers: place it */
			}
			if (!target)
				target = pc_place();   /* a new key: place it */
			if (target) {
				unsigned int req = pc_fwd_begin(target, 0, cn,
					strlen(cn), k->s, (size_t)k->len, v->s,
					(size_t)v->len,
					fwd_ttl(ttl), 0);

				if (req) {
					*park = req;
					return PC_OP_PARKED;
				}
				return fwd_fail_code();
			}
			/* placement chose LOCAL: fall through to the store */
		}
	}
	return set_local(ht, k, v, ttl);
}

/* the write a SET makes on the node that stores it (table, WAL, event, eager push), shared by
 * op_set and the conditional set so the two cannot drift */
int set_local(pcache_htable_t *ht, const str *k, const str *v,
		long long ttl)
{
	unsigned int exp = ttl_to_abs(ttl);
	int rc;

	pc_store_test_set_pause(k);
	rc = pcache_ht_store(ht, k, v, exp);

	if (rc == 0) {
		const char *cn = col_name_of(ht);

		pc_wal_upsert(cn, k->s, k->len, v->s, v->len, exp,
			pcache_last_ver);
		pc_ev_store(ht, k, (unsigned int)v->len, ttl);
		eager_push(ht, k, v->s, (size_t)v->len, exp,
			pcache_last_ver, 0);
		if (pc_cluster_enabled())
			pc_neg_clear(cn, strlen(cn), k->s, (size_t)k->len);
		pc_store_note_set(ht, (size_t)k->len, (size_t)v->len);
		return PC_OP_OK;
	}
	return rc == -2 ? PC_OP_ERR_FULL : PC_OP_ERR_2BIG;
}

/* SET NX/XX: checked and stored under the key's stripe, decided by the slot owner in every
 * copy-keeping mode; proxy and pull-only have no deciding node (PC_OP_ERR_MODE) */
pthread_mutex_t *jp_lock(const char *key, int klen);

static int setcond_local(pcache_htable_t *ht, const str *k, const str *v,
		long long ttl, int cond)
{
	pthread_mutex_t *mu = jp_lock(k->s, k->len);
	int present, rc;

	pthread_mutex_lock(mu);
	present = pcache_ht_probe(ht, k, NULL, NULL, NULL) == 0;
	if (present != (cond == PC_SETCOND_XX)) {
		pthread_mutex_unlock(mu);
		return 0;
	}
	rc = set_local(ht, k, v, ttl);
	pthread_mutex_unlock(mu);
	return rc == PC_OP_OK ? 1 : rc;
}

int pc_op_setcond_apply(const char *col, size_t collen, const char *key,
		size_t klen, const char *val, size_t vlen, long long ttl,
		int cond)
{
	pcache_htable_t *ht = pc_store_find(col, collen);
	str k, v;

	if (!ht)
		return PC_OP_ERR_GET;
	if (op_refused_col(col, collen))
		return PC_OP_ERR_WRFAIL;
	k.s = (char *)key;
	k.len = (int)klen;
	v.s = (char *)val;
	v.len = (int)vlen;
	return setcond_local(ht, &k, &v, ttl, cond);
}

const char setcond_mode_msg[] = "SET NX/XX needs a shard or eager "
	"collection in a cluster: this collection has no node that decides it";

/* PC_OP_OK stored, PC_OP_ABSENT the condition did not hold, PARKED
 * forwarded to the deciding node, else PC_OP_ERR_* */
int op_setcond(pcache_htable_t *ht, str *k, str *v, long long ttl,
		int cond, unsigned int *park)
{
	int rc;
	HOT(ht, k->s, k->len);

	if (op_refused(ht))
		return PC_OP_ERR_WRFAIL;
	if (pc_cluster_enabled()) {
		const char *cn = col_name_of(ht);
		int owner;

		if (pc_store_proxy_enabled(ht) ||
		        (!pc_store_shard_enabled(ht) &&
		         !pc_store_eager_enabled(ht)))
			return PC_OP_ERR_MODE;
		owner = pc_shard_owner(cn, strlen(cn), k->s, (size_t)k->len);
		if (owner) {
			unsigned int req;

			if (v->len > PC_MAX_FWD_VAL)
				return PC_OP_ERR_2BIG;
			req = pc_fwd_begin(owner, cond == PC_SETCOND_NX ? 4 : 5,
				cn, strlen(cn), k->s, (size_t)k->len, v->s,
				(size_t)v->len, fwd_ttl(ttl), 0);
			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			return fwd_fail_code();
		}
		/* this node decides: fall through */
	}
	rc = setcond_local(ht, k, v, ttl, cond);
	return rc == 1 ? PC_OP_OK : rc == 0 ? PC_OP_ABSENT : rc;
}

/* SET IFEQ/IFNE and DELEX IFEQ/IFNE (Redis 8.4), decided as SET NX is; a hash, document or
 * rate-limit record is a type error, a counter compares as its decimal text */
_Static_assert(PC_OP_ERR_TYPE == -11 && PC_FWD_E_TYPE == -11,
	"cluster.c's forward handler spells the type refusal as -11");

void hash_drop_local(pcache_htable_t *ht, const str *k);

static int cmp_local(pcache_htable_t *ht, const str *k, const char *cmp,
		size_t cmplen, const str *v, long long ttl, int kind)
{
	pthread_mutex_t *mu = jp_lock(k->s, k->len);
	char *cur = get_buf();
	unsigned int vl = 0, exp = 0;
	unsigned char fl = 0;
	int rc, absent, eq, go;

	if (!cur)
		return PC_OP_ERR_GET;
	pthread_mutex_lock(mu);
	rc = pcache_ht_fetch_buf_fl(ht, k, cur, VAL_MAX, &vl, NULL, &exp, &fl);
	absent = rc == -2;
	if (rc != 0 && !absent) {
		pthread_mutex_unlock(mu);
		return PC_OP_ERR_GET;
	}
	if (!absent && (fl & PCACHE_F_TYPES)) {
		pthread_mutex_unlock(mu);
		return PC_OP_ERR_TYPE;
	}
	eq = !absent && vl == cmplen && (cmplen == 0 || !memcmp(cur, cmp, cmplen));
	go = kind == PC_CMP_SET_IFEQ ? eq :
		kind == PC_CMP_SET_IFNE ? !eq :
		kind == PC_CMP_DEL_IFEQ ? eq :
		!absent && !eq;                /* PC_CMP_DEL_IFNE */
	if (!go) {
		pthread_mutex_unlock(mu);
		return 0;
	}
	if (kind == PC_CMP_SET_IFEQ || kind == PC_CMP_SET_IFNE) {
		rc = set_local(ht, k, v, ttl);
		pthread_mutex_unlock(mu);
		return rc == PC_OP_OK ? 1 : rc;
	}
	hash_drop_local(ht, k);        /* the decided-node delete: WAL + tombstones */
	pthread_mutex_unlock(mu);
	return 1;
}

int pc_op_cmp_apply(const char *col, size_t collen, const char *key,
		size_t klen, const char *cmp, size_t cmplen, const char *val,
		size_t vlen, long long ttl, int kind)
{
	pcache_htable_t *ht = pc_store_find(col, collen);
	str k, v;

	if (!ht)
		return PC_OP_ERR_GET;
	if (op_refused_col(col, collen))
		return PC_OP_ERR_WRFAIL;
	if (kind < PC_CMP_SET_IFEQ || kind > PC_CMP_DEL_IFNE)
		return PC_OP_ERR_GET;
	k.s = (char *)key;
	k.len = (int)klen;
	v.s = (char *)val;
	v.len = (int)vlen;
	return cmp_local(ht, &k, cmp, cmplen, &v, ttl, kind);
}

const char cmp_mode_msg[] = "IFEQ/IFNE need a shard or eager "
	"collection in a cluster: this collection has no node that decides it";
/* DELEX with a condition on a key that is not a string - Redis's words */
const char delex_type_msg[] = "Key should be of string type if "
	"conditions are specified";

/* PC_OP_OK applied, PC_OP_ABSENT the condition did not hold, PARKED
 * forwarded to the deciding node, PC_OP_ERR_TYPE, else PC_OP_ERR_* */
int op_cmp(pcache_htable_t *ht, str *k, const char *cmp,
		size_t cmplen, str *v, long long ttl, int kind,
		unsigned int *park)
{
	str none = { NULL, 0 };
	int rc;
	HOT(ht, k->s, k->len);

	if (!v)
		v = &none;
	if (op_refused(ht))
		return PC_OP_ERR_WRFAIL;
	if (pc_cluster_enabled()) {
		const char *cn = col_name_of(ht);
		int owner;

		if (pc_store_proxy_enabled(ht) ||
		        (!pc_store_shard_enabled(ht) &&
		         !pc_store_eager_enabled(ht)))
			return PC_OP_ERR_MODE;
		owner = pc_shard_owner(cn, strlen(cn), k->s, (size_t)k->len);
		if (owner) {
			size_t need = 4 + cmplen + (size_t)v->len;
			unsigned char *enc;
			unsigned int req;

			if (need > PC_MAX_FWD_VAL)
				return PC_OP_ERR_2BIG;
			/* the edit scratch (sized by hr_buf's assert): pc_fwd_begin builds its
			 * datagram from it before returning */
			enc = hr_buf();
			if (!enc)
				return PC_OP_ERR_FWD;
			enc[0] = (unsigned char)cmplen;
			enc[1] = (unsigned char)(cmplen >> 8);
			enc[2] = (unsigned char)(cmplen >> 16);
			enc[3] = (unsigned char)(cmplen >> 24);
			memcpy(enc + 4, cmp, cmplen);
			if (v->len)
				memcpy(enc + 4 + cmplen, v->s, (size_t)v->len);
			req = pc_fwd_begin(owner, PC_CMP_FWD_OP(kind), cn,
				strlen(cn), k->s, (size_t)k->len, (const char *)enc,
				need, fwd_ttl(ttl), 0);
			if (req) {
				*park = req;
				return PC_OP_PARKED;
			}
			return fwd_fail_code();
		}
		/* this node decides: fall through */
	}
	rc = cmp_local(ht, k, cmp, cmplen, v, ttl, kind);
	return rc == 1 ? PC_OP_OK : rc == 0 ? PC_OP_ABSENT : rc;
}

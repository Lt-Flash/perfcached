/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* uprtgate.c - the read gate: a client command on a worker classed (read, probe, mutate,
 * plain write), routed to the fleet, the read-through or the writer, and its lost reads */
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/types.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#include <time.h>
#include <unistd.h>

#include "pcaddr.h"
#include "uprespc.h"
#include "compat/compat.h"
#include "compat/dprint.h"
#include "compat/mem/mem.h"
#include "compat/str.h"
#include "compat/timer.h"
#include "core/pcache_arena.h"
#include "core/pcache_htable.h"
#include "cluster.h"
#include "pc_slot.h"
#include "config.h"
#include "daemon.h"
#include "hashrec.h"
#include "upjson.h"
#include "json.h"
#include "ptree.h"
#include "proto.h"
#include "quiesce.h"
#include "store.h"
#include "upstream.h"
#include "winctr_tw.h"
#include "verbs.h"
#include "upstreamint.h"
#include "upstate.h"
#include "upwt.h"
#include "upwgate.h"
#include "uprtgate.h"

/* ---- the gate ---------------------------------------------------------- */

/* which arguments are keys */
#define UPK_FIRST  0                   /* argv[1] */
#define UPK_ALL    1                   /* argv[1..] */

struct up_cmd {
	const char *name;
	int cls;
	int keys;
};

static const struct up_cmd up_cmds[] = {
	{ "GET", UPC_READ, UPK_FIRST }, { "MGET", UPC_READ, UPK_ALL },
	{ "EXISTS", UPC_PROBE, UPK_ALL }, { "TYPE", UPC_PROBE, UPK_FIRST },
	{ "TTL", UPC_PROBE, UPK_FIRST }, { "PTTL", UPC_PROBE, UPK_FIRST },
	{ "HGET", UPC_READ, UPK_FIRST }, { "HMGET", UPC_READ, UPK_FIRST },
	{ "HEXISTS", UPC_READ, UPK_FIRST }, { "HLEN", UPC_READ, UPK_FIRST },
	{ "HSTRLEN", UPC_READ, UPK_FIRST }, { "HKEYS", UPC_READ, UPK_FIRST },
	{ "HVALS", UPC_READ, UPK_FIRST }, { "HGETALL", UPC_READ, UPK_FIRST },
	{ "HRANDFIELD", UPC_READ, UPK_FIRST }, { "HSCAN", UPC_READ, UPK_FIRST },
	{ "JSON.GET", UPC_READ, UPK_FIRST },
	{ "SET", UPC_PLAIN, UPK_FIRST },      /* refined by its options */
	{ "SETEX", UPC_PLAIN, UPK_FIRST }, { "PSETEX", UPC_PLAIN, UPK_FIRST },
	{ "JSON.SET", UPC_PLAIN, UPK_FIRST }, /* refined by path and NX/XX */
	{ "DEL", UPC_MUTATE, UPK_ALL }, { "UNLINK", UPC_MUTATE, UPK_ALL },
	{ "DELEX", UPC_MUTATE, UPK_FIRST },
	{ "EXPIRE", UPC_MUTATE, UPK_FIRST }, { "PEXPIRE", UPC_MUTATE, UPK_FIRST },
	{ "EXPIREAT", UPC_MUTATE, UPK_FIRST },
	{ "PEXPIREAT", UPC_MUTATE, UPK_FIRST },
	{ "INCR", UPC_MUTATE, UPK_FIRST }, { "DECR", UPC_MUTATE, UPK_FIRST },
	{ "INCRBY", UPC_MUTATE, UPK_FIRST }, { "DECRBY", UPC_MUTATE, UPK_FIRST },
	{ "HSET", UPC_MUTATE, UPK_FIRST }, { "HSETNX", UPC_MUTATE, UPK_FIRST },
	{ "HMSET", UPC_MUTATE, UPK_FIRST }, { "HDEL", UPC_MUTATE, UPK_FIRST },
	{ "HINCRBY", UPC_MUTATE, UPK_FIRST },
	{ "HINCRBYFLOAT", UPC_MUTATE, UPK_FIRST },
	{ "JSON.DEL", UPC_MUTATE, UPK_FIRST },
	{ "JSON.NUMINCRBY", UPC_MUTATE, UPK_FIRST },
	{ "JSON.ARRAPPEND", UPC_MUTATE, UPK_FIRST },
};

int name_is(const char *a, size_t al, const char *b)
{
	size_t bl = strlen(b);

	return al == bl && !strncasecmp(a, b, al);
}

static const struct up_cmd *cmd_of(const char *c, size_t cl)
{
	size_t i;

	for (i = 0; i < sizeof up_cmds / sizeof up_cmds[0]; i++)
		if (name_is(c, cl, up_cmds[i].name))
			return &up_cmds[i];
	return NULL;
}

/* SET k v [options]: plain unless it carries a condition or reads */
static int set_class(char *const *argv, const size_t *argl, int nargs)
{
	int i;

	for (i = 3; i < nargs; i++)
		if (name_is(argv[i], argl[i], "NX") ||
		    name_is(argv[i], argl[i], "XX") ||
		    name_is(argv[i], argl[i], "GET") ||
		    name_is(argv[i], argl[i], "KEEPTTL") ||
		    name_is(argv[i], argl[i], "IFEQ") ||
		    name_is(argv[i], argl[i], "IFNE"))
			return UPC_MUTATE;
	return UPC_PLAIN;
}

/* JSON.SET k path v [NX|XX]: plain at the root without a condition */
static int jset_class(char *const *argv, const size_t *argl, int nargs)
{
	int i;

	if (nargs < 3 || !(name_is(argv[2], argl[2], "$") ||
	                   name_is(argv[2], argl[2], ".")))
		return UPC_MUTATE;
	for (i = 4; i < nargs; i++)
		if (name_is(argv[i], argl[i], "NX") ||
		    name_is(argv[i], argl[i], "XX"))
			return UPC_MUTATE;
	return UPC_PLAIN;
}

#define UP_OWN_BG_MAX 4096             /* plain writes' ownership checks in flight, per collection */

void wrongtype(struct pc_jw *out)
{
	pc_jw_lit(out, "-");
	pc_jw_raw(out, pc_wrongtype_msg, strlen(pc_wrongtype_msg));
	pc_jw_lit(out, "\r\n");
}

/* the class of command @c (RESP, or an H command inside a binary hcmd); *@del: it deletes or
 * re-arms the key; *@all: every argument from 1 is a key.  UPC_NONE: never falls through */
int pc_upstream_cmd_class(const char *c, size_t cl, char *const *argv,
		const size_t *argl, int nargs, int *del, int *all)
{
	const struct up_cmd *cm = cmd_of(c, cl);
	int cls;

	*del = 0;
	*all = 0;
	if (!cm)
		return UPC_NONE;
	cls = cm->cls;
	if (argv && name_is(c, cl, "SET"))
		cls = set_class(argv, argl, nargs);
	else if (argv && name_is(c, cl, "JSON.SET"))
		cls = jset_class(argv, argl, nargs);
	*del = deletes_key(c, cl);
	*all = cm->keys == UPK_ALL;
	return cls;
}

/* the read-through gate; the write-through gate is wt_gate */
int gate_rt(pcache_htable_t *ht, const char *col, size_t collen,
		int cls, int del, const char *const *keys, const size_t *kl,
		int nkeys, int verdict, struct pc_upg *g)
{
	struct up_col *uc;
	struct up_req *r;
	int i, nj = 0, nbg = 0, need = 0;
	/* pass 1 decides (and does the local writes, no lock held); pass 2 joins the fetches
	 * under one hold of the lock.  The completion drains on this busy worker: never first */
	int *jk = NULL, *jown = NULL, *bg = NULL;

	memset(g, 0, sizeof *g);
	if (!ncols || cls == UPC_NONE || nkeys < 1)
		return PC_UPG_PROCEED;
	uc = col_of(col, collen);
	if (!uc)
		return PC_UPG_PROCEED;
	/* a collection that only mirrors its upstream refuses every write, before the gate's own local
	 * writes: a landed write would make the key the fleet's and hide Redis's later changes */
	if (uc->refuse && (cls == UPC_MUTATE || cls == UPC_PLAIN || del)) {
		ST_ADD(uc->writes_refused, 1);
		g->err = uc->refuse_msg;
		return PC_UPG_ANSWERED;
	}
	for (i = 0; i < nkeys; i++) {
		str k;
		unsigned char fl = 0, mark = 0;
		unsigned int exp = 0;
		int own = 0, sh;

		k.s = (char *)keys[i];
		k.len = (int)kl[i];
		if (!allowed(uc, keys[i], kl[i]))
			continue;
		/* in shard mode a key this node does not own, in spread one it does not hold, is
		 * fetched by the owner or K holders: the read pulls it from there (op_get_miss) */
		if ((cls == UPC_READ || cls == UPC_PROBE) &&
		    through_elsewhere(ht, col, collen, keys[i], kl[i]))
			continue;
		if (pcache_ht_probe_main(ht, &k, NULL) == 0) {
			/* a local key answers; a delete or expiry of one never decided asks the
			 * upstream first (deletes_key) */
			if (!del || nofall_has(uc, &k))
				continue;
			sh = pcache_ht_shadow_peek(ht, &k, &fl, &mark, &exp);
			if (sh == 0 && (fl & PCACHE_F_UPMARK) &&
			    mark == PCACHE_UPMARK_ABSENT)
				continue;          /* known absent upstream */
			if (sh == 0 && (!(fl & PCACHE_F_UPMARK) ||
			    mark == PCACHE_UPMARK_PRESENT)) {
				nofall_put(uc, &k, exp);   /* known present */
				continue;
			}
			if (verdict != PC_UPV_NONE) {
				if (verdict == PC_UPV_ERROR &&
				    uc->on_error == PC_UP_ON_ERROR_ERROR) {
					g->err = "upstream: the ownership check "
						"failed (upstream unreachable or timed "
						"out) - not deleting a key the upstream "
						"may hold";
					goto answered;
				}
				continue;
			}
			own = 1;
			goto fetch;
		}
		bare_test_gap();
		if (nofall_has(uc, &k) && !nofall_bare_t(uc, &k)) {
			ST_ADD(uc->nofall_hits, 1);
			continue;                  /* the fleet's: no fall-through */
		}
		sh = pcache_ht_shadow_peek(ht, &k, &fl, &mark, &exp);
		if (sh == 0 && !(fl & PCACHE_F_UPMARK)) {
			/* a fetched copy */
			if (cls == UPC_READ || cls == UPC_PROBE) {
				ST_ADD(uc->shadow_hits, 1);
				continue;
			}
			if (cls == UPC_PLAIN) {
				nofall_put(uc, &k, exp);   /* overwritten: owned */
				continue;
			}
			if (promote(uc, ht, &k) != 0) {
				g->err = "upstream: could not take the fetched "
					"value over before changing it";
				goto answered;
			}
			continue;
		}
		if (sh == 0) {
			/* a marker */
			if (mark == PCACHE_UPMARK_ABSENT) {
				ST_ADD(uc->neg_hits, 1);
				continue;
			}
			if (cls == UPC_PLAIN) {
				/* overwriting a key the upstream holds as something this
				 * collection cannot: owned for as long as that copy may live */
				nofall_put(uc, &k, 0);
				continue;
			}
			if (mark == PCACHE_UPMARK_PRESENT) {
				/* the upstream has it, its value unread: a probe is answered by
				 * the marker; a read or a change fetches the value, on a re-run too */
				if (cls == UPC_PROBE) {
					ST_ADD(uc->present_hits, 1);
					continue;
				}
				if (verdict == PC_UPV_ERROR &&
				    (uc->on_error == PC_UP_ON_ERROR_ERROR ||
				     cls == UPC_MUTATE)) {
					g->err = "upstream: the read-through "
						"fetch failed (upstream unreachable "
						"or timed out)";
					goto answered;
				}
				if (verdict == PC_UPV_ERROR)
					continue;
				goto fetch;
			}
			if (mark == PCACHE_UPMARK_WRONGTYPE) {
				g->wrongtype = 1;
				goto answered;
			}
			g->err = "upstream: the value is larger than this "
				"collection can hold";
			goto answered;
		}
		/* nothing known about it */
		if (cls == UPC_PLAIN &&
		    __atomic_load_n(&uc->own_bg, __ATOMIC_RELAXED) + nbg >= UP_OWN_BG_MAX) {
			/* past the checks queued: the fleet's at once, as if the upstream had it */
			nofall_put(uc, &k, 0);
			continue;
		}
		if (cls == UPC_PLAIN) {
			/* a plain write does not wait: the ownership check runs in the background
			 * and records a no-fall entry if the upstream has the key */
			if (!bg && !(bg = malloc((size_t)nkeys * sizeof *bg)))
				continue;
			bg[nbg++] = i;
			continue;
		}
		if (verdict != PC_UPV_NONE) {
			/* the run after a completion: a key still unknown is not fetched again;
			 * a mutation never runs on a guess */
			if (verdict == PC_UPV_ERROR &&
			    (uc->on_error == PC_UP_ON_ERROR_ERROR ||
			     cls == UPC_MUTATE)) {
				g->err = "upstream: the read-through fetch failed "
					"(upstream unreachable or timed out)";
				goto answered;
			}
			/* fetched with no room for the copy: a read is answered from the relay,
			 * a change takes it over first */
			if (cls == UPC_MUTATE && relay_promote(uc, ht, &k) < 0) {
				g->err = "upstream: no room in the arena for the "
					"fetched value - not changed";
				goto answered;
			}
			continue;
		}
fetch:
		if (!jk) {
			jk = malloc((size_t)nkeys * sizeof *jk);
			jown = malloc((size_t)nkeys * sizeof *jown);
			if (!jk || !jown) {
				g->err = "upstream: out of memory parking the "
					"request";
				goto answered;
			}
		}
		jk[nj] = i;
		jown[nj] = own;
		nj++;
	}
	if (!nj && !nbg) {
		free(bg);
		return PC_UPG_PROCEED;
	}
	r = nj ? calloc(1, sizeof *r) : NULL;
	if (nj && !r) {
		g->err = "upstream: out of memory parking the request";
		goto answered;
	}
	pthread_mutex_lock(&uc->mx);
	for (i = 0; i < nbg; i++) {
		ST_ADD(uc->own_checks, 1);
		join_key(uc, keys[bg[i]], kl[bg[i]], NULL, 1, pc_worker_id(), 0);
	}
	if (r) {
		r->worker = pc_worker_id();
		r->status = PC_UPV_OK;
		r->id = __atomic_fetch_add(&next_id, 1, __ATOMIC_RELAXED);
		if (!r->id)
			r->id = __atomic_fetch_add(&next_id, 1, __ATOMIC_RELAXED);
		for (i = 0; i < nj; i++) {
			if (jown[i])
				ST_ADD(uc->own_checks, 1);
			if (join_key(uc, keys[jk[i]], kl[jk[i]], r, jown[i],
			        r->worker, cls == UPC_READ || cls == UPC_MUTATE) == 0)
				need++;
		}
	}
	if (!need) {
		pthread_mutex_unlock(&uc->mx);
		free(r);
		free(jk);
		free(jown);
		free(bg);
		return PC_UPG_PROCEED;
	}
	g->req = r->id;
	ST_ADD(uc->held, 1);
	pthread_mutex_unlock(&uc->mx);
	free(jk);
	free(jown);
	free(bg);
	return PC_UPG_HELD;
answered:
	free(jk);
	free(jown);
	free(bg);
	return PC_UPG_ANSWERED;
}

/* what the read-back of a RESP write asks first */
static int resp_guess(const char *c, size_t cl)
{
	if (cl >= 5 && !strncasecmp(c, "JSON.", 5))
		return PC_UPFW_JSON;
	if (cl >= 1 && (c[0] == 'H' || c[0] == 'h'))
		return PC_UPFW_HASH;
	if (name_is(c, cl, "DEL") || name_is(c, cl, "UNLINK") ||
	    name_is(c, cl, "DELEX"))
		return PC_UPFW_GONE;
	return PC_UPFW_STRING;
}

void resp_answer(struct pc_jw *out, const struct pc_upg *g)
{
	if (g->done && g->raw)
		pc_jw_raw(out, g->raw, g->rawlen);  /* Redis's reply, as it came */
	else if (g->wrongtype)
		wrongtype(out);
	else {
		const char *e = g->err ? g->err : "upstream: no answer";

		pc_jw_lit(out, "-ERR ");
		pc_jw_raw(out, e, strlen(e));
		pc_jw_lit(out, "\r\n");
	}
}

/* the read this worker's gate last let through: its collection and the removals done before it
 * looked.  pc_upstream_resp_lost takes it once */
__thread struct up_col *lost_uc;
static __thread struct up_col *spent_uc;   /* the collection a lost read was last found in */
static __thread unsigned long long lost_end0;

/* the armed read, taken once: its collection when a removal overlapped it, else NULL */
static struct up_col *lost_take(void)
{
	struct up_col *uc = lost_uc;
	static int off = -1;

	lost_uc = NULL;
	if (off < 0) {
		/* tests only: the lost-read check off, to show the defect */
		off = getenv("PERFCACHED_TEST_LOST_OFF") != NULL;
		if (off)
			LM_WARN("upstream: PERFCACHED_TEST_LOST_OFF - a read that "
				"lost its key answers what it read (a test setting)\n");
	}
	if (!uc || off)
		return NULL;
	if (__atomic_load_n(&uc->rm_begin, __ATOMIC_SEQ_CST) == lost_end0)
		return NULL;                   /* nothing went meanwhile */
	return uc;
}

/* 1: one of @keys the read used is unknown here now (counted) */
static int lost_keys(struct up_col *uc, pcache_htable_t *ht, const char *col,
		size_t collen, const char *const *keys, const size_t *kl, int n)
{
	int i;

	for (i = 0; i < n; i++) {
		unsigned char fl = 0, mark = 0;
		unsigned int exp = 0;
		int m;
		str k;

		/* the gate's own skips: outside the prefixes, another node's */
		if (!allowed(uc, keys[i], kl[i]) ||
		    through_elsewhere(ht, col, collen, keys[i], kl[i]))
			continue;
		k.s = (char *)keys[i];
		k.len = (int)kl[i];
		/* a "t" mark alone is a record an echo is dropping, not the key */
		m = nofall_mark(uc, &k);
		if (pcache_ht_probe_main(ht, &k, NULL) == 0 || (m && m != 't') ||
		    pcache_ht_shadow_peek(ht, &k, &fl, &mark, &exp) == 0 ||
		    relay_of(&k))                  /* answered from the relay */
			continue;                  /* known here: the answer stands */
		ST_ADD(uc->read_lost, 1);
		spent_uc = uc;
		return 1;
	}
	return 0;
}

/* did a read the gate let through lose a key before its handler read it (no lock between: an
 * invalidation or a flush can land there)?  1: a read key is now unknown and a removal overlapped */
int pc_upstream_resp_lost(pcache_htable_t *ht, const char *col, size_t collen,
		char *const *argv, const size_t *argl, int nargs)
{
	struct up_col *uc = lost_take();
	int cls, del, all;

	if (!uc || nargs < 2)
		return 0;
	cls = pc_upstream_cmd_class(argv[0], argl[0], argv, argl, nargs, &del,
		&all);
	if ((cls != UPC_READ && cls != UPC_PROBE) || del)
		return 0;
	return lost_keys(uc, ht, col, collen, (const char *const *)argv + 1,
		argl + 1, all ? nargs - 1 : 1);
}

int pc_upstream_lost(pcache_htable_t *ht, const char *col, size_t collen,
		const char *const *keys, const size_t *kl, int n)
{
	struct up_col *uc = lost_take();

	return uc ? lost_keys(uc, ht, col, collen, keys, kl, n) : 0;
}

unsigned long long pc_upstream_rm_mark(const char *col, size_t collen)
{
	struct up_col *uc = ncols ? col_of(col, collen) : NULL;

	return uc ? __atomic_load_n(&uc->rm_end, __ATOMIC_ACQUIRE) : 0;
}

void pc_upstream_lost_arm(const char *col, size_t collen,
		unsigned long long end0)
{
	lost_uc = ncols ? col_of(col, collen) : NULL;
	lost_end0 = end0;
}

/* the lost read just found is not gated again: its retries are spent */
void pc_upstream_lost_spent(void)
{
	if (spent_uc)
		ST_ADD(spent_uc->read_lost_spent, 1);
	spent_uc = NULL;
}

/* tests only: PERFCACHED_TEST_GATE_DELAY_US=<us> holds a read the gate let through that long
 * before its handler runs, widening the window a removal must land in */
void pc_upstream_test_pause(void)
{
	static int us = -1;

	if (us < 0) {
		const char *e = getenv("PERFCACHED_TEST_GATE_DELAY_US");

		us = e && atoi(e) > 0 ? atoi(e) : 0;
		if (us)
			LM_WARN("upstream: PERFCACHED_TEST_GATE_DELAY_US=%d - every "
				"read the gate lets through waits %d us before it "
				"reads (a test setting)\n", us, us);
	}
	if (us && lost_uc)
		usleep((useconds_t)us);
}

int pc_upstream_resp_gate(pcache_htable_t *ht, const char *col, size_t collen,
		char *const *argv, const size_t *argl, int nargs,
		struct pc_jw *out, void *conn)
{
	struct pc_upg g;
	struct up_col *uc;
	int cls, del, all, rc, n, verdict;
	struct pc_upfw fw, *fwp = NULL;
	int kidx64[64], *kidx = kidx64;
	const char **av = NULL;
	size_t *al = NULL;
	const char *a2[3];
	size_t l2[3];
	char ttl[24];
	unsigned long long end0 = 0;

	lost_uc = NULL;
	relay_drop();                      /* a pipelined command after the re-run */
	if (!ncols || nargs < 2)
		return PC_UPG_PROCEED;
	verdict = pc_conn_upstream_verdict(conn);
	cls = pc_upstream_cmd_class(argv[0], argl[0], argv, argl, nargs, &del,
		&all);
	uc = col_of(col, collen);
	/* the removals done before the gate looks: read first */
	if (uc && (cls == UPC_READ || cls == UPC_PROBE) && !del)
		end0 = __atomic_load_n(&uc->rm_end, __ATOMIC_ACQUIRE);
	if (uc && uc->through) {
		/* writes go to the master; a write this gate does not class (perfcached's own:
		 * lock scripts, rate limiter) means nothing there and would change only the fleet */
		if (cls == UPC_NONE && verdict != PC_UPV_WT) {
			if (name_is(argv[0], argl[0], "EVAL") ||
			    name_is(argv[0], argl[0], "EVALSHA") ||
			    name_is(argv[0], argl[0], "RL.HIT")) {
				wt_refused_note(uc, argv[0], argl[0], "not forwarded - "
					"it writes perfcached only");
				pc_jw_lit(out, "-ERR upstream_writes = through: ");
				pc_jw_raw(out, argv[0], argl[0]);
				pc_jw_lit(out, " is not forwarded - it writes perfcached "
					"only\r\n");
				return PC_UPG_ANSWERED;
			}
			return PC_UPG_PROCEED;
		}
		if (cls == UPC_MUTATE || cls == UPC_PLAIN || del ||
		    verdict == PC_UPV_WT) {
			int i;

			memset(&fw, 0, sizeof fw);
			fw.argc = nargs;
			fw.argv = (const char *const *)argv;
			fw.argl = argl;
			n = all ? nargs - 1 : 1;
			/* every key read back: a key left out keeps its old copy */
			if (n > 64 && !(kidx = malloc((size_t)n * sizeof *kidx))) {
				pc_jw_lit(out, "-ERR upstream: out of memory\r\n");
				return PC_UPG_ANSWERED;
			}
			for (i = 0; i < n; i++)
				kidx[i] = i + 1;
			fw.nk = i;
			fw.kidx = kidx;
			fw.json = argl[0] >= 5 && !strncasecmp(argv[0], "JSON.", 5);
			fw.guess = resp_guess(argv[0], argl[0]);
			if (name_is(argv[0], argl[0], "JSON.SET")) {
				/* perfcached's EX on JSON.SET: RedisJSON has none -
				 * the document, then an EXPIRE */
				int k, ex = -1;

				for (k = 4; k + 1 < nargs; k++)
					if (argl[k] == 2 && !strncasecmp(argv[k], "EX", 2)) {
						ex = k;
						break;
					}
				if (ex > 0) {
					long long t = 0;
					size_t q;

					/* the door's own check: the command does not run here */
					for (q = 0; q < argl[ex + 1] && q < 11 &&
					     argv[ex + 1][q] >= '0' && argv[ex + 1][q] <= '9'; q++)
						t = t * 10 + (argv[ex + 1][q] - '0');
					if (!argl[ex + 1] || q != argl[ex + 1] || t <= 0 ||
					    t > INT_MAX) {
						if (kidx != kidx64)
							free(kidx);
						pc_jw_lit(out, "-ERR invalid expire time in "
							"'json.set' command\r\n");
						return PC_UPG_ANSWERED;
					}
					av = malloc((size_t)nargs * sizeof *av);
					al = malloc((size_t)nargs * sizeof *al);
					if (!av || !al) {
						free(av);
						free(al);
						if (kidx != kidx64)
							free(kidx);
						pc_jw_lit(out, "-ERR upstream: out of memory\r\n");
						return PC_UPG_ANSWERED;
					}
					for (k = 0, i = 0; k < nargs; k++)
						if (k != ex && k != ex + 1) {
							av[i] = argv[k];
							al[i++] = argl[k];
						}
					fw.argc = i;
					fw.argv = av;
					fw.argl = al;
					a2[0] = "EXPIRE";
					l2[0] = 6;
					a2[1] = argv[1];
					l2[1] = argl[1];
					l2[2] = argl[ex + 1] < sizeof ttl ? argl[ex + 1] : 0;
					memcpy(ttl, argv[ex + 1], l2[2]);
					a2[2] = ttl;
					fw.argc2 = 3;
					fw.argv2 = a2;
					fw.argl2 = l2;
				}
			}
			fwp = &fw;
			n = all ? nargs - 1 : 1;
			rc = pc_upstream_gate_fw(ht, col, collen, cls, del,
				(const char *const *)argv + 1, argl + 1, n, verdict, &g,
				fwp);
			free(av);
			free(al);
			if (kidx != kidx64)
				free(kidx);
			if (rc == PC_UPG_HELD)
				pc_conn_upstream_hold(conn, g.req);
			else if (rc == PC_UPG_ANSWERED)
				resp_answer(out, &g);
			return rc;
		}
	}
	if (cls == UPC_NONE)
		return PC_UPG_PROCEED;
	n = all ? nargs - 1 : 1;
	rc = pc_upstream_gate(ht, col, collen, cls, del,
		(const char *const *)argv + 1, argl + 1, n, verdict, &g);
	if (rc == PC_UPG_HELD) {
		pc_conn_upstream_hold(conn, g.req);
		if (uc && (cls == UPC_READ || cls == UPC_PROBE) && !del)
			pc_conn_upstream_set_mark(conn, end0);
	} else if (rc == PC_UPG_ANSWERED)
		resp_answer(out, &g);
	else if (uc && (cls == UPC_READ || cls == UPC_PROBE) && !del &&
	         verdict != PC_UPV_ERROR) {
		/* for pc_upstream_resp_lost: on the run after a fetch, what went since it parked.
		 * Not after a failed fetch: on_error answered, and a re-gate would ask twice more */
		lost_uc = uc;
		lost_end0 = verdict == PC_UPV_OK ?
			pc_conn_upstream_mark(conn) : end0;
	}
	return rc;
}

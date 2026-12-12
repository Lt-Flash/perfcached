/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upwgate.c - the write gate: a client write on a worker classed, queued for the collection's
 * writer or refused, and the unknown commands' run on the writer */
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
#include "upunk.h"
#include "uppass.h"
#include "upwgate.h"
#include "upwriter.h"
#include "uprtgate.h"

/* an unknown command's keys checked, then written here (0, -1, WT_GET_MOVED as wt_run) or 1 a read
 * for the pass reader */
static int wt_unknown_run(struct up_col *uc, struct uconn *c, struct up_wjob *j,
		const struct uk_ent *e, const char *nm, const int *kidx, int nk)
{
	char msg[200];
	int i;

	for (i = 0; i < nk; i++)
		if (!allowed(uc, j->argv[kidx[i]], j->argl[kidx[i]])) {
			ST_ADD(uc->pass_refused, 1);
			wt_fail(uc, j, "upstream: a key outside upstream_prefixes - "
				"not passed");
			return 0;
		}
	if (e->flags & UK_WRITE) {
		if (!nk) {
			snprintf(msg, sizeof msg, "upstream: %s is not passed - a "
				"write that names no key would change Redis under the "
				"fleet", nm);
			ST_ADD(uc->pass_refused, 1);
			wt_fail(uc, j, msg);
			return 0;
		}
		ST_ADD(uc->pass_w, 1);
		j->guess = UPWG_STRING;
		return wt_run(uc, c, j, kidx, nk);
	}
	ST_ADD(uc->pass_r, 1);
	return 1;
}

/* an unknown command: classed, then written here or read by the pass
 * reader.  0 answered (or handed on), -1 the connection failed */
int wt_unknown(struct up_col *uc, struct uconn *c, struct uk_cache *uk,
		struct up_wjob *j)
{
	char nm[96];
	size_t nl = j->argl[0];
	const struct uk_ent *e;
	struct uk_ent ec;                  /* the class, copied: the next lookup may reuse its slot */
	int kbuf[64], *kidx = kbuf, nk, i;
	char msg[200];

	if (nl >= 40) {
		wt_fail(uc, j, "upstream: unknown command");
		return 0;
	}
	for (i = 0; i < (int)nl; i++)
		nm[i] = (char)tolower((unsigned char)j->argv[0][i]);
	nm[nl] = 0;
	/* never, whatever Redis says: another database, a transaction */
	if (!strcmp(nm, "move") || !strcmp(nm, "swapdb") || !strcmp(nm, "select") ||
	    !strcmp(nm, "multi") || !strcmp(nm, "exec") || !strcmp(nm, "discard") ||
	    !strcmp(nm, "watch") || !strcmp(nm, "unwatch")) {
		ST_ADD(uc->pass_refused, 1);
		snprintf(msg, sizeof msg, "upstream: %s is not passed (another "
			"database, or a transaction)", nm);
		wt_fail(uc, j, msg);
		return 0;
	}
	if (!strcmp(nm, "copy"))
		for (i = 3; i < j->argc; i++)
			if (j->argl[i] == 2 && !strncasecmp(j->argv[i], "DB", 2)) {
				ST_ADD(uc->pass_refused, 1);
				wt_fail(uc, j, "upstream: COPY ... DB is not passed "
					"(another database)");
				return 0;
			}
	e = uk_class(c, uk, j->argv[0], nl);
	if (e) {
		ec = *e;
		e = &ec;
	}
	if (e && (e->flags & UK_SUBS) && j->argc > 1 && nl + 1 + j->argl[1] < 40) {
		/* a container: its subcommand's class ("object|encoding") */
		char sub[96];
		size_t sl = 0;
		const struct uk_ent *se;

		memcpy(sub, j->argv[0], nl);
		sl = nl;
		sub[sl++] = '|';
		memcpy(sub + sl, j->argv[1], j->argl[1]);
		sl += j->argl[1];
		for (i = 0; i < (int)sl; i++)
			sub[i] = (char)tolower((unsigned char)sub[i]);
		se = uk_class(c, uk, sub, sl);
		if (!se)
			return -1;                 /* its reply may still come: closed */
		if (!(se->flags & UK_NONE))
			ec = *se;
	}
	if (!e)
		return -1;
	if (e->flags & UK_NONE) {
		snprintf(msg, sizeof msg, "unknown command '%s' (the upstream has "
			"none either)", nm);
		ST_ADD(uc->pass_refused, 1);
		wt_fail(uc, j, msg);
		return 0;
	}
	if (e->flags & UK_REFUSE) {
		snprintf(msg, sizeof msg, "upstream: %s is not passed - %s", nm,
			e->why);
		ST_ADD(uc->pass_refused, 1);
		wt_fail(uc, j, msg);
		return 0;
	}
	/* every key the command names, however many: each is checked and read back */
	if (j->argc > 64 && !(kidx = malloc((size_t)j->argc * sizeof *kidx))) {
		wt_fail(uc, j, "upstream: out of memory - not passed");
		return 0;
	}
	nk = uk_keys(c, e, j->argc, j->argv, j->argl, kidx, j->argc > 64 ? j->argc : 64);
	if (nk < 0)
		i = -1;
	else if ((i = wt_unknown_run(uc, c, j, e, nm, kidx, nk)) == 1)
		pr_queue(uc, j);               /* the reader owns it now */
	if (kidx != kbuf)
		free(kidx);
	return i;
}

/* the job queue: under uc->mx */
void wt_queue(struct up_col *uc, struct up_wjob *j)
{
	j->next = NULL;
	if (uc->wq_tail)
		uc->wq_tail->next = j;
	else
		uc->wq_head = j;
	uc->wq_tail = j;
	uc->wq_n++;
	pthread_cond_signal(&uc->wcv);
}

/* a job from the forward spec: one allocation holding the argv of every
 * command, their lengths, the key indexes and the bytes */
struct up_wjob *wt_job_new(const struct pc_upfw *fw)
{
	int n2 = fw->argc2 ? (fw->n2 > 0 ? fw->n2 : 1) : 0;
	int na2 = n2 * fw->argc2, na = fw->argc + na2, i, nk = fw->nk;
	size_t bytes = 0, sz;
	struct up_wjob *j;
	char *p;

	for (i = 0; i < fw->argc; i++)
		bytes += fw->argl[i];
	for (i = 0; i < na2; i++)
		bytes += fw->argl2[i];
	sz = sizeof *j + (size_t)na * (sizeof(char *) + sizeof(size_t)) +
		(size_t)(nk > 0 ? nk : 1) * sizeof(int) + bytes + 8;
	j = calloc(1, sz);
	if (!j)
		return NULL;
	j->argv = (char **)(j + 1);
	j->argl = (size_t *)(j->argv + na);
	j->kidx = (int *)(j->argl + na);
	p = (char *)(j->kidx + (nk > 0 ? nk : 1));
	for (i = 0; i < fw->argc; i++) {
		j->argv[i] = p;
		j->argl[i] = fw->argl[i];
		memcpy(p, fw->argv[i], fw->argl[i]);
		p += fw->argl[i];
	}
	for (i = 0; i < na2; i++) {
		j->argv[fw->argc + i] = p;
		j->argl[fw->argc + i] = fw->argl2[i];
		memcpy(p, fw->argv2[i], fw->argl2[i]);
		p += fw->argl2[i];
	}
	j->argc = fw->argc;
	j->argc2 = fw->argc2;
	j->n2 = n2;
	for (i = 0; i < nk; i++)
		j->kidx[i] = fw->kidx[i];
	j->nkeys = nk;
	j->json = fw->json;
	j->guess = fw->guess;
	j->unk = fw->unk;
	j->t0 = now_ms();
	j->tq = now_us();
	return j;
}

/* Redis's error text without its '-' and line end, for the native doors */
static __thread char wt_rerr_buf[256];

/* a write whose value alone no record holds: Redis would take it and the fleet keep an older copy.
 * A JSON document's size is the one Redis serializes, known only from the read-back */
static int wt_too_big(const struct pc_upfw *fw)
{
	const char *c;
	size_t cl, sum = 0;
	int i;

#define WT_IS(s) (cl == sizeof(s) - 1 && !strncasecmp(c, s, cl))
	if (fw->unk || fw->argc < 3)
		return 0;
	c = fw->argv[0];
	cl = fw->argl[0];
	if (WT_IS("MSET") || WT_IS("MSETNX")) {
		for (i = 1; i + 1 < fw->argc; i += 2)
			if (!rec_fits(fw->argl[i], fw->argl[i + 1]))
				return 1;
		return 0;
	}
	if (WT_IS("HSET") || WT_IS("HMSET") || WT_IS("HSETNX")) {
		for (i = 2; i < fw->argc; i++)
			sum += fw->argl[i];        /* the record encodes each, and more */
		return !rec_fits(fw->argl[1], sum);
	}
	if (WT_IS("SET") || WT_IS("SETNX") || WT_IS("GETSET") || WT_IS("APPEND"))
		return !rec_fits(fw->argl[1], fw->argl[2]);
	if ((WT_IS("SETEX") || WT_IS("PSETEX")) && fw->argc > 3)
		return !rec_fits(fw->argl[1], fw->argl[3]);
#undef WT_IS
	return 0;
}

/* a write on a write-through collection */
static int wt_gate(struct up_col *uc, const char *const *keys,
		const size_t *kl, int nkeys, int verdict, struct pc_upg *g,
		const struct pc_upfw *fw)
{
	struct up_wjob *j;
	int i, any = 0;

	if (verdict == PC_UPV_WT) {
		/* the re-run: the answer is the master's, and the worker
		 * already made the fleet hold what Redis holds */
		struct up_done *d = wt_cur;

		wt_cur = NULL;
		if (!d) {
			g->err = "upstream: the write-through's answer was lost";
			return PC_UPG_ANSWERED;
		}
		if (d->wst == UPW_R_ERR) {
			g->err = d->val ? d->val : "upstream: the write-through failed";
			return PC_UPG_ANSWERED;
		}
		g->done = 1;
		g->raw = d->val;
		g->rawlen = d->vlen;
		g->ival = d->ival;
		if (d->val && d->vlen > 1 && (d->val[0] == '-' || d->val[0] == '!')) {
			size_t n = d->vlen - 1;

			while (n && (d->val[n] == '\r' || d->val[n] == '\n'))
				n--;
			if (n >= sizeof wt_rerr_buf)
				n = sizeof wt_rerr_buf - 1;
			memcpy(wt_rerr_buf, d->val + 1, n);
			wt_rerr_buf[n] = 0;
			g->rerr = wt_rerr_buf;
		}
		return PC_UPG_ANSWERED;
	}
	if (!fw || fw->refuse) {
		g->err = fw && fw->refuse ? fw->refuse :
			"upstream_writes = through does not forward this command";
		if (fw && fw->what)
			wt_refused_note(uc, fw->what, fw->whatlen, g->err);
		else if (fw && fw->argc > 0)
			wt_refused_note(uc, fw->argv[0], fw->argl[0], g->err);
		else
			wt_refused_note(uc, NULL, 0, g->err);
		return PC_UPG_ANSWERED;
	}
	if (!fw->unk) {
		for (i = 0; i < nkeys; i++)
			if (allowed(uc, keys[i], kl[i]))
				any++;
		if (!any)
			return PC_UPG_PROCEED;     /* not the upstream's keys: here */
		if (any < nkeys) {
			/* sent whole it would write the keys outside the prefixes at Redis */
			g->err = "upstream_writes = through: this command mixes keys "
				"inside and outside upstream_prefixes - send them apart";
			wt_refused_note(uc, fw->argc > 0 ? fw->argv[0] : NULL,
				fw->argc > 0 ? fw->argl[0] : 0, g->err);
			return PC_UPG_ANSWERED;
		}
	}
	if (wt_too_big(fw)) {
		g->err = "value too large";        /* as on any collection */
		wt_refused_note(uc, fw->what ? fw->what : fw->argv[0],
			fw->what ? fw->whatlen : fw->argl[0], g->err);
		return PC_UPG_ANSWERED;
	}
	if (fw->json && __atomic_load_n(&uc->w_json, __ATOMIC_RELAXED) == 0) {
		/* known to have no RedisJSON: refused here, no round trip */
		ST_ADD(uc->wt_json_refused, 1);
		g->err = "upstream: the master has no RedisJSON - JSON writes are "
			"not forwarded";
		wt_err_add(uc, "refused", fw->argc > 0 ? fw->argv[0] : NULL,
			fw->argc > 0 ? fw->argl[0] : 0, NULL, 0, g->err,
			strlen(g->err));
		return PC_UPG_ANSWERED;
	}
	j = wt_job_new(fw);
	if (!j) {
		g->err = "upstream: out of memory parking the write";
		return PC_UPG_ANSWERED;
	}
	j->worker = pc_worker_id();
	j->id = __atomic_fetch_add(&next_id, 1, __ATOMIC_RELAXED);
	if (!j->id)
		j->id = __atomic_fetch_add(&next_id, 1, __ATOMIC_RELAXED);
	g->req = j->id;
	/* the completion is drained on this worker, busy until the door has
	 * parked the request: it cannot arrive first */
	pthread_mutex_lock(&uc->mx);
	if (uc->wq_n + __atomic_load_n(&uc->w_inflight, __ATOMIC_RELAXED) >=
	    uc->wq_max) {
		/* past upstream_write_queue: refused now, certainly not applied, instead of
		 * parked behind a slow master */
		static __thread char qmsg[160];

		pthread_mutex_unlock(&uc->mx);
		snprintf(qmsg, sizeof qmsg, "upstream: the write-through queue is "
			"full (%d waiting for the master) - not applied", uc->wq_max);
		ST_ADD(uc->wt_qfull, 1);
		wt_err_add(uc, "refused", fw->argc > 0 ? fw->argv[0] : NULL,
			fw->argc > 0 ? fw->argl[0] : 0, NULL, 0, qmsg, strlen(qmsg));
		wt_job_free(j);
		g->req = 0;
		g->err = qmsg;
		return PC_UPG_ANSWERED;
	}
	wt_queue(uc, j);
	pthread_mutex_unlock(&uc->mx);
	ST_ADD(uc->held, 1);
	return PC_UPG_HELD;
}

/* is @fw a write the forward plane carries as one of its ops (SET [NX|XX] [EX], DEL, INCRBY/DECRBY,
 * EXPIRE, PERSIST)?  Hash, JSON and MSET writes run through where the client is */
static int fw_plane_op(const struct pc_upfw *fw)
{
	static const char *const ops[] = { "SET", "DEL", "INCRBY", "DECRBY",
		"EXPIRE", "PERSIST" };
	size_t i;

	if (fw->argc < 2 || fw->json)
		return 0;
	for (i = 0; i < sizeof ops / sizeof *ops; i++)
		if (fw->argl[0] == strlen(ops[i]) &&
		    !strncasecmp(fw->argv[0], ops[i], fw->argl[0]))
			return 1;
	return 0;
}

int pc_upstream_gate_fw(pcache_htable_t *ht, const char *col, size_t collen,
		int cls, int del, const char *const *keys, const size_t *kl,
		int nkeys, int verdict, struct pc_upg *g, const struct pc_upfw *fw)
{
	struct up_col *uc;

	memset(g, 0, sizeof *g);
	lost_uc = NULL;                    /* armed again by the door after a read */
	relay_drop();                      /* one re-run's, never the next command's */
	if (rl_cur && verdict != PC_UPV_NONE) {
		rl_live = rl_cur;
		rl_cur = NULL;
		pcache_ht_set_relay(ht, rl_live);
	}
	if (!ncols)
		return PC_UPG_PROCEED;
	uc = col_of(col, collen);
	if (uc && uc->through && verdict != PC_UPV_WT && fw && !fw->refuse &&
	    !fw->unk && nkeys == 1 && fw_plane_op(fw) && pc_store_shard_enabled(ht) &&
	    pc_cluster_enabled() && pc_shard_owner(col, collen, keys[0], kl[0]) != 0)
		/* in shard mode the OWNER runs the write-through: the op forwards as every write
		 * does and the owner's handle_fwd_op hands it to pc_upstream_fwd_through */
		return PC_UPG_PROCEED;
	if (uc && uc->through && (verdict == PC_UPV_WT || (fw && fw->unk) ||
	    cls == UPC_MUTATE || cls == UPC_PLAIN || del))
		return wt_gate(uc, keys, kl, nkeys, verdict, g, fw);
	return gate_rt(ht, col, collen, cls, del, keys, kl, nkeys, verdict, g);
}

int pc_upstream_gate(pcache_htable_t *ht, const char *col, size_t collen,
		int cls, int del, const char *const *keys, const size_t *kl,
		int nkeys, int verdict, struct pc_upg *g)
{
	return pc_upstream_gate_fw(ht, col, collen, cls, del, keys, kl, nkeys,
		verdict, g, NULL);
}

int pc_upstream_binds(const char *col, size_t collen)
{
	int i;

	for (i = 0; i < ncols; i++) {
		if (up_cols[i].nlen == collen &&
		    !memcmp(up_cols[i].name, col, collen))
			return 1;
		if (up_cols[i].nflen == collen &&
		    !memcmp(up_cols[i].nf, col, collen))
			return 2;
	}
	return 0;
}

unsigned int pc_upstream_copy_exp(const char *col, size_t collen,
		unsigned int ttl)
{
	unsigned int e;

	if (!ttl)
		return 0;
	if (!ncols || pc_upstream_binds(col, collen) != 1)
		return get_ticks() + ttl;
	e = get_ticks() + ttl - 1;
	return e ? e : 1;                  /* 0 is "never" */
}

int pc_upstream_through(const char *col, size_t collen)
{
	struct up_col *uc = ncols ? col_of(col, collen) : NULL;

	return uc && uc->through;
}

/* a peer's record of a through collection is Redis's by construction (its author stored it after
 * Redis confirmed), so it is marked "t" here on arrival, passively and with the record's version */
void pc_upstream_note_copy(const char *col, size_t collen, const char *k,
		size_t kl, unsigned int exp, unsigned long long ver)
{
	struct up_col *uc = ncols ? col_of(col, collen) : NULL;
	pcache_htable_t *nf;
	str key, v;
	int rc;

	if (!uc || !uc->through || kl > INT_MAX || !allowed(uc, k, kl))
		return;
	nf = pc_store_find(uc->nf, uc->nflen);
	if (!nf)
		return;
	key.s = (char *)k;
	key.len = (int)kl;
	v.s = "t";
	v.len = 1;
	sh_remove(uc, &key);
	rc = pcache_ht_store_ver(nf, &key, &v, exp, PCACHE_F_PASSIVE, ver);
	if (rc == 0)
		ST_ADD(uc->copies_marked, 1);
	else if (rc == PCACHE_E_OLDER)
		/* the author's mark - written after the record, so newer -
		 * came in first: the copy is marked already, by that */
		ST_ADD(uc->copies_premarked, 1);
}

int pc_upstream_mark_held(const char *col, size_t collen, const char *k,
		size_t kl)
{
	pcache_htable_t *ht;
	str key;
	int i;

	for (i = 0; i < ncols; i++)
		if (up_cols[i].nflen == collen && !memcmp(up_cols[i].nf, col, collen))
			break;
	if (i == ncols || kl > INT_MAX ||
	    !(ht = pc_store_find(up_cols[i].name, up_cols[i].nlen)))
		return 0;
	key.s = (char *)k;
	key.len = (int)kl;
	return pcache_ht_probe_main(ht, &key, NULL) == 0;
}

int pc_upstream_allowed(const char *col, size_t collen, const char *k,
		size_t kl)
{
	struct up_col *uc = ncols ? col_of(col, collen) : NULL;

	return uc && allowed(uc, k, kl);
}

int pc_upstream_resp_pass(const char *col, size_t collen, char *const *argv,
		const size_t *argl, int nargs, struct pc_jw *out, void *conn)
{
	struct up_col *uc = ncols ? col_of(col, collen) : NULL;
	struct pc_upfw fw;
	struct pc_upg g;
	int rc;

	if (!uc || !uc->through || !uc->unknown_pass || nargs < 1 || !conn)
		return PC_UPG_PROCEED;
	memset(&fw, 0, sizeof fw);
	fw.argc = nargs;
	fw.argv = (const char *const *)argv;
	fw.argl = argl;
	fw.unk = 1;
	memset(&g, 0, sizeof g);
	rc = wt_gate(uc, NULL, NULL, 0, pc_conn_upstream_verdict(conn), &g, &fw);
	if (rc == PC_UPG_HELD)
		pc_conn_upstream_hold(conn, g.req);
	else if (rc == PC_UPG_ANSWERED)
		resp_answer(out, &g);
	return rc;
}

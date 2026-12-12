/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upwriter.c - the writer: one thread and RESP2 connection per collection send the queued
 * writes to the master, pipelined, and read back what Redis holds; the workers apply it */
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
#include "upfcmp.h"
#include "upfill.h"
#include "upwgate.h"
#include "upwriter.h"

/* ---- the writer --------------------------------------------------------- */

/* a write whose deadline went (all but a quarter) while it queued */
#define WT_EXPIRED_MSG "upstream: the write waited too long for the master " \
	"(under a quarter of upstream_timeout_ms left) - not applied"

/* the commands after a job's first - @n2 of its trailing ones, then the
 * read-back of every key */
static int wt_send_rest(struct uconn *c, long long dl,
		const struct up_wjob *j, const int *kidx, int nk, int n2)
{
	int k;

	for (k = 0; k < n2; k++)
		if (send_cmd(c, dl, j->argc2, (const char *const *)j->argv +
		        j->argc + k * j->argc2, j->argl + j->argc + k * j->argc2) != 0)
			return -1;
	for (k = 0; k < nk; k++)
		if (rb_send(c, dl, j->argv[kidx[k]], j->argl[kidx[k]],
		        j->guess) != 0)
			return -1;
	return 0;
}

/* a job with trailing commands sends them only after its first command's answer (an EXPIRE only
 * where the NX applied, the write did not fail): never pipelined behind or ahead of another job */
#define WT_EARLY(j) ((j)->n2)

/* a job that waited (almost) its whole deadline in the queue is not sent, so certainly not applied
 * (sent with a few ms left it would time out, and the next behind it).  1 failed here, 0 it may go */
static int wt_expired(struct up_col *uc, struct up_wjob *j, long long now)
{
	if (j->t0 + uc->timeout_ms - now >= wt_need_ms(uc))
		return 0;
	ST_ADD(uc->wt_qexpired, 1);
	wt_fail(uc, j, WT_EXPIRED_MSG);
	return 1;
}

/* a job's commands on the wire: its first, then (unless it waits for the first's answer) the
 * trailing ones and the read-backs.  0, or -1 the connection failed (how much went out is unknown) */
static int wt_put(struct uconn *c, const struct up_wjob *j, const int *kidx,
		int nk, long long dl)
{
	if (send_cmd(c, dl, j->argc, (const char *const *)j->argv, j->argl) != 0)
		return -1;
	if (!WT_EARLY(j) && wt_send_rest(c, dl, j, kidx, nk, j->n2) != 0)
		return -1;
	return 0;
}

#define WT_GET_DEMOTED -4              /* READONLY: the master stepped down */
#define WT_GET_MOVED   -5              /* MOVED: not applied, not answered */
#define WT_MOVED_MSG "upstream: the Redis Cluster moved the key's slot - write not applied, retry"

/* the replies of a job sent behind its first, which said MOVED - each says it too */
static int wt_skip(struct uconn *c, long long dl, const struct up_wjob *j, int nk)
{
	struct rv v;
	int n = WT_EARLY(j) ? 0 : j->n2, k, rc;

	if (!WT_EARLY(j))
		for (k = 0; k < nk; k++)
			n += j->guess == UPWG_GONE ? 2 : 3;
	for (k = 0; k < n; k++) {
		if ((rc = read_reply(c, &v, dl)) != 0)
			return rc;
		rv_free(&v);
	}
	return 0;
}

/* keys @k.. of a write whose read-back of key @k was over the ceiling: Redis's, released (the
 * replies after it are not read).  0, -1 no memory */
static int rb_release_rest(struct up_rb *rb, int k, int nk, const struct up_wjob *j,
		const int *kidx)
{
	for (; k < nk; k++) {
		size_t kl = j->argl[kidx[k]];

		free(rb[k].key);
		free(rb[k].val);
		memset(&rb[k], 0, sizeof rb[k]);
		rb[k].what = UPRB_RELEASE;
		if (!(rb[k].key = malloc(kl ? kl : 1)))
			return -1;
		memcpy(rb[k].key, j->argv[kidx[k]], kl);
		rb[k].klen = kl;
	}
	return 0;
}

/* a sent job's answer: its replies read in order, the fleet told, the client answered.  0, or <0
 * the job failed here and the connection is closed (WT_GET_DEMOTED: it answered READONLY) */
static int wt_get(struct up_col *uc, struct uconn *c, struct up_wjob *j,
		const int *kidx, int nk)
{
	long long dl = j->t0 + uc->timeout_ms;     /* from the queueing */
	struct up_rb *rb = NULL;
	struct wbuf out = { NULL, 0, 0 };
	struct rv v, v2;
	size_t sp = 0, ep = 0;
	long long ival;
	int rc, k, isnil, iserr, big = 0;
	/* the trailing EXPIRE / PERSIST waits for its first command's answer */
	int n2 = j->n2, early = WT_EARLY(j);
	char em[160];
	size_t eml = 0;

	if ((rc = read_reply_span(c, &v, dl, &sp, &ep)) != 0)
		goto io_rc;
	/* the reply as it came - copied NOW, the next read may move it */
	if (wb_put(&out, c->buf + sp, ep - sp) != 0) {
		rv_free(&v);
		goto io;
	}
	iserr = v.t == '-' || v.t == '!';
	isnil = v.t == '_';
	ival = reply_ival(&v);
	if (iserr) {                       /* its text, for the stats */
		eml = v.s ? (v.len < sizeof em ? v.len : sizeof em) : 0;
		if (eml)
			memcpy(em, v.s, eml);
	}
	if (iserr && v.s && v.len >= 8 && !strncmp(v.s, "READONLY", 8)) {
		/* the master was demoted: looked for again (rate-limited) */
		rv_free(&v);
		free(out.p);
		LM_WARN("collection '%s': %s answers READONLY - it is no longer "
			"the master\n", uc->name, c->s->addr);
		if (uc->cluster)
			cl_kick(uc);
		wt_fail(uc, j, "upstream: the master stepped down - write not "
			"applied, retry");
		uc_close(c);
		__atomic_store_n(&uc->w_master, -1, __ATOMIC_RELAXED);
		__atomic_store_n(&uc->w_state, UPWS_DOWN, __ATOMIC_RELAXED);
		return WT_GET_DEMOTED;
	}
	if (iserr && uc->cluster && v.s && ((v.len > 6 && !strncmp(v.s, "MOVED ", 6)) ||
	    (v.len > 4 && !strncmp(v.s, "ASK ", 4)))) {
		/* not applied: the slot is another node's (re-run once there), or migrating
		 * (refused: its re-run would need ASKING before every command) */
		char t[160], *sp, *col;
		int ask = v.s[0] == 'A';

		snprintf(t, sizeof t, "%.*s", (int)(v.len < sizeof t - 1 ? v.len : sizeof t - 1),
			v.s);
		rv_free(&v);
		free(out.p);
		if ((rc = wt_skip(c, dl, j, nk)) != 0) {
			uc_close(c);
			wt_fail(uc, j, "upstream: the connection to the master failed - write not "
				"applied (the Redis Cluster moved the key's slot)");
			return rc;
		}
		cl_kick(uc);
		ST_ADD(uc->cl_moved, 1);
		sp = strchr(t, ' ') ? strchr(strchr(t, ' ') + 1, ' ') : NULL;
		col = sp ? strrchr(sp + 1, ':') : NULL;
		if (ask || j->moved || !col || (size_t)(col - sp - 1) >= sizeof j->mhost ||
		    atoi(col + 1) <= 0 || atoi(col + 1) > 65535 ||
		    (col == sp + 1 && strlen(c->s->host) >= sizeof j->mhost)) {
			wt_fail(uc, j, ask ? "upstream: the key's slot is migrating in the Redis "
				"Cluster - write not applied, retry" : "upstream: the Redis Cluster "
				"moved the key's slot again - write not applied, retry");
			return 0;
		}
		*col = 0;
		snprintf(j->mhost, sizeof j->mhost, "%.63s", col == sp + 1 ? c->s->host : sp + 1);
		j->mport = atoi(col + 1);
		j->moved = 1;
		return WT_GET_MOVED;
	}
	if (iserr && j->json && v.s && v.len >= 15 &&
	    !strncmp(v.s, "ERR unknown command", 19 <= v.len ? 19 : v.len)) {
		/* the refusal is the evidence: no RedisJSON there now */
		if (__atomic_exchange_n(&uc->w_json, 0, __ATOMIC_RELAXED) != 0)
			LM_WARN("collection '%s': the master %s refused a JSON "
				"command as unknown - JSON writes are refused until "
				"it has RedisJSON\n", uc->name, c->s->addr);
	}
	rv_free(&v);
	if (early) {
		/* only where the first applied: a value Redis kept keeps Redis's expiry */
		if (iserr || isnil)
			n2 = 0;
		if (wt_send_rest(c, dl, j, kidx, nk, n2) != 0)
			goto io;
	}
	for (k = 0; k < n2; k++) {
		if ((rc = read_reply(c, &v2, dl)) != 0)
			goto io_rc;
		if ((v2.t == '-' || v2.t == '!') && v2.s)
			/* the first applied, its trailing EXPIRE or PERSIST refused */
			wt_err_add(uc, "redis", j->argv[0], j->argl[0], NULL, 0,
				v2.s, v2.len);
		rv_free(&v2);
	}
	if (nk) {
		rb = calloc((size_t)nk, sizeof *rb);
		if (!rb)
			goto io;                   /* replies unread: reconnect */
	}
	for (k = 0; k < nk; k++)
		if ((rc = rb_read(c, dl, j->argv[kidx[k]], j->argl[kidx[k]],
		        j->guess, &rb[k])) != 0) {
			if (rc != -3 || rb_release_rest(rb, k, nk, j, kidx) != 0)
				goto io_rc;
			big = 1;                   /* the rest unread: answered, then closed */
			break;
		}
	if (j->upfill) {
		ST_ADD(*(iserr ? &uc->upf_errors : isnil ? &uc->upf_kept :
			&uc->upf_written), 1);
		if (!iserr && isnil) {             /* compared on the sweep's thread */
			if (nk == 1 && rb[0].key)
				upf_handoff(uc, j, &rb[0]);
			else
				ST_ADD(uc->upf_uncompared, 1);
		}
		ST_ADD(uc->upf_answered, 1);
	}
	if (iserr || (isnil && !j->upfill && !j->unk)) {
		/* refused or not applied: the fleet keeps what it had - but an upfill's NX that
		 * Redis declined reads the key back all the same: Redis's value wins.  A passed
		 * command's nil may be an old value (GETSET): its read-back stands */
		rb_free(rb, nk);
		rb = NULL;
		nk = 0;
		if (iserr)
			ST_ADD(uc->wt_rerr, 1);
		else
			ST_ADD(uc->wt_nil, 1);
	} else {
		ST_ADD(*(isnil ? &uc->wt_nil : &uc->wt_ok), 1);
		for (k = 0; k < nk; k++)
			ST_ADD(*(rb[k].what == UPRB_VALUE ? &uc->wt_rb_value :
				rb[k].what == UPRB_GONE ? &uc->wt_rb_gone :
				&uc->wt_rb_release), 1);
	}
	ST_ADD(uc->wt_us_sum, (unsigned long long)(now_us() - j->tq));
	ST_ADD(uc->wt_n, 1);
	wt_note(uc, j, iserr ? WC_RERR : isnil ? WC_NIL : WC_OK, em, eml);
	wt_finish(uc, j, UPW_R_DONE, out.p, out.n, ival, rb, nk);
	free(out.p);
	if (big) {
		uc_close(c);
		return -1;
	}
	return 0;
io:
	rc = -1;
io_rc:
	rb_free(rb, nk);
	free(out.p);
	if (rc == -2)
		ST_ADD(uc->wt_timeouts, 1);
	if (rc == -3)
		wt_fail(uc, j, "upstream: the reply is larger than "
			"upstream_pass_max_kb - not passed");
	else
		wt_fail(uc, j, rc == -2 ? "upstream: the write-through timed out - "
			"it may or may not have been applied" : "upstream: the "
			"connection to the master failed - the write may or may not "
			"have been applied");
	uc_close(c);
	return -1;
}

/* one job alone: the quarter rule, its commands, its answer.  0, or -1 the
 * connection failed (the job answered) */
int wt_run(struct up_col *uc, struct uconn *c, struct up_wjob *j,
		const int *kidx, int nk)
{
	if (wt_expired(uc, j, now_ms()))
		return 0;
	if (wt_put(c, j, kidx, nk, j->t0 + uc->timeout_ms) != 0) {
		wt_fail(uc, j, "upstream: the connection to the master failed - "
			"the write may or may not have been applied");
		uc_close(c);
		return -1;
	}
	ST_ADD(uc->wt_fwd, 1);
	{
		int rc = wt_get(uc, c, j, kidx, nk);

		return rc == WT_GET_MOVED ? rc : rc < 0 ? -1 : 0;
	}
}

/* a run of plain jobs pipelined, then the answers in order: per-key order holds (one connection) and
 * the run costs one round trip.  0, or -1 the connection failed (every job answered) */
static int wt_pipe(struct up_col *uc, struct uconn *c, struct up_wjob **js,
		int n)
{
	long long now = now_ms();
	int i, lim = n, dead = 0, sent = 0;
	char *go = calloc((size_t)n, 1);   /* 1: on the wire */

	if (!go) {
		for (i = 0; i < n; i++)
			wt_fail(uc, js[i], "upstream: out of memory - write not "
				"applied");
		return 0;
	}
	for (i = 0; i < n; i++) {
		if (wt_expired(uc, js[i], now))
			continue;
		if (wt_put(c, js[i], js[i]->kidx, js[i]->nkeys,
		        js[i]->t0 + uc->timeout_ms) != 0) {
			wt_fail(uc, js[i], "upstream: the connection to the master "
				"failed - the write may or may not have been applied");
			lim = i;                   /* the answers before it may come */
			break;
		}
		ST_ADD(uc->wt_fwd, 1);
		go[i] = 1;
		sent++;
	}
	for (i = lim + 1; i < n; i++)
		wt_fail(uc, js[i], "upstream: the connection to the master failed "
			"- write not applied (never sent)");
	if (sent > 1)
		ST_ADD(uc->wt_pipelined, (unsigned long long)sent);
	for (i = 0; i < lim; i++) {
		int k;

		if (!go[i])
			continue;
		if (dead || c->fd < 0) {
			/* an answer before it failed, or the send side closed */
			wt_fail(uc, js[i], dead == WT_GET_DEMOTED ? "upstream: the "
				"master stepped down - write not applied, retry" :
				"upstream: the connection to the master failed - the "
				"write may or may not have been applied");
			if (!dead)
				dead = -1;
			continue;
		}
		k = wt_get(uc, c, js[i], js[i]->kidx, js[i]->nkeys);
		if (k < 0 && k != WT_GET_MOVED)
			dead = k;                  /* it answered; the conn is closed */
	}
	free(go);
	if (dead || lim < n) {
		uc_close(c);
		return -1;
	}
	return 0;
}

/* the master of a job's slot: its index, -1 none known, -2 no shard serves the slot, -3 its keys
 * are in different slots (Redis would answer CROSSSLOT) */
static int wr_slot_master(struct up_col *uc, const struct up_wjob *j)
{
	int k, slot = -1, m = -1;

	for (k = 0; k < j->nkeys; k++) {
		int sl = pc_key_slot(j->argv[j->kidx[k]], j->argl[j->kidx[k]]);

		if (slot >= 0 && sl != slot)
			return -3;
		slot = sl;
	}
	if (slot < 0)
		return -1;
	pthread_mutex_lock(&uc->mx);
	if (uc->cmap) {
		unsigned char sh = uc->cmap->sh[slot];

		m = sh == UP_NOSHARD ? -2 : uc->cmap->master[sh];
	}
	pthread_mutex_unlock(&uc->mx);
	return m;
}

/* the writer's connection to master @m, opened when first needed; NULL unreachable, or no longer
 * a master (the map asked again) */
static struct uconn *wr_conn(struct up_col *uc, struct uconn *wc, int m)
{
	struct uconn *c = &wc[m];

	if (c->uc && c->fd >= 0 &&
	    c->incarn != __atomic_load_n(&uc->srv[m].incarn, __ATOMIC_ACQUIRE))
		uc_close(c);                   /* the slot took another address */
	if (c->uc && c->fd >= 0)
		return c;
	if (!c->uc) {
		c->uc = uc;
		c->s = &uc->srv[m];
		c->fd = -1;
		c->wr = 1;
		c->wcred = 1;
	}
	/* one that failed lately fails fast (a dead host's timeout once a second, not once a job) and
	 * the map is asked again: its slots may have a new master */
	if (c->backoff_until && now_ms() < c->backoff_until)
		return NULL;
	if (uc_connect(c, now_ms() + uc->timeout_ms) != 0 ||
	    __atomic_load_n(&uc->srv[m].role, __ATOMIC_RELAXED) != UPR_MASTER) {
		uc_close(c);
		c->backoff_until = now_ms() + 1000;
		cl_kick(uc);
		return NULL;
	}
	c->backoff_until = 0;
	if (__atomic_load_n(&uc->w_json, __ATOMIC_RELAXED) <= 0) {
		int js = wt_json_check(c);

		if (js < 0) {
			uc_close(c);
			return NULL;
		}
		__atomic_store_n(&uc->w_json, js, __ATOMIC_RELAXED);
	}
	__atomic_store_n(&uc->w_state, UPWS_OK, __ATOMIC_RELAXED);
	return c;
}

/* RedisJSON asked again on the open master connections while it is missing: one answer
 * that has it lets JSON writes through again */
static void wr_json_recheck(struct up_col *uc, struct uconn *wc)
{
	int m, n = srv_n(uc);

	for (m = 0; m < n; m++) {
		struct uconn *c = &wc[m];
		int js;

		if (!c->uc || c->fd < 0)
			continue;
		js = wt_json_check(c);
		if (js < 0)
			uc_close(c);
		else if (js > 0) {
			__atomic_store_n(&uc->w_json, 1, __ATOMIC_RELAXED);
			LM_NOTICE("collection '%s': the master %s has RedisJSON now - JSON "
				"writes are forwarded\n", uc->name, c->s->addr);
			return;
		}
	}
}

/* a job a MOVED sent back, run once on the node it names */
static void wr_moved(struct up_col *uc, struct uconn *wc, struct up_wjob *j)
{
	int k = cl_redirect_to(uc, j->mhost, j->mport);
	struct uconn *c = k >= 0 ? wr_conn(uc, wc, k) : NULL;

	j->moved = 2;
	if (k < 0) {
		wt_fail(uc, j, "upstream: the Redis Cluster moved the key's slot to a node its "
			"map does not list yet - write not applied, retry");
		return;
	}
	if (!c) {
		wt_fail(uc, j, "upstream: the node the Redis Cluster moved the key's slot "
			"to is not reachable - write not applied");
		return;
	}
	(void)wt_run(uc, c, j, j->kidx, j->nkeys);
}

/* a batch for a Redis Cluster: each job to its slot's master over that master's own connection,
 * one master's run of plain jobs pipelined, the MOVED ones re-run once where it says */
static void wr_cluster(struct up_col *uc, struct up_wjob **batch, int nb, struct uconn *wc)
{
	int tgt[WT_BATCH], i, k;

	for (i = 0; i < nb; i++)
		tgt[i] = batch[i]->unk ? -4 : wr_slot_master(uc, batch[i]);
	for (i = 0; i < nb; i++) {
		struct up_wjob *j = batch[i];
		int n = 1, json = __atomic_load_n(&uc->w_json, __ATOMIC_RELAXED);
		struct uconn *c;

		__atomic_store_n(&uc->w_inflight, nb - i, __ATOMIC_RELAXED);
		if (tgt[i] < 0) {
			if (tgt[i] == -1 || tgt[i] == -2) {
				__atomic_store_n(&uc->w_state, UPWS_NOMASTER, __ATOMIC_RELAXED);
				cl_kick(uc);           /* nothing sent, so no MOVED will ask */
			}
			wt_fail(uc, j, tgt[i] == -4 ? "upstream: a command perfcached does not "
				"know is not passed to a Redis Cluster" : tgt[i] == -3 ?
				"upstream: CROSSSLOT the keys of this write are in different slots "
				"of the Redis Cluster - not applied" : tgt[i] == -2 ? "upstream: no "
				"node of the Redis Cluster serves the key's slot - write not applied"
				: "upstream: no master known for the key's slot - write not applied");
			wt_job_free(j);
			continue;
		}
		if (j->json && !json) {
			ST_ADD(uc->wt_json_refused, 1);
			wt_fail(uc, j, "upstream: the Redis Cluster has no RedisJSON - JSON "
				"writes are not forwarded");
			wt_job_free(j);
			continue;
		}
		if (!(c = wr_conn(uc, wc, tgt[i]))) {
			char msg[200];

			snprintf(msg, sizeof msg, "upstream: %.80s, the master of the key's slot, "
				"is not reachable - write not applied", uc->srv[tgt[i]].addr);
			__atomic_store_n(&uc->w_state, UPWS_DOWN, __ATOMIC_RELAXED);
			wt_fail(uc, j, msg);
			wt_job_free(j);
			continue;
		}
		while (i + n < nb && tgt[i + n] == tgt[i] && !WT_EARLY(j) &&
		       !WT_EARLY(batch[i + n]) && !(batch[i + n]->json && !json))
			n++;
		if (n > 1)
			(void)wt_pipe(uc, c, batch + i, n);
		else
			(void)wt_run(uc, c, j, j->kidx, j->nkeys);
		for (k = 0; k < n; k++) {
			if (batch[i + k]->moved == 1)
				wr_moved(uc, wc, batch[i + k]);
			wt_job_free(batch[i + k]);
		}
		i += n - 1;
	}
}

/* on the worker that queued the write, before its command answers: the fleet holds what Redis
 * holds (a value as its record, gone as gone with a short no-fall cover, other types left to Redis) */
void wt_apply(struct up_col *uc, const struct up_done *d)
{
	pcache_htable_t *ht = pc_store_find(uc->name, uc->nlen);
	pcache_htable_t *nf = pc_store_find(uc->nf, uc->nflen);
	int i;

	if (!ht)
		return;
	for (i = 0; i < d->nrb; i++) {
		const struct up_rb *r = &d->rb[i];
		str k;

		uint64_t oh = 0;
		pthread_mutex_t *om = NULL;

		if (!r->key)
			continue;
		k.s = r->key;
		k.len = (int)r->klen;
		/* a read-back older than the newest applied for this key (another worker applied
		 * a later write first) is not applied */
		if (uc->order && d->wseq) {
			struct up_order *o;

			oh = echo_hash(r->key, r->klen);
			om = &uc->order_mx[oh % UP_ORDER_LOCKS];
			o = &uc->order[oh % UP_ORDER_N];
			pthread_mutex_lock(om);
			if (o->h == oh && o->seq > d->wseq) {
				pthread_mutex_unlock(om);
				ST_ADD(uc->wt_stale, 1);
				continue;
			}
			o->h = oh;
			o->seq = d->wseq;
		}
		if (r->what == UPRB_VALUE) {
			/* the record lands BEFORE the copies go, so a read on another worker
			 * finds the one or the other, never neither */
			if (pc_verb_store_local(ht, &k, r->val, r->vlen, r->exp,
			        r->fl) == 0) {
				nofall_put_m(uc, &k, r->exp, "t");
				echo_note(uc, k.s, (size_t)k.len);
				sh_remove(uc, &k);
			} else {
				/* not held (the arena full): an older copy must not answer for it */
				rm_begin(uc);
				sh_remove(uc, &k);
				pc_verb_remove_local(ht, &k);
				if (nf)
					pc_verb_remove_local(nf, &k);
				rm_end(uc);
			}
		} else if (r->what == UPRB_GONE) {
			long long cover = uc->max_lag_ms > 2000 ? uc->max_lag_ms : 2000;

			/* a delete's echo drops the "g" mark, and a read could reach a replica
			 * still holding the key: noted first, so that read goes to the master */
			echo_note(uc, k.s, (size_t)k.len);
			rm_begin(uc);
			sh_remove(uc, &k);
			pc_verb_remove_local(ht, &k);
			nofall_put_m(uc, &k, ttl_ticks(cover), "g");
			rm_end(uc);
		} else {
			rm_begin(uc);
			sh_remove(uc, &k);
			pc_verb_remove_local(ht, &k);
			if (nf)
				pc_verb_remove_local(nf, &k);
			rm_end(uc);
		}
		if (om)
			pthread_mutex_unlock(om);
	}
}

void *wr_main(void *arg)
{
	struct up_col *uc = arg;
	struct uconn c;
	struct uk_cache *uk = calloc(1, sizeof *uk);
	long long next_try = 0, backoff = 1000, next_role = 0, next_json = 0;
	long long next_own = 0;

	struct uconn *wc = calloc(PC_UP_MAX_SRV, sizeof *wc);   /* a master each */

	pc_qs_attach();                    /* the owned count walks the collection in a turn */
	memset(&c, 0, sizeof c);
	c.uc = uc;
	c.s = &uc->srv[0];
	c.fd = -1;
	c.wr = 1;
	c.wcred = 1;
	wt_is_writer = 1;                  /* its writes are counted by command */
	rv_max = (size_t)uc->pass_max;
#ifdef __linux__
	{
		char tn[16];

		snprintf(tn, sizeof tn, "pc-wr-%.9s", uc->name);
		prctl(PR_SET_NAME, (unsigned long)tn, 0, 0, 0);
	}
#endif
	for (;;) {
		struct up_wjob *batch[WT_BATCH];
		int nb = 0, i;
		long long now;

		pthread_mutex_lock(&uc->mx);
		if (!uc->wq_head && !uc->stop) {
			struct timespec ts;

			clock_gettime(CLOCK_REALTIME, &ts);
			ts.tv_sec += 1;
			pthread_cond_timedwait(&uc->wcv, &uc->mx, &ts);
		}
		if (uc->stop) {
			pthread_mutex_unlock(&uc->mx);
			break;
		}
		{
			/* this thread's CPU, once a loop (once a second idle, once a batch
			 * busy); stats show its share of five minutes */
			struct timespec tc;

			if (clock_gettime(CLOCK_THREAD_CPUTIME_ID, &tc) == 0)
				__atomic_store_n(&uc->wt_cpu_us,
					(unsigned long long)tc.tv_sec * 1000000ULL +
					(unsigned long long)tc.tv_nsec / 1000ULL,
					__ATOMIC_RELAXED);
		}
		while (uc->wq_head && nb < WT_BATCH) {
			batch[nb++] = uc->wq_head;
			uc->wq_head = uc->wq_head->next;
			uc->wq_n--;
		}
		/* still waiting for the master, so still under the bound */
		__atomic_store_n(&uc->w_inflight, nb, __ATOMIC_RELAXED);
		if (!uc->wq_head)
			uc->wq_tail = NULL;
		pthread_mutex_unlock(&uc->mx);

		now = now_ms();
		if (wc && __atomic_load_n(&uc->cluster, __ATOMIC_ACQUIRE)) {
			if (c.fd >= 0)
				uc_close(&c);
			if (now >= next_own) {
				next_own = now + wt_owned_ms();
				wt_count_owned(uc);
			}
			if (now >= next_json && !__atomic_load_n(&uc->w_json, __ATOMIC_RELAXED)) {
				next_json = now + WT_JSON_MS;
				wr_json_recheck(uc, wc);
			}
			wr_cluster(uc, batch, nb, wc);
			__atomic_store_n(&uc->w_inflight, 0, __ATOMIC_RELAXED);
			continue;
		}
		/* its master left the topology (or its slot took another address), or the
		 * sentinels name another */
		if (c.fd >= 0 && (__atomic_load_n(&c.s->gone, __ATOMIC_RELAXED) ||
		    c.incarn != __atomic_load_n(&c.s->incarn, __ATOMIC_ACQUIRE) ||
		    wt_sen_moved(uc, c.s))) {
			LM_WARN("collection '%s': %s is no longer the master (%s) - looking "
				"again\n", uc->name, c.peer, wt_sen_moved(uc, c.s) ?
				"the sentinels name another" : "gone from the topology");
			uc_close(&c);
			__atomic_store_n(&uc->w_master, -1, __ATOMIC_RELAXED);
			__atomic_store_n(&uc->w_state, UPWS_DOWN, __ATOMIC_RELAXED);
			next_try = 0;
		}
		/* the target: at the start, after a failure (backoff), and the
		 * master's ROLE every 10 s while connected */
		if (c.fd >= 0 && now >= next_role) {
			long long dl = now + uc->timeout_ms;

			next_role = now + WT_ROLE_MS;
			if (role_check(&c, dl) != 0 ||
			    __atomic_load_n(&c.s->role, __ATOMIC_RELAXED) != UPR_MASTER) {
				LM_WARN("collection '%s': %s is no longer the master "
					"(ROLE) - looking again\n", uc->name, c.s->addr);
				uc_close(&c);
				__atomic_store_n(&uc->w_master, -1, __ATOMIC_RELAXED);
				__atomic_store_n(&uc->w_state, UPWS_DOWN, __ATOMIC_RELAXED);
				next_try = 0;
			}
		}
		if (c.fd < 0 && now >= next_try) {
			if (wt_discover(uc, &c) == 0) {
				backoff = 1000;
				next_role = now_ms() + WT_ROLE_MS;
				next_json = now_ms() + WT_JSON_MS;
			} else {
				next_try = now_ms() + backoff;
				backoff = backoff * 2 > WT_BACKOFF_MAX ? WT_BACKOFF_MAX :
					backoff * 2;
			}
		}
		if (c.fd >= 0 && now >= next_json &&
		    !__atomic_load_n(&uc->w_json, __ATOMIC_RELAXED)) {
			int js = wt_json_check(&c);

			next_json = now + WT_JSON_MS;
			if (js > 0) {
				__atomic_store_n(&uc->w_json, 1, __ATOMIC_RELAXED);
				LM_NOTICE("collection '%s': the master %s has RedisJSON "
					"now - JSON writes are forwarded\n", uc->name,
					c.s->addr);
			} else if (js < 0)
				uc_close(&c);
		}
		if (now >= next_own) {
			/* the keys the fleet still owns here, for /stats */
			next_own = now + wt_owned_ms();
			wt_count_owned(uc);
		}
		for (i = 0; i < nb; i++) {
			struct up_wjob *j = batch[i];
			int rc, n = 1, k;

			__atomic_store_n(&uc->w_inflight, nb - i, __ATOMIC_RELAXED);

			/* the plain jobs that follow go with it in one round trip - not an unknown
			 * command, a waiting upfill, or a JSON write the master cannot take */
			while (c.fd >= 0 && i + n < nb && !j->unk && !WT_EARLY(j) &&
			       !batch[i + n]->unk && !WT_EARLY(batch[i + n]) &&
			       !(j->json && !__atomic_load_n(&uc->w_json,
			         __ATOMIC_RELAXED)) &&
			       !(batch[i + n]->json && !__atomic_load_n(&uc->w_json,
			         __ATOMIC_RELAXED)))
				n++;
			if (n > 1) {
				if (wt_pipe(uc, &c, batch + i, n) < 0) {
					next_try = 0;      /* looked for at once */
					__atomic_store_n(&uc->w_state, UPWS_DOWN,
						__ATOMIC_RELAXED);
					__atomic_store_n(&uc->w_master, -1,
						__ATOMIC_RELAXED);
				}
				for (k = 0; k < n; k++) {
					if (batch[i + k]->moved == 1)       /* MOVED, no map yet */
						wt_fail(uc, batch[i + k], WT_MOVED_MSG);
					wt_job_free(batch[i + k]);
				}
				i += n - 1;
				continue;
			}

			if (c.fd < 0) {
				char msg[200];

				/* behind a write that timed out and took the connection, the rest of
				 * the batch spent its deadline queueing: expired, not unreachable */
				if (wt_expired(uc, j, now_ms())) {
					wt_job_free(j);
					continue;
				}
				snprintf(msg, sizeof msg, "upstream: no master reachable "
					"for collection %.40s (%s) - write not applied", uc->name,
					upws_name[__atomic_load_n(&uc->w_state,
					__ATOMIC_RELAXED)]);
				wt_fail(uc, j, msg);
				wt_job_free(j);
				continue;
			}
			if (j->json && !__atomic_load_n(&uc->w_json, __ATOMIC_RELAXED)) {
				char msg[300];

				ST_ADD(uc->wt_json_refused, 1);
				snprintf(msg, sizeof msg, "upstream: the master %.200s has "
					"no RedisJSON - JSON writes are not forwarded",
					c.s->addr);
				wt_fail(uc, j, msg);
				wt_job_free(j);
				continue;
			}
			if (j->unk && !uk) {
				wt_fail(uc, j, "upstream: out of memory - the command is not "
					"passed");
				wt_job_free(j);
				continue;
			} else if (j->unk)
				rc = wt_unknown(uc, &c, uk, j);
			else
				rc = wt_run(uc, &c, j, j->kidx, j->nkeys);
			if (rc == WT_GET_MOVED) {          /* MOVED, no map yet */
				wt_fail(uc, j, WT_MOVED_MSG);
				rc = 0;
			}
			if (rc == 1)
				continue;          /* the pass reader has it */
			if (rc < 0 && c.fd >= 0 && j->unk)
				wt_fail(uc, j, "upstream: the connection to the master "
					"failed classing the command");
			if (rc < 0) {
				uc_close(&c);
				next_try = 0;      /* looked for at once - then backoff */
				__atomic_store_n(&uc->w_state, UPWS_DOWN, __ATOMIC_RELAXED);
				__atomic_store_n(&uc->w_master, -1, __ATOMIC_RELAXED);
			}
			wt_job_free(j);
		}
		__atomic_store_n(&uc->w_inflight, 0, __ATOMIC_RELAXED);
	}
	uc_close(&c);
	free(c.buf);
	free(uk);
	if (wc) {
		int m;

		for (m = 0; m < PC_UP_MAX_SRV; m++) {
			if (wc[m].uc)
				uc_close(&wc[m]);
			free(wc[m].buf);
		}
		free(wc);
	}
	return NULL;
}

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upwt.c - write-through's shared helpers: the job's notes, errors and finish, the master's
 * discovery, and the read-backs that make the fleet hold what Redis holds */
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

/* ---- write-through: a client write goes to the upstream's MASTER first (one writer thread and
 * RESP2 connection per collection), is read back, and the fleet holds what Redis holds ---- */

/* tests only: PERFCACHED_TEST_WT_OWNED_MS=<ms> walks that often */
long long wt_owned_ms(void)
{
	static long long ms = -1;

	if (ms < 0) {
		const char *e = getenv("PERFCACHED_TEST_WT_OWNED_MS");

		ms = e && atoll(e) > 0 ? atoll(e) : WT_OWNED_MS;
	}
	return ms;
}

int wb_put(struct wbuf *b, const void *p, size_t n)
{
	if (b->n + n > b->cap) {
		size_t nc = b->cap ? b->cap : 256;
		char *np;

		while (nc < b->n + n)
			nc *= 2;
		np = realloc(b->p, nc);
		if (!np)
			return -1;
		b->p = np;
		b->cap = nc;
	}
	memcpy(b->p + b->n, p, n);
	b->n += n;
	return 0;
}

/* set on the writer thread: only its writes are counted by command (the pass reader's are reads) */
__thread int wt_is_writer;

/* printable ASCII of @s[@n] into @d: the page and the log want neither control bytes nor
 * UTF-8 cut in half */
void wt_asc(char *d, size_t dn, const char *s, size_t n)
{
	size_t i;

	if (!s)
		n = 0;
	if (n >= dn)
		n = dn - 1;
	for (i = 0; i < n; i++)
		d[i] = s[i] >= 32 && s[i] < 127 ? s[i] : '?';
	d[n] = 0;
}

void wt_err_add(struct up_col *uc, const char *kind, const char *cmd,
		size_t cl, const char *key, size_t kl, const char *msg, size_t ml)
{
	struct wt_err *e;
	size_t i;

	pthread_mutex_lock(&uc->mx);
	e = &uc->werr[uc->werr_n++ % WT_NERR];
	e->at = (long long)time(NULL);
	snprintf(e->kind, sizeof e->kind, "%s", kind);
	wt_asc(e->cmd, sizeof e->cmd, cmd, cl);
	for (i = 0; e->cmd[i]; i++)
		e->cmd[i] = (char)tolower((unsigned char)e->cmd[i]);
	wt_asc(e->key, sizeof e->key, key, kl);
	while (ml && (msg[ml - 1] == '\r' || msg[ml - 1] == '\n'))
		ml--;
	wt_asc(e->msg, sizeof e->msg, msg, ml);
	pthread_mutex_unlock(&uc->mx);
}

/* the row of command @nm (case folded); the last row takes the rest */
static struct wt_cmd *wc_row(struct up_col *uc, const char *nm, size_t nl,
		int passed)
{
	char lc[24];
	int i, n = __atomic_load_n(&uc->nwcmd, __ATOMIC_ACQUIRE);
	struct wt_cmd *r;

	if (nl >= sizeof lc)
		nl = sizeof lc - 1;
	for (i = 0; i < (int)nl; i++)
		lc[i] = (char)tolower((unsigned char)nm[i]);
	lc[nl] = 0;
	for (i = 0; i < n; i++)
		if (!strcmp(uc->wcmd[i].name, lc))
			return &uc->wcmd[i];
	if (n == WT_NCMD)
		return &uc->wcmd[WT_NCMD - 1];
	r = &uc->wcmd[n];
	if (n == WT_NCMD - 1)
		strcpy(r->name, "other");
	else {
		memcpy(r->name, lc, nl + 1);
		r->passed = passed;
	}
	__atomic_store_n(&uc->nwcmd, n + 1, __ATOMIC_RELEASE);
	return r;
}

/* one write's outcome (WC_*), by its command, timed from its queueing
 * unless it failed; an error or a failure is also kept with its text */
void wt_note(struct up_col *uc, const struct up_wjob *j, int what,
		const char *msg, size_t ml)
{
	struct wt_cmd *r;
	const char *k = NULL;
	size_t kl = 0;
	long long us;

	if (!wt_is_writer || !j || j->argc < 1)
		return;
	r = wc_row(uc, j->argv[0], j->argl[0], j->unk);
	ST_ADD(r->c[what], 1);
	us = now_us() - j->tq;
	if (what != WC_FAIL && us >= 0) {
		ST_ADD(r->c[WC_US], (unsigned long long)us);
		ST_ADD(r->c[WC_TN], 1);
		pc_winmax_note(&uc->w_maxus, get_ticks(), (unsigned long long)us);
	}
	if (what != WC_RERR && what != WC_FAIL)
		return;
	if (j->nkeys > 0 && j->kidx) {
		k = j->argv[j->kidx[0]];
		kl = j->argl[j->kidx[0]];
	} else if (j->argc > 1) {
		k = j->argv[1];
		kl = j->argl[1];
	}
	wt_err_add(uc, what == WC_RERR ? "redis" : "failed", j->argv[0],
		j->argl[0], k, kl, msg, ml);
}

/* a write refused here, before any round trip: counted, and kept with
 * the client's command and why */
void wt_refused_note(struct up_col *uc, const char *what, size_t wl,
		const char *msg)
{
	ST_ADD(uc->wt_refused, 1);
	wt_err_add(uc, "refused", what ? what : "", what ? wl : 0, NULL, 0,
		msg, strlen(msg));
}

void pc_upstream_wt_refused(const char *col, size_t collen, const char *what,
		size_t wl, const char *msg)
{
	struct up_col *uc;

	if (!ncols)
		return;
	uc = col_of(col, collen);
	if (uc && uc->through)
		wt_refused_note(uc, what, wl, msg);
}

void wt_finish(struct up_col *uc, struct up_wjob *j, int wst,
		const char *val, size_t vlen, long long ival, struct up_rb *rb,
		int nrb)
{
	struct up_done d;

	memset(&d, 0, sizeof d);
	d.kind = UPD_WT;
	d.id = j->id;
	d.col = uc->idx;
	d.wseq = __atomic_add_fetch(&uc->wt_seq, 1, __ATOMIC_RELAXED);   /* the pass reader's too */
	d.fwd = j->fwd;                    /* the drain acks the asker */
	j->fwd = NULL;
	d.wst = wst;
	d.ival = ival;
	d.rb = rb;
	d.nrb = nrb;
	if (val) {
		d.val = malloc(vlen + 1);
		if (d.val) {
			memcpy(d.val, val, vlen);
			d.val[vlen] = 0;
			d.vlen = vlen;
		}
	}
	post_done(j->worker, &d);
}

void wt_fail(struct up_col *uc, struct up_wjob *j, const char *msg)
{
	ST_ADD(uc->wt_failed, 1);
	if (j->upfill) {
		ST_ADD(uc->upf_errors, 1);
		ST_ADD(uc->upf_answered, 1);
	}
	wt_note(uc, j, WC_FAIL, msg, strlen(msg));
	wt_finish(uc, j, UPW_R_ERR, msg, strlen(msg), 0, NULL, 0);
}

/* the time a write must have left to be sent: a quarter of upstream_timeout_ms, at least 5 ms */
long long wt_need_ms(const struct up_col *uc)
{
	long long need = uc->timeout_ms / 4;

	return need < 5 ? 5 : need;
}

void wt_job_free(struct up_wjob *j)
{
	if (j)
		free(j->fwd);                  /* a context not handed over */
	free(j);
}

static void wt_why(struct up_col *uc, const char *fmt, const char *a)
{
	pthread_mutex_lock(&uc->mx);
	snprintf(uc->w_why, sizeof uc->w_why, fmt, a);
	pthread_mutex_unlock(&uc->mx);
}

/* is @s's address the one a replica names as its master?  By name, then by
 * the addresses both resolve to (a replica names its master by IP) */
int same_host(const char *a, const char *b)
{
	struct addrinfo hints, *ra = NULL, *rb = NULL, *x, *y;
	int same = 0;

	if (!strcasecmp(a, b))
		return 1;
	memset(&hints, 0, sizeof hints);
	hints.ai_family = pc_resolve_family();     /* no AAAA without IPv6 */
	hints.ai_socktype = SOCK_STREAM;
	if (getaddrinfo(a, NULL, &hints, &ra) != 0)
		return 0;
	if (getaddrinfo(b, NULL, &hints, &rb) != 0) {
		freeaddrinfo(ra);
		return 0;
	}
	for (x = ra; x && !same; x = x->ai_next)
		for (y = rb; y && !same; y = y->ai_next)
			if (x->ai_family == y->ai_family &&
			    x->ai_addrlen == y->ai_addrlen) {
				pc_addr ax, ay;

				if (pc_addr_from_sa(&ax, x->ai_addr, x->ai_addrlen) == 0 &&
				    pc_addr_from_sa(&ay, y->ai_addr, y->ai_addrlen) == 0)
					same = pc_addr_eq_host(&ax, &ay);
			}
	freeaddrinfo(ra);
	freeaddrinfo(rb);
	return same;
}

/* RedisJSON on the master: COMMAND INFO JSON.SET JSON.DEL (MODULE LIST is @admin, this is not).
 * 1 yes, 0 no, -1 the connection failed */
int wt_json_check(struct uconn *c)
{
	struct up_col *uc = c->uc;
	const char *av[4] = { "COMMAND", "INFO", "JSON.SET", "JSON.DEL" };
	size_t al[4] = { 7, 4, 8, 8 };
	long long dl = now_ms() + uc->timeout_ms;
	struct rv v;
	int yes;

	ST_ADD(uc->wt_checks, 1);
	if (send_cmd(c, dl, 4, av, al) != 0 || read_reply(c, &v, dl) != 0)
		return -1;
	yes = v.t == '*' && v.nel == 2 && v.el[0].t == '*' && v.el[1].t == '*';
	rv_free(&v);
	return yes;
}

/* the sentinels name a master, and it is not @s */
int wt_sen_moved(struct up_col *uc, const struct up_srv *s)
{
	int sm;

	if (!__atomic_load_n(&uc->sen_started, __ATOMIC_ACQUIRE))
		return 0;
	sm = __atomic_load_n(&uc->sen_master, __ATOMIC_ACQUIRE);
	return sm >= 0 && sm != s->idx;
}

/* the master among the listed upstreams, by ROLE: one master is it, two are decided by the
 * replicas they follow, none or a tie is no target; on success *@c is connected to it */
int wt_discover(struct up_col *uc, struct uconn *c)
{
	int masters[PC_UP_MAX_SRV], nm = 0, j, k, pick = -1, state, sm;
	long long dl;

	uc_close(c);
	for (j = 0; j < srv_n(uc); j++) {
		struct uconn p;

		if (__atomic_load_n(&uc->srv[j].gone, __ATOMIC_RELAXED) ||
		    __atomic_load_n(&uc->srv[j].is_sentinel, __ATOMIC_RELAXED))
			continue;              /* out of the topology, or no data */
		memset(&p, 0, sizeof p);
		p.uc = uc;
		p.s = &uc->srv[j];
		p.fd = -1;
		p.wr = 1;
		p.wcred = 1;
		dl = now_ms() + uc->timeout_ms;
		if (uc_connect(&p, dl) != 0) {
			free(p.buf);               /* uc_close keeps it */
			continue;
		}
		if (__atomic_load_n(&uc->srv[j].role, __ATOMIC_RELAXED) == UPR_MASTER)
			masters[nm++] = j;
		uc_close(&p);
		free(p.buf);
	}
	sm = __atomic_load_n(&uc->sen_started, __ATOMIC_ACQUIRE) ?
		__atomic_load_n(&uc->sen_master, __ATOMIC_ACQUIRE) : -1;
	if (sm >= 0) {                     /* the master the sentinels name, no other */
		for (k = 0; k < nm; k++)
			if (masters[k] == sm)
				pick = sm;
	} else if (nm == 1)
		pick = masters[0];
	else if (nm > 1) {
		/* split-brain guard: the master the serving replicas follow; a master nobody
		 * follows is cut off */
		int votes[PC_UP_MAX_SRV], best = -1, tie = 0;

		for (k = 0; k < nm; k++) {
			struct up_srv *m = &uc->srv[masters[k]];

			votes[k] = 0;
			for (j = 0; j < srv_n(uc); j++) {
				struct up_srv *r = &uc->srv[j];
				char mh[64];

				if (__atomic_load_n(&r->role, __ATOMIC_RELAXED) != UPR_REPLICA ||
				    __atomic_load_n(&r->link_down, __ATOMIC_RELAXED))
					continue;
				pthread_mutex_lock(&r->run_mx);
				memcpy(mh, r->mhost, sizeof mh);
				pthread_mutex_unlock(&r->run_mx);
				if (__atomic_load_n(&r->mport, __ATOMIC_RELAXED) == m->port &&
				    mh[0] && same_host(mh, m->host))
					votes[k]++;
			}
		}
		for (k = 0; k < nm; k++) {
			if (!votes[k])
				continue;
			if (best < 0)
				best = k;
			else
				tie = 1;
		}
		if (best >= 0 && !tie)
			pick = masters[best];
	}
	state = pick >= 0 ? UPWS_OK : nm > 1 ? UPWS_AMBIG : UPWS_NOMASTER;
	if (pick >= 0) {
		memset(c, 0, offsetof(struct uconn, buf));
		c->uc = uc;
		c->s = &uc->srv[pick];
		c->fd = -1;
		c->wr = 1;
		c->wcred = 1;
		dl = now_ms() + uc->timeout_ms;
		if (uc_connect(c, dl) != 0 || __atomic_load_n(&uc->srv[pick].role,
		        __ATOMIC_RELAXED) != UPR_MASTER) {
			uc_close(c);
			pick = -1;
			state = UPWS_DOWN;
		}
	}
	if (pick >= 0) {
		int js = wt_json_check(c);

		if (js < 0) {
			uc_close(c);
			pick = -1;
			state = UPWS_DOWN;
		} else {
			int was = __atomic_exchange_n(&uc->w_json, js, __ATOMIC_RELAXED);

			if (!js && was != 0)
				LM_WARN("collection '%s': the master %s has no RedisJSON "
					"(COMMAND INFO JSON.SET) - JSON writes are refused, "
					"not forwarded; asked again every %d s\n", uc->name,
					uc->srv[pick].addr, WT_JSON_MS / 1000);
		}
	}
	if (__atomic_load_n(&uc->w_master, __ATOMIC_RELAXED) != pick) {
		if (pick >= 0)
			LM_NOTICE("collection '%s': write-through to the master %s\n",
				uc->name, uc->srv[pick].addr);
		else
			LM_WARN("collection '%s': write-through has no target - %s; "
				"writes are refused until one is found\n", uc->name,
				upws_name[state]);
	}
	__atomic_store_n(&uc->w_master, pick, __ATOMIC_RELAXED);
	__atomic_store_n(&uc->w_state, state, __ATOMIC_RELAXED);
	if (pick < 0)
		wt_why(uc, "%s", upws_name[state]);
	return pick >= 0 ? 0 : -1;
}

int rec_fits(size_t kl, size_t vl)
{
	return kl <= 0xFFFF && PCACHE_REC_SIZE(kl, vl) <= PCACHE_CELL_MAX;
}

/* one key's read-back, its replies read: TYPE's name, PTTL and the value asked with them (the
 * guess); 1 a second ask is needed (*@need the command), 0 *@rb filled */
static int rb_from(struct up_col *uc, const char *tname, const struct rv *tt,
		const struct rv *gv, int asked, struct up_rb *rb, int *need)
{
	long long pttl = tt->t == ':' ? tt->n : -1;
	int want;

	rb->exp = pttl >= 0 ? pttl_ticks(pttl) : 0;   /* as its copies */
	if (up_refused(tt)) {
		rb->what = UPRB_RELEASE;       /* refused, not answered: Redis's */
		return 0;
	}
	if (!strcmp(tname, "none") || pttl == -2) {
		rb->what = UPRB_GONE;
		return 0;
	}
	want = !strcmp(tname, "string") ? UPWG_STRING : !strcmp(tname, "hash") ?
		UPWG_HASH : !strcmp(tname, "ReJSON-RL") ? UPWG_JSON : -1;
	if (want < 0) {
		rb->what = UPRB_RELEASE;       /* list, set, zset, stream, a module */
		return 0;
	}
	if (want != asked) {
		*need = want;
		return 1;
	}
	if (up_refused(gv)) {
		rb->what = UPRB_RELEASE;
		return 0;
	}
	if (want == UPWG_HASH) {
		unsigned char *rec = NULL;
		long n;

		if ((gv->t != '*' && gv->t != '%') || gv->nel == 0) {
			rb->what = UPRB_GONE;
			return 0;
		}
		n = hash_record(gv, &rec);
		if (n < 0) {
			rb->what = UPRB_RELEASE;   /* larger than a record: Redis's */
			return 0;
		}
		rb->val = (char *)rec;
		rb->vlen = (size_t)n;
		rb->fl = PCACHE_F_HASH;
	} else {
		if (gv->t != '$' && gv->t != '+') {
			rb->what = UPRB_GONE;      /* changed meanwhile */
			return 0;
		}
		rb->val = malloc(gv->len ? gv->len : 1);
		if (!rb->val) {
			rb->what = UPRB_RELEASE;
			return 0;
		}
		memcpy(rb->val, gv->s, gv->len);
		rb->vlen = gv->len;
		rb->fl = want == UPWG_JSON ? PCACHE_F_JSON : 0;
	}
	rb->what = UPRB_VALUE;
	(void)uc;
	return 0;
}

static const char *const rb_cmd[3] = { "GET", "HGETALL", "JSON.GET" };
static const size_t rb_cmdl[3] = { 3, 7, 8 };

/* send the read-back of @k: TYPE, PTTL and the guessed value */
int rb_send(struct uconn *c, long long dl, const char *k, size_t kl,
		int guess)
{
	const char *a1[2] = { "TYPE", k }, *a2[2] = { "PTTL", k }, *a3[2];
	size_t l1[2] = { 4, kl }, l2[2] = { 4, kl }, l3[2];

	if (send_cmd(c, dl, 2, a1, l1) != 0 || send_cmd(c, dl, 2, a2, l2) != 0)
		return -1;
	if (guess == UPWG_GONE)
		return 0;
	a3[0] = rb_cmd[guess];
	l3[0] = rb_cmdl[guess];
	a3[1] = k;
	l3[1] = kl;
	return send_cmd(c, dl, 2, a3, l3);
}

/* read one key's read-back (its replies follow in order), asking again on the same connection
 * when the guess was the wrong type.  0 ok, <0 the connection (read_reply's code) */
static int rb_read_at(struct uconn *c, long long dl, const char *k, size_t kl,
		int guess, struct up_rb *rb);

/* a read-back is bounded by the record ceiling at least, whatever upstream_pass_max_kb says */
int rb_read(struct uconn *c, long long dl, const char *k, size_t kl,
		int guess, struct up_rb *rb)
{
	size_t was = rv_max;
	int rc;

	if (rv_max < PCACHE_CELL_MAX)
		rv_max = PCACHE_CELL_MAX;
	rc = rb_read_at(c, dl, k, kl, guess, rb);
	rv_max = was;
	return rc;
}

static int rb_read_at(struct uconn *c, long long dl, const char *k, size_t kl,
		int guess, struct up_rb *rb)
{
	struct rv ty, tt, gv;
	char tname[32];
	size_t tn;
	int rc, need = -1;

	memset(&gv, 0, sizeof gv);
	if ((rc = read_reply(c, &ty, dl)) != 0)
		return rc;
	tn = ty.t == '+' && ty.len < sizeof tname ? ty.len : 0;
	memcpy(tname, ty.s ? ty.s : "", tn);
	tname[tn] = 0;
	rv_free(&ty);
	if ((rc = read_reply(c, &tt, dl)) != 0)
		return rc;
	if (guess != UPWG_GONE && (rc = read_reply(c, &gv, dl)) != 0) {
		rv_free(&tt);
		return rc;
	}
	rc = rb_from(c->uc, tname, &tt, &gv, guess, rb, &need);
	rv_free(&gv);
	if (rc == 1) {
		/* the type was not the one asked: its value now */
		const char *a[2] = { rb_cmd[need], k };
		size_t l[2] = { rb_cmdl[need], kl };

		if (send_cmd(c, dl, 2, a, l) != 0) {
			rv_free(&tt);
			return -1;
		}
		if ((rc = read_reply(c, &gv, dl)) != 0) {
			rv_free(&tt);
			return rc;
		}
		rc = rb_from(c->uc, tname, &tt, &gv, need, rb, &need);
		rv_free(&gv);
		if (rc == 1)
			rb->what = UPRB_RELEASE;   /* changed type twice: Redis's */
	}
	/* grown past a record at Redis (an APPEND, a document): Redis's, and no older copy stays */
	if (rb->what == UPRB_VALUE && !rec_fits(kl, rb->vlen)) {
		free(rb->val);
		rb->val = NULL;
		rb->vlen = 0;
		rb->what = UPRB_RELEASE;
	}
	rv_free(&tt);
	rb->key = malloc(kl ? kl : 1);
	if (!rb->key) {
		free(rb->val);
		rb->val = NULL;
		rb->vlen = 0;
		rb->what = UPRB_RELEASE;
		return 0;                      /* nothing applied for it */
	}
	memcpy(rb->key, k, kl);
	rb->klen = kl;
	return 0;
}

void rb_free(struct up_rb *rb, int n)
{
	int i;

	if (!rb)
		return;                        /* failed before it was made */
	for (i = 0; i < n; i++) {
		free(rb[i].key);
		free(rb[i].val);
	}
	free(rb);
}

/* the number a native verb answers with: OK 1, an integer itself, nil and
 * anything else 0 */
long long reply_ival(const struct rv *v)
{
	if (v->t == ':')
		return v->n;
	if (v->t == '+')
		return 1;
	return 0;
}

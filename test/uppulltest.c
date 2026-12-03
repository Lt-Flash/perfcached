/* uppulltest.c - a peer's pull and forwarded write at the owner (uppull.c): the pull answers taken
 * first in first out, ones that do not fit dropped, a relay held to the next take; the forwarded
 * op's Redis command, the queue-full refusal, and fa_push's ok/newval per op.  Stubbed tables. */
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "cluster.h"
#include "config.h"
#include "core/pcache_htable.h"
#include "upstream.h"
#include "upstreamint.h"
#include "upstate.h"
#include "upwt.h"
#include "upwgate.h"
#include "uppull.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- upstream.c's state and the stubs ---------------------------------- */
struct up_col up_cols[UP_MAX_COLS];
int ncols;
unsigned int next_id = 1;

struct up_col *col_of(const char *col, size_t collen)
{
	return collen == 1 && col[0] == 'c' ? &up_cols[0] : NULL;
}

/* a key starting "x" is outside the prefixes */
int allowed(const struct up_col *uc, const char *k, size_t kl)
{
	(void)uc;
	return !(kl && k[0] == 'x');
}

static char ht_dummy;
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	(void)name; (void)nlen;
	return (pcache_htable_t *)&ht_dummy;
}

/* "neg" carries the absent marker */
int pcache_ht_shadow_peek(pcache_htable_t *ht, const str *key,
		unsigned char *rflags, unsigned char *mark, unsigned int *exp)
{
	(void)ht; (void)exp;
	if (key->len == 3 && !memcmp(key->s, "neg", 3)) {
		*rflags = PCACHE_F_UPMARK;
		*mark = PCACHE_UPMARK_ABSENT;
		return 0;
	}
	return -1;
}

static struct up_req *joined_r;
static int join_left = 1;
int join_key(struct up_col *uc, const char *k, size_t kl,
		struct up_req *r, int own, int own_worker, int full)
{
	(void)uc; (void)k; (void)kl; (void)own; (void)own_worker; (void)full;
	r->left = join_left;
	joined_r = r;
	return 0;
}

static const struct pcache_relay *relay_set;
static int relay_set_calls;
void pcache_ht_set_relay(pcache_htable_t *ht, const struct pcache_relay *r)
{
	(void)ht;
	relay_set = r;
	relay_set_calls++;
}

static int relays_freed;
void relay_free(struct pcache_relay *r) { if (r) relays_freed++; }

int through_elsewhere(pcache_htable_t *ht, const char *col,
		size_t collen, const char *key, size_t kl)
{
	(void)ht; (void)col; (void)collen;
	return kl == 5 && !memcmp(key, "there", 5);
}

int inv_worker(void) { return 0; }

/* the writer's side: the command the job would carry, rendered as words */
static char cmd1[128], cmd2[128];
static int guess_seen, queued, jfreed, errs;
static struct up_wjob job;

static void words(char *d, size_t dn, int n, const char *const *av, const size_t *al)
{
	size_t at = 0;
	int i;

	d[0] = 0;
	for (i = 0; i < n && at < dn; i++)
		at += (size_t)snprintf(d + at, dn - at, "%s%.*s", i ? " " : "", (int)al[i], av[i]);
}

struct up_wjob *wt_job_new(const struct pc_upfw *fw)
{
	words(cmd1, sizeof cmd1, fw->argc, fw->argv, fw->argl);
	words(cmd2, sizeof cmd2, fw->argc2, fw->argv2, fw->argl2);
	guess_seen = fw->guess;
	memset(&job, 0, sizeof job);
	return &job;
}

void wt_queue(struct up_col *uc, struct up_wjob *j) { (void)uc; (void)j; queued++; }
void wt_job_free(struct up_wjob *j) { if (j) jfreed++; }
void wt_err_add(struct up_col *uc, const char *kind, const char *cmd,
		size_t cl, const char *key, size_t kl, const char *msg, size_t ml)
{
	(void)uc; (void)cmd; (void)cl; (void)key; (void)kl; (void)msg; (void)ml;
	if (!strcmp(kind, "refused"))
		errs++;
}

/* ---- the harness ------------------------------------------------------- */
static struct up_pull *mkpull(const char *k, int col, uint32_t req, struct pcache_relay *rl)
{
	struct up_pull *p = malloc(sizeof *p + strlen(k));

	p->addr = 0x0a000001;
	p->port = 7000;
	p->req = req;
	p->col = col;
	p->relay = rl;
	p->klen = strlen(k);
	memcpy(p->key, k, p->klen);
	return p;
}

static int fwd(int op, const char *k, const char *v, unsigned int ttl, long long delta)
{
	return pc_upstream_fwd_through("c", 1, op, k, strlen(k), v, v ? strlen(v) : 0, ttl,
		delta, 1, 2, 3);
}

static void ack(int op, int wst, const char *val, long long ival)
{
	struct up_fwd *f = malloc(sizeof *f);
	struct up_done d;

	memset(f, 0, sizeof *f);
	f->op = op;
	f->req = (uint32_t)(100 + op);
	memset(&d, 0, sizeof d);
	d.wst = wst;
	d.val = (char *)val;
	d.vlen = val ? strlen(val) : 0;
	d.ival = ival;
	fa_push(f, &d);
}

int main(void)
{
	struct up_col *uc = &up_cols[0];
	uint32_t addr, req;
	uint16_t port;
	char col[8], key[8];
	size_t cl, kl;
	static char rl1, rl2;

	memcpy(uc->name, "c", 2);
	uc->nlen = 1;
	pthread_mutex_init(&uc->mx, NULL);

	/* A: no collection configured - nothing is a through key */
	CHK(pc_upstream_pull_fetch("c", 1, "k", 1, 1, 2, 3) == 0 &&
		pc_upstream_pull_extra_ms("c", 1) == 0 && !pc_upstream_pull_lost("c", 1, "there", 5) &&
		fwd(0, "k", "v", 0, 0) == 0,
		"A: ncols 0 - pull, forward and lost all decline");
	ncols = 1;

	/* B: a pull fetched for its asker; outside the prefixes or negative-marked - not */
	CHK(pc_upstream_pull_fetch("c", 1, "xk", 2, 1, 2, 3) == 0, "B: outside the prefixes - 0");
	CHK(pc_upstream_pull_fetch("c", 1, "neg", 3, 1, 2, 3) == 0 && uc->neg_hits == 1,
		"B: an absent marker - 0, counted a negative hit");
	CHK(pc_upstream_pull_fetch("c", 1, "key", 3, 0x0a000002, 7001, 42) == 1 &&
		uc->pull_fetches == 1 && joined_r && joined_r->worker == -1 && joined_r->pull &&
		joined_r->pull->addr == 0x0a000002 && joined_r->pull->port == 7001 &&
		joined_r->pull->req == 42 && joined_r->pull->col == 0 &&
		joined_r->pull->klen == 3 && !memcmp(joined_r->pull->key, "key", 3),
		"B: started - the request carries the asker (addr, port, req, col, key)");
	free(joined_r->pull);
	free(joined_r);
	join_left = 0;
	CHK(pc_upstream_pull_fetch("c", 1, "key", 3, 1, 2, 3) == 0 && uc->pull_fetches == 1,
		"B: joined nothing to fetch - 0, not counted");
	join_left = 1;

	/* C: the answers taken first in first out; an unknown collection or a long key dropped */
	pa_push(mkpull("k1", 0, 1, NULL));
	pa_push(mkpull("k2", 5, 2, (struct pcache_relay *)&rl1));
	pa_push(mkpull("k3long", 0, 3, NULL));
	pa_push(mkpull("k4", 0, 4, (struct pcache_relay *)&rl2));
	CHK(pc_upstream_pull_answer_take(&addr, &port, &req, col, sizeof col, &cl, key, 4, &kl) == 1 &&
		req == 1 && cl == 1 && !strcmp(col, "c") && kl == 2 && !memcmp(key, "k1", 2) &&
		addr == 0x0a000001 && port == 7000,
		"C: the first pushed taken first, its asker and key copied out");
	CHK(pc_upstream_pull_answer_take(&addr, &port, &req, col, sizeof col, &cl, key, 4, &kl) == 1 &&
		req == 4 && relays_freed == 1 && relay_set == (struct pcache_relay *)&rl2,
		"C: collection 5 and a key past the buffer dropped (the relay freed); the next kept "
		"its relay set");
	CHK(pc_upstream_pull_answer_take(&addr, &port, &req, col, sizeof col, &cl, key, 4, &kl) == 0 &&
		relay_set == NULL && relays_freed == 2,
		"C: the queue empty - 0, the held relay released on that take");

	/* D: the op's Redis command */
	uc->through = 1;
	uc->wq_max = 4;
	CHK(fwd(0, "k", "v", 10, 0) == 1 && !strcmp(cmd1, "SET k v EX 10") && !cmd2[0] &&
		queued == 1 && uc->fwd_through == 1 && job.fwd && job.fwd->req == 3 && job.id,
		"D: op 0 ttl 10 - SET k v EX 10, queued with its asker (%s)", cmd1);
	free(job.fwd);
	fwd(4, "k", "v", PCACHE_EXP_PRESERVE, 0);
	CHK(!strcmp(cmd1, "SET k v NX"), "D: op 4, the expiry kept - SET k v NX (%s)", cmd1);
	free(job.fwd);
	fwd(5, "k", "v", 0, 0);
	CHK(!strcmp(cmd1, "SET k v XX"), "D: op 5 - SET k v XX");
	free(job.fwd);
	fwd(1, "k", NULL, 0, 0);
	CHK(!strcmp(cmd1, "DEL k") && guess_seen == UPWG_GONE, "D: op 1 - DEL k, read back as gone");
	free(job.fwd);
	fwd(2, "k", NULL, PCACHE_EXP_PRESERVE, -5);
	CHK(!strcmp(cmd1, "DECRBY k 5") && !cmd2[0], "D: op 2 delta -5 - DECRBY k 5, no expiry");
	free(job.fwd);
	fwd(2, "k", NULL, 0, LLONG_MIN);
	CHK(!strcmp(cmd1, "INCRBY k -9223372036854775808") && !strcmp(cmd2, "PERSIST k"),
		"D: op 2 LLONG_MIN, ttl 0 - INCRBY with it as is, then PERSIST (%s / %s)", cmd1, cmd2);
	free(job.fwd);
	fwd(2, "k", NULL, 30, 7);
	CHK(!strcmp(cmd1, "INCRBY k 7") && !strcmp(cmd2, "EXPIRE k 30"),
		"D: op 2 +7 ttl 30 - INCRBY then EXPIRE k 30");
	free(job.fwd);
	fwd(3, "k", NULL, 0, 0);
	CHK(!strcmp(cmd1, "PERSIST k"), "D: op 3 ttl 0 - PERSIST k");
	free(job.fwd);
	fwd(3, "k", NULL, 9, 0);
	CHK(!strcmp(cmd1, "EXPIRE k 9"), "D: op 3 ttl 9 - EXPIRE k 9");
	free(job.fwd);
	CHK(fwd(6, "k", "v", 0, 0) == 0 && fwd(0, "xk", "v", 0, 0) == 0,
		"D: op 6, or a key outside the prefixes - not a through key (0)");

	/* E: the writer's queue full - refused, freed, logged */
	uc->wq_n = 3;
	uc->w_inflight = 1;
	CHK(fwd(0, "k", "v", 0, 0) == -1 && uc->wt_qfull == 1 && errs == 1 && jfreed == 1,
		"E: queued + in flight at wq_max - -1, counted, an error row");
	uc->wq_n = uc->w_inflight = 0;

	/* F: fa_push's answer per op, taken in order */
	{
		int ok;
		long long nv;

		ack(0, UPW_R_DONE, "+OK", 1);
		ack(1, UPW_R_DONE, ":0", 0);
		ack(2, UPW_R_DONE, ":41", 41);
		ack(4, UPW_R_NIL, NULL, 0);
		ack(3, UPW_R_ERR, "WRONGTYPE Operation against a key", 0);
		ack(2, UPW_R_DONE, "-ERR not an integer", 0);
		CHK(pc_upstream_fwd_ack_take(&addr, &port, &req, &ok, &nv) == 1 && req == 100 &&
			ok == 1 && nv == 0, "F: SET +OK - ok 1");
		CHK(pc_upstream_fwd_ack_take(&addr, &port, &req, &ok, &nv) == 1 && req == 101 &&
			ok == 0, "F: DEL of none - ok 0");
		CHK(pc_upstream_fwd_ack_take(&addr, &port, &req, &ok, &nv) == 1 && ok == 1 && nv == 41,
			"F: INCRBY - ok 1, the new value 41");
		CHK(pc_upstream_fwd_ack_take(&addr, &port, &req, &ok, &nv) == 1 && req == 104 &&
			ok == 1 && nv == 0, "F: SET NX not applied - decided (ok 1), not stored (0)");
		CHK(pc_upstream_fwd_ack_take(&addr, &port, &req, &ok, &nv) == 1 && ok == 0 &&
			nv == PC_FWD_E_TYPE, "F: WRONGTYPE - ok 0, the type error");
		CHK(pc_upstream_fwd_ack_take(&addr, &port, &req, &ok, &nv) == 1 && ok == 0 && nv == 0,
			"F: another error line - ok 0, 0");
		CHK(pc_upstream_fwd_ack_take(&addr, &port, &req, &ok, &nv) == 0, "F: drained - 0");
	}

	/* G: a lost pull's error, and the asker's extra wait */
	uc->on_error = PC_UP_ON_ERROR_ERROR;
	uc->timeout_ms = 400;
	CHK(pc_upstream_pull_lost("c", 1, "there", 5) && !pc_upstream_pull_lost("c", 1, "here", 4),
		"G: on_error error - an error for a key held elsewhere only");
	uc->on_error = PC_UP_ON_ERROR_ERROR + 1;
	CHK(!pc_upstream_pull_lost("c", 1, "there", 5), "G: another on_error - no error");
	CHK(pc_upstream_pull_extra_ms("c", 1) == 500, "G: the extra wait - timeout + 100 ms");

	printf("%s\n", fails ? "uppulltest: FAILED" : "uppulltest: passed");
	return fails != 0;
}

/* upwgatetest.c - the write gate (upwgate.c): a client write on a through collection held for the
 * writer, proceeded (outside the prefixes, the shard owner elsewhere) or answered (mixed keys,
 * refused, too big, no RedisJSON, the queue full); the re-run's answer; the job's one allocation;
 * an unknown command classed and passed; the binds, copy expiry and copy marks.  Stubbed. */
#include <ctype.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "upstream.h"
#include "upstreamint.h"
#include "upstate.h"
#include "upunk.h"
#include "upwt.h"
#include "upwgate.h"
#include "upwriter.h"
#include "uprtgate.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- upstream.c's state and the stubs ---------------------------------- */
struct up_col up_cols[UP_MAX_COLS];
static struct up_col *uc = &up_cols[0];
int ncols;
unsigned int next_id = 1;
__thread struct up_done *wt_cur;
__thread struct pcache_relay *rl_cur;
__thread struct pcache_relay *rl_live;
__thread struct up_col *lost_uc;

unsigned int compat_ticks(void) { return 1000; }
long long now_ms(void) { return 500; }
long long now_us(void) { return 900; }
int pc_worker_id(void) { return 3; }

struct up_col *col_of(const char *col, size_t collen)
{
	return collen == 1 && col[0] == 'c' ? uc : NULL;
}

int allowed(const struct up_col *c, const char *k, size_t kl)
{
	(void)c;
	return !(kl && k[0] == 'x');
}

/* a record's room here: a key and value of 100 bytes together */
int rec_fits(size_t kl, size_t vl) { return kl <= 0xFFFF && kl + vl <= 100; }

static char ht_main, ht_nf;
pcache_htable_t *pc_store_find(const char *name, size_t nlen)
{
	if (nlen == 1 && name[0] == 'c')
		return (pcache_htable_t *)&ht_main;
	if (nlen == 8 && !memcmp(name, "c.nofall", 8))
		return (pcache_htable_t *)&ht_nf;
	return NULL;
}

static int rt_calls, answers, drops, sh_removed, holds_req;
int gate_rt(pcache_htable_t *ht, const char *col, size_t collen,
		int cls, int del, const char *const *keys, const size_t *kl,
		int nkeys, int verdict, struct pc_upg *g)
{
	(void)ht; (void)col; (void)collen; (void)cls; (void)del; (void)keys; (void)kl;
	(void)nkeys; (void)verdict; (void)g;
	rt_calls++;
	return 77;
}
void resp_answer(struct pc_jw *out, const struct pc_upg *g) { (void)out; (void)g; answers++; }
void relay_drop(void) { drops++; }
static const struct pcache_relay *relay_set;
void pcache_ht_set_relay(pcache_htable_t *ht, const struct pcache_relay *r) { (void)ht; relay_set = r; }
void sh_remove(struct up_col *c, const str *k) { (void)c; (void)k; sh_removed++; }

static int shard_on, cluster_on, owner;
int pc_store_shard_enabled(pcache_htable_t *ht) { (void)ht; return shard_on; }
int pc_cluster_enabled(void) { return cluster_on; }
int pc_shard_owner(const char *col, size_t collen, const char *key, size_t klen)
{
	(void)col; (void)collen; (void)key; (void)klen;
	return owner;
}

static int store_rc;
static unsigned char store_fl;
static unsigned long long store_ver;
static char store_val[4];
int pcache_ht_store_ver(pcache_htable_t *ht, const str *key, const str *val,
		unsigned int expires, unsigned char rflags, unsigned long long ver)
{
	(void)ht; (void)key; (void)expires;
	snprintf(store_val, sizeof store_val, "%.*s", val->len, val->s);
	store_fl = rflags;
	store_ver = ver;
	return store_rc;
}

int pcache_ht_probe_main(pcache_htable_t *ht, const str *key, unsigned char *rflags)
{
	(void)rflags;
	return ht == (pcache_htable_t *)&ht_main && key->len == 4 && !memcmp(key->s, "held", 4) ? 0 : -1;
}

int pc_conn_upstream_verdict(void *conn) { (void)conn; return PC_UPV_NONE; }
void pc_conn_upstream_hold(void *conn, unsigned int req) { (void)conn; holds_req = (int)req; }

/* the writer's side */
static int refused_n, errs_n, failed_n, runs, prq, jfreed;
static char refused_what[24], fail_msg[200], err_kind[16];
static int run_kidx[8], run_nk;
void wt_refused_note(struct up_col *c, const char *what, size_t wl, const char *msg)
{
	(void)c; (void)msg;
	refused_n++;
	snprintf(refused_what, sizeof refused_what, "%.*s", what ? (int)wl : 0, what ? what : "");
}
void wt_err_add(struct up_col *c, const char *kind, const char *cmd,
		size_t cl, const char *key, size_t kl, const char *msg, size_t ml)
{
	(void)c; (void)cmd; (void)cl; (void)key; (void)kl; (void)msg; (void)ml;
	errs_n++;
	snprintf(err_kind, sizeof err_kind, "%s", kind);
}
void wt_fail(struct up_col *c, struct up_wjob *j, const char *msg)
{
	(void)c; (void)j;
	failed_n++;
	snprintf(fail_msg, sizeof fail_msg, "%s", msg);
}
void wt_job_free(struct up_wjob *j) { jfreed++; free(j); }
int wt_run(struct up_col *c, struct uconn *cn, struct up_wjob *j, const int *kidx, int nk)
{
	int i;

	(void)c; (void)cn; (void)j;
	runs++;
	run_nk = nk;
	for (i = 0; i < nk && i < 8; i++)
		run_kidx[i] = kidx[i];
	return 0;
}
void pr_queue(struct up_col *c, struct up_wjob *j) { (void)c; (void)j; prq++; }

/* Redis's classes: by name */
static char asked[48];
static struct uk_ent ent;
const struct uk_ent *uk_class(struct uconn *c, struct uk_cache *uk,
		const char *name, size_t nl)
{
	size_t i;

	(void)c; (void)uk;
	for (i = 0; i < nl && i < sizeof asked - 1; i++)
		asked[i] = (char)tolower((unsigned char)name[i]);
	asked[i] = 0;
	memset(&ent, 0, sizeof ent);
	ent.first = ent.last = ent.step = 1;
	if (!strcmp(asked, "zread"))
		ent.flags = UK_READ;
	else if (!strcmp(asked, "zwrite"))
		ent.flags = UK_WRITE;
	else if (!strcmp(asked, "zwnokey")) {
		ent.flags = UK_WRITE;
		ent.first = 0;
	} else if (!strcmp(asked, "zrefuse")) {
		ent.flags = UK_REFUSE;
		ent.why = "admin";
	} else if (!strcmp(asked, "znone"))
		ent.flags = UK_NONE;
	else if (!strcmp(asked, "object"))
		ent.flags = UK_SUBS | UK_WRITE;
	else if (!strcmp(asked, "object|encoding"))
		ent.flags = UK_READ;
	else
		return NULL;
	return &ent;
}

int uk_keys(struct uconn *c, const struct uk_ent *e, int argc,
		char *const *argv, const size_t *argl, int *kidx, int max)
{
	int n = 0, i, last;

	(void)c; (void)argv; (void)argl;
	if (!e->first)
		return 0;
	last = e->last < 0 ? argc + e->last : e->last;
	for (i = e->first; i <= last && i < argc && n < max; i += e->step)
		kidx[n++] = i;
	return n;
}

/* ---- the harness ------------------------------------------------------- */
static struct pc_upfw mkfw(int argc, const char *const *av, const size_t *al)
{
	struct pc_upfw fw;

	memset(&fw, 0, sizeof fw);
	fw.argc = argc;
	fw.argv = av;
	fw.argl = al;
	return fw;
}

static int gate(int cls, const char *k, int verdict, struct pc_upg *g, const struct pc_upfw *fw)
{
	const char *keys[1] = { k };
	size_t kl[1] = { strlen(k) };

	return pc_upstream_gate_fw((pcache_htable_t *)&ht_main, "c", 1, cls, 0, keys, kl, 1,
		verdict, g, fw);
}

static void drain_q(void)
{
	while (uc->wq_head) {
		struct up_wjob *j = uc->wq_head;

		uc->wq_head = j->next;
		free(j);
	}
	uc->wq_tail = NULL;
	uc->wq_n = 0;
}

static int unknown(int argc, char **av)
{
	struct up_wjob j;
	size_t al[8];
	int i;

	for (i = 0; i < argc; i++)
		al[i] = strlen(av[i]);
	memset(&j, 0, sizeof j);
	j.argc = argc;
	j.argv = av;
	j.argl = al;
	fail_msg[0] = 0;
	return wt_unknown(uc, NULL, NULL, &j);
}

int main(void)
{
	struct pc_upg g;
	static const char *const set_av[3] = { "SET", "k", "v" };
	static const size_t set_al[3] = { 3, 1, 1 };
	struct pc_upfw fw = mkfw(3, set_av, set_al);
	static const int k1[1] = { 1 };

	memcpy(uc->name, "c", 2);
	uc->nlen = 1;
	memcpy(uc->nf, "c.nofall", 9);
	uc->nflen = 8;
	pthread_mutex_init(&uc->mx, NULL);
	pthread_cond_init(&uc->wcv, NULL);
	fw.nk = 1;
	fw.kidx = k1;

	/* A: the job: every command's argv, lengths and key indexes in one allocation */
	{
		static const char *const a2[4] = { "PEXPIRE", "k", "PEXPIRE", "q" };
		static const size_t l2[4] = { 7, 1, 7, 1 };
		struct pc_upfw f = fw;
		struct up_wjob *j;

		f.argc2 = 2;
		f.argv2 = a2;
		f.argl2 = l2;
		f.n2 = 2;
		f.json = 1;
		f.guess = PC_UPFW_JSON;
		f.unk = 1;
		j = wt_job_new(&f);
		CHK(j && j->argc == 3 && j->argc2 == 2 && j->n2 == 2 && j->nkeys == 1 &&
			j->kidx[0] == 1 && j->json && j->guess == PC_UPFW_JSON && j->unk &&
			j->t0 == 500 && j->tq == 900 && j->argl[2] == 1 && !memcmp(j->argv[2], "v", 1) &&
			j->argl[5] == 7 && !memcmp(j->argv[5], "PEXPIRE", 7) &&
			!memcmp(j->argv[6], "q", 1),
			"A: SET k v + two PEXPIREs - 7 words, the key at 1, the clocks stamped");
		free(j);
		f.n2 = 0;
		f.argc2 = 2;
		j = wt_job_new(&f);
		CHK(j && j->n2 == 1, "A: n2 0 with a second command - one");
		free(j);
	}

	/* B: no collections - proceed; not through - the read gate */
	memset(&g, 0, sizeof g);
	CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &fw) == PC_UPG_PROCEED && rt_calls == 0 &&
		drops == 1, "B: ncols 0 - proceed (the relay dropped first)");
	ncols = 1;
	CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &fw) == 77 && rt_calls == 1,
		"B: not through - the read gate decides");
	uc->through = 1;
	CHK(gate(UPC_READ, "k", PC_UPV_NONE, &g, &fw) == 77 && rt_calls == 2,
		"B: through, a read - the read gate");

	/* C: a write held for the writer, in order, with its id */
	uc->wq_max = 2;
	CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &fw) == PC_UPG_HELD && uc->wq_n == 1 &&
		uc->wq_head && uc->wq_head->worker == 3 && g.req == uc->wq_head->id && g.req &&
		uc->held == 1, "C: SET k v - held, queued for worker 3 under id %u", g.req);
	CHK(pc_upstream_gate_fw((pcache_htable_t *)&ht_main, "c", 1, UPC_READ, 1,
		(const char *const[]){ "k" }, (const size_t[]){ 1 }, 1, PC_UPV_NONE, &g, &fw) ==
		PC_UPG_HELD && uc->wq_n == 2 && uc->wq_tail != uc->wq_head &&
		uc->wq_head->next == uc->wq_tail, "C: a delete - held behind the first");
	uc->w_inflight = 0;
	CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &fw) == PC_UPG_ANSWERED && g.req == 0 &&
		strstr(g.err, "queue is full") && uc->wt_qfull == 1 && jfreed == 1 &&
		!strcmp(err_kind, "refused"), "C: past upstream_write_queue - answered, freed");
	drain_q();
	uc->wq_max = 64;

	/* D: proceeded or answered before the queue */
	CHK(gate(UPC_MUTATE, "xk", PC_UPV_NONE, &g, &fw) == PC_UPG_PROCEED,
		"D: a key outside the prefixes - written here");
	{
		const char *keys[2] = { "k", "xk" };
		size_t kl[2] = { 1, 2 };

		CHK(pc_upstream_gate_fw((pcache_htable_t *)&ht_main, "c", 1, UPC_MUTATE, 0, keys, kl,
			2, PC_UPV_NONE, &g, &fw) == PC_UPG_ANSWERED && strstr(g.err, "mixes keys") &&
			refused_n == 1 && !strcmp(refused_what, "SET"),
			"D: keys inside and outside - answered, refused as SET");
	}
	CHK(pc_upstream_gate((pcache_htable_t *)&ht_main, "c", 1, UPC_MUTATE, 0,
		(const char *const[]){ "k" }, (const size_t[]){ 1 }, 1, PC_UPV_NONE, &g) ==
		PC_UPG_ANSWERED && strstr(g.err, "does not forward") && refused_n == 2,
		"D: no forward spec - answered, not forwarded");
	{
		struct pc_upfw f = fw;

		f.refuse = "not this one";
		f.what = "HINCRBYFLOAT";
		f.whatlen = 12;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &f) == PC_UPG_ANSWERED &&
			!strcmp(g.err, "not this one") && !strcmp(refused_what, "HINCRBYFLOAT"),
			"D: the spec refuses - its message, the client's verb");
	}
	{
		static char big[120];
		const char *av[5] = { "MSET", "k", "v", "k2", big };
		size_t al[5] = { 4, 1, 1, 2, 99 };
		const char *hav[4] = { "HSET", "k", "f", big };
		size_t hal[4] = { 4, 1, 1, 98 };
		const char *sav[4] = { "SETEX", "k", "10", big };
		size_t sal[4] = { 5, 1, 2, 99 };
		struct pc_upfw f = mkfw(5, av, al);

		f.nk = 1;
		f.kidx = k1;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &f) == PC_UPG_ANSWERED &&
			!strcmp(g.err, "value too large"), "D: MSET with one pair past a record - too large");
		al[4] = 98;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &f) == PC_UPG_HELD,
			"D: the same pair just fitting - held");
		f = mkfw(4, hav, hal);
		CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &f) == PC_UPG_HELD,
			"D: HSET field + value 99 with the key - fits");
		hal[3] = 99;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &f) == PC_UPG_ANSWERED,
			"D: one byte more - too large");
		f = mkfw(4, sav, sal);
		CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &f) == PC_UPG_HELD,
			"D: SETEX's value is the 4th word - 99 fits");
		sal[3] = 100;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &f) == PC_UPG_ANSWERED,
			"D: SETEX past it - too large");
		drain_q();
	}
	{
		struct pc_upfw f = fw;

		f.json = 1;
		uc->w_json = 0;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &f) == PC_UPG_ANSWERED &&
			strstr(g.err, "no RedisJSON") && uc->wt_json_refused == 1,
			"D: JSON with no RedisJSON on the master - answered, no round trip");
		uc->w_json = -1;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &f) == PC_UPG_HELD,
			"D: RedisJSON not known yet - held");
		drain_q();
	}

	/* E: in shard mode a plane op goes to the owner; others still run here */
	shard_on = cluster_on = 1;
	owner = 2;
	CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &fw) == PC_UPG_PROCEED && uc->wq_n == 0,
		"E: SET, the owner elsewhere - forwarded as any write");
	owner = 0;
	CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &fw) == PC_UPG_HELD, "E: owned here - held");
	owner = 2;
	{
		static const char *const hav[4] = { "HSET", "k", "f", "v" };
		static const size_t hal[4] = { 4, 1, 1, 1 };
		struct pc_upfw f = mkfw(4, hav, hal);

		CHK(gate(UPC_MUTATE, "k", PC_UPV_NONE, &g, &f) == PC_UPG_HELD,
			"E: HSET, not a plane op - held where the client is");
	}
	shard_on = cluster_on = 0;
	drain_q();

	/* F: the re-run - the master's answer */
	{
		struct up_done d;
		static char rl;

		memset(&d, 0, sizeof d);
		rl_cur = (struct pcache_relay *)&rl;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_WT, &g, &fw) == PC_UPG_ANSWERED &&
			strstr(g.err, "was lost") && rl_live == (struct pcache_relay *)&rl && !rl_cur &&
			relay_set == rl_live, "F: no completion - lost; the re-run's relay made live");
		d.wst = UPW_R_ERR;
		d.val = "upstream: timed out";
		wt_cur = &d;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_WT, &g, &fw) == PC_UPG_ANSWERED &&
			!strcmp(g.err, "upstream: timed out") && !wt_cur, "F: failed - its text");
		d.wst = UPW_R_DONE;
		d.val = "-ERR not allowed\r\n";
		d.vlen = strlen(d.val);
		d.ival = 0;
		wt_cur = &d;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_WT, &g, &fw) == PC_UPG_ANSWERED && g.done &&
			!g.err && g.raw == d.val && g.rawlen == d.vlen && g.rerr &&
			!strcmp(g.rerr, "ERR not allowed"),
			"F: Redis's error relayed - raw as it came, the text without '-' and CRLF");
		d.val = ":3\r\n";
		d.vlen = 4;
		d.ival = 3;
		wt_cur = &d;
		CHK(gate(UPC_MUTATE, "k", PC_UPV_WT, &g, &fw) == PC_UPG_ANSWERED && g.done &&
			g.ival == 3 && !g.rerr, "F: an integer - done, 3");
	}

	/* G: an unknown command - classed, written, passed to the reader, or refused */
	{
		char *mv[2] = { "MULTI", "x" };
		char *cp[5] = { "COPY", "a", "b", "db", "1" };
		char *lg[1] = { "A-NAME-OF-FORTY-BYTES-OR-MORE-NOT-ASKED-EVER" };
		char *nn[2] = { "ZNONE", "k" };
		char *rf[2] = { "ZREFUSE", "k" };
		char *wn[1] = { "ZWNOKEY" };
		char *wo[2] = { "ZWRITE", "xk" };
		char *wr[2] = { "ZWRITE", "k" };
		char *rd[2] = { "ZREAD", "k" };
		char *ob[3] = { "OBJECT", "ENCODING", "k" };
		char *fl[2] = { "ZFAIL", "k" };

		CHK(unknown(2, mv) == 0 && strstr(fail_msg, "multi is not passed"),
			"G: MULTI - never passed, whatever Redis says");
		CHK(unknown(5, cp) == 0 && strstr(fail_msg, "COPY ... DB"), "G: COPY ... DB - refused");
		CHK(unknown(1, lg) == 0 && !strcmp(fail_msg, "upstream: unknown command"),
			"G: a 40-byte name - unknown, not asked");
		CHK(unknown(2, nn) == 0 && strstr(fail_msg, "the upstream has none"),
			"G: Redis has none - unknown command");
		CHK(unknown(2, rf) == 0 && strstr(fail_msg, "zrefuse is not passed - admin"),
			"G: refused by its class - with the reason");
		CHK(unknown(1, wn) == 0 && strstr(fail_msg, "names no key"),
			"G: a write naming no key - refused");
		CHK(unknown(2, wo) == 0 && strstr(fail_msg, "outside upstream_prefixes"),
			"G: a key outside the prefixes - refused");
		CHK(unknown(2, wr) == 0 && runs == 1 && run_nk == 1 && run_kidx[0] == 1 &&
			uc->pass_w == 1, "G: a write - run by the writer with its key");
		CHK(unknown(2, rd) == 1 && prq == 1 && uc->pass_r == 1,
			"G: a read - handed to the pass reader");
		CHK(unknown(3, ob) == 1 && !strcmp(asked, "object|encoding") && prq == 2,
			"G: OBJECT ENCODING - the subcommand's class (a read) wins");
		CHK(unknown(2, fl) == -1, "G: the class not read - -1 (the connection)");
	}

	/* H: binds, copy expiry, through, allowed */
	CHK(pc_upstream_binds("c", 1) == 1 && pc_upstream_binds("c.nofall", 8) == 2 &&
		pc_upstream_binds("d", 1) == 0, "H: binds - the collection 1, its companion 2");
	CHK(pc_upstream_copy_exp("c", 1, 0) == 0 && pc_upstream_copy_exp("c", 1, 10) == 1009 &&
		pc_upstream_copy_exp("d", 1, 10) == 1010,
		"H: a copy's expiry - a tick early on a bound collection, never 0 for a ttl");
	CHK(pc_upstream_through("c", 1) && !pc_upstream_through("d", 1) &&
		pc_upstream_allowed("c", 1, "k", 1) && !pc_upstream_allowed("c", 1, "xk", 2),
		"H: through and allowed");

	/* I: a peer's copy marked "t" passively, with its version */
	store_rc = 0;
	pc_upstream_note_copy("c", 1, "k", 1, 0, 42);
	CHK(uc->copies_marked == 1 && sh_removed == 1 && !strcmp(store_val, "t") &&
		store_fl == PCACHE_F_PASSIVE && store_ver == 42, "I: marked t, passive, version 42");
	store_rc = PCACHE_E_OLDER;
	pc_upstream_note_copy("c", 1, "k", 1, 0, 41);
	CHK(uc->copies_premarked == 1 && uc->copies_marked == 1,
		"I: the author's newer mark first - premarked");
	pc_upstream_note_copy("c", 1, "xk", 2, 0, 43);
	CHK(sh_removed == 2, "I: outside the prefixes - not marked");
	CHK(pc_upstream_mark_held("c.nofall", 8, "held", 4) == 1 &&
		pc_upstream_mark_held("c.nofall", 8, "gone", 4) == 0 &&
		pc_upstream_mark_held("c", 1, "held", 4) == 0,
		"I: mark_held - the companion's key held in the collection");

	/* J: the RESP door's unknown command */
	{
		char *av[2] = { "ZREAD", "k" };
		size_t al[2] = { 5, 1 };
		static char conn;

		CHK(pc_upstream_resp_pass("c", 1, av, al, 2, NULL, &conn) == PC_UPG_PROCEED,
			"J: upstream_unknown off - proceed");
		uc->unknown_pass = 1;
		CHK(pc_upstream_resp_pass("c", 1, av, al, 2, NULL, &conn) == PC_UPG_HELD &&
			holds_req && holds_req == (int)uc->wq_head->id, "J: passed - held under its id");
		uc->wq_max = 0;
		CHK(pc_upstream_resp_pass("c", 1, av, al, 2, NULL, &conn) == PC_UPG_ANSWERED &&
			answers == 1, "J: the queue full - answered on the door");
		drain_q();
	}

	printf("%s\n", fails ? "upwgatetest: FAILED" : "upwgatetest: passed");
	return fails != 0;
}

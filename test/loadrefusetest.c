/* SPDX-License-Identifier: GPL-2.0-or-later */
/* loadrefusetest.c - perfload's verdict on a restore reply (perfload.c compiled in, its main
 * renamed): a chunk whose records the daemon refused, or whose reply cannot be read, is not done;
 * a manifest of many files is read whole; perfload.done skips a chunk only for the target and
 * the mode that loaded it; a thread that cannot be started fails its job and is not joined; the
 * enable secret reaches the daemon as it is; --no-route sends to the --to address and a routed
 * record to its owner by node id; a re-routed record does not stop its batch's first hops from
 * being re-routed; SIGPIPE is ignored and the secrets leave the command line.  The daemon is
 * stubbed: FAKE is a handle no socket is behind. */
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include "../lib/perfd.h"

static int test_create(pthread_t *t, const pthread_attr_t *a, void *(*fn)(void *), void *arg);
static int test_join(pthread_t t, void **ret);
static perfd_t *test_connect(const char *host, int port, const perfd_opts *opts);
static char *test_command(perfd_t *p, const char *method, const char *params);
static int test_enable(perfd_t *p, const char *secret);
static void test_free(perfd_t *p);
static const char *test_error(const perfd_t *p);
static int test_owner_of(perfd_t *p, const char *col, const char *key);
static int test_member_info(const perfd_t *p, int i, char *addr, size_t acap, int *port, int *node,
		int *active);
static int test_append_tree(perfd_t *p, const char *method, const unsigned char *params, size_t plen);
#define pthread_create test_create
#define pthread_join test_join
#define perfd_connect test_connect
#define perfd_command test_command
#define perfd_enable test_enable
#define perfd_free test_free
#define perfd_error test_error
#define perfd_owner_of test_owner_of
#define perfd_member_info test_member_info
#define perfd_append_tree test_append_tree
#define main perfload_main
#include "../cli/perfload.c"
#undef main
#undef pthread_create
#undef pthread_join
#undef perfd_connect
#undef perfd_command
#undef perfd_enable
#undef perfd_free
#undef perfd_error
#undef perfd_owner_of
#undef perfd_member_info
#undef perfd_append_tree

/* ---- the stubbed daemon: a handle no socket is behind ---- */
static char fake_handle[64];
#define FAKE ((perfd_t *)(void *)fake_handle)
static int fake_dials;                 /* 1 = perfd_connect hands out FAKE */
static const char *fake_enable;        /* the daemon's [secrets] enable */
/* the routing handle's own member list: node ids in ITS order */
static const int fake_nodes[] = { 2, 1 };

static perfd_t *test_connect(const char *host, int port, const perfd_opts *opts)
{
	return fake_dials ? FAKE : perfd_connect(host, port, opts);
}

/* an `enable` sent as JSON text: the secret the daemon would read out of it */
static char *test_command(perfd_t *p, const char *method, const char *params)
{
	static struct pc_jtok toks[16];
	char sec[512];
	int n, t, sl;

	if (p != FAKE)
		return perfd_command(p, method, params);
	if (strcmp(method, "enable") || !params)
		return NULL;
	n = pc_json_parse(params, strlen(params), toks, 16);
	t = n > 0 ? pc_json_get(params, toks, n, 0, "secret") : -1;
	sl = t >= 0 ? pc_json_unescape(params, &toks[t], sec, sizeof sec - 1) : -1;
	if (sl < 0)
		return NULL;
	sec[sl] = 0;
	return fake_enable && !strcmp(sec, fake_enable) ? strdup("{\"privileged\":true}") : NULL;
}

static int test_enable(perfd_t *p, const char *secret)
{
	if (p != FAKE)
		return perfd_enable(p, secret);
	return fake_enable && secret && !strcmp(secret, fake_enable) ? 0 : -1;
}

static void test_free(perfd_t *p)
{
	if (p != FAKE)
		perfd_free(p);
}

static const char *test_error(const perfd_t *p)
{
	return p == FAKE ? "refused by the stub" : perfd_error(p);
}

static int test_owner_of(perfd_t *p, const char *col, const char *key)
{
	return p == FAKE ? 0 : perfd_owner_of(p, col, key);
}

static int test_member_info(const perfd_t *p, int i, char *addr, size_t acap, int *port, int *node,
		int *active)
{
	if (p != FAKE)
		return perfd_member_info(p, i, addr, acap, port, node, active);
	if (i < 0 || i >= 2)
		return -1;
	if (node)
		*node = fake_nodes[i];
	return 0;
}

static int test_append_tree(perfd_t *p, const char *method, const unsigned char *params, size_t plen)
{
	return p == FAKE ? 0 : perfd_append_tree(p, method, params, plen);
}

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* fail_create = N: the Nth create from here on fails as at the thread limit; a join of an id
 * no create returned is counted, not done */
static int fail_create, creates, bogus_joins, nlive;
static pthread_t live[64];

static int test_create(pthread_t *t, const pthread_attr_t *a, void *(*fn)(void *), void *arg)
{
	int rc;

	if (fail_create && ++creates == fail_create)
		return EAGAIN;
	rc = pthread_create(t, a, fn, arg);
	if (rc == 0 && nlive < 64)
		live[nlive++] = *t;
	return rc;
}

static int test_join(pthread_t t, void **ret)
{
	int i;

	for (i = 0; i < nlive; i++)
		if (pthread_equal(live[i], t)) {
			live[i] = live[--nlive];
			return pthread_join(t, ret);
		}
	bogus_joins++;
	return ESRCH;
}

static void *idle(void *a)
{
	return a;
}

/* a restore reply map of @n "name", count pairs */
static size_t reply(unsigned char *buf, size_t cap, int n, const char *const *k, const long long *v)
{
	struct pc_tw w;
	int i;

	pc_tw_init(&w, buf, cap);
	pc_tw_map(&w);
	for (i = 0; i < n; i++) {
		pc_tw_key(&w, k[i]);
		pc_tw_i64(&w, v[i]);
	}
	pc_tw_end(&w);
	return pc_tw_done(&w) == 0 ? w.n : 0;
}

/* one chunk of five records answered by @res: 1 = perfload marked it done */
static int chunk_done(struct job *j, const unsigned char *res, size_t rn)
{
	static unsigned char tree[1];
	struct sent s = { .tree = tree, .nrec = 5 };
	struct file f;

	memset(&f, 0, sizeof f);
	snprintf(f.name, sizeof f.name, "dc-0001.pcd");
	f.records = 5;
	drain_reply(j, &s, res, rn);
	chunk_end(j, &f);
	return f.done;
}

int main(void)
{
	static char dir[] = "/var/tmp/loadrefusetest.XXXXXX";
	static const char *const ok5[] = { "stored" }, *const ref[] = { "stored", "refused" };
	static const char *const bad[] = { "stored", "bad" };
	static const long long v5[] = { 5 }, v32[] = { 3, 2 }, v41[] = { 4, 1 };
	unsigned char buf[256];
	struct opts o;
	struct shared sh;
	struct job j;
	char cmd[128];
	size_t n;

	if (!mkdtemp(dir)) {
		printf("  FAIL mkdtemp\n");
		return 1;
	}
	memset(&o, 0, sizeof o);
	memset(&sh, 0, sizeof sh);
	memset(&j, 0, sizeof j);
	o.dir = dir;
	o.host = "127.0.0.1";
	o.port = 6479;
	o.policy = "newer";
	sh.o = &o;
	pthread_mutex_init(&sh.mx, NULL);
	j.sh = &sh;

	n = reply(buf, sizeof buf, 1, ok5, v5);
	CHK(n && chunk_done(&j, buf, n), "every record stored: the chunk is done");
	n = reply(buf, sizeof buf, 2, ref, v32);
	CHK(n && !chunk_done(&j, buf, n), "2 of 5 refused (full, or oversized): the chunk is not done");
	n = reply(buf, sizeof buf, 2, bad, v41);
	CHK(n && !chunk_done(&j, buf, n), "1 of 5 bad: the chunk is not done");
	CHK(!chunk_done(&j, (const unsigned char *)"\xff\xff", 2), "a reply that does not parse: not done");
	n = reply(buf, sizeof buf, 1, ok5, v5);
	CHK(n && chunk_done(&j, buf, n), "and the next clean chunk is done again");
	CHK(sh.refused == 2 && sh.bad == 1, "the tally still counts them (refused %llu, bad %llu)",
		sh.refused, sh.bad);

	/* a manifest of 8,000 files - more than a fixed array of 2^17 tokens holds at 19 a file */
	{
		struct shared ms;
		char path[600];
		FILE *f;
		int i, rc;

		snprintf(path, sizeof path, "%s/manifest.json", dir);
		f = fopen(path, "w");
		if (f) {
			fprintf(f, "{\"format\":\"perfdump-format\",\"format_version\":%d,"
				"\"tool\":\"perfdump 0.2\",\"source\":\"x:1\",\"started\":1,\"threads\":1,"
				"\"collections\":[{\"name\":\"c\",\"buckets\":1024}],\"files\":[", PCD_FORMAT);
			for (i = 0; i < 8000; i++)
				fprintf(f, "%s{\"file\":\"c.%04d.pcd\",\"collection\":\"c\",\"bucket_lo\":0,"
					"\"bucket_hi\":1024,\"records\":0,\"bytes\":4,\"crc32\":1,\"zstd\":0,"
					"\"complete\":true}", i ? "," : "", i);
			fprintf(f, "],\"records\":0,\"bytes\":0}\n");
			fclose(f);
		}
		memset(&ms, 0, sizeof ms);
		ms.o = &o;
		rc = manifest_read(&ms);
		CHK(rc == 0 && ms.nfiles == 8000, "a manifest of 8000 files is read whole (rc %d, %d files)",
			rc, ms.nfiles);
		free(ms.files);
	}

	/* perfload.done skips a chunk only for a run to the same target in the same mode */
	{
		static char d2[] = "/var/tmp/loadrefusetest.XXXXXX";
		struct opts o2 = o;
		struct shared ds;
		struct file fs[3];
		char path[600], last[600] = "", line[600];
		FILE *f;
		int i;

		if (!mkdtemp(d2)) {
			printf("  FAIL mkdtemp\n");
			return 1;
		}
		o2.dir = d2;
		memset(&ds, 0, sizeof ds);
		ds.o = &o2;
		pthread_mutex_init(&ds.mx, NULL);
		memset(fs, 0, sizeof fs);
		for (i = 0; i < 3; i++) {
			snprintf(fs[i].name, sizeof fs[i].name, "dc-%04d.pcd", i + 1);
			fs[i].records = 5;
		}
		ds.files = fs;
		ds.nfiles = 3;
		snprintf(path, sizeof path, "%s/perfload.done", d2);
		f = fopen(path, "w");
		if (f) {
			fputs("dc-0001.pcd 5 127.0.0.1:6479 newer\n"
				"dc-0002.pcd 5 192.0.2.9:6479 newer\n"
				"dc-0003.pcd 5 127.0.0.1:6479 set\n", f);
			fclose(f);
		}
		done_read(&ds);
		CHK(fs[0].done && !fs[1].done && !fs[2].done && ds.skipped == 1,
			"a restore run to 127.0.0.1:6479 skips only the chunk it loaded there "
			"(done %d %d %d, skipped %d)", fs[0].done, fs[1].done, fs[2].done, ds.skipped);

		o2.via_set = 1;
		done_mark(&ds, &fs[1]);
		if (ds.donef)
			fclose(ds.donef);
		ds.donef = NULL;
		f = fopen(path, "r");
		while (f && fgets(line, sizeof line, f))
			snprintf(last, sizeof last, "%s", line);
		if (f)
			fclose(f);
		CHK(!strcmp(last, "dc-0002.pcd 5 127.0.0.1:6479 set\n"),
			"a --via-set run records its mode as 'set': %s", last);

		for (i = 0; i < 3; i++)
			fs[i].done = 0;
		ds.skipped = 0;
		done_read(&ds);
		CHK(!fs[0].done && fs[1].done && fs[2].done && ds.skipped == 2,
			"a --via-set run skips only what --via-set runs loaded there (done %d %d %d)",
			fs[0].done, fs[1].done, fs[2].done);
		pthread_mutex_destroy(&ds.mx);
		snprintf(cmd, sizeof cmd, "rm -rf '%s'", d2);
		if (system(cmd) != 0)
			printf("  (could not remove %s)\n", d2);
	}

	/* a pass whose second thread cannot be started: its job fails, only started threads are joined */
	{
		struct job pj[3];
		pthread_t pth[3];
		int i;

		memset(pj, 0, sizeof pj);
		memset(pth, 0, sizeof pth);
		for (i = 0; i < 3; i++) {
			pj[i].sh = &sh;
			pj[i].idx = i;
		}
		creates = bogus_joins = 0;
		fail_create = 2;
		run_pass(pth, pj, 3, idle);
		fail_create = 0;
		CHK(!pj[0].failed && pj[1].failed && !pj[2].failed && bogus_joins == 0 && nlive == 0,
			"the thread pthread_create refused fails its job and is not joined "
			"(failed %d %d %d, joins of no thread %d, left unjoined %d)",
			pj[0].failed, pj[1].failed, pj[2].failed, bogus_joins, nlive);
	}

	/* T214: the enable secret is sent as it is - one with a quote and a backslash in it too */
	{
		static const char hard[] = "pa\\ss\"word";
		struct opts eo = o;
		struct shared es;
		perfd_t *p;

		memset(&es, 0, sizeof es);
		es.o = &eo;
		fake_dials = 1;
		fake_enable = hard;
		eo.enable = hard;
		p = dial(&es, "192.0.2.1", 6479, 0);
		CHK(p == FAKE, "T214 an enable secret with '\"' and '\\' in it raises privilege (%s)",
			p ? "privileged" : "refused");
		eo.enable = "not-it";
		p = dial(&es, "192.0.2.1", 6479, 0);
		CHK(p == NULL, "T214 a wrong one is still refused");
		fake_dials = 0;
		fake_enable = NULL;
	}

	/* T215, T216: two members, node 1 and node 2; the routing handle lists them the other way round */
	{
		struct opts ro = o;
		struct shared rs;
		struct job rj;
		struct handle *h;
		struct pc_tw w;
		int i, ok;

		memset(&rs, 0, sizeof rs);
		memset(&rj, 0, sizeof rj);
		ro.depth = 8;
		ro.batch = 100;
		ro.route = 0;
		rs.o = &ro;
		pthread_mutex_init(&rs.mx, NULL);
		rs.nmem = 2;
		snprintf(rs.mem[0].addr, sizeof rs.mem[0].addr, "192.0.2.1");
		rs.mem[0].node = 1;
		snprintf(rs.mem[1].addr, sizeof rs.mem[1].addr, "192.0.2.2");
		rs.mem[1].node = 2;
		rj.sh = &rs;
		rj.col = "c";
		ok = handles_init(&rj) == 0;
		h = ok ? pick(&rj, "c", "k") : NULL;
		CHK(h && h->mem == -1, "T215 --no-route sends to the --to address, not to member 0 (handle of "
			"member %d)", h ? h->mem : -2);
		ro.route = 1;
		rj.disc = FAKE;
		h = ok ? pick(&rj, "c", "k") : NULL;
		CHK(h && h->mem >= 0 && rs.mem[h->mem].node == 2,
			"T215 the owner the routing handle names (its member 0, node 2) gets the record "
			"(node %d)", h && h->mem >= 0 ? rs.mem[h->mem].node : -1);
		rj.disc = NULL;

		/* T216: a batch to node 1 holding a re-routed record and a first-hop one; the reply names
		 * both misrouted to node 2 - the first hop goes on, the re-route stays refused */
		rj.hs[0].p = FAKE;
		batch_add(&rj, &rj.hs[0], NULL, 0, "k0", 2, "v", 1, 0, 1, 0, 1);
		batch_add(&rj, &rj.hs[0], NULL, 0, "k1", 2, "v", 1, 0, 1, 0, 0);
		batch_send(&rj, &rj.hs[0]);
		pc_tw_init(&w, buf, sizeof buf);
		pc_tw_map(&w);
		pc_tw_key(&w, "refused");
		pc_tw_i64(&w, 2);
		pc_tw_key(&w, "misrouted");
		pc_tw_arr(&w);
		for (i = 0; i < 2; i++) {
			pc_tw_arr(&w);
			pc_tw_i64(&w, i);
			pc_tw_i64(&w, 2);
			pc_tw_end(&w);
		}
		pc_tw_end(&w);
		pc_tw_end(&w);
		CHK(rj.hs[0].nsent == 1 && pc_tw_done(&w) == 0, "T216 the batch went out (%d)", rj.hs[0].nsent);
		if (rj.hs[0].nsent == 1 && pc_tw_done(&w) == 0)
			drain_reply(&rj, &rj.hs[0].sent[0], buf, w.n);
		CHK(rs.rerouted == 1 && rs.refused == 1 && rj.hs[1].nrec == 1,
			"T216 the first-hop record is re-sent to node 2, the re-routed one is not "
			"(rerouted %llu, refused %llu, queued for node 2: %d)", rs.rerouted, rs.refused,
			rj.hs[1].nrec);
		for (i = 0; rj.hs && i < rj.nh; i++) {
			int k;

			for (k = 0; k < rj.hs[i].nsent; k++)
				sent_free(&rj.hs[i].sent[k]);
			pc_tw_free(&rj.hs[i].w);
			free(rj.hs[i].roff);
			free(rj.hs[i].rlen);
			free(rj.hs[i].rhop);
			free(rj.hs[i].sent);
		}
		free(rj.hs);
		pthread_mutex_destroy(&rs.mx);
	}

	/* T217 T218: SIGPIPE ignored from the start; the secrets leave the command line */
	{
		char a0[] = "perfload", a1[] = "-a", a2[] = "client-s3cret", a3[] = "--enable",
			a4[] = "enable-s3cret", a5[] = "-V";
		char *av[] = { a0, a1, a2, a3, a4, a5, NULL };
		struct sigaction sa;
		int rc, save, nul;

		signal(SIGPIPE, SIG_DFL);
		fflush(stdout);
		save = dup(1);
		nul = open("/dev/null", O_WRONLY);
		if (nul >= 0) {
			dup2(nul, 1);
			close(nul);
		}
		rc = perfload_main(6, av);
		fflush(stdout);
		if (save >= 0) {
			dup2(save, 1);
			close(save);
		}
		memset(&sa, 0, sizeof sa);
		sigaction(SIGPIPE, NULL, &sa);
		CHK(rc == 0 && sa.sa_handler == SIG_IGN, "T217 SIGPIPE is ignored: a reset connection is "
			"counted as failed, not a silent death (rc %d)", rc);
		CHK(!strstr(a2, "s3cret") && !strstr(a4, "s3cret"),
			"T218 -a's and --enable's arguments are overwritten: [%s] [%s]", a2, a4);
		signal(SIGPIPE, SIG_DFL);
	}

	if (sh.donef)
		fclose(sh.donef);
	snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
	if (system(cmd) != 0)
		printf("  (could not remove %s)\n", dir);
	printf("loadrefusetest: %s\n", fails ? "FAILED" : "all passed");
	return fails ? 1 : 0;
}

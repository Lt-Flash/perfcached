/* SPDX-License-Identifier: GPL-2.0-or-later */
/* dumpchunktest.c - perfdump's chunk bookkeeping (perfdump.c compiled in, its main renamed):
 * a manifest of more files than a fixed token array holds is read back by --inspect; a chunk's
 * path is built from its record while the table cannot move; a walker that cannot be started
 * fails its job; a chunk or manifest path that does not fit, or a collection name with a '/', opens
 * nothing; --inspect reads nothing from a manifest it cannot measure; SIGPIPE is ignored and -a's
 * secret leaves the command line; a child's exit status is read with SIGCHLD ignored by the
 * parent. */
#include <pthread.h>
#include <signal.h>

static int test_unlock(pthread_mutex_t *m);
static int test_create(pthread_t *t, const pthread_attr_t *a, void *(*fn)(void *), void *arg);
#define pthread_mutex_unlock test_unlock
#define pthread_create test_create
#define main perfdump_main
#include "../cli/perfdump.c"
#undef main
#undef pthread_mutex_unlock
#undef pthread_create

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* armed: the next unlock of this table's mutex is another walker growing it - the table moves
 * and the old block is left holding a stale name */
static struct shared *move_on_unlock;
static struct chunkrec *moved_from;

static int test_unlock(pthread_mutex_t *m)
{
	struct shared *sh = move_on_unlock;
	int rc = pthread_mutex_unlock(m), i;

	if (sh && m == &sh->mx) {
		struct chunkrec *n = malloc((size_t)sh->capchunks * sizeof *n);

		move_on_unlock = NULL;
		if (n) {
			memcpy(n, sh->chunks, (size_t)sh->capchunks * sizeof *n);
			for (i = 0; i < sh->capchunks; i++)
				snprintf(sh->chunks[i].file, sizeof sh->chunks[i].file, "stale");
			moved_from = sh->chunks;
			sh->chunks = n;
		}
	}
	return rc;
}

/* set: every thread create fails as at the thread limit (EAGAIN) */
static int create_fails;

static int test_create(pthread_t *t, const pthread_attr_t *a, void *(*fn)(void *), void *arg)
{
	return create_fails ? EAGAIN : pthread_create(t, a, fn, arg);
}

/* a chunk of no records as chunk_close leaves it (the magic, the trailer); its crc */
static uint32_t empty_chunk(const char *dir, const char *name)
{
	unsigned char t[12];
	char path[512];
	uint32_t crc;
	FILE *f;

	put32(t, 0xFFFFFFFFu);
	put64(t + 4, 0);
	crc = crc32_upd(0, PCD_MAGIC, 4);
	crc = crc32_upd(crc, t, sizeof t);
	snprintf(path, sizeof path, "%s/%s", dir, name);
	f = fopen(path, "wb");
	if (f) {
		if (fwrite(PCD_MAGIC, 1, 4, f) != 4 || fwrite(t, 1, sizeof t, f) != sizeof t)
			printf("  ..   short write on %s\n", path);
		fclose(f);
	}
	return crc;
}

/* perfdump_main(@ac, @av) with its per-file lines kept off the log */
static int quiet_main(int ac, char **av)
{
	int save, nul, rc;

	fflush(stdout);
	save = dup(1);
	nul = open("/dev/null", O_WRONLY);
	if (nul >= 0) {
		dup2(nul, 1);
		close(nul);
	}
	rc = perfdump_main(ac, av);
	fflush(stdout);
	if (save >= 0) {
		dup2(save, 1);
		close(save);
	}
	return rc;
}

int main(void)
{
	static char dir[] = "/var/tmp/dumpchunktest.XXXXXX";
	struct shared sh;
	struct opts o;
	char cmd[600];
	int i;

	if (!mkdtemp(dir)) {
		printf("  FAIL mkdtemp\n");
		return 1;
	}
	crc_init();

	printf("--- A. a manifest of 8,000 files (19 tokens each) reads back\n");
	{
		const int nf = 8000;
		char *av[] = { "perfdump", "--inspect", dir, NULL };

		memset(&sh, 0, sizeof sh);
		memset(&o, 0, sizeof o);
		o.out = dir;
		o.threads = 1;
		sh.o = &o;
		sh.ncols = 1;
		snprintf(sh.cols[0], sizeof sh.cols[0], "c");
		sh.nb[0] = 1024;
		sh.chunks = calloc((size_t)nf, sizeof *sh.chunks);
		if (!sh.chunks) {
			printf("  FAIL calloc\n");
			return 1;
		}
		for (i = 0; i < nf; i++) {
			struct chunkrec *r = &sh.chunks[i];

			snprintf(r->col, sizeof r->col, "c");
			snprintf(r->file, sizeof r->file, "c.%04d.pcd", i);
			r->complete = 1;
			r->crc = empty_chunk(dir, r->file);
		}
		sh.nchunks = nf;
		CHK(manifest_write(&sh) == 0, "A1 the manifest of %d files is written", nf);
		CHK(quiet_main(3, av) == 0, "A2 perfdump --inspect reads it and finds every file ok");
		free(sh.chunks);
	}

	printf("--- B. chunk_open names the file from its record before another walker can move the table\n");
	{
		struct job j;
		struct chunk c;
		char want[600];

		memset(&sh, 0, sizeof sh);
		memset(&o, 0, sizeof o);
		memset(&j, 0, sizeof j);
		memset(&c, 0, sizeof c);
		o.out = dir;
		o.threads = 2;
		sh.o = &o;
		pthread_mutex_init(&sh.mx, NULL);
		sh.ncols = 1;
		snprintf(sh.cols[0], sizeof sh.cols[0], "b");
		sh.nb[0] = 1024;
		j.sh = &sh;
		j.hi = 1024;
		move_on_unlock = &sh;
		snprintf(want, sizeof want, "%s/b.0000.pcd", dir);
		CHK(chunk_open(&sh, &j, &c) == 0 && !strcmp(c.path, want),
			"B1 the chunk's path is its own name (%s), not the moved table's old block", c.path);
		if (c.f)
			fclose(c.f);
		free(moved_from);
		free(sh.chunks);
		pthread_mutex_destroy(&sh.mx);
	}

	printf("--- C. a walker that cannot be started fails its job\n");
	{
		struct job jobs[2];
		pthread_t th[2];
		int n;

		memset(&sh, 0, sizeof sh);
		memset(&o, 0, sizeof o);
		memset(jobs, 0, sizeof jobs);
		memset(th, 0, sizeof th);
		o.out = dir;
		o.threads = 2;
		sh.o = &o;
		pthread_mutex_init(&sh.mx, NULL);
		sh.ncols = 1;
		snprintf(sh.cols[0], sizeof sh.cols[0], "w");
		sh.nb[0] = 4;
		create_fails = 1;
		n = start_collection(&sh, 0, jobs, th);
		create_fails = 0;
		CHK(n == 2 && jobs[0].failed && jobs[1].failed,
			"C1 both walkers refused by pthread_create: their jobs are failed (%d, %d of %d)",
			jobs[0].failed, jobs[1].failed, n);
		pthread_mutex_destroy(&sh.mx);
	}

	printf("--- D. a path that does not fit, or a collection name that is not a file name, opens nothing\n");
	{
		/* --out = the test's directory padded with "/." to 505 characters: "<out>/d.0000.pcd" cut
		 * at 511 is "<out>/d.00", a real file in that directory, the same for every chunk */
		char longout[512], sub[600], want[600];
		struct job j;
		struct chunk c;
		size_t n;
		int rc;

		n = (size_t)snprintf(longout, sizeof longout, "%s", dir);
		while (n + 2 <= 505) {
			memcpy(longout + n, "/.", 3);
			n += 2;
		}
		memset(&sh, 0, sizeof sh);
		memset(&o, 0, sizeof o);
		memset(&j, 0, sizeof j);
		memset(&c, 0, sizeof c);
		o.out = longout;
		o.threads = 1;
		sh.o = &o;
		pthread_mutex_init(&sh.mx, NULL);
		sh.ncols = 1;
		snprintf(sh.cols[0], sizeof sh.cols[0], "d");
		sh.nb[0] = 16;
		j.sh = &sh;
		j.hi = 16;
		rc = chunk_open(&sh, &j, &c);
		CHK(rc != 0 && !c.f && sh.nchunks == 0,
			"D1 an --out of %zu characters: chunk_open refuses the cut path "
			"(rc %d, %d chunk(s) listed)", strlen(longout), rc, sh.nchunks);
		if (c.f)
			fclose(c.f);
		CHK(manifest_write(&sh) != 0,
			"D2 and manifest_write does not write a cut manifest path and call it done");

		/* a name with a '/' in it, from a node's stats: no file outside --out */
		snprintf(sub, sizeof sub, "%s/sub", dir);
		if (mkdir(sub, 0755) != 0)
			printf("  ..   mkdir %s: %s\n", sub, strerror(errno));
		memset(&c, 0, sizeof c);
		o.out = dir;
		snprintf(sh.cols[0], sizeof sh.cols[0], "sub/x");
		rc = chunk_open(&sh, &j, &c);
		snprintf(want, sizeof want, "%s/sub/x.0001.pcd", dir);
		CHK(rc != 0 && !c.f && access(want, F_OK) != 0 && sh.nchunks == 0,
			"D3 a collection named 'sub/x' makes no file under --out/sub (rc %d)", rc);
		if (c.f)
			fclose(c.f);
		free(sh.chunks);
		pthread_mutex_destroy(&sh.mx);
	}

	printf("--- E. --inspect on a manifest.json that is a FIFO reads nothing from it\n");
	{
		static char blk[1 << 16];
		char fdir[600], fifo[700];
		pid_t w, r;
		int ws = 0, rs = 0;

		snprintf(fdir, sizeof fdir, "%s/fifo", dir);
		snprintf(fifo, sizeof fifo, "%s/manifest.json", fdir);
		if (mkdir(fdir, 0755) != 0 || mkfifo(fifo, 0600) != 0)
			printf("  ..   mkfifo %s: %s\n", fifo, strerror(errno));
		fflush(stdout);
		/* the writer offers 1 MB, past any pipe's buffer: it gets it all out only if
		 * inspect reads it - into a buffer sized from ftell's -1 */
		w = fork();
		if (w == 0) {
			int fd, i;
			size_t total = 0;

			alarm(30);
			signal(SIGPIPE, SIG_IGN);
			fd = open(fifo, O_WRONLY);
			memset(blk, 'A', sizeof blk);
			for (i = 0; fd >= 0 && i < 16; i++) {
				ssize_t k = write(fd, blk, sizeof blk);

				if (k <= 0)
					break;
				total += (size_t)k;
			}
			_exit(total == 16 * sizeof blk ? 1 : 0);
		}
		r = fork();
		if (r == 0) {
			int nul = open("/dev/null", O_WRONLY);

			alarm(30);
			if (nul >= 0) {
				dup2(nul, 1);
				dup2(nul, 2);
			}
			_exit(inspect(fdir));
		}
		if (r > 0)
			waitpid(r, &rs, 0);
		if (w > 0)
			waitpid(w, &ws, 0);
		CHK(r > 0 && WIFEXITED(rs) && WEXITSTATUS(rs) == 1,
			"E1 inspect refuses a manifest it cannot measure (%s %d)",
			WIFEXITED(rs) ? "exit" : "signal", WIFEXITED(rs) ? WEXITSTATUS(rs) : WTERMSIG(rs));
		CHK(w > 0 && WIFEXITED(ws) && WEXITSTATUS(ws) == 0,
			"E2 and read none of the 1 MB offered (the writer %s %d)",
			WIFEXITED(ws) ? "exit" : "signal", WIFEXITED(ws) ? WEXITSTATUS(ws) : WTERMSIG(ws));
	}

	printf("--- F. T217 T218: SIGPIPE ignored from the start; -a's secret leaves the command line\n");
	{
		char a0[] = "perfdump", a1[] = "-a", a2[] = "client-s3cret", a3[] = "-V";
		char *av[] = { a0, a1, a2, a3, NULL };
		struct sigaction sa;
		int rc;

		signal(SIGPIPE, SIG_DFL);
		rc = quiet_main(4, av);
		memset(&sa, 0, sizeof sa);
		sigaction(SIGPIPE, NULL, &sa);
		CHK(rc == 0 && sa.sa_handler == SIG_IGN, "F1 SIGPIPE is ignored: a reset connection is an "
			"error to report, not a silent death (rc %d)", rc);
		CHK(!strstr(a2, "s3cret"), "F2 -a's argument is overwritten: [%s]", a2);
		signal(SIGPIPE, SIG_DFL);
	}

	printf("--- G. a SIGCHLD ignored by whoever started the tool: a child's exit status is still read\n");
	{
		char *t_av[] = { "true", NULL }, *f_av[] = { "false", NULL };
		struct sigaction sa;
		int rt, rf;

		/* as a supervisor that ignores SIGCHLD leaves it across exec */
		signal(SIGCHLD, SIG_IGN);
		rt = spawn_run(t_av);
		signal(SIGCHLD, SIG_IGN);
		rf = spawn_run(f_av);
		CHK(rt == 0, "G1 `true` exited 0 and is read as 0, not -1 from ECHILD (got %d)", rt);
		CHK(rf == 1, "G2 `false` is still read as its own 1 (got %d)", rf);
		sigaction(SIGCHLD, NULL, &sa);
		CHK(sa.sa_handler == SIG_DFL, "G3 the disposition is the default after a spawn");
		/* the tool ignores SIGPIPE; its children must not: bit 12 of SigIgn is SIGPIPE (13) */
		{
			char *p_av[] = { "sh", "-c", "exit $(( (0x$(sed -n 's/^SigIgn:[[:space:]]*//p' "
				"/proc/self/status) >> 12) & 1 ))", NULL };
			int rp;

			signal(SIGPIPE, SIG_IGN);
			rp = spawn_run(p_av);
			signal(SIGPIPE, SIG_DFL);
			CHK(rp == 0, "G4 a child spawned while SIGPIPE is ignored gets the default back (got %d)", rp);
		}
		signal(SIGCHLD, SIG_DFL);
	}

	snprintf(cmd, sizeof cmd, "rm -rf '%s'", dir);
	if (system(cmd) != 0)
		printf("  ..   could not remove %s\n", dir);
	/* the write bound is the read bound: perfload and --inspect stop at key + value past RECMAX */
	CHK(pcd_rec_fits(10, RECMAX - 10) && pcd_rec_fits(0, RECMAX),
		"a record of key + value = RECMAX is written");
	CHK(!pcd_rec_fits(RECMAX / 2 + 1, RECMAX / 2 + 1),
		"one whose key and value fit alone but not together is not - the readers would stop there");
	CHK(!pcd_rec_fits(RECMAX + 1, 0), "nor one whose key alone is past it");
	printf("dumpchunktest: %s\n", fails ? "FAILED" : "all passed");
	return fails ? 1 : 0;
}

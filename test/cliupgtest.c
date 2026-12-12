/* SPDX-License-Identifier: GPL-2.0-or-later */
/* cliupgtest.c - the roll driver's own parsing and spawning (perfcli.c compiled in, its main
 * renamed): the records gate's sum, the tarball's member name, the switch hook's arguments, the
 * journal's writes, plan and lock, the fleet's size; perfcli's own words: the redial's resend,
 * the jget splice, numeric words, pipe lines; the line editor on a pty; the enable secret
 * reaching the daemon as it is (the daemon stubbed: FAKE has no socket); SIGPIPE ignored and the
 * secrets off the command line. */
#include "../lib/perfd.h"

static char *test_command(perfd_t *p, const char *method, const char *params);
static int test_enable(perfd_t *p, const char *secret);
static char *test_members(perfd_t *p);
static int test_member_count(const perfd_t *p);
static int test_active_node(const perfd_t *p);
static int test_state(const perfd_t *p);
static perfd_t *test_connect(const char *host, int port, const perfd_opts *opts);
static void test_free(perfd_t *p);
static const char *test_error(const perfd_t *p);
static int test_ping(perfd_t *p);
#define perfd_command test_command
#define perfd_enable test_enable
#define perfd_members test_members
#define perfd_member_count test_member_count
#define perfd_active_node test_active_node
#define perfd_state test_state
#define perfd_connect test_connect
#define perfd_free test_free
#define perfd_error test_error
#define perfd_ping test_ping
#define main perfcli_main
#include "../cli/perfcli.c"
#undef main
#undef perfd_command
#undef perfd_enable
#undef perfd_members
#undef perfd_member_count
#undef perfd_active_node
#undef perfd_state
#undef perfd_connect
#undef perfd_free
#undef perfd_error
#undef perfd_ping
#include <signal.h>
#include <sys/ioctl.h>

static char fake_handle[64];
#define FAKE ((perfd_t *)(void *)fake_handle)
static const char *fake_enable;        /* the daemon's [secrets] enable */
static const char *fake_reply;         /* FAKE's answer to any other verb (NULL: an error) */
static int fake_calls;                 /* the verbs other than enable sent to FAKE */
static int fake_fail;                  /* the next this many of them die with the link */
static int fake_state = PERFD_ST_READY;
static int fake_connect;               /* perfd_connect hands out FAKE (a redial, a session) */
static const char *fake_members;       /* the seed's "members" reply */
static int fake_fleet_reads;           /* the driver read the fleet's members off the handle */

/* an `enable` sent as JSON text: the secret the daemon would read out of it; any other verb:
 * counted, and answered with fake_reply unless the link is to die under it */
static char *test_command(perfd_t *p, const char *method, const char *params)
{
	static struct pc_jtok toks[16];
	char sec[512];
	int n, t, sl;

	if (p != FAKE)
		return perfd_command(p, method, params);
	if (strcmp(method, "enable")) {
		fake_calls++;
		if (fake_fail > 0) {
			fake_fail--;
			fake_state = PERFD_ST_FAILED;
			return NULL;
		}
		return fake_reply ? strdup(fake_reply) : NULL;
	}
	if (!params)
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

static char *test_members(perfd_t *p)
{
	if (p != FAKE)
		return perfd_members(p);
	return fake_members ? strdup(fake_members) : NULL;
}

static int test_member_count(const perfd_t *p)
{
	if (p != FAKE)
		return perfd_member_count(p);
	fake_fleet_reads++;
	return 0;                          /* a fleet of one: the seed, which nobody can dial */
}

static int test_active_node(const perfd_t *p)
{
	return p != FAKE ? perfd_active_node(p) : 1;
}

static int test_state(const perfd_t *p)
{
	return p != FAKE ? perfd_state(p) : fake_state;
}

static perfd_t *test_connect(const char *host, int port, const perfd_opts *opts)
{
	if (fake_connect) {
		fake_state = PERFD_ST_READY;
		return FAKE;
	}
	return perfd_connect(host, port, opts);
}

static void test_free(perfd_t *p)
{
	if (p != FAKE)
		perfd_free(p);
}

static const char *test_error(const perfd_t *p)
{
	return p != FAKE ? perfd_error(p) : "fake: the link died";
}

static int test_ping(perfd_t *p)
{
	return p != FAKE ? perfd_ping(p) : 0;
}

/* linked with --wrap=tcsetattr: when seam_kill is set, a SIGTERM lands right after the line
 * editor's set to raw returns, before its next instruction */
int __real_tcsetattr(int fd, int act, const struct termios *t);
int __wrap_tcsetattr(int fd, int act, const struct termios *t);
static volatile sig_atomic_t seam_kill;

int __wrap_tcsetattr(int fd, int act, const struct termios *t)
{
	int r = __real_tcsetattr(fd, act, t);

	if (seam_kill && fd == 0 && !(t->c_lflag & ICANON)) {
		seam_kill = 0;
		raise(SIGTERM);
	}
	return r;
}

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

static char dir[] = "/var/tmp/cliupgtest.XXXXXX";

static void put(const char *name, const char *body, int mode)
{
	char path[256];
	FILE *f;

	snprintf(path, sizeof path, "%s/%s", dir, name);
	f = fopen(path, "w");
	if (f) {
		fputs(body, f);
		fclose(f);
	}
	chmod(path, (mode_t)mode);
}

/* @name's text into @buf, "" when absent */
static const char *slurp(const char *name, char *buf, size_t cap)
{
	char path[256];
	FILE *f;
	size_t n = 0;

	snprintf(path, sizeof path, "%s/%s", dir, name);
	buf[0] = 0;
	f = fopen(path, "r");
	if (f) {
		n = fread(buf, 1, cap - 1, f);
		fclose(f);
	}
	buf[n] = 0;
	return buf;
}

/* the SigIgn mask a child wrote from its /proc/<pid>/status; all ones when absent */
static unsigned long long sigign(const char *s)
{
	const char *p = strstr(s, "SigIgn:");

	return p ? strtoull(p + 7, NULL, 16) : ~0ULL;
}

#define SIGBIT(n) (1ULL << ((n) - 1))

static int lines(const char *s)
{
	int n = 0;

	for (; *s; s++)
		n += *s == '\n';
	return n;
}

/* a pty pair (master returned, slave in @slave), opened with no feature macro: /dev/ptmx */
static int pty_pair(int *slave)
{
	char path[64];
	int m = open("/dev/ptmx", O_RDWR | O_NOCTTY), n = 0, unlock = 0;

	if (m < 0)
		return -1;
	if (ioctl(m, TIOCSPTLCK, &unlock) != 0 || ioctl(m, TIOCGPTN, &n) != 0) {
		close(m);
		return -1;
	}
	snprintf(path, sizeof path, "/dev/pts/%d", n);
	*slave = open(path, O_RDWR | O_NOCTTY);
	if (*slave < 0) {
		close(m);
		return -1;
	}
	return m;
}

/* can a pty be had at all (L is skipped where not) */
static int pty_usable(void)
{
	int s, m = pty_pair(&s);

	if (m < 0)
		return 0;
	close(s);
	close(m);
	return 1;
}

/* the line le_readline returns for the keys @in typed at a raw pty (its stdin and stderr), into
 * @out; what it drew into @scr.  NULL when no pty could be had or the editor saw EOF */
static const char *typed(const char *in, size_t n, char *out, size_t cap, char *scr, size_t scap)
{
	int s, m = pty_pair(&s), o0, o2;
	struct termios t;
	const char *l;
	size_t k = 0;
	ssize_t r;

	out[0] = scr[0] = 0;
	if (m < 0)
		return NULL;
	tcgetattr(s, &t);
	cfmakeraw(&t);
	tcsetattr(s, TCSANOW, &t);
	if (write(m, in, n) != (ssize_t)n) {
		close(s);
		close(m);
		return NULL;
	}
	fflush(stdout);
	o0 = dup(0);
	o2 = dup(2);
	dup2(s, 0);
	dup2(s, 2);
	alarm(20);                         /* a key the editor waits on for ever ends the test */
	l = le_readline("> ");
	alarm(0);
	dup2(o0, 0);
	dup2(o2, 2);
	close(o0);
	close(o2);
	if (l)
		snprintf(out, cap, "%s", l);
	fcntl(m, F_SETFL, O_NONBLOCK);
	while (k + 1 < scap && (r = read(m, scr + k, scap - 1 - k)) > 0)
		k += (size_t)r;
	scr[k] = 0;
	close(s);
	close(m);
	return l ? out : NULL;
}

/* the column the editor last put the cursor at: its last ESC [ <n> C */
static int last_col(const char *scr)
{
	const char *p = scr;
	int col = -1;

	while ((p = strstr(p, "\x1b[")) != NULL) {
		char *e;
		long v = strtol(p + 2, &e, 10);

		if (e > p + 2 && *e == 'C')
			col = (int)v;
		p += 2;
	}
	return col;
}

int main(void)
{
	char buf[4096], path[256];

	if (!mkdtemp(dir)) {
		printf("  FAIL mkdtemp\n");
		return 1;
	}

	printf("--- A. the lost-records gate sums each collection's own entries\n");
	{
		/* the shape of a node's stats: collections, then root objects - one with an "entries" */
		static const char st[] = "{\"version\":\"0.7.5\",\"state\":\"ready\","
			"\"collections\":[{\"name\":\"a\",\"entries\":5,\"neg\":{\"entries\":100}},"
			"{\"name\":\"b\",\"entries\":7,\"t\":[1,{\"entries\":9}]}],"
			"\"cluster\":{\"peers_up\":2},\"negative\":{\"entries\":40}}";

		CHK(jcollections(st, NULL, 0) == 12, "A1 5 + 7 from the two collections (got %lld)",
			jcollections(st, NULL, 0));
		CHK(jcollections("{\"collections\":[]}", NULL, 0) == 0, "A2 no collection: 0");
		CHK(jcollections("{\"state\":\"ready\"}", NULL, 0) == 0, "A3 no collections key: 0");
	}
	{
		/* 0.7.5.5 counts a read-through collection's copies in its entries: the gate takes them
		 * out again (they come back as read, not at a restart); an older build's entries are records */
		static const char rt[] = "{\"collections\":[{\"name\":\"r\",\"entries\":58,"
			"\"upstream\":{\"shadow_entries\":48,\"upstreams\":[{\"shadow_entries\":48}]}},"
			"{\"name\":\"p\",\"entries\":5}]}";

		CHK(jcollections(rt, NULL, 1) == 15, "A4 0.7.5.5: 58 - 48 copies + 5 = 15 records (got %lld)",
			jcollections(rt, NULL, 1));
		CHK(jcollections(rt, NULL, 0) == 63, "A5 an older build: entries as they are, 63");
		CHK(ver_counts_copies("0.7.5.5") && ver_counts_copies("0.7.6") && ver_counts_copies("0.8.0.1") &&
			!ver_counts_copies("0.7.5.4") && !ver_counts_copies("0.7.5") && !ver_counts_copies("0.7.4.9") &&
			!ver_counts_copies(""), "A6 0.7.5.5, 0.7.6 and 0.8.0.1 count copies; 0.7.5.4, 0.7.5, 0.7.4.9 and none do not");
	}

	printf("--- A'. shard: one peer's count moves, only the fleet's sum must hold\n");
	{
		/* rc4's roll (115225): peer 870 held half of node 1's share until the reshard tick */
		struct unode b[3] = { { .node = 1, .reach = 1, .entries = 1100 },
			{ .node = 635, .reach = 1, .entries = 1333 },
			{ .node = 870, .reach = 1, .entries = 1657 } };
		struct unode a[3];
		char why[512];
		int sh = 0;

		jcollections("{\"collections\":[{\"name\":\"a\",\"mode\":\"shard\",\"entries\":3}]}", &sh, 0);
		CHK(sh == 1, "A'1 a shard collection is seen");
		jcollections("{\"collections\":[{\"name\":\"a\",\"mode\":\"eager\",\"entries\":3,"
			"\"t\":{\"mode\":\"shard\"}}]}", &sh, 0);
		CHK(sh == 0, "A'2 eager, and a nested mode is not the collection's");
		memcpy(a, b, sizeof a);
		a[0].entries = 1433; a[2].entries = 1318;
		CHK(ugate_lost(b, 3, a, 3, 635, why, sizeof why) == 1 && strstr(why, "peer=870 entries 1657 -> 1318"),
			"A'3 eager: the peer's fall is a loss (%s)", why);
		b[0].shard = b[1].shard = b[2].shard = 1;
		CHK(ugate_lost(b, 3, a, 3, 635, why, sizeof why) == 0,
			"A'4 shard: the records moved to node 1, the sum held (%s)", why);
		a[0].entries = 1100;
		CHK(ugate_lost(b, 3, a, 3, 635, why, sizeof why) == 0,
			"A'5 shard: the sum fell by 8%%, inside the margin (%s)", why);
		a[0].entries = 600;
		CHK(ugate_lost(b, 3, a, 3, 635, why, sizeof why) == 1 && strstr(why, "fleet entries 4090 -> 3251"),
			"A'6 shard: the sum fell by 20%% - a loss (%s)", why);
		a[2].reach = 0;
		CHK(ugate_lost(b, 3, a, 3, 635, why, sizeof why) == 1 && strstr(why, "peer=870 unreachable"),
			"A'7 shard: a peer out is a loss (%s)", why);
	}

	printf("--- B. a member name from the tarball is never an option to tar\n");
	{
		struct urel rl;
		char sh[1024];
		const char *old = getenv("PATH");
		char np[4096];

		/* a tar of our own first on PATH: it logs its arguments and plays the archive */
		snprintf(sh, sizeof sh, "#!/bin/sh\n"
			"for a; do printf '[%%s]' \"$a\"; done >> %s/tar.log; echo >> %s/tar.log\n"
			"case \"$1\" in -tzf) cat %s/list;; "
			"*) printf 'version=9.9.9\\nwire_epoch_min=4\\nwire_epoch_max=4\\n';; esac\n",
			dir, dir, dir);
		put("tar", sh, 0755);
		snprintf(np, sizeof np, "%s:%s", dir, old ? old : "/usr/bin:/bin");
		setenv("PATH", np, 1);

		put("list", "perfcached-9.9.9/bin/perfcached\nperfcached-9.9.9/share/perfcached/RELEASE\n", 0644);
		put("tar.log", "", 0644);
		ufile_release("T.tgz", &rl);
		slurp("tar.log", buf, sizeof buf);
		CHK(rl.found && !strcmp(rl.version, "9.9.9"), "B1 an ordinary tarball's RELEASE is read");
		CHK(strstr(buf, "[-xzOf][T.tgz][--][perfcached-9.9.9/share/perfcached/RELEASE]") != NULL,
			"B2 the member is passed after --: %s", buf);

		put("list", "--checkpoint-action=exec=touch pwned #/share/perfcached/RELEASE\n", 0644);
		put("tar.log", "", 0644);
		ufile_release("T.tgz", &rl);
		slurp("tar.log", buf, sizeof buf);
		CHK(!rl.found && lines(buf) == 1,
			"B3 a listed name beginning with '-' is refused, not handed to tar: %s", buf);

		/* started with SIGCHLD and SIGPIPE ignored (perfcli ignores SIGPIPE itself): tar's
		 * exit is still waited for, and tar runs with both at their defaults */
		snprintf(sh, sizeof sh, "#!/bin/sh\ngrep SigIgn /proc/$$/status > %s/tar.sig\n"
			"case \"$1\" in -tzf) cat %s/list;; "
			"*) printf 'version=9.9.9\\nwire_epoch_min=4\\nwire_epoch_max=4\\n';; esac\n",
			dir, dir);
		put("tar", sh, 0755);
		put("list", "perfcached-9.9.9/share/perfcached/RELEASE\n", 0644);
		signal(SIGCHLD, SIG_IGN);
		signal(SIGPIPE, SIG_IGN);
		ufile_release("T.tgz", &rl);
		slurp("tar.sig", buf, sizeof buf);
		CHK(rl.found && !strcmp(rl.version, "9.9.9"), "B4 SIGCHLD ignored by perfcli's parent: "
			"tar's exit is waited for and its RELEASE read");
		CHK(!(sigign(buf) & (SIGBIT(SIGPIPE) | SIGBIT(SIGCHLD))),
			"B5 tar gets SIGPIPE and SIGCHLD at their defaults (%s)", buf);
		signal(SIGCHLD, SIG_DFL);
		signal(SIGPIPE, SIG_DFL);
		setenv("PATH", old ? old : "/usr/bin:/bin", 1);
	}

	printf("--- C. the switch hook gets its arguments as they are, no shell\n");
	{
		struct uplan pl;
		struct unode u;
		char sh[512];
		int rc;

		memset(&pl, 0, sizeof pl);
		memset(&u, 0, sizeof u);
		snprintf(sh, sizeof sh, "#!/bin/sh\nfor a; do printf '[%%s]' \"$a\"; done > %s/hook.out\n", dir);
		put("hook", sh, 0755);
		snprintf(pl.switch_cmd, sizeof pl.switch_cmd, "%s/hook", dir);
		snprintf(pl.artifact, sizeof pl.artifact, "/var/tmp/it's.tgz");
		snprintf(pl.sha, sizeof pl.sha, "abc123");
		/* the address as a member advertised it */
		snprintf(u.addr, sizeof u.addr, "10.0.0.1;touch %s/pwned;", dir);
		u.port = 6479;
		u.node = 3;
		rc = uhook(&pl, "switch", &u);
		snprintf(path, sizeof path, "%s/pwned", dir);
		CHK(access(path, F_OK) != 0, "C1 nothing in the member's address ran");
		snprintf(sh, sizeof sh, "[switch][10.0.0.1;touch %s/pwned;][6479][3][/var/tmp/it's.tgz][abc123]", dir);
		CHK(rc == 0 && !strcmp(slurp("hook.out", buf, sizeof buf), sh),
			"C2 the hook saw six arguments, verbatim (rc %d): %s", rc, buf);

		/* perfcli ignores SIGPIPE, and its parent may have SIGCHLD ignored: the hook's exit
		 * is still read, and the hook (and what it starts) gets both back at their defaults */
		snprintf(sh, sizeof sh, "#!/bin/sh\ngrep SigIgn /proc/$$/status > %s/hook.sig\nexit 0\n", dir);
		put("hook", sh, 0755);
		signal(SIGCHLD, SIG_IGN);
		signal(SIGPIPE, SIG_IGN);
		rc = uhook(&pl, "switch", &u);
		slurp("hook.sig", buf, sizeof buf);
		CHK(rc == 0, "C3 SIGCHLD ignored by perfcli's parent: a hook that exited 0 reads as 0 (rc %d)", rc);
		CHK(!(sigign(buf) & (SIGBIT(SIGPIPE) | SIGBIT(SIGCHLD))),
			"C4 the hook runs with SIGPIPE and SIGCHLD at their defaults (%s)", buf);
		signal(SIGCHLD, SIG_DFL);
		signal(SIGPIPE, SIG_DFL);
	}

	g_quiet = 1;                       /* the journal's lines are not echoed */

	printf("--- D. a journal line that cannot be written is said so, and the driver knows it\n");
	{
		struct uplan pl;
		int rc;

		memset(&pl, 0, sizeof pl);
		snprintf(pl.journal, sizeof pl.journal, "%s/jd", dir);
		g_ujournal_lost = 0;
		rc = ujournal_line(&pl, "node=1 event=gated version=x");
		CHK(rc == 0 && !g_ujournal_lost && strstr(slurp("jd", buf, sizeof buf), " node=1 event=gated"),
			"D1 a line written: 0 and on disk");
		/* /dev/full opens and takes the write into stdio's buffer; the flush fails */
		snprintf(pl.journal, sizeof pl.journal, "/dev/full");
		rc = ujournal_line(&pl, "node=2 event=gated version=x");
		CHK(rc == -1 && g_ujournal_lost, "D2 a line the disk refused (ENOSPC at the flush): -1, "
			"and the driver's stop flag is set (rc %d)", rc);
		snprintf(pl.journal, sizeof pl.journal, "%s/no/such/dir/j", dir);
		g_ujournal_lost = 0;
		rc = ujournal_line(&pl, "node=3 event=gated version=x");
		CHK(rc == -1 && g_ujournal_lost, "D3 a journal that cannot be opened: -1, flag set");
		g_ujournal_lost = 0;
	}
	{
		/* the line's echo goes to a reader that has gone (SIGPIPE ignored, stdout unbuffered:
		 * the printf fails with EPIPE): the reason named is still the open's */
		struct uplan pl;
		int pf[2], st = -1;
		pid_t pid = -1;

		memset(&pl, 0, sizeof pl);
		snprintf(pl.journal, sizeof pl.journal, "%s/no/such/dir/j", dir);
		snprintf(path, sizeof path, "%s/d4.err", dir);
		fflush(stdout);
		if (pipe(pf) == 0) {
			close(pf[0]);              /* no reader from the start */
			pid = fork();
			if (pid == 0) {
				int e = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);

				dup2(pf[1], 1);
				if (e >= 0)
					dup2(e, 2);
				setvbuf(stdout, NULL, _IONBF, 0);
				signal(SIGPIPE, SIG_IGN);
				g_quiet = 0;
				ujournal_line(&pl, "node=4 event=gated version=x");
				_exit(0);
			}
			close(pf[1]);
		}
		if (pid > 0)
			waitpid(pid, &st, 0);
		slurp("d4.err", buf, sizeof buf);
		CHK(pid > 0 && st == 0 && strstr(buf, strerror(ENOENT)) && !strstr(buf, strerror(EPIPE)),
			"D4 the echo failed with EPIPE, the message names the open's ENOENT: %s", buf);
	}

	printf("--- E. the plan is read back whole, or not at all\n");
	{
		struct uplan pl;
		char sha[65], j[2048];

		memset(sha, 'a', 64);
		sha[64] = 0;
		snprintf(j, sizeof j, "1 plan artifact=/tmp/a.tgz sha256=%s version=0.7.5.7 ready_s=600 "
			"gate_s=90 seed=127.0.0.1:6479 switch_cmd=/opt/roll.sh fleet_epoch=4\n", sha);
		put("je1", j, 0644);
		memset(&pl, 0, sizeof pl);
		snprintf(pl.journal, sizeof pl.journal, "%s/je1", dir);
		CHK(ujournal_plan(&pl) == 0 && !strcmp(pl.sha, sha) && !strcmp(pl.seed, "127.0.0.1:6479") &&
			!strcmp(pl.switch_cmd, "/opt/roll.sh") && pl.gate_s == 90,
			"E1 a plan line with every field reads back");
		/* a path with a blank, as an older plan wrote it: everything after it would be lost */
		snprintf(j, sizeof j, "1 plan artifact=/tmp/my builds/a.tgz sha256=%s version=0.7.5.7 "
			"ready_s=600 gate_s=90 seed=127.0.0.1:6479 switch_cmd= fleet_epoch=4\n", sha);
		put("je2", j, 0644);
		memset(&pl, 0, sizeof pl);
		snprintf(pl.journal, sizeof pl.journal, "%s/je2", dir);
		CHK(ujournal_plan(&pl) == -2, "E2 a plan line cut at a blank is refused, not rolled with "
			"an empty sha256 (sha '%s')", pl.sha);
		/* the last plan line is the plan: a good one after a bad one reads */
		put("je3", j, 0644);
		snprintf(j, sizeof j, "%s2 plan artifact=/tmp/a.tgz sha256=%s version=0.7.5.7 ready_s=600 "
			"gate_s=90 seed=127.0.0.1:6479 switch_cmd= fleet_epoch=4\n",
			slurp("je3", buf, sizeof buf), sha);
		put("je3", j, 0644);
		memset(&pl, 0, sizeof pl);
		snprintf(pl.journal, sizeof pl.journal, "%s/je3", dir);
		CHK(ujournal_plan(&pl) == 0 && !strcmp(pl.artifact, "/tmp/a.tgz"), "E3 the last plan line counts");
		memset(&pl, 0, sizeof pl);
		snprintf(pl.artifact, sizeof pl.artifact, "/tmp/my builds/a.tgz");
		CHK(uplan_blank(&pl) != NULL, "E4 plan refuses a tarball path with a blank");
		snprintf(pl.artifact, sizeof pl.artifact, "/tmp/a.tgz");
		snprintf(pl.switch_cmd, sizeof pl.switch_cmd, "sudo /opt/roll.sh");
		CHK(uplan_blank(&pl) != NULL, "E5 and a switch_cmd with an argument (read back as 'sudo')");
		snprintf(pl.switch_cmd, sizeof pl.switch_cmd, "/opt/roll.sh");
		CHK(uplan_blank(&pl) == NULL, "E6 a path and a program without blanks pass");
	}

	printf("--- F. one driver per journal\n");
	{
		struct uplan pl;
		int fd, rc;

		put("jf", "", 0644);
		memset(&pl, 0, sizeof pl);
		snprintf(pl.journal, sizeof pl.journal, "%s/jf", dir);
		snprintf(path, sizeof path, "%s/jf", dir);
		/* another driver: its own open of the journal, locked */
		fd = open(path, O_RDONLY);
		CHK(fd >= 0 && flock(fd, LOCK_EX | LOCK_NB) == 0, "F1 the other driver holds the lock");
		rc = ujournal_lock(&pl);
		CHK(rc == -2, "F2 a second driver on the journal is refused (rc %d)", rc);
		close(fd);
		rc = ujournal_lock(&pl);
		CHK(rc == 0, "F3 once the other has gone, the lock is taken (rc %d)", rc);
		fd = open(path, O_RDONLY);
		CHK(fd >= 0 && flock(fd, LOCK_EX | LOCK_NB) != 0, "F4 and held: a third is refused");
		if (fd >= 0)
			close(fd);
		/* on NFS flock() is an fcntl lock, and LOCK_EX on a read-only descriptor is EBADF */
		fd = g_ujournal_lockfd;
		CHK(fd >= 0 && (fcntl(fd, F_GETFL) & O_ACCMODE) == O_WRONLY && (fcntl(fd, F_GETFL) & O_APPEND),
			"F5 T204: the lock is held on a descriptor open for writing (append), as NFS needs");
		close(g_ujournal_lockfd);
		g_ujournal_lockfd = -1;
	}

	printf("--- G. the fleet's size from the seed's member list\n");
	{
		static char ms[65536];
		size_t o;
		int i;

		o = (size_t)snprintf(ms, sizeof ms, "{\"members\":[");
		for (i = 0; i < 66; i++)
			o += (size_t)snprintf(ms + o, sizeof ms - o, "%s{\"addr\":\"10.0.%d.%d\",\"port\":6479,"
				"\"node\":%d,\"state\":\"%s\",\"acks\":[{\"state\":\"gone\"}]}", i ? "," : "",
				i / 250, i % 250, i + 1, i == 65 ? "gone" : "ready");
		snprintf(ms + o, sizeof ms - o, "]}");
		CHK(umembers_live(ms) == 65, "G1 66 members, one gone: 65 - more than the %d the driver "
			"rolls (got %d)", UP_MAX_NODES, umembers_live(ms));
		CHK(umembers_live("{\"members\":[{\"node\":1,\"state\":\"ready\"},{\"node\":2,"
			"\"state\":\"ready\"}]}") == 2, "G2 a fleet of two: 2");
		CHK(umembers_live("{\"members\":3}") == -1 && umembers_live("not json") == -1,
			"G3 a reply without the list: unknown");

		/* the refusal itself, the seed's list stubbed: nothing past it reads the fleet */
		{
			struct uplan pl;
			char ap[256], a0[] = "plan", a2[] = "version=9.9.9", a3[300];
			char *av[] = { a0, ap, a2, a3 };
			int rc;

			g_p = FAKE;
			fake_members = ms;
			memset(&pl, 0, sizeof pl);
			snprintf(pl.version, sizeof pl.version, "9.9.9");
			snprintf(pl.journal, sizeof pl.journal, "%s/jg4", dir);
			fake_fleet_reads = 0;
			rc = uroll(&pl, 0);
			CHK(rc == 1 && strstr(slurp("jg4", buf, sizeof buf), "reason=fleet-too-large members=65") &&
				!fake_fleet_reads, "G4 start on a fleet of 65: refused, no member read (rc %d, reads %d)",
				rc, fake_fleet_reads);
			snprintf(pl.journal, sizeof pl.journal, "%s/jg5", dir);
			fake_fleet_reads = 0;
			rc = urollback(&pl);
			CHK(rc == 1 && strstr(slurp("jg5", buf, sizeof buf), "reason=fleet-too-large members=65") &&
				strstr(buf, "nothing reverted") && !fake_fleet_reads,
				"G5 rollback on a fleet of 65: refused, nothing reverted (rc %d)", rc);
			put("art.tgz", "not a tarball", 0644);
			snprintf(ap, sizeof ap, "%s/art.tgz", dir);
			snprintf(a3, sizeof a3, "journal=%s/jg6", dir);
			fake_fleet_reads = 0;
			rc = upgrade_cmd(4, av);
			CHK(rc == 1 && !strstr(slurp("jg6", buf, sizeof buf), " plan ") && !fake_fleet_reads,
				"G6 plan on a fleet of 65: refused, no plan line (rc %d)", rc);
			if (g_ujournal_lockfd >= 0) {
				close(g_ujournal_lockfd);
				g_ujournal_lockfd = -1;
			}
			/* 64 is the most it rolls: past the size check, to the fleet's own read */
			o = (size_t)snprintf(ms, sizeof ms, "{\"members\":[");
			for (i = 0; i < 64; i++)
				o += (size_t)snprintf(ms + o, sizeof ms - o, "%s{\"node\":%d,\"state\":\"ready\"}",
					i ? "," : "", i + 1);
			snprintf(ms + o, sizeof ms - o, "]}");
			snprintf(pl.journal, sizeof pl.journal, "%s/jg7", dir);
			fake_fleet_reads = 0;
			rc = uroll(&pl, 0);
			CHK(rc == 1 && !strstr(slurp("jg7", buf, sizeof buf), "fleet-too-large") && fake_fleet_reads,
				"G7 a fleet of 64 is not refused for its size (rc %d): %s", rc, buf);
			fake_members = NULL;
			g_p = NULL;
		}
	}

	printf("--- H. a redial resends only what is safe twice\n");
	CHK(!resend_safe("add") && !resend_safe("sub") && !resend_safe("jincr") &&
		!resend_safe("jarrappend") && !resend_safe("updrain") && !resend_safe("upfill") &&
		!resend_safe("master_prefer") && !resend_safe("fleetstop") && !resend_safe("drop") &&
		!resend_safe("nosuchverb"), "H1 counters, appends, sweeps, handovers, DDL and unknown verbs are not resent");
	CHK(resend_safe("get") && resend_safe("exists") && resend_safe("ttl") && resend_safe("stats") &&
		resend_safe("keys") && resend_safe("set") && resend_safe("del"),
		"H2 reads and plain overwrites are");
	{
		/* the redial itself: the link dies under the command, a fresh one is made */
		static perfd_opts o;

		g_p = FAKE;
		g_dial_host = "127.0.0.1";
		g_dial_port = "6479";
		g_dial_unix = NULL;
		g_dial_opts = &o;
		fake_connect = 1;
		fake_reply = "{\"found\":false}";
		fflush(stdout);
		fake_calls = 0;
		fake_fail = 1;
		CHK(do_command("add", "{\"col\":\"c\",\"key\":\"k\",\"by\":1}") == 1 && fake_calls == 1,
			"H3 an add lost with its link: redialled, not sent again, a failure (sent %d)", fake_calls);
		fake_calls = 0;
		fake_fail = 1;
		CHK(do_command("get", "{\"col\":\"c\",\"key\":\"k\"}") == 0 && fake_calls == 2,
			"H4 a get lost with its link: redialled and sent again, answered (sent %d)", fake_calls);
		fake_calls = 0;
		fake_fail = 2;
		CHK(do_command("get", "{\"col\":\"c\",\"key\":\"k\"}") == 1 && fake_calls == 2,
			"H5 and only once: a second loss is a failure (sent %d)", fake_calls);
		fake_connect = 0;
		fake_reply = NULL;
		fake_state = PERFD_ST_READY;
		g_dial_opts = NULL;
		g_dial_host = g_dial_port = NULL;
		g_p = NULL;
	}

	printf("--- I. the jget splice\n");
	{
		char *r = strdup("{\"found\":true,\"value\":\"{\\\"a\\\":1}\"}"), *o;

		o = r ? splice_document(r) : NULL;
		CHK(o && !strcmp(o, "{\"found\":true,\"value\":{\"a\":1}}"), "I1 the fragment is put back raw: %s",
			o ? o : "(null)");
		free(o);
		/* the strict tokenizer never hands the splice a key without a value or a key that is
		 * not a string, so the guard is reached through the tokens themselves */
		{
			static const char rep[] = "{\"value\":\"x\",\"k\":1}";
			struct pc_jtok tk[8];
			int nt = pc_json_parse(rep, sizeof rep - 1, tk, 8);

			r = strdup(rep);
			o = r && nt == 5 ? splice_tokens(r, tk, nt - 1) : NULL;
			CHK(o && o == r && !strcmp(o, rep), "I2 a key whose value is past the last token: "
				"shown as it came, nothing read past the tokens (%s)", o ? o : "(null)");
			free(o ? o : r);            /* the splice frees @r when it returns another */
			r = strdup(rep);
			if (nt == 5)
				tk[3].type = PC_J_PRIM;
			o = r && nt == 5 ? splice_tokens(r, tk, nt) : NULL;
			CHK(o && o == r && !strcmp(o, rep), "I3 a key that is not a string: shown as it came (%s)",
				o ? o : "(null)");
			free(o ? o : r);            /* the splice frees @r when it returns another */
		}
	}

	printf("--- J. numeric words: whole numbers in range, or a usage error\n");
	{
		static char req[4096];
		char a0[] = "expire", a1[] = "c", a2[] = "k", a3[] = "1h";
		char *w1[] = { a0, a1, a2, a3 };
		char s0[] = "set", s3[] = "v", s4[] = "60", s4b[] = "EX";
		char *w2[] = { s0, a1, a2, s3, s4 }, *w3[] = { s0, a1, a2, s3, s4b };
		char r0[] = "resize", r2[] = "big", r2b[] = "12";
		char *w4[] = { r0, a1, r2 }, *w5[] = { r0, a1, r2b };
		char d0[] = "add", d3[] = "-3", d3b[] = "5x", d4[] = "99999999999999999999";
		char *w6[] = { d0, a1, a2, d3 }, *w7[] = { d0, a1, a2, d3b }, *w8[] = { d0, a1, a2, d3, d4 };
		char k0[] = "keys", k2[] = "*", k3[] = " 5";
		char *w9[] = { k0, a1, k2, k3 };
		int n;

		CHK(build(req, sizeof req, 4, w1) == -1, "J1 `expire c k 1h` refused, not sent as ttl 1");
		n = build(req, sizeof req, 5, w2);
		CHK(n > 0 && strstr(req, "\"ttl\":60"), "J2 `set c k v 60` sends ttl 60: %s", n > 0 ? req : "-");
		CHK(build(req, sizeof req, 5, w3) == -1, "J3 `set c k v EX` refused, not sent as ttl 0");
		CHK(build(req, sizeof req, 3, w4) == -1, "J4 `resize c big` refused");
		n = build(req, sizeof req, 3, w5);
		CHK(n > 0 && strstr(req, "\"buckets_log2\":12"), "J5 `resize c 12` sent");
		n = build(req, sizeof req, 4, w6);
		CHK(n > 0 && strstr(req, "\"by\":-3"), "J6 `add c k -3` sends by -3");
		CHK(build(req, sizeof req, 4, w7) == -1, "J7 `add c k 5x` refused");
		CHK(build(req, sizeof req, 5, w8) == -1, "J8 a ttl past the 64-bit range refused");
		CHK(build(req, sizeof req, 4, w9) == -1, "J9 a word with a blank before the digits refused");
	}

	printf("--- K. a pipe line longer than the buffer is thrown away whole\n");
	{
		FILE *f = tmpfile();
		char lb[16] = "";
		int r1, r2, r3, r4, r5, r6;
		char l1[16] = "", l3[16] = "", l4[16] = "", l5[16] = "";

		if (f) {
			fputs("ping\n", f);
			for (r1 = 0; r1 < 40; r1++)
				fputc('x', f);
			fputs(" stats\nstats\r\nzzzzzzzzzzzzzzz\nyyyyyyyyyyyyyyy", f);
			rewind(f);
		}
		r1 = f ? pipe_line(f, lb, sizeof lb) : -9; snprintf(l1, sizeof l1, "%s", lb);
		r2 = f ? pipe_line(f, lb, sizeof lb) : -9;
		r3 = f ? pipe_line(f, lb, sizeof lb) : -9; snprintf(l3, sizeof l3, "%s", lb);
		r4 = f ? pipe_line(f, lb, sizeof lb) : -9; snprintf(l4, sizeof l4, "%s", lb);
		r5 = f ? pipe_line(f, lb, sizeof lb) : -9; snprintf(l5, sizeof l5, "%s", lb);
		r6 = f ? pipe_line(f, lb, sizeof lb) : -9;
		CHK(r1 == 1 && !strcmp(l1, "ping"), "K1 a short line (%d '%s')", r1, l1);
		CHK(r2 == -1, "K2 a line of 46 bytes in a 16-byte buffer: refused once (%d)", r2);
		CHK(r3 == 1 && !strcmp(l3, "stats"), "K3 its tail did not run: the next line is the next "
			"line, its CR LF taken off (%d '%s')", r3, l3);
		CHK(r4 == 1 && !strcmp(l4, "zzzzzzzzzzzzzzz"), "K4 a line that just fits, then its newline (%d)", r4);
		CHK(r5 == 1 && !strcmp(l5, "yyyyyyyyyyyyyyy"), "K5 one that just fits at the end of input (%d)", r5);
		CHK(r6 == 0, "K6 then the end (%d)", r6);
		if (f)
			fclose(f);
	}

	printf("--- L. the line editor, on a pty\n");
	if (!pty_usable()) {
		/* a host without /dev/ptmx (a container without devpts) cannot run these: skipped, not failed */
		printf("  skip L1-L9: no pty here (/dev/ptmx)\n");
	} else {
		{
			static char scr[65536];
			char out[256];
			const char *l;

#define TYPE(s) typed((s), sizeof (s) - 1, out, sizeof out, scr, sizeof scr)
			l = TYPE("a\xC3\xA9\x7f\r");
			CHK(l && !strcmp(l, "a"), "L1 Backspace takes the whole of a two-byte character (got '%s')",
				l ? l : "(no pty)");
			l = TYPE("a\xC3\xA9\x1b[Db\r");
			CHK(l && !strcmp(l, "ab\xC3\xA9"), "L2 Left steps over a whole character");
			l = TYPE("\xC3\xA9x\x01\x04\r");
			CHK(l && !strcmp(l, "x"), "L3 Delete at a character takes all of its bytes");
			l = TYPE("\xC3\xA9\xC3\xA9\r");
			CHK(l && last_col(scr) == 4, "L4 two characters of two bytes after a 2-column prompt: the "
				"cursor at column 4, not 6 (got %d)", last_col(scr));
			l = TYPE("va\x1b[1;5Cl\r");
			CHK(l && !strcmp(l, "val"), "L5 Ctrl-Right (ESC [ 1 ; 5 C) leaves nothing in the line (got '%s')",
				l ? l : "(no pty)");
			l = TYPE("x\x1b[15~\r");
			CHK(l && !strcmp(l, "x"), "L6 F5 (ESC [ 1 5 ~) leaves nothing (got '%s')", l ? l : "(no pty)");
			le_history_add("hello");
			l = TYPE("q\x12\x1b[A\r");
			CHK(l && !strcmp(l, "q"), "L7 an arrow key during Ctrl-R cancels the search and types nothing "
				"(got '%s')", l ? l : "(no pty)");
#undef TYPE
		}
		{
			/* a kill from outside while the line is raw: the terminal is given back, then the
			 * process dies of the signal it was sent */
			int s, m = pty_pair(&s), st = 0, raw = 0, k;
			struct termios t;
			pid_t pid = -1;

			if (m >= 0) {
				pid = fork();
				if (pid == 0) {
					dup2(s, 0);
					dup2(s, 2);
					alarm(20);
					le_readline("> ");
					_exit(0);
				}
			}
			for (k = 0; pid > 0 && k < 1000 && !raw; k++) {
				if (tcgetattr(s, &t) == 0 && !(t.c_lflag & ICANON))
					raw = 1;
				else
					usleep(10000);
			}
			if (pid > 0) {
				kill(pid, SIGTERM);
				waitpid(pid, &st, 0);
			}
			CHK(pid > 0 && raw && WIFSIGNALED(st) && WTERMSIG(st) == SIGTERM && tcgetattr(s, &t) == 0 &&
				(t.c_lflag & (ICANON | ECHO)) == (ICANON | ECHO),
				"L8 SIGTERM while the editor holds the terminal raw: echo and line mode are back, "
				"the process died of SIGTERM (raw seen %d)", raw);
			if (m >= 0) {
				close(s);
				close(m);
			}
		}
		{
			/* R10: the signal lands right after the editor's own tcsetattr to raw (the wrapper
			 * raises it there): the flag must already say raw, so the terminal is given back */
			int s, m = pty_pair(&s), st = 0;
			struct termios t;
			pid_t pid = -1;

			if (m >= 0) {
				fflush(stdout);
				pid = fork();
				if (pid == 0) {
					dup2(s, 0);
					dup2(s, 2);
					alarm(20);
					seam_kill = 1;
					le_readline("> ");
					_exit(0);
				}
			}
			if (pid > 0)
				waitpid(pid, &st, 0);
			CHK(pid > 0 && WIFSIGNALED(st) && WTERMSIG(st) == SIGTERM && tcgetattr(s, &t) == 0 &&
				(t.c_lflag & (ICANON | ECHO)) == (ICANON | ECHO),
				"L9 SIGTERM between the set to raw and the next instruction: echo and line mode are "
				"back, the process died of SIGTERM");
			if (m >= 0) {
				close(s);
				close(m);
			}
		}
	}

	printf("--- M. T214: the enable secret reaches the daemon as it is\n");
	{
		static const char hard[] = "pa\\ss\"word";

		g_p = FAKE;
		fake_enable = hard;
		g_enable_secret = hard;
		CHK(raise_privilege() == 0, "M1 an enable secret with '\"' and '\\' in it raises privilege");
		g_enable_secret = "not-it";
		CHK(raise_privilege() != 0, "M2 a wrong one is still refused");
		g_enable_secret = NULL;
		g_p = NULL;
	}

	printf("--- N. T217 T218: SIGPIPE ignored from the start; the secrets leave the command line\n");
	{
		char a0[] = "perfcli", a1[] = "-a", a2[] = "client-s3cret", a3[] = "-E",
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
		rc = perfcli_main(6, av);
		fflush(stdout);
		if (save >= 0) {
			dup2(save, 1);
			close(save);
		}
		memset(&sa, 0, sizeof sa);
		sigaction(SIGPIPE, NULL, &sa);
		CHK(rc == 0 && sa.sa_handler == SIG_IGN, "N1 SIGPIPE is ignored: a reset connection is a "
			"failed command and a redial, not a silent death (rc %d)", rc);
		CHK(!strstr(a2, "s3cret") && !strstr(a4, "s3cret"),
			"N2 -a's and -E's arguments are overwritten: [%s] [%s]", a2, a4);
		signal(SIGPIPE, SIG_DFL);
	}

	printf("--- O. R7: the driver's numeric options are whole numbers, or a usage error\n");
	{
		struct uplan pl;
		char o1[] = "ready_s=10m", o2[] = "epoch=5x", o3[] = "gate_s=abc", o4[] = "ready_s=600",
			o5[] = "gate_s=90", o6[] = "epoch=5", o7[] = "gate_s=0";
		char *w1[] = { o1 }, *w2[] = { o2 }, *w3[] = { o3 }, *w4[] = { o4, o5, o6 }, *w5[] = { o7 };

		memset(&pl, 0, sizeof pl);
		CHK(uopts(&pl, 1, w1) == -1, "O1 ready_s=10m refused, not taken as 10 s (ready_s %d)", pl.ready_s);
		CHK(uopts(&pl, 1, w2) == -1, "O2 epoch=5x refused, not committed as 5 (epoch %d)", pl.epoch);
		CHK(uopts(&pl, 1, w3) == -1, "O3 gate_s=abc refused, not taken as 0 (gate_s %d)", pl.gate_s);
		CHK(uopts(&pl, 1, w5) == -1, "O4 gate_s=0 refused: no gate could pass in it");
		CHK(uopts(&pl, 3, w4) == 0 && pl.ready_s == 600 && pl.gate_s == 90 && pl.epoch == 5,
			"O5 ready_s=600 gate_s=90 epoch=5 taken");
	}

	printf("--- P. R9: a plan is refused while a driver holds the journal\n");
	{
		char ap[256], a0[] = "plan", a2[] = "version=9.9.9", a3[300];
		char *av[] = { a0, ap, a2, a3 };
		int fd, rc;

		g_p = FAKE;
		fake_members = "{\"members\":[{\"node\":1,\"state\":\"ready\"}]}";
		put("art.tgz", "not a tarball", 0644);
		snprintf(ap, sizeof ap, "%s/art.tgz", dir);
		snprintf(a3, sizeof a3, "journal=%s/jp", dir);
		put("jp", "1 start version=9.9.9 gated_before=0\n", 0644);
		snprintf(path, sizeof path, "%s/jp", dir);
		fd = open(path, O_RDONLY);         /* the running driver */
		CHK(fd >= 0 && flock(fd, LOCK_EX | LOCK_NB) == 0, "P1 a driver holds the journal");
		rc = upgrade_cmd(4, av);
		CHK(rc == 2 && !strstr(slurp("jp", buf, sizeof buf), " plan "),
			"P2 plan refused, the journal as the driver left it (rc %d)", rc);
		if (fd >= 0)
			close(fd);
		rc = upgrade_cmd(4, av);
		CHK(rc == 0 && strstr(slurp("jp", buf, sizeof buf), " plan artifact="),
			"P3 once it has gone, the plan is written (rc %d)", rc);
		if (g_ujournal_lockfd >= 0) {
			close(g_ujournal_lockfd);
			g_ujournal_lockfd = -1;
		}
		fake_members = NULL;
		g_p = NULL;
	}

	printf("--- Q. R8: a rollback whose journal lost a line is not done\n");
	{
		struct uplan pl;
		int rc;

		/* a fleet of one the seed cannot reach and nothing journaled to revert: the rollback
		 * goes straight to its end, where a line lost in its loop (the last node's
		 * "reverted") must stop it */
		g_p = FAKE;
		fake_members = "{\"members\":[{\"node\":1,\"state\":\"ready\"}]}";
		memset(&pl, 0, sizeof pl);
		snprintf(pl.journal, sizeof pl.journal, "%s/jq", dir);
		g_ujournal_lost = 0;
		rc = urollback(&pl);
		CHK(rc == 0 && strstr(slurp("jq", buf, sizeof buf), "rollback done"),
			"Q1 nothing lost: rollback done, 0 (rc %d)", rc);
		snprintf(pl.journal, sizeof pl.journal, "%s/jq2", dir);
		g_ujournal_lost = 1;
		fflush(stdout);
		rc = urollback(&pl);
		CHK(rc != 0 && !strstr(slurp("jq2", buf, sizeof buf), "rollback done"),
			"Q2 a line lost: no \"rollback done\", not 0 (rc %d)", rc);
		g_ujournal_lost = 0;
		fake_members = NULL;
		g_p = NULL;
	}

	printf("--- S. R14: a pipe session stops once its output has no reader\n");
	{
		/* `perfcli < cmds | head -1`: five commands in, the reader gone before the first
		 * answer; perfcli ignores SIGPIPE, so only its own check can stop it */
		char a0[] = "perfcli", a1[] = "-h", a2[] = "127.0.0.1", a3[] = "-p", a4[] = "6479";
		char *av[] = { a0, a1, a2, a3, a4, NULL };
		int pf[2], st = -1, in;
		pid_t pid = -1;

		put("cmds", "get c k\nget c k\nset c k v\nget c k\nget c k\n", 0644);
		snprintf(path, sizeof path, "%s/cmds", dir);
		fflush(stdout);
		if (pipe(pf) == 0) {
			close(pf[0]);
			pid = fork();
			if (pid == 0) {
				int rc;

				in = open(path, O_RDONLY);
				if (in < 0)
					_exit(127);
				dup2(in, 0);
				dup2(pf[1], 1);
				snprintf(path, sizeof path, "%s/s.err", dir);
				in = open(path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
				if (in >= 0)
					dup2(in, 2);
				unsetenv("PERFCLI_AUTH");
				unsetenv("PERFCLI_ENABLE");
				unsetenv("PERFCLI_ENCRYPT");
				fake_connect = 1;
				fake_reply = "{\"found\":false}";
				fake_calls = 0;
				rc = perfcli_main(5, av);
				_exit((rc ? 0x40 : 0) | (fake_calls & 0x3f));
			}
			close(pf[1]);
		}
		if (pid > 0)
			waitpid(pid, &st, 0);
		CHK(pid > 0 && WIFEXITED(st) && (WEXITSTATUS(st) & 0x3f) == 1 && (WEXITSTATUS(st) & 0x40),
			"S1 one command sent, then it stops and exits non-zero (sent %d, %s): %s",
			WIFEXITED(st) ? WEXITSTATUS(st) & 0x3f : -1,
			WIFEXITED(st) && (WEXITSTATUS(st) & 0x40) ? "exit 1" : "exit 0",
			slurp("s.err", buf, sizeof buf));
	}

	snprintf(path, sizeof path, "rm -rf '%s'", dir);
	if (system(path) != 0)
		printf("  (could not remove %s)\n", dir);
	printf("cliupgtest: %s\n", fails ? "FAILED" : "all passed");
	return fails ? 1 : 0;
}

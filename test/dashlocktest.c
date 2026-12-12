/* SPDX-License-Identifier: GPL-2.0-or-later */
/* dashlocktest.c - the dashboard's fleet lock (perfcached-dashboard.c compiled in, its main renamed,
 * its dials answered by a member that does not answer): a dial holds no other route behind it;
 * the lockout table counts every wrong secret of parallel requests, never evicts a locked-out
 * address, and counts wrong secrets over all addresses too - a lockout that spares this host and
 * addresses with a recent session, and that a session tried with no member reachable does not
 * feed; the config file is read by perfcached.conf's value rule and its numbers checked; -a's
 * secret leaves the command line. */
#include <pthread.h>
#include <time.h>

#define perfd_connect test_perfd_connect
#define MHD_queue_response test_mhd_queue_response
#define main dashboard_main
#include "../cli/perfcached-dashboard.c"
#undef main
#undef MHD_queue_response
#undef perfd_connect

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

#define DIAL_MS 2200                   /* past connect_timeout_ms, as a blackholed host costs */
static int dials;

static void sleep_ms(long ms)
{
	struct timespec ts = { ms / 1000, (ms % 1000) * 1000000L };

	nanosleep(&ts, NULL);
}

/* every member is a host that drops the SYN: the dial fails after DIAL_MS */
perfd_t *test_perfd_connect(const char *host, int port, const perfd_opts *opts)
{
	(void)host;
	(void)port;
	(void)opts;
	__atomic_add_fetch(&dials, 1, __ATOMIC_SEQ_CST);
	sleep_ms(DIAL_MS);
	return NULL;
}

/* a route's answer is kept, not sent: no connection is behind it */
static unsigned answered;

MHD_RESULT test_mhd_queue_response(struct MHD_Connection *c, unsigned int status,
		struct MHD_Response *r)
{
	(void)c;
	(void)r;
	answered = status;
	return MHD_YES;
}

/* what every route does first */
static void *route(void *a)
{
	pthread_mutex_lock(&FL.mu);
	learn();
	pthread_mutex_unlock(&FL.mu);
	return a;
}

#define GUESSES 250000

static void *guesser(void *a)
{
	int i;

	for (i = 0; i < GUESSES; i++)
		note_failure("198.51.100.7");
	return a;
}

int main(void)
{
	printf("--- A. a member that does not answer: its dial holds no route behind the fleet lock\n");
	{
		pthread_t t;
		long long t0, waited;
		int i, d;

		pthread_mutex_lock(&FL.mu);
		member_add("192.0.2.1", 6479, 0, 1);
		pthread_mutex_unlock(&FL.mu);
		if (pthread_create(&t, NULL, route, NULL) != 0) {
			printf("  FAIL pthread_create\n");
			return 1;
		}
		for (i = 0; i < 2000 && !__atomic_load_n(&dials, __ATOMIC_SEQ_CST); i++)
			sleep_ms(1);
		/* past the one-a-second dial limit, the first dial still in flight */
		sleep_ms(1200);
		t0 = now_ms();
		pthread_mutex_lock(&FL.mu);
		waited = now_ms() - t0;
		member_connect(&FL.m[0]);
		pthread_mutex_unlock(&FL.mu);
		pthread_join(t, NULL);
		d = __atomic_load_n(&dials, __ATOMIC_SEQ_CST);
		CHK(waited < 500, "A1 another route takes the lock while the dial runs (waited %lld ms)",
			waited);
		CHK(d == 1, "A2 one dial for the member in all: the pass dials it once and another route "
			"does not dial it again while that dial is out (%d dials)", d);
	}

	printf("--- B. wrong secrets from one address on the two HTTP threads at once: none is lost\n");
	{
		pthread_t g[4];
		int i, n = 0;

		CF.lockout_after = 1 << 30;   /* count, never lock out */
		for (i = 0; i < 4; i++)
			if (pthread_create(&g[i], NULL, guesser, NULL) == 0)
				n++;
		for (i = 0; i < n; i++)
			pthread_join(g[i], NULL);
		CHK(n == 4 && lock_slot("198.51.100.7")->fails == 4 * GUESSES,
			"B1 4 x %d failures counted (%d)", GUESSES, lock_slot("198.51.100.7")->fails);
	}

	printf("--- C. T199: new addresses do not evict one that is locked out\n");
	{
		char a[64];
		struct lock *l;
		int i;

		memset(LOCKS, 0, sizeof LOCKS);
		CF.lockout_after = 1;
		CF.lockout_s = 60;
		for (i = 0; i < MAX_LOCK; i++) {
			snprintf(a, sizeof a, "10.0.0.%d", i);
			note_failure(a);
		}
		for (i = 0; i < 200; i++) {
			snprintf(a, sizeof a, "10.1.%d.%d", i / 250, i % 250);
			(void)locked_out(a, 0);
		}
		l = lock_slot("10.0.0.0");
		CHK(l && l->until > now_ms(), "C1 10.0.0.0 is still locked out after 200 new addresses asked "
			"(%s)", l ? (l->until > now_ms() ? "locked" : "its slot was given away") : "table full");
	}

	printf("--- D. T199: wrong secrets from many addresses are counted together\n");
	{
		char a[64];
		int i, guesses = 0;

		memset(LOCKS, 0, sizeof LOCKS);
		memset(&LOCKALL, 0, sizeof LOCKALL);
		CF.lockout_after = 5;
		CF.lockout_s = 60;
		/* one guess from each of 1000 addresses of one /64: none reaches lockout_after alone */
		for (i = 0; i < 1000; i++) {
			snprintf(a, sizeof a, "2001:db8::%x", i);
			if (!locked_out(a, 0)) {
				note_failure(a);
				guesses++;
			}
		}
		CHK(guesses == LOCK_BUDGET * 5, "D1 %d guesses, then every address is refused (want %d)",
			guesses, LOCK_BUDGET * 5);
		CHK(locked_out("192.0.2.77", 0), "D2 an address that never guessed is refused too, for lockout_s");
		memset(LOCKS, 0, sizeof LOCKS);
		memset(&LOCKALL, 0, sizeof LOCKALL);
	}

	printf("--- E. T198: the config file's values by perfcached.conf's rule, its numbers checked\n");
	{
		static const char *const badf[] = {
			"timeout_s = 0\n", "connections = -5\n", "session_s = 10x\n",
			"connections_per_address = 99999999999\n", "secret = abc#def\n",
			"secret = \"abc\n", "secret = \"abc\" # prod\n", "lockout_after = \n",
		};
		char path[] = "/var/tmp/dashlocktest.XXXXXX";
		int fd = mkstemp(path), rc;
		size_t k;
		FILE *f;

		f = fd >= 0 ? fdopen(fd, "w") : NULL;
		if (f) {
			fputs("[dashboard]\n"
				"secret = \"s3cret # not a comment\"  \n"
				"timeout_s = 7   # seconds\n"
				"refresh_ms = 2500\t\n", f);
			fclose(f);
		}
		rc = cfg_load(path);
		CHK(rc == 0 && !strcmp(CF.secret, "s3cret # not a comment"),
			"E1 a quoted secret is its text, '#' and blanks included: [%s]", CF.secret);
		CHK(rc == 0 && CF.timeout_s == 7 && CF.refresh_ms == 2500,
			"E2 an unquoted number ends at its comment and trailing blanks (%d, %d)",
			CF.timeout_s, CF.refresh_ms);
		/* the line the admin image's entrypoint writes: the secret between '"'s, as it is */
		f = fopen(path, "w");
		if (f) {
			fputs("[dashboard]\nsecret = \" a\"b\\c #d \"\n", f);
			fclose(f);
		}
		rc = cfg_load(path);
		CHK(rc == 0 && !strcmp(CF.secret, " a\"b\\c #d "),
			"E4 the entrypoint's quoted line gives the secret back whole: [%s]", CF.secret);
		for (k = 0; k < sizeof badf / sizeof badf[0]; k++) {
			f = fopen(path, "w");
			if (f) {
				fputs("[dashboard]\n", f);
				fputs(badf[k], f);
				fclose(f);
			}
			rc = cfg_load(path);
			CHK(rc != 0, "E3 refused: %.*s", (int)strcspn(badf[k], "\n"), badf[k]);
		}
		unlink(path);
	}

	printf("--- F. T218: -a's secret is used from a copy and leaves the command line\n");
	{
		char a0[] = "perfcached-dashboard", a1[] = "-f", a2[] = "/dev/null", a3[] = "-a",
			a4[] = "client-s3cret";
		char *av[] = { a0, a1, a2, a3, a4, NULL };
		int rc;

		CF.nseeds = 0;                 /* no seed: main stops after reading its options */
		CF.secret[0] = 0;
		rc = dashboard_main(5, av);
		CHK(rc == 2 && !strcmp(CF.secret, "client-s3cret") && !strstr(a4, "s3cret"),
			"F1 the secret taken (%s), the argument now [%s] (rc %d)",
			strcmp(CF.secret, "client-s3cret") ? "NOT taken" : "taken", a4, rc);
	}

	printf("--- G. T199: the all-address lockout spares this host and addresses with a recent session\n");
	{
		char a[64];
		long long old = now_ms() - (long long)LOCK_OK_WINDOWS * 60 * 1000 - 1000;
		int i, j;

		memset(LOCKS, 0, sizeof LOCKS);
		memset(&LOCKALL, 0, sizeof LOCKALL);
		memset(OKS, 0, sizeof OKS);
		CF.lockout_after = 5;
		CF.lockout_s = 60;
		note_success("198.51.100.20");
		note_success("198.51.100.21");
		for (j = 0; j < MAX_OK; j++)   /* 198.51.100.21's session is older than the bound */
			if (!strcmp(OKS[j].addr, "198.51.100.21"))
				OKS[j].at = old;
		for (i = 0; i < LOCK_BUDGET * 5; i++) {
			snprintf(a, sizeof a, "2001:db8::%x", i);
			note_failure(a);
		}
		CHK(locked_out("192.0.2.77", 0), "G1 the all-address lockout is on: a fresh address is refused");
		CHK(!locked_out("127.0.0.1", 1) && !locked_out("::1", 1),
			"G2 this host (a loopback socket peer, not a proxy) is let through");
		CHK(locked_out("127.0.0.1", 0),
			"G3 the same address through a trusted proxy is not: the proxy carries other clients");
		CHK(!locked_out("198.51.100.20", 0),
			"G4 an address that opened a session within %d x lockout_s is let through", LOCK_OK_WINDOWS);
		CHK(locked_out("198.51.100.21", 0),
			"G5 one whose session is older than %d x lockout_s is refused", LOCK_OK_WINDOWS);
		for (i = 0; i < 5; i++)
			note_failure("::1");
		CHK(locked_out("::1", 1), "G6 this host's own lockout still holds after 5 wrong secrets");
		/* the table is bounded: many later sessions, each already past the bound, take the
		 * stale entries and leave the live one */
		for (i = 0; i < 4 * MAX_OK; i++) {
			snprintf(a, sizeof a, "203.0.113.%d", i % 250);
			note_success(a);
			for (j = 0; j < MAX_OK; j++)
				if (!strcmp(OKS[j].addr, a))
					OKS[j].at = old;
		}
		CHK(!locked_out("198.51.100.20", 0),
			"G7 %d stale sessions later the live one is still let through", 4 * MAX_OK);
		memset(LOCKS, 0, sizeof LOCKS);
		memset(&LOCKALL, 0, sizeof LOCKALL);
		memset(OKS, 0, sizeof OKS);
	}

	printf("--- H. T199: a session tried with no member reachable is not a wrong secret\n");
	{
		char body[] = "{\"secret\":\"maybe-right\"}";
		struct lock *l;
		int i;

		memset(LOCKS, 0, sizeof LOCKS);
		memset(&LOCKALL, 0, sizeof LOCKALL);
		CF.lockout_after = 1;
		CF.lockout_s = 60;
		pthread_mutex_lock(&FL.mu);   /* the member of A, which never answers */
		for (i = 0; i < FL.n; i++)
			FL.m[i].p = NULL;
		pthread_mutex_unlock(&FL.mu);
		answered = 0;
		(void)route_session_post(NULL, body, "203.0.113.250");
		l = lock_slot("203.0.113.250");
		CHK(answered == 503, "H1 the answer is 503, not a refused secret (%u)", answered);
		CHK(l && l->fails == 0 && l->until == 0 && LOCKALL.fails == 0 &&
			!locked_out("203.0.113.250", 0),
			"H2 nothing counted: the address is not locked out after a try with lockout_after 1 "
			"(fails %d, all %lld)", l ? l->fails : -1, LOCKALL.fails);
	}

	printf("dashlocktest: %s\n", fails ? "FAILED" : "all passed");
	return fails ? 1 : 0;
}

/* verbenabletest.c - the ENABLE guard (verbenable.c): wrong secrets per peer address lock it out at
 * the threshold for the window, a right one clears it, addresses count apart, 0 turns it off. */
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "verbs.h"
#include "verbsint.h"
#include "rlhit.h"
#include "verbenable.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the clock, the connection's peer text, the log ---------------------------- */
static long long now = 1000000;
static int warns;

long long rl_now_ms(void) { return now; }
const char *pc_conn_peer_text(void *conn) { return conn; }
int compat_log_level = L_NOTICE;

void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)tag; (void)fmt;
	if (level == L_WARN)
		warns++;
}

int main(void)
{
	char a[] = "10.0.0.1:5000", b[] = "10.0.0.2:6000", v6[] = "[::1]:7000";
	int i;

	printf("verbenabletest\n");
	pc_enable_lockout_after = 3;
	pc_enable_lockout_s = 60;

	CHK(!en_locked(a), "a fresh address is not locked");
	en_wrong(a);
	en_wrong(a);
	CHK(!en_locked(a), "two wrong secrets of three: not locked");
	en_wrong(a);
	CHK(en_locked(a), "the third wrong secret locks the address");
	CHK(pc_verb_enable_lockouts() == 1 && warns == 1, "one lockout counted and logged");
	CHK(pc_verb_enable_refused() == 1, "the locked check counted one refusal");
	CHK(!en_locked(b), "another address is not locked");
	now += 59999;
	CHK(en_locked(a), "still locked inside the window");
	now += 2;
	CHK(!en_locked(a), "the lock expires after the window");

	/* wrong secrets spread wider than the window do not add up */
	en_wrong(b);
	en_wrong(b);
	now += 61000;
	en_wrong(b);
	CHK(!en_locked(b), "wrong secrets older than the window are forgotten");

	/* a right secret clears the count and a lock */
	en_wrong(v6);
	en_wrong(v6);
	en_right(v6);
	en_wrong(v6);
	en_wrong(v6);
	CHK(!en_locked(v6), "a right secret clears the count");
	en_wrong(v6);
	CHK(en_locked(v6), "a v6 address keyed with its brackets locks");
	en_right(v6);
	CHK(!en_locked(v6), "a right secret clears the lock");

	/* no address, or the guard off: never locked */
	CHK(!en_locked(NULL), "no connection: not locked");
	pc_enable_lockout_after = 0;
	for (i = 0; i < 10; i++)
		en_wrong(b);
	CHK(!en_locked(b), "lockout_after 0 turns the guard off");

	pc_verb_set_allow_create(1);
	CHK(allow_create == 1, "allow_create set");
	enable_fail = 7;
	CHK(pc_verb_enable_fails() == 7, "the failed-enable tally reads back");

	printf(fails ? "verbenabletest: %d FAILED\n" : "verbenabletest: all passed\n", fails);
	return fails != 0;
}

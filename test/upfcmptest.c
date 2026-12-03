/* upfcmptest.c - what Redis's value replaces (upfcmp.c): an upfill's declined NX judged against
 * Redis's read-back (same, retimed, differed, missing, uncompared), the names logged at most
 * UPF_NAME_MAX a sweep, and the writer's hand-off queue drained on the sweep's thread. */
#include <pthread.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "compat/dprint.h"
#include "core/pcache_htable.h"
#include "upstream.h"
#include "upstreamint.h"
#include "upfcmp.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: what upfcmp.c calls, and the log ------------------------ */
int compat_log_level = L_NOTICE;
static int notices;
static char last_log[512];

void compat_log(int level, const char *tag, const char *fmt, ...)
{
	va_list ap;

	(void)tag;
	va_start(ap, fmt);
	vsnprintf(last_log, sizeof last_log, fmt, ap);
	va_end(ap);
	if (level == L_NOTICE)
		notices++;
}

unsigned int compat_ticks(void) { return 1000; }
void nap_ms(int ms) { (void)ms; }

/* a document compares by bytes here; "?" in either is a walk that could not decide */
int up_json_same(const char *a, size_t al, const char *b, size_t bl, int *walked)
{
	*walked = 1;
	if (memchr(a, '?', al) || memchr(b, '?', bl))
		return -1;
	return al == bl && !memcmp(a, b, al);
}

void wt_asc(char *d, size_t dn, const char *s, size_t n)
{
	snprintf(d, dn, "%.*s", (int)n, s);
}

/* ---- the harness ------------------------------------------------------- */
static struct up_col uc;

static struct up_rb rbv(const char *val, unsigned int exp, unsigned char fl)
{
	struct up_rb rb;

	memset(&rb, 0, sizeof rb);
	rb.what = UPRB_VALUE;
	rb.key = "k";
	rb.klen = 1;
	rb.val = (char *)val;
	rb.vlen = strlen(val);
	rb.exp = exp;
	rb.fl = fl;
	return rb;
}

static void judge(const char *v, int json, unsigned int exp, const struct up_rb *rb)
{
	upf_judge(&uc, "k", 1, v, strlen(v), json, exp, rb);
}

int main(void)
{
	struct up_rb rb;

	memcpy(uc.name, "c", 2);
	uc.nlen = 1;
	pthread_mutex_init(&uc.upf_qmx, NULL);

	/* A: the verdicts on a string */
	rb = rbv("abc", 0, 0);
	judge("abc", 0, 0, &rb);
	CHK(uc.upf_same == 1 && uc.upf_cmp_text == 1 && notices == 0, "A: same bytes, no expiry - same");
	rb = rbv("abc", 1500, 0);
	judge("abc", 0, 1502, &rb);
	CHK(uc.upf_same == 2, "A: expiries 2 ticks apart - same (the PTTL's rounding)");
	judge("abc", 0, 1503, &rb);
	CHK(uc.upf_retimed == 1, "A: expiries 3 ticks apart - retimed");
	judge("abc", 0, 0, &rb);
	CHK(uc.upf_retimed == 2, "A: the fleet's never against Redis's 500 s - retimed");
	judge("abd", 0, 1500, &rb);
	CHK(uc.upf_differed == 1 && uc.upf_named == 1 && notices == 1 &&
		strstr(last_log, "another value") && strstr(last_log, "'k'") &&
		!strstr(last_log, "abd"),
		"A: other bytes - differed, the key named, never its value");

	/* B: what the fleet cannot hold, or Redis no longer has */
	rb = rbv("abc", 0, PCACHE_F_HASH);
	judge("abc", 0, 0, &rb);
	CHK(uc.upf_differed == 2, "B: Redis holds a hash - differed");
	rb = rbv("abc", 0, 0);
	rb.what = UPRB_GONE;
	judge("abc", 0, 0, &rb);
	CHK(uc.upf_differed == 3 && uc.upf_missing == 0 && strstr(last_log, "no longer holds"),
		"B: gone in a run - differed (the fleet's copy is dropped)");
	uc.upf_check = 1;
	{
		unsigned long long t = uc.upf_cmp_text;

		judge("abc", 0, 0, &rb);
		CHK(uc.upf_missing == 1 && uc.upf_cmp_text == t,
			"B: gone in a check - missing, not counted as compared");
	}
	uc.upf_check = 0;

	/* C: documents walk; a walk that cannot decide is uncompared, never differed */
	rb = rbv("{\"a\":1}", 0, PCACHE_F_JSON);
	judge("{\"a\":1}", 1, 0, &rb);
	CHK(uc.upf_same == 3 && uc.upf_cmp_walked == 1, "C: the same document - same, walked");
	judge("{\"a\":1}", 0, 0, &rb);
	CHK(uc.upf_differed == 4, "C: a string offered, a document in Redis - differed");
	rb = rbv("{\"a\":\"?\"}", 0, PCACHE_F_JSON);
	judge("{\"a\":1}", 1, 0, &rb);
	CHK(uc.upf_uncompared == 1 && uc.upf_differed == 4, "C: undecided - uncompared");

	/* D: at most UPF_NAME_MAX differing keys named a sweep */
	{
		int i, n0;

		rb = rbv("x", 0, 0);
		uc.upf_named = 0;
		n0 = notices;
		for (i = 0; i < UPF_NAME_MAX + 5; i++)
			judge("y", 0, 0, &rb);
		CHK(notices - n0 == UPF_NAME_MAX, "D: %d differing - %d named",
			UPF_NAME_MAX + 5, notices - n0);
	}

	/* E: the hand-off: copies queued by the writer, judged when the sweep drains */
	{
		struct up_wjob j;
		char *argv[3] = { "SET", "k", "abc" };
		size_t argl[3] = { 3, 1, 3 };
		unsigned long long s0 = uc.upf_same, d0 = uc.upf_differed;

		memset(&j, 0, sizeof j);
		j.argc = 3;
		j.argv = argv;
		j.argl = argl;
		j.upf_vi = 2;
		rb = rbv("abc", 0, 0);
		upf_handoff(&uc, &j, &rb);
		rb = rbv("abd", 0, 0);
		upf_handoff(&uc, &j, &rb);
		CHK(uc.upf_qn == 2 && uc.upf_qbytes == 2 * (1 + 3 + 3) && uc.upf_same == s0,
			"E: two handed off - queued (%u, %zu bytes), not judged yet",
			uc.upf_qn, uc.upf_qbytes);
		upf_nap(&uc, 1);
		CHK(uc.upf_qn == 0 && uc.upf_qbytes == 0 && !uc.upf_qh && !uc.upf_qt &&
			uc.upf_same == s0 + 1 && uc.upf_differed == d0 + 1,
			"E: the sweep's nap drains them - one same, one differed");
		upf_handoff(&uc, &j, &rb);
		upf_drain_q(&uc, 0);
		CHK(uc.upf_qn == 0 && uc.upf_differed == d0 + 1,
			"E: drained at shutdown - dropped, not judged");
		uc.upf_qn = 1024;
		upf_handoff(&uc, &j, &rb);
		CHK(uc.upf_uncompared == 2 && !uc.upf_qh,
			"E: the queue full - uncompared, not queued");
		uc.upf_qn = 0;
	}

	printf("%s\n", fails ? "upfcmptest: FAILED" : "upfcmptest: passed");
	return fails != 0;
}

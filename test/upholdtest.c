/* upholdtest.c - read-through holds (uphold.c): connections held and unheld (the list compacts,
 * the hold id set and cleared), the verdict, mark, retry (twice) and rt_fetcher accessors on a
 * connection, and frames parked under the pending id with the parked mark, then dropped per
 * connection.  No stubs beyond the log. */
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "compat/dprint.h"
#include "proto.h"
#include "protoint.h"
#include "protostate.h"
#include "uphold.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

int compat_log_level = L_NOTICE;
void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)level; (void)tag; (void)fmt;
}

static int held_has(struct pc_conn *c)
{
	int i;

	for (i = 0; i < up_held_n; i++)
		if (up_held[i] == c)
			return 1;
	return 0;
}

int main(void)
{
	static struct pc_conn a, b, cc;
	char frame[PC_BIN_HDR + 4];
	int i;

	/* A: held and unheld - the id on the connection, the list compacted */
	pc_conn_upstream_hold(&a, 11);
	pc_conn_upstream_hold(&b, 12);
	pc_conn_upstream_hold(&cc, 13);
	CHK(up_held_n == 3 && a.up_hold == 11 && cc.up_hold == 13, "A: three held, each with its id");
	up_unhold(&a);
	CHK(up_held_n == 2 && !a.up_hold && !held_has(&a) && held_has(&b) && held_has(&cc),
		"A: the first unheld - the last moved into its place");
	up_unhold(&a);
	CHK(up_held_n == 2, "A: unheld twice - nothing more removed");
	for (i = 0; i < 70; i++)
		pc_conn_upstream_hold(&a, 20);
	CHK(up_held_n == 72, "A: past the first 64 - the list grows (%d)", up_held_n);
	up_unhold(&b);
	up_unhold(&cc);
	while (up_held_n)
		up_unhold(up_held[0]);

	/* B: the connection's accessors */
	a.up_verdict = 3;
	CHK(pc_conn_upstream_verdict(&a) == 3 && pc_conn_upstream_verdict(NULL) == 0,
		"B: verdict - the connection's, 0 for none");
	pc_conn_upstream_set_mark(&a, 99);
	pc_conn_upstream_set_mark(NULL, 5);
	CHK(pc_conn_upstream_mark(&a) == 99 && pc_conn_upstream_mark(NULL) == 0, "B: the mark");
	CHK(pc_conn_upstream_retry(&a) == 1 && a.up_verdict == 0 && pc_conn_upstream_retry(&a) == 1 &&
		pc_conn_upstream_retry(&a) == 0 && a.up_lost == 2 && pc_conn_upstream_retry(NULL) == 0,
		"B: retry - twice, the verdict cleared; then the answer stands");
	CHK(!pc_conn_rt_fetcher(&a), "B: not a read-through fetcher");
	pc_conn_set_rt_fetcher(&a);
	CHK(pc_conn_rt_fetcher(&a) && !pc_conn_rt_fetcher(NULL), "B: CLIENT SETNAME - a fetcher");

	/* C: frames parked under the pending id with the parked mark */
	memset(frame, 'f', sizeof frame);
	frame[0] = 'H';
	pc_conn_upstream_park_frame(41);
	pc_conn_upstream_park_frame_mark(7);
	CHK(up_frame_park(&a, frame, 4, 1) == 0 && up_frames_n == 1 && up_frames[0].req == 41 &&
		up_frames[0].c == &a && up_frames[0].len == PC_BIN_HDR + 4 && up_frames[0].cmd == 1 &&
		up_frames[0].mark == 7 && up_frames[0].frame != frame &&
		!memcmp(up_frames[0].frame, frame, PC_BIN_HDR + 4) && up_frame_pending == 0,
		"C: parked - a copy of header + payload, id 41, mark 7, the pending id taken");
	pc_conn_upstream_park_frame(42);
	CHK(up_frame_park(&b, frame, 0, 0) == 0 && up_frames[1].mark == 0 && up_frames[1].req == 42,
		"C: the next - the mark used once, not carried");
	pc_conn_upstream_park_frame(43);
	up_frame_park(&a, frame, 2, 0);
	up_frames_drop(&a);
	CHK(up_frames_n == 1 && up_frames[0].c == &b, "C: a's frames dropped, b's kept");
	up_frames_drop(&b);
	CHK(up_frames_n == 0, "C: b's dropped - none left");

	/* D: the re-dispatch's verdict and mark */
	up_frame_verdict = 2;
	up_frame_mark = 17;
	CHK(pc_conn_upstream_frame_verdict() == 2 && pc_conn_upstream_frame_mark() == 17,
		"D: the frame's verdict and mark read back");
	pc_conn_upstream_frame_regate();
	CHK(pc_conn_upstream_frame_verdict() == 0, "D: regate - the verdict cleared");

	free(up_held);
	free(up_frames);
	printf("%s\n", fails ? "upholdtest: FAILED" : "upholdtest: passed");
	return fails != 0;
}

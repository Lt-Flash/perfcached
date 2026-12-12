/* ackstatetest.c - the watermark file's save (ackstate.c): a close that fails is not repeated on
 * the same number, the temp file goes, and a clean save still lands; the replay leaves out a
 * space the snapshot's file does not hold (dropped before it) and rebuilds the rest. */
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>
#include "../src/ackstate.h"

static int fails;

struct mk { uint64_t oid; uint32_t incarn; uint64_t mark; int found; };

static int mk_cb(uint64_t oid, uint32_t incarn, uint64_t mark, uint64_t applied,
		uint64_t hi, void *ctx)
{
	struct mk *m = ctx;

	(void)mark; (void)hi;
	if (oid == m->oid && incarn == m->incarn) {
		m->mark = applied;
		m->found = 1;
	}
	return 0;
}

/* 1 and the applied mark when the space is held */
static int held(uint64_t oid, uint32_t incarn, uint64_t *mark)
{
	struct mk m = { oid, incarn, 0, 0 };

	pc_ack_each(mk_cb, &m);
	*mark = m.mark;
	return m.found;
}
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* every close the code under test makes; the armed one closes but reports EIO.  A number is
 * reused by the next open, so a second close shows as a close of a number not open (EBADF) */
static int nclosed, nbad, fail_next;

int close(int fd)
{
	int rc = (int)syscall(SYS_close, fd);

	nclosed++;
	if (rc != 0 && errno == EBADF)
		nbad++;
	if (fail_next) {
		fail_next = 0;
		errno = EIO;
		return -1;
	}
	return rc;
}

int main(void)
{
	char dir[] = "/tmp/ackstatetest.XXXXXX", path[600];
	struct stat st;
	int rc;

	if (!mkdtemp(dir) || pc_ack_init(0)) {
		printf("  FAIL setup\n");
		return 1;
	}
	pc_ack_applied(0x1111, 7, 1, 1);

	/* ---- A: the temp file's close fails: the save fails, nothing is closed twice */
	pc_ack_capture();
	nclosed = nbad = 0;
	fail_next = 1;
	rc = pc_ack_save(dir, 5);
	CHK(rc == -1, "A: a failed close fails the save (rc %d)", rc);
	CHK(nclosed >= 1 && !nbad, "A: %d close(s), none of a number not open", nclosed);
	snprintf(path, sizeof path, "%s/" PC_ACK_FILE ".tmp.%d", dir, (int)getpid());
	CHK(stat(path, &st) != 0, "A: the temp file is removed");
	snprintf(path, sizeof path, "%s/" PC_ACK_FILE, dir);
	CHK(stat(path, &st) != 0, "A: no watermark file was put in place");

	/* ---- B: a clean save lands the file */
	pc_ack_capture();
	nclosed = nbad = 0;
	rc = pc_ack_save(dir, 6);
	CHK(rc == 0, "B: a clean save succeeds (rc %d)", rc);
	CHK(stat(path, &st) == 0 && st.st_size > 0, "B: the watermark file is there");
	CHK(nclosed >= 2 && !nbad, "B: %d close(s), none of a number not open", nclosed);

	/* ---- C (staging .246, run 3767910244): a space floored past its hole, then dropped (its run
	 * over, held whole), is not in the next file; the restart's replay of its older records
	 * under the file's marker must not rebuild it at the mark below the hole */
	{
		uint64_t m = 0, s;
		int r1, r2, r3, r4, ngone = 0;

		pc_ack_drop(0x1111, 7);
		for (s = 1; s <= 3; s++)
			pc_ack_applied(0x1111, 7, s, 0);       /* a space still held */
		for (s = 1; s <= 397; s++)
			pc_ack_applied(0x2222, 9, s, 0);       /* the one with the hole */
		pc_ack_applied(0x2222, 9, 2186, 0);
		CHK(pc_ack_floor(0x2222, 9, 2186) == CLACK_NEW, "C: floored to 2186");
		pc_ack_drop(0x2222, 9);                    /* the time rule forgets it */
		pc_ack_capture();
		CHK(pc_ack_save(dir, 100) == 0, "C: the file saved at marker 100");

		/* another snapshot's file: nothing restored, the replay counts everything, as before */
		pc_ack_drop(0x1111, 7);
		CHK(pc_ack_load(dir, 99) == 0, "C: another marker's file restores nothing");
		r1 = pc_ack_replayed(0x2222, 9, 1, 50);
		CHK(r1 == CLACK_NEW, "C: unmatched file: a record under the marker counts (rc %d)", r1);
		pc_ack_replay_done();
		pc_ack_drop(0x2222, 9);
		pc_ack_drop(0x1111, 7);

		/* the restart: the matched file restores the held space alone */
		r1 = pc_ack_load(dir, 100);
		CHK(r1 == 1, "C: the matched file restores 1 space (%d)", r1);
		for (s = 1; s <= 397; s++)         /* their WAL records 1..99, all under the marker */
			if (pc_ack_replayed(0x2222, 9, s, 1 + (s - 1) / 4) == PC_ACK_GONE)
				ngone++;
		CHK(ngone == 397, "C: the dropped space's 397 records left out (%d)", ngone);
		CHK(!held(0x2222, 9, &m), "C: the dropped space is not rebuilt");
		r2 = pc_ack_replayed(0x1111, 7, 3, 60);
		CHK(r2 == CLACK_DUP && held(0x1111, 7, &m) && m == 3,
			"C: the restored space keeps its mark 3 (rc %d, mark %llu)", r2,
			(unsigned long long)m);
		r3 = pc_ack_replayed(0x3333, 1, 1, 101);
		CHK(r3 == CLACK_NEW && held(0x3333, 1, &m) && m == 1,
			"C: past the marker a new space counts (rc %d)", r3);
		r4 = pc_ack_replayed(0x2222, 9, 398, 102);
		CHK(r4 == CLACK_NEW, "C: past the marker the dropped space's record counts (rc %d)", r4);
		pc_ack_drop(0x2222, 9);
		pc_ack_replay_done();
		r4 = pc_ack_replayed(0x4444, 2, 1, 5);
		CHK(r4 == CLACK_NEW, "C: once the replay is done nothing is left out (rc %d)", r4);
	}

	unlink(path);
	rmdir(dir);
	printf("%s\n", fails ? "ackstatetest: FAIL" : "ackstatetest: all ok");
	return fails ? 1 : 0;
}

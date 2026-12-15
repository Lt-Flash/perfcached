/* clpeerstest.c - the peer table, where membership is decided: liveness at the exact boundary
 * (every entry point takes `now`), slot reuse, lookups past dead slots, duplicate-id grace. */
#include <stdio.h>
#include <string.h>

#include "../src/clpeers.h"

static int pass, fail;
static void ok(const char *what) { pass++; (void)what; }
static void bad(const char *what)
{
	fail++;
	printf("  FAIL %s\n", what);
}
static void check(int cond, const char *what) { cond ? ok(what) : bad(what); }

static struct clpeers PT;

static pc_addr A(unsigned char last)
{
	pc_addr s;

	memset(&s, 0, sizeof s);
	s.in4.sin_family = AF_INET;
	s.in4.sin_port = htons(6479);
	s.in4.sin_addr.s_addr = htonl(0x0A160000u | last);
	return s;
}

/* a table with n slots, every one live at `now` and holding id 100+i */
static void fill(int n, long long now)
{
	int i;

	memset(&PT, 0, sizeof PT);
	for (i = 0; i < n; i++) {
		PT.peers[i].addr = A((unsigned char)(i + 1));
		PT.peers[i].node = 100 + i;
		PT.peers[i].last_seen_ms = now;
	}
	PT.n_peers = n;
}

int main(void)
{
	const long long now = 1000000;
	pc_addr a;
	struct peer *p;
	int created, i;

	printf("=== clpeerstest ===\n");

	/* ---- liveness at the boundary ---------------------------------- */
	fill(1, now);
	check(clpeers_live(&PT.peers[0], now), "a peer seen now is live");
	PT.peers[0].last_seen_ms = now - (PEER_UP_MS - 1);
	check(clpeers_live(&PT.peers[0], now), "one ms inside PEER_UP_MS is live");
	PT.peers[0].last_seen_ms = now - PEER_UP_MS;
	check(!clpeers_live(&PT.peers[0], now),
		"exactly PEER_UP_MS is NOT live - the test is strict <");
	PT.peers[0].last_seen_ms = now;
	PT.peers[0].node = 0;
	check(!clpeers_live(&PT.peers[0], now),
		"a slot with no node id is never live, however fresh");

	/* ---- counting -------------------------------------------------- */
	fill(4, now);
	PT.peers[1].node = 0;                      /* free slot */
	PT.peers[2].last_seen_ms = now - 2 * PEER_UP_MS;   /* silent */
	check(clpeers_count_live(&PT, now) == 2,
		"count_live skips both the empty slot and the silent one");

	/* ---- lookup by id ---------------------------------------------- */
	fill(3, now);
	p = clpeers_by_id_live(&PT, 101, now);
	check(p == &PT.peers[1], "by_id_live finds the holder");
	PT.peers[1].last_seen_ms = now - 2 * PEER_UP_MS;
	check(!clpeers_by_id_live(&PT, 101, now),
		"a DEAD slot still holding the id does not answer for it");
	check(!clpeers_by_id_live(&PT, 999, now), "an unheld id answers NULL");

	/* ---- upsert ----------------------------------------------------- */
	fill(2, now);
	created = 7;
	a = A(2);
	p = clpeers_upsert(&PT, &a, now, &created);
	check(p == &PT.peers[1] && !created,
		"an address already in the table returns its slot, not a new one");
	check(PT.n_peers == 2, "and does not grow the table");

	a = A(9);
	created = 0;
	PT.peers[2].nstate = PC_NST_READY;         /* whatever the memory held */
	p = clpeers_upsert(&PT, &a, now, &created);
	check(p == &PT.peers[2] && created == 1,
		"a new address is appended and reports created");
	check(p->nstate == PC_NST_STARTING && !clpeers_askable(p, now),
		"S536: an appended slot starts STARTING - askable only on its own READY");
	check(PT.n_peers == 3, "the table grew by one");

	/* a reclaimed slot must not inherit the last occupant's flags, or the new peer never gets
	 * the copies they claim it has */
	fill(2, now);
	PT.peers[0].node = 0;                      /* died */
	PT.peers[0].backfill[0] = 1;
	PT.peers[0].repl_mark[0] = 4242;
	PT.peers[0].repl_cursor[0] = 99;
	PT.peers[0].repl_bfcycle[0] = 1;
	a = A(77);
	created = 1;
	p = clpeers_upsert(&PT, &a, now, &created);
	check(p == &PT.peers[0] && !created,
		"a dead slot is reclaimed in place, not appended");
	check(!p->backfill[0] && !p->repl_mark[0] && !p->repl_cursor[0] &&
		!p->repl_bfcycle[0],
		"S102: the reclaimed slot carries none of the old peer\'s "
		"replication state");

	/* a reused slot is a new peer: not "back from a silence", not the old identity */
	fill(2, now);
	PT.peers[0].node = 0;
	PT.peers[0].last_seen_ms = now - 60000;
	PT.peers[0].gone_ms = now - PEER_SLOT_GRACE_MS;
	PT.peers[0].has_ident = 1;
	PT.peers[0].incarn = 5;
	PT.peers[0].nstate = PC_NST_READY;
	a = A(78);
	p = clpeers_upsert(&PT, &a, now, &created);
	check(p == &PT.peers[0] && !p->last_seen_ms && !p->gone_ms && !p->has_ident &&
		!p->incarn, "the reclaimed slot's last sighting, purge time and identity are cleared");
	check(p->nstate == PC_NST_STARTING,
		"S536: and its last occupant's READY - the newcomer is askable on its own READY only");

	/* a slot purged inside its placement grace still holds its slots: appended past it */
	fill(2, now);
	PT.peers[0].node = 0;
	PT.peers[0].gone_ms = now - 1000;
	a = A(79);
	created = 0;
	p = clpeers_upsert(&PT, &a, now, &created);
	check(p == &PT.peers[2] && created == 1 && PT.peers[0].gone_ms == now - 1000,
		"a slot inside its grace is not reused while the table has room");

	/* a full table refuses rather than overruns */
	memset(&PT, 0, sizeof PT);
	for (i = 0; i < PC_CL_MAXPEER; i++) {
		PT.peers[i].addr = A((unsigned char)i);
		PT.peers[i].node = 1 + i;
		PT.peers[i].last_seen_ms = now;
	}
	PT.n_peers = PC_CL_MAXPEER;
	a = A(200);
	a.in4.sin_port = htons(7000);                  /* an address not present */
	created = 0;
	check(!clpeers_upsert(&PT, &a, now, &created),
		"a full table of live peers refuses a new address");

	/* ---- duplicate-id arbitration ----------------------------------- */
	memset(&PT, 0, sizeof PT);
	a = A(5);
	check(!clpeers_dup_persisted(&PT, &a, now),
		"the first sighting of a duplicate is not yet persistent");
	check(!clpeers_dup_persisted(&PT, &a, now + DUP_GRACE_MS - 1),
		"inside the grace window it is still not persistent");
	check(clpeers_dup_persisted(&PT, &a, now + DUP_GRACE_MS),
		"at DUP_GRACE_MS it is persistent and may be acted on");
	check(clpeers_dup_seen_recent(&PT, &a.in4.sin_addr, now + 1),
		"seen_recent is true while the window is open");
	check(!clpeers_dup_seen_recent(&PT, &a.in4.sin_addr, now + DUP_GRACE_MS),
		"and false once it has closed");
	clpeers_dup_forget(&PT, &a);
	check(!clpeers_dup_seen_recent(&PT, &a.in4.sin_addr, now + 1),
		"forget clears the sighting");
	check(!clpeers_dup_persisted(&PT, &a, now + DUP_GRACE_MS),
		"and the window restarts from the next sighting");

	/* a sighting from an episode that ended (no join for a grace window) does not
	 * count: the next collision from that host starts its own clock */
	memset(&PT, 0, sizeof PT);
	a = A(6);
	check(!clpeers_dup_persisted(&PT, &a, now),
		"the first sighting of a duplicate is not yet persistent");
	check(!clpeers_dup_persisted(&PT, &a, now + 5 * DUP_GRACE_MS),
		"a collision long after the last sighting was refused at once - the "
		"grace was measured from an earlier episode");
	check(!clpeers_dup_persisted(&PT, &a, now + 5 * DUP_GRACE_MS + DUP_GRACE_MS / 2),
		"the new episode is not yet persistent half a grace in");
	check(clpeers_dup_persisted(&PT, &a, now + 6 * DUP_GRACE_MS),
		"the new episode, refreshed, is persistent a grace after its start");

	/* ---- S536: who may be ASKED - one predicate for every request path ---- */
	fill(3, now);
	PT.n_peers = 3;
	for (i = 0; i < 3; i++)
		PT.peers[i].nstate = PC_NST_READY;
	check(clpeers_askable(&PT.peers[0], now) && clpeers_count_askable(&PT, now) == 3,
		"S536: a live READY peer may be asked; all three counted");
	{
		static const int serves[] = { PC_NST_READY };
		static const int silent[] = { PC_NST_STARTING, PC_NST_RECOVERING,
			PC_NST_CONNECTING, PC_NST_STALLED, PC_NST_HEALING, PC_NST_FAILED,
			PC_NST_DRAINING };
		int ok_all = 1;

		for (i = 0; i < 1; i++) {
			PT.peers[1].nstate = serves[i];
			ok_all &= clpeers_askable(&PT.peers[1], now);
		}
		for (i = 0; i < 7; i++) {
			PT.peers[1].nstate = silent[i];
			ok_all &= !clpeers_askable(&PT.peers[1], now) &&
				clpeers_live(&PT.peers[1], now);
		}
		check(ok_all, "S536: only READY may be asked; STARTING, RECOVERING, CONNECTING, "
			"STALLED, HEALING, FAILED and DRAINING may not, though live");
	}
	check(clpeers_count_askable(&PT, now) == 2 && clpeers_count_live(&PT, now) == 3 &&
		!clpeers_by_id_askable(&PT, 101, now) && clpeers_by_id_live(&PT, 101, now) &&
		clpeers_by_id_askable(&PT, 102, now) == &PT.peers[2],
		"S536: a STALLED peer: live, but not counted nor found as askable");
	PT.peers[1].nstate = PC_NST_READY;
	clpeers_mark_unanswered(&PT.peers[2], now, 2000);
	check(!clpeers_askable(&PT.peers[2], now) && clpeers_marked(&PT.peers[2], now + 1999) &&
		PT.peers[2].pull_unanswered == 1 && PT.peers[2].silent_since_ms == now,
		"S536: an unanswered request marks it 2000 ms, counted, its silence begins");
	check(!clpeers_marked(&PT.peers[2], now + 2000) &&
		clpeers_askable(&PT.peers[2], now + 2000),
		"S536: the mark ends by itself at 2000 ms");
	clpeers_mark_unanswered(&PT.peers[2], now + 500, 2000);
	check(PT.peers[2].pull_unanswered == 2 && PT.peers[2].silent_since_ms == now &&
		PT.peers[2].silent_last_ms == now + 500,
		"S536: a second one re-marks it; the silence keeps its start");
	clpeers_mark_clear(&PT.peers[2]);
	check(clpeers_askable(&PT.peers[2], now + 501) && PT.peers[2].silent_since_ms == now,
		"S536: the green light (READY) ends the mark at once - not the silence");
	clpeers_heard_answer(&PT.peers[2]);
	check(!PT.peers[2].silent_since_ms && !PT.peers[2].silent_last_ms,
		"S536: an answer ends the silence");
	clpeers_mark_unanswered(&PT.peers[2], now, 0);
	check(clpeers_askable(&PT.peers[2], now) && PT.peers[2].pull_unanswered == 3,
		"S536: peer_unavailable_ms 0 - counted, never marked");
	clpeers_mark_unanswered(&PT.peers[2], now, 2000);
	PT.peers[2].node = 0;              /* purged: the slot is reused for a new address */
	a = A(9);
	p = clpeers_upsert(&PT, &a, now, &created);
	check(p == &PT.peers[2] && !created && !clpeers_marked(p, now) && !p->pull_unanswered &&
		!p->silent_since_ms, "S536: a reused slot inherits no mark and no count");

	printf("clpeerstest: %d passed, %d failed\n", pass, fail);
	return fail ? 1 : 0;
}

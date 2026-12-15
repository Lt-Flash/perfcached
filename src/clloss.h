/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clloss.h - S537: what a lossy link costs, measured and agreed.  Per pair (this node's view of
 * one peer): heartbeats lost by their sequence numbers and requests left unanswered, over a
 * sliding 30 s window of per-second buckets, with the enter/leave hysteresis.  Fleet-wide: the
 * loss lists the beats carry, kept per observer with their expiry, one counter per target, and
 * the verdict every node computes alike from the same reports.  Pure: no clock, no thread, no
 * peer table - every entry point takes `now`; the cluster thread owns every instance. */
#ifndef PC_CLLOSS_H
#define PC_CLLOSS_H

#include <stddef.h>
#include <stdint.h>

#define CLLOSS_WIN_S         30     /* the sliding window, a bucket a second */
/* fewer samples than this in the window decide nothing: one lost beat of the first two is not
 * a 50% loss */
#define CLLOSS_MIN_SAMPLES   10
/* a run of more missing beats than this is silence - the peer was away (S536's suspect mark
 * covers it), not a lossy link - and is not counted while it stands alone in the window; with
 * the suspect mark on, the shorter clloss_silence_gap() decides.  A number this far below the
 * last is a restart */
#define CLLOSS_GAP_SILENCE   10
/* this many silences inside one window are a link losing packets in runs, not a cut: each one's
 * missing beats count as loss again */
#define CLLOSS_SILENCES_LOSS 2
/* a pair stays DEGRADED at least this long; it leaves once the whole window is under the leave
 * share - so a flapping link cannot flip it every few seconds */
#define CLLOSS_HOLD_MS       30000
#define CLLOSS_LIST_MAX      64     /* loss entries a beat carries at most */
#define CLLOSS_ENT_LEN       3      /* node id 2 B + loss % 1 B */
#define CLLOSS_NODES         1024   /* node ids 1..1023 (PC_CL_NODE_MAX) */
#define CLLOSS_PATHS_MAX     8      /* lossy paths a verdict names */
/* a verdict that stops holding is kept this long, so one observer's report missing for a beat
 * (expired on its own lossy link) does not flip a node out and back in */
#define CLLOSS_VERDICT_GRACE_MS 5000

/* ---- the window ---- */
struct clloss_win {
	uint32_t sec[CLLOSS_WIN_S];    /* the second (+1) a bucket holds, 0 = empty */
	uint32_t ok[CLLOSS_WIN_S], bad[CLLOSS_WIN_S];
};

/* the adders are inline: the receive paths that count (handle_alive, the answers, the sweep) link
 * without clloss.o */
static inline void clloss_win_add(struct clloss_win *w, long long now_ms, unsigned ok,
		unsigned bad)
{
	uint32_t s = (uint32_t)(now_ms / 1000) + 1;
	int i = (int)(s % CLLOSS_WIN_S);

	if (w->sec[i] != s) {               /* a bucket from a lap ago: this second's now */
		w->sec[i] = s;
		w->ok[i] = w->bad[i] = 0;
	}
	/* saturate, never wrap: a busy pair's answers a second can be many */
	w->ok[i] = w->ok[i] + ok < w->ok[i] ? UINT32_MAX : w->ok[i] + ok;
	w->bad[i] = w->bad[i] + bad < w->bad[i] ? UINT32_MAX : w->bad[i] + bad;
}
/* the window's totals at @now_ms: buckets older than CLLOSS_WIN_S seconds do not count */
void clloss_win_sum(const struct clloss_win *w, long long now_ms, unsigned long *ok,
		unsigned long *bad);
/* the lost share in whole percent, rounded up (a 0.5% loss is 1); -1 under CLLOSS_MIN_SAMPLES */
int clloss_win_pct(const struct clloss_win *w, long long now_ms);

/* ---- one pair: this node's view of one peer ---- */
struct clloss_pair {
	struct clloss_win beats, answers;
	/* the runs too long to count (clloss_silence_gap): ok = runs, bad = the beats they missed */
	struct clloss_win quiet;
	uint32_t last_seq;             /* the highest beat sequence heard */
	unsigned char seq_on;          /* a sequence was heard (an older peer sends none) */
	unsigned char degraded;        /* DEGRADED from this node's view (rule 6); workers read it */
	long long since_ms;            /* entered at, 0 = not degraded */
	int beats_pct, answers_pct;    /* as of the last tick, -1 = too few samples */
};

void clloss_pair_reset(struct clloss_pair *p);
/* the longest run of missing beats (one a second) counted as loss as it arrives, for S536's
 * peer_suspect_ms (0 = off: CLLOSS_GAP_SILENCE).  Beats missing for longer than the suspect
 * interval are a silence the suspect mark already acted on - a cut or a pause, the peer away -
 * not a lossy link: counted, a 6 s cut alone would hold the pair DEGRADED for CLLOSS_HOLD_MS.
 * Such a run is kept aside (quiet), not dropped: a heavy loss also leaves runs this long, often
 * - 7 datagrams of 10 dropped evenly can take 7 beats in a row - and CLLOSS_SILENCES_LOSS of
 * them in the window count after all (clloss_pair_tick) */
static inline uint32_t clloss_silence_gap(int suspect_ms)
{
	uint32_t g = suspect_ms > 0 ? (uint32_t)suspect_ms / 1000 : CLLOSS_GAP_SILENCE;

	return g < 1 ? 1 : g > CLLOSS_GAP_SILENCE ? CLLOSS_GAP_SILENCE : g;
}
/* a beat numbered @seq arrived (0 = the peer sends no number: nothing counted).  A repeat or an
 * older number (the watchdog re-sends the last frame; a reordered datagram) counts nothing; a
 * number far below the last is a restart and starts the count again; a run of more than
 * @silence missing beats (clloss_silence_gap) is not counted */
static inline void clloss_pair_beat(struct clloss_pair *p, uint32_t seq, long long now_ms,
		uint32_t silence)
{
	uint32_t gap;

	if (!seq)
		return;
	if (!p->seq_on) {
		p->seq_on = 1;
		p->last_seq = seq;
		clloss_win_add(&p->beats, now_ms, 1, 0);
		return;
	}
	if (seq == p->last_seq)
		return;                     /* the watchdog's re-send, or a duplicate */
	if (seq < p->last_seq) {
		/* far below: it restarted and counts from 1 again; near: a late datagram */
		if (p->last_seq - seq > CLLOSS_GAP_SILENCE) {
			p->last_seq = seq;
			clloss_win_add(&p->beats, now_ms, 1, 0);
		}
		return;
	}
	gap = seq - p->last_seq - 1;
	p->last_seq = seq;
	clloss_win_add(&p->beats, now_ms, 1, gap > silence ? 0 : gap);
	if (gap > silence)
		clloss_win_add(&p->quiet, now_ms, 1, gap);
}

/* a request to it was answered in time (@ok) or left unanswered at its deadline */
static inline void clloss_pair_answer(struct clloss_pair *p, int ok, long long now_ms)
{
	clloss_win_add(&p->answers, now_ms, ok ? 1 : 0, ok ? 0 : 1);
}
/* retake the shares and the state: +1 it entered DEGRADED (either share over @enter_pct with
 * enough samples), -1 it left (CLLOSS_HOLD_MS after entering, both shares under @leave_pct over
 * the whole window), 0 no change.  The beat share counts the window's silences too once there
 * are CLLOSS_SILENCES_LOSS of them: one is a cut, more are a link that keeps dropping runs */
int clloss_pair_tick(struct clloss_pair *p, long long now_ms, int enter_pct, int leave_pct);
/* the figure a beat reports for it: the worse share, 1..100 */
int clloss_pair_report(const struct clloss_pair *p);

/* ---- the loss list a beat carries ---- */
struct clloss_ent {
	uint16_t node;
	uint8_t pct;
};

/* pick what one beat carries from this node's @n entries: worst first and, past @room, a window
 * that rotates by @rot so every entry rides once every ceil(n / room) beats.  @all is sorted in
 * place.  Returns how many went to @out (at most @room, at most CLLOSS_LIST_MAX) */
int clloss_list_pick(struct clloss_ent *all, int n, unsigned rot, int room,
		struct clloss_ent *out);

/* ---- the reports, per observer ---- */
struct clloss_rep {
	uint16_t node;
	uint8_t pct;
	long long exp_ms;
};
struct clloss_obs {
	int n, cap;
	struct clloss_rep *e;
};
struct clloss_mx {
	struct clloss_obs *obs[CLLOSS_NODES];   /* by observer id; NULL = none heard */
	uint16_t cnt[CLLOSS_NODES];             /* unexpired reports per target */
	unsigned long long entries;             /* reports held, all observers */
};

void clloss_mx_init(struct clloss_mx *m);
void clloss_mx_fini(struct clloss_mx *m);
/* @obs's beat said these @n of its @total entries (@total 0 = it sees no loss).  Each entry
 * expires after 3 missed refreshes - 3 rotations of @interval_ms when @total is over @n.  A
 * whole list (@n == @total) drops what it no longer names at once.  Returns 0, -1 on no memory */
int clloss_mx_report(struct clloss_mx *m, int obs, int total, const struct clloss_ent *e,
		int n, long long now_ms, int interval_ms);
/* drop the reports past their expiry */
void clloss_mx_expire(struct clloss_mx *m, long long now_ms);
/* forget everything @obs reported (it left, or restarted) */
void clloss_mx_forget(struct clloss_mx *m, int obs);
/* @obs's report on @target, 0 = none */
int clloss_mx_get(const struct clloss_mx *m, int obs, int target);

/* ---- the verdict ---- */
#define CLLOSS_V_DEG    0x01        /* DEGRADED: a majority of the others report loss to it, or it
                                     * reports loss to a majority of them (its own end) */
#define CLLOSS_V_SEEN   0x02        /* a healthy observer reports loss to it */
#define CLLOSS_V_WIDE   0x04        /* it reports loss to a majority of the others */
struct clloss_path { uint16_t a, b; uint8_t pct; };
struct clloss_verdict {
	int nmem;                      /* the members it was taken over */
	int network;                   /* a majority would be degraded: the network is - no verdict */
	int ndeg;
	int npath;                     /* lossy pairs between two healthy nodes, up to PATHS_MAX */
	int path_more;                 /* and how many more */
	struct clloss_path path[CLLOSS_PATHS_MAX];
	unsigned char flag[CLLOSS_NODES];   /* CLLOSS_V_*, by node id */
	uint16_t by[CLLOSS_NODES];          /* observers (members) reporting loss to it */
	uint8_t worst[CLLOSS_NODES];        /* the highest loss any member reports for it */
};

/* the verdict over @members (node ids, this node among them).  Under 3 members there is no
 * majority: no verdict, the lossy pairs only.  O(reports held) - no member-by-member scan */
void clloss_verdict(const struct clloss_mx *m, const int *members, int nmem,
		struct clloss_verdict *v);

/* ---- the roles (rule 9) ---- */
#define CLLOSS_HANDOVER_HOLD_MS   60000     /* the verdict holds this long before a handover */
#define CLLOSS_HANDOVER_EVERY_MS  300000    /* one handover in this long at most */
/* may a master hand over for its own DEGRADED verdict now: the verdict held CLLOSS_HANDOVER_HOLD_MS
 * since @since_ms, no handover of its own in CLLOSS_HANDOVER_EVERY_MS (@last_ms, 0 = none), the
 * network not the lossy one, no handover already under way (@busy) */
int clloss_handover_due(int self_deg, int network, int busy, long long since_ms,
		long long last_ms, long long now_ms);
/* a handover or standby candidate */
struct clloss_cand {
	int node;
	int ok;                        /* live, usable, READY, not stalled */
	unsigned char flag;            /* CLLOSS_V_* from the verdict */
	int by;                        /* observers reporting it lossy */
};
/* the master's target: @backup when it is a healthy candidate, else the lowest id healthy one -
 * never one with a verdict, never one a healthy observer reports lossy; 0 = none */
int clloss_handover_pick(const struct clloss_cand *c, int n, int backup);
/* with no healthy standby: the least lossy candidate (fewest reports, then the lowest id), 0 = none */
int clloss_least_lossy(const struct clloss_cand *c, int n);

#endif /* PC_CLLOSS_H */

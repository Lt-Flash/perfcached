/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clrdg.c - the post-restart reconcile's digest round: the witness is asked for its digests,
 * and the probe walk is confined to the slots that differ.  Peer thread. */
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "compat/dprint.h"
#include "compat/timer.h"
#include "core/pcache_htable.h"
#include "config.h"                    /* PC_MAX_COLLECTIONS */
#include "store.h"
#include "pc_slot.h"
#include "cluster.h"
#include "clpeers.h"
#include "clstate.h"
#include "clsweep.h"
#include "clrdg.h"

/* ---- the post-restart reconcile, narrowed by the witness -----------------
 * only keys in slots whose digests differ from the witness's are probed; equal = unchanged */
struct rdg_col {
	uint32_t req;
	unsigned char parts, got;
	unsigned char got_part[32];
	unsigned char diff[PC_SLOTS / 8];
};
static struct rdg_col *rdg_c[PC_MAX_COLLECTIONS];
static pc_addr rdg_asked;              /* the witness the digests went to */
int rdg_phase;                         /* 0 not asked, 1 asked, 2 narrowed,
                                        * 3 probe everything */
static long long rdg_deadline_ms;
static long long rdg_narrowed_ms;

void rdg_drop(void)
{
	int c;

	for (c = 0; c < PC_MAX_COLLECTIONS; c++) {
		free(rdg_c[c]);
		rdg_c[c] = NULL;
	}
}

/* the answer to one part of the reconcile's question; 1 = it was ours */
int rdg_answer(uint32_t req, unsigned int part,
		const unsigned char *slots, unsigned int cnt, const pc_addr *from)
{
	unsigned int k;
	int c;

	if (rdg_phase != 1)
		return 0;
	for (c = 0; c < PC_MAX_COLLECTIONS; c++) {
		struct rdg_col *r = rdg_c[c];

		if (!r || r->req != req)
			continue;
		/* a part past those asked, or another sender's: no answer to this question */
		if (part >= r->parts || !addr_eq(from, &rdg_asked))
			return 1;
		if (SG_BIT(r->got_part, part))
			return 1;
		SG_SET(r->got_part, part);
		for (k = 0; k < cnt; k++) {
			unsigned int slot = (unsigned int)slots[2 * k] << 8 |
				slots[2 * k + 1];

			if (slot < PC_SLOTS)
				SG_SET(r->diff, slot);
		}
		C.st.reconcile_dig_diff += cnt;
		r->got++;
		return 1;
	}
	return 0;
}

/* 1 = probe now (narrowed, or everything), 0 = still waiting */
int reconcile_digest_step(void)
{
	struct peer *w;
	long long now = cl_now_ms();
	int c, asked = 0, waiting = 0;

	if (rdg_phase >= 2)
		return rdg_phase == 3 || now - rdg_narrowed_ms >= self_recon_walk_wait_ms;
	if (rdg_phase == 0) {
		w = peer_by_node(C.recon.witness);
		if (!pc_sweep_digests || !w) {
			rdg_phase = 3;
			return 1;
		}
		rdg_asked = w->addr;
		for (c = 0; c < pc_store_count(); c++) {
			pcache_htable_t *ht;
			struct sg_walk sw;
			uint64_t *dig;
			unsigned char *has;
			const char *col;
			unsigned int s, want = 0, parts;
			uint32_t req;

			if (!pc_store_live(c) || !(ht = pc_store_ht(c)) ||
			        !pc_store_eager_enabled(ht) || c >= PC_MAX_COLLECTIONS)
				continue;          /* probed as before */
			col = pc_store_name(c);
			if (strlen(col) > 255)
				continue;
			dig = calloc(PC_SLOTS, sizeof *dig);
			has = calloc(PC_SLOTS / 8, 1);
			if (!dig || !has) {
				free(dig); free(has);
				continue;          /* this one probes everything */
			}
			memset(&sw, 0, sizeof sw);
			sw.dig = dig;
			sw.has = has;
			sw.now = get_ticks();
			(void)pcache_ht_iter_meta(ht, sg_walk_cb, &sw);
			for (s = 0; s < PC_SLOTS; s++)
				if (SG_BIT(has, s))
					want++;
			if (want && (rdg_c[c] = calloc(1, sizeof *rdg_c[c]))) {
				req = sg_ask(&w->addr, col, strlen(col), dig, has,
					want, &parts);
				if (req) {
					rdg_c[c]->req = req;
					rdg_c[c]->parts = (unsigned char)parts;
					asked++;
				} else {
					free(rdg_c[c]);
					rdg_c[c] = NULL;
				}
			}
			free(dig); free(has);
		}
		if (!asked) {
			rdg_phase = 3;
			return 1;
		}
		/* the pass starts at the question, so reconcile_ms counts
		 * the round trip and not only the probes it saved */
		if (!C.rec_start_ms)
			C.rec_start_ms = now;
		rdg_phase = 1;
		rdg_deadline_ms = now + SG_TIMEOUT_MS;
		C.st.reconcile_dig_asked++;
		return 0;
	}
	for (c = 0; c < PC_MAX_COLLECTIONS; c++)
		if (rdg_c[c] && rdg_c[c]->got < rdg_c[c]->parts)
			waiting++;
	if (!waiting) {
		rdg_phase = 2;
		rdg_narrowed_ms = now;
		LM_NOTICE("cluster: reconcile - node %d's digests differ in %llu "
			"slot(s); only the keys there are asked about\n",
			C.recon.witness, C.st.reconcile_dig_diff);
		return self_recon_walk_wait_ms <= 0;
	}
	if (now < rdg_deadline_ms)
		return 0;
	rdg_drop();
	rdg_phase = 3;
	C.st.reconcile_dig_fallback++;
	LM_NOTICE("cluster: reconcile - node %d did not answer the digests; "
		"asking about every replayed key\n", C.recon.witness);
	return 1;
}

/* the slots of collection @c the probe walk is confined to, or NULL */
const unsigned char *reconcile_digest_filter(int c)
{
	return rdg_phase == 2 && c < PC_MAX_COLLECTIONS && rdg_c[c] ?
		rdg_c[c]->diff : NULL;
}

/* 1 = @key's slot matched the witness's digest: nothing to ask */
int reconcile_digest_same(const unsigned char *diff, const str *key)
{
	return !SG_BIT(diff, pc_key_slot(key->s, (size_t)key->len));
}

/* the peer side: answer with the slots whose digests differ */

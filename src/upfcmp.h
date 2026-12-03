/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* upfcmp.h - what Redis's value replaces: an upfill's declined NX compared on the sweep's thread,
 * handed over by the writer on a bounded queue */
#ifndef PC_UPFCMP_H
#define PC_UPFCMP_H

#include "upstreamint.h"

#define UPF_NAME_MAX 100               /* differing keys named per sweep */

/* upfill's thread */
void upf_judge(struct up_col *uc, const char *k, size_t kl,
		const char *v, size_t vl, int json, unsigned int exp,
		const struct up_rb *rb);
void upf_drain_q(struct up_col *uc, int judge);
void upf_nap(struct up_col *uc, int ms);
/* the writer */
void upf_handoff(struct up_col *uc, const struct up_wjob *j,
		const struct up_rb *rb);

#endif

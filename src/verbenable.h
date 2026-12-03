/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* verbenable.h - the ENABLE guard: wrong enable secrets counted per peer address, a lockout after
 * pc_enable_lockout_after of them within pc_enable_lockout_s, and the tallies /stats reads.  The
 * tallies' getters and the setters are in verbs.h and verbsint.h; daemon-internal. */
#ifndef PC_VERBENABLE_H
#define PC_VERBENABLE_H

/* [daemon] allow_create: may this node originate DDL (set once at start) */
extern int allow_create;
/* failed enable attempts (a worker thread's) */
extern unsigned long long enable_fail;

/* 1 when @conn's address is locked out now; counts the refusal (a worker thread's) */
int en_locked(void *conn);
/* a wrong secret from @conn's address: locks it out at the threshold (a worker thread's) */
void en_wrong(void *conn);
/* a right secret: clears @conn's address (a worker thread's) */
void en_right(void *conn);

#endif

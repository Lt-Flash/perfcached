/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clident.h - node identity and incarnation: what cluster.c's init and membership call.
 * The setters and getters are cluster.h's. */
#ifndef PC_CLIDENT_H
#define PC_CLIDENT_H

/* any thread: the 16 identity bytes as 32 lowercase hex characters and a NUL (@out: 33) */
void ident_hex(const unsigned char *id, char *out);
/* init thread: state file @name carried from @from_dir into @to_dir if absent; 1 carried,
 * 0 nothing to do, -1 failed (logged) */
int carry_file(const char *from_dir, const char *to_dir,
		const char *name);
/* init thread: this node's identity and incarnation; 0, or -1 when the persisted identity
 * does not validate */
int identity_init(const char *state_dir, const char *legacy_dir);

#endif /* PC_CLIDENT_H */

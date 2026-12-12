/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clident.c - node identity (persisted) and incarnation (per process start): the identity file,
 * the salt, the platform-derived identity and the state files carried from a WAL dir.  Init
 * thread, before any reader; the getters are read by any thread after. */
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sodium.h>

#include "compat/dprint.h"
#include "config.h"                    /* PC_IDSRC_* */
#include "cluster.h"
#include "clinit.h"                    /* the node identity file format */
#include "clplat.h"                    /* platform-derived identity */
#include "clps.h"
#include "statefile.h"
#include "clstate.h"
#include "clident.h"

static int cl_id_source;                       /* PC_IDSRC_* */

void pc_cluster_set_identity_source(int src)
{
	cl_id_source = src;
}

/* ---- node identity (persisted) + incarnation (per process start) -------
 * Same identity, NEW incarnation = restarted empty (yet given its old id back): resend all */

void ident_hex(const unsigned char *id, char *out)
{
	static const char h[] = "0123456789abcdef";
	int i;

	for (i = 0; i < 16; i++) {
		out[(size_t)i * 2] = h[id[i] >> 4];
		out[(size_t)i * 2 + 1] = h[id[i] & 15];
	}
	out[32] = 0;
}

/* the proposed id is derived from the identity, so stable across starts; only a proposal -
 * 1023 slots collide early (birthday bound), so the master still arbitrates */
#define ident_proposed_id clinit_proposed_id

/* the identity file is text: a version line, the 32-hex identity and an FNV-1a check of the 16
 * bytes (a torn-write/typo detector; 0600 is the guard).  Legacy raw bytes are rewritten. */
#define IDENT_FILE   "node-identity"
#define IDENT_HEADER "perfcached-node-identity 1"

#define fnv1a64 clinit_fnv1a64

/* @n bytes from 2n hex characters; -1 on anything that is not hex */
#define hex2bin clinit_hex2bin

/* temp file, fsync, rename, directory fsync (statefile.c; 0600 - it names this node to its
 * peers): a crash never leaves an empty or torn file.  0 written, -1 failed with errno set */
static int ident_store(const char *dir, const unsigned char *id)
{
	char hex[33], buf[128];
	int n;

	ident_hex(id, hex);
	n = snprintf(buf, sizeof buf,
		IDENT_HEADER "\nidentity %s\ncheck %016llx\n", hex,
		(unsigned long long)fnv1a64(id, 16));
	return pc_state_write(dir, IDENT_FILE, buf, (size_t)n);
}

/* 1 = text form valid, 0 = legacy 16 raw bytes (@id filled either way), -1 = invalid (@why).
 * Strict: three lines exactly - an edited file (a fourth line, a CRLF) is refused, not guessed */
static int ident_parse(const unsigned char *buf, size_t len,
		unsigned char *id, char *why, size_t wlen)
{
	return clinit_ident_parse(buf, len, id, why, wlen);
}

/* carry state file @name (a few lines) from @from_dir (a WAL dir that served as state_dir) into
 * @to_dir if absent, through pc_state_write.  1 carried, 0 nothing to do, -1 failed (logged) */
int carry_file(const char *from_dir, const char *to_dir,
		const char *name)
{
	char src[512], dst[512], buf[4096];
	int in;
	ssize_t n = 0;
	size_t len = 0;

	if (!from_dir || !to_dir || !*from_dir || !*to_dir ||
	        strcmp(from_dir, to_dir) == 0)
		return 0;
	snprintf(dst, sizeof dst, "%s/%s", to_dir, name);
	if (access(dst, F_OK) == 0)
		return 0;
	snprintf(src, sizeof src, "%s/%s", from_dir, name);
	in = open(src, O_RDONLY);
	if (in < 0)
		return 0;
	while (len < sizeof buf && (n = read(in, buf + len, sizeof buf - len)) > 0)
		len += (size_t)n;
	if (len < sizeof buf && n < 0) {
		LM_ERR("cannot carry %s into %s: %s\n", name, to_dir,
			strerror(errno));
		close(in);
		return -1;
	}
	n = len == sizeof buf ? read(in, buf, 1) : 0;
	close(in);
	if (n != 0) {
		LM_ERR("cannot carry %s into %s: larger than %zu bytes, not a "
			"state file\n", name, to_dir, sizeof buf);
		return -1;
	}
	if (pc_state_write(to_dir, name, buf, len) != 0) {
		LM_ERR("cannot carry %s into %s: %s\n", name, to_dir,
			strerror(errno));
		return -1;
	}
	LM_NOTICE("carried %s from %s into state_dir %s\n", name, from_dir,
		to_dir);
	return 1;
}

/* auto's salt when no site_salt is set: 32 random bytes minted once per instance (node-salt); a
 * cloned disk copies it but not the platform, so derives anew.  0 ok, -1 damaged, -2 unkeepable */
#define SALT_FILE "node-salt"
static int node_salt(const char *state_dir, const char *legacy_dir,
		unsigned char key[32])
{
	char path[600], buf[160], hex[65];
	size_t bl = 0;
	ssize_t n;
	int fd;

	if (legacy_dir)
		(void)carry_file(legacy_dir, state_dir, SALT_FILE);
	snprintf(path, sizeof path, "%s/" SALT_FILE, state_dir);
	fd = open(path, O_RDONLY);
	if (fd >= 0) {
		n = read(fd, buf, sizeof buf - 1);
		close(fd);
		if (n < 64 || sodium_hex2bin(key, 32, buf, 64, NULL, &bl,
		        NULL) != 0 || bl != 32) {
			LM_CRIT("cluster: %s does not validate - refusing to "
				"start.  Restore it, or delete it AND %s/"
				IDENT_FILE " to derive a NEW identity (the node "
				"then presents as a new member)\n", path,
				state_dir);
			return -1;
		}
		return 0;
	}
	if (errno != ENOENT) {
		LM_CRIT("cluster: cannot open %s: %s - refusing to start\n",
			path, strerror(errno));
		return -1;
	}
	randombytes_buf(key, 32);
	sodium_bin2hex(hex, sizeof hex, key, 32);
	hex[64] = '\n';
	if (pc_state_write(state_dir, SALT_FILE, hex, 65) != 0) {
		LM_ERR("cluster: cannot write %s: %s\n", path, strerror(errno));
		sodium_memzero(hex, sizeof hex);
		return -2;
	}
	sodium_memzero(hex, sizeof hex);
	return 0;
}

/* is @name in the state directory, counting one carried from the legacy WAL directory */
static int state_has(const char *state_dir, const char *legacy_dir,
		const char *name)
{
	char path[600];

	if (legacy_dir)
		(void)carry_file(legacy_dir, state_dir, name);
	snprintf(path, sizeof path, "%s/%s", state_dir, name);
	return access(path, F_OK) == 0;
}

/* identity_init: 0, or -1 when the persisted identity does not validate - refuse to start,
 * never mint a fresh one over a damaged file */
void pc_cluster_set_site_salt(const char *salt)
{
	C.cfg_site_salt = salt;            /* the config owns the storage */
}

int identity_init(const char *state_dir, const char *legacy_dir)
{
	char path[512], why[96];
	unsigned char buf[256];
	unsigned char plat[16];
	int fd, got = 0, form = -1, derived = 0;
	int soft = 0, plat_src = CLPLAT_NONE;
	int keep_src = CLPLAT_NONE;                   /* kept, not derived */
	ssize_t n;

	C.ident_durable = 0;
	/* platform first: a disk clone copies the file, but a hypervisor regenerates the UUID (VM)
	 * or MAC (LXC), so a clone derives a NEW identity; the salt keeps two fleets apart */
	/* a named identity_source refuses to start without it: env = $PERFCACHED_PLATFORM_KEY (a
	 * rescheduled pod is a new member), file = the identity file alone, auto = the cascade */
	if (cl_id_source == PC_IDSRC_DMI || cl_id_source == PC_IDSRC_MAC ||
	        cl_id_source == PC_IDSRC_ENV) {
		char pkey[CLPLAT_KEY_MAX];
		const char *pwhy = "";
		int want = cl_id_source == PC_IDSRC_DMI ? CLPLAT_DMI :
			cl_id_source == PC_IDSRC_MAC ? CLPLAT_MAC : CLPLAT_ENV;
		const char *salt = C.cfg_site_salt ? C.cfg_site_salt : "";

		if (want == CLPLAT_DMI) {
			const char *ctr;

			if (clplat_in_container(&ctr))
				LM_WARN("cluster: identity_source = dmi inside a "
					"container (%s) - its DMI uuid is the HOST's, so "
					"every container on that host derives the same "
					"identity\n", ctr);
		}
		if (clplat_probe_one(want, pkey, sizeof pkey, &pwhy) == CLPLAT_NONE) {
			LM_CRIT("cluster: identity_source = %s, but %s - refusing to "
				"start rather than fall back to an identity a clone "
				"would share\n", clplat_src_name(want), pwhy);
			return -1;
		}
		clplat_derive((const unsigned char *)salt, strlen(salt), pkey,
			plat);
		derived = 1;
		LM_NOTICE("cluster: identity derived from %s (identity_source)\n",
			clplat_src_name(want));
	} else if (cl_id_source == PC_IDSRC_AUTO &&
	        ((C.cfg_site_salt && *C.cfg_site_salt) ||
	         (state_dir && *state_dir))) {
		/* auto derives from the platform by default: without a site_salt the node salt is
		 * the key; with no state directory there is nothing to derive for */
		char pkey[CLPLAT_KEY_MAX];
		const char *pwhy = "";
		int src = clplat_probe(pkey, sizeof pkey, &pwhy);

		if (src != CLPLAT_NONE) {
			/* held aside: the file load below writes C.self_ident, and the derived
			 * value must survive it to override it */
			if (C.cfg_site_salt && *C.cfg_site_salt) {
				clplat_derive((const unsigned char *)C.cfg_site_salt,
					strlen(C.cfg_site_salt), pkey, plat);
				derived = 1;
				plat_src = src;
			} else if (!state_has(state_dir, legacy_dir, SALT_FILE) &&
			        state_has(state_dir, legacy_dir, IDENT_FILE)) {
				/* no node salt beside an identity on disk = it predates derivation:
				 * kept (no new member on upgrade), and no salt is minted for it */
				keep_src = src;
			} else {
				unsigned char dk[32];
				int sr = node_salt(state_dir, legacy_dir, dk);

				if (sr == -1)
					return -1;
				if (sr == 0) {
					clplat_derive(dk, sizeof dk, pkey, plat);
					soft = 1;
					derived = 1;
					plat_src = src;
				} else {
					LM_WARN("cluster: no node salt could be kept "
						"in %s - the identity is not derived "
						"this start\n", state_dir);
				}
				sodium_memzero(dk, sizeof dk);
			}
		} else {
			LM_WARN("cluster: no platform id (%s) - falling back to "
				"the identity file; a CLONE of this machine "
				"would carry its identity\n", pwhy);
		}
	}
	if (state_dir && *state_dir) {
		snprintf(path, sizeof path, "%s/" IDENT_FILE, state_dir);
		/* a WAL-directory identity is carried once into a new state_dir */
		if (legacy_dir)
			carry_file(legacy_dir, state_dir, IDENT_FILE);
		fd = open(path, O_RDONLY);
		if (fd >= 0) {
			n = read(fd, buf, sizeof buf);
			close(fd);
			if (n < 0) {
				LM_CRIT("cluster: cannot read %s: %s - refusing "
					"to start\n", path, strerror(errno));
				return -1;
			}
			form = ident_parse(buf, (size_t)n, C.self_ident, why,
				sizeof why);
			if (form < 0) {
				LM_CRIT("cluster: %s does not validate: %s - "
					"refusing to start.  Restore the file, or "
					"delete it to mint a NEW identity (this "
					"node then presents to the fleet as a new "
					"member)\n", path, why);
				return -1;
			}
			got = 1;
			if (form == 0) {
				/* the legacy sixteen bytes: read once, and
				 * rewritten in the form the next start parses */
				if (ident_store(state_dir, C.self_ident) == 0)
					LM_NOTICE("cluster: rewrote %s from the "
						"legacy sixteen-byte form to the "
						"text form\n", path);
				else
					LM_WARN("cluster: %s is in the legacy "
						"sixteen-byte form and could not be "
						"rewritten as text: %s - kept as "
						"is\n", path, strerror(errno));
			}
		} else if (errno != ENOENT) {
			LM_CRIT("cluster: cannot open %s: %s - refusing to "
				"start\n", path, strerror(errno));
			return -1;
		}
		if (keep_src != CLPLAT_NONE && got) {
			/* the identity kept above: say what it costs and how to switch */
			char was[33];

			ident_hex(C.self_ident, was);
			LM_WARN("cluster: identity %s was not derived from this "
				"machine (minted at random, or under a salt this node "
				"no longer has) - a CLONE of this disk would carry "
				"it.  This machine offers %s: set [cluster] "
				"identity_source = %s to derive the identity from it "
				"(the node then joins as a NEW member)\n", was,
				clplat_src_name(keep_src),
				keep_src == CLPLAT_DMI ? "dmi" : "mac");
		}
		if (derived) {
			if (plat_src != CLPLAT_NONE)   /* auto's; a named source said so */
				LM_NOTICE("cluster: identity derived from the "
					"platform (%s%s)\n", clplat_src_name(plat_src),
					soft ? ", with this node's salt" : "");
			/* the platform is the authority, the file a cache: compare BEFORE
			 * overwriting so a mismatch (a clone) is reported */
			if (got && memcmp(C.self_ident, plat, 16) != 0) {
				char was[33];

				ident_hex(C.self_ident, was);
				LM_WARN("cluster: the stored identity %s does "
					"not match the one derived from this "
					"platform - a clone, or a moved image.  "
					"Taking the derived one\n", was);
			}
			memcpy(C.self_ident, plat, 16);
			(void)ident_store(state_dir, C.self_ident);
			got = 1;
		}
		if (!got) {
			/* v7: the timestamp says WHEN, so two nodes claiming
			 * one identity can be told apart by inspection */
			clplat_random_v7(C.self_ident, (uint64_t)cl_now_ms());
			if (ident_store(state_dir, C.self_ident) == 0)
				got = 1;
			else
				LM_ERR("cluster: cannot write %s: %s - this "
					"node's identity is EPHEMERAL\n", path,
					strerror(errno));
		}
		C.ident_durable = got;
	}
	if (derived && !(state_dir && *state_dir)) {
		/* derived with nowhere to cache it: the derived value is the identity */
		memcpy(C.self_ident, plat, 16);
		if (plat_src != CLPLAT_NONE)
			LM_NOTICE("cluster: identity derived from the platform "
				"(%s)\n", clplat_src_name(plat_src));
	}
	if (!C.ident_durable && !derived) {
		/* nothing to persist to: a fresh identity each start is correct - with no
		 * durable store the node has nothing to bring back, so it is a new member */
		clplat_random_v7(C.self_ident, (uint64_t)cl_now_ms());
	}
	do {
		randombytes_buf(&C.self_incarn, sizeof C.self_incarn);
	} while (!C.self_incarn);           /* 0 means "not reported" */
	/* a receiver tells this process's relay sequence from the last one's by it */
	clps_new_epoch();
	ident_hex(C.self_ident, C.self_ident_hex);
	C.proposed_id = ident_proposed_id(C.self_ident);
	LM_NOTICE("cluster: identity %s uuid-v%d (%s), incarnation %u, "
		"proposed node id %d\n", C.self_ident_hex,
		clplat_uuid_version(C.self_ident),
		C.ident_durable ? "persisted" : "EPHEMERAL - no state dir, "
		"this node presents as new after a restart",
		C.self_incarn, C.proposed_id);
	return 0;
}

/* this node's own identity, canonical, and the version that says where
 * it came from - see clplat.h */
void pc_cluster_identity_uuid(char out[37], int *ver)
{
	clplat_uuid_str(C.self_ident, out);
	if (ver)
		*ver = clplat_uuid_version(C.self_ident);
}

const char *pc_cluster_identity(void)
{
	return C.self_ident_hex;
}

unsigned int pc_cluster_incarnation(void)
{
	return C.self_incarn;
}

int pc_cluster_identity_durable(void)
{
	return C.ident_durable;
}

const char *pc_cluster_state_dir(void)
{
	return C.state_dir[0] ? C.state_dir : NULL;
}

int pc_cluster_state_tmpfs(void)
{
	return C.state_tmpfs;
}

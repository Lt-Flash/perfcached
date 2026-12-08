/* clidenttest.c - node identity (clident.c) in a temp state dir, over a real clinit and statefile
 * and a stubbed platform: a fresh identity and its file format, the load, a damaged or legacy file,
 * the carry from a WAL dir, the derived identity (site salt, node salt, kept), the proposed id. */
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sodium.h>
#include "compat/dprint.h"
#include "config.h"
#include "cluster.h"
#include "clinit.h"
#include "clplat.h"
#include "clps.h"
#include "statefile.h"
#include "clstate.h"
#include "clident.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock, the platform (a probe that says what @plat says), the log - */
struct cl_state cl_C;
static int plat = CLPLAT_NONE, n_epoch;
static unsigned char rnd = 0x10;
int compat_log_level = L_ERR;

long long cl_now_ms(void) { return 1000; }
void clps_new_epoch(void) { n_epoch++; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
const char *clplat_src_name(int src) { return src == CLPLAT_DMI ? "dmi" : src == CLPLAT_MAC ? "mac" : "env"; }
int clplat_in_container(const char **what) { *what = "none"; return 0; }
int clplat_uuid_version(const unsigned char id[CLPLAT_ID_LEN]) { return id[6] >> 4; }
void clplat_uuid_str(const unsigned char id[CLPLAT_ID_LEN], char *out) { clinit_ident_hex(id, out); }

static int probe_as(int src, char *key, size_t cap, const char **why)
{
	*why = "no platform here";
	if (src == CLPLAT_NONE)
		return CLPLAT_NONE;
	snprintf(key, cap, "key-%d", src);
	return src;
}
int clplat_probe(char *key, size_t cap, const char **why) { return probe_as(plat, key, cap, why); }
int clplat_probe_one(int src, char *key, size_t cap, const char **why)
{
	return probe_as(src == plat ? plat : CLPLAT_NONE, key, cap, why);
}

/* derived: the salt's first byte, the key's last character, then 2..15 */
void clplat_derive(const unsigned char *salt, size_t saltlen, const char *key, unsigned char out[16])
{
	int i;

	out[0] = saltlen ? salt[0] : 0;
	out[1] = (unsigned char)key[strlen(key) - 1];
	for (i = 2; i < 16; i++)
		out[i] = (unsigned char)i;
}

/* minted: sixteen bytes of one value, the next value each time */
void clplat_random_v7(unsigned char out[CLPLAT_ID_LEN], uint64_t unix_ms)
{
	(void)unix_ms;
	memset(out, rnd++, CLPLAT_ID_LEN);
}

static char base[64], sd[128], wd[128];

static size_t slurp(const char *dir, const char *name, char *buf, size_t cap)
{
	char p[300];
	ssize_t n;
	int fd;

	snprintf(p, sizeof p, "%s/%s", dir, name);
	if ((fd = open(p, O_RDONLY)) < 0)
		return 0;
	n = read(fd, buf, cap - 1);
	close(fd);
	buf[n > 0 ? n : 0] = 0;
	return n > 0 ? (size_t)n : 0;
}

static void put(const char *dir, const char *name, const void *buf, size_t n)
{
	char p[300];
	int fd;

	snprintf(p, sizeof p, "%s/%s", dir, name);
	fd = open(p, O_WRONLY | O_CREAT | O_TRUNC, 0600);
	if (fd >= 0) {
		if (write(fd, buf, n) != (ssize_t)n)
			printf("  FAIL setup write %s\n", p);
		close(fd);
	}
}

static void rm(const char *dir, const char *name)
{
	char p[300];

	snprintf(p, sizeof p, "%s/%s", dir, name);
	unlink(p);
}

static void wipe(void)
{
	rm(sd, "node-identity");
	rm(sd, "node-salt");
	rm(wd, "node-identity");
	rm(wd, "node-salt");
	rm(wd, "big");
}

static int all(const unsigned char *id, unsigned char v)
{
	int i;

	for (i = 0; i < 16; i++)
		if (id[i] != v)
			return 0;
	return 1;
}

int main(void)
{
	unsigned char legacy[16], first[16];
	char buf[8192], want[160], hex[33];
	unsigned int inc1;
	int r;

	if (sodium_init() < 0) {
		printf("  FAIL sodium_init\n");
		return 1;
	}
	snprintf(base, sizeof base, "/tmp/clidenttest.XXXXXX");
	if (!mkdtemp(base)) {
		printf("  FAIL mkdtemp\n");
		return 1;
	}
	snprintf(sd, sizeof sd, "%s/state", base);
	snprintf(wd, sizeof wd, "%s/wal", base);
	if (mkdir(sd, 0700) || mkdir(wd, 0700)) {
		printf("  FAIL mkdir\n");
		return 1;
	}

	/* ---- A: the identity file alone - minted, written in its text form, the proposed id */
	pc_cluster_set_identity_source(PC_IDSRC_FILE);
	r = identity_init(sd, NULL);
	ident_hex(C.self_ident, hex);
	snprintf(want, sizeof want, "perfcached-node-identity 1\nidentity %s\ncheck %016llx\n", hex,
		(unsigned long long)clinit_fnv1a64(C.self_ident, 16));
	slurp(sd, "node-identity", buf, sizeof buf);
	CHK(r == 0 && all(C.self_ident, 0x10) && C.ident_durable && !strcmp(buf, want),
		"A: no file: one minted (10..10), durable, written as header, identity, check");
	CHK(!strcmp(C.self_ident_hex, "10101010101010101010101010101010") && pc_cluster_identity() == C.self_ident_hex &&
		C.proposed_id == clinit_proposed_id(C.self_ident) && C.proposed_id >= 1 && C.proposed_id <= 1023,
		"A: the hex form and the proposed id (%d) derived from it", C.proposed_id);
	CHK(C.self_incarn != 0 && pc_cluster_incarnation() == C.self_incarn && n_epoch == 1,
		"A: a nonzero incarnation, and the relay epoch renewed");
	memcpy(first, C.self_ident, 16);
	inc1 = C.self_incarn;

	/* ---- B: the next start loads it; a new incarnation */
	memset(C.self_ident, 0, 16);
	r = identity_init(sd, NULL);
	CHK(r == 0 && !memcmp(C.self_ident, first, 16) && rnd == 0x11, "B: the file loads the same identity, none minted");
	CHK(C.self_incarn != 0, "B: a nonzero incarnation drawn again (%u, then %u)", inc1, C.self_incarn);

	/* ---- C: a damaged file refuses to start; the legacy raw form is read and rewritten */
	put(sd, "node-identity", "perfcached-node-identity 1\nidentity zz\n", 39);
	CHK(identity_init(sd, NULL) == -1, "C: a damaged file: refused (-1), never minted over");
	memset(legacy, 0x42, 16);
	put(sd, "node-identity", legacy, 16);
	r = identity_init(sd, NULL);
	slurp(sd, "node-identity", buf, sizeof buf);
	CHK(r == 0 && all(C.self_ident, 0x42) && !strncmp(buf, "perfcached-node-identity 1\nidentity 4242", 40),
		"C: the legacy sixteen bytes: loaded (42..42) and rewritten in the text form");

	/* ---- D: no state dir - ephemeral, minted each start */
	r = identity_init("", NULL);
	CHK(r == 0 && !C.ident_durable && all(C.self_ident, 0x11), "D: no state dir: a fresh identity, not durable");
	identity_init(NULL, NULL);
	CHK(all(C.self_ident, 0x12), "D: and another the next start");

	/* ---- E: carried once from the WAL dir */
	wipe();
	memset(legacy, 0x33, 16);
	put(wd, "node-identity", legacy, 16);
	r = identity_init(sd, wd);
	CHK(r == 0 && all(C.self_ident, 0x33) && slurp(sd, "node-identity", buf, sizeof buf) > 16,
		"E: the WAL dir's identity carried into the state dir, loaded, rewritten there");
	CHK(carry_file(sd, sd, "node-identity") == 0 && carry_file(wd, sd, "node-identity") == 0 &&
		carry_file(wd, sd, "absent") == 0 && carry_file(NULL, sd, "x") == 0 && carry_file(wd, "", "x") == 0,
		"E: carry_file: the same dir, a present target, an absent source, no dir: nothing (0)");
	memset(buf, 'a', sizeof buf);
	put(wd, "big", buf, 4097);
	CHK(carry_file(wd, sd, "big") == -1, "E: a file over 4096 bytes is no state file: -1");
	put(wd, "big", buf, 4096);
	CHK(carry_file(wd, sd, "big") == 1 && slurp(sd, "big", buf, sizeof buf) == 4096, "E: exactly 4096: carried (1)");
	rm(sd, "big");

	/* ---- F: auto with a site salt - derived from the platform, overriding the file */
	wipe();
	plat = CLPLAT_MAC;
	pc_cluster_set_identity_source(PC_IDSRC_AUTO);
	pc_cluster_set_site_salt("Zsalt");
	memset(legacy, 0x44, 16);
	put(sd, "node-identity", legacy, 16);
	r = identity_init(sd, NULL);
	slurp(sd, "node-identity", buf, sizeof buf);
	ident_hex(C.self_ident, hex);
	CHK(r == 0 && C.self_ident[0] == 'Z' && C.self_ident[1] == '2' && C.self_ident[15] == 15 && C.ident_durable &&
		strstr(buf, hex), "F: site salt + MAC: the derived identity taken over the stored one, and stored");
	r = identity_init("", NULL);
	CHK(r == 0 && C.self_ident[0] == 'Z' && !C.ident_durable, "F: derived with no state dir: still the derived one");

	/* ---- G: auto without a salt - a node salt minted once, kept, used */
	wipe();
	pc_cluster_set_site_salt(NULL);
	r = identity_init(sd, NULL);
	CHK(r == 0 && slurp(sd, "node-salt", buf, sizeof buf) == 65 && buf[64] == '\n',
		"G: no salt anywhere: node-salt minted (64 hex + newline)");
	memcpy(first, C.self_ident, 16);
	r = identity_init(sd, NULL);
	CHK(r == 0 && !memcmp(C.self_ident, first, 16) && C.self_ident[1] == '2',
		"G: the next start derives the same identity from the kept salt");
	put(sd, "node-salt", "nothex\n", 7);
	CHK(identity_init(sd, NULL) == -1, "G: a damaged node-salt: refused (-1)");

	/* ---- H: an identity on disk with no node salt predates derivation: kept, no salt minted */
	wipe();
	memset(legacy, 0x55, 16);
	put(sd, "node-identity", legacy, 16);
	r = identity_init(sd, NULL);
	CHK(r == 0 && all(C.self_ident, 0x55) && slurp(sd, "node-salt", buf, sizeof buf) == 0,
		"H: kept as it was (55..55), no node-salt written");

	/* ---- I: a named source the platform lacks refuses to start */
	pc_cluster_set_identity_source(PC_IDSRC_DMI);
	CHK(identity_init(sd, NULL) == -1, "I: identity_source = dmi on a MAC-only machine: refused");
	pc_cluster_set_identity_source(PC_IDSRC_MAC);
	pc_cluster_set_site_salt("Q");
	CHK(identity_init(sd, NULL) == 0 && C.self_ident[0] == 'Q' && C.self_ident[1] == '2',
		"I: identity_source = mac: derived from it");

	wipe();
	rmdir(sd);
	rmdir(wd);
	rmdir(base);
	printf("clidenttest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

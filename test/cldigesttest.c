/* cldigesttest.c - the config identity (cldigest.c) over a real clinit: the digest's inputs
 * (mode, eager, WAL, K under spread, placement, the live set with !ro), the config-set digest,
 * what moves it and what does not, digest_differs both ways, the refused list's ages, the shout. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "config.h"
#include "store.h"
#include "upstream.h"
#include "cluster.h"
#include "clinit.h"
#include "clrefuse.h"
#include "logrl.h"
#include "pcaddr.h"
#include "clstate.h"
#include "cldigest.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock, the collections (name, config name, live, refusing) ----- */
struct cl_state cl_C;
static long long now = 1000000;
static int nst = 3, rl_ok = 1;
static const char *nm[4] = { "users", "cache", "old", "made" };
static const char *cfg[4] = { "users", "cache", "old", NULL };
static int live[4] = { 1, 1, 0, 1 }, refuse[4];
static char logbuf[16384];
static int n_err;
int compat_log_level = L_ERR;

long long cl_now_ms(void) { return now; }
int pc_store_count(void) { return nst; }
const char *pc_store_name(int i) { return nm[i]; }
const char *pc_store_cfg_name(int i) { return cfg[i]; }
int pc_store_live(int i) { return live[i]; }
int pc_logrl_ok(int reason, const pc_addr *src) { (void)reason; (void)src; return rl_ok; }
int pc_upstream_refuses_writes(const char *col, size_t collen)
{
	int i;

	for (i = 0; i < 4; i++)
		if (strlen(nm[i]) == collen && !memcmp(nm[i], col, collen))
			return refuse[i];
	return 0;
}

void compat_log(int level, const char *tag, const char *fmt, ...)
{
	size_t w = strlen(logbuf);
	va_list ap;

	(void)tag;
	n_err += level == L_ERR;
	if (w + 2048 > sizeof logbuf)
		return;
	va_start(ap, fmt);
	vsnprintf(logbuf + w, sizeof logbuf - w, fmt, ap);
	va_end(ap);
}

/* the digest computed by hand from the same inputs */
static uint64_t by_hand(const char *const *names, int n)
{
	struct clinit_digest_in in;

	memset(&in, 0, sizeof in);
	in.mode = C.cfg_mode;
	in.eager = C.cfg_eager;
	in.wal = C.cfg_wal;
	in.replicas = C.cfg_replicas;
	in.route_algo = PC_ROUTE_ALGO;
	in.names = names;
	in.n_names = n;
	return clinit_config_digest(&in);
}

static pc_addr A(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

int main(void)
{
	static const char *const live2[2] = { "users", "cache" }, *const cfg3[3] = { "users", "cache", "old" };
	static const char *const ro2[2] = { "users!ro", "cache" }, *const swapped[2] = { "cache", "users" };
	struct pc_refused_peer rp[4];
	uint64_t d0, d2, ours = 0;
	pc_addr a;
	int n, i;

	/* ---- A: pc_cluster_set_config */
	pc_cluster_set_config(PC_MODE_STORE, 1, 1, 6379, 6380, 8080, 5, 3);
	CHK(C.cfg_mode == PC_MODE_STORE && C.cfg_eager == 1 && C.cfg_replicas == 0 && C.cfg_wal == 1 &&
		C.cfg_client_port == 6379 && C.cfg_resp_port == 6380 && C.cfg_http_port == 8080 && C.cfg_authoritative == 1,
		"A: store mode: K dropped (0), WAL 5 taken as 1, the ports kept");
	pc_cluster_set_config(PC_MODE_SPREAD, 0, 0, 1, 2, 3, 0, 3);
	CHK(C.cfg_replicas == 3 && C.cfg_wal == 0, "A: spread: K 3 kept");

	/* ---- B: the digest's inputs - the live set; the config set */
	d0 = config_digest();
	CHK(d0 == by_hand(live2, 2), "B: config_digest = clinit's over mode, eager, WAL, K, %s and the live set (users, cache)",
		PC_ROUTE_ALGO);
	d2 = config_digest2();
	CHK(d2 == by_hand(cfg3, 3), "B: config_digest2 = the config's set, a dropped one still in it (users, cache, old)");
	nst = 4;
	CHK(config_digest() != d0 && config_digest2() == d2,
		"B: a runtime create (made) moves the full digest, not the config set's");
	nst = 3;
	refuse[0] = 1;
	CHK(config_digest() == by_hand(ro2, 2) && config_digest() != d0, "B: a refusing collection is folded as users!ro");
	refuse[0] = 0;
	nm[0] = "cache";
	nm[1] = "users";
	CHK(config_digest() == by_hand(swapped, 2) && config_digest() == d0, "B: the set's order does not matter");
	nm[0] = "users";
	nm[1] = "cache";

	/* ---- C: what moves it and what does not */
	pc_cluster_set_config(PC_MODE_SPREAD, 0, 1, 9, 9, 9, 0, 3);
	CHK(config_digest() == d0, "C: ports and the authoritative flag (local) do not move it");
	pc_cluster_set_config(PC_MODE_SPREAD, 0, 0, 1, 2, 3, 0, 4);
	CHK(config_digest() != d0, "C: K 3 -> 4 moves it");
	pc_cluster_set_config(PC_MODE_SPREAD, 1, 0, 1, 2, 3, 0, 3);
	CHK(config_digest() != d0, "C: eager moves it");
	pc_cluster_set_config(PC_MODE_SPREAD, 0, 0, 1, 2, 3, 1, 3);
	CHK(config_digest() != d0, "C: a WAL moves it");
	pc_cluster_set_config(PC_MODE_SHARD, 0, 0, 1, 2, 3, 0, 3);
	CHK(config_digest() != d0 && C.cfg_replicas == 0, "C: the mode moves it");
	pc_cluster_set_config(PC_MODE_SPREAD, 0, 0, 1, 2, 3, 0, 3);
	CHK(config_digest() == d0, "C: set back: the same digest");

	/* ---- D: digest_differs - by the config set when the peer sends one, else the full one */
	CHK(digest_differs(1, d2, 0, &ours) == 0 && ours == d2, "D: a peer's set digest equal to ours: no difference");
	CHK(digest_differs(1, d2 ^ 1, d0, &ours) == 1 && ours == d2, "D: its set digest differs: different (the full one ignored)");
	CHK(digest_differs(0, 0, d0, &ours) == 0 && ours == d0, "D: an older peer (no set digest): the full digest compared");
	CHK(digest_differs(0, d2, d0 ^ 1, &ours) == 1 && ours == d0, "D: ... and differs");

	/* ---- E: pc_cluster_refused turns the times into ages */
	a = A(7);
	clrefuse_note(&a, 0, 1, 2, now - 3000);
	clrefuse_note(&a, 0, 1, 2, now - 1000);
	n = pc_cluster_refused(rp, 4, 15000);
	CHK(n == 1 && rp[0].since_ms == 3000 && rp[0].last_ms == 1000 && rp[0].frames == 2,
		"E: refused since 3 s, last 1 s ago (ages, not stamps)");

	/* ---- F: shout_mismatch - once per address, both lines, the hints */
	a = A(8);
	shout_mismatch(&a, PC_MODE_SPREAD, 0, 0x1111, 0x2222, 0);
	CHK(n_err == 2 && strstr(logbuf, "REFUSING peer 10.0.0.8 - our full interchange config: mode=spread eager=0 wal=off "
		"replicas=3 placement=hrw-slot16k-v1 collections=users,cache.") &&
		strstr(logbuf, "Mode and eager MATCH") && strstr(logbuf, "(digest 0000000000001111)") &&
		strstr(logbuf, "(digest 0000000000002222)"),
		"F: first refusal of 10.0.0.8: our inputs (live set only), the MATCH hint, both digests");
	logbuf[0] = 0;
	shout_mismatch(&a, PC_MODE_STORE, 1, 0x1111, 0x2222, 0);
	CHK(logbuf[0] == 0 && n_err == 2, "F: the same address again: silent");
	a = A(9);
	shout_mismatch(&a, PC_MODE_STORE, 1, 0x1111, 0x2222, 2);
	CHK(!strstr(logbuf, "MATCH") && strstr(logbuf, "It runs mode=store eager=1") &&
		strstr(logbuf, "it logs a WAL and we run without one"),
		"F: another mode, and it logs a WAL (2) where we do not: said so");
	logbuf[0] = 0;
	a = A(10);
	shout_mismatch(&a, PC_MODE_SPREAD, 0, 1, 2, 1);
	CHK(!strstr(logbuf, "The WAL posture differs"), "F: its WAL posture (1, none) the same as ours: not mentioned");
	/* an IPv6 peer: its address, not the IPv4 bytes it does not have (flowinfo 0 read as an
	 * empty slot's s_addr kept every IPv6 refusal silent) */
	{
		pc_addr v6;

		memset(&v6, 0, sizeof v6);
		v6.in6.sin6_family = AF_INET6;
		v6.in6.sin6_port = htons(6480);
		inet_pton(AF_INET6, "fd00::8", &v6.in6.sin6_addr);
		logbuf[0] = 0;
		i = n_err;
		shout_mismatch(&v6, PC_MODE_SPREAD, 0, 1, 2, 0);
		CHK(n_err > i && strstr(logbuf, "REFUSING peer fd00::8"), "F: an IPv6 peer's first refusal is logged");
		logbuf[0] = 0;
		shout_mismatch(&v6, PC_MODE_SPREAD, 0, 1, 2, 0);
		CHK(logbuf[0] == 0, "F: ... and only once");
		inet_pton(AF_INET6, "fd00::9", &v6.in6.sin6_addr);
		shout_mismatch(&v6, PC_MODE_SPREAD, 0, 1, 2, 0);
		CHK(strstr(logbuf, "REFUSING peer fd00::9") != NULL, "F: another IPv6 peer has its own slot");
	}
	for (i = 0; i < PC_CL_MAXPEER; i++)
		pc_addr_from_v4(&C.cfg_shouted[i], htonl(0x0b000000u | (unsigned)i), 6480);
	logbuf[0] = 0;
	rl_ok = 0;
	a = A(11);
	shout_mismatch(&a, PC_MODE_SPREAD, 0, 1, 2, 0);
	CHK(logbuf[0] == 0, "F: the table full: the shared rate limit decides (here: no)");
	rl_ok = 1;
	shout_mismatch(&a, PC_MODE_SPREAD, 0, 1, 2, 0);
	CHK(logbuf[0] != 0, "F: ... (here: yes)");

	printf("cldigesttest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

/* clpsprobetest.c - the relay plane's glue (clpsprobe.c): ps_probe_tick probes every peer in the
 * table on both planes and says each change once; the relay port's open says why it fell back. */
#include <arpa/inet.h>
#include <errno.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "cluster.h"
#include "clpeers.h"
#include "clps.h"
#include "clrp.h"
#include "psrelay.h"
#include "pcaddr.h"
#include "clstate.h"
#include "clpsprobe.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, both planes' probes (an event per node), the open, the log --------- */
struct cl_state cl_C;
static int ps_ev[300], rp_ev[300], ps_asked[300], rp_asked[300];
static int rx_why, rx_err, rx_n, rx_lanes;
static char logbuf[8192];
static int n_warn, n_notice;
int compat_log_level = L_NOTICE;

int clps_probe_peer(struct peer *p, long long now) { (void)now; ps_asked[p->node]++; return ps_ev[p->node]; }
int clrp_probe_peer(struct peer *p, long long now) { (void)now; rp_asked[p->node]++; return rp_ev[p->node]; }
int clps_rx_open(int port, int threads, int *why, int *err)
{
	(void)port; (void)threads;
	*why = rx_why;
	*err = rx_err;
	return rx_n;
}
int clps_rx_lanes(void) { return rx_lanes; }

void compat_log(int level, const char *tag, const char *fmt, ...)
{
	size_t w = strlen(logbuf);
	va_list ap;

	(void)tag;
	n_warn += level == L_WARN;
	n_notice += level == L_NOTICE;
	if (w + 512 > sizeof logbuf)
		return;
	va_start(ap, fmt);
	vsnprintf(logbuf + w, sizeof logbuf - w, fmt, ap);
	va_end(ap);
}

static void reset(void)
{
	logbuf[0] = 0;
	n_warn = n_notice = 0;
	memset(ps_asked, 0, sizeof ps_asked);
	memset(rp_asked, 0, sizeof rp_asked);
	memset(ps_ev, 0, sizeof ps_ev);
	memset(rp_ev, 0, sizeof rp_ev);
}

static struct peer *add_peer(int node, long long seen)
{
	struct peer *p = &C.pt.peers[C.pt.n_peers++];

	memset(p, 0, sizeof *p);
	pc_addr_from_v4(&p->addr, htonl(0x0a000000u | (unsigned)node), 6480);
	p->node = node;
	p->last_seen_ms = seen;
	p->ps.port = 7000;
	p->rp.port = 7000;
	return p;
}

int main(void)
{
	long long now = 1000000;
	struct peer *p13;
	int n;

	pc_addr_from_v4(&C.self_addr, htonl(0x0a000001u), 6480);
	add_peer(11, now);
	add_peer(12, 0);
	p13 = add_peer(13, now);
	add_peer(0, 0);

	/* ---- A: every slot is probed on both planes, live or not; no event, nothing said */
	reset();
	ps_probe_tick(now);
	CHK(ps_asked[11] == 1 && ps_asked[12] == 1 && ps_asked[13] == 1 && ps_asked[0] == 1 &&
		rp_asked[11] == 1 && rp_asked[12] == 1 && rp_asked[0] == 1,
		"A: all four slots asked on both planes (a silent peer and an empty slot too - the planes decide)");
	CHK(logbuf[0] == 0, "A: no event: nothing said");

	/* ---- B: each event said once, at its level */
	reset();
	ps_ev[11] = CLPS_EV_DIRECT;
	ps_ev[12] = CLPS_EV_STOPPED;
	ps_ev[13] = CLPS_EV_SILENT;
	ps_probe_tick(now);
	CHK(n_notice == 1 && n_warn == 2 && strstr(logbuf, "node 11 now use its relay port 7000") &&
		strstr(logbuf, "node 12 stopped answering on relay port 7000") &&
		strstr(logbuf, "node 13 advertises pub/sub relay port 7000"),
		"B: pub/sub: direct (notice), stopped and silent (warnings), each named");
	reset();
	rp_ev[11] = CLPS_EV_DIRECT;
	rp_ev[12] = CLPS_EV_STOPPED;
	rp_ev[13] = CLPS_EV_SILENT;
	ps_probe_tick(now);
	CHK(n_notice == 1 && n_warn == 1 && strstr(logbuf, "replication to node 11 now uses") &&
		strstr(logbuf, "node 12 stopped answering replication probes") && !strstr(logbuf, "node 13"),
		"B: replication: direct, stopped; silent says nothing while relays are not direct either");
	reset();
	rp_ev[13] = CLPS_EV_SILENT;
	p13->ps.ok_ms = now - 1;
	ps_probe_tick(now);
	CHK(n_notice == 1 && strstr(logbuf, "node 13 takes relays on port 7000 but not replication"),
		"B: replication silent where relays are direct: said (an older build)");

	/* ---- C: the relay port's open */
	reset();
	rx_why = CLPS_RX_TAKEN;
	rx_n = 0;
	CHK(pc_cluster_pubsub_rx_open(7000, 2) == 0 && n_warn == 1 && strstr(logbuf, "10.0.0.1:7000 is taken"),
		"C: taken: a warning naming the port, 0 threads");
	reset();
	rx_why = CLPS_RX_BIND;
	rx_err = EACCES;
	CHK(pc_cluster_pubsub_rx_open(7000, 2) == 0 && n_warn == 1 && strstr(logbuf, "cannot bind") &&
		strstr(logbuf, strerror(EACCES)), "C: bind failed: a warning with the errno's text");
	reset();
	rx_why = CLPS_RX_SOCKET;
	CHK(pc_cluster_pubsub_rx_open(7000, 2) == 0 && logbuf[0] == 0, "C: socket failed: never said");
	reset();
	rx_why = CLPS_RX_OPEN;
	rx_n = 1;
	n = pc_cluster_pubsub_rx_open(7000, 1);
	CHK(n == 1 && n_notice == 1 && strstr(logbuf, "1 receive thread(s)\n"), "C: open, 1 thread: no spread said");
	reset();
	rx_n = 4;
	rx_lanes = 1;
	pc_cluster_pubsub_rx_open(7000, 4);
	CHK(strstr(logbuf, "4 receive thread(s), one per sending lane") != NULL, "C: 4 threads, lanes: one per lane");
	reset();
	rx_lanes = 0;
	pc_cluster_pubsub_rx_open(7000, 4);
	CHK(strstr(logbuf, "spread by the kernel's hash") != NULL, "C: 4 threads, no lane filter: the kernel's hash");

	printf("clpsprobetest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

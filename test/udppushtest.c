/* udppushtest.c - pub/sub pushes over UDP (udppush.c) over loopback sockets with a fake clock: the
 * stream's start (key, cookie, a sealed probe to the TCP peer's address), the cookie's confirm and
 * the acks, a message's sealed layout and the oversized fallback, the sweep's probes, expiry and
 * prune (with its pubsub_udp_pruned notice), the stop, and the counters.  The datagrams are opened
 * here with the key the stream gave. */
#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sodium.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>
#include "ptree.h"
#include "proto.h"
#include "protoint.h"
#include "pubsub.h"
#include "psudp.h"
#include "udppush.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the fake clock and the stubs -------------------------------------- */
static long long now_ms = 1000000;
int clock_gettime(clockid_t clk, struct timespec *ts)
{
	(void)clk;
	ts->tv_sec = now_ms / 1000;
	ts->tv_nsec = (now_ms % 1000) * 1000000;
	return 0;
}

static int notified, closed_ps;
static unsigned char note_buf[256];
static size_t note_len;
int pc_conn_notify(struct pc_conn *c, const char *payload, size_t n)
{
	(void)c;
	notified++;
	note_len = n < sizeof note_buf ? n : sizeof note_buf;
	memcpy(note_buf, payload, note_len);
	return 0;
}
void pc_pubsub_conn_closed(void *conn) { (void)conn; closed_ps++; }

/* ---- the harness ------------------------------------------------------- */
static int lsn, rx;
static unsigned short lport, rxport;

static int tcp_pair(int *srv)
{
	struct sockaddr_in a;
	socklen_t al = sizeof a;
	int cl = socket(AF_INET, SOCK_STREAM, 0);

	memset(&a, 0, sizeof a);
	a.sin_family = AF_INET;
	a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	a.sin_port = htons(lport);
	if (cl < 0 || connect(cl, (struct sockaddr *)&a, sizeof a) != 0)
		return -1;
	*srv = accept(lsn, (struct sockaddr *)&a, &al);
	return *srv < 0 ? -1 : cl;
}

/* the next datagram at the client's port: header fields and the opened body */
static int dg_read(const unsigned char *key, unsigned *type, uint64_t *stream, uint64_t *seq,
		unsigned char *pt, unsigned long long *ptl)
{
	unsigned char dg[PFP_MAX + 64], nonce[12];
	struct pollfd p = { rx, POLLIN, 0 };
	ssize_t n;

	if (poll(&p, 1, 200) != 1)
		return -1;
	n = recv(rx, dg, sizeof dg, 0);
	if (n < PFP_HDR + PFP_TAG || dg[0] != PFP_MAGIC || dg[1] != PFP_VERSION)
		return -1;
	*type = dg[2];
	*stream = pfp_get64(dg + 3);
	*seq = pfp_get64(dg + 11);
	pfp_nonce(nonce, *seq);
	return crypto_aead_chacha20poly1305_ietf_decrypt(pt, ptl, NULL, dg + PFP_HDR,
		(unsigned long long)n - PFP_HDR, dg, PFP_HDR, nonce, key);
}

static void dg_drain(void)
{
	unsigned char b[2048];

	while (recv(rx, b, sizeof b, MSG_DONTWAIT) > 0)
		;
}

int main(void)
{
	struct sockaddr_in a;
	socklen_t al = sizeof a;
	static struct pc_conn c, c2, r;
	struct pc_conn *list;
	struct pc_udp_figures f;
	const char *err = NULL;
	char key_hex[2 * PFP_KEY + 1], ck_hex[2 * PFP_COOKIE + 1];
	unsigned char key[PFP_KEY], pt[PFP_MAX];
	unsigned long long ptl = 0;
	uint64_t stream = 0, stream2 = 0, seq = 0, dseq = 0, dstream = 0;
	unsigned type = 0;
	int cl1, cl2, udp_tx;

	if (sodium_init() < 0)
		return 1;
	/* a TCP listener and a UDP receiver on loopback, both on a kernel-chosen port */
	lsn = socket(AF_INET, SOCK_STREAM, 0);
	rx = socket(AF_INET, SOCK_DGRAM, 0);
	udp_tx = socket(AF_INET, SOCK_DGRAM, 0);
	memset(&a, 0, sizeof a);
	a.sin_family = AF_INET;
	a.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
	if (bind(lsn, (struct sockaddr *)&a, sizeof a) || listen(lsn, 4) ||
	    getsockname(lsn, (struct sockaddr *)&a, &al) ||
	    (lport = ntohs(a.sin_port), a.sin_port = 0, bind(rx, (struct sockaddr *)&a, sizeof a)) ||
	    (al = sizeof a, getsockname(rx, (struct sockaddr *)&a, &al)) ||
	    (cl1 = tcp_pair(&c.fd)) < 0 || (cl2 = tcp_pair(&c2.fd)) < 0) {
		printf("  FAIL loopback sockets\nudppushtest: FAILED\n");
		return 1;
	}
	rxport = ntohs(a.sin_port);
	c.dialect = c2.dialect = PC_D_BIN;

	/* A: what is refused before a stream starts */
	r.resp_only = 1;
	CHK(pc_conn_udp_on(&r, rxport, &stream, key_hex, &err) == -1 && strstr(err, "native"),
		"A: a RESP connection - refused");
	CHK(pc_conn_udp_on(&c, 0, &stream, key_hex, &err) == 1, "A: port 0 with no stream - 1, nothing");
	CHK(pc_conn_udp_on(&c, 70000, &stream, key_hex, &err) == -1 && strstr(err, "1..65535"),
		"A: port 70000 - refused");
	CHK(pc_conn_udp_on(&c, rxport, &stream, key_hex, &err) == -1 && strstr(err, "no UDP pushes"),
		"A: the door has no UDP socket - refused");
	pc_udp_door_add(htonl(INADDR_ANY), lport, udp_tx);

	/* B: started - a key, and a probe sealed with it carrying the cookie */
	CHK(pc_conn_udp_on(&c, rxport, &stream, key_hex, &err) == 0 && stream && c.udp &&
		strlen(key_hex) == 2 * PFP_KEY && pc_conn_udp_open() == 1,
		"B: started - stream %016llx, a 64-hex key", (unsigned long long)stream);
	sodium_hex2bin(key, sizeof key, key_hex, strlen(key_hex), NULL, NULL, NULL);
	CHK(dg_read(key, &type, &dstream, &dseq, pt, &ptl) == 0 && type == PFP_PROBE &&
		dstream == stream && dseq == 1 && ptl == PFP_COOKIE && !memcmp(pt, c.udp->cookie, PFP_COOKIE),
		"B: the probe - to the peer's address, seq 1, opened with the key: the cookie");
	pc_conn_udp_figures(&f);
	CHK(f.streams == 1 && f.probes == 1, "B: figures - 1 stream, 1 probe");

	/* C: the cookie confirms; acks after it */
	CHK(pc_conn_udp_ack(&c, 1, &err) == -1 && strstr(err, "no confirmed"), "C: an ack before the confirm - refused");
	CHK(pc_conn_udp_confirm(&c, "00", 2, &seq, &err) == -1 && strstr(err, "cookie"), "C: a wrong cookie - refused");
	sodium_bin2hex(ck_hex, sizeof ck_hex, pt, PFP_COOKIE);
	CHK(pc_conn_udp_confirm(&c, ck_hex, strlen(ck_hex), &seq, &err) == 0 && seq == 1 &&
		c.udp->st.active, "C: the cookie - confirmed, messages after seq 1");
	CHK(pc_conn_udp_confirm(&c, ck_hex, strlen(ck_hex), &seq, &err) == 0 && seq == 1,
		"C: confirmed again - the same seq");
	pc_conn_udp_figures(&f);
	CHK(f.confirmed == 1, "C: counted once");

	/* D: a message - sealed, its body [is pmessage][pat len16][pat][chan len16][chan][len32][data] */
	CHK(udp_push(c.udp, "p*", 2, "ch", 2, "data", 4) == 0 &&
		dg_read(key, &type, &dstream, &dseq, pt, &ptl) == 0 && type == PFP_MESSAGE && dseq == 2 &&
		ptl == 1 + 2 + 2 + 2 + 2 + 4 + 4 && pt[0] == 1 && pfp_get16(pt + 1) == 2 &&
		!memcmp(pt + 3, "p*", 2) && pfp_get16(pt + 5) == 2 && !memcmp(pt + 7, "ch", 2) &&
		pfp_get32(pt + 9) == 4 && !memcmp(pt + 13, "data", 4),
		"D: a pmessage - seq 2, the body laid out as the client reads it");
	CHK(udp_push(c.udp, NULL, 9, "ch", 2, "", 0) == 0 &&
		dg_read(key, &type, &dstream, &dseq, pt, &ptl) == 0 && pt[0] == 0 && pfp_get16(pt + 1) == 0 &&
		ptl == 1 + 2 + 2 + 2 + 4, "D: a message - no pattern, whatever its length said");
	{
		static char big[PFP_MAX];

		CHK(udp_push(c.udp, NULL, 0, "ch", 2, big, sizeof big) == 1, "D: past a datagram - 1, use TCP");
	}
	pc_conn_udp_figures(&f);
	CHK(f.pushed == 2 && f.oversized == 1, "D: figures - 2 pushed, 1 oversized");

	/* E: acks - up to what was sent */
	CHK(pc_conn_udp_ack(&c, 4, &err) == -1 && strstr(err, "beyond"), "E: seq 4 of 3 sent - refused");
	CHK(pc_conn_udp_ack(&c, 3, &err) == 0 && c.udp->st.acked == 3 && !c.udp->st.pending_ms,
		"E: seq 3 - all acknowledged, nothing pending");

	/* F: the sweep - probes an unconfirmed stream, expires it, prunes a silent one */
	CHK(pc_conn_udp_on(&c2, rxport, &stream2, key_hex, &err) == 0 && pc_conn_udp_open() == 2,
		"F: a second stream");
	dg_drain();
	c.next = &c2;
	list = &c;
	c.ps_used = 1;
	now_ms += 1000;
	CHK(pc_conn_sweep_udp(&list) == 2 && c2.udp->st.probes == 2, "F: a second later - probed again");
	now_ms += 100;
	CHK(pc_conn_sweep_udp(&list) == 2 && c2.udp->st.probes == 2, "F: within 250 ms - not swept");
	now_ms += 1000;
	pc_conn_sweep_udp(&list);
	CHK(c2.udp->st.probes == 3, "F: the third probe");
	now_ms += 1000;
	pc_conn_sweep_udp(&list);
	CHK(c2.udp && c2.udp->st.probes == 3, "F: three probes - no more, waiting for its expiry");
	now_ms = c2.udp->st.started_ms + PSU_EXPIRE_MS;
	pc_conn_sweep_udp(&list);
	pc_conn_udp_figures(&f);
	CHK(!c2.udp && f.expired == 1 && pc_conn_udp_open() == 1 && notified == 0,
		"F: 10 s unconfirmed - dropped without a word");
	now_ms = c.udp->st.ack_ms + PFP_PRUNE_MS;
	pc_conn_sweep_udp(&list);
	pc_conn_udp_figures(&f);
	CHK(!c.udp && f.pruned_no_ack == 1 && closed_ps == 1 && notified == 1 && pc_conn_udp_open() == 0,
		"F: 15 s with no ack - pruned, its subscriptions dropped, told");
	{
		struct pc_tv tv;
		char m[32], sid[17], why[16];
		int pm;

		memset(&tv, 0, sizeof tv);
		snprintf(sid, sizeof sid, "%016llx", (unsigned long long)stream);
		CHK(pc_tv_parse(&tv, note_buf, note_len) == 0 &&
			pc_tv_get_str(&tv, 0, "method", m, sizeof m - 1) == 17 &&
			!memcmp(m, "pubsub_udp_pruned", 17) && (pm = pc_tv_get(&tv, 0, "params")) >= 0 &&
			pc_tv_get_str(&tv, pm, "stream", m, sizeof m - 1) == 16 && !memcmp(m, sid, 16) &&
			pc_tv_get_str(&tv, pm, "reason", why, sizeof why - 1) == 6 && !memcmp(why, "no ack", 6),
			"F: the notice - {method: pubsub_udp_pruned, params: {stream: %s, reason: no ack}}", sid);
		pc_tv_free(&tv);
	}
	CHK(pc_conn_sweep_udp(&list) == 0, "F: none open - the sweep does nothing");

	/* G: a stalled stream (acks stuck while sending) - pruned as no progress; port 0 stops one */
	dg_drain();
	pc_conn_udp_on(&c, rxport, &stream, key_hex, &err);
	sodium_hex2bin(key, sizeof key, key_hex, strlen(key_hex), NULL, NULL, NULL);
	dg_read(key, &type, &dstream, &dseq, pt, &ptl);
	sodium_bin2hex(ck_hex, sizeof ck_hex, pt, PFP_COOKIE);
	pc_conn_udp_confirm(&c, ck_hex, strlen(ck_hex), &seq, &err);
	udp_push(c.udp, NULL, 0, "ch", 2, "x", 1);
	now_ms += PFP_PRUNE_MS - 1000;
	pc_conn_udp_ack(&c, seq, &err);
	now_ms += 1000;
	pc_conn_sweep_udp(&list);
	pc_conn_udp_figures(&f);
	CHK(!c.udp && f.pruned_no_progress == 1, "G: 15 s with the ack stuck below what was sent - no progress");
	pc_conn_udp_on(&c2, rxport, &stream2, key_hex, &err);
	CHK(pc_conn_udp_on(&c2, 0, &stream2, key_hex, &err) == 1 && !c2.udp && pc_conn_udp_open() == 0,
		"G: port 0 - the stream stopped");
	pc_conn_udp_figures(&f);
	CHK(f.streams == 0, "G: no streams left");

	close(cl1);
	close(cl2);
	close(c.fd);
	close(c2.fd);
	close(lsn);
	close(rx);
	close(udp_tx);
	printf("%s\n", fails ? "udppushtest: FAILED" : "udppushtest: passed");
	return fails != 0;
}

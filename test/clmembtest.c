/* clmembtest.c - the keepalive and handshake codecs against reference encoders copied verbatim from
 * the old cluster.c senders (host-endian memcpy and all): the golden layout a mixed fleet shares. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <arpa/inet.h>
#include "../src/clmemb.h"
#include "../src/clcodec.h"
#define p16 pc_p16
#define p32 pc_p32
#define g16 pc_g16
#define g32 pc_g32

static int bad, checks;
#define CHK(c, w) do { checks++; if (!(c)) { printf("  FAIL %s\n", w); bad++; } } while (0)

/* ---------- reference encoders, verbatim from cluster.c ---------- */
static void ref_malive(unsigned char *msg, unsigned char type, int node,
	int members, uint64_t d, uint32_t freeb, uint32_t total, uint32_t live,
	int mode, int eager, uint64_t cd, uint32_t term, int epoch, int committed)
{
	msg[0] = type;
	p16(msg + 1, (uint16_t)node);
	p16(msg + 3, (uint16_t)members);
	memcpy(msg + 5, &d, 8);
	p32(msg + 13, freeb);
	p32(msg + 17, total);
	p32(msg + 21, live);
	msg[25] = (unsigned char)mode;
	msg[26] = (unsigned char)eager;
	memcpy(msg + 27, &cd, 8);
	p32(msg + 35, term);
	msg[39] = (unsigned char)epoch;
	msg[40] = (unsigned char)committed;
}

static void ref_alive(unsigned char *msg, unsigned char type, int node,
	uint32_t freeb, uint32_t total, uint32_t live, int mode, int eager,
	uint64_t d, int cliport, const unsigned char *ident, uint32_t incarn,
	uint32_t entries, unsigned long long lc, int nstate, int tier,
	int respport, int startkind, int httpport, uint32_t uptime,
	uint32_t clo, uint32_t clr, uint32_t clb, uint32_t cln,
	int psport, uint64_t psint, int ncols, int ntot, const uint64_t *cols,
	int nreason, int epoch, int features, int solewit)
{
	int i;
	msg[0] = type;
	p16(msg + 1, (uint16_t)node);
	p32(msg + 3, freeb);
	p32(msg + 7, total);
	p32(msg + 11, live);
	msg[15] = (unsigned char)mode;
	msg[16] = (unsigned char)eager;
	memcpy(msg + 17, &d, 8);
	p16(msg + 25, (uint16_t)cliport);
	memcpy(msg + 27, ident, 16);
	p32(msg + 43, incarn);
	p32(msg + 47, entries);
	memcpy(msg + 51, &lc, 8);
	msg[59] = (unsigned char)nstate;
	msg[60] = (unsigned char)tier;
	p16(msg + 61, (uint16_t)respport);
	msg[63] = (unsigned char)startkind;
	p16(msg + 64, (uint16_t)httpport);
	p32(msg + 66, uptime);
	p32(msg + 70, clo);
	p32(msg + 74, clr);
	p32(msg + 78, clb);
	p32(msg + 82, cln);
	msg[86] = (unsigned char)ncols;
	msg[87] = (unsigned char)ntot;
	for (i = 0; i < ncols * 7; i++)
		memcpy(msg + 88 + 8 * i, &cols[i], 8);
	p16(msg + 88 + 56 * ncols, (uint16_t)psport);
	memcpy(msg + 90 + 56 * ncols, &psint, 8);
	msg[98 + 56 * ncols] = (unsigned char)nreason;
	msg[99 + 56 * ncols] = (unsigned char)epoch;
	msg[100 + 56 * ncols] = (unsigned char)features;
	p16(msg + 101 + 56 * ncols, (uint16_t)solewit);
}


/* ---- reference encoders for the handshake, verbatim from cluster.c's send_join_req,
 * send_assign, send_join_rej, send_join_wait and send_goodbye ---- */
static void ref_joinreq(unsigned char *msg, unsigned char type, uint64_t tok,
	int mode, int eager, uint64_t d, const unsigned char *ident,
	int proposed, uint32_t incarn, int wal, int epoch)
{
	msg[0] = type;
	memcpy(msg + 1, &tok, 8);
	msg[9] = (unsigned char)mode;
	msg[10] = (unsigned char)eager;
	memcpy(msg + 11, &d, 8);
	memcpy(msg + 19, ident, 16);
	p16(msg + 35, (uint16_t)proposed);
	p32(msg + 37, incarn);
	msg[41] = (unsigned char)wal;
	msg[42] = (unsigned char)epoch;
}

static void ref_assign_hdr(unsigned char *msg, unsigned char type, uint64_t tok,
	int your_id, int master_id, int cnt)
{
	msg[0] = type;
	memcpy(msg + 1, &tok, 8);
	p16(msg + 9, (uint16_t)your_id);
	p16(msg + 11, (uint16_t)master_id);
	p16(msg + 13, (uint16_t)cnt);
}

static void ref_assign_rec(unsigned char *msg, int node, uint32_t araw,
	uint16_t praw, uint32_t f, uint32_t t, uint32_t l)
{
	p16(msg, (uint16_t)node);
	memcpy(msg + 2, &araw, 4);
	memcpy(msg + 6, &praw, 2);
	p32(msg + 8, f);
	p32(msg + 12, t);
	p32(msg + 16, l);
}

int main(void)
{
	static const uint64_t D[] = { 0, 1, 0x00000000ffffffffULL,
		0x0123456789abcdefULL, 0x8000000000000000ULL, ~0ULL };
	unsigned char ident[16], a[CLMEMB_ALIVE_MAX + 8], b[CLMEMB_ALIVE_MAX + 8];
	uint64_t COLS[16 * 7];
	{
		int ci;
		for (ci = 0; ci < 16 * 7; ci++)
			COLS[ci] = 0x0100000000000000ULL * (uint64_t)(ci / 7 + 1) + (uint64_t)ci * 7919u;
	}
	struct clmemb_alive A;
	struct clmemb_malive M;
	size_t i, n;
	int k;

	for (k = 0; k < 16; k++) ident[k] = (unsigned char)(k * 37 + 5);
	printf("=== clmembtest ===\n");

	/* ---- encoders byte-identical; D holds 2^63 and ~0, where host-endian and LE packs differ */
	for (i = 0; i < sizeof D / sizeof D[0]; i++) {
		memset(a, 0xAA, sizeof a); memset(b, 0xAA, sizeof b);
		ref_malive(a, 9, 4097, 3, D[i], 1234, 5678, 91011, 2, 1,
			D[(i + 1) % 6], 0xdeadbeef, (i % 3) + 1, 2 + (int)(i % 2));
		{
			struct clmemb_malive in = { 0 };
			in.node = 4097; in.members = 3; in.member_digest = D[i];
			in.free_mb = 1234; in.total_mb = 5678; in.live_kb = 91011;
			in.mode = 2; in.eager = 1; in.cfg_digest = D[(i + 1) % 6];
			in.term = 0xdeadbeef;
			in.epoch = (i % 3) + 1;
			in.committed = 2 + (int)(i % 2);
			CHK(clmemb_malive_write(b, sizeof b, 9, &in) == CLMEMB_MALIVE_LEN,
				"malive length");
		}
		CHK(memcmp(a, b, CLMEMB_MALIVE_LEN) == 0, "MASTER_ALIVE bytes");

		memset(a, 0xAA, sizeof a); memset(b, 0xAA, sizeof b);
		ref_alive(a, 8, 65535, 11, 22, 33, 3, 1, D[i], 6379, ident,
			0x11223344, 999, D[(i + 2) % 6], 2, 1, 6380, 3, 8080,
			123456, 77, 10, 20, 17, 17600, D[(i + 3) % 6], CLMEMB_COLS_BEAT, 19, COLS, (i % 5) + 1,
			(i % 3) + 1, i % 4, 0x1234 + (int)i);
		{
			struct clmemb_alive in = { 0 };
			in.node = 65535; in.free_mb = 11; in.total_mb = 22;
			in.live_kb = 33; in.mode = 3; in.eager = 1;
			in.cfg_digest = D[i]; in.client_port = 6379;
			in.ident = ident; in.incarn = 0x11223344; in.entries = 999;
			in.lamport = D[(i + 2) % 6]; in.nstate = 2; in.mem_tier = 1;
			in.resp_port = 6380; in.start_kind = 3; in.http_port = 8080;
			in.uptime_s = 123456;
			in.cl_open = 77; in.cl_resp = 10; in.cl_bin = 20;
			in.cl_nresp = 17;
			in.ps_port = 17600; in.ps_interest = D[(i + 3) % 6];
			in.nreason = (i % 5) + 1;
			in.epoch = (i % 3) + 1;
			in.features = i % 4;
			in.sole_witness = 0x1234 + (int)i;
			in.ncols = CLMEMB_COLS_BEAT; in.ncols_total = 19;
			for (k = 0; k < CLMEMB_COLS_BEAT; k++) {
				in.cols[k].hash = COLS[k * 7]; in.cols[k].entries = COLS[k * 7 + 1];
				in.cols[k].hits = COLS[k * 7 + 2]; in.cols[k].misses = COLS[k * 7 + 3];
				in.cols[k].stores = COLS[k * 7 + 4]; in.cols[k].removes = COLS[k * 7 + 5];
				in.cols[k].expired = COLS[k * 7 + 6];
			}
			CHK(clmemb_alive_write(b, sizeof b, 8, &in) == CLMEMB_ALIVE_LEN,
				"alive length");
		}
		CHK(memcmp(a, b, CLMEMB_ALIVE_LEN) == 0, "ALIVE bytes");
		/* the watchdog's two-byte patch is exactly what a fresh encode with that state
		 * and reason would produce - at the full length and with no collections at all */
		{
			struct clmemb_alive in, out;
			unsigned char p1[CLMEMB_ALIVE_LEN], p2[CLMEMB_ALIVE_LEN];
			size_t n1, n2;
			int nc;

			for (nc = 0; nc <= 16; nc += 16) {
				memset(&in, 0, sizeof in);
				in.node = 300 + i; in.nstate = 2; in.nreason = 0;
				in.ident = ident; in.lamport = D[i]; in.ncols = nc;
				in.ncols_total = nc; in.uptime_s = 7 + (unsigned)i;
				n1 = clmemb_alive_write(p1, sizeof p1, 8, &in);
				in.nstate = 5; in.nreason = 7;
				n2 = clmemb_alive_write(p2, sizeof p2, 8, &in);
				CHK(n1 == n2 && n1 > 0 &&
					clmemb_alive_patch_state(p1, n1, 5, 7) == 0 &&
					memcmp(p1, p2, n1) == 0,
					"patched ALIVE == a fresh encode");
				memset(&out, 0, sizeof out);
				CHK(clmemb_alive_parse(p1, n1, &out) &&
					out.nstate == 5 && out.nreason == 7,
					"patched ALIVE parses with the new state");
			}
			CHK(clmemb_alive_patch_state(p1, 60, 5, 7) == -1,
				"a frame too short to hold both is refused");
		}
	}

	/* ---- parsers must agree at EVERY length ---- */
	ref_alive(a, 8, 65535, 11, 22, 33, 3, 1, 0x0123456789abcdefULL, 6379,
		ident, 0x11223344, 999, 0xfedcba9876543210ULL, 2, 1, 6380, 3,
		8080, 123456, 77, 10, 20, 17, 17600, 0xa5a5a5a55a5a5a5aULL, CLMEMB_COLS_BEAT, 19, COLS, 1, 2, 1, 0x2a07);
	for (n = 0; n <= CLMEMB_ALIVE_LEN; n++) {
		int ok = clmemb_alive_parse(a, n, &A);
		uint64_t rd; unsigned long long rlc;
		char w[64];

		snprintf(w, sizeof w, "ALIVE n=%zu", n);
		if (n < 7) { CHK(!ok, w); continue; }
		CHK(ok, w);
		CHK(A.node == g16(a + 1) && A.free_mb == g32(a + 3), w);
		CHK(!!(A.have & CLMEMB_A_MEM) == (n >= 15), w);
		if (n >= 15) CHK(A.total_mb == g32(a + 7) &&
			A.live_kb == g32(a + 11), w);
		CHK(!!(A.have & CLMEMB_A_CFG) == (n >= 25), w);
		if (n >= 25) { memcpy(&rd, a + 17, 8);
			CHK(A.mode == a[15] && A.eager == a[16] &&
				A.cfg_digest == rd, w); }
		CHK(!!(A.have & CLMEMB_A_CLIPORT) == (n >= 27), w);
		if (n >= 27) CHK(A.client_port == g16(a + 25), w);
		CHK(!!(A.have & CLMEMB_A_IDENT) == (n >= 47), w);
		if (n >= 47) CHK(A.ident == a + 27 &&
			memcmp(A.ident, ident, 16) == 0 &&
			A.incarn == g32(a + 43), w);
		CHK(!!(A.have & CLMEMB_A_ENTRIES) == (n >= 51), w);
		if (n >= 51) CHK(A.entries == g32(a + 47), w);
		CHK(!!(A.have & CLMEMB_A_LAMPORT) == (n >= 59), w);
		if (n >= 59) { memcpy(&rlc, a + 51, 8);
			CHK(A.lamport == rlc, w); }
		CHK(!!(A.have & CLMEMB_A_STATE) == (n >= 60), w);
		if (n >= 60) CHK(A.nstate == a[59], w);
		CHK(!!(A.have & CLMEMB_A_TIER) == (n >= 61), w);
		if (n >= 61) CHK(A.mem_tier == a[60], w);
		CHK(!!(A.have & CLMEMB_A_RESPPORT) == (n >= 63), w);
		if (n >= 63) CHK(A.resp_port == g16(a + 61), w);
		CHK(!!(A.have & CLMEMB_A_STARTKIND) == (n >= 64), w);
		if (n >= 64) CHK(A.start_kind == a[63], w);
		CHK(!!(A.have & CLMEMB_A_HTTP) == (n >= 70), w);
		if (n >= 70) CHK(A.http_port == g16(a + 64) &&
			A.uptime_s == g32(a + 66), w);
		CHK(!!(A.have & CLMEMB_A_CLIENTS) == (n >= 86), w);
		if (n >= 86) CHK(A.cl_open == g32(a + 70) &&
			A.cl_resp == g32(a + 74) && A.cl_bin == g32(a + 78) &&
			A.cl_nresp == g32(a + 82), w);
		CHK(!!(A.have & CLMEMB_A_COLS) == (n >= 88 + 56 * CLMEMB_COLS_BEAT), w);
		/* the tail is [relay fields][nreason][epoch][features][sole witness (2)], so
		 * the relay fields are complete FIVE bytes before the full frame */
		CHK(!!(A.have & CLMEMB_A_PSRELAY) == (n >= CLMEMB_ALIVE_LEN - 5), w);
		/* each appended field appears where it always did, before the field after it */
		CHK(!!(A.have & CLMEMB_A_REASON) == (n >= CLMEMB_ALIVE_LEN - 4), w);
		CHK((n >= CLMEMB_ALIVE_LEN - 4) ? A.nreason == 1 : A.nreason == 0, w);
		CHK(!!(A.have & CLMEMB_A_EPOCH) == (n >= CLMEMB_ALIVE_LEN - 3), w);
		CHK((n >= CLMEMB_ALIVE_LEN - 3) ? A.epoch == 2 : A.epoch == 0, w);
		CHK(!!(A.have & CLMEMB_A_FEATURES) == (n >= CLMEMB_ALIVE_LEN - 2), w);
		CHK((n >= CLMEMB_ALIVE_LEN - 2) ? A.features == 1 : A.features == 0, w);
		CHK(!!(A.have & CLMEMB_A_SOLEWIT) == (n >= CLMEMB_ALIVE_LEN), w);
		CHK((n >= CLMEMB_ALIVE_LEN) ? A.sole_witness == g16(a + CLMEMB_ALIVE_LEN - 2)
			: A.sole_witness == 0, w);
		if (n >= CLMEMB_ALIVE_LEN - 5) { uint64_t pi; memcpy(&pi, a + 90 + 56 * CLMEMB_COLS_BEAT, 8);
			CHK(A.ps_port == g16(a + 88 + 56 * CLMEMB_COLS_BEAT) && A.ps_interest == pi, w); }
		if (n >= 88 + 56 * CLMEMB_COLS_BEAT) {
			uint64_t v;
			memcpy(&v, a + 88 + 8 * (5 * 7 + 3), 8);
			CHK(A.ncols == CLMEMB_COLS_BEAT && A.ncols_total == 19 &&
				A.cols[0].hash == COLS[0] && A.cols[5].misses == v &&
				A.cols[CLMEMB_COLS_BEAT - 1].expired == COLS[(CLMEMB_COLS_BEAT - 1) * 7 + 6], w);
		}
	}
	/* ---- a shorter collection block is complete at ITS length ---- */
	{
		struct clmemb_alive in = { 0 };
		size_t len;
		in.node = 7; in.ident = ident; in.ncols = 2; in.ncols_total = 2;
		in.ps_port = 17600;
		in.cols[0].hash = 0x1111; in.cols[0].hits = 5;
		in.cols[1].hash = 0x2222; in.cols[1].expired = 9;
		in.nreason = 1;                       /* PC_NRE_WAL_DROP */
		len = clmemb_alive_write(b, sizeof b, 8, &in);
		CHK(len == 88 + 56 * 2 + 15, "ALIVE with 2 collections is 215 bytes");
		CHK(clmemb_alive_parse(b, len, &A) && (A.have & CLMEMB_A_COLS) &&
			A.ncols == 2 && A.cols[1].hash == 0x2222 && A.cols[1].expired == 9 &&
			A.cols[0].hits == 5 && (A.have & CLMEMB_A_PSRELAY) && A.ps_port == 17600,
			"and parses whole at that length, relay port included");
		/* the tail is [nreason][epoch][features], each the first to go missing as the frame
		 * shortens: a frame without one reads as "not sent", never as a value invented here */
		CHK((A.have & CLMEMB_A_REASON) && A.nreason == 1 &&
			(A.have & CLMEMB_A_EPOCH) && (A.have & CLMEMB_A_FEATURES),
			"the state reason, the wire epoch and the features ride at the tail and parse");
		CHK(clmemb_alive_parse(b, len - 1, &A) && (A.have & CLMEMB_A_FEATURES) &&
			!(A.have & CLMEMB_A_SOLEWIT) && A.sole_witness == 0,
			"one byte short: half a sole witness is not read as one");
		CHK(clmemb_alive_parse(b, len - 2, &A) && (A.have & CLMEMB_A_FEATURES) &&
			!(A.have & CLMEMB_A_SOLEWIT) && A.sole_witness == 0,
			"two bytes short: no SOLE WITNESS is invented - a 0.5.7 peer reads as not saying (0.5.7.1)");
		CHK(clmemb_alive_parse(b, len - 3, &A) && (A.have & CLMEMB_A_EPOCH) &&
			!(A.have & CLMEMB_A_FEATURES) && A.features == 0,
			"three short: no FEATURES are invented - a 0.4.3 peer reads as features 0 (the S314 gate)");
		CHK(clmemb_alive_parse(b, len - 4, &A) && (A.have & CLMEMB_A_REASON) &&
			!(A.have & CLMEMB_A_EPOCH) && A.epoch == 0,
			"four short: no EPOCH is invented - a pre-S221 peer reads as epoch 0");
		CHK(clmemb_alive_parse(b, len - 5, &A) && (A.have & CLMEMB_A_PSRELAY) &&
			!(A.have & CLMEMB_A_REASON) && A.nreason == 0,
			"five short: no reason is invented, the relay fields intact");
		CHK(clmemb_alive_parse(b, len - 6, &A) && (A.have & CLMEMB_A_COLS) &&
			!(A.have & CLMEMB_A_PSRELAY) && !(A.have & CLMEMB_A_REASON),
			"six short: the relay fields are absent, the block intact");
		CHK(clmemb_alive_parse(b, len - 16, &A) && !(A.have & CLMEMB_A_COLS) &&
			!(A.have & CLMEMB_A_PSRELAY),
			"sixteen short: the block is absent, not partial, and nothing after it is read");
		/* a frame of the block and nothing after leaves the relay port absent rather
		 * than reading the block's bytes as one */
		CHK(clmemb_alive_parse(b, len - 14, &A) && (A.have & CLMEMB_A_COLS) &&
			!(A.have & CLMEMB_A_PSRELAY) && A.ps_port == 0,
			"a frame from before the relay fields: no relay port is invented");
	}
	/* ---- the settings group: after the sole witness, only with one, all or nothing ---- */
	{
		struct clmemb_alive in = { 0 };
		unsigned char p1[CLMEMB_ALIVE_MAX], p2[CLMEMB_ALIVE_MAX];
		size_t len, l0, n1;
		int j;

		in.node = 9; in.ident = ident; in.ncols = 2; in.ncols_total = 2;
		in.nreason = 3; in.epoch = 2; in.features = 1;
		in.sole_witness = 0x0102;
		l0 = clmemb_alive_write(b, sizeof b, 8, &in);
		in.ncfg = 3;
		for (j = 0; j < 3; j++) {
			in.cfg_name[j] = 0x11110000u + (uint32_t)j;
			in.cfg_val[j] = 0xabc00000u + 7u * (uint32_t)j;
		}
		len = clmemb_alive_write(b, sizeof b, 8, &in);
		CHK(len == l0 + 1 + 8 * 3,
			"AR11: the settings group is 1 + 8 a setting, after the sole witness");
		CHK(b[l0] == 3 && g32(b + l0 + 1) == 0x11110000u &&
			g32(b + l0 + 5) == 0xabc00000u,
			"AR11: [n] then [name][value] for each");
		CHK(clmemb_alive_parse(b, len, &A) && (A.have & CLMEMB_A_CFGSIG) &&
			A.ncfg == 3 && A.cfg_name[2] == 0x11110002u &&
			A.cfg_val[2] == 0xabc0000eu && A.sole_witness == 0x0102 &&
			A.nreason == 3,
			"AR11: it parses whole, every field before it intact");
		CHK(clmemb_alive_parse(b, len - 1, &A) && !(A.have & CLMEMB_A_CFGSIG) &&
			A.ncfg == 0 && (A.have & CLMEMB_A_SOLEWIT),
			"AR11: one byte short - no setting is invented");
		CHK(clmemb_alive_parse(b, l0, &A) && !(A.have & CLMEMB_A_CFGSIG) &&
			A.ncfg == 0 && (A.have & CLMEMB_A_SOLEWIT),
			"AR11: a frame without the group (0.6.4 and earlier) reads as none reported");
		in.ncfg = 0;
		CHK(clmemb_alive_write(p1, sizeof p1, 8, &in) == l0 &&
			memcmp(p1, b, l0) == 0,
			"AR11: no settings - the frame 0.6.4 sent, to the byte");
		/* the watchdog's two-byte patch on a frame WITH the group: the
		 * reason is found from the front now */
		in.ncfg = 3; in.nstate = 2; in.nreason = 0;
		n1 = clmemb_alive_write(p1, sizeof p1, 8, &in);
		in.nstate = 5; in.nreason = 7;
		CHK(clmemb_alive_write(p2, sizeof p2, 8, &in) == n1 &&
			clmemb_alive_patch_state(p1, n1, 5, 7) == 0 &&
			memcmp(p1, p2, n1) == 0,
			"AR11: the watchdog's patch on a frame with the settings == a fresh encode");
		in.ncols = 16; in.ncols_total = 16; in.ncfg = CLMEMB_CFG_MAX;
		CHK(clmemb_alive_write(p1, sizeof p1, 8, &in) == CLMEMB_ALIVE_CFGMAX,
			"AR11: the longest frame without AT-4's group is CLMEMB_ALIVE_CFGMAX");
		/* 16 asked, CLMEMB_COLS_BEAT written - the rest go on later beats */
		CHK(clmemb_alive_parse(p1, CLMEMB_ALIVE_CFGMAX, &A) && A.ncols == CLMEMB_COLS_BEAT &&
			A.ncols_total == 16, "S469: a frame carries CLMEMB_COLS_BEAT collections of 16");
		p1[86] = CLMEMB_COLS_BEAT + 1;
		CHK(clmemb_alive_parse(p1, CLMEMB_ALIVE_CFGMAX, &A) && !(A.have & CLMEMB_A_COLS),
			"S469: a frame claiming more than CLMEMB_COLS_BEAT - no block");
	}
	/* ---- the watermarks group: after the settings, their count always before it, the pairs
	 * all or nothing ---- */
	{
		struct clmemb_alive in = { 0 };
		unsigned char p1[CLMEMB_ALIVE_MAX], p2[CLMEMB_ALIVE_MAX];
		size_t len, l0, lc, n1;
		int j;

		in.node = 9; in.ident = ident; in.ncols = 2; in.ncols_total = 2;
		in.nreason = 3; in.epoch = 2; in.features = 0x81;
		in.sole_witness = 0x0102;
		l0 = clmemb_alive_write(b, sizeof b, 8, &in);       /* no settings, no group */
		in.ext = 1; in.features32 = 0x00000181u; in.nspaces = 12; in.nmarks = 3;
		in.link_pct = 97; in.link_level = 2;
		for (j = 0; j < 3; j++) {
			in.marks[j].oid = 0x1000000000000000ULL + (uint64_t)j;
			in.marks[j].incarn = 0xc0de0000u + (uint32_t)j;
			in.marks[j].mark = 1000000ULL * (uint64_t)(j + 1);
		}
		len = clmemb_alive_write(b, sizeof b, 8, &in);
		CHK(len == l0 + 1 + 4 + 1 + 2 + 3 * CLMEMB_MARK_LEN + 2 && b[l0] == 0,
			"AT-4: no settings - their count 0, then the group: 1 + 7 + 20 a pair + the link's 2");
		CHK(clmemb_alive_parse(b, len, &A) && (A.have & CLMEMB_A_FEAT32) &&
			(A.have & CLMEMB_A_MARKS) && !(A.have & CLMEMB_A_CFGSIG) &&
			A.ncfg == 0 && A.features32 == 0x181u && A.nspaces == 12 &&
			A.nmarks == 3 && A.marks[2].oid == 0x1000000000000002ULL &&
			A.marks[2].incarn == 0xc0de0002u && A.marks[2].mark == 3000000ULL &&
			A.features == 0x81 && A.sole_witness == 0x0102 &&
			(A.have & CLMEMB_A_LINK) && A.link_pct == 97 && A.link_level == 2,
			"AT-4: it parses whole - the word, the slice, each pair, the link, the fields before it");
		CHK(clmemb_alive_parse(b, len - 1, &A) && (A.have & CLMEMB_A_MARKS) &&
			A.nmarks == 3 && !(A.have & CLMEMB_A_LINK),
			"S465: one byte short - the pairs stand, no link is invented");
		/* an older parser: it reads the count, 0 is no settings, and it
		 * stops - what it saw is what a frame without the group says */
		CHK(clmemb_alive_parse(b, l0 + 1, &A) && !(A.have & CLMEMB_A_FEAT32) &&
			!(A.have & CLMEMB_A_CFGSIG) && (A.have & CLMEMB_A_SOLEWIT),
			"AT-4: cut after the count - no settings, no word: an older build's view");
		CHK(clmemb_alive_parse(b, len - 3, &A) && (A.have & CLMEMB_A_FEAT32) &&
			!(A.have & CLMEMB_A_MARKS) && A.nmarks == 0 && A.features32 == 0x181u,
			"AT-4: a byte short of the pairs - the word stands, no pair is invented");
		CHK(clmemb_alive_parse(b, l0 + 1 + 6, &A) && !(A.have & CLMEMB_A_FEAT32),
			"AT-4: a group cut inside its header is absent");
		/* with settings: the group after them */
		in.ncfg = 2;
		in.cfg_name[0] = 0x11110000u; in.cfg_val[0] = 1;
		in.cfg_name[1] = 0x11110001u; in.cfg_val[1] = 2;
		lc = clmemb_alive_write(b, sizeof b, 8, &in);
		CHK(lc == l0 + 1 + 8 * 2 + 7 + 3 * CLMEMB_MARK_LEN + 2 &&
			clmemb_alive_parse(b, lc, &A) && A.ncfg == 2 &&
			A.cfg_val[1] == 2 && A.nmarks == 3 && A.marks[0].mark == 1000000ULL,
			"AT-4: after two settings - both, then the group");
		CHK(clmemb_alive_parse(b, l0 + 1 + 16, &A) && A.ncfg == 2 &&
			(A.have & CLMEMB_A_CFGSIG) && !(A.have & CLMEMB_A_FEAT32),
			"AT-4: what an AR11 parser reads of it is the settings, as before");
		/* without ext the frame is the pre-group one to the byte */
		in.ext = 0;
		n1 = clmemb_alive_write(p1, sizeof p1, 8, &in);
		in.nmarks = 0;
		CHK(n1 == l0 + 1 + 16 && clmemb_alive_write(p2, sizeof p2, 8, &in) == n1 &&
			memcmp(p1, p2, n1) == 0,
			"AT-4: ext 0 - no group, whatever the marks say: the frame 0.7.2 sent");
		/* the writer's bounds: no more pairs than fit, a parser refuses more */
		in.ext = 1; in.nmarks = CLMEMB_MARKS_MAX + 5; in.nspaces = 3;
		for (j = 0; j < CLMEMB_MARKS_MAX; j++)
			in.marks[j].mark = (uint64_t)j + 1;
		len = clmemb_alive_write(b, sizeof b, 8, &in);
		CHK(clmemb_alive_parse(b, len, &A) && A.nmarks == CLMEMB_MARKS_MAX &&
			A.nspaces == CLMEMB_MARKS_MAX,
			"AT-4: 15 asked, CLMEMB_MARKS_MAX written; nspaces never below what the frame carries");
		b[lc - 2 - 3 * CLMEMB_MARK_LEN - 3] = CLMEMB_MARKS_MAX + 1;   /* nmarks */
		CHK(clmemb_alive_parse(b, len, &A) && (A.have & CLMEMB_A_FEAT32) &&
			!(A.have & CLMEMB_A_MARKS),
			"AT-4: a count past CLMEMB_MARKS_MAX - the word, no pairs");
		/* the watchdog's patch, the group present */
		in.nmarks = 3; in.nstate = 2; in.nreason = 0;
		n1 = clmemb_alive_write(p1, sizeof p1, 8, &in);
		in.nstate = 5; in.nreason = 7;
		CHK(clmemb_alive_write(p2, sizeof p2, 8, &in) == n1 &&
			clmemb_alive_patch_state(p1, n1, 5, 7) == 0 &&
			memcmp(p1, p2, n1) == 0,
			"AT-4: the watchdog's patch on a frame with the group == a fresh encode");
		/* the longest, and the datagram it makes */
		in.ncols = 16; in.ncols_total = 16; in.ncfg = CLMEMB_CFG_MAX;
		in.nmarks = CLMEMB_MARKS_MAX;
		CHK(clmemb_alive_write(p1, sizeof p1, 8, &in) == CLMEMB_ALIVE_MAX &&
			CLMEMB_ALIVE_MAX + 79 <= 1232,
			"S469: the longest frame is CLMEMB_ALIVE_MAX, + 79 sealed (CH-1's 63-byte header and the tag) inside IPv6's minimum MTU (1,280: 1,232 of UDP)");
	}

	ref_malive(b, 9, 4097, 3, 0x0123456789abcdefULL, 1234, 5678, 91011,
		2, 1, 0xfedcba9876543210ULL, 0xdeadbeef, 2, 3);
	for (n = 0; n <= CLMEMB_MALIVE_LEN; n++) {
		int ok = clmemb_malive_parse(b, n, &M);
		uint64_t rd; char w[64];

		snprintf(w, sizeof w, "MASTER_ALIVE n=%zu", n);
		if (n < 17) { CHK(!ok, w); continue; }
		CHK(ok, w);
		memcpy(&rd, b + 5, 8);
		CHK(M.node == g16(b + 1) && M.members == g16(b + 3) &&
			M.member_digest == rd && M.free_mb == g32(b + 13), w);
		CHK(!!(M.have & CLMEMB_M_MEM) == (n >= 25), w);
		if (n >= 25) CHK(M.total_mb == g32(b + 17) &&
			M.live_kb == g32(b + 21), w);
		CHK(!!(M.have & CLMEMB_M_CFG) == (n >= 35), w);
		if (n >= 35) { memcpy(&rd, b + 27, 8);
			CHK(M.mode == b[25] && M.eager == b[26] &&
				M.cfg_digest == rd, w); }
		CHK(!!(M.have & CLMEMB_M_TERM) == (n >= 39), w);
		if (n >= 39) CHK(M.term == g32(b + 35), w);
		/* the epoch is the last byte, and a frame from a build that predates it
		 * reads 0 - the grandfather case */
		CHK(!!(M.have & CLMEMB_M_EPOCH) == (n >= 40), w);
		CHK(M.epoch == (n >= 40 ? b[39] : 0), w);
	}

	/* ---- JOIN_REQ: bytes, then the out-of-order gates -------------- */
	for (i = 0; i < 6; i++) {
		memset(a, 0xAA, sizeof a); memset(b, 0xAA, sizeof b);
		ref_joinreq(a, 4, D[i], 3, 1, D[(i + 3) % 6], ident, 4097,
			0x11223344, 2, (i % 3) + 1);
		{
			struct clmemb_joinreq in = { 0 };
			in.tok = D[i]; in.mode = 3; in.eager = 1;
			in.cfg_digest = D[(i + 3) % 6]; in.ident = ident;
			in.proposed = 4097; in.incarn = 0x11223344; in.wal = 2;
			in.epoch = (i % 3) + 1;
			CHK(clmemb_joinreq_write(b, sizeof b, 4, &in) == CLMEMB_JOINREQ_LEN,
				"joinreq length");
		}
		CHK(memcmp(a, b, CLMEMB_JOINREQ_LEN) == 0, "JOIN_REQ bytes");
	}
	ref_joinreq(a, 4, 0x0123456789abcdefULL, 3, 1, 0xfedcba9876543210ULL,
		ident, 4097, 0x11223344, 2, 2);
	for (n = 0; n <= CLMEMB_JOINREQ_LEN; n++) {
		struct clmemb_joinreq J;
		int ok = clmemb_joinreq_parse(a, n, &J);
		uint64_t rd; char w[48];

		snprintf(w, sizeof w, "JOIN_REQ n=%zu", n);
		if (n < 9) { CHK(!ok, w); continue; }
		CHK(ok, w);
		{ uint64_t rt; memcpy(&rt, a + 1, 8); CHK(J.tok == rt, w); }
		/* the gates are NOT in offset order and must stay that way */
		CHK(!!(J.have & CLMEMB_J_CFG) == (n >= 19), w);
		if (n >= 19) { memcpy(&rd, a + 11, 8);
			CHK(J.mode == a[9] && J.eager == a[10] &&
				J.cfg_digest == rd, w); }
		CHK(!!(J.have & CLMEMB_J_IDENT) == (n >= 35), w);
		if (n >= 35) CHK(J.ident == a + 19 &&
			memcmp(J.ident, ident, 16) == 0, w);
		CHK(!!(J.have & CLMEMB_J_PROP) == (n >= 37), w);
		if (n >= 37) CHK(J.proposed == g16(a + 35), w);
		CHK(!!(J.have & CLMEMB_J_INCARN) == (n >= 41), w);
		if (n >= 41) CHK(J.incarn == g32(a + 37), w);
		CHK(!!(J.have & CLMEMB_J_WAL) == (n >= 42), w);
		if (n >= 42) CHK(J.wal == a[41], w);
	}

	/* ---- cfg2: the config set's digest, last in the three frames, read only whole ---- */
	{
		struct clmemb_alive in = { 0 };
		struct clmemb_malive mi = { 0 };
		struct clmemb_joinreq ji = { 0 }, J;
		size_t l0, l1;

		in.node = 9; in.ident = ident; in.ext = 1;
		l0 = clmemb_alive_write(b, sizeof b, 8, &in);
		in.cfg2 = 1; in.cfg_digest2 = 0x0123456789abcdefULL;
		l1 = clmemb_alive_write(b, sizeof b, 8, &in);
		CHK(l1 == l0 + CLMEMB_CFG2_LEN && clmemb_alive_parse(b, l1, &A) &&
			(A.have & CLMEMB_A_CFG2) && (A.have & CLMEMB_A_LINK) &&
			A.cfg_digest2 == 0x0123456789abcdefULL,
			"cfg2: ALIVE carries it behind the link");
		CHK(clmemb_alive_parse(b, l1 - 1, &A) && !(A.have & CLMEMB_A_CFG2) &&
			(A.have & CLMEMB_A_LINK),
			"cfg2: an ALIVE without it (0.7.5) reads as none sent");
		in.ext = 0;
		CHK(clmemb_alive_write(b, sizeof b, 8, &in) < l0,
			"cfg2: no ext group, no cfg2");
		mi.node = 3; mi.cfg2 = 1; mi.cfg_digest2 = ~0ULL;
		CHK(clmemb_malive_write(b, sizeof b, 9, &mi) == CLMEMB_MALIVE_BUF &&
			clmemb_malive_parse(b, CLMEMB_MALIVE_BUF, &M) &&
			(M.have & CLMEMB_M_CFG2) && M.cfg_digest2 == ~0ULL,
			"cfg2: MASTER_ALIVE carries it last");
		CHK(clmemb_malive_parse(b, CLMEMB_MALIVE_LEN, &M) &&
			!(M.have & CLMEMB_M_CFG2) && (M.have & CLMEMB_M_COMMIT),
			"cfg2: a MASTER_ALIVE without it reads as none sent");
		ji.ident = ident; ji.cfg2 = 1; ji.cfg_digest2 = 0x8000000000000000ULL;
		CHK(clmemb_joinreq_write(b, sizeof b, 4, &ji) == CLMEMB_JOINREQ_BUF &&
			clmemb_joinreq_parse(b, CLMEMB_JOINREQ_BUF, &J) &&
			(J.have & CLMEMB_J_CFG2) && J.cfg_digest2 == 0x8000000000000000ULL,
			"cfg2: JOIN_REQ carries it last");
		CHK(clmemb_joinreq_parse(b, CLMEMB_JOINREQ_LEN, &J) &&
			!(J.have & CLMEMB_J_CFG2) && (J.have & CLMEMB_J_EPOCH),
			"cfg2: a JOIN_REQ without it reads as none sent");
	}
	/* ---- S537: the beat's number and the loss list, behind cfg2, read only whole ---- */
	{
		static unsigned char lb[CLMEMB_ALIVE_BUF + 64];
		struct clmemb_alive in = { 0 };
		size_t l0, l1, l2, l3;
		int j;

		in.node = 9; in.ident = ident; in.ext = 1; in.cfg2 = 1;
		in.cfg_digest2 = 0x0123456789abcdefULL;
		l0 = clmemb_alive_write(lb, sizeof lb, 8, &in);
		CHK(clmemb_alive_parse(lb, l0, &A) && !(A.have & CLMEMB_A_SEQ) &&
			!(A.have & CLMEMB_A_LOSS),
			"S537: beat_seq 0 - no tail, the frame 0.7.5.7 sent, to the byte");
		in.beat_seq = 0x01020304u;
		l1 = clmemb_alive_write(lb, sizeof lb, 8, &in);
		CHK(l1 == l0 + CLMEMB_TAIL_LEN && clmemb_alive_parse(lb, l1, &A) &&
			(A.have & CLMEMB_A_CFG2) && (A.have & CLMEMB_A_SEQ) &&
			(A.have & CLMEMB_A_LOSS) && A.beat_seq == 0x01020304u && A.nloss == 0 &&
			A.loss_total == 0,
			"S537: the number then an empty list: 4 + 2 + 1 bytes behind cfg2");
		CHK(clmemb_alive_parse(lb, l0, &A) && (A.have & CLMEMB_A_CFG2) &&
			A.cfg_digest2 == 0x0123456789abcdefULL && !(A.have & CLMEMB_A_SEQ),
			"S537: an older parser stops at cfg2 - everything it knew, intact");
		in.nloss = 3; in.loss_total = 5;
		for (j = 0; j < 3; j++) {
			in.loss[j].node = (uint16_t)(1000 + j);
			in.loss[j].pct = (uint8_t)(40 - j);
		}
		l2 = clmemb_alive_write(lb, sizeof lb, 8, &in);
		CHK(l2 == l1 + 3 * CLMEMB_LOSS_LEN && clmemb_alive_parse(lb, l2, &A) &&
			A.nloss == 3 && A.loss_total == 5 && A.loss[2].node == 1002 &&
			A.loss[2].pct == 38 && A.loss[0].node == 1000,
			"S537: three entries of 3 bytes (node 2 B, loss % 1 B), the total of 5 beside them");
		CHK(clmemb_alive_parse(lb, l2 - 1, &A) && (A.have & CLMEMB_A_SEQ) &&
			!(A.have & CLMEMB_A_LOSS) && A.nloss == 0,
			"S537: one byte short of the entries - the number stands, no entry is invented");
		/* the cap: 70 asked, 64 written; a count past 64 on the wire is refused */
		in.nloss = 70; in.loss_total = 70;
		for (j = 0; j < CLMEMB_LOSS_MAX; j++) {
			in.loss[j].node = (uint16_t)(1 + j);
			in.loss[j].pct = 50;
		}
		l3 = clmemb_alive_write(lb, sizeof lb, 8, &in);
		CHK(l3 == l1 + CLMEMB_LOSS_MAX * CLMEMB_LOSS_LEN && clmemb_alive_parse(lb, l3, &A) &&
			A.nloss == CLMEMB_LOSS_MAX && A.loss_total == 70,
			"S537: 70 asked - 64 entries written (CLMEMB_LOSS_MAX), the total says 70");
		lb[l1 - 1] = CLMEMB_LOSS_MAX + 1;
		CHK(clmemb_alive_parse(lb, l3, &A) && (A.have & CLMEMB_A_SEQ) &&
			!(A.have & CLMEMB_A_LOSS),
			"S537: a count over 64 is refused - no list");
		/* the buffer the senders take holds the longest frame with the longest list */
		in.ncols = 16; in.ncols_total = 16; in.ncfg = CLMEMB_CFG_MAX;
		in.nmarks = CLMEMB_MARKS_MAX; in.nloss = CLMEMB_LOSS_MAX;
		CHK(clmemb_alive_write(lb, CLMEMB_ALIVE_BUF, 8, &in) == CLMEMB_ALIVE_BUF,
			"S537: the longest ALIVE with 64 entries is CLMEMB_ALIVE_BUF (send_alive clips the "
			"list to max_datagram)");
	}

	/* ---- ASSIGN: header, records, and the bound on a lying count --- */
	{
		unsigned char x[15 + 3 * 20], y[15 + 3 * 20];
		struct clmemb_assign A2;
		struct clmemb_member M2;
		/* network-order values with a byte order a LE pack would
		 * visibly reverse: 10.99.0.11 and port 7100 */
		uint32_t araw = htonl(0x0A63000B);
		uint16_t praw = htons(7100);

		memset(x, 0xAA, sizeof x); memset(y, 0xAA, sizeof y);
		ref_assign_hdr(x, 5, 0x0123456789abcdefULL, 4097, 730, 3);
		for (k = 0; k < 3; k++)
			ref_assign_rec(x + 15 + k * 20, 700 + k,
				htonl(0x0A63000BU + (unsigned)k),
				htons((unsigned short)(7100 + k)),
				11u + k, 22u + k, 33u + k);
		{
			struct clmemb_assign in;
			in.tok = 0x0123456789abcdefULL; in.your_id = 4097;
			in.master_id = 730; in.count = 0;
			CHK(clmemb_assign_hdr_write(y, sizeof y, 5, &in) ==
				CLMEMB_ASSIGN_HDR, "assign hdr length");
		}
		for (k = 0; k < 3; k++) {
			struct clmemb_member m;
			memset(&m, 0, sizeof m);
			m.node = 700 + k;
			m.addr.s_addr = htonl(0x0A63000BU + (unsigned)k);
			m.port = htons((unsigned short)(7100 + k));
			m.free_mb = 11u + k; m.total_mb = 22u + k;
			m.live_kb = 33u + k;
			CHK(clmemb_member_write(y + 15 + k * 20, sizeof y - 15 - k * 20, &m) ==
				CLMEMB_ASSIGN_REC, "member length");
		}
		clmemb_assign_count_set(y, 3);
		CHK(memcmp(x, y, sizeof x) == 0, "ASSIGN bytes");

		CHK(clmemb_assign_parse(x, sizeof x, &A2) &&
			A2.your_id == 4097 && A2.master_id == 730 &&
			A2.count == 3, "ASSIGN header parses");
		CHK(!clmemb_assign_parse(x, 14, &A2), "ASSIGN under 15 refused");
		for (k = 0; k < 3; k++) {
			CHK(clmemb_member_at(x, sizeof x, k, &M2), "record present");
			CHK(M2.node == 700 + k &&
				M2.addr.s_addr == htonl(0x0A63000BU + (unsigned)k) &&
				M2.port == htons((unsigned short)(7100 + k)) &&
				M2.free_mb == 11u + (unsigned)k,
				"record fields, address NOT byte-swapped");
		}
		CHK(!clmemb_member_at(x, sizeof x, 3, &M2), "one past the end");
		CHK(!clmemb_member_at(x, sizeof x, -1, &M2), "negative index");
		/* a count of 3 in a frame holding two: the bound is the LENGTH */
		CHK(clmemb_member_at(x, 15 + 2 * 20, 1, &M2), "2 fit in 55 bytes");
		CHK(!clmemb_member_at(x, 15 + 2 * 20, 2, &M2),
			"a lying count cannot read past the frame");
		CHK(!clmemb_member_at(x, 15 + 2 * 20 - 1, 1, &M2),
			"a record one byte short is not present");
		CHK(araw != 0x0A63000BU || praw != 7100,
			"the test values are genuinely network order");
		{       /* the trailer behind the records, unseen by a reader of the count */
			unsigned char z[15 + 3 * 20 + CLMEMB_ASSIGN_TRAILER + 1];
			struct clmemb_trailer tw = { CLMEMB_ASSIGN_CONNECT, 1, 3 }, tr;

			memcpy(z, x, 15 + 3 * 20);
			CHK(clmemb_trailer_write(z + 75, sizeof z - 75, &tw) == CLMEMB_ASSIGN_TRAILER,
				"trailer length");
			CHK(z[75] == CLMEMB_ASSIGN_CONNECT && z[76] == 1 && z[77] == 3, "trailer bytes");
			CHK(clmemb_trailer_parse(z, 78, 3, &tr) && tr.flags == CLMEMB_ASSIGN_CONNECT &&
				tr.part == 1 && tr.parts == 3, "trailer parses behind three records");
			CHK(clmemb_assign_parse(z, 78, &A2) && A2.count == 3 &&
				clmemb_member_at(z, 78, 2, &M2) && M2.node == 702 &&
				!clmemb_member_at(z, 78, 3, &M2),
				"an older joiner reads the three records and nothing behind them");
			CHK(!clmemb_trailer_parse(x, sizeof x, 3, &tr) && !tr.flags,
				"no trailer: none parsed, flags 0");
			CHK(!clmemb_trailer_parse(z, 77, 3, &tr), "a trailer one byte short is not one");
			CHK(clmemb_trailer_write(z, 2, &tw) == 0, "trailer: no room, nothing written");
		}
	}

	/* ---- JOIN_WAIT / JOIN_REJ / GOODBYE ---------------------------- */
	{
		unsigned char x[10], y[10];
		uint64_t tok = 0x0123456789abcdefULL, rt;
		int reason, hr;

		memset(x, 0xAA, sizeof x); memset(y, 0xAA, sizeof y);
		x[0] = 6; memcpy(x + 1, &tok, 8);
		CHK(clmemb_tok_write(y, sizeof y, 6, tok) == CLMEMB_TOK_LEN, "tok length");
		CHK(memcmp(x, y, 9) == 0, "JOIN_WAIT bytes");

		memset(x, 0xAA, sizeof x); memset(y, 0xAA, sizeof y);
		x[0] = 7; memcpy(x + 1, &tok, 8); x[9] = 3;
		CHK(clmemb_rej_write(y, sizeof y, 7, tok, 3) == CLMEMB_REJ_LEN, "rej length");
		CHK(memcmp(x, y, 10) == 0, "JOIN_REJ bytes");

		CHK(!clmemb_tok_parse(x, 8, &rt), "a token under 9 is refused");
		CHK(clmemb_tok_parse(x, 9, &rt) && rt == tok, "token parses");
		CHK(clmemb_rej_parse(x, 10, &rt, &reason, &hr) && hr &&
			reason == 3, "JOIN_REJ reason present at 10");
		CHK(clmemb_rej_parse(x, 9, &rt, &reason, &hr) && !hr &&
			reason == 0, "a 9-byte JOIN_REJ has no reason");
		{       /* JOIN_WAIT with a reason, and the reader that predates it */
			unsigned char w[CLMEMB_WAIT_LEN + 2], e[CLMEMB_WAIT_LEN + 2];
			struct clmemb_wait in = { CLMEMB_WAIT_QUEUED, 0xA1B2C3D4u, 4097, 37 }, out;

			memset(w, 0xAA, sizeof w); memset(e, 0xAA, sizeof e);
			e[0] = 23; memcpy(e + 1, &tok, 8); e[9] = CLMEMB_WAIT_QUEUED;
			p32(e + 10, 0xA1B2C3D4u); p16(e + 14, 4097); p16(e + 16, 37);
			CHK(clmemb_wait_write(w, sizeof w, 23, tok, &in) == CLMEMB_WAIT_LEN, "JOIN_WAIT with a reason: length");
			CHK(memcmp(w, e, CLMEMB_WAIT_LEN) == 0, "JOIN_WAIT with a reason: bytes");
			CHK(clmemb_wait_parse(w, CLMEMB_WAIT_LEN, &rt, &out) && rt == tok &&
				out.reason == CLMEMB_WAIT_QUEUED && out.term == 0xA1B2C3D4u &&
				out.node == 4097 && out.count == 37, "JOIN_WAIT with a reason: round trip");
			CHK(clmemb_tok_parse(w, CLMEMB_WAIT_LEN, &rt) && rt == tok,
				"an older joiner reads the token of a JOIN_WAIT with a reason");
			CHK(clmemb_wait_parse(w, CLMEMB_TOK_LEN, &rt, &out) && rt == tok &&
				out.reason == CLMEMB_WAIT_HELD && !out.term && !out.node && !out.count,
				"a 9-byte JOIN_WAIT reads as HELD");
			CHK(clmemb_wait_parse(w, CLMEMB_WAIT_LEN - 1, &rt, &out) && out.reason == CLMEMB_WAIT_HELD,
				"a JOIN_WAIT short of 18 reads as HELD");
			CHK(!clmemb_wait_parse(w, CLMEMB_TOK_LEN - 1, &rt, &out), "a JOIN_WAIT under 9 is refused");
			CHK(clmemb_wait_write(w, CLMEMB_WAIT_LEN - 1, 23, tok, &in) == 0,
				"JOIN_WAIT with a reason: no room, no frame");
		}

		memset(x, 0xAA, sizeof x); memset(y, 0xAA, sizeof y);
		x[0] = 8; p16(x + 1, 4097); p32(x + 3, 0xA1B2C3D4u);
		CHK(clmemb_goodbye_write(y, sizeof y, 8, 4097, 0xA1B2C3D4u) == CLMEMB_GOODBYE_LEN,
			"goodbye length");
		CHK(memcmp(x, y, CLMEMB_GOODBYE_LEN) == 0, "GOODBYE bytes: the id, then the incarnation (CH-13)");
		{
			int gn = 0, gh = 9;
			unsigned int gi = 9;

			CHK(clmemb_goodbye_parse(x, CLMEMB_GOODBYE_LEN, &gn, &gi, &gh) &&
				gn == 4097 && gi == 0xA1B2C3D4u && gh == 1,
				"GOODBYE parses: id and incarnation");
			CHK(clmemb_goodbye_parse(x, CLMEMB_GOODBYE_OLDLEN, &gn, &gi, &gh) &&
				gn == 4097 && gi == 0 && gh == 0,
				"an older build's 3-byte GOODBYE: the id, no incarnation");
			CHK(clmemb_goodbye_parse(x, CLMEMB_GOODBYE_LEN - 1, &gn, &gi, &gh) &&
				gh == 0, "an incarnation cut short is not one");
			CHK(!clmemb_goodbye_parse(x, 2, &gn, &gi, &gh),
				"a GOODBYE under 3 bytes is refused");
		}
	}

	/* ---- short frames: nothing written on a "no", nothing read past the end (a negative
	 * remaining length cast to SIZE_MAX); buffers sized EXACTLY so ASan sees it ---- */
	{
		struct clmemb_alive A3;
		struct clmemb_malive M3;
		struct clmemb_joinreq J3;
		struct clmemb_assign S3;
		uint64_t t3;
		int r3, hr3;
		size_t z;

		for (z = 0; z < 7; z++) {
			unsigned char *tight = malloc(z ? z : 1);
			char w[48];

			memset(tight, 0x5A, z ? z : 1);
			snprintf(w, sizeof w, "ALIVE short n=%zu", z);
			memset(&A3, 0x7F, sizeof A3);
			CHK(!clmemb_alive_parse(tight, z, &A3), w);
			CHK(A3.node == 0x7F7F7F7F && A3.free_mb == 0x7F7F7F7FU,
				"a refused ALIVE leaves *out untouched");
			free(tight);
		}
		for (z = 0; z < 17; z++) {
			unsigned char *tight = malloc(z ? z : 1);

			memset(tight, 0x5A, z ? z : 1);
			memset(&M3, 0x7F, sizeof M3);
			CHK(!clmemb_malive_parse(tight, z, &M3),
				"MASTER_ALIVE under 17 refused");
			CHK(M3.node == 0x7F7F7F7F,
				"a refused MASTER_ALIVE leaves *out untouched");
			free(tight);
		}
		for (z = 0; z < 9; z++) {
			unsigned char *tight = malloc(z ? z : 1);

			memset(tight, 0x5A, z ? z : 1);
			memset(&J3, 0x7F, sizeof J3);
			CHK(!clmemb_joinreq_parse(tight, z, &J3),
				"JOIN_REQ under 9 refused");
			CHK(!clmemb_tok_parse(tight, z, &t3),
				"a token frame under 9 refused");
			CHK(!clmemb_rej_parse(tight, z, &t3, &r3, &hr3),
				"JOIN_REJ under 9 refused");
			free(tight);
		}
		for (z = 0; z < 15; z++) {
			unsigned char *tight = malloc(z ? z : 1);

			memset(tight, 0x5A, z ? z : 1);
			memset(&S3, 0x7F, sizeof S3);
			CHK(!clmemb_assign_parse(tight, z, &S3),
				"ASSIGN under 15 refused");
			CHK(S3.your_id == 0x7F7F7F7F,
				"a refused ASSIGN leaves *out untouched");
			free(tight);
		}
	}

	printf("clmembtest: %d checks, %d failed\n", checks, bad);
	return bad ? 1 : 0;
}

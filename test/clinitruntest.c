/* clinitruntest.c - the cluster plane's start (clinitrun.c): each refusal and what it leaves
 * unreached, the state dir made or refused, the PERFCACHED_TEST_* hooks read into their flags, and
 * a unicast start on loopback - the socket, the listener, the advertise address, the join armed. */
#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/vfs.h>
#include "compat/dprint.h"
#include "core/pcache_arena.h"
#include "cluster.h"
#include "clane.h"
#include "clapply.h"
#include "clbulk.h"
#include "clepoch.h"
#include "clfound.h"
#include "clhist.h"
#include "clident.h"
#include "clmesh.h"
#include "clpend.h"
#include "clps.h"
#include "clpush.h"
#include "clrecv.h"
#include "clrecwalk.h"
#include "clrp.h"
#include "clrpt.h"
#include "clsend.h"
#include "clsync.h"
#include "clterm.h"
#include "clwire.h"
#include "wal.h"
#include "clstate.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: every module's setup counted, the refusals the test's to choose ---- */
struct cl_state cl_C;
int cl_unicast, cl_max_dgram, cl_lane_port, pc_mcast_ttl = 1, have_psk_accept;
const char *cl_seeds = "127.0.0.1", *pc_cid_pin;
uint8_t psk_accept[PC_NOISE_KEYLEN] = { 0xac };
void (*clps_idle_fn)(void);
unsigned int self_entries_bias, self_mig_scan_recs;
int self_no_respmap, self_no_autoscale, self_as_deaf, self_freeze_marks, self_no_acks;
int self_no_promote, self_test_reconcile, self_survivor_wait_ms, self_recon_walk_wait_ms;
int self_boot_delay_ms, self_no_holdq, self_gap_no_copies;
long long acks_stuck_ms, self_walk_nomem_until;
int compat_log_level = L_NOTICE;

static long long now = 500000000;
static int pend_ok = 1, ident_rc, cid_rc, term_rc, mesh_rc, targets_n = 1, apply_n = 3;
static long recovered;
static int pend_inits, ident_inits, cid_inits, term_inits, carries, epoch_loads, epoch_maxes;
static int epoch_max_v, ps_inits, push_inits, sync_inits, bulk_inits, rands, windows, applies;
static int rp_takes = -1, accepts, sends_init, wire_sets, lane_starts, mesh_starts;
static uint32_t sync_term, wire_ip;
static uint16_t wire_port;
static long long window_at;
static const pc_addr *rpt_src;
static const uint8_t *accept_key, *send_key;
static int send_fd = -2, apply_threads_asked;
static void (*shed_fn)(int), (*heal_fn)(int);
static char carry_name[32];

long long cl_now_ms(void) { return now; }
unsigned int compat_ticks(void) { return 77; }
void compat_log(int level, const char *tag, const char *fmt, ...) { (void)level; (void)tag; (void)fmt; }
void pcache_arena_flush_if_asked(void) {}
void pc_wal_on_shed(void (*fn)(int why)) { shed_fn = fn; }
void pc_wal_on_heal(void (*fn)(int phase)) { heal_fn = fn; }
void pc_node_wal_shed(int why) { (void)why; }
void pc_node_wal_heal(int phase) { (void)phase; }
void clps_init(void) { ps_inits++; }
void clpush_init(struct clpush *p, int npeers, size_t hdr, size_t cap, size_t flush_bytes, int flush_ms)
{
	(void)p; (void)npeers; (void)hdr; (void)cap; (void)flush_bytes; (void)flush_ms;
	push_inits++;
}
int clpend_init(struct clpend *p, int cap) { (void)p; (void)cap; pend_inits++; return pend_ok; }
int identity_init(const char *state_dir, const char *legacy_dir) { (void)state_dir; (void)legacy_dir; ident_inits++; return ident_rc; }
void epoch_set_max(int epoch) { epoch_maxes++; epoch_max_v = epoch; }
void epoch_load(void) { epoch_loads++; }
int carry_file(const char *from_dir, const char *to_dir, const char *name)
{
	(void)from_dir; (void)to_dir;
	snprintf(carry_name, sizeof carry_name, "%s", name);
	carries++;
	return 0;
}
int pc_cid_init(const char *state_dir, const char *pin) { (void)state_dir; (void)pin; cid_inits++; return cid_rc; }
int pc_term_init(const char *state_dir) { (void)state_dir; term_inits++; return term_rc; }
uint32_t pc_term_current(void) { return 42; }
int pc_term_durable(void) { return 1; }
int pc_term_store_errno(void) { return 0; }
void pc_clhist_init(struct pc_clhist *h) { (void)h; }
void pc_clsync_init(struct pc_clsync *s, uint32_t term, uint32_t published_seq) { (void)s; (void)published_seq; sync_inits++; sync_term = term; }
long pc_recovered_records(void) { return recovered; }
long long reconcile_death_mono(void) { return 4321; }
int clmesh_start(const char *seeds, int default_port) { (void)seeds; (void)default_port; mesh_starts++; return mesh_rc; }
int clmesh_targets(pc_addr *out, int cap, const pc_addr *self, long long now_ms)
{
	(void)cap; (void)self; (void)now_ms;
	if (targets_n)
		pc_addr_from_v4(&out[0], htonl(0x7f000001u), 9);
	return targets_n;
}
void clsend_init(int fd, const uint8_t *psk, clsend_xmit_fn xmit) { (void)xmit; sends_init++; send_fd = fd; send_key = psk; }
void clsend_set_accept(const uint8_t *psk) { accepts++; accept_key = psk; }
void clsend_set_lane(clsend_lane_fn lane, size_t min, clsend_forced_fn forced) { (void)lane; (void)min; (void)forced; }
static int lane_rc, lane_fd = -1;
int clane_start(const pc_addr *self_cluster, int lane_off)
{
	(void)self_cluster; (void)lane_off;
	lane_starts++;
	lane_fd = C.fd;                    /* the cluster socket, open by now */
	return lane_rc;
}
int clane_send(const pc_addr *to, const unsigned char *sealed, size_t n) { (void)to; (void)sealed; (void)n; return 0; }
int clane_forced(const pc_addr *to) { (void)to; return 0; }
void clrpt_set_source(const pc_addr *src) { rpt_src = src; }
void clwire_set_self(uint32_t ip, uint16_t port) { wire_sets++; wire_ip = ip; wire_port = port; }
void clbulk_init(struct clbulk *b) { (void)b; bulk_inits++; }
void randombytes_buf(void * const buf, const size_t size) { memset(buf, 0x5a, size); rands++; }
void clfound_window_open(long long t) { windows++; window_at = t; }
int apply_rec(const struct clapply_rec *r, void *ht_or_null) { (void)r; (void)ht_or_null; return 0; }
void ack_group(const struct clapply_grp *g, void *ctx) { (void)g; (void)ctx; }
int clapply_init(struct clapply *a, int n, int (*apply)(const struct clapply_rec *, void *),
		void (*ack)(const struct clapply_grp *, void *), void *ctx)
{
	(void)a; (void)ctx;
	applies++;
	apply_threads_asked = n;
	return apply == apply_rec && ack == ack_group ? apply_n : -9;
}
void clrp_take(int on) { rp_takes = on; }

static const uint8_t psk[PC_NOISE_KEYLEN] = { 1, 2, 3 };
static char base[64], sdir[96], afile[96];

static void counters_reset(void)
{
	pend_inits = ident_inits = cid_inits = term_inits = carries = epoch_loads = epoch_maxes = 0;
	epoch_max_v = ps_inits = push_inits = sync_inits = bulk_inits = rands = windows = applies = 0;
	accepts = sends_init = wire_sets = lane_starts = mesh_starts = 0;
	rp_takes = -1;
	send_fd = -2;
	apply_threads_asked = 0;
	sync_term = wire_ip = 0;
	wire_port = 0;
	window_at = 0;
	rpt_src = NULL;
	accept_key = send_key = NULL;
	shed_fn = heal_fn = NULL;
	clps_idle_fn = NULL;
	memset(carry_name, 0, sizeof carry_name);
}

/* the choices a section reads, set at its start: a unicast node that starts */
static void world(void)
{
	if (C.fd > 0)
		close(C.fd);
	if (C.blfd > 0)
		close(C.blfd);
	memset(&C, 0, sizeof C);
	pend_ok = 1;
	ident_rc = cid_rc = term_rc = mesh_rc = 0;
	targets_n = 1;
	apply_n = 3;
	recovered = 0;
	cl_unicast = 1;
	cl_max_dgram = 0;
	have_psk_accept = 0;
	counters_reset();
}

static int init(const char *mcast, int port, const char *adv, const char *state, const char *legacy)
{
	return pc_cluster_init(mcast, port, adv, psk, 1500, 250, 60000, state, legacy, 64);
}

static const char *const hooks[] = {
	"PERFCACHED_TEST_EPOCH_MAX", "PERFCACHED_TEST_ENTRIES_BIAS", "PERFCACHED_TEST_NO_RESPMAP",
	"PERFCACHED_TEST_NO_AUTOSCALE", "PERFCACHED_TEST_FREEZE_MARKS",
	"PERFCACHED_TEST_ACKS_STUCK_MS", "PERFCACHED_TEST_GAP_NO_COPIES", "PERFCACHED_TEST_NO_ACKS",
	"PERFCACHED_TEST_AUTOSCALE_DEAF", "PERFCACHED_TEST_NO_PROMOTE", "PERFCACHED_TEST_RECONCILE",
	"PERFCACHED_TEST_SURVIVOR_WAIT_MS", "PERFCACHED_TEST_RECONCILE_WALK_WAIT_MS",
	"PERFCACHED_TEST_BOOT_DELAY_MS", "PERFCACHED_TEST_MIG_SCAN_RECS",
	"PERFCACHED_TEST_WALK_NOMEM_MS", "PERFCACHED_TEST_NO_HOLDQ",
};

static void hooks_clear(void)
{
	size_t i;

	for (i = 0; i < sizeof hooks / sizeof hooks[0]; i++)
		unsetenv(hooks[i]);
}

static int flags_set(void)
{
	return self_no_respmap + self_no_autoscale + self_as_deaf + self_freeze_marks + self_no_acks +
		self_no_promote + self_test_reconcile + self_no_holdq;
}

int main(void)
{
	struct stat st;
	struct statfs sf;
	int fl, lst = 0, tmpfs;
	socklen_t ll = sizeof lst;
	FILE *f;
	char ev[16];

	hooks_clear();
	snprintf(base, sizeof base, "/tmp/clinitrunXXXXXX");
	if (!mkdtemp(base)) {
		printf("FAIL cannot make a temp dir: %s\n", strerror(errno));
		return 1;
	}
	snprintf(sdir, sizeof sdir, "%s/state", base);
	snprintf(afile, sizeof afile, "%s/afile", base);
	f = fopen(afile, "w");
	if (f)
		fclose(f);

	printf("--- A: the refusals, in order\n");
	world();
	C.st.hb_seen = 5;
	pend_ok = 0;
	CHK(init(NULL, 6480, "127.0.0.1", NULL, NULL) == -1 && pend_inits == 1 && ident_inits == 0,
		"no parked-request table: refused before the identity");
	CHK(shed_fn == pc_node_wal_shed && heal_fn == pc_node_wal_heal && C.st.hb_seen == 0 &&
		ps_inits == 1 && clps_idle_fn == pcache_arena_flush_if_asked && push_inits == 1,
		"the WAL's shed and heal hooks first, the stats zeroed, the relay and push set up");

	world();
	snprintf(C.state_dir, sizeof C.state_dir, "old");
	C.state_tmpfs = 1;
	CHK(init(NULL, 6480, "127.0.0.1", afile, NULL) == -1 && ident_inits == 0 &&
		C.state_dir[0] == 0 && C.state_tmpfs == 0, "a state_dir that is a file: refused, none kept");

	world();
	ident_rc = -1;
	CHK(init(NULL, 6480, "127.0.0.1", sdir, NULL) == -1 && ident_inits == 1 && epoch_loads == 0,
		"the identity refused: refused before the hooks and the epoch");
	CHK(stat(sdir, &st) == 0 && S_ISDIR(st.st_mode) && (st.st_mode & 0777) == 0700 &&
		!strcmp(C.state_dir, sdir), "a missing state_dir is made, 0700, and kept");
	tmpfs = statfs(sdir, &sf) == 0 && ((unsigned int)sf.f_type == 0x01021994u ||
		(unsigned int)sf.f_type == 0x858458f6u);
	CHK(C.state_tmpfs == tmpfs, "tmpfs said as the test's own statfs reads it (%d)", tmpfs);

	world();
	cid_rc = -1;
	CHK(init(NULL, 6480, "127.0.0.1", sdir, NULL) == -1 && cid_inits == 1 && term_inits == 0 &&
		epoch_loads == 1 && carries == 0, "the cluster id refused: before the term; no legacy dir, no carry");
	world();
	term_rc = -1;
	CHK(init(NULL, 6480, "127.0.0.1", sdir, "/legacy") == -1 && term_inits == 1 && sync_inits == 0 &&
		carries == 1 && !strcmp(carry_name, PC_TERM_FILE),
		"the term refused: nothing after it; a legacy dir's term carried first (%s)", carry_name);

	world();
	cl_unicast = 0;
	C.mfd = 7;
	CHK(init("10.1.1.1", 6480, "127.0.0.1", NULL, NULL) == -1 && C.mfd == -1 && sends_init == 0,
		"multicast mode, a group that is not multicast: refused before any socket");
	CHK(C.mcast_dst.in4.sin_family == AF_INET && C.mcast_dst.in4.sin_port == htons(6480) &&
		C.pull_timeout_ms == 1500 && C.negative_ms == 250 && C.tombstone_ms == 60000 &&
		!memcmp(C.psk, psk, sizeof psk) && sync_term == 42,
		"the port, timeouts, key and the sync's term (42) were set first");
	world();
	cl_unicast = 0;
	CHK(init(NULL, 6480, "127.0.0.1", NULL, NULL) == -1 && sends_init == 0, "no group at all: refused");
	world();
	mesh_rc = -1;
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == -1 && mesh_starts == 1 && sends_init == 0,
		"unicast, the seeds not started: refused");
	world();
	CHK(init(NULL, 0, "nope", NULL, NULL) == -1 && sends_init == 0, "a bad advertise address: refused");
	world();
	targets_n = 0;
	CHK(init(NULL, 0, NULL, NULL, NULL) == -1 && sends_init == 0,
		"unicast, no advertise and no seed resolved: refused");

	printf("--- B: a unicast start on loopback\n");
	world();
	recovered = 5;
	have_psk_accept = 1;
	C.apply_threads_cfg = 3;
	C.join_held = 1;
	C.join_last_ms = 9;
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == 0, "starts");
	fl = C.fd >= 0 ? fcntl(C.fd, F_GETFL) : 0;
	CHK(C.fd >= 0 && (fl & O_NONBLOCK) && send_fd == C.fd && send_key == C.psk && accepts == 1 &&
		accept_key == psk_accept && C.rcvbuf > 0,
		"the cluster socket: non-blocking, handed to the send path with the key and the other secret");
	CHK(C.self_addr.in4.sin_addr.s_addr == htonl(0x7f000001u) && rpt_src == &C.self_addr &&
		wire_sets == 1 && wire_ip == htonl(0x7f000001u) && wire_port == 0,
		"this node is the advertise address; the receiver and the wire header told");
	CHK(C.mfd == -1 && lane_starts == 0, "unicast: no group socket; max_datagram 0: no lane");
	CHK(C.blfd >= 0 && bulk_inits == 1 && getsockopt(C.blfd, SOL_SOCKET, SO_ACCEPTCONN, &lst, &ll) == 0 &&
		lst == 1, "the bulk listener listens");
	CHK(C.role == PC_ROLE_JOINING && C.join_deadline_ms == now + JOIN_WAIT_MS && windows == 1 &&
		window_at == now && rands == 1 && C.join_tok == 0x5a5a5a5a5a5a5a5aull && C.join_held == 0 &&
		C.join_last_ms == 0 && C.enabled == 1 && C.st.enabled == 1,
		"joining: the deadline %d ms out, the founding window open, a random token, enabled",
		JOIN_WAIT_MS);
	CHK(C.reconcile_on == 1 && C.rec_hold == 1 && C.rec_tick == 77 && C.recon.death_mono == 4321,
		"it came back holding records: the reconcile armed and held");
	CHK(applies == 1 && apply_threads_asked == 3 && rp_takes == 0 && C.ap.clock == cl_now_ms,
		"3 apply threads: the rings made, the pushes left to them");

	world();
	C.apply_threads_cfg = 3;
	apply_n = -1;
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == 0 && applies == 1 && rp_takes == 1 &&
		C.reconcile_on == 0 && C.rec_hold == 0 && accepts == 0,
		"no memory for the rings: the receiver takes the pushes; nothing recovered, no reconcile");
	world();
	C.apply_threads_cfg = 1;
	CHK(init(NULL, 0, NULL, NULL, NULL) == 0 && applies == 0 && rp_takes == -1 &&
		C.self_addr.in4.sin_addr.s_addr == htonl(0x7f000001u),
		"1 apply thread: inline, no rings; no advertise: the route toward the seed picks 127.0.0.1");
	world();
	cl_max_dgram = 1200;
	cl_lane_port = 9000;
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == 0 && lane_starts == 1,
		"unicast with max_datagram: the frame lane starts");
	world();
	cl_max_dgram = 1200;
	cl_lane_port = 9000;
	lane_rc = -1;
	lane_fd = -1;
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == -1 && lane_starts == 1 && lane_fd >= 0 && C.fd == -1 &&
		fcntl(lane_fd, F_GETFD) == -1 && errno == EBADF,
		"the frame lane refused after the cluster socket opened: refused, and the socket closed");
	lane_rc = 0;

	printf("--- C: the test hooks\n");
	world();
	self_entries_bias = 9;
	self_gap_no_copies = 1;
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == 0 && flags_set() == 0 && self_entries_bias == 0 &&
		self_gap_no_copies == 0 && acks_stuck_ms == 0 && epoch_maxes == 0 && epoch_loads == 1,
		"none set: no flag, the bias and gap flag cleared, the epoch loaded, its max kept");
	world();
	snprintf(ev, sizeof ev, "%d", PC_CL_EPOCH_MAX + 2);
	setenv("PERFCACHED_TEST_EPOCH_MAX", ev, 1);
	setenv("PERFCACHED_TEST_ENTRIES_BIAS", "7", 1);
	setenv("PERFCACHED_TEST_NO_RESPMAP", "", 1);
	setenv("PERFCACHED_TEST_NO_AUTOSCALE", "1", 1);
	setenv("PERFCACHED_TEST_FREEZE_MARKS", "1", 1);
	setenv("PERFCACHED_TEST_ACKS_STUCK_MS", "1234", 1);
	setenv("PERFCACHED_TEST_GAP_NO_COPIES", "0", 1);
	setenv("PERFCACHED_TEST_NO_ACKS", "1", 1);
	setenv("PERFCACHED_TEST_AUTOSCALE_DEAF", "1", 1);
	setenv("PERFCACHED_TEST_NO_PROMOTE", "1", 1);
	setenv("PERFCACHED_TEST_RECONCILE", "1", 1);
	setenv("PERFCACHED_TEST_SURVIVOR_WAIT_MS", "55", 1);
	setenv("PERFCACHED_TEST_RECONCILE_WALK_WAIT_MS", "66", 1);
	setenv("PERFCACHED_TEST_BOOT_DELAY_MS", "77", 1);
	setenv("PERFCACHED_TEST_MIG_SCAN_RECS", "88", 1);
	setenv("PERFCACHED_TEST_WALK_NOMEM_MS", "500", 1);
	setenv("PERFCACHED_TEST_NO_HOLDQ", "1", 1);
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == 0 && flags_set() == 8,
		"each presence hook sets its flag (an empty value too): %d of 8", flags_set());
	CHK(epoch_maxes == 1 && epoch_max_v == PC_CL_EPOCH_MAX + 2 && epoch_loads == 1 && self_entries_bias == 7 &&
		acks_stuck_ms == 1234 && self_gap_no_copies == 1,
		"the epoch max raised by 2, the bias 7, acks stuck 1234 ms, the gap flag on any value");
	CHK(self_survivor_wait_ms == 55 && self_recon_walk_wait_ms == 66 && self_boot_delay_ms == 77 &&
		self_mig_scan_recs == 88 && self_walk_nomem_until == now + 500,
		"the waits 55/66/77 ms, 88 scan records, walks failing until now + 500 ms");
	world();
	snprintf(ev, sizeof ev, "%d", PC_CL_EPOCH_MAX);
	setenv("PERFCACHED_TEST_EPOCH_MAX", ev, 1);
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == 0 && epoch_maxes == 0, "an epoch max of the build's own: ignored");
	snprintf(ev, sizeof ev, "%d", PC_CL_EPOCH_MIN - 1);
	setenv("PERFCACHED_TEST_EPOCH_MAX", ev, 1);
	world();
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == 0 && epoch_maxes == 0, "below the oldest: ignored");
	setenv("PERFCACHED_TEST_EPOCH_MAX", "256", 1);
	world();
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == 0 && epoch_maxes == 0, "above a byte (256): ignored");
	hooks_clear();
	world();
	CHK(init(NULL, 0, "127.0.0.1", NULL, NULL) == 0 && flags_set() == 8 && self_entries_bias == 0 &&
		self_gap_no_copies == 0 && acks_stuck_ms == 1234,
		"unset again: the presence flags and acks stuck stay, the bias and gap flag are re-read");

	world();
	rmdir(sdir);
	unlink(afile);
	rmdir(base);
	printf("%s (%d failure%s)\n", fails ? "FAIL" : "PASS", fails, fails == 1 ? "" : "s");
	return fails ? 1 : 0;
}

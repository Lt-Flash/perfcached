/* clforeigntest.c - the cluster id at the door (clforeign.c): cid_admit's table (no id, same, zero,
 * provisional, foreign), the id heard while id-less, following a yielded master, the foreign list's
 * bound and expiry, the last-refused stamps and cid_follow_foreign. */
#include <arpa/inet.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#include "compat/dprint.h"
#include "cluster.h"
#include "clcid.h"
#include "clmsg.h"
#include "clwire.h"
#include "logrl.h"
#include "pcaddr.h"
#include "clstate.h"
#include "clforeign.h"
#include "clhint.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: C, the clock, this node's id, the join and mesh calls, the log -------- */
struct cl_state cl_C;
int cl_unicast;
__thread const unsigned char *rx_hdr;
static long long now = 1000000;
static int my_state;
static unsigned char my_cid[16];
static int n_drop, n_join, n_mesh, mesh_type, mesh_trial;
int compat_log_level = L_ERR;

long long cl_now_ms(void) { return now; }
int addr_eq(const pc_addr *a, const pc_addr *b) { return pc_addr_eq(a, b); }
int clwire_cid(unsigned char out[CLWIRE_CID_LEN]) { memcpy(out, my_cid, 16); return my_state; }
int pc_cid_get(unsigned char out[16]) { memcpy(out, my_cid, 16); return my_state; }
void pc_cid_drop(void) { n_drop++; }
const char *pc_cid_state_name(int state) { return state == 2 ? "established" : state ? "provisional" : "none"; }
void join_again(const pc_addr *to) { (void)to; n_join++; }
void mesh_note(const pc_addr *from, int type, int trial) { (void)from; n_mesh++; mesh_type = type; mesh_trial = trial; }
int pc_logrl_ok(int reason, const pc_addr *src) { (void)reason; (void)src; return 1; }

void pc_cid_str(const unsigned char cid[16], char out[37])
{
	int i;

	out[0] = 0;
	if (cid)
		for (i = 0; i < 16; i++)
			sprintf(out + 2 * i, "%02x", cid[i]);
}

void compat_log(int level, const char *tag, const char *fmt, ...)
{
	(void)level; (void)tag; (void)fmt;
}

static unsigned char hdr[HDR_LEN];

/* a header carrying cluster id @fill (16 bytes of it, 0 = the zero id) and @flags */
static const unsigned char *frame(int fill, int flags)
{
	memset(hdr, 0, sizeof hdr);
	memset(CLWIRE_HDR_CID(hdr), fill, 16);
	hdr[CLWIRE_FLAGS_OFF] = (unsigned char)flags;
	return hdr;
}

static pc_addr addr(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

static char ids[20 * 37], addrs[20][24];
static long long ago[20];
static unsigned long long frames[20];

int main(void)
{
	static const int authority[] = { M_MASTER_ALIVE, M_CLMAP, M_ASSIGN, M_JOIN_REJ, M_JOIN_WAIT, M_CLSYNC,
		M_CLSYNC_ACK, M_DEMOTE, M_FLEETSTOP, M_COL_SET, M_STATS_RESET, M_ALERT_RELAY };
	pc_addr a11 = addr(11), a12 = addr(12), a13 = addr(13), x;
	unsigned long long fseen;
	const char *stname;
	char info[37];
	int i, ok, n;

	/* ---- A: no id yet - everything admitted; a live member's beat records its id */
	my_state = CLWIRE_CID_NONE;
	CHK(cid_admit(frame(0x77, 0), M_MIGRATE, &a11) == 1 && cid_heard_ms == 0,
		"A: no id: a data frame admitted, its id not recorded (not a beat)");
	CHK(cid_admit(frame(0, 0), M_ALIVE, &a11) == 1 && cid_heard_ms == 0, "A: a beat with the zero id: not recorded");
	CHK(cid_admit(frame(0x77, 0), M_MASTER_ALIVE, &a11) == 1 && cid_heard_ms == now && cid_heard[0] == 0x77 &&
		cid_heard[15] == 0x77, "A: a master's beat with an id: admitted, the id heard (77..) at now");

	/* ---- B, C: the same id; the zero id is data, never authority */
	my_state = CLWIRE_CID_ESTABLISHED;
	memset(my_cid, 0x55, 16);
	CHK(cid_admit(frame(0x55, 0), M_CLMAP, &a11) == 1, "B: our own id: even a map admitted");
	ok = cid_admit(frame(0, 0), M_MIGRATE, &a11) && cid_admit(frame(0, 0), M_ALIVE, &a11);
	CHK(ok, "C: the zero id: data frames and a member's beat admitted");
	for (i = 0, ok = 1; i < (int)(sizeof authority / sizeof authority[0]); i++)
		ok &= cid_admit(frame(0, 0), authority[i], &a11) == 0;
	CHK(ok, "C: the zero id: none of the 12 authority kinds admitted");
	pc_cluster_cid_info(info, &stname, &fseen);
	CHK(fseen == 0 && !strcmp(stname, "established") && !strncmp(info, "5555", 4),
		"C: none of that counts as foreign (%llu); the id shown 5555..", fseen);

	/* ---- D: provisional and not yet a member - a foreign master's beat is heard (cold start) */
	my_state = CLWIRE_CID_PROVISIONAL;
	C.role = 0;
	CHK(cid_admit(frame(0x66, 0), M_MASTER_ALIVE, &a12) == 1, "D: provisional non-member: a foreign master admitted");
	CHK(cid_admit(frame(0x66, 0), M_ALIVE, &a12) == 0 && frx_since(&a12, now),
		"D: ... a foreign member's beat refused, its sender stamped");
	n = pc_cluster_foreign_list(ids, 20, addrs, ago, frames, 20);
	CHK(n == 0, "D: a provisional node lists no foreign cluster (only established ones do)");

	/* ---- E: a provisional member whose master yielded to another cluster follows it */
	C.role = PC_ROLE_MEMBER;
	C.master_addr = a11;
	C.master_id = 4;
	C.master_seen_ms = now;
	CHK(cid_admit(frame(0x66, 0), M_ALIVE, &a12) == 0 && n_drop == 0 && n_join == 0,
		"E: a foreign beat from someone else: refused, nothing followed");
	CHK(cid_admit(frame(0x66, 0), M_MASTER_ALIVE, &a11) == 0 && n_drop == 1 && n_join == 1 && C.master_id == 0 &&
		C.master_seen_ms == 0, "E: our master's beat under another id: id dropped, master forgotten, re-joined");
	CHK(cid_admit(frame(0x66, 0), M_CLMAP, &a11) == 0 && n_drop == 1, "E: its map is not a beat: refused, not followed");

	/* ---- F: established, a foreign established cluster - refused, listed, counted */
	my_state = CLWIRE_CID_ESTABLISHED;
	pc_cluster_cid_info(info, &stname, &fseen);
	CHK(cid_admit(frame(0x99, 0), M_ALIVE, &a13) == 0 && frx_since(&a13, now), "F: a foreign beat: refused, stamped");
	n = pc_cluster_foreign_list(ids, 20, addrs, ago, frames, 20);
	CHK(n == 1 && !strncmp(ids, "9999", 4) && !strcmp(addrs[0], "10.0.0.13:6480") && frames[0] == 1 && ago[0] == 0,
		"F: listed: cluster 9999.. from 10.0.0.13:6480, 1 frame");
	now += 1000;
	x = addr(14);
	cid_admit(frame(0x99, 0), M_MIGRATE, &x);
	n = pc_cluster_foreign_list(ids, 20, addrs, ago, frames, 20);
	CHK(n == 1 && frames[0] == 2 && !strcmp(addrs[0], "10.0.0.14:6480") && ago[0] == 0,
		"F: the same cluster from another sender: one entry, 2 frames, the last sender kept");
	{
		unsigned long long f2;

		pc_cluster_cid_info(info, &stname, &f2);
		CHK(f2 == fseen + 2, "F: foreign_seen counts both (%llu)", f2 - fseen);
	}
	n_mesh = 0;
	CHK(cid_admit(frame(0x98, CLWIRE_F_PROVISIONAL), M_ALIVE, &a12) == 0 && n_mesh == 0 &&
		pc_cluster_foreign_list(ids, 20, addrs, ago, frames, 20) == 1,
		"F: a provisional foreigner: refused, not listed, no mesh note outside unicast");
	cl_unicast = 1;
	CHK(cid_admit(frame(0x98, CLWIRE_F_PROVISIONAL), M_JOIN_REQ, &a12) == 0 && n_mesh == 1 &&
		mesh_type == M_JOIN_REQ && mesh_trial == 1, "F: unicast: a provisional founder still goes to the mesh (trial)");
	now += 1000;
	cid_admit(frame(0x97, 0), M_ALIVE, &a12);
	CHK(n_mesh == 1, "F: unicast: an established foreigner never does");
	cl_unicast = 0;

	/* ---- G: the list's expiry and bound */
	now += 5 * 60 * 1000 - 1;
	n = pc_cluster_foreign_list(ids, 20, addrs, ago, frames, 20);
	CHK(n == 1 && ago[0] == 5 * 60 * 1000 - 1, "G: 0x97 heard 5 min - 1 ms ago: still listed, 0x99 is not");
	now += 1;
	CHK(pc_cluster_foreign_list(ids, 20, addrs, ago, frames, 20) == 0, "G: 5 min: nothing listed");
	cid_admit(frame(0x99, 0), M_ALIVE, &a13);
	n = pc_cluster_foreign_list(ids, 20, addrs, ago, frames, 20);
	CHK(n == 1 && frames[0] == 1, "G: 0x99 back after the window: a new episode, 1 frame");
	for (i = 0; i < 16; i++) {
		now += 10;
		cid_admit(frame(0xA0 + i, 0), M_ALIVE, &a13);
	}
	n = pc_cluster_foreign_list(ids, 20, addrs, ago, frames, 20);
	for (i = 0, ok = 1; i < n; i++)
		ok &= strncmp(ids + i * 37, "9999", 4) != 0;
	CHK(n == 16 && ok, "G: 16 kept: the last two heard took the stalest slots (0x97's, then 0x99's) - %d", n);
	CHK(pc_cluster_foreign_list(ids, 3, addrs, ago, frames, 20) == 3 &&
		pc_cluster_foreign_list(ids, 20, addrs, ago, frames, 2) == 2, "G: either cap bounds the list");

	/* ---- H: frx_since */
	x = addr(15);
	CHK(frx_since(&a13, now) && !frx_since(&a13, now + 1) && !frx_since(&x, 0),
		"H: stamped at now: since now yes, since now+1 no; a sender never refused: no");

	/* ---- I: cid_follow_foreign - drop a provisional id only for another cluster */
	n_drop = 0;
	rx_hdr = NULL;
	my_state = CLWIRE_CID_PROVISIONAL;
	cid_follow_foreign();
	CHK(n_drop == 0, "I: no datagram being dispatched: nothing");
	rx_hdr = frame(0x55, 0);
	cid_follow_foreign();
	CHK(n_drop == 0, "I: joining inside our own (provisional) cluster: the id kept");
	rx_hdr = frame(0x44, 0);
	cid_follow_foreign();
	CHK(n_drop == 1, "I: joining another cluster while provisional: the id dropped");
	my_state = CLWIRE_CID_ESTABLISHED;
	cid_follow_foreign();
	CHK(n_drop == 1, "I: an established id is never dropped");

	printf("clforeigntest: %s\n", fails ? "FAILED" : "passed");
	return fails ? 1 : 0;
}

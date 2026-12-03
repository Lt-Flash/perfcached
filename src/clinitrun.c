/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clinitrun.c - the cluster plane's start: the sockets, the identity and state dir, the test
 * hooks and every module's setup, on the main thread before any cluster thread starts. */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/vfs.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <sodium.h>

/* statfs.f_type is int on 32-bit targets: compare the low 32 bits as unsigned, against our own
 * U-suffixed constants, so the tmpfs test is no signed/unsigned mismatch */
#define PC_TMPFS_MAGIC 0x01021994u
#define PC_RAMFS_MAGIC 0x858458f6u

#include "compat/dprint.h"
#include "compat/timer.h"
#include "core/pcache_arena.h"
#include "clrpt.h"
#include "clterm.h"
#include "recover.h"
#include "clrp.h"
#include "wal.h"                     /* PC_WAL_SHED_*, pc_wal_on_shed() */
#include "clcid.h"                   /* the cluster id */
#include "clmesh.h"                  /* discovery = unicast */
#include "clfound.h"
#include "clane.h"                   /* the frame lane */
#include "clepoch.h"                     /* the wire epoch */
#include "clsend.h"                  /* the send path */
#include "clps.h"                    /* the pub/sub relay plane */
#include "clrecv.h"                  /* replication receive/apply */
#include "clstate.h"
#include "clident.h"
#include "clrecwalk.h"

/* a refusal after the sockets opened: neither is left behind */
static int init_refused(void)
{
	if (C.mfd >= 0)
		close(C.mfd);
	if (C.fd >= 0)
		close(C.fd);
	C.mfd = C.fd = -1;
	return -1;
}

int pc_cluster_init(const char *mcast_addr, int mcast_port,
		const char *advertise, const uint8_t psk[PC_NOISE_KEYLEN],
		int pull_timeout_ms, int negative_ms, int tombstone_ms,
		const char *state_dir, const char *legacy_dir, int max_pending)
{
	/* the WAL takes this node out of service if it starts discarding
	 * acknowledged writes - see pc_node_wal_shed() */
	pc_wal_on_shed(pc_node_wal_shed);
	pc_wal_on_heal(pc_node_wal_heal);

	pc_addr sa;
	struct in_addr self_ip;
	struct ip_mreqn mreq;
	int one = 1;

	memset(&C.st, 0, sizeof C.st);
	/* patterns the peers hold; fixed buckets, read without a lock */
	clps_init();
	clps_idle_fn = pcache_arena_flush_if_asked;
	/* the parked-request table: sized ONCE, clamped not refused (the slot index rides in
	 * the request id), never resized - clpend_find() hands out raw pointers into it */
	clpush_init(&C.wp, PC_CL_MAXPEER, MIG_GHDR, MIG_GATHER_CAP,
		REPL_GROUP_FLUSH_BYTES, REPL_FLUSH_MS);
	if (!clpend_init(&C.pd, max_pending)) {
		LM_ERR("cluster: cannot allocate %d parked-request slots\n",
			max_pending);
		return -1;
	}
	if (max_pending > 0 && C.pd.cap != max_pending)
		LM_WARN("cluster: max_pending %d clamped to %d - the slot index "
			"rides in the request id\n", max_pending, C.pd.cap);
	/* an unusable state_dir refuses startup: a node silently running ephemeral would present
	 * as new after every restart.  Created 0700 (it holds the node's name) */
	C.state_dir[0] = 0;
	C.state_tmpfs = 0;
	if (state_dir && *state_dir) {
		struct statfs sf;
		struct stat st;

		if (stat(state_dir, &st) != 0) {
			if (mkdir(state_dir, 0700) != 0) {
				LM_CRIT("cluster: state_dir %s is unusable: %s "
					"- refusing to start\n", state_dir,
					strerror(errno));
				return -1;
			}
		} else if (!S_ISDIR(st.st_mode)) {
			LM_CRIT("cluster: state_dir %s is not a directory - "
				"refusing to start\n", state_dir);
			return -1;
		}
		if (access(state_dir, W_OK) != 0) {
			LM_CRIT("cluster: state_dir %s is not writable: %s - "
				"refusing to start\n", state_dir, strerror(errno));
			return -1;
		}
		snprintf(C.state_dir, sizeof C.state_dir, "%s", state_dir);
		if (statfs(state_dir, &sf) == 0 &&
		        ((unsigned int)sf.f_type == PC_TMPFS_MAGIC ||
		         (unsigned int)sf.f_type == PC_RAMFS_MAGIC)) {
			C.state_tmpfs = 1;
			LM_WARN("cluster: state_dir %s is on tmpfs - identity "
				"and mastership term survive a daemon restart "
				"but NOT a host restart; after a reboot this "
				"node presents as new\n", state_dir);
		}
	}
	if (identity_init(state_dir, legacy_dir) != 0)
		return -1;
	/* the newest epoch this build speaks (the suites raise it to
	 * prove a commit), then the committed epoch a clean stop left */
	{
		const char *e = getenv("PERFCACHED_TEST_EPOCH_MAX");
		int v = e ? atoi(e) : 0;

		if (v >= PC_CL_EPOCH_MIN && v <= 255 && v != PC_CL_EPOCH_MAX) {
			epoch_set_max(v);
			LM_WARN("cluster: PERFCACHED_TEST_EPOCH_MAX=%d - this build "
				"CLAIMS to speak wire epochs %d..%d (a test flag; the "
				"codecs are those of %d)\n", v, PC_CL_EPOCH_MIN, v,
				PC_CL_EPOCH);
		}
		epoch_load();
	}
	{
		const char *e = getenv("PERFCACHED_TEST_ENTRIES_BIAS");

		self_entries_bias = e ? (unsigned int)atoi(e) : 0;
		if (self_entries_bias)
			LM_WARN("cluster: PERFCACHED_TEST_ENTRIES_BIAS=%u - this node CLAIMS "
				"that many more records to its peers (a test flag)\n",
				self_entries_bias);
	}
	if (getenv("PERFCACHED_TEST_NO_RESPMAP")) {
		self_no_respmap = 1;
		LM_WARN("cluster: PERFCACHED_TEST_NO_RESPMAP - this member does not "
			"announce the runtime RESP map (a test flag): the fleet "
			"refuses map/unmap while it is a member\n");
	}
	if (getenv("PERFCACHED_TEST_NO_AUTOSCALE")) {
		self_no_autoscale = 1;
		LM_WARN("cluster: PERFCACHED_TEST_NO_AUTOSCALE - this member does "
			"not take the fleet's autoscale modes (a test flag): the "
			"fleet refuses the autoscale verb while it is a member\n");
	}
	if (getenv("PERFCACHED_TEST_FREEZE_MARKS")) {
		self_freeze_marks = 1;
		LM_WARN("cluster: PERFCACHED_TEST_FREEZE_MARKS - this member "
			"announces each space's first mark for ever (a test flag): "
			"the fleet keeps for it every delete since\n");
	}
	if (getenv("PERFCACHED_TEST_ACKS_STUCK_MS"))
		acks_stuck_ms = atoll(getenv("PERFCACHED_TEST_ACKS_STUCK_MS"));
	self_gap_no_copies = getenv("PERFCACHED_TEST_GAP_NO_COPIES") != NULL;
	if (getenv("PERFCACHED_TEST_NO_ACKS")) {
		self_no_acks = 1;
		LM_WARN("cluster: PERFCACHED_TEST_NO_ACKS - this member announces "
			"no watermarks (a test flag): the fleet's origins forget "
			"nothing by marks while it is a member\n");
	}
	if (getenv("PERFCACHED_TEST_AUTOSCALE_DEAF")) {
		self_as_deaf = 1;
		LM_WARN("cluster: PERFCACHED_TEST_AUTOSCALE_DEAF - this member "
			"ignores the fleet's autoscale modes (a test flag)\n");
	}
	if (getenv("PERFCACHED_TEST_NO_PROMOTE")) {
		self_no_promote = 1;
		LM_WARN("cluster: PERFCACHED_TEST_NO_PROMOTE - this member never "
			"takes mastership (a test flag)\n");
	}
	if (getenv("PERFCACHED_TEST_RECONCILE")) {
		self_test_reconcile = 1;
		LM_WARN("cluster: PERFCACHED_TEST_RECONCILE - a restart's or a "
			"floor's records are ruled on one by one instead of taken "
			"whole from a survivor (a test flag)\n");
	}
	if (getenv("PERFCACHED_TEST_SURVIVOR_WAIT_MS")) {
		self_survivor_wait_ms = atoi(getenv("PERFCACHED_TEST_SURVIVOR_WAIT_MS"));
		LM_WARN("cluster: PERFCACHED_TEST_SURVIVOR_WAIT_MS - a rejoin's survivor is "
			"picked no sooner than %d ms after the first ask (a test flag)\n",
			self_survivor_wait_ms);
	}
	if (getenv("PERFCACHED_TEST_RECONCILE_WALK_WAIT_MS")) {
		self_recon_walk_wait_ms = atoi(getenv("PERFCACHED_TEST_RECONCILE_WALK_WAIT_MS"));
		LM_WARN("cluster: PERFCACHED_TEST_RECONCILE_WALK_WAIT_MS - a narrowed "
			"reconcile pass waits %d ms before it walks (a test flag)\n",
			self_recon_walk_wait_ms);
	}
	if (getenv("PERFCACHED_TEST_BOOT_DELAY_MS")) {
		self_boot_delay_ms = atoi(getenv("PERFCACHED_TEST_BOOT_DELAY_MS"));
		LM_WARN("cluster: PERFCACHED_TEST_BOOT_DELAY_MS - this node's first "
			"bootstrap pull waits %d ms (a test flag)\n",
			self_boot_delay_ms);
	}
	if (getenv("PERFCACHED_TEST_MIG_SCAN_RECS")) {
		self_mig_scan_recs = (unsigned int)atoi(getenv("PERFCACHED_TEST_MIG_SCAN_RECS"));
		LM_WARN("cluster: PERFCACHED_TEST_MIG_SCAN_RECS - a migration walk stops after "
			"%u records, as at its deadline (a test flag)\n", self_mig_scan_recs);
	}
	if (getenv("PERFCACHED_TEST_WALK_NOMEM_MS")) {
		int ms = atoi(getenv("PERFCACHED_TEST_WALK_NOMEM_MS"));

		self_walk_nomem_until = cl_now_ms() + ms;
		LM_WARN("cluster: PERFCACHED_TEST_WALK_NOMEM_MS - the sweep and migration walks "
			"fail for the first %d ms (a test flag)\n", ms);
	}
	if (getenv("PERFCACHED_TEST_NO_HOLDQ")) {
		self_no_holdq = 1;
		LM_WARN("cluster: PERFCACHED_TEST_NO_HOLDQ - this member does not "
			"answer hold-checks (a test flag): the fleet's reconcile "
			"asks with pulls while it is a member\n");
	}
	/* the term must outlive any map somebody could still believe: an unreadable term refuses
	 * startup, since forgetting one reissues it with different content */
	/* a term persisted in the legacy (WAL) directory moves over once: a reset term is an
	 * election hazard */
	if (legacy_dir && state_dir && *state_dir)
		carry_file(legacy_dir, state_dir, PC_TERM_FILE);
	/* the cluster id, before anything is sealed */
	if (pc_cid_init(state_dir, pc_cid_pin) != 0)
		return -1;
	if (pc_term_init(state_dir) != 0) {
		LM_CRIT("cluster: %s/" PC_TERM_FILE " does not validate - "
			"refusing to start rather than risk reissuing a term "
			"someone has already seen.  Restore the file, or delete "
			"it to start the term from 0\n",
			state_dir ? state_dir : "(none)");
		return -1;
	}
	/* the reconcile arms only when this node came back holding data */
	pc_clhist_init(&C.hist);
	pc_clsync_init(&C.sync, pc_term_current(), 0);
	C.reconcile_on = pc_recovered_records() > 0;
	C.rec_rebuild = 0;                 /* a restart's pass */
	C.rec_floored = 0;
	C.rec_tick = get_ticks();
	C.rec_hold = C.reconcile_on;
	C.rec_col = 0;
	C.rec_cursor = 0;
	C.recon.witness = 0;
	C.recon.death_mono = reconcile_death_mono();
	if (pc_term_durable() || !(state_dir && *state_dir))
		LM_NOTICE("cluster: mastership term %u (%s)\n", pc_term_current(),
			pc_term_durable() ? "persisted"
			: "EPHEMERAL - nothing persisted here, so nothing to "
			  "contradict either");
	else
		LM_ERR("cluster: mastership term %u (NOT persisted - %s refused "
			"it: %s)\n", pc_term_current(), state_dir,
			strerror(pc_term_store_errno()));
	memcpy(C.psk, psk, PC_NOISE_KEYLEN);
	C.pull_timeout_ms = pull_timeout_ms;
	C.negative_ms = negative_ms;
	C.tombstone_ms = tombstone_ms;

	/* the port is the cluster port in both modes (the bulk listener and
	 * pc_cluster_port() read it here); the group only in multicast */
	memset(&C.mcast_dst, 0, sizeof C.mcast_dst);
	C.mcast_dst.in4.sin_family = AF_INET;
	C.mcast_dst.in4.sin_port = htons((uint16_t)mcast_port);
	C.mfd = -1;
	if (cl_unicast) {
		/* seeds resolved before anything is sent */
		if (clmesh_start(cl_seeds, mcast_port) != 0)
			return -1;
	} else if (!mcast_addr ||
	        inet_pton(AF_INET, mcast_addr, &C.mcast_dst.in4.sin_addr) != 1 ||
	        !IN_MULTICAST(ntohl(C.mcast_dst.in4.sin_addr.s_addr))) {
		LM_ERR("cluster: '%s' is not a multicast group\n",
			mcast_addr ? mcast_addr : "");
		return -1;
	}

	/* the advertised unicast address: configured, or the interface a
	 * route lookup toward the group picks (the UDP-connect trick) */
	if (advertise) {
		if (inet_pton(AF_INET, advertise, &self_ip) != 1) {
			LM_ERR("cluster: bad advertise address %s\n", advertise);
			return -1;
		}
	} else {
		pc_addr probe_sa, toward = C.mcast_dst;
		socklen_t sl = sizeof probe_sa;
		int pfd;

		/* unicast has no group to route toward - a seed */
		if (cl_unicast && clmesh_targets(&toward, 1, NULL, 0) != 1) {
			LM_ERR("cluster: discovery = unicast and no seed resolved "
				"- cannot auto-detect the advertise address; set "
				"advertise = <ip>\n");
			return -1;
		}
		pfd = socket(AF_INET, SOCK_DGRAM, 0);
		if (pfd < 0)
			return -1;
		if (connect(pfd, (struct sockaddr *)&toward,
		        sizeof toward) != 0 ||
		        getsockname(pfd, (struct sockaddr *)&probe_sa, &sl) != 0) {
			LM_ERR("cluster: cannot auto-detect the advertise "
				"address (%s) - set advertise = <ip>\n",
				strerror(errno));
			close(pfd);
			return -1;
		}
		close(pfd);
		self_ip = probe_sa.in4.sin_addr;
	}

	/* the unicast socket: the data plane, and the source address every
	 * peer learns us by */
	C.fd = socket(AF_INET, SOCK_DGRAM, 0);
	if (C.fd < 0)
		return -1;
	clsend_init(C.fd, C.psk, NULL);        /* the socket and key, once */
	if (have_psk_accept)
		clsend_set_accept(psk_accept);
	{
		/* a dropped forward is a refused client write (forwards never retry): force the
		 * buffer past rmem_max where allowed, read it back, and warn if it was clamped */
		int rb = PC_CLUSTER_RCVBUF, got = 0;
		socklen_t gl = sizeof got;

#ifdef SO_RCVBUFFORCE
		if (setsockopt(C.fd, SOL_SOCKET, SO_RCVBUFFORCE, &rb,
		        sizeof rb) != 0)
#endif
			setsockopt(C.fd, SOL_SOCKET, SO_RCVBUF, &rb, sizeof rb);
		/* per-socket drop counts: host-wide RcvbufErrors
		 * would mix in any other daemon on the host */
		{
			int on = 1;

			setsockopt(C.fd, SOL_SOCKET, SO_RXQ_OVFL, &on, sizeof on);
		}
		if (getsockopt(C.fd, SOL_SOCKET, SO_RCVBUF, &got, &gl) == 0) {
			/* the kernel reports twice the usable payload budget */
			C.rcvbuf = got;
			if ((long long)got < 2LL * rb)
				LM_WARN("cluster: receive buffer is %d KB, asked "
					"for %d KB - the kernel clamped it to "
					"net.core.rmem_max.  Bursts of large "
					"forwards WILL be dropped and their "
					"writes refused; raise "
					"net.core.rmem_max to at least %d or "
					"grant CAP_NET_ADMIN\n",
					got / 2 / 1024, rb / 1024, rb);
		}
	}
	/* the mcast rx socket shares this port, so both need REUSEADDR; SO_REUSEPORT is
	 * deliberately unset - it lets a stray daemon join a live port unnoticed */
	setsockopt(C.fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
	memset(&sa, 0, sizeof sa);
	sa.in4.sin_family = AF_INET;
	sa.in4.sin_port = htons((uint16_t)mcast_port);
	sa.in4.sin_addr = self_ip;
	if (bind(C.fd, &sa.sa, pc_addr_len(&sa)) != 0) {
		LM_ERR("cluster: cannot bind %s:%d (%s)\n",
			inet_ntoa(self_ip), mcast_port, strerror(errno));
		return init_refused();
	}
	C.self_addr = sa;
	clrpt_set_source(&C.self_addr);    /* the receiver gates on our host */
	clwire_set_self(sa.in4.sin_addr.s_addr, (uint16_t)mcast_port);
	fcntl(C.fd, F_SETFL, O_NONBLOCK);
	/* unicast mode carries frames over max_datagram on the
	 * TCP frame lane - nothing fragments */
	if (cl_unicast && cl_max_dgram > 0) {
		if (clane_start(&C.self_addr, cl_lane_port - mcast_port) != 0)
			return init_refused();
		clsend_set_lane(clane_send, (size_t)cl_max_dgram, clane_forced);
		LM_NOTICE("cluster: frames over %d bytes go by the TCP frame lane "
			"(port %d)\n", cl_max_dgram, cl_lane_port);
	}
	/* multicast SENDS leave the unicast socket, so peers learn our
	 * unicast address from the datagram source itself */
	if (!cl_unicast) {
		unsigned char ttl = (unsigned char)pc_mcast_ttl, loop = 1;

		/* 1 by default - no router forwards it; more lets a
		 * multicast router carry the cluster plane across segments */
		setsockopt(C.fd, IPPROTO_IP, IP_MULTICAST_TTL, &ttl,
			sizeof ttl);
		if (pc_mcast_ttl > 1)
			LM_NOTICE("cluster: multicast TTL %d - the group may be "
				"routed beyond this segment; the unicast planes "
				"(cluster, relay, bulk ports to every advertise "
				"address) must route too\n", pc_mcast_ttl);
		setsockopt(C.fd, IPPROTO_IP, IP_MULTICAST_LOOP, &loop,
			sizeof loop);
		memset(&mreq, 0, sizeof mreq);
		mreq.imr_address = self_ip;
		setsockopt(C.fd, IPPROTO_IP, IP_MULTICAST_IF, &mreq,
			sizeof mreq);
	}

	/* the multicast rx socket, ANY:port + membership; none in unicast mode, where every
	 * control frame arrives on C.fd */
	if (cl_unicast)
		goto group_done;
	C.mfd = socket(AF_INET, SOCK_DGRAM, 0);
	if (C.mfd < 0)
		return init_refused();
	setsockopt(C.mfd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof one);
	setsockopt(C.mfd, SOL_SOCKET, SO_RXQ_OVFL, &one, sizeof one);
#ifdef IP_PKTINFO
	/* each datagram's destination, so drain_one_fd takes only the
	 * group's here - see there */
	setsockopt(C.mfd, IPPROTO_IP, IP_PKTINFO, &one, sizeof one);
#endif
#ifdef IP_MULTICAST_ALL
	{
		int zero = 0;          /* the group it joined, not every one on the port */

		setsockopt(C.mfd, IPPROTO_IP, IP_MULTICAST_ALL, &zero, sizeof zero);
	}
#endif
	memset(&sa, 0, sizeof sa);
	sa.in4.sin_family = AF_INET;
	sa.in4.sin_port = htons((uint16_t)mcast_port);
	sa.in4.sin_addr.s_addr = htonl(INADDR_ANY);
	if (bind(C.mfd, &sa.sa, pc_addr_len(&sa)) != 0) {
		LM_ERR("cluster: cannot bind multicast rx port %d (%s)\n",
			mcast_port, strerror(errno));
		return init_refused();
	}
	memset(&mreq, 0, sizeof mreq);
	mreq.imr_multiaddr = C.mcast_dst.in4.sin_addr;
	mreq.imr_address = self_ip;
	if (setsockopt(C.mfd, IPPROTO_IP, IP_ADD_MEMBERSHIP, &mreq,
	        sizeof mreq) != 0) {
		LM_ERR("cluster: cannot join group %s (%s)\n", mcast_addr,
			strerror(errno));
		return init_refused();
	}
	fcntl(C.mfd, F_SETFL, O_NONBLOCK);
group_done:

	/* the bulk TCP listener shares the cluster port number */
	clbulk_init(&C.bk);
	C.blfd = socket(AF_INET, SOCK_STREAM, 0);
	if (C.blfd >= 0) {
		int bone = 1;

		setsockopt(C.blfd, SOL_SOCKET, SO_REUSEADDR, &bone,
			sizeof bone);
		memset(&sa, 0, sizeof sa);
		sa.in4.sin_family = AF_INET;
		sa.in4.sin_port = htons((uint16_t)mcast_port);
		sa.in4.sin_addr = self_ip;
		if (bind(C.blfd, &sa.sa, pc_addr_len(&sa)) != 0 ||
		        listen(C.blfd, 8) != 0) {
			LM_WARN("cluster: bulk TCP listener unavailable "
				"(%s) - oversized migrations will drop\n",
				strerror(errno));
			close(C.blfd);
			C.blfd = -1;
		} else {
			fcntl(C.blfd, F_SETFL, O_NONBLOCK);
		}
	}

	/* start joining: the peer thread drives the FSM from here */
	C.role = PC_ROLE_JOINING;
	randombytes_buf(&C.join_tok, 8);
	C.join_deadline_ms = cl_now_ms() + JOIN_WAIT_MS;
	clfound_window_open(cl_now_ms());
	C.join_held = 0;
	C.join_last_ms = 0;
	C.st.enabled = 1;
	C.enabled = 1;
	/* the apply rings; 1 = apply inline on the receiver */
	if (C.apply_threads_cfg >= 2) {
		int n = clapply_init(&C.ap, C.apply_threads_cfg, apply_rec,
			ack_group, NULL);

		C.ap.clock = cl_now_ms;    /* busy_since_ms stamps at the take */
		C.ap.idle = pcache_arena_flush_if_asked;

		if (n < 0)
			LM_ERR("cluster: no memory for %d apply rings - "
				"applying on the receiver\n", C.apply_threads_cfg);
		else
			LM_NOTICE("cluster: replica apply sharded over %d "
				"threads by key hash\n", n);
		/* its apply threads keep the pushes, so peers keep the cluster socket */
		clrp_take(n < 1);
	}
	LM_NOTICE("cluster: automatic membership - %s %s:%d, "
		"advertising %s:%d, pull timeout %dms, negative %dms, "
		"tombstone %dms\n", cl_unicast ? "unicast (seeds), port" :
		"group", cl_unicast ? "*" : mcast_addr, mcast_port,
		inet_ntoa(self_ip), mcast_port, pull_timeout_ms,
		negative_ms, tombstone_ms);
	return 0;
}

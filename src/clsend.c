/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* clsend.c - the cluster plane's send path; see clsend.h. */
#include <sys/socket.h>

#include "clsend.h"
#include "clpeers.h"
#include "clwire.h"
#include "iostat.h"

static int send_fd = -1;
static const uint8_t *send_psk, *accept_psk;   /* accept_psk opens only */
static clsend_xmit_fn send_xmit;
static clsend_lane_fn lane_fn;
static clsend_forced_fn lane_forced;
static size_t lane_min;

void clsend_set_lane(clsend_lane_fn lane, size_t min, clsend_forced_fn forced)
{
	lane_min = min;
	lane_forced = forced;
	lane_fn = lane;
}

static int by_lane(const pc_addr *to, size_t len)
{
	return lane_fn && (len > lane_min || (lane_forced && lane_forced(to)));
}

int clsend_lanes(size_t n)
{
	return lane_fn && n > lane_min;
}

static long xmit_sendto(int fd, const void *buf, size_t n,
		const pc_addr *to)
{
	return (long)sendto(fd, buf, n, 0, &to->sa, pc_addr_len(to));
}

static long udp_xmit(const void *buf, size_t n, const pc_addr *to)
{
	long r = send_xmit(send_fd, buf, n, to);

	pc_iostat_udp_tx(PC_UDP_CLUSTER, 1, r >= 0);
	return r;
}

void clsend_init(int fd, const uint8_t *psk, clsend_xmit_fn xmit)
{
	send_fd = fd;
	send_psk = psk;
	send_xmit = xmit ? xmit : xmit_sendto;
}

void clsend_set_accept(const uint8_t *psk)
{
	accept_psk = psk;
}

int clsend_seal(const pc_addr *to, const unsigned char *pt,
		size_t n)
{
	unsigned char buf[HDR_LEN + MAX_DGRAM + 16];
	size_t len = clwire_seal(send_psk, pt, n, buf);

	if (!len)
		return -1;
	if (by_lane(to, len))
		return lane_fn(to, buf, len);
	return udp_xmit(buf, len, to) < 0 ? -1 : 0;
}

int clsend_seal_udp(const pc_addr *to, const unsigned char *pt,
		size_t n)
{
	unsigned char buf[HDR_LEN + MAX_DGRAM + 16];
	size_t len = clwire_seal(send_psk, pt, n, buf);

	if (!len)
		return -1;
	return udp_xmit(buf, len, to) < 0 ? -1 : 0;
}

int clsend_to_node(struct clpeers *pt, int node, const unsigned char *pt_,
		size_t n, long long now)
{
	struct peer *p = clpeers_by_id_live(pt, node, now);

	return p ? clsend_seal(&p->addr, pt_, n) : -1;
}

int clsend_live(struct clpeers *pt, const unsigned char *msg, size_t n,
		long long now)
{
	int i, sent = 0;

	for (i = 0; i < pt->n_peers; i++)
		if (clpeers_live(&pt->peers[i], now) &&
		    clsend_seal(&pt->peers[i].addr, msg, n) == 0)
			sent++;
	return sent;
}

int clsend_askable(struct clpeers *pt, const unsigned char *msg, size_t n,
		long long now, uint64_t *asked, int *skipped)
{
	int i, sent = 0;

	*skipped = 0;
	for (i = 0; i < pt->n_peers; i++) {
		struct peer *p = &pt->peers[i];
		int node = __atomic_load_n(&p->node, __ATOMIC_ACQUIRE);

		if (!clpeers_live(p, now) || !clpeers_state_serves(p->nstate))
			continue;
		if (clpeers_unavailable(p, now)) {
			if (!*skipped || node < *skipped)
				*skipped = node;
			continue;
		}
		if (clsend_seal(&p->addr, msg, n) != 0)
			continue;
		sent++;
		if (node > 0 && node < 1024)
			asked[node >> 6] |= 1ull << (node & 63);
	}
	return sent;
}

size_t clsend_wrap(const unsigned char *pt, size_t n, unsigned char *out)
{
	return clwire_seal(send_psk, pt, n, out);
}

long clsend_raw(const pc_addr *to, const void *buf, size_t n)
{
	if (by_lane(to, n))
		return lane_fn(to, buf, n) == 0 ? (long)n : -1;
	return udp_xmit(buf, n, to);
}

int clsend_open(const unsigned char *buf, size_t n, unsigned char *pt,
		unsigned long long *ptlen)
{
	return clwire_open(send_psk, buf, n, pt, ptlen) == 0 ||
		(accept_psk && clwire_open(accept_psk, buf, n, pt, ptlen) == 0) ? 0 : -1;
}

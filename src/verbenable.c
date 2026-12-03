/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* verbenable.c - the ENABLE guard: the wrong-secret lockout per peer address and its tallies.
 * See verbenable.h. */
#include <pthread.h>
#include <stdio.h>
#include <string.h>

#include "compat/dprint.h"
#include "proto.h"                     /* pc_conn_peer_text */
#include "verbs.h"
#include "verbsint.h"
#include "rlhit.h"
#include "verbenable.h"

int allow_create;
unsigned long long enable_fail;   /* failed enable attempts */

/* wrong enable secrets count per source address: pc_enable_lockout_after within
 * pc_enable_lockout_s seconds locks the address out that long; a right one clears it.  0 = off */
int pc_enable_lockout_after = 5;
int pc_enable_lockout_s = 60;
#define EN_LOCK_MAX 64
static struct en_lock {
	char ip[48];
	int fails;
	long long first_ms, until_ms, last_ms;
} en_lock[EN_LOCK_MAX];
static pthread_mutex_t en_lock_mu = PTHREAD_MUTEX_INITIALIZER;
static unsigned long long enable_lockouts;   /* lockouts applied */
static unsigned long long enable_refused;    /* enables refused while locked */

/* the peer's ip without the port ("ip:port" -> "ip"; a v6 "[ip]:port" keeps
 * its brackets, which is fine for a key); 0 when there is none */
static int en_peer_ip(void *conn, char *ip, size_t cap)
{
	const char *t = conn ? pc_conn_peer_text(conn) : NULL;
	const char *colon;
	size_t n;

	if (!t || !*t)
		return 0;
	colon = strrchr(t, ':');
	n = colon ? (size_t)(colon - t) : strlen(t);
	if (n == 0 || n >= cap)
		return 0;
	memcpy(ip, t, n);
	ip[n] = 0;
	return 1;
}

static struct en_lock *en_slot(const char *ip)
{
	int i, oldest = 0;

	for (i = 0; i < EN_LOCK_MAX; i++)
		if (!strcmp(en_lock[i].ip, ip))
			return &en_lock[i];
	for (i = 1; i < EN_LOCK_MAX; i++)
		if (en_lock[i].last_ms < en_lock[oldest].last_ms)
			oldest = i;
	memset(&en_lock[oldest], 0, sizeof en_lock[oldest]);
	snprintf(en_lock[oldest].ip, sizeof en_lock[oldest].ip, "%s", ip);
	return &en_lock[oldest];
}

/* 1 when @conn's address is locked out now */
int en_locked(void *conn)
{
	char ip[48];
	struct en_lock *l;
	long long now = rl_now_ms();
	int locked;

	if (pc_enable_lockout_after <= 0 || !en_peer_ip(conn, ip, sizeof ip))
		return 0;
	pthread_mutex_lock(&en_lock_mu);
	l = en_slot(ip);
	l->last_ms = now;
	locked = l->until_ms > now;
	if (locked)
		enable_refused++;
	pthread_mutex_unlock(&en_lock_mu);
	return locked;
}

void en_wrong(void *conn)
{
	char ip[48];
	struct en_lock *l;
	long long now = rl_now_ms(), win = (long long)pc_enable_lockout_s * 1000;

	if (pc_enable_lockout_after <= 0 || !en_peer_ip(conn, ip, sizeof ip))
		return;
	pthread_mutex_lock(&en_lock_mu);
	l = en_slot(ip);
	l->last_ms = now;
	if (!l->fails || now - l->first_ms > win) {
		l->first_ms = now;
		l->fails = 0;
	}
	if (++l->fails >= pc_enable_lockout_after) {
		l->until_ms = now + win;
		l->fails = 0;
		enable_lockouts++;
		LM_WARN("enable: %s offered %d wrong secrets within %d s - its "
			"enable is refused for %d s (%llu lockouts so far)\n", ip,
			pc_enable_lockout_after, pc_enable_lockout_s,
			pc_enable_lockout_s, enable_lockouts);
	}
	pthread_mutex_unlock(&en_lock_mu);
}

void en_right(void *conn)
{
	char ip[48];
	struct en_lock *l;

	if (pc_enable_lockout_after <= 0 || !en_peer_ip(conn, ip, sizeof ip))
		return;
	pthread_mutex_lock(&en_lock_mu);
	l = en_slot(ip);
	l->fails = 0;
	l->until_ms = 0;
	pthread_mutex_unlock(&en_lock_mu);
}

unsigned long long pc_verb_enable_fails(void)
{
	return enable_fail;
}

unsigned long long pc_verb_enable_lockouts(void)
{
	return __atomic_load_n(&enable_lockouts, __ATOMIC_RELAXED);
}

unsigned long long pc_verb_enable_refused(void)
{
	return __atomic_load_n(&enable_refused, __ATOMIC_RELAXED);
}

void pc_verb_set_allow_create(int on)
{
	allow_create = on;
}

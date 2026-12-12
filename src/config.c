/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* config.c - INI-style config parser and strict validation; config.h holds the contract. */
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <arpa/inet.h>
#include <strings.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sodium.h>


#include "compat/dprint.h"
#include "pcaddr.h"
#include "config.h"
#include "colname.h"
#include "events.h"
#include "relkey.h"
#include "configint.h"                 /* the parser's state */
#include <strings.h>

/* the log_events list parser lives here, not in events.c: wipetest links
 * config.c on its own, and events.c consumes the mask, not its source */
int pc_ev_parse(const char *list, unsigned int *mask)
{
	char *dup, *tok, *save;
	unsigned int m = 0;

	*mask = 0;
	if (!list || !*list)
		return 0;
	dup = strdup(list);
	if (!dup)
		return -1;
	for (tok = strtok_r(dup, ", \t", &save); tok;
	     tok = strtok_r(NULL, ", \t", &save)) {
		if (!strcasecmp(tok, "miss"))         m |= PC_EV_MISS;
		else if (!strcasecmp(tok, "expired")) m |= PC_EV_EXPIRED;
		else if (!strcasecmp(tok, "store"))   m |= PC_EV_STORE;
		else if (!strcasecmp(tok, "remove"))  m |= PC_EV_REMOVE;
		else if (!strcasecmp(tok, "all"))     m |= PC_EV_ALL;
		else if (!strcasecmp(tok, "none"))    m = 0;
		else { free(dup); return -1; }
	}
	free(dup);
	*mask = m;
	return 0;
}


char *trim(char *s)
{
	char *e;

	while (*s == ' ' || *s == '\t')
		s++;
	e = s + strlen(s);
	while (e > s && (e[-1] == ' ' || e[-1] == '\t' || e[-1] == '\n' ||
	        e[-1] == '\r'))
		*--e = 0;
	return s;
}

char *cfg_dup(struct pstate *ps, const char *s)
{
	char *d = strdup(s);

	if (!d)
		PERR(ps, "out of memory\n");
	return d;
}

/* value: rest of line; optional double quotes protect '#' and spaces */
static char *parse_value(struct pstate *ps, char *v)
{
	char *e;

	v = trim(v);
	if (*v == '"') {
		e = strrchr(v + 1, '"');
		if (!e || trim(e + 1)[0]) {
			PERR(ps, "unterminated or trailing-garbage quoted value\n");
			return NULL;
		}
		*e = 0;
		return v + 1;
	}
	e = strchr(v, '#');
	/* a '#' inside a secret would cut it short without a word */
	if (e && e > v && e[-1] != ' ' && e[-1] != '\t' && ps->sect == S_SECRETS) {
		PERR(ps, "a secret with '#' in it must be quoted (\"...\") - "
			"unquoted, '#' starts a comment\n");
		return NULL;
	}
	if (e)
		*e = 0;
	return trim(v);
}

int parse_int(struct pstate *ps, const char *v, int lo, int hi,
		int *out)
{
	char *end;
	long n = strtol(v, &end, 10);

	if (!*v || *end || n < lo || n > hi) {
		PERR(ps, "'%s' is not an integer in [%d..%d]\n", v, lo, hi);
		return -1;
	}
	*out = (int)n;
	return 0;
}

int level_of(const char *v)
{
	if (!strcasecmp(v, "crit"))   return L_CRIT;
	if (!strcasecmp(v, "err"))    return L_ERR;
	if (!strcasecmp(v, "warn"))   return L_WARN;
	if (!strcasecmp(v, "notice")) return L_NOTICE;
	if (!strcasecmp(v, "info"))   return L_INFO;
	if (!strcasecmp(v, "dbg"))    return L_DBG;
	return -100;
}

/* the one collection-name rule (colname.h) */
static int name_ok(const char *s)
{
	return pc_col_name_ok(s, strlen(s));
}

/* smtp://host[:port][/] or smtps://host[:port][/] - no credentials
 * in the URL (they belong in user = and [secrets] mail), no path, no query */
int mail_url_ok(struct pstate *ps, const char *url)
{
	const char *h, *e;

	/* first, so a URL with credentials is never printed */
	if (strchr(url, '@')) {
		PERR(ps, "smtp: no credentials in the URL - user = in [mail], "
			"the password as [secrets] mail\n");
		return 0;
	}
	if (!strncasecmp(url, "smtp://", 7))
		h = url + 7;
	else if (!strncasecmp(url, "smtps://", 8))
		h = url + 8;
	else {
		PERR(ps, "smtp = '%s': want smtp://host:port (STARTTLS) or "
			"smtps://host:port (TLS)\n", url);
		return 0;
	}
	e = h + strcspn(h, "/?#");
	if (e == h || *h == ':') {
		PERR(ps, "smtp = '%s': no host\n", url);
		return 0;
	}
	if (*e && (e[0] != '/' || e[1])) {
		PERR(ps, "smtp = '%s': a host and a port only - no path or "
			"query\n", url);
		return 0;
	}
	return 1;
}

/* local@domain.tld in printable ASCII, no spaces, brackets or
 * separators - enough to catch a typo or a pasted display name */
int mail_addr_ok(const char *a)
{
	const char *at = strchr(a, '@'), *p;
	size_t n = strlen(a);

	if (!at || at == a || !at[1] || strchr(at + 1, '@') || n >= 255)
		return 0;
	if (!strchr(at + 1, '.') || at[1] == '.' || a[n - 1] == '.')
		return 0;
	for (p = a; *p; p++)
		if (*p <= ' ' || *p > '~' || *p == '<' || *p == '>' ||
		    *p == ',' || *p == ';' || *p == '"' || *p == '(' || *p == ')')
			return 0;
	return 1;
}

static int enter_section(struct pstate *ps, char *hdr)
{
	struct pc_config *cfg = ps->cfg;
	char *arg;

	hdr = trim(hdr);
	arg = strchr(hdr, ' ');
	if (arg)
		*arg++ = 0, arg = trim(arg);

	ps->col = NULL;
	if (!strcasecmp(hdr, "daemon") && !arg) {
		ps->sect = S_DAEMON;
	} else if (!strcasecmp(hdr, "memory") && !arg) {
		ps->sect = S_MEMORY;
	} else if (!strcasecmp(hdr, "secrets") && !arg) {
		ps->sect = S_SECRETS;
	} else if (!strcasecmp(hdr, "listen") && !arg) {
		ps->sect = S_LISTEN;
	} else if (!strcasecmp(hdr, "wal") && !arg) {
		ps->sect = S_WAL;
	} else if (!strcasecmp(hdr, "cluster") && !arg) {
#ifdef PC_EDITION_STANDALONE
		/* refused, never ignored - a node that silently ran
		 * alone would look like a fleet member */
		PERR(ps, "[cluster]: this is the STANDALONE build of perfcached "
			"- no cluster code is compiled in.  Remove the section, "
			"or build the clustered edition (make menuconfig, then "
			"make)\n");
		return -1;
#endif
		ps->sect = S_CLUSTER;
		ps->cfg->cl_enabled = 1;
	} else if (!strcasecmp(hdr, "mail") && !arg) {
#ifndef PC_MAIL_CURL
		/* refused, never ignored - [mail] expects mail, and a build that
		 * cannot send must say so at the check, not at the incident */
		PERR(ps, "[mail]: %s\n", PC_MAIL_NOT_BUILT);
		return -1;
#endif
		ps->sect = S_MAIL;
		cfg->mail_on = 1;
	} else if (!strcasecmp(hdr, "alerts") && !arg) {
		ps->sect = S_ALERTS;
	} else if (!strcasecmp(hdr, "upgrade") && !arg) {
		ps->sect = S_UPGRADE;
	} else if (!strcasecmp(hdr, "collection")) {
		if (!arg || !name_ok(arg)) {
			PERR(ps, "[collection <name>]: name missing or invalid "
				"(" PC_COL_NAME_RULE ")\n");
			return -1;
		}
		if (cfg->n_col >= PC_MAX_COLLECTIONS) {
			PERR(ps, "more than %d collections\n", PC_MAX_COLLECTIONS);
			return -1;
		}
		ps->sect = S_COLLECTION;
		ps->col = &cfg->col[cfg->n_col++];
		ps->col->name = cfg_dup(ps, arg);
		if (!ps->col->name)
			return -1;
		ps->col->buckets_log2 = -1;
		ps->col->mode = PC_MODE_STORE;
		ps->col->up_negative_ms = 2000;
		ps->col->up_rewarm_max = 100000;
		ps->col->up_echo_ms = 2000;
		ps->col->up_timeout_ms = 500;
		ps->col->up_conns = 2;
		ps->col->up_tracking = 1;
		ps->col->up_tls_verify = 1;
		ps->col->up_on_error = PC_UP_ON_ERROR_ERROR;
		ps->col->up_drain_rate = 5000;
		/* keeps an upfill sweep within a quarter of the writer thread at
		 * any value size; 5,000 keys a second alone hold small values there */
		ps->col->up_drain_mb_rate = 16;
		ps->col->up_pass_max_kb = 1024;
		ps->col->up_write_queue = 10000;
		ps->col->up_preempt = 1;
		ps->col->up_preempt_hold_s = 30;
	} else {
		PERR(ps, "unknown section [%s]\n", hdr);
		return -1;
	}
	return 0;
}

/* mode word -> enum, -1 = none.  eager is PC_MODE_STORE plus *@eager = 1, the same digest as
 * `mode = store` + `eager = 1`, so a rolling upgrade cannot split on it; @eager NULL refuses it */
int mode_of(const char *v, int *eager)
{
	if (eager)
		*eager = 0;
	if (!strcasecmp(v, "store"))
		return PC_MODE_STORE;
	if (!strcasecmp(v, "eager")) {
		if (!eager)
			return -1;
		*eager = 1;
		return PC_MODE_STORE;
	}
	if (!strcasecmp(v, "proxy"))
		return PC_MODE_PROXY;
	if (!strcasecmp(v, "shard"))
		return PC_MODE_SHARD;
	if (!strcasecmp(v, "spread"))
		return PC_MODE_SPREAD;
	return -1;
}

const char *mode_name(enum pc_pull_mode m, int eager)
{
	switch (m) {
	case PC_MODE_PROXY: return "proxy";
	case PC_MODE_SHARD: return "shard";
	case PC_MODE_SPREAD: return "spread";
	default:            return eager ? "eager" : "store";
	}
}

/* "host:port" or "[v6]:port" through the one parser (pcaddr.c); without brackets the port
 * is after the last colon */
int split_hostport(struct pstate *ps, const char *v, const char *form,
		char **host, int *port)
{
	char h[256];
	const char *c;

	if (pc_hostport_split(v, h, sizeof h, port) == 0) {
		*host = cfg_dup(ps, h);
		return *host ? 0 : -1;
	}
	c = strrchr(v, ':');
	if (!c || c == v || (*v == '[' && !strchr(v, ']')))
		PERR(ps, "%s\n", form);
	else
		PERR(ps, "the port is not in [1..65535] (%s)\n", form);
	return -1;
}

/* @kind: 0 native, 1 RESP-only, 2 HTTP metrics */
int add_listener_ex(struct pstate *ps, enum pc_listen_type type,
		const char *v, int kind)
{
	struct pc_config *cfg = ps->cfg;
	struct pc_listener *l;
	char *addr = NULL;     /* gcc 13 cannot see split_hostport set it */
	int port = 0;

	if (cfg->n_listen >= PC_MAX_LISTEN) {
		PERR(ps, "more than %d listeners\n", PC_MAX_LISTEN);
		return -1;
	}
	l = &cfg->listen[cfg->n_listen];

	if (type == PC_LISTEN_UNIX) {
		if (v[0] != '/') {
			PERR(ps, "unix socket path must be absolute\n");
			return -1;
		}
		addr = cfg_dup(ps, v);
		if (!addr)
			return -1;
	} else {
		pc_addr a6;
		const char *why;

		if (split_hostport(ps, v, "tcp listener must be host:port",
		        &addr, &port))
			return -1;
		/* an EXPLICIT IPv6 listener on a host without IPv6 is
		 * refused by name - never silently dropped, never IPv4 */
		if (pc_addr_parse(addr, 0, &a6) == 0 &&
		    pc_addr_family(&a6) == AF_INET6 && !pc_ipv6_usable(&why)) {
			PERR(ps, "listener [%s]:%d is IPv6, but IPv6 is not usable "
				"on this host - %s\n", addr, port, why);
			free(addr);
			return -1;
		}
	}
	l->type = type;
	l->addr = addr;
	l->port = port;
	l->resp = kind == 1;
	l->http = kind == 2;
	l->encrypt = -1;
	/* loopback classification decides plaintext ELIGIBILITY only: a numeric loopback address
	 * (a name is bound through the resolver, whatever it starts with), or localhost */
	{
		pc_addr la;

		l->loopback = type == PC_LISTEN_UNIX || !strcmp(addr, "localhost") ||
			(pc_addr_parse(addr, 0, &la) == 0 && pc_addr_is_loopback(&la));
	}
	cfg->n_listen++;
	return 0;
}

int add_listener(struct pstate *ps, enum pc_listen_type type,
		const char *v)
{
	return add_listener_ex(ps, type, v, 0);
}

/* one CIDR (bare address = /32 or /128, "[v6]/len" too) into an allow-list; resp_allow and
 * http_allow guard listeners with no handshake, so the network is their authentication */
static int add_allow(struct pstate *ps, const char *v, const char *what,
		struct pc_cidr *list, int *n)
{
	char buf[64], *slash, *host;
	struct in_addr ia;
	pc_addr a6;
	int len = 32;

	if (*n >= PC_MAX_RESP_ALLOW) {
		PERR(ps, "more than %d %s entries\n", PC_MAX_RESP_ALLOW, what);
		return -1;
	}
	if (strlen(v) >= sizeof buf) {
		PERR(ps, "%s entry too long\n", what);
		return -1;
	}
	strcpy(buf, v);
	slash = strchr(buf, '/');
	if (slash)
		*slash = 0;
	host = buf;
	if (*host == '[' && host[strlen(host) - 1] == ']') {
		host[strlen(host) - 1] = 0;
		host++;
	}
	memset(&list[*n], 0, sizeof list[*n]);
	if (inet_pton(AF_INET, host, &ia) == 1) {
		/* IPv4, a full dotted quad: inet_aton's "10/8" would be 0.0.0.10 */
		if (slash && parse_int(ps, slash + 1, 0, 32, &len))
			return -1;
		list[*n].family = AF_INET;
		memcpy(list[*n].net, &ia, 4);
	} else if (pc_addr_parse(host, 0, &a6) == 0 &&
	           pc_addr_family(&a6) == AF_INET6) {
		len = 128;
		if (slash && parse_int(ps, slash + 1, 0, 128, &len))
			return -1;
		list[*n].family = AF_INET6;
		memcpy(list[*n].net, a6.in6.sin6_addr.s6_addr, 16);
	} else {
		PERR(ps, "%s: '%s' is not an IPv4 or IPv6 address or CIDR\n",
			what, buf);
		return -1;
	}
	list[*n].bits = len;
	{
		/* the network, masked */
		int i, nb = list[*n].family == AF_INET ? 4 : 16, cut = 0;
		char net[INET6_ADDRSTRLEN];

		for (i = 0; i < nb; i++) {
			int keep = len - i * 8;
			unsigned char was = list[*n].net[i];

			if (keep <= 0)
				list[*n].net[i] = 0;
			else if (keep < 8)
				list[*n].net[i] &= (unsigned char)(0xFFu << (8 - keep));
			cut |= was != list[*n].net[i];
		}
		if (cut && inet_ntop(list[*n].family, list[*n].net, net, sizeof net))
			compat_log(L_WARN, "WARNING", "%s:%d: %s '%s' has host bits set past "
				"its prefix - taken as %s/%d\n", ps->path, ps->line, what, v, net, len);
	}
	(*n)++;
	return 0;
}

int add_resp_allow(struct pstate *ps, const char *v)
{
	return add_allow(ps, v, "resp_allow", ps->cfg->resp_allow,
		&ps->cfg->n_resp_allow);
}

int add_http_allow(struct pstate *ps, const char *v)
{
	return add_allow(ps, v, "http_allow", ps->cfg->http_allow,
		&ps->cfg->n_http_allow);
}

/* "off" or 1d..7d - how often /stats and the page start counting
 * again.  0 days = never. */
int stats_reset_parse(const char *v, int *days)
{
	char *end;
	long n;

	if (!strcasecmp(v, "off") || !strcmp(v, "0")) {
		*days = 0;
		return 0;
	}
	n = strtol(v, &end, 10);
	if (end == v || n < 1 || n > 7 || (*end && strcasecmp(end, "d")))
		return -1;
	*days = (int)n;
	return 0;
}

/* HH:MM or HH:MM:SS, local time - seconds past midnight */
int hhmm_parse(const char *v, int *secs)
{
	int h, m, s = 0, n = 0;

	if ((sscanf(v, "%d:%d:%d%n", &h, &m, &s, &n) != 3 || v[n]) &&
	    (s = 0, n = 0, sscanf(v, "%d:%d%n", &h, &m, &n) != 2 || v[n]))
		return -1;
	if (h < 0 || h > 23 || m < 0 || m > 59 || s < 0 || s > 59)
		return -1;
	*secs = h * 3600 + m * 60 + s;
	return 0;
}

static int handle_kv(struct pstate *ps, char *key, char *val)
{
	int rc = CFG_KV_UNKNOWN;

	switch (ps->sect) {
	case S_DAEMON:
		rc = cfg_kv_daemon(ps, key, val);
		break;
	case S_MEMORY:
		rc = cfg_kv_memory(ps, key, val);
		break;
	case S_SECRETS:
		rc = cfg_kv_secrets(ps, key, val);
		break;
	case S_LISTEN:
		rc = cfg_kv_listen(ps, key, val);
		break;
	case S_WAL:
		rc = cfg_kv_wal(ps, key, val);
		break;
	case S_CLUSTER:
		rc = cfg_kv_cluster(ps, key, val);
		break;
	case S_COLLECTION:
		rc = cfg_kv_collection(ps, key, val);
		break;
	case S_MAIL:
		rc = cfg_kv_mail(ps, key, val);
		break;
	case S_ALERTS:
		rc = cfg_kv_alerts(ps, key, val);
		break;
	case S_UPGRADE:
		rc = cfg_kv_upgrade(ps, key, val);
		break;
	case S_NONE:
		PERR(ps, "key outside any section\n");
		return -1;
	}
	if (rc != CFG_KV_UNKNOWN)
		return rc;
	PERR(ps, "unknown key '%s' in this section\n", key);
	return -1;
}

/* the keymap's digest key, minted once per process */
static unsigned char km_key[crypto_generichash_KEYBYTES];
static int km_key_set;

/* blanks collapsed; lower case up to the first blank, or all of it with @fold_all - a
 * section's name ([collection Foo]) is case-sensitive, its word is not */
static void km_norm(char *dst, size_t cap, const char *src, int fold_all)
{
	size_t n = 0;
	int sp = 0, fold = 1;

	for (; *src && n + 1 < cap; src++) {
		unsigned char ch = (unsigned char)*src;

		if (ch == ' ' || ch == '\t') {
			sp = n > 0;
			continue;
		}
		if (sp && n + 2 < cap) {
			dst[n++] = ' ';
			fold = fold_all;
		}
		sp = 0;
		dst[n++] = (char)(fold && ch >= 'A' && ch <= 'Z' ? ch + 32 : ch);
	}
	dst[n] = 0;
}

static void km_add(struct pc_keymap *km, const char *sect, const char *key,
		const char *val)
{
	struct pc_km_ent *e;

	if (!km)
		return;
	if (km->n >= PC_KM_MAX) {
		km->overflow = 1;
		return;
	}
	if (!km_key_set) {
		randombytes_buf(km_key, sizeof km_key);
		km_key_set = 1;
	}
	e = &km->e[km->n++];
	km_norm(e->sect, sizeof e->sect, sect, 0);
	km_norm(e->key, sizeof e->key, key, 1);
	crypto_generichash(e->h, sizeof e->h, (const unsigned char *)val,
		strlen(val), km_key, sizeof km_key);
}

int pc_config_load(const char *path, struct pc_config *cfg)
{
	return pc_config_load_km(path, cfg, NULL);
}

int pc_config_load_km(const char *path, struct pc_config *cfg,
		struct pc_keymap *km)
{
	struct pstate ps;
	char line[1024], *s, *eq, *val;
	char cursect[96] = "";
	/* stdio reads into this, not a buffer of its own that fclose frees uncleared: both it
	 * and @line hold the file, secrets included, and are zeroed on every way out */
	char iobuf[4096];
	FILE *f;

	memset(cfg, 0, sizeof *cfg);
	cfg->workers = (int)sysconf(_SC_NPROCESSORS_ONLN);
	cfg->io_backend = PC_IO_URING;   /* epoll where refused */
	cfg->output_stall_s = 30;
	cfg->address_wait_s = 30;
	cfg->mail.timeout_s = 30;
	cfg->mail.tls_verify = 1;
	cfg->mail.min_interval_s = 900;
	cfg->mail.digest_s = 60;
	cfg->mail.level = PC_MAIL_LVL_WARNING;
	cfg->upgrade.stage_mb = 256;
	snprintf(cfg->upgrade.results_dir, sizeof cfg->upgrade.results_dir,
		"/var/lib/perfcached-upgrade");             /* the helper's default */
	cfg->alerts.cpu_warn = cfg->alerts.io_warn = 65;
	cfg->alerts.mem_warn = cfg->alerts.arena_warn = 65;
	cfg->alerts.cpu_crit = cfg->alerts.io_crit = 75;
	cfg->alerts.mem_crit = cfg->alerts.arena_crit = 75;
	cfg->alerts.epoll_busy = 80;
	cfg->alerts.link_warn = 80;
	cfg->alerts.link_crit = 95;
	cfg->keys_turn_us = PC_KEYS_TURN_US_DEFAULT;
	cfg->grow_at_pct = 75;
	cfg->autoscale = PC_AUTOSCALE_AUTO;
	cfg->redis_types = PC_TYPES_STRICT; /* Redis 8's, by default */
	cfg->shrink_at_pct = 0;          /* 0 = a quarter of grow_at_pct */
	/* six slots a bucket at a 75% target leave ~7% of records in the leg, 50% ~1.7%;
	 * 1% of entries stuck is where the leg counts as a tax worth paying */
	cfg->grow_floor_pct = 50;
	cfg->leg_stuck_pct = 1;
	cfg->shrink_cooloff_s = 60;
	cfg->prefetch_min_keys = 65536;  /* ~16 MB LLC / ~200 B a record */
	cfg->slowlog_usec = 10000;
	cfg->stats_reset_days = 1;  /* daily, so no count reaches billions */
	cfg->stats_reset_at_s = 0;  /* ... at local midnight */
	cfg->max_clients = 0;       /* derived from the descriptor limit */
	cfg->memory_floor_pct = 15; /* refuse clients under 15% free */
	cfg->memory_floor_mb = 0;
	cfg->pubsub_queue_mb = 16;  /* a burst's worth for one worker, not a flood's */
	cfg->query_log = 0;
	cfg->query_log_keys = 1;          /* hashed unless asked otherwise */
	cfg->http_timeout_s = 5;    /* a scrape takes milliseconds */
	cfg->http_rate = 20;        /* a page tab asks about once a second */
	cfg->http_cache_ms = 1000;  /* the page polls every 3 s */
	cfg->enable_lockout_after = 5;   /* a guessed privilege secret */
	cfg->enable_lockout_s = 60;
	cfg->install_mode = PC_INSTALL_AUTO;
	cfg->pubsub_udp = 1;        /* only a client that asks gets UDP */
	cfg->keepalive_s = 300;     /* redis's tcp-keepalive default; a
	                             * dead subscriber is found by the kernel */
	if (cfg->workers < 1)
		cfg->workers = 1;
	if (cfg->workers > 512)
		cfg->workers = 512;
	cfg->log_level = L_INFO;
	cfg->arena_mb = 64;
	cfg->plaintext = PC_PLAINTEXT_NEVER;
	cfg->reclaim_keep = 1;
	cfg->pin_require = 0;                       /* warn */
	cfg->huge_pages_off = 0;                    /* probe the ladder */
	cfg->reclaim_quiet_s = 5;
	cfg->reclaim_cooloff_s = 10;
	cfg->reclaim_giveback = 1;
	cfg->wal_segments = 8;
	cfg->wal_ring_kb = 1024;
	cfg->n_rdb_rules = -1;             /* -1 = the default rule set */
	cfg->cl_pull_timeout_ms = 80;
	cfg->cl_apply_stall_ms = 10000;
	cfg->cl_apply_threads = 1;
	cfg->cl_max_pending = 0;       /* 0 = the daemon's PEND_DEFAULT */
	cfg->cl_ps_rx_threads = -1;    /* auto = half the workers; 0 = relays on the cluster socket */
	cfg->cl_ps_port = 0;           /* 0 = the cluster port + 1 */
	cfg->cl_negative_ms = 300;
	cfg->cl_peer_unavail_ms = 2000;
	cfg->cl_peer_suspect_ms = 2500;
	cfg->cl_deg_enter_pct = 10;
	cfg->cl_deg_leave_pct = 2;
	cfg->cl_deg_timeout_ms = 0;
	cfg->cl_tombstone_ms = 2000;
	cfg->cl_sweep_digests = 1;
	cfg->cl_reconcile_fast = 1;
	cfg->cl_tomb_acks = 1;
	cfg->cl_data_mcast = 1;            /* auto */
	cfg->cl_reconcile_rate_max = 1024;
	cfg->cl_mcast_ttl = 1;             /* one L2 segment */
	cfg->cl_max_dgram = 1232;          /* IPv6's minimum MTU less 48 - above it, TCP */
	cfg->cl_tomb_retain_s = 900;
	cfg->cl_resync_after_s = 86400;   /* a day */
	cfg->cl_tomb_retain_max = 250000; /* ~25 MB; 1,000,000 at most */

	memset(&ps, 0, sizeof ps);
	ps.path = path;
	ps.cfg = cfg;

	f = fopen(path, "r");
	if (!f) {
		LM_ERR("cannot open config %s\n", path);
		return -1;
	}
	setvbuf(f, iobuf, _IOFBF, sizeof iobuf);
	while (fgets(line, sizeof line, f)) {
		ps.line++;
		if (strlen(line) == sizeof line - 1 && line[sizeof line - 2] != '\n') {
			PERR(&ps, "line too long\n");
			goto err;
		}
		s = trim(line);
		if (!*s || *s == '#')
			continue;
		if (*s == '[') {
			char *e = strchr(s, ']');

			if (!e || trim(e + 1)[0]) {
				PERR(&ps, "malformed section header\n");
				goto err;
			}
			*e = 0;
			snprintf(cursect, sizeof cursect, "%s", s + 1);  /* before enter_section splits it */
			if (enter_section(&ps, s + 1))
				goto err;
			continue;
		}
		eq = strchr(s, '=');
		if (!eq) {
			PERR(&ps, "expected key = value\n");
			goto err;
		}
		*eq = 0;
		val = parse_value(&ps, eq + 1);
		if (!val)
			goto err;
		km_add(km, cursect, trim(s), val);
		if (handle_kv(&ps, trim(s), val))
			goto err;
	}
	fclose(f);
	sodium_memzero(iobuf, sizeof iobuf);
	sodium_memzero(line, sizeof line);

	/* the environment beats the file, so `make check` can switch the schedule
	 * off: a suite spanning midnight would see its counters restart under it */
	{
		const char *e = getenv("PERFCACHED_STATS_RESET");

		if (e && *e && stats_reset_parse(e, &cfg->stats_reset_days)) {
			ps.line = 0;
			PERR(&ps, "PERFCACHED_STATS_RESET must be off or 1d .. 7d, "
				"not '%s'\n", e);
			goto err_noclose;
		}
	}
	if (cfg_validate(&ps, path, cfg))
		goto err_noclose;
	return 0;

err:
	fclose(f);
	sodium_memzero(iobuf, sizeof iobuf);
	sodium_memzero(line, sizeof line);
err_noclose:
	pc_config_free(cfg);
	return -1;
}

long pc_config_fd_reserve(const struct pc_config *cfg)
{
	int i, n_tcp = 0;

	for (i = 0; i < cfg->n_listen; i++)
		n_tcp += cfg->listen[i].type == PC_LISTEN_TCP;
	/* each worker: an eventfd, an epoll or ring fd, and its own SO_REUSEPORT socket per TCP
	 * listener; the unix socket is one, shared */
	return 64 + 2L * (cfg->workers + 8) + (long)cfg->workers * n_tcp +
		(cfg->n_listen - n_tcp) + (cfg->cl_enabled ? 16 : 0) + 16;
}

static void dump_allow(const char *key, const struct pc_cidr *list, int n)
{
	int i;

	for (i = 0; i < n; i++) {
		char t[INET6_ADDRSTRLEN];

		if (!inet_ntop(list[i].family, list[i].net, t, sizeof t))
			snprintf(t, sizeof t, "?");
		printf("%s = %s/%d\n", key, t, list[i].bits);
	}
}

void pc_config_dump(const struct pc_config *cfg)
{
	static const char *lvl[] = { "?", "warn", "notice", "info", "dbg" };
	int i;

	printf("[daemon]\nworkers = %d\nio = %s\nbusy_poll_us = %d\nbusy_poll_prefer = %s\noutput_stall_s = %d\naddress_wait_s = %d\nkeys_turn_us = %d\nlink_monitor = %s\nlink_speed_mbps = %d\nlog_level = %s\nstate_dir = %s\n\n",
		cfg->workers,
		cfg->io_backend == PC_IO_EPOLL ? "epoll" : "io_uring",
		cfg->busy_poll_us, cfg->busy_poll_prefer ? "yes" : "no",
		cfg->output_stall_s,
		cfg->address_wait_s, cfg->keys_turn_us,
		cfg->link_monitor[0] ? cfg->link_monitor : "auto", cfg->link_speed_mbps,
		cfg->log_level < 0 ? (cfg->log_level == L_ERR ? "err" : "crit")
			: lvl[cfg->log_level],
		cfg->state_dir ? cfg->state_dir : "");
	printf("[memory]\narena_mb = %d\narena_cap_mb = %d\nbacking = %s\n"
		"reclaim_keep = %d\nreclaim_quiet_s = %d\nreclaim_cooloff_s = %d\n"
		"reclaim_giveback = %d\n\n",
		cfg->arena_mb, cfg->arena_cap_mb,
		cfg->backing_heap ? "heap" : "own",
		cfg->reclaim_keep, cfg->reclaim_quiet_s, cfg->reclaim_cooloff_s,
		cfg->reclaim_giveback);
	printf("[secrets]\n");
	for (i = 0; i < cfg->n_client_secrets; i++)
		printf("client = ******** (len %zu)\n",
			strlen(cfg->client_secret[i]));
	if (cfg->mail.pass)
		printf("mail = ******** (len %zu)\n", strlen(cfg->mail.pass));
	if (cfg->cluster_accept_secret)
		printf("cluster_accept = ******** (len %zu)\n",
			strlen(cfg->cluster_accept_secret));
	for (i = 0; i < cfg->n_enable_secrets; i++)
		printf("enable = ******** (len %zu)\n",
			strlen(cfg->enable_secret[i]));
	if (cfg->resp_password)
		printf("resp = ******** (len %zu)\n", strlen(cfg->resp_password));
	if (cfg->http_token)
		printf("http = ******** (len %zu)\n", strlen(cfg->http_token));
	if (cfg->cluster_secret)
		printf("cluster = ******** (len %zu)\n\n",
			strlen(cfg->cluster_secret));
	else
		printf("cluster = (not set)\n\n");
	printf("[alerts]\ncpu_warn_pct = %d\ncpu_crit_pct = %d\n"
		"io_warn_pct = %d\nio_crit_pct = %d\nmemory_warn_pct = %d\n"
		"memory_crit_pct = %d\narena_warn_pct = %d\narena_crit_pct = %d\n"
		"epoll_busy_pct = %d\nlink_warn_pct = %d\nlink_crit_pct = %d\n\n",
		cfg->alerts.cpu_warn, cfg->alerts.cpu_crit, cfg->alerts.io_warn,
		cfg->alerts.io_crit, cfg->alerts.mem_warn, cfg->alerts.mem_crit,
		cfg->alerts.arena_warn, cfg->alerts.arena_crit,
		cfg->alerts.epoll_busy, cfg->alerts.link_warn, cfg->alerts.link_crit);
	{
		int k, j;

		printf("[upgrade]\n");
		for (k = 0; k < pc_upg_n_release_keys; k++) {
			printf("# built in: release key ");
			for (j = 0; j < 32; j++)
				printf("%02x", pc_upg_release_keys[k][j]);
			printf("\n");
		}
		printf("trusted_keys = ");
		for (k = 0; k < cfg->upgrade.n_keys; k++) {
			for (j = 0; j < 32; j++)
				printf("%02x", cfg->upgrade.keys[k][j]);
			if (k + 1 < cfg->upgrade.n_keys)
				printf(", ");
		}
		printf("%s\nallow_unsigned = %s\nstage_mb = %d\nresults_dir = %s\n\n",
			cfg->upgrade.n_keys ? "" : "(none - the release key only)",
			cfg->upgrade.allow_unsigned ? "yes" : "no",
			cfg->upgrade.stage_mb, cfg->upgrade.results_dir);
	}
	if (cfg->mail_on) {
		printf("[mail]\nsmtp = %s\n", cfg->mail.url);
		if (cfg->mail.user)
			printf("user = %s\n", cfg->mail.user);
		printf("from = %s\nto = ", cfg->mail.from);
		for (i = 0; i < cfg->mail.nto; i++)
			printf("%s%s", i ? ", " : "", cfg->mail.to[i]);
		printf("\n");
		if (cfg->mail.ca_file)
			printf("ca_file = %s\n", cfg->mail.ca_file);
		printf("tls_verify = %s\n", cfg->mail.tls_verify ? "yes" : "no");
		if (cfg->mail.subject_prefix)
			printf("subject_prefix = %s\n", cfg->mail.subject_prefix);
		printf("timeout_s = %d\nmin_interval_s = %d\ndigest_s = %d\n"
			"level = %s\n\n", cfg->mail.timeout_s,
			cfg->mail.min_interval_s, cfg->mail.digest_s,
			cfg->mail.level == PC_MAIL_LVL_CRITICAL ? "critical"
			: cfg->mail.level == PC_MAIL_LVL_INFO ? "info" : "warning");
	}
	printf("[listen]\nplaintext = %s\nencrypt = %s\n",
		cfg->plaintext == PC_PLAINTEXT_LOOPBACK ? "loopback" : "never",
		cfg->listen_encrypt ? "yes" : "no");
	for (i = 0; i < cfg->n_listen; i++) {
		const struct pc_listener *l = &cfg->listen[i];

		if (l->type == PC_LISTEN_UNIX)
			printf("unix = %s%s%s\n", l->addr, l->encrypt < 0 ? "" :
				l->encrypt ? " encrypt=yes" : " encrypt=no",
				cfg->plaintext == PC_PLAINTEXT_LOOPBACK ?
				"   # plaintext-eligible" : "");
		else if (l->resp)
			printf("resp = %s:%d%s   # RESP2 only, %s\n",
				l->addr, l->port, l->tls ? " tls" : "",
				l->tls ? "TLS" : "plaintext");
		else if (l->http)
			printf("http = %s:%d%s   # HTTP, %s\n",
				l->addr, l->port, l->tls ? " tls" : "",
				l->tls ? "TLS" : "plaintext");
		else
			printf("tcp = %s:%d%s%s\n", l->addr, l->port,
				l->encrypt < 0 ? "" : l->encrypt ? " encrypt=yes" :
				" encrypt=no", l->loopback && cfg->plaintext == PC_PLAINTEXT_LOOPBACK ?
				"   # plaintext-eligible" : "");
	}
	dump_allow("resp_allow", cfg->resp_allow, cfg->n_resp_allow);
	dump_allow("http_allow", cfg->http_allow, cfg->n_http_allow);
	if (cfg->resp_collections)
		printf("resp_collections = %s\n", cfg->resp_collections);
	if (cfg->cl_enabled) {
		/* the two ports a firewall must pass, side by side */
		if (cfg->cl_unicast)
			printf("\n[cluster]\ndiscovery = unicast\nport = %d   # "
				"the cluster port, UDP and TCP\nseeds = %s\n"
				"max_datagram = %d\nlane_port = %d   # TCP, frames over "
				"max_datagram\nexpect = %d\n",
				cfg->cl_port, cfg->cl_seeds ? cfg->cl_seeds : "",
				cfg->cl_max_dgram, cfg->cl_lane_port, cfg->cl_expect);
		else
			printf("\n[cluster]\nmulticast = %s:%d   # the cluster port, unicast too\n",
				cfg->cl_mcast ? cfg->cl_mcast : "", cfg->cl_port);
		if (cfg->cl_cluster_id)
			printf("cluster_id = %s\n", cfg->cl_cluster_id);
		if (cfg->cl_max_members)
			printf("max_members = %d\n", cfg->cl_max_members);
		if (!cfg->cl_unicast)                   /* no group to route */
			printf("multicast_ttl = %d%s\n", cfg->cl_mcast_ttl,
				cfg->cl_mcast_ttl > 1 ? "   # beyond one L2 segment: "
				"needs multicast routing" : "   # one L2 segment");
		{
			static const char *ids[] = { "auto", "dmi", "mac", "env", "file" };

			printf("identity_source = %s\n", ids[cfg->cl_id_source]);
		}
		if (cfg->cl_advertise)
			printf("advertise = %s\n", cfg->cl_advertise);
		if (cfg->cl_ps_rx_threads)
			printf("pubsub_port = %d   # pub/sub relays, UDP\n"
				"pubsub_rx_threads = %d%s\n", cfg->cl_ps_port,
				cfg->cl_ps_rx_threads, cfg->cl_ps_rx_auto
				? "   # auto: half the workers" : "");
		else
			printf("pubsub_rx_threads = 0   # relays on the cluster port\n");
		printf("pubsub_relay = %s\n", cfg->cl_ps_interested
			? "interested   # peers relay only what may match here"
			: "all");
	}
	for (i = 0; i < cfg->n_col; i++) {
		printf("\n[collection %s]\nbuckets_log2 = %d   # %u buckets\n"
			"mode = %s\n", cfg->col[i].name, cfg->col[i].buckets_log2,
			1u << cfg->col[i].buckets_log2,
			mode_name(cfg->col[i].mode, cfg->col[i].eager));
		if (cfg->col[i].nondurable)
			printf("durable = no   # a cache: off the WAL and the "
				"snapshot, empty after a restart\n");
	}
}

/* CWE-14: the raw secrets are zeroed once the PSKs are derived; NULL-tolerant for a failed
 * parse.  The enable secrets, resp_password and http_token are wiped in pc_config_free. */
#ifdef PC_TESTHOOKS
int pc_test_secret_wipes;
#endif
void pc_config_wipe_secrets(struct pc_config *cfg)
{
	int i;

	for (i = 0; i < cfg->n_client_secrets; i++) {
		if (!cfg->client_secret[i])
			continue;
		sodium_memzero(cfg->client_secret[i],
			strlen(cfg->client_secret[i]));
#ifdef PC_TESTHOOKS
		pc_test_secret_wipes++;
#endif
	}
	if (cfg->cluster_secret) {
		sodium_memzero(cfg->cluster_secret,
			strlen(cfg->cluster_secret));
#ifdef PC_TESTHOOKS
		pc_test_secret_wipes++;
#endif
	}
	if (cfg->cluster_accept_secret)
		sodium_memzero(cfg->cluster_accept_secret,
			strlen(cfg->cluster_accept_secret));
}

void pc_config_free(struct pc_config *cfg)
{
	int i;

	pc_config_wipe_secrets(cfg);
	for (i = 0; i < cfg->n_client_secrets; i++)
		free(cfg->client_secret[i]);
	free(cfg->cluster_secret);
	free(cfg->cluster_accept_secret);
	/* the http token is compared on every request, so it is wiped here at
	 * teardown, never by pc_config_wipe_secrets */
	if (cfg->http_token)
		sodium_memzero(cfg->http_token, strlen(cfg->http_token));
	free(cfg->http_token);
	/* the enable secrets and the RESP password: compared through doorlive's copies */
	for (i = 0; i < cfg->n_enable_secrets; i++) {
		if (!cfg->enable_secret[i])
			continue;
		sodium_memzero(cfg->enable_secret[i], strlen(cfg->enable_secret[i]));
#ifdef PC_TESTHOOKS
		pc_test_secret_wipes++;
#endif
		free(cfg->enable_secret[i]);
	}
	if (cfg->resp_password) {
		sodium_memzero(cfg->resp_password, strlen(cfg->resp_password));
#ifdef PC_TESTHOOKS
		pc_test_secret_wipes++;
#endif
	}
	free(cfg->resp_password);
	free(cfg->resp_collections);
	free(cfg->cl_site_salt);
	free(cfg->cl_collections);
	for (i = 0; i < cfg->n_cl_col; i++)
		free(cfg->cl_colname[i]);
	free(cfg->tls_cert);
	free(cfg->tls_key);
	for (i = 0; i < cfg->n_listen; i++)
		free(cfg->listen[i].addr);
	free(cfg->wal_dir);
	free(cfg->state_dir);
	free(cfg->cl_mcast);
	free(cfg->cl_seeds);
	free(cfg->cl_advertise);
	free(cfg->cl_cluster_id);
	for (i = 0; i < cfg->n_col; i++) {
		free(cfg->col[i].name);
		free(cfg->col[i].upstream);
		free(cfg->col[i].up_prefixes);
		free(cfg->col[i].up_primary);
		if (cfg->col[i].up_password)
			sodium_memzero(cfg->col[i].up_password,
				strlen(cfg->col[i].up_password));
		free(cfg->col[i].up_password);
		if (cfg->col[i].up_spassword)
			sodium_memzero(cfg->col[i].up_spassword,
				strlen(cfg->col[i].up_spassword));
		free(cfg->col[i].up_spassword);
		free(cfg->col[i].up_smaster);
		free(cfg->col[i].up_tls_ca);
		free(cfg->col[i].up_tls_name);
		free(cfg->col[i].up_tls_cert);
		free(cfg->col[i].up_tls_key);
		if (cfg->col[i].up_wpassword)
			sodium_memzero(cfg->col[i].up_wpassword,
				strlen(cfg->col[i].up_wpassword));
		free(cfg->col[i].up_wpassword);
		free(cfg->col[i].up_wuser);
	}
	if (cfg->mail.pass)
		sodium_memzero(cfg->mail.pass, strlen(cfg->mail.pass));
	free(cfg->mail.pass);
	free(cfg->mail.url);
	free(cfg->mail.user);
	free(cfg->mail.from);
	free(cfg->mail.ca_file);
	free(cfg->mail.subject_prefix);
	for (i = 0; i < cfg->mail.nto; i++)
		free(cfg->mail.to[i]);
	memset(cfg, 0, sizeof *cfg);
}

int pc_types_parse(const char *s)
{
	if (!strcasecmp(s, "strict"))
		return PC_TYPES_STRICT;
	if (!strcasecmp(s, "loose"))
		return PC_TYPES_LOOSE;
	return -1;
}

const char *pc_types_name(int m)
{
	return m == PC_TYPES_LOOSE ? "loose" : "strict";
}

int pc_autoscale_parse(const char *s)
{
	if (!s)
		return -1;
	if (!strcmp(s, "auto"))
		return PC_AUTOSCALE_AUTO;
	if (!strcmp(s, "warn"))
		return PC_AUTOSCALE_WARN;
	if (!strcmp(s, "off"))
		return PC_AUTOSCALE_OFF;
	if (!strcmp(s, "floor"))
		return PC_AUTOSCALE_FLOOR;
	return -1;
}

const char *pc_autoscale_name(int m)
{
	return m == PC_AUTOSCALE_WARN ? "warn" : m == PC_AUTOSCALE_OFF ? "off"
		: m == PC_AUTOSCALE_FLOOR ? "floor" : "auto";
}

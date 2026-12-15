/* perfcached-dashboard - the status page served by its own process, a libperfd client of the
 * fleet's native door: an attack on the dashboard stalls this process and no daemon */
#include <errno.h>
#include <math.h>                      /* the sketch estimate */
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>                    /* strcasecmp */
#include <time.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/types.h>

#include <microhttpd.h>
/* libmicrohttpd 0.9.71 made the handlers' return type enum MHD_Result, older releases
 * declare int: the library's documented shim builds against both */
#if MHD_VERSION >= 0x00097002
#define MHD_RESULT enum MHD_Result
#else
#define MHD_RESULT int
#endif
#include <sodium.h>

#include "../src/pcaddr.h"
#include "../lib/perfd.h"
#include "../src/statuspage.h"

#ifndef PC_DASH_VERSION
#define PC_DASH_VERSION PERFD_VERSION
#endif

#define MAX_MEMBERS 64
#define MAX_SEEDS 8
#define MAX_SESSIONS 8
#define MAX_LOCK 64
/* passes running in which no member lists a learned member live and it does not answer before it
 * is "left": at least 15 s at the default refresh_ms, past one member list change, not long */
#define LEFT_PASSES 5
#define HDR_POST "X-Perfcached-Dashboard"
#define HDR_SESSION "X-Perfcached-Session"
/* where every package installs the config, and its units pass with -f */
#define DASH_CONF "/etc/perfcached/perfcached-dashboard.conf"

/* ---- configuration ----------------------------------------------------- */
struct cfg {
	char listen_host[128];
	int listen_port;
	char seed_host[MAX_SEEDS][128];
	int seed_port[MAX_SEEDS];
	int nseeds;
	char secret[256];
	int cache_ms;
	int refresh_ms;
	int body_max;
	int stage_max_mb;                 /* a build posted to /stage */
	int timeout_s;
	int ddl_timeout_s;                /* a DDL's answer: it may wait on the WAL's fsync */
	int lockout_after;
	int lockout_s;
	int session_s;
	int conn_limit;
	int per_ip_limit;
	int verbose;
	unsigned char key[crypto_secretbox_KEYBYTES];  /* session_key */
	int key_set;
	char trusted[MAX_SEEDS][64];      /* proxies whose X-Forwarded-For is believed */
	int ntrusted;
	char tls_cert[512], tls_key[512];  /* PEM files; both or neither */
};

static struct cfg CF = {
	.listen_host = "127.0.0.1", .listen_port = 8090,
	.cache_ms = 1000, .refresh_ms = 3000, .body_max = 4096, .timeout_s = 10,
	.stage_max_mb = 64, .ddl_timeout_s = 60,
	.lockout_after = 5, .lockout_s = 60, .session_s = 1800,
	.conn_limit = 64, .per_ip_limit = 16,
};

static volatile sig_atomic_t stopping;

static long long now_ms(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void logmsg(const char *fmt, ...)
{
	va_list ap;
	char tb[32];
	time_t t = time(NULL);
	struct tm tm;

	localtime_r(&t, &tm);
	strftime(tb, sizeof tb, "%Y-%m-%d %H:%M:%S", &tm);
	fprintf(stderr, "%s perfcached-dashboard: ", tb);
	va_start(ap, fmt);
	vfprintf(stderr, fmt, ap);
	va_end(ap);
	fputc('\n', stderr);
}

/* host:port or [v6]:port; 0 ok - the one parser (src/pcaddr.c) */
static int parse_hostport(const char *s, char *host, size_t hcap, int *port)
{
	return pc_hostport_split(s, host, hcap, port);
}

/* an integer setting: the whole value a number in [@lo, @hi] - atoi read "10x" as 10 and "-5"
 * as a limit libmicrohttpd then took as huge; 0 ok */
static int cfg_int(const char *key, const char *val, int lo, int hi, int *out,
		const char *where)
{
	char *end;
	long n;

	errno = 0;
	n = strtol(val, &end, 10);
	if (!*val || *end || errno || n < lo || n > hi) {
		logmsg("%s: %s = %s is not an integer in [%d..%d]", where, key, val, lo, hi);
		return -1;
	}
	*out = (int)n;
	return 0;
}

static int cfg_set(const char *sect, const char *key, const char *val,
		const char *where)
{
	if (strcmp(sect, "dashboard") && strcmp(sect, "")) {
		logmsg("%s: unknown section [%s]", where, sect);
		return -1;
	}
	if (!strcmp(key, "listen")) {
		if (parse_hostport(val, CF.listen_host, sizeof CF.listen_host,
		        &CF.listen_port) != 0) {
			logmsg("%s: listen = %s is not host:port", where, val);
			return -1;
		}
	} else if (!strcmp(key, "seed") || !strcmp(key, "seeds")) {
		char buf[1024], *p, *save = NULL;

		snprintf(buf, sizeof buf, "%s", val);
		for (p = strtok_r(buf, ", \t", &save); p;
		     p = strtok_r(NULL, ", \t", &save)) {
			if (CF.nseeds >= MAX_SEEDS) {
				logmsg("%s: more than %d seeds", where, MAX_SEEDS);
				return -1;
			}
			if (parse_hostport(p, CF.seed_host[CF.nseeds],
			        sizeof CF.seed_host[0], &CF.seed_port[CF.nseeds]) != 0) {
				logmsg("%s: seed %s is not host:port", where, p);
				return -1;
			}
			CF.nseeds++;
		}
	} else if (!strcmp(key, "secret")) {
		snprintf(CF.secret, sizeof CF.secret, "%s", val);
	} else if (!strcmp(key, "cache_ms")) {
		return cfg_int(key, val, 0, 60000, &CF.cache_ms, where);
	} else if (!strcmp(key, "refresh_ms")) {
		return cfg_int(key, val, 0, 600000, &CF.refresh_ms, where);
	} else if (!strcmp(key, "body_max")) {
		return cfg_int(key, val, 64, 1 << 20, &CF.body_max, where);
	} else if (!strcmp(key, "stage_max_mb")) {
		return cfg_int(key, val, 1, 1024, &CF.stage_max_mb, where);
	} else if (!strcmp(key, "timeout_s")) {
		return cfg_int(key, val, 1, 3600, &CF.timeout_s, where);
	} else if (!strcmp(key, "ddl_timeout_s")) {
		return cfg_int(key, val, 1, 3600, &CF.ddl_timeout_s, where);
	} else if (!strcmp(key, "lockout_after")) {
		return cfg_int(key, val, 1, 1000000, &CF.lockout_after, where);
	} else if (!strcmp(key, "lockout_s")) {
		return cfg_int(key, val, 1, 86400, &CF.lockout_s, where);
	} else if (!strcmp(key, "session_s")) {
		return cfg_int(key, val, 1, 7 * 86400, &CF.session_s, where);
	} else if (!strcmp(key, "session_key")) {
		size_t kl = 0;

		if (sodium_hex2bin(CF.key, sizeof CF.key, val, strlen(val), NULL,
		        &kl, NULL) != 0 || kl != sizeof CF.key) {
			logmsg("%s: session_key must be %u hex characters (%u random "
				"bytes: head -c %u /dev/urandom | xxd -p -c %u)", where,
				2 * (unsigned)sizeof CF.key, (unsigned)sizeof CF.key,
				(unsigned)sizeof CF.key, (unsigned)sizeof CF.key);
			return -1;
		}
		CF.key_set = 1;
	} else if (!strcmp(key, "connections")) {
		return cfg_int(key, val, 1, 65536, &CF.conn_limit, where);
	} else if (!strcmp(key, "connections_per_address")) {
		return cfg_int(key, val, 1, 65536, &CF.per_ip_limit, where);
	} else if (!strcmp(key, "trusted_proxy") || !strcmp(key, "trusted_proxies")) {
		char buf[1024], *p, *save = NULL;

		snprintf(buf, sizeof buf, "%s", val);
		for (p = strtok_r(buf, ", \t", &save); p;
		     p = strtok_r(NULL, ", \t", &save)) {
			struct in6_addr a6;
			struct in_addr a4;

			if (CF.ntrusted >= MAX_SEEDS) {
				logmsg("%s: more than %d trusted proxies", where, MAX_SEEDS);
				return -1;
			}
			if (inet_pton(AF_INET, p, &a4) != 1 &&
			    inet_pton(AF_INET6, p, &a6) != 1) {
				logmsg("%s: trusted_proxy %s is not an IP address", where, p);
				return -1;
			}
			snprintf(CF.trusted[CF.ntrusted++], sizeof CF.trusted[0], "%s", p);
		}
	} else if (!strcmp(key, "tls_cert")) {
		snprintf(CF.tls_cert, sizeof CF.tls_cert, "%s", val);
	} else if (!strcmp(key, "tls_key")) {
		snprintf(CF.tls_key, sizeof CF.tls_key, "%s", val);
	} else {
		logmsg("%s: unknown key %s", where, key);
		return -1;
	}
	return 0;
}

/* a value by perfcached.conf's rule (src/config.c, parse_value): the blanks around it dropped;
 * in double quotes it is taken whole, '#' and blanks included, and nothing may follow the closing
 * quote; unquoted, '#' starts a comment - except in a secret, where an unquoted '#' that no blank
 * precedes is refused rather than cutting the secret short.  NULL = refused, @why says why. */
static char *cfg_value(char *v, int secret, const char **why)
{
	char *e, *t;

	while (*v == ' ' || *v == '\t')
		v++;
	e = v + strlen(v);
	while (e > v && (e[-1] == ' ' || e[-1] == '\t' || e[-1] == '\n' || e[-1] == '\r'))
		*--e = 0;
	if (*v == '"') {
		e = strrchr(v + 1, '"');
		for (t = e ? e + 1 : NULL; t && (*t == ' ' || *t == '\t'); t++)
			;
		if (!e || *t) {
			*why = "unterminated or trailing-garbage quoted value";
			return NULL;
		}
		*e = 0;
		return v + 1;
	}
	e = strchr(v, '#');
	if (e && secret && e > v && e[-1] != ' ' && e[-1] != '\t') {
		*why = "a secret with '#' in it must be quoted (\"...\") - unquoted, '#' starts a comment";
		return NULL;
	}
	if (e) {
		*e = 0;
		while (e > v && (e[-1] == ' ' || e[-1] == '\t'))
			*--e = 0;
	}
	return v;
}

/* the same shape as perfcached.conf: [section], key = value, # comments, "quoted values" */
static int cfg_load(const char *path)
{
	FILE *f = fopen(path, "r");
	char line[1024], sect[64] = "", where[600];
	int ln = 0;

	if (!f) {
		logmsg("cannot read %s: %s", path, strerror(errno));
		return -1;
	}
	while (fgets(line, sizeof line, f)) {
		char *s = line, *e, *v;

		ln++;
		while (*s == ' ' || *s == '\t')
			s++;
		if (*s == '[') {
			snprintf(sect, sizeof sect, "%.*s", (int)strcspn(s + 1, "]\n"),
				s + 1);
			continue;
		}
		if (*s == '#' || *s == ';' || *s == '\n' || !*s)
			continue;
		e = strchr(s, '=');
		if (!e) {
			logmsg("%s:%d: not key = value", path, ln);
			fclose(f);
			return -1;
		}
		v = e + 1;
		while (e > s && (e[-1] == ' ' || e[-1] == '\t'))
			e--;
		*e = 0;
		snprintf(where, sizeof where, "%s:%d", path, ln);
		{
			const char *why = "";

			v = cfg_value(v, !strcmp(s, "secret") || !strcmp(s, "session_key"), &why);
			if (!v) {
				logmsg("%s: %s: %s", where, s, why);
				fclose(f);
				return -1;
			}
		}
		if (cfg_set(sect, s, v, where) != 0) {
			fclose(f);
			return -1;
		}
	}
	fclose(f);
	return 0;
}

/* ---- the fleet: one libperfd handle per member ------------------------- */
struct member {
	char addr[64];
	int port;
	int node;
	int seed;                     /* came from the config, not learned */
	perfd_t *p;
	long long dial_at;            /* last connect attempt */
	int dialing;                  /* a dial is out, FL.mu let go for it */
	int listed;                   /* a member's list named it live this pass */
	int unlisted;                 /* passes running it was not, and did not answer */
	int left;                     /* learned, then left the fleet: not dialled */
	char *stats, *members, *clients;
	long long stats_at, members_at, clients_at;
	char err[160];
	/* the connection on which this member answered `sketch` with "unknown verb"
	 * (an older daemon) - not asked again on it */
	perfd_t *nosk_p;
	long long nosk_at;
};

static struct {
	pthread_mutex_t mu;
	struct member m[MAX_MEMBERS];
	int n;
	char enable[256];             /* the session's enable secret, or "" */
	long long learned_at;
} FL = { .mu = PTHREAD_MUTEX_INITIALIZER };

static const char *SECRETS[2];
static char CONN_NAME[128];            /* dashboard@<host> */
static int TLS_ON;                     /* the page is served over TLS */

static perfd_t *dial_io(const char *host, int port, char *err, size_t ecap,
		int io_ms)
{
	perfd_opts po;
	perfd_t *p;

	memset(&po, 0, sizeof po);
	po.connect_timeout_ms = 2000;
	po.io_timeout_ms = io_ms;
	po.spares = PERFD_SPARES_NONE;   /* this node's trees, nobody else's */
	po.policy = PERFD_POLICY_FAILOVER;
	/* and only this node's: a bare handle still learns the fleet from membership pushes
	 * (a member that restarted is one), and a dead link moved it to another member, whose
	 * figures then stood in this member's row */
	po.pin = 1;
	if (CF.secret[0])
		po.secrets = SECRETS;
	po.name = CONN_NAME;
	po.encrypt = 1;                  /* it raises privilege with enable */
	p = perfd_connect(host, port, &po);
	if (!p)
		snprintf(err, ecap, "%s", perfd_error(NULL));
	return p;
}

static perfd_t *dial(const char *host, int port, char *err, size_t ecap)
{
	return dial_io(host, port, err, ecap, 5000);
}

static struct member *member_add(const char *addr, int port, int node,
		int seed)
{
	struct member *m;
	int i;

	for (i = 0; i < FL.n; i++)
		if (!strcmp(FL.m[i].addr, addr) && FL.m[i].port == port) {
			if (node)
				FL.m[i].node = node;
			return &FL.m[i];
		}
	if (FL.n >= MAX_MEMBERS)
		return NULL;
	m = &FL.m[FL.n++];
	memset(m, 0, sizeof *m);
	snprintf(m->addr, sizeof m->addr, "%s", addr);
	m->port = port;
	m->node = node;
	m->seed = seed;
	return m;
}

/* connect a member that has no handle (rate-limited to one try a second); called under FL.mu,
 * which is let go for the dial: a host that does not answer holds no other route */
static void member_connect(struct member *m)
{
	long long t = now_ms();
	char addr[sizeof m->addr], err[sizeof m->err];
	int port = m->port;
	perfd_t *p;

	if (m->p || m->dialing || m->left || t - m->dial_at < 1000)
		return;
	m->dial_at = t;
	m->dialing = 1;
	memcpy(addr, m->addr, sizeof addr);
	pthread_mutex_unlock(&FL.mu);
	p = dial(addr, port, err, sizeof err);
	pthread_mutex_lock(&FL.mu);
	m->dialing = 0;
	if (!p) {
		snprintf(m->err, sizeof m->err, "%s", err);
		return;
	}
	m->p = p;
	m->err[0] = 0;
	if (FL.enable[0] && perfd_enable(m->p, FL.enable) != 0)
		logmsg("%s:%d: enable after reconnect: %s", m->addr, m->port,
			perfd_error(m->p));
}

static void member_drop(struct member *m, const char *why)
{
	if (m->p) {
		perfd_free(m->p);
		m->p = NULL;
	}
	if (why != m->err)                 /* already said: an overlapping snprintf is undefined */
		snprintf(m->err, sizeof m->err, "%s", why ? why : "lost");
	free(m->stats); free(m->members); free(m->clients);
	m->stats = m->members = m->clients = NULL;
	m->stats_at = m->members_at = m->clients_at = 0;
}

static const char *member_tree(struct member *m, int which);
static int jget(const char *body, const char *key, char *out, size_t cap);

/* a members tree names every member with "addr", "port", "node" in that order and "self"
 * on its own entry (pc_members_tree), so they are read in order without a full JSON parser */
static void learn_from(struct member *src, const char *json)
{
	const char *p = json;

	for (;;) {
		char addr[64], port_s[16], node_s[16], st[16] = "";
		const char *a = strstr(p, "\"addr\":"), *next, *q;
		size_t n;
		int port, node, self;

		if (!a)
			return;
		q = a + 7;
		if (*q != '"')
			return;
		q++;
		n = strcspn(q, "\"");
		if (n == 0 || n >= sizeof addr)
			return;
		memcpy(addr, q, n);
		addr[n] = 0;
		next = strstr(q + n, "\"addr\":");
		if (jget(q + n, "port", port_s, sizeof port_s) != 1 ||
		    jget(q + n, "node", node_s, sizeof node_s) != 1)
			return;
		port = atoi(port_s);
		node = atoi(node_s);
		jget(q + n, "state", st, sizeof st);
		q = strstr(q + n, "\"self\":");
		self = q && (!next || q < next) && !strncmp(q + 7, "true", 4);
		/* one the lister holds as gone is not learned, nor counted as listed */
		if (port > 0 && strcmp(st, "gone")) {
			struct member *m = member_add(addr, port, node, 0);

			if (m)
				m->listed = 1;
		}
		if (self && node)
			src->node = node;
		p = next ? next : q + n;
		if (!next)
			return;
	}
}

/* every member we know is asked for the member list it holds (cached like
 * the page's own read of it); whoever is named and unknown gets a handle */
static void learn(void)
{
	long long t = now_ms();
	int i, answered = 0;

	if (t - FL.learned_at < CF.refresh_ms)
		return;
	FL.learned_at = t;
	for (i = 0; i < FL.n; i++)
		FL.m[i].listed = 0;
	for (i = 0; i < FL.n; i++) {
		struct member *m = &FL.m[i];
		const char *j;

		member_connect(m);
		if (!m->p)
			continue;
		j = member_tree(m, 1);
		if (j) {
			learn_from(m, j);
			answered++;
		}
	}
	/* no list read this pass: nothing is known about who left */
	for (i = 0; answered && i < FL.n; i++) {
		struct member *m = &FL.m[i];

		if (m->seed || m->p || m->listed) {
			if (m->left) {
				logmsg("%s:%d is in the fleet again", m->addr, m->port);
				m->err[0] = 0;
			}
			m->unlisted = m->left = 0;
		} else if (!m->left && ++m->unlisted >= LEFT_PASSES) {
			m->left = 1;
			snprintf(m->err, sizeof m->err, "left");
			logmsg("%s:%d left the fleet (no member lists it, %d passes without an "
				"answer) - not dialled until one lists it again", m->addr, m->port,
				LEFT_PASSES);
		}
	}
}

/* the tree @which of member @m, from the cache or the daemon; NULL with
 * the error in m->err */
static const char *member_tree(struct member *m, int which)
{
	char **slot = which == 0 ? &m->stats : which == 1 ? &m->members
		: &m->clients;
	long long *at = which == 0 ? &m->stats_at : which == 1 ? &m->members_at
		: &m->clients_at;
	long long t = now_ms();
	char *r;

	if (*slot && t - *at < CF.cache_ms)
		return *slot;
	member_connect(m);
	if (!m->p)
		return NULL;
	r = which == 0 ? perfd_stats(m->p, NULL) : which == 1
		? perfd_members(m->p) : perfd_clients(m->p, 200);
	if (!r) {
		int k = perfd_error_kind(m->p);

		snprintf(m->err, sizeof m->err, "%s", perfd_error(m->p));
		if (k == PERFD_E_TRANSPORT || k == PERFD_E_AUTH ||
		    k == PERFD_E_REFUSED)
			member_drop(m, m->err);
		return NULL;
	}
	free(*slot);
	/* perfd's values are freed with perfd_free_value; keep our own copy
	 * so one free() serves every slot */
	*slot = strdup(r);
	perfd_free_value(r);
	*at = t;
	return *slot;
}

static struct member *member_by_node(int node)
{
	int i;

	/* a node ASKED for is that node or none: the default below would show another
	 * node's figures, and run an action naming a node on another */
	if (node > 0) {
		for (i = 0; i < FL.n; i++)
			if (FL.m[i].node == node)
				return &FL.m[i];
		return NULL;
	}
	/* the default: the first seed that answers, then any member that does (a dead
	 * first seed must not be the page's node), then the first seed so the error names it */
	for (i = 0; i < FL.n; i++)
		if (FL.m[i].seed && FL.m[i].p)
			return &FL.m[i];
	for (i = 0; i < FL.n; i++)
		if (FL.m[i].p)
			return &FL.m[i];
	for (i = 0; i < FL.n; i++)
		if (FL.m[i].seed)
			return &FL.m[i];
	return FL.n ? &FL.m[0] : NULL;
}

/* ---- sessions and the lockout ------------------------------------------ */
struct lock {
	char addr[64];
	int fails;
	long long until;
	long long last;
};
static struct lock LOCKS[MAX_LOCK];
static pthread_mutex_t LOCKS_MU = PTHREAD_MUTEX_INITIALIZER;   /* the HTTP threads share LOCKS */
/* the budget over every address: a client rotating through more addresses than LOCKS holds (one
 * IPv6 /64 is plenty) evicts its own counts before any reaches lockout_after, so wrong secrets
 * are also counted together - LOCK_BUDGET x lockout_after of them within lockout_s, from anyone,
 * and every address is refused for lockout_s */
#define LOCK_BUDGET 8
static struct {
	long long fails, since, until;
} LOCKALL;
/* the all-address lockout must not keep the operators out: it does not apply to this host (a
 * loopback socket peer that is not a trusted proxy) nor to an address that opened a session within
 * the last LOCK_OK_WINDOWS x lockout_s.  Only a holder of the secret adds an entry, so the table
 * holds the operators' addresses; past MAX_OK of them the least recent success gives way. */
#define MAX_OK 64
#define LOCK_OK_WINDOWS 10
static struct {
	char addr[64];
	long long at;
} OKS[MAX_OK];

/* under LOCKS_MU: @addr opened a session recently */
static int recent_ok(const char *addr, long long t)
{
	long long keep = (long long)LOCK_OK_WINDOWS * CF.lockout_s * 1000;
	int i;

	for (i = 0; i < MAX_OK; i++)
		if (OKS[i].at && !strcmp(OKS[i].addr, addr))
			return t - OKS[i].at <= keep;
	return 0;
}

/* @addr's slot; a new address takes the least recent slot that is not locked out - a locked-out
 * address is never evicted, or a flood of new ones would set it free.  NULL: every slot is
 * locked out, and the caller treats the address as locked out too. */
static struct lock *lock_slot(const char *addr)
{
	long long t = now_ms();
	int i, oldest = -1;

	for (i = 0; i < MAX_LOCK; i++)
		if (!strcmp(LOCKS[i].addr, addr))
			return &LOCKS[i];
	for (i = 0; i < MAX_LOCK; i++)
		if (LOCKS[i].until <= t && (oldest < 0 || LOCKS[i].last < LOCKS[oldest].last))
			oldest = i;
	if (oldest < 0)
		return NULL;
	memset(&LOCKS[oldest], 0, sizeof LOCKS[oldest]);
	snprintf(LOCKS[oldest].addr, sizeof LOCKS[oldest].addr, "%s", addr);
	return &LOCKS[oldest];
}

/* @local: the socket peer is this host and not a proxy for another - the all-address lockout
 * does not cover it; @addr's own lockout does */
static int locked_out(const char *addr, int local)
{
	struct lock *l;
	long long t = now_ms();
	int out;

	pthread_mutex_lock(&LOCKS_MU);
	l = lock_slot(addr);
	if (l)
		l->last = t;
	out = !l || l->until > t ||
		(LOCKALL.until > t && !local && !recent_ok(addr, t));
	pthread_mutex_unlock(&LOCKS_MU);
	return out;
}

static void note_failure(const char *addr)
{
	struct lock *l;
	long long t = now_ms(), win = (long long)CF.lockout_s * 1000;

	pthread_mutex_lock(&LOCKS_MU);
	l = lock_slot(addr);
	if (l) {
		l->last = t;
		if (++l->fails >= CF.lockout_after) {
			l->until = l->last + win;
			l->fails = 0;
			logmsg("%s: %d wrong enable secrets - locked out for %d s", addr,
				CF.lockout_after, CF.lockout_s);
		}
	}
	if (t - LOCKALL.since > win) {
		LOCKALL.since = t;
		LOCKALL.fails = 0;
	}
	if (++LOCKALL.fails >= (long long)LOCK_BUDGET * CF.lockout_after) {
		LOCKALL.until = t + win;
		LOCKALL.fails = 0;
		LOCKALL.since = t;
		logmsg("%lld wrong enable secrets from all addresses within %d s - every "
			"address locked out for %d s", (long long)LOCK_BUDGET * CF.lockout_after,
			CF.lockout_s, CF.lockout_s);
	}
	pthread_mutex_unlock(&LOCKS_MU);
}

static void note_success(const char *addr)
{
	struct lock *l;
	long long t = now_ms();
	int i, k = 0;

	pthread_mutex_lock(&LOCKS_MU);
	l = lock_slot(addr);
	if (l) {
		l->fails = 0;
		l->until = 0;
	}
	/* its own entry, else the least recent one (an unused entry has at 0) */
	for (i = 0; i < MAX_OK; i++) {
		if (OKS[i].at && !strcmp(OKS[i].addr, addr)) {
			k = i;
			break;
		}
		if (OKS[i].at < OKS[k].at)
			k = i;
	}
	snprintf(OKS[k].addr, sizeof OKS[k].addr, "%s", addr);
	OKS[k].at = t;
	pthread_mutex_unlock(&LOCKS_MU);
}

/* stateless sessions: a token is hex nonce || secretbox(expiry (8 bytes, unix s, BE) || the
 * enable secret) under the shared session_key, so any instance opens it - no stickiness */
#define SECRET_MAX 256
#define TOKEN_BIN_MAX (crypto_secretbox_NONCEBYTES + crypto_secretbox_MACBYTES + 8 + SECRET_MAX)
#define TOKEN_MAX (2 * TOKEN_BIN_MAX + 1)

static void token_make(const char *secret, char *out, size_t cap)
{
	unsigned char m[8 + SECRET_MAX], c[TOKEN_BIN_MAX];
	size_t sl = strlen(secret), ml;
	unsigned long long exp = (unsigned long long)time(NULL) +
		(unsigned long long)CF.session_s;
	int i;

	if (sl >= SECRET_MAX)
		sl = SECRET_MAX - 1;
	ml = 8 + sl;
	for (i = 0; i < 8; i++)
		m[i] = (unsigned char)(exp >> (56 - 8 * i));
	memcpy(m + 8, secret, sl);
	randombytes_buf(c, crypto_secretbox_NONCEBYTES);
	crypto_secretbox_easy(c + crypto_secretbox_NONCEBYTES, m, ml, c, CF.key);
	sodium_bin2hex(out, cap, c, crypto_secretbox_NONCEBYTES +
		crypto_secretbox_MACBYTES + ml);
	sodium_memzero(m, sizeof m);
}

/* 1 with the secret in @secret when @tok is ours and not expired */
static int token_open(const char *tok, char *secret, size_t scap)
{
	unsigned char c[TOKEN_BIN_MAX], m[8 + SECRET_MAX];
	size_t cl = 0, ml, i;
	unsigned long long exp = 0;

	if (!tok || sodium_hex2bin(c, sizeof c, tok, strlen(tok), NULL, &cl,
	        NULL) != 0)
		return 0;
	if (cl < crypto_secretbox_NONCEBYTES + crypto_secretbox_MACBYTES + 9)
		return 0;
	ml = cl - crypto_secretbox_NONCEBYTES - crypto_secretbox_MACBYTES;
	if (crypto_secretbox_open_easy(m, c + crypto_secretbox_NONCEBYTES,
	        cl - crypto_secretbox_NONCEBYTES, c, CF.key) != 0)
		return 0;
	for (i = 0; i < 8; i++)
		exp = (exp << 8) | m[i];
	if ((unsigned long long)time(NULL) >= exp || ml - 8 >= scap) {
		sodium_memzero(m, sizeof m);
		return 0;
	}
	memcpy(secret, m + 8, ml - 8);
	secret[ml - 8] = 0;
	sodium_memzero(m, sizeof m);
	return 1;
}

/* the secret a token carried becomes this instance's: raised on every
 * connected handle once, and on each re-dial after (member_connect) */
static void adopt_secret(const char *secret)
{
	int i;

	pthread_mutex_lock(&FL.mu);
	if (strcmp(FL.enable, secret)) {
		snprintf(FL.enable, sizeof FL.enable, "%s", secret);
		for (i = 0; i < FL.n; i++)
			if (FL.m[i].p && perfd_enable(FL.m[i].p, secret) != 0)
				logmsg("%s:%d: enable from a session token: %s", FL.m[i].addr,
					FL.m[i].port, perfd_error(FL.m[i].p));
		logmsg("privileged session adopted from a token (another instance "
			"issued it, or this one before a restart)");
	}
	pthread_mutex_unlock(&FL.mu);
}

static int any_enabled(void)
{
	return FL.enable[0] != 0;
}

/* ---- tiny JSON helpers ------------------------------------------------- */
struct sb {
	char *s;
	size_t n, cap;
	int oom;
};

static void sb_put(struct sb *b, const char *s, size_t n)
{
	if (b->oom)
		return;
	if (b->n + n + 1 > b->cap) {
		size_t nc = b->cap ? b->cap * 2 : 1024;
		char *ns;

		while (nc < b->n + n + 1)
			nc *= 2;
		ns = realloc(b->s, nc);
		if (!ns) {
			b->oom = 1;
			return;
		}
		b->s = ns;
		b->cap = nc;
	}
	memcpy(b->s + b->n, s, n);
	b->n += n;
	b->s[b->n] = 0;
}

static void sb_str(struct sb *b, const char *s)
{
	sb_put(b, s, strlen(s));
}

static void sb_fmt(struct sb *b, const char *fmt, ...)
{
	char tmp[512];
	va_list ap;
	int n;

	va_start(ap, fmt);
	n = vsnprintf(tmp, sizeof tmp, fmt, ap);
	va_end(ap);
	if (n < 0)
		return;
	sb_put(b, tmp, (size_t)n < sizeof tmp ? (size_t)n : sizeof tmp - 1);
}

/* a JSON string literal, every byte escaped that must be */
static void sb_jstr(struct sb *b, const char *s)
{
	sb_put(b, "\"", 1);
	for (; *s; s++) {
		unsigned char c = (unsigned char)*s;

		if (c == '"' || c == '\\') {
			char e[2] = { '\\', (char)c };

			sb_put(b, e, 2);
		} else if (c < 0x20 || c == 0x7f || c == '<' || c == '>' ||
		           c == '&') {
			/* control bytes, and the HTML-significant three: a JSON
			 * body that is never HTML-active costs nothing more */
			sb_fmt(b, "\\u%04x", c);
		} else {
			sb_put(b, (const char *)&c, 1);
		}
	}
	sb_put(b, "\"", 1);
}

/* the value of "key" in a flat JSON body: a string (unescaped into @out) or a number; 1 found,
 * 0 absent, -1 malformed - bodies are three keys deep at most, so no full parser */
/* where @key stands as a member of the object that opens at the first '{' of @at itself, not
 * of an object nested in it: the cluster tree's "lane" has its own peers_up (0 with no lane),
 * which a plain search found first, so every node read as seeing none of its peers; NULL if absent */
static const char *jtop(const char *at, const char *key)
{
	size_t kl = strlen(key);
	int depth = 0, str = 0;
	const char *p = strchr(at, '{');

	for (; p && *p; p++) {
		if (str) {
			if (*p == '\\' && p[1])
				p++;
			else if (*p == '"')
				str = 0;
			continue;
		}
		if (*p == '{' || *p == '[')
			depth++;
		else if (*p == '}' || *p == ']') {
			if (--depth == 0)
				return NULL;
		} else if (*p == '"') {
			if (depth == 1 && !strncmp(p + 1, key, kl) && p[1 + kl] == '"')
				return p;
			str = 1;
		}
	}
	return NULL;
}

static int jget(const char *body, const char *key, char *out, size_t cap)
{
	char pat[80];
	const char *p = body, *q;
	size_t o = 0;

	snprintf(pat, sizeof pat, "\"%s\"", key);
	for (;;) {
		p = strstr(p, pat);
		if (!p)
			return 0;
		q = p + strlen(pat);
		while (*q == ' ' || *q == '\t' || *q == '\n' || *q == '\r')
			q++;
		if (*q == ':')
			break;
		p = q;
	}
	q++;
	while (*q == ' ' || *q == '\t' || *q == '\n' || *q == '\r')
		q++;
	if (*q == '"') {
		q++;
		while (*q && *q != '"') {
			char c = *q++;

			if (c == '\\') {
				char e = *q++;

				if (!e)
					return -1;
				if (e == 'u') {
					unsigned v = 0;
					int i;

					for (i = 0; i < 4; i++) {
						char h = *q++;

						v <<= 4;
						if (h >= '0' && h <= '9') v |= (unsigned)(h - '0');
						else if (h >= 'a' && h <= 'f') v |= (unsigned)(h - 'a' + 10);
						else if (h >= 'A' && h <= 'F') v |= (unsigned)(h - 'A' + 10);
						else return -1;
					}
					if (v > 0x7f)
						return -1;      /* ASCII names and secrets only */
					c = (char)v;
				} else {
					c = e == 'n' ? '\n' : e == 't' ? '\t' : e == 'r' ? '\r'
						: e == 'b' ? '\b' : e == 'f' ? '\f' : e;
				}
			}
			if (o + 1 >= cap)
				return -1;
			out[o++] = c;
		}
		if (*q != '"')
			return -1;
		out[o] = 0;
		return 1;
	}
	while ((*q >= '0' && *q <= '9') || *q == '-') {
		if (o + 1 >= cap)
			return -1;
		out[o++] = *q++;
	}
	if (!o)
		return -1;
	out[o] = 0;
	return 1;
}

/* ---- responses --------------------------------------------------------- */
static char PAGE_CSP[512];

/* the daemon's rule (proto.c): script-src is the SHA-256 of the page's one inline <script>,
 * so an injected script does not run; connect-src keeps the page talking to this tool only */
static void csp_build(void)
{
	const char *pg = pc_status_page;
	const char *a = strstr(pg, "<script>");
	const char *b = a ? strstr(a, "</script>") : NULL;
	unsigned char h[crypto_hash_sha256_BYTES];
	char b64[64];

	if (!a || !b) {
		snprintf(PAGE_CSP, sizeof PAGE_CSP, "default-src 'none'; style-src "
			"'unsafe-inline'; img-src data:; connect-src 'self'; "
			"base-uri 'none'; form-action 'none'; frame-ancestors 'none'");
		return;
	}
	a += 8;
	crypto_hash_sha256(h, (const unsigned char *)a, (size_t)(b - a));
	sodium_bin2base64(b64, sizeof b64, h, sizeof h,
		sodium_base64_VARIANT_ORIGINAL);
	snprintf(PAGE_CSP, sizeof PAGE_CSP, "default-src 'none'; script-src "
		"'sha256-%s'; style-src 'unsafe-inline'; img-src data:; "
		"connect-src 'self'; base-uri 'none'; form-action 'none'; "
		"frame-ancestors 'none'", b64);
}

static MHD_RESULT send_bytes(struct MHD_Connection *c, unsigned status,
		const char *ctype, const char *body, size_t blen, int is_page)
{
	struct MHD_Response *r = MHD_create_response_from_buffer(blen,
		(void *)body, MHD_RESPMEM_MUST_COPY);
	MHD_RESULT rc;

	if (!r)
		return MHD_NO;
	MHD_add_response_header(r, "Content-Type", ctype);
	MHD_add_response_header(r, "X-Content-Type-Options", "nosniff");
	MHD_add_response_header(r, "Referrer-Policy", "no-referrer");
	MHD_add_response_header(r, "X-Frame-Options", "DENY");
	MHD_add_response_header(r, "Cache-Control", "no-store");
	if (is_page)
		MHD_add_response_header(r, "Content-Security-Policy", PAGE_CSP);
	rc = MHD_queue_response(c, status, r);
	MHD_destroy_response(r);
	return rc;
}

static MHD_RESULT send_json(struct MHD_Connection *c, unsigned status,
		const char *json)
{
	return send_bytes(c, status, "application/json", json, strlen(json), 0);
}

static MHD_RESULT send_err(struct MHD_Connection *c, unsigned status,
		const char *msg)
{
	struct sb b = { 0 };
	MHD_RESULT rc;

	sb_str(&b, "{\"error\":");
	sb_jstr(&b, msg);
	sb_str(&b, "}");
	rc = b.oom ? MHD_NO : send_json(c, status, b.s);
	free(b.s);
	return rc;
}

/* 1: @out is the socket peer itself, not a trusted proxy (whose requests carry other clients) */
static int client_addr(struct MHD_Connection *c, char *out, size_t cap)
{
	const union MHD_ConnectionInfo *ci = MHD_get_connection_info(c,
		MHD_CONNECTION_INFO_CLIENT_ADDRESS);
	const struct sockaddr *sa = ci ? ci->client_addr : NULL;
	int i;

	snprintf(out, cap, "?");
	if (!sa)
		return 0;
	if (sa->sa_family == AF_INET) {
		pc_addr ca;

		memset(&ca, 0, sizeof ca);
		memcpy(&ca.in4, sa, sizeof ca.in4);
		pc_addr_ntop(&ca, out, cap);
	} else if (sa->sa_family == AF_INET6)   /* no %scope: matched to trusted */
		inet_ntop(AF_INET6, &((const struct sockaddr_in6 *)sa)->sin6_addr,
			out, (socklen_t)cap);
	/* behind a trusted proxy the client is the LAST X-Forwarded-For entry (the one the
	 * proxy saw), so the lockout counts per browser; any other peer's header is ignored */
	for (i = 0; i < CF.ntrusted; i++)
		if (!strcmp(CF.trusted[i], out)) {
			const char *xff = MHD_lookup_connection_value(c,
				MHD_HEADER_KIND, "X-Forwarded-For");
			const char *last;
			size_t n;

			if (!xff || !*xff)
				return 0;
			last = strrchr(xff, ',');
			last = last ? last + 1 : xff;
			while (*last == ' ' || *last == '\t')
				last++;
			n = strcspn(last, " \t");
			if (n == 0 || n >= cap)
				return 0;
			memcpy(out, last, n);
			out[n] = 0;
			return 0;
		}
	return 1;
}

/* the socket's own peer (never X-Forwarded-For) is this host */
static int peer_loopback(struct MHD_Connection *c)
{
	const union MHD_ConnectionInfo *ci = MHD_get_connection_info(c,
		MHD_CONNECTION_INFO_CLIENT_ADDRESS);
	const struct sockaddr *sa = ci ? ci->client_addr : NULL;

	if (sa && sa->sa_family == AF_INET)
		return (ntohl(((const struct sockaddr_in *)(const void *)sa)->sin_addr.s_addr)
			>> 24) == 127;
	if (sa && sa->sa_family == AF_INET6) {
		const struct in6_addr *a = &((const struct sockaddr_in6 *)
			(const void *)sa)->sin6_addr;

		return IN6_IS_ADDR_LOOPBACK(a) ||
			(IN6_IS_ADDR_V4MAPPED(a) && a->s6_addr[12] == 127);
	}
	return 0;
}

/* ---- the routes -------------------------------------------------------- */
static int node_arg(struct MHD_Connection *c)
{
	const char *v = MHD_lookup_connection_value(c, MHD_GET_ARGUMENT_KIND,
		"node");

	return v ? atoi(v) : 0;
}

/* no member for a request - the node asked for named, so the page
 * says that node is away instead of showing another's figures */
static MHD_RESULT no_member(struct MHD_Connection *c, int node)
{
	char err[200];

	if (node <= 0)
		return send_err(c, 503, "no member known - check the seeds");
	snprintf(err, sizeof err, "node %d is not a member this tool knows now "
		"- it left, is restarting, or never was one; nothing was done",
		node);
	return send_err(c, 503, err);
}

static MHD_RESULT route_tree(struct MHD_Connection *c, int which)
{
	struct member *m;
	const char *t;
	char err[400];
	MHD_RESULT rc;

	pthread_mutex_lock(&FL.mu);
	learn();
	m = member_by_node(node_arg(c));
	if (!m) {
		pthread_mutex_unlock(&FL.mu);
		return no_member(c, node_arg(c));
	}
	t = member_tree(m, which);
	if (!t) {
		snprintf(err, sizeof err, "node %s:%d: %s", m->addr, m->port,
			m->err[0] ? m->err : "no answer");
		pthread_mutex_unlock(&FL.mu);
		return send_err(c, 502, err);
	}
	rc = send_bytes(c, 200, "application/json", t, strlen(t), 0);
	pthread_mutex_unlock(&FL.mu);
	return rc;
}

/* the collections of one member's stats as [{"name","entries"}]: a scan of the JSON
 * text, where each collection is an object with "name" first and "entries" after */
/* the end of the JSON array that starts at @p (which points at its '['):
 * brackets counted, strings skipped; NULL when unterminated */
static const char *json_array_end(const char *p)
{
	int depth = 0, instr = 0;

	for (; *p; p++) {
		if (instr) {
			if (*p == '\\' && p[1])
				p++;
			else if (*p == '"')
				instr = 0;
			continue;
		}
		if (*p == '"')
			instr = 1;
		else if (*p == '[' || *p == '{')
			depth++;
		else if (*p == ']' || *p == '}') {
			if (--depth == 0)
				return p;
		}
	}
	return NULL;
}

/* the value after "key": at the TOP level of the object [o, oe] (o at its '{'), since
 * a collection's nested rows (the write-through commands) carry a "name" of their own */
static const char *obj_top_key(const char *o, const char *oe, const char *key)
{
	size_t kl = strlen(key);
	int depth = 0, instr = 0;
	const char *p;

	for (p = o; p < oe; p++) {
		if (instr) {
			if (*p == '\\' && p + 1 < oe)
				p++;
			else if (*p == '"')
				instr = 0;
			continue;
		}
		if (*p == '"') {
			if (depth == 1 && (size_t)(oe - p) > kl + 2 &&
			    !memcmp(p + 1, key, kl) && p[kl + 1] == '"' && p[kl + 2] == ':')
				return p + kl + 3;
			instr = 1;
		} else if (*p == '{' || *p == '[')
			depth++;
		else if (*p == '}' || *p == ']')
			depth--;
	}
	return NULL;
}

static void sb_collections(struct sb *b, const char *stats)
{
	const char *p = stats ? strstr(stats, "\"collections\":[") : NULL;
	const char *end = p ? json_array_end(p + 14) : NULL;
	const char *q;
	int any = 0;

	sb_str(b, "[");
	/* each ELEMENT of the array is one collection: its own top-level
	 * "name", "entries" and (under an upstream) "shadow_entries" */
	for (q = p && end ? p + 15 : NULL; q && q < end; ) {
		const char *oe, *nm, *e, *ent, *sh;
		char name[80];
		size_t n;

		while (q < end && *q != '{')
			q++;
		if (q >= end || !(oe = json_array_end(q)) || oe > end)
			break;
		nm = obj_top_key(q, oe, "name");
		if (nm && *nm == '"' && (e = memchr(nm + 1, '"', (size_t)(oe - nm - 1)))) {
			n = (size_t)(e - nm - 1);
			if (n >= sizeof name)
				n = sizeof name - 1;
			memcpy(name, nm + 1, n);
			name[n] = 0;
			ent = obj_top_key(q, oe, "entries");
			sb_fmt(b, "%s{\"name\":", any ? "," : "");
			sb_jstr(b, name);
			sb_fmt(b, ",\"entries\":%lld", ent ? atoll(ent) : -1LL);
			/* the through copies this member holds (its upstream's shadow): one
			 * per key in shard, K per key in spread, one per member in eager */
			sh = NULL;
			{
				const char *x = q;

				while ((x = memchr(x, '"', (size_t)(oe - x))) && x < oe) {
					if ((size_t)(oe - x) > 17 && !memcmp(x, "\"shadow_entries\":", 17)) {
						sh = x + 17;
						break;
					}
					x++;
				}
			}
			if (sh)
				sb_fmt(b, ",\"copies\":%lld", atoll(sh));
			sb_str(b, "}");
			any = 1;
		}
		q = oe + 1;
	}
	sb_str(b, "]");
}

/* ---- the fleet's distinct keys: the register-wise max of the members' HyperLogLog
 * sketches (the `sketch` verb) is the union's; fetched once in SK_TTL_S per member */
#define SK_M     4096
#define SK_TTL_S 10
#define SK_MAX   512
static struct sk_ent {
	int node;
	char col[80];
	time_t fetched;
	long long walked_at;
	int ok;
	unsigned char r[SK_M];
} SK[SK_MAX];
static int SKN;

static const struct sk_ent *sk_get(struct member *m, const char *col)
{
	struct sk_ent *e = NULL;
	time_t now = time(NULL);
	struct sb q = { 0 };
	char b64[SK_M * 2], num[32], hn[32];
	char *rep;
	size_t bl = 0;
	size_t cl = strlen(col);
	int i;

	if (cl >= sizeof SK[0].col)            /* no such collection name */
		return NULL;
	for (i = 0; i < SKN; i++)
		if (SK[i].node == m->node && !strcmp(SK[i].col, col)) {
			e = &SK[i];
			break;
		}
	if (e && now - e->fetched < SK_TTL_S)
		return e->ok ? e : NULL;
	if (!e) {
		if (SKN < SK_MAX) {
			e = &SK[SKN++];
		} else {                       /* full: reuse the stalest */
			e = &SK[0];
			for (i = 1; i < SK_MAX; i++)
				if (SK[i].fetched < e->fetched)
					e = &SK[i];
		}
		memset(e, 0, sizeof *e);
		e->node = m->node;
		memcpy(e->col, col, cl + 1);
	}
	e->fetched = now;
	e->ok = 0;
	if (!m->p)
		return NULL;
	/* an older daemon: ask once a connection (an upgrade restarts it, so the
	 * re-dial asks again), not every 10 s; an hour bounds a reused handle */
	if (m->p == m->nosk_p && now - m->nosk_at < 3600)
		return NULL;
	sb_str(&q, "{\"col\":");
	sb_jstr(&q, col);
	sb_str(&q, "}");
	rep = q.oom ? NULL : perfd_command(m->p, "sketch", q.s);
	free(q.s);
	if (!rep) {                        /* an older daemon, or no walk yet */
		const char *er = perfd_error(m->p);

		/* an older daemon's words, as perfd.h documents them: libperfd
		 * hands the binary door's "unknown verb" on as "method not found" */
		if (er && (strstr(er, "method not found") || strstr(er, "unknown verb"))) {
			m->nosk_p = m->p;
			m->nosk_at = now;
		}
		return NULL;
	}
	/* the same hash on every member, or the registers do not merge */
	if (jget(rep, "p", num, sizeof num) == 1 && atoi(num) == 12 &&
	    jget(rep, "hash", hn, sizeof hn) == 1 && !strcmp(hn, "fnv1a64+fmix64") &&
	    jget(rep, "registers", b64, sizeof b64) == 1 &&
	    sodium_base642bin(e->r, SK_M, b64, strlen(b64), NULL, &bl, NULL,
	        sodium_base64_VARIANT_ORIGINAL) == 0 && bl == SK_M) {
		e->ok = 1;
		if (jget(rep, "walked_at", num, sizeof num) == 1)
			e->walked_at = atoll(num);
	}
	perfd_free_value(rep);
	return e->ok ? e : NULL;
}

/* HyperLogLog's estimate, with the small-range (linear counting) form
 * where it is the better one; 64-bit hashes need no large-range form */
static double sk_estimate(const unsigned char *reg)
{
	double m = SK_M, sum = 0, est, alpha = 0.7213 / (1.0 + 1.079 / m);
	int j, zeros = 0;

	for (j = 0; j < SK_M; j++) {
		sum += ldexp(1.0, -(int)reg[j]);
		if (!reg[j])
			zeros++;
	}
	est = alpha * m * m / sum;
	if (est <= 2.5 * m && zeros)
		est = m * log(m / (double)zeros);
	return est;
}

/* the collections' names in one member's stats, each once */
static int coll_names(const char *stats, char names[][80], int n, int max)
{
	const char *p = stats ? strstr(stats, "\"collections\":[") : NULL;
	const char *end = p ? json_array_end(p + 14) : NULL;
	const char *q;

	for (q = p && end ? p + 15 : NULL; q && q < end && n < max; ) {
		const char *oe, *nm, *e;
		int k, dup = 0;

		while (q < end && *q != '{')
			q++;
		if (q >= end || !(oe = json_array_end(q)) || oe > end)
			break;
		nm = obj_top_key(q, oe, "name");
		if (nm && *nm == '"' && (e = memchr(nm + 1, '"', (size_t)(oe - nm - 1))) &&
		    (size_t)(e - nm - 1) < 80) {
			char nmv[80];

			memcpy(nmv, nm + 1, (size_t)(e - nm - 1));
			nmv[e - nm - 1] = 0;
			for (k = 0; k < n; k++)
				if (!strcmp(names[k], nmv))
					dup = 1;
			if (!dup)
				snprintf(names[n++], 80, "%s", nmv);
		}
		q = oe + 1;
	}
	return n;
}

static void sb_distinct(struct sb *b)
{
	static char names[2 * 64][80];       /* 64 a node; a rename in flight can differ */
	unsigned char u[SK_M];
	int nn = 0, i, j, k;

	for (i = 0; i < FL.n; i++)
		nn = coll_names(member_tree(&FL.m[i], 0), names, nn, 2 * 64);
	sb_str(b, ",\"distinct\":{");
	for (k = 0; k < nn; k++) {
		int got = 0, of = 0;
		long long oldest = 0;

		memset(u, 0, sizeof u);
		for (i = 0; i < FL.n; i++) {
			const struct sk_ent *e;

			if (!FL.m[i].p)
				continue;
			of++;
			e = sk_get(&FL.m[i], names[k]);
			if (!e)
				continue;
			for (j = 0; j < SK_M; j++)
				if (e->r[j] > u[j])
					u[j] = e->r[j];
			if (!oldest || e->walked_at < oldest)
				oldest = e->walked_at;
			got++;
		}
		sb_str(b, k ? "," : "");
		sb_jstr(b, names[k]);
		if (got)
			sb_fmt(b, ":{\"estimate\":%.0f,\"members\":%d,\"of\":%d,\"oldest_walk_s\":%lld}",
				sk_estimate(u), got, of, oldest ? (long long)time(NULL) - oldest : -1LL);
		else
			sb_fmt(b, ":{\"estimate\":null,\"members\":0,\"of\":%d}", of);
	}
	sb_str(b, "}");
}

/* S536: the numeric value after "key": inside [from, to), or -1 */
static long long jnum_in(const char *from, const char *to, const char *key)
{
	char pat[40];
	const char *k;

	snprintf(pat, sizeof pat, "\"%s\":", key);
	k = strstr(from, pat);
	if (!k || k >= to)
		return -1;
	return strtoll(k + strlen(pat) + strspn(k + strlen(pat), " "), NULL, 10);
}

/* the peers one member's /stats says it does not ask now (cluster.peers[].unavailable_ms > 0):
 * their node ids and for how long; flat entries, so one '{' to the next '}' is one peer */
static int peers_marked(const char *st, int *node, long long *ms, int max)
{
	const char *cl = st ? strstr(st, "\"cluster\":") : NULL, *pk, *end, *o, *c;
	int n = 0;

	if (!cl || !(pk = jtop(cl + 10, "peers")) || !(end = strchr(pk, ']')))
		return 0;
	for (o = strchr(pk, '{'); o && o < end && n < max; o = strchr(c, '{')) {
		long long u, id;

		if (!(c = strchr(o, '}')) || c > end)
			break;
		u = jnum_in(o, c, "unavailable_ms");
		id = jnum_in(o, c, "node");
		if (u > 0 && id > 0) {
			node[n] = (int)id;
			ms[n++] = u;
		}
	}
	return n;
}

/* S537: the peers one member's /stats gives the fleet's DEGRADED verdict
 * (cluster.peers[].degraded_verdict), with that member's own loss figures for each */
static int peers_degraded(const char *st, int *node, int *beats, int *answers, int max)
{
	const char *cl = st ? strstr(st, "\"cluster\":") : NULL, *pk, *end, *o, *c, *v;
	int n = 0;

	if (!cl || !(pk = jtop(cl + 10, "peers")) || !(end = strchr(pk, ']')))
		return 0;
	for (o = strchr(pk, '{'); o && o < end && n < max; o = strchr(c, '{')) {
		long long id;

		if (!(c = strchr(o, '}')) || c > end)
			break;
		v = strstr(o, "\"degraded_verdict\":");
		id = jnum_in(o, c, "node");
		if (v && v < c && !strncmp(v + 19 + strspn(v + 19, " "), "true", 4) && id > 0) {
			node[n] = (int)id;
			beats[n] = (int)jnum_in(o, c, "beats_lost_pct");
			answers[n++] = (int)jnum_in(o, c, "answers_lost_pct");
		}
	}
	return n;
}

/* what requests do with a member (the page's "serving" column): "yes" while READY, else its
 * state - "recovering", "connecting", "healing", "failed", "draining" (nothing is sent to it -
 * S536: only a READY node is asked), or "unavailable" while any peer marks it, or "degraded"
 * (S537) while the fleet's verdict on a READY one holds */
static const char *serving_word(const char *nst, int marked_by, int degraded_by)
{
	if (marked_by > 0)
		return "unavailable";
	if (degraded_by > 0 && !strcmp(nst, "ready"))
		return "degraded";
	if (!*nst)
		return "";
	if (!strcmp(nst, "ready"))
		return "yes";
	if (!strcmp(nst, "starting") || !strcmp(nst, "recovering"))
		return "recovering";
	return nst;
}

/* the fleet in one answer: every member's version, state, install mode, staged builds
 * and its collections' entry counts; unprivileged, the stats the cached ones */
static MHD_RESULT route_fleet(struct MHD_Connection *c)
{
	struct sb b = { 0 };
	MHD_RESULT rc;
	int i;

	/* S536: each node's marks over the others, counted per marked node */
	static int mk_node[MAX_MEMBERS], mk_by[MAX_MEMBERS];
	static long long mk_ms[MAX_MEMBERS];
	int nmk = 0;
	/* S537: the members' verdicts over the others, counted per degraded node, the worst loss */
	static int dg_node[MAX_MEMBERS], dg_by[MAX_MEMBERS], dg_b[MAX_MEMBERS], dg_a[MAX_MEMBERS];
	int ndg = 0;

	pthread_mutex_lock(&FL.mu);
	learn();
	for (i = 0; i < FL.n; i++) {
		int pn[64], j, k2, np;
		long long pm[64];

		if (!FL.m[i].p)
			continue;
		{
			int dn[64], db[64], da[64], nd, j2, k3;

			nd = peers_degraded(member_tree(&FL.m[i], 0), dn, db, da, 64);
			for (j2 = 0; j2 < nd; j2++) {
				for (k3 = 0; k3 < ndg && dg_node[k3] != dn[j2]; k3++)
					;
				if (k3 == ndg) {
					if (ndg == MAX_MEMBERS)
						continue;
					dg_node[ndg] = dn[j2];
					dg_by[ndg] = 0;
					dg_b[ndg] = dg_a[ndg] = -1;
					ndg++;
				}
				dg_by[k3]++;
				if (db[j2] > dg_b[k3])
					dg_b[k3] = db[j2];
				if (da[j2] > dg_a[k3])
					dg_a[k3] = da[j2];
			}
		}
		np = peers_marked(member_tree(&FL.m[i], 0), pn, pm, 64);
		for (j = 0; j < np; j++) {
			for (k2 = 0; k2 < nmk && mk_node[k2] != pn[j]; k2++)
				;
			if (k2 == nmk) {
				if (nmk == MAX_MEMBERS)
					continue;
				mk_node[nmk] = pn[j];
				mk_by[nmk] = 0;
				mk_ms[nmk++] = 0;
			}
			mk_by[k2]++;
			if (pm[j] > mk_ms[k2])
				mk_ms[k2] = pm[j];
		}
	}
	sb_str(&b, "{\"members\":[");
	for (i = 0; i < FL.n; i++) {
		struct member *m = &FL.m[i];
		const char *st = member_tree(m, 0);
		char ver[32] = "", rev[32] = "", tag[64] = "", mode[16] = "", stg[200] = "";
		char role[16] = "", mst[24] = "", pup[24] = "", nst[24] = "";
		int nref = 0, refm = 0, by = 0, k2, dby = 0, dbp = -1, dap = -1;
		long long bms = 0;
		char *us;

		for (k2 = 0; k2 < nmk; k2++)
			if (mk_node[k2] == m->node) {
				by = mk_by[k2];
				bms = mk_ms[k2];
			}
		for (k2 = 0; k2 < ndg; k2++)
			if (dg_node[k2] == m->node) {
				dby = dg_by[k2];
				dbp = dg_b[k2];
				dap = dg_a[k2];
			}
		if (st) {
			const char *ks = jtop(st, "state");

			if (ks)
				jget(ks, "state", nst, sizeof nst);
			jget(st, "version", ver, sizeof ver);
			jget(st, "rev", rev, sizeof rev);
			jget(st, "build_tag", tag, sizeof tag);
			/* the node's own view of the fleet: two masters, or members following
			 * different ones, is a split the page shows in red */
			{
				const char *cl = strstr(st, "\"cluster\":"), *rf, *re, *x, *k;

				if (cl) {
					/* the cluster object's own keys - nested trees carry some of the same names */
					if ((k = jtop(cl + 10, "role")))
						jget(k, "role", role, sizeof role);
					if ((k = jtop(cl + 10, "master")))
						jget(k, "master", mst, sizeof mst);
					if ((k = jtop(cl + 10, "peers_up")))
						jget(k, "peers_up", pup, sizeof pup);
					if ((rf = jtop(cl + 10, "refused")) && (re = strchr(rf, ']')))
						for (x = rf; (x = strstr(x + 1, "\"addr\"")) && x < re; ) {
							const char *mm = strstr(x, "\"master\":");

							nref++;
							if (mm && mm < re && !strncmp(mm + 9 + strspn(mm + 9, " "), "true", 4))
								refm++;
						}
				}
			}
		}
		if (m->p && (us = perfd_upgrade_status(m->p))) {
			const char *p = strstr(us, "\"staged\":["), *end = p ? strstr(p, "\"upload\":") : NULL;   /* a signer's text holds a ']' */
			size_t o = 0;

			jget(us, "install_mode", mode, sizeof mode);
			while (p && end && (p = strstr(p, "\"version\":\"")) && p < end) {
				const char *e = strchr(p + 11, '"');
				size_t n = e ? (size_t)(e - p - 11) : 0;

				if (!e || o + n + 2 >= sizeof stg)
					break;
				if (o)
					stg[o++] = ' ';
				memcpy(stg + o, p + 11, n);
				o += n;
				stg[o] = 0;
				p = e;
			}
			perfd_free_value(us);
		}
		sb_fmt(&b, "%s{\"node\":%d,\"addr\":", i ? "," : "", m->node);
		sb_jstr(&b, m->addr);
		sb_fmt(&b, ",\"port\":%d,\"state\":", m->port);
		sb_jstr(&b, m->left ? "left" : m->p ? "connected" : m->err[0] ? m->err : "dialling");
		sb_str(&b, ",\"version\":"); sb_jstr(&b, ver);
		sb_str(&b, ",\"rev\":"); sb_jstr(&b, rev);
		sb_str(&b, ",\"build_tag\":"); sb_jstr(&b, tag);
		sb_str(&b, ",\"role\":"); sb_jstr(&b, role);
		sb_fmt(&b, ",\"master\":%s,\"peers_up\":%s,\"refused\":%d,\"refused_master\":%d",
			mst[0] ? mst : "null", pup[0] ? pup : "null", nref, refm);
		sb_str(&b, ",\"node_state\":"); sb_jstr(&b, nst);
		sb_str(&b, ",\"serving\":"); sb_jstr(&b, m->p ? serving_word(nst, by, dby) : "");
		/* S537: how many members' /stats give the fleet's DEGRADED verdict on it, and the
		 * worst loss they measure (-1 = none said) */
		sb_fmt(&b, ",\"degraded_by\":%d,\"beats_lost_pct\":%d,\"answers_lost_pct\":%d",
			dby, dbp, dap);
		sb_fmt(&b, ",\"marked_by\":%d,\"marked_ms\":%lld", by, bms);
		sb_str(&b, ",\"install_mode\":"); sb_jstr(&b, mode);
		sb_str(&b, ",\"staged\":"); sb_jstr(&b, stg);
		sb_str(&b, ",\"collections\":");
		sb_collections(&b, st);
		sb_str(&b, "}");
	}
	sb_str(&b, "]");
	sb_distinct(&b);
	sb_str(&b, "}");
	pthread_mutex_unlock(&FL.mu);
	rc = b.oom ? MHD_NO : send_json(c, 200, b.s);
	free(b.s);
	return rc;
}

static MHD_RESULT route_session_get(struct MHD_Connection *c)
{
	struct sb b = { 0 };
	struct member *cur;
	MHD_RESULT rc;
	int i;

	pthread_mutex_lock(&FL.mu);
	learn();
	cur = member_by_node(node_arg(c));
	sb_fmt(&b, "{\"tool\":\"perfcached-dashboard\",\"version\":\"%s\","
		"\"node\":%d,\"enabled\":%s,\"actions\":true,\"nodes\":[",
		PC_DASH_VERSION, cur ? cur->node : 0, any_enabled() ? "true" : "false");
	for (i = 0; i < FL.n; i++) {
		struct member *m = &FL.m[i];

		sb_fmt(&b, "%s{\"node\":%d,\"addr\":", i ? "," : "", m->node);
		sb_jstr(&b, m->addr);
		sb_fmt(&b, ",\"port\":%d,\"state\":", m->port);
		sb_jstr(&b, m->left ? "left" : m->p ? "connected" : m->err[0] ? m->err : "dialling");
		sb_str(&b, "}");
	}
	sb_str(&b, "]}");
	pthread_mutex_unlock(&FL.mu);
	rc = b.oom ? MHD_NO : send_json(c, 200, b.s);
	free(b.s);
	return rc;
}

/* POST /session {"secret": ...}: enable on every member we hold; one that
 * refuses the secret fails the whole session (the fleet shares one) */
static MHD_RESULT route_session_post(struct MHD_Connection *c,
		const char *body, const char *from)
{
	char secret[SECRET_MAX], tok[TOKEN_MAX];
	struct sb b = { 0 };
	MHD_RESULT rc;
	int i, ok = 0, refused = 0;
	char why[200] = "";

	if (jget(body, "secret", secret, sizeof secret) != 1 || !secret[0])
		return send_err(c, 400, "a JSON body with \"secret\" is needed");
	pthread_mutex_lock(&FL.mu);
	learn();
	for (i = 0; i < FL.n; i++) {
		struct member *m = &FL.m[i];

		member_connect(m);
		if (!m->p)
			continue;
		if (perfd_enable(m->p, secret) == 0) {
			ok++;
		} else {
			refused++;
			snprintf(why, sizeof why, "%s", perfd_error(m->p));
		}
	}
	if (!ok && !refused) {
		/* no member was asked: nothing was learnt about the secret, so it is not
		 * counted as a wrong one - operators retrying through an outage lock
		 * nobody out */
		pthread_mutex_unlock(&FL.mu);
		sodium_memzero(secret, sizeof secret);
		logmsg("%s: enable not tried: no member reachable", from);
		return send_err(c, 503, "no member reachable - try again later");
	}
	if (refused) {
		pthread_mutex_unlock(&FL.mu);
		sodium_memzero(secret, sizeof secret);
		note_failure(from);
		logmsg("%s: enable refused (%d ok, %d refused): %s", from, ok,
			refused, why[0] ? why : "the secret was refused");
		return send_err(c, 401, why[0] ? why : "the secret was refused");
	}
	snprintf(FL.enable, sizeof FL.enable, "%s", secret);
	token_make(secret, tok, sizeof tok);
	sodium_memzero(secret, sizeof secret);
	note_success(from);
	logmsg("%s: privileged session opened on %d members", from, ok);
	sb_str(&b, "{\"token\":\"");
	sb_str(&b, tok);
	sb_fmt(&b, "\",\"expires_s\":%d,\"members\":%d}", CF.session_s, ok);
	sodium_memzero(tok, sizeof tok);
	pthread_mutex_unlock(&FL.mu);
	rc = b.oom ? MHD_NO : send_json(c, 200, b.s);
	free(b.s);
	return rc;
}

/* the sweeps from the page: check, upfill and stop reach the selected member's upfill
 * verb, drain and drain-stop its updrain (the read-through drain sweep); privileged */
static MHD_RESULT route_action(struct MHD_Connection *c,
		const char *body, const char *from)
{
	char op[16], col[64], nodes[16];
	struct member *m;
	char *r;
	int what, node = 0, drain = 0;
	MHD_RESULT rc;

	if (jget(body, "op", op, sizeof op) != 1)
		return send_err(c, 400, "\"op\" is needed: check, upfill, stop, drain or drain-stop");
	if (jget(body, "col", col, sizeof col) != 1 || !col[0])
		return send_err(c, 400, "\"col\" is needed");
	if (jget(body, "node", nodes, sizeof nodes) == 1)
		node = atoi(nodes);
	if (!strcmp(op, "check"))
		what = PERFD_SWEEP_CHECK;
	else if (!strcmp(op, "upfill"))
		what = PERFD_SWEEP_RUN;
	else if (!strcmp(op, "stop"))
		what = PERFD_SWEEP_STOP;
	else if (!strcmp(op, "drain")) {
		what = PERFD_SWEEP_RUN;
		drain = 1;
	} else if (!strcmp(op, "drain-stop")) {
		what = PERFD_SWEEP_STOP;
		drain = 1;
	} else
		return send_err(c, 400, "\"op\" is check, upfill, stop, drain or drain-stop");
	pthread_mutex_lock(&FL.mu);
	learn();
	m = member_by_node(node);
	if (!m) {
		pthread_mutex_unlock(&FL.mu);
		return no_member(c, node);
	}
	member_connect(m);
	if (!m->p) {
		char err[400];

		snprintf(err, sizeof err, "node %s:%d: %s", m->addr, m->port,
			m->err[0] ? m->err : "not connected");
		pthread_mutex_unlock(&FL.mu);
		return send_err(c, 502, err);
	}
	r = drain ? perfd_updrain(m->p, col, what) : perfd_upfill(m->p, col, what);
	if (!r) {
		char err[300];

		snprintf(err, sizeof err, "%s", perfd_error(m->p));
		logmsg("%s: %s %s on node %d (%s:%d) refused: %s", from, op, col,
			m->node, m->addr, m->port, err);
		pthread_mutex_unlock(&FL.mu);
		return send_err(c, perfd_error_kind(m->p) == PERFD_E_SERVER ? 409
			: 502, err);
	}
	logmsg("%s: %s %s on node %d (%s:%d): %s", from, op, col, m->node,
		m->addr, m->port, r);
	m->stats_at = 0;                 /* the next poll sees the sweep */
	pthread_mutex_unlock(&FL.mu);
	rc = send_bytes(c, 200, "application/json", r, strlen(r), 0);
	perfd_free_value(r);
	return rc;
}

/* the DDL from the page: create, drop (force), resize, rename, and map {index, col} /
 * unmap {index} (the RESP door's DB-index map) on the selected member; privileged */
static MHD_RESULT route_ddl(struct MHD_Connection *c, const char *body,
		const char *from)
{
	char op[16], col[64] = "", to[64] = "", nb[16], nodes[16], fb[8], ib[8];
	char what[160], addr[sizeof FL.m[0].addr], en[sizeof FL.enable], err[400];
	struct member *m;
	perfd_t *p;
	char *r;
	int node = 0, log2 = 0, force = 0, index = -1, port, mnode;
	MHD_RESULT rc;

	if (jget(body, "op", op, sizeof op) != 1)
		return send_err(c, 400, "\"op\" is needed: create, drop, resize, "
			"rename, map or unmap");
	if (!strcmp(op, "map") || !strcmp(op, "unmap")) {
		const char *d;

		if (jget(body, "index", ib, sizeof ib) != 1 || !ib[0])
			return send_err(c, 400, "\"index\" is needed (0..63)");
		for (d = ib; *d >= '0' && *d <= '9'; d++)
			;
		index = atoi(ib);
		if (*d || index < 0 || index > 63)
			return send_err(c, 400, "\"index\" is 0..63");
	}
	if (strcmp(op, "unmap") &&
	    (jget(body, "col", col, sizeof col) != 1 || !col[0]))
		return send_err(c, 400, "\"col\" is needed");
	if (jget(body, "node", nodes, sizeof nodes) == 1)
		node = atoi(nodes);
	if (!strcmp(op, "create") || !strcmp(op, "resize")) {
		if (jget(body, "buckets_log2", nb, sizeof nb) == 1)
			log2 = atoi(nb);
		if (!strcmp(op, "resize") && (log2 < 4 || log2 > 24))
			return send_err(c, 400, "\"buckets_log2\" is 4..24");
	} else if (!strcmp(op, "drop")) {
		if (jget(body, "force", fb, sizeof fb) == 1)
			force = !strcmp(fb, "1") || !strcmp(fb, "true");
	} else if (!strcmp(op, "rename")) {
		if (jget(body, "to", to, sizeof to) != 1 || !to[0])
			return send_err(c, 400, "\"to\" is needed");
	} else if (strcmp(op, "map") && strcmp(op, "unmap")) {
		return send_err(c, 400, "\"op\" is create, drop, resize, rename, "
			"map or unmap");
	}
	pthread_mutex_lock(&FL.mu);
	learn();
	m = member_by_node(node);
	if (!m) {
		pthread_mutex_unlock(&FL.mu);
		return no_member(c, node);
	}
	/* its own handle, outside the fleet lock: a create waits on the WAL's fsync, which a
	 * stalled disk holds past the page handles' 5 s */
	snprintf(addr, sizeof addr, "%s", m->addr);
	port = m->port;
	mnode = m->node;
	snprintf(en, sizeof en, "%s", FL.enable);
	pthread_mutex_unlock(&FL.mu);
	if (index >= 0)                    /* what the log lines name */
		snprintf(what, sizeof what, "db %d%s%s", index, col[0] ? " -> " : "",
			col);
	else
		snprintf(what, sizeof what, "%s%s%s", col, to[0] ? " -> " : "", to);
	p = dial_io(addr, port, err, sizeof err, (CF.ddl_timeout_s > 0 ?
		CF.ddl_timeout_s : 60) * 1000);
	if (!p) {
		char e2[512];

		sodium_memzero(en, sizeof en);
		snprintf(e2, sizeof e2, "node %s:%d: %s", addr, port, err);
		return send_err(c, 502, e2);
	}
	r = en[0] && perfd_enable(p, en) != 0 ? NULL
		: !strcmp(op, "create") ? perfd_create(p, col, log2)
		: !strcmp(op, "drop") ? perfd_drop(p, col, force)
		: !strcmp(op, "resize") ? perfd_resize(p, col, log2)
		: !strcmp(op, "map") ? perfd_map(p, index, col)
		: !strcmp(op, "unmap") ? perfd_unmap(p, index)
		: perfd_rename(p, col, to);
	sodium_memzero(en, sizeof en);
	if (!r) {
		int kind = perfd_error_kind(p);

		snprintf(err, sizeof err, "%s", perfd_error(p));
		perfd_free(p);
		logmsg("%s: %s %s on node %d (%s:%d) refused: %s", from, op, what,
			mnode, addr, port, err);
		return send_err(c, kind == PERFD_E_SERVER ? 409 : 502, err);
	}
	logmsg("%s: %s %s on node %d (%s:%d): %s", from, op, what,
		mnode, addr, port, r);
	pthread_mutex_lock(&FL.mu);
	m->stats_at = 0;
	pthread_mutex_unlock(&FL.mu);
	rc = send_bytes(c, 200, "application/json", r, strlen(r), 0);
	perfd_free_value(r);
	perfd_free(p);
	return rc;
}

static MHD_RESULT route_reset(struct MHD_Connection *c, const char *from)
{
	struct member *m;
	char *r;
	MHD_RESULT rc;

	pthread_mutex_lock(&FL.mu);
	learn();
	m = member_by_node(node_arg(c));
	if (!m) {
		pthread_mutex_unlock(&FL.mu);
		return no_member(c, node_arg(c));
	}
	member_connect(m);
	if (!m->p) {
		pthread_mutex_unlock(&FL.mu);
		return send_err(c, 502, "not connected");
	}
	r = perfd_reset_stats_fleet(m->p);   /* the fleet, as the page's POST did */
	if (!r) {
		char err[300];

		snprintf(err, sizeof err, "%s", perfd_error(m->p));
		pthread_mutex_unlock(&FL.mu);
		return send_err(c, 409, err);
	}
	logmsg("%s: reset_stats on node %d (%s:%d)", from, m->node, m->addr,
		m->port);
	m->stats_at = 0;
	pthread_mutex_unlock(&FL.mu);
	rc = send_bytes(c, 200, "application/json", r, strlen(r), 0);
	perfd_free_value(r);
	return rc;
}

/* ---- the request handler ----------------------------------------------- */
struct req {
	char *body;
	size_t n, cap;
	size_t limit;                     /* body_max, or stage_max_mb for /stage */
	int too_big;
	int raw;                          /* /stage - the body is the build */
};

/* a build staged from the page: the tarball as the body, X-Perfcached-Version and -Sig
 * (128 hex) beside it, ?node= the member; the fleet lock is held for the upload */
static MHD_RESULT route_stage(struct MHD_Connection *c, struct req *q,
		const char *from)
{
	const char *ver = MHD_lookup_connection_value(c, MHD_HEADER_KIND,
		"X-Perfcached-Version");
	const char *sigh = MHD_lookup_connection_value(c, MHD_HEADER_KIND,
		"X-Perfcached-Sig");
	const char *nodes = MHD_lookup_connection_value(c, MHD_GET_ARGUMENT_KIND,
		"node");
	unsigned char sig[64];
	struct member *m;
	char *r;
	int node = nodes ? atoi(nodes) : 0, signed_ = sigh && *sigh;
	MHD_RESULT rc;

	if (!ver || !*ver)
		return send_err(c, 400, "X-Perfcached-Version is needed");
	if (signed_) {
		size_t n = 0;

		if (strlen(sigh) != 128 || sodium_hex2bin(sig, sizeof sig, sigh, 128,
		        NULL, &n, NULL) != 0 || n != 64)
			return send_err(c, 400, "X-Perfcached-Sig is 128 hex characters");
	}
	pthread_mutex_lock(&FL.mu);
	learn();
	m = member_by_node(node);
	if (!m) {
		pthread_mutex_unlock(&FL.mu);
		return no_member(c, node);
	}
	member_connect(m);
	if (!m->p) {
		char err[400];

		snprintf(err, sizeof err, "node %s:%d: %s", m->addr, m->port,
			m->err[0] ? m->err : "not connected");
		pthread_mutex_unlock(&FL.mu);
		return send_err(c, 502, err);
	}
	r = perfd_upgrade_stage(m->p, q->body, q->n, ver, signed_ ? sig : NULL,
		NULL, NULL);
	if (!r) {
		char err[300];

		snprintf(err, sizeof err, "%s", perfd_error(m->p));
		logmsg("%s: stage %s (%zu bytes, %s) on node %d (%s:%d) refused: %s",
			from, ver, q->n, signed_ ? "signed" : "unsigned", m->node,
			m->addr, m->port, err);
		pthread_mutex_unlock(&FL.mu);
		return send_err(c, perfd_error_kind(m->p) == PERFD_E_SERVER ? 409
			: 502, err);
	}
	logmsg("%s: staged %s (%zu bytes, %s) on node %d (%s:%d): %s", from, ver,
		q->n, signed_ ? "signed" : "unsigned", m->node, m->addr, m->port, r);
	pthread_mutex_unlock(&FL.mu);
	rc = send_bytes(c, 200, "application/json", r, strlen(r), 0);
	perfd_free_value(r);
	return rc;
}

static void req_done(void *cls, struct MHD_Connection *c, void **con_cls,
		enum MHD_RequestTerminationCode code)
{
	struct req *q = *con_cls;

	(void)cls; (void)c; (void)code;
	if (q) {
		if (q->body && !q->raw)
			sodium_memzero(q->body, q->n);   /* a secret may have been in it */
		free(q->body);
		free(q);
	}
	*con_cls = NULL;
}

static MHD_RESULT handle(void *cls, struct MHD_Connection *c,
		const char *url, const char *method, const char *version,
		const char *upload, size_t *upload_n, void **con_cls)
{
	struct req *q = *con_cls;
	char from[64];
	int direct;
	int is_post = !strcmp(method, "POST");
	int is_get = !strcmp(method, "GET") || !strcmp(method, "HEAD");

	(void)cls; (void)version;
	if (!q) {
		q = calloc(1, sizeof *q);
		if (!q)
			return MHD_NO;
		*con_cls = q;
		if (is_post) {
			/* the gates a POST passes before its body is read: the header no
			 * cross-site form can send, and the content type */
			const char *h = MHD_lookup_connection_value(c,
				MHD_HEADER_KIND, HDR_POST);
			const char *ct = MHD_lookup_connection_value(c,
				MHD_HEADER_KIND, "Content-Type"), *cl;

			if (!h)
				return send_err(c, 403, "a request header " HDR_POST
					" is required on every POST");
			if (!strcmp(url, "/stage")) {       /* the body is a build */
				if (!ct || strncmp(ct, "application/octet-stream", 24))
					return send_err(c, 415, "/stage takes application/octet-stream");
				q->raw = 1;
				q->limit = (size_t)CF.stage_max_mb << 20;
			} else {
				if (!ct || strncmp(ct, "application/json", 16))
					return send_err(c, 415, "application/json only");
				q->limit = (size_t)CF.body_max;
			}
			/* no body is held for a request that will be refused: size and session first */
			cl = MHD_lookup_connection_value(c, MHD_HEADER_KIND, "Content-Length");
			if (cl && strtoull(cl, NULL, 10) > q->limit)
				return send_err(c, 413, q->raw ? "the build is over stage_max_mb"
					: "the body is over body_max");
			if (strcmp(url, "/session")) {
				char sec[SECRET_MAX];
				int ok = token_open(MHD_lookup_connection_value(c, MHD_HEADER_KIND,
					HDR_SESSION), sec, sizeof sec);

				sodium_memzero(sec, sizeof sec);
				if (!ok)
					return send_err(c, 401, "no privileged session - enter the "
						"enable secret first");
			}
		}
		return MHD_YES;
	}
	if (is_post && *upload_n) {
		if (q->n + *upload_n > q->limit) {
			q->too_big = 1;
		} else {
			/* grown by doubling: a build arrives in many 16 KB pieces */
			if (q->n + *upload_n + 1 > q->cap) {
				size_t nc = q->cap ? q->cap : 4096;
				char *nb;

				while (nc < q->n + *upload_n + 1)
					nc *= 2;
				nb = realloc(q->body, nc);
				if (!nb)
					return MHD_NO;
				q->body = nb;
				q->cap = nc;
			}
			memcpy(q->body + q->n, upload, *upload_n);
			q->n += *upload_n;
			q->body[q->n] = 0;
		}
		*upload_n = 0;
		return MHD_YES;
	}
	direct = client_addr(c, from, sizeof from);
	if (is_get) {
		if (!strcmp(url, "/"))
			return send_bytes(c, 200, "text/html; charset=utf-8",
				pc_status_page, pc_status_page_len, 1);
		if (!strcmp(url, "/stats"))
			return route_tree(c, 0);
		if (!strcmp(url, "/members"))
			return route_tree(c, 1);
		if (!strcmp(url, "/clients"))
			return route_tree(c, 2);
		if (!strcmp(url, "/session"))
			return route_session_get(c);
		if (!strcmp(url, "/fleet"))
			return route_fleet(c);
		if (!strcmp(url, "/health")) {
			/* what a load balancer's check needs - 503 when this
			 * dashboard sees no member at all */
			char hb[96];
			int i, n, conn = 0;

			pthread_mutex_lock(&FL.mu);
			learn();
			n = FL.n;
			for (i = 0; i < FL.n; i++)
				if (FL.m[i].p)
					conn++;
			pthread_mutex_unlock(&FL.mu);
			snprintf(hb, sizeof hb, "{\"ok\":%s,\"members\":%d,"
				"\"connected\":%d}", conn ? "true" : "false", n, conn);
			return send_json(c, conn ? 200 : 503, hb);
		}
		return send_err(c, 404, "no such route");
	}
	if (!is_post)
		return send_err(c, 405, "GET or POST");
	if (q->too_big)
		return send_err(c, 413, q->raw ? "the build is over stage_max_mb"
			: "the body is over body_max");
	if (!q->body)
		return send_err(c, 400, "a body is needed");
	if (!strcmp(url, "/session")) {
		/* the enable secret never crosses the network in the clear -
		 * nor a proxy's hop to here, nor its browser's to the proxy */
		const char *fp = MHD_lookup_connection_value(c, MHD_HEADER_KIND,
			"X-Forwarded-Proto");

		if ((!TLS_ON && !peer_loopback(c)) || (fp && strcasecmp(fp, "https"))) {
			logmsg("%s: session refused - the enable secret came over plain "
				"HTTP%s", from, fp && strcasecmp(fp, "https") ? " to the proxy"
				: " from another host");
			return send_err(c, 403, "the enable secret is not taken over plain "
				"HTTP from another host - serve the dashboard over TLS "
				"(tls_cert, tls_key) or behind a TLS proxy on this host");
		}
		if (locked_out(from, direct && peer_loopback(c)))
			return send_err(c, 429, "too many wrong secrets from this "
				"address - try again later");
		return route_session_post(c, q->body, from);
	}
	{
		char sec[SECRET_MAX];

		if (!token_open(MHD_lookup_connection_value(c, MHD_HEADER_KIND,
		        HDR_SESSION), sec, sizeof sec))
			return send_err(c, 401, "no privileged session - enter the "
				"enable secret first");
		adopt_secret(sec);
		sodium_memzero(sec, sizeof sec);
	}
	if (!strcmp(url, "/stage"))
		return route_stage(c, q, from);
	if (!strcmp(url, "/action"))
		return route_action(c, q->body, from);
	if (!strcmp(url, "/ddl"))
		return route_ddl(c, q->body, from);
	if (!strcmp(url, "/reset-stats"))
		return route_reset(c, from);
	return send_err(c, 404, "no such route");
}

/* a PEM file into memory, NUL-terminated (MHD takes the text) */
static char *read_pem(const char *path)
{
	FILE *f = fopen(path, "rb");
	long n;
	char *b;

	if (!f)
		return NULL;
	if (fseek(f, 0, SEEK_END) != 0 || (n = ftell(f)) <= 0 || n > (1 << 20) ||
	        fseek(f, 0, SEEK_SET) != 0) {
		fclose(f);
		return NULL;
	}
	b = malloc((size_t)n + 1);
	if (!b || fread(b, 1, (size_t)n, f) != (size_t)n) {
		fclose(f);
		free(b);
		return NULL;
	}
	fclose(f);
	b[n] = 0;
	return b;
}

static void mhd_log(void *cls, const char *fmt, va_list ap)
{
	char buf[512];

	(void)cls;
	vsnprintf(buf, sizeof buf, fmt, ap);
	buf[strcspn(buf, "\n")] = 0;
	logmsg("http: %s", buf);
}

static void on_signal(int sig)
{
	(void)sig;
	stopping = 1;
}

static void usage(void)
{
	fprintf(stderr,
		"usage: perfcached-dashboard [-f conf] [-l host:port] [-s seed] [-a secret] [-V]\n"
		"  -f conf      " DASH_CONF " by default\n"
		"  -l host:port where to serve (127.0.0.1:8090; [::]:8090 for dual-stack)\n"
		"  -s seed      a member's native door, host:port (repeatable)\n"
		"  -a secret    the client secret (or PERFCLI_AUTH)\n"
		"  -V           version\n"
		"The page is at http://host:port/ - this process is a client of the\n"
		"fleet's native door; no daemon is changed or restarted by it.\n");
}

int main(int argc, char **argv)
{
	const char *conf = NULL;
	struct MHD_Daemon *d;
	unsigned flags = MHD_USE_INTERNAL_POLLING_THREAD | MHD_USE_ERROR_LOG;
	struct sockaddr_storage ss;
	pc_addr la;
	int i, nseeds_cli = 0;

	if (sodium_init() < 0) {
		logmsg("libsodium failed to initialise");
		return 1;
	}
	for (i = 1; i < argc; i++) {
		const char *a = argv[i], *v = i + 1 < argc ? argv[i + 1] : NULL;

		if (!strcmp(a, "-f") && v) { conf = v; i++; }
		else if (!strcmp(a, "-V")) {
			printf("perfcached-dashboard %s (libperfd %s, libmicrohttpd %s, tls: %s)\n",
				PC_DASH_VERSION, perfd_version(), MHD_get_version(),
				MHD_is_feature_supported(MHD_FEATURE_TLS) == MHD_YES ? "yes" : "no");
			return 0;
		}
		else if (!strcmp(a, "-h") || !strcmp(a, "--help")) { usage(); return 0; }
		else if (!strcmp(a, "-l") || !strcmp(a, "-s") || !strcmp(a, "-a") ||
		         !strcmp(a, "-v")) { if (a[1] != 'v') i++; }
		else { usage(); return 2; }
	}
	if (conf || access(DASH_CONF, R_OK) == 0)
		if (cfg_load(conf ? conf : DASH_CONF) != 0)
			return 1;
	/* flags override the file; -s replaces its seeds */
	for (i = 1; i < argc; i++) {
		const char *a = argv[i], *v = i + 1 < argc ? argv[i + 1] : NULL;

		if (!strcmp(a, "-f")) { i++; continue; }
		if (!strcmp(a, "-v")) { CF.verbose = 1; continue; }
		if (!v) break;
		if (!strcmp(a, "-l")) {
			if (cfg_set("dashboard", "listen", v, "-l") != 0) return 2;
		} else if (!strcmp(a, "-s")) {
			if (!nseeds_cli++) CF.nseeds = 0;
			if (cfg_set("dashboard", "seed", v, "-s") != 0) return 2;
		} else if (!strcmp(a, "-a")) {
			/* the copy is what is used: /proc/PID/cmdline is readable by every
			 * local user for the life of the service */
			snprintf(CF.secret, sizeof CF.secret, "%s", v);
			memset(argv[i + 1], 'x', strlen(argv[i + 1]));
		}
		i++;
	}
	if (!CF.secret[0] && getenv("PERFCLI_AUTH"))
		snprintf(CF.secret, sizeof CF.secret, "%s", getenv("PERFCLI_AUTH"));
	if (!CF.nseeds) {
		logmsg("no seed: give a member's native door with -s host:port or "
			"seed = in the config");
		return 2;
	}
	if (CF.body_max < 64 || CF.body_max > 1 << 20) {
		logmsg("body_max must be 64..1048576");
		return 2;
	}
	if (CF.stage_max_mb < 1 || CF.stage_max_mb > 1024) {
		logmsg("stage_max_mb must be 1..1024");
		return 2;
	}
	SECRETS[0] = CF.secret;
	SECRETS[1] = NULL;
	{
		char hn[96] = "host";

		if (gethostname(hn, sizeof hn - 1) != 0)
			snprintf(hn, sizeof hn, "host");
		hn[strcspn(hn, ".")] = 0;
		snprintf(CONN_NAME, sizeof CONN_NAME, "dashboard@%s", hn);
	}
	if (!CF.key_set)
		randombytes_buf(CF.key, sizeof CF.key);  /* this start's own */
	for (i = 0; i < CF.nseeds; i++)
		member_add(CF.seed_host[i], CF.seed_port[i], 0, 1);
	csp_build();

	memset(&ss, 0, sizeof ss);
	if (pc_addr_parse(CF.listen_host, (uint16_t)CF.listen_port, &la) == 0) {
		memcpy(&ss, &la, pc_addr_len(&la));
		if (pc_addr_family(&la) == AF_INET6) {
			flags |= MHD_USE_IPv6;
			if (IN6_IS_ADDR_UNSPECIFIED(&la.in6.sin6_addr))
				flags |= MHD_USE_DUAL_STACK;
		}
	} else {
		logmsg("listen = %s: an IP address is needed (a name is not resolved "
			"here on purpose)", CF.listen_host);
		return 2;
	}
	flags |= MHD_USE_EPOLL;
	signal(SIGINT, on_signal);
	signal(SIGTERM, on_signal);
	signal(SIGPIPE, SIG_IGN);

	/* TLS in the tool itself for a bare install with no proxy in front (libmicrohttpd's
	 * GnuTLS, the PEM files read once); a proxy in front stays the default */
	{
		struct MHD_OptionItem ops[16];
		int no = 0;
		char *cert = NULL, *key = NULL;
		const char *scheme = "http";

		if ((CF.tls_cert[0] != 0) != (CF.tls_key[0] != 0)) {
			logmsg("tls_cert and tls_key go together");
			return 2;
		}
		if (CF.tls_cert[0]) {
			if (MHD_is_feature_supported(MHD_FEATURE_TLS) != MHD_YES) {
				logmsg("tls_cert is set but this libmicrohttpd was built "
					"without TLS - put a proxy in front, or install one with it");
				return 1;
			}
			cert = read_pem(CF.tls_cert);
			key = read_pem(CF.tls_key);
			if (!cert || !key) {
				logmsg("cannot read %s (%s)", cert ? CF.tls_key : CF.tls_cert,
					strerror(errno));
				return 1;
			}
			flags |= MHD_USE_TLS;
			TLS_ON = 1;
			scheme = "https";
		}
		/* the logger first: MHD asks for it that way */
		ops[no].option = MHD_OPTION_EXTERNAL_LOGGER; ops[no].value = (intptr_t)&mhd_log; ops[no++].ptr_value = NULL;
		ops[no].option = MHD_OPTION_SOCK_ADDR; ops[no].value = 0; ops[no++].ptr_value = &ss;
		ops[no].option = MHD_OPTION_CONNECTION_TIMEOUT; ops[no].value = (intptr_t)CF.timeout_s; ops[no++].ptr_value = NULL;
		ops[no].option = MHD_OPTION_CONNECTION_LIMIT; ops[no].value = (intptr_t)CF.conn_limit; ops[no++].ptr_value = NULL;
		ops[no].option = MHD_OPTION_PER_IP_CONNECTION_LIMIT; ops[no].value = (intptr_t)CF.per_ip_limit; ops[no++].ptr_value = NULL;
		ops[no].option = MHD_OPTION_CONNECTION_MEMORY_LIMIT; ops[no].value = (intptr_t)(32 * 1024); ops[no++].ptr_value = NULL;
		ops[no].option = MHD_OPTION_THREAD_POOL_SIZE; ops[no].value = 2; ops[no++].ptr_value = NULL;
		ops[no].option = MHD_OPTION_NOTIFY_COMPLETED; ops[no].value = (intptr_t)&req_done; ops[no++].ptr_value = NULL;
		if (cert) {
			ops[no].option = MHD_OPTION_HTTPS_MEM_KEY; ops[no].value = 0; ops[no++].ptr_value = key;
			ops[no].option = MHD_OPTION_HTTPS_MEM_CERT; ops[no].value = 0; ops[no++].ptr_value = cert;
		}
		ops[no].option = MHD_OPTION_END; ops[no].value = 0; ops[no++].ptr_value = NULL;
		d = MHD_start_daemon(flags, (uint16_t)CF.listen_port, NULL, NULL,
			&handle, NULL, MHD_OPTION_ARRAY, ops, MHD_OPTION_END);
		if (!d) {
			logmsg("cannot listen on %s:%d (%s)%s", CF.listen_host,
				CF.listen_port, strerror(errno),
				cert ? " - with TLS: is the certificate's key its own?" : "");
			return 1;
		}
		logmsg("serving %s://%s%s%s:%d/ - %d seed%s, libperfd %s, "
			"libmicrohttpd %s", scheme, strchr(CF.listen_host, ':') ? "[" : "",
			CF.listen_host, strchr(CF.listen_host, ':') ? "]" : "",
			CF.listen_port, CF.nseeds, CF.nseeds == 1 ? "" : "s",
			perfd_version(), MHD_get_version());
	}
	pthread_mutex_lock(&FL.mu);
	learn();
	for (i = 0; i < FL.n; i++)
		if (FL.m[i].p)
			logmsg("member node %d at %s:%d connected", FL.m[i].node,
				FL.m[i].addr, FL.m[i].port);
		else
			logmsg("member %s:%d: %s", FL.m[i].addr, FL.m[i].port, FL.m[i].err);
	pthread_mutex_unlock(&FL.mu);
	printf("perfcached-dashboard ready on %d\n", CF.listen_port);
	fflush(stdout);
	while (!stopping)
		usleep(200000);
	MHD_stop_daemon(d);
	pthread_mutex_lock(&FL.mu);
	for (i = 0; i < FL.n; i++)
		member_drop(&FL.m[i], "stopping");
	sodium_memzero(FL.enable, sizeof FL.enable);
	pthread_mutex_unlock(&FL.mu);
	logmsg("stopped");
	return 0;
}

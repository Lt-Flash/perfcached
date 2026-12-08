/* perfcli-upgrade.inc - the roll driver (#included by perfcli.c), stateless but for its journal;
 * switch_cmd=<program> runs `<program> switch|revert <addr> <port> <node> <artifact> <sha256>` */
#include <stdarg.h>
#include <fcntl.h>
#include <sys/wait.h>
#include <time.h>

#define UP_MAX_NODES 64

struct unode {
	int node, port;
	char addr[64];
	char ver[32], rev[32], state[24], role[16];
	long long pid, entries;
	int peers_up, safe, reach, shard;  /* shard: a collection of it is in shard mode */
	int ecommit, emin, emax;           /* the epoch it speaks, its range */
};

struct uplan {
	char artifact[512], sha[65], version[48], switch_cmd[512], journal[512];
	char seed[128];
	int ready_s, gate_s;
	int fleet_epoch;                   /* committed when the plan was made (0 unknown) */
	int epoch;                         /* `commit epoch=<n>` */
};

static int ujournal_line(const struct uplan *pl, const char *fmt, ...)
{
	FILE *f = fopen(pl->journal, "a");
	va_list ap;
	char line[1024];

	va_start(ap, fmt);
	vsnprintf(line, sizeof line, fmt, ap);
	va_end(ap);
	if (!g_quiet)
		printf("%s\n", line);
	if (!f)
		return -1;
	fprintf(f, "%lld %s\n", (long long)time(NULL), line);
	fclose(f);
	return 0;
}

static long long jnumv(const char *res, const char *key)
{
	char pat[64];
	const char *s;

	snprintf(pat, sizeof pat, "\"%s\":", key);
	s = res ? strstr(res, pat) : NULL;
	return s ? strtoll(s + strlen(pat), NULL, 10) : -1;
}

/* the value of @key among the TOP-LEVEL keys of the object at @obj ('{'), so
 * cluster.lane.peers_up is not taken for cluster.peers_up; NULL: absent */
static const char *jtop(const char *obj, const char *key)
{
	char pat[64];
	size_t pl;
	const char *p;
	int depth = 0;

	if (!obj || *obj != '{')
		return NULL;
	pl = (size_t)snprintf(pat, sizeof pat, "\"%s\":", key);
	for (p = obj; *p; p++) {
		if (*p == '"') {
			if (depth == 1 && !strncmp(p, pat, pl))
				return p + pl;
			for (p++; *p && *p != '"'; p++)   /* over the string */
				if (*p == '\\' && p[1])
					p++;
			if (!*p)
				return NULL;
		} else if (*p == '{' || *p == '[') {
			depth++;
		} else if (*p == '}' || *p == ']') {
			if (--depth == 0)
				return NULL;
		}
	}
	return NULL;
}

static const char *jobj(const char *res, const char *key)   /* "key":{ ... */
{
	char pat[64];
	const char *p;

	snprintf(pat, sizeof pat, "\"%s\":", key);
	p = res ? strstr(res, pat) : NULL;
	if (!p)
		return NULL;
	p += strlen(pat);
	while (*p == ' ')
		p++;
	return *p == '{' ? p : NULL;
}

/* does a build of @ver count its read-through copies in a collection's "entries" (0.7.5.5 on) */
static int ver_counts_copies(const char *ver)
{
	int v[4] = { 0, 0, 0, 0 }, k;
	static const int from[4] = { 0, 7, 5, 5 };

	if (sscanf(ver, "%d.%d.%d.%d", &v[0], &v[1], &v[2], &v[3]) < 3)
		return 0;
	for (k = 0; k < 4; k++)
		if (v[k] != from[k])
			return v[k] > from[k];
	return 1;
}

/* the records a node holds: the top-level "entries" of each object in its stats' "collections",
 * summed - not every "entries" in the text, which mixes in the fleet's and the negative cache's;
 * less the read-through copies when @copies_in (0.7.5.5 on counts them in entries): those come
 * back as they are read, not at a restart, so they are no measure of what a restart kept;
 * @shard (may be NULL) is set when one of them is in shard mode */
static long long jcollections(const char *res, int *shard, int copies_in)
{
	static const char pat[] = "\"collections\":[";
	const char *p = res ? strstr(res, pat) : NULL;
	long long sum = 0;
	int depth = 0;

	if (shard)
		*shard = 0;
	if (!p)
		return 0;
	for (p += sizeof pat - 1; *p; p++) {
		if (*p == '"') {
			for (p++; *p && *p != '"'; p++)
				if (*p == '\\' && p[1])
					p++;
			if (!*p)
				break;
		} else if (*p == '{') {
			if (depth == 0) {          /* one collection's object */
				const char *e = jtop(p, "entries");

				if (e)
					sum += strtoll(e, NULL, 10);
				e = copies_in ? jtop(p, "upstream") : NULL;
				while (e && *e == ' ')
					e++;
				e = e && *e == '{' ? jtop(e, "shadow_entries") : NULL;
				if (e)
					sum -= strtoll(e, NULL, 10);
				e = jtop(p, "mode");
				if (shard && e && !strncmp(e, "\"shard\"", 7))
					*shard = 1;
			}
			depth++;
		} else if (*p == '[') {
			depth++;
		} else if (*p == '}' || *p == ']') {
			if (depth == 0)
				break;                 /* the array's own ']' */
			depth--;
		}
	}
	return sum;
}

/* the post-gate's verdict: 1 when records were lost across @rolled's restart, each finding in
 * @why.  Eager keeps a full copy on every peer, so each peer must keep 90% of its entries; shard
 * moves an absent owner's slots to the live nodes and back on the reshard tick (up to 10 s after
 * it returns), so only the fleet's sum must hold - one peer's count falls by design */
static int ugate_lost(const struct unode *b, int nb, const struct unode *a, int na, int rolled,
	char *why, size_t wl)
{
	long long bs = 0, as = 0;
	int i, j, lost = 0, shard = 0;
	size_t k = 0;

	why[0] = 0;
	for (i = 0; i < nb; i++)
		shard |= b[i].shard;
	for (i = 0; i < nb; i++) {
		const struct unode *x = NULL;

		for (j = 0; j < na; j++)
			if (a[j].node == b[i].node)
				x = &a[j];
		if (b[i].node != rolled && (!x || !x->reach)) {
			lost = 1;
			k += (size_t)snprintf(why + k, k < wl ? wl - k : 0,
				"peer=%d unreachable after the restart|", b[i].node);
			continue;
		}
		bs += b[i].entries;
		as += x && x->reach ? x->entries : 0;
		if (!shard && b[i].node != rolled && b[i].entries >= 50 &&
		    x->entries < b[i].entries * 9 / 10) {
			lost = 1;
			k += (size_t)snprintf(why + k, k < wl ? wl - k : 0,
				"peer=%d entries %lld -> %lld across the restart|", b[i].node,
				b[i].entries, x->entries);
		}
	}
	if (shard && !lost && bs >= 50 && as < bs * 9 / 10) {
		lost = 1;
		snprintf(why + k, k < wl ? wl - k : 0,
			"fleet entries %lld -> %lld across the restart (shard)|", bs, as);
	}
	return lost;
}

static perfd_t *udial(const char *addr, int port)
{
	perfd_t *h = g_dial_opts ? perfd_connect(addr, port, g_dial_opts) : NULL;

	if (h && g_enable_secret && perfd_enable(h, g_enable_secret) != 0) {
		perfd_free(h);
		return NULL;
	}
	return h;
}

/* one node's facts from its own /stats, over a fresh dial */
static int unode_read(struct unode *n)
{
	perfd_t *h = udial(n->addr, n->port);
	char *r;

	n->reach = 0;
	if (!h)
		return -1;
	r = perfd_stats(h, NULL);
	if (!r) {
		perfd_free(h);
		return -1;
	}
	{
		/* the cluster's own figures live in its block: a first-match scan of the whole
		 * text finds an upstream's "role" or another block's "peers_up" */
		const char *cl = jobj(r, "cluster"), *v, *rs;

		jfield(r, "version", n->ver, sizeof n->ver);
		jfield(r, "rev", n->rev, sizeof n->rev);
		jfield(r, "state", n->state, sizeof n->state);      /* top level, first */
		n->pid = jnumv(r, "pid");                           /* process.pid, first */
		if (cl) {
			v = jtop(cl, "role");
			n->role[0] = 0;
			if (v && *v == '"') {
				size_t l = strcspn(v + 1, "\"");

				snprintf(n->role, sizeof n->role, "%.*s", (int)(l < 15 ? l : 15), v + 1);
			}
			v = jtop(cl, "peers_up");
			n->peers_up = v ? (int)strtoll(v, NULL, 10) : 0;
			rs = jtop(cl, "restart");
			while (rs && *rs == ' ')
				rs++;
			v = rs && *rs == '{' ? jtop(rs, "safe") : NULL;
			n->safe = v && !strncmp(v, "true", 4);
			/* cluster.epoch {committed, min, max} - 0 on a build without epochs */
			rs = jtop(cl, "epoch");
			while (rs && *rs == ' ')
				rs++;
			n->ecommit = n->emin = n->emax = 0;
			if (rs && *rs == '{') {
				v = jtop(rs, "committed"); n->ecommit = v ? (int)strtoll(v, NULL, 10) : 0;
				v = jtop(rs, "min"); n->emin = v ? (int)strtoll(v, NULL, 10) : 0;
				v = jtop(rs, "max"); n->emax = v ? (int)strtoll(v, NULL, 10) : 0;
			}
		} else {
			n->role[0] = 0;
			n->peers_up = 0;
			n->safe = 1;                                   /* standalone: nothing to wait for */
			n->ecommit = n->emin = n->emax = 0;
		}
	}
	n->entries = jcollections(r, &n->shard, ver_counts_copies(n->ver));
	n->reach = 1;
	perfd_free_value(r);
	perfd_free(h);
	return 0;
}

/* the fleet as the seed handle learned it, every member read */
static int ufleet_read(struct unode *ns, int max)
{
	int c = perfd_member_count(g_p), i, n = 0;

	if (c <= 0) {                       /* a fleet of one: the seed itself */
		struct unode *u = &ns[0];

		memset(u, 0, sizeof *u);
		snprintf(u->addr, sizeof u->addr, "%s", g_dial_host ? g_dial_host : "127.0.0.1");
		u->port = g_dial_port ? atoi(g_dial_port) : 6479;
		u->node = perfd_active_node(g_p);
		unode_read(u);
		return 1;
	}
	for (i = 0; i < c && n < max; i++) {
		struct unode *u = &ns[n];

		memset(u, 0, sizeof *u);
		if (perfd_member_info(g_p, i, u->addr, sizeof u->addr, &u->port,
		        &u->node, NULL) != 0)
			continue;
		unode_read(u);
		n++;
	}
	return n;
}

static int urole_rank(const struct unode *u)
{
	return !strcmp(u->role, "master") ? 2 : !strcmp(u->role, "backup") ? 1 : 0;
}

static int unode_cmp(const void *a, const void *b)
{
	const struct unode *x = a, *y = b;
	int rx = urole_rank(x), ry = urole_rank(y);

	return rx != ry ? rx - ry : x->node - y->node;
}

static struct unode *ufind(struct unode *ns, int n, int node)
{
	int i;

	for (i = 0; i < n; i++)
		if (ns[i].node == node)
			return &ns[i];
	return NULL;
}

/* ---- the journal: the plan and what has happened to each node ---------- */

static int ujournal_plan(struct uplan *pl)
{
	FILE *f = fopen(pl->journal, "r");
	char line[1200];
	int found = 0;

	if (!f)
		return -1;
	while (fgets(line, sizeof line, f)) {
		char *p = strchr(line, ' ');

		if (!p || strncmp(p + 1, "plan ", 5))
			continue;
		p += 6;
		line[strcspn(line, "\r\n")] = 0;
		sscanf(p, "artifact=%511s sha256=%64s version=%47s ready_s=%d gate_s=%d seed=%127s",
			pl->artifact, pl->sha, pl->version, &pl->ready_s, &pl->gate_s, pl->seed);
		pl->switch_cmd[0] = 0;
		pl->fleet_epoch = 0;
		{
			char *s = strstr(p, "switch_cmd="), *e = strstr(p, "fleet_epoch=");

			if (e)
				pl->fleet_epoch = atoi(e + 12);
			if (s) {
				snprintf(pl->switch_cmd, sizeof pl->switch_cmd, "%s", s + 11);
				pl->switch_cmd[strcspn(pl->switch_cmd, " ")] = 0;
			}
		}
		found = 1;
	}
	fclose(f);
	return found ? 0 : -1;
}

/* the nodes the journal says reached "gated" since the last plan line, in
 * the order they did; and whether the journal's last word was "done" */
static int ujournal_gated(const struct uplan *pl, int *nodes, int max, int *done)
{
	FILE *f = fopen(pl->journal, "r");
	char line[1200];
	int n = 0;

	*done = 0;
	if (!f)
		return 0;
	while (fgets(line, sizeof line, f)) {
		char *p = strchr(line, ' ');
		int node;

		if (!p)
			continue;
		p++;
		if (!strncmp(p, "plan ", 5)) {
			n = 0;
			*done = 0;
		} else if (sscanf(p, "node=%d", &node) == 1 && strstr(p, "event=gated")) {
			if (n < max)
				nodes[n++] = node;
		} else if (sscanf(p, "node=%d", &node) == 1 && strstr(p, "event=reverted")) {
			int i, j;

			for (i = 0; i < n; i++)
				if (nodes[i] == node) {
					for (j = i; j + 1 < n; j++)
						nodes[j] = nodes[j + 1];
					n--;
					break;
				}
		} else if (!strncmp(p, "done", 4)) {
			*done = 1;
		}
	}
	fclose(f);
	return n;
}

static int uabort_wanted(const struct uplan *pl)
{
	char p[560];
	struct stat st;

	snprintf(p, sizeof p, "%s.abort", pl->journal);
	return stat(p, &st) == 0;
}

static void uabort_clear(const struct uplan *pl)
{
	char p[560];

	snprintf(p, sizeof p, "%s.abort", pl->journal);
	unlink(p);
}

static void udefault_journal(struct uplan *pl)
{
	const char *home = getenv("HOME");
	char seed[160];

	snprintf(seed, sizeof seed, "%s_%s", g_dial_host ? g_dial_host : "local",
		g_dial_port ? g_dial_port : "6479");
	snprintf(pl->journal, sizeof pl->journal, "%s/.perfcached/upgrade-%s.journal",
		home ? home : ".", seed);
}

static int uopts(struct uplan *pl, int argc, char **argv)
{
	int i;

	for (i = 0; i < argc; i++) {
		const char *a = argv[i];

		if (!strncmp(a, "journal=", 8))
			snprintf(pl->journal, sizeof pl->journal, "%s", a + 8);
		else if (!strncmp(a, "version=", 8))
			snprintf(pl->version, sizeof pl->version, "%s", a + 8);
		else if (!strncmp(a, "switch_cmd=", 11))
			snprintf(pl->switch_cmd, sizeof pl->switch_cmd, "%s", a + 11);
		else if (!strncmp(a, "ready_s=", 8))
			pl->ready_s = atoi(a + 8);
		else if (!strncmp(a, "gate_s=", 7))
			pl->gate_s = atoi(a + 7);
		else if (!strncmp(a, "epoch=", 6))
			pl->epoch = atoi(a + 6);
		else {
			fprintf(stderr, "upgrade: unknown word '%s'\n", a);
			return -1;
		}
	}
	return 0;
}

static int ufile_sha256(const char *path, char *hex, size_t cap)
{
	FILE *f = fopen(path, "rb");
	crypto_hash_sha256_state st;
	unsigned char buf[65536], h[32];
	size_t n;

	if (!f)
		return -1;
	crypto_hash_sha256_init(&st);
	while ((n = fread(buf, 1, sizeof buf, f)) > 0)
		crypto_hash_sha256_update(&st, buf, n);
	fclose(f);
	crypto_hash_sha256_final(&st, h);
	sodium_bin2hex(hex, cap, h, sizeof h);
	return 0;
}

/* the candidate's share/perfcached/RELEASE from the tarball, tar run directly (no shell): one
 * pass lists the members, the second extracts the file; GNU tar and busybox take -t/-x/-O/-z */
struct urel {
	int found;
	char version[48], revision[48], edition[24];
	int emin, emax;
};

static int utar(char *const av[], char *out, size_t cap)
{
	int fd[2], st;
	size_t got = 0;
	ssize_t r;
	pid_t pid;

	if (pipe(fd) != 0)
		return -1;
	pid = fork();
	if (pid < 0) {
		close(fd[0]);
		close(fd[1]);
		return -1;
	}
	if (pid == 0) {
		int nul = open("/dev/null", O_WRONLY);

		dup2(fd[1], 1);
		if (nul >= 0)
			dup2(nul, 2);
		close(fd[0]);
		close(fd[1]);
		execvp(av[0], av);
		_exit(127);
	}
	close(fd[1]);
	while (got + 1 < cap && (r = read(fd[0], out + got, cap - 1 - got)) > 0)
		got += (size_t)r;
	{       /* drain what does not fit, so tar is not killed by SIGPIPE mid-list */
		char sink[4096];

		while (read(fd[0], sink, sizeof sink) > 0)
			;
	}
	close(fd[0]);
	out[got] = 0;
	if (waitpid(pid, &st, 0) < 0 || !WIFEXITED(st) || WEXITSTATUS(st) != 0)
		return -1;
	return (int)got;
}

static void ufile_release(const char *tarball, struct urel *rl)
{
	static char list[1 << 20];
	char member[512] = "", body[4096], *line, *save = NULL;
	char *lav[] = { "tar", "-tzf", (char *)tarball, NULL };
	char *xav[] = { "tar", "-xzOf", (char *)tarball, "--", member, NULL };

	memset(rl, 0, sizeof *rl);
	if (utar(lav, list, sizeof list) < 0)
		return;
	for (line = strtok_r(list, "\n", &save); line; line = strtok_r(NULL, "\n", &save)) {
		size_t l = strlen(line), t = sizeof "share/perfcached/RELEASE" - 1;

		if (l >= t && !strcmp(line + l - t, "share/perfcached/RELEASE") &&
		    (l == t || line[l - t - 1] == '/') && l < sizeof member) {
			if (line[0] == '-')            /* no build is named so: a crafted tarball */
				return;
			snprintf(member, sizeof member, "%s", line);
			break;
		}
	}
	if (!member[0] || utar(xav, body, sizeof body) < 0)
		return;
	for (line = strtok_r(body, "\n", &save); line; line = strtok_r(NULL, "\n", &save)) {
		if (!strncmp(line, "version=", 8))
			snprintf(rl->version, sizeof rl->version, "%s", line + 8);
		else if (!strncmp(line, "revision=", 9))
			snprintf(rl->revision, sizeof rl->revision, "%s", line + 9);
		else if (!strncmp(line, "edition=", 8))
			snprintf(rl->edition, sizeof rl->edition, "%s", line + 8);
		else if (!strncmp(line, "wire_epoch_min=", 15))
			rl->emin = atoi(line + 15);
		else if (!strncmp(line, "wire_epoch_max=", 15))
			rl->emax = atoi(line + 15);
	}
	rl->found = rl->version[0] && rl->emin > 0 && rl->emax >= rl->emin;
}

/* a node's last "switching" line since the plan: the pid and build it had then, and whether a
 * gated or reverted line followed (closed) or not (open: on the new build, or the switch failed) */
struct uswitch {
	int node, open;
	long long pid;
	char from[32];
};

/* every node switched since the last plan line, in the order of their last switch */
static int ujournal_switched(const struct uplan *pl, struct uswitch *sw, int max)
{
	FILE *f = fopen(pl->journal, "r");
	char line[1200];
	int n = 0;

	if (!f)
		return 0;
	while (fgets(line, sizeof line, f)) {
		char *p = strchr(line, ' '), *e;
		int node, i;

		if (!p)
			continue;
		p++;
		if (!strncmp(p, "plan ", 5)) {
			n = 0;
			continue;
		}
		if (sscanf(p, "node=%d", &node) != 1)
			continue;
		for (i = 0; i < n && sw[i].node != node; i++)
			;
		if (strstr(p, "event=switching")) {
			if (i < n) {
				memmove(&sw[i], &sw[i + 1], (size_t)(n - i - 1) * sizeof sw[0]);
				n--;
			}
			if (n >= max)
				continue;
			memset(&sw[n], 0, sizeof sw[n]);
			sw[n].node = node;
			sw[n].open = 1;
			e = strstr(p, " from=");
			if (e)
				sscanf(e + 6, "%31s", sw[n].from);
			e = strstr(p, " pid=");
			sw[n].pid = e ? strtoll(e + 5, NULL, 10) : -1;
			n++;
		} else if (i < n && (strstr(p, "event=gated") || strstr(p, "event=reverted"))) {
			sw[i].open = 0;
		}
	}
	fclose(f);
	return n;
}

static const struct uswitch *uswitch_find(const struct uswitch *sw, int n, int node)
{
	int i;

	for (i = 0; i < n; i++)
		if (sw[i].node == node)
			return &sw[i];
	return NULL;
}

/* ---- the steps ------------------------------------------------------------ */

/* run directly, no shell: the address is what a member advertised, the artifact any path */
static int uhook(const struct uplan *pl, const char *op, const struct unode *u)
{
	char port[16], node[16];
	char *av[] = { (char *)pl->switch_cmd, (char *)op, (char *)u->addr, port, node,
		(char *)pl->artifact, (char *)pl->sha, NULL };
	pid_t pid;
	int st;

	snprintf(port, sizeof port, "%d", u->port);
	snprintf(node, sizeof node, "%d", u->node);
	pid = fork();
	if (pid < 0)
		return -1;
	if (pid == 0) {
		execvp(av[0], av);
		_exit(127);
	}
	if (waitpid(pid, &st, 0) < 0)
		return -1;
	return WIFEXITED(st) ? WEXITSTATUS(st) : -1;
}

/* the artifact on every member: staged on the seed, relayed by the daemon,
 * verified by each with its own keys */
static int ustage(const struct uplan *pl, struct unode *ns, int n)
{
	int i, signed_ = 0, t;
	char *r;

	r = perfd_upgrade_status(g_p);
	if (!(r && strstr(r, pl->sha))) {
		perfd_free_value(r);
		r = perfd_upgrade_stage_file(g_p, pl->artifact, pl->version, NULL, NULL,
			&signed_);
		if (!r) {
			ujournal_line(pl, "stop reason=stage-refused seed=%s what=\"%s\"",
				pl->seed, perfd_error(g_p));
			return -1;
		}
		ujournal_line(pl, "staged seed=%s signed=%s", pl->seed, signed_ ? "yes" : "no");
	}
	perfd_free_value(r);
	for (t = 0; t < 120; t++) {
		int missing = 0;

		for (i = 0; i < n; i++) {
			perfd_t *h = udial(ns[i].addr, ns[i].port);

			if (!h) {
				missing++;
				continue;
			}
			r = perfd_upgrade_status(h);
			if (!(r && strstr(r, pl->sha)))
				missing++;
			perfd_free_value(r);
			perfd_free(h);
		}
		if (!missing) {
			ujournal_line(pl, "staged on every member sha256=%s", pl->sha);
			return 0;
		}
		sleep(1);
	}
	for (i = 0; i < n; i++) {
		perfd_t *h = udial(ns[i].addr, ns[i].port);
		int has = 0;

		if (h) {
			r = perfd_upgrade_status(h);
			has = r && strstr(r, pl->sha) != NULL;
			perfd_free_value(r);
			perfd_free(h);
		}
		if (!has)
			ujournal_line(pl, "node=%d addr=%s:%d event=failed reason=not-staged "
				"(the relay refused it, or the member is unreachable - "
				"upgrade_status.relay on the seed says which)", ns[i].node,
				ns[i].addr, ns[i].port);
	}
	ujournal_line(pl, "stop reason=not-staged-everywhere - nothing was switched");
	return -1;
}

/* every node reachable and restart-safe; node @down_ok may be down (-1: none) */
static int uwait_safe(const struct uplan *pl, struct unode *ns, int n, int before, int down_ok)
{
	int t, i;

	for (t = 0; t < 180; t++) {
		int all = 1;

		n = ufleet_read(ns, n > 0 ? n : UP_MAX_NODES);
		for (i = 0; i < n; i++)
			if (ns[i].reach ? !ns[i].safe : ns[i].node != down_ok)
				all = 0;
		if (all)
			return n;
		sleep(2);
	}
	ujournal_line(pl, "stop reason=not-restart-safe before=%d (a reconcile pass is open "
		"on a node that needs a peer to finish it)", before);
	return -1;
}

/* before a revert in a roll: a peer out stops it with nothing reverted (that would be a second
 * node down); else the wait every planned restart gets, the node itself allowed to be down */
static int urevert_ready(const struct uplan *pl, const struct unode *u)
{
	struct unode ns[UP_MAX_NODES];
	int n = ufleet_read(ns, UP_MAX_NODES), i;

	for (i = 0; i < n; i++)
		if (ns[i].node != u->node && !ns[i].reach) {
			ujournal_line(pl, "stop reason=peer-unreachable node=%d peer=%d addr=%s:%d - "
				"nothing reverted while a peer is out; resume or roll back once it is back",
				u->node, ns[i].node, ns[i].addr, ns[i].port);
			return -1;
		}
	return uwait_safe(pl, ns, n, u->node, u->node) < 0 ? -1 : 0;
}

/* the node is up on the new build (a new pid, the version asked), then
 * ready with its peers up */
static int uwait_up(const struct uplan *pl, struct unode *u, long long old_pid, int peers)
{
	int t;

	for (t = 0; t < pl->ready_s; t++) {
		unode_read(u);
		if (u->reach && u->pid != old_pid && !strcmp(u->ver, pl->version)) {
			ujournal_line(pl, "node=%d addr=%s:%d event=up version=%s pid=%lld",
				u->node, u->addr, u->port, u->ver, u->pid);
			break;
		}
		sleep(1);
	}
	if (t >= pl->ready_s)
		return -1;
	for (t = 0; t < pl->gate_s; t++) {
		unode_read(u);
		if (u->reach && !strcmp(u->state, "ready") && u->peers_up >= peers) {
			ujournal_line(pl, "node=%d addr=%s:%d event=ready peers_up=%d",
				u->node, u->addr, u->port, u->peers_up);
			return 0;
		}
		sleep(1);
	}
	return -2;
}

/* the seed (HOST:PORT in the journal) as the options perfcli dials it with */
static const char *useed_opts(const struct uplan *pl, char *buf, size_t cap)
{
	const char *c = strrchr(pl->seed, ':');

	if (c)
		snprintf(buf, cap, "-h %.*s -p %s", (int)(c - pl->seed), pl->seed, c + 1);
	else
		snprintf(buf, cap, "-h %s", pl->seed);
	return buf;
}

static void uprint_rollback(const struct uplan *pl, const struct unode *u)
{
	char so[288];

	printf("rollback this node:  perfcli -h %s -p %d -E <enable> upgrade-revert\n",
		u->addr, u->port);
	printf("rollback the roll:   perfcli %s -E <enable> upgrade rollback journal=%s\n",
		useed_opts(pl, so, sizeof so), pl->journal);
	printf("continue:            perfcli %s -E <enable> upgrade resume journal=%s\n",
		useed_opts(pl, so, sizeof so), pl->journal);
}

/* revert one node (the hook, or the daemon's upgrade_revert) and wait for the
 * old build to be ready again */
static int urevert_node(const struct uplan *pl, struct unode *u, int peers)
{
	long long old_pid = u->pid;
	int rc;

	if (pl->switch_cmd[0]) {
		rc = uhook(pl, "revert", u);
	} else {
		perfd_t *h = udial(u->addr, u->port);
		char *r = h ? perfd_upgrade_revert(h, 0) : NULL;

		rc = r ? 0 : -1;
		if (!r)
			ujournal_line(pl, "node=%d addr=%s:%d revert refused: %s", u->node,
				u->addr, u->port, h ? perfd_error(h) : "unreachable");
		perfd_free_value(r);
		if (h)
			perfd_free(h);
	}
	if (rc != 0)
		return -1;
	{
		int t;

		for (t = 0; t < pl->ready_s + pl->gate_s; t++) {
			unode_read(u);
			if (u->reach && u->pid != old_pid && !strcmp(u->state, "ready") &&
			        u->peers_up >= peers) {
				ujournal_line(pl, "node=%d addr=%s:%d event=reverted version=%s pid=%lld",
					u->node, u->addr, u->port, u->ver, u->pid);
				return 0;
			}
			sleep(1);
		}
	}
	return -1;
}

/* the roll: every node not yet gated, in the live order, one at a time */
static int uroll(struct uplan *pl, int resume)
{
	struct unode ns[UP_MAX_NODES], before[UP_MAX_NODES];
	int gated[UP_MAX_NODES], ng, done, n, i, k, peers;

	uabort_clear(pl);
	ng = ujournal_gated(pl, gated, UP_MAX_NODES, &done);
	ujournal_line(pl, "%s version=%s gated_before=%d", resume ? "resume" : "start",
		pl->version, ng);
	n = ufleet_read(ns, UP_MAX_NODES);
	if (n <= 0) {
		ujournal_line(pl, "stop reason=no-fleet (the seed answered no members)");
		return 1;
	}
	for (i = 0; i < n; i++)
		if (!ns[i].reach) {
			ujournal_line(pl, "stop reason=unreachable node=%d addr=%s:%d - never skipped; "
				"resume when it is back", ns[i].node, ns[i].addr, ns[i].port);
			return 1;
		}
	if (ustage(pl, ns, n) != 0)
		return 1;
	peers = n - 1;
	for (;;) {
		struct unode *u = NULL, cur;
		char from[sizeof cur.ver];
		long long old_pid;
		int rc, is_gated, nsw, owned;
		struct uswitch sw[UP_MAX_NODES];
		const struct uswitch *was;

		if (uabort_wanted(pl)) {
			ujournal_line(pl, "stop reason=abort (asked; the roll stopped between nodes)");
			uabort_clear(pl);
			return 1;
		}
		n = uwait_safe(pl, ns, n, 0, -1);
		if (n < 0)
			return 1;
		qsort(ns, (size_t)n, sizeof ns[0], unode_cmp);   /* the master last, live */
		for (i = 0; i < n && !u; i++) {
			is_gated = 0;
			for (k = 0; k < ng; k++)
				if (gated[k] == ns[i].node)
					is_gated = 1;
			if (!is_gated)
				u = &ns[i];
		}
		/* every node gated: done only if every node runs the version (one taken back by hand) */
		for (i = 0; i < n && !u; i++)
			if (strcmp(ns[i].ver, pl->version)) {
				ujournal_line(pl, "stop reason=node-%d-not-on-%s - it runs %s although "
					"journaled gated (reverted by hand?)", ns[i].node, pl->version,
					ns[i].ver);
				return 1;
			}
		if (!u) {
			ujournal_line(pl, "done version=%s nodes=%d", pl->version, n);
			printf("every node runs %s - the roll is done\n", pl->version);
			return 0;
		}
		memcpy(before, ns, sizeof ns);
		/* u points into ns, which every fleet re-read below overwrites in
		 * member order: the node being rolled is copied out first */
		cur = *u;
		u = &cur;
		old_pid = u->pid;
		memcpy(from, u->ver, sizeof from);
		nsw = ujournal_switched(pl, sw, UP_MAX_NODES);
		was = uswitch_find(sw, nsw, u->node);
		owned = was && was->open && was->pid != u->pid;
		if (!strcmp(u->ver, pl->version) && (owned || !pl->switch_cmd[0])) {
			/* already on the target: the helper would answer "already running" and the
			 * restart waited for would never come; on to the gates (a hook decides itself) */
			if (owned)
				ujournal_line(pl, "node=%d addr=%s:%d event=switched-before version=%s "
					"pid=%lld (pid %lld at the journal's switch) - not switched again",
					u->node, u->addr, u->port, u->ver, u->pid, was->pid);
			else
				ujournal_line(pl, "node=%d addr=%s:%d event=on-target version=%s pid=%lld "
					"- not switched by this roll, not switched again", u->node, u->addr,
					u->port, u->ver, u->pid);
			snprintf(from, sizeof from, "%s", owned ? was->from : "");
			old_pid = -1;
			goto gates;
		}
		ujournal_line(pl, "node=%d addr=%s:%d event=switching from=%s role=%s pid=%lld",
			u->node, u->addr, u->port, u->ver, u->role, old_pid);
		if (pl->switch_cmd[0]) {
			rc = uhook(pl, "switch", u);
			if (rc != 0) {
				ujournal_line(pl, "node=%d addr=%s:%d event=failed reason=switch-cmd-rc-%d",
					u->node, u->addr, u->port, rc);
				uprint_rollback(pl, u);
				return 1;
			}
		} else {
			perfd_t *h = udial(u->addr, u->port);
			char *r = h ? perfd_upgrade_switch(h, pl->sha, 0) : NULL;

			if (!r) {
				ujournal_line(pl, "node=%d addr=%s:%d event=failed reason=switch-refused "
					"what=\"%s\"", u->node, u->addr, u->port,
					h ? perfd_error(h) : "unreachable");
				if (h)
					perfd_free(h);
				uprint_rollback(pl, u);
				return 1;
			}
			perfd_free_value(r);
			perfd_free(h);
		}
gates:
		rc = uwait_up(pl, u, old_pid, peers);
		if (rc != 0) {
			ujournal_line(pl, "node=%d addr=%s:%d event=failed reason=%s", u->node,
				u->addr, u->port, rc == -1 ? "not-up-in-time" : "not-ready-in-time");
			if (!from[0])
				ujournal_line(pl, "stop reason=node-%d-on-target-not-switched-here - "
					"nothing reverted; see it", u->node);
			/* still on the build it ran: the switch did not take (refused, or undone by the
			 * helper), and a revert would go to the build before that one */
			else if (rc == -1 && u->reach && !strcmp(u->ver, from))
				ujournal_line(pl, "stop reason=node-%d-not-switched - it runs %s (pid %lld), "
					"nothing reverted; see its upgrade_status", u->node, u->ver, u->pid);
			/* revert THAT node, verify the old build, stop */
			else if (urevert_ready(pl, u) == 0) {
				if (urevert_node(pl, u, peers) == 0)
					ujournal_line(pl, "stop reason=node-%d-reverted - the nodes already "
						"rolled stay on %s", u->node, pl->version);
				else
					ujournal_line(pl, "stop reason=node-%d-not-reverted - look at it now",
						u->node);
			}
			uprint_rollback(pl, u);
			return 1;
		}
		/* the post-gate: the peers kept their records, every node restart-safe */
		{
			struct unode after[UP_MAX_NODES];
			int na = ufleet_read(after, UP_MAX_NODES), lost;
			char why[1024], *f, *sv = NULL;

			lost = ugate_lost(before, n, after, na, u->node, why, sizeof why);
			for (f = strtok_r(why, "|", &sv); f; f = strtok_r(NULL, "|", &sv))
				ujournal_line(pl, "node=%d %s", u->node, f);
			if (lost) {
				ujournal_line(pl, "node=%d addr=%s:%d event=failed reason=peers-lost-records",
					u->node, u->addr, u->port);
				if (!from[0])
					ujournal_line(pl, "stop reason=node-%d-on-target-not-switched-here - "
						"nothing reverted; see it", u->node);
				else if (urevert_ready(pl, u) == 0) {
					if (urevert_node(pl, u, peers) == 0)
						ujournal_line(pl, "stop reason=node-%d-reverted after the gate",
							u->node);
					else
						ujournal_line(pl, "stop reason=node-%d-not-reverted - look at "
							"it now", u->node);
				}
				uprint_rollback(pl, u);
				return 1;
			}
		}
		n = uwait_safe(pl, ns, n, u->node, -1);
		if (n < 0)
			return 1;
		ujournal_line(pl, "node=%d addr=%s:%d event=gated version=%s", u->node,
			u->addr, u->port, pl->version);
		if (ng < UP_MAX_NODES)
			gated[ng++] = u->node;
		sleep(2);
	}
}

static int urollback(struct uplan *pl)
{
	struct unode ns[UP_MAX_NODES];
	struct uswitch sw[UP_MAX_NODES];
	const struct uswitch *s;
	int gated[UP_MAX_NODES], todo[2 * UP_MAX_NODES], ng, nsw, nt = 0, done, n, i, k, peers;

	uabort_clear(pl);
	ng = ujournal_gated(pl, gated, UP_MAX_NODES, &done);
	nsw = ujournal_switched(pl, sw, UP_MAX_NODES);
	/* the last rolled first: a switch no gate followed (a run that stopped), then the gated */
	for (i = nsw - 1; i >= 0; i--) {
		for (k = 0; k < ng && gated[k] != sw[i].node; k++)
			;
		if (sw[i].open && k == ng)
			todo[nt++] = sw[i].node;
	}
	for (i = ng - 1; i >= 0; i--)
		todo[nt++] = gated[i];
	n = ufleet_read(ns, UP_MAX_NODES);
	if (n <= 0) {
		ujournal_line(pl, "stop reason=no-fleet");
		return 1;
	}
	/* a fleet committed above the plan's epoch cannot take the old build back (no codec for
	 * it): the commit is undone first, allowed while every member speaks the old epoch */
	for (i = 0; i < n; i++)
		if (ns[i].reach && pl->fleet_epoch && ns[i].ecommit > pl->fleet_epoch) {
			ujournal_line(pl, "stop reason=epoch-committed fleet=%d plan=%d",
				ns[i].ecommit, pl->fleet_epoch);
			fprintf(stderr, "upgrade rollback: the fleet speaks wire epoch %d, "
				"committed since the plan (%d); the old build cannot speak it. "
				"Run `upgrade commit epoch=%d` first, then roll back.\n",
				ns[i].ecommit, pl->fleet_epoch, pl->fleet_epoch);
			return 1;
		}
	peers = n - 1;
	ujournal_line(pl, "rollback nodes=%d (the last rolled first)", nt);
	for (i = 0; i < nt; i++) {
		struct unode *u = ufind(ns, n, todo[i]);

		if (!u || !u->reach) {
			ujournal_line(pl, "stop reason=unreachable node=%d - resume the rollback when it is back",
				todo[i]);
			return 1;
		}
		s = uswitch_find(sw, nsw, todo[i]);
		if (s && s->open && u->pid == s->pid && !strcmp(u->ver, s->from)) {
			ujournal_line(pl, "node=%d addr=%s:%d event=not-switched version=%s pid=%lld - "
				"nothing to revert", u->node, u->addr, u->port, u->ver, u->pid);
			continue;
		}
		if (uwait_safe(pl, ns, n, u->node, -1) < 0)
			return 1;
		u = ufind(ns, n, todo[i]);
		if (!u)
			return 1;
		ujournal_line(pl, "node=%d addr=%s:%d event=reverting from=%s", u->node, u->addr,
			u->port, u->ver);
		if (urevert_node(pl, u, peers) != 0) {
			ujournal_line(pl, "stop reason=node-%d-not-reverted - look at it now", u->node);
			return 1;
		}
	}
	/* done when every rolled node runs the build its switch left, not when the journal says so */
	n = ufleet_read(ns, UP_MAX_NODES);
	for (i = 0; i < nt; i++) {
		struct unode *u = ufind(ns, n, todo[i]);

		s = uswitch_find(sw, nsw, todo[i]);
		if (s && s->from[0] && (!u || !u->reach || strcmp(u->ver, s->from))) {
			ujournal_line(pl, "stop reason=node-%d-not-on-%s - it runs %s; look at it now",
				todo[i], s->from, u && u->reach ? u->ver : "?");
			return 1;
		}
	}
	ujournal_line(pl, "rollback done");
	return 0;
}

static int ustatus(struct uplan *pl)
{
	struct unode ns[UP_MAX_NODES];
	int gated[UP_MAX_NODES], ng, done, n, i, k;

	ng = ujournal_gated(pl, gated, UP_MAX_NODES, &done);
	printf("plan: %s version %s sha256 %.12s... journal %s%s\n", pl->artifact,
		pl->version, pl->sha, pl->journal, pl->switch_cmd[0] ? " (switch hook)" : "");
	printf("journal: %d node(s) gated%s%s\n", ng, done ? ", done" : "",
		uabort_wanted(pl) ? ", abort asked" : "");
	n = ufleet_read(ns, UP_MAX_NODES);
	qsort(ns, (size_t)n, sizeof ns[0], unode_cmp);
	printf("%-5s %-22s %-9s %-10s %-7s %-5s %s\n", "node", "member", "version",
		"state", "role", "safe", "roll");
	for (i = 0; i < n; i++) {
		char m[80];
		const char *w = "pending";

		for (k = 0; k < ng; k++)
			if (gated[k] == ns[i].node)
				w = "gated";
		if (!strcmp(w, "pending") && !strcmp(ns[i].ver, pl->version))
			w = "on it (not gated)";
		snprintf(m, sizeof m, "%s:%d", ns[i].addr, ns[i].port);
		printf("%-5d %-22s %-9s %-10s %-7s %-5s %s\n", ns[i].node, m,
			ns[i].reach ? ns[i].ver : "?", ns[i].reach ? ns[i].state : "unreachable",
			ns[i].role, ns[i].reach ? (ns[i].safe ? "yes" : "no") : "?", w);
	}
	return 0;
}

static int upgrade_cmd(int argc, char **argv)
{
	struct uplan pl;
	const char *sub = argc > 0 ? argv[0] : "";

	memset(&pl, 0, sizeof pl);
	pl.ready_s = 600;
	pl.gate_s = 90;
	udefault_journal(&pl);
	snprintf(pl.seed, sizeof pl.seed, "%s:%s", g_dial_host ? g_dial_host : "127.0.0.1",
		g_dial_port ? g_dial_port : "6479");
	if (!strcmp(sub, "plan")) {
		char dir[520], so[288];
		struct urel rl;

		if (argc < 2 || uopts(&pl, argc - 2, argv + 2) != 0 || !pl.version[0]) {
			fprintf(stderr, "usage: upgrade plan <tarball> version=<v> [switch_cmd=<program>] "
				"[journal=<file>] [ready_s=<n>] [gate_s=<n>]\n");
			return 2;
		}
		snprintf(pl.artifact, sizeof pl.artifact, "%s", argv[1]);
		if (ufile_sha256(pl.artifact, pl.sha, sizeof pl.sha) != 0) {
			fprintf(stderr, "upgrade plan: cannot read %s\n", pl.artifact);
			return 2;
		}
		snprintf(dir, sizeof dir, "%s", pl.journal);
		{
			char *s = strrchr(dir, '/');

			if (s) {
				*s = 0;
				mkdir(dir, 0700);
			}
		}
		/* the epoch the fleet speaks and each member's range: a roll keeps the fleet on its
		 * committed epoch; the commit is its own step after the roll (upgrade commit) */
		{
			struct unode ns[UP_MAX_NODES];
			int n = ufleet_read(ns, UP_MAX_NODES), i;

			pl.fleet_epoch = 0;
			for (i = 0; i < n; i++) {
				if (ns[i].reach && ns[i].ecommit && !pl.fleet_epoch)
					pl.fleet_epoch = ns[i].ecommit;
				if (ns[i].reach && ns[i].emax)
					printf("node %d %s:%d speaks wire epochs %d..%d (fleet %d)\n",
						ns[i].node, ns[i].addr, ns[i].port, ns[i].emin, ns[i].emax,
						ns[i].ecommit);
				else if (ns[i].reach)
					printf("node %d %s:%d says nothing about its wire epochs (before 0.7.1)\n",
						ns[i].node, ns[i].addr, ns[i].port);
			}
			if (pl.fleet_epoch)
				printf("the fleet speaks wire epoch %d; the roll keeps it there - "
					"`upgrade commit epoch=<n>` raises it once every member speaks <n>\n",
					pl.fleet_epoch);
			/* the candidate's own range, read before anything is staged: a build
			 * without the committed epoch would be refused by its first peer */
			ufile_release(pl.artifact, &rl);
			if (!rl.found)
				printf("the candidate says nothing about its wire epochs (a tarball "
					"before 0.7.1, no share/perfcached/RELEASE) - not checked\n");
			else {
				if (strcmp(rl.version, pl.version)) {
					fprintf(stderr, "upgrade plan: %s is version %s (revision %s), "
						"not the version=%s asked - refused\n", pl.artifact,
						rl.version, rl.revision, pl.version);
					return 1;
				}
				if (pl.fleet_epoch && (pl.fleet_epoch < rl.emin || pl.fleet_epoch > rl.emax)) {
					fprintf(stderr, "upgrade plan: the candidate speaks wire epochs %d..%d "
						"and the fleet speaks %d - it could not join the fleet it rolls "
						"into; refused%s\n", rl.emin, rl.emax, pl.fleet_epoch,
						pl.fleet_epoch < rl.emin ? " (commit a newer epoch with the "
						"current build first, or roll through the release between)" : "");
					return 1;
				}
				printf("the candidate %s (%s) speaks wire epochs %d..%d", rl.version,
					rl.revision, rl.emin, rl.emax);
				if (pl.fleet_epoch && rl.emax > pl.fleet_epoch)
					printf(" - it joins on %d; a commit to %d is possible once every "
						"node runs it\n", pl.fleet_epoch, rl.emax);
				else
					printf(" - it joins on %d\n", pl.fleet_epoch ? pl.fleet_epoch : rl.emin);
				for (i = 0; pl.fleet_epoch && rl.emax > pl.fleet_epoch && i < n; i++)
					if (ns[i].reach && ns[i].emax && ns[i].emax < rl.emax)
						printf("note: node %d %s:%d speaks up to %d - it must be on the "
							"candidate before a commit to %d\n", ns[i].node,
							ns[i].addr, ns[i].port, ns[i].emax, rl.emax);
			}
		}
		if (ujournal_line(&pl, "plan artifact=%s sha256=%s version=%s ready_s=%d gate_s=%d seed=%s switch_cmd=%s fleet_epoch=%d candidate_epochs=%d..%d",
		        pl.artifact, pl.sha, pl.version, pl.ready_s, pl.gate_s, pl.seed,
		        pl.switch_cmd, pl.fleet_epoch, rl.emin, rl.emax) != 0) {
			fprintf(stderr, "upgrade plan: cannot write %s\n", pl.journal);
			return 2;
		}
		printf("planned: %s (%s) -> every member of %s; journal %s\n", pl.version,
			pl.sha, pl.seed, pl.journal);
		printf("next: perfcli %s -E <enable> upgrade start journal=%s\n",
			useed_opts(&pl, so, sizeof so), pl.journal);
		return 0;
	}
	if (uopts(&pl, argc > 0 ? argc - 1 : 0, argv + 1) != 0)
		return 2;
	if (!strcmp(sub, "abort")) {
		char p[560];
		FILE *f;

		snprintf(p, sizeof p, "%s.abort", pl.journal);
		f = fopen(p, "w");
		if (!f) {
			fprintf(stderr, "upgrade abort: cannot write %s\n", p);
			return 2;
		}
		fclose(f);
		if (ujournal_plan(&pl) == 0)
			ujournal_line(&pl, "abort asked (the running driver stops between nodes)");
		printf("abort asked: the driver finishes the node it is on and stops\n");
		return 0;
	}
	if (!strcmp(sub, "commit")) {
		/* the fleet's wire epoch, raised on the master once every
		 * member speaks it - its own step after a roll has soaked */
		struct unode ns[UP_MAX_NODES];
		int n, i, epoch = pl.epoch, master = -1;

		if (epoch <= 0) {
			fprintf(stderr, "usage: upgrade commit epoch=<n>\n");
			return 2;
		}
		n = ufleet_read(ns, UP_MAX_NODES);
		for (i = 0; i < n; i++)
			if (ns[i].reach && !strcmp(ns[i].role, "master"))
				master = i;
		if (master < 0) {
			fprintf(stderr, "upgrade commit: no master reached among %d member(s)\n", n);
			return 1;
		}
		for (i = 0; i < n; i++)
			if (ns[i].reach && ns[i].emax && (epoch < ns[i].emin || epoch > ns[i].emax)) {
				fprintf(stderr, "upgrade commit: node %d speaks wire epochs %d..%d, not %d - "
					"upgrade it first\n", ns[i].node, ns[i].emin, ns[i].emax, epoch);
				return 1;
			}
		{
			perfd_t *h = udial(ns[master].addr, ns[master].port);
			char *r = h ? perfd_cluster_epoch_commit(h, epoch) : NULL;

			if (!r) {
				fprintf(stderr, "upgrade commit: %s\n", h ? perfd_error(h) : "cannot dial the master");
				if (h)
					perfd_free(h);
				return 1;
			}
			printf("the fleet speaks wire epoch %d now (committed by node %d, %s:%d)\n", epoch,
				ns[master].node, ns[master].addr, ns[master].port);
			perfd_free_value(r);
			perfd_free(h);
		}
		return 0;
	}
	if (ujournal_plan(&pl) != 0) {
		fprintf(stderr, "upgrade %s: no plan in %s - run 'upgrade plan' first\n", sub,
			pl.journal);
		return 2;
	}
	if (!strcmp(sub, "start"))
		return uroll(&pl, 0);
	if (!strcmp(sub, "resume"))
		return uroll(&pl, 1);
	if (!strcmp(sub, "status"))
		return ustatus(&pl);
	if (!strcmp(sub, "rollback"))
		return urollback(&pl);
	fprintf(stderr, "usage: upgrade plan|start|resume|status|abort|rollback|commit epoch=<n>\n");
	return 2;
}

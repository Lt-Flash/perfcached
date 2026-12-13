/* perfload - a parallel loader over the client door: a perfdump file set goes back through N
 * pipelined connections with the `restore` batch verb, each record with ITS version and expiry */
#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/time.h>
#include <time.h>
#include <unistd.h>

#include "../lib/perfd.h"
#include "spawnio.h"
#include "../src/json.h"
#include "../src/ptree.h"
#include "../src/pcaddr.h"
#include "../src/core/pcache_arena.h"

#define VERSION     "0.2"
#define MAXTOK      (1 << 17)
#define RECMAX      PCACHE_CELL_MAX    /* the store's largest record: key + value never exceed it */
#define MAXMEM      64
#define MAXMAP      64
/* a batch is sent once its tree reaches this, so it runs over by one record at most:
 * that record and 8 KB of framing still fit the daemon's 1 MB frame (PC_MAX_REQ) */
#define BATCH_BYTES ((1u << 20) - RECMAX - (8u << 10))
#define BATCH_MAX   4096
#define DEPTH_MAX   64
#define SETTLE_MS   60000
/* perfdump-format 2 (doc/perfdump-format.md): the type byte indexes the `t` restore
 * takes, absent for 0 (a string) - the same table perfdump writes with */
#define PCD_FORMAT  2
#define PCD_MAGIC   "PCD2"
static const char *const pcd_types[] = { NULL, "json", "rl", "hash", "lock" };
#define PCD_NTYPES  ((int)(sizeof pcd_types / sizeof pcd_types[0]))

struct file {
	char name[256], col[64];
	unsigned long long records, bytes;
	uint32_t crc;
	int zstd, complete, done, bad;
};

struct opts {
	const char *dir, *host, *secret, *cols, *map, *policy;
	const char *enable;            /* [secrets] enable */
	int port, threads, batch, depth, rate, dry, verify, restart, settle,
	    via_set, route, verbose;
};

struct member {
	char addr[128];
	int port, node;
};

struct shared {
	struct opts *o;
	pthread_mutex_t mx;
	struct file *files;
	int nfiles, next, skipped;
	struct member mem[MAXMEM];
	int nmem;
	FILE *donef;
	char map_from[MAXMAP][64], map_to[MAXMAP][64];
	int nmap;
	/* the tally */
	unsigned long long records, bytes, batches;
	unsigned long long stored, older, existing, expired, refused, bad, rerouted;
	int failed;
	int lost;                      /* chunks not marked done: records refused, bad or unread */
};

/* one appended request, kept until its reply is read: misrouted records are cut out of it
 * (by offset and length in the batch tree) and re-sent; tree NULL = a `set` */
struct sent {
	unsigned char *tree;
	size_t *roff, *rlen;
	unsigned char *rhop;           /* per record: 1 = already a second hop, no third */
	int nrec;
};

struct handle {
	perfd_t *p;
	int mem;                       /* member index, -1 = the --to address */
	struct pc_tw w;                /* the batch under construction */
	size_t *roff, *rlen;           /* its records, as encoded */
	unsigned char *rhop;           /* and which of them are re-routed ones */
	int rcap;
	int nrec;
	struct sent *sent;
	int nsent, cap;
};

struct job {
	struct shared *sh;
	int idx;
	perfd_t *disc;                 /* the routing view (perfd_owner_of) */
	struct handle *hs;             /* one per member in sh->mem's order, then the --to address */
	int nh;
	const char *col;               /* target collection of the file in progress */
	unsigned long long records, bytes, paced, t0;
	int failed;
	int lost;                      /* the chunk in progress lost records */
};

/* ---- crc32 (IEEE), the same table perfdump writes with ---------------- */
static uint32_t crc_tab[256];
static void crc_init(void)
{
	uint32_t c;
	int n, k;

	for (n = 0; n < 256; n++) {
		c = (uint32_t)n;
		for (k = 0; k < 8; k++)
			c = c & 1 ? 0xEDB88320u ^ (c >> 1) : c >> 1;
		crc_tab[n] = c;
	}
}
static uint32_t crc32_upd(uint32_t crc, const void *p, size_t n)
{
	const unsigned char *b = p;

	crc = ~crc;
	while (n--)
		crc = crc_tab[(crc ^ *b++) & 0xff] ^ (crc >> 8);
	return ~crc;
}

static uint32_t get32(const unsigned char *p) { return (uint32_t)p[0] | (uint32_t)p[1] << 8 | (uint32_t)p[2] << 16 | (uint32_t)p[3] << 24; }
static uint64_t get64(const unsigned char *p) { uint64_t v = 0; int i; for (i = 7; i >= 0; i--) v = (v << 8) | p[i]; return v; }

static unsigned long long now_ms(void)
{
	struct timeval tv;

	gettimeofday(&tv, NULL);
	return (unsigned long long)tv.tv_sec * 1000ULL + (unsigned long long)tv.tv_usec / 1000ULL;
}

static int jtrue(const char *b, const struct pc_jtok *t)
{
	return t->type == PC_J_PRIM && t->end - t->start == 4 && !memcmp(b + t->start, "true", 4);
}

static long long jnum(const char *b, const struct pc_jtok *toks, int ntok, int obj, const char *key)
{
	int t = pc_json_get(b, toks, ntok, obj, key);

	return t >= 0 && toks[t].type == PC_J_PRIM ? strtoll(b + toks[t].start, NULL, 10) : 0;
}

/* ---- the manifest and the done file ------------------------------------ */

static char *slurp(const char *path, long *len)
{
	FILE *f = fopen(path, "rb");
	char *buf;
	long n;

	if (!f)
		return NULL;
	fseek(f, 0, SEEK_END);
	n = ftell(f);
	fseek(f, 0, SEEK_SET);
	if (n < 0) {
		fclose(f);
		return NULL;
	}
	buf = malloc((size_t)n + 1);
	if (!buf || fread(buf, 1, (size_t)n, f) != (size_t)n) {
		free(buf);
		fclose(f);
		return NULL;
	}
	fclose(f);
	buf[n] = 0;
	*len = n;
	return buf;
}

static int manifest_read(struct shared *sh)
{
	char path[512], *buf;
	long n;
	struct pc_jtok *toks;
	int ntok, tf, i, cap = 64;

	snprintf(path, sizeof path, "%s/manifest.json", sh->o->dir);
	buf = slurp(path, &n);
	if (!buf) {
		fprintf(stderr, "perfload: no manifest in %s\n", sh->o->dir);
		return -1;
	}
	/* sized from the text, as perfdump --inspect reads it: a fixed count capped the files */
	toks = malloc(((size_t)n / 2 + 8) * sizeof *toks);
	ntok = toks ? pc_json_parse(buf, (size_t)n, toks, (int)(n / 2 + 8)) : -1;
	if (ntok < 0) {
		fprintf(stderr, "perfload: manifest unparsable\n");
		free(buf);
		free(toks);
		return -1;
	}
	i = pc_json_get(buf, toks, ntok, 0, "format_version");
	if (i < 0 || toks[i].type != PC_J_PRIM || atoi(buf + toks[i].start) != PCD_FORMAT) {
		fprintf(stderr, "perfload: %s is perfdump format %.*s; perfload " VERSION " loads format %d "
			"only (format 1 dropped the hash, rate-limit and lock types): dump the source "
			"again with perfdump " VERSION "\n", sh->o->dir,
			i >= 0 ? toks[i].end - toks[i].start : 1, i >= 0 ? buf + toks[i].start : "?",
			PCD_FORMAT);
		free(buf);
		free(toks);
		return -1;
	}
	i = pc_json_get(buf, toks, ntok, 0, "node_state");
	if (i >= 0 && !pc_json_streq(buf, &toks[i], "ready"))
		fprintf(stderr, "perfload: %s was dumped from a node in state %.*s (perfdump --force) - "
			"it may hold only part of the data\n", sh->o->dir, toks[i].end - toks[i].start,
			buf + toks[i].start);
	sh->files = calloc((size_t)cap, sizeof *sh->files);
	tf = pc_json_get(buf, toks, ntok, 0, "files");
	for (i = tf + 1; tf >= 0 && i < ntok; i++) {
		struct file *f;
		int tn, tc, tcomp;

		if (toks[i].parent != tf)
			continue;
		tn = pc_json_get(buf, toks, ntok, i, "file");
		tc = pc_json_get(buf, toks, ntok, i, "collection");
		if (tn < 0 || tc < 0)
			continue;
		if (sh->nfiles == cap) {
			struct file *nf = realloc(sh->files, (size_t)cap * 2 * sizeof *sh->files);

			if (!nf) {
				fprintf(stderr, "perfload: out of memory reading the manifest\n");
				free(buf);
				free(toks);
				return -1;
			}
			sh->files = nf;
			cap *= 2;
		}
		f = &sh->files[sh->nfiles++];
		memset(f, 0, sizeof *f);
		snprintf(f->name, sizeof f->name, "%.*s", toks[tn].end - toks[tn].start, buf + toks[tn].start);
		if (!spawn_plain_name(f->name)) {
			fprintf(stderr, "perfload: the manifest names '%s' - not a file in the dump's directory\n",
				f->name);
			free(buf);
			free(toks);
			return -1;
		}
		snprintf(f->col, sizeof f->col, "%.*s", toks[tc].end - toks[tc].start, buf + toks[tc].start);
		f->records = (unsigned long long)jnum(buf, toks, ntok, i, "records");
		f->bytes = (unsigned long long)jnum(buf, toks, ntok, i, "bytes");
		f->crc = (uint32_t)strtoull(buf + toks[pc_json_get(buf, toks, ntok, i, "crc32") > 0 ? pc_json_get(buf, toks, ntok, i, "crc32") : 0].start, NULL, 10);
		f->zstd = (int)jnum(buf, toks, ntok, i, "zstd");
		tcomp = pc_json_get(buf, toks, ntok, i, "complete");
		f->complete = tcomp < 0 || jtrue(buf, &toks[tcomp]);
	}
	free(buf);
	free(toks);
	return 0;
}

/* DIR/perfload.done, one line per chunk whose last batch was acknowledged: "<file> <records>
 * <target> <policy>" (policy `set` under --via-set); under policy `newer` a re-run stores
 * nothing, so a resume is safe */
static void done_read(struct shared *sh)
{
	char path[512], line[512], target[300];
	FILE *f;

	snprintf(path, sizeof path, "%s/perfload.done", sh->o->dir);
	if (sh->o->restart) {
		unlink(path);
		return;
	}
	f = fopen(path, "r");
	if (!f)
		return;
	snprintf(target, sizeof target, "%s:%d", sh->o->host, sh->o->port);
	while (fgets(line, sizeof line, f)) {
		char name[256], to[300], pol[32];
		unsigned long long recs;
		int i;

		/* another target's load, or the other mode's, is not this run's */
		if (sscanf(line, "%255s %llu %299s %31s", name, &recs, to, pol) != 4 ||
		    strcmp(to, target) || !strcmp(pol, "set") != !!sh->o->via_set)
			continue;
		for (i = 0; i < sh->nfiles; i++)
			if (!strcmp(sh->files[i].name, name) && !sh->files[i].done) {
				sh->files[i].done = 1;
				sh->skipped++;
			}
	}
	fclose(f);
}

static void done_mark(struct shared *sh, struct file *f)
{
	char path[512];

	pthread_mutex_lock(&sh->mx);
	if (!sh->donef) {
		snprintf(path, sizeof path, "%s/perfload.done", sh->o->dir);
		sh->donef = fopen(path, "a");
	}
	if (sh->donef) {
		fprintf(sh->donef, "%s %llu %s:%d %s\n", f->name, f->records,
			sh->o->host, sh->o->port, sh->o->via_set ? "set" : sh->o->policy);
		fflush(sh->donef);
		fsync(fileno(sh->donef));
	}
	f->done = 1;
	pthread_mutex_unlock(&sh->mx);
}

/* the collection a chunk loads into: --collection-map a=b, else itself */
static const char *map_col(struct shared *sh, const char *col)
{
	int i;

	for (i = 0; i < sh->nmap; i++)
		if (!strcmp(sh->map_from[i], col))
			return sh->map_to[i];
	return col;
}

static int col_wanted(struct shared *sh, const char *col)
{
	const char *s = sh->o->cols;

	if (!s)
		return 1;
	while (*s) {
		const char *e = strchr(s, ',');
		size_t l = e ? (size_t)(e - s) : strlen(s);

		if (l == strlen(col) && !strncmp(s, col, l))
			return 1;
		s = e ? e + 1 : s + l;
	}
	return 0;
}

/* how many names of the --collections list @list no chunk of the dump belongs to, each one
 * said: a typo would otherwise leave that collection out of a load that exits 0 */
static int cols_missing(const struct shared *sh, const char *list)
{
	const char *s = list;
	int i, n = 0;

	while (*s) {
		const char *e = strchr(s, ',');
		size_t l = e ? (size_t)(e - s) : strlen(s);
		int hit = 0;

		for (i = 0; i < sh->nfiles && !hit; i++)
			hit = strlen(sh->files[i].col) == l && !strncmp(sh->files[i].col, s, l);
		if (l && !hit) {
			fprintf(stderr, "perfload: --collections names '%.*s', which the dump in %s does "
				"not hold - nothing loaded\n", (int)l, s, sh->o->dir);
			n++;
		}
		s = e ? e + 1 : s + l;
	}
	return n;
}

/* ---- the chunk reader --------------------------------------------------- */

struct reader {
	FILE *pf;
	struct spawn_rd sp;
	uint32_t crc;
	unsigned long long count, trailer;
	int eof, bad;
};

static int reader_open(struct reader *r, struct shared *sh, struct file *f)
{
	char path[1200];
	unsigned char h[4];

	memset(r, 0, sizeof *r);
	if ((size_t)snprintf(path, sizeof path, "%s/%s", sh->o->dir, f->name) >= sizeof path ||
	    spawn_rd_open(&r->sp, path, f->zstd > 0) != 0)
		return -1;
	r->pf = r->sp.f;
	if (fread(h, 1, 4, r->pf) != 4 || memcmp(h, PCD_MAGIC, 4) != 0) {
		spawn_rd_close(&r->sp);
		r->pf = NULL;
		return -1;
	}
	r->crc = crc32_upd(0, h, 4);
	return 0;
}

/* next record into @key (RECMAX + 1, NUL-terminated) and @val (RECMAX);
 * 1 = a record, 0 = the trailer (r->trailer set), -1 = a framing error */
static int reader_next(struct reader *r, char *key, uint32_t *kl, char *val, uint32_t *vl,
		unsigned long long *exp, unsigned long long *ver, unsigned char *type)
{
	unsigned char h[25];

	if (fread(h, 1, 4, r->pf) != 4)
		return -1;
	*kl = get32(h);
	if (*kl == 0xFFFFFFFFu) {
		unsigned char tt[8];

		if (fread(tt, 1, 8, r->pf) != 8)
			return -1;
		r->crc = crc32_upd(r->crc, h, 4);
		r->crc = crc32_upd(r->crc, tt, 8);
		r->trailer = get64(tt);
		r->eof = 1;
		return 0;
	}
	if (fread(h + 4, 1, 21, r->pf) != 21)
		return -1;
	*vl = get32(h + 4);
	*exp = get64(h + 8);
	*ver = get64(h + 16);
	*type = h[24];
	if (*kl > RECMAX || *vl > RECMAX - *kl || *type >= PCD_NTYPES)
		return -1;
	if (fread(key, 1, *kl, r->pf) != *kl || fread(val, 1, *vl, r->pf) != *vl)
		return -1;
	key[*kl] = 0;
	r->crc = crc32_upd(r->crc, h, 25);
	r->crc = crc32_upd(r->crc, key, *kl);
	r->crc = crc32_upd(r->crc, val, *vl);
	r->count++;
	return 1;
}

static void reader_close(struct reader *r)
{
	spawn_rd_close(&r->sp);
	r->pf = NULL;
}

/* ---- the connections ------------------------------------------------- */

static perfd_t *dial(struct shared *sh, const char *host, int port, int learn)
{
	perfd_opts po;
	const char *secrets[2];
	perfd_t *p;

	memset(&po, 0, sizeof po);
	po.io_timeout_ms = 30000;
	po.spares = learn ? 0 : PERFD_SPARES_NONE;
	po.route_keys = learn ? 1 : 0;
	secrets[0] = sh->o->secret;
	secrets[1] = NULL;
	if (sh->o->secret)
		po.secrets = secrets;
	po.encrypt = sh->o->enable != NULL;      /* enable needs Noise */
	p = perfd_connect(host, port, &po);
	if (!p) {
		fprintf(stderr, "perfload: %s:%d: %s\n", host, port, perfd_error(NULL));
		return p;
	}
	/* `restore` is privileged and the bit is PER CONNECTION: every one raises it,
	 * including any opened later for a retry */
	/* perfd_enable sends the secret as it is: one spliced into JSON text broke on a '"' or a '\\' */
	if (sh->o->enable && perfd_enable(p, sh->o->enable) != 0) {
		fprintf(stderr, "perfload: %s:%d: enable failed (%s) - restore "
			"needs a privileged connection (--enable takes "
			"[secrets] enable, not the client secret)\n",
			host, port, perfd_error(p));
		perfd_free(p);
		return NULL;
	}
	return p;
}

static perfd_t *handle_conn(struct job *j, struct handle *h)
{
	struct shared *sh = j->sh;

	if (h->p)
		return h->p;
	if (h->mem < 0)
		h->p = dial(sh, sh->o->host, sh->o->port, 0);
	else
		h->p = dial(sh, sh->mem[h->mem].addr, sh->mem[h->mem].port, 0);
	if (!h->p)
		j->failed = 1;
	return h->p;
}

static int handle_by_node(struct shared *sh, int node)
{
	int i;

	for (i = 0; i < sh->nmem; i++)
		if (sh->mem[i].node == node)
			return i;
	return -1;
}

/* the job's handles: one per learned member, in sh->mem's order (a misrouted record is sent
 * to the handle of the node named, handle_by_node), then one for the --to address itself -
 * --no-route's, which is no member's: a loader host may reach the fleet only through it */
static int handles_init(struct job *j)
{
	struct shared *sh = j->sh;
	int i;

	j->nh = sh->nmem + 1;
	j->hs = calloc((size_t)j->nh, sizeof *j->hs);
	if (!j->hs)
		return -1;
	for (i = 0; i < j->nh; i++) {
		j->hs[i].mem = i < sh->nmem ? i : -1;
		j->hs[i].cap = sh->o->depth * (sh->o->via_set ? sh->o->batch : 1);
		j->hs[i].sent = calloc((size_t)j->hs[i].cap, sizeof *j->hs[i].sent);
		if (!j->hs[i].sent)
			return -1;
	}
	return 0;
}

/* which handle takes @key (NUL-terminated): the owner when the library routes it, else this
 * thread's member; under --no-route, and with no members, the --to address.  The owner is
 * an index into the routing handle's OWN member list, which need not be in sh->mem's order (a
 * member that joined between learn() and this loader's dial): it is mapped by node id */
static struct handle *pick(struct job *j, const char *col, const char *key)
{
	struct shared *sh = j->sh;
	int idx = -1, own, node;

	if (sh->nmem == 0 || !sh->o->route)
		return &j->hs[j->nh - 1];
	if (j->disc) {
		own = perfd_owner_of(j->disc, col, key);
		if (own >= 0 && perfd_member_info(j->disc, own, NULL, 0, NULL, &node, NULL) == 0)
			idx = handle_by_node(sh, node);
	}
	if (idx < 0)
		idx = j->idx % sh->nmem;
	return &j->hs[idx];
}

static void drain(struct job *j, struct handle *h);

/* the batch tree opens: {col, policy, records: [ ...  - the records are
 * appended until batch_send closes both containers */
static void batch_begin(struct job *j, struct handle *h)
{
	pc_tw_init(&h->w, NULL, 0);
	pc_tw_map(&h->w);
	pc_tw_key(&h->w, "col");
	pc_tw_str(&h->w, j->col);
	pc_tw_key(&h->w, "policy");
	pc_tw_str(&h->w, j->sh->o->policy);
	pc_tw_key(&h->w, "records");
	pc_tw_arr(&h->w);
	h->nrec = 0;
}

/* remember where the record just written sits in the batch tree, and whether it is a
 * re-routed one: the hop is the record's, a batch can mix first and second hops */
static int batch_note(struct handle *h, size_t off, size_t len, int hop)
{
	if (h->nrec >= h->rcap) {
		int nc = h->rcap ? h->rcap * 2 : 256;
		size_t *no = realloc(h->roff, (size_t)nc * sizeof *no);
		size_t *nl;
		unsigned char *nh;

		if (!no)
			return -1;
		h->roff = no;
		nl = realloc(h->rlen, (size_t)nc * sizeof *nl);
		if (!nl)
			return -1;
		h->rlen = nl;
		nh = realloc(h->rhop, (size_t)nc);
		if (!nh)
			return -1;
		h->rhop = nh;
		h->rcap = nc;
	}
	h->roff[h->nrec] = off;
	h->rlen[h->nrec] = len;
	h->rhop[h->nrec] = hop ? 1 : 0;
	return 0;
}

static void batch_send(struct job *j, struct handle *h)
{
	struct sent *s;

	if (!h->w.b || h->nrec == 0)
		return;
	pc_tw_end(&h->w);                  /* records */
	pc_tw_end(&h->w);                  /* the map */
	if (pc_tw_done(&h->w) != 0) {
		fprintf(stderr, "perfload: a batch did not fit its frame\n");
		j->failed = 1;
		pc_tw_free(&h->w);
		memset(&h->w, 0, sizeof h->w);
		return;
	}
	if (!handle_conn(j, h) ||
	    perfd_append_tree(h->p, "restore", h->w.b, h->w.n) != 0) {
		if (h->p)
			fprintf(stderr, "perfload: append: %s\n", perfd_error(h->p));
		j->failed = 1;
		pc_tw_free(&h->w);
		memset(&h->w, 0, sizeof h->w);
		return;
	}
	/* the sent batch keeps the tree and its record offsets until the
	 * reply names what was misrouted */
	s = &h->sent[h->nsent++];
	s->tree = h->w.b;
	s->roff = h->roff;
	s->rlen = h->rlen;
	s->rhop = h->rhop;
	s->nrec = h->nrec;
	memset(&h->w, 0, sizeof h->w);
	h->roff = h->rlen = NULL;
	h->rhop = NULL;
	h->rcap = 0;
	h->nrec = 0;
	if (h->nsent >= h->cap)
		drain(j, h);
}

/* one record into @h's batch: @raw is a ready-made item (a re-route), else {k, v, exp, ver,
 * t?} is encoded here, key and value as bulks - never the JSON edge, lossy for non-UTF-8 */
static void batch_add(struct job *j, struct handle *h, const unsigned char *raw,
		size_t rawlen, const char *key, uint32_t kl, const char *val,
		uint32_t vl, unsigned long long exp, unsigned long long ver,
		unsigned char type, int rerouted)
{
	size_t at;

	if (!h->w.b)
		batch_begin(j, h);
	at = h->w.n;
	if (raw) {
		pc_tw_raw(&h->w, raw, rawlen);
	} else {
		pc_tw_map(&h->w);
		pc_tw_key(&h->w, "k");
		pc_tw_bulk(&h->w, key, kl);
		pc_tw_key(&h->w, "v");
		pc_tw_bulk(&h->w, val, vl);
		pc_tw_key(&h->w, "exp");
		pc_tw_i64(&h->w, (long long)exp);
		pc_tw_key(&h->w, "ver");
		pc_tw_i64(&h->w, (long long)ver);
		if (type) {
			pc_tw_key(&h->w, "t");
			pc_tw_str(&h->w, pcd_types[type]);
		}
		pc_tw_end(&h->w);
	}
	if (h->w.over || batch_note(h, at, h->w.n - at, rerouted) != 0) {
		fprintf(stderr, "perfload: out of memory building a batch\n");
		j->failed = 1;
		return;
	}
	h->nrec++;
	if (h->nrec >= j->sh->o->batch || h->w.n >= BATCH_BYTES)
		batch_send(j, h);
}

/* --via-set: one plain `set` per record, the TTL re-based, the version
 * the daemon's own - the comparator */
static void set_add(struct job *j, struct handle *h, const char *key, uint32_t kl,
		const char *val, uint32_t vl, unsigned long long exp)
{
	struct pc_tw w;
	struct sent *s;

	if (exp && exp <= now_ms()) {          /* expired at load: skipped, as restore does */
		pthread_mutex_lock(&j->sh->mx);
		j->sh->expired++;
		pthread_mutex_unlock(&j->sh->mx);
		return;
	}
	pc_tw_init(&w, NULL, 0);
	pc_tw_map(&w);
	pc_tw_key(&w, "col");
	pc_tw_str(&w, j->col);
	pc_tw_key(&w, "key");
	pc_tw_bulk(&w, key, kl);
	pc_tw_key(&w, "value");
	pc_tw_bulk(&w, val, vl);
	if (exp) {
		unsigned long long now = now_ms(), ttl = exp > now ? (exp - now + 999) / 1000 : 1;

		pc_tw_key(&w, "ttl");
		pc_tw_i64(&w, (long long)ttl);
	}
	pc_tw_end(&w);
	if (pc_tw_done(&w) != 0 || !handle_conn(j, h) ||
	    perfd_append_tree(h->p, "set", w.b, w.n) != 0) {
		j->failed = 1;
		pc_tw_free(&w);
		return;
	}
	s = &h->sent[h->nsent++];
	s->tree = NULL;
	s->roff = s->rlen = NULL;
	s->rhop = NULL;
	s->nrec = 1;
	pc_tw_free(&w);
	if (h->nsent >= h->cap)
		drain(j, h);
}

static void sent_free(struct sent *s)
{
	free(s->tree);
	free(s->roff);
	free(s->rlen);
	free(s->rhop);
}

/* the reply map's integer @key, 0 when absent */
static long long tv_num(const struct pc_tv *v, int map, const char *key)
{
	long long n;

	return pc_tv_get_int(v, map, key, &n) == 0 ? n : 0;
}

/* one restore reply: what it names misrouted is re-sent, the rest added up */
static void drain_reply(struct job *j, struct sent *s, const unsigned char *res, size_t rn)
{
	struct shared *sh = j->sh;
	struct pc_tv v;
	int tm, resent = 0;
	unsigned long long refused;

	memset(&v, 0, sizeof v);
	if (!res)
		return;
	if (!s->tree) {                /* a set's reply */
		pthread_mutex_lock(&sh->mx);
		sh->stored++;
		pthread_mutex_unlock(&sh->mx);
		return;
	}
	if (pc_tv_parse(&v, res, rn) != 0 || v.n[0].type != 'm') {
		fprintf(stderr, "perfload: a restore reply did not parse - its records count as lost\n");
		j->lost = 1;
		goto next;
	}
	refused = (unsigned long long)tv_num(&v, 0, "refused");
	tm = pc_tv_get(&v, 0, "misrouted");
	if (tm >= 0 && v.n[tm].type == 'a') {
		unsigned int i;

		/* [index, node] pairs: the record at index goes to the handle of the node
		 * named, as it was encoded - unless it was a re-route already, which stays
		 * refused: two nodes that disagree on its owner would bounce it forever */
		for (i = 0; i < v.n[tm].len; i++) {
			int pair = pc_tv_at(&v, tm, i), t1, t2, midx;
			long long idx, node;

			if (pair < 0 || v.n[pair].type != 'a' || v.n[pair].len < 2)
				continue;
			t1 = pc_tv_at(&v, pair, 0);
			t2 = pc_tv_at(&v, pair, 1);
			if (t1 < 0 || t2 < 0 || v.n[t1].type != 'i' ||
			    v.n[t2].type != 'i')
				continue;
			idx = v.n[t1].i;
			node = v.n[t2].i;
			midx = handle_by_node(sh, (int)node);
			if (midx < 0 || midx >= j->nh || idx < 0 || idx >= s->nrec ||
			    (s->rhop && s->rhop[idx]))
				continue;
			batch_add(j, &j->hs[midx], s->tree + s->roff[idx],
				s->rlen[idx], NULL, 0, NULL, 0, 0, 0, 0, 1);
			resent++;
		}
	}
	pthread_mutex_lock(&sh->mx);
	sh->batches++;
	sh->stored += (unsigned long long)tv_num(&v, 0, "stored");
	sh->older += (unsigned long long)tv_num(&v, 0, "older");
	sh->existing += (unsigned long long)tv_num(&v, 0, "existing");
	sh->expired += (unsigned long long)tv_num(&v, 0, "expired");
	sh->bad += (unsigned long long)tv_num(&v, 0, "bad");
	sh->refused += refused - (unsigned long long)resent;
	sh->rerouted += (unsigned long long)resent;
	pthread_mutex_unlock(&sh->mx);
	if (refused > (unsigned long long)resent || tv_num(&v, 0, "bad") > 0)
		j->lost = 1;
next:
	pc_tv_free(&v);
}

/* read @h's outstanding replies and tally them; the daemon never forwards a restore (no version
 * in the forward frame), so a misrouted record comes back named and is re-sent to that node */
static void drain(struct job *j, struct handle *h)
{
	struct shared *sh = j->sh;
	struct sent *sent;
	unsigned char **res;
	size_t *rn;
	int n = h->nsent, k;

	if (n == 0 || !h->p)
		return;
	sent = malloc((size_t)n * sizeof *sent);
	res = calloc((size_t)n, sizeof *res);
	rn = calloc((size_t)n, sizeof *rn);
	memcpy(sent, h->sent, (size_t)n * sizeof *sent);
	h->nsent = 0;
	if (perfd_flush(h->p) != 0) {
		fprintf(stderr, "perfload: flush: %s\n", perfd_error(h->p));
		j->failed = 1;
	}
	for (k = 0; k < n; k++) {
		res[k] = perfd_next_reply_tree(h->p, &rn[k]);
		if (!res[k]) {
			if (!j->failed || sh->o->verbose)
				fprintf(stderr, "perfload: %s\n", perfd_error(h->p));
			j->failed = 1;
		}
	}
	for (k = 0; k < n; k++) {
		drain_reply(j, &sent[k], res[k], rn[k]);
		free(res[k]);
		sent_free(&sent[k]);
	}
	free(res);
	free(rn);
	free(sent);
}

/* a chunk read to its end: marked done unless its run failed or records were lost - the next
 * run loads it again */
static void chunk_end(struct job *j, struct file *f)
{
	if (j->lost) {
		pthread_mutex_lock(&j->sh->mx);
		j->sh->lost++;
		pthread_mutex_unlock(&j->sh->mx);
		j->lost = 0;
		return;
	}
	if (!j->failed && !j->sh->o->dry)
		done_mark(j->sh, f);
}

static void drain_all(struct job *j)
{
	int i, again;

	/* a drain can re-route into another handle: go round until quiet */
	do {
		again = 0;
		for (i = 0; i < j->nh; i++) {
			batch_send(j, &j->hs[i]);
			if (j->hs[i].nsent)
				drain(j, &j->hs[i]);
		}
		for (i = 0; i < j->nh; i++)
			if (j->hs[i].nrec || j->hs[i].nsent)
				again = 1;
	} while (again && !j->failed);
}

/* ---- the two passes ---------------------------------------------------- */

static struct file *take(struct shared *sh)
{
	struct file *f = NULL;

	pthread_mutex_lock(&sh->mx);
	while (sh->next < sh->nfiles) {
		struct file *c = &sh->files[sh->next++];

		if (c->done || c->bad || !c->complete || !col_wanted(sh, c->col))
			continue;
		f = c;
		break;
	}
	pthread_mutex_unlock(&sh->mx);
	return f;
}

static void *verifier(void *arg)
{
	struct job *j = arg;
	struct shared *sh = j->sh;
	struct file *f;
	char *key = malloc(RECMAX + 1), *val = malloc(RECMAX);

	while ((f = take(sh)) != NULL) {
		struct reader r;
		uint32_t kl, vl;
		unsigned long long exp, ver;
		unsigned char type;
		int rc = -1;

		if (reader_open(&r, sh, f) == 0) {
			while ((rc = reader_next(&r, key, &kl, val, &vl, &exp, &ver, &type)) == 1)
				;
			reader_close(&r);
		}
		if (rc != 0 || r.count != f->records || r.trailer != f->records || r.crc != f->crc) {
			fprintf(stderr, "perfload: %s BAD: read %llu records, trailer %llu, manifest %llu; crc %08x vs manifest %08x\n",
				f->name, r.count, r.trailer, f->records, r.crc, f->crc);
			f->bad = 1;
			j->failed = 1;
		}
	}
	free(key);
	free(val);
	return NULL;
}

static void *loader(void *arg)
{
	struct job *j = arg;
	struct shared *sh = j->sh;
	struct opts *o = sh->o;
	struct file *f;
	char *key = malloc(RECMAX + 1), *val = malloc(RECMAX);
	char colbuf[64];
	int i;

	if (handles_init(j) != 0) {
		fprintf(stderr, "perfload: out of memory\n");
		j->failed = 1;
	}
	if (!j->failed && sh->nmem && o->route && !o->via_set) {
		j->disc = dial(sh, o->host, o->port, 1);
		if (!j->disc)
			j->failed = 1;
	}
	j->t0 = now_ms();
	while (!j->failed && (f = take(sh)) != NULL) {
		struct reader r;
		uint32_t kl, vl;
		unsigned long long exp, ver;
		unsigned char type = 0;
		int rc = 0;

		snprintf(colbuf, sizeof colbuf, "%s", map_col(sh, f->col));
		j->col = colbuf;
		if (reader_open(&r, sh, f) != 0) {
			fprintf(stderr, "perfload: cannot read %s\n", f->name);
			j->failed = 1;
			break;
		}
		while (!j->failed && (rc = reader_next(&r, key, &kl, val, &vl, &exp, &ver, &type)) == 1) {
			struct handle *h;

			j->records++;
			j->bytes += kl + vl;
			if (o->dry)
				continue;
			h = o->via_set ? &j->hs[sh->nmem ? j->idx % sh->nmem : 0] : pick(j, colbuf, key);
			if (o->via_set)
				set_add(j, h, key, kl, val, vl, exp);
			else
				batch_add(j, h, NULL, 0, key, kl, val, vl, exp, ver, type, 0);
			if (o->rate > 0) {
				unsigned long long per = (unsigned long long)o->rate / (unsigned long long)o->threads + 1, due, now;

				j->paced++;
				due = j->t0 + j->paced * 1000ULL / per;
				now = now_ms();
				if (now < due)
					usleep((useconds_t)((due - now) * 1000ULL));
			}
		}
		reader_close(&r);
		if (rc < 0) {
			fprintf(stderr, "perfload: %s: framing error after %llu records\n", f->name, r.count);
			j->failed = 1;
		}
		if (!o->dry)
			drain_all(j);
		chunk_end(j, f);
	}
	for (i = 0; j->hs && i < j->nh; i++) {
		int k;

		pc_tw_free(&j->hs[i].w);
		free(j->hs[i].roff);
		free(j->hs[i].rlen);
		free(j->hs[i].rhop);
		if (j->hs[i].p)
			perfd_free(j->hs[i].p);
		/* a failed run may leave batches sent and never drained */
		for (k = 0; k < j->hs[i].nsent; k++)
			sent_free(&j->hs[i].sent[k]);
		free(j->hs[i].sent);
	}
	free(j->hs);
	if (j->disc)
		perfd_free(j->disc);
	free(key);
	free(val);
	return NULL;
}

/* ---- the fleet ----------------------------------------------------------- */

/* the target's collections (a chunk mapped to one the target lacks is
 * refused before anything is loaded) and its members */
static int learn(struct shared *sh, char cols[][64], int *ncols)
{
	perfd_t *p = dial(sh, sh->o->host, sh->o->port, 1);
	char *res;
	struct pc_jtok *toks;
	int ntok, i, n;

	if (!p)
		return -1;
	n = perfd_member_count(p);
	for (i = 0; i < n && i < MAXMEM; i++) {
		struct member *m = &sh->mem[sh->nmem];

		if (perfd_member_info(p, i, m->addr, sizeof m->addr, &m->port, &m->node, NULL) == 0)
			sh->nmem++;
	}
	res = perfd_command(p, "stats", NULL);
	if (!res) {
		fprintf(stderr, "perfload: stats: %s\n", perfd_error(p));
		perfd_free(p);
		return -1;
	}
	toks = malloc((size_t)MAXTOK * sizeof *toks);
	ntok = pc_json_parse(res, strlen(res), toks, MAXTOK);
	*ncols = 0;
	if (ntok >= 0) {
		int tc = pc_json_get(res, toks, ntok, 0, "collections");

		for (i = tc + 1; tc >= 0 && i < ntok && *ncols < 64; i++) {
			int tn;

			if (toks[i].parent != tc)
				continue;
			tn = pc_json_get(res, toks, ntok, i, "name");
			if (tn < 0)
				continue;
			snprintf(cols[*ncols], 64, "%.*s", toks[tn].end - toks[tn].start, res + toks[tn].start);
			(*ncols)++;
		}
	}
	free(res);
	free(toks);
	perfd_free(p);
	return 0;
}

/* entries of @col on every member, summed over the collections loaded */
static long long entries_of(perfd_t *p, char cols[][64], int ncols)
{
	char *res = perfd_command(p, "stats", NULL);
	struct pc_jtok *toks;
	int ntok, i, c;
	long long sum = -1;

	if (!res)
		return -1;
	toks = malloc((size_t)MAXTOK * sizeof *toks);
	ntok = pc_json_parse(res, strlen(res), toks, MAXTOK);
	if (ntok >= 0) {
		int tc = pc_json_get(res, toks, ntok, 0, "collections");

		sum = 0;
		for (i = tc + 1; tc >= 0 && i < ntok; i++) {
			int tn;

			if (toks[i].parent != tc)
				continue;
			tn = pc_json_get(res, toks, ntok, i, "name");
			for (c = 0; tn >= 0 && c < ncols; c++)
				if (pc_json_streq(res, &toks[tn], cols[c]))
					sum += jnum(res, toks, ntok, i, "entries");
		}
	}
	free(toks);
	free(res);
	return sum;
}

/* after the load: poll every member until its entry counts have stood
 * still for a second (an eager fleet's push catching up), or give up */
static void settle(struct shared *sh, char cols[][64], int ncols)
{
	perfd_t *ps[MAXMEM];
	long long last[MAXMEM], cur[MAXMEM];
	unsigned long long t0 = now_ms(), quiet_since = 0;
	int i, n = sh->nmem, ok = 0;

	for (i = 0; i < n; i++) {
		ps[i] = dial(sh, sh->mem[i].addr, sh->mem[i].port, 0);
		last[i] = -2;
	}
	for (;;) {
		int same = 1;
		unsigned long long now;

		for (i = 0; i < n; i++) {
			cur[i] = ps[i] ? entries_of(ps[i], cols, ncols) : -1;
			if (cur[i] != last[i])
				same = 0;
			last[i] = cur[i];
		}
		now = now_ms();
		if (!same)
			quiet_since = now;
		else if (now - quiet_since >= 1000) {
			ok = 1;
			break;
		}
		if (now - t0 > SETTLE_MS)
			break;
		usleep(200000);
	}
	printf("perfload: %s after %.1f s; entries", ok ? "peers settled" : "peers did NOT settle",
		(double)(now_ms() - t0 - (ok ? 1000 : 0)) / 1000.0);
	for (i = 0; i < n; i++)
		printf(" %s:%d=%lld", sh->mem[i].addr, sh->mem[i].port, cur[i]);
	printf("\n");
	for (i = 0; i < n; i++)
		if (ps[i])
			perfd_free(ps[i]);
}

/* one pass: @fn on @n (at most 64) threads, one per job; a thread that cannot be started fails
 * its job, the others are joined */
static void run_pass(pthread_t *th, struct job *jobs, int n, void *(*fn)(void *))
{
	char started[64];
	int i, rc;

	for (i = 0; i < n && i < 64; i++) {
		rc = pthread_create(&th[i], NULL, fn, &jobs[i]);
		started[i] = rc == 0;
		if (rc != 0) {
			fprintf(stderr, "perfload: cannot start thread %d: %s\n", i, strerror(rc));
			jobs[i].failed = 1;
		}
	}
	for (i = 0; i < n && i < 64; i++)
		if (started[i])
			pthread_join(th[i], NULL);
}

/* a secret given as an argument: used from a copy, the argument overwritten - /proc/PID/cmdline
 * is readable by every local user for as long as the run lasts.  The copies stay reachable. */
static const char *arg_secret(char *arg)
{
	static char *kept[8];
	static int nkept;
	char *c = strdup(arg);

	if (!c) {
		fprintf(stderr, "perfload: out of memory\n");
		exit(1);
	}
	memset(arg, 'x', strlen(arg));
	if (nkept < 8) {
		kept[nkept] = c;
		return kept[nkept++];
	}
	return c;
}

static void usage(FILE *f)
{
	fprintf(f, "perfload " VERSION " - load a perfdump file set into a perfcached node or fleet\n"
		"usage: perfload DIR --to HOST:PORT [options]\n"
		"  -a SECRET            client secret (default: $PERFCLI_AUTH; none = plaintext)\n"
		"  --enable SECRET      [secrets] enable (default: $PERFCLI_ENABLE) - restore needs a\n"
		"                       privileged connection\n"
		"  --threads N          loader connections (default 4)\n"
		"  --batch K            records per restore call (default 256, max 4096)\n"
		"  --depth D            restore calls in flight per connection (default 8, max 64)\n"
		"  --policy P           newer (default) | skip | overwrite\n"
		"  --collections a,b    load only these collections\n"
		"  --collection-map a=b load collection a's chunks into collection b\n"
		"  --rate R             records per second, all threads together\n"
		"  --dry-run            read, verify and count; load nothing\n"
		"  --no-verify          skip the checksum pass\n"
		"  --restart            ignore DIR/perfload.done: load every chunk again\n"
		"  --no-settle          do not wait for the members' entry counts to stand still\n"
		"  --no-route           send everything to --to; the daemon names what belongs elsewhere\n"
		"  --via-set            the comparator: plain pipelined set (TTL re-based, fresh versions)\n"
		"  -v                   verbose\n"
		"  -V                   version\n");
}

int main(int argc, char **argv)
{
	struct opts o;
	struct shared sh;
	struct job *jobs;
	pthread_t *th;
	char hostbuf[256], tcols[64][64], loaded[64][64];
	int ntcols = 0, nloaded = 0, i, failed = 0;
	unsigned long long t0, t1, records = 0, bytes = 0;

	memset(&o, 0, sizeof o);
	o.threads = 4;
	o.batch = 256;
	o.depth = 8;
	o.policy = "newer";
	o.verify = 1;
	o.settle = 1;
	o.route = 1;
	/* a connection the daemon reset is an error to report and count, not the end of the
	 * run: libperfd writes with plain write(), and SIGPIPE would kill it silently */
	signal(SIGPIPE, SIG_IGN);
	o.secret = getenv("PERFCLI_AUTH");
	/* the privilege secret from the environment, as perfcli takes it: an argument is
	 * readable in /proc for the whole load */
	o.enable = getenv("PERFCLI_ENABLE");
	for (i = 1; i < argc; i++) {
		const char *a = argv[i], *v = i + 1 < argc ? argv[i + 1] : NULL;

		if (!a)
			break;
		if (!strcmp(a, "--to") && v) { o.host = v; i++; }
		else if (!strcmp(a, "-a") && v) { o.secret = arg_secret(argv[++i]); }
		else if (!strcmp(a, "--enable") && v) { o.enable = arg_secret(argv[++i]); }
		else if (!strcmp(a, "--threads") && v) { o.threads = atoi(v); i++; }
		else if (!strcmp(a, "--batch") && v) { o.batch = atoi(v); i++; }
		else if (!strcmp(a, "--depth") && v) { o.depth = atoi(v); i++; }
		else if (!strcmp(a, "--policy") && v) { o.policy = v; i++; }
		else if (!strcmp(a, "--collections") && v) { o.cols = v; i++; }
		else if (!strcmp(a, "--collection-map") && v) { o.map = v; i++; }
		else if (!strcmp(a, "--rate") && v) { o.rate = atoi(v); i++; }
		else if (!strcmp(a, "--dry-run")) o.dry = 1;
		else if (!strcmp(a, "--no-verify")) o.verify = 0;
		else if (!strcmp(a, "--restart")) o.restart = 1;
		else if (!strcmp(a, "--no-settle")) o.settle = 0;
		else if (!strcmp(a, "--no-route")) o.route = 0;
		else if (!strcmp(a, "--via-set")) o.via_set = 1;
		else if (!strcmp(a, "-v")) o.verbose = 1;
		else if (!strcmp(a, "-h") || !strcmp(a, "--help")) { usage(stdout); return 0; }
		else if (!strcmp(a, "-V")) { printf("perfload " VERSION " (libperfd %s)\n", PERFD_VERSION); return 0; }
		else if (a[0] != '-' && !o.dir) o.dir = a;
		else { usage(stderr); return 2; }
	}
	if (!o.dir || !o.host || o.threads < 1 || o.threads > 64 || o.batch < 1 || o.batch > BATCH_MAX ||
	    o.depth < 1 || o.depth > DEPTH_MAX ||
	    (strcmp(o.policy, "newer") && strcmp(o.policy, "skip") && strcmp(o.policy, "overwrite"))) {
		usage(stderr);
		return 2;
	}
	if (pc_hostport_split(o.host, hostbuf, sizeof hostbuf, &o.port) != 0) {
		/* HOST:PORT or [V6]:PORT, the port a whole number */
		fprintf(stderr, "perfload: --to needs HOST:PORT (or [IPV6]:PORT)\n");
		return 2;
	}
	o.host = hostbuf;
	crc_init();
	memset(&sh, 0, sizeof sh);
	sh.o = &o;
	pthread_mutex_init(&sh.mx, NULL);
	if (o.map) {
		const char *s = o.map;

		while (*s && sh.nmap < MAXMAP) {
			const char *e = strchr(s, ','), *eq = strchr(s, '=');
			size_t l = e ? (size_t)(e - s) : strlen(s);

			if (!eq || eq > s + l) {
				fprintf(stderr, "perfload: --collection-map wants a=b[,c=d]\n");
				return 2;
			}
			snprintf(sh.map_from[sh.nmap], 64, "%.*s", (int)(eq - s), s);
			snprintf(sh.map_to[sh.nmap], 64, "%.*s", (int)(s + l - eq - 1), eq + 1);
			sh.nmap++;
			s = e ? e + 1 : s + l;
		}
	}
	if (manifest_read(&sh) != 0)
		return 1;
	if (o.cols && cols_missing(&sh, o.cols) != 0)
		return 1;
	done_read(&sh);
	if (learn(&sh, tcols, &ntcols) != 0)
		return 1;
	/* the collections this run loads, checked against the target */
	for (i = 0; i < sh.nfiles; i++) {
		const char *tc = map_col(&sh, sh.files[i].col);
		int k, have = 0;

		if (!col_wanted(&sh, sh.files[i].col) || sh.files[i].done)
			continue;
		for (k = 0; k < nloaded; k++)
			if (!strcmp(loaded[k], tc))
				have = 1;
		if (!have && nloaded < 64)
			snprintf(loaded[nloaded++], 64, "%s", tc);
		for (k = 0, have = 0; k < ntcols; k++)
			if (!strcmp(tcols[k], tc))
				have = 1;
		if (!have) {
			fprintf(stderr, "perfload: the target has no collection '%s' (chunk %s)\n", tc, sh.files[i].name);
			return 1;
		}
	}
	jobs = calloc((size_t)o.threads, sizeof *jobs);
	th = calloc((size_t)o.threads, sizeof *th);
	for (i = 0; i < o.threads; i++) {
		jobs[i].sh = &sh;
		jobs[i].idx = i;
	}
	if (o.verify) {
		sh.next = 0;
		run_pass(th, jobs, o.threads, verifier);
		for (i = 0; i < o.threads; i++) {
			failed |= jobs[i].failed;
			jobs[i].failed = 0;
		}
		if (failed) {
			fprintf(stderr, "perfload: a chunk failed verification; nothing loaded\n");
			return 1;
		}
	}
	sh.next = 0;
	t0 = now_ms();
	run_pass(th, jobs, o.threads, loader);
	for (i = 0; i < o.threads; i++) {
		failed |= jobs[i].failed;
		records += jobs[i].records;
		bytes += jobs[i].bytes;
	}
	t1 = now_ms();
	if (sh.donef)
		fclose(sh.donef);
	if (o.dry) {
		int c;

		printf("perfload: dry run: %llu records, %.1f MB in %d chunk(s) would load into %s:%d as",
			records, (double)bytes / 1048576.0, sh.nfiles - sh.skipped, o.host, o.port);
		for (c = 0; c < nloaded; c++)
			printf(" %s", loaded[c]);
		printf("%s; %d member(s), policy %s%s\n", nloaded ? "" : " (nothing)", sh.nmem, o.policy,
			sh.skipped ? " - some chunks already loaded (resume)" : "");
	} else {
		printf("perfload: %llu records, %.1f MB, %d chunk(s), %d collection(s), %.2f s, %.0f records/s; "
			"stored %llu, older %llu, existing %llu, expired %llu, refused %llu, bad %llu, rerouted %llu%s%s%s\n",
			records, (double)bytes / 1048576.0, sh.nfiles - sh.skipped, nloaded,
			(double)(t1 - t0) / 1000.0,
			t1 > t0 ? (double)records * 1000.0 / (double)(t1 - t0) : 0.0,
			sh.stored, sh.older, sh.existing, sh.expired, sh.refused, sh.bad, sh.rerouted,
			sh.skipped ? " (resumed: some chunks were already loaded)" : "",
			failed ? " - INCOMPLETE, a connection failed" : "",
			sh.lost ? " - INCOMPLETE, records refused or unreadable: those chunks are not marked done" : "");
		if (o.settle && sh.nmem > 1 && !failed)
			settle(&sh, loaded, nloaded);
	}
	if (sh.skipped)
		printf("perfload: %d chunk(s) skipped as already loaded (perfload.done; --restart reloads them)\n", sh.skipped);
	free(jobs);
	free(th);
	free(sh.files);
	pthread_mutex_destroy(&sh.mx);
	return failed || sh.lost ? 1 : 0;
}

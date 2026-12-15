/* SPDX-License-Identifier: MIT
 * Copyright (c) 2026 Yury Kirsanov - see LICENSE */
/* perfcached.c - the PHP client over libperfd: one class, Perfcached, on the native door.
 * Values are bytes both ways; keys, collections and fields are C strings (a NUL: ValueError). */
#ifdef HAVE_CONFIG_H
#include "config.h"
#endif
#include "php.h"
#include "ext/standard/info.h"
#include "ext/hash/php_hash.h"
#include "ext/hash/php_hash_sha.h"
#include "ext/json/php_json.h"
#include "ext/spl/spl_exceptions.h"
#include "zend_exceptions.h"
#include "zend_smart_str.h"
#include "php_perfcached.h"
#include <perfd.h>
#include <errno.h>
#include <poll.h>
#include <stdio.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define PC_MAX_SECRETS 8
#define PC_MAX_SEEDS   16
#define PC_SEED_FIRST_MS 500
#define PC_CONNECT_DEFAULT_MS 5000     /* libperfd's connect_timeout_ms when 0 */
/* pooled handles a process keeps: an option that varies per request (a name with a request
 * id in it) must not leave one live connection per value behind */
#define PC_POOL_MAX    32
#define PC_POOL_KEY    32              /* a SHA-256 */
/* a whole record fits: PCACHE_CELL_MAX, so a read takes one round trip */
#define PC_READ_BUF    262144

/* the handle and what it takes to dial again.  A pooled one outlives its
 * request: one per worker and (seeds, port, options), kept in pc_pool */
typedef struct {
	perfd_t *p;
	pid_t pid;
	perfd_opts o;
	char *unix_path, *name;
	char *seeds[PC_MAX_SEEDS + 1];
	char *secrets[PC_MAX_SECRETS + 1];
	int nseeds, port, pooled;
	int failed;                    /* its transport failed: redial before the next call */
	int users;                     /* pooled: the objects holding it now */
	zend_long last;                /* pooled: when an object last took it up (pc_seq) */
	unsigned char key[PC_POOL_KEY];
} pc_conn;

typedef struct {
	pc_conn *c;
	zend_object std;
} pc_obj;

static struct {
	zend_long dials, reused, redials, forks, dirty, prepared, last_dial_ms, seeds_failed;
} pc_st;

static HashTable pc_pool;
static zend_long pc_seq;
static pc_conn *pc_cur;                /* the call in progress: blocking, one thread */

static zend_class_entry *pc_ce, *pc_ex, *pc_ex_transport, *pc_ex_auth,
	*pc_ex_refused, *pc_ex_server, *pc_ex_arg, *pc_ex_unavailable;
static zend_object_handlers pc_handlers;
static char pc_buf[PC_READ_BUF];

static inline pc_obj *pc_from(zend_object *o)
{
	return (pc_obj *)((char *)o - XtOffsetOf(pc_obj, std));
}

static zend_object *pc_create(zend_class_entry *ce)
{
	pc_obj *o = zend_object_alloc(sizeof(pc_obj), ce);

	zend_object_std_init(&o->std, ce);
	object_properties_init(&o->std, ce);
	o->std.handlers = &pc_handlers;
	return &o->std;
}

static void pc_conn_free(pc_conn *c)
{
	int i;

	if (pc_cur == c)
		pc_cur = NULL;
	if (c->p)
		perfd_free(c->p);      /* closes this process's fds, writes nothing */
	for (i = 0; c->secrets[i]; i++) {
		ZEND_SECURE_ZERO(c->secrets[i], strlen(c->secrets[i]));
		pefree(c->secrets[i], 1);
	}
	for (i = 0; c->seeds[i]; i++)
		pefree(c->seeds[i], 1);
	if (c->unix_path)
		pefree(c->unix_path, 1);
	if (c->name)
		pefree(c->name, 1);
	pefree(c, 1);
}

static void pc_obj_detach(pc_obj *o)
{
	if (o->c && o->c->pooled)
		o->c->users--;
	else if (o->c)
		pc_conn_free(o->c);
	o->c = NULL;
}

static void pc_free(zend_object *z)
{
	pc_obj_detach(pc_from(z));
	zend_object_std_dtor(z);
}

static void pc_pool_dtor(zval *z)
{
	pc_conn_free((pc_conn *)Z_PTR_P(z));
}

static zend_long pc_now_ms(void)
{
	struct timespec t;

	clock_gettime(CLOCK_MONOTONIC, &t);
	return (zend_long)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

/* the class says what to do about it, the code is perfd_error_kind's */
static void pc_throw_kind(int kind, const char *msg)
{
	zend_class_entry *ce;

	switch (kind) {
	case PERFD_E_TRANSPORT: ce = pc_ex_transport; break;
	case PERFD_E_AUTH:      ce = pc_ex_auth; break;
	case PERFD_E_REFUSED:   ce = pc_ex_refused; break;
	case PERFD_E_SERVER:    ce = pc_ex_server; break;
	case PERFD_E_ARG:       ce = pc_ex_arg; break;
#ifdef PERFD_HAS_E_UNAVAILABLE
	/* the key's only holder(s) did not answer: a refusal, but asking again at once is refused
	 * again - nobody else holds it (S536) */
	case PERFD_E_UNAVAILABLE: ce = pc_ex_unavailable; break;
#endif
	default:                ce = pc_ex; break;
	}
	zend_throw_exception(ce, msg && *msg ? msg : "perfcached: unknown error", kind);
}

static void pc_throw(const perfd_t *p)
{
	int kind = perfd_error_kind(p);

	/* the handle the failed call used, and only it: a mark of its own, so another
	 * handle's failure, or a constructor's dial, cannot take it off */
	if (kind == PERFD_E_TRANSPORT && p && pc_cur && pc_cur->p == p)
		pc_cur->failed = 1;
	pc_throw_kind(kind, perfd_error(p));
}

/* the first seed by pid, so a pool's workers start apart; the next when one does not answer.
 * A wrong secret or option is wrong on all: it stops the walk.  @until (ms, 0 none) is shared. */
static int pc_walk_seeds(pc_conn *c, zend_long until)
{
	int i, first = (int)(c->pid % c->nseeds), kind, ct = c->o.connect_timeout_ms, r = 0;

	for (i = 0; i < c->nseeds; i++) {
		if (until) {
			zend_long left = until - pc_now_ms();

			if (left <= 0)
				break;
			c->o.connect_timeout_ms = (int)left;
		}
		c->p = perfd_connect(c->seeds[(first + i) % c->nseeds], c->port, &c->o);
		if (c->p) {
			r = 1;
			break;
		}
		pc_st.seeds_failed++;
		kind = perfd_error_kind(NULL);
		if (kind == PERFD_E_AUTH || kind == PERFD_E_ARG) {
			r = 1;
			break;
		}
	}
	c->o.connect_timeout_ms = ct;
	return r;
}

/* a seed that takes the connection and says nothing costs a short wait while another
 * may answer; only when none did is the whole timeout worth waiting - once */
static void pc_dial_seeds(pc_conn *c)
{
	int ct = c->o.connect_timeout_ms;

	if (c->nseeds > 1 && (ct <= 0 || ct > PC_SEED_FIRST_MS)) {
		c->o.connect_timeout_ms = PC_SEED_FIRST_MS;
		if (pc_walk_seeds(c, 0)) {
			c->o.connect_timeout_ms = ct;
			return;
		}
		c->o.connect_timeout_ms = ct;
		(void)pc_walk_seeds(c, pc_now_ms() + (ct > 0 ? ct : PC_CONNECT_DEFAULT_MS));
		return;
	}
	(void)pc_walk_seeds(c, 0);
}

static int pc_dial(pc_conn *c)
{
	zend_long t0 = pc_now_ms();

	c->o.secrets = c->secrets[0] ? (const char *const *)c->secrets : NULL;
	c->o.name = c->name;
	c->pid = getpid();
	c->failed = 0;                 /* a fresh connection carries no earlier failure */
	if (c->unix_path)
		c->p = perfd_connect_unix(c->unix_path, &c->o);
	else
		pc_dial_seeds(c);
	pc_st.dials++;
	pc_st.last_dial_ms = pc_now_ms() - t0;
	return c->p ? 0 : -1;
}

/* a forked child must not share the parent's Noise state: its nonces would
 * repeat, so it dials its own, and closing the inherited fds leaves the parent's */
static int pc_after_fork(pc_conn *c)
{
	if (c->pid == getpid())
		return 0;
	pc_st.forks++;
	if (c->p)
		perfd_free(c->p);
	c->p = NULL;
	return pc_dial(c);
}

/* a pooled handle at the start of a request: anything left unread is not this
 * request's, and the first look may be what finds a dead socket, so look twice */
static int pc_checkout(pc_conn *c)
{
	if (c->pid != getpid())
		return pc_after_fork(c);
	if (c->p && perfd_pending(c->p) > 0) {
		pc_st.dirty++;
		perfd_free(c->p);
		c->p = NULL;
	}
	if (!c->p)
		return pc_dial(c);
	pc_st.reused++;
	if (perfd_maintain(c->p) == 0 && perfd_maintain(c->p) == 0)
		return 0;
	pc_st.redials++;
	if (perfd_redial(c->p) == 0)
		return 0;
	perfd_free(c->p);
	c->p = NULL;
	return pc_dial(c);
}

static perfd_t *pc_handle(zval *self)
{
	pc_obj *o = pc_from(Z_OBJ_P(self));
	pc_conn *c = o->c;

	if (!c) {
		zend_throw_exception(pc_ex, "perfcached: not connected", PERFD_E_STATE);
		return NULL;
	}
	pc_cur = c;
	if (c->pid != getpid() && pc_after_fork(c) != 0) {
		pc_throw(NULL);
		return NULL;
	}
	if (c->failed && c->p) {
		c->failed = 0;
		pc_st.redials++;
		/* a bare handle learned no members to re-dial through */
		if (perfd_redial(c->p) != 0) {
			perfd_free(c->p);
			c->p = NULL;
		}
	}
	if (!c->p && pc_dial(c) != 0) {
		pc_throw(NULL);
		return NULL;
	}
	return c->p;
}

/* opts' secrets: a string, or a list tried in order.  A value or an element may be a PHP
 * reference (a foreach by reference leaves one behind): what it refers to is what counts */
static int pc_secrets(zval *z, pc_conn *c)
{
	zval *v;
	int n = 0;

	ZVAL_DEREF(z);
	if (Z_TYPE_P(z) == IS_STRING) {
		if (strlen(Z_STRVAL_P(z)) != Z_STRLEN_P(z)) {      /* not cut at a NUL */
			zend_value_error("a secret must hold no NUL");
			return -1;
		}
		c->secrets[n++] = pestrdup(Z_STRVAL_P(z), 1);
	} else if (Z_TYPE_P(z) == IS_ARRAY) {
		ZEND_HASH_FOREACH_VAL(Z_ARRVAL_P(z), v) {
			ZVAL_DEREF(v);
			if (Z_TYPE_P(v) != IS_STRING || n >= PC_MAX_SECRETS ||
			    strlen(Z_STRVAL_P(v)) != Z_STRLEN_P(v)) {
				zend_value_error("secrets must be at most %d strings, with no NUL",
					PC_MAX_SECRETS);
				return -1;
			}
			c->secrets[n++] = pestrdup(Z_STRVAL_P(v), 1);
		} ZEND_HASH_FOREACH_END();
	} else {
		zend_value_error("secrets must be a string or a list of strings");
		return -1;
	}
	return 0;
}

static int pc_seed_add(pc_conn *c, zend_string *s)
{
	if (strlen(ZSTR_VAL(s)) != ZSTR_LEN(s) || c->nseeds >= PC_MAX_SEEDS) {
		zend_value_error("host must be at most %d names, with no NUL", PC_MAX_SEEDS);
		return -1;
	}
	c->seeds[c->nseeds++] = pestrdup(ZSTR_VAL(s), 1);
	return 0;
}

/* the constructor's host: a name, or a list of them on one port */
static int pc_seeds(HashTable *list, zend_string *one, pc_conn *c)
{
	zval *v;

	if (one)
		return pc_seed_add(c, one);
	ZEND_HASH_FOREACH_VAL(list, v) {
		ZVAL_DEREF(v);             /* an element may be a reference */
		if (Z_TYPE_P(v) != IS_STRING) {
			zend_value_error("host must be a string or a list of strings");
			return -1;
		}
		if (pc_seed_add(c, Z_STR_P(v)) != 0)
			return -1;
	} ZEND_HASH_FOREACH_END();
	if (!c->nseeds) {
		zend_value_error("host must name a node");
		return -1;
	}
	return 0;
}

static int pc_opts(HashTable *h, pc_conn *c, int *persistent)
{
	perfd_opts *o = &c->o;
	zend_string *k;
	zval *v;

	o->encrypt = 1;                /* stays encrypted past the handshake */
	if (!h)
		return 0;
	ZEND_HASH_FOREACH_STR_KEY_VAL(h, k, v) {
		if (!k) {
			zend_value_error("options must be named");
			return -1;
		}
		ZVAL_DEREF(v);             /* an option's value may be a reference */
		if (zend_string_equals_literal(k, "secrets")) {
			if (pc_secrets(v, c) != 0)
				return -1;
		} else if (zend_string_equals_literal(k, "unix")) {
			if (Z_TYPE_P(v) != IS_STRING) {
				zend_value_error("unix must be a string");
				return -1;
			}
			c->unix_path = pestrdup(Z_STRVAL_P(v), 1);
		} else if (zend_string_equals_literal(k, "name")) {
			if (Z_TYPE_P(v) != IS_STRING) {
				zend_value_error("name must be a string");
				return -1;
			}
			c->name = pestrdup(Z_STRVAL_P(v), 1);
		} else if (zend_string_equals_literal(k, "persistent")) {
			*persistent = zend_is_true(v);
		} else if (zend_string_equals_literal(k, "encrypt")) {
			o->encrypt = zend_is_true(v) ? 1 : 0;
		} else if (zend_string_equals_literal(k, "route_keys")) {
			o->route_keys = zend_is_true(v);
		} else if (zend_string_equals_literal(k, "route_hints")) {
			o->route_hints = zend_is_true(v);
		} else if (zend_string_equals_literal(k, "connect_timeout_ms")) {
			o->connect_timeout_ms = (int)zval_get_long(v);
		} else if (zend_string_equals_literal(k, "io_timeout_ms")) {
			o->io_timeout_ms = (int)zval_get_long(v);
		} else if (zend_string_equals_literal(k, "policy")) {
			o->policy = (int)zval_get_long(v);
		} else if (zend_string_equals_literal(k, "spares")) {
			o->spares = (int)zval_get_long(v);
		} else if (zend_string_equals_literal(k, "refresh_ms")) {
			o->refresh_ms = (int)zval_get_long(v);
		} else if (zend_string_equals_literal(k, "keepalive_s")) {
			o->keepalive_s = (int)zval_get_long(v);
		} else if (zend_string_equals_literal(k, "idle_ping_ms")) {
			o->idle_ping_ms = (int)zval_get_long(v);
		} else if (zend_string_equals_literal(k, "worker_balance")) {
			o->worker_balance = (int)zval_get_long(v);
		} else {
			zend_value_error("unknown option \"%s\"", ZSTR_VAL(k));
			return -1;
		}
	} ZEND_HASH_FOREACH_END();
	return 0;
}

/* one text field of the pool key: its length first, so no byte in it can move the boundary
 * to the next field; an absent field is not an empty one */
static void pc_key_field(PHP_SHA256_CTX *h, const char *s)
{
	uint32_t n = s ? (uint32_t)strlen(s) : UINT32_MAX;

	PHP_SHA256Update(h, (const unsigned char *)&n, sizeof n);
	if (s)
		PHP_SHA256Update(h, (const unsigned char *)s, n);
}

/* the pool's key: a SHA-256 over every field that decides what a dial gives.  The table
 * outlives every request, and a hash keeps the secrets out of it */
static void pc_pool_key(pc_conn *c)
{
	PHP_SHA256_CTX h;
	const perfd_opts *o = &c->o;
	int i, nsec = 0;
	int v[16];

	while (c->secrets[nsec])
		nsec++;
	v[0] = c->nseeds;
	v[1] = nsec;
	v[2] = c->port;
	v[3] = o->connect_timeout_ms;
	v[4] = o->io_timeout_ms;
	v[5] = o->policy;
	v[6] = o->spares;
	v[7] = o->refresh_ms;
	v[8] = o->route_keys;
	v[9] = o->keepalive_s;
	v[10] = o->idle_ping_ms;
	v[11] = o->route_hints;
	v[12] = o->worker_balance;
	v[13] = o->encrypt;
	v[14] = c->unix_path != NULL;
	v[15] = c->name != NULL;
	PHP_SHA256Init(&h);
	PHP_SHA256Update(&h, (const unsigned char *)v, sizeof v);
	for (i = 0; i < c->nseeds; i++)
		pc_key_field(&h, c->seeds[i]);
	pc_key_field(&h, c->unix_path);
	pc_key_field(&h, c->name);
	for (i = 0; i < nsec; i++)
		pc_key_field(&h, c->secrets[i]);
	PHP_SHA256Final(c->key, &h);
	ZEND_SECURE_ZERO(&h, sizeof h);
}

/* room for one more pooled handle: when the pool is full, the one no object holds that was
 * taken up longest ago is closed; 0 when every one is held, and the new handle is not pooled */
static int pc_pool_room(void)
{
	pc_conn *c, *old = NULL;
	unsigned char key[PC_POOL_KEY];

	if (zend_hash_num_elements(&pc_pool) < PC_POOL_MAX)
		return 1;
	ZEND_HASH_FOREACH_PTR(&pc_pool, c) {
		if (!c->users && (!old || c->last < old->last))
			old = c;
	} ZEND_HASH_FOREACH_END();
	if (!old)
		return 0;
	memcpy(key, old->key, sizeof key);
	zend_hash_str_del(&pc_pool, (const char *)key, sizeof key);     /* its dtor closes it */
	return 1;
}

#define PC_KEY_ARGS() \
	char *col, *key; \
	size_t col_len, key_len
#define PC_PARSE_COL_KEY() \
	Z_PARAM_PATH(col, col_len) \
	Z_PARAM_PATH(key, key_len)
#define PC_SELF(p) \
	perfd_t *p = pc_handle(ZEND_THIS); \
	if (!p) \
		RETURN_THROWS()

/* the daemon holds a ttl of 0 .. 2^31-1 s, and reads a negative one as "no expiry"; add() alone
 * takes a negative ttl, as "keep the key's expiry" */
#define PC_TTL_LIMIT 0x7FFFFFFFLL
static int pc_ttl_ok(zend_long ttl, int keep_ok)
{
	if ((ttl < 0 && !keep_ok) || (long long)ttl > PC_TTL_LIMIT) {
		zend_value_error("ttl must be 0 (no expiry) to %lld seconds%s", PC_TTL_LIMIT,
			keep_ok ? ", or negative to keep the key's expiry" : "");
		return 0;
	}
	return 1;
}
#define PC_TTL_CHECK(ttl, keep_ok) \
	if (!pc_ttl_ok(ttl, keep_ok)) \
		RETURN_THROWS()

PHP_METHOD(Perfcached, __construct)
{
	zend_string *host = NULL;
	HashTable *hosts = NULL;
	zend_long port = 6479;
	HashTable *opts = NULL;
	int persistent = 1;
	pc_conn *c, *have;
	pc_obj *self = pc_from(Z_OBJ_P(ZEND_THIS));

	ZEND_PARSE_PARAMETERS_START(1, 3)
		Z_PARAM_ARRAY_HT_OR_STR(hosts, host)
		Z_PARAM_OPTIONAL
		Z_PARAM_LONG(port)
		Z_PARAM_ARRAY_HT(opts)
	ZEND_PARSE_PARAMETERS_END();
	pc_cur = NULL;                 /* a failed dial here is no handle's */
	c = pecalloc(1, sizeof(*c), 1);
	perfd_opts_init(&c->o);
	c->port = (int)port;
	if (pc_seeds(hosts, host, c) != 0 || pc_opts(opts, c, &persistent) != 0) {
		pc_conn_free(c);
		RETURN_THROWS();
	}
	pc_obj_detach(self);
	if (!persistent) {
		if (pc_dial(c) != 0) {
			pc_throw(NULL);
			pc_conn_free(c);
			RETURN_THROWS();
		}
		self->c = c;
		return;
	}
	pc_pool_key(c);
	have = zend_hash_str_find_ptr(&pc_pool, (const char *)c->key, sizeof c->key);
	if (have) {
		pc_conn_free(c);
		if (pc_checkout(have) != 0) {
			pc_throw(NULL);
			RETURN_THROWS();
		}
		have->users++;
		have->last = ++pc_seq;
		self->c = have;
		return;
	}
	if (pc_dial(c) != 0) {
		pc_throw(NULL);
		pc_conn_free(c);
		RETURN_THROWS();
	}
	if (pc_pool_room()) {
		c->pooled = 1;
		c->users = 1;
		c->last = ++pc_seq;
		/* _str_: the table takes a persistent copy of the key */
		zend_hash_str_add_new_ptr(&pc_pool, (const char *)c->key, sizeof c->key, c);
	}
	self->c = c;
}

/* this object lets go; a pooled handle stays for the worker's next request */
PHP_METHOD(Perfcached, close)
{
	ZEND_PARSE_PARAMETERS_NONE();
	pc_obj_detach(pc_from(Z_OBJ_P(ZEND_THIS)));
}

/* what this process's pool has done: for a test, or a status page */
PHP_METHOD(Perfcached, pool)
{
	ZEND_PARSE_PARAMETERS_NONE();
	array_init(return_value);
	add_assoc_long(return_value, "pid", (zend_long)getpid());
	add_assoc_long(return_value, "handles", zend_hash_num_elements(&pc_pool));
	add_assoc_long(return_value, "max", PC_POOL_MAX);
	add_assoc_long(return_value, "dials", pc_st.dials);
	add_assoc_long(return_value, "reused", pc_st.reused);
	add_assoc_long(return_value, "redials", pc_st.redials);
	add_assoc_long(return_value, "forks", pc_st.forks);
	add_assoc_long(return_value, "dirty", pc_st.dirty);
	add_assoc_long(return_value, "prepared", pc_st.prepared);
	add_assoc_long(return_value, "last_dial_ms", pc_st.last_dial_ms);
	add_assoc_long(return_value, "seeds_failed", pc_st.seeds_failed);
}

PHP_METHOD(Perfcached, ping)
{
	ZEND_PARSE_PARAMETERS_NONE();
	PC_SELF(p);
	if (perfd_ping(p) != 0)
		pc_throw(p);
}

PHP_METHOD(Perfcached, set)
{
	PC_KEY_ARGS();
	zend_string *val;
	zend_long ttl = 0;

	ZEND_PARSE_PARAMETERS_START(3, 4)
		PC_PARSE_COL_KEY()
		Z_PARAM_STR(val)
		Z_PARAM_OPTIONAL
		Z_PARAM_LONG(ttl)
	ZEND_PARSE_PARAMETERS_END();
	PC_TTL_CHECK(ttl, 0);
	PC_SELF(p);
	if (perfd_set(p, col, key, ZSTR_VAL(val), ZSTR_LEN(val), ttl) != 0)
		pc_throw(p);
}

/* -2 from a _buf read: only past a record, which the daemon would not hold */
PHP_METHOD(Perfcached, get)
{
	PC_KEY_ARGS();
	size_t n = 0;
	int rc;

	ZEND_PARSE_PARAMETERS_START(2, 2)
		PC_PARSE_COL_KEY()
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_get_buf(p, col, key, pc_buf, sizeof pc_buf, &n, NULL);
	if (rc == 1)
		RETURN_STRINGL(pc_buf, n);
	if (rc == 0)
		RETURN_NULL();
	if (rc == -2) {
		void *big = NULL;
		long long ttl;

		rc = perfd_get(p, col, key, &big, &n, &ttl);
		if (rc == 1) {
			RETVAL_STRINGL(big, n);
			perfd_free_value(big);
			return;
		}
		if (rc == 0)
			RETURN_NULL();
	}
	pc_throw(p);
}

PHP_METHOD(Perfcached, del)
{
	PC_KEY_ARGS();
	int rc;

	ZEND_PARSE_PARAMETERS_START(2, 2)
		PC_PARSE_COL_KEY()
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_del(p, col, key);
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 1);
}

PHP_METHOD(Perfcached, exists)
{
	PC_KEY_ARGS();
	int rc;

	ZEND_PARSE_PARAMETERS_START(2, 2)
		PC_PARSE_COL_KEY()
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_exists(p, col, key);
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 1);
}

/* seconds left, -1 no expiry, -2 no such key: perfd_ttl's -1 is also its error */
PHP_METHOD(Perfcached, ttl)
{
	PC_KEY_ARGS();
	long long t;

	ZEND_PARSE_PARAMETERS_START(2, 2)
		PC_PARSE_COL_KEY()
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	t = perfd_ttl(p, col, key);
	if (t == -1 && perfd_error_kind(p) != PERFD_E_NONE) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_LONG((zend_long)t);
}

PHP_METHOD(Perfcached, expire)
{
	PC_KEY_ARGS();
	zend_long ttl;
	int rc;

	ZEND_PARSE_PARAMETERS_START(3, 3)
		PC_PARSE_COL_KEY()
		Z_PARAM_LONG(ttl)
	ZEND_PARSE_PARAMETERS_END();
	PC_TTL_CHECK(ttl, 0);
	PC_SELF(p);
	rc = perfd_expire(p, col, key, ttl);
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 0);
}

PHP_METHOD(Perfcached, add)
{
	PC_KEY_ARGS();
	zend_long by = 1, ttl = 0;
	long long v = 0;

	ZEND_PARSE_PARAMETERS_START(2, 4)
		PC_PARSE_COL_KEY()
		Z_PARAM_OPTIONAL
		Z_PARAM_LONG(by)
		Z_PARAM_LONG(ttl)
	ZEND_PARSE_PARAMETERS_END();
	PC_TTL_CHECK(ttl, 1);
	PC_SELF(p);
	if (perfd_add(p, col, key, by, ttl, &v) != 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_LONG((zend_long)v);
}

PHP_METHOD(Perfcached, sub)
{
	PC_KEY_ARGS();
	zend_long by = 1;
	long long v = 0;

	ZEND_PARSE_PARAMETERS_START(2, 3)
		PC_PARSE_COL_KEY()
		Z_PARAM_OPTIONAL
		Z_PARAM_LONG(by)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	if (perfd_sub(p, col, key, by, &v) != 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_LONG((zend_long)v);
}

/* key => value or null.  A key whose node did not answer fails the whole
 * call (PerfcachedRefusedException: ask again), never reads as a miss */
PHP_METHOD(Perfcached, mget)
{
	char *col;
	size_t col_len;
	HashTable *keys;
	const char **kv;
	void **vals;
	size_t *lens;
	zend_string **strs;
	zval *z;
	perfd_t *p;
	int n = 0, i;

	ZEND_PARSE_PARAMETERS_START(2, 2)
		Z_PARAM_PATH(col, col_len)
		Z_PARAM_ARRAY_HT(keys)
	ZEND_PARSE_PARAMETERS_END();
	i = zend_hash_num_elements(keys);
	if (!i) {
		PC_SELF(p0);
		(void)p0;
		array_init(return_value);
		return;
	}
	kv = safe_emalloc(i, sizeof(*kv), 0);
	strs = safe_emalloc(i, sizeof(*strs), 0);
	vals = safe_emalloc(i, sizeof(*vals), 0);
	lens = safe_emalloc(i, sizeof(*lens), 0);
	/* the keys first: a key object's __toString is user code, which may close this handle
	 * or fail a call on it, so the handle is taken only once they are all strings */
	ZEND_HASH_FOREACH_VAL(keys, z) {
		zend_string *s = zval_get_string(z);

		strs[n] = s;
		kv[n++] = ZSTR_VAL(s);
		if (EG(exception))
			goto out;
		if (zend_str_has_nul_byte(s)) {
			zend_value_error("mget: a key must not contain a NUL byte");
			goto out;
		}
	} ZEND_HASH_FOREACH_END();
	p = pc_handle(ZEND_THIS);
	if (!p)
		goto out;
	array_init(return_value);
	memset(vals, 0, (size_t)n * sizeof(*vals));
	if (perfd_mget(p, col, kv, n, vals, lens) != 0) {
		pc_throw(p);
		goto out;
	}
	for (i = 0; i < n; i++) {
		zval v;

		if (vals[i]) {
			ZVAL_STRINGL(&v, vals[i], lens[i]);
			perfd_free_value(vals[i]);
		} else {
			ZVAL_NULL(&v);
		}
		zend_symtable_update(Z_ARRVAL_P(return_value), strs[i], &v);
	}
out:
	for (i = 0; i < n; i++)
		zend_string_release(strs[i]);
	efree(kv);
	efree(strs);
	efree(vals);
	efree(lens);
}

PHP_METHOD(Perfcached, keys)
{
	char *col, *match = NULL;
	size_t col_len, match_len = 0;
	zend_long limit = 0;
	zval *complete = NULL;
	char **out = NULL;
	int n, i, flags = 0;

	ZEND_PARSE_PARAMETERS_START(1, 4)
		Z_PARAM_PATH(col, col_len)
		Z_PARAM_OPTIONAL
		Z_PARAM_PATH_OR_NULL(match, match_len)
		Z_PARAM_LONG(limit)
		Z_PARAM_ZVAL(complete)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	n = perfd_keys_ex(p, col, match, (int)limit, &out, &flags);
	if (n < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	if (complete)
		ZEND_TRY_ASSIGN_REF_BOOL(complete, !(flags & PERFD_KEYS_PARTIAL));
	array_init_size(return_value, (uint32_t)n);
	for (i = 0; i < n; i++)
		add_next_index_string(return_value, out[i]);
	perfd_free_keys(out, n);
}

PHP_METHOD(Perfcached, hset)
{
	PC_KEY_ARGS();
	char *field;
	size_t field_len;
	zend_string *val;
	int rc;

	ZEND_PARSE_PARAMETERS_START(4, 4)
		PC_PARSE_COL_KEY()
		Z_PARAM_PATH(field, field_len)
		Z_PARAM_STR(val)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_hset(p, col, key, field, ZSTR_VAL(val), ZSTR_LEN(val));
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 1);
}

PHP_METHOD(Perfcached, hsetnx)
{
	PC_KEY_ARGS();
	char *field;
	size_t field_len;
	zend_string *val;
	int rc;

	ZEND_PARSE_PARAMETERS_START(4, 4)
		PC_PARSE_COL_KEY()
		Z_PARAM_PATH(field, field_len)
		Z_PARAM_STR(val)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_hsetnx(p, col, key, field, ZSTR_VAL(val), ZSTR_LEN(val));
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 1);
}

PHP_METHOD(Perfcached, hget)
{
	PC_KEY_ARGS();
	char *field;
	size_t field_len, n = 0;
	int rc;

	ZEND_PARSE_PARAMETERS_START(3, 3)
		PC_PARSE_COL_KEY()
		Z_PARAM_PATH(field, field_len)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_hget_buf(p, col, key, field, pc_buf, sizeof pc_buf, &n);
	if (rc == 1)
		RETURN_STRINGL(pc_buf, n);
	if (rc == 0)
		RETURN_NULL();
	/* a field past the buffer: none today (a hash record holds less), but a raised
	 * limit must read it as get and jget do, not throw a -2 that has no error kind */
	if (rc == -2) {
		void *big = NULL;

		rc = perfd_hget(p, col, key, field, &big, &n);
		if (rc == 1) {
			RETVAL_STRINGL(big, n);
			perfd_free_value(big);
			return;
		}
		if (rc == 0)
			RETURN_NULL();
	}
	pc_throw(p);
}

PHP_METHOD(Perfcached, hdel)
{
	PC_KEY_ARGS();
	char *field;
	size_t field_len;
	int rc;

	ZEND_PARSE_PARAMETERS_START(3, 3)
		PC_PARSE_COL_KEY()
		Z_PARAM_PATH(field, field_len)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_hdel(p, col, key, field);
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 1);
}

PHP_METHOD(Perfcached, hexists)
{
	PC_KEY_ARGS();
	char *field;
	size_t field_len;
	int rc;

	ZEND_PARSE_PARAMETERS_START(3, 3)
		PC_PARSE_COL_KEY()
		Z_PARAM_PATH(field, field_len)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_hexists(p, col, key, field);
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 1);
}

PHP_METHOD(Perfcached, hlen)
{
	PC_KEY_ARGS();
	long long n = 0;

	ZEND_PARSE_PARAMETERS_START(2, 2)
		PC_PARSE_COL_KEY()
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	if (perfd_hlen(p, col, key, &n) != 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_LONG((zend_long)n);
}

PHP_METHOD(Perfcached, hincrby)
{
	PC_KEY_ARGS();
	char *field;
	size_t field_len;
	zend_long by = 1;
	long long v = 0;

	ZEND_PARSE_PARAMETERS_START(3, 4)
		PC_PARSE_COL_KEY()
		Z_PARAM_PATH(field, field_len)
		Z_PARAM_OPTIONAL
		Z_PARAM_LONG(by)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	if (perfd_hincrby(p, col, key, field, by, &v) != 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_LONG((zend_long)v);
}

static int pc_hfield(void *ctx, const char *field, size_t flen, const void *val,
		size_t vlen)
{
	add_assoc_stringl_ex((zval *)ctx, field, flen, (const char *)val, vlen);
	return 0;
}

PHP_METHOD(Perfcached, hgetall)
{
	PC_KEY_ARGS();

	ZEND_PARSE_PARAMETERS_START(2, 2)
		PC_PARSE_COL_KEY()
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	array_init(return_value);
	if (perfd_hgetall(p, col, key, pc_hfield, return_value) < 0)
		pc_throw(p);
}

/* JSON path verbs: documents and fragments travel as JSON text; a null path is "$" */
PHP_METHOD(Perfcached, jget)
{
	PC_KEY_ARGS();
	char *path = NULL, *frag = NULL;
	size_t path_len = 0, n = 0;
	int rc;

	ZEND_PARSE_PARAMETERS_START(2, 3)
		PC_PARSE_COL_KEY()
		Z_PARAM_OPTIONAL
		Z_PARAM_PATH_OR_NULL(path, path_len)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_jget_buf(p, col, key, path, pc_buf, sizeof pc_buf, &n);
	if (rc == 1)
		RETURN_STRINGL(pc_buf, n);
	if (rc == 0)
		RETURN_NULL();
	if (rc == -2) {
		rc = perfd_jget(p, col, key, path, &frag);
		if (rc == 1) {
			RETVAL_STRING(frag);
			perfd_free_value(frag);
			return;
		}
		if (rc == 0)
			RETURN_NULL();
	}
	pc_throw(p);
}

PHP_METHOD(Perfcached, jset)
{
	PC_KEY_ARGS();
	char *path, *json;
	size_t path_len, json_len;
	zend_long ttl = 0;

	ZEND_PARSE_PARAMETERS_START(4, 5)
		PC_PARSE_COL_KEY()
		Z_PARAM_PATH(path, path_len)
		Z_PARAM_PATH(json, json_len)
		Z_PARAM_OPTIONAL
		Z_PARAM_LONG(ttl)
	ZEND_PARSE_PARAMETERS_END();
	PC_TTL_CHECK(ttl, 0);
	PC_SELF(p);
	if (perfd_jset(p, col, key, path, json, ttl) != 0)
		pc_throw(p);
}

PHP_METHOD(Perfcached, jdel)
{
	PC_KEY_ARGS();
	char *path = NULL;
	size_t path_len = 0;
	int rc;

	ZEND_PARSE_PARAMETERS_START(2, 3)
		PC_PARSE_COL_KEY()
		Z_PARAM_OPTIONAL
		Z_PARAM_PATH_OR_NULL(path, path_len)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_jdel(p, col, key, path);
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 1);
}

PHP_METHOD(Perfcached, jincr)
{
	PC_KEY_ARGS();
	char *path;
	size_t path_len;
	zend_long by = 1;
	long long v = 0;

	ZEND_PARSE_PARAMETERS_START(3, 4)
		PC_PARSE_COL_KEY()
		Z_PARAM_PATH(path, path_len)
		Z_PARAM_OPTIONAL
		Z_PARAM_LONG(by)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	if (perfd_jincr(p, col, key, path, by, &v) != 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_LONG((zend_long)v);
}

/* the lock idiom: true stored, false the key was there; one node decides each key */
PHP_METHOD(Perfcached, setNx)
{
	PC_KEY_ARGS();
	zend_string *val;
	zend_long ttl = 0;
	int rc;

	ZEND_PARSE_PARAMETERS_START(3, 4)
		PC_PARSE_COL_KEY()
		Z_PARAM_STR(val)
		Z_PARAM_OPTIONAL
		Z_PARAM_LONG(ttl)
	ZEND_PARSE_PARAMETERS_END();
	PC_TTL_CHECK(ttl, 0);
	PC_SELF(p);
	rc = perfd_set_cond(p, col, key, ZSTR_VAL(val), ZSTR_LEN(val), ttl, PERFD_NX);
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 1);
}

/* SET ... IFEQ: stored only while the key holds @expected, byte for byte - a refresh is
 * setIfEq(col, key, token, token, ttl) */
PHP_METHOD(Perfcached, setIfEq)
{
	PC_KEY_ARGS();
	zend_string *val, *expected;
	zend_long ttl = 0;
	int rc;

	ZEND_PARSE_PARAMETERS_START(4, 5)
		PC_PARSE_COL_KEY()
		Z_PARAM_STR(val)
		Z_PARAM_STR(expected)
		Z_PARAM_OPTIONAL
		Z_PARAM_LONG(ttl)
	ZEND_PARSE_PARAMETERS_END();
	PC_TTL_CHECK(ttl, 0);
	PC_SELF(p);
	rc = perfd_set_if(p, col, key, ZSTR_VAL(val), ZSTR_LEN(val), ttl,
		ZSTR_VAL(expected), ZSTR_LEN(expected), 0);
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 1);
}

/* DELEX ... IFEQ: deleted only while the key holds @expected */
PHP_METHOD(Perfcached, delIfEq)
{
	PC_KEY_ARGS();
	zend_string *expected;
	int rc;

	ZEND_PARSE_PARAMETERS_START(3, 3)
		PC_PARSE_COL_KEY()
		Z_PARAM_STR(expected)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_del_if(p, col, key, ZSTR_VAL(expected), ZSTR_LEN(expected), 0);
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_BOOL(rc == 1);
}

/* the receivers on the node reached; RESP subscribers anywhere in the fleet get it too */
PHP_METHOD(Perfcached, publish)
{
	char *chan;
	size_t chan_len;
	zend_string *payload;
	int rc;

	ZEND_PARSE_PARAMETERS_START(2, 2)
		Z_PARAM_PATH(chan, chan_len)
		Z_PARAM_STR(payload)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	rc = perfd_publish(p, chan, ZSTR_VAL(payload), ZSTR_LEN(payload));
	if (rc < 0) {
		pc_throw(p);
		RETURN_THROWS();
	}
	RETURN_LONG(rc);
}

/* ---- subscribe: phpredis' model on a connection of its own, driven by libperfd's event-loop
 * surface; the hook only queues, PHP is called between reads, never from inside libperfd ---- */
#define PC_SUB_SLICE_MS 1000

typedef struct {
	zend_string **m;
	int n, cap;
} pc_subq;

typedef struct {
	int pending, failed;
	char err[200];
} pc_subw;

static void pc_sub_hook(const char *json, size_t len, void *ctx)
{
	pc_subq *q = ctx;

	if (q->n == q->cap) {
		q->cap = q->cap ? q->cap * 2 : 16;
		q->m = erealloc(q->m, sizeof(*q->m) * (size_t)q->cap);
	}
	q->m[q->n++] = zend_string_init(json, len, 0);
}

static void pc_sub_reply(char *result, size_t len, const char *errmsg, void *ctx)
{
	pc_subw *w = ctx;

	(void)len;
	w->pending--;
	if (!result) {
		w->failed = 1;
		snprintf(w->err, sizeof w->err, "%s", errmsg && *errmsg ? errmsg : "refused");
	}
	perfd_free_value(result);
}

/* a signal PHP has a handler for is waiting: the loop returns so it runs */
static int pc_interrupted(void)
{
#if PHP_VERSION_ID >= 80200
	return zend_atomic_bool_load_ex(&EG(vm_interrupt));
#else
	return EG(vm_interrupt);
#endif
}

/* one step of the connection's I/O within @ms (-1 none): 1 progressed, 0 nothing came, -1 failed,
 * -2 a signal for PHP to handle */
static int pc_sub_step(perfd_t *sp, int ms)
{
	struct pollfd f;
	int ev, r;

	/* a signal that landed outside poll() (in the callback, or inside a read) leaves the flag
	 * up, and poll() would sleep on through a quiet channel: looked at before every wait */
	if (pc_interrupted())
		return -2;
	ev = perfd_events(sp);
	f.fd = perfd_fd(sp);
	f.events = (short)((ev & PERFD_EV_READ ? POLLIN : 0) | (ev & PERFD_EV_WRITE ? POLLOUT : 0));
	f.revents = 0;
	r = poll(&f, 1, ms);
	if (r < 0)
		return errno == EINTR ? (pc_interrupted() ? -2 : 0) : -1;
	if (!r)
		return 0;
	if ((f.revents & (POLLIN | POLLERR | POLLHUP)) && perfd_read_ready(sp) != 0)
		return -1;
	if ((f.revents & POLLOUT) && perfd_write_ready(sp) != 0)
		return -1;
	return 1;
}

/* the kind of @sp's failure, @fallback when it recorded none (a reply's own error) */
static int pc_sub_kind(const perfd_t *sp, int fallback)
{
	int kind = perfd_error_kind(sp);

	return kind != PERFD_E_NONE ? kind : fallback;
}

/* @timeout seconds from now in ms, 0 none.  INF (the natural "no limit"), NaN, or a timeout
 * whose milliseconds would not fit beside the clock is no limit: never a cast past zend_long */
static zend_long pc_sub_deadline(double timeout)
{
	if (!(timeout > 0) || !zend_finite(timeout) || timeout > (double)(ZEND_LONG_MAX / 2000))
		return 0;
	return pc_now_ms() + (zend_long)(timeout * 1000);
}

static zend_long pc_sub_left(zend_long deadline)
{
	zend_long left;

	if (!deadline)
		return PC_SUB_SLICE_MS;
	left = deadline - pc_now_ms();
	return left <= 0 ? 0 : left < PC_SUB_SLICE_MS ? left : PC_SUB_SLICE_MS;
}

/* the handle's seeds in its own order, async; READY or NULL with the last reason in @err and its
 * kind in @kind - PERFD_E_NONE when a signal stopped the dial, which is no failure */
static perfd_t *pc_sub_dial(pc_conn *c, char *err, size_t errcap, int *kind)
{
	int i, s, ct = c->o.connect_timeout_ms > 0 ? c->o.connect_timeout_ms : PC_CONNECT_DEFAULT_MS;

	snprintf(err, errcap, "no seed answered");
	*kind = PERFD_E_TRANSPORT;
	for (i = 0; i < c->nseeds; i++)
		/* an async handle tries only its first secret: each in turn, as the blocking dial does */
		for (s = 0; s == 0 || c->secrets[s]; s++) {
			perfd_opts o = c->o;
			perfd_t *sp;
			zend_long until;
			int failed, rc = 0;

			if (c->secrets[0])
				o.secrets = (const char *const *)&c->secrets[s];
			sp = perfd_connect_async(c->seeds[i], c->port, &o);
			until = pc_now_ms() + ct;
			if (!sp)
				break;
			while (perfd_state(sp) == PERFD_ST_CONNECTING && pc_now_ms() < until)
				if ((rc = pc_sub_step(sp, (int)pc_sub_left(until))) < 0)
					break;
			if (perfd_state(sp) == PERFD_ST_READY) {
				*kind = PERFD_E_NONE;      /* no failure: the delivery loop reads it */
				return sp;
			}
			if (rc == -2) {        /* a signal: PHP's to handle, not a seed that timed out */
				perfd_free(sp);
				*kind = PERFD_E_NONE;
				return NULL;
			}
			failed = perfd_state(sp) == PERFD_ST_FAILED;
			snprintf(err, errcap, "%s:%d: %s", c->seeds[i], c->port,
				failed ? perfd_error(sp) : "connect timed out");
			/* a wrong secret is an AuthException, as from the handle's own dial */
			*kind = failed ? pc_sub_kind(sp, PERFD_E_TRANSPORT) : PERFD_E_TRANSPORT;
			perfd_free(sp);
			if (!failed)
				break;
		}
	return NULL;
}

/* a delivery's parts, by the NOTIFY's own names; 0 when it is not a message (membership, ...) */
static int pc_sub_parse(zend_string *json, int pattern, zval *out)
{
	zval doc, *method, *params, *v;
	const char *names[] = { "pattern", "channel", "payload" };
	int i, n = 0;

	if (php_json_decode_ex(&doc, ZSTR_VAL(json), ZSTR_LEN(json), PHP_JSON_OBJECT_AS_ARRAY,
	        PHP_JSON_PARSER_DEFAULT_DEPTH) != SUCCESS || Z_TYPE(doc) != IS_ARRAY)
		return 0;
	method = zend_hash_str_find(Z_ARRVAL(doc), "method", sizeof("method") - 1);
	params = zend_hash_str_find(Z_ARRVAL(doc), "params", sizeof("params") - 1);
	if (method && params && Z_TYPE_P(method) == IS_STRING && Z_TYPE_P(params) == IS_ARRAY &&
	    (pattern ? zend_string_equals_literal(Z_STR_P(method), "pmessage")
	             : zend_string_equals_literal(Z_STR_P(method), "message"))) {
		for (i = pattern ? 0 : 1; i < 3; i++) {
			v = zend_hash_str_find(Z_ARRVAL_P(params), names[i], strlen(names[i]));
			if (!v || Z_TYPE_P(v) != IS_STRING)
				break;
			ZVAL_COPY(&out[n++], v);
		}
		if (i < 3) {
			while (n)
				zval_ptr_dtor(&out[--n]);
		}
	}
	zval_ptr_dtor(&doc);
	return n;
}

static void pc_subscribe(INTERNAL_FUNCTION_PARAMETERS, int pattern)
{
	HashTable *names;
	zend_fcall_info fci;
	zend_fcall_info_cache fcc;
	double timeout = 0;
	pc_obj *self = pc_from(Z_OBJ_P(ZEND_THIS));
	pc_subq q = { NULL, 0, 0 };
	pc_subw w = { 0, 0, "" };
	perfd_t *sp;
	zval *z;
	zend_long deadline, delivered = 0;
	char err[256];
	int stop = 0, i, rc, kind = PERFD_E_NONE;

	ZEND_PARSE_PARAMETERS_START(2, 3)
		Z_PARAM_ARRAY_HT(names)
		Z_PARAM_FUNC(fci, fcc)
		Z_PARAM_OPTIONAL
		Z_PARAM_DOUBLE(timeout)
	ZEND_PARSE_PARAMETERS_END();
	if (!zend_hash_num_elements(names)) {
		zend_argument_value_error(1, "must name at least one %s", pattern ? "pattern" : "channel");
		RETURN_THROWS();
	}
	ZEND_HASH_FOREACH_VAL(names, z) {
		ZVAL_DEREF(z);             /* a name may be a reference */
		if (Z_TYPE_P(z) != IS_STRING || !Z_STRLEN_P(z) ||
		    memchr(Z_STRVAL_P(z), 0, Z_STRLEN_P(z))) {
			zend_argument_value_error(1, "must hold non-empty strings without NUL bytes");
			RETURN_THROWS();
		}
	} ZEND_HASH_FOREACH_END();
	if (!self->c) {
		zend_throw_exception(pc_ex, "perfcached: the handle is closed", 9);
		RETURN_THROWS();
	}
	if (self->c->unix_path) {
		zend_throw_exception(pc_ex_arg, "perfcached: subscribe needs a TCP door", PERFD_E_ARG);
		RETURN_THROWS();
	}
	deadline = pc_sub_deadline(timeout);
	/* a signal in any of the three phases - the dial, the confirmations, the deliveries - ends
	 * the call the same way: it returns what was handed over, and PHP runs the handler */
	sp = pc_sub_dial(self->c, err, sizeof err, &kind);
	if (!sp) {
		if (kind == PERFD_E_NONE)
			RETURN_LONG(0);
		pc_throw_kind(kind, err);
		RETURN_THROWS();
	}
	perfd_set_notify(sp, pc_sub_hook, &q);
	ZEND_HASH_FOREACH_VAL(names, z) {
		smart_str js = {0};

		smart_str_appends(&js, pattern ? "{\"pattern\":" : "{\"channel\":");
		if (php_json_encode(&js, z, 0) != SUCCESS) {   /* not UTF-8 */
			smart_str_free(&js);
			zend_argument_value_error(1, "must hold valid UTF-8 names");
			goto out;
		}
		smart_str_appendc(&js, '}');
		smart_str_0(&js);
		rc = perfd_submit(sp, pattern ? "psubscribe" : "subscribe", ZSTR_VAL(js.s), pc_sub_reply, &w);
		smart_str_free(&js);
		if (rc != 0) {
			snprintf(err, sizeof err, "%s", perfd_error(sp));
			kind = pc_sub_kind(sp, PERFD_E_TRANSPORT);
			goto out;
		}
		w.pending++;
	} ZEND_HASH_FOREACH_END();
	/* every subscription confirmed before the first message is handed over */
	while (!w.failed && w.pending > 0) {
		rc = pc_sub_step(sp, (int)pc_sub_left(deadline));
		if (rc == -2)
			goto out;
		if (rc == -1) {
			snprintf(err, sizeof err, "%s", perfd_error(sp));
			kind = pc_sub_kind(sp, PERFD_E_TRANSPORT);
			goto out;
		}
		if (deadline && pc_now_ms() >= deadline) {
			snprintf(err, sizeof err, "not confirmed before the timeout");
			kind = PERFD_E_REFUSED;
			goto out;
		}
	}
	if (w.failed) {
		/* a lost connection fails every reply: its kind is the handle's.  A node that
		 * declined has said nothing more: ask again */
		snprintf(err, sizeof err, "%s", w.err);
		kind = pc_sub_kind(sp, PERFD_E_REFUSED);
		goto out;
	}
	while (!stop) {
		for (i = 0; i < q.n; i++) {
			zval args[4], ret;
			int n;

			if (stop) {
				zend_string_release(q.m[i]);
				continue;
			}
			ZVAL_OBJ_COPY(&args[0], Z_OBJ_P(ZEND_THIS));
			n = pc_sub_parse(q.m[i], pattern, &args[1]);
			zend_string_release(q.m[i]);
			if (!n) {
				zval_ptr_dtor(&args[0]);
				continue;
			}
			ZVAL_UNDEF(&ret);
			fci.retval = &ret;
			fci.params = args;
			fci.param_count = (uint32_t)(n + 1);
			rc = zend_call_function(&fci, &fcc);
			while (n >= 0)
				zval_ptr_dtor(&args[n--]);
			delivered++;
			if (rc != SUCCESS || EG(exception) || Z_TYPE(ret) == IS_FALSE)
				stop = 1;
			zval_ptr_dtor(&ret);
		}
		q.n = 0;
		if (kind != PERFD_E_NONE || stop || (deadline && pc_now_ms() >= deadline))
			break;
		rc = pc_sub_step(sp, (int)pc_sub_left(deadline));
		if (rc == -2)
			break;
		if (rc == -1) {
			/* the failing read may have queued deliveries first: they are handed over
			 * on the next pass, and the failure is thrown after them */
			snprintf(err, sizeof err, "%s", perfd_error(sp));
			kind = pc_sub_kind(sp, PERFD_E_TRANSPORT);
		}
	}
	/* the callback's own end (false or a throw) stands over a failure behind it */
	if (stop)
		kind = PERFD_E_NONE;
out:
	perfd_free(sp);                    /* its subscriptions go with the connection */
	for (i = 0; i < q.n; i++)
		zend_string_release(q.m[i]);
	if (q.m)
		efree(q.m);
	if (EG(exception))
		RETURN_THROWS();
	if (kind != PERFD_E_NONE) {
		pc_throw_kind(kind, err);
		RETURN_THROWS();
	}
	RETURN_LONG(delivered);
}

PHP_METHOD(Perfcached, subscribe)
{
	pc_subscribe(INTERNAL_FUNCTION_PARAM_PASSTHRU, 0);
}

PHP_METHOD(Perfcached, psubscribe)
{
	pc_subscribe(INTERNAL_FUNCTION_PARAM_PASSTHRU, 1);
}

/* one row a member, as this handle's own dials found it */
PHP_METHOD(Perfcached, members)
{
	int i, n;

	ZEND_PARSE_PARAMETERS_NONE();
	PC_SELF(p);
	array_init(return_value);
	n = perfd_member_count(p);
	for (i = 0; i < n; i++) {
		char addr[128] = "";
		int port = 0, node = 0, active = 0;
		zval row;

		if (perfd_member_info(p, i, addr, sizeof addr, &port, &node, &active) != 0)
			continue;
		array_init(&row);
		add_assoc_string(&row, "addr", addr);
		add_assoc_long(&row, "port", port);
		add_assoc_long(&row, "node", node);
		add_assoc_bool(&row, "active", active);
		add_assoc_string(&row, "state", perfd_member_state(p, i, NULL, 0));
		add_next_index_zval(return_value, &row);
	}
}

/* the node that should hold the key, or null when routing does not apply */
PHP_METHOD(Perfcached, ownerOf)
{
	PC_KEY_ARGS();
	int i, node = 0;

	ZEND_PARSE_PARAMETERS_START(2, 2)
		PC_PARSE_COL_KEY()
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	i = perfd_owner_of(p, col, key);
	if (i < 0 || perfd_member_info(p, i, NULL, 0, NULL, &node, NULL) != 0)
		RETURN_NULL();
	RETURN_LONG(node);
}

PHP_METHOD(Perfcached, activeNode)
{
	ZEND_PARSE_PARAMETERS_NONE();
	PC_SELF(p);
	RETURN_LONG(perfd_active_node(p));
}

PHP_METHOD(Perfcached, failovers)
{
	ZEND_PARSE_PARAMETERS_NONE();
	PC_SELF(p);
	RETURN_LONG((zend_long)perfd_failovers(p));
}

PHP_METHOD(Perfcached, routing)
{
	ZEND_PARSE_PARAMETERS_NONE();
	PC_SELF(p);
	RETURN_BOOL(perfd_routing(p) == 1);
}

PHP_METHOD(Perfcached, serverVersion)
{
	ZEND_PARSE_PARAMETERS_NONE();
	PC_SELF(p);
	RETURN_STRING(perfd_server_version(p));
}

/* the daemon's /stats document, for one collection or all */
PHP_METHOD(Perfcached, stats)
{
	char *col = NULL, *js;
	size_t col_len = 0;

	ZEND_PARSE_PARAMETERS_START(0, 1)
		Z_PARAM_OPTIONAL
		Z_PARAM_PATH_OR_NULL(col, col_len)
	ZEND_PARSE_PARAMETERS_END();
	PC_SELF(p);
	js = perfd_stats(p, col);
	if (!js) {
		pc_throw(p);
		RETURN_THROWS();
	}
	php_json_decode_ex(return_value, js, strlen(js), PHP_JSON_OBJECT_AS_ARRAY, PHP_JSON_PARSER_DEFAULT_DEPTH);
	perfd_free_value(js);
}

PHP_METHOD(Perfcached, maintain)
{
	ZEND_PARSE_PARAMETERS_NONE();
	PC_SELF(p);
	if (perfd_maintain(p) != 0)
		pc_throw(p);
}

ZEND_BEGIN_ARG_INFO_EX(ai_ctor, 0, 0, 1)
	ZEND_ARG_TYPE_MASK(0, host, MAY_BE_STRING | MAY_BE_ARRAY, NULL)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, port, IS_LONG, 0, "6479")
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, opts, IS_ARRAY, 0, "[]")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_void, 0, 0, IS_VOID, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_int0, 0, 0, IS_LONG, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_bool0, 0, 0, _IS_BOOL, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_str0, 0, 0, IS_STRING, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_arr0, 0, 0, IS_ARRAY, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_stats, 0, 0, IS_ARRAY, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, col, IS_STRING, 1, "null")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_set, 0, 3, IS_VOID, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, value, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, ttl, IS_LONG, 0, "0")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_get, 0, 2, IS_STRING, 1)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_key_bool, 0, 2, _IS_BOOL, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_key_int, 0, 2, IS_LONG, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_expire, 0, 3, _IS_BOOL, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, ttl, IS_LONG, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_add, 0, 2, IS_LONG, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, by, IS_LONG, 0, "1")
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, ttl, IS_LONG, 0, "0")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_sub, 0, 2, IS_LONG, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, by, IS_LONG, 0, "1")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_mget, 0, 2, IS_ARRAY, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, keys, IS_ARRAY, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_keys, 0, 1, IS_ARRAY, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, match, IS_STRING, 1, "null")
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, limit, IS_LONG, 0, "0")
	ZEND_ARG_INFO_WITH_DEFAULT_VALUE(1, complete, "null")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_hset, 0, 4, _IS_BOOL, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, field, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, value, IS_STRING, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_hget, 0, 3, IS_STRING, 1)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, field, IS_STRING, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_field_bool, 0, 3, _IS_BOOL, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, field, IS_STRING, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_hincrby, 0, 3, IS_LONG, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, field, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, by, IS_LONG, 0, "1")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_hgetall, 0, 2, IS_ARRAY, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_jget, 0, 2, IS_STRING, 1)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, path, IS_STRING, 1, "'$'")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_jset, 0, 4, IS_VOID, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, path, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, json, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, ttl, IS_LONG, 0, "0")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_jdel, 0, 2, _IS_BOOL, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, path, IS_STRING, 1, "null")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_jincr, 0, 3, IS_LONG, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, path, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, by, IS_LONG, 0, "1")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_setnx, 0, 3, _IS_BOOL, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, value, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, ttl, IS_LONG, 0, "0")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_setifeq, 0, 4, _IS_BOOL, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, value, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, expected, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, ttl, IS_LONG, 0, "0")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_delifeq, 0, 3, _IS_BOOL, 0)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, expected, IS_STRING, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_publish, 0, 2, IS_LONG, 0)
	ZEND_ARG_TYPE_INFO(0, channel, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, payload, IS_STRING, 0)
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_subscribe, 0, 2, IS_LONG, 0)
	ZEND_ARG_TYPE_INFO(0, names, IS_ARRAY, 0)
	ZEND_ARG_TYPE_INFO(0, callback, IS_CALLABLE, 0)
	ZEND_ARG_TYPE_INFO_WITH_DEFAULT_VALUE(0, timeout, IS_DOUBLE, 0, "0")
ZEND_END_ARG_INFO()
ZEND_BEGIN_ARG_WITH_RETURN_TYPE_INFO_EX(ai_owner, 0, 2, IS_LONG, 1)
	ZEND_ARG_TYPE_INFO(0, col, IS_STRING, 0)
	ZEND_ARG_TYPE_INFO(0, key, IS_STRING, 0)
ZEND_END_ARG_INFO()

static const zend_function_entry pc_methods[] = {
	PHP_ME(Perfcached, __construct, ai_ctor, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, close, ai_void, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, ping, ai_void, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, set, ai_set, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, get, ai_get, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, del, ai_key_bool, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, exists, ai_key_bool, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, ttl, ai_key_int, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, expire, ai_expire, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, add, ai_add, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, sub, ai_sub, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, mget, ai_mget, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, keys, ai_keys, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, hset, ai_hset, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, hsetnx, ai_hset, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, hget, ai_hget, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, hdel, ai_field_bool, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, hexists, ai_field_bool, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, hlen, ai_key_int, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, hincrby, ai_hincrby, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, hgetall, ai_hgetall, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, jget, ai_jget, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, jset, ai_jset, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, jdel, ai_jdel, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, jincr, ai_jincr, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, setNx, ai_setnx, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, setIfEq, ai_setifeq, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, delIfEq, ai_delifeq, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, publish, ai_publish, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, subscribe, ai_subscribe, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, psubscribe, ai_subscribe, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, members, ai_arr0, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, ownerOf, ai_owner, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, activeNode, ai_int0, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, failovers, ai_int0, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, routing, ai_bool0, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, serverVersion, ai_str0, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, stats, ai_stats, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, maintain, ai_void, ZEND_ACC_PUBLIC)
	PHP_ME(Perfcached, pool, ai_arr0, ZEND_ACC_PUBLIC | ZEND_ACC_STATIC)
	PHP_FE_END
};

PHP_INI_BEGIN()
	PHP_INI_ENTRY("perfcached.prepare_secrets_file", "", PHP_INI_SYSTEM, NULL)
PHP_INI_END()

/* the file's secrets, one a line, derived once in this process: FPM's master
 * at startup, so its workers inherit the keys and none pays Argon2id for them */
static void pc_prepare(void)
{
	const char *path = INI_STR("perfcached.prepare_secrets_file");
	char line[192], *secs[PC_MAX_SECRETS + 1];
	struct stat st;
	FILE *f;
	int n = 0, i;

	if (!path || !*path)
		return;
	f = fopen(path, "r");
	if (!f) {
		zend_error(E_WARNING, "perfcached: cannot read %s: %s", path, strerror(errno));
		return;
	}
	if (fstat(fileno(f), &st) == 0 && (st.st_mode & 077))         /* its owner alone */
		zend_error(E_WARNING, "perfcached: %s can be read by others than its owner", path);
	while (n < PC_MAX_SECRETS && fgets(line, sizeof line, f)) {
		line[strcspn(line, "\r\n")] = 0;
		if (*line)
			secs[n++] = pestrdup(line, 1);
	}
	fclose(f);
	ZEND_SECURE_ZERO(line, sizeof line);
	secs[n] = NULL;
	if (n && perfd_psk_prepare((const char *const *)secs) == 0)
		pc_st.prepared = n;
	else if (n)
		zend_error(E_WARNING, "perfcached: deriving the keys in %s failed", path);
	for (i = 0; i < n; i++) {
		ZEND_SECURE_ZERO(secs[i], strlen(secs[i]));
		pefree(secs[i], 1);
	}
}

static zend_class_entry *pc_register_ex(const char *name, zend_class_entry *parent)
{
	zend_class_entry ce;

	INIT_CLASS_ENTRY_EX(ce, name, strlen(name), NULL);
	return zend_register_internal_class_ex(&ce, parent);
}

PHP_MINIT_FUNCTION(perfcached)
{
	zend_class_entry ce;

	REGISTER_INI_ENTRIES();
	zend_hash_init(&pc_pool, 8, NULL, pc_pool_dtor, 1);
	pc_prepare();
	pc_ex = pc_register_ex("PerfcachedException", spl_ce_RuntimeException);
	pc_ex_transport = pc_register_ex("PerfcachedTransportException", pc_ex);
	pc_ex_auth = pc_register_ex("PerfcachedAuthException", pc_ex);
	pc_ex_refused = pc_register_ex("PerfcachedRefusedException", pc_ex);
	pc_ex_server = pc_register_ex("PerfcachedServerException", pc_ex);
	pc_ex_arg = pc_register_ex("PerfcachedArgumentException", pc_ex);
	/* registered whatever libperfd it was built with, so a catch of it is never a missing class */
	pc_ex_unavailable = pc_register_ex("PerfcachedUnavailableException", pc_ex_refused);

	INIT_CLASS_ENTRY(ce, "Perfcached", pc_methods);
	pc_ce = zend_register_internal_class(&ce);
	pc_ce->ce_flags |= ZEND_ACC_FINAL | ZEND_ACC_NOT_SERIALIZABLE;
	pc_ce->create_object = pc_create;
	memcpy(&pc_handlers, zend_get_std_object_handlers(), sizeof pc_handlers);
	pc_handlers.offset = XtOffsetOf(pc_obj, std);
	pc_handlers.free_obj = pc_free;
	pc_handlers.clone_obj = NULL;
	zend_declare_class_constant_string(pc_ce, "VERSION", sizeof("VERSION") - 1,
		PHP_PERFCACHED_VERSION);
	zend_declare_class_constant_string(pc_ce, "LIBPERFD", sizeof("LIBPERFD") - 1,
		PERFD_VERSION);
	zend_declare_class_constant_long(pc_ce, "POLICY_FAILOVER",
		sizeof("POLICY_FAILOVER") - 1, PERFD_POLICY_FAILOVER);
	zend_declare_class_constant_long(pc_ce, "POLICY_ROUND_ROBIN",
		sizeof("POLICY_ROUND_ROBIN") - 1, PERFD_POLICY_ROUND_ROBIN);
	zend_declare_class_constant_long(pc_ce, "POLICY_LEAST_CONN",
		sizeof("POLICY_LEAST_CONN") - 1, PERFD_POLICY_LEAST_CONN);
	zend_declare_class_constant_long(pc_ce, "POLICY_WEIGHTED",
		sizeof("POLICY_WEIGHTED") - 1, PERFD_POLICY_WEIGHTED);
	zend_declare_class_constant_long(pc_ce, "SPARES_NONE",
		sizeof("SPARES_NONE") - 1, PERFD_SPARES_NONE);
	return SUCCESS;
}

PHP_MSHUTDOWN_FUNCTION(perfcached)
{
	zend_hash_destroy(&pc_pool);
	UNREGISTER_INI_ENTRIES();
	return SUCCESS;
}

PHP_MINFO_FUNCTION(perfcached)
{
	php_info_print_table_start();
	php_info_print_table_row(2, "perfcached", "enabled");
	php_info_print_table_row(2, "Version", PHP_PERFCACHED_VERSION);
	php_info_print_table_row(2, "libperfd, built against", PERFD_VERSION);
	php_info_print_table_row(2, "libperfd, linked", perfd_version());
	php_info_print_table_end();
	DISPLAY_INI_ENTRIES();
}

static const zend_module_dep pc_deps[] = {
	ZEND_MOD_REQUIRED("json")
	ZEND_MOD_REQUIRED("spl")
	ZEND_MOD_END
};

zend_module_entry perfcached_module_entry = {
	STANDARD_MODULE_HEADER_EX, NULL, pc_deps,
	"perfcached", NULL,
	PHP_MINIT(perfcached), PHP_MSHUTDOWN(perfcached), NULL, NULL,
	PHP_MINFO(perfcached),
	PHP_PERFCACHED_VERSION,
	STANDARD_MODULE_PROPERTIES
};

#ifdef COMPILE_DL_PERFCACHED
ZEND_GET_MODULE(perfcached)
#endif

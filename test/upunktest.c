/* upunktest.c - the unknown commands' classes (upunk.c): COMMAND INFO replies classed and cached,
 * a command's keys by position and by COMMAND GETKEYS.  The connection is stubbed: send_cmd
 * records the command, read_reply parses the next scripted reply. */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "uprespc.h"
#include "upstream.h"
#include "upstreamint.h"
#include "upunk.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: what upunk.c calls ------------------------------------- */
static int sends;
static char sent0[64], sent1[64];       /* the command's first two words */
static char rbuf[4096];
static size_t rlen;

long long now_ms(void) { return 0; }

int send_cmd(struct uconn *c, long long dl, int argc,
		const char *const *av, const size_t *al)
{
	(void)c; (void)dl;
	sends++;
	snprintf(sent0, sizeof sent0, "%.*s", argc > 0 ? (int)al[0] : 0, argc > 0 ? av[0] : "");
	snprintf(sent1, sizeof sent1, "%.*s", argc > 1 ? (int)al[1] : 0, argc > 1 ? av[1] : "");
	return 0;
}

int read_reply(struct uconn *c, struct rv *v, long long dl)
{
	size_t pos = 0;

	(void)c; (void)dl;
	return rv_parse(rbuf, rlen, &pos, v, 0) == 1 ? 0 : -1;
}

static void reply(const char *s)
{
	rlen = strlen(s);
	memcpy(rbuf, s, rlen);
}

/* a COMMAND INFO reply of one command: flags and categories as simple strings */
#define INFO(name, flags, nf, first, last, step, cats, nc) \
	"*1\r\n*7\r\n+" name "\r\n:-1\r\n*" #nf "\r\n" flags ":" #first "\r\n:" #last "\r\n:" \
	#step "\r\n*" #nc "\r\n" cats

int main(void)
{
	static struct up_col uc;
	static struct uk_cache uk;
	struct uconn c;
	const struct uk_ent *e;
	int kidx[8], n;

	memset(&c, 0, sizeof c);
	c.uc = &uc;

	/* A: a write command - classed write, its key positions kept, cached for the next ask */
	reply(INFO("set", "+write\r\n+denyoom\r\n", 2, 1, 1, 1, "+@write\r\n+@string\r\n", 2));
	e = uk_class(&c, &uk, "SET", 3);
	CHK(e && e->flags == UK_WRITE && e->first == 1 && e->last == 1 && e->step == 1 &&
		!strcmp(sent0, "COMMAND") && !strcmp(sent1, "INFO"),
		"A: SET - COMMAND INFO asked, classed a write, keys 1..1 step 1");
	n = sends;
	e = uk_class(&c, &uk, "set", 3);
	CHK(e && e->flags == UK_WRITE && sends == n && uk.n == 1,
		"A: set again (any case) - from the cache, not asked");

	/* B: a read; an admin, a blocking and a pub/sub command refused, each with its reason */
	reply(INFO("strlen", "+readonly\r\n", 1, 1, 1, 1, "+@read\r\n", 1));
	e = uk_class(&c, &uk, "STRLEN", 6);
	CHK(e && e->flags == UK_READ, "B: STRLEN - a read");
	reply(INFO("flushall", "+write\r\n", 1, 0, 0, 0, "+@keyspace\r\n+@dangerous\r\n", 2));
	e = uk_class(&c, &uk, "FLUSHALL", 8);
	CHK(e && (e->flags & UK_REFUSE) && e->why && strstr(e->why, "dangerous"),
		"B: FLUSHALL - refused as dangerous (%s)", e && e->why ? e->why : "-");
	reply(INFO("blpop", "+write\r\n+blocking\r\n", 2, 1, -2, 1, "+@list\r\n", 1));
	e = uk_class(&c, &uk, "BLPOP", 5);
	CHK(e && (e->flags & UK_REFUSE) && e->why && strstr(e->why, "blocking"),
		"B: BLPOP - refused as blocking");
	reply(INFO("subscribe", "+pubsub\r\n", 1, 0, 0, 0, "+@pubsub\r\n", 1));
	e = uk_class(&c, &uk, "SUBSCRIBE", 9);
	CHK(e && (e->flags & UK_REFUSE) && e->why && strstr(e->why, "pub/sub"),
		"B: SUBSCRIBE - refused as pub/sub");
	reply(INFO("sort", "+write\r\n+movablekeys\r\n", 2, 1, 1, 1, "+@list\r\n", 1));
	e = uk_class(&c, &uk, "SORT", 4);
	CHK(e && (e->flags & UK_WRITE) && (e->flags & UK_MOVABLE), "B: SORT - movable keys");

	/* C: no such command - UK_NONE; a "name|sub" Redis lacks answers from the miss slot */
	reply("*1\r\n*-1\r\n");
	e = uk_class(&c, &uk, "NOSUCH", 6);
	CHK(e && e->flags == UK_NONE, "C: NOSUCH - Redis has no such command");
	n = uk.n;
	reply("*1\r\n*-1\r\n");
	e = uk_class(&c, &uk, "CONFIG|NOSUCH", 13);
	CHK(e == &uk.miss && e->flags == UK_NONE && uk.n == n,
		"C: CONFIG|NOSUCH - answered from the miss slot, never cached");
	CHK(uk_class(&c, &uk, "A-NAME-LONGER-THAN-THE-FORTY-BYTE-CACHE-SLOT",
		strlen("A-NAME-LONGER-THAN-THE-FORTY-BYTE-CACHE-SLOT")) == NULL,
		"C: a name past the cache slot's size - not asked");

	/* D: keys by position: first..last by step, a negative last counted from the end */
	{
		struct uk_ent p = { "x", UK_WRITE, 1, -1, 2, NULL };
		char *av[6] = { "X", "a", "b", "c", "d", "e" };
		size_t al[6] = { 1, 1, 1, 1, 1, 1 };

		n = uk_keys(&c, &p, 6, av, al, kidx, 8);
		CHK(n == 3 && kidx[0] == 1 && kidx[1] == 3 && kidx[2] == 5,
			"D: first 1, last -1, step 2 over 6 arguments - keys 1, 3, 5 (%d)", n);
		n = uk_keys(&c, &p, 6, av, al, kidx, 2);
		CHK(n == 2, "D: at most max keys (%d)", n);
		p.first = 0;
		CHK(uk_keys(&c, &p, 6, av, al, kidx, 8) == 0, "D: first 0 - keyless");
	}

	/* E: movable keys: COMMAND GETKEYS names them, found again among the arguments */
	{
		struct uk_ent m = { "x", UK_WRITE | UK_MOVABLE, 0, 0, 0, NULL };
		char *av[4] = { "X", "a", "k1", "k2" };
		size_t al[4] = { 1, 1, 2, 2 };

		reply("*2\r\n$2\r\nk2\r\n$2\r\nk1\r\n");
		n = uk_keys(&c, &m, 4, av, al, kidx, 8);
		CHK(n == 2 && kidx[0] == 3 && kidx[1] == 2 && !strcmp(sent1, "GETKEYS"),
			"E: COMMAND GETKEYS k2 k1 - arguments 3 and 2 (%d)", n);
		reply("-ERR\r");
		CHK(uk_keys(&c, &m, 4, av, al, kidx, 8) == -1, "E: the connection failed - -1");
	}

	printf("%s\n", fails ? "upunktest: FAILED" : "upunktest: passed");
	return fails != 0;
}

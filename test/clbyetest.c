/* clbyetest.c - the goodbyes (clbye.c): which goodbye is taken (address, id, incarnation), the
 * ring of PC_CL_MAXPEER ids and bye_since's mark, and a departing master's election at once. */
#include <arpa/inet.h>
#include <stdio.h>
#include <string.h>
#include "cluster.h"
#include "clmemb.h"
#include "clmsg.h"
#include "clpeers.h"
#include "clres.h"
#include "clstate.h"
#include "clpeerg.h"
#include "clbye.h"

static int fails;
#define CHK(c, ...) do { if (c) printf("  ok   " __VA_ARGS__); \
	else { printf("  FAIL " __VA_ARGS__); fails++; } printf("\n"); } while (0)

/* ---- the stubs: the address compare, the peer's removal ---- */
struct cl_state cl_C;
static int gone, gone_why;
static struct peer *gone_p;

int addr_eq(const pc_addr *a, const pc_addr *b) { return !memcmp(a, b, sizeof *a); }
void peer_gone(struct peer *p, int why) { gone++; gone_p = p; gone_why = why; }

static pc_addr addr(int last)
{
	pc_addr a;

	memset(&a, 0, sizeof a);
	pc_addr_from_v4(&a, htonl(0x0a000000u | (unsigned)last), 6480);
	return a;
}

static void bye(int last, int node, unsigned int incarn, int old)
{
	unsigned char m[CLMEMB_GOODBYE_LEN];
	size_t n = clmemb_goodbye_write(m, sizeof m, M_GOODBYE, node, incarn);
	pc_addr from = addr(last);

	handle_goodbye(m, old ? CLMEMB_GOODBYE_OLDLEN : n, &from);
}

int main(void)
{
	unsigned int mark;
	int i;

	C.self_addr = addr(1);
	C.pt.peers[0].addr = addr(2);
	C.pt.peers[0].node = 2;
	C.pt.peers[0].incarn = 70;
	C.pt.peers[1].addr = addr(3);
	C.pt.peers[1].node = 3;
	C.pt.n_peers = 2;
	C.role = PC_ROLE_MEMBER;
	C.master_addr = addr(3);
	C.master_id = 3;
	C.master_seen_ms = 12345;

	printf("--- A: which goodbye is taken\n");
	mark = bye_n;
	bye(1, 1, 5, 0);
	CHK(gone == 0 && bye_n == mark, "its own echo: ignored");
	bye(9, 9, 5, 0);
	CHK(gone == 0 && bye_n == mark && C.st.goodbye_refused == 0, "an address not in the table: "
		"nothing");
	bye(2, 4, 70, 0);
	CHK(gone == 0 && C.st.goodbye_refused == 1, "another id than the node at that address: "
		"refused");
	bye(2, 2, 71, 0);
	CHK(gone == 0 && C.st.goodbye_refused == 2, "another incarnation (a replay): refused");
	bye(2, 2, 70, 0);
	CHK(gone == 1 && gone_p == &C.pt.peers[0] && gone_why == CLRES_GONE_GOODBYE &&
		bye_n == mark + 1 && bye_since(2, mark) && !bye_since(3, mark),
		"the node at that address in this run: gone, recorded since the mark");
	CHK(!bye_since(2, bye_n), "not since a later mark");
	C.pt.peers[0].incarn = 0;
	bye(2, 2, 99, 0);
	CHK(gone == 2, "an unknown incarnation here cannot compare: taken");
	C.pt.peers[0].incarn = 70;
	bye(2, 2, 0, 1);
	CHK(gone == 3, "an older build's 3-byte goodbye: taken by id");
	{
		unsigned char m[2] = { M_GOODBYE, 0 };
		pc_addr from = addr(2);

		handle_goodbye(m, sizeof m, &from);
		CHK(gone == 3, "under 3 bytes: nothing");
	}
	C.pt.peers[0].node = 0;
	bye(2, 2, 70, 0);
	CHK(gone == 3 && C.st.goodbye_refused == 3, "a slot already purged (id 0): refused");
	C.pt.peers[0].node = 2;

	printf("--- B: the master's goodbye\n");
	bye(3, 3, 1, 0);
	CHK(gone == 4 && C.master_seen_ms == 0, "the master left: elect at once");
	C.master_seen_ms = 12345;
	C.role = PC_ROLE_MASTER;
	bye(3, 3, 1, 0);
	CHK(C.master_seen_ms == 12345, "a master hears its own id's goodbye from that address: no "
		"election");
	C.role = PC_ROLE_MEMBER;
	bye(3, 4, 1, 0);
	CHK(C.master_seen_ms == 12345, "another id from the master's address: no election");

	printf("--- C: the ring\n");
	mark = bye_n;
	bye(2, 2, 70, 0);
	for (i = 0; i < PC_CL_MAXPEER - 1; i++)
		bye(3, 3, 1, 0);
	CHK(bye_since(2, mark), "%d goodbyes since the mark: the first still held", PC_CL_MAXPEER);
	bye(3, 3, 1, 0);
	CHK(!bye_since(2, mark), "one more overwrites it: a mark that old reads what is left");
	CHK(bye_since(3, mark), "and the later ones are found");

	printf("clbyetest: %s\n", fails ? "FAILED" : "all passed");
	return fails != 0;
}

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* uppass.c - the pass reader: unknown READS sent to a replica on their own thread, so a slow
 * one does not hold the writer */
#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/socket.h>
#include <sys/types.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif
#include <time.h>
#include <unistd.h>

#include "pcaddr.h"
#include "uprespc.h"
#include "compat/compat.h"
#include "compat/dprint.h"
#include "compat/mem/mem.h"
#include "compat/str.h"
#include "compat/timer.h"
#include "core/pcache_arena.h"
#include "core/pcache_htable.h"
#include "cluster.h"
#include "pc_slot.h"
#include "config.h"
#include "daemon.h"
#include "hashrec.h"
#include "upjson.h"
#include "json.h"
#include "ptree.h"
#include "proto.h"
#include "quiesce.h"
#include "store.h"
#include "upstream.h"
#include "winctr_tw.h"
#include "verbs.h"
#include "upstreamint.h"
#include "upstate.h"
#include "upwt.h"
#include "uppass.h"

/* ---- the pass reader: unknown READS, on a replica ------------------------ */

void pr_queue(struct up_col *uc, struct up_wjob *j)
{
	pthread_mutex_lock(&uc->mx);
	if (uc->pr_n >= uc->wq_max) {          /* the same bound */
		pthread_mutex_unlock(&uc->mx);
		ST_ADD(uc->wt_qfull, 1);
		wt_fail(uc, j, "upstream: the pass reader's queue is full - the "
			"command was not passed");
		wt_job_free(j);
		return;
	}
	uc->pr_n++;
	j->next = NULL;
	if (uc->pr_tail)
		uc->pr_tail->next = j;
	else
		uc->pr_head = j;
	uc->pr_tail = j;
	pthread_cond_signal(&uc->prcv);
	pthread_mutex_unlock(&uc->mx);
}

void *pr_main(void *arg)
{
	struct up_col *uc = arg;
	struct uconn c;

	memset(&c, 0, sizeof c);
	c.uc = uc;
	c.fd = -1;
	c.wr = 1;
	rv_max = (size_t)uc->pass_max;
#ifdef __linux__
	{
		char tn[16];

		snprintf(tn, sizeof tn, "pc-pr-%.9s", uc->name);
		prctl(PR_SET_NAME, (unsigned long)tn, 0, 0, 0);
	}
#endif
	for (;;) {
		struct up_wjob *j;
		struct up_srv *s;
		struct rv v;
		size_t sp = 0, ep = 0;
		long long dl;
		int rc;

		pthread_mutex_lock(&uc->mx);
		if (!uc->pr_head && !uc->stop) {
			struct timespec ts;

			clock_gettime(CLOCK_REALTIME, &ts);
			ts.tv_sec += 1;
			pthread_cond_timedwait(&uc->prcv, &uc->mx, &ts);
		}
		if (uc->stop) {
			pthread_mutex_unlock(&uc->mx);
			break;
		}
		j = uc->pr_head;
		if (j) {
			uc->pr_head = j->next;
			if (!uc->pr_head)
				uc->pr_tail = NULL;
			uc->pr_n--;
		}
		/* a replica that serves - the fetches' choice */
		s = j ? pick(uc, NULL) : NULL;
		pthread_mutex_unlock(&uc->mx);
		if (!j)
			continue;
		if (!s || srv_state(s) == PC_UPS_OFF) {
			wt_fail(uc, j, "upstream: no upstream serves reads - the "
				"command was not passed");
			wt_job_free(j);
			continue;
		}
		if (c.fd >= 0 && (c.s != s ||
		    c.incarn != __atomic_load_n(&s->incarn, __ATOMIC_ACQUIRE)))
			uc_close(&c);
		c.s = s;
		dl = j->t0 + uc->timeout_ms;      /* from the queueing */
		if (dl - now_ms() < wt_need_ms(uc)) {
			ST_ADD(uc->wt_qexpired, 1);
			wt_fail(uc, j, "upstream: the command waited too long for a "
				"replica (under a quarter of upstream_timeout_ms left) - "
				"not passed");
			wt_job_free(j);
			continue;
		}
		if (c.fd < 0 && uc_connect(&c, dl) != 0) {
			wt_fail(uc, j, "upstream: the replica did not answer - the "
				"command was not passed");
			wt_job_free(j);
			continue;
		}
		if (send_cmd(&c, dl, j->argc, (const char *const *)j->argv,
		        j->argl) != 0)
			rc = -1;
		else
			rc = read_reply_span(&c, &v, dl, &sp, &ep);
		if (rc == 0) {
			wt_finish(uc, j, UPW_R_DONE, c.buf + sp, ep - sp,
				reply_ival(&v), NULL, 0);
			rv_free(&v);
		} else {
			wt_fail(uc, j, rc == -3 ? "upstream: the reply is larger than "
				"upstream_pass_max_kb - not passed" : rc == -2 ?
				"upstream: the read timed out" : "upstream: the replica's "
				"connection failed");
			uc_close(&c);
		}
		wt_job_free(j);
	}
	uc_close(&c);
	free(c.buf);
	return NULL;
}

/* SPDX-License-Identifier: GPL-2.0-or-later
 * Copyright (c) 2026 Yury Kirsanov - see COPYING */
/* metrics.c - the OpenMetrics exposition (the names are a contract: see metrics.h).  Read without
 * locks like the stats verb: a scrape is a trend, and must never stall the data plane. */
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

#include "daemon.h"
#include "obs.h"                        /* the command rows */
#include "metrics.h"
#include "version.h"
#include "store.h"
#include "upstream.h"                   /* the read-through copies in entries */
#include "wal.h"
#include "rdb.h"                        /* snapshots that did not publish */
#include "cluster.h"
#include "clretain.h"
#include "proto.h"                      /* the client-limit counters */
#include "memguard.h"
#include "pubsub.h"                     /* pub/sub figures */
#include "mail.h"
#include "alerts.h"
#include "hostlink.h"
#include "iostat.h"
#include "uring.h"
#include "core/pcache_arena.h"
#include "core/pcache_htable.h"
#include "mgetfan.h"
#include "promlabel.h"

static time_t started;

void pc_metrics_mark_start(void)
{
	started = time(NULL);
}

long pc_metrics_uptime(void)
{
	return started ? (long)(time(NULL) - started) : 0;
}

/* a tiny append helper: the buffer grows to what is written; @oom latches a failed growth */
struct out {
	char *b;
	size_t cap, len;
	int oom;
};

static int out_room(struct out *o, size_t need)
{
	size_t nc = o->cap;
	char *nb;

	while (nc - o->len <= need)
		nc *= 2;
	nb = realloc(o->b, nc);
	if (!nb) {
		o->oom = 1;
		return -1;
	}
	o->b = nb;
	o->cap = nc;
	return 0;
}

static void emit(struct out *o, const char *fmt, ...)
	__attribute__((format(printf, 2, 3)));

static void emit(struct out *o, const char *fmt, ...)
{
	va_list ap;
	int n;

	if (o->oom)
		return;
	va_start(ap, fmt);
	/* the analyzer does not model va_start as initialising `ap`: a false positive */
	/* NOLINTNEXTLINE(clang-analyzer-valist.Uninitialized) */
	n = vsnprintf(o->b + o->len, o->cap - o->len, fmt, ap);
	va_end(ap);
	if (n < 0)
		return;
	if ((size_t)n >= o->cap - o->len) {    /* did not fit: grow, write it again */
		if (out_room(o, (size_t)n) != 0)
			return;
		va_start(ap, fmt);
		/* NOLINTNEXTLINE(clang-analyzer-valist.Uninitialized) */
		n = vsnprintf(o->b + o->len, o->cap - o->len, fmt, ap);
		va_end(ap);
		if (n < 0 || (size_t)n >= o->cap - o->len)
			return;
	}
	o->len += (size_t)n;
}

/* test hook: PERFCACHED_TEST_METRICS_BUF=<bytes> - the exposition starts in a buffer that small */
static size_t test_buf(size_t dflt)
{
	static long v_ = -1;
	long v = __atomic_load_n(&v_, __ATOMIC_RELAXED);

	if (v < 0) {
		const char *e = getenv("PERFCACHED_TEST_METRICS_BUF");

		v = e && atol(e) > 0 ? atol(e) : 0;
		__atomic_store_n(&v_, v, __ATOMIC_RELAXED);
	}
	return v >= 64 && (size_t)v < dflt ? (size_t)v : dflt;
}

#define PC_METRICS_START ((size_t)256 * 1024)

char *pc_metrics_render(size_t *len)
{
	struct out o = { NULL, test_buf(PC_METRICS_START), 0, 0 };
	struct pcache_arena_pressure pr;
	struct pc_wal_stats ws;
	unsigned long held, mx;
	int i, n;

	o.b = malloc(o.cap);
	if (!o.b)
		return NULL;

	emit(&o, "# HELP perfcached_build_info the running build\n"
		"# TYPE perfcached_build_info gauge\n"
		"perfcached_build_info{version=\"%s\",rev=\"%s\"} 1\n",
		PC_VERSION, PC_BUILD_REV);

	emit(&o, "# HELP perfcached_uptime_seconds seconds since startup\n"
		"# TYPE perfcached_uptime_seconds gauge\n"
		"perfcached_uptime_seconds %ld\n",
		started ? (long)(time(NULL) - started) : 0L);

	/* the divisor for the process CPU a dashboard draws - the CPUs
	 * this process may use (affinity, capped by a cgroup quota) */
	emit(&o, "# HELP perfcached_process_cpus CPUs this process may use (affinity, capped by a cgroup cpu.max quota)\n"
		"# TYPE perfcached_process_cpus gauge\n"
		"perfcached_process_cpus %.2f\n", pc_process_cpus());

	/* the Prometheus enum shape: one series per state, 1 for the current one */
	{
		static const int sts[] = { PC_NST_STARTING, PC_NST_RECOVERING,
			PC_NST_READY, PC_NST_DRAINING, PC_NST_FAILED,
			PC_NST_STALLED, PC_NST_HEALING, PC_NST_CONNECTING };
		int cur = pc_node_state(), k;

		emit(&o, "# HELP perfcached_node_state the node's lifecycle "
			"state: 1 for the current one\n"
			"# TYPE perfcached_node_state gauge\n");
		for (k = 0; k < (int)(sizeof sts / sizeof sts[0]); k++)
			emit(&o, "perfcached_node_state{state=\"%s\"} %d\n",
				pc_node_state_name(sts[k]), sts[k] == cur);
	}

	/* connections open right now, per door and dialect - gauges,
	 * untouched by a counter reset */
	emit(&o, "# HELP perfcached_connections_open connections open now, by door and dialect\n"
		"# TYPE perfcached_connections_open gauge\n"
		"perfcached_connections_open{door=\"resp\",dialect=\"resp\"} %u\n"
		"perfcached_connections_open{door=\"native\",dialect=\"binary\"} %u\n"
		"perfcached_connections_open{door=\"native\",dialect=\"resp\"} %u\n",
		PC_RESP_READ(pc_resp_open), PC_RESP_READ(pc_nat_bin_open),
		PC_RESP_READ(pc_nat_resp_open));
	emit(&o, "# HELP perfcached_clients_open client connections open across the data doors\n"
		"# TYPE perfcached_clients_open gauge\n"
		"perfcached_clients_open %u\n"
		"# HELP perfcached_max_clients the client limit in force\n"
		"# TYPE perfcached_max_clients gauge\n"
		"perfcached_max_clients %d\n"
		"# HELP perfcached_clients_refused_total connections refused at the limit\n"
		"# TYPE perfcached_clients_refused_total counter\n"
		"perfcached_clients_refused_total %llu\n",
		PC_RESP_READ(pc_clients_open), pc_max_clients,
		__atomic_load_n(&pc_clients_refused, __ATOMIC_RELAXED));
	{
		struct pc_memguard_stats mg;

		pc_memguard_stats(&mg);
		emit(&o, "# HELP perfcached_memory_limit_bytes the memory this node may use (the tightest of MemTotal and its cgroups' limits)\n"
			"# TYPE perfcached_memory_limit_bytes gauge\n"
			"perfcached_memory_limit_bytes %llu\n"
			"# HELP perfcached_memory_available_bytes the memory it may still use (MemAvailable, or a cgroup's headroom)\n"
			"# TYPE perfcached_memory_available_bytes gauge\n"
			"perfcached_memory_available_bytes %llu\n"
			"# HELP perfcached_memory_floor_bytes new client connections are refused when less than this stays free beyond the arena's uncommitted reservation (memory_floor)\n"
			"# TYPE perfcached_memory_floor_bytes gauge\n"
			"perfcached_memory_floor_bytes %llu\n"
			"# HELP perfcached_memory_refusing 1 while the memory guard refuses new client connections\n"
			"# TYPE perfcached_memory_refusing gauge\n"
			"perfcached_memory_refusing %d\n"
			"# HELP perfcached_clients_refused_memory_total connections refused at the memory floor (inside perfcached_clients_refused_total)\n"
			"# TYPE perfcached_clients_refused_memory_total counter\n"
			"perfcached_clients_refused_memory_total %llu\n"
			"# HELP perfcached_conn_buffers_released_total idle connections that gave their buffers back\n"
			"# TYPE perfcached_conn_buffers_released_total counter\n"
			"perfcached_conn_buffers_released_total %llu\n"
			"# HELP perfcached_heap_trims_total malloc_trim calls after a burst of connection memory was freed\n"
			"# TYPE perfcached_heap_trims_total counter\n"
			"perfcached_heap_trims_total %llu\n",
			mg.limit, mg.available, mg.floor, mg.refusing, mg.refused,
			mg.idle_released, mg.trims);
	}
	{
		struct pc_pubsub_stats ps;

		pc_pubsub_stats(&ps);
		emit(&o, "# HELP perfcached_pubsub_subscribers subscriptions held by connections on this node\n"
			"# TYPE perfcached_pubsub_subscribers gauge\n"
			"perfcached_pubsub_subscribers %d\n"
			"# HELP perfcached_pubsub_channels channels with at least one local subscriber\n"
			"# TYPE perfcached_pubsub_channels gauge\n"
			"perfcached_pubsub_channels %d\n"
			"# HELP perfcached_pubsub_patterns patterns with at least one local subscriber\n"
			"# TYPE perfcached_pubsub_patterns gauge\n"
			"perfcached_pubsub_patterns %d\n"
			"# HELP perfcached_pubsub_published_total messages published here, own and relayed\n"
			"# TYPE perfcached_pubsub_published_total counter\n"
			"perfcached_pubsub_published_total %llu\n"
			"# HELP perfcached_pubsub_delivered_total frames delivered to local subscribers\n"
			"# TYPE perfcached_pubsub_delivered_total counter\n"
			"perfcached_pubsub_delivered_total %llu\n"
			"# HELP perfcached_pubsub_slow_kills_total subscribers closed at the output cap\n"
			"# TYPE perfcached_pubsub_slow_kills_total counter\n"
			"perfcached_pubsub_slow_kills_total %llu\n"
			"# HELP perfcached_pubsub_relay_sent_total messages relayed to peers\n"
			"# TYPE perfcached_pubsub_relay_sent_total counter\n"
			"perfcached_pubsub_relay_sent_total %llu\n"
			"# HELP perfcached_pubsub_relay_recv_total messages received from peers\n"
			"# TYPE perfcached_pubsub_relay_recv_total counter\n"
			"perfcached_pubsub_relay_recv_total %llu\n"
			"# HELP perfcached_pubsub_relay_lost_total relay sequence gaps seen\n"
			"# TYPE perfcached_pubsub_relay_lost_total counter\n"
			"perfcached_pubsub_relay_lost_total %llu\n"
			"# HELP perfcached_pubsub_relay_dropped_total publishes too large for a datagram, delivered locally only\n"
			"# TYPE perfcached_pubsub_relay_dropped_total counter\n"
			"perfcached_pubsub_relay_dropped_total %llu\n"
			"# HELP perfcached_pubsub_queue_dropped_total messages dropped because a worker's queue was at its cap\n"
			"# TYPE perfcached_pubsub_queue_dropped_total counter\n"
			"perfcached_pubsub_queue_dropped_total %llu\n"
			"# HELP perfcached_pubsub_publish_paused_total publishing connections paused because a worker queue they feed passed half its cap\n"
			"# TYPE perfcached_pubsub_publish_paused_total counter\n"
			"perfcached_pubsub_publish_paused_total %llu\n"
			"# HELP perfcached_pubsub_queue_bytes bytes queued for workers right now\n"
			"# TYPE perfcached_pubsub_queue_bytes gauge\n"
			"perfcached_pubsub_queue_bytes %llu\n"
			"# HELP perfcached_pubsub_relay_duplicates_total relayed datagrams that arrived twice and were dropped\n"
			"# TYPE perfcached_pubsub_relay_duplicates_total counter\n"
			"perfcached_pubsub_relay_duplicates_total %llu\n"
			"# HELP perfcached_pubsub_alloc_failed_total deliveries not made because an allocation failed on this node\n"
			"# TYPE perfcached_pubsub_alloc_failed_total counter\n"
			"perfcached_pubsub_alloc_failed_total %llu\n"
			"# HELP perfcached_pubsub_keyspace_events_total keyspace notifications emitted on this node\n"
			"# TYPE perfcached_pubsub_keyspace_events_total counter\n"
			"perfcached_pubsub_keyspace_events_total %llu\n",
			ps.subscribers, ps.channels, ps.patterns, ps.published,
			ps.delivered, ps.slow_kills, ps.relay_sent, ps.relay_recv,
			ps.relay_lost, ps.relay_dropped, ps.queue_dropped, ps.publish_paused, ps.queue_bytes, ps.relay_duplicates, ps.alloc_failed, ps.keyspace);
	}
	{
		/* the dedicated relay plane */
		int rport, rthreads, rdirect;
		unsigned long long sd, sc, rx;

		pc_cluster_pubsub_relay_figures(&rport, &rthreads, &rdirect, &sd, &sc, &rx);
		emit(&o, "# HELP perfcached_pubsub_relay_rx_threads threads reading pub/sub relays on their own port (0 = the cluster socket)\n"
			"# TYPE perfcached_pubsub_relay_rx_threads gauge\n"
			"perfcached_pubsub_relay_rx_threads %d\n"
			"# HELP perfcached_pubsub_relay_peers_direct peers that answered on their relay port and receive relays there\n"
			"# TYPE perfcached_pubsub_relay_peers_direct gauge\n"
			"perfcached_pubsub_relay_peers_direct %d\n"
			"# HELP perfcached_pubsub_relay_sent_path_total relays sent, by path\n"
			"# TYPE perfcached_pubsub_relay_sent_path_total counter\n"
			"perfcached_pubsub_relay_sent_path_total{path=\"direct\"} %llu\n"
			"perfcached_pubsub_relay_sent_path_total{path=\"cluster\"} %llu\n"
			"# HELP perfcached_pubsub_relay_rx_datagrams_total datagrams read by the relay receive threads\n"
			"# TYPE perfcached_pubsub_relay_rx_datagrams_total counter\n"
			"perfcached_pubsub_relay_rx_datagrams_total %llu\n",
			rthreads, rdirect, sd, sc, rx);
	}
	{
		/* relaying only what a peer wants */
		struct pc_psint_figures fi;

		pc_cluster_pubsub_interest_figures(&fi);
		emit(&o, "# HELP perfcached_pubsub_relay_skipped_total relays not sent because the peer's interest ruled them out\n"
			"# TYPE perfcached_pubsub_relay_skipped_total counter\n"
			"perfcached_pubsub_relay_skipped_total %llu\n"
			"# HELP perfcached_pubsub_relay_peers_filtered peers relayed only what matches their interest\n"
			"# TYPE perfcached_pubsub_relay_peers_filtered gauge\n"
			"perfcached_pubsub_relay_peers_filtered %d\n"
			"# HELP perfcached_pubsub_relay_peers_broadcast peers that filter but are sent everything until their interest is current here\n"
			"# TYPE perfcached_pubsub_relay_peers_broadcast gauge\n"
			"perfcached_pubsub_relay_peers_broadcast %d\n"
			"# HELP perfcached_pubsub_interest_updates_total first-subscription updates, by direction\n"
			"# TYPE perfcached_pubsub_interest_updates_total counter\n"
			"perfcached_pubsub_interest_updates_total{dir=\"sent\"} %llu\n"
			"perfcached_pubsub_interest_updates_total{dir=\"received\"} %llu\n"
			"# HELP perfcached_pubsub_interest_resyncs_total full interest states, by direction\n"
			"# TYPE perfcached_pubsub_interest_resyncs_total counter\n"
			"perfcached_pubsub_interest_resyncs_total{dir=\"sent\"} %llu\n"
			"perfcached_pubsub_interest_resyncs_total{dir=\"received\"} %llu\n",
			fi.skipped, fi.peers_filtered, fi.peers_broadcast,
			fi.updates_sent, fi.updates_received, fi.resyncs_sent,
			fi.resyncs_received);
	}
	{
		/* pushes over UDP */
		struct pc_udp_figures uf;

		pc_conn_udp_figures(&uf);
		emit(&o, "# HELP perfcached_pubsub_udp_streams connections receiving pub/sub pushes over UDP, probing or confirmed\n"
			"# TYPE perfcached_pubsub_udp_streams gauge\n"
			"perfcached_pubsub_udp_streams %ld\n"
			"# HELP perfcached_pubsub_udp_datagrams_total deliveries sent as sealed datagrams\n"
			"# TYPE perfcached_pubsub_udp_datagrams_total counter\n"
			"perfcached_pubsub_udp_datagrams_total %llu\n"
			"# HELP perfcached_pubsub_udp_oversized_total deliveries too large for a datagram, sent over TCP\n"
			"# TYPE perfcached_pubsub_udp_oversized_total counter\n"
			"perfcached_pubsub_udp_oversized_total %llu\n"
			"# HELP perfcached_pubsub_udp_send_errors_total datagrams the socket refused\n"
			"# TYPE perfcached_pubsub_udp_send_errors_total counter\n"
			"perfcached_pubsub_udp_send_errors_total %llu\n"
			"# HELP perfcached_pubsub_udp_expired_total streams never confirmed\n"
			"# TYPE perfcached_pubsub_udp_expired_total counter\n"
			"perfcached_pubsub_udp_expired_total %llu\n"
			"# HELP perfcached_pubsub_udp_pruned_total streams pruned, their connections' subscriptions dropped, by reason\n"
			"# TYPE perfcached_pubsub_udp_pruned_total counter\n"
			"perfcached_pubsub_udp_pruned_total{reason=\"no_ack\"} %llu\n"
			"perfcached_pubsub_udp_pruned_total{reason=\"no_progress\"} %llu\n",
			uf.streams, uf.pushed, uf.oversized, uf.send_errors, uf.expired,
			uf.pruned_no_ack, uf.pruned_no_progress);
	}
	{
		/* per-command rows and their latency histogram, in seconds as Prometheus wants it */
		struct pc_obs_cmdsum cs[128];
		int nc = pc_obs_cmd_merge(cs, 128), ci, k;
		char esc[64];

		emit(&o, "# HELP perfcached_command_calls_total commands executed, by name: RESP under its Redis name, the native door as cmd:<method> and bin:<verb>\n"
			"# TYPE perfcached_command_calls_total counter\n");
		for (ci = 0; ci < nc; ci++) {
			pc_prom_label(cs[ci].name, esc, sizeof esc);
			emit(&o, "perfcached_command_calls_total{cmd=\"%s\"} %llu\n",
				esc, cs[ci].calls);
		}
		emit(&o, "# HELP perfcached_command_usec_total microseconds the workers spent executing them\n"
			"# TYPE perfcached_command_usec_total counter\n");
		for (ci = 0; ci < nc; ci++) {
			pc_prom_label(cs[ci].name, esc, sizeof esc);
			emit(&o, "perfcached_command_usec_total{cmd=\"%s\"} %llu\n",
				esc, cs[ci].usec);
		}
		/* one bucket per octave, not all the fine ones (129 series a command): each bound is an
		 * edge of the fine histogram (2^n - 1 us, plus 3 us), so the cumulative counts stay exact */
		emit(&o, "# HELP perfcached_command_latency_seconds per-command latency, one bucket per octave from 3 us up\n"
			"# TYPE perfcached_command_latency_seconds histogram\n");
		for (ci = 0; ci < nc; ci++) {
			unsigned long long cum = 0;

			pc_prom_label(cs[ci].name, esc, sizeof esc);
			for (k = 0; k < PC_OBS_HIST - 1; k++) {
				cum += cs[ci].hist[k];
				if (k != 3 && k % PC_OBS_SUB != PC_OBS_SUB - 1)
					continue;
				emit(&o, "perfcached_command_latency_seconds_bucket{cmd=\"%s\",le=\"%.6f\"} %llu\n",
					esc, (double)pc_obs_hist_hi(k) / 1e6, cum);
			}
			cum += cs[ci].hist[PC_OBS_HIST - 1];
			emit(&o, "perfcached_command_latency_seconds_bucket{cmd=\"%s\",le=\"+Inf\"} %llu\n"
				"perfcached_command_latency_seconds_sum{cmd=\"%s\"} %.6f\n"
				"perfcached_command_latency_seconds_count{cmd=\"%s\"} %llu\n",
				esc, cum, esc, (double)cs[ci].usec / 1e6, esc,
				cs[ci].calls);
		}
	}
	{
		/* no per-name label: names are the client's to choose and unbounded (/stats carries
		 * them); per node, as every counter here - Prometheus does the summing */
		unsigned long long ut[CLUNK_DIALECTS], up;

		pc_obs_unknown_totals_raw(ut, &up);
		emit(&o, "# HELP perfcached_commands_unknown_total commands this node answered as unknown or unsupported, by dialect\n"
			"# TYPE perfcached_commands_unknown_total counter\n"
			"perfcached_commands_unknown_total{dialect=\"resp\"} %llu\n"
			"perfcached_commands_unknown_total{dialect=\"binary\"} %llu\n"
			"# HELP perfcached_commands_unknown_preauth_total unknown commands before AUTH - counted, never named\n"
			"# TYPE perfcached_commands_unknown_preauth_total counter\n"
			"perfcached_commands_unknown_preauth_total %llu\n",
			ut[CLUNK_RESP], ut[CLUNK_BIN], up);
	}

	/* ---- memory: the pressure surface ---------------------- */
	pcache_arena_pressure(&pr);
	held = pcache_arena_held_bytes();
	mx = pcache_arena_max_bytes;

	emit(&o, "# HELP perfcached_arena_held_bytes memory held from the host\n"
		"# TYPE perfcached_arena_held_bytes gauge\n"
		"perfcached_arena_held_bytes %lu\n", held);
	emit(&o, "# HELP perfcached_arena_max_bytes the configured ceiling\n"
		"# TYPE perfcached_arena_max_bytes gauge\n"
		"perfcached_arena_max_bytes %lu\n", mx);
	emit(&o, "# HELP perfcached_arena_live_bytes bytes in live records\n"
		"# TYPE perfcached_arena_live_bytes gauge\n"
		"perfcached_arena_live_bytes %llu\n",
		(unsigned long long)pcache_arena_live_bytes());
	emit(&o, "# HELP perfcached_arena_regions_free_bytes a retired index's "
		"slots, kept for the next index - not room for records\n"
		"# TYPE perfcached_arena_regions_free_bytes gauge\n"
		"perfcached_arena_regions_free_bytes %lu\n",
		pr.regions_free_warm_bytes + pr.regions_free_cold_bytes);
	emit(&o, "# HELP perfcached_arena_regions_bytes index regions held (bucket directories, hint tables, counters - carved at creation and on growth, given back when a table is retired)\n"
		"# TYPE perfcached_arena_regions_bytes gauge\n"
		"perfcached_arena_regions_bytes %lu\n", pr.regions_bytes);
	emit(&o, "# HELP perfcached_arena_warm_free_bytes free slots kept resident\n"
		"# TYPE perfcached_arena_warm_free_bytes gauge\n"
		"perfcached_arena_warm_free_bytes %lu\n", pr.warm_free_bytes);
	/* the region zone's free set and how the carve is served */
	emit(&o, "# HELP perfcached_arena_regions_free_warm_bytes retired index slots kept resident (inside warm_free)\n"
		"# TYPE perfcached_arena_regions_free_warm_bytes gauge\n"
		"perfcached_arena_regions_free_warm_bytes %lu\n", pr.regions_free_warm_bytes);
	emit(&o, "# HELP perfcached_arena_regions_free_cold_bytes retired index slots punched out (inside cold)\n"
		"# TYPE perfcached_arena_regions_free_cold_bytes gauge\n"
		"perfcached_arena_regions_free_cold_bytes %lu\n", pr.regions_free_cold_bytes);
	emit(&o, "# HELP perfcached_arena_regions_retired_total index slots given back by retired tables\n"
		"# TYPE perfcached_arena_regions_retired_total counter\n"
		"perfcached_arena_regions_retired_total %lu\n", pr.regions_retired);
	emit(&o, "# HELP perfcached_arena_region_reuse_total index carves served from retired slots instead of the frontier\n"
		"# TYPE perfcached_arena_region_reuse_total counter\n"
		"perfcached_arena_region_reuse_total %lu\n", pr.region_reuse);
	emit(&o, "# HELP perfcached_arena_class_chunk_bytes chunks the size classes own (live records inside, free cells that belong to the class)\n"
		"# TYPE perfcached_arena_class_chunk_bytes gauge\n"
		"perfcached_arena_class_chunk_bytes %lu\n", pr.class_chunk_bytes);
	emit(&o, "# HELP perfcached_arena_page_slack_bytes alignment slot of every shm page; regions + class chunks + warm free + page slack = held\n"
		"# TYPE perfcached_arena_page_slack_bytes gauge\n"
		"perfcached_arena_page_slack_bytes %lu\n", pr.page_slack_bytes);
	emit(&o, "# HELP perfcached_arena_committed_bytes bytes of the reservation committed - the initial commit plus every 2 MB group a carve reached, less what the give-back punched; RSS follows this\n"
		"# TYPE perfcached_arena_committed_bytes gauge\n"
		"perfcached_arena_committed_bytes %lu\n", pr.committed_bytes);
	emit(&o, "# HELP perfcached_arena_reserved_bytes the address space reserved for the arena: the cap\n"
		"# TYPE perfcached_arena_reserved_bytes gauge\n"
		"perfcached_arena_reserved_bytes %lu\n", pr.reserved_bytes);
	/* a RATIO, not a percentage: Prometheus convention, and it keeps
	 * an alert threshold readable as 0.05 rather than "5" */
	emit(&o, "# HELP perfcached_arena_headroom_ratio free share of the ceiling\n"
		"# TYPE perfcached_arena_headroom_ratio gauge\n"
		"perfcached_arena_headroom_ratio %.4f\n",
		mx ? (mx > held ? (double)(mx - held) / (double)mx : 0.0) : 1.0);
	emit(&o, "# HELP perfcached_writes_refused_total writes refused, arena full\n"
		"# TYPE perfcached_writes_refused_total counter\n"
		"perfcached_writes_refused_total %lu\n", pr.refused);
	emit(&o, "# HELP perfcached_arena_commits_ahead_total 2 MB groups committed ahead of the chunk frontier by the reclaim tick\n"
		"# TYPE perfcached_arena_commits_ahead_total counter\n"
		"perfcached_arena_commits_ahead_total %lu\n", pr.commits_ahead);
	emit(&o, "# HELP perfcached_arena_commits_inline_total 2 MB groups a carve had to commit itself - the write path populating with a client waiting\n"
		"# TYPE perfcached_arena_commits_inline_total counter\n"
		"perfcached_arena_commits_inline_total %lu\n", pr.commits_inline);
	emit(&o, "# HELP perfcached_arena_commits_index_total 2 MB groups committed by a region carve - a table split on the maintenance thread, or a collection created\n"
		"# TYPE perfcached_arena_commits_index_total counter\n"
		"perfcached_arena_commits_index_total %lu\n", pr.commits_index);
	emit(&o, "# HELP perfcached_arena_locked_bytes bytes of the arena locked in RAM (mlock); 0 = the arena is swappable\n"
		"# TYPE perfcached_arena_locked_bytes gauge\n"
		"perfcached_arena_locked_bytes %lu\n", pr.locked_bytes);
	emit(&o, "# HELP perfcached_arena_pin_lost 1 = a group could not be locked after a pinned start: the arena is partly swappable\n"
		"# TYPE perfcached_arena_pin_lost gauge\n"
		"perfcached_arena_pin_lost %u\n", pr.pin_lost);
	emit(&o, "# HELP perfcached_hugetlb_pool_empty_total punched groups not re-committed, pool empty\n"
		"# TYPE perfcached_hugetlb_pool_empty_total counter\n"
		"perfcached_hugetlb_pool_empty_total %lu\n", pr.pool_empty);
	emit(&o, "# HELP perfcached_arena_at_ceiling 1 while carves are being refused at the ceiling\n"
		"# TYPE perfcached_arena_at_ceiling gauge\n"
		"perfcached_arena_at_ceiling %d\n", pr.at_ceiling_since ? 1 : 0);
	emit(&o, "# HELP perfcached_writes_refused_inplace_total refused carves whose overwrite fit the cell it replaced and landed anyway (inside writes_refused_total, S244)\n"
		"# TYPE perfcached_writes_refused_inplace_total counter\n"
		"perfcached_writes_refused_inplace_total %lu\n",
		__atomic_load_n(&pcache_nomem_inplace, __ATOMIC_RELAXED));
	emit(&o, "# HELP perfcached_stale_dropped_total older copies dropped because a newer one could not land at the ceiling - reads pull instead of serving them\n"
		"# TYPE perfcached_stale_dropped_total counter\n"
		"perfcached_stale_dropped_total %lu\n",
		__atomic_load_n(&pcache_nomem_dropped, __ATOMIC_RELAXED));
	emit(&o, "# HELP perfcached_reclaim_tail_released_bytes_total the reservation's never-carved tail given back (inside released_bytes)\n"
		"# TYPE perfcached_reclaim_tail_released_bytes_total counter\n"
		"perfcached_reclaim_tail_released_bytes_total %lu\n", pr.tail_released_bytes);
	emit(&o, "# HELP perfcached_reclaim_released_bytes_total memory given back\n"
		"# TYPE perfcached_reclaim_released_bytes_total counter\n"
		"perfcached_reclaim_released_bytes_total %lu\n",
		pr.released_bytes);
	emit(&o, "# HELP perfcached_reclaim_punch_calls_total madvise calls that punched memory out, one per run\n"
		"# TYPE perfcached_reclaim_punch_calls_total counter\n"
		"perfcached_reclaim_punch_calls_total %lu\n", pr.punch_calls);
	emit(&o, "# HELP perfcached_reclaim_punch_groups_total 2 MB groups those calls covered\n"
		"# TYPE perfcached_reclaim_punch_groups_total counter\n"
		"perfcached_reclaim_punch_groups_total %lu\n", pr.punch_groups);
	emit(&o, "# HELP perfcached_reclaim_shrink_step_bytes the most give-back one tick may do\n"
		"# TYPE perfcached_reclaim_shrink_step_bytes gauge\n"
		"perfcached_reclaim_shrink_step_bytes %lu\n", pr.shrink_step);
	emit(&o, "# HELP perfcached_reclaim_giveback_disabled give-back latched off\n"
		"# TYPE perfcached_reclaim_giveback_disabled gauge\n"
		"perfcached_reclaim_giveback_disabled %d\n", pr.giveback_off);

	/* ---- per collection ---------------------------------------- */
	emit(&o, "# HELP perfcached_collection_entries live records and read-through copies\n"
		"# TYPE perfcached_collection_entries gauge\n");
	n = pc_store_count();
	for (i = 0; i < n; i++) {
		if (!pc_store_live(i))
			continue;   /* a dropped collection */
		pcache_ht_totals_t t;
		char esc[128];

		pcache_ht_totals_raw(pc_store_ht(i), &t);
		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_entries{collection=\"%s\"} %llu\n",
			esc, (unsigned long long)t.entries + (unsigned long long)
			pc_upstream_copies(pc_store_name(i), strlen(pc_store_name(i))));
	}
	/* the overflow leg: near empty at the target load factor, everything once growth stops, and
	 * its walk blocks every other maintenance duty - alert on the leg, not on entries */
	emit(&o, "# HELP perfcached_collection_overflow records in the overflow leg rather than in a bucket's slots\n"
		"# TYPE perfcached_collection_overflow gauge\n");
	for (i = 0; i < n; i++) {
		char esc[128];

		if (!pc_store_live(i))
			continue;
		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_overflow{collection=\"%s\"} %u\n",
			esc, pcache_ht_overflow(pc_store_ht(i)));
	}
	/* alert on a WARN collection whose target is non-zero, and on any overflow while the mode is
	 * not auto (growth is blocked) */
	emit(&o, "# HELP perfcached_collection_autoscale_mode how the table is sized: auto grows and shrinks it, warn only reports, off leaves it\n"
		"# TYPE perfcached_collection_autoscale_mode gauge\n");
	for (i = 0; i < n; i++) {
		char esc[128];

		if (!pc_store_live(i))
			continue;
		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_autoscale_mode{collection=\"%s\",mode=\"%s\"} 1\n",
			esc, pc_autoscale_name(pc_store_autoscale(i)));
	}
	emit(&o, "# HELP perfcached_collection_autoscale_target_buckets the bucket count auto would resize the table to, 0 when it would leave it\n"
		"# TYPE perfcached_collection_autoscale_target_buckets gauge\n");
	for (i = 0; i < n; i++) {
		char esc[128];
		int tl;

		if (!pc_store_live(i))
			continue;
		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		tl = pc_store_autoscale_target(i);
		emit(&o, "perfcached_collection_autoscale_target_buckets{collection=\"%s\"} %llu\n",
			esc, tl ? 1ULL << tl : 0ULL);
	}
	emit(&o, "# HELP perfcached_collection_held_walk_seconds duration of the last held-bytes walk, which every other maintenance duty waits behind\n"
		"# TYPE perfcached_collection_held_walk_seconds gauge\n");
	for (i = 0; i < n; i++) {
		char esc[128];

		if (!pc_store_live(i))
			continue;
		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_held_walk_seconds{collection=\"%s\"} %.6f\n",
			esc, pc_store_held_walk_us(i) / 1000000.0);
	}
	/* the budget's parts per collection */
	emit(&o, "# HELP perfcached_collection_index_bytes index regions carved for the collection's table (creation and growth), never freed\n"
		"# TYPE perfcached_collection_index_bytes gauge\n");
	for (i = 0; i < n; i++) {
		if (!pc_store_live(i))
			continue;   /* a dropped collection */
		char esc[128];

		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_index_bytes{collection=\"%s\"} %lu\n",
			esc, pc_store_index_bytes(i));
	}
	emit(&o, "# HELP perfcached_collection_record_bytes the records held as the cells they occupy (class-rounded), from the walk\n"
		"# TYPE perfcached_collection_record_bytes gauge\n");
	for (i = 0; i < n; i++) {
		if (!pc_store_live(i))
			continue;   /* a dropped collection */
		char esc[128];

		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_record_bytes{collection=\"%s\"} %llu\n",
			esc, pc_store_held_cells(i));
	}
	emit(&o, "# HELP perfcached_collection_held_bytes key and value bytes of the records held, from the maintenance thread's paced walk\n"
		"# TYPE perfcached_collection_held_bytes gauge\n");
	for (i = 0; i < n; i++) {
		if (!pc_store_live(i))
			continue;   /* a dropped collection */
		unsigned int age = 0;
		unsigned long long hb = pc_store_held(i, &age);
		char esc[128];

		if (age == (unsigned int)-1)
			continue;                  /* not walked yet: no sample */
		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_held_bytes{collection=\"%s\"} %llu\n",
			esc, hb);
	}
	emit(&o, "# HELP perfcached_collection_hits_total read hits\n"
		"# TYPE perfcached_collection_hits_total counter\n");
	for (i = 0; i < n; i++) {
		if (!pc_store_live(i))
			continue;   /* a dropped collection */
		pcache_ht_totals_t t;
		char esc[128];

		pcache_ht_totals_raw(pc_store_ht(i), &t);
		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_hits_total{collection=\"%s\"} %lu\n",
			esc, t.hits);
	}
	emit(&o, "# HELP perfcached_collection_misses_total read misses\n"
		"# TYPE perfcached_collection_misses_total counter\n");
	for (i = 0; i < n; i++) {
		if (!pc_store_live(i))
			continue;   /* a dropped collection */
		pcache_ht_totals_t t;
		char esc[128];

		pcache_ht_totals_raw(pc_store_ht(i), &t);
		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_misses_total{collection=\"%s\"} %lu\n",
			esc, t.misses);
	}
	/* the client-only view: the totals above also count peers serving pulls and recovery probes,
	 * so a hit rate from them means "anyone", not "clients" */
	emit(&o, "# HELP perfcached_collection_client_hits_total read hits from client workers only\n"
		"# TYPE perfcached_collection_client_hits_total counter\n");
	for (i = 0; i < n; i++) {
		if (!pc_store_live(i))
			continue;
		pcache_ht_totals_t t;
		char esc[128];

		pcache_ht_totals_client_raw(pc_store_ht(i), &t);
		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_client_hits_total{collection=\"%s\"} %lu\n",
			esc, t.hits);
	}
	emit(&o, "# HELP perfcached_collection_client_misses_total read misses from client workers only\n"
		"# TYPE perfcached_collection_client_misses_total counter\n");
	for (i = 0; i < n; i++) {
		if (!pc_store_live(i))
			continue;
		pcache_ht_totals_t t;
		char esc[128];

		pcache_ht_totals_client_raw(pc_store_ht(i), &t);
		pc_prom_label(pc_store_name(i), esc, sizeof esc);
		emit(&o, "perfcached_collection_client_misses_total{collection=\"%s\"} %lu\n",
			esc, t.misses);
	}

	/* ---- durability -------------------------------------------- */
	pc_wal_get_stats(&ws);
	/* staged (acked, still in a producer ring) is lost on kill -9 and can be DROPPED; unsynced
	 * (in the file, not yet fdatasync'd) only with the power */
	emit(&o, "# HELP perfcached_wal_staged_records acknowledged writes not yet in the log file (lost on kill -9)\n"
		"# TYPE perfcached_wal_staged_records gauge\n"
		"perfcached_wal_staged_records %llu\n",
		ws.last_seq > ws.pending_hi ? ws.last_seq - ws.pending_hi : 0ULL);
	emit(&o, "# HELP perfcached_wal_unsynced_records records in the log file not yet fsynced (lost only to power loss)\n"
		"# TYPE perfcached_wal_unsynced_records gauge\n"
		"perfcached_wal_unsynced_records %llu\n",
		ws.pending_hi > ws.synced_seq ? ws.pending_hi - ws.synced_seq : 0ULL);
	/* alert when full_in_seconds (when >= 0) falls below twice
	 * perfcached_rdb_last_duration_seconds; the README writes the rule out */
	emit(&o, "# HELP perfcached_wal_fill_mb_per_second how fast the WAL "
		"ring is filling (smoothed, decays while idle)\n"
		"# TYPE perfcached_wal_fill_mb_per_second gauge\n"
		"perfcached_wal_fill_mb_per_second %.1f\n", ws.fill_mb_s);
	emit(&o, "# HELP perfcached_wal_full_in_seconds how long the free "
		"segments last at the current fill rate (-1 = not measured)\n"
		"# TYPE perfcached_wal_full_in_seconds gauge\n"
		"perfcached_wal_full_in_seconds %.1f\n", ws.full_in_s);
	/* the whole ring's fill time - below the last snapshot's
	 * duration no trigger can keep a snapshot ahead of the WAL */
	emit(&o, "# HELP perfcached_wal_ring_fill_seconds how long the WHOLE "
		"WAL ring takes to fill at the current rate (-1 = not measured); "
		"below perfcached_rdb_last_duration_seconds the WAL is undersized\n"
		"# TYPE perfcached_wal_ring_fill_seconds gauge\n"
		"perfcached_wal_ring_fill_seconds %.1f\n", ws.ring_fill_s);
	if (ws.segments > 0) {
		/* the ring's shape and its use */
		emit(&o, "# HELP perfcached_wal_segments segment files in the WAL ring\n"
			"# TYPE perfcached_wal_segments gauge\n"
			"perfcached_wal_segments %d\n"
			"# HELP perfcached_wal_size_bytes the WAL ring on disk (segments x segment size)\n"
			"# TYPE perfcached_wal_size_bytes gauge\n"
			"perfcached_wal_size_bytes %llu\n"
			"# HELP perfcached_wal_free_segments segments whose records a completed "
			"snapshot covers - free to be overwritten\n"
			"# TYPE perfcached_wal_free_segments gauge\n"
			"perfcached_wal_free_segments %d\n"
			"# HELP perfcached_wal_used_ratio the share of the ring no completed "
			"snapshot covers yet (1 = full: the next wrap overruns)\n"
			"# TYPE perfcached_wal_used_ratio gauge\n"
			"perfcached_wal_used_ratio %.3f\n",
			ws.segments, (unsigned long long)ws.segments * ws.segment_bytes,
			ws.free_segments,
			ws.free_segments >= ws.segments ? 0.0
			: (double)(ws.segments - ws.free_segments) / ws.segments);
	}
	emit(&o, "# HELP perfcached_wal_appended_total records written to the WAL\n"
		"# TYPE perfcached_wal_appended_total counter\n"
		"perfcached_wal_appended_total %llu\n", ws.appended);
	/* a ring-full drop is a record the barrier can
	 * never cover, so it belongs on a dashboard, not only in a log */
	emit(&o, "# HELP perfcached_wal_dropped_total records dropped, ring full\n"
		"# TYPE perfcached_wal_dropped_total counter\n"
		"perfcached_wal_dropped_total %llu\n", ws.dropped);
	emit(&o, "# HELP perfcached_wal_last_seq newest sequence number\n"
		"# TYPE perfcached_wal_last_seq gauge\n"
		"perfcached_wal_last_seq %llu\n", ws.last_seq);
	emit(&o, "# HELP perfcached_wal_synced_seq newest fsynced sequence\n"
		"# TYPE perfcached_wal_synced_seq gauge\n"
		"perfcached_wal_synced_seq %llu\n", ws.synced_seq);
	emit(&o, "# HELP perfcached_wal_heals_total times the node healed "
		"lost WAL records with a snapshot and returned to service\n"
		"# TYPE perfcached_wal_heals_total counter\n"
		"perfcached_wal_heals_total %llu\n", ws.heals);
	emit(&o, "# HELP perfcached_wal_healing 1 while a heal runs (writes "
		"refused, reads served)\n"
		"# TYPE perfcached_wal_healing gauge\n"
		"perfcached_wal_healing %d\n", ws.healing ? 1 : 0);
	emit(&o, "# HELP perfcached_wal_last_heal_seconds how long the last "
		"heal took (0 = none yet)\n"
		"# TYPE perfcached_wal_last_heal_seconds gauge\n"
		"perfcached_wal_last_heal_seconds %.3f\n",
		(double)ws.last_heal_ms / 1000);
	/* routine healing - an alert compares heals_recent with the
	 * threshold, or reads heal_routine directly */
	emit(&o, "# HELP perfcached_wal_heals_recent heals in the last %d "
		"seconds\n"
		"# TYPE perfcached_wal_heals_recent gauge\n"
		"perfcached_wal_heals_recent %d\n", PC_WAL_HEAL_WIN_S,
		ws.heals_recent);
	emit(&o, "# HELP perfcached_wal_heal_routine 1 when %d or more heals "
		"fell in that window: the log is undersized for the write rate\n"
		"# TYPE perfcached_wal_heal_routine gauge\n"
		"perfcached_wal_heal_routine %d\n", PC_WAL_HEAL_ROUTINE,
		ws.heal_routine ? 1 : 0);
	emit(&o, "# HELP perfcached_wal_storage_failed the device refused a "
		"WAL write or sync (node FAILED until restarted)\n"
		"# TYPE perfcached_wal_storage_failed gauge\n"
		"perfcached_wal_storage_failed %d\n", ws.failed ? 1 : 0);
	emit(&o, "# HELP perfcached_wal_control_errors_total CONTROL writes "
		"or syncs the device refused\n"
		"# TYPE perfcached_wal_control_errors_total counter\n"
		"perfcached_wal_control_errors_total %llu\n", ws.ctrl_errors);
	{
		struct pc_rdb_stats rs;

		pc_rdb_get_stats(&rs);
		if (rs.enabled) {
			emit(&o, "# HELP perfcached_rdb_save_errors_total "
				"snapshots that failed or could not be made "
				"durable, and so were not published\n"
				"# TYPE perfcached_rdb_save_errors_total counter\n"
				"perfcached_rdb_save_errors_total %llu\n",
				rs.save_errors);
			/* the duration the full_in_seconds alert compares with, and the figures that say
			 * snapshots have stopped */
			emit(&o, "# HELP perfcached_rdb_saves_total snapshots "
				"completed and published by this process\n"
				"# TYPE perfcached_rdb_saves_total counter\n"
				"perfcached_rdb_saves_total %llu\n", rs.saves);
			emit(&o, "# HELP perfcached_rdb_last_duration_seconds "
				"how long the last snapshot written at the budget "
				"took - a heal's or a clean stop's unthrottled one "
				"is not a planning figure (0 = none yet)\n"
				"# TYPE perfcached_rdb_last_duration_seconds gauge\n"
				"perfcached_rdb_last_duration_seconds %.3f\n",
				(double)rs.last_dur_ms / 1000);
			emit(&o, "# HELP perfcached_rdb_last_success_age_seconds "
				"seconds since the last completed snapshot (-1 = "
				"none yet)\n"
				"# TYPE perfcached_rdb_last_success_age_seconds gauge\n"
				"perfcached_rdb_last_success_age_seconds %lld\n",
				rs.last_age_s);
			emit(&o, "# HELP perfcached_rdb_in_progress a snapshot "
				"is being written now\n"
				"# TYPE perfcached_rdb_in_progress gauge\n"
				"perfcached_rdb_in_progress %d\n", rs.running ? 1 : 0);
		}
	}

	/* ---- cluster ----------------------------------------------- */
	if (pc_cluster_enabled()) {
		struct pc_cl_stats cs;

		pc_cluster_get_stats(&cs);
		{
			struct pc_rebalance rbs;

			pc_cluster_rebalance(&rbs);
			emit(&o, "# HELP perfcached_rebalance_settled 1 when the rebalancer has nothing to move\n"
				"# TYPE perfcached_rebalance_settled gauge\n"
				"perfcached_rebalance_settled %d\n", rbs.settled);
			emit(&o, "# HELP perfcached_rebalance_moved_records_total records the rebalancer moved off this node\n"
				"# TYPE perfcached_rebalance_moved_records_total counter\n"
				"perfcached_rebalance_moved_records_total %llu\n",
				rbs.moved_records);
		}
		{
			char fid[16 * 37], fad[16][24];
			long long fago[16];
			unsigned long long ffr[16];

			emit(&o, "# HELP perfcached_cluster_foreign_clusters other "
				"established clusters heard in the last 5 minutes (they "
				"never merge - one is a misconfiguration)\n"
				"# TYPE perfcached_cluster_foreign_clusters gauge\n"
				"perfcached_cluster_foreign_clusters %d\n",
				pc_cluster_foreign_list(fid, 16, fad, fago, ffr, 16));
		}
		emit(&o, "# HELP perfcached_cluster_nodes nodes in the published map\n"
			"# TYPE perfcached_cluster_nodes gauge\n"
			"perfcached_cluster_nodes %d\n", cs.map_nodes);
		emit(&o, "# HELP perfcached_cluster_map_valid the map is usable\n"
			"# TYPE perfcached_cluster_map_valid gauge\n"
			"perfcached_cluster_map_valid %d\n", cs.map_valid);
		emit(&o, "# HELP perfcached_cluster_thread_stalled the cluster "
			"thread has made no progress for apply_stall_ms (the "
			"node reports STALLED)\n"
			"# TYPE perfcached_cluster_thread_stalled gauge\n"
			"perfcached_cluster_thread_stalled %d\n", cs.stalled ? 1 : 0);
		emit(&o, "# HELP perfcached_cluster_thread_stalls_total times "
			"the cluster thread was found stalled\n"
			"# TYPE perfcached_cluster_thread_stalls_total counter\n"
			"perfcached_cluster_thread_stalls_total %llu\n",
			cs.apply_stalls);
		emit(&o, "# HELP perfcached_cluster_thread_stall_max_ms the "
			"longest stall seen\n"
			"# TYPE perfcached_cluster_thread_stall_max_ms gauge\n"
			"perfcached_cluster_thread_stall_max_ms %llu\n",
			cs.apply_stall_ms_max);
		/* the negative cache is direct-mapped: a displaced TOMBSTONE no longer guards its key
		 * against a copy of the deleted record still crossing on the wire */
		emit(&o, "# HELP perfcached_cluster_neg_displaced_total live "
			"negative-cache entries overwritten by another key\n"
			"# TYPE perfcached_cluster_neg_displaced_total counter\n"
			"perfcached_cluster_neg_displaced_total %llu\n",
			cs.neg_displaced);
		emit(&o, "# HELP perfcached_cluster_tomb_displaced_total live "
			"delete tombstones overwritten by another key before they "
			"expired\n"
			"# TYPE perfcached_cluster_tomb_displaced_total counter\n"
			"perfcached_cluster_tomb_displaced_total %llu\n",
			cs.tomb_displaced);
		{
			unsigned long long mf, mu, mr;

			pc_mget_stats(0, &mf, &mu, &mr);
			emit(&o, "# HELP perfcached_cluster_mget_fanout_total mgets "
				"that waited on lookups of keys on other nodes\n"
				"# TYPE perfcached_cluster_mget_fanout_total counter\n"
				"perfcached_cluster_mget_fanout_total %llu\n"
				"# HELP perfcached_cluster_mget_unanswered_total of "
				"them, mgets with a key whose lookup did not answer "
				"in time\n"
				"# TYPE perfcached_cluster_mget_unanswered_total counter\n"
				"perfcached_cluster_mget_unanswered_total %llu\n"
				"# HELP perfcached_cluster_mget_refused_total mgets "
				"refused: over 1000 remote lookups, or the pending "
				"table at its reserve\n"
				"# TYPE perfcached_cluster_mget_refused_total counter\n"
				"perfcached_cluster_mget_refused_total %llu\n",
				mf, mu, mr);
		}
		{
			struct clretain_stats rt;
			struct timespec ts;

			clock_gettime(CLOCK_MONOTONIC, &ts);
			clretain_get_stats(&rt, (unsigned int)ts.tv_sec);
			/* deletes AND expiries (an eager collection's reaped keys), and the expiries apart */
			emit(&o, "# HELP perfcached_cluster_tombstones_retained deletes "
				"and expiries remembered past the crossing window, so a "
				"partition healing inside tombstone_retain_s cannot undo "
				"them\n"
				"# TYPE perfcached_cluster_tombstones_retained gauge\n"
				"perfcached_cluster_tombstones_retained %llu\n"
				"# HELP perfcached_cluster_tombstones_retained_expiries of "
				"them, keys an eager collection expired\n"
				"# TYPE perfcached_cluster_tombstones_retained_expiries gauge\n"
				"perfcached_cluster_tombstones_retained_expiries %llu\n"
				"# HELP perfcached_cluster_tombstones_retained_bytes what "
				"they cost, outside the arena\n"
				"# TYPE perfcached_cluster_tombstones_retained_bytes gauge\n"
				"perfcached_cluster_tombstones_retained_bytes %llu\n"
				"# HELP perfcached_cluster_tombstones_dropped_early_total "
				"retained deletes and expiries the cap evicted before "
				"tombstone_retain_s - a partition longer than what is left "
				"may resurrect\n"
				"# TYPE perfcached_cluster_tombstones_dropped_early_total counter\n"
				"perfcached_cluster_tombstones_dropped_early_total %llu\n"
				"# HELP perfcached_cluster_tombstones_dropped_early_expiries_total "
				"of them, expiries\n"
				"# TYPE perfcached_cluster_tombstones_dropped_early_expiries_total counter\n"
				"perfcached_cluster_tombstones_dropped_early_expiries_total %llu\n"
				"# HELP perfcached_cluster_tombstones_replayed_total deletes "
				"replayed to peers that came back having missed them\n"
				"# TYPE perfcached_cluster_tombstones_replayed_total counter\n"
				"perfcached_cluster_tombstones_replayed_total %llu\n",
				rt.entries, rt.expiries, rt.bytes, rt.dropped_early,
				rt.dropped_early_expiries, pc_cluster_tomb_catchup_sent());
		}
		/* expected on EVERY node after a whole-fleet outage (nothing was deleted), never after an
		 * ordinary rejoin */
		emit(&o, "# HELP perfcached_cluster_reconcile_skipped the "
			"reconcile was skipped: no peer was up while this node "
			"was down\n"
			"# TYPE perfcached_cluster_reconcile_skipped gauge\n"
			"perfcached_cluster_reconcile_skipped %d\n",
			cs.reconcile_skipped ? 1 : 0);
		emit(&o, "# HELP perfcached_cluster_restart_safe 1 when a restart "
			"of this node now would find a reconcile witness (a peer up "
			"long enough to have seen the outage)\n"
			"# TYPE perfcached_cluster_restart_safe gauge\n"
			"perfcached_cluster_restart_safe %d\n"
			"# HELP perfcached_cluster_restart_witnesses live peers up "
			"long enough to witness a restart of this node\n"
			"# TYPE perfcached_cluster_restart_witnesses gauge\n"
			"perfcached_cluster_restart_witnesses %d\n",
			cs.restart_safe ? 1 : 0, cs.restart_witnesses);
		/* non-zero epoch_refused is expected during a rolling upgrade; after it, a node was missed
		 * and is not in the fleet */
		emit(&o, "# HELP perfcached_cluster_wire_epoch the cluster wire "
			"contract this build speaks\n"
			"# TYPE perfcached_cluster_wire_epoch gauge\n"
			"perfcached_cluster_wire_epoch %d\n", pc_cluster_epoch());
		emit(&o, "# HELP perfcached_cluster_epoch_refused_total peer "
			"datagrams refused for speaking another wire epoch\n"
			"# TYPE perfcached_cluster_epoch_refused_total counter\n"
			"perfcached_cluster_epoch_refused_total %llu\n",
			cs.epoch_refused);
		/* replica lag: a node falling behind looks healthy from every other angle, so alert here;
		 * the per-second gauges are the daemon's 1 Hz readings, against the real elapsed tick */
		emit(&o, "# HELP perfcached_cluster_rx_applied_total replica records applied\n"
			"# TYPE perfcached_cluster_rx_applied_total counter\n"
			"perfcached_cluster_rx_applied_total %llu\n", cs.rx_applied);
		emit(&o, "# HELP perfcached_cluster_rx_applied_per_second replica records applied per second\n"
			"# TYPE perfcached_cluster_rx_applied_per_second gauge\n"
			"perfcached_cluster_rx_applied_per_second %u\n", cs.rx_applied_ps);
		emit(&o, "# HELP perfcached_cluster_rx_older_per_second replica copies refused as older per second\n"
			"# TYPE perfcached_cluster_rx_older_per_second gauge\n"
			"perfcached_cluster_rx_older_per_second %u\n", cs.rx_older_ps);
		/* the sweep and reconcile clocks - the numbers that say
		 * when the full-keyspace walks have become a cost */
		emit(&o, "# HELP perfcached_cluster_repl_sweep_ms wall time of the last completed eager repair cycle\n"
			"# TYPE perfcached_cluster_repl_sweep_ms gauge\n"
			"perfcached_cluster_repl_sweep_ms %llu\n", cs.repl_sweep_ms);
		emit(&o, "# HELP perfcached_cluster_repl_sweep_scanned records the last repair cycle walked\n"
			"# TYPE perfcached_cluster_repl_sweep_scanned gauge\n"
			"perfcached_cluster_repl_sweep_scanned %llu\n", cs.repl_sweep_scanned);
		emit(&o, "# HELP perfcached_cluster_repl_sweep_sent records the last repair cycle sent\n"
			"# TYPE perfcached_cluster_repl_sweep_sent gauge\n"
			"perfcached_cluster_repl_sweep_sent %llu\n", cs.repl_sweep_sent);
		emit(&o, "# HELP perfcached_cluster_repl_sweep_cycles_total completed repair cycles\n"
			"# TYPE perfcached_cluster_repl_sweep_cycles_total counter\n"
			"perfcached_cluster_repl_sweep_cycles_total %llu\n", cs.repl_sweep_cycles);
		emit(&o, "# HELP perfcached_cluster_reconcile_ms wall time of the last completed post-restart reconcile pass, first probe to last\n"
			"# TYPE perfcached_cluster_reconcile_ms gauge\n"
			"perfcached_cluster_reconcile_ms %llu\n", cs.reconcile_ms);
		emit(&o, "# HELP perfcached_cluster_reconcile_pending reconcile probes issued and not yet answered\n"
			"# TYPE perfcached_cluster_reconcile_pending gauge\n"
			"perfcached_cluster_reconcile_pending %llu\n", cs.reconcile_pending);
		emit(&o, "# HELP perfcached_cluster_reconcile_open 1 while this node's post-restart reconcile pass is open\n"
			"# TYPE perfcached_cluster_reconcile_open gauge\n"
			"perfcached_cluster_reconcile_open %d\n", cs.reconcile_open);
		emit(&o, "# HELP perfcached_cluster_reconcile_fast 1 when the last pass was ended by a witness's replay of the deletes since this node's snapshot\n"
			"# TYPE perfcached_cluster_reconcile_fast gauge\n"
			"perfcached_cluster_reconcile_fast %d\n", cs.reconcile_fast);
		emit(&o, "# HELP perfcached_cluster_reconcile_fast_served_total fast-path replays this node completed for returning peers\n"
			"# TYPE perfcached_cluster_reconcile_fast_served_total counter\n"
			"perfcached_cluster_reconcile_fast_served_total %llu\n", cs.reconcile_fast_served);
		emit(&o, "# HELP perfcached_cluster_reconcile_fast_refused_total fast-path requests this node could not vouch for\n"
			"# TYPE perfcached_cluster_reconcile_fast_refused_total counter\n"
			"perfcached_cluster_reconcile_fast_refused_total %llu\n", cs.reconcile_fast_refused);
		emit(&o, "# HELP perfcached_cluster_reconcile_budget reconcile probes allowed a second now\n"
			"# TYPE perfcached_cluster_reconcile_budget gauge\n"
			"perfcached_cluster_reconcile_budget %d\n", cs.reconcile_budget);
		emit(&o, "# HELP perfcached_cluster_reconcile_walked keys the open pass's walk has visited\n"
			"# TYPE perfcached_cluster_reconcile_walked gauge\n"
			"perfcached_cluster_reconcile_walked %llu\n", cs.reconcile_walked);
		emit(&o, "# HELP perfcached_cluster_reconcile_walk_total keys the eager collections held when the walk began\n"
			"# TYPE perfcached_cluster_reconcile_walk_total gauge\n"
			"perfcached_cluster_reconcile_walk_total %llu\n", cs.reconcile_walk_total);
		emit(&o, "# HELP perfcached_cluster_reconcile_rate keys the walk visits a second, over the last minute\n"
			"# TYPE perfcached_cluster_reconcile_rate gauge\n"
			"perfcached_cluster_reconcile_rate %llu\n", cs.reconcile_rate);
		emit(&o, "# HELP perfcached_cluster_reconcile_eta_seconds seconds left in the walk at its current rate, -1 when not known\n"
			"# TYPE perfcached_cluster_reconcile_eta_seconds gauge\n"
			"perfcached_cluster_reconcile_eta_seconds %lld\n", cs.reconcile_eta_s);
		emit(&o, "# HELP perfcached_cluster_replicas_short replicas minus live members, 0 when met\n"
			"# TYPE perfcached_cluster_replicas_short gauge\n"
			"perfcached_cluster_replicas_short %d\n", pc_cluster_replicas_short());
		emit(&o, "# HELP perfcached_cluster_rx_drops_total datagrams the receive buffers could not hold\n"
			"# TYPE perfcached_cluster_rx_drops_total counter\n"
			"perfcached_cluster_rx_drops_total %llu\n", cs.rx_drops);
		emit(&o, "# HELP perfcached_cluster_rx_drops_per_second datagrams dropped per second\n"
			"# TYPE perfcached_cluster_rx_drops_per_second gauge\n"
			"perfcached_cluster_rx_drops_per_second %u\n", cs.rx_drops_ps);
		emit(&o, "# HELP perfcached_cluster_rx_queue_bytes bytes waiting in the cluster receive queues\n"
			"# TYPE perfcached_cluster_rx_queue_bytes gauge\n"
			"perfcached_cluster_rx_queue_bytes %u\n", cs.rx_queue);
		emit(&o, "# HELP perfcached_cluster_rx_rcvbuf_bytes the effective receive buffer\n"
			"# TYPE perfcached_cluster_rx_rcvbuf_bytes gauge\n"
			"perfcached_cluster_rx_rcvbuf_bytes %u\n", cs.rx_rcvbuf);
	}

	/* the link under the node's address, over the last minute */
	{
		struct hostlink hl;
		char dev[160];

		if (pc_alerts_link(&hl)) {
			pc_prom_label(hl.phys, dev, sizeof dev);
			emit(&o, "# HELP perfcached_link_bytes_per_second the link's bytes a second over the last minute\n"
				"# TYPE perfcached_link_bytes_per_second gauge\n"
				"perfcached_link_bytes_per_second{device=\"%s\",direction=\"rx\"} %lld\n"
				"perfcached_link_bytes_per_second{device=\"%s\",direction=\"tx\"} %lld\n",
				dev, hl.rx_bps, dev, hl.tx_bps);
			emit(&o, "# HELP perfcached_link_drops_per_second the link's dropped and missed packets a second\n"
				"# TYPE perfcached_link_drops_per_second gauge\n"
				"perfcached_link_drops_per_second{device=\"%s\"} %lld\n", dev, hl.drops_ps);
			if (hl.speed_mbps > 0)
				emit(&o, "# HELP perfcached_link_speed_mbps the link's speed\n"
					"# TYPE perfcached_link_speed_mbps gauge\n"
					"perfcached_link_speed_mbps{device=\"%s\"} %d\n", dev, hl.speed_mbps);
		}
	}
	/* the alerts raised now, by level - a dashboard alerts on
	 * these without reading the mail - and what the mailer did */
	{
		struct pc_mail_stats ms;
		unsigned long long rin, rout, rdrop;
		int aw, ac;

		pc_alerts_metrics(&rin, &rout, &rdrop, &aw, &ac);
		emit(&o, "# HELP perfcached_alerts_active the node's alerts raised now\n"
			"# TYPE perfcached_alerts_active gauge\n"
			"perfcached_alerts_active{level=\"warning\"} %d\n"
			"perfcached_alerts_active{level=\"critical\"} %d\n", aw, ac);
		pc_mail_get_stats(&ms);
		emit(&o, "# HELP perfcached_mail_ready 1 when this node can send mail itself\n"
			"# TYPE perfcached_mail_ready gauge\n"
			"perfcached_mail_ready %d\n", pc_mail_ready());
		emit(&o, "# HELP perfcached_mail_sent_total mails the SMTP server accepted\n"
			"# TYPE perfcached_mail_sent_total counter\n"
			"perfcached_mail_sent_total %llu\n", ms.sent_total);
		emit(&o, "# HELP perfcached_mail_failed_total mails refused or not delivered\n"
			"# TYPE perfcached_mail_failed_total counter\n"
			"perfcached_mail_failed_total %llu\n", ms.failed_total);
		emit(&o, "# HELP perfcached_mail_dropped_total mails dropped, the queue full\n"
			"# TYPE perfcached_mail_dropped_total counter\n"
			"perfcached_mail_dropped_total %llu\n", ms.dropped_total);
		emit(&o, "# HELP perfcached_alert_relays_total alerts relayed between nodes\n"
			"# TYPE perfcached_alert_relays_total counter\n"
			"perfcached_alert_relays_total{direction=\"in\"} %llu\n"
			"perfcached_alert_relays_total{direction=\"out\"} %llu\n"
			"perfcached_alert_relays_total{direction=\"dropped\"} %llu\n",
			rin, rout, rdrop);
	}

	/* system calls against the work they moved */
	{
		static const char *const plane[PC_UDP_N] = { "cluster", "relay" };
		struct pc_iostat io;
		int u;

		pc_iostat_get(&io, 0);
		emit(&o, "# HELP perfcached_io_backend_info the workers' I/O backend: configured, running, buffers\n"
			"# TYPE perfcached_io_backend_info gauge\n"
			"perfcached_io_backend_info{configured=\"%s\",active=\"%s\",buffers=\"%s\"} 1\n",
			pc_io_backend_name(pc_io_backend.configured),
			pc_io_backend_name(pc_io_backend.active),
			pc_ur_buf_tier_name(pc_io_backend.buf_tier));
		emit(&o, "# HELP perfcached_io_busy_poll_workers workers busy polling (S363; busy_poll_us, 0 = off)\n"
			"# TYPE perfcached_io_busy_poll_workers gauge\n"
			"perfcached_io_busy_poll_workers{us=\"%d\"} %d\n",
			pc_io_backend.bp_us,
			__atomic_load_n(&pc_io_backend.bp_workers, __ATOMIC_RELAXED));
		emit(&o, "# HELP perfcached_io_epoll_waits_total the workers' epoll waits\n"
			"# TYPE perfcached_io_epoll_waits_total counter\n"
			"perfcached_io_epoll_waits_total %llu\n", io.ep_waits);
		emit(&o, "# HELP perfcached_io_epoll_events_total events those waits returned\n"
			"# TYPE perfcached_io_epoll_events_total counter\n"
			"perfcached_io_epoll_events_total %llu\n", io.ep_events);
		emit(&o, "# HELP perfcached_io_syscalls_total read() and write() calls on client sockets\n"
			"# TYPE perfcached_io_syscalls_total counter\n"
			"perfcached_io_syscalls_total{call=\"read\"} %llu\n"
			"perfcached_io_syscalls_total{call=\"write\"} %llu\n",
			io.reads, io.writes);
		emit(&o, "# HELP perfcached_io_uring_enters_total an io_uring worker's io_uring_enter() calls\n"
			"# TYPE perfcached_io_uring_enters_total counter\n"
			"perfcached_io_uring_enters_total %llu\n"
			"# HELP perfcached_io_uring_completions_total completions those workers reaped\n"
			"# TYPE perfcached_io_uring_completions_total counter\n"
			"perfcached_io_uring_completions_total %llu\n"
			"# HELP perfcached_io_uring_receives_total receives that brought client input (no system call each)\n"
			"# TYPE perfcached_io_uring_receives_total counter\n"
			"perfcached_io_uring_receives_total %llu\n"
			"# HELP perfcached_io_uring_sends_total sends that carried client output (no system call each)\n"
			"# TYPE perfcached_io_uring_sends_total counter\n"
			"perfcached_io_uring_sends_total %llu\n",
			io.ur_enters, io.ur_cqes, io.ur_recvs, io.ur_sends);
		{
			struct pc_out_pause_stats op;

			pc_conn_out_pause_stats(&op);
			emit(&o, "# HELP perfcached_clients_output_paused connections not served while their replies drain\n"
				"# TYPE perfcached_clients_output_paused gauge\n"
				"perfcached_clients_output_paused %llu\n"
				"# HELP perfcached_clients_output_pauses_total times a connection's replies outran its socket and it waited\n"
				"# TYPE perfcached_clients_output_pauses_total counter\n"
				"perfcached_clients_output_pauses_total %llu\n"
				"# HELP perfcached_clients_output_stall_kills_total connections closed for reading nothing within output_stall_s\n"
				"# TYPE perfcached_clients_output_stall_kills_total counter\n"
				"perfcached_clients_output_stall_kills_total %llu\n",
				op.paused_now, op.pauses, op.stall_kills);
		}
		/* per worker, whichever backend: which worker carries the load, and where a test sees a
		 * connection land (write() is not the only way out, so /proc's syscw cannot say) */
		emit(&o, "# HELP perfcached_io_worker_ops_total a worker's client I/O: in = read() calls or receive completions, out = write() calls or sends, wait = epoll waits or io_uring_enter() calls\n"
			"# TYPE perfcached_io_worker_ops_total counter\n");
		for (u = 0; u < pc_io_backend.workers; u++) {
			struct pc_iostat ws;

			pc_iostat_slot(1 + u, &ws);
			emit(&o, "perfcached_io_worker_ops_total{worker=\"%d\",op=\"in\"} %llu\n"
				"perfcached_io_worker_ops_total{worker=\"%d\",op=\"out\"} %llu\n"
				"perfcached_io_worker_ops_total{worker=\"%d\",op=\"wait\"} %llu\n",
				u, ws.reads + ws.ur_recvs, u, ws.writes + ws.ur_sends,
				u, ws.ep_waits + ws.ur_enters);
		}
		/* a worker's time outside its wait; rate() over it is the
		 * busy share the page and the epoll-busy alert read */
		emit(&o, "# HELP perfcached_io_worker_busy_seconds_total a worker's time outside its wait (epoll_wait or io_uring_enter - which also submits the sends)\n"
			"# TYPE perfcached_io_worker_busy_seconds_total counter\n");
		for (u = 0; u < pc_io_backend.workers; u++) {
			unsigned long long bns, wns;

			pc_iobusy_ns(u, &bns, &wns);
			emit(&o, "perfcached_io_worker_busy_seconds_total{worker=\"%d\"} %.3f\n",
				u, (double)bns / 1e9);
		}
		emit(&o, "# HELP perfcached_udp_syscalls_total UDP send and receive system calls\n"
			"# TYPE perfcached_udp_syscalls_total counter\n");
		for (u = 0; u < PC_UDP_N; u++)
			emit(&o, "perfcached_udp_syscalls_total{plane=\"%s\",dir=\"tx\"} %llu\n"
				"perfcached_udp_syscalls_total{plane=\"%s\",dir=\"rx\"} %llu\n",
				plane[u], io.tx_calls[u], plane[u], io.rx_calls[u]);
		emit(&o, "# HELP perfcached_udp_datagrams_total UDP datagrams those calls moved\n"
			"# TYPE perfcached_udp_datagrams_total counter\n");
		for (u = 0; u < PC_UDP_N; u++)
			emit(&o, "perfcached_udp_datagrams_total{plane=\"%s\",dir=\"tx\"} %llu\n"
				"perfcached_udp_datagrams_total{plane=\"%s\",dir=\"rx\"} %llu\n",
				plane[u], io.tx_dgrams[u], plane[u], io.rx_dgrams[u]);
	}

	if (o.oom) {
		free(o.b);
		return NULL;
	}
	o.b[o.len] = 0;                        /* emit leaves room for it */
	*len = o.len;
	return o.b;
}

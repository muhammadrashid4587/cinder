/* cinder: a Redis-compatible in-memory key-value store in C.
 *
 * Single-threaded, epoll-based event loop for commands, plus a small
 * worker thread pool that runs background saves (BGSAVE) off the
 * loop. String values with TTLs, approximate LRU eviction, an
 * append-only file for durability, and RDB-style snapshots (SAVE)
 * that are reloaded on startup.
 * Speaks RESP so real redis clients (redis-cli, redis-benchmark, and
 * any RESP client library) work against it.
 */
#define _GNU_SOURCE
#include <arpa/inet.h>
#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <getopt.h>
#include <limits.h>
#include <math.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#include "aof.h"
#include "rdb.h"
#include "resp.h"
#include "store.h"
#include "threadpool.h"

#define CINDER_VERSION "0.194.0"
#define INBUF_CAP 65536

static Store *g_store;
static int g_port = 6379; /* listening port, for CONFIG GET port */
static char g_data_dir[1024] = "./data"; /* --data-dir, CONFIG GET dir */
static char g_rdb_path[1024];
static char g_repl_state_path[1024]; /* data dir + "/replication.state" */
static char g_repl_backlog_path[1024]; /* data dir + "/repl-backlog" */
static long long g_start_ms;
static long long g_commands_processed;
/* INFO's connection/network counters, as in Redis:
   total_connections_received counts sockets accept() took off
   the listener (the outbound replication link is dialed, not
   received, so it never counts); total_net_input_bytes /
   total_net_output_bytes count bytes actually read from /
   written to client sockets -- normal clients, replica
   connections, and this node's link to its primary alike, the
   same set Redis counts. MIGRATE's outbound socket is not a
   client and counts for neither, as in Redis. All three are
   cumulative statistics: CONFIG RESETSTAT zeroes them. */
static long long g_connections_received;
/* INFO stats' concurrent_connections_peak, as in Redis: the
   high-water mark of the connected-client count INFO clients
   reports as connected_clients -- normal clients only, replica
   connections and this node's outbound link to its primary
   excluded, a connection already marked dead awaiting the
   sweep no longer counted (see connected_clients_count).
   Updated where a normal client can raise that count: in the
   accept loop, right after the new connection joins the table,
   so a client that connects and disconnects between two INFO
   calls still moves the peak, and a connection that later
   becomes a replica (SYNC/PSYNC) was a normal client when it
   was accepted and counts then, though it drops out of
   connected_clients once marked a replica. The outbound
   replication link is dialed, not accepted, and never counts.
   CONFIG RESETSTAT resets it to the connected-client count at
   the reset, as in Redis, not to 0: the clients still connected
   are the peak of the new window until more arrive. */
static long long g_concurrent_connections_peak;
static long long g_net_input_bytes;
static long long g_net_output_bytes;
/* INFO stats' total_net_repl_input_bytes /
   total_net_repl_output_bytes, as in Redis: the
   replication share of the net byte counters above, counted
   at the same read()/write() sites and only for bytes that
   actually transferred, so each is always a subset of its
   total. A socket counts while it is a replication socket
   at the moment of transfer -- a replica connection on the
   primary (is_replica) or this node's outbound link to its
   primary (is_repl_link); a normal client's bytes count in
   the totals only, and MIGRATE's outbound socket, not a
   client, counts in neither pair. The flag-at-transfer
   boundary draws the handshake line: on the primary the
   SYNC/PSYNC request (and any AUTH ahead of it) is read
   while the connection is still a normal client, so it is
   not replication input, while everything written back
   once it is marked a replica -- the +FULLRESYNC/+CONTINUE
   line, the full-sync dump or backlog replay, the live
   stream, and the +PONG or read-only error answering a
   replica's PING -- is replication output, as is a PING
   read from the replica after that. On the replica the
   link is a replication socket from creation, so the AUTH
   (when --masterauth is set) and PSYNC request written on
   it are replication output and the +OK, sync markers,
   dump, backlog replay, and live stream read back are
   replication input; replies to streamed commands are
   discarded and never written, so they add no output. A
   chained replica counts both sides independently: input
   on its link to its primary, output to its own replicas.
   Cumulative statistics: CONFIG RESETSTAT zeroes both
   with the totals they are subsets of. */
static long long g_net_repl_input_bytes;
static long long g_net_repl_output_bytes;
/* INFO stats' read/write counters, as in Redis:
   total_reads_processed / total_writes_processed count read and
   write *events* on client sockets, not read/write commands --
   one event per read()/write() that transferred bytes, over the
   same socket set as the net byte counters above (normal
   clients, replica connections, and this node's link to its
   primary; MIGRATE's outbound socket is not a client and counts
   for neither). So a pipeline that arrives in one read and is
   answered in one batch write is one of each however many
   commands it carries, a command arriving in two chunks is two
   reads, and a reply the socket takes in pieces is a write per
   piece. A read/write attempt that transfers nothing (EAGAIN, a
   peer that closed) is not an event cinder processed and counts
   nothing. Cumulative statistics: CONFIG RESETSTAT zeroes both,
   its own request read counted away with the rest and its +OK
   the first write after it, so an INFO stats right after reads
   1/1 -- its own request, and that +OK. */
static long long g_reads_processed;
static long long g_writes_processed;
/* INFO stats' eventloop_cycles, as in Redis: turns of the
   event loop, counted in main() where the epoll loop turns --
   one per epoll_wait that returns, timeout turns included, so
   an idle server still advances it (the wait times out every
   100 ms for the periodic checks, about ten cycles a second
   with no traffic at all) and a busy one counts a cycle per
   batch of ready sockets, however many commands the batch
   carries. A wait interrupted by a signal (EINTR) turns
   nothing and counts nothing. The asking INFO's own cycle is
   already counted, since the wait that delivered its request
   returned before it ran. Cumulative statistic: CONFIG
   RESETSTAT zeroes it, its own cycle counted away with the
   rest, so an INFO right after reads at least 1 -- its own
   cycle -- plus any idle timeout turns since the reset. */
static long long g_eventloop_cycles;
/* INFO stats' eventloop_duration_sum, as in Redis: the
   processing time of the loop's turns, in microseconds,
   summed over completed cycles. A cycle starts where
   eventloop_cycles counts it (epoll_wait returning) and
   closes just before the next epoll_wait, so the sum
   covers handling the events a wait returned, the sweep
   and periodic work at the end of the turn, and the
   housekeeping at the top of the next -- everything the
   loop does except block in epoll_wait, whose idle time
   is not processing and counts nothing. A cycle still in
   progress is not in the sum yet, so the asking INFO sees
   completed cycles only (its own cycle is counted in
   eventloop_cycles but its duration lands when it
   closes). g_eventloop_cycle_start_us is the monotonic
   start of the cycle in progress, 0 between cycles.
   Cumulative statistic: CONFIG RESETSTAT zeroes the sum
   and restarts the in-progress cycle's clock at the
   reset, so only the post-reset remainder of that cycle
   is added when it closes. */
static long long g_eventloop_duration_sum;
static long long g_eventloop_cycle_start_us;
/* INFO stats' eventloop_duration_cmd_sum, as in Redis: the
   command-execution share of the loop's processing time, in
   microseconds. dispatch() adds each dispatched command's
   execution time -- the same timing point commandstats uses,
   so a queued command lands at EXEC, a replicated command
   counts on the replica, and AOF replay counts nothing.
   Commands handled outside dispatch (the per-client family,
   transaction control, a blocking command's wait) are not
   dispatched execution and add nothing, the boundary
   commandstats draws; an unknown name does run through
   dispatch and adds its (tiny) time, though it gets no
   commandstats line. The recorder runs after dispatch, so
   the asking INFO is not in its own reply; it lands from
   the next INFO on, as with commandstats. Cumulative
   statistic: CONFIG RESETSTAT zeroes it, and the reset
   call's own execution then restarts it, as CONFIG's
   commandstats line restarts at the reset call. */
static long long g_eventloop_duration_cmd_sum;
static long long monotonic_us(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}
/* INFO stats' replication-sync counters, as in Redis:
   sync_full counts full syncs served to a replica connection
   (SYNC, PSYNC ? -1 asking for one outright, and a PSYNC whose
   partial resync was refused and fell back to a full sync);
   sync_partial_ok counts PSYNCs answered +CONTINUE from the
   backlog; sync_partial_err counts PSYNCs that named a run id
   other than "?" and were refused a partial resync -- an unknown
   run id, an offset no longer (or not yet) in the backlog, or an
   unparseable offset -- each of which also counts in sync_full,
   since the replica is then full-synced. PSYNC ? -1 is an
   explicit full-sync request, not a refused partial, so it adds
   to sync_full only. Counted where SYNC/PSYNC decide, on the
   primary serving the sync; a malformed SYNC/PSYNC (wrong arity)
   and one refused at the NOAUTH gate serve no sync and count
   nothing. Cumulative statistics: CONFIG RESETSTAT zeroes all
   three. */
static long long g_sync_full;
static long long g_sync_partial_ok;
static long long g_sync_partial_err;
/* INFO stats' total_error_replies, as in Redis: dispatched
   commands whose reply was a top-level error, counted in
   dispatch() at the same point errorstats records the reply's
   wire code (see the LATENCY section above dispatch_inner), so
   the two agree -- a queued command counts at EXEC, a
   replicated command counts on the replica, an unknown name
   counts under its ERR, and AOF replay never counts. Errors
   answered outside dispatch (the NOAUTH gate, AUTH's
   WRONGPASS, HELLO's NOPROTO, a blocking client's UNBLOCKED)
   count nothing, the same boundary errorstats and
   commandstats draw; successes and array replies holding
   error elements a handler built itself count nothing either.
   It is a plain counter, not a sum over the errorstats table,
   so an error whose code found that table full still counts
   here. Cumulative statistic: CONFIG RESETSTAT zeroes it. */
static long long g_error_replies;
/* INFO stats' unexpected_error_replies, as in Redis: the subset
   of total_error_replies whose error came from a command no
   client asked this node to run -- in Redis, errors from an AOF
   load or from replication, a streamed command that should have
   applied cleanly because it succeeded on the primary. Cinder
   counts the replication half at the same dispatch point
   total_error_replies uses: a dispatched top-level error while
   g_applying_replication is set (a live streamed command, or a
   full-sync dump command arriving over the link), so it is
   always a subset of the total. A normal client's error -- a
   queued command's at EXEC, an unknown name, a WRONGTYPE -- is
   expected and counts in the total only, and errors answered
   outside dispatch count in neither, the boundary
   total_error_replies already draws. AOF replay keeps that
   boundary too: replay is not a reply to anyone and counts in
   neither counter here, where Redis also counts its AOF-load
   errors as unexpected. Cumulative statistic: CONFIG RESETSTAT
   zeroes it with the total. */
static long long g_unexpected_error_replies;
/* INFO stats' dump_payload_sanitizations, as in Redis: DUMP
   payloads put through the deep whole-payload validation RESTORE
   already does -- parsed strict into a scratch store and adopted
   only when the parse is exact (see rdb_restore). Cinder always
   validates that way, with no sanitize-dump-payload config to
   skip it, but the counter follows Redis's default
   (sanitize-dump-payload clients): only a payload a client asked
   this node to restore counts, so a RESTORE streamed from the
   primary or replayed from the AOF is validated the same way and
   counts nothing, the boundary the other cumulative counters
   draw for replay. A payload that reaches the parse counts
   whether it is adopted or refused as Bad data format -- the
   sanitization ran either way -- while one refused before the
   parse (BUSYKEY, which is checked before the payload is looked
   at, malformed hex, a wrong version or checksum, or a RESTORE
   refused on its arguments) counts nothing, and DUMP itself,
   which only serializes, counts nothing. A queued RESTORE counts
   at EXEC, and a MIGRATE destination counts the RESTORE it
   receives as the client request it is. Cumulative statistic:
   CONFIG RESETSTAT zeroes it. */
static long long g_dump_payload_sanitizations;
/* INFO stats' instantaneous rates, as in Redis:
   instantaneous_ops_per_sec sampled from
   total_commands_processed, instantaneous_input_kbps /
   instantaneous_output_kbps sampled the same way from
   total_net_input_bytes / total_net_output_bytes, and
   instantaneous_input_repl_kbps /
   instantaneous_output_repl_kbps sampled the same way from
   total_net_repl_input_bytes / total_net_repl_output_bytes,
   the replication share of those totals, so each repl rate
   is the sampled counterpart of a counter that is itself a
   subset of its total (all reported in kilobytes per
   second, bytes / 1024, with Redis's two decimals) -- rates
   over a short window, not cumulative counters. One sample
   (time, command count, input bytes, output bytes, repl
   input bytes, repl output bytes) is recorded where
   commands are counted, at most once every 100 ms, into a
   16-entry ring -- Redis's own
   sampling shape (its cron samples the counters into 16-entry
   rings). A reported rate is the counter's growth since the
   oldest sample still inside the last 1.6 s, divided by that
   sample's age, with the current counter as the endpoint, so
   a burst shows at the next INFO rather than at the next
   sample: for input that endpoint includes the asking INFO's
   own request bytes, for output it does not include its reply
   (counted when written, not when composed), the same
   boundary the cumulative counters draw; the asking INFO is
   a normal client, so its own bytes move neither repl rate's
   endpoint. Normal client traffic alone therefore leaves
   both repl rates at 0 while the total rates rise, a
   primary's streamed writes are its output repl rate, and a
   replica's are its input repl rate. The rates read 0
   until the window spans 100 ms (a rate over a shorter span
   would be noise, as at startup or right after a reset) and
   decay back to 0 once every sample has aged out of the
   window, so an idle server reports 0 however busy it was
   before. Whatever the sampled counters count, these count:
   replicated commands and replication-link bytes included,
   AOF replay not, since replay bumps no counter. CONFIG
   RESETSTAT clears the sample window with the counters it
   samples, as in Redis, so the next INFO reads 0. */
#define OPS_SAMPLE_COUNT 16
#define OPS_SAMPLE_INTERVAL_MS 100
#define OPS_SAMPLE_WINDOW_MS 1600
static struct {
    long long ms;
    long long commands;
    long long input_bytes;
    long long output_bytes;
    long long repl_input_bytes;
    long long repl_output_bytes;
} g_ops_samples[OPS_SAMPLE_COUNT];
static int g_ops_sample_next; /* ring write position */
static int g_ops_sample_len;  /* entries in use, <= OPS_SAMPLE_COUNT */

static void ops_sample(long long now)
{
    if (g_ops_sample_len > 0) {
        int last = (g_ops_sample_next + OPS_SAMPLE_COUNT - 1) %
                   OPS_SAMPLE_COUNT;
        if (now - g_ops_samples[last].ms < OPS_SAMPLE_INTERVAL_MS)
            return;
    }
    g_ops_samples[g_ops_sample_next].ms = now;
    g_ops_samples[g_ops_sample_next].commands = g_commands_processed;
    g_ops_samples[g_ops_sample_next].input_bytes = g_net_input_bytes;
    g_ops_samples[g_ops_sample_next].output_bytes = g_net_output_bytes;
    g_ops_samples[g_ops_sample_next].repl_input_bytes =
        g_net_repl_input_bytes;
    g_ops_samples[g_ops_sample_next].repl_output_bytes =
        g_net_repl_output_bytes;
    g_ops_sample_next =
        (g_ops_sample_next + 1) % OPS_SAMPLE_COUNT;
    if (g_ops_sample_len < OPS_SAMPLE_COUNT) g_ops_sample_len++;
}

/* Counter growth per second since the oldest sample still
   inside the window, walking the ring from its oldest entry
   forward; 0 until the window spans the sample interval and
   again once every sample has aged out. */
static double instantaneous_rate(long long now, long long current,
                                 int which)
{
    for (int i = 0; i < g_ops_sample_len; i++) {
        int idx = (g_ops_sample_next - g_ops_sample_len + i +
                   OPS_SAMPLE_COUNT) % OPS_SAMPLE_COUNT;
        long long age = now - g_ops_samples[idx].ms;
        if (age > OPS_SAMPLE_WINDOW_MS) continue;
        if (age < OPS_SAMPLE_INTERVAL_MS) return 0;
        long long then = which == 0 ? g_ops_samples[idx].commands
                         : which == 1
                             ? g_ops_samples[idx].input_bytes
                         : which == 2
                             ? g_ops_samples[idx].output_bytes
                         : which == 3
                             ? g_ops_samples[idx].repl_input_bytes
                             : g_ops_samples[idx].repl_output_bytes;
        long long delta = current - then;
        if (delta <= 0) return 0;
        return (double)delta * 1000.0 / (double)age;
    }
    return 0;
}

static long long instantaneous_ops_per_sec(long long now)
{
    return (long long)instantaneous_rate(now, g_commands_processed,
                                          0);
}

static double instantaneous_input_kbps(long long now)
{
    return instantaneous_rate(now, g_net_input_bytes, 1) / 1024.0;
}

static double instantaneous_output_kbps(long long now)
{
    return instantaneous_rate(now, g_net_output_bytes, 2) / 1024.0;
}

static double instantaneous_input_repl_kbps(long long now)
{
    return instantaneous_rate(now, g_net_repl_input_bytes, 3) /
           1024.0;
}

static double instantaneous_output_repl_kbps(long long now)
{
    return instantaneous_rate(now, g_net_repl_output_bytes, 4) /
           1024.0;
}

static void ops_samples_reset(void)
{
    g_ops_sample_next = 0;
    g_ops_sample_len = 0;
}
/* INFO stats' instantaneous_eventloop_cycles_per_sec and
   instantaneous_eventloop_duration_usec, as in Redis: the
   recent turn rate of the epoll loop and the recent average
   processing time of a turn, sampled from eventloop_cycles
   and eventloop_duration_sum the same way the rates above
   are sampled from their counters -- a 16-entry ring, at most one sample
   every 100 ms, the rate the counter's growth since the
   oldest sample still inside the last 1.6 s divided by that
   sample's age, with the current counter as the endpoint, so
   the asking INFO's own cycle is in it. Its ring is its own
   and it is fed where the loop turns, not where commands are
   counted: cycles advance on idle timeout turns with no
   command to sample at, and an idle server's rate is the
   timeout cadence (about ten a second), not 0 -- Redis
   samples this counter from its cron for the same reason.
   The rate reads 0 until the window spans 100 ms (at
   startup, or right after a reset); CONFIG RESETSTAT clears
   the ring with the counters it samples, as in Redis, so the
   next INFO reads 0 unless idle turns since the reset have
   already spanned the minimum window. The duration average
   reads the same ring: each sample also records
   eventloop_duration_sum, and the average is that sum's
   growth since the oldest sample still inside the window
   divided by eventloop_cycles' growth over the same span.
   Both endpoints sit at a cycle's start -- the sample is
   taken where the loop turns, the asking INFO runs inside
   its own cycle -- so at each end the cycle count includes
   a cycle whose duration is not in the sum yet, the offsets
   cancel, and the quotient is the mean processing time of
   the completed cycles between them, the blocked wait
   excluded as it is from the sum itself: an idle server
   averages its timeout turns' handling time, far under the
   100 ms wait, not the wait. It reads 0 on the same terms
   as the rate, and RESETSTAT clears it with the ring. */
static struct {
    long long ms;
    long long cycles;
    long long duration_sum;
} g_cycles_samples[OPS_SAMPLE_COUNT];
static int g_cycles_sample_next; /* ring write position */
static int g_cycles_sample_len;  /* entries in use */

static void cycles_sample(long long now)
{
    if (g_cycles_sample_len > 0) {
        int last = (g_cycles_sample_next + OPS_SAMPLE_COUNT - 1) %
                   OPS_SAMPLE_COUNT;
        if (now - g_cycles_samples[last].ms <
            OPS_SAMPLE_INTERVAL_MS)
            return;
    }
    g_cycles_samples[g_cycles_sample_next].ms = now;
    g_cycles_samples[g_cycles_sample_next].cycles =
        g_eventloop_cycles;
    g_cycles_samples[g_cycles_sample_next].duration_sum =
        g_eventloop_duration_sum;
    g_cycles_sample_next =
        (g_cycles_sample_next + 1) % OPS_SAMPLE_COUNT;
    if (g_cycles_sample_len < OPS_SAMPLE_COUNT)
        g_cycles_sample_len++;
}

static long long instantaneous_eventloop_cycles_per_sec(
    long long now)
{
    for (int i = 0; i < g_cycles_sample_len; i++) {
        int idx = (g_cycles_sample_next - g_cycles_sample_len +
                   i + OPS_SAMPLE_COUNT) % OPS_SAMPLE_COUNT;
        long long age = now - g_cycles_samples[idx].ms;
        if (age > OPS_SAMPLE_WINDOW_MS) continue;
        if (age < OPS_SAMPLE_INTERVAL_MS) return 0;
        long long delta =
            g_eventloop_cycles - g_cycles_samples[idx].cycles;
        if (delta <= 0) return 0;
        return delta * 1000 / age;
    }
    return 0;
}

static long long instantaneous_eventloop_duration_usec(
    long long now)
{
    for (int i = 0; i < g_cycles_sample_len; i++) {
        int idx = (g_cycles_sample_next - g_cycles_sample_len +
                   i + OPS_SAMPLE_COUNT) % OPS_SAMPLE_COUNT;
        long long age = now - g_cycles_samples[idx].ms;
        if (age > OPS_SAMPLE_WINDOW_MS) continue;
        if (age < OPS_SAMPLE_INTERVAL_MS) return 0;
        long long cycles =
            g_eventloop_cycles - g_cycles_samples[idx].cycles;
        long long duration = g_eventloop_duration_sum -
                             g_cycles_samples[idx].duration_sum;
        if (cycles <= 0 || duration <= 0) return 0;
        return duration / cycles;
    }
    return 0;
}

static void cycles_samples_reset(void)
{
    g_cycles_sample_next = 0;
    g_cycles_sample_len = 0;
}
static size_t g_max_entries; /* 0 = unlimited */
static int g_replaying;
static int g_applying_replication; /* dispatching a streamed command */
static char *g_requirepass; /* --requirepass: clients must AUTH first;
                               NULL (or an empty value) = no password,
                               every connection starts authenticated */
static char *g_masterauth;  /* --masterauth: password this node sends
                               as AUTH to its primary before PSYNC, for
                               a primary that itself has --requirepass */
/* CLIENT PAUSE state: commands from normal clients are held (left
   unexecuted in their input buffers, replies and all) until
   g_pause_until_ms, or until CLIENT UNPAUSE clears it early.
   g_pause_write_only is the WRITE mode: read-only and admin
   commands still run, writes wait. 0 = not paused.
   g_pause_resume_pending asks the event loop to re-present clients
   whose buffered commands were held, since their bytes are already
   in userspace and no epoll readiness will fire for them. */
static long long g_pause_until_ms;
static int g_pause_write_only;
static int g_pause_resume_pending;

/* Replication offsets and backlog. The primary counts every byte of
   the live write stream it forwards (g_master_repl_offset) under its
   run id (g_replid, fresh per process); a replica learns the primary's
   run id and offset from the +FULLRESYNC line and counts the stream
   bytes it applies (g_slave_repl_offset). The backlog is a ring buffer
   holding the most recent bytes of that stream (default the last
   1 MiB, --repl-backlog-size), so a PSYNC whose offset is still inside
   it gets a partial resync (+CONTINUE plus only the missed bytes)
   instead of a full sync. The backlog is persisted across a clean
   restart (see repl_backlog_save), so a primary restart does not by
   itself force every replica to full-sync. */
static char g_replid[41];
static long long g_master_repl_offset;
static char g_primary_replid[41];
static long long g_slave_repl_offset;
/* The backlog records the exact byte stream g_master_repl_offset
   counts, whether or not a replica is currently attached, so a replica
   that drops and reconnects can resume from any offset still inside
   it. g_backlog_start is the stream offset of the oldest byte held
   (g_backlog_head); bytes older than that have dropped off the front
   and can only be had with a full sync. */
static char *g_backlog;
static size_t g_backlog_cap = 1048576; /* 1 MiB default */
static size_t g_backlog_len;
static size_t g_backlog_head;
static long long g_backlog_start;
static int g_backlog_restored; /* 1 when this boot reloaded a persisted backlog */
static char g_master_host[256];
static long long g_master_port;
static volatile sig_atomic_t g_running = 1;

/* ---------- thread pool and background saves ----------
 * The event loop stays single-threaded for commands: the store is
 * never touched off it. The pool exists for work that is safe to
 * move, which today is exactly one job: BGSAVE. The loop serializes
 * the store to memory (a consistent picture, taken while the loop
 * owns the store), and a worker writes those bytes to dump.rdb
 * (temp file, fsync, rename) while the server keeps answering
 * commands. The worker touches only its own buffer and the snapshot
 * files; the only shared state is the small status block below,
 * guarded by g_bgsave_mu. */
static ThreadPool *g_pool;
static int g_nthreads = 1; /* worker threads; --threads, default 1 */
static pthread_mutex_t g_bgsave_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_bgsave_in_progress;
static long long g_bgsave_started_ms; /* epoch ms when the
    in-flight BGSAVE began (before serializing, the same clock
    rdb_last_bgsave_time_sec measures), 0 = none in flight.
    INFO stats' rdb_current_bgsave_time_sec is its age in whole
    seconds while a save runs, -1 when none does, as in Redis.
    Guarded by g_bgsave_mu with the rest of the save status. */
static int g_bgsave_last_status; /* 0 = none yet, 1 = ok, -1 = error */
static long long g_bgsave_last_ms; /* epoch ms of the last finished save, 0 = never */
static long long g_rdb_last_save_time; /* epoch seconds of the last
    *successful* SAVE/BGSAVE, 0 = none yet in this process. Unlike
    g_bgsave_last_ms, which records when the last background save
    finished either way, this only moves on a save that actually
    landed, matching real Redis `rdb_last_save_time`. */
static long long g_rdb_saves; /* INFO stats' rdb_saves, as in Redis:
    completed snapshot saves -- a SAVE that wrote dump.rdb, or a
    BGSAVE whose worker landed it -- since startup or the last
    CONFIG RESETSTAT, which zeroes it with the other cumulative
    statistics (last-save state itself is state and stands). A
    save that fails, a BGSAVE refused while one is in progress,
    and the snapshot a replica receives over the replication link
    (loaded, not saved here) count nothing. Guarded by
    g_bgsave_mu with the rest of the save status block, since the
    BGSAVE worker is one of the two places that increments it. */
static long long g_rdb_dirty; /* mutating commands propagated (to
    the AOF and replicas) in this process -- one per command that
    actually changed state, however many keys it touched, counted
    in propagate_command (and at XREADGROUP's two direct-append
    sites, which propagate without it). Reads, no-op writes (a
    refused SET NX, a DEL of a missing key), errors, and AOF
    replay / snapshot load at startup (already-persisted state
    being restored) count nothing; a write streamed from a
    primary counts here, as it does on a Redis replica. Only the
    event loop increments it. */
static long long g_rdb_last_bgsave_time_sec = -1; /* INFO stats'
    rdb_last_bgsave_time_sec, as in Redis: how long the last
    BGSAVE took, in whole seconds (serialize on the loop plus the
    worker's write, the span cinder's background save actually
    covers), -1 until a BGSAVE finishes in this process. A
    synchronous SAVE is not a background save and does not move
    it, and a BGSAVE that finishes either way records its
    duration -- last_bgsave_status says whether it landed. It is
    persistence state, not a statistic: CONFIG RESETSTAT leaves
    it standing. Guarded by g_bgsave_mu, since the BGSAVE worker
    installs it. */
static long long g_rdb_last_cow_size; /* INFO stats'
    rdb_last_cow_size, as in Redis: the byte size of the last
    BGSAVE's copy-on-write memory. Cinder does not fork, so the
    serialized snapshot buffer the worker writes is its
    counterpart, and this is that buffer's length, installed by
    the worker when it finishes either way --
    last_bgsave_status says whether it landed -- 0 until a
    BGSAVE finishes in this process. A synchronous SAVE writes
    straight to its temp file with no such buffer and does not
    move it, and neither does a snapshot received over the
    replication link. It is persistence state, not a statistic:
    CONFIG RESETSTAT leaves it standing. Guarded by
    g_bgsave_mu, since the BGSAVE worker installs it. */
static long long g_rdb_last_load_keys_expired; /* INFO stats'
    rdb_last_load_keys_expired, as in Redis: how many keys the
    snapshot load at startup dropped as already expired (their
    TTL had passed while the snapshot sat on disk, or a hash
    whose fields' expiries had all passed). Set once, by that
    load, before the event loop starts, and never moved again in
    this process: a SAVE or BGSAVE is not a load, the AOF replay
    that follows the load is not one either, and neither is the
    command stream a replica receives over the replication
    link. 0 when there was no snapshot to load. Persistence
    state, not a statistic: CONFIG RESETSTAT leaves it
    standing. Written before the loop starts and only read
    after, so it needs no mutex. */
static long long g_rdb_last_load_keys_loaded; /* INFO stats'
    rdb_last_load_keys_loaded, as in Redis: how many keys the
    snapshot load at startup actually restored (the loader's
    loaded count; a key dropped as already expired counts in
    rdb_last_load_keys_expired, never here, and on a malformed
    snapshot it is the keys restored before the bad record).
    Set once, by that load, before the event loop starts, and
    never moved again in this process: a SAVE or BGSAVE is not
    a load, the AOF replay that follows the load is not one
    either -- keys it restores or overwrites do not move this
    -- and neither is the command stream a replica receives
    over the replication link. 0 when there was no snapshot to
    load. Persistence state, not a statistic: CONFIG RESETSTAT
    leaves it standing. Written before the loop starts and
    only read after, so it needs no mutex. */
static long long g_rdb_dirty_at_last_save; /* g_rdb_dirty as of
    the last snapshot that actually landed: a SAVE captures the
    current value (it serializes on the loop, so the snapshot
    holds every change counted so far), a BGSAVE captures the
    value at serialize time and the worker installs it only if
    the write lands, so writes that arrive while a BGSAVE is in
    flight -- not in its snapshot -- stay counted after it
    completes, and a failed save moves nothing. INFO stats'
    rdb_changes_since_last_save is the difference, as in Redis.
    It is persistence state, not a statistic: CONFIG RESETSTAT
    leaves both counters alone. Guarded by g_bgsave_mu, since
    the BGSAVE worker installs it. */

typedef struct {
    char *data; /* serialized snapshot bytes; the worker frees them */
    size_t len;
    char path[1024]; /* dump.rdb path, copied at submit time */
    long long dirty_at_snapshot; /* g_rdb_dirty at serialize time */
    long long started_ms; /* epoch ms when the BGSAVE began,
        before serializing, for rdb_last_bgsave_time_sec */
} BgsaveJob;

static void bgsave_run(void *arg) {
    BgsaveJob *job = arg;
    int rc = rdb_write_snapshot(job->path, ".bgsave.tmp", job->data, job->len);
    long long dirty_at_snapshot = job->dirty_at_snapshot;
    long long started_ms = job->started_ms;
    long long cow_size = (long long)job->len;
    long long finished_ms = now_ms();
    free(job->data);
    free(job);
    pthread_mutex_lock(&g_bgsave_mu);
    g_bgsave_in_progress = 0;
    g_bgsave_started_ms = 0;
    g_bgsave_last_status = rc == 0 ? 1 : -1;
    g_bgsave_last_ms = finished_ms;
    g_rdb_last_bgsave_time_sec =
        (finished_ms - started_ms) / 1000;
    g_rdb_last_cow_size = cow_size;
    if (rc == 0) {
        g_rdb_last_save_time = finished_ms / 1000;
        g_rdb_saves++;
        /* Only forward: a SAVE that landed while this BGSAVE was
           in flight already captured a later point. */
        if (dirty_at_snapshot > g_rdb_dirty_at_last_save)
            g_rdb_dirty_at_last_save = dirty_at_snapshot;
    }
    pthread_mutex_unlock(&g_bgsave_mu);
    printf("cinder: background save %s\n", rc == 0 ? "finished" : "failed");
    fflush(stdout);
}

/* Copy the background-save status out from under the mutex. */
static void bgsave_info(int *in_progress, int *last_status, long long *last_ms,
                        long long *last_save_sec, long long *rdb_saves,
                        long long *changes_since_last_save,
                        long long *last_bgsave_time_sec,
                        long long *current_bgsave_time_sec,
                        long long *last_cow_size) {
    pthread_mutex_lock(&g_bgsave_mu);
    *in_progress = g_bgsave_in_progress;
    *last_status = g_bgsave_last_status;
    *last_ms = g_bgsave_last_ms;
    *last_save_sec = g_rdb_last_save_time;
    *rdb_saves = g_rdb_saves;
    *changes_since_last_save =
        g_rdb_dirty - g_rdb_dirty_at_last_save;
    *last_bgsave_time_sec = g_rdb_last_bgsave_time_sec;
    /* -1 when no background save is in flight, as in Redis;
       otherwise the in-flight save's age in whole seconds,
       from the same pre-serialize start its eventual
       rdb_last_bgsave_time_sec will measure. A synchronous
       SAVE is never in flight here and reads -1. */
    *current_bgsave_time_sec =
        (g_bgsave_in_progress && g_bgsave_started_ms > 0)
            ? (now_ms() - g_bgsave_started_ms) / 1000
            : -1;
    if (*current_bgsave_time_sec < -1)
        *current_bgsave_time_sec = 0;
    *last_cow_size = g_rdb_last_cow_size;
    pthread_mutex_unlock(&g_bgsave_mu);
}

/* One mutating command propagated: one more change the last
   landed snapshot does not hold (see g_rdb_dirty). */
static void rdb_note_change(void) { g_rdb_dirty++; }

static void on_signal(int sig) {
    (void)sig;
    g_running = 0;
}

/* ---------- dynamic output buffer ---------- */

typedef struct {
    char *data;
    size_t len;
    size_t cap;
} Dbuf;

/* Forward declarations: propagate_command (defined just before
   dispatch) needs these, which are defined further down. */
static void forward_to_replicas(const char *raw, size_t rawlen);
static void emit_resp_cmd(Dbuf *out, char **argv, int argc);

static int dbuf_reserve(Dbuf *b, size_t extra) {
    if (b->len + extra <= b->cap) return 0;
    size_t ncap = b->cap ? b->cap : 256;
    while (ncap < b->len + extra) ncap *= 2;
    char *nd = realloc(b->data, ncap);
    if (!nd) return -1;
    b->data = nd;
    b->cap = ncap;
    return 0;
}

static int dbuf_put(Dbuf *b, const void *src, size_t n) {
    if (n == 0) return 0; /* empty deferred markers carry no bytes */
    if (dbuf_reserve(b, n) < 0) return -1;
    memcpy(b->data + b->len, src, n);
    b->len += n;
    return 0;
}

static int dbuf_putf(Dbuf *b, const char *fmt, ...) {
    char tmp[256];
    va_list ap;
    va_start(ap, fmt);
    int n = vsnprintf(tmp, sizeof(tmp), fmt, ap);
    va_end(ap);
    if (n < 0) return -1;
    if ((size_t)n < sizeof(tmp)) return dbuf_put(b, tmp, (size_t)n);
    char *big = malloc((size_t)n + 1);
    if (!big) return -1;
    va_start(ap, fmt);
    vsnprintf(big, (size_t)n + 1, fmt, ap);
    va_end(ap);
    int rc = dbuf_put(b, big, (size_t)n);
    free(big);
    return rc;
}

static int dbuf_simple(Dbuf *b, const char *msg) { return dbuf_putf(b, "+%s\r\n", msg); }
static int dbuf_error(Dbuf *b, const char *msg) { return dbuf_putf(b, "-ERR %s\r\n", msg); }
static int dbuf_int(Dbuf *b, long long v) { return dbuf_putf(b, ":%lld\r\n", v); }
static int dbuf_null(Dbuf *b) { return dbuf_put(b, "$-1\r\n", 5); }
static int dbuf_null_array(Dbuf *b) { return dbuf_put(b, "*-1\r\n", 5); }
static int dbuf_bulk(Dbuf *b, const char *str, size_t slen) {
    if (dbuf_putf(b, "$%zu\r\n", slen) < 0) return -1;
    if (dbuf_put(b, str, slen) < 0) return -1;
    return dbuf_put(b, "\r\n", 2);
}
static int dbuf_array_header(Dbuf *b, long long n) { return dbuf_putf(b, "*%lld\r\n", n); }

/* ---------- helpers ---------- */

static int parse_ll(const char *s, long long *out) {
    if (!s || !*s) return 0;
    char *end = NULL;
    errno = 0;
    long long v = strtoll(s, &end, 10);
    if (errno != 0 || end == s || *end != '\0') return 0;
    *out = v;
    return 1;
}

/* Strict unsigned parse: digits only, no sign, no overflow. */
static int parse_ull(const char *s, unsigned long long *out) {
    if (!s || !*s) return 0;
    unsigned long long v = 0;
    for (const char *p = s; *p; p++) {
        if (*p < '0' || *p > '9') return 0;
        if (v > (UINT64_MAX - (unsigned long long)(*p - '0')) / 10) return 0;
        v = v * 10 + (unsigned long long)(*p - '0');
    }
    *out = v;
    return 1;
}

/* Parse a BITFIELD encoding: i1..i64 or u1..u63. Redis rejects u64
   because RESP integers are signed 64-bit and a u64 field cannot be
   returned. */
static int parse_bitfield_type(const char *s, int *is_signed, int *bits) {
    if (!s || (s[0] != 'i' && s[0] != 'u' && s[0] != 'I' && s[0] != 'U'))
        return 0;
    long long b;
    if (!parse_ll(s + 1, &b)) return 0;
    if (b < 1 || b > 64) return 0;
    if ((s[0] == 'u' || s[0] == 'U') && b == 64) return 0;
    *is_signed = (s[0] == 'i' || s[0] == 'I');
    *bits = (int)b;
    return 1;
}

/* Parse a BITFIELD offset for a field of `bits` width: a plain number
   is a bit offset; #n is the n-th field of that width, so the bit
   offset is n*bits. The field must end inside a 512 MB string
   (offset + bits <= 2^32), as in Redis. */
static int parse_bitfield_offset(const char *s, int bits,
                                 unsigned long long *out) {
    unsigned long long max_off = 4294967296ULL - (unsigned long long)bits;
    if (s[0] == '#') {
        unsigned long long n;
        if (!parse_ull(s + 1, &n)) return 0;
        if (n > max_off / (unsigned long long)bits) return 0;
        *out = n * (unsigned long long)bits;
        return 1;
    }
    long long off;
    if (!parse_ll(s, &off)) return 0;
    if (off < 0 || (unsigned long long)off > max_off) return 0;
    *out = (unsigned long long)off;
    return 1;
}

/* Strict double parse: the whole string must be one number, and NaN
   is rejected (Redis refuses NaN scores too). Infinities are
   accepted, as in Redis ("inf" / "-inf"). */
static int parse_double(const char *s, double *out) {
    if (!s || !*s) return 0;
    char *end = NULL;
    errno = 0;
    double v = strtod(s, &end);
    if (errno != 0 || end == s || *end != '\0' || isnan(v)) return 0;
    *out = v;
    return 1;
}

/* Parse a score bound for ZRANGEBYSCORE: an optional leading '('
   makes the bound exclusive, the rest is a plain double ("-inf",
   "+inf", "inf" included). NaN is rejected, as in parse_double. */
static int parse_score_bound(const char *s, double *out, int *excl) {
    *excl = 0;
    if (!s || !*s) return 0;
    if (s[0] == '(') {
        *excl = 1;
        s++;
        if (!*s) return 0;
    }
    return parse_double(s, out);
}

/* Parse a lex bound for ZRANGEBYLEX: "-" is -inf, "+" is +inf,
   otherwise a leading '[' (inclusive) or '(' (exclusive) followed
   by a non-empty member name. Returns 0 = bad syntax, 1 = "-",
   2 = "+", 3 = finite bound, in which case *bound is the member
   name (past the bracket) and *excl whether it is exclusive. */
static int parse_lex_bound(const char *s, const char **bound, int *excl) {
    *bound = NULL;
    *excl = 0;
    if (!s || !*s) return 0;
    if (strcmp(s, "-") == 0) return 1;
    if (strcmp(s, "+") == 0) return 2;
    if (s[0] == '[' || s[0] == '(') {
        if (!s[1]) return 0;
        *excl = s[0] == '(';
        *bound = s + 1;
        return 3;
    }
    return 0;
}

/* Format a score the way Redis does: %.17g round-trips a double
   exactly, and prints integral scores without a decimal point
   ("2", not "2.0"). */
static void format_score(char *buf, size_t cap, double score) {
    snprintf(buf, cap, "%.17g", score);
}

/* One member of a ZUNION/ZINTER result, with its aggregated score. */
struct zunion_entry {
    char *member;
    double score;
};

/* qsort comparator for ZUNION/ZINTER results: lowest score first, and
   member name breaks ties, as in real Redis. */
static int cmp_zunion_entry(const void *a, const void *b) {
    const struct zunion_entry *x = a, *y = b;
    if (x->score < y->score) return -1;
    if (x->score > y->score) return 1;
    return strcmp(x->member, y->member);
}

/* One element of a SORT, with the external BY value it sorts by
   (NULL when there is no BY pattern or the lookup missed) and its
   original position, the final tie-break so duplicate members keep
   their relative order. */
struct sort_entry {
    char *member;
    char *byval;
    double score;
    size_t orig;
};

/* qsort comparators for SORT, both ascending (DESC is served by
   walking the sorted array backwards, so it is the exact reverse of
   ASC): ALPHA compares the BY values bytewise when a BY pattern
   supplied them (a missing BY value sorts before any present one,
   as in Redis), else the member names; the numeric form compares
   the parsed scores. Both break ties by member name, then original
   position, so the order is deterministic (Redis leaves the order
   of equal scores unspecified). */
static int cmp_sort_alpha(const void *a, const void *b) {
    const struct sort_entry *x = a, *y = b;
    int c;
    if (x->byval || y->byval) {
        if (!x->byval) return -1;
        if (!y->byval) return 1;
        c = strcmp(x->byval, y->byval);
    } else {
        c = strcmp(x->member, y->member);
    }
    if (c != 0) return c;
    c = strcmp(x->member, y->member);
    if (c != 0) return c;
    return x->orig < y->orig ? -1 : x->orig > y->orig;
}

static int cmp_sort_numeric(const void *a, const void *b) {
    const struct sort_entry *x = a, *y = b;
    if (x->score < y->score) return -1;
    if (x->score > y->score) return 1;
    int c = strcmp(x->member, y->member);
    if (c != 0) return c;
    return x->orig < y->orig ? -1 : x->orig > y->orig;
}

/* SORT BY/GET pattern lookup, as in Redis: the pattern "#" is the
   element itself; otherwise the first '*' is replaced by the
   element to name a key, and a "->field" after the '*' (with a
   non-empty field) reads that field of the hash at the key instead
   of the string at the key. A pattern with no '*' (other than "#")
   names nothing. Returns a malloc'd copy of the value, or NULL
   when the key or field is missing or holds the wrong type. */
static char *sort_lookup(const char *pattern, const char *member) {
    if (strcmp(pattern, "#") == 0) return strdup(member);
    const char *star = strchr(pattern, '*');
    if (!star) return NULL;
    const char *arrow = strstr(star + 1, "->");
    const char *field = NULL;
    size_t postfix_len;
    if (arrow && arrow[2] != '\0') {
        field = arrow + 2;
        postfix_len = (size_t)(arrow - (star + 1));
    } else {
        postfix_len = strlen(star + 1);
    }
    size_t prefix_len = (size_t)(star - pattern);
    size_t member_len = strlen(member);
    char *key = malloc(prefix_len + member_len + postfix_len + 1);
    if (!key) return NULL;
    memcpy(key, pattern, prefix_len);
    memcpy(key + prefix_len, member, member_len);
    memcpy(key + prefix_len + member_len, star + 1, postfix_len);
    key[prefix_len + member_len + postfix_len] = '\0';
    char *val = field ? store_hget(g_store, key, field)
                      : store_get(g_store, key);
    free(key);
    return val;
}

/* ---------- command dispatch ----------
 * Returns: 0 = ok, 1 = mutated state (log to AOF), 2 = close connection,
 *          3 = shut the server down. */

/* Replication state lives in the client table (defined below); these
   helpers are declared here so INFO can report the role and the
   replica count. */
typedef struct Client Client;
static Client *g_clients;
static size_t g_nclients;
static size_t g_deferred_count; /* replies parked across all clients;
                                   defined with the deferred-reply
                                   queue below; INFO reads it here */
static int repl_is_replica(void);
static size_t repl_connected_replicas(void);
static size_t connected_clients_count(void);
static void info_clients_counts(size_t *connected, size_t *blocked,
                                size_t *recent_max_input_buffer,
                                size_t *recent_max_output_buffer,
                                size_t *tracking, size_t *watching,
                                size_t *watching_keys,
                                size_t *blocking_keys,
                                size_t *blocking_keys_on_nokey,
                                size_t *in_timeout_table);
static void repl_info_replicas(Dbuf *info);
static void info_tracking_counts(size_t *total_keys,
                                 size_t *total_items,
                                 size_t *total_prefixes);

/* Parse the "FIELDS numfields field ..." tail of a hash-field TTL
   command, starting at argv[i]. On success returns the number of
   fields (>= 1) and *first_out is the index of the first field.
   Returns -1 on a syntax error (no FIELDS keyword, or a count that
   is not a positive integer) and -2 when the declared count does
   not match the number of field arguments that follow. */
static int parse_fields_tail(char **argv, int argc, int i, int *first_out) {
    if (i >= argc || strcasecmp(argv[i], "FIELDS") != 0) return -1;
    i++;
    if (i >= argc) return -1;
    long long n;
    if (!parse_ll(argv[i], &n) || n < 1) return -1;
    i++;
    if (argc - i != n) return -2;
    *first_out = i;
    return (int)n;
}

/* ---------- XREAD ----------
 * XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...]
 * id [id ...]: read the entries after each given ID, one reply
 * element per stream that has any: [key, [[id, [field, value,
 * ...]], ...]]. A "$" ID resolves once, to the stream's top ID at
 * read time, so only entries added after the read qualify. ">" is
 * only for XREADGROUP, so it is an error here.
 * A read, so nothing is logged or replicated. With BLOCK and no
 * data yet, the client parks (see handle_xread) until an entry
 * arrives or the timeout passes; the parked request keeps the
 * parsed XReadArgs below, with the "$" already resolved. */

typedef struct {
    char **keys;         /* owned copies, one per stream */
    uint64_t *start_ms;  /* exclusive lower bound per stream */
    uint64_t *start_seq;
    size_t nstreams;
    long long count;     /* per stream, -1 = no limit */
    long long block_ms;  /* -1 = no BLOCK; 0 = wait forever */
    long long deadline_ms; /* -1 = no deadline, else now_ms() to stop at */
} XReadArgs;

/* Free the arrays inside an XReadArgs (not the struct itself, which
   may live on the stack). */
static void xread_args_free(XReadArgs *a) {
    if (!a) return;
    for (size_t i = 0; i < a->nstreams; i++) free(a->keys[i]);
    free(a->keys);
    free(a->start_ms);
    free(a->start_seq);
    a->keys = NULL;
    a->start_ms = NULL;
    a->start_seq = NULL;
    a->nstreams = 0;
}

/* Parse an XREAD's argv into *a (keys and bound arrays allocated;
   the caller frees them with xread_args_free). On an error the
   reply is filled and -1 is returned. */
static int xread_parse(char **argv, int argc, XReadArgs *a, Dbuf *reply) {
    memset(a, 0, sizeof(*a));
    a->count = -1;
    a->block_ms = -1;
    a->deadline_ms = -1;
    int i = 1;
    int seen_count = 0, seen_block = 0;
    while (i < argc && strcasecmp(argv[i], "STREAMS") != 0) {
        if (strcasecmp(argv[i], "COUNT") == 0) {
            if (seen_count || i + 1 >= argc)
                return dbuf_error(reply, "syntax error"), -1;
            if (!parse_ll(argv[i + 1], &a->count) || a->count < 1)
                return dbuf_error(reply, "COUNT must be a positive integer"), -1;
            seen_count = 1;
            i += 2;
        } else if (strcasecmp(argv[i], "BLOCK") == 0) {
            if (seen_block || i + 1 >= argc)
                return dbuf_error(reply, "syntax error"), -1;
            if (!parse_ll(argv[i + 1], &a->block_ms) || a->block_ms < 0)
                return dbuf_error(reply, "BLOCK must be a non-negative integer"), -1;
            seen_block = 1;
            i += 2;
        } else {
            return dbuf_error(reply, "syntax error"), -1;
        }
    }
    if (i >= argc)
        return dbuf_error(reply, "wrong number of arguments for 'xread' command"), -1;
    i++; /* past STREAMS */
    /* What follows is keys then the same number of IDs. */
    if (argc - i < 2 || ((argc - i) % 2) != 0)
        return dbuf_error(reply, "Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified."), -1;
    size_t n = (size_t)(argc - i) / 2;
    a->keys = calloc(n, sizeof(char *));
    a->start_ms = malloc(n * sizeof(uint64_t));
    a->start_seq = malloc(n * sizeof(uint64_t));
    if (!a->keys || !a->start_ms || !a->start_seq) {
        xread_args_free(a);
        return dbuf_error(reply, "out of memory"), -1;
    }
    a->nstreams = n;
    for (size_t k = 0; k < n; k++) {
        a->keys[k] = strdup(argv[i + (int)k]);
        if (!a->keys[k]) {
            xread_args_free(a);
            return dbuf_error(reply, "out of memory"), -1;
        }
        const char *id = argv[i + (int)n + (int)k];
        if (strcmp(id, ">") == 0) {
            xread_args_free(a);
            return dbuf_error(reply, "The > ID can be specified only when calling XREADGROUP"), -1;
        }
        if (strcmp(id, "$") == 0) {
            if (store_stream_top(g_store, a->keys[k],
                                 &a->start_ms[k], &a->start_seq[k]) != 0) {
                xread_args_free(a);
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), -1;
            }
        } else if (stream_parse_bound(id, 0, &a->start_ms[k],
                                      &a->start_seq[k]) != 0) {
            xread_args_free(a);
            return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), -1;
        }
    }
    return 0;
}

/* The ID just after (ms, seq), for the exclusive lower bound an
   XREAD reads from. Returns 0 when there is no later ID (the bound
   was already the maximum). */
static int stream_next_id(uint64_t ms, uint64_t seq, uint64_t *ms_out,
                          uint64_t *seq_out) {
    if (seq < UINT64_MAX) {
        *ms_out = ms;
        *seq_out = seq + 1;
        return 1;
    }
    if (ms < UINT64_MAX) {
        *ms_out = ms + 1;
        *seq_out = 0;
        return 1;
    }
    return 0;
}

/* Build an XREAD reply for the parsed request: one [key, entries]
   element per stream with entries after its bound, up to COUNT per
   stream, in ID order. Returns 1 when at least one stream had
   entries, 0 when the reply holds an empty array, -1 = a key holds
   a non-stream value, -2 = out of memory. */
static int xread_collect(Dbuf *reply, XReadArgs *a) {
    StreamEntry **all = calloc(a->nstreams, sizeof(StreamEntry *));
    size_t *counts = calloc(a->nstreams, sizeof(size_t));
    if (!all || !counts) {
        free(all);
        free(counts);
        return -2;
    }
    size_t with_data = 0;
    int rc = 0;
    for (size_t k = 0; k < a->nstreams; k++) {
        uint64_t from_ms, from_seq;
        if (!stream_next_id(a->start_ms[k], a->start_seq[k],
                            &from_ms, &from_seq))
            continue; /* bound is already the maximum ID: no entries */
        size_t n = 0;
        int xrc = store_xrange(g_store, a->keys[k], from_ms, from_seq,
                               UINT64_MAX, UINT64_MAX, a->count,
                               &all[k], &n);
        if (xrc == -1) { rc = -1; break; }
        if (xrc == -2) { rc = -2; break; }
        counts[k] = n;
        if (n > 0) with_data++;
    }
    if (rc == 0) {
        dbuf_array_header(reply, (long long)with_data);
        for (size_t k = 0; k < a->nstreams; k++) {
            if (counts[k] == 0) continue;
            dbuf_array_header(reply, 2);
            dbuf_bulk(reply, a->keys[k], strlen(a->keys[k]));
            dbuf_array_header(reply, (long long)counts[k]);
            for (size_t e = 0; e < counts[k]; e++) {
                char idbuf[48];
                snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                         (unsigned long long)all[k][e].ms,
                         (unsigned long long)all[k][e].seq);
                dbuf_array_header(reply, 2);
                dbuf_bulk(reply, idbuf, strlen(idbuf));
                dbuf_array_header(reply, (long long)(all[k][e].nfields * 2));
                for (size_t f = 0; f < all[k][e].nfields; f++) {
                    dbuf_bulk(reply, all[k][e].fields[f],
                              strlen(all[k][e].fields[f]));
                    dbuf_bulk(reply, all[k][e].values[f],
                              strlen(all[k][e].values[f]));
                }
            }
        }
        rc = with_data > 0 ? 1 : 0;
    }
    for (size_t k = 0; k < a->nstreams; k++)
        stream_entries_free(all[k], counts[k]);
    free(all);
    free(counts);
    return rc;
}

/* Does this XREAD argv carry a BLOCK option (scanned only up to
   STREAMS, so a key literally named BLOCK is not mistaken for
   one)? Used to refuse BLOCK inside MULTI at queue time. The scan
   works for XREADGROUP too: its BLOCK also comes before STREAMS. */
static int xread_has_block(char **argv, int argc) {
    for (int i = 1; i < argc; i++) {
        if (strcasecmp(argv[i], "STREAMS") == 0) return 0;
        if (strcasecmp(argv[i], "BLOCK") == 0) return 1;
    }
    return 0;
}

/* ---------- XREADGROUP ----------
 * XREADGROUP GROUP group consumer [COUNT count] [BLOCK ms] STREAMS
 * key [key ...] id [id ...]: read streams as a consumer of a group.
 * ">" delivers the entries after the group's cursor, records them
 * in the group's pending list and advances the cursor; an explicit
 * ID returns the group's pending entries for this consumer after
 * that ID, without changing delivery state. "$" is not valid here.
 * The reply is shaped like XREAD's: one [key, entries] element per
 * stream that has any. A ">" read that delivers entries changes
 * state, so it is logged to the AOF and replicated like a write.
 * With BLOCK and no data yet, the live path parks the client (see
 * handle_xreadgroup) until an entry arrives or the timeout passes;
 * dispatch has no client to park, so a BLOCK that reaches it (only
 * via the replica link or an AOF replay, since the live path routes
 * around dispatch and MULTI refuses BLOCK at queue time) reads
 * once, at once, and never parks. */

typedef struct {
    char *group;         /* owned */
    char *consumer;      /* owned */
    char **keys;         /* owned copies, one per stream */
    int *new_only;       /* per stream: 1 = ">" (deliver new), 0 = pending re-read */
    uint64_t *start_ms;  /* exclusive lower bound per stream (pending reads only) */
    uint64_t *start_seq;
    size_t nstreams;
    long long count;     /* per stream, -1 = no limit */
    long long block_ms;  /* -1 = no BLOCK; 0 = wait forever */
    long long deadline_ms; /* -1 = no deadline, else now_ms() to stop at */
} XReadGroupArgs;

/* Free the arrays inside an XReadGroupArgs (not the struct itself,
   which may live on the stack or inside a parked block). */
static void xreadgroup_args_free(XReadGroupArgs *a) {
    if (!a) return;
    free(a->group);
    free(a->consumer);
    if (a->keys) {
        for (size_t i = 0; i < a->nstreams; i++) free(a->keys[i]);
    }
    free(a->keys);
    free(a->new_only);
    free(a->start_ms);
    free(a->start_seq);
    a->group = NULL;
    a->consumer = NULL;
    a->keys = NULL;
    a->new_only = NULL;
    a->start_ms = NULL;
    a->start_seq = NULL;
    a->nstreams = 0;
}

/* Parse an XREADGROUP's argv into *a (owned strings and arrays
   allocated; the caller frees them with xreadgroup_args_free). On
   an error the reply is filled and -1 is returned. */
static int xreadgroup_parse(char **argv, int argc, XReadGroupArgs *a,
                            Dbuf *reply) {
    memset(a, 0, sizeof(*a));
    a->count = -1;
    a->block_ms = -1;
    a->deadline_ms = -1;
    if (argc < 7)
        return dbuf_error(reply, "wrong number of arguments for 'xreadgroup' command"), -1;
    if (strcasecmp(argv[1], "GROUP") != 0)
        return dbuf_error(reply, "syntax error"), -1;
    a->group = strdup(argv[2]);
    a->consumer = strdup(argv[3]);
    if (!a->group || !a->consumer) {
        xreadgroup_args_free(a);
        return dbuf_error(reply, "out of memory"), -1;
    }
    int i = 4;
    int seen_count = 0, seen_block = 0;
    while (i < argc && strcasecmp(argv[i], "STREAMS") != 0) {
        if (strcasecmp(argv[i], "COUNT") == 0) {
            if (seen_count || i + 1 >= argc)
                return dbuf_error(reply, "syntax error"), -1;
            if (!parse_ll(argv[i + 1], &a->count) || a->count < 1) {
                xreadgroup_args_free(a);
                return dbuf_error(reply, "COUNT must be a positive integer"), -1;
            }
            seen_count = 1;
            i += 2;
        } else if (strcasecmp(argv[i], "BLOCK") == 0) {
            if (seen_block || i + 1 >= argc)
                return dbuf_error(reply, "syntax error"), -1;
            if (!parse_ll(argv[i + 1], &a->block_ms) || a->block_ms < 0) {
                xreadgroup_args_free(a);
                return dbuf_error(reply, "BLOCK must be a non-negative integer"), -1;
            }
            seen_block = 1;
            i += 2;
        } else {
            xreadgroup_args_free(a);
            return dbuf_error(reply, "syntax error"), -1;
        }
    }
    if (i >= argc) {
        xreadgroup_args_free(a);
        return dbuf_error(reply, "wrong number of arguments for 'xreadgroup' command"), -1;
    }
    i++; /* past STREAMS */
    if (argc - i < 2 || ((argc - i) % 2) != 0) {
        xreadgroup_args_free(a);
        return dbuf_error(reply, "Unbalanced XREADGROUP list of streams: for each stream key an ID must be specified."), -1;
    }
    size_t n = (size_t)(argc - i) / 2;
    a->keys = calloc(n, sizeof(char *));
    a->new_only = calloc(n, sizeof(int));
    a->start_ms = malloc(n * sizeof(uint64_t));
    a->start_seq = malloc(n * sizeof(uint64_t));
    if (!a->keys || !a->new_only || !a->start_ms || !a->start_seq) {
        xreadgroup_args_free(a);
        return dbuf_error(reply, "out of memory"), -1;
    }
    a->nstreams = n;
    for (size_t k = 0; k < n; k++) {
        a->keys[k] = strdup(argv[i + (int)k]);
        if (!a->keys[k]) {
            xreadgroup_args_free(a);
            return dbuf_error(reply, "out of memory"), -1;
        }
        const char *id = argv[i + (int)n + (int)k];
        if (strcmp(id, ">") == 0) {
            a->new_only[k] = 1;
        } else if (strcmp(id, "$") == 0) {
            xreadgroup_args_free(a);
            return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), -1;
        } else if (stream_parse_bound(id, 0, &a->start_ms[k],
                                      &a->start_seq[k]) != 0) {
            xreadgroup_args_free(a);
            return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), -1;
        }
    }
    return 0;
}

/* Build an XREADGROUP reply for the parsed request: one [key,
   entries] element per stream that has any, in ID order. Returns 1
   when at least one stream had entries, 0 when the reply holds an
   empty array, -1 = a key holds a non-stream value, -2 = out of
   memory, -3 = no such key or consumer group (the NOGROUP error is
   already in the reply). *changed_out is 1 when a ">" read
   delivered entries. Collect first, then emit: a per-stream failure
   answers an error, and the reply for the streams already collected
   is discarded with it, as in Redis — though entries already
   delivered to earlier streams stay delivered. */
static int xreadgroup_collect(Dbuf *reply, XReadGroupArgs *a,
                              int *changed_out) {
    *changed_out = 0;
    StreamEntry **all = calloc(a->nstreams, sizeof(StreamEntry *));
    size_t *counts = calloc(a->nstreams, sizeof(size_t));
    if (!all || !counts) {
        free(all);
        free(counts);
        return -2;
    }
    size_t with_data = 0;
    int changed = 0;
    int rc = 0;
    for (size_t k = 0; k < a->nstreams; k++) {
        size_t n = 0;
        int xrc = store_xreadgroup(g_store, a->keys[k], a->group,
                                   a->consumer, a->new_only[k],
                                   a->start_ms[k], a->start_seq[k],
                                   a->count, &all[k], &n);
        if (xrc == -1) { rc = -1; break; }
        if (xrc == -2) { rc = -2; break; }
        if (xrc == -3) {
            dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n",
                      a->keys[k], a->group);
            rc = -3;
            break;
        }
        counts[k] = n;
        if (n > 0) {
            with_data++;
            if (a->new_only[k]) changed = 1;
        }
    }
    if (rc == 0) {
        dbuf_array_header(reply, (long long)with_data);
        for (size_t k = 0; k < a->nstreams; k++) {
            if (counts[k] == 0) continue;
            dbuf_array_header(reply, 2);
            dbuf_bulk(reply, a->keys[k], strlen(a->keys[k]));
            dbuf_array_header(reply, (long long)counts[k]);
            for (size_t e = 0; e < counts[k]; e++) {
                char idbuf[48];
                snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                         (unsigned long long)all[k][e].ms,
                         (unsigned long long)all[k][e].seq);
                dbuf_array_header(reply, 2);
                dbuf_bulk(reply, idbuf, strlen(idbuf));
                dbuf_array_header(reply, (long long)(all[k][e].nfields * 2));
                for (size_t f = 0; f < all[k][e].nfields; f++) {
                    dbuf_bulk(reply, all[k][e].fields[f],
                              strlen(all[k][e].fields[f]));
                    dbuf_bulk(reply, all[k][e].values[f],
                              strlen(all[k][e].values[f]));
                }
            }
        }
        rc = with_data > 0 ? 1 : 0;
    }
    for (size_t k = 0; k < a->nstreams; k++)
        stream_entries_free(all[k], counts[k]);
    free(all);
    free(counts);
    *changed_out = changed;
    return rc;
}

/* A client parked on XREADGROUP BLOCK: the parsed request plus a
   deep copy of the original command, which is what gets AOF-logged
   and replicated when the read finally delivers (the reply itself
   cannot wait: the client sent nothing more, so the command bytes
   are gone by wake time). */
typedef struct {
    XReadGroupArgs args;
    char **argv; /* owned deep copy */
    int argc;
} XReadGroupBlock;

/* Free a parked XREADGROUP BLOCK (not the struct itself, which may
   live on a client). */
static void xreadgroup_block_free(XReadGroupBlock *b) {
    if (!b) return;
    xreadgroup_args_free(&b->args);
    if (b->argv) {
        for (int i = 0; i < b->argc; i++) free(b->argv[i]);
    }
    free(b->argv);
    b->argv = NULL;
    b->argc = 0;
}

/* One stream entry as a RESP array: [id, [field, value, ...]]. */
static void dbuf_stream_entry(Dbuf *reply, const StreamEntry *en) {
    char idbuf[48];
    snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
             (unsigned long long)en->ms, (unsigned long long)en->seq);
    dbuf_array_header(reply, 2);
    dbuf_bulk(reply, idbuf, strlen(idbuf));
    dbuf_array_header(reply, (long long)(en->nfields * 2));
    for (size_t f = 0; f < en->nfields; f++) {
        dbuf_bulk(reply, en->fields[f], strlen(en->fields[f]));
        dbuf_bulk(reply, en->values[f], strlen(en->values[f]));
    }
}

/* A command that rewrites itself for the log: the handler stores a
   replacement command here (owned: the strings and the array), and
   the caller that logs the command uses it instead of the client's
   argv and frees it. Only SPOP does this today: it rewrites itself
   as SREM with the members it actually popped, as in real Redis, so
   an AOF replay — and a replica, which gets the rewritten bytes —
   removes exactly those members instead of popping random ones of
   its own. An in-place rewrite like XADD's cannot work here: the
   SREM form needs more argv slots than SPOP arrived with, so the
   replacement is a fresh array. Dispatch runs on the event loop,
   single-threaded, so no lock is needed; a rewrite is only ever
   alive between one dispatch and its caller's log, and every
   dispatch caller that can see one consumes or drops it. */
static char **g_rewrite_argv = NULL;
static int g_rewrite_argc = 0;

static void rewrite_set(char **argv, int argc) {
    if (g_rewrite_argv) {
        for (int i = 0; i < g_rewrite_argc; i++) free(g_rewrite_argv[i]);
        free(g_rewrite_argv);
    }
    g_rewrite_argv = argv;
    g_rewrite_argc = argc;
}

static void rewrite_clear(void) {
    if (!g_rewrite_argv) return;
    for (int i = 0; i < g_rewrite_argc; i++) free(g_rewrite_argv[i]);
    free(g_rewrite_argv);
    g_rewrite_argv = NULL;
    g_rewrite_argc = 0;
}

/* Log a mutating command to the AOF and forward it to replicas, and
   answer the AOF sequence its reply must wait for under `always`.
   When the command rewrote itself (g_rewrite_argv set), the rewritten
   form is logged and forwarded — encoded fresh, since there are no
   client bytes for it — and the rewrite is freed; otherwise the
   caller's raw bytes go out unchanged, as before. `raw` may be NULL
   (EXEC has no client bytes: it re-encodes from argv), in which case
   the non-rewritten form is encoded from argv too. */
static unsigned long long propagate_command(char **argv, int argc,
                                            const char *raw, size_t rawlen) {
    /* Every caller gates on dispatch's mutated return, so this
       is the one place a propagated change is counted for
       rdb_changes_since_last_save. */
    rdb_note_change();
    char **av = g_rewrite_argv ? g_rewrite_argv : argv;
    int ac = g_rewrite_argv ? g_rewrite_argc : argc;
    unsigned long long seq = aof_append(av, ac);
    if (g_rewrite_argv) {
        Dbuf buf = {0};
        emit_resp_cmd(&buf, av, ac);
        forward_to_replicas(buf.data, buf.len);
        free(buf.data);
        rewrite_clear();
    } else if (raw) {
        forward_to_replicas(raw, rawlen);
    } else {
        Dbuf buf = {0};
        emit_resp_cmd(&buf, av, ac);
        forward_to_replicas(buf.data, buf.len);
        free(buf.data);
    }
    return seq;
}


/* ---------- pop family: LMPOP/ZMPOP, BLMPOP/BZMPOP, the
 * single-element BLPOP/BRPOP/BZPOPMIN/BZPOPMAX, BLMOVE, and
 * BRPOPLPUSH ------
 * One parsed request shared by the non-blocking commands and the
 * blocking ones. BLMPOP timeout numkeys key ... <LEFT|RIGHT>
 * [COUNT count] and BZMPOP timeout numkeys key ... <MIN|MAX>
 * [COUNT count] park the client (MpopBlock on the Client, below)
 * when no key can pop yet, generalizing the XREAD BLOCK parking:
 * the loop re-checks parked clients every iteration, so a push or
 * ZADD from another client releases the first parked client that
 * can pop, in client order. BLPOP/BRPOP/BZPOPMIN/BZPOPMAX
 * key [key ...] timeout are the older single-element forms on the
 * same mechanism: keys scanned in order, timeout last, exactly one
 * element popped, and a flat reply ([key, element] for lists,
 * [key, member, score] for sorted sets) instead of the nested
 * multi-key one. BLMOVE source dest <LEFT|RIGHT> <LEFT|RIGHT>
 * timeout is the blocking LMOVE on the same mechanism: one source
 * key, the moved element as a bulk reply, and a nil bulk (not a
 * nil array) on timeout. BRPOPLPUSH source dest timeout is the
 * deprecated alias for BLMOVE source dest RIGHT LEFT timeout
 * (and RPOPLPUSH for LMOVE ... RIGHT LEFT), on the same
 * mechanism and with the same nil-bulk timeout. timeout is in
 * seconds (a double, as in Redis); 0 waits forever, and a
 * timeout answers a nil array (nil bulk for BLMOVE/BRPOPLPUSH).
 * A real pop/move is AOF-logged and replicated rewritten as the
 * plain operation it performed (mpop_rewrite_argv: LMPOP/ZMPOP
 * for the multi-key forms, LPOP/RPOP/ZPOPMIN/ZPOPMAX on the
 * popped key for the single-element ones, LMOVE for BLMOVE,
 * RPOPLPUSH for BRPOPLPUSH),
 * never as the blocking form, so replay and replicas act
 * deterministically instead of parking. */
typedef struct {
    int is_zset;         /* 0 = list, 1 = zset */
    int single;          /* BLPOP/BRPOP/BZPOPMIN/BZPOPMAX: one
                            element, flat reply, timeout last */
    int is_move;         /* BLMOVE: keys[0] is the source, dest
                            the destination, dir the from side */
    char *dest;          /* BLMOVE only: owned destination key */
    int to_head;         /* BLMOVE only: 1 = LEFT, 0 = RIGHT */
    int is_rpoplpush;    /* BRPOPLPUSH: is_move with RIGHT->LEFT
                            fixed, rewritten as RPOPLPUSH */
    char **keys;         /* owned copies, in scan order */
    long long numkeys;
    int dir;             /* list: 1 = LEFT, 0 = RIGHT;
                            zset: 1 = MAX, 0 = MIN */
    long long count;     /* max elements to pop, >= 1 (1 if single) */
    long long popped;    /* index into keys mpop_try popped from,
                            -1 until a pop succeeds */
    long long deadline_ms; /* blocking only: -1 = wait forever */
} MpopBlock;

static void mpop_block_free(MpopBlock *b) {
    if (!b) return;
    if (b->keys) {
        for (long long i = 0; i < b->numkeys; i++) free(b->keys[i]);
    }
    free(b->keys);
    b->keys = NULL;
    b->numkeys = 0;
    free(b->dest);
    b->dest = NULL;
}

/* Parse an LMPOP/ZMPOP (blocking=0), BLMPOP/BZMPOP (blocking=1),
   single-element BLPOP/BRPOP/BZPOPMIN/BZPOPMAX (always blocking,
   timeout last), BLMOVE (always blocking, timeout last), or
   BRPOPLPUSH (always blocking, timeout last) argv
   into *b (keys allocated; caller frees with mpop_block_free).
   On error the reply is filled and -1 returned. */
static int mpop_parse(char **argv, int argc, int blocking,
                      MpopBlock *b, Dbuf *reply) {
    memset(b, 0, sizeof(*b));
    b->count = 1;
    b->popped = -1;
    b->deadline_ms = -1;
    const char *name;
    if (strcasecmp(argv[0], "BRPOPLPUSH") == 0) {
        b->is_move = 1; b->is_rpoplpush = 1; name = "brpoplpush";
    } else if (strcasecmp(argv[0], "BLMOVE") == 0) {
        b->is_move = 1; name = "blmove";
    } else if (strcasecmp(argv[0], "BLPOP") == 0) {
        b->single = 1; b->dir = 1; name = "blpop";
    } else if (strcasecmp(argv[0], "BRPOP") == 0) {
        b->single = 1; b->dir = 0; name = "brpop";
    } else if (strcasecmp(argv[0], "BZPOPMIN") == 0) {
        b->single = 1; b->is_zset = 1; b->dir = 0; name = "bzpopmin";
    } else if (strcasecmp(argv[0], "BZPOPMAX") == 0) {
        b->single = 1; b->is_zset = 1; b->dir = 1; name = "bzpopmax";
    } else {
        b->is_zset = strcasecmp(argv[0], "ZMPOP") == 0 ||
                     strcasecmp(argv[0], "BZMPOP") == 0;
        name = b->is_zset ? (blocking ? "bzmpop" : "zmpop")
                          : (blocking ? "blmpop" : "lmpop");
    }
    double timeout = 0;
    int key_first; /* argv index of the first key */
    if (b->is_move) {
        blocking = 1;
        if (argc != (b->is_rpoplpush ? 4 : 6))
            return dbuf_putf(reply,
                "-ERR wrong number of arguments for '%s' command\r\n", name), -1;
        if (b->is_rpoplpush) {
            /* BRPOPLPUSH is BLMOVE source dest RIGHT LEFT. */
            b->dir = 0;
            b->to_head = 1;
        } else {
            if (strcasecmp(argv[3], "LEFT") == 0) b->dir = 1;
            else if (strcasecmp(argv[3], "RIGHT") == 0) b->dir = 0;
            else return dbuf_error(reply, "syntax error"), -1;
            if (strcasecmp(argv[4], "LEFT") == 0) b->to_head = 1;
            else if (strcasecmp(argv[4], "RIGHT") == 0) b->to_head = 0;
            else return dbuf_error(reply, "syntax error"), -1;
        }
        if (!parse_double(argv[argc - 1], &timeout) || isinf(timeout))
            return dbuf_error(reply, "timeout is not a float or out of range"), -1;
        if (timeout < 0)
            return dbuf_error(reply, "timeout is negative"), -1;
        b->numkeys = 1;
        key_first = 1;
    } else if (b->single) {
        blocking = 1;
        if (argc < 3)
            return dbuf_putf(reply,
                "-ERR wrong number of arguments for '%s' command\r\n", name), -1;
        if (!parse_double(argv[argc - 1], &timeout) || isinf(timeout))
            return dbuf_error(reply, "timeout is not a float or out of range"), -1;
        if (timeout < 0)
            return dbuf_error(reply, "timeout is negative"), -1;
        b->numkeys = argc - 2;
        key_first = 1;
    } else {
        int i = 1;
        if (blocking) {
            if (argc < 5)
                return dbuf_putf(reply,
                    "-ERR wrong number of arguments for '%s' command\r\n", name), -1;
            if (!parse_double(argv[i], &timeout) || isinf(timeout))
                return dbuf_error(reply, "timeout is not a float or out of range"), -1;
            if (timeout < 0)
                return dbuf_error(reply, "timeout is negative"), -1;
            i++;
        } else if (argc < 4) {
            return dbuf_putf(reply,
                "-ERR wrong number of arguments for '%s' command\r\n", name), -1;
        }
        if (!parse_ll(argv[i], &b->numkeys) || b->numkeys < 1)
            return dbuf_putf(reply,
                "-ERR at least 1 input key is needed for '%s' command\r\n", name), -1;
        i++;
        /* Keys occupy argv[i .. i+numkeys-1], then the direction. The
           numkeys bound also keeps the index arithmetic in int range. */
        if (b->numkeys > argc || argc < i + b->numkeys + 1)
            return dbuf_putf(reply,
                "-ERR wrong number of arguments for '%s' command\r\n", name), -1;
        int where = (int)(i + b->numkeys);
        if (b->is_zset) {
            if (strcasecmp(argv[where], "MIN") == 0) b->dir = 0;
            else if (strcasecmp(argv[where], "MAX") == 0) b->dir = 1;
            else return dbuf_error(reply, "syntax error"), -1;
        } else {
            if (strcasecmp(argv[where], "LEFT") == 0) b->dir = 1;
            else if (strcasecmp(argv[where], "RIGHT") == 0) b->dir = 0;
            else return dbuf_error(reply, "syntax error"), -1;
        }
        if (argc == where + 3) {
            if (strcasecmp(argv[where + 1], "COUNT") != 0)
                return dbuf_error(reply, "syntax error"), -1;
            if (!parse_ll(argv[where + 2], &b->count))
                return dbuf_error(reply, "value is not an integer or out of range"), -1;
            if (b->count < 1)
                return dbuf_error(reply, "value is out of range, must be positive"), -1;
        } else if (argc != where + 1) {
            return dbuf_error(reply, "syntax error"), -1;
        }
        key_first = i;
    }
    b->keys = calloc((size_t)b->numkeys, sizeof(char *));
    if (!b->keys) return dbuf_error(reply, "out of memory"), -1;
    for (long long k = 0; k < b->numkeys; k++) {
        b->keys[k] = strdup(argv[key_first + k]);
        if (!b->keys[k]) {
            mpop_block_free(b);
            return dbuf_error(reply, "out of memory"), -1;
        }
    }
    if (b->is_move) {
        b->dest = strdup(argv[2]);
        if (!b->dest) {
            mpop_block_free(b);
            return dbuf_error(reply, "out of memory"), -1;
        }
    }
    if (blocking && timeout > 0) {
        long long now = now_ms();
        double ms = timeout * 1000.0;
        b->deadline_ms = ms > 4.0e18 ? LLONG_MAX
                                      : now + (long long)(ms + 0.999);
    }
    return 0;
}

/* Try to pop once for a parsed request, scanning keys in order as
   in Redis: a missing/empty key is skipped, a wrong-type key met
   before any poppable key is an error that pops nothing, and keys
   after the one popped from are never looked at. Returns 1 when
   elements popped (reply holds [key, [...]], or the flat
   single-element form when b->single), 0 when nothing can
   pop yet (reply untouched), -1 wrong type, -2 out of memory.
   With skip_wrongtype (the parked re-check) a key that turned into
   another type while the client waited is skipped instead of
   erroring the waiter, so a later key can still release it; the
   waiter then simply times out if nothing ever pops. */
static int mpop_try(MpopBlock *b, int skip_wrongtype, Dbuf *reply) {
    if (b->is_move) {
        /* BLMOVE/BRPOPLPUSH: one LMOVE attempt. A missing/empty source cannot
           move yet (0, park/time out), whatever the destination
           holds; a wrong-type source, or a wrong-type destination
           once the source has an element, is -1 at once — but on
           the parked re-check it is skipped (0), so fixing the
           destination (or the source turning back into a list)
           while the element is still there can still release the
           waiter, and otherwise it simply times out. The source
           is untouched when the destination errors, as in
           store_lmove. */
        char *el = NULL;
        int rc = store_lmove(g_store, b->keys[0], b->dest, b->dir,
                             b->to_head, &el);
        if (rc == 1) {
            b->popped = 0;
            dbuf_bulk(reply, el, strlen(el));
            free(el);
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            return 1;
        }
        if (rc == 0) return 0;
        if (rc == -1) return skip_wrongtype ? 0 : -1;
        return -2;
    }
    int want_type = b->is_zset ? 5 : 2;
    for (long long k = 0; k < b->numkeys; k++) {
        const char *key = b->keys[k];
        int t = store_type(g_store, key);
        if (t != 0 && t != want_type) {
            if (skip_wrongtype) continue;
            return -1;
        }
        if (t == 0) continue;
        if (b->is_zset) {
            char **members = NULL;
            double *scores = NULL;
            size_t n = 0;
            int rc = store_zpop(g_store, key, b->count, b->dir,
                                &members, &scores, &n);
            if (rc == -1) return skip_wrongtype ? 0 : -1;
            if (rc == -2) return -2;
            if (n == 0) {
                free(members);
                free(scores);
                continue;
            }
            b->popped = k;
            if (b->single) {
                /* BZPOPMIN/BZPOPMAX: flat [key, member, score]. */
                char buf[32];
                format_score(buf, sizeof(buf), scores[0]);
                dbuf_array_header(reply, 3);
                dbuf_bulk(reply, key, strlen(key));
                dbuf_bulk(reply, members[0], strlen(members[0]));
                dbuf_bulk(reply, buf, strlen(buf));
            } else {
                dbuf_array_header(reply, 2);
                dbuf_bulk(reply, key, strlen(key));
                dbuf_array_header(reply, (long long)n);
                for (size_t i = 0; i < n; i++) {
                    dbuf_array_header(reply, 2);
                    dbuf_bulk(reply, members[i], strlen(members[i]));
                    char buf[32];
                    format_score(buf, sizeof(buf), scores[i]);
                    dbuf_bulk(reply, buf, strlen(buf));
                }
            }
            for (size_t i = 0; i < n; i++) free(members[i]);
            free(members);
            free(scores);
            return 1;
        }
        long long len = store_llen(g_store, key);
        if (len <= 0) continue;
        size_t n = (size_t)(b->count < len ? b->count : len);
        char **elems = malloc(n * sizeof(char *));
        if (!elems) return -2;
        size_t got = 0;
        for (size_t i = 0; i < n; i++) {
            int wrongtype = 0;
            char *el = b->dir ? store_lpop(g_store, key, &wrongtype)
                              : store_rpop(g_store, key, &wrongtype);
            if (!el) break;
            elems[got++] = el;
        }
        if (got == 0) {
            free(elems);
            continue;
        }
        b->popped = k;
        if (b->single) {
            /* BLPOP/BRPOP: flat [key, element]. */
            dbuf_array_header(reply, 2);
            dbuf_bulk(reply, key, strlen(key));
            dbuf_bulk(reply, elems[0], strlen(elems[0]));
        } else {
            dbuf_array_header(reply, 2);
            dbuf_bulk(reply, key, strlen(key));
            dbuf_array_header(reply, (long long)got);
            for (size_t i = 0; i < got; i++)
                dbuf_bulk(reply, elems[i], strlen(elems[i]));
        }
        for (size_t i = 0; i < got; i++) free(elems[i]);
        free(elems);
        return 1;
    }
    return 0;
}

/* The plain argv a real (possibly blocking) pop/move is logged
   and replicated as: LMPOP/ZMPOP for the multi-key forms, for
   the single-element ones LPOP/RPOP/ZPOPMIN/ZPOPMAX on the key
   that actually popped (b->popped, set by mpop_try), LMOVE
   for BLMOVE, and RPOPLPUSH for BRPOPLPUSH. Owned by the
   caller; NULL on OOM. */
static char **mpop_rewrite_argv(const MpopBlock *b, int *argc_out) {
    if (b->is_move && b->is_rpoplpush) {
        /* The deterministic RPOPLPUSH the BRPOPLPUSH performed,
           so replay/replicas move without parking. */
        const char *parts[] = {"RPOPLPUSH", b->keys[0], b->dest};
        char **argv = calloc(3, sizeof(char *));
        if (!argv) return NULL;
        for (int i = 0; i < 3; i++) {
            argv[i] = strdup(parts[i]);
            if (!argv[i]) {
                for (int j = 0; j < i; j++) free(argv[j]);
                free(argv);
                return NULL;
            }
        }
        *argc_out = 3;
        return argv;
    }
    if (b->is_move) {
        /* The deterministic LMOVE the BLMOVE performed. */
        const char *parts[] = {"LMOVE", b->keys[0], b->dest,
                               b->dir ? "LEFT" : "RIGHT",
                               b->to_head ? "LEFT" : "RIGHT"};
        char **argv = calloc(5, sizeof(char *));
        if (!argv) return NULL;
        for (int i = 0; i < 5; i++) {
            argv[i] = strdup(parts[i]);
            if (!argv[i]) {
                for (int j = 0; j < i; j++) free(argv[j]);
                free(argv);
                return NULL;
            }
        }
        *argc_out = 5;
        return argv;
    }
    if (b->single) {
        const char *cmd = b->is_zset ? (b->dir ? "ZPOPMAX" : "ZPOPMIN")
                                     : (b->dir ? "LPOP" : "RPOP");
        const char *key = b->keys[b->popped >= 0 ? b->popped : 0];
        char **argv = calloc(2, sizeof(char *));
        if (!argv) return NULL;
        argv[0] = strdup(cmd);
        argv[1] = strdup(key);
        if (!argv[0] || !argv[1]) {
            free(argv[0]);
            free(argv[1]);
            free(argv);
            return NULL;
        }
        *argc_out = 2;
        return argv;
    }
    int argc = (int)(b->numkeys + 5); /* cmd numkeys keys dir COUNT n */
    char **argv = calloc((size_t)argc, sizeof(char *));
    if (!argv) return NULL;
    char numbuf[32], countbuf[32];
    snprintf(numbuf, sizeof(numbuf), "%lld", b->numkeys);
    snprintf(countbuf, sizeof(countbuf), "%lld", b->count);
    const char *fixed[] = {b->is_zset ? "ZMPOP" : "LMPOP", numbuf};
    int at = 0, oom = 0;
    for (int i = 0; i < 2; i++) {
        argv[at] = strdup(fixed[i]);
        if (!argv[at]) oom = 1;
        at++;
    }
    for (long long k = 0; k < b->numkeys; k++) {
        argv[at] = strdup(b->keys[k]);
        if (!argv[at]) oom = 1;
        at++;
    }
    const char *tail[] = {b->is_zset ? (b->dir ? "MAX" : "MIN")
                                     : (b->dir ? "LEFT" : "RIGHT"),
                          "COUNT", countbuf};
    for (int i = 0; i < 3; i++) {
        argv[at] = strdup(tail[i]);
        if (!argv[at]) oom = 1;
        at++;
    }
    if (oom) {
        for (int i = 0; i < argc; i++) free(argv[i]);
        free(argv);
        return NULL;
    }
    *argc_out = argc;
    return argv;
}

/* Collect the union of the sets at argv[first..argc-1] into a
   malloc'd array of malloc'd member strings (the caller frees both),
   in first-seen order: each input's members in its insertion order,
   skipping any member an earlier input already contributed. The
   caller has type-checked every input (a missing key counts as an
   empty set), so a member is a duplicate exactly when
   store_sismember finds it in an earlier input — that also covers
   the same key named twice, whose second pass contributes nothing.
   Returns 0 on success, -1 on a wrong-type input (unreachable after
   the caller's check), -2 on out of memory; on failure everything
   collected so far is freed and the outputs are NULL / 0. */
static int collect_sunion(char **argv, int first, int argc,
                          char ***out, size_t *out_n) {
    char **kept = NULL;
    size_t kn = 0, kcap = 0;
    *out = NULL;
    *out_n = 0;
    for (int k = first; k < argc; k++) {
        char **members = NULL;
        size_t n = 0;
        int rc = store_smembers(g_store, argv[k], &members, &n);
        if (rc != 0) {
            for (size_t i = 0; i < kn; i++) free(kept[i]);
            free(kept);
            return rc;
        }
        for (size_t i = 0; i < n; i++) {
            int dup = 0;
            for (int e = first; e < k && !dup; e++) {
                if (store_sismember(g_store, argv[e], members[i]) == 1)
                    dup = 1;
            }
            if (dup) {
                free(members[i]);
                continue;
            }
            if (kn == kcap) {
                size_t ncap = kcap ? kcap * 2 : 16;
                char **grown = realloc(kept, ncap * sizeof(*grown));
                if (!grown) {
                    for (size_t j = i; j < n; j++) free(members[j]);
                    free(members);
                    for (size_t j = 0; j < kn; j++) free(kept[j]);
                    free(kept);
                    return -2;
                }
                kept = grown;
                kcap = ncap;
            }
            kept[kn++] = members[i];
        }
        free(members);
    }
    *out = kept;
    *out_n = kn;
    return 0;
}

/* ---------- MIGRATE destination connection ----------
 * MIGRATE is the one dispatch command that opens a socket: it
 * connects to the destination instance, AUTHs and SELECTs when
 * asked, RESTOREs each key's DUMP payload there, and only then
 * deletes the source key (unless COPY). Like real Redis it does
 * this synchronously on the event loop, so the loop stalls for
 * the duration — bounded by the caller's timeout, which is an
 * idle timeout: each connect, write, and read wait gets the full
 * timeout, and 0 waits indefinitely (as BLOCK 0 does). Migrating
 * to this same server therefore times out: the loop is busy
 * migrating and cannot answer itself. It must never run from
 * the AOF or the replication stream — propagation rewrites a
 * real migration as the DEL it performed locally, so neither
 * ever carries MIGRATE; the handler refuses if one shows up. */

typedef struct {
    int fd;
    long long timeout_ms; /* idle wait per operation; 0 = forever */
    char *buf;            /* unread reply bytes */
    size_t len, cap, pos;
} MigConn;

/* Wait until fd is ready for events. Returns 1 ready, 0 timed
   out, -1 on error (errno set). */
static int mig_wait(int fd, short events, long long timeout_ms) {
    struct pollfd pfd = {.fd = fd, .events = events};
    int t = timeout_ms == 0 ? -1
            : timeout_ms > INT_MAX ? INT_MAX : (int)timeout_ms;
    for (;;) {
        int rc = poll(&pfd, 1, t);
        if (rc > 0) return 1;
        if (rc == 0) return 0;
        if (errno != EINTR) return -1;
    }
}

/* Connect to host:port (any address family getaddrinfo returns).
   Returns the non-blocking fd, or -1 with *err_out a malloc'd
   description (the caller frees it). */
static int mig_connect(const char *host, int port, long long timeout_ms,
                       char **err_out) {
    char portbuf[16];
    snprintf(portbuf, sizeof(portbuf), "%d", port);
    struct addrinfo hints = {0};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    struct addrinfo *res = NULL;
    int gai = getaddrinfo(host, portbuf, &hints, &res);
    if (gai != 0) {
        *err_out = strdup(gai_strerror(gai));
        return -1;
    }
    int last_err = ECONNREFUSED;
    for (struct addrinfo *ai = res; ai; ai = ai->ai_next) {
        int fd = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
        if (fd < 0) { last_err = errno; continue; }
        int flags = fcntl(fd, F_GETFL, 0);
        if (flags < 0 || fcntl(fd, F_SETFL, flags | O_NONBLOCK) < 0) {
            last_err = errno;
            close(fd);
            continue;
        }
        int rc = connect(fd, ai->ai_addr, ai->ai_addrlen);
        if (rc < 0 && errno == EINPROGRESS) {
            int w = mig_wait(fd, POLLOUT, timeout_ms);
            if (w == 0) {
                last_err = ETIMEDOUT;
                close(fd);
                continue;
            }
            if (w < 0) {
                last_err = errno;
                close(fd);
                continue;
            }
            int soerr = 0;
            socklen_t slen = sizeof(soerr);
            if (getsockopt(fd, SOL_SOCKET, SO_ERROR, &soerr, &slen) < 0)
                soerr = errno;
            if (soerr != 0) {
                last_err = soerr;
                close(fd);
                continue;
            }
            rc = 0;
        }
        if (rc == 0) {
            freeaddrinfo(res);
            return fd;
        }
        last_err = errno;
        close(fd);
    }
    freeaddrinfo(res);
    *err_out = strdup(strerror(last_err));
    return -1;
}

/* Send all of data. Returns 0, or -1 on error/timeout. */
static int mig_send_all(MigConn *m, const char *data, size_t len) {
    size_t off = 0;
    while (off < len) {
        ssize_t n = send(m->fd, data + off, len - off, MSG_NOSIGNAL);
        if (n > 0) { off += (size_t)n; continue; }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            if (mig_wait(m->fd, POLLOUT, m->timeout_ms) == 1) continue;
            return -1;
        }
        return -1;
    }
    return 0;
}

/* Pull more reply bytes into the buffer. Returns 1 when bytes
   arrived, 0 on EOF, -1 on error/timeout. */
static int mig_fill(MigConn *m) {
    if (m->pos > 0) {
        memmove(m->buf, m->buf + m->pos, m->len - m->pos);
        m->len -= m->pos;
        m->pos = 0;
    }
    if (m->len == m->cap) {
        size_t ncap = m->cap ? m->cap * 2 : 4096;
        char *nb = realloc(m->buf, ncap);
        if (!nb) return -1;
        m->buf = nb;
        m->cap = ncap;
    }
    for (;;) {
        ssize_t n = recv(m->fd, m->buf + m->len, m->cap - m->len, 0);
        if (n > 0) { m->len += (size_t)n; return 1; }
        if (n == 0) return 0;
        if (errno == EINTR) continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            if (mig_wait(m->fd, POLLIN, m->timeout_ms) == 1) continue;
            return -1;
        }
        return -1;
    }
}

/* Read one CRLF-terminated line, malloc'd without the CRLF.
   NULL on EOF, error, timeout, or an overlong line. */
static char *mig_read_line(MigConn *m) {
    for (;;) {
        for (size_t i = m->pos; i + 1 < m->len; i++) {
            if (m->buf[i] == '\r' && m->buf[i + 1] == '\n') {
                size_t n = i - m->pos;
                char *line = malloc(n + 1);
                if (!line) return NULL;
                memcpy(line, m->buf + m->pos, n);
                line[n] = '\0';
                m->pos = i + 2;
                return line;
            }
        }
        if (m->len - m->pos > 65536) return NULL; /* not a reply line */
        if (mig_fill(m) != 1) return NULL;
    }
}

/* Consume exactly n reply bytes. Returns 0, or -1. */
static int mig_discard(MigConn *m, size_t n) {
    while (n > 0) {
        size_t have = m->len - m->pos;
        if (have > 0) {
            size_t take = have < n ? have : n;
            m->pos += take;
            n -= take;
            continue;
        }
        if (mig_fill(m) != 1) return -1;
    }
    return 0;
}

/* Read one RESP reply. Returns 1 for a simple string (+text in
   *text_out, malloc'd), 0 for an error reply (-text in
   *text_out), and -1 for an I/O failure, a timeout, or a reply
   that is not a simple/error string (a bulk or array reply is
   consumed whole, then reported as -1: AUTH, SELECT, and RESTORE
   all answer +OK or an error, so anything else means the peer
   is not speaking the protocol MIGRATE expects). */
static int mig_read_reply(MigConn *m, char **text_out, int depth) {
    *text_out = NULL;
    if (depth > 8) return -1;
    char *line = mig_read_line(m);
    if (!line) return -1;
    char kind = line[0];
    if (kind == '+' || kind == '-') {
        *text_out = strdup(line + 1);
        free(line);
        if (!*text_out) return -1;
        return kind == '+' ? 1 : 0;
    }
    long long n;
    int ok = parse_ll(line + 1, &n);
    free(line);
    if (!ok) return -1;
    if (kind == ':') return -1;
    if (kind == '$') {
        if (n == -1) return -1;
        if (n < 0 || n > 512LL * 1024 * 1024) return -1;
        if (mig_discard(m, (size_t)n + 2) < 0) return -1;
        return -1;
    }
    if (kind == '*') {
        if (n == -1) return -1;
        if (n < 0 || n > 1048576) return -1;
        for (long long i = 0; i < n; i++) {
            char *sub = NULL;
            if (mig_read_reply(m, &sub, depth + 1) < 0) {
                free(sub);
                return -1;
            }
            free(sub);
        }
        return -1;
    }
    return -1;
}

/* Send one command to the destination and require +OK. Returns
   0 on +OK, 1 when the destination answered an error (*err_out
   its text, malloc'd), -1 on an I/O failure or timeout, with
   *writing set when the failure was on the send side. */
static int mig_cmd(MigConn *m, char **argv, int argc,
                   char **err_out, int *writing) {
    *err_out = NULL;
    *writing = 0;
    Dbuf out = {0};
    emit_resp_cmd(&out, argv, argc);
    int rc = mig_send_all(m, out.data ? out.data : "", out.len);
    free(out.data);
    if (rc < 0) { *writing = 1; return -1; }
    char *text = NULL;
    rc = mig_read_reply(m, &text, 0);
    if (rc == 1 && text && strcmp(text, "OK") == 0) {
        free(text);
        return 0;
    }
    if (rc == 0) {
        *err_out = text;
        return 1;
    }
    free(text);
    return -1;
}


/* ---------- SLOWLOG ----------
 * The slow log, as in Redis: every command whose execution takes
 * at least slowlog-log-slower-than microseconds (default 10000,
 * 0 logs everything, a negative value disables the log) is
 * recorded, keeping the newest slowlog-max-len entries (default
 * 128, 0 records nothing). Both are CONFIG parameters, settable
 * at runtime. An entry is [id, unix timestamp, duration in
 * microseconds, argv, client ip:port, client name] -- the
 * six-element form Redis used before 8.10 added a seventh.
 * The stored argv is capped at 32 arguments, each truncated to
 * 128 bytes with a "... (N more bytes)" suffix, as in Redis, so
 * a huge value cannot bloat the log. Ids increase for the life
 * of the process and are not reset by SLOWLOG RESET.
 *
 * Timing wraps dispatch (see the dispatch wrapper below), so
 * what is measured is execution only: no network or reply time,
 * and a queued command is timed when EXEC runs it, not when it
 * queued. Commands handled outside dispatch -- the per-client
 * family (CLIENT/AUTH/HELLO), transaction control, and the
 * blocking commands, whose wait is not execution -- are not
 * recorded, and neither is SLOWLOG itself or an AOF replay.
 * A command applied from the replication link is recorded on
 * the replica, with the primary's address as the client.
 * Per-node admin state like CONFIG: never AOF-logged or
 * replicated, not persisted across a restart, NOAUTH-gated by
 * the caller, queued inside MULTI. The running connection's
 * address and name ride in the two globals below, installed by
 * ctx_begin (dispatch itself has no client). */
#define SLOWLOG_MAX_ARGC 32
#define SLOWLOG_MAX_ARG_LEN 128

typedef struct {
    long long id;
    long long timestamp;   /* unix seconds, when it finished */
    long long duration_us;
    char **argv;           /* owned, truncated copies */
    int argc;
    char *client_addr;     /* owned, "" when unknown */
    char *client_name;     /* owned, "" when unnamed */
} SlowlogEntry;

static SlowlogEntry *g_slowlog;
static size_t g_slowlog_len, g_slowlog_cap;
static long long g_slowlog_next_id;
static long long g_slowlog_threshold_us = 10000;
static long long g_slowlog_max_len = 128;
static char g_slowlog_client_addr[80];
static char *g_slowlog_client_name;

static void slowlog_entry_clear(SlowlogEntry *e) {
    for (int i = 0; i < e->argc; i++) free(e->argv[i]);
    free(e->argv);
    free(e->client_addr);
    free(e->client_name);
    memset(e, 0, sizeof(*e));
}

/* Drop the oldest entries until at most g_slowlog_max_len remain
   (also after CONFIG SET lowers the limit). */
static void slowlog_trim(void) {
    while (g_slowlog_max_len >= 0 &&
           g_slowlog_len > (size_t)g_slowlog_max_len) {
        slowlog_entry_clear(&g_slowlog[0]);
        memmove(g_slowlog, g_slowlog + 1,
                (g_slowlog_len - 1) * sizeof(SlowlogEntry));
        g_slowlog_len--;
    }
}

static void slowlog_reset(void) {
    for (size_t i = 0; i < g_slowlog_len; i++)
        slowlog_entry_clear(&g_slowlog[i]);
    g_slowlog_len = 0;
}

/* One argument as stored: a copy, truncated past 128 bytes. */
static char *slowlog_arg_copy(const char *arg) {
    size_t len = strlen(arg);
    if (len <= SLOWLOG_MAX_ARG_LEN) return strdup(arg);
    char suffix[64];
    int slen = snprintf(suffix, sizeof(suffix),
                        "... (%zu more bytes)",
                        len - SLOWLOG_MAX_ARG_LEN);
    char *copy = malloc(SLOWLOG_MAX_ARG_LEN + (size_t)slen + 1);
    if (!copy) return NULL;
    memcpy(copy, arg, SLOWLOG_MAX_ARG_LEN);
    memcpy(copy + SLOWLOG_MAX_ARG_LEN, suffix, (size_t)slen + 1);
    return copy;
}

static void slowlog_record(char **argv, int argc, long long duration_us) {
    if (g_slowlog_threshold_us < 0 || g_slowlog_max_len == 0) return;
    if (duration_us < g_slowlog_threshold_us) return;
    if (g_slowlog_len == g_slowlog_cap) {
        size_t ncap = g_slowlog_cap ? g_slowlog_cap * 2 : 16;
        SlowlogEntry *nl = realloc(g_slowlog, ncap * sizeof(SlowlogEntry));
        if (!nl) return;
        g_slowlog = nl;
        g_slowlog_cap = ncap;
    }
    SlowlogEntry *e = &g_slowlog[g_slowlog_len];
    memset(e, 0, sizeof(*e));
    e->argc = argc < SLOWLOG_MAX_ARGC ? argc : SLOWLOG_MAX_ARGC;
    e->argv = calloc((size_t)e->argc, sizeof(char *));
    e->client_addr = strdup(g_slowlog_client_addr);
    e->client_name = strdup(g_slowlog_client_name
                                ? g_slowlog_client_name : "");
    if (!e->argv || !e->client_addr || !e->client_name) {
        slowlog_entry_clear(e);
        return;
    }
    for (int i = 0; i < e->argc; i++) {
        e->argv[i] = slowlog_arg_copy(argv[i]);
        if (!e->argv[i]) {
            slowlog_entry_clear(e);
            return;
        }
    }
    e->id = g_slowlog_next_id++;
    e->timestamp = now_ms() / 1000;
    e->duration_us = duration_us;
    g_slowlog_len++;
    slowlog_trim();
}

/* Every command name cinder answers to, in COMMAND reply order.
   File scope because the latency histograms below key their
   buckets by this table: an unknown command name gets no
   histogram, so a client cannot grow the table with invented
   names. Commands handled outside dispatch (MULTI/EXEC and
   friends, SYNC/PSYNC/REPLICAOF, the per-client family) are
   listed for COMMAND but never reach the histogram recorder. */
static const char *const g_command_names[] = {"PING", "ECHO", "QUIT", "SHUTDOWN", "SET", "GET",
    "MSET", "MGET", "GETDEL", "GETEX",
    "SETNX", "SETEX", "GETSET", "APPEND", "STRLEN",
    "GETRANGE", "SETRANGE", "SETBIT", "GETBIT", "BITCOUNT", "BITOP", "BITFIELD",
    "DEL", "EXISTS", "TYPE", "RENAME", "RENAMENX", "COPY", "DUMP", "RESTORE", "MIGRATE", "UNLINK", "OBJECT", "MEMORY", "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "TTL", "PTTL", "PERSIST", "INCR", "DECR",
    "INCRBY", "DECRBY", "LPUSH", "RPUSH", "LPOP", "RPOP", "LLEN", "LRANGE",
    "LINDEX", "LSET", "LINSERT", "LPUSHX", "RPUSHX", "LTRIM", "LPOS", "LREM",
    "LMOVE", "BLMOVE", "RPOPLPUSH", "BRPOPLPUSH", "LMPOP", "BLMPOP", "BLPOP", "BRPOP",
    "SADD", "SREM", "SMEMBERS", "SSCAN", "SISMEMBER", "SMISMEMBER", "SRANDMEMBER", "SPOP", "SCARD", "SDIFF", "SDIFFSTORE", "SINTER", "SINTERSTORE", "SINTERCARD", "SUNION", "SUNIONSTORE", "SMOVE",
    "PFADD", "PFCOUNT", "PFMERGE",
    "GEOADD", "GEODIST", "GEOPOS", "GEOHASH",
    "GEOSEARCH", "GEOSEARCHSTORE", "GEORADIUS", "GEORADIUSBYMEMBER",
    "GEORADIUS_RO", "GEORADIUSBYMEMBER_RO",
    "HSET", "HGET", "HDEL", "HEXISTS", "HLEN", "HSTRLEN", "HGETALL",
    "HMSET", "HMGET", "HSETNX", "HINCRBY", "HKEYS", "HVALS", "HRANDFIELD",
    "HINCRBYFLOAT", "HSCAN",
    "HEXPIRE", "HPEXPIRE", "HEXPIREAT", "HPEXPIREAT",
    "HTTL", "HPTTL", "HPERSIST",
    "XADD", "XTRIM", "XRANGE", "XREVRANGE", "XLEN", "XREAD",
    "XGROUP", "XREADGROUP", "XACK", "XDEL", "XPENDING", "XCLAIM", "XAUTOCLAIM", "XINFO",
    "ZADD", "ZSCORE", "ZMSCORE", "ZDIFF", "ZUNION", "ZINTER", "ZINTERCARD", "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE", "ZCARD", "ZRANGE", "ZREVRANGE", "ZRANGEBYSCORE",
    "ZREVRANGEBYSCORE", "ZRANGEBYLEX", "ZREVRANGEBYLEX", "ZLEXCOUNT", "ZCOUNT", "ZREM",
    "ZREMRANGEBYSCORE", "ZREMRANGEBYRANK", "ZREMRANGEBYLEX",
    "ZRANK", "ZREVRANK", "ZINCRBY", "ZPOPMIN", "ZPOPMAX", "ZMPOP", "BZMPOP", "BZPOPMIN", "BZPOPMAX", "ZRANDMEMBER", "ZSCAN",
    "KEYS", "SCAN", "FLUSHALL", "FLUSHDB", "RANDOMKEY", "SORT", "SORT_RO", "DBSIZE", "INFO", "COMMAND", "SAVE", "BGSAVE",
    "LASTSAVE",
    "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH", "SELECT", "RESET",
    "AUTH", "HELLO", "CLIENT", "CONFIG", "SLOWLOG", "LATENCY",
    "SYNC", "PSYNC", "REPLICAOF"};

/* ---------- LATENCY ----------

 * The latency monitor, as in Redis: when latency-monitor-threshold
 * (milliseconds, a CONFIG parameter, default 0 = disabled, as in
 * Redis) is positive, a command whose execution takes at least
 * that long adds a sample to the "command" event. Each event
 * keeps the newest 160 samples (Redis's LATENCY_TS_LEN) as
 * [unix timestamp, latency in whole milliseconds], plus the
 * highest latency seen since the last reset. Timing wraps
 * dispatch, exactly like SLOWLOG, so a sample is execution only:
 * no network or reply time, a queued command timed at EXEC, and
 * the per-client family, transaction control, and the blocking
 * commands (handled outside dispatch, their wait is not
 * execution) are not sampled; neither is LATENCY itself (like
 * SLOWLOG excluding itself, so RESET followed by LATEST reads
 * empty) or an AOF replay. A command applied from the
 * replication link is sampled on the replica.
 *
 * "command" is the only event cinder measures: there is no fork
 * to time (BGSAVE serializes on the loop and writes from a
 * worker), and the AOF fsync runs on the flush thread, so
 * Redis's fork / aof-fsync events have no counterpart here and
 * are never invented -- HISTORY of an unknown event is an empty
 * array and GRAPH of one is an error, as in Redis. Per-node
 * admin state like SLOWLOG: never AOF-logged or replicated, not
 * persisted across a restart, NOAUTH-gated by the caller, queued
 * inside MULTI.
 *
 * LATENCY HISTOGRAM is the other half, as in Redis: while
 * latency-tracking (a CONFIG parameter, yes by default, as in
 * Redis) is on, every command that runs through dispatch -- the
 * same timing point as above, so execution only, a queued
 * command timed at EXEC, a replicated command counted on the
 * replica, AOF replay never -- adds its duration to its own
 * command's histogram, whether or not it crossed the monitor
 * threshold and whether it succeeded or errored. Buckets are
 * powers of two microseconds, 1, 2, 4, ... 2^30, a call landing
 * in the smallest bucket at or above its duration (the top
 * bucket also catches anything slower, so the cumulative counts
 * always end at the call count). Keyed by the top-level command
 * name only: cinder does not split subcommands the way Redis
 * splits config|get, so CONFIG is one histogram. Commands
 * handled outside dispatch (the per-client family, transaction
 * control, a blocking command's wait) and unknown command names
 * get no histogram; a blocking command queued in MULTI records
 * its single try at EXEC. LATENCY RESET does not clear the
 * histograms, as in Redis, and neither does turning tracking
 * off -- that only stops recording until it is turned back on.
 * CONFIG RESETSTAT is the reset, as in Redis.
 *
 * The same table carries INFO commandstats, as in Redis: a
 * per-command call count and total execution microseconds,
 * recorded for every dispatched command whether or not
 * latency-tracking is on (that switch gates only the histogram
 * buckets, as in Redis), success or error alike, at the same
 * timing point -- so a queued command counts at EXEC, a
 * replicated command counts on the replica, and AOF replay,
 * commands handled outside dispatch, and unknown names count
 * nothing. The recorder runs after dispatch, so an INFO
 * commandstats reply does not include the INFO call asking, and
 * CONFIG RESETSTAT restarts CONFIG's own line at the reset call.
 * Each line also carries Redis's failed_calls: the dispatched
 * calls of that command whose reply was a top-level error, read
 * back from the reply at the same point errorstats counts it
 * (below), so a queued command's failure lands at EXEC and an
 * unknown name -- no line at all -- fails nowhere here, though
 * errorstats still counts its ERR. Each line also carries
 * Redis's rejected_calls: calls refused before execution, which
 * in cinder is the NOAUTH gate (the event loop's gate, and a bare
 * HELLO answering NOAUTH itself), recorded at the gate per known
 * command name -- so a command only ever refused still gets a
 * line, with calls=0 and usec_per_call=0.00, while an unknown
 * name refused at the gate gets none, as it has no entry. A
 * rejection is not a dispatched call: it adds no calls/usec, no
 * histogram bucket, and no errorstats count (errorstats keeps
 * its dispatch boundary). CONFIG RESETSTAT zeroes every field
 * (the table memset covers them all).
 *
 * INFO errorstats is the companion, as in Redis: one
 * errorstat_<code>:count=<n> line per error code seen, where the
 * code is the first token of the error reply on the wire (ERR for
 * most cinder errors, BUSYKEY and IOERR where the reply carries
 * those codes). It is counted at the same dispatch point, from
 * the reply dispatch_inner just produced: a top-level error reply
 * counts once under its code, a queued command counts at EXEC
 * (an error element in the EXEC array was a top-level error in
 * its own dispatch), a replicated command counts on the replica,
 * and AOF replay never counts. An unknown command name counts
 * under ERR, as its reply says, even though it gets no
 * commandstats line. Errors answered outside dispatch -- the
 * NOAUTH gate, AUTH's WRONGPASS, HELLO's NOPROTO, a blocking
 * client's UNBLOCKED -- are not counted, the same boundary
 * commandstats draws. Lines answer in code order (alphabetical),
 * so the section is deterministic whatever order errors arrived
 * in; a code with no errors since the last CONFIG RESETSTAT
 * (which zeroes the section, as in Redis) has no line. The
 * same dispatch point bumps INFO stats' total_error_replies
 * (see the counter at the top of the file), so the total is
 * the sum of this section's counts, save an error whose code
 * found the table below full.
 *
 * INFO latencystats is the third companion, as in Redis: one
 * latency_percentiles_usec_<command>:p50=<usec>,p99=<usec>,
 * p99.9=<usec> line per command with histogrammed calls, in
 * COMMAND-table order, read straight off the histograms above
 * -- so latency-tracking gates it (calls made while tracking
 * was off are in commandstats but in no percentile), a queued
 * command lands at EXEC, a replicated command on the replica,
 * AOF replay and rejected calls never, and CONFIG RESETSTAT
 * zeroes it with the histograms. Each percentile is the upper
 * bound of the smallest power-of-two bucket whose cumulative
 * count reaches that percentile's rank: the resolution the
 * histogram actually keeps, as LATENCY HISTOGRAM exposes it,
 * not an interpolated value. Which percentiles are exported
 * is Redis's latency-tracking-info-percentiles CONFIG
 * parameter (default 50 99 99.9, as in Redis): 1 to 16
 * space-separated percentiles, each above 0 and at most 100
 * with at most six decimal places, exported in the order
 * given. Percentiles are stored as exact decimal integers
 * (millionths of a percent), so a rank like 99.9% of 1000
 * calls is exactly 999, never a floating-point neighbour,
 * and CONFIG GET answers the normalised list (50.0 reads
 * back as 50). */
#define LATENCY_SAMPLES 160

typedef struct {
    long long timestamp;   /* unix seconds, when it finished */
    long long latency_ms;
} LatencySample;

typedef struct {
    const char *name;
    LatencySample samples[LATENCY_SAMPLES]; /* ring, next is oldest
                                               once full */
    size_t len;
    size_t next;           /* ring slot the next sample takes */
    long long max_ms;      /* highest since the last reset */
    int seen;              /* a sample was ever recorded; RESET
                              counts seen events, as Redis counts
                              the events its dict still holds */
} LatencyEvent;

static LatencyEvent g_latency_events[] = {
    {"command", {{0, 0}}, 0, 0, 0, 0},
};
static long long g_latency_threshold_ms; /* 0 = disabled */

static LatencyEvent *latency_find_event(const char *name) {
    for (size_t i = 0;
         i < sizeof(g_latency_events) / sizeof(g_latency_events[0]);
         i++)
        if (strcasecmp(name, g_latency_events[i].name) == 0)
            return &g_latency_events[i];
    return NULL;
}

static void latency_record_command(long long duration_us) {
    if (g_latency_threshold_ms <= 0) return;
    long long ms = duration_us / 1000;
    if (ms < g_latency_threshold_ms) return;
    LatencyEvent *e = &g_latency_events[0]; /* "command" */
    e->samples[e->next].timestamp = now_ms() / 1000;
    e->samples[e->next].latency_ms = ms;
    e->next = (e->next + 1) % LATENCY_SAMPLES;
    if (e->len < LATENCY_SAMPLES) e->len++;
    if (ms > e->max_ms) e->max_ms = ms;
    e->seen = 1;
}

static void latency_reset_event(LatencyEvent *e) {
    memset(e->samples, 0, sizeof(e->samples));
    e->len = 0;
    e->next = 0;
    e->max_ms = 0;
    /* seen stays: the event exists for the life of the process */
}

/* The i-th sample, oldest first (i < e->len). */
static const LatencySample *latency_sample_at(const LatencyEvent *e,
                                              size_t i) {
    size_t start = e->len < LATENCY_SAMPLES ? 0 : e->next;
    return &e->samples[(start + i) % LATENCY_SAMPLES];
}

#define LATENCY_HIST_BUCKETS 31 /* 2^0 .. 2^30 microseconds */

typedef struct {
    long long calls;     /* INFO commandstats: every dispatched
                            call, tracking on or off */
    long long usec;      /* INFO commandstats: total execution
                            microseconds over those calls */
    long long failed_calls; /* INFO commandstats: of those calls,
                               the ones whose reply was a
                               top-level error */
    long long rejected_calls; /* INFO commandstats: calls refused
                                 before execution (the NOAUTH
                                 gate); not part of calls */
    long long hist_calls; /* LATENCY HISTOGRAM: calls recorded
                             while latency-tracking was on; the
                             buckets below sum to this */
    long long buckets[LATENCY_HIST_BUCKETS]; /* per-bucket counts;
                                                the reply makes
                                                them cumulative */
} LatencyHistogram;

/* One entry per command name, parallel to g_command_names. */
static LatencyHistogram g_latency_histograms[
    sizeof(g_command_names) / sizeof(g_command_names[0])];
static int g_latency_tracking = 1; /* CONFIG latency-tracking */

/* CONFIG latency-tracking-info-percentiles: which percentiles
   INFO latencystats exports, in the order given. Stored as
   millionths of a percent (50 is 50000000, 99.9 is 99900000)
   so parsing, formatting and rank arithmetic are exact decimal
   work, with no floating-point rounding at the boundaries. */
#define LATENCY_INFO_PERCENTILES_MAX 16
#define LATENCY_PERCENTILE_SCALE 1000000LL
static long long g_latency_info_percentiles[
    LATENCY_INFO_PERCENTILES_MAX] = {
    50 * LATENCY_PERCENTILE_SCALE,
    99 * LATENCY_PERCENTILE_SCALE,
    999 * LATENCY_PERCENTILE_SCALE / 10, /* 99.9 */
};
static size_t g_latency_info_percentiles_len = 3;

/* Parse a latency-tracking-info-percentiles value: 1 to 16
   space/tab-separated decimal percentiles, each above 0 and at
   most 100, with at most six digits after the point (the
   resolution the stored form keeps). Anything else -- empty,
   signed, exponent notation, a comma, a seventh decimal digit,
   a seventeenth percentile -- is refused whole. On success the
   percentiles land in out[0..*out_len). */
static int latency_info_percentiles_parse(const char *value,
                                          long long *out,
                                          size_t *out_len) {
    size_t n = 0;
    const char *p = value;
    for (;;) {
        while (*p == ' ' || *p == '\t') p++;
        if (*p == '\0') break;
        if (n >= LATENCY_INFO_PERCENTILES_MAX) return 0;
        long long whole = 0;
        int whole_digits = 0;
        while (*p >= '0' && *p <= '9') {
            whole = whole * 10 + (*p - '0');
            if (whole > 100) return 0; /* also bounds the growth */
            whole_digits++;
            p++;
        }
        long long frac = 0;
        int frac_digits = 0;
        if (*p == '.') {
            p++;
            while (*p >= '0' && *p <= '9') {
                if (frac_digits >= 6) return 0;
                frac = frac * 10 + (*p - '0');
                frac_digits++;
                p++;
            }
        }
        if (whole_digits == 0 && frac_digits == 0) return 0;
        if (*p != '\0' && *p != ' ' && *p != '\t') return 0;
        while (frac_digits < 6) {
            frac *= 10;
            frac_digits++;
        }
        long long units = whole * LATENCY_PERCENTILE_SCALE + frac;
        if (units <= 0 ||
            units > 100 * LATENCY_PERCENTILE_SCALE)
            return 0;
        out[n++] = units;
    }
    if (n == 0) return 0;
    *out_len = n;
    return 1;
}

/* One percentile as CONFIG GET / an INFO label writes it: the
   normalised decimal, trailing zeros dropped (50, 99.9). */
static void latency_percentile_format(long long units, char *buf,
                                      size_t cap) {
    long long whole = units / LATENCY_PERCENTILE_SCALE;
    long long frac = units % LATENCY_PERCENTILE_SCALE;
    if (frac == 0) {
        snprintf(buf, cap, "%lld", whole);
        return;
    }
    char frac_buf[8];
    snprintf(frac_buf, sizeof(frac_buf), "%06lld", frac);
    size_t len = strlen(frac_buf);
    while (len > 0 && frac_buf[len - 1] == '0')
        frac_buf[--len] = '\0';
    snprintf(buf, cap, "%lld.%s", whole, frac_buf);
}

/* Command-name lookup for the histogram table: a small
   open-addressing hash over g_command_names, built on first use,
   so recording a call is not a linear scan of every name. Slots
   hold an index + 1; 0 is empty. */
#define LATENCY_HIST_SLOTS 512
static size_t g_latency_hist_slots[LATENCY_HIST_SLOTS];
static int g_latency_hist_slots_built;

static unsigned latency_name_hash(const char *name) {
    unsigned h = 2166136261u; /* FNV-1a, case-insensitive */
    for (const unsigned char *p = (const unsigned char *)name; *p;
         p++) {
        h ^= (unsigned)tolower(*p);
        h *= 16777619u;
    }
    return h;
}

/* Index into g_command_names / g_latency_histograms, or -1 for a
   name cinder does not answer to. */
static long latency_histogram_index(const char *name) {
    if (!g_latency_hist_slots_built) {
        for (size_t i = 0;
             i < sizeof(g_command_names) / sizeof(g_command_names[0]);
             i++) {
            size_t slot = latency_name_hash(g_command_names[i]) &
                          (LATENCY_HIST_SLOTS - 1);
            while (g_latency_hist_slots[slot])
                slot = (slot + 1) & (LATENCY_HIST_SLOTS - 1);
            g_latency_hist_slots[slot] = i + 1;
        }
        g_latency_hist_slots_built = 1;
    }
    size_t slot = latency_name_hash(name) & (LATENCY_HIST_SLOTS - 1);
    while (g_latency_hist_slots[slot]) {
        size_t i = g_latency_hist_slots[slot] - 1;
        if (strcasecmp(name, g_command_names[i]) == 0)
            return (long)i;
        slot = (slot + 1) & (LATENCY_HIST_SLOTS - 1);
    }
    return -1;
}

/* Record one dispatched call: commandstats always (failed when
   the reply was a top-level error, as errorstats counted it),
   the histogram bucket only while latency-tracking is on. */
static void latency_histogram_record(const char *cmd,
                                     long long duration_us,
                                     int failed) {
    long i = latency_histogram_index(cmd);
    if (i < 0) return; /* unknown command: no entry */
    LatencyHistogram *h = &g_latency_histograms[i];
    h->calls++;
    h->usec += duration_us;
    if (failed) h->failed_calls++;
    if (!g_latency_tracking) return;
    int bucket = 0;
    while (bucket < LATENCY_HIST_BUCKETS - 1 &&
           duration_us > (1LL << bucket))
        bucket++;
    h->hist_calls++;
    h->buckets[bucket]++;
}

/* Record one call refused before execution (the NOAUTH gate):
   rejected_calls only -- no calls/usec, no histogram bucket.
   Unknown names have no entry and record nothing. */
static void commandstats_record_rejected(const char *cmd) {
    long i = latency_histogram_index(cmd);
    if (i < 0) return; /* unknown command: no entry */
    g_latency_histograms[i].rejected_calls++;
}

/* INFO latencystats percentile, in microseconds: the upper
   bound of the smallest histogram bucket whose cumulative count
   reaches the percentile's rank (ceil of the percentile, in
   millionths of a percent, of the histogrammed calls, at least
   the first call). The buckets are
   powers of two, so the answer is one of those bounds -- the
   same resolution LATENCY HISTOGRAM exposes, not an
   interpolation the histogram cannot support. Only calls
   recorded while latency-tracking was on are in the histogram,
   so a command with none has no latencystats line, however many
   calls commandstats counted for it. Caller checks hist_calls. */
static long long latency_percentile_usec(const LatencyHistogram *h,
                                         long long units) {
    /* Exact integer rank: ceil(units/100000000 * hist_calls).
       __int128 keeps the product exact however many calls the
       histogram has gathered. */
    long long rank = (long long)(
        ((__int128)units * h->hist_calls +
         100 * LATENCY_PERCENTILE_SCALE - 1) /
        (100 * LATENCY_PERCENTILE_SCALE));
    if (rank < 1) rank = 1;
    if (rank > h->hist_calls) rank = h->hist_calls;
    long long cumulative = 0;
    for (int b = 0; b < LATENCY_HIST_BUCKETS; b++) {
        cumulative += h->buckets[b];
        if (cumulative >= rank) return 1LL << b;
    }
    return 1LL << (LATENCY_HIST_BUCKETS - 1);
}

/* INFO errorstats: counts by wire error code (see above). The
   codes are server-generated, so a small fixed table holds every
   code cinder can emit; a code that somehow found the table full
   would go uncounted rather than evict a real count. */
#define ERRORSTAT_MAX_CODES 64
#define ERRORSTAT_CODE_CAP 32
typedef struct {
    char code[ERRORSTAT_CODE_CAP];
    long long count;
} ErrorStat;
static ErrorStat g_errorstats[ERRORSTAT_MAX_CODES];
static size_t g_errorstats_len;

/* Count one dispatched reply if it is a top-level error: the code
   is the token after the leading '-', up to the first space or
   the end of the line. Anything else (a simple string, an
   integer, a bulk or array reply -- including an array holding
   error elements some handler built itself) counts nothing.
   Answers whether the reply was such an error, which is also
   commandstats' failed_calls test for the command. */
static int errorstats_record(const Dbuf *reply) {
    if (!reply->data || reply->len < 2 || reply->data[0] != '-')
        return 0;
    char code[ERRORSTAT_CODE_CAP];
    size_t n = 0;
    while (1 + n < reply->len && n < sizeof(code) - 1) {
        char ch = reply->data[1 + n];
        if (!((ch >= 'A' && ch <= 'Z') ||
              (ch >= 'a' && ch <= 'z') ||
              (ch >= '0' && ch <= '9') || ch == '_'))
            break;
        code[n++] = ch;
    }
    if (n == 0) return 0;
    /* The token must end at a space or the line end; a longer
       token than the cap is not a code cinder emits, and
       truncating it could merge two codes into one line. */
    if (1 + n < reply->len && reply->data[1 + n] != ' ' &&
        reply->data[1 + n] != '\r')
        return 0;
    code[n] = '\0';
    for (size_t i = 0; i < g_errorstats_len; i++) {
        if (strcmp(g_errorstats[i].code, code) == 0) {
            g_errorstats[i].count++;
            return 1;
        }
    }
    /* A full table leaves the code uncounted in errorstats, but
       the call still failed, so the answer stands. */
    if (g_errorstats_len < ERRORSTAT_MAX_CODES) {
        memcpy(g_errorstats[g_errorstats_len].code, code, n + 1);
        g_errorstats[g_errorstats_len].count = 1;
        g_errorstats_len++;
    }
    return 1;
}

static void errorstats_reset(void) {
    memset(g_errorstats, 0, sizeof(g_errorstats));
    g_errorstats_len = 0;
}

/* ---------- CONFIG ----------
 * The parameters cinder actually has, under their Redis names where
 * the meaning is the same (port, dir, databases, appendonly,
 * appendfsync, requirepass, masterauth, repl-backlog-size) and
 * cinder's own names where Redis has no equivalent (max-entries is a
 * key count, not Redis's byte-denominated maxmemory; threads is the
 * BGSAVE worker pool). Nothing else is listed: a parameter cinder
 * does not implement is absent from CONFIG GET *, not reported with
 * an invented value. appendfsync, requirepass, masterauth and
 * max-entries can be set at runtime and take effect at once; the
 * rest are fixed at startup (the listener is bound, the AOF and
 * snapshot paths are open, the backlog ring and the thread pool are
 * allocated, there is one database and the AOF is always on), so
 * CONFIG SET answers an honest error naming the startup flag.
 * CONFIG is per-node admin state like CLIENT: never AOF-logged or
 * replicated (a replica keeps its own settings), NOAUTH-gated by
 * the caller, and queued inside MULTI to run at EXEC. */
static const char *const g_config_params[] = {
    "port", "dir", "databases", "appendonly", "appendfsync",
    "requirepass", "masterauth", "max-entries", "repl-backlog-size",
    "threads", "slowlog-log-slower-than", "slowlog-max-len",
    "latency-monitor-threshold", "latency-tracking",
    "latency-tracking-info-percentiles",
};

/* Case-insensitive glob with '*' and '?', for CONFIG GET patterns
   (parameter names are lower-case; Redis matches them regardless of
   the pattern's case). */
static int config_glob_match(const char *pat, const char *str) {
    while (*pat) {
        if (*pat == '*') {
            while (*pat == '*') pat++;
            if (!*pat) return 1;
            for (;;) {
                if (config_glob_match(pat, str)) return 1;
                if (!*str) return 0;
                str++;
            }
        }
        if (*pat == '?') {
            if (!*str) return 0;
            pat++;
            str++;
            continue;
        }
        if (tolower((unsigned char)*pat) != tolower((unsigned char)*str))
            return 0;
        pat++;
        str++;
    }
    return *str == '\0';
}

/* Current value of a known parameter, formatted into buf. */
static void config_value(const char *name, char *buf, size_t cap) {
    if (strcasecmp(name, "port") == 0)
        snprintf(buf, cap, "%d", g_port);
    else if (strcasecmp(name, "dir") == 0)
        snprintf(buf, cap, "%s", g_data_dir);
    else if (strcasecmp(name, "databases") == 0)
        snprintf(buf, cap, "1");
    else if (strcasecmp(name, "appendonly") == 0)
        snprintf(buf, cap, "yes");
    else if (strcasecmp(name, "appendfsync") == 0)
        snprintf(buf, cap, "%s", aof_policy_name());
    else if (strcasecmp(name, "requirepass") == 0)
        snprintf(buf, cap, "%s", g_requirepass ? g_requirepass : "");
    else if (strcasecmp(name, "masterauth") == 0)
        snprintf(buf, cap, "%s", g_masterauth ? g_masterauth : "");
    else if (strcasecmp(name, "max-entries") == 0)
        snprintf(buf, cap, "%zu", g_max_entries);
    else if (strcasecmp(name, "repl-backlog-size") == 0)
        snprintf(buf, cap, "%zu", g_backlog_cap);
    else if (strcasecmp(name, "threads") == 0)
        snprintf(buf, cap, "%d", g_nthreads);
    else if (strcasecmp(name, "slowlog-log-slower-than") == 0)
        snprintf(buf, cap, "%lld", g_slowlog_threshold_us);
    else if (strcasecmp(name, "slowlog-max-len") == 0)
        snprintf(buf, cap, "%lld", g_slowlog_max_len);
    else if (strcasecmp(name, "latency-monitor-threshold") == 0)
        snprintf(buf, cap, "%lld", g_latency_threshold_ms);
    else if (strcasecmp(name, "latency-tracking") == 0)
        snprintf(buf, cap, "%s", g_latency_tracking ? "yes" : "no");
    else if (strcasecmp(name,
                        "latency-tracking-info-percentiles") == 0) {
        size_t off = 0;
        if (cap) buf[0] = '\0';
        for (size_t i = 0; i < g_latency_info_percentiles_len; i++) {
            char one[32];
            latency_percentile_format(
                g_latency_info_percentiles[i], one, sizeof(one));
            int wrote = snprintf(buf + off, cap > off ? cap - off : 0,
                                 "%s%s", i ? " " : "", one);
            if (wrote < 0) break;
            off += (size_t)wrote;
            if (off >= cap) break;
        }
    }
    else if (cap)
        buf[0] = '\0';
}

/* Validate one CONFIG SET pair without applying it. Returns 1 when
   the pair can be applied; otherwise writes the error reply and
   returns 0. CONFIG SET validates every pair before applying any,
   so a bad pair in a multi-pair call changes nothing. */
static int config_validate_set(const char *name, const char *value,
                               Dbuf *reply) {
    char msg[512];
    if (strcasecmp(name, "appendfsync") == 0) {
        if (strcasecmp(value, "always") != 0 &&
            strcasecmp(value, "everysec") != 0) {
            snprintf(msg, sizeof(msg),
                     "Invalid argument '%s' for CONFIG SET "
                     "'appendfsync': cinder supports always and "
                     "everysec, not no", value);
            return dbuf_error(reply, msg), 0;
        }
        return 1;
    }
    if (strcasecmp(name, "requirepass") == 0 ||
        strcasecmp(name, "masterauth") == 0)
        return 1; /* any value; empty clears, as at startup */
    if (strcasecmp(name, "max-entries") == 0) {
        long long n;
        if (!parse_ll(value, &n) || n < 0) {
            snprintf(msg, sizeof(msg),
                     "Invalid argument '%s' for CONFIG SET "
                     "'max-entries': want a non-negative integer "
                     "(0 = unlimited)", value);
            return dbuf_error(reply, msg), 0;
        }
        return 1;
    }
    if (strcasecmp(name, "slowlog-log-slower-than") == 0) {
        long long n;
        if (!parse_ll(value, &n)) {
            snprintf(msg, sizeof(msg),
                     "Invalid argument '%s' for CONFIG SET "
                     "'slowlog-log-slower-than': want an integer "
                     "number of microseconds (0 = log everything, "
                     "negative = disabled)", value);
            return dbuf_error(reply, msg), 0;
        }
        return 1;
    }
    if (strcasecmp(name, "slowlog-max-len") == 0) {
        long long n;
        if (!parse_ll(value, &n) || n < 0) {
            snprintf(msg, sizeof(msg),
                     "Invalid argument '%s' for CONFIG SET "
                     "'slowlog-max-len': want a non-negative integer "
                     "(0 = record nothing)", value);
            return dbuf_error(reply, msg), 0;
        }
        return 1;
    }
    if (strcasecmp(name, "latency-monitor-threshold") == 0) {
        long long n;
        if (!parse_ll(value, &n) || n < 0) {
            snprintf(msg, sizeof(msg),
                     "Invalid argument '%s' for CONFIG SET "
                     "'latency-monitor-threshold': want a "
                     "non-negative integer number of milliseconds "
                     "(0 = disabled)", value);
            return dbuf_error(reply, msg), 0;
        }
        return 1;
    }
    if (strcasecmp(name, "latency-tracking") == 0) {
        if (strcasecmp(value, "yes") != 0 &&
            strcasecmp(value, "no") != 0) {
            snprintf(msg, sizeof(msg),
                     "Invalid argument '%s' for CONFIG SET "
                     "'latency-tracking': want yes or no", value);
            return dbuf_error(reply, msg), 0;
        }
        return 1;
    }
    if (strcasecmp(name, "latency-tracking-info-percentiles") == 0) {
        long long parsed[LATENCY_INFO_PERCENTILES_MAX];
        size_t parsed_len = 0;
        if (!latency_info_percentiles_parse(value, parsed,
                                            &parsed_len)) {
            snprintf(msg, sizeof(msg),
                     "Invalid argument '%s' for CONFIG SET "
                     "'latency-tracking-info-percentiles': want 1 "
                     "to 16 space-separated percentiles, each "
                     "above 0 and at most 100, with at most 6 "
                     "decimal places", value);
            return dbuf_error(reply, msg), 0;
        }
        return 1;
    }
    /* Known but startup-fixed parameters, each with its flag. */
    static const struct { const char *name, *why; } fixed[] = {
        {"port", "the listener is already bound; restart with --port"},
        {"dir", "the AOF and snapshot paths are already open; "
                "restart with --data-dir"},
        {"databases", "cinder has one database"},
        {"appendonly", "the AOF is always on in cinder"},
        {"repl-backlog-size", "the backlog ring is allocated at "
                              "startup; restart with --repl-backlog-size"},
        {"threads", "the worker pool is created at startup; "
                    "restart with --threads"},
    };
    for (size_t i = 0; i < sizeof(fixed) / sizeof(fixed[0]); i++) {
        if (strcasecmp(name, fixed[i].name) == 0) {
            snprintf(msg, sizeof(msg),
                     "CONFIG SET %s is not supported: %s",
                     fixed[i].name, fixed[i].why);
            return dbuf_error(reply, msg), 0;
        }
    }
    snprintf(msg, sizeof(msg),
             "Unknown option or number of arguments for CONFIG SET "
             "- '%s'", name);
    return dbuf_error(reply, msg), 0;
}

/* Apply one already-validated CONFIG SET pair. Returns 0, or -1 on
   allocation failure (the old value stays). */
static int config_apply_set(const char *name, const char *value) {
    if (strcasecmp(name, "appendfsync") == 0) {
        char lower[16];
        size_t i = 0;
        for (; value[i] && i < sizeof(lower) - 1; i++)
            lower[i] = (char)tolower((unsigned char)value[i]);
        lower[i] = '\0';
        return aof_set_policy(lower);
    }
    if (strcasecmp(name, "requirepass") == 0 ||
        strcasecmp(name, "masterauth") == 0) {
        char **slot = strcasecmp(name, "requirepass") == 0
                          ? &g_requirepass : &g_masterauth;
        char *copy = NULL;
        if (value[0] != '\0') {
            copy = strdup(value);
            if (!copy) return -1;
        }
        free(*slot);
        *slot = copy;
        return 0;
    }
    if (strcasecmp(name, "max-entries") == 0) {
        long long n = 0;
        parse_ll(value, &n); /* validated already */
        g_max_entries = (size_t)n;
        return 0;
    }
    if (strcasecmp(name, "slowlog-log-slower-than") == 0) {
        parse_ll(value, &g_slowlog_threshold_us); /* validated */
        return 0;
    }
    if (strcasecmp(name, "slowlog-max-len") == 0) {
        parse_ll(value, &g_slowlog_max_len); /* validated already */
        slowlog_trim(); /* a lowered limit drops the oldest now */
        return 0;
    }
    if (strcasecmp(name, "latency-monitor-threshold") == 0) {
        parse_ll(value, &g_latency_threshold_ms); /* validated */
        return 0;
    }
    if (strcasecmp(name, "latency-tracking") == 0) {
        /* Turning tracking off stops recording; the histograms
           already gathered stay until the process ends. */
        g_latency_tracking = strcasecmp(value, "yes") == 0;
        return 0;
    }
    if (strcasecmp(name, "latency-tracking-info-percentiles") == 0) {
        long long parsed[LATENCY_INFO_PERCENTILES_MAX];
        size_t parsed_len = 0;
        if (!latency_info_percentiles_parse(value, parsed,
                                            &parsed_len))
            return -1; /* unreachable after validation */
        memcpy(g_latency_info_percentiles, parsed,
               parsed_len * sizeof(parsed[0]));
        g_latency_info_percentiles_len = parsed_len;
        return 0;
    }
    return -1; /* unreachable after validation */
}

static int dispatch_inner(char **argv, int argc, Dbuf *reply) {
    const char *cmd = argv[0];

    if (strcasecmp(cmd, "PING") == 0) {
        if (argc == 1) return dbuf_simple(reply, "PONG"), 0;
        if (argc == 2) return dbuf_bulk(reply, argv[1], strlen(argv[1])), 0;
        return dbuf_error(reply, "wrong number of arguments for 'ping' command"), 0;
    }
    if (strcasecmp(cmd, "ECHO") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'echo' command"), 0;
        return dbuf_bulk(reply, argv[1], strlen(argv[1])), 0;
    }
    if (strcasecmp(cmd, "QUIT") == 0) {
        dbuf_simple(reply, "OK");
        return 2;
    }
    if (strcasecmp(cmd, "SHUTDOWN") == 0) {
        dbuf_simple(reply, "OK");
        return 3;
    }
    if (strcasecmp(cmd, "SET") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'set' command"), 0;
        long long expire_at = -1;
        int nx = 0, xx = 0;
        for (int i = 3; i < argc; i++) {
            if (strcasecmp(argv[i], "EX") == 0 && i + 1 < argc) {
                long long s;
                if (!parse_ll(argv[++i], &s) || s <= 0)
                    return dbuf_error(reply, "invalid expire time in 'set' command"), 0;
                expire_at = now_ms() + s * 1000;
            } else if (strcasecmp(argv[i], "PX") == 0 && i + 1 < argc) {
                long long ms;
                if (!parse_ll(argv[++i], &ms) || ms <= 0)
                    return dbuf_error(reply, "invalid expire time in 'set' command"), 0;
                expire_at = now_ms() + ms;
            } else if (strcasecmp(argv[i], "NX") == 0) {
                nx = 1;
            } else if (strcasecmp(argv[i], "XX") == 0) {
                xx = 1;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        /* The existence check is a whole second hash lookup, and it
           is only needed for NX/XX: a plain SET overwrites whatever
           is there, so skip it. */
        if (nx || xx) {
            int exists = store_exists(g_store, argv[1]);
            if (nx && exists) return dbuf_null(reply), 0;
            if (xx && !exists) return dbuf_null(reply), 0;
        }
        if (!store_set(g_store, argv[1], argv[2], expire_at))
            return dbuf_error(reply, "out of memory"), 0;
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_simple(reply, "OK");
        return 1;
    }
    if (strcasecmp(cmd, "MSET") == 0) {
        if (argc < 3 || (argc % 2) == 0)
            return dbuf_error(reply, "wrong number of arguments for 'mset' command"), 0;
        /* store_set overwrites any type, as in Redis: an MSET over a
           list/set/hash key replaces it with the string. A duplicate
           key in one call takes the last value. Single-threaded, so
           the whole call is atomic with respect to other clients. */
        for (int i = 1; i < argc; i += 2) {
            if (!store_set(g_store, argv[i], argv[i + 1], -1))
                return dbuf_error(reply, "out of memory"), 0;
        }
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_simple(reply, "OK");
        return 1;
    }
    if (strcasecmp(cmd, "GET") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'get' command"), 0;
        if (store_type(g_store, argv[1]) > 1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        size_t vlen;
        char *v = store_get_len(g_store, argv[1], &vlen);
        if (!v) return dbuf_null(reply), 0;
        dbuf_bulk(reply, v, vlen);
        free(v);
        return 0;
    }
    if (strcasecmp(cmd, "MGET") == 0) {
        if (argc < 2) return dbuf_error(reply, "wrong number of arguments for 'mget' command"), 0;
        /* Unlike GET, a key holding a non-string is nil here, not a
           WRONGTYPE error — that is real Redis behaviour. */
        dbuf_array_header(reply, (long long)(argc - 1));
        for (int i = 1; i < argc; i++) {
            if (store_type(g_store, argv[i]) > 1) {
                dbuf_null(reply);
                continue;
            }
            size_t vlen;
            char *v = store_get_len(g_store, argv[i], &vlen);
            if (!v) {
                dbuf_null(reply);
                continue;
            }
            dbuf_bulk(reply, v, vlen);
            free(v);
        }
        return 0;
    }
    if (strcasecmp(cmd, "GETDEL") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'getdel' command"), 0;
        if (store_type(g_store, argv[1]) > 1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        size_t vlen;
        char *v = store_get_len(g_store, argv[1], &vlen);
        if (!v) return dbuf_null(reply), 0;
        dbuf_bulk(reply, v, vlen);
        free(v);
        /* The value is already copied into the reply, so deleting
           after answering cannot lose it. Only a real delete is a
           mutation: a missing key logs and replicates nothing. */
        int deleted = store_del(g_store, argv[1]);
        return deleted ? 1 : 0;
    }
    if (strcasecmp(cmd, "GETEX") == 0) {
        if (argc < 2 || argc > 4)
            return dbuf_error(reply, "wrong number of arguments for 'getex' command"), 0;
        if (store_type(g_store, argv[1]) > 1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        /* expire_at == -2 means "leave the TTL alone" (no option
           given, or PERSIST on a key that has none). */
        long long expire_at = -2;
        int persist = 0;
        if (argc == 3) {
            if (strcasecmp(argv[2], "PERSIST") == 0) {
                persist = 1;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        } else if (argc == 4) {
            long long t;
            if (!parse_ll(argv[3], &t) || t <= 0)
                return dbuf_error(reply, "invalid expire time in 'getex' command"), 0;
            if (strcasecmp(argv[2], "EX") == 0) {
                expire_at = now_ms() + t * 1000;
            } else if (strcasecmp(argv[2], "PX") == 0) {
                expire_at = now_ms() + t;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        char *v = NULL;
        size_t vlen = 0;
        v = store_get_len(g_store, argv[1], &vlen);
        if (!v) return dbuf_null(reply), 0;
        dbuf_bulk(reply, v, vlen);
        free(v);
        if (persist) {
            /* PERSIST is only a mutation when a TTL actually exists
               to remove; on a key with no expiry it changes nothing
               and must not be logged or replicated. */
            if (store_ttl_ms(g_store, argv[1]) == -1) return 0;
            store_expire(g_store, argv[1], -1);
            return 1;
        }
        if (expire_at != -2) {
            store_expire(g_store, argv[1], expire_at);
            return 1;
        }
        return 0;
    }
    if (strcasecmp(cmd, "SETNX") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'setnx' command"), 0;
        /* SETNX returns 0 when the key already exists, whatever it
           holds — that is real Redis behaviour, not a WRONGTYPE
           error — and only a real set is logged or replicated. */
        if (store_exists(g_store, argv[1])) return dbuf_int(reply, 0), 0;
        if (!store_set(g_store, argv[1], argv[2], -1))
            return dbuf_error(reply, "out of memory"), 0;
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_int(reply, 1);
        return 1;
    }
    if (strcasecmp(cmd, "SETEX") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'setex' command"), 0;
        long long s;
        if (!parse_ll(argv[2], &s) || s <= 0)
            return dbuf_error(reply, "invalid expire time in 'setex' command"), 0;
        /* SETEX overwrites any type, like SET. */
        if (!store_set(g_store, argv[1], argv[3], now_ms() + s * 1000))
            return dbuf_error(reply, "out of memory"), 0;
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_simple(reply, "OK");
        return 1;
    }
    if (strcasecmp(cmd, "GETSET") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'getset' command"), 0;
        if (store_type(g_store, argv[1]) > 1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        size_t oldlen;
        char *old = store_get_len(g_store, argv[1], &oldlen);
        /* GETSET clears the TTL, like a plain SET. */
        if (!store_set(g_store, argv[1], argv[2], -1)) {
            free(old);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        if (!old) return dbuf_null(reply), 1;
        dbuf_bulk(reply, old, oldlen);
        free(old);
        return 1;
    }
    if (strcasecmp(cmd, "APPEND") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'append' command"), 0;
        long long n = store_append(g_store, argv[1], argv[2]);
        if (n == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (n == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_int(reply, n);
        return 1;
    }
    if (strcasecmp(cmd, "STRLEN") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'strlen' command"), 0;
        if (store_type(g_store, argv[1]) > 1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        size_t vlen;
        char *v = store_get_len(g_store, argv[1], &vlen);
        if (!v) return dbuf_int(reply, 0), 0;
        dbuf_int(reply, (long long)vlen);
        free(v);
        return 0;
    }
    if (strcasecmp(cmd, "GETRANGE") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'getrange' command"), 0;
        long long start, stop;
        if (!parse_ll(argv[2], &start) || !parse_ll(argv[3], &stop))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        if (store_type(g_store, argv[1]) > 1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        char *out = NULL;
        size_t n = 0;
        int rc = store_getrange(g_store, argv[1], start, stop, &out, &n);
        if (rc == -2) return dbuf_error(reply, "out of memory"), 0;
        /* The slice is length-delimited, so zero bytes from a
           SETRANGE pad come back intact, as in Redis. */
        dbuf_bulk(reply, out ? out : "", n);
        free(out);
        return 0;
    }
    if (strcasecmp(cmd, "SETRANGE") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'setrange' command"), 0;
        long long offset;
        if (!parse_ll(argv[2], &offset))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        if (offset < 0)
            return dbuf_error(reply, "offset is out of range"), 0;
        size_t vlen = strlen(argv[3]);
        long long n = store_setrange(g_store, argv[1], offset, argv[3], vlen);
        if (n == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (n == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_int(reply, n);
        /* An empty value changes nothing and logs nothing, as in
           Redis; any real write is logged and replicated. */
        if (vlen == 0) return 0;
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        return 1;
    }
    if (strcasecmp(cmd, "SETBIT") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'setbit' command"), 0;
        long long offset;
        if (!parse_ll(argv[2], &offset) || offset < 0 || offset > 4294967295LL)
            return dbuf_error(reply, "bit offset is not an integer or out of range"), 0;
        long long bit;
        if (!parse_ll(argv[3], &bit) || (bit != 0 && bit != 1))
            return dbuf_error(reply, "bit is not an integer or out of range"), 0;
        int old = 0, changed = 0;
        int rc = store_setbit(g_store, argv[1], offset, (int)bit, &old, &changed);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_int(reply, old);
        /* Only a real change is logged and replicated: setting a bit
           that already holds the requested value changes nothing. */
        if (changed) {
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            return 1;
        }
        return 0;
    }
    if (strcasecmp(cmd, "GETBIT") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'getbit' command"), 0;
        long long offset;
        if (!parse_ll(argv[2], &offset) || offset < 0 || offset > 4294967295LL)
            return dbuf_error(reply, "bit offset is not an integer or out of range"), 0;
        int bit = 0;
        int rc = store_getbit(g_store, argv[1], offset, &bit);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, bit);
        return 0;
    }
    if (strcasecmp(cmd, "BITCOUNT") == 0) {
        if (argc != 2 && argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'bitcount' command"), 0;
        long long start = 0, end = 0;
        if (argc == 4) {
            if (!parse_ll(argv[2], &start) || !parse_ll(argv[3], &end))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
        }
        long long n = 0;
        int rc = store_bitcount(g_store, argv[1], start, end, argc == 4, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, n);
        return 0;
    }
    if (strcasecmp(cmd, "BITOP") == 0) {
        if (argc < 4) return dbuf_error(reply, "wrong number of arguments for 'bitop' command"), 0;
        int op;
        if (strcasecmp(argv[1], "AND") == 0) op = BITOP_AND;
        else if (strcasecmp(argv[1], "OR") == 0) op = BITOP_OR;
        else if (strcasecmp(argv[1], "XOR") == 0) op = BITOP_XOR;
        else if (strcasecmp(argv[1], "NOT") == 0) op = BITOP_NOT;
        else return dbuf_error(reply, "syntax error"), 0;
        if (op == BITOP_NOT) {
            if (argc != 4)
                return dbuf_error(reply, "BITOP NOT must be called with a single source key."), 0;
        } else if (argc < 5) {
            return dbuf_error(reply, "wrong number of arguments for 'bitop' command"), 0;
        }
        long long n = 0;
        int changed = 0;
        int rc = store_bitop(g_store, op, argv[2], (const char **)(argv + 3),
                             argc - 3, &n, &changed);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_int(reply, n);
        /* Only a real change is logged and replicated: a BITOP
           whose result matches the destination, or one over
           missing keys with no destination to delete, changes
           nothing and does not invalidate a WATCH. */
        if (changed) {
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            return 1;
        }
        return 0;
    }
    if (strcasecmp(cmd, "BITFIELD") == 0) {
        if (argc < 2) return dbuf_error(reply, "wrong number of arguments for 'bitfield' command"), 0;
        /* Parse every subcommand first: a syntax error anywhere means
           nothing executes, as in Redis. OVERFLOW sets the policy for
           the SET / INCRBY operations that follow it in this call. */
        BitfieldOp *ops = calloc((size_t)(argc > 2 ? argc - 2 : 1), sizeof(BitfieldOp));
        BitfieldResult *results = calloc((size_t)(argc > 2 ? argc - 2 : 1), sizeof(BitfieldResult));
        if (!ops || !results) {
            free(ops);
            free(results);
            return dbuf_error(reply, "out of memory"), 0;
        }
        int nops = 0;
        int overflow = BITFIELD_OVERFLOW_WRAP;
        int bad = 0;
        const char *err = NULL;
        for (int i = 2; i < argc && !bad;) {
            if (strcasecmp(argv[i], "GET") == 0) {
                if (i + 2 >= argc) { err = "syntax error"; bad = 1; break; }
                int is_signed, bits;
                unsigned long long off;
                if (!parse_bitfield_type(argv[i + 1], &is_signed, &bits)) {
                    err = "Invalid bitfield type. Use something like i16 u8. Note that u64 is the only unsigned 64 bit type.";
                    bad = 1; break;
                }
                if (!parse_bitfield_offset(argv[i + 2], bits, &off)) {
                    err = "bit offset is not an integer or out of range";
                    bad = 1; break;
                }
                ops[nops].kind = BITFIELD_GET;
                ops[nops].is_signed = is_signed;
                ops[nops].bits = bits;
                ops[nops].offset = off;
                nops++;
                i += 3;
            } else if (strcasecmp(argv[i], "SET") == 0 ||
                       strcasecmp(argv[i], "INCRBY") == 0) {
                int is_set = strcasecmp(argv[i], "SET") == 0;
                if (i + 3 >= argc) { err = "syntax error"; bad = 1; break; }
                int is_signed, bits;
                unsigned long long off;
                long long v;
                if (!parse_bitfield_type(argv[i + 1], &is_signed, &bits)) {
                    err = "Invalid bitfield type. Use something like i16 u8. Note that u64 is the only unsigned 64 bit type.";
                    bad = 1; break;
                }
                if (!parse_bitfield_offset(argv[i + 2], bits, &off)) {
                    err = "bit offset is not an integer or out of range";
                    bad = 1; break;
                }
                if (!parse_ll(argv[i + 3], &v)) {
                    err = "value is not an integer or out of range";
                    bad = 1; break;
                }
                ops[nops].kind = is_set ? BITFIELD_SET : BITFIELD_INCRBY;
                ops[nops].is_signed = is_signed;
                ops[nops].bits = bits;
                ops[nops].offset = off;
                ops[nops].value = v;
                ops[nops].overflow = overflow;
                nops++;
                i += 4;
            } else if (strcasecmp(argv[i], "OVERFLOW") == 0) {
                if (i + 1 >= argc) { err = "syntax error"; bad = 1; break; }
                if (strcasecmp(argv[i + 1], "WRAP") == 0) overflow = BITFIELD_OVERFLOW_WRAP;
                else if (strcasecmp(argv[i + 1], "SAT") == 0) overflow = BITFIELD_OVERFLOW_SAT;
                else if (strcasecmp(argv[i + 1], "FAIL") == 0) overflow = BITFIELD_OVERFLOW_FAIL;
                else { err = "Invalid OVERFLOW type"; bad = 1; break; }
                i += 2;
            } else {
                err = "syntax error";
                bad = 1;
                break;
            }
        }
        if (bad) {
            free(ops);
            free(results);
            return dbuf_error(reply, err), 0;
        }
        int changed = 0;
        int rc = store_bitfield(g_store, argv[1], ops, nops, results, &changed);
        if (rc == -1) {
            free(ops);
            free(results);
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        if (rc == -2) {
            free(ops);
            free(results);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (rc == -3) {
            free(ops);
            free(results);
            return dbuf_error(reply, "bit offset is not an integer or out of range"), 0;
        }
        /* One reply element per GET / SET / INCRBY, in order; an
           INCRBY or SET that overflowed under OVERFLOW FAIL answers
           nil. Unsigned fields are at most 63 bits, so every value
           fits a signed 64-bit reply, as in Redis. */
        dbuf_array_header(reply, (long long)nops);
        for (int i = 0; i < nops; i++) {
            if (results[i].is_nil) {
                dbuf_null(reply);
                continue;
            }
            long long v = ops[i].is_signed
                ? store_bitfield_to_signed(results[i].raw, ops[i].bits)
                : (long long)results[i].raw;
            dbuf_int(reply, v);
        }
        free(ops);
        free(results);
        /* Only a real change is logged and replicated: a GET-only
           call, or writes that leave every byte identical, change
           nothing and do not invalidate a WATCH. */
        if (changed) {
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            return 1;
        }
        return 0;
    }
    if (strcasecmp(cmd, "DEL") == 0) {
        if (argc < 2) return dbuf_error(reply, "wrong number of arguments for 'del' command"), 0;
        long long n = 0;
        for (int i = 1; i < argc; i++) n += store_del(g_store, argv[i]);
        dbuf_int(reply, n);
        return n > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "EXISTS") == 0) {
        if (argc < 2) return dbuf_error(reply, "wrong number of arguments for 'exists' command"), 0;
        long long n = 0;
        for (int i = 1; i < argc; i++) n += store_exists(g_store, argv[i]);
        dbuf_int(reply, n);
        return 0;
    }
    if (strcasecmp(cmd, "TYPE") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'type' command"), 0;
        static const char *names[] = {"none", "string", "list", "set",
                                      "hash", "zset", "stream"};
        dbuf_simple(reply, names[store_type(g_store, argv[1])]);
        return 0;
    }
    if (strcasecmp(cmd, "RENAME") == 0 || strcasecmp(cmd, "RENAMENX") == 0) {
        /* RENAME source dest: move the key, whatever type it holds,
           overwriting the destination and keeping the TTL, as in
           Redis; RENAMENX does the same only when the destination
           does not exist, answering 1 when it renamed and 0 when it
           did not. A real rename is a mutation, so it is AOF-logged
           and replicated as the raw command (replaying it renames
           the same key, so the replica matches exactly); a
           RENAMENX that did nothing logs nothing. */
        int nx = strcasecmp(cmd, "RENAMENX") == 0;
        if (argc != 3)
            return dbuf_error(reply, "wrong number of arguments for 'rename' command"), 0;
        if (strcmp(argv[1], argv[2]) == 0)
            return dbuf_error(reply, "source and destination objects are the same"), 0;
        if (store_type(g_store, argv[1]) == 0)
            return dbuf_error(reply, "no such key"), 0;
        int rc = store_rename(g_store, argv[1], argv[2], nx);
        if (rc < 0) return dbuf_error(reply, "out of memory"), 0;
        if (rc == 0) return dbuf_int(reply, 0), 0;
        if (nx) dbuf_int(reply, 1);
        else dbuf_simple(reply, "OK");
        return 1;
    }
    if (strcasecmp(cmd, "COPY") == 0) {
        /* COPY source dest [REPLACE]: deep-copy the value at source
           to dest, whatever type it holds, keeping the source's TTL,
           as in Redis. Answers 1 when it copied, 0 when the source
           is missing or the destination already exists and REPLACE
           was not given. Copying a key to itself is an error, as is
           any option other than REPLACE (there is only one database
           here, so the Redis DB option does not apply). A real copy
           is a mutation, so it is AOF-logged and replicated as the
           raw command — replaying it copies the same key, so the
           replica matches exactly — and it invalidates a WATCH on
           the destination, but not on the source, which it leaves
           untouched; a copy that did nothing logs nothing. */
        int replace = 0;
        if (argc != 3 && argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'copy' command"), 0;
        if (argc == 4) {
            if (strcasecmp(argv[3], "REPLACE") == 0) replace = 1;
            else return dbuf_error(reply, "syntax error"), 0;
        }
        if (strcmp(argv[1], argv[2]) == 0)
            return dbuf_error(reply, "source and destination objects are the same"), 0;
        int rc = store_copy(g_store, argv[1], argv[2], replace);
        if (rc < 0) return dbuf_error(reply, "out of memory"), 0;
        dbuf_int(reply, rc);
        if (rc == 1) {
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            return 1;
        }
        return 0;
    }
    if (strcasecmp(cmd, "DUMP") == 0) {
        /* DUMP key: serialize the value at key, whatever type it
           holds, into a payload RESTORE can recreate it from, as
           in Redis; nil when the key is missing. The payload is
           the snapshot value encoding with a version and CRC64
           trailer, hex-encoded — cinder's argv are C strings with
           no lengths, so a raw binary payload would truncate at
           its first NUL byte in the AOF and on the replication
           stream, and hex keeps RESTORE an ordinary command that
           logs and replays exactly (see rdb.h). The key's TTL is
           not in the payload, as in Redis: RESTORE takes its own.
           A hash field's expiry is part of the value and rides
           along. A read, so nothing is logged or replicated and
           no WATCH is invalidated. */
        if (argc != 2)
            return dbuf_error(reply, "wrong number of arguments for 'dump' command"), 0;
        char *payload = NULL;
        size_t plen = 0;
        int rc = rdb_dump(g_store, argv[1], &payload, &plen);
        if (rc == 1) return dbuf_null(reply), 0;
        if (rc != 0) return dbuf_error(reply, "out of memory"), 0;
        dbuf_bulk(reply, payload, plen);
        free(payload);
        return 0;
    }
    if (strcasecmp(cmd, "RESTORE") == 0) {
        /* RESTORE key ttl payload [REPLACE] [ABSTTL]
           [IDLETIME seconds] [FREQ frequency]: recreate the value
           a DUMP payload carries at key, as in Redis. ttl is in
           milliseconds, 0 for no expiry, or an absolute Unix
           time in milliseconds under ABSTTL (0 still means no
           expiry). An existing key without REPLACE is BUSYKEY,
           checked before the payload is looked at; with REPLACE
           it is overwritten whatever it held. The payload is
           parsed into a scratch store and adopted whole only
           when it parses exactly, so a bad payload — wrong
           version or checksum, or a value that does not parse —
           changes nothing, destination included. IDLETIME
           backdates the idle stamp OBJECT IDLETIME reports (the
           logical LRU clock still stamps the key as just
           accessed); FREQ is refused, as OBJECT FREQ is: cinder
           evicts by LRU, not LFU, so there is no frequency to
           set. A real restore is a mutation: it invalidates a
           WATCH on the key and is AOF-logged and replicated
           rewritten in canonical form — absolute expiry,
           REPLACE, the payload as given — so a replay or a
           replica lands on the same expiry instant instead of
           re-arming a relative TTL from whenever it runs. A
           client payload that reaches the whole-payload parse
           counts in INFO stats' dump_payload_sanitizations,
           adopted or not (see the counter at the top of the
           file). */
        if (argc < 4)
            return dbuf_error(reply, "wrong number of arguments for 'restore' command"), 0;
        long long ttl;
        if (!parse_ll(argv[2], &ttl))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        if (ttl < 0)
            return dbuf_error(reply, "Invalid TTL value, must be >= 0"), 0;
        int replace = 0, absttl = 0;
        long long idle_sec = -1;
        for (int i = 4; i < argc; i++) {
            if (strcasecmp(argv[i], "REPLACE") == 0) {
                replace = 1;
            } else if (strcasecmp(argv[i], "ABSTTL") == 0) {
                absttl = 1;
            } else if (strcasecmp(argv[i], "IDLETIME") == 0) {
                if (i + 1 >= argc ||
                    !parse_ll(argv[i + 1], &idle_sec) ||
                    idle_sec < 0 || idle_sec > LLONG_MAX / 1000)
                    return dbuf_error(reply, "Invalid IDLETIME value, must be >= 0"), 0;
                i++;
            } else if (strcasecmp(argv[i], "FREQ") == 0) {
                return dbuf_error(reply, "RESTORE FREQ is not supported: cinder evicts by LRU, not LFU, so it tracks no access frequency"), 0;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        long long expire_at = -1;
        if (ttl > 0) {
            if (absttl) {
                expire_at = ttl;
            } else {
                long long now = now_ms();
                if (ttl > LLONG_MAX - now)
                    return dbuf_error(reply, "Invalid TTL value, must be >= 0"), 0;
                expire_at = now + ttl;
            }
        }
        /* Build the canonical propagation form before touching
           the dataset, so an out-of-memory failure here leaves
           nothing half-applied. */
        char ttlbuf[32], idlebuf[32];
        snprintf(ttlbuf, sizeof(ttlbuf), "%lld",
                 expire_at == -1 ? 0 : expire_at);
        snprintf(idlebuf, sizeof(idlebuf), "%lld", idle_sec);
        const char *parts[] = {"RESTORE", argv[1], ttlbuf, argv[3],
                               "REPLACE", "ABSTTL",
                               "IDLETIME", idlebuf};
        int nparts = idle_sec >= 0 ? 8 : 6;
        char **rargv = calloc((size_t)nparts, sizeof(char *));
        if (!rargv) return dbuf_error(reply, "out of memory"), 0;
        for (int i = 0; i < nparts; i++) {
            rargv[i] = strdup(parts[i]);
            if (!rargv[i]) {
                for (int j = 0; j < i; j++) free(rargv[j]);
                free(rargv);
                return dbuf_error(reply, "out of memory"), 0;
            }
        }
        int sanitized = 0;
        int rc = rdb_restore(g_store, argv[1], argv[3], expire_at,
                             replace,
                             idle_sec >= 0 ? idle_sec * 1000 : -1,
                             &sanitized);
        if (sanitized && !g_replaying && !g_applying_replication)
            g_dump_payload_sanitizations++;
        if (rc != 0) {
            for (int i = 0; i < nparts; i++) free(rargv[i]);
            free(rargv);
            if (rc == 1)
                return dbuf_putf(reply, "-BUSYKEY Target key name already exists.\r\n"), 0;
            if (rc == -3)
                return dbuf_error(reply, "DUMP payload version or checksum are wrong"), 0;
            if (rc == -2) return dbuf_error(reply, "out of memory"), 0;
            return dbuf_error(reply, "Bad data format"), 0;
        }
        rewrite_set(rargv, nparts);
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_simple(reply, "OK");
        return 1;
    }
    if (strcasecmp(cmd, "MIGRATE") == 0) {
        /* MIGRATE host port key destination-db timeout [COPY]
           [REPLACE] [AUTH password] [AUTH2 user password]
           [KEYS key [key ...]]: move keys to another instance,
           as in Redis, building on DUMP/RESTORE. The key is a
           single key, or "" with KEYS naming the keys. Each
           existing key's DUMP payload is RESTOREd on the
           destination with its absolute expiry (ABSTTL, so the
           expiry instant survives the move; 0 for no expiry),
           REPLACE only when asked, and the source key is
           deleted only after the destination answers +OK for
           it, unless COPY keeps it. Keys are sent one at a
           time, in order, and duplicates in KEYS migrate once;
           missing keys are skipped, and when none of the named
           keys exists the answer is +NOKEY and no connection
           is made at all. AUTH/AUTH2 and SELECT destination-db
           are sent to the destination first, in that order, so
           a destination started with --requirepass accepts the
           migration when the password matches; a destination
           without one refuses the AUTH, and any db but 0 is
           refused either way (one database). The payload is
           cinder's own (see DUMP), so the destination has to
           be a cinder either way. A
           destination error (BUSYKEY without REPLACE, say)
           stops the migration at that key and is reported as
           "Target instance replied with error: ..."; keys
           already migrated stay migrated and deleted, the
           failed key and the ones after it stay here. A
           connect/read/write failure or an idle timeout is
           IOERR, with the same partial-progress rule. The
           local mutation is exactly the deletions, so
           propagation rewrites the command as DEL of the keys
           actually deleted (built before connecting, trimmed
           to the keys that landed): the AOF and replicas
           never re-run a MIGRATE, and a COPY migration, a
           NOKEY, and a failure before any key landed mutate
           nothing and log nothing. Synchronous on the event
           loop, as in Redis, so the loop stalls up to the
           timeout per idle wait; migrating to this same
           server times out, since the loop cannot answer
           itself. Inside MULTI it queues and runs at EXEC.
           Refused during AOF replay and replication apply,
           which a rewritten DEL never triggers. */
        if (g_replaying || g_applying_replication)
            return dbuf_error(reply, "MIGRATE cannot run from the AOF or the replication stream"), 0;
        if (argc < 6)
            return dbuf_error(reply, "wrong number of arguments for 'migrate' command"), 0;
        long long port, dest_db, timeout_ms;
        if (!parse_ll(argv[2], &port) || port <= 0 || port > 65535)
            return dbuf_error(reply, "invalid port"), 0;
        if (!parse_ll(argv[4], &dest_db))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        if (dest_db < 0)
            return dbuf_error(reply, "DB index is out of range"), 0;
        if (!parse_ll(argv[5], &timeout_ms))
            return dbuf_error(reply, "timeout is not an integer or out of range"), 0;
        if (timeout_ms < 0)
            return dbuf_error(reply, "timeout is negative"), 0;
        int copy = 0, replace = 0;
        const char *auth_user = NULL, *auth_pass = NULL;
        int keys_at = -1;
        for (int i = 6; i < argc; i++) {
            if (strcasecmp(argv[i], "COPY") == 0) {
                copy = 1;
            } else if (strcasecmp(argv[i], "REPLACE") == 0) {
                replace = 1;
            } else if (strcasecmp(argv[i], "AUTH") == 0) {
                if (auth_pass || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                auth_pass = argv[++i];
            } else if (strcasecmp(argv[i], "AUTH2") == 0) {
                if (auth_pass || i + 2 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                auth_user = argv[i + 1];
                auth_pass = argv[i + 2];
                i += 2;
            } else if (strcasecmp(argv[i], "KEYS") == 0) {
                if (i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                keys_at = i + 1;
                break;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        /* The key argument is either the one key, or "" with
           KEYS naming them, as in Redis. */
        if ((argv[3][0] == '\0') != (keys_at >= 0))
            return dbuf_error(reply, "syntax error"), 0;
        int nkeys = keys_at >= 0 ? argc - keys_at : 1;
        char **keys = keys_at >= 0 ? argv + keys_at : argv + 3;

        /* Dump every existing key first, deduplicated, so a
           NOKEY answer needs no connection and a payload is
           never taken from a key the destination then refuses
           halfway through collecting. */
        typedef struct { const char *key; char *payload;
                         long long expire_at; } MigKey;
        MigKey *items = calloc((size_t)nkeys, sizeof(MigKey));
        if (!items) return dbuf_error(reply, "out of memory"), 0;
        int nitems = 0;
        for (int i = 0; i < nkeys; i++) {
            int dup = 0;
            for (int j = 0; j < nitems; j++)
                if (strcmp(items[j].key, keys[i]) == 0) dup = 1;
            if (dup) continue;
            const Entry *e = store_entry(g_store, keys[i]);
            if (!e) continue;
            long long expire_at = e->expire_at;
            char *payload = NULL;
            size_t plen = 0;
            int rc = rdb_dump(g_store, keys[i], &payload, &plen);
            if (rc == 1) continue; /* expired hash fields only */
            if (rc != 0) {
                for (int j = 0; j < nitems; j++) free(items[j].payload);
                free(items);
                return dbuf_error(reply, "out of memory"), 0;
            }
            items[nitems].key = keys[i];
            items[nitems].payload = payload;
            items[nitems].expire_at = expire_at;
            nitems++;
        }
        if (nitems == 0) {
            free(items);
            return dbuf_simple(reply, "NOKEY"), 0;
        }
        /* The DEL rewrite, built before connecting so an
           out-of-memory failure sends nothing; trimmed below
           to the keys actually deleted, in order. */
        char **rargv = NULL;
        if (!copy) {
            rargv = calloc((size_t)nitems + 1, sizeof(char *));
            if (rargv) {
                rargv[0] = strdup("DEL");
                if (!rargv[0]) { free(rargv); rargv = NULL; }
            }
            for (int i = 0; rargv && i < nitems; i++) {
                rargv[i + 1] = strdup(items[i].key);
                if (!rargv[i + 1]) {
                    for (int j = 0; j <= i; j++) free(rargv[j]);
                    free(rargv);
                    rargv = NULL;
                }
            }
            if (!rargv) {
                for (int j = 0; j < nitems; j++) free(items[j].payload);
                free(items);
                return dbuf_error(reply, "out of memory"), 0;
            }
        }

        int deleted = 0;
        char *fail = NULL; /* malloc'd error reply line, no CRLF */
        int fail_io = 0, fail_writing = 0;
        char *conn_err = NULL;
        int fd = mig_connect(argv[1], (int)port, timeout_ms, &conn_err);
        if (fd < 0) {
            Dbuf msg = {0};
            dbuf_putf(&msg, "IOERR error connecting to the destination instance: %s",
                      conn_err ? conn_err : "unknown error");
            dbuf_put(&msg, "\0", 1); /* Dbuf is not terminated */
            free(conn_err);
            fail = msg.data;
            fail_io = 1;
        } else {
            MigConn m = {.fd = fd, .timeout_ms = timeout_ms};
            char dbbuf[32];
            snprintf(dbbuf, sizeof(dbbuf), "%lld", dest_db);
            /* AUTH (when asked), then SELECT, then one RESTORE
               per key; stop at the first failure. */
            for (int step = -2; step < nitems && !fail && !fail_io; step++) {
                char ttlbuf[32];
                char *av[7];
                int ac;
                if (step == -2) {
                    if (!auth_pass) continue;
                    av[0] = "AUTH";
                    if (auth_user) {
                        av[1] = (char *)auth_user;
                        av[2] = (char *)auth_pass;
                        ac = 3;
                    } else {
                        av[1] = (char *)auth_pass;
                        ac = 2;
                    }
                } else if (step == -1) {
                    av[0] = "SELECT";
                    av[1] = dbbuf;
                    ac = 2;
                } else {
                    snprintf(ttlbuf, sizeof(ttlbuf), "%lld",
                             items[step].expire_at == -1
                                 ? 0 : items[step].expire_at);
                    av[0] = "RESTORE";
                    av[1] = (char *)items[step].key;
                    av[2] = ttlbuf;
                    av[3] = items[step].payload;
                    av[4] = "ABSTTL";
                    av[5] = "REPLACE";
                    ac = replace ? 6 : 5;
                }
                char *err = NULL;
                int writing = 0;
                int rc = mig_cmd(&m, av, ac, &err, &writing);
                if (rc == 0) {
                    if (step >= 0 && !copy) {
                        store_del(g_store, items[step].key);
                        deleted++;
                    }
                    continue;
                }
                if (rc == 1) {
                    Dbuf msg = {0};
                    dbuf_putf(&msg, "ERR Target instance replied with error: %s",
                              err ? err : "");
                    dbuf_put(&msg, "\0", 1);
                    fail = msg.data;
                } else {
                    fail_io = 1;
                    fail_writing = writing;
                }
                free(err);
            }
            free(m.buf);
            close(fd);
        }
        for (int j = 0; j < nitems; j++) free(items[j].payload);
        free(items);
        if (rargv) {
            if (deleted > 0) {
                for (int i = deleted + 1; i <= nitems; i++) free(rargv[i]);
                rewrite_set(rargv, deleted + 1);
            } else {
                for (int i = 0; i <= nitems; i++) free(rargv[i]);
                free(rargv);
            }
        }
        if (fail || fail_io) {
            if (fail_io && !fail)
                dbuf_putf(reply, "-IOERR error or timeout %s the destination instance\r\n",
                          fail_writing ? "writing to" : "reading from");
            else
                dbuf_putf(reply, "-%s\r\n",
                          fail ? fail : "ERR out of memory");
            free(fail);
            return deleted > 0 ? 1 : 0;
        }
        dbuf_simple(reply, "OK");
        return deleted > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "UNLINK") == 0) {
        /* UNLINK key [key ...]: delete keys, answering how many were
           deleted, as in Redis. Redis deletes asynchronously, on a
           background thread, so a client never pays the cost of
           freeing a large value; cinder is single-threaded with no
           reclamation thread, so UNLINK deletes synchronously here,
           exactly like DEL — same replies, same AOF logging and
           replication, same WATCH invalidation. The command exists
           so clients that unlink (rather than delete) work
           unchanged; the only difference from DEL is the name. */
        if (argc < 2) return dbuf_error(reply, "wrong number of arguments for 'unlink' command"), 0;
        long long n = 0;
        for (int i = 1; i < argc; i++) n += store_del(g_store, argv[i]);
        dbuf_int(reply, n);
        return n > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "OBJECT") == 0) {
        /* OBJECT ENCODING|IDLETIME|REFCOUNT|FREQ key, or OBJECT HELP:
           introspection on a key, as in Redis. ENCODING answers the
           value's real internal representation: every string is a
           separately allocated buffer, so there is no int/embstr
           distinction and strings always answer "raw"; a list is a
           single circular buffer, reported as "quicklist", the Redis
           list encoding, since no closer Redis name exists; a set or
           hash is an array plus a hash-table dict, so "hashtable";
           a sorted set is a skip list plus a dict, so "skiplist";
           a stream answers "stream". IDLETIME answers whole seconds
           since the key was last read or written, from the
           wall-clock stamp entry_access keeps next to the logical
           LRU clock (the logical clock counts accesses, not
           seconds, so it cannot answer this). REFCOUNT and FREQ are
           honest errors, not invented numbers: cinder does not
           track reference counts, and it evicts by LRU, not LFU, so
           there is no frequency to report. A missing key answers
           nil for ENCODING, IDLETIME, REFCOUNT and FREQ, as in
           Redis. OBJECT is a read: it is not AOF-logged or
           replicated, it touches neither the key's version (so a
           WATCH survives it) nor its last-access stamp — stamping
           it here would make IDLETIME always answer 0, since the
           lookup would be the last access. */
        if (argc == 2 && strcasecmp(argv[1], "HELP") == 0) {
            static const char *help[] = {
                "OBJECT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "ENCODING <key>",
                "    Return the encoding of the object stored at <key>.",
                "IDLETIME <key>",
                "    Return the idle time of the object stored at <key>, in seconds.",
                "REFCOUNT <key>",
                "    Not supported: cinder does not track reference counts.",
                "FREQ <key>",
                "    Not supported: cinder evicts by LRU, not LFU.",
                "HELP",
                "    Return this help.",
            };
            dbuf_array_header(reply, (long long)(sizeof(help) / sizeof(help[0])));
            for (size_t i = 0; i < sizeof(help) / sizeof(help[0]); i++)
                dbuf_bulk(reply, help[i], strlen(help[i]));
            return 0;
        }
        if (argc != 3)
            return dbuf_error(reply, "wrong number of arguments for 'object' command"), 0;
        if (strcasecmp(argv[1], "ENCODING") == 0) {
            const Entry *e = store_entry(g_store, argv[2]);
            if (!e) return dbuf_null(reply), 0;
            static const char *enc[] = {"raw", "quicklist", "hashtable",
                                        "hashtable", "skiplist", "stream"};
            const char *s = enc[e->type];
            dbuf_bulk(reply, s, strlen(s));
            return 0;
        }
        if (strcasecmp(argv[1], "IDLETIME") == 0) {
            const Entry *e = store_entry(g_store, argv[2]);
            if (!e) return dbuf_null(reply), 0;
            long long idle = e->last_access_ms
                ? (now_ms() - e->last_access_ms) / 1000 : 0;
            if (idle < 0) idle = 0;
            dbuf_int(reply, idle);
            return 0;
        }
        if (strcasecmp(argv[1], "REFCOUNT") == 0) {
            if (!store_entry(g_store, argv[2])) return dbuf_null(reply), 0;
            return dbuf_error(reply, "OBJECT REFCOUNT is not supported: cinder does not track reference counts"), 0;
        }
        if (strcasecmp(argv[1], "FREQ") == 0) {
            if (!store_entry(g_store, argv[2])) return dbuf_null(reply), 0;
            return dbuf_error(reply, "OBJECT FREQ is not supported: cinder evicts by LRU, not LFU, so it tracks no access frequency"), 0;
        }
        return dbuf_error(reply, "Unknown subcommand or wrong number of arguments for 'object'. Try OBJECT HELP."), 0;
    }
    if (strcasecmp(cmd, "MEMORY") == 0) {
        /* MEMORY USAGE key [SAMPLES count], or MEMORY HELP: how
           many bytes a key owns, as in Redis. The count is the
           requested size of every allocation belonging to the key
           (store_memory_usage walks the real structures: entry,
           key, container and capacity arrays, the set/hash/zset
           index dicts, skip-list nodes at their allocated height,
           stream entries, groups, consumers and pending entries),
           not a sampled guess. SAMPLES is accepted and validated
           for client compatibility but changes nothing: Redis
           samples nested elements to estimate large aggregates,
           cinder's values are flat and the walk is exact, so every
           count (0 = all, as in Redis) answers the same number.
           Allocator rounding/fragmentation, the shared keyspace
           bucket array and tombstones are not counted — libc
           malloc tracks no per-allocation overhead to report, and
           the shared structures belong to no one key. STATS,
           DOCTOR, MALLOC-STATS and PURGE are honest errors, not
           invented reports: cinder keeps no allocator statistics
           and has no allocator to purge. A missing key answers
           nil, as in Redis. A read like OBJECT: never AOF-logged
           or replicated, stamps no access (asking must not reset
           OBJECT IDLETIME or make a cold key look hot to the LRU),
           and invalidates no WATCH. */
        if (argc == 2 && strcasecmp(argv[1], "HELP") == 0) {
            static const char *help[] = {
                "MEMORY <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "USAGE <key> [SAMPLES <count>]",
                "    Return the number of bytes the key's allocations own.",
                "    SAMPLES is accepted for compatibility; the walk is exact,",
                "    so every count answers the same number.",
                "STATS",
                "    Not supported: cinder keeps no allocator statistics.",
                "DOCTOR",
                "    Not supported: cinder keeps no allocator statistics.",
                "MALLOC-STATS",
                "    Not supported: cinder keeps no allocator statistics.",
                "PURGE",
                "    Not supported: cinder has no allocator to purge.",
                "HELP",
                "    Return this help.",
            };
            dbuf_array_header(reply, (long long)(sizeof(help) / sizeof(help[0])));
            for (size_t i = 0; i < sizeof(help) / sizeof(help[0]); i++)
                dbuf_bulk(reply, help[i], strlen(help[i]));
            return 0;
        }
        if (argc >= 2 && strcasecmp(argv[1], "USAGE") == 0) {
            if (argc != 3 && argc != 5)
                return dbuf_error(reply, "wrong number of arguments for 'memory|usage' command"), 0;
            if (argc == 5) {
                if (strcasecmp(argv[3], "SAMPLES") != 0)
                    return dbuf_error(reply, "syntax error"), 0;
                long long samples;
                if (!parse_ll(argv[4], &samples))
                    return dbuf_error(reply, "value is not an integer or out of range"), 0;
                if (samples < 0)
                    return dbuf_error(reply, "syntax error"), 0;
            }
            long long usage = store_memory_usage(g_store, argv[2]);
            if (usage < 0) return dbuf_null(reply), 0;
            dbuf_int(reply, usage);
            return 0;
        }
        if (argc == 2 &&
            (strcasecmp(argv[1], "STATS") == 0 ||
             strcasecmp(argv[1], "DOCTOR") == 0 ||
             strcasecmp(argv[1], "MALLOC-STATS") == 0 ||
             strcasecmp(argv[1], "PURGE") == 0)) {
            char msg[128];
            char sub[32];
            size_t li = 0;
            for (const char *p = argv[1]; *p && li < sizeof(sub) - 1; p++)
                sub[li++] = (char)toupper((unsigned char)*p);
            sub[li] = '\0';
            snprintf(msg, sizeof(msg),
                     "MEMORY %s is not supported: cinder keeps no "
                     "allocator statistics and has no allocator to purge",
                     sub);
            return dbuf_error(reply, msg), 0;
        }
        if (argc < 2)
            return dbuf_error(reply, "wrong number of arguments for 'memory' command"), 0;
        return dbuf_error(reply, "Unknown subcommand or wrong number of arguments for 'memory'. Try MEMORY HELP."), 0;
    }
    if (strcasecmp(cmd, "CONFIG") == 0) {
        /* CONFIG GET pattern [pattern ...] / SET param value
           [param value ...] / HELP, over the parameters in
           g_config_params (see the table above dispatch). GET
           answers a flat name/value array, each matching parameter
           once, in table order however the patterns overlap; an
           unmatched pattern contributes nothing, as in Redis. SET
           validates every pair before applying any, so one bad
           pair changes nothing. A new requirepass gates new
           connections (and RESET) at once; connections already
           authenticated stay authenticated, as in Redis. A lowered
           max-entries evicts from the next write on, the same point
           the startup limit is enforced. RESETSTAT zeroes the
           cumulative counters cinder actually keeps -- commands
           processed, the per-command latency histograms and
           INFO commandstats, latencystats and errorstats, finished
           thread-pool jobs, completed AOF syncs, INFO's
           keyspace hits/misses and expired/evicted keys, and
           the connection/network and read/write-event counters,
           total_net_repl_input_bytes /
           total_net_repl_output_bytes,
           the replication-sync counters,
           total_error_replies /
           unexpected_error_replies /
           dump_payload_sanitizations, and the
           instantaneous-rate sample window, and rdb_saves,
           and resets concurrent_connections_peak to the
           current connected-client count
           -- and nothing
           else: the slow log and the latency monitor have their
           own RESETs, and uptime, key count, replication offsets,
           last-save state, rdb_changes_since_last_save,
           rdb_last_bgsave_time_sec,
           rdb_current_bgsave_time_sec,
           rdb_last_cow_size,
           rdb_last_load_keys_expired,
           rdb_last_load_keys_loaded, aof_enabled,
           aof_rewrite_in_progress,
           aof_rewrite_scheduled,
           aof_last_rewrite_time_sec,
           aof_current_rewrite_time_sec,
           aof_last_bgrewrite_status,
           aof_last_write_status,
           aof_last_cow_size and
           aof_current_cow_size are state, not
           statistics. REWRITE
           stays an honest error: there is no config file to
           rewrite (settings come from the command line and do not
           persist across a restart). */
        if (argc == 2 && strcasecmp(argv[1], "HELP") == 0) {
            static const char *help[] = {
                "CONFIG <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "GET <pattern> [<pattern> ...]",
                "    Return the parameters matching the glob pattern(s), as",
                "    name/value pairs. Only parameters cinder has are listed.",
                "SET <parameter> <value> [<parameter> <value> ...]",
                "    Set parameters at runtime: appendfsync, requirepass,",
                "    masterauth, max-entries, slowlog-log-slower-than,",
                "    slowlog-max-len, latency-monitor-threshold,",
                "    latency-tracking and",
                "    latency-tracking-info-percentiles. port, dir,",
                "    databases,",
                "    appendonly, repl-backlog-size and threads are",
                "    fixed at",
                "    startup and answer an error naming the startup flag.",
                "    Every pair is validated before any is applied.",
                "RESETSTAT",
                "    Zero the statistics: commands processed, the",
                "    per-command latency histograms and INFO",
                "    commandstats, latencystats and errorstats,",
                "    thread-pool jobs, completed AOF syncs,",
                "    INFO's keyspace hits/misses and",
                "    expired/evicted keys, and the",
                "    connection/network and read/write-event",
                "    counters, total_net_repl_input_bytes /",
                "    total_net_repl_output_bytes, the",
                "    replication-sync counters,",
                "    total_error_replies /",
                "    unexpected_error_replies /",
                "    dump_payload_sanitizations, and the",
                "    instantaneous-rate sample window, and",
                "    rdb_saves, and resets",
                "    concurrent_connections_peak to",
                "    the current connected-client count.",
                "    The slow log and latency monitor keep their",
                "    own RESETs and are not cleared, and",
                "    rdb_changes_since_last_save,",
                "    rdb_last_bgsave_time_sec,",
                "    rdb_current_bgsave_time_sec,",
                "    rdb_last_cow_size,",
                "    rdb_last_load_keys_expired,",
                "    rdb_last_load_keys_loaded,",
                "    aof_enabled,",
                "    aof_rewrite_in_progress,",
                "    aof_rewrite_scheduled,",
                "    aof_last_rewrite_time_sec,",
                "    aof_current_rewrite_time_sec,",
                "    aof_last_bgrewrite_status,",
                "    aof_last_write_status,",
                "    aof_last_cow_size and",
                "    aof_current_cow_size stand:",
                "    they are persistence state, not",
                "    statistics.",
                "REWRITE",
                "    Not supported: cinder has no config file to rewrite.",
                "HELP",
                "    Return this help.",
            };
            dbuf_array_header(reply, (long long)(sizeof(help) / sizeof(help[0])));
            for (size_t i = 0; i < sizeof(help) / sizeof(help[0]); i++)
                dbuf_bulk(reply, help[i], strlen(help[i]));
            return 0;
        }
        if (argc >= 2 && strcasecmp(argv[1], "GET") == 0) {
            if (argc < 3)
                return dbuf_error(reply, "wrong number of arguments for 'config|get' command"), 0;
            long long pairs = 0;
            for (size_t i = 0;
                 i < sizeof(g_config_params) / sizeof(g_config_params[0]);
                 i++)
                for (int j = 2; j < argc; j++)
                    if (config_glob_match(argv[j], g_config_params[i])) {
                        pairs++;
                        break;
                    }
            dbuf_array_header(reply, pairs * 2);
            for (size_t i = 0;
                 i < sizeof(g_config_params) / sizeof(g_config_params[0]);
                 i++) {
                int matched = 0;
                for (int j = 2; j < argc; j++)
                    if (config_glob_match(argv[j], g_config_params[i]))
                        matched = 1;
                if (!matched) continue;
                char value[1200];
                config_value(g_config_params[i], value, sizeof(value));
                dbuf_bulk(reply, g_config_params[i],
                          strlen(g_config_params[i]));
                dbuf_bulk(reply, value, strlen(value));
            }
            return 0;
        }
        if (argc >= 2 && strcasecmp(argv[1], "SET") == 0) {
            if (argc < 4 || (argc % 2) != 0)
                return dbuf_error(reply, "wrong number of arguments for 'config|set' command"), 0;
            for (int i = 2; i + 1 < argc; i += 2)
                if (!config_validate_set(argv[i], argv[i + 1], reply))
                    return 0;
            for (int i = 2; i + 1 < argc; i += 2)
                if (config_apply_set(argv[i], argv[i + 1]) < 0)
                    return dbuf_error(reply, "out of memory"), 0;
            dbuf_simple(reply, "OK");
            return 0;
        }
        if (argc == 2 && strcasecmp(argv[1], "RESETSTAT") == 0) {
            /* As in Redis, the reset counts itself away: the
               command counter was bumped before dispatch, so it
               goes back to 0 with everything else (the next
               INFO reads 1, itself), while the recorder
               runs after dispatch, so CONFIG's own histogram
               and commandstats line restart at this very call. */
            g_commands_processed = 0;
            g_connections_received = 0;
            g_net_input_bytes = 0;
            g_net_output_bytes = 0;
            g_net_repl_input_bytes = 0;
            g_net_repl_output_bytes = 0;
            g_reads_processed = 0;
            g_writes_processed = 0;
            g_eventloop_cycles = 0;
            g_eventloop_duration_sum = 0;
            g_eventloop_duration_cmd_sum = 0;
            if (g_eventloop_cycle_start_us)
                g_eventloop_cycle_start_us = monotonic_us();
            g_sync_full = 0;
            g_sync_partial_ok = 0;
            g_sync_partial_err = 0;
            g_error_replies = 0;
            g_unexpected_error_replies = 0;
            g_dump_payload_sanitizations = 0;
            g_concurrent_connections_peak =
                (long long)connected_clients_count();
            pthread_mutex_lock(&g_bgsave_mu);
            g_rdb_saves = 0;
            pthread_mutex_unlock(&g_bgsave_mu);
            ops_samples_reset();
            cycles_samples_reset();
            memset(g_latency_histograms, 0,
                   sizeof(g_latency_histograms));
            errorstats_reset();
            tp_reset_jobs_completed(g_pool);
            aof_reset_flush_count();
            store_stats_reset(g_store);
            dbuf_simple(reply, "OK");
            return 0;
        }
        if (argc == 2 && strcasecmp(argv[1], "REWRITE") == 0)
            return dbuf_error(reply, "CONFIG REWRITE is not supported: cinder has no config file; settings come from the command line"), 0;
        if (argc < 2)
            return dbuf_error(reply, "wrong number of arguments for 'config' command"), 0;
        return dbuf_error(reply, "Unknown subcommand or wrong number of arguments for 'config'. Try CONFIG HELP."), 0;
    }
    if (strcasecmp(cmd, "SLOWLOG") == 0) {
        /* SLOWLOG GET [count] / LEN / RESET / HELP, as in Redis:
           GET answers the newest entries first, 10 by default,
           count -1 (or any negative) for all of them, each entry
           [id, timestamp, duration-us, argv, client-addr,
           client-name]. RESET drops the entries but not the id
           counter. See the SLOWLOG section above dispatch. */
        if (argc == 2 && strcasecmp(argv[1], "HELP") == 0) {
            static const char *help[] = {
                "SLOWLOG <subcommand> [<arg> ...]. Subcommands are:",
                "GET [<count>]",
                "    Return the newest slow log entries first (10 by",
                "    default, -1 for all): id, timestamp, duration in",
                "    microseconds, the command, client address and name.",
                "LEN",
                "    Return the number of entries in the slow log.",
                "RESET",
                "    Drop every entry. Entry ids keep increasing.",
                "HELP",
                "    Return this help.",
                "The threshold and capacity are the CONFIG parameters",
                "slowlog-log-slower-than and slowlog-max-len.",
            };
            dbuf_array_header(reply, (long long)(sizeof(help) / sizeof(help[0])));
            for (size_t i = 0; i < sizeof(help) / sizeof(help[0]); i++)
                dbuf_bulk(reply, help[i], strlen(help[i]));
            return 0;
        }
        if (argc >= 2 && strcasecmp(argv[1], "GET") == 0) {
            if (argc > 3)
                return dbuf_error(reply, "wrong number of arguments for 'slowlog|get' command"), 0;
            long long count = 10;
            if (argc == 3 && !parse_ll(argv[2], &count))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
            size_t want = count < 0 ? g_slowlog_len
                                    : (size_t)count;
            if (want > g_slowlog_len) want = g_slowlog_len;
            dbuf_array_header(reply, (long long)want);
            for (size_t i = 0; i < want; i++) {
                SlowlogEntry *e = &g_slowlog[g_slowlog_len - 1 - i];
                dbuf_array_header(reply, 6);
                dbuf_int(reply, e->id);
                dbuf_int(reply, e->timestamp);
                dbuf_int(reply, e->duration_us);
                dbuf_array_header(reply, e->argc);
                for (int j = 0; j < e->argc; j++)
                    dbuf_bulk(reply, e->argv[j], strlen(e->argv[j]));
                dbuf_bulk(reply, e->client_addr,
                          strlen(e->client_addr));
                dbuf_bulk(reply, e->client_name,
                          strlen(e->client_name));
            }
            return 0;
        }
        if (argc == 2 && strcasecmp(argv[1], "LEN") == 0) {
            dbuf_int(reply, (long long)g_slowlog_len);
            return 0;
        }
        if (argc == 2 && strcasecmp(argv[1], "RESET") == 0) {
            slowlog_reset();
            dbuf_simple(reply, "OK");
            return 0;
        }
        if (argc < 2)
            return dbuf_error(reply, "wrong number of arguments for 'slowlog' command"), 0;
        return dbuf_error(reply, "Unknown subcommand or wrong number of arguments for 'slowlog'. Try SLOWLOG HELP."), 0;
    }
    if (strcasecmp(cmd, "LATENCY") == 0) {
        /* LATENCY LATEST / HISTORY event / GRAPH event / DOCTOR /
           RESET [event ...] / HISTOGRAM [command ...] / HELP, as
           in Redis, over the events in g_latency_events and the
           per-command histograms (see the LATENCY section above
           dispatch_inner): "command" is the only event cinder
           measures, and histograms key on the top-level command
           name. */
        if (argc == 2 && strcasecmp(argv[1], "HELP") == 0) {
            static const char *help[] = {
                "LATENCY <subcommand> [<arg> ...]. Subcommands are:",
                "LATEST",
                "    Return the latest sample of every event with",
                "    samples: event, timestamp, latest latency and",
                "    highest latency, in milliseconds.",
                "HISTORY <event>",
                "    Return the event's samples, oldest first, as",
                "    timestamp / latency pairs. An unknown event",
                "    returns an empty array.",
                "GRAPH <event>",
                "    Return an ASCII graph of the event's samples.",
                "DOCTOR",
                "    Return a short human-readable report.",
                "RESET [<event> ...]",
                "    Drop the samples of the named events (all of",
                "    them with no argument) and return how many",
                "    events were reset.",
                "HISTOGRAM [<command> ...]",
                "    Return the per-command latency histograms, as",
                "    command name / calls / cumulative microsecond",
                "    buckets. With no argument, every command with",
                "    recorded calls; an unknown command, or one with",
                "    none, is left out.",
                "HELP",
                "    Return this help.",
                "Samples are recorded while the CONFIG parameter",
                "latency-monitor-threshold is positive; the only",
                "event cinder measures is \"command\". Histograms",
                "are recorded while latency-tracking is yes (the",
                "default).",
            };
            dbuf_array_header(reply, (long long)(sizeof(help) / sizeof(help[0])));
            for (size_t i = 0; i < sizeof(help) / sizeof(help[0]); i++)
                dbuf_bulk(reply, help[i], strlen(help[i]));
            return 0;
        }
        if (argc == 2 && strcasecmp(argv[1], "LATEST") == 0) {
            long long events = 0;
            for (size_t i = 0;
                 i < sizeof(g_latency_events) /
                         sizeof(g_latency_events[0]);
                 i++)
                if (g_latency_events[i].len > 0) events++;
            dbuf_array_header(reply, events);
            for (size_t i = 0;
                 i < sizeof(g_latency_events) /
                         sizeof(g_latency_events[0]);
                 i++) {
                LatencyEvent *e = &g_latency_events[i];
                if (e->len == 0) continue;
                const LatencySample *latest =
                    latency_sample_at(e, e->len - 1);
                dbuf_array_header(reply, 4);
                dbuf_bulk(reply, e->name, strlen(e->name));
                dbuf_int(reply, latest->timestamp);
                dbuf_int(reply, latest->latency_ms);
                dbuf_int(reply, e->max_ms);
            }
            return 0;
        }
        if (argc == 3 && strcasecmp(argv[1], "HISTORY") == 0) {
            LatencyEvent *e = latency_find_event(argv[2]);
            if (!e) return dbuf_array_header(reply, 0), 0;
            dbuf_array_header(reply, (long long)e->len);
            for (size_t i = 0; i < e->len; i++) {
                const LatencySample *sample = latency_sample_at(e, i);
                dbuf_array_header(reply, 2);
                dbuf_int(reply, sample->timestamp);
                dbuf_int(reply, sample->latency_ms);
            }
            return 0;
        }
        if (argc == 3 && strcasecmp(argv[1], "GRAPH") == 0) {
            LatencyEvent *e = latency_find_event(argv[2]);
            if (!e || e->len == 0) {
                /* Name the event only when it is short printable
                   text, so a crafted name cannot break the error
                   reply's framing. */
                char msg[160];
                size_t n = strlen(argv[2]);
                int printable = n > 0 && n < 64;
                for (size_t i = 0; printable && i < n; i++)
                    if ((unsigned char)argv[2][i] < 33 ||
                        (unsigned char)argv[2][i] > 126)
                        printable = 0;
                if (printable)
                    snprintf(msg, sizeof(msg),
                             "No latency samples available for "
                             "event '%s'", argv[2]);
                else
                    snprintf(msg, sizeof(msg),
                             "No latency samples available for "
                             "that event");
                return dbuf_error(reply, msg), 0;
            }
            long long high = 0, low = -1;
            for (size_t i = 0; i < e->len; i++) {
                long long ms = latency_sample_at(e, i)->latency_ms;
                if (ms > high) high = ms;
                if (low < 0 || ms < low) low = ms;
            }
            Dbuf text = {0};
            dbuf_putf(&text,
                      "%s - high %lld ms, low %lld ms (all time "
                      "high %lld ms)\n\n",
                      e->name, high, low, e->max_ms);
            for (size_t i = 0; i < e->len; i++) {
                long long ms = latency_sample_at(e, i)->latency_ms;
                /* One bar per sample, oldest first, scaled so
                   the highest sample is 60 columns. */
                long long cols = high > 0 ? ms * 60 / high : 0;
                if (cols < 1) cols = 1;
                dbuf_putf(&text, "%6lld ms | ", ms);
                for (long long j = 0; j < cols; j++)
                    dbuf_put(&text, "#", 1);
                dbuf_put(&text, "\n", 1);
            }
            dbuf_bulk(reply, text.data ? text.data : "", text.len);
            free(text.data);
            return 0;
        }
        if (argc == 2 && strcasecmp(argv[1], "DOCTOR") == 0) {
            Dbuf text = {0};
            long long events = 0;
            for (size_t i = 0;
                 i < sizeof(g_latency_events) /
                         sizeof(g_latency_events[0]);
                 i++)
                if (g_latency_events[i].len > 0) events++;
            if (events == 0) {
                if (g_latency_threshold_ms <= 0)
                    dbuf_putf(&text,
                              "Latency monitoring is disabled "
                              "(latency-monitor-threshold is 0). "
                              "Set it with CONFIG SET "
                              "latency-monitor-threshold <ms> to "
                              "record command samples at or above "
                              "that many milliseconds.\n");
                else
                    dbuf_putf(&text,
                              "No latency events at or above %lld "
                              "ms have been observed since the "
                              "last reset.\n",
                              g_latency_threshold_ms);
            } else {
                for (size_t i = 0;
                     i < sizeof(g_latency_events) /
                             sizeof(g_latency_events[0]);
                     i++) {
                    LatencyEvent *e = &g_latency_events[i];
                    if (e->len == 0) continue;
                    const LatencySample *latest =
                        latency_sample_at(e, e->len - 1);
                    dbuf_putf(&text,
                              "Event '%s': %zu sample(s), latest "
                              "%lld ms, highest %lld ms. Check "
                              "SLOWLOG GET for the commands behind "
                              "the spikes.\n",
                              e->name, e->len, latest->latency_ms,
                              e->max_ms);
                }
            }
            dbuf_bulk(reply, text.data ? text.data : "", text.len);
            free(text.data);
            return 0;
        }
        if (argc >= 2 && strcasecmp(argv[1], "RESET") == 0) {
            long long reset = 0;
            if (argc == 2) {
                for (size_t i = 0;
                     i < sizeof(g_latency_events) /
                             sizeof(g_latency_events[0]);
                     i++) {
                    if (!g_latency_events[i].seen) continue;
                    latency_reset_event(&g_latency_events[i]);
                    reset++;
                }
            } else {
                for (int i = 2; i < argc; i++) {
                    LatencyEvent *e = latency_find_event(argv[i]);
                    if (!e || !e->seen) continue;
                    latency_reset_event(e);
                    reset++;
                }
            }
            dbuf_int(reply, reset);
            return 0;
        }
        if (argc >= 2 && strcasecmp(argv[1], "HISTOGRAM") == 0) {
            /* The Redis reply, flattened as RESP2 carries a map:
               [name, ["calls", n, "histogram",
               [bucket-us, cumulative-count, ...]], ...], empty
               buckets left out. No argument means every command
               with recorded calls, in COMMAND-table order; named
               commands answer in the order asked, each once, and
               an unknown name or one with no calls is left out,
               as in Redis. Names answer lower-case. This very
               call is recorded after it answers, so it shows up
               from the next HISTOGRAM on. */
            /* Selected histogram indexes, in reply order: table
               order with no argument, asked order (first mention
               only) with names. At most one per known command. */
            long selected[sizeof(g_command_names) /
                          sizeof(g_command_names[0])];
            size_t entries = 0;
            if (argc == 2) {
                for (size_t i = 0;
                     i < sizeof(g_latency_histograms) /
                             sizeof(g_latency_histograms[0]);
                     i++)
                    if (g_latency_histograms[i].hist_calls > 0)
                        selected[entries++] = (long)i;
            } else {
                for (int j = 2; j < argc; j++) {
                    long i = latency_histogram_index(argv[j]);
                    if (i < 0 ||
                        g_latency_histograms[i].hist_calls == 0)
                        continue;
                    size_t k = 0;
                    while (k < entries && selected[k] != i) k++;
                    if (k == entries) selected[entries++] = i;
                }
            }
            dbuf_array_header(reply, (long long)entries * 2);
            for (size_t e = 0; e < entries; e++) {
                long idx = selected[e];
                const LatencyHistogram *h =
                    &g_latency_histograms[idx];
                char lower[64];
                size_t li = 0;
                for (const char *p = g_command_names[idx];
                     *p && li < sizeof(lower) - 1; p++)
                    lower[li++] = (char)tolower((unsigned char)*p);
                lower[li] = '\0';
                dbuf_bulk(reply, lower, li);
                dbuf_array_header(reply, 4);
                dbuf_bulk(reply, "calls", 5);
                dbuf_int(reply, h->hist_calls);
                dbuf_bulk(reply, "histogram", 9);
                long long nonempty = 0;
                for (int b = 0; b < LATENCY_HIST_BUCKETS; b++)
                    if (h->buckets[b] > 0) nonempty++;
                dbuf_array_header(reply, nonempty * 2);
                long long cumulative = 0;
                for (int b = 0; b < LATENCY_HIST_BUCKETS; b++) {
                    if (h->buckets[b] == 0) continue;
                    cumulative += h->buckets[b];
                    dbuf_int(reply, 1LL << b);
                    dbuf_int(reply, cumulative);
                }
            }
            return 0;
        }
        if (argc < 2)
            return dbuf_error(reply, "wrong number of arguments for 'latency' command"), 0;
        return dbuf_error(reply, "Unknown subcommand or wrong number of arguments for 'latency'. Try LATENCY HELP."), 0;
    }
    if (strcasecmp(cmd, "EXPIRE") == 0 || strcasecmp(cmd, "PEXPIRE") == 0 ||
        strcasecmp(cmd, "EXPIREAT") == 0 || strcasecmp(cmd, "PEXPIREAT") == 0) {
        /* EXPIRE key seconds [NX|XX|GT|LT], PEXPIRE the same in
           milliseconds (Redis 7): NX sets the expiry only when the
           key has none, XX only when it has one, GT only when the
           new expiry is later than the current one, LT only when it
           is earlier — a key with no expiry counts as infinite, so
           GT never accepts it and LT always does. EXPIREAT /
           PEXPIREAT take an absolute Unix time instead of a
           relative one, with the same conditions; an absolute time
           already past deletes the key at once, as in Redis (the
           lazy expiry in store_find drops it on the next access).
           A condition not met answers 0 and changes nothing, so it
           is not logged and does not invalidate a WATCH. */
        int is_ms = strcasecmp(cmd, "PEXPIRE") == 0 ||
                    strcasecmp(cmd, "PEXPIREAT") == 0;
        int is_abs = strcasecmp(cmd, "EXPIREAT") == 0 ||
                     strcasecmp(cmd, "PEXPIREAT") == 0;
        const char *lname = is_abs
            ? (is_ms ? "pexpireat" : "expireat")
            : (is_ms ? "pexpire" : "expire");
        if (argc != 3 && argc != 4) {
            char msg[64];
            snprintf(msg, sizeof(msg),
                     "wrong number of arguments for '%s' command", lname);
            return dbuf_error(reply, msg), 0;
        }
        int cond = HFIELD_EXPIRE_NONE;
        if (argc == 4) {
            if (strcasecmp(argv[3], "NX") == 0) cond = HFIELD_EXPIRE_NX;
            else if (strcasecmp(argv[3], "XX") == 0) cond = HFIELD_EXPIRE_XX;
            else if (strcasecmp(argv[3], "GT") == 0) cond = HFIELD_EXPIRE_GT;
            else if (strcasecmp(argv[3], "LT") == 0) cond = HFIELD_EXPIRE_LT;
            else return dbuf_error(reply, "syntax error"), 0;
        }
        long long t;
        if (!parse_ll(argv[2], &t)) {
            char msg[64];
            snprintf(msg, sizeof(msg),
                     "invalid expire time in '%s' command", lname);
            return dbuf_error(reply, msg), 0;
        }
        long long at;
        if (is_abs) {
            /* Absolute Unix time: seconds need the ms conversion,
               which must not overflow. A past time is allowed — it
               deletes the key, as in Redis. */
            if (!is_ms) {
                if (t > LLONG_MAX / 1000) {
                    char msg[64];
                    snprintf(msg, sizeof(msg),
                             "invalid expire time in '%s' command", lname);
                    return dbuf_error(reply, msg), 0;
                }
                at = t * 1000;
            } else {
                at = t;
            }
        } else {
            /* Relative: a negative TTL is an error. The addition
               must not overflow. */
            if (t < 0) {
                char msg[64];
                snprintf(msg, sizeof(msg),
                         "invalid expire time in '%s' command", lname);
                return dbuf_error(reply, msg), 0;
            }
            long long delta;
            if (!is_ms) {
                if (t > LLONG_MAX / 1000) {
                    char msg[64];
                    snprintf(msg, sizeof(msg),
                             "invalid expire time in '%s' command", lname);
                    return dbuf_error(reply, msg), 0;
                }
                delta = t * 1000;
            } else {
                delta = t;
            }
            if (delta > LLONG_MAX - now_ms()) {
                char msg[64];
                snprintf(msg, sizeof(msg),
                         "invalid expire time in '%s' command", lname);
                return dbuf_error(reply, msg), 0;
            }
            at = now_ms() + delta;
        }
        int ok = store_expire_cond(g_store, argv[1], at, cond);
        dbuf_int(reply, ok);
        return ok ? 1 : 0;
    }
    if (strcasecmp(cmd, "TTL") == 0 || strcasecmp(cmd, "PTTL") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'ttl' command"), 0;
        long long ms = store_ttl_ms(g_store, argv[1]);
        if (ms == -2) return dbuf_int(reply, -2), 0;
        if (ms == -1) return dbuf_int(reply, -1), 0;
        dbuf_int(reply, strcasecmp(cmd, "TTL") == 0 ? ms / 1000 : ms);
        return 0;
    }
    if (strcasecmp(cmd, "PERSIST") == 0) {
        /* PERSIST key — remove the key's expiry, whatever type it
           holds, answering 1 when a timeout was actually removed
           and 0 when the key is missing (or expired) or has no
           expiry to remove, as in Redis. Only a real removal is a
           mutation: the no-op answers change nothing, so they are
           not AOF-logged or replicated and do not invalidate a
           WATCH — the same rule GETEX PERSIST already follows.
           store_expire alone cannot decide this, since it answers
           1 when the key already has exactly the expiry asked for
           (-1 included), so the current TTL is checked first. */
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'persist' command"), 0;
        if (store_ttl_ms(g_store, argv[1]) < 0) {
            dbuf_int(reply, 0);
            return 0;
        }
        store_expire(g_store, argv[1], -1);
        dbuf_int(reply, 1);
        return 1;
    }
    if (strcasecmp(cmd, "INCR") == 0 || strcasecmp(cmd, "DECR") == 0 ||
        strcasecmp(cmd, "INCRBY") == 0 || strcasecmp(cmd, "DECRBY") == 0) {
        long long delta = strcasecmp(cmd, "INCR") == 0 ? 1 : strcasecmp(cmd, "DECR") == 0 ? -1 : 0;
        if (delta == 0) {
            if (argc != 3) return dbuf_error(reply, "wrong number of arguments"), 0;
            if (!parse_ll(argv[2], &delta))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
            if (strcasecmp(cmd, "DECRBY") == 0) delta = -delta;
        } else if (argc != 2) {
            return dbuf_error(reply, "wrong number of arguments"), 0;
        }
        long long v;
        int rc = store_incr(g_store, argv[1], delta, &v);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        if (rc == -3)
            return dbuf_error(reply, "out of memory"), 0;
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_int(reply, v);
        return 1;
    }
    if (strcasecmp(cmd, "KEYS") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'keys' command"), 0;
        char **keys = NULL;
        size_t n = store_keys_matching(g_store, argv[1], &keys);
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, keys[i], strlen(keys[i]));
            free(keys[i]);
        }
        free(keys);
        return 0;
    }
    if (strcasecmp(cmd, "SCAN") == 0) {
        if (argc < 2)
            return dbuf_error(reply, "wrong number of arguments for 'scan' command"), 0;
        /* The cursor is an unsigned decimal integer; anything else
           is the same "invalid cursor" error Redis returns. A
           cursor past the end of the table is still valid — the
           store masks it — so no range check is needed. */
        unsigned long long cursor = 0;
        if (!*argv[1])
            return dbuf_error(reply, "invalid cursor"), 0;
        for (const char *p = argv[1]; *p; p++) {
            if (*p < '0' || *p > '9')
                return dbuf_error(reply, "invalid cursor"), 0;
            cursor = cursor * 10 + (unsigned long long)(*p - '0');
        }
        const char *pattern = "*";
        long long count = 10; /* Redis's default COUNT */
        int seen_match = 0, seen_count = 0;
        for (int i = 2; i < argc; i++) {
            if (strcasecmp(argv[i], "MATCH") == 0) {
                if (seen_match || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                seen_match = 1;
                pattern = argv[++i];
            } else if (strcasecmp(argv[i], "COUNT") == 0) {
                if (seen_count || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                seen_count = 1;
                long long n;
                if (!parse_ll(argv[++i], &n))
                    return dbuf_error(reply, "value is not an integer or out of range"), 0;
                if (n < 0)
                    return dbuf_error(reply, "syntax error"), 0;
                count = n;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        char **keys = NULL;
        size_t n = 0;
        unsigned long long next = store_scan(g_store, cursor, pattern,
                                             (size_t)count, &keys, &n);
        dbuf_array_header(reply, 2);
        char curbuf[32];
        snprintf(curbuf, sizeof(curbuf), "%llu", next);
        dbuf_bulk(reply, curbuf, strlen(curbuf));
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, keys[i], strlen(keys[i]));
            free(keys[i]);
        }
        free(keys);
        return 0;
    }
    if (strcasecmp(cmd, "LPUSH") == 0 || strcasecmp(cmd, "RPUSH") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'lpush' command"), 0;
        int at_head = strcasecmp(cmd, "LPUSH") == 0;
        long long len = 0;
        for (int i = 2; i < argc; i++) {
            len = at_head ? store_lpush(g_store, argv[1], argv[i])
                          : store_rpush(g_store, argv[1], argv[i]);
            if (len == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (len == -2)
                return dbuf_error(reply, "out of memory"), 0;
        }
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_int(reply, len);
        return 1;
    }
    if (strcasecmp(cmd, "LPOP") == 0 || strcasecmp(cmd, "RPOP") == 0) {
        /* LPOP/RPOP key [count] (Redis 6.2): the bare form pops
           one element as a bulk reply (nil bulk when missing);
           with count it pops up to count elements as an array,
           head-first for LPOP and tail-first for RPOP, a count
           past the end pops the whole list, and popping the last
           element deletes the key. A missing key with a count —
           and count 0 against an existing list — answer a nil
           array, not an empty array and not a nil bulk, as in
           Redis; count 0 against a wrong-type key is still
           WRONGTYPE, and a negative or non-integer count errors
           before the key is even looked at. Only a pop that
           removed something is logged/replicated (return 1): the
           raw command replays deterministically, since the
           popped elements are fixed by the list order, so no
           rewrite is needed; a nil pop changes nothing and
           invalidates no WATCH. */
        int from_head = strcasecmp(cmd, "LPOP") == 0;
        if (argc != 2 && argc != 3)
            return dbuf_error(reply, from_head
                ? "wrong number of arguments for 'lpop' command"
                : "wrong number of arguments for 'rpop' command"), 0;
        if (argc == 2) {
            int wrongtype = 0;
            char *el = from_head
                           ? store_lpop(g_store, argv[1], &wrongtype)
                           : store_rpop(g_store, argv[1], &wrongtype);
            if (wrongtype)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (!el) return dbuf_null(reply), 0;
            dbuf_bulk(reply, el, strlen(el));
            free(el);
            return 1;
        }
        long long count;
        if (!parse_ll(argv[2], &count))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        if (count < 0)
            return dbuf_error(reply, "value is out of range, must be positive"), 0;
        char **elems = NULL;
        size_t n = 0;
        int rc = from_head
                     ? store_lpop_count(g_store, argv[1], count, &elems, &n)
                     : store_rpop_count(g_store, argv[1], count, &elems, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (n == 0) {
            free(elems);
            return dbuf_null_array(reply), 0;
        }
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, elems[i], strlen(elems[i]));
            free(elems[i]);
        }
        free(elems);
        return 1;
    }
    if (strcasecmp(cmd, "LMPOP") == 0 || strcasecmp(cmd, "BLMPOP") == 0 ||
        strcasecmp(cmd, "BLPOP") == 0 || strcasecmp(cmd, "BRPOP") == 0 ||
        strcasecmp(cmd, "BLMOVE") == 0 ||
        strcasecmp(cmd, "BRPOPLPUSH") == 0) {
        /* LMPOP numkeys key ... <LEFT|RIGHT> [COUNT count] pops
           from the first non-empty list; BLMPOP timeout numkeys
           ... is its blocking form, and BLPOP/BRPOP key ...
           timeout the single-element blocking forms, BLMOVE
           source dest <LEFT|RIGHT> <LEFT|RIGHT> timeout the
           blocking LMOVE, and BRPOPLPUSH source dest timeout
           its deprecated RIGHT-to-LEFT alias. Dispatch has no
           client to park, so a blocking form reaching it (queued in MULTI, AOF replay,
           or a replication stream) tries once and answers nil
           when nothing can pop/move (nil array, nil bulk for
           BLMOVE/BRPOPLPUSH), as Redis does inside MULTI; the
           live path parks in handle_mpop instead. A real pop/move rewrites
           itself as the plain operation it performed for the
           AOF/replication, and only a real one is logged: a nil
           result changes nothing and invalidates no WATCH. */
        int blocking = strcasecmp(cmd, "LMPOP") != 0;
        MpopBlock b;
        if (mpop_parse(argv, argc, blocking, &b, reply) != 0) return 0;
        int rc = mpop_try(&b, 0, reply);
        if (rc == 1) {
            int rargc = 0;
            char **rargv = mpop_rewrite_argv(&b, &rargc);
            if (rargv) rewrite_set(rargv, rargc);
            mpop_block_free(&b);
            return 1;
        }
        mpop_block_free(&b);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (blocking && strcasecmp(cmd, "BLMOVE") != 0 &&
            strcasecmp(cmd, "BRPOPLPUSH") != 0)
            return dbuf_null_array(reply), 0;
        return dbuf_null(reply), 0;
    }
    if (strcasecmp(cmd, "LLEN") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'llen' command"), 0;
        long long n = store_llen(g_store, argv[1]);
        if (n == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, n);
        return 0;
    }
    if (strcasecmp(cmd, "LRANGE") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'lrange' command"), 0;
        long long start, stop;
        if (!parse_ll(argv[2], &start) || !parse_ll(argv[3], &stop))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        char **elems = NULL;
        size_t n = 0;
        int rc = store_lrange(g_store, argv[1], start, stop, &elems, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, elems[i], strlen(elems[i]));
            free(elems[i]);
        }
        free(elems);
        return 0;
    }
    if (strcasecmp(cmd, "LINDEX") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'lindex' command"), 0;
        long long index;
        if (!parse_ll(argv[2], &index))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        char *el = NULL;
        int rc = store_lindex(g_store, argv[1], index, &el);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (!el) return dbuf_null(reply), 0;
        dbuf_bulk(reply, el, strlen(el));
        free(el);
        return 0;
    }
    if (strcasecmp(cmd, "LSET") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'lset' command"), 0;
        long long index;
        if (!parse_ll(argv[2], &index))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        int rc = store_lset(g_store, argv[1], index, argv[3]);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == -3)
            return dbuf_error(reply, "no such key"), 0;
        if (rc == -4)
            return dbuf_error(reply, "index out of range"), 0;
        dbuf_simple(reply, "OK");
        /* A no-op set (the element already held that value) changes
           nothing, so it is not logged or replicated. */
        return rc == 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "LINSERT") == 0) {
        if (argc != 5) return dbuf_error(reply, "wrong number of arguments for 'linsert' command"), 0;
        int before;
        if (strcasecmp(argv[2], "BEFORE") == 0) before = 1;
        else if (strcasecmp(argv[2], "AFTER") == 0) before = 0;
        else return dbuf_error(reply, "syntax error"), 0;
        long long n = store_linsert(g_store, argv[1], before, argv[3], argv[4]);
        if (n == -2)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (n == -3)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_int(reply, n);
        /* -1 (no such key) and 0 (pivot not found) change nothing,
           so they are not logged or replicated. */
        return n > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "LPUSHX") == 0 || strcasecmp(cmd, "RPUSHX") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'lpushx' command"), 0;
        int at_head = strcasecmp(cmd, "LPUSHX") == 0;
        long long len = 0;
        for (int i = 2; i < argc; i++) {
            len = at_head ? store_lpushx(g_store, argv[1], argv[i])
                          : store_rpushx(g_store, argv[1], argv[i]);
            if (len == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (len == -2)
                return dbuf_error(reply, "out of memory"), 0;
        }
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_int(reply, len);
        /* 0 (no such key) changes nothing, so it is not logged or
           replicated. */
        return len > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "LTRIM") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'ltrim' command"), 0;
        long long start, stop;
        if (!parse_ll(argv[2], &start) || !parse_ll(argv[3], &stop))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        int rc = store_ltrim(g_store, argv[1], start, stop);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_simple(reply, "OK");
        /* A missing key changes nothing, so it is not logged or
           replicated. */
        return rc == 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "LPOS") == 0) {
        /* LPOS key element [RANK rank] [COUNT count] [MAXLEN len]
           (Redis 6.0.6): the index of the rank-th match (rank 1
           from the head, -1 from the tail), as an integer or nil;
           with COUNT it answers an array of up to count indexes
           starting at the rank-th match, in search order (so a
           negative rank descends), COUNT 0 meaning every match
           from there on, and a missing key or no match answering
           an empty array rather than nil. MAXLEN limits how many
           elements are examined from the search end, 0 meaning
           the whole list. Options may repeat, the last one wins.
           Bad options error before the key is looked at, as in
           Redis. A read, so nothing is logged or replicated. */
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'lpos' command"), 0;
        long long rank = 1, count = 0, maxlen = 0;
        int count_given = 0;
        for (int i = 3; i < argc; i += 2) {
            if (i + 1 >= argc)
                return dbuf_error(reply, "syntax error"), 0;
            long long *dst;
            if (strcasecmp(argv[i], "RANK") == 0) dst = &rank;
            else if (strcasecmp(argv[i], "COUNT") == 0) { dst = &count; count_given = 1; }
            else if (strcasecmp(argv[i], "MAXLEN") == 0) dst = &maxlen;
            else return dbuf_error(reply, "syntax error"), 0;
            if (!parse_ll(argv[i + 1], dst))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
        }
        if (rank == 0)
            return dbuf_error(reply, "RANK can't be zero: use 1 to start from the first match, 2 from the second ..., or use negative ranks to start from the end of the list"), 0;
        if (count_given && count < 0)
            return dbuf_error(reply, "COUNT can't be negative"), 0;
        if (maxlen < 0)
            return dbuf_error(reply, "MAXLEN can't be negative"), 0;
        long long *idxs = NULL;
        size_t n = 0;
        int rc = store_lpos(g_store, argv[1], argv[2], rank,
                            count_given ? count : -1,
                            maxlen, &idxs, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (!count_given) {
            if (n == 0) return dbuf_null(reply), 0;
            dbuf_int(reply, idxs[0]);
            free(idxs);
            return 0;
        }
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++)
            dbuf_int(reply, idxs[i]);
        free(idxs);
        return 0;
    }
    if (strcasecmp(cmd, "LREM") == 0) {
        /* LREM key count element: remove elements equal to element
           -- up to count of them from the head for a positive
           count, up to -count from the tail for a negative one,
           every one for 0 -- answering how many were removed.
           Removing the last element deletes the key; a partial
           removal preserves the TTL. Only a removal that removed
           something is logged/replicated (return 1), as the raw
           command, which replays deterministically; removing
           nothing (missing key, no match) logs nothing and
           invalidates no WATCH. A non-integer count errors before
           the key is looked at, as in Redis. */
        if (argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'lrem' command"), 0;
        long long count;
        if (!parse_ll(argv[2], &count))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        long long removed = store_lrem(g_store, argv[1], count, argv[3]);
        if (removed == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, removed);
        return removed > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "LMOVE") == 0 ||
        strcasecmp(cmd, "RPOPLPUSH") == 0) {
        /* RPOPLPUSH source dest is the deprecated alias for
           LMOVE source dest RIGHT LEFT; it is also the form a
           real BRPOPLPUSH is AOF-logged/replicated as, so replay
           and replicas move deterministically. A nil move logs
           nothing and invalidates no WATCH, as for LMOVE. */
        int rpoplpush = strcasecmp(cmd, "RPOPLPUSH") == 0;
        if (argc != (rpoplpush ? 3 : 5))
            return dbuf_error(reply, rpoplpush
                ? "wrong number of arguments for 'rpoplpush' command"
                : "wrong number of arguments for 'lmove' command"), 0;
        int from_head, to_head;
        if (rpoplpush) {
            from_head = 0;
            to_head = 1;
        } else {
            if (strcasecmp(argv[3], "LEFT") == 0) from_head = 1;
            else if (strcasecmp(argv[3], "RIGHT") == 0) from_head = 0;
            else return dbuf_error(reply, "syntax error"), 0;
            if (strcasecmp(argv[4], "LEFT") == 0) to_head = 1;
            else if (strcasecmp(argv[4], "RIGHT") == 0) to_head = 0;
            else return dbuf_error(reply, "syntax error"), 0;
        }
        char *el = NULL;
        int rc = store_lmove(g_store, argv[1], argv[2], from_head, to_head, &el);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (!el) return dbuf_null(reply), 0;
        dbuf_bulk(reply, el, strlen(el));
        free(el);
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        return 1;
    }
    if (strcasecmp(cmd, "SADD") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'sadd' command"), 0;
        long long added = 0;
        for (int i = 2; i < argc; i++) {
            long long rc = store_sadd(g_store, argv[1], argv[i]);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == -2)
                return dbuf_error(reply, "out of memory"), 0;
            added += rc;
        }
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_int(reply, added);
        return added > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "SREM") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'srem' command"), 0;
        long long removed = 0;
        for (int i = 2; i < argc; i++) {
            long long rc = store_srem(g_store, argv[1], argv[i]);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            removed += rc;
        }
        dbuf_int(reply, removed);
        return removed > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "SMEMBERS") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'smembers' command"), 0;
        char **members = NULL;
        size_t n = 0;
        int rc = store_smembers(g_store, argv[1], &members, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, members[i], strlen(members[i]));
            free(members[i]);
        }
        free(members);
        return 0;
    }
    if (strcasecmp(cmd, "SSCAN") == 0) {
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'sscan' command"), 0;
        /* The cursor is an unsigned decimal integer, as in SCAN;
           anything else is the same "invalid cursor" error. */
        unsigned long long cursor = 0;
        if (!*argv[2])
            return dbuf_error(reply, "invalid cursor"), 0;
        for (const char *p = argv[2]; *p; p++) {
            if (*p < '0' || *p > '9')
                return dbuf_error(reply, "invalid cursor"), 0;
            cursor = cursor * 10 + (unsigned long long)(*p - '0');
        }
        const char *pattern = "*";
        long long count = 10; /* Redis's default COUNT */
        int seen_match = 0, seen_count = 0;
        for (int i = 3; i < argc; i++) {
            if (strcasecmp(argv[i], "MATCH") == 0) {
                if (seen_match || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                seen_match = 1;
                pattern = argv[++i];
            } else if (strcasecmp(argv[i], "COUNT") == 0) {
                if (seen_count || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                seen_count = 1;
                long long n;
                if (!parse_ll(argv[++i], &n))
                    return dbuf_error(reply, "value is not an integer or out of range"), 0;
                if (n < 0)
                    return dbuf_error(reply, "syntax error"), 0;
                count = n;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        char **members = NULL;
        size_t n = 0;
        unsigned long long next = 0;
        int rc = store_sscan(g_store, argv[1], cursor, pattern,
                             (size_t)count, &members, &n, &next);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, 2);
        char curbuf[32];
        snprintf(curbuf, sizeof(curbuf), "%llu", next);
        dbuf_bulk(reply, curbuf, strlen(curbuf));
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, members[i], strlen(members[i]));
            free(members[i]);
        }
        free(members);
        return 0;
    }
    if (strcasecmp(cmd, "SISMEMBER") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'sismember' command"), 0;
        int rc = store_sismember(g_store, argv[1], argv[2]);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, rc);
        return 0;
    }
    if (strcasecmp(cmd, "SMISMEMBER") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'smismember' command"), 0;
        /* The type check depends only on the key, not the member,
           so one probe up front proves the whole call is well-typed
           before any reply bytes are written; a wrong-type key
           errors out cleanly instead of leaving a half-written
           array behind. Each member is then one O(1) dict lookup,
           as in SISMEMBER. A read, so nothing is logged, nothing
           is replicated, and no WATCH is invalidated. */
        int first = store_sismember(g_store, argv[1], argv[2]);
        if (first == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_array_header(reply, (long long)(argc - 2));
        dbuf_int(reply, first);
        for (int i = 3; i < argc; i++)
            dbuf_int(reply, store_sismember(g_store, argv[1], argv[i]));
        return 0;
    }
    if (strcasecmp(cmd, "SRANDMEMBER") == 0) {
        if (argc != 2 && argc != 3)
            return dbuf_error(reply, "wrong number of arguments for 'srandmember' command"), 0;
        long long count = 0;
        int have_count = argc == 3;
        if (have_count) {
            if (!parse_ll(argv[2], &count))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
        }
        char **members = NULL;
        size_t n = 0;
        /* A bare SRANDMEMBER is one member, or nil when the key is
           missing; it reuses the count path with count 1, as in
           ZRANDMEMBER. A read, so nothing is logged, nothing is
           replicated, and no WATCH is invalidated. */
        int rc = store_srandmember(g_store, argv[1], have_count ? count : 1,
                                   &members, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (!have_count) {
            if (n == 0) {
                free(members);
                return dbuf_null(reply), 0;
            }
            dbuf_bulk(reply, members[0], strlen(members[0]));
            free(members[0]);
            free(members);
            return 0;
        }
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, members[i], strlen(members[i]));
            free(members[i]);
        }
        free(members);
        return 0;
    }
    if (strcasecmp(cmd, "SPOP") == 0) {
        if (argc != 2 && argc != 3)
            return dbuf_error(reply, "wrong number of arguments for 'spop' command"), 0;
        long long count = 1;
        int have_count = argc == 3;
        if (have_count) {
            if (!parse_ll(argv[2], &count))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
            if (count < 0)
                return dbuf_error(reply, "value is out of range"), 0;
        }
        char **members = NULL;
        size_t n = 0;
        /* A bare SPOP is one member, or nil when the key is missing
           or empty; it reuses the count path with count 1, as in
           SRANDMEMBER. */
        int rc = store_spop(g_store, argv[1], count, &members, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (!have_count) {
            if (n == 0) {
                free(members);
                return dbuf_null(reply), 0;
            }
            dbuf_bulk(reply, members[0], strlen(members[0]));
        } else {
            dbuf_array_header(reply, (long long)n);
            for (size_t i = 0; i < n; i++)
                dbuf_bulk(reply, members[i], strlen(members[i]));
        }
        if (n > 0) {
            /* A real pop is logged and replicated as SREM with the
               members it actually popped, as in real Redis: the
               random choice must not be re-rolled on a replay or a
               replica, or the set would come back with different
               members missing. The rewrite is stashed for the
               caller that logs the command (see propagate_command);
               when building it fails the pop has already happened,
               so the raw command is logged instead and the replay
               only re-rolls the random choice. A pop that removed
               nothing (a missing or empty key, or count 0) logs
               nothing and does not invalidate a WATCH. */
            if (n <= (size_t)INT_MAX - 2) {
                char **av = malloc((2 + n) * sizeof(char *));
                if (av) {
                    av[0] = strdup("SREM");
                    av[1] = strdup(argv[1]);
                    size_t k = 2;
                    int oom = !av[0] || !av[1];
                    for (size_t i = 0; i < n && !oom; i++) {
                        av[k] = strdup(members[i]);
                        if (!av[k]) oom = 1;
                        else k++;
                    }
                    if (oom) {
                        for (size_t i = 0; i < k; i++) free(av[i]);
                        free(av);
                    } else {
                        rewrite_set(av, (int)(2 + n));
                    }
                }
            }
        }
        for (size_t i = 0; i < n; i++) free(members[i]);
        free(members);
        return n > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "SMOVE") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'smove' command"), 0;
        int rc = store_smove(g_store, argv[1], argv[2], argv[3]);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        /* rc 2 is a same-key move of a member that is present: the
           reply is 1, as in Redis, but nothing changed, so it is
           not logged, not replicated, and does not invalidate a
           WATCH, like SADD of a member already present. A real
           move is deterministic, so the raw command is what is
           AOF-logged and replicated -- no rewrite like SPOP
           needs. A move that found nothing (rc 0) logs nothing
           and does not create the destination. */
        dbuf_int(reply, rc == 0 ? 0 : 1);
        if (rc == 1 && g_max_entries) store_evict_lru(g_store, g_max_entries);
        return rc == 1 ? 1 : 0;
    }
    if (strcasecmp(cmd, "SDIFF") == 0) {
        if (argc < 2)
            return dbuf_error(reply, "wrong number of arguments for 'sdiff' command"), 0;
        /* The type of every input key is checked before any set is
           read: a non-set key is a WRONGTYPE error, and a missing
           key counts as an empty set, as in Redis. */
        for (int k = 1; k < argc; k++) {
            int t = store_type(g_store, argv[k]);
            if (t != 0 && t != 3)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        /* Fetch the first set whole, in insertion order, then keep
           the members no other input set holds. A member is tested
           with store_sismember, which answers 0 for a missing key,
           so the missing-key case needs no special casing. */
        char **members = NULL;
        size_t n = 0;
        int rc = store_smembers(g_store, argv[1], &members, &n);
        if (rc == -1)
            /* Unreachable: the type check above already rejected
               non-set keys, and the loop is single-threaded. */
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        char *keep = calloc(n ? n : 1, 1);
        if (!keep) {
            for (size_t i = 0; i < n; i++) free(members[i]);
            free(members);
            return dbuf_error(reply, "out of memory"), 0;
        }
        long long kept = 0;
        for (size_t i = 0; i < n; i++) {
            int in_other = 0;
            for (int k = 2; k < argc && !in_other; k++) {
                if (store_sismember(g_store, argv[k], members[i]) == 1)
                    in_other = 1;
            }
            if (!in_other) {
                keep[i] = 1;
                kept++;
            }
        }
        dbuf_array_header(reply, kept);
        for (size_t i = 0; i < n; i++) {
            if (!keep[i]) {
                free(members[i]);
                continue;
            }
            dbuf_bulk(reply, members[i], strlen(members[i]));
            free(members[i]);
        }
        free(keep);
        free(members);
        /* A read, so it is not logged to the AOF, not replicated,
           and does not invalidate WATCH. */
        return 0;
    }
    if (strcasecmp(cmd, "SINTER") == 0) {
        if (argc < 2)
            return dbuf_error(reply, "wrong number of arguments for 'sinter' command"), 0;
        /* The type of every input key is checked before any set is
           read: a non-set key is a WRONGTYPE error, and a missing
           key counts as an empty set, as in Redis. */
        for (int k = 1; k < argc; k++) {
            int t = store_type(g_store, argv[k]);
            if (t != 0 && t != 3)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        /* Fetch the first set whole, in insertion order, then keep
           the members every other input set also holds. A member is
           tested with store_sismember, which answers 0 for a missing
           key, so a missing input makes the answer empty with no
           special casing. */
        char **members = NULL;
        size_t n = 0;
        int rc = store_smembers(g_store, argv[1], &members, &n);
        if (rc == -1)
            /* Unreachable: the type check above already rejected
               non-set keys, and the loop is single-threaded. */
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        char *keep = calloc(n ? n : 1, 1);
        if (!keep) {
            for (size_t i = 0; i < n; i++) free(members[i]);
            free(members);
            return dbuf_error(reply, "out of memory"), 0;
        }
        long long kept = 0;
        for (size_t i = 0; i < n; i++) {
            int in_all = 1;
            for (int k = 2; k < argc && in_all; k++) {
                if (store_sismember(g_store, argv[k], members[i]) != 1)
                    in_all = 0;
            }
            if (in_all) {
                keep[i] = 1;
                kept++;
            }
        }
        dbuf_array_header(reply, kept);
        for (size_t i = 0; i < n; i++) {
            if (!keep[i]) {
                free(members[i]);
                continue;
            }
            dbuf_bulk(reply, members[i], strlen(members[i]));
            free(members[i]);
        }
        free(keep);
        free(members);
        /* A read, so it is not logged to the AOF, not replicated,
           and does not invalidate WATCH. */
        return 0;
    }
    if (strcasecmp(cmd, "SINTERCARD") == 0) {
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'sintercard' command"), 0;
        long long numkeys;
        if (!parse_ll(argv[1], &numkeys) || numkeys < 1)
            return dbuf_error(reply, "at least 1 input key is needed for 'sintercard' command"), 0;
        if (argc < 2 + numkeys)
            return dbuf_error(reply, "wrong number of arguments for 'sintercard' command"), 0;
        /* Optional LIMIT <limit> after the keys, as in Redis: stop
           counting as soon as the cardinality reaches the limit.
           A limit of 0 (the default) means no limit. */
        long long limit = 0;
        int oi = 2 + (int)numkeys;
        if (argc == oi + 2) {
            if (strcasecmp(argv[oi], "LIMIT") != 0)
                return dbuf_error(reply, "syntax error"), 0;
            if (!parse_ll(argv[oi + 1], &limit))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
            if (limit < 0)
                return dbuf_error(reply, "LIMIT can't be negative"), 0;
        } else if (argc != oi) {
            return dbuf_error(reply, "syntax error"), 0;
        }
        /* The type of every input key is checked before any set is
           read: a non-set key is a WRONGTYPE error, and a missing
           key counts as an empty set, as in Redis. While checking,
           remember the smallest input: the intersection can be no
           larger than it, so iterating it and testing membership
           in the others (as SINTER does from the first set) does
           the least work, and a missing input answers 0 at once. */
        long long smallest = 0;
        long long smallest_card = -1;
        for (long long k = 0; k < numkeys; k++) {
            int t = store_type(g_store, argv[2 + k]);
            if (t != 0 && t != 3)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            long long card = store_scard(g_store, argv[2 + k]);
            if (smallest_card < 0 || card < smallest_card) {
                smallest_card = card;
                smallest = k;
            }
        }
        if (smallest_card == 0) {
            dbuf_int(reply, 0);
            return 0;
        }
        char **members = NULL;
        size_t n = 0;
        int rc = store_smembers(g_store, argv[2 + smallest], &members, &n);
        if (rc == -1)
            /* Unreachable: the type check above already rejected
               non-set keys, and the loop is single-threaded. */
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        long long kept = 0;
        for (size_t i = 0; i < n; i++) {
            int in_all = 1;
            for (long long k = 0; k < numkeys && in_all; k++) {
                if (k == smallest) continue;
                if (store_sismember(g_store, argv[2 + k], members[i]) != 1)
                    in_all = 0;
            }
            if (in_all) {
                kept++;
                /* LIMIT: the caller only needs to know the
                   cardinality reached the limit, so stop there
                   instead of counting the rest. */
                if (limit > 0 && kept >= limit)
                    break;
            }
        }
        for (size_t i = 0; i < n; i++) free(members[i]);
        free(members);
        dbuf_int(reply, kept);
        /* A read, so it is not logged to the AOF, not replicated,
           and does not invalidate WATCH. */
        return 0;
    }
    if (strcasecmp(cmd, "SUNION") == 0) {
        if (argc < 2)
            return dbuf_error(reply, "wrong number of arguments for 'sunion' command"), 0;
        /* The type of every input key is checked before any set is
           read: a non-set key is a WRONGTYPE error, and a missing
           key counts as an empty set, as in Redis. */
        for (int k = 1; k < argc; k++) {
            int t = store_type(g_store, argv[k]);
            if (t != 0 && t != 3)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        /* Every member of every input, each once, in first-seen
           order (see collect_sunion). */
        char **kept = NULL;
        size_t kn = 0;
        int rc = collect_sunion(argv, 1, argc, &kept, &kn);
        if (rc == -1)
            /* Unreachable: the type check above already rejected
               non-set keys, and the loop is single-threaded. */
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, (long long)kn);
        for (size_t i = 0; i < kn; i++) {
            dbuf_bulk(reply, kept[i], strlen(kept[i]));
            free(kept[i]);
        }
        free(kept);
        /* A read, so it is not logged to the AOF, not replicated,
           and does not invalidate WATCH. */
        return 0;
    }
    if (strcasecmp(cmd, "SDIFFSTORE") == 0) {
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'sdiffstore' command"), 0;
        const char *dest = argv[1];
        /* The type of every input key is checked before any set is
           read: a non-set key is a WRONGTYPE error, and a missing
           key counts as an empty set, as in Redis. The destination
           is not type-checked here, so it may hold any type — it is
           overwritten — and it may be one of the inputs, since the
           difference is computed before the destination is
           touched. */
        for (int k = 2; k < argc; k++) {
            int t = store_type(g_store, argv[k]);
            if (t != 0 && t != 3)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        /* Fetch the first set whole, in insertion order, then keep
           only the members no other input set holds, as in SDIFF.
           The kept members stay in insertion order, so the result
           needs no resort. */
        char **members = NULL;
        size_t n = 0;
        int rc = store_smembers(g_store, argv[2], &members, &n);
        if (rc == -1)
            /* Unreachable: the type check above already rejected
               non-set keys, and the loop is single-threaded. */
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        char **kept = NULL;
        size_t kn = 0, kcap = 0;
        int failed = 0;
        for (size_t i = 0; i < n && !failed; i++) {
            int in_other = 0;
            for (int k = 3; k < argc; k++) {
                if (store_sismember(g_store, argv[k], members[i]) == 1) {
                    in_other = 1;
                    break;
                }
            }
            if (in_other) {
                free(members[i]);
                members[i] = NULL;
                continue;
            }
            if (kn == kcap) {
                size_t ncap = kcap ? kcap * 2 : 16;
                char **grown = realloc(kept, ncap * sizeof(*grown));
                if (!grown) {
                    failed = 1;
                    break;
                }
                kept = grown;
                kcap = ncap;
            }
            kept[kn++] = members[i];
            members[i] = NULL;
        }
        for (size_t i = 0; i < n; i++) free(members[i]);
        free(members);
        if (failed) {
            for (size_t i = 0; i < kn; i++) free(kept[i]);
            free(kept);
            return dbuf_error(reply, "out of memory"), 0;
        }
        /* Only a real change is written: when the destination
           already holds exactly this set — same members, order
           aside, since sets are unordered — the command changes
           nothing, so it is not logged, not replicated, and does
           not invalidate a WATCH, like a no-op SADD. A non-set
           destination is always a change: it is overwritten. */
        int changed = 1;
        char **dmembers = NULL;
        size_t dn = 0;
        int drc = store_smembers(g_store, dest, &dmembers, &dn);
        if (drc == 0 && dn == kn) {
            changed = 0;
            for (size_t i = 0; i < kn; i++) {
                if (store_sismember(g_store, dest, kept[i]) != 1) {
                    changed = 1;
                    break;
                }
            }
        }
        for (size_t i = 0; i < dn; i++) free(dmembers[i]);
        free(dmembers);
        if (drc == -2) {
            for (size_t i = 0; i < kn; i++) free(kept[i]);
            free(kept);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (changed) {
            /* The destination is overwritten whatever it held, and
               its TTL is cleared with it, as in Redis; an empty
               result deletes it instead of leaving an empty set. */
            store_del(g_store, dest);
            for (size_t i = 0; i < kn; i++) {
                long long src = store_sadd(g_store, dest, kept[i]);
                if (src == -2) {
                    /* The members already added were freed in the
                       loop above, so only this one and the ones not
                       yet written are still owned here. */
                    for (size_t j = i; j < kn; j++) free(kept[j]);
                    free(kept);
                    return dbuf_error(reply, "out of memory"), 0;
                }
                free(kept[i]);
            }
            free(kept);
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            dbuf_int(reply, (long long)kn);
            /* A real write, so it is logged to the AOF, replicated,
               and invalidates a WATCH on the destination. */
            return 1;
        }
        for (size_t i = 0; i < kn; i++) free(kept[i]);
        free(kept);
        dbuf_int(reply, (long long)kn);
        return 0;
    }
    if (strcasecmp(cmd, "SINTERSTORE") == 0) {
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'sinterstore' command"), 0;
        const char *dest = argv[1];
        /* The type of every input key is checked before any set is
           read: a non-set key is a WRONGTYPE error, and a missing
           key counts as an empty set, as in Redis. The destination
           is not type-checked here, so it may hold any type — it is
           overwritten — and it may be one of the inputs, since the
           intersection is computed before the destination is
           touched. */
        for (int k = 2; k < argc; k++) {
            int t = store_type(g_store, argv[k]);
            if (t != 0 && t != 3)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        /* Fetch the first set whole, in insertion order, then keep
           only the members every other input set also holds, as in
           SINTER. The kept members stay in insertion order, so the
           result needs no resort. */
        char **members = NULL;
        size_t n = 0;
        int rc = store_smembers(g_store, argv[2], &members, &n);
        if (rc == -1)
            /* Unreachable: the type check above already rejected
               non-set keys, and the loop is single-threaded. */
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        char **kept = NULL;
        size_t kn = 0, kcap = 0;
        int failed = 0;
        for (size_t i = 0; i < n && !failed; i++) {
            int in_all = 1;
            for (int k = 3; k < argc; k++) {
                if (store_sismember(g_store, argv[k], members[i]) != 1) {
                    in_all = 0;
                    break;
                }
            }
            if (!in_all) {
                free(members[i]);
                members[i] = NULL;
                continue;
            }
            if (kn == kcap) {
                size_t ncap = kcap ? kcap * 2 : 16;
                char **grown = realloc(kept, ncap * sizeof(*grown));
                if (!grown) {
                    failed = 1;
                    break;
                }
                kept = grown;
                kcap = ncap;
            }
            kept[kn++] = members[i];
            members[i] = NULL;
        }
        for (size_t i = 0; i < n; i++) free(members[i]);
        free(members);
        if (failed) {
            for (size_t i = 0; i < kn; i++) free(kept[i]);
            free(kept);
            return dbuf_error(reply, "out of memory"), 0;
        }
        /* Only a real change is written: when the destination
           already holds exactly this set — same members, order
           aside, since sets are unordered — the command changes
           nothing, so it is not logged, not replicated, and does
           not invalidate a WATCH, like a no-op SADD. A non-set
           destination is always a change: it is overwritten. */
        int changed = 1;
        char **dmembers = NULL;
        size_t dn = 0;
        int drc = store_smembers(g_store, dest, &dmembers, &dn);
        if (drc == 0 && dn == kn) {
            changed = 0;
            for (size_t i = 0; i < kn; i++) {
                if (store_sismember(g_store, dest, kept[i]) != 1) {
                    changed = 1;
                    break;
                }
            }
        }
        for (size_t i = 0; i < dn; i++) free(dmembers[i]);
        free(dmembers);
        if (drc == -2) {
            for (size_t i = 0; i < kn; i++) free(kept[i]);
            free(kept);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (changed) {
            /* The destination is overwritten whatever it held, and
               its TTL is cleared with it, as in Redis; an empty
               result deletes it instead of leaving an empty set. */
            store_del(g_store, dest);
            for (size_t i = 0; i < kn; i++) {
                long long src = store_sadd(g_store, dest, kept[i]);
                if (src == -2) {
                    /* The members already added were freed in the
                       loop above, so only this one and the ones not
                       yet written are still owned here. */
                    for (size_t j = i; j < kn; j++) free(kept[j]);
                    free(kept);
                    return dbuf_error(reply, "out of memory"), 0;
                }
                free(kept[i]);
            }
            free(kept);
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            dbuf_int(reply, (long long)kn);
            /* A real write, so it is logged to the AOF, replicated,
               and invalidates a WATCH on the destination. */
            return 1;
        }
        for (size_t i = 0; i < kn; i++) free(kept[i]);
        free(kept);
        dbuf_int(reply, (long long)kn);
        return 0;
    }
    if (strcasecmp(cmd, "SUNIONSTORE") == 0) {
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'sunionstore' command"), 0;
        const char *dest = argv[1];
        /* The type of every input key is checked before any set is
           read: a non-set key is a WRONGTYPE error, and a missing
           key counts as an empty set, as in Redis. The destination
           is not type-checked here, so it may hold any type — it is
           overwritten — and it may be one of the inputs, since the
           union is computed before the destination is touched. */
        for (int k = 2; k < argc; k++) {
            int t = store_type(g_store, argv[k]);
            if (t != 0 && t != 3)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        /* Every member of every input, each once, in first-seen
           order, as in SUNION (see collect_sunion). */
        char **kept = NULL;
        size_t kn = 0;
        int rc = collect_sunion(argv, 2, argc, &kept, &kn);
        if (rc == -1)
            /* Unreachable: the type check above already rejected
               non-set keys, and the loop is single-threaded. */
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        /* Only a real change is written: when the destination
           already holds exactly this set — same members, order
           aside, since sets are unordered — the command changes
           nothing, so it is not logged, not replicated, and does
           not invalidate a WATCH, like a no-op SADD. A non-set
           destination is always a change: it is overwritten. */
        int changed = 1;
        char **dmembers = NULL;
        size_t dn = 0;
        int drc = store_smembers(g_store, dest, &dmembers, &dn);
        if (drc == 0 && dn == kn) {
            changed = 0;
            for (size_t i = 0; i < kn; i++) {
                if (store_sismember(g_store, dest, kept[i]) != 1) {
                    changed = 1;
                    break;
                }
            }
        }
        for (size_t i = 0; i < dn; i++) free(dmembers[i]);
        free(dmembers);
        if (drc == -2) {
            for (size_t i = 0; i < kn; i++) free(kept[i]);
            free(kept);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (changed) {
            /* The destination is overwritten whatever it held, and
               its TTL is cleared with it, as in Redis; an empty
               result deletes it instead of leaving an empty set. */
            store_del(g_store, dest);
            for (size_t i = 0; i < kn; i++) {
                long long src = store_sadd(g_store, dest, kept[i]);
                if (src == -2) {
                    /* The members already added were freed in the
                       loop above, so only this one and the ones not
                       yet written are still owned here. */
                    for (size_t j = i; j < kn; j++) free(kept[j]);
                    free(kept);
                    return dbuf_error(reply, "out of memory"), 0;
                }
                free(kept[i]);
            }
            free(kept);
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            dbuf_int(reply, (long long)kn);
            /* A real write, so it is logged to the AOF, replicated,
               and invalidates a WATCH on the destination. */
            return 1;
        }
        for (size_t i = 0; i < kn; i++) free(kept[i]);
        free(kept);
        dbuf_int(reply, (long long)kn);
        return 0;
    }
    if (strcasecmp(cmd, "SCARD") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'scard' command"), 0;
        long long n = store_scard(g_store, argv[1]);
        if (n == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, n);
        return 0;
    }
    if (strcasecmp(cmd, "PFADD") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'pfadd' command"), 0;
        int changed = 0;
        int rc = store_pfadd(g_store, argv[1], (const char **)(argv + 2),
                             argc - 2, &changed);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == -3)
            return dbuf_error(reply, "WRONGTYPE Key is not a valid HyperLogLog string value."), 0;
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_int(reply, changed);
        /* Only a real change is logged and replicated: a PFADD
           that moves no register changes nothing, like a no-op
           SADD, so it is not logged, not replicated, and does not
           invalidate a WATCH. */
        return changed ? 1 : 0;
    }
    if (strcasecmp(cmd, "PFCOUNT") == 0) {
        if (argc < 2) return dbuf_error(reply, "wrong number of arguments for 'pfcount' command"), 0;
        long long est = 0;
        int rc = store_pfcount(g_store, (const char **)(argv + 1),
                               argc - 1, &est);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == -3)
            return dbuf_error(reply, "WRONGTYPE Key is not a valid HyperLogLog string value."), 0;
        dbuf_int(reply, est);
        return 0;
    }
    if (strcasecmp(cmd, "PFMERGE") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'pfmerge' command"), 0;
        int changed = 0;
        int rc = store_pfmerge(g_store, argv[1], (const char **)(argv + 2),
                               argc - 2, &changed);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == -3)
            return dbuf_error(reply, "WRONGTYPE Key is not a valid HyperLogLog string value."), 0;
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_simple(reply, "OK");
        /* Only a real change is logged and replicated: a PFMERGE
           that reproduces the destination exactly changes nothing,
           like a no-op PFADD, so it is not logged, not replicated,
           and does not invalidate a WATCH. */
        return changed ? 1 : 0;
    }
    if (strcasecmp(cmd, "GEOADD") == 0) {
        if (argc < 5)
            return dbuf_error(reply, "wrong number of arguments for 'geoadd' command"), 0;
        /* Options come after the key and before the first longitude:
           NX | XX | CH, as in Redis. Anything after the first
           longitude is a lon/lat/member triple, never an option. */
        int nx = 0, xx = 0, ch = 0;
        int i = 2;
        for (; i < argc; i++) {
            if (strcasecmp(argv[i], "NX") == 0) nx = 1;
            else if (strcasecmp(argv[i], "XX") == 0) xx = 1;
            else if (strcasecmp(argv[i], "CH") == 0) ch = 1;
            else break;
        }
        /* NX and XX are mutually exclusive, as in Redis; CH composes
           with either. */
        if (nx && xx)
            return dbuf_error(reply, "XX and NX options at the same time are not compatible"), 0;
        int nrest = argc - i;
        if (nrest < 3 || (nrest % 3) != 0)
            return dbuf_error(reply, "wrong number of arguments for 'geoadd' command"), 0;
        /* Parse every coordinate before adding any member, so a bad
           coordinate errors without a partial apply, as ZADD does
           with bad scores. Longitude is [-180, 180], latitude
           [-85.05112878, 85.05112878], as in Redis. */
        size_t ntriples = (size_t)nrest / 3;
        double *coords = malloc(ntriples * 2 * sizeof(double));
        if (!coords)
            return dbuf_error(reply, "out of memory"), 0;
        for (size_t k = 0; k < ntriples; k++) {
            const char *lon_s = argv[i + 3 * k];
            const char *lat_s = argv[i + 1 + 3 * k];
            double lon, lat;
            if (!parse_double(lon_s, &lon) || !parse_double(lat_s, &lat)) {
                free(coords);
                return dbuf_error(reply, "value is not a valid float"), 0;
            }
            if (lon < GEO_LON_MIN || lon > GEO_LON_MAX ||
                lat < GEO_LAT_MIN || lat > GEO_LAT_MAX) {
                char msg[1024];
                snprintf(msg, sizeof(msg),
                         "invalid longitude,latitude pair %s,%s",
                         lon_s, lat_s);
                free(coords);
                return dbuf_error(reply, msg), 0;
            }
            coords[2 * k] = lon;
            coords[2 * k + 1] = lat;
        }
        int zt = store_type(g_store, argv[1]);
        if (zt != 0 && zt != 5) {
            free(coords);
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        long long added = 0, updated = 0;
        int changed = 0;
        for (size_t k = 0; k < ntriples; k++) {
            const char *member = argv[i + 2 + 3 * k];
            /* The conditions only gate the member: a new member is
               skipped under XX, an existing one under NX.
               Re-reading each triple also makes a duplicate member
               in one call see the coordinates the earlier triple
               just set. */
            double cur = 0;
            int exists = store_zscore(g_store, argv[1], member, &cur) == 1;
            if ((nx && exists) || (xx && !exists)) continue;
            long long rc = store_geoadd(g_store, argv[1], coords[2 * k],
                                        coords[2 * k + 1], member);
            if (rc == -2) {
                free(coords);
                return dbuf_error(reply, "out of memory"), 0;
            }
            if (rc == 1) added++;
            if (rc == 0) updated++;
            if (rc != 2) changed = 1;
        }
        free(coords);
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        /* Without CH the reply counts only newly added members; with
           CH it counts every changed member, added or updated, as
           in Redis. */
        dbuf_int(reply, ch ? added + updated : added);
        /* Log only when something actually changed: re-adding a
           member at its current coordinates, like a ZADD of the
           same score, is a no-op. */
        return changed ? 1 : 0;
    }
    if (strcasecmp(cmd, "GEODIST") == 0) {
        if (argc < 4 || argc > 5)
            return dbuf_error(reply, "wrong number of arguments for 'geodist' command"), 0;
        /* The unit is checked first, as in Redis: a bad unit is an
           error even when the key is missing. */
        double factor = 1.0; /* metres */
        if (argc == 5) {
            if (strcasecmp(argv[4], "m") == 0) factor = 1.0;
            else if (strcasecmp(argv[4], "km") == 0) factor = 0.001;
            else if (strcasecmp(argv[4], "ft") == 0) factor = 3.280839895013123;
            else if (strcasecmp(argv[4], "mi") == 0) factor = 0.000621371192237334;
            else return dbuf_error(reply, "unsupported unit provided. please use m, km, ft, mi"), 0;
        }
        int t = store_type(g_store, argv[1]);
        if (t != 0 && t != 5)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        double dist;
        int rc = store_geodist(g_store, argv[1], argv[2], argv[3], &dist);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == 0) return dbuf_null(reply), 0;
        /* Redis answers a bulk string with four decimals. */
        char buf[64];
        snprintf(buf, sizeof(buf), "%.4f", dist * factor);
        dbuf_bulk(reply, buf, strlen(buf));
        return 0;
    }
    if (strcasecmp(cmd, "GEOPOS") == 0) {
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'geopos' command"), 0;
        int t = store_type(g_store, argv[1]);
        if (t != 0 && t != 5)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_array_header(reply, (long long)(argc - 2));
        for (int i = 2; i < argc; i++) {
            double lon, lat;
            int rc = store_geopos(g_store, argv[1], argv[i], &lon, &lat);
            if (rc == -1)
                /* Unreachable: the type check above already rejected
                   non-sorted-set keys, and the loop is single-threaded. */
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == 0) {
                /* A missing member — or one whose score does not
                   decode as a geohash — answers a null array, not a
                   null bulk string, as in Redis. */
                dbuf_null_array(reply);
                continue;
            }
            /* Each coordinate is a bulk string, %.17g: the decoded
               cell centre is a double, so that prints the same
               digits as Redis's %.17Lg. */
            dbuf_array_header(reply, 2);
            char buf[32];
            format_score(buf, sizeof(buf), lon);
            dbuf_bulk(reply, buf, strlen(buf));
            format_score(buf, sizeof(buf), lat);
            dbuf_bulk(reply, buf, strlen(buf));
        }
        return 0;
    }
    if (strcasecmp(cmd, "GEOHASH") == 0) {
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'geohash' command"), 0;
        int t = store_type(g_store, argv[1]);
        if (t != 0 && t != 5)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_array_header(reply, (long long)(argc - 2));
        for (int i = 2; i < argc; i++) {
            char hash[12];
            int rc = store_geohash(g_store, argv[1], argv[i], hash);
            if (rc == -1)
                /* Unreachable: the type check above already rejected
                   non-sorted-set keys, and the loop is single-threaded. */
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == 0) {
                dbuf_null(reply);
                continue;
            }
            dbuf_bulk(reply, hash, strlen(hash));
        }
        return 0;
    }
    /* ---------- GEOSEARCH / GEOSEARCHSTORE / GEORADIUS / GEORADIUSBYMEMBER ----------
     * The search commands share one option block and one
     * search routine (store_geosearch). GEOSEARCH takes its centre
     * and shape as keywords (FROMMEMBER / FROMLONLAT, BYRADIUS /
     * BYBOX) and returns the members; GEOSEARCHSTORE takes a
     * destination first (destination source ...) and stores the
     * hits there instead of returning them, with STOREDIST
     * storing the distances rather than the geohash scores, and
     * no WITH* options; GEORADIUS and GEORADIUSBYMEMBER take the
     * centre positionally and may also STORE / STOREDIST the
     * result, as in Redis. GEORADIUS_RO and
     * GEORADIUSBYMEMBER_RO are the same searches but read-only:
     * they refuse STORE / STOREDIST, so they never write, never
     * log to the AOF, and never replicate — the reason Redis
     * added them is that the plain forms count as write commands.
     * Results are nearest-first by default — Redis leaves the
     * order unspecified without ASC / DESC — and COUNT without
     * ANY sorts first, while COUNT ... ANY takes the first N hits
     * in (score, member) order without sorting. */
    /* Options shared by the three search commands: the centre, the
       shape, the sort and limit, the WITH* flags, and (GEORADIUS
       only) where to store the result. */
    struct geo_search_opts {
        double clon, clat;
        int is_box;
        double radius_m, width_m, height_m;
        double unit_factor; /* metres -> the unit the shape was given in */
        int sort_desc;
        long long count;    /* -1 = no limit */
        int count_any;
        int withcoord, withdist, withhash;
        const char *store_key; /* NULL = return the members */
        int store_dist;        /* STORE (geohash scores) or STOREDIST (distances) */
    };
    if (strcasecmp(cmd, "GEOSEARCH") == 0 || strcasecmp(cmd, "GEOSEARCHSTORE") == 0) {
        /* GEOSEARCHSTORE is GEOSEARCH with a destination first
           (destination source ...), storing the hits instead of
           returning them; the same branch parses both. */
        int is_store = strcasecmp(cmd, "GEOSEARCHSTORE") == 0;
        const char *src_key = is_store ? argv[2] : argv[1];
        if (argc < (is_store ? 8 : 6))
            return dbuf_error(reply, is_store
                ? "wrong number of arguments for 'geosearchstore' command"
                : "wrong number of arguments for 'geosearch' command"), 0;
        struct geo_search_opts o;
        memset(&o, 0, sizeof(o));
        o.count = -1;
        o.unit_factor = 1.0;
        o.store_key = is_store ? argv[1] : NULL;
        const char *from_member = NULL;
        int have_from = 0, have_shape = 0, sort_given = 0;
        int i = is_store ? 3 : 2;
        /* A helper for the keyword loop: the centre and the shape
           are parsed here, the trailing options below. */
        while (i < argc) {
            if (strcasecmp(argv[i], "FROMMEMBER") == 0) {
                if (have_from || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                from_member = argv[i + 1];
                have_from = 1;
                i += 2;
            } else if (strcasecmp(argv[i], "FROMLONLAT") == 0) {
                if (have_from || i + 2 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                double lon, lat;
                if (!parse_double(argv[i + 1], &lon) ||
                    !parse_double(argv[i + 2], &lat))
                    return dbuf_error(reply, "value is not a valid float"), 0;
                if (lon < GEO_LON_MIN || lon > GEO_LON_MAX ||
                    lat < GEO_LAT_MIN || lat > GEO_LAT_MAX) {
                    char msg[1024];
                    snprintf(msg, sizeof(msg),
                             "invalid longitude,latitude pair %s,%s",
                             argv[i + 1], argv[i + 2]);
                    return dbuf_error(reply, msg), 0;
                }
                o.clon = lon;
                o.clat = lat;
                have_from = 1;
                i += 3;
            } else if (strcasecmp(argv[i], "BYRADIUS") == 0) {
                if (have_shape || i + 2 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                double radius, factor;
                if (!parse_double(argv[i + 1], &radius))
                    return dbuf_error(reply, "value is not a valid float"), 0;
                if (strcasecmp(argv[i + 2], "m") == 0) factor = 1.0;
                else if (strcasecmp(argv[i + 2], "km") == 0) factor = 0.001;
                else if (strcasecmp(argv[i + 2], "ft") == 0) factor = 3.280839895013123;
                else if (strcasecmp(argv[i + 2], "mi") == 0) factor = 0.000621371192237334;
                else return dbuf_error(reply, "unsupported unit provided. please use m, km, ft, mi"), 0;
                if (radius < 0)
                    return dbuf_error(reply, "value is out of range, must be positive"), 0;
                o.radius_m = radius / factor;
                o.unit_factor = factor;
                o.is_box = 0;
                have_shape = 1;
                i += 3;
            } else if (strcasecmp(argv[i], "BYBOX") == 0) {
                if (have_shape || i + 3 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                double w, h, factor;
                if (!parse_double(argv[i + 1], &w) ||
                    !parse_double(argv[i + 2], &h))
                    return dbuf_error(reply, "value is not a valid float"), 0;
                if (strcasecmp(argv[i + 3], "m") == 0) factor = 1.0;
                else if (strcasecmp(argv[i + 3], "km") == 0) factor = 0.001;
                else if (strcasecmp(argv[i + 3], "ft") == 0) factor = 3.280839895013123;
                else if (strcasecmp(argv[i + 3], "mi") == 0) factor = 0.000621371192237334;
                else return dbuf_error(reply, "unsupported unit provided. please use m, km, ft, mi"), 0;
                if (w < 0 || h < 0)
                    return dbuf_error(reply, "value is out of range, must be positive"), 0;
                o.width_m = w / factor;
                o.height_m = h / factor;
                o.unit_factor = factor;
                o.is_box = 1;
                have_shape = 1;
                i += 4;
            } else if (strcasecmp(argv[i], "ASC") == 0) {
                if (sort_given)
                    return dbuf_error(reply, "syntax error"), 0;
                sort_given = 1;
                i += 1;
            } else if (strcasecmp(argv[i], "DESC") == 0) {
                if (sort_given)
                    return dbuf_error(reply, "syntax error"), 0;
                sort_given = 1;
                o.sort_desc = 1;
                i += 1;
            } else if (strcasecmp(argv[i], "COUNT") == 0) {
                if (o.count >= 0 || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                long long count;
                if (!parse_ll(argv[i + 1], &count))
                    return dbuf_error(reply, "value is not an integer or out of range"), 0;
                if (count < 0)
                    return dbuf_error(reply, "value is out of range, must be positive"), 0;
                o.count = count;
                i += 2;
                if (i < argc && strcasecmp(argv[i], "ANY") == 0) {
                    o.count_any = 1;
                    i += 1;
                }
            } else if (strcasecmp(argv[i], "WITHCOORD") == 0) {
                if (o.withcoord)
                    return dbuf_error(reply, "syntax error"), 0;
                o.withcoord = 1;
                i += 1;
            } else if (strcasecmp(argv[i], "WITHDIST") == 0) {
                if (o.withdist)
                    return dbuf_error(reply, "syntax error"), 0;
                o.withdist = 1;
                i += 1;
            } else if (strcasecmp(argv[i], "WITHHASH") == 0) {
                if (o.withhash)
                    return dbuf_error(reply, "syntax error"), 0;
                o.withhash = 1;
                i += 1;
            } else if (strcasecmp(argv[i], "STOREDIST") == 0) {
                if (!is_store || o.store_dist)
                    return dbuf_error(reply, "syntax error"), 0;
                o.store_dist = 1;
                i += 1;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        if (!have_from || !have_shape)
            return dbuf_error(reply, "syntax error"), 0;
        /* GEOSEARCHSTORE stores the hits; the WITH* options are
           for returning them, so they are a syntax error here. */
        if (is_store && (o.withcoord || o.withdist || o.withhash))
            return dbuf_error(reply, "syntax error"), 0;
        /* Resolve a FROMMEMBER centre: the member's decoded
           position, or an error when it has none — a missing
           member, or one whose score does not decode. */
        if (from_member) {
            int t = store_type(g_store, src_key);
            if (t != 0 && t != 5)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            double lon, lat;
            int rc = store_geopos(g_store, src_key, from_member, &lon, &lat);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == 0)
                return dbuf_error(reply, "could not decode requested zset member"), 0;
            o.clon = lon;
            o.clat = lat;
        }
        int t = store_type(g_store, src_key);
        if (t != 0 && t != 5)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        GeoSearchHit *hits = NULL;
        size_t n = 0;
        int rc = store_geosearch(g_store, src_key, o.clon, o.clat,
                                 o.is_box, o.radius_m, o.width_m,
                                 o.height_m, o.sort_desc, o.count,
                                 o.count_any, &hits, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (is_store) {
            /* The destination is overwritten whatever it held, and
               its TTL is cleared with it, as in Redis; an empty
               result deletes it instead of leaving an empty set.
               The hits were collected before the delete, so the
               destination may be the source key itself. STOREDIST
               stores the distances in the shape's unit as scores;
               otherwise the hits keep their 52-bit geohash scores. */
            int dest_exists = store_type(g_store, o.store_key) != 0;
            if (n == 0 && !dest_exists) {
                free(hits);
                dbuf_int(reply, 0);
                return 0;
            }
            store_del(g_store, o.store_key);
            for (size_t k = 0; k < n; k++) {
                double score = o.store_dist
                    ? hits[k].dist_m * o.unit_factor
                    : (double)hits[k].hash;
                long long zrc = store_zadd(g_store, o.store_key,
                                           hits[k].member, score);
                free(hits[k].member);
                if (zrc == -2) {
                    for (size_t j = k + 1; j < n; j++)
                        free(hits[j].member);
                    free(hits);
                    return dbuf_error(reply, "out of memory"), 0;
                }
            }
            free(hits);
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            dbuf_int(reply, (long long)n);
            /* A real write, so it is logged to the AOF, replicated,
               and invalidates a WATCH on the destination. */
            return 1;
        }
        int with_any = o.withcoord || o.withdist || o.withhash;
        dbuf_array_header(reply, (long long)n);
        for (size_t k = 0; k < n; k++) {
            if (!with_any) {
                dbuf_bulk(reply, hits[k].member, strlen(hits[k].member));
                free(hits[k].member);
                continue;
            }
            int elems = 1 + (o.withdist ? 1 : 0) + (o.withhash ? 1 : 0) +
                        (o.withcoord ? 1 : 0);
            dbuf_array_header(reply, elems);
            dbuf_bulk(reply, hits[k].member, strlen(hits[k].member));
            /* The order inside a hit is the one Redis uses:
               distance, then hash, then coordinates. */
            if (o.withdist) {
                char buf[64];
                snprintf(buf, sizeof(buf), "%.4f",
                         hits[k].dist_m * o.unit_factor);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            if (o.withhash)
                dbuf_int(reply, (long long)hits[k].hash);
            if (o.withcoord) {
                dbuf_array_header(reply, 2);
                char buf[32];
                format_score(buf, sizeof(buf), hits[k].lon);
                dbuf_bulk(reply, buf, strlen(buf));
                format_score(buf, sizeof(buf), hits[k].lat);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            free(hits[k].member);
        }
        free(hits);
        return 0;
    }
    if (strcasecmp(cmd, "GEORADIUS") == 0 || strcasecmp(cmd, "GEORADIUSBYMEMBER") == 0 ||
        strcasecmp(cmd, "GEORADIUS_RO") == 0 || strcasecmp(cmd, "GEORADIUSBYMEMBER_RO") == 0) {
        int by_member = strcasecmp(cmd, "GEORADIUSBYMEMBER") == 0 ||
                        strcasecmp(cmd, "GEORADIUSBYMEMBER_RO") == 0;
        /* The _RO variants are the same search but read-only: they
           refuse STORE / STOREDIST, as in Redis. */
        int read_only = strcasecmp(cmd, "GEORADIUS_RO") == 0 ||
                        strcasecmp(cmd, "GEORADIUSBYMEMBER_RO") == 0;
        /* GEORADIUS needs key lon lat radius unit (6); the member
           form needs key member radius unit (5). */
        if (argc < (by_member ? 5 : 6)) {
            char msg[64];
            snprintf(msg, sizeof(msg),
                     "wrong number of arguments for '%s' command",
                     read_only
                         ? (by_member ? "georadiusbymember_ro" : "georadius_ro")
                         : (by_member ? "georadiusbymember" : "georadius"));
            return dbuf_error(reply, msg), 0;
        }
        struct geo_search_opts o;
        memset(&o, 0, sizeof(o));
        o.count = -1;
        o.unit_factor = 1.0;
        int sort_given = 0;
        int i;
        if (by_member) {
            /* key member radius unit [options...] */
            double radius, factor;
            if (!parse_double(argv[3], &radius))
                return dbuf_error(reply, "value is not a valid float"), 0;
            if (strcasecmp(argv[4], "m") == 0) factor = 1.0;
            else if (strcasecmp(argv[4], "km") == 0) factor = 0.001;
            else if (strcasecmp(argv[4], "ft") == 0) factor = 3.280839895013123;
            else if (strcasecmp(argv[4], "mi") == 0) factor = 0.000621371192237334;
            else return dbuf_error(reply, "unsupported unit provided. please use m, km, ft, mi"), 0;
            if (radius < 0)
                return dbuf_error(reply, "value is out of range, must be positive"), 0;
            o.radius_m = radius / factor;
            o.unit_factor = factor;
            o.is_box = 0;
            i = 5;
        } else {
            /* key longitude latitude radius unit [options...] */
            double lon, lat, radius, factor;
            if (!parse_double(argv[2], &lon) ||
                !parse_double(argv[3], &lat))
                return dbuf_error(reply, "value is not a valid float"), 0;
            if (lon < GEO_LON_MIN || lon > GEO_LON_MAX ||
                lat < GEO_LAT_MIN || lat > GEO_LAT_MAX) {
                char msg[1024];
                snprintf(msg, sizeof(msg),
                         "invalid longitude,latitude pair %s,%s",
                         argv[2], argv[3]);
                return dbuf_error(reply, msg), 0;
            }
            if (!parse_double(argv[4], &radius))
                return dbuf_error(reply, "value is not a valid float"), 0;
            if (strcasecmp(argv[5], "m") == 0) factor = 1.0;
            else if (strcasecmp(argv[5], "km") == 0) factor = 0.001;
            else if (strcasecmp(argv[5], "ft") == 0) factor = 3.280839895013123;
            else if (strcasecmp(argv[5], "mi") == 0) factor = 0.000621371192237334;
            else return dbuf_error(reply, "unsupported unit provided. please use m, km, ft, mi"), 0;
            if (radius < 0)
                return dbuf_error(reply, "value is out of range, must be positive"), 0;
            o.clon = lon;
            o.clat = lat;
            o.radius_m = radius / factor;
            o.unit_factor = factor;
            o.is_box = 0;
            i = 6;
        }
        while (i < argc) {
            if (strcasecmp(argv[i], "WITHCOORD") == 0) {
                if (o.withcoord)
                    return dbuf_error(reply, "syntax error"), 0;
                o.withcoord = 1;
                i += 1;
            } else if (strcasecmp(argv[i], "WITHDIST") == 0) {
                if (o.withdist)
                    return dbuf_error(reply, "syntax error"), 0;
                o.withdist = 1;
                i += 1;
            } else if (strcasecmp(argv[i], "WITHHASH") == 0) {
                if (o.withhash)
                    return dbuf_error(reply, "syntax error"), 0;
                o.withhash = 1;
                i += 1;
            } else if (strcasecmp(argv[i], "COUNT") == 0) {
                if (o.count >= 0 || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                long long count;
                if (!parse_ll(argv[i + 1], &count))
                    return dbuf_error(reply, "value is not an integer or out of range"), 0;
                if (count < 0)
                    return dbuf_error(reply, "value is out of range, must be positive"), 0;
                o.count = count;
                i += 2;
                if (i < argc && strcasecmp(argv[i], "ANY") == 0) {
                    o.count_any = 1;
                    i += 1;
                }
            } else if (strcasecmp(argv[i], "ASC") == 0) {
                if (sort_given)
                    return dbuf_error(reply, "syntax error"), 0;
                sort_given = 1;
                i += 1;
            } else if (strcasecmp(argv[i], "DESC") == 0) {
                if (sort_given)
                    return dbuf_error(reply, "syntax error"), 0;
                sort_given = 1;
                o.sort_desc = 1;
                i += 1;
            } else if (strcasecmp(argv[i], "STORE") == 0) {
                /* The _RO variants refuse STORE / STOREDIST, as in
                   Redis: they are read-only, so there is no
                   destination to write to. */
                if (read_only)
                    return dbuf_error(reply, "STORE and STOREDIST are not compatible with the read-only variant"), 0;
                if (o.store_key || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                o.store_key = argv[i + 1];
                o.store_dist = 0;
                i += 2;
            } else if (strcasecmp(argv[i], "STOREDIST") == 0) {
                if (read_only)
                    return dbuf_error(reply, "STORE and STOREDIST are not compatible with the read-only variant"), 0;
                if (o.store_key || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                o.store_key = argv[i + 1];
                o.store_dist = 1;
                i += 2;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        /* STORE / STOREDIST cannot be combined with the WITH*
           options, as in Redis — there is nothing to return. */
        if (o.store_key && (o.withdist || o.withcoord || o.withhash))
            return dbuf_error(reply, "STORE option is not compatible with WITHDIST, WITHCOORD and WITHHASH options"), 0;
        int t = store_type(g_store, argv[1]);
        if (t != 0 && t != 5)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (by_member) {
            double lon, lat;
            int rc = store_geopos(g_store, argv[1], argv[2], &lon, &lat);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == 0)
                return dbuf_error(reply, "could not decode requested zset member"), 0;
            o.clon = lon;
            o.clat = lat;
        }
        GeoSearchHit *hits = NULL;
        size_t n = 0;
        int rc = store_geosearch(g_store, argv[1], o.clon, o.clat,
                                 o.is_box, o.radius_m, o.width_m,
                                 o.height_m, o.sort_desc, o.count,
                                 o.count_any, &hits, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (o.store_key) {
            /* The destination is overwritten whatever it held, and
               its TTL is cleared with it, as in Redis; an empty
               result deletes it instead of leaving an empty set.
               The hits were collected before the delete, so the
               destination may be the source key itself. */
            int dest_exists = store_type(g_store, o.store_key) != 0;
            if (n == 0 && !dest_exists) {
                free(hits);
                dbuf_int(reply, 0);
                return 0;
            }
            store_del(g_store, o.store_key);
            for (size_t k = 0; k < n; k++) {
                double score = o.store_dist
                    ? hits[k].dist_m * o.unit_factor
                    : (double)hits[k].hash;
                long long zrc = store_zadd(g_store, o.store_key,
                                           hits[k].member, score);
                free(hits[k].member);
                if (zrc == -2) {
                    for (size_t j = k + 1; j < n; j++)
                        free(hits[j].member);
                    free(hits);
                    return dbuf_error(reply, "out of memory"), 0;
                }
            }
            free(hits);
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            dbuf_int(reply, (long long)n);
            /* A real write, so it is logged to the AOF, replicated,
               and invalidates a WATCH on the destination. */
            return 1;
        }
        int with_any = o.withcoord || o.withdist || o.withhash;
        dbuf_array_header(reply, (long long)n);
        for (size_t k = 0; k < n; k++) {
            if (!with_any) {
                dbuf_bulk(reply, hits[k].member, strlen(hits[k].member));
                free(hits[k].member);
                continue;
            }
            int elems = 1 + (o.withdist ? 1 : 0) + (o.withhash ? 1 : 0) +
                        (o.withcoord ? 1 : 0);
            dbuf_array_header(reply, elems);
            dbuf_bulk(reply, hits[k].member, strlen(hits[k].member));
            if (o.withdist) {
                char buf[64];
                snprintf(buf, sizeof(buf), "%.4f",
                         hits[k].dist_m * o.unit_factor);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            if (o.withhash)
                dbuf_int(reply, (long long)hits[k].hash);
            if (o.withcoord) {
                dbuf_array_header(reply, 2);
                char buf[32];
                format_score(buf, sizeof(buf), hits[k].lon);
                dbuf_bulk(reply, buf, strlen(buf));
                format_score(buf, sizeof(buf), hits[k].lat);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            free(hits[k].member);
        }
        free(hits);
        return 0;
    }
    if (strcasecmp(cmd, "XADD") == 0) {
        /* XADD key [MAXLEN [~] threshold [KEEPREF | DELREF |
           ACKED]] id field value [field value ...] */
        if (argc < 5)
            return dbuf_error(reply, "wrong number of arguments for 'xadd' command"), 0;
        int i = 2;
        long long maxlen = -1;
        int ref_mode = STREAM_TRIM_KEEPREF;
        if (strcasecmp(argv[i], "MAXLEN") == 0) {
            if (argc < 6)
                return dbuf_error(reply, "wrong number of arguments for 'xadd' command"), 0;
            i++;
            if (strcmp(argv[i], "~") == 0) {
                if (argc < 7)
                    return dbuf_error(reply, "wrong number of arguments for 'xadd' command"), 0;
                i++;
            }
            if (!parse_ll(argv[i], &maxlen) || maxlen < 0)
                return dbuf_error(reply, "invalid MAXLEN"), 0;
            i++;
            /* An optional ref option after the threshold, as in
               XTRIM: KEEPREF (the default) leaves trimmed entries
               in the groups' pending lists, DELREF drops them as
               they go, ACKED trims only entries no group still
               holds pending. A second one conflicts, as in XTRIM. */
            if (i < argc && (strcasecmp(argv[i], "KEEPREF") == 0 ||
                             strcasecmp(argv[i], "DELREF") == 0 ||
                             strcasecmp(argv[i], "ACKED") == 0)) {
                if (strcasecmp(argv[i], "DELREF") == 0)
                    ref_mode = STREAM_TRIM_DELREF;
                else if (strcasecmp(argv[i], "ACKED") == 0)
                    ref_mode = STREAM_TRIM_ACKED;
                i++;
                if (i < argc && (strcasecmp(argv[i], "KEEPREF") == 0 ||
                                 strcasecmp(argv[i], "DELREF") == 0 ||
                                 strcasecmp(argv[i], "ACKED") == 0))
                    return dbuf_error(reply, "syntax error"), 0;
            }
        }
        if (argc - i < 3 || ((argc - i) % 2) != 1)
            return dbuf_error(reply, "wrong number of arguments for 'xadd' command"), 0;
        char idbuf[48];
        int rc = store_xadd(g_store, argv[1], argv[i], argv + i + 1,
                            (argc - i - 1) / 2, maxlen, ref_mode, idbuf);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == -3)
            return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
        if (rc == -4)
            return dbuf_error(reply, "The ID specified in XADD is equal or smaller than the target stream top item"), 0;
        if (rc == -5)
            return dbuf_error(reply, "The ID specified in XADD must be greater than 0-0"), 0;
        /* Rewrite the ID in argv to the resolved one before the
           caller logs the command: an auto ("*") or partial ID must
           reach the AOF as the concrete ID it became, as in Redis,
           or a replay would resolve it again at a later time and the
           entry would come back with a different ID. The caller
           frees argv's elements, so the replacement is freed with
           them; when the strdup fails the original ID stays, and the
           replay only re-resolves an auto ID. (Replicas still
           receive the raw bytes, so a replica re-resolves "*" itself;
           the entry order and contents match, only the ms part of an
           auto ID can differ there.) */
        char *resolved = strdup(idbuf);
        if (resolved) {
            free(argv[i]);
            argv[i] = resolved;
        }
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_bulk(reply, idbuf, strlen(idbuf));
        /* A real write, so it is logged to the AOF, replicated,
           and invalidates a WATCH on the key. */
        return 1;
    }
    if (strcasecmp(cmd, "XTRIM") == 0) {
        /* XTRIM key MAXLEN [~ | =] threshold [KEEPREF | DELREF |
           ACKED] or XTRIM key MINID [~ | =] threshold [KEEPREF |
           DELREF | ACKED]: trim the oldest entries until at most
           threshold remain, or until every remaining entry has an
           ID at or above threshold, and answer how many were
           removed. KEEPREF (the default) leaves trimmed entries in
           the groups' pending lists, DELREF drops them from every
           pending list as they go, and ACKED trims only entries no
           group still holds pending, stopping at the first pending
           one. */
        if (argc < 4 || argc > 7)
            return dbuf_error(reply, "wrong number of arguments for 'xtrim' command"), 0;
        int by_minid;
        if (strcasecmp(argv[2], "MAXLEN") == 0)
            by_minid = 0;
        else if (strcasecmp(argv[2], "MINID") == 0)
            by_minid = 1;
        else
            return dbuf_error(reply, "syntax error"), 0;
        int i = 3;
        if (strcmp(argv[3], "~") == 0 || strcmp(argv[3], "=") == 0) {
            if (argc < 5)
                return dbuf_error(reply, "wrong number of arguments for 'xtrim' command"), 0;
            i = 4;
        }
        long long maxlen = -1;
        uint64_t min_ms = 0, min_seq = 0;
        if (by_minid) {
            if (stream_parse_bound(argv[i], 0, &min_ms, &min_seq) != 0)
                return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
        } else {
            if (!parse_ll(argv[i], &maxlen) || maxlen < 0)
                return dbuf_error(reply, "invalid MAXLEN"), 0;
        }
        i++;
        int ref_mode = STREAM_TRIM_KEEPREF;
        if (i < argc) {
            if (strcasecmp(argv[i], "KEEPREF") == 0)
                ref_mode = STREAM_TRIM_KEEPREF;
            else if (strcasecmp(argv[i], "DELREF") == 0)
                ref_mode = STREAM_TRIM_DELREF;
            else if (strcasecmp(argv[i], "ACKED") == 0)
                ref_mode = STREAM_TRIM_ACKED;
            else
                return dbuf_error(reply, "syntax error"), 0;
            i++;
        }
        if (i != argc)
            return dbuf_error(reply, "syntax error"), 0;
        long long trimmed = 0;
        int rc = store_xtrim(g_store, argv[1], by_minid, maxlen,
                             min_ms, min_seq, ref_mode, &trimmed);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, trimmed);
        if (trimmed == 0) return 0;
        /* A real trim, so it is logged to the AOF, replicated,
           and invalidates a WATCH on the key. */
        return 1;
    }
    if (strcasecmp(cmd, "XRANGE") == 0) {
        /* XRANGE key start end [COUNT count]: the entries whose IDs
           fall in [start, end], each as [id, [field, value, ...]].
           Bounds are "-" / "+" / "ms" / "ms-seq"; a bare ms covers
           the whole millisecond. A read, so nothing is logged or
           replicated, and it is safe to run on a replica. */
        if (argc < 4)
            return dbuf_error(reply, "wrong number of arguments for 'xrange' command"), 0;
        uint64_t start_ms, start_seq, end_ms, end_seq;
        if (stream_parse_bound(argv[2], 0, &start_ms, &start_seq) != 0 ||
            stream_parse_bound(argv[3], 1, &end_ms, &end_seq) != 0)
            return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
        long long count = -1;
        int i = 4;
        while (i < argc) {
            if (strcasecmp(argv[i], "COUNT") == 0) {
                if (i + 1 >= argc)
                    return dbuf_error(reply, "wrong number of arguments for 'xrange' command"), 0;
                if (!parse_ll(argv[i + 1], &count) || count < 0)
                    return dbuf_error(reply, "COUNT must be a positive integer"), 0;
                i += 2;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        StreamEntry *entries = NULL;
        size_t n = 0;
        int rc = store_xrange(g_store, argv[1], start_ms, start_seq,
                              end_ms, end_seq, count, &entries, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2) {
            stream_entries_free(entries, n);
            return dbuf_error(reply, "out of memory"), 0;
        }
        dbuf_array_header(reply, (long long)n);
        for (size_t k = 0; k < n; k++) {
            char idbuf[48];
            snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                     (unsigned long long)entries[k].ms,
                     (unsigned long long)entries[k].seq);
            dbuf_array_header(reply, 2);
            dbuf_bulk(reply, idbuf, strlen(idbuf));
            dbuf_array_header(reply, (long long)(entries[k].nfields * 2));
            for (size_t f = 0; f < entries[k].nfields; f++) {
                dbuf_bulk(reply, entries[k].fields[f],
                          strlen(entries[k].fields[f]));
                dbuf_bulk(reply, entries[k].values[f],
                          strlen(entries[k].values[f]));
            }
        }
        stream_entries_free(entries, n);
        return 0;
    }
    if (strcasecmp(cmd, "XREVRANGE") == 0) {
        /* XREVRANGE key end start [COUNT count]: the entries whose
           IDs fall in [start, end], in reverse ID order (highest
           first), each as [id, [field, value, ...]]. The bounds
           are given end-first, as in Redis, and parsed the same
           way as XRANGE's ("-" / "+" / "ms" / "ms-seq"; a bare ms
           covers the whole millisecond). COUNT takes the highest
           IDs first. A read, so nothing is logged or replicated,
           and it is safe to run on a replica. */
        if (argc < 4)
            return dbuf_error(reply, "wrong number of arguments for 'xrevrange' command"), 0;
        uint64_t start_ms, start_seq, end_ms, end_seq;
        if (stream_parse_bound(argv[2], 1, &end_ms, &end_seq) != 0 ||
            stream_parse_bound(argv[3], 0, &start_ms, &start_seq) != 0)
            return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
        long long count = -1;
        int i = 4;
        while (i < argc) {
            if (strcasecmp(argv[i], "COUNT") == 0) {
                if (i + 1 >= argc)
                    return dbuf_error(reply, "wrong number of arguments for 'xrevrange' command"), 0;
                if (!parse_ll(argv[i + 1], &count) || count < 0)
                    return dbuf_error(reply, "COUNT must be a positive integer"), 0;
                i += 2;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        StreamEntry *entries = NULL;
        size_t n = 0;
        int rc = store_xrevrange(g_store, argv[1], start_ms, start_seq,
                                 end_ms, end_seq, count, &entries, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2) {
            stream_entries_free(entries, n);
            return dbuf_error(reply, "out of memory"), 0;
        }
        dbuf_array_header(reply, (long long)n);
        for (size_t k = 0; k < n; k++) {
            char idbuf[48];
            snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                     (unsigned long long)entries[k].ms,
                     (unsigned long long)entries[k].seq);
            dbuf_array_header(reply, 2);
            dbuf_bulk(reply, idbuf, strlen(idbuf));
            dbuf_array_header(reply, (long long)(entries[k].nfields * 2));
            for (size_t f = 0; f < entries[k].nfields; f++) {
                dbuf_bulk(reply, entries[k].fields[f],
                          strlen(entries[k].fields[f]));
                dbuf_bulk(reply, entries[k].values[f],
                          strlen(entries[k].values[f]));
            }
        }
        stream_entries_free(entries, n);
        return 0;
    }
    if (strcasecmp(cmd, "XLEN") == 0) {
        if (argc != 2)
            return dbuf_error(reply, "wrong number of arguments for 'xlen' command"), 0;
        long long len = store_xlen(g_store, argv[1]);
        if (len < 0)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, len);
        return 0;
    }
    if (strcasecmp(cmd, "XREAD") == 0) {
        /* XREAD [COUNT count] [BLOCK ms] STREAMS key ... id ...:
           the entries after each ID, one [key, entries] element
           per stream that has any. A read, so nothing is logged or
           replicated, and it is safe to run on a replica. BLOCK
           cannot run here: dispatch has no client to park, so a
           BLOCK that reaches it (only via a queued MULTI command,
           which the caller refuses at queue time) is an error, and
           the live path handles BLOCK in handle_xread instead. */
        if (argc < 2)
            return dbuf_error(reply, "wrong number of arguments for 'xread' command"), 0;
        XReadArgs a;
        if (xread_parse(argv, argc, &a, reply) != 0) return 0;
        if (a.block_ms >= 0) {
            xread_args_free(&a);
            return dbuf_error(reply, "BLOCK is not allowed in MULTI/EXEC"), 0;
        }
        int rc = xread_collect(reply, &a);
        xread_args_free(&a);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        return 0;
    }
    if (strcasecmp(cmd, "XGROUP") == 0) {
        /* XGROUP CREATE key group id [MKSTREAM]: make a consumer
           group on a stream. The id is "$" (the top ID at creation,
           so only entries added later are delivered), "0" (from
           the beginning) or an explicit ms-seq; MKSTREAM creates
           the stream empty when it is missing. XGROUP SETID key
           group id [ENTRIESREAD entries-read] moves an existing
           group's last-delivered ID ("$" for the top ID, or an
           explicit ms-seq), so the next ">" read delivers what
           comes after it; the pending list is untouched. The
           optional ENTRIESREAD sets the group's entries-read
           counter (a non-negative integer) as well, so a group
           rebuilt from a snapshot or a replica can be given the
           count it had; without it the counter is unchanged, and
           a group that never read still reports nil. XGROUP
           DESTROY key group drops a
           whole group — cursor, consumers and pending list — and
           answers 1, or 0 when there was no such group; the
           stream and its entries survive. XGROUP DELCONSUMER key
           group consumer drops one consumer and, with it, the
           pending entries it held (as in real Redis they become
           unclaimable, so claim or acknowledge them first), and
           answers how many pending entries the consumer had, or
           0 when there was no such consumer. XGROUP CREATECONSUMER
           key group consumer creates a consumer on a group before
           it ever reads (a consumer otherwise comes into being
           only when it first reads) and answers 1, or 0 when the
           consumer already existed. Other subcommands are
           an error. A real write, so it is logged to the AOF
           and replicated, which is also how a group survives a
           restart (groups ride in RDB snapshots since 0.71.0, as
           well as in the AOF); the entries-read counter rides
           along in version 5 snapshots, and a SETID that sets it
           is logged with the full command, so a replay restores
           it too. A SETID that changes neither the cursor nor
           the counter changes nothing, so it is not logged, and
           neither is a DESTROY of a group that does not
           exist. */
        if (argc < 2)
            return dbuf_error(reply, "wrong number of arguments for 'xgroup' command"), 0;
        if (strcasecmp(argv[1], "CREATE") == 0) {
            if (argc < 5 || argc > 6)
                return dbuf_error(reply, "wrong number of arguments for 'xgroup' command"), 0;
            int mkstream = 0;
            if (argc == 6) {
                if (strcasecmp(argv[5], "MKSTREAM") != 0)
                    return dbuf_error(reply, "syntax error"), 0;
                mkstream = 1;
            }
            uint64_t ms, seq;
            if (strcmp(argv[4], "$") == 0) {
                if (store_stream_top(g_store, argv[2], &ms, &seq) != 0)
                    return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            } else if (stream_parse_bound(argv[4], 0, &ms, &seq) != 0) {
                return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
            }
            int rc = store_xgroup_create(g_store, argv[2], argv[3], ms, seq, mkstream);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == -2)
                return dbuf_error(reply, "out of memory"), 0;
            if (rc == -3)
                return dbuf_error(reply, "BUSYGROUP Consumer Group name already exists"), 0;
            if (rc == -4)
                return dbuf_error(reply, "The XGROUP subcommand requires the key to exist. Use MKSTREAM to create the stream."), 0;
            dbuf_simple(reply, "OK");
            return 1;
        }
        if (strcasecmp(argv[1], "SETID") == 0) {
            if (argc != 5 && argc != 7)
                return dbuf_error(reply, "wrong number of arguments for 'xgroup' command"), 0;
            long long entries_read = -1;
            if (argc == 7) {
                if (strcasecmp(argv[5], "ENTRIESREAD") != 0)
                    return dbuf_error(reply, "syntax error"), 0;
                if (!parse_ll(argv[6], &entries_read))
                    return dbuf_error(reply, "value is not an integer or out of range"), 0;
                if (entries_read < 0)
                    return dbuf_error(reply, "entries-read must be >= 0"), 0;
            }
            uint64_t ms, seq;
            if (strcmp(argv[4], "$") == 0) {
                if (store_stream_top(g_store, argv[2], &ms, &seq) != 0)
                    return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            } else if (stream_parse_bound(argv[4], 0, &ms, &seq) != 0) {
                return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
            }
            int rc = store_xgroup_setid(g_store, argv[2], argv[3], ms, seq, entries_read);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == -3) {
                dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n", argv[2], argv[3]);
                return 0;
            }
            dbuf_simple(reply, "OK");
            return rc; /* 1 when the cursor or the counter changed, 0 when neither did */
        }
        if (strcasecmp(argv[1], "DESTROY") == 0) {
            if (argc != 4)
                return dbuf_error(reply, "wrong number of arguments for 'xgroup' command"), 0;
            int rc = store_xgroup_destroy(g_store, argv[2], argv[3]);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == -3) {
                dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n", argv[2], argv[3]);
                return 0;
            }
            dbuf_putf(reply, ":%d\r\n", rc);
            return rc; /* 1 when a group was destroyed, 0 when there was none */
        }
        if (strcasecmp(argv[1], "DELCONSUMER") == 0) {
            if (argc != 5)
                return dbuf_error(reply, "wrong number of arguments for 'xgroup' command"), 0;
            long long rc = store_xgroup_delconsumer(g_store, argv[2], argv[3], argv[4]);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == -3) {
                dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n", argv[2], argv[3]);
                return 0;
            }
            if (rc == -4) {
                /* No such consumer: the answer is 0, and nothing
                   changed, so it is not logged. */
                dbuf_putf(reply, ":0\r\n");
                return 0;
            }
            dbuf_putf(reply, ":%lld\r\n", rc);
            return 1; /* a consumer was deleted, even with no pending entries */
        }
        if (strcasecmp(argv[1], "CREATECONSUMER") == 0) {
            if (argc != 5)
                return dbuf_error(reply, "wrong number of arguments for 'xgroup' command"), 0;
            int rc = store_xgroup_createconsumer(g_store, argv[2], argv[3], argv[4]);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == -2)
                return dbuf_error(reply, "out of memory"), 0;
            if (rc == -3) {
                dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n", argv[2], argv[3]);
                return 0;
            }
            dbuf_putf(reply, ":%d\r\n", rc);
            return rc; /* 1 when a consumer was created, 0 when it already existed */
        }
        return dbuf_error(reply, "Unknown subcommand or wrong number of arguments for 'xgroup'"), 0;
    }
    if (strcasecmp(cmd, "XREADGROUP") == 0) {
        /* XREADGROUP GROUP group consumer [COUNT count] [BLOCK ms]
           STREAMS key ... id ...: read a stream as a consumer of a
           group. ">" delivers the entries after the group's cursor,
           records them in the group's pending list and advances the
           cursor; an explicit ID returns the group's pending entries
           for this consumer after that ID, without changing delivery
           state. "$" is not valid here. The reply is shaped like
           XREAD's: one [key, entries] element per stream that has
           any. A `>` read that delivers entries changes state, so
           it is logged to the AOF and replicated like a write; a
           read that delivers nothing, or a pending-only read, is
           not. BLOCK reaches dispatch only from the replica link or
           an AOF replay (the live path routes around dispatch, and
           MULTI refuses BLOCK at queue time), where there is no
           client to park: it reads once, at once. */
        XReadGroupArgs a;
        if (xreadgroup_parse(argv, argc, &a, reply) != 0) return 0;
        int changed = 0;
        int rc = xreadgroup_collect(reply, &a, &changed);
        xreadgroup_args_free(&a);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == -3) return 0; /* NOGROUP error already in the reply */
        return changed ? 1 : 0;
    }
    if (strcasecmp(cmd, "XACK") == 0) {
        /* XACK key group id [id ...]: drop entries from a group's
           pending list, answering how many were dropped. */
        if (argc < 4)
            return dbuf_error(reply, "wrong number of arguments for 'xack' command"), 0;
        size_t n = (size_t)(argc - 3);
        uint64_t *ms = malloc(n * sizeof(uint64_t));
        uint64_t *seq = malloc(n * sizeof(uint64_t));
        if (!ms || !seq) {
            free(ms);
            free(seq);
            return dbuf_error(reply, "out of memory"), 0;
        }
        for (size_t k = 0; k < n; k++) {
            if (stream_parse_bound(argv[3 + (int)k], 0, &ms[k], &seq[k]) != 0) {
                free(ms);
                free(seq);
                return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
            }
        }
        long long removed = store_xack(g_store, argv[1], argv[2], ms, seq, n);
        free(ms);
        free(seq);
        if (removed == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (removed == -3) {
            dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n", argv[1], argv[2]);
            return 0;
        }
        dbuf_int(reply, removed);
        return removed > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "XDEL") == 0) {
        /* XDEL key id [id ...]: delete entries from a stream,
           answering how many were deleted. IDs are "ms-seq", a
           bare ms (the whole millisecond: "ms-0"), "-" (0-0) or
           "+" (the maximum ID), as in XRANGE's bounds; ">" is
           not a stream ID and is an error, as in Redis. A
           missing key deletes nothing, and an ID that is not in
           the stream — or one an earlier ID in the same call
           already deleted — counts for nothing. A real delete is
           logged to the AOF and replicated, and invalidates a
           WATCH on the key. */
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'xdel' command"), 0;
        size_t n = (size_t)(argc - 2);
        uint64_t *ms = malloc(n * sizeof(uint64_t));
        uint64_t *seq = malloc(n * sizeof(uint64_t));
        if (!ms || !seq) {
            free(ms);
            free(seq);
            return dbuf_error(reply, "out of memory"), 0;
        }
        for (size_t k = 0; k < n; k++) {
            if (stream_parse_bound(argv[2 + (int)k], 0, &ms[k], &seq[k]) != 0) {
                free(ms);
                free(seq);
                return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
            }
        }
        long long deleted = store_xdel(g_store, argv[1], ms, seq, n);
        free(ms);
        free(seq);
        if (deleted == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, deleted);
        return deleted > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "XCLAIM") == 0) {
        /* XCLAIM key group consumer min-idle-time id [id ...]
           [IDLE ms] [TIME ms-unix-time] [RETRYCOUNT count] [FORCE]
           [JUSTID]: take over pending entries for another consumer,
           usually because the consumer that held them died. An
           entry is claimed when it has been idle at least
           min-idle-time since its last delivery; FORCE claims it
           even when it has not been idle that long, and also claims
           entries that are in the stream but not pending at all
           (creating a PEL entry for them). The claimed entry is
           moved to this consumer, its delivery time is set to now
           (or to IDLE ms ago, or to the absolute TIME given) and
           its delivery count is bumped (or set by RETRYCOUNT).
           JUSTID answers only the IDs. IDs that are not in the
           stream, are not idle enough, or are not pending (without
           FORCE) are left out of the reply, where Redis answers nil
           for them. A claim changes delivery state, so a real claim
           is logged to the AOF and replicated like a write (an AOF
           replay re-claims, so delivery counts go up by one per
           replay, as with XREADGROUP). */
        if (argc < 6)
            return dbuf_error(reply, "wrong number of arguments for 'xclaim' command"), 0;
        long long min_idle = 0;
        if (!parse_ll(argv[4], &min_idle) || min_idle < 0)
            return dbuf_error(reply, "Invalid min-idle-time"), 0;
        /* IDs run until the first option keyword; at least one ID
           is required. */
        size_t nids = 0;
        int seen_idle = 0, seen_time = 0, seen_retry = 0;
        int force = 0, justid = 0;
        long long idle_ms = -1, time_ms = -1, retrycount = -1;
        size_t i = 5;
        while (i < (size_t)argc) {
            if (strcasecmp(argv[i], "IDLE") == 0 ||
                strcasecmp(argv[i], "TIME") == 0 ||
                strcasecmp(argv[i], "RETRYCOUNT") == 0 ||
                strcasecmp(argv[i], "FORCE") == 0 ||
                strcasecmp(argv[i], "JUSTID") == 0)
                break;
            nids++;
            i++;
        }
        if (nids == 0)
            return dbuf_error(reply, "wrong number of arguments for 'xclaim' command"), 0;
        uint64_t *ms = malloc(nids * sizeof(uint64_t));
        uint64_t *seq = malloc(nids * sizeof(uint64_t));
        if (!ms || !seq) {
            free(ms);
            free(seq);
            return dbuf_error(reply, "out of memory"), 0;
        }
        for (size_t k = 0; k < nids; k++) {
            if (stream_parse_bound(argv[5 + (int)k], 0, &ms[k], &seq[k]) != 0) {
                free(ms);
                free(seq);
                return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
            }
        }
        while (i < (size_t)argc) {
            if (strcasecmp(argv[i], "IDLE") == 0) {
                if (seen_idle || i + 1 >= (size_t)argc ||
                    !parse_ll(argv[i + 1], &idle_ms) || idle_ms < 0) {
                    free(ms);
                    free(seq);
                    return dbuf_error(reply, "syntax error"), 0;
                }
                seen_idle = 1;
                i += 2;
            } else if (strcasecmp(argv[i], "TIME") == 0) {
                if (seen_time || i + 1 >= (size_t)argc ||
                    !parse_ll(argv[i + 1], &time_ms) || time_ms < 0) {
                    free(ms);
                    free(seq);
                    return dbuf_error(reply, "syntax error"), 0;
                }
                seen_time = 1;
                i += 2;
            } else if (strcasecmp(argv[i], "RETRYCOUNT") == 0) {
                if (seen_retry || i + 1 >= (size_t)argc ||
                    !parse_ll(argv[i + 1], &retrycount) || retrycount < 0) {
                    free(ms);
                    free(seq);
                    return dbuf_error(reply, "syntax error"), 0;
                }
                seen_retry = 1;
                i += 2;
            } else if (strcasecmp(argv[i], "FORCE") == 0) {
                force = 1;
                i++;
            } else if (strcasecmp(argv[i], "JUSTID") == 0) {
                justid = 1;
                i++;
            } else {
                free(ms);
                free(seq);
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        if (seen_idle && seen_time) {
            free(ms);
            free(seq);
            return dbuf_error(reply, "IDLE and TIME cannot be used at the same time"), 0;
        }
        long long delivery_time = now_ms();
        if (seen_time) delivery_time = time_ms;
        else if (seen_idle) delivery_time = now_ms() - idle_ms;
        StreamEntry *entries = NULL;
        size_t nclaimed = 0;
        int rc = store_xclaim(g_store, argv[1], argv[2], argv[3],
                              min_idle, ms, seq, nids, force, retrycount,
                              delivery_time, &entries, &nclaimed);
        free(ms);
        free(seq);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == -3) {
            dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n", argv[1], argv[2]);
            return 0;
        }
        dbuf_array_header(reply, (long long)nclaimed);
        for (size_t k = 0; k < nclaimed; k++) {
            char idbuf[48];
            snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                     (unsigned long long)entries[k].ms,
                     (unsigned long long)entries[k].seq);
            if (justid) {
                dbuf_bulk(reply, idbuf, strlen(idbuf));
                continue;
            }
            dbuf_array_header(reply, 2);
            dbuf_bulk(reply, idbuf, strlen(idbuf));
            dbuf_array_header(reply, (long long)(entries[k].nfields * 2));
            for (size_t f = 0; f < entries[k].nfields; f++) {
                dbuf_bulk(reply, entries[k].fields[f],
                          strlen(entries[k].fields[f]));
                dbuf_bulk(reply, entries[k].values[f],
                          strlen(entries[k].values[f]));
            }
        }
        stream_entries_free(entries, nclaimed);
        return nclaimed > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "XAUTOCLAIM") == 0) {
        /* XAUTOCLAIM key group consumer min-idle-time start
           [COUNT count] [JUSTID]: sweep a group's pending list
           from `start`, claiming for this consumer the entries
           idle longer than min-idle-time, up to COUNT of them
           (default 100, at most COUNT * 10 pending entries
           examined), and dropping pending entries whose stream
           entry is gone, as in Redis. The reply is [next-start,
           claimed, deleted]: next-start is the first pending
           entry the sweep did not reach, or 0-0 when it walked
           to the end of the PEL — pass it back as `start` to
           continue the scan, and run the scan again from 0-0
           later to pick up entries that were not idle yet.
           JUSTID answers only the claimed IDs and leaves their
           delivery counts alone. A real claim, or a dropped
           deleted entry, is logged to the AOF and replicated
           like a write. */
        if (argc < 6)
            return dbuf_error(reply, "wrong number of arguments for 'xautoclaim' command"), 0;
        long long min_idle = 0;
        if (!parse_ll(argv[4], &min_idle) || min_idle < 0)
            return dbuf_error(reply, "Invalid min-idle-time"), 0;
        uint64_t start_ms, start_seq;
        if (stream_parse_bound(argv[5], 0, &start_ms, &start_seq) != 0)
            return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
        long long count = 100;
        int justid = 0;
        size_t i = 6;
        while (i < (size_t)argc) {
            if (strcasecmp(argv[i], "COUNT") == 0) {
                if (i + 1 >= (size_t)argc ||
                    !parse_ll(argv[i + 1], &count) || count < 1)
                    return dbuf_error(reply, "COUNT must be a positive integer"), 0;
                i += 2;
            } else if (strcasecmp(argv[i], "JUSTID") == 0) {
                justid = 1;
                i++;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        StreamEntry *entries = NULL;
        size_t nclaimed = 0;
        uint64_t *dms = NULL, *dseq = NULL;
        size_t ndeleted = 0;
        uint64_t next_ms = 0, next_seq = 0;
        int rc = store_xautoclaim(g_store, argv[1], argv[2], argv[3],
                                  min_idle, start_ms, start_seq, count,
                                  justid, &entries, &nclaimed,
                                  &dms, &dseq, &ndeleted,
                                  &next_ms, &next_seq);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2) {
            stream_entries_free(entries, nclaimed);
            free(dms);
            free(dseq);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (rc == -3) {
            dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n", argv[1], argv[2]);
            return 0;
        }
        char nextbuf[48];
        snprintf(nextbuf, sizeof(nextbuf), "%llu-%llu",
                 (unsigned long long)next_ms, (unsigned long long)next_seq);
        dbuf_array_header(reply, 3);
        dbuf_bulk(reply, nextbuf, strlen(nextbuf));
        dbuf_array_header(reply, (long long)nclaimed);
        for (size_t k = 0; k < nclaimed; k++) {
            char idbuf[48];
            snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                     (unsigned long long)entries[k].ms,
                     (unsigned long long)entries[k].seq);
            if (justid) {
                dbuf_bulk(reply, idbuf, strlen(idbuf));
                continue;
            }
            dbuf_array_header(reply, 2);
            dbuf_bulk(reply, idbuf, strlen(idbuf));
            dbuf_array_header(reply, (long long)(entries[k].nfields * 2));
            for (size_t f = 0; f < entries[k].nfields; f++) {
                dbuf_bulk(reply, entries[k].fields[f],
                          strlen(entries[k].fields[f]));
                dbuf_bulk(reply, entries[k].values[f],
                          strlen(entries[k].values[f]));
            }
        }
        dbuf_array_header(reply, (long long)ndeleted);
        for (size_t k = 0; k < ndeleted; k++) {
            char idbuf[48];
            snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                     (unsigned long long)dms[k], (unsigned long long)dseq[k]);
            dbuf_bulk(reply, idbuf, strlen(idbuf));
        }
        stream_entries_free(entries, nclaimed);
        free(dms);
        free(dseq);
        return (nclaimed > 0 || ndeleted > 0) ? 1 : 0;
    }
    if (strcasecmp(cmd, "XPENDING") == 0) {
        /* XPENDING key group: the summary — how many entries are
           pending, the lowest and highest pending IDs, and a
           per-consumer count. XPENDING key group start end count
           [consumer]: the pending entries in that ID range, each
           as [id, consumer, idle-ms, deliveries], optionally only
           the ones delivered to one consumer. Read-only, so
           nothing is logged or replicated, and it is safe to run
           on a replica. */
        if (argc != 3 && argc != 6 && argc != 7)
            return dbuf_error(reply, "wrong number of arguments for 'xpending' command"), 0;
        if (argc == 3) {
            long long total = 0;
            uint64_t min_ms = 0, min_seq = 0, max_ms = 0, max_seq = 0;
            StreamConsumerCount *counts = NULL;
            size_t ncounts = 0;
            int rc = store_xpending_summary(g_store, argv[1], argv[2],
                                            &total, &min_ms, &min_seq,
                                            &max_ms, &max_seq,
                                            &counts, &ncounts);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == -2)
                return dbuf_error(reply, "out of memory"), 0;
            if (rc == -3) {
                dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n", argv[1], argv[2]);
                return 0;
            }
            dbuf_array_header(reply, 4);
            dbuf_int(reply, total);
            if (total > 0) {
                char idbuf[48];
                snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                         (unsigned long long)min_ms,
                         (unsigned long long)min_seq);
                dbuf_bulk(reply, idbuf, strlen(idbuf));
                snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                         (unsigned long long)max_ms,
                         (unsigned long long)max_seq);
                dbuf_bulk(reply, idbuf, strlen(idbuf));
            } else {
                dbuf_null(reply);
                dbuf_null(reply);
            }
            dbuf_array_header(reply, (long long)ncounts);
            for (size_t k = 0; k < ncounts; k++) {
                dbuf_array_header(reply, 2);
                dbuf_bulk(reply, counts[k].consumer,
                          strlen(counts[k].consumer));
                dbuf_int(reply, counts[k].count);
            }
            stream_consumer_counts_free(counts, ncounts);
            return 0;
        }
        uint64_t start_ms, start_seq, end_ms, end_seq;
        if (stream_parse_bound(argv[3], 0, &start_ms, &start_seq) != 0 ||
            stream_parse_bound(argv[4], 1, &end_ms, &end_seq) != 0)
            return dbuf_error(reply, "Invalid stream ID specified as stream command argument"), 0;
        long long count = 0;
        if (!parse_ll(argv[5], &count) || count < 1)
            return dbuf_error(reply, "COUNT must be a positive integer"), 0;
        const char *consumer = argc == 7 ? argv[6] : NULL;
        StreamPendingInfo *infos = NULL;
        size_t n = 0;
        int rc = store_xpending_range(g_store, argv[1], argv[2],
                                      start_ms, start_seq, end_ms, end_seq,
                                      count, consumer, &infos, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == -3) {
            dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n", argv[1], argv[2]);
            return 0;
        }
        dbuf_array_header(reply, (long long)n);
        for (size_t k = 0; k < n; k++) {
            char idbuf[48];
            snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                     (unsigned long long)infos[k].ms,
                     (unsigned long long)infos[k].seq);
            dbuf_array_header(reply, 4);
            dbuf_bulk(reply, idbuf, strlen(idbuf));
            dbuf_bulk(reply, infos[k].consumer, strlen(infos[k].consumer));
            dbuf_int(reply, infos[k].idle_ms);
            dbuf_int(reply, infos[k].delivery_count);
        }
        stream_pending_info_free(infos, n);
        return 0;
    }
    if (strcasecmp(cmd, "XINFO") == 0) {
        /* XINFO STREAM key: the stream at a glance — its length,
           last-generated ID, the highest ID trimmed away by
           MAXLEN (0-0 when nothing was trimmed), how many entries
           were ever added, how many consumer groups it has, and
           its first and last entries (nil when it is empty).
           XINFO GROUPS key: one entry per consumer group, in
           creation order, each as a flat [name, consumers,
           pending, last-delivered-id, entries-read] array —
           `entries-read` is how many new entries the group has
           read (a pending re-read does not count) and is nil for
           a group that has never read, as in Redis 7.0. XINFO
           CONSUMERS key group: one entry per consumer, in the
           order the consumers first read (or were created), each
           as a flat [name, pending, idle, inactive] array —
           RESP2 has no map type, so maps come back as flat
           key/value arrays, as in real Redis. `idle` is the ms
           since the consumer last attempted to interact (an
           XREADGROUP or XCLAIM), `inactive` the ms since it last
           successfully read (an XREADGROUP that delivered
           entries). A stream here is a flat array, not a radix
           tree, so there are no radix-tree-keys/nodes fields to
           report, as real Redis has. STREAM errors on a missing
           key, as in real Redis; GROUPS answers an empty array
           for one. All three are read-only, so nothing is logged
           or replicated, and they are safe to run on a replica. */
        if (argc < 2 || argc > 4)
            return dbuf_error(reply, "wrong number of arguments for 'xinfo' command"), 0;
        if (strcasecmp(argv[1], "HELP") == 0) {
            if (argc != 2)
                return dbuf_error(reply, "wrong number of arguments for 'xinfo' command"), 0;
            const char *lines[] = {
                "XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
                "CONSUMERS <key> <group>",
                "GROUPS <key>",
                "STREAM <key>",
                "HELP",
            };
            dbuf_array_header(reply, 5);
            for (int i = 0; i < 5; i++)
                dbuf_bulk(reply, lines[i], strlen(lines[i]));
            return 0;
        }
        if (strcasecmp(argv[1], "STREAM") == 0) {
            if (argc != 3)
                return dbuf_error(reply, "wrong number of arguments for 'xinfo' command"), 0;
            StreamInfo info;
            int rc = store_xinfo_stream(g_store, argv[2], &info);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == -2)
                return dbuf_error(reply, "out of memory"), 0;
            if (rc == -3) {
                dbuf_putf(reply, "-ERR no such key '%s'\r\n", argv[2]);
                return 0;
            }
            char idbuf[48];
            dbuf_array_header(reply, 14);
            dbuf_bulk(reply, "length", 6);
            dbuf_int(reply, info.length);
            dbuf_bulk(reply, "last-generated-id", 17);
            snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                     (unsigned long long)info.last_ms,
                     (unsigned long long)info.last_seq);
            dbuf_bulk(reply, idbuf, strlen(idbuf));
            dbuf_bulk(reply, "max-deleted-entry-id", 20);
            snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                     (unsigned long long)info.max_del_ms,
                     (unsigned long long)info.max_del_seq);
            dbuf_bulk(reply, idbuf, strlen(idbuf));
            dbuf_bulk(reply, "entries-added", 13);
            dbuf_int(reply, (long long)info.entries_added);
            dbuf_bulk(reply, "groups", 6);
            dbuf_int(reply, info.ngroups);
            dbuf_bulk(reply, "first-entry", 11);
            if (info.length > 0) dbuf_stream_entry(reply, &info.first);
            else dbuf_null(reply);
            dbuf_bulk(reply, "last-entry", 10);
            if (info.length > 0) dbuf_stream_entry(reply, &info.last);
            else dbuf_null(reply);
            stream_info_free(&info);
            return 0;
        }
        if (strcasecmp(argv[1], "GROUPS") == 0) {
            if (argc != 3)
                return dbuf_error(reply, "wrong number of arguments for 'xinfo' command"), 0;
            StreamGroupInfo *infos = NULL;
            size_t n = 0;
            int rc = store_xinfo_groups(g_store, argv[2], &infos, &n);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == -2)
                return dbuf_error(reply, "out of memory"), 0;
            dbuf_array_header(reply, (long long)n);
            for (size_t k = 0; k < n; k++) {
                char idbuf[48];
                dbuf_array_header(reply, 10);
                dbuf_bulk(reply, "name", 4);
                dbuf_bulk(reply, infos[k].name, strlen(infos[k].name));
                dbuf_bulk(reply, "consumers", 9);
                dbuf_int(reply, infos[k].consumers);
                dbuf_bulk(reply, "pending", 7);
                dbuf_int(reply, infos[k].pending);
                dbuf_bulk(reply, "last-delivered-id", 17);
                snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                         (unsigned long long)infos[k].last_ms,
                         (unsigned long long)infos[k].last_seq);
                dbuf_bulk(reply, idbuf, strlen(idbuf));
                dbuf_bulk(reply, "entries-read", 12);
                if (infos[k].entries_read < 0) dbuf_null(reply);
                else dbuf_int(reply, infos[k].entries_read);
            }
            stream_group_info_free(infos, n);
            return 0;
        }
        if (strcasecmp(argv[1], "CONSUMERS") != 0) {
            dbuf_putf(reply, "-ERR unknown subcommand '%s'. Try XINFO HELP.\r\n", argv[1]);
            return 0;
        }
        if (argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'xinfo' command"), 0;
        StreamConsumerInfo *infos = NULL;
        size_t n = 0;
        int rc = store_xinfo_consumers(g_store, argv[2], argv[3],
                                       &infos, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == -3) {
            dbuf_putf(reply, "-ERR NOGROUP No such key '%s' or consumer group '%s'\r\n", argv[2], argv[3]);
            return 0;
        }
        dbuf_array_header(reply, (long long)n);
        for (size_t k = 0; k < n; k++) {
            dbuf_array_header(reply, 8);
            dbuf_bulk(reply, "name", 4);
            dbuf_bulk(reply, infos[k].consumer, strlen(infos[k].consumer));
            dbuf_bulk(reply, "pending", 7);
            dbuf_int(reply, infos[k].pending);
            dbuf_bulk(reply, "idle", 4);
            dbuf_int(reply, infos[k].idle_ms);
            dbuf_bulk(reply, "inactive", 8);
            dbuf_int(reply, infos[k].inactive_ms);
        }
        stream_consumer_info_free(infos, n);
        return 0;
    }
    if (strcasecmp(cmd, "HSET") == 0 || strcasecmp(cmd, "HMSET") == 0) {
        /* HMSET is HSET's deprecated twin (deprecated since Redis
           4.0, when HSET grew multiple field/value pairs): same
           writes, but it answers OK instead of the new-field count,
           and a dangling field with no value is a syntax error
           rather than a wrong-argument count, as in Redis. */
        int hmset = strcasecmp(cmd, "HMSET") == 0;
        if (argc < 4)
            return dbuf_error(reply, hmset
                ? "wrong number of arguments for 'hmset' command"
                : "wrong number of arguments for 'hset' command"), 0;
        if ((argc % 2) != 0)
            return dbuf_error(reply, hmset
                ? "syntax error"
                : "wrong number of arguments for 'hset' command"), 0;
        long long added = 0;
        for (int i = 2; i < argc; i += 2) {
            long long rc = store_hset(g_store, argv[1], argv[i], argv[i + 1]);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == -2)
                return dbuf_error(reply, "out of memory"), 0;
            added += rc;
        }
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        if (hmset) dbuf_simple(reply, "OK");
        else dbuf_int(reply, added);
        /* Log even when every field already existed: an update still
           changes state and must reach the AOF. HMSET is logged and
           replicated under its own name; replay and replicas run
           this same handler. */
        return 1;
    }
    if (strcasecmp(cmd, "HGET") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'hget' command"), 0;
        int t = store_type(g_store, argv[1]);
        if (t != 0 && t != 4)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        char *v = store_hget(g_store, argv[1], argv[2]);
        if (!v) return dbuf_null(reply), 0;
        dbuf_bulk(reply, v, strlen(v));
        free(v);
        return 0;
    }
    if (strcasecmp(cmd, "HDEL") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'hdel' command"), 0;
        long long removed = 0;
        for (int i = 2; i < argc; i++) {
            long long rc = store_hdel(g_store, argv[1], argv[i]);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            removed += rc;
        }
        dbuf_int(reply, removed);
        return removed > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "HEXISTS") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'hexists' command"), 0;
        int rc = store_hexists(g_store, argv[1], argv[2]);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, rc);
        return 0;
    }
    if (strcasecmp(cmd, "HLEN") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'hlen' command"), 0;
        long long n = store_hlen(g_store, argv[1]);
        if (n == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, n);
        return 0;
    }
    if (strcasecmp(cmd, "HSTRLEN") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'hstrlen' command"), 0;
        long long n = store_hstrlen(g_store, argv[1], argv[2]);
        if (n == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, n);
        return 0;
    }
    if (strcasecmp(cmd, "HGETALL") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'hgetall' command"), 0;
        char **pairs = NULL;
        size_t n = 0;
        int rc = store_hgetall(g_store, argv[1], &pairs, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, pairs[i], strlen(pairs[i]));
            free(pairs[i]);
        }
        free(pairs);
        return 0;
    }
    if (strcasecmp(cmd, "HKEYS") == 0 || strcasecmp(cmd, "HVALS") == 0) {
        int want_keys = strcasecmp(cmd, "HKEYS") == 0;
        if (argc != 2)
            return dbuf_error(reply, want_keys
                ? "wrong number of arguments for 'hkeys' command"
                : "wrong number of arguments for 'hvals' command"), 0;
        char **pairs = NULL;
        size_t n = 0;
        int rc = store_hgetall(g_store, argv[1], &pairs, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        /* store_hgetall returns a flat [field, value, ...] array in
           insertion order; HKEYS takes the even slots, HVALS the
           odd ones. */
        dbuf_array_header(reply, (long long)(n / 2));
        for (size_t i = want_keys ? 0 : 1; i < n; i += 2) {
            dbuf_bulk(reply, pairs[i], strlen(pairs[i]));
            free(pairs[i]);
        }
        for (size_t i = want_keys ? 1 : 0; i < n; i += 2) free(pairs[i]);
        free(pairs);
        return 0;
    }
    if (strcasecmp(cmd, "HRANDFIELD") == 0) {
        if (argc != 2 && argc != 3 && argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'hrandfield' command"), 0;
        long long count = 0;
        int have_count = argc >= 3;
        int withvalues = 0;
        if (have_count) {
            /* WITHVALUES without a count lands here and fails the
               integer parse, as in Redis: it is only accepted
               after a count. */
            if (!parse_ll(argv[2], &count))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
        }
        if (argc == 4) {
            if (strcasecmp(argv[3], "WITHVALUES") != 0)
                return dbuf_error(reply, "syntax error"), 0;
            withvalues = 1;
        }
        char **fields = NULL;
        size_t n = 0;
        /* A bare HRANDFIELD is one field, or nil when the key is
           missing; it reuses the count path with count 1, as in
           SRANDMEMBER. A read, so nothing is logged, nothing is
           replicated, and no WATCH is invalidated. */
        int rc = store_hrandfield(g_store, argv[1], have_count ? count : 1,
                                  withvalues, &fields, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (!have_count) {
            if (n == 0) {
                free(fields);
                return dbuf_null(reply), 0;
            }
            dbuf_bulk(reply, fields[0], strlen(fields[0]));
            free(fields[0]);
            free(fields);
            return 0;
        }
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, fields[i], strlen(fields[i]));
            free(fields[i]);
        }
        free(fields);
        return 0;
    }
    if (strcasecmp(cmd, "HMGET") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'hmget' command"), 0;
        int t = store_type(g_store, argv[1]);
        if (t != 0 && t != 4)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_array_header(reply, (long long)(argc - 2));
        for (int i = 2; i < argc; i++) {
            char *v = store_hget(g_store, argv[1], argv[i]);
            if (!v) dbuf_null(reply);
            else {
                dbuf_bulk(reply, v, strlen(v));
                free(v);
            }
        }
        return 0;
    }
    if (strcasecmp(cmd, "HSETNX") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'hsetnx' command"), 0;
        int ex = store_hexists(g_store, argv[1], argv[2]);
        if (ex == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (ex == 1) {
            /* The field is already there: nothing changes, so the
               command is not logged and does not invalidate a WATCH. */
            dbuf_int(reply, 0);
            return 0;
        }
        long long rc = store_hset(g_store, argv[1], argv[2], argv[3]);
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_int(reply, 1);
        return 1;
    }
    if (strcasecmp(cmd, "HINCRBY") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'hincrby' command"), 0;
        long long delta;
        if (!parse_ll(argv[3], &delta))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        long long v;
        int rc = store_hincrby(g_store, argv[1], argv[2], delta, &v);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "hash value is not an integer"), 0;
        if (rc == -3)
            return dbuf_error(reply, "increment or decrement would overflow"), 0;
        if (rc == -4)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == 1 && g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_int(reply, v);
        /* A zero increment on an existing field changed nothing, so
           there is nothing to log or replicate. */
        return rc == 2 ? 0 : 1;
    }
    if (strcasecmp(cmd, "HINCRBYFLOAT") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'hincrbyfloat' command"), 0;
        double delta;
        if (!parse_double(argv[3], &delta))
            return dbuf_error(reply, "value is not a valid float"), 0;
        double v;
        int rc = store_hincrbyfloat(g_store, argv[1], argv[2], delta, &v);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "hash value is not a float"), 0;
        if (rc == -3)
            return dbuf_error(reply, "increment or decrement would overflow"), 0;
        if (rc == -4)
            return dbuf_error(reply, "out of memory"), 0;
        if (rc == 1 && g_max_entries) store_evict_lru(g_store, g_max_entries);
        char buf[32];
        format_score(buf, sizeof(buf), v);
        dbuf_bulk(reply, buf, strlen(buf));
        /* A zero increment on an existing field changed nothing, so
           there is nothing to log or replicate. */
        return rc == 2 ? 0 : 1;
    }
    if (strcasecmp(cmd, "HSCAN") == 0) {
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'hscan' command"), 0;
        /* The cursor is an unsigned decimal integer, as in SCAN;
           anything else is the same "invalid cursor" error. */
        unsigned long long cursor = 0;
        if (!*argv[2])
            return dbuf_error(reply, "invalid cursor"), 0;
        for (const char *p = argv[2]; *p; p++) {
            if (*p < '0' || *p > '9')
                return dbuf_error(reply, "invalid cursor"), 0;
            cursor = cursor * 10 + (unsigned long long)(*p - '0');
        }
        const char *pattern = "*";
        long long count = 10; /* Redis's default COUNT */
        int seen_match = 0, seen_count = 0;
        for (int i = 3; i < argc; i++) {
            if (strcasecmp(argv[i], "MATCH") == 0) {
                if (seen_match || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                seen_match = 1;
                pattern = argv[++i];
            } else if (strcasecmp(argv[i], "COUNT") == 0) {
                if (seen_count || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                seen_count = 1;
                long long n;
                if (!parse_ll(argv[++i], &n))
                    return dbuf_error(reply, "value is not an integer or out of range"), 0;
                if (n < 0)
                    return dbuf_error(reply, "syntax error"), 0;
                count = n;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        char **pairs = NULL;
        size_t n = 0;
        unsigned long long next = 0;
        int rc = store_hscan(g_store, argv[1], cursor, pattern,
                             (size_t)count, &pairs, &n, &next);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, 2);
        char curbuf[32];
        snprintf(curbuf, sizeof(curbuf), "%llu", next);
        dbuf_bulk(reply, curbuf, strlen(curbuf));
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, pairs[i], strlen(pairs[i]));
            free(pairs[i]);
        }
        free(pairs);
        return 0;
    }
    if (strcasecmp(cmd, "HEXPIRE") == 0 || strcasecmp(cmd, "HPEXPIRE") == 0 ||
        strcasecmp(cmd, "HEXPIREAT") == 0 || strcasecmp(cmd, "HPEXPIREAT") == 0) {
        /* HEXPIRE key seconds [NX|XX|GT|LT] FIELDS numfields field ...
           HPEXPIRE is the same in milliseconds, HEXPIREAT /
           HPEXPIREAT take an absolute Unix time instead of a
           relative one. One integer reply per field, as in Redis:
           -2 the key or the field does not exist, 0 the NX/XX/GT/LT
           condition was not met, 1 the expiry was set, 2 the field
           was deleted at once (a zero relative TTL, or an absolute
           time already past). */
        int is_ms = strcasecmp(cmd, "HPEXPIRE") == 0 ||
                    strcasecmp(cmd, "HPEXPIREAT") == 0;
        int is_abs = strcasecmp(cmd, "HEXPIREAT") == 0 ||
                     strcasecmp(cmd, "HPEXPIREAT") == 0;
        const char *lname = is_abs
            ? (is_ms ? "hpexpireat" : "hexpireat")
            : (is_ms ? "hpexpire" : "hexpire");
        if (argc < 6) {
            char msg[64];
            snprintf(msg, sizeof(msg),
                     "wrong number of arguments for '%s' command", lname);
            return dbuf_error(reply, msg), 0;
        }
        long long t;
        if (!parse_ll(argv[2], &t))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        long long at;
        if (is_abs) {
            /* Absolute Unix time: seconds need the ms conversion,
               which must not overflow. A past time is allowed — it
               deletes the fields, as in Redis. */
            if (!is_ms) {
                if (t > LLONG_MAX / 1000) {
                    char msg[64];
                    snprintf(msg, sizeof(msg),
                             "invalid expire time in '%s' command", lname);
                    return dbuf_error(reply, msg), 0;
                }
                at = t * 1000;
            } else {
                at = t;
            }
        } else {
            /* Relative: a negative TTL is an error, 0 deletes the
               field. The addition must not overflow. */
            if (t < 0) {
                char msg[64];
                snprintf(msg, sizeof(msg),
                         "invalid expire time in '%s' command", lname);
                return dbuf_error(reply, msg), 0;
            }
            long long delta;
            if (!is_ms) {
                if (t > LLONG_MAX / 1000) {
                    char msg[64];
                    snprintf(msg, sizeof(msg),
                             "invalid expire time in '%s' command", lname);
                    return dbuf_error(reply, msg), 0;
                }
                delta = t * 1000;
            } else {
                delta = t;
            }
            if (delta > LLONG_MAX - now_ms()) {
                char msg[64];
                snprintf(msg, sizeof(msg),
                         "invalid expire time in '%s' command", lname);
                return dbuf_error(reply, msg), 0;
            }
            at = now_ms() + delta;
        }
        /* At most one condition option, between the time and FIELDS;
           a second one, or an unknown one, is a syntax error. */
        int cond = HFIELD_EXPIRE_NONE;
        int i = 3;
        if (i < argc && (strcasecmp(argv[i], "NX") == 0 ||
                         strcasecmp(argv[i], "XX") == 0 ||
                         strcasecmp(argv[i], "GT") == 0 ||
                         strcasecmp(argv[i], "LT") == 0)) {
            if (strcasecmp(argv[i], "NX") == 0) cond = HFIELD_EXPIRE_NX;
            else if (strcasecmp(argv[i], "XX") == 0) cond = HFIELD_EXPIRE_XX;
            else if (strcasecmp(argv[i], "GT") == 0) cond = HFIELD_EXPIRE_GT;
            else cond = HFIELD_EXPIRE_LT;
            i++;
            if (i < argc && (strcasecmp(argv[i], "NX") == 0 ||
                             strcasecmp(argv[i], "XX") == 0 ||
                             strcasecmp(argv[i], "GT") == 0 ||
                             strcasecmp(argv[i], "LT") == 0))
                return dbuf_error(reply, "syntax error"), 0;
        }
        int first = 0;
        int nf = parse_fields_tail(argv, argc, i, &first);
        if (nf == -1)
            return dbuf_error(reply, "syntax error"), 0;
        if (nf == -2) {
            char msg[64];
            snprintf(msg, sizeof(msg),
                     "wrong number of arguments for '%s' command", lname);
            return dbuf_error(reply, msg), 0;
        }
        /* Wrong type is an error before any field is considered,
           even when every field is missing, as in Redis. */
        int ht = store_type(g_store, argv[1]);
        if (ht != 0 && ht != 4)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_array_header(reply, (long long)nf);
        int changed = 0;
        for (int k = 0; k < nf; k++) {
            int rc = store_hexpire_field(g_store, argv[1], argv[first + k],
                                         at, cond);
            dbuf_int(reply, rc);
            if (rc == 1 || rc == 2) changed = 1;
        }
        /* Only a real change is logged and replicated: a condition
           that was not met, or a missing field, changes nothing. */
        return changed ? 1 : 0;
    }
    if (strcasecmp(cmd, "HTTL") == 0 || strcasecmp(cmd, "HPTTL") == 0) {
        /* HTTL key FIELDS numfields field ... — one integer reply
           per field: the remaining TTL (seconds for HTTL,
           milliseconds for HPTTL), -1 when the field has no expiry,
           -2 when the key or the field does not exist. */
        int is_ms = strcasecmp(cmd, "HPTTL") == 0;
        const char *lname = is_ms ? "hpttl" : "httl";
        if (argc < 4) {
            char msg[64];
            snprintf(msg, sizeof(msg),
                     "wrong number of arguments for '%s' command", lname);
            return dbuf_error(reply, msg), 0;
        }
        int first = 0;
        int nf = parse_fields_tail(argv, argc, 2, &first);
        if (nf == -1)
            return dbuf_error(reply, "syntax error"), 0;
        if (nf == -2) {
            char msg[64];
            snprintf(msg, sizeof(msg),
                     "wrong number of arguments for '%s' command", lname);
            return dbuf_error(reply, msg), 0;
        }
        int ht = store_type(g_store, argv[1]);
        if (ht != 0 && ht != 4)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_array_header(reply, (long long)nf);
        for (int k = 0; k < nf; k++) {
            long long ms = store_hfield_ttl_ms(g_store, argv[1],
                                               argv[first + k]);
            if (ms >= 0 && !is_ms) ms = ms / 1000;
            dbuf_int(reply, ms);
        }
        return 0;
    }
    if (strcasecmp(cmd, "HPERSIST") == 0) {
        /* HPERSIST key FIELDS numfields field ... — one integer reply
           per field: 1 an expiry was removed, -1 the field had none,
           -2 the key or the field does not exist. */
        if (argc < 4)
            return dbuf_error(reply, "wrong number of arguments for 'hpersist' command"), 0;
        int first = 0;
        int nf = parse_fields_tail(argv, argc, 2, &first);
        if (nf == -1)
            return dbuf_error(reply, "syntax error"), 0;
        if (nf == -2)
            return dbuf_error(reply, "wrong number of arguments for 'hpersist' command"), 0;
        int ht = store_type(g_store, argv[1]);
        if (ht != 0 && ht != 4)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_array_header(reply, (long long)nf);
        int changed = 0;
        for (int k = 0; k < nf; k++) {
            int rc = store_hfield_persist(g_store, argv[1], argv[first + k]);
            dbuf_int(reply, rc);
            if (rc == 1) changed = 1;
        }
        return changed ? 1 : 0;
    }
    if (strcasecmp(cmd, "ZADD") == 0) {
        if (argc < 4)
            return dbuf_error(reply, "wrong number of arguments for 'zadd' command"), 0;
        /* Options come after the key and before the first score:
           NX | XX | GT | LT | CH | INCR. Anything after the first
           score is a score/member pair, never an option. */
        int nx = 0, xx = 0, gt = 0, lt = 0, ch = 0, incr = 0;
        int i = 2;
        for (; i < argc; i++) {
            if (strcasecmp(argv[i], "NX") == 0) nx = 1;
            else if (strcasecmp(argv[i], "XX") == 0) xx = 1;
            else if (strcasecmp(argv[i], "GT") == 0) gt = 1;
            else if (strcasecmp(argv[i], "LT") == 0) lt = 1;
            else if (strcasecmp(argv[i], "CH") == 0) ch = 1;
            else if (strcasecmp(argv[i], "INCR") == 0) incr = 1;
            else break;
        }
        /* Conflicting options are errors, as in Redis: NX clashes
           with XX and with GT/LT, and GT clashes with LT. XX can
           combine with GT or LT. */
        if (nx && xx)
            return dbuf_error(reply, "XX and NX options at the same time are not compatible"), 0;
        if ((gt && lt) || (gt && nx) || (lt && nx))
            return dbuf_error(reply, "GT, LT, and/or NX options at the same time are not compatible"), 0;
        int nrest = argc - i;
        if (nrest < 2 || (nrest % 2) != 0)
            return dbuf_error(reply, "wrong number of arguments for 'zadd' command"), 0;
        size_t npairs = (size_t)nrest / 2;
        if (incr && npairs != 1)
            return dbuf_error(reply, "INCR option supports a single increment-element pair"), 0;
        /* Parse every score before applying any pair, so a bad score
           errors without a partial apply. */
        double *scores = malloc(npairs * sizeof(double));
        if (!scores)
            return dbuf_error(reply, "out of memory"), 0;
        for (size_t k = 0; k < npairs; k++) {
            if (!parse_double(argv[i + 2 * k], &scores[k])) {
                free(scores);
                return dbuf_error(reply, "value is not a valid float"), 0;
            }
        }
        /* Wrong type is an error before any pair is considered: even
           a pair the options would skip still errors on a key
           holding another type, as in Redis. */
        int zt = store_type(g_store, argv[1]);
        if (zt != 0 && zt != 5) {
            free(scores);
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        if (incr) {
            /* INCR acts like ZINCRBY for one member: the score is
               an increment, and GT/LT compare the resulting score
               against the current one. A condition that rejects the
               update answers nil, as in Redis; CH does not affect
               the reply. */
            const char *member = argv[i + 1];
            double cur = 0;
            int exists = store_zscore(g_store, argv[1], member, &cur) == 1;
            if ((nx && exists) || (xx && !exists)) {
                free(scores);
                return dbuf_null(reply), 0;
            }
            double next = cur + scores[0];
            if (isnan(next)) {
                free(scores);
                return dbuf_error(reply, "resulting score is not a number (NaN)"), 0;
            }
            if (exists && ((gt && next <= cur) || (lt && next >= cur))) {
                free(scores);
                return dbuf_null(reply), 0;
            }
            double out;
            int rc = store_zincrby(g_store, argv[1], member, scores[0], &out);
            free(scores);
            if (rc == -2)
                return dbuf_error(reply, "out of memory"), 0;
            char buf[32];
            format_score(buf, sizeof(buf), out);
            dbuf_bulk(reply, buf, strlen(buf));
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            /* A 0 increment on an existing member changes nothing,
               so like the ZADD no-op it is neither logged nor a
               WATCH invalidation. */
            return rc == 2 ? 0 : 1;
        }
        long long added = 0, updated = 0;
        int changed = 0;
        for (size_t k = 0; k < npairs; k++) {
            const char *member = argv[i + 1 + 2 * k];
            double score = scores[k];
            /* The conditions only gate updates of members already
               there: a new member is always added (GT/LT do not
               block new members), so read the current score first.
               Re-reading each pair also makes a duplicate member in
               one call see the score the earlier pair just set. */
            double cur = 0;
            int exists = store_zscore(g_store, argv[1], member, &cur) == 1;
            if ((nx && exists) || (xx && !exists)) continue;
            if (exists && ((gt && score <= cur) || (lt && score >= cur)))
                continue;
            long long rc = store_zadd(g_store, argv[1], member, score);
            if (rc == -2) {
                free(scores);
                return dbuf_error(reply, "out of memory"), 0;
            }
            if (rc == 1) added++;
            if (rc == 0) updated++;
            if (rc != 2) changed = 1;
        }
        free(scores);
        if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        dbuf_int(reply, ch ? added + updated : added);
        /* Log only when something actually changed: re-adding a
           member with its current score, or a pair the options
           skipped, is a no-op, like SADD of a member already
           present. */
        return changed ? 1 : 0;
    }
    if (strcasecmp(cmd, "ZSCORE") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'zscore' command"), 0;
        int t = store_type(g_store, argv[1]);
        if (t != 0 && t != 5)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        double score;
        int rc = store_zscore(g_store, argv[1], argv[2], &score);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == 0) return dbuf_null(reply), 0;
        char buf[32];
        format_score(buf, sizeof(buf), score);
        dbuf_bulk(reply, buf, strlen(buf));
        return 0;
    }
    if (strcasecmp(cmd, "ZMSCORE") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'zmscore' command"), 0;
        int t = store_type(g_store, argv[1]);
        if (t != 0 && t != 5)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_array_header(reply, (long long)(argc - 2));
        for (int i = 2; i < argc; i++) {
            double score;
            int rc = store_zscore(g_store, argv[1], argv[i], &score);
            if (rc == -1)
                /* Unreachable: the type check above already rejected
                   non-sorted-set keys, and the loop is single-threaded. */
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            if (rc == 0) { dbuf_null(reply); continue; }
            char buf[32];
            format_score(buf, sizeof(buf), score);
            dbuf_bulk(reply, buf, strlen(buf));
        }
        return 0;
    }
    if (strcasecmp(cmd, "ZDIFF") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'zdiff' command"), 0;
        long long numkeys;
        if (!parse_ll(argv[1], &numkeys) || numkeys < 1)
            return dbuf_error(reply, "at least 1 input key is needed for 'zdiff' command"), 0;
        if (argc < 2 + numkeys)
            return dbuf_error(reply, "wrong number of arguments for 'zdiff' command"), 0;
        int withscores = 0;
        if (argc == 3 + numkeys) {
            if (strcasecmp(argv[2 + numkeys], "WITHSCORES") != 0)
                return dbuf_error(reply, "syntax error"), 0;
            withscores = 1;
        } else if (argc > 3 + numkeys) {
            return dbuf_error(reply, "syntax error"), 0;
        }
        /* The type of every input key is checked before any set
           is read: a non-sorted-set key is a WRONGTYPE error, and
           a missing key counts as an empty set, as in Redis. */
        for (long long k = 0; k < numkeys; k++) {
            int t = store_type(g_store, argv[2 + k]);
            if (t != 0 && t != 5)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        /* Fetch the first set whole, in score order, then keep
           the members no other input set holds. A member is
           tested with store_zscore, which answers 0 for a missing
           key, so the missing-key case needs no special casing. */
        char **members = NULL;
        double *scores = NULL;
        size_t n = 0;
        int rc = store_zrange(g_store, argv[2], 0, -1, 0,
                              &members, &scores, &n);
        if (rc == -1)
            /* Unreachable: the type check above already rejected
               non-sorted-set keys, and the loop is single-threaded. */
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        char *keep = calloc(n ? n : 1, 1);
        if (!keep) {
            for (size_t i = 0; i < n; i++) free(members[i]);
            free(members);
            free(scores);
            return dbuf_error(reply, "out of memory"), 0;
        }
        long long kept = 0;
        for (size_t i = 0; i < n; i++) {
            int in_other = 0;
            for (long long k = 1; k < numkeys && !in_other; k++) {
                double s;
                if (store_zscore(g_store, argv[2 + k], members[i], &s) == 1)
                    in_other = 1;
            }
            if (!in_other) {
                keep[i] = 1;
                kept++;
            }
        }
        dbuf_array_header(reply, withscores ? kept * 2 : kept);
        for (size_t i = 0; i < n; i++) {
            if (!keep[i]) {
                free(members[i]);
                continue;
            }
            dbuf_bulk(reply, members[i], strlen(members[i]));
            if (withscores) {
                char buf[32];
                format_score(buf, sizeof(buf), scores[i]);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            free(members[i]);
        }
        free(keep);
        free(members);
        free(scores);
        /* A read, so it is not logged to the AOF, not replicated,
           and does not invalidate WATCH. */
        return 0;
    }
    if (strcasecmp(cmd, "ZUNION") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'zunion' command"), 0;
        long long numkeys;
        if (!parse_ll(argv[1], &numkeys) || numkeys < 1)
            return dbuf_error(reply, "at least 1 input key is needed for 'zunion' command"), 0;
        if (argc < 2 + numkeys)
            return dbuf_error(reply, "wrong number of arguments for 'zunion' command"), 0;
        int withscores = 0;
        if (argc == 3 + numkeys) {
            if (strcasecmp(argv[2 + numkeys], "WITHSCORES") != 0)
                return dbuf_error(reply, "syntax error"), 0;
            withscores = 1;
        } else if (argc > 3 + numkeys) {
            return dbuf_error(reply, "syntax error"), 0;
        }
        /* The type of every input key is checked before any set
           is read: a non-sorted-set key is a WRONGTYPE error, and
           a missing key counts as an empty set, as in Redis. */
        for (long long k = 0; k < numkeys; k++) {
            int t = store_type(g_store, argv[2 + k]);
            if (t != 0 && t != 5)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        /* Read every input set whole and add each member's score
           to the running total for that member: a member in
           several sets ends up once, with the sum of its scores,
           as in Redis. The result is then ordered lowest score
           first, member name breaking ties. A consumed string is
           NULLed in its per-set array, so the cleanup below frees
           exactly the strings that were not moved or already
           freed. */
        struct zunion_entry *entries = NULL;
        size_t n = 0, cap = 0;
        int failed = 0;
        for (long long k = 0; k < numkeys && !failed; k++) {
            char **kmembers = NULL;
            double *kscores = NULL;
            size_t kn = 0;
            int rc = store_zrange(g_store, argv[2 + k], 0, -1, 0,
                                  &kmembers, &kscores, &kn);
            if (rc != 0) {
                failed = rc;
                break;
            }
            for (size_t i = 0; i < kn && !failed; i++) {
                size_t j;
                for (j = 0; j < n; j++)
                    if (strcmp(entries[j].member, kmembers[i]) == 0) break;
                if (j < n) {
                    entries[j].score += kscores[i];
                    free(kmembers[i]);
                    kmembers[i] = NULL;
                    continue;
                }
                if (n == cap) {
                    size_t ncap = cap ? cap * 2 : 16;
                    struct zunion_entry *grown =
                        realloc(entries, ncap * sizeof(*grown));
                    if (!grown) {
                        failed = -2;
                        break;
                    }
                    entries = grown;
                    cap = ncap;
                }
                entries[n].member = kmembers[i];
                entries[n].score = kscores[i];
                kmembers[i] = NULL;
                n++;
            }
            for (size_t i = 0; i < kn; i++) free(kmembers[i]);
            free(kmembers);
            free(kscores);
        }
        if (failed == -2) {
            for (size_t i = 0; i < n; i++) free(entries[i].member);
            free(entries);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (failed == -1) {
            /* Unreachable: the type check above already rejected
               non-sorted-set keys, and the loop is single-threaded. */
            for (size_t i = 0; i < n; i++) free(entries[i].member);
            free(entries);
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        if (n > 1)
            qsort(entries, n, sizeof(*entries), cmp_zunion_entry);
        dbuf_array_header(reply, withscores ? (long long)n * 2 : (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, entries[i].member, strlen(entries[i].member));
            if (withscores) {
                char buf[32];
                format_score(buf, sizeof(buf), entries[i].score);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            free(entries[i].member);
        }
        free(entries);
        /* A read, so it is not logged to the AOF, not replicated,
           and does not invalidate WATCH. */
        return 0;
    }
    if (strcasecmp(cmd, "ZINTER") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'zinter' command"), 0;
        long long numkeys;
        if (!parse_ll(argv[1], &numkeys) || numkeys < 1)
            return dbuf_error(reply, "at least 1 input key is needed for 'zinter' command"), 0;
        if (argc < 2 + numkeys)
            return dbuf_error(reply, "wrong number of arguments for 'zinter' command"), 0;
        /* Parse the optional WEIGHTS / AGGREGATE / WITHSCORES tail,
           in any order, as in Redis: WEIGHTS takes one weight per
           input key (default 1), AGGREGATE is SUM, MIN or MAX
           (default SUM), and WITHSCORES interleaves each score
           after its member. A bad weight is a float error, any
           other bad option is a syntax error, and a repeated
           option is a syntax error too. */
        double *weights = NULL;
        int aggregate = 0; /* 0 SUM, 1 MIN, 2 MAX */
        int withscores = 0;
        int seen_weights = 0, seen_aggregate = 0;
        int oi = 2 + (int)numkeys;
        int bad = 0;
        const char *err = "syntax error";
        while (oi < argc && !bad) {
            if (strcasecmp(argv[oi], "WEIGHTS") == 0) {
                if (seen_weights || argc - oi - 1 < numkeys) { bad = 1; break; }
                seen_weights = 1;
                weights = calloc((size_t)numkeys, sizeof(*weights));
                if (!weights)
                    return dbuf_error(reply, "out of memory"), 0;
                for (long long k = 0; k < numkeys; k++) {
                    if (!parse_double(argv[oi + 1 + (int)k], &weights[k])) {
                        err = "value is not a valid float";
                        bad = 1;
                        break;
                    }
                }
                oi += 1 + (int)numkeys;
            } else if (strcasecmp(argv[oi], "AGGREGATE") == 0) {
                if (seen_aggregate || oi + 1 >= argc) { bad = 1; break; }
                seen_aggregate = 1;
                if (strcasecmp(argv[oi + 1], "SUM") == 0) aggregate = 0;
                else if (strcasecmp(argv[oi + 1], "MIN") == 0) aggregate = 1;
                else if (strcasecmp(argv[oi + 1], "MAX") == 0) aggregate = 2;
                else { bad = 1; break; }
                oi += 2;
            } else if (strcasecmp(argv[oi], "WITHSCORES") == 0) {
                if (withscores) { bad = 1; break; }
                withscores = 1;
                oi += 1;
            } else {
                bad = 1;
            }
        }
        if (bad) {
            free(weights);
            return dbuf_error(reply, err), 0;
        }
        /* The type of every input key is checked before any set
           is read: a non-sorted-set key is a WRONGTYPE error, and
           a missing key counts as an empty set, as in Redis. */
        for (long long k = 0; k < numkeys; k++) {
            int t = store_type(g_store, argv[2 + k]);
            if (t != 0 && t != 5) {
                free(weights);
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            }
        }
        /* Fetch the first set whole, in score order, then keep
           only the members every other input set holds, with
           each score weighted and then aggregated across the
           sets. A missing key answers 0 from store_zscore, so
           the missing-key case needs no special casing — and a
           missing first set simply yields an empty result. The
           result is ordered lowest score first, member name
           breaking ties, like ZUNION. */
        char **members = NULL;
        double *scores = NULL;
        size_t n = 0;
        int rc = store_zrange(g_store, argv[2], 0, -1, 0,
                              &members, &scores, &n);
        if (rc == -1) {
            /* Unreachable: the type check above already rejected
               non-sorted-set keys, and the loop is single-threaded. */
            free(weights);
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        if (rc == -2) {
            free(weights);
            return dbuf_error(reply, "out of memory"), 0;
        }
        struct zunion_entry *entries = NULL;
        size_t en = 0, ecap = 0;
        int failed = 0;
        for (size_t i = 0; i < n && !failed; i++) {
            double w0 = weights ? weights[0] : 1.0;
            double agg = w0 * scores[i];
            int in_all = 1;
            for (long long k = 1; k < numkeys; k++) {
                double s;
                if (store_zscore(g_store, argv[2 + k], members[i], &s) != 1) {
                    in_all = 0;
                    break;
                }
                double v = (weights ? weights[k] : 1.0) * s;
                if (aggregate == 0) agg += v;
                else if (aggregate == 1) { if (v < agg) agg = v; }
                else { if (v > agg) agg = v; }
            }
            if (!in_all) {
                free(members[i]);
                members[i] = NULL;
                continue;
            }
            if (en == ecap) {
                size_t ncap = ecap ? ecap * 2 : 16;
                struct zunion_entry *grown =
                    realloc(entries, ncap * sizeof(*grown));
                if (!grown) {
                    failed = 1;
                    break;
                }
                entries = grown;
                ecap = ncap;
            }
            entries[en].member = members[i];
            entries[en].score = agg;
            members[i] = NULL;
            en++;
        }
        for (size_t i = 0; i < n; i++) free(members[i]);
        free(members);
        free(scores);
        free(weights);
        if (failed) {
            for (size_t i = 0; i < en; i++) free(entries[i].member);
            free(entries);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (en > 1)
            qsort(entries, en, sizeof(*entries), cmp_zunion_entry);
        dbuf_array_header(reply, withscores ? (long long)en * 2 : (long long)en);
        for (size_t i = 0; i < en; i++) {
            dbuf_bulk(reply, entries[i].member, strlen(entries[i].member));
            if (withscores) {
                char buf[32];
                format_score(buf, sizeof(buf), entries[i].score);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            free(entries[i].member);
        }
        free(entries);
        /* A read, so it is not logged to the AOF, not replicated,
           and does not invalidate WATCH. */
        return 0;
    }
    if (strcasecmp(cmd, "ZINTERCARD") == 0) {
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'zintercard' command"), 0;
        long long numkeys;
        if (!parse_ll(argv[1], &numkeys) || numkeys < 1)
            return dbuf_error(reply, "at least 1 input key is needed for 'zintercard' command"), 0;
        if (argc < 2 + numkeys)
            return dbuf_error(reply, "wrong number of arguments for 'zintercard' command"), 0;
        /* Optional LIMIT <limit> after the keys, as in SINTERCARD:
           stop counting as soon as the cardinality reaches the
           limit. A limit of 0 (the default) means no limit. */
        long long limit = 0;
        int oi = 2 + (int)numkeys;
        if (argc == oi + 2) {
            if (strcasecmp(argv[oi], "LIMIT") != 0)
                return dbuf_error(reply, "syntax error"), 0;
            if (!parse_ll(argv[oi + 1], &limit))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
            if (limit < 0)
                return dbuf_error(reply, "LIMIT can't be negative"), 0;
        } else if (argc != oi) {
            return dbuf_error(reply, "syntax error"), 0;
        }
        /* The type of every input key is checked before any set is
           read: a non-sorted-set key is a WRONGTYPE error, and a
           missing key counts as an empty set, as in Redis. While
           checking, remember the smallest input: the intersection
           can be no larger than it, so iterating it and testing
           membership in the others does the least work, and a
           missing input answers 0 at once. Scores play no part. */
        long long smallest = 0;
        long long smallest_card = -1;
        for (long long k = 0; k < numkeys; k++) {
            int t = store_type(g_store, argv[2 + k]);
            if (t != 0 && t != 5)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            long long card = store_zcard(g_store, argv[2 + k]);
            if (smallest_card < 0 || card < smallest_card) {
                smallest_card = card;
                smallest = k;
            }
        }
        if (smallest_card == 0) {
            dbuf_int(reply, 0);
            return 0;
        }
        char **members = NULL;
        double *scores = NULL;
        size_t n = 0;
        int rc = store_zrange(g_store, argv[2 + smallest], 0, -1, 0,
                              &members, &scores, &n);
        if (rc == -1)
            /* Unreachable: the type check above already rejected
               non-sorted-set keys, and the loop is single-threaded. */
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        long long kept = 0;
        for (size_t i = 0; i < n; i++) {
            int in_all = 1;
            for (long long k = 0; k < numkeys && in_all; k++) {
                if (k == smallest) continue;
                double score;
                if (store_zscore(g_store, argv[2 + k], members[i], &score) != 1)
                    in_all = 0;
            }
            if (in_all) {
                kept++;
                if (limit > 0 && kept >= limit)
                    break;
            }
        }
        for (size_t i = 0; i < n; i++) free(members[i]);
        free(members);
        free(scores);
        dbuf_int(reply, kept);
        /* A read, so it is not logged to the AOF, not replicated,
           and does not invalidate WATCH. */
        return 0;
    }
    if (strcasecmp(cmd, "ZUNIONSTORE") == 0) {
        if (argc < 4) return dbuf_error(reply, "wrong number of arguments for 'zunionstore' command"), 0;
        const char *dest = argv[1];
        long long numkeys;
        if (!parse_ll(argv[2], &numkeys) || numkeys < 1)
            return dbuf_error(reply, "at least 1 input key is needed for 'zunionstore' command"), 0;
        if (argc < 3 + numkeys)
            return dbuf_error(reply, "wrong number of arguments for 'zunionstore' command"), 0;
        /* Parse the optional WEIGHTS / AGGREGATE tail, in any order,
           as in ZINTER: WEIGHTS takes one weight per input key
           (default 1), AGGREGATE is SUM, MIN or MAX (default SUM).
           There is no WITHSCORES here — the reply is a count, as in
           Redis. A bad weight is a float error, any other bad option
           is a syntax error, and a repeated option is a syntax error
           too. */
        double *weights = NULL;
        int aggregate = 0; /* 0 SUM, 1 MIN, 2 MAX */
        int seen_weights = 0, seen_aggregate = 0;
        int oi = 3 + (int)numkeys;
        int bad = 0;
        const char *err = "syntax error";
        while (oi < argc && !bad) {
            if (strcasecmp(argv[oi], "WEIGHTS") == 0) {
                if (seen_weights || argc - oi - 1 < numkeys) { bad = 1; break; }
                seen_weights = 1;
                weights = calloc((size_t)numkeys, sizeof(*weights));
                if (!weights)
                    return dbuf_error(reply, "out of memory"), 0;
                for (long long k = 0; k < numkeys; k++) {
                    if (!parse_double(argv[oi + 1 + (int)k], &weights[k])) {
                        err = "value is not a valid float";
                        bad = 1;
                        break;
                    }
                }
                oi += 1 + (int)numkeys;
            } else if (strcasecmp(argv[oi], "AGGREGATE") == 0) {
                if (seen_aggregate || oi + 1 >= argc) { bad = 1; break; }
                seen_aggregate = 1;
                if (strcasecmp(argv[oi + 1], "SUM") == 0) aggregate = 0;
                else if (strcasecmp(argv[oi + 1], "MIN") == 0) aggregate = 1;
                else if (strcasecmp(argv[oi + 1], "MAX") == 0) aggregate = 2;
                else { bad = 1; break; }
                oi += 2;
            } else {
                bad = 1;
            }
        }
        if (bad) {
            free(weights);
            return dbuf_error(reply, err), 0;
        }
        /* The type of every input key is checked before any set is
           read: a non-sorted-set key is a WRONGTYPE error, and a
           missing key counts as an empty set, as in Redis. The
           destination is not type-checked here, so it may hold any
           type — it is overwritten — and it may be one of the
           inputs, since the union is computed before the destination
           is touched. */
        for (long long k = 0; k < numkeys; k++) {
            int t = store_type(g_store, argv[3 + k]);
            if (t != 0 && t != 5) {
                free(weights);
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            }
        }
        /* Read every input set whole and merge each member's weighted
           score into the running aggregate for that member, as in
           ZUNION but with ZINTER's weights and aggregation: a member
           in several sets ends up once, with the SUM (or MIN / MAX)
           of its weighted scores. A consumed string is NULLed in
           its per-set array, so the cleanup below frees exactly the
           strings that were not moved or already freed. */
        struct zunion_entry *entries = NULL;
        size_t n = 0, cap = 0;
        int failed = 0;
        for (long long k = 0; k < numkeys && !failed; k++) {
            char **kmembers = NULL;
            double *kscores = NULL;
            size_t kn = 0;
            int rc = store_zrange(g_store, argv[3 + k], 0, -1, 0,
                                  &kmembers, &kscores, &kn);
            if (rc != 0) {
                failed = rc;
                break;
            }
            double w = weights ? weights[k] : 1.0;
            for (size_t i = 0; i < kn && !failed; i++) {
                double v = w * kscores[i];
                size_t j;
                for (j = 0; j < n; j++)
                    if (strcmp(entries[j].member, kmembers[i]) == 0) break;
                if (j < n) {
                    if (aggregate == 0) entries[j].score += v;
                    else if (aggregate == 1) { if (v < entries[j].score) entries[j].score = v; }
                    else { if (v > entries[j].score) entries[j].score = v; }
                    free(kmembers[i]);
                    kmembers[i] = NULL;
                    continue;
                }
                if (n == cap) {
                    size_t ncap = cap ? cap * 2 : 16;
                    struct zunion_entry *grown =
                        realloc(entries, ncap * sizeof(*grown));
                    if (!grown) {
                        failed = -2;
                        break;
                    }
                    entries = grown;
                    cap = ncap;
                }
                entries[n].member = kmembers[i];
                entries[n].score = v;
                kmembers[i] = NULL;
                n++;
            }
            for (size_t i = 0; i < kn; i++) free(kmembers[i]);
            free(kmembers);
            free(kscores);
        }
        free(weights);
        if (failed == -2) {
            for (size_t i = 0; i < n; i++) free(entries[i].member);
            free(entries);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (failed == -1) {
            /* Unreachable: the type check above already rejected
               non-sorted-set keys, and the loop is single-threaded. */
            for (size_t i = 0; i < n; i++) free(entries[i].member);
            free(entries);
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        if (n > 1)
            qsort(entries, n, sizeof(*entries), cmp_zunion_entry);
        /* Only a real change is written: when the destination already
           holds exactly this sorted set — same members in score
           order with the same scores — the command changes nothing,
           so it is not logged, not replicated, and does not
           invalidate a WATCH, like a no-op ZADD. A non-sorted-set
           destination is always a change: it is overwritten. */
        int changed = 1;
        char **dmembers = NULL;
        double *dscores = NULL;
        size_t dn = 0;
        int drc = store_zrange(g_store, dest, 0, -1, 0,
                               &dmembers, &dscores, &dn);
        if (drc == 0 && dn == n) {
            changed = 0;
            for (size_t i = 0; i < n; i++) {
                if (strcmp(dmembers[i], entries[i].member) != 0 ||
                    dscores[i] != entries[i].score) {
                    changed = 1;
                    break;
                }
            }
        }
        for (size_t i = 0; i < dn; i++) free(dmembers[i]);
        free(dmembers);
        free(dscores);
        if (drc == -2) {
            for (size_t i = 0; i < n; i++) free(entries[i].member);
            free(entries);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (changed) {
            /* The destination is overwritten whatever it held, and
               its TTL is cleared with it, as in Redis; an empty
               result deletes it instead of leaving an empty set. */
            store_del(g_store, dest);
            for (size_t i = 0; i < n; i++) {
                long long zrc = store_zadd(g_store, dest, entries[i].member,
                                           entries[i].score);
                if (zrc == -2) {
                    /* The members already added were freed in the
                       loop above, so only this one and the ones not
                       yet written are still owned here. */
                    for (size_t j = i; j < n; j++) free(entries[j].member);
                    free(entries);
                    return dbuf_error(reply, "out of memory"), 0;
                }
                free(entries[i].member);
            }
            free(entries);
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            dbuf_int(reply, (long long)n);
            /* A real write, so it is logged to the AOF, replicated,
               and invalidates a WATCH on the destination. */
            return 1;
        }
        for (size_t i = 0; i < n; i++) free(entries[i].member);
        free(entries);
        dbuf_int(reply, (long long)n);
        return 0;
    }
    if (strcasecmp(cmd, "ZINTERSTORE") == 0) {
        if (argc < 4) return dbuf_error(reply, "wrong number of arguments for 'zinterstore' command"), 0;
        const char *dest = argv[1];
        long long numkeys;
        if (!parse_ll(argv[2], &numkeys) || numkeys < 1)
            return dbuf_error(reply, "at least 1 input key is needed for 'zinterstore' command"), 0;
        if (argc < 3 + numkeys)
            return dbuf_error(reply, "wrong number of arguments for 'zinterstore' command"), 0;
        /* Parse the optional WEIGHTS / AGGREGATE tail, in any order,
           as in ZINTER: WEIGHTS takes one weight per input key
           (default 1), AGGREGATE is SUM, MIN or MAX (default SUM).
           There is no WITHSCORES here — the reply is a count, as in
           Redis. A bad weight is a float error, any other bad option
           is a syntax error, and a repeated option is a syntax error
           too. */
        double *weights = NULL;
        int aggregate = 0; /* 0 SUM, 1 MIN, 2 MAX */
        int seen_weights = 0, seen_aggregate = 0;
        int oi = 3 + (int)numkeys;
        int bad = 0;
        const char *err = "syntax error";
        while (oi < argc && !bad) {
            if (strcasecmp(argv[oi], "WEIGHTS") == 0) {
                if (seen_weights || argc - oi - 1 < numkeys) { bad = 1; break; }
                seen_weights = 1;
                weights = calloc((size_t)numkeys, sizeof(*weights));
                if (!weights)
                    return dbuf_error(reply, "out of memory"), 0;
                for (long long k = 0; k < numkeys; k++) {
                    if (!parse_double(argv[oi + 1 + (int)k], &weights[k])) {
                        err = "value is not a valid float";
                        bad = 1;
                        break;
                    }
                }
                oi += 1 + (int)numkeys;
            } else if (strcasecmp(argv[oi], "AGGREGATE") == 0) {
                if (seen_aggregate || oi + 1 >= argc) { bad = 1; break; }
                seen_aggregate = 1;
                if (strcasecmp(argv[oi + 1], "SUM") == 0) aggregate = 0;
                else if (strcasecmp(argv[oi + 1], "MIN") == 0) aggregate = 1;
                else if (strcasecmp(argv[oi + 1], "MAX") == 0) aggregate = 2;
                else { bad = 1; break; }
                oi += 2;
            } else {
                bad = 1;
            }
        }
        if (bad) {
            free(weights);
            return dbuf_error(reply, err), 0;
        }
        /* The type of every input key is checked before any set is
           read: a non-sorted-set key is a WRONGTYPE error, and a
           missing key counts as an empty set, as in Redis. The
           destination is not type-checked here, so it may hold any
           type — it is overwritten — and it may be one of the
           inputs, since the intersection is computed before the
           destination is touched. */
        for (long long k = 0; k < numkeys; k++) {
            int t = store_type(g_store, argv[3 + k]);
            if (t != 0 && t != 5) {
                free(weights);
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            }
        }
        /* Fetch the first set whole, in score order, then keep only
           the members every other input set holds, with each score
           weighted and then aggregated across the sets, as in
           ZINTER. A missing key answers 0 from store_zscore, so the
           missing-key case needs no special casing — and a missing
           first set simply yields an empty result. The result is
           ordered lowest score first, member name breaking ties,
           like ZUNION. */
        char **members = NULL;
        double *scores = NULL;
        size_t n = 0;
        int rc = store_zrange(g_store, argv[3], 0, -1, 0,
                              &members, &scores, &n);
        if (rc == -1) {
            /* Unreachable: the type check above already rejected
               non-sorted-set keys, and the loop is single-threaded. */
            free(weights);
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        if (rc == -2) {
            free(weights);
            return dbuf_error(reply, "out of memory"), 0;
        }
        struct zunion_entry *entries = NULL;
        size_t en = 0, ecap = 0;
        int failed = 0;
        for (size_t i = 0; i < n && !failed; i++) {
            double w0 = weights ? weights[0] : 1.0;
            double agg = w0 * scores[i];
            int in_all = 1;
            for (long long k = 1; k < numkeys; k++) {
                double s;
                if (store_zscore(g_store, argv[3 + k], members[i], &s) != 1) {
                    in_all = 0;
                    break;
                }
                double v = (weights ? weights[k] : 1.0) * s;
                if (aggregate == 0) agg += v;
                else if (aggregate == 1) { if (v < agg) agg = v; }
                else { if (v > agg) agg = v; }
            }
            if (!in_all) {
                free(members[i]);
                members[i] = NULL;
                continue;
            }
            if (en == ecap) {
                size_t ncap = ecap ? ecap * 2 : 16;
                struct zunion_entry *grown =
                    realloc(entries, ncap * sizeof(*grown));
                if (!grown) {
                    failed = 1;
                    break;
                }
                entries = grown;
                ecap = ncap;
            }
            entries[en].member = members[i];
            entries[en].score = agg;
            members[i] = NULL;
            en++;
        }
        for (size_t i = 0; i < n; i++) free(members[i]);
        free(members);
        free(scores);
        free(weights);
        if (failed) {
            for (size_t i = 0; i < en; i++) free(entries[i].member);
            free(entries);
            return dbuf_error(reply, "out of memory"), 0;
        }
        n = en;
        if (n > 1)
            qsort(entries, n, sizeof(*entries), cmp_zunion_entry);
        /* Only a real change is written: when the destination already
           holds exactly this sorted set — same members in score
           order with the same scores — the command changes nothing,
           so it is not logged, not replicated, and does not
           invalidate a WATCH, like a no-op ZADD. A non-sorted-set
           destination is always a change: it is overwritten. */
        int changed = 1;
        char **dmembers = NULL;
        double *dscores = NULL;
        size_t dn = 0;
        int drc = store_zrange(g_store, dest, 0, -1, 0,
                               &dmembers, &dscores, &dn);
        if (drc == 0 && dn == n) {
            changed = 0;
            for (size_t i = 0; i < n; i++) {
                if (strcmp(dmembers[i], entries[i].member) != 0 ||
                    dscores[i] != entries[i].score) {
                    changed = 1;
                    break;
                }
            }
        }
        for (size_t i = 0; i < dn; i++) free(dmembers[i]);
        free(dmembers);
        free(dscores);
        if (drc == -2) {
            for (size_t i = 0; i < n; i++) free(entries[i].member);
            free(entries);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (changed) {
            /* The destination is overwritten whatever it held, and
               its TTL is cleared with it, as in Redis; an empty
               result deletes it instead of leaving an empty set. */
            store_del(g_store, dest);
            for (size_t i = 0; i < n; i++) {
                long long zrc = store_zadd(g_store, dest, entries[i].member,
                                           entries[i].score);
                if (zrc == -2) {
                    /* The members already added were freed in the
                       loop above, so only this one and the ones not
                       yet written are still owned here. */
                    for (size_t j = i; j < n; j++) free(entries[j].member);
                    free(entries);
                    return dbuf_error(reply, "out of memory"), 0;
                }
                free(entries[i].member);
            }
            free(entries);
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            dbuf_int(reply, (long long)n);
            /* A real write, so it is logged to the AOF, replicated,
               and invalidates a WATCH on the destination. */
            return 1;
        }
        for (size_t i = 0; i < n; i++) free(entries[i].member);
        free(entries);
        dbuf_int(reply, (long long)n);
        return 0;
    }
    if (strcasecmp(cmd, "ZDIFFSTORE") == 0) {
        if (argc < 4) return dbuf_error(reply, "wrong number of arguments for 'zdiffstore' command"), 0;
        const char *dest = argv[1];
        long long numkeys;
        if (!parse_ll(argv[2], &numkeys) || numkeys < 1)
            return dbuf_error(reply, "at least 1 input key is needed for 'zdiffstore' command"), 0;
        if (argc < 3 + numkeys)
            return dbuf_error(reply, "wrong number of arguments for 'zdiffstore' command"), 0;
        /* Unlike ZUNIONSTORE / ZINTERSTORE there are no options here:
           the scores come from the first set, as in Redis, so any
           argument past the input keys is a syntax error. */
        if (argc > 3 + numkeys)
            return dbuf_error(reply, "syntax error"), 0;
        /* The type of every input key is checked before any set is
           read: a non-sorted-set key is a WRONGTYPE error, and a
           missing key counts as an empty set, as in Redis. The
           destination is not type-checked here, so it may hold any
           type — it is overwritten — and it may be one of the
           inputs, since the difference is computed before the
           destination is touched. */
        for (long long k = 0; k < numkeys; k++) {
            int t = store_type(g_store, argv[3 + k]);
            if (t != 0 && t != 5)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        /* Fetch the first set whole, in score order, then keep only
           the members no other input set holds, with the scores from
           the first set, as in ZDIFF. A member is tested with
           store_zscore, which answers 0 for a missing key, so the
           missing-key case needs no special casing. The kept members
           stay in score order, so the result needs no resort. */
        char **members = NULL;
        double *scores = NULL;
        size_t n = 0;
        int rc = store_zrange(g_store, argv[3], 0, -1, 0,
                              &members, &scores, &n);
        if (rc == -1)
            /* Unreachable: the type check above already rejected
               non-sorted-set keys, and the loop is single-threaded. */
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        struct zunion_entry *entries = NULL;
        size_t en = 0, ecap = 0;
        int failed = 0;
        for (size_t i = 0; i < n && !failed; i++) {
            int in_other = 0;
            for (long long k = 1; k < numkeys; k++) {
                double s;
                if (store_zscore(g_store, argv[3 + k], members[i], &s) == 1) {
                    in_other = 1;
                    break;
                }
            }
            if (in_other) {
                free(members[i]);
                members[i] = NULL;
                continue;
            }
            if (en == ecap) {
                size_t ncap = ecap ? ecap * 2 : 16;
                struct zunion_entry *grown =
                    realloc(entries, ncap * sizeof(*grown));
                if (!grown) {
                    failed = 1;
                    break;
                }
                entries = grown;
                ecap = ncap;
            }
            entries[en].member = members[i];
            entries[en].score = scores[i];
            members[i] = NULL;
            en++;
        }
        for (size_t i = 0; i < n; i++) free(members[i]);
        free(members);
        free(scores);
        if (failed) {
            for (size_t i = 0; i < en; i++) free(entries[i].member);
            free(entries);
            return dbuf_error(reply, "out of memory"), 0;
        }
        n = en;
        /* Only a real change is written: when the destination already
           holds exactly this sorted set — same members in score
           order with the same scores — the command changes nothing,
           so it is not logged, not replicated, and does not
           invalidate a WATCH, like a no-op ZADD. A non-sorted-set
           destination is always a change: it is overwritten. */
        int changed = 1;
        char **dmembers = NULL;
        double *dscores = NULL;
        size_t dn = 0;
        int drc = store_zrange(g_store, dest, 0, -1, 0,
                               &dmembers, &dscores, &dn);
        if (drc == 0 && dn == n) {
            changed = 0;
            for (size_t i = 0; i < n; i++) {
                if (strcmp(dmembers[i], entries[i].member) != 0 ||
                    dscores[i] != entries[i].score) {
                    changed = 1;
                    break;
                }
            }
        }
        for (size_t i = 0; i < dn; i++) free(dmembers[i]);
        free(dmembers);
        free(dscores);
        if (drc == -2) {
            for (size_t i = 0; i < n; i++) free(entries[i].member);
            free(entries);
            return dbuf_error(reply, "out of memory"), 0;
        }
        if (changed) {
            /* The destination is overwritten whatever it held, and
               its TTL is cleared with it, as in Redis; an empty
               result deletes it instead of leaving an empty set. */
            store_del(g_store, dest);
            for (size_t i = 0; i < n; i++) {
                long long zrc = store_zadd(g_store, dest, entries[i].member,
                                           entries[i].score);
                if (zrc == -2) {
                    /* The members already added were freed in the
                       loop above, so only this one and the ones not
                       yet written are still owned here. */
                    for (size_t j = i; j < n; j++) free(entries[j].member);
                    free(entries);
                    return dbuf_error(reply, "out of memory"), 0;
                }
                free(entries[i].member);
            }
            free(entries);
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
            dbuf_int(reply, (long long)n);
            /* A real write, so it is logged to the AOF, replicated,
               and invalidates a WATCH on the destination. */
            return 1;
        }
        for (size_t i = 0; i < n; i++) free(entries[i].member);
        free(entries);
        dbuf_int(reply, (long long)n);
        return 0;
    }
    if (strcasecmp(cmd, "ZCARD") == 0) {
        if (argc != 2) return dbuf_error(reply, "wrong number of arguments for 'zcard' command"), 0;
        long long n = store_zcard(g_store, argv[1]);
        if (n == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, n);
        return 0;
    }
    if (strcasecmp(cmd, "ZRANGE") == 0 || strcasecmp(cmd, "ZREVRANGE") == 0) {
        int reverse = strcasecmp(cmd, "ZREVRANGE") == 0;
        if (argc != 4 && argc != 5)
            return dbuf_error(reply, reverse ? "wrong number of arguments for 'zrevrange' command" : "wrong number of arguments for 'zrange' command"), 0;
        long long start, stop;
        if (!parse_ll(argv[2], &start) || !parse_ll(argv[3], &stop))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        int withscores = 0;
        if (argc == 5) {
            if (strcasecmp(argv[4], "WITHSCORES") != 0)
                return dbuf_error(reply, "syntax error"), 0;
            withscores = 1;
        }
        char **members = NULL;
        double *scores = NULL;
        size_t n = 0;
        int rc = store_zrange(g_store, argv[1], start, stop, reverse,
                              &members, &scores, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, (long long)(withscores ? n * 2 : n));
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, members[i], strlen(members[i]));
            if (withscores) {
                char buf[32];
                format_score(buf, sizeof(buf), scores[i]);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            free(members[i]);
        }
        free(members);
        free(scores);
        return 0;
    }
    if (strcasecmp(cmd, "ZRANGEBYSCORE") == 0 ||
        strcasecmp(cmd, "ZREVRANGEBYSCORE") == 0) {
        /* ZREVRANGEBYSCORE takes its bounds max-first, as in Redis,
           and returns the matches highest score first; the bound
           parsing, WITHSCORES and LIMIT handling are otherwise the
           same as ZRANGEBYSCORE. */
        int reverse = strcasecmp(cmd, "ZREVRANGEBYSCORE") == 0;
        if (argc < 4)
            return dbuf_error(reply, reverse ? "wrong number of arguments for 'zrevrangebyscore' command" : "wrong number of arguments for 'zrangebyscore' command"), 0;
        double min, max;
        int min_excl, max_excl;
        if (reverse) {
            if (!parse_score_bound(argv[2], &max, &max_excl) ||
                !parse_score_bound(argv[3], &min, &min_excl))
                return dbuf_error(reply, "value is not a valid float"), 0;
        } else if (!parse_score_bound(argv[2], &min, &min_excl) ||
                   !parse_score_bound(argv[3], &max, &max_excl)) {
            return dbuf_error(reply, "value is not a valid float"), 0;
        }
        int withscores = 0;
        int have_limit = 0;
        long long offset = 0, count = -1;
        for (int i = 4; i < argc; i++) {
            if (strcasecmp(argv[i], "WITHSCORES") == 0) {
                withscores = 1;
            } else if (strcasecmp(argv[i], "LIMIT") == 0) {
                if (i + 2 >= argc || have_limit)
                    return dbuf_error(reply, "syntax error"), 0;
                if (!parse_ll(argv[i + 1], &offset) ||
                    !parse_ll(argv[i + 2], &count) || offset < 0)
                    return dbuf_error(reply, "syntax error"), 0;
                have_limit = 1;
                i += 2;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        char **members = NULL;
        double *scores = NULL;
        size_t n = 0;
        int rc = store_zrangebyscore(g_store, argv[1], min, min_excl,
                                     max, max_excl, offset, count, reverse,
                                     &members, &scores, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, (long long)(withscores ? n * 2 : n));
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, members[i], strlen(members[i]));
            if (withscores) {
                char buf[32];
                format_score(buf, sizeof(buf), scores[i]);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            free(members[i]);
        }
        free(members);
        free(scores);
        return 0;
    }
    if (strcasecmp(cmd, "ZRANGEBYLEX") == 0 ||
        strcasecmp(cmd, "ZREVRANGEBYLEX") == 0) {
        /* ZREVRANGEBYLEX is the deprecated max-first spelling of
           ZRANGEBYLEX ... REV, as in Redis: it always returns
           reverse member order and takes no REV token of its own.
           Bounds are otherwise the same. */
        int reverse_cmd = strcasecmp(cmd, "ZREVRANGEBYLEX") == 0;
        if (argc < 4)
            return dbuf_error(reply, reverse_cmd ? "wrong number of arguments for 'zrevrangebylex' command" : "wrong number of arguments for 'zrangebylex' command"), 0;
        /* Bounds are min first, or max first with REV (and always
           max first for ZREVRANGEBYLEX), as in Redis: "-" is -inf
           (min only), "+" is +inf (max only), "[x" is inclusive
           and "(x" exclusive. A bare member or the wrong infinity
           is a syntax error. REV may come before or after LIMIT,
           so scan for it first — a LIMIT argument that happens to
           read "REV" still fails LIMIT parsing below, so the reply
           stays a syntax error either way. */
        int rev = reverse_cmd;
        if (!reverse_cmd)
            for (int i = 4; i < argc; i++)
                if (strcasecmp(argv[i], "REV") == 0) rev = 1;
        const char *lo = rev ? argv[3] : argv[2];
        const char *hi = rev ? argv[2] : argv[3];
        const char *lo_bound = NULL, *hi_bound = NULL;
        int min_excl = 0, max_excl = 0;
        int lo_kind = parse_lex_bound(lo, &lo_bound, &min_excl);
        int hi_kind = parse_lex_bound(hi, &hi_bound, &max_excl);
        if (lo_kind == 0 || hi_kind == 0 || lo_kind == 2 || hi_kind == 1)
            return dbuf_error(reply, "syntax error"), 0;
        const char *min = lo_kind == 3 ? lo_bound : NULL;
        const char *max = hi_kind == 3 ? hi_bound : NULL;
        int have_limit = 0, seen_rev = 0;
        long long offset = 0, count = -1;
        for (int i = 4; i < argc; i++) {
            if (strcasecmp(argv[i], "REV") == 0) {
                if (reverse_cmd || seen_rev)
                    return dbuf_error(reply, "syntax error"), 0;
                seen_rev = 1;
            } else if (strcasecmp(argv[i], "LIMIT") == 0) {
                if (i + 2 >= argc || have_limit)
                    return dbuf_error(reply, "syntax error"), 0;
                if (!parse_ll(argv[i + 1], &offset) ||
                    !parse_ll(argv[i + 2], &count) || offset < 0)
                    return dbuf_error(reply, "syntax error"), 0;
                have_limit = 1;
                i += 2;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        char **members = NULL;
        size_t n = 0;
        int rc = store_zrangebylex(g_store, argv[1], min, min_excl,
                                   max, max_excl, offset, count, rev,
                                   &members, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, (long long)n);
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, members[i], strlen(members[i]));
            free(members[i]);
        }
        free(members);
        return 0;
    }
    if (strcasecmp(cmd, "ZLEXCOUNT") == 0) {
        if (argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'zlexcount' command"), 0;
        /* Same bounds as ZRANGEBYLEX, but no REV: the count does
           not depend on order, so the bounds are always min first.
           "-" is -inf (min only), "+" is +inf (max only), "[x" is
           inclusive and "(x" exclusive; a bare member or the wrong
           infinity is a syntax error. */
        const char *lo_bound = NULL, *hi_bound = NULL;
        int min_excl = 0, max_excl = 0;
        int lo_kind = parse_lex_bound(argv[2], &lo_bound, &min_excl);
        int hi_kind = parse_lex_bound(argv[3], &hi_bound, &max_excl);
        if (lo_kind == 0 || hi_kind == 0 || lo_kind == 2 || hi_kind == 1)
            return dbuf_error(reply, "syntax error"), 0;
        const char *min = lo_kind == 3 ? lo_bound : NULL;
        const char *max = hi_kind == 3 ? hi_bound : NULL;
        long long n = store_zlexcount(g_store, argv[1], min, min_excl,
                                      max, max_excl);
        if (n == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, n);
        return 0;
    }
    if (strcasecmp(cmd, "ZCOUNT") == 0) {
        if (argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'zcount' command"), 0;
        /* Same bounds as ZRANGEBYSCORE: a plain double, "-inf" /
           "+inf", or a leading '(' for an exclusive endpoint. */
        double min, max;
        int min_excl, max_excl;
        if (!parse_score_bound(argv[2], &min, &min_excl) ||
            !parse_score_bound(argv[3], &max, &max_excl))
            return dbuf_error(reply, "value is not a valid float"), 0;
        long long n = store_zcount(g_store, argv[1], min, min_excl,
                                   max, max_excl);
        if (n == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, n);
        return 0;
    }
    if (strcasecmp(cmd, "ZREMRANGEBYSCORE") == 0) {
        if (argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'zremrangebyscore' command"), 0;
        /* Same bounds as ZRANGEBYSCORE: a plain double, "-inf" /
           "+inf", or a leading '(' for an exclusive endpoint. */
        double min, max;
        int min_excl, max_excl;
        if (!parse_score_bound(argv[2], &min, &min_excl) ||
            !parse_score_bound(argv[3], &max, &max_excl))
            return dbuf_error(reply, "value is not a valid float"), 0;
        long long removed = store_zremrangebyscore(g_store, argv[1], min,
                                                   min_excl, max, max_excl);
        if (removed == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, removed);
        /* A removal is logged to the AOF and replicated, and it
           invalidates WATCH on the key; removing nothing is a
           no-op, so it is neither. */
        return removed > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "ZREMRANGEBYRANK") == 0) {
        if (argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'zremrangebyrank' command"), 0;
        /* Ranks are 0-based and negative indices count from the
           end, as in ZRANGE. */
        long long start, stop;
        if (!parse_ll(argv[2], &start) || !parse_ll(argv[3], &stop))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        long long removed = store_zremrangebyrank(g_store, argv[1], start, stop);
        if (removed == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, removed);
        /* A removal is logged to the AOF and replicated, and it
           invalidates WATCH on the key; removing nothing is a
           no-op, so it is neither. */
        return removed > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "ZREMRANGEBYLEX") == 0) {
        if (argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'zremrangebylex' command"), 0;
        /* Same bounds as ZRANGEBYLEX, but no REV: the removed set
           does not depend on order, so the bounds are always min
           first. "-" is -inf (min only), "+" is +inf (max only),
           "[x" is inclusive and "(x" exclusive; a bare member or
           the wrong infinity is a syntax error. */
        const char *lo_bound = NULL, *hi_bound = NULL;
        int min_excl = 0, max_excl = 0;
        int lo_kind = parse_lex_bound(argv[2], &lo_bound, &min_excl);
        int hi_kind = parse_lex_bound(argv[3], &hi_bound, &max_excl);
        if (lo_kind == 0 || hi_kind == 0 || lo_kind == 2 || hi_kind == 1)
            return dbuf_error(reply, "syntax error"), 0;
        const char *min = lo_kind == 3 ? lo_bound : NULL;
        const char *max = hi_kind == 3 ? hi_bound : NULL;
        long long removed = store_zremrangebylex(g_store, argv[1], min,
                                                 min_excl, max, max_excl);
        if (removed == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        dbuf_int(reply, removed);
        /* A removal is logged to the AOF and replicated, and it
           invalidates WATCH on the key; removing nothing is a
           no-op, so it is neither. */
        return removed > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "ZREM") == 0) {
        if (argc < 3) return dbuf_error(reply, "wrong number of arguments for 'zrem' command"), 0;
        long long removed = 0;
        for (int i = 2; i < argc; i++) {
            long long rc = store_zrem(g_store, argv[1], argv[i]);
            if (rc == -1)
                return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
            removed += rc;
        }
        dbuf_int(reply, removed);
        return removed > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "ZRANK") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'zrank' command"), 0;
        long long rank;
        int rc = store_zrank(g_store, argv[1], argv[2], 0, &rank);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == 0) return dbuf_null(reply), 0;
        dbuf_int(reply, rank);
        return 0;
    }
    if (strcasecmp(cmd, "ZREVRANK") == 0) {
        if (argc != 3) return dbuf_error(reply, "wrong number of arguments for 'zrevrank' command"), 0;
        long long rank;
        int rc = store_zrank(g_store, argv[1], argv[2], 1, &rank);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == 0) return dbuf_null(reply), 0;
        dbuf_int(reply, rank);
        return 0;
    }
    if (strcasecmp(cmd, "ZINCRBY") == 0) {
        if (argc != 4) return dbuf_error(reply, "wrong number of arguments for 'zincrby' command"), 0;
        double incr;
        if (!parse_double(argv[2], &incr))
            return dbuf_error(reply, "value is not a valid float"), 0;
        double next;
        int rc = store_zincrby(g_store, argv[1], argv[3], incr, &next);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        char buf[32];
        format_score(buf, sizeof(buf), next);
        dbuf_bulk(reply, buf, strlen(buf));
        /* A 0 increment on an existing member changes nothing, so
           like the ZADD no-op it is neither logged nor a WATCH
           invalidation. */
        return rc == 2 ? 0 : 1;
    }
    if (strcasecmp(cmd, "ZPOPMIN") == 0 || strcasecmp(cmd, "ZPOPMAX") == 0) {
        int from_max = strcasecmp(cmd, "ZPOPMAX") == 0;
        if (argc != 2 && argc != 3)
            return dbuf_error(reply, from_max ? "wrong number of arguments for 'zpopmax' command" : "wrong number of arguments for 'zpopmin' command"), 0;
        long long count = 1;
        if (argc == 3) {
            if (!parse_ll(argv[2], &count))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
            if (count < 1)
                return dbuf_error(reply, "value is out of range, must be positive"), 0;
        }
        char **members = NULL;
        double *scores = NULL;
        size_t n = 0;
        int rc = store_zpop(g_store, argv[1], count, from_max,
                            &members, &scores, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, (long long)(n * 2));
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, members[i], strlen(members[i]));
            char buf[32];
            format_score(buf, sizeof(buf), scores[i]);
            dbuf_bulk(reply, buf, strlen(buf));
            free(members[i]);
        }
        free(members);
        free(scores);
        /* A pop that removed nothing (a missing key) logs nothing;
           a real pop is logged and replicated as the raw command,
           which replays identically — the popped members are
           determined by the sorted order, so a replica pops the
           same ones. */
        return n > 0 ? 1 : 0;
    }
    if (strcasecmp(cmd, "ZMPOP") == 0 || strcasecmp(cmd, "BZMPOP") == 0 ||
        strcasecmp(cmd, "BZPOPMIN") == 0 || strcasecmp(cmd, "BZPOPMAX") == 0) {
        /* ZMPOP numkeys key ... <MIN|MAX> [COUNT count] pops from
           the first non-empty sorted set, answering nested
           [member, score] pairs; BZMPOP timeout numkeys ... is
           its blocking form and BZPOPMIN/BZPOPMAX key ...
           timeout the single-element ones, with the same
           dispatch contract as BLMPOP above: try once here,
           park only on the live path, rewrite a real pop as
           the plain pop it performed. */
        int blocking = strcasecmp(cmd, "ZMPOP") != 0;
        MpopBlock b;
        if (mpop_parse(argv, argc, blocking, &b, reply) != 0) return 0;
        int rc = mpop_try(&b, 0, reply);
        if (rc == 1) {
            int rargc = 0;
            char **rargv = mpop_rewrite_argv(&b, &rargc);
            if (rargv) rewrite_set(rargv, rargc);
            mpop_block_free(&b);
            return 1;
        }
        mpop_block_free(&b);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (blocking) return dbuf_null_array(reply), 0;
        return dbuf_null(reply), 0;
    }
    if (strcasecmp(cmd, "ZRANDMEMBER") == 0) {
        if (argc != 2 && argc != 3 && argc != 4)
            return dbuf_error(reply, "wrong number of arguments for 'zrandmember' command"), 0;
        long long count = 0;
        int have_count = argc >= 3;
        int withscores = 0;
        if (have_count) {
            if (!parse_ll(argv[2], &count))
                return dbuf_error(reply, "value is not an integer or out of range"), 0;
        }
        if (argc == 4) {
            if (strcasecmp(argv[3], "WITHSCORES") != 0)
                return dbuf_error(reply, "syntax error"), 0;
            withscores = 1;
        }
        char **members = NULL;
        double *scores = NULL;
        size_t n = 0;
        /* A bare ZRANDMEMBER is one member, or nil when the key is
           missing; it reuses the count path with count 1. */
        int rc = store_zrandmember(g_store, argv[1], have_count ? count : 1,
                                   &members, &scores, &n);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (!have_count) {
            if (n == 0) {
                free(members);
                free(scores);
                return dbuf_null(reply), 0;
            }
            dbuf_bulk(reply, members[0], strlen(members[0]));
            free(members[0]);
            free(members);
            free(scores);
            return 0;
        }
        dbuf_array_header(reply, (long long)(withscores ? n * 2 : n));
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, members[i], strlen(members[i]));
            if (withscores) {
                char buf[32];
                format_score(buf, sizeof(buf), scores[i]);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            free(members[i]);
        }
        free(members);
        free(scores);
        return 0;
    }
    if (strcasecmp(cmd, "ZSCAN") == 0) {
        if (argc < 3)
            return dbuf_error(reply, "wrong number of arguments for 'zscan' command"), 0;
        /* The cursor is a skip-list rank, an unsigned decimal
           integer, as in SCAN; anything else is the same
           "invalid cursor" error. */
        unsigned long long cursor = 0;
        if (!*argv[2])
            return dbuf_error(reply, "invalid cursor"), 0;
        for (const char *p = argv[2]; *p; p++) {
            if (*p < '0' || *p > '9')
                return dbuf_error(reply, "invalid cursor"), 0;
            cursor = cursor * 10 + (unsigned long long)(*p - '0');
        }
        const char *pattern = "*";
        long long count = 10; /* Redis's default COUNT */
        int withscores = 0;
        int seen_match = 0, seen_count = 0, seen_withscores = 0;
        for (int i = 3; i < argc; i++) {
            if (strcasecmp(argv[i], "MATCH") == 0) {
                if (seen_match || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                seen_match = 1;
                pattern = argv[++i];
            } else if (strcasecmp(argv[i], "COUNT") == 0) {
                if (seen_count || i + 1 >= argc)
                    return dbuf_error(reply, "syntax error"), 0;
                seen_count = 1;
                long long n;
                if (!parse_ll(argv[++i], &n))
                    return dbuf_error(reply, "value is not an integer or out of range"), 0;
                if (n < 0)
                    return dbuf_error(reply, "syntax error"), 0;
                count = n;
            } else if (strcasecmp(argv[i], "WITHSCORES") == 0) {
                if (seen_withscores)
                    return dbuf_error(reply, "syntax error"), 0;
                seen_withscores = 1;
                withscores = 1;
            } else {
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        char **members = NULL;
        double *scores = NULL;
        size_t n = 0;
        unsigned long long next = 0;
        int rc = store_zscan(g_store, argv[1], cursor, pattern,
                             (size_t)count, &members, &scores, &n, &next);
        if (rc == -1)
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        if (rc == -2)
            return dbuf_error(reply, "out of memory"), 0;
        dbuf_array_header(reply, 2);
        char curbuf[32];
        snprintf(curbuf, sizeof(curbuf), "%llu", next);
        dbuf_bulk(reply, curbuf, strlen(curbuf));
        dbuf_array_header(reply, (long long)(withscores ? n * 2 : n));
        for (size_t i = 0; i < n; i++) {
            dbuf_bulk(reply, members[i], strlen(members[i]));
            if (withscores) {
                char buf[32];
                format_score(buf, sizeof(buf), scores[i]);
                dbuf_bulk(reply, buf, strlen(buf));
            }
            free(members[i]);
        }
        free(members);
        free(scores);
        return 0;
    }
    if (strcasecmp(cmd, "FLUSHALL") == 0 ||
        strcasecmp(cmd, "FLUSHDB") == 0) {
        /* FLUSHDB [ASYNC | SYNC] / FLUSHALL [ASYNC | SYNC] — delete
           every key and answer OK, as in Redis. cinder has only one
           database, so the two commands do the same thing here (in
           Redis FLUSHDB clears the selected database and FLUSHALL
           clears them all). The optional ASYNC/SYNC token is
           validated as Redis validates it — anything else, or any
           further argument, is a syntax error and flushes nothing —
           but the flush itself is always synchronous: there is no
           lazy-free thread to hand the old dataset to, the same
           honesty UNLINK already documents. A flush is a mutation
           even on an empty dataset (Redis dirties the dataset and
           propagates it regardless), so it is always AOF-logged and
           replicated under its own name, and store_flush bumps the
           flush generation so it invalidates every WATCH, even one
           on a key that never existed. */
        if (argc > 2 ||
            (argc == 2 && strcasecmp(argv[1], "ASYNC") != 0 &&
                          strcasecmp(argv[1], "SYNC") != 0))
            return dbuf_error(reply, "syntax error"), 0;
        store_flush(g_store);
        dbuf_simple(reply, "OK");
        return 1;
    }
    if (strcasecmp(cmd, "DBSIZE") == 0) {
        dbuf_int(reply, (long long)store_size(g_store));
        return 0;
    }
    if (strcasecmp(cmd, "RANDOMKEY") == 0) {
        /* RANDOMKEY — one live key chosen uniformly at random, or
           nil when the dataset is empty, as in Redis. Expired keys
           are never picked (store_randomkey purges them lazily,
           as KEYS does, so a dataset of only expired keys answers
           nil). A read, so nothing is AOF-logged or replicated,
           no WATCH is invalidated by the pick itself, and it is
           safe to run on a replica. */
        if (argc != 1)
            return dbuf_error(reply, "wrong number of arguments for 'randomkey' command"), 0;
        char *key = NULL;
        if (store_randomkey(g_store, &key) == -2)
            return dbuf_error(reply, "out of memory"), 0;
        if (!key)
            return dbuf_null(reply), 0;
        dbuf_bulk(reply, key, strlen(key));
        free(key);
        return 0;
    }
    if (strcasecmp(cmd, "SORT") == 0 ||
        strcasecmp(cmd, "SORT_RO") == 0) {
        /* SORT key [BY pattern] [LIMIT offset count]
           [GET pattern ...] [ASC | DESC] [ALPHA]
           [STORE destination] — the elements of a list, set, or
           sorted set in sorted order, as in Redis. The default
           order is numeric ascending: every element (or, with BY,
           every external weight) must parse as a double, and one
           that does not is Redis's "One or more scores can't be
           converted into double" error (checked over the whole
           key, before LIMIT applies, as in Redis). BY pattern
           sorts by the external values the pattern names (first
           '*' replaced by the element, "->field" after it reading
           a hash field); a missing or wrong-type weight counts as
           0 numerically and sorts before any present value under
           ALPHA. A BY pattern with no '*' (BY nosort) skips
           sorting: a list keeps its order, a sorted set its score
           order, DESC reversing either, and a set stored with
           STORE is forced ALPHA, as in Redis, so the stored list
           is deterministic. Each GET pattern answers one value
           per element in the slice, in pattern order ("#" is the
           element itself, a missing or wrong-type lookup, or a
           pattern with no '*', is nil); without GET the elements
           themselves are answered. ALPHA compares bytewise
           instead, DESC is the exact reverse of ASC, and equal
           scores break ties by member name so the order is
           deterministic. LIMIT skips offset elements of the
           ordered result and returns at most count (a negative
           count means all the rest, a negative offset is clamped
           to 0, as in Redis). A missing key answers an empty
           array; a string, hash, or stream key is WRONGTYPE.
           Options may come in any order and the last of a
           repeated option wins, as in Redis (GET accumulates).
           STORE writes the answered values to the destination as
           a list — overwriting whatever it held, clearing its
           TTL, deleting it when the slice is empty, a nil GET
           stored as an empty string, as in Redis — and answers
           how many values were stored; the destination may be
           the source key or a BY/GET key, since every value is
           copied out before it is touched. Only a real change is
           a mutation: a STORE that reproduces the destination
           list exactly (same values in order, no TTL to clear),
           or an empty slice stored to a missing destination,
           changes nothing, so it is not AOF-logged or replicated
           and invalidates no WATCH, like the no-op SDIFFSTORE.
           A plain SORT is a read. SORT_RO is the read-only
           variant, as in Redis: exactly the same sort — BY/GET
           patterns, LIMIT, ASC/DESC, ALPHA, BY nosort — but
           STORE is refused, so it never writes, never logs to
           the AOF, and never replicates, and is safe to run on
           a replica. The refusal comes after the whole option
           list parses, so a malformed SORT_RO (a STORE with no
           destination, an unknown option) is the usual syntax
           error first, as in Redis. */
        int read_only = strcasecmp(cmd, "SORT_RO") == 0;
        if (argc < 2)
            return dbuf_error(reply, read_only
                ? "wrong number of arguments for 'sort_ro' command"
                : "wrong number of arguments for 'sort' command"), 0;
        long long limit_offset = 0, limit_count = -1;
        int desc = 0, alpha = 0, dontsort = 0;
        const char *store_dest = NULL;
        const char *by_pattern = NULL;
        const char **get_patterns = malloc((size_t)argc * sizeof(*get_patterns));
        if (!get_patterns)
            return dbuf_error(reply, "out of memory"), 0;
        int nget = 0;
        for (int i = 2; i < argc; i++) {
            if (strcasecmp(argv[i], "ASC") == 0) {
                desc = 0;
            } else if (strcasecmp(argv[i], "DESC") == 0) {
                desc = 1;
            } else if (strcasecmp(argv[i], "ALPHA") == 0) {
                alpha = 1;
            } else if (strcasecmp(argv[i], "LIMIT") == 0) {
                if (i + 2 >= argc) {
                    free(get_patterns);
                    return dbuf_error(reply, "syntax error"), 0;
                }
                if (!parse_ll(argv[i + 1], &limit_offset) ||
                    !parse_ll(argv[i + 2], &limit_count)) {
                    free(get_patterns);
                    return dbuf_error(reply, "value is not an integer or out of range"), 0;
                }
                i += 2;
            } else if (strcasecmp(argv[i], "STORE") == 0) {
                if (i + 1 >= argc) {
                    free(get_patterns);
                    return dbuf_error(reply, "syntax error"), 0;
                }
                store_dest = argv[++i];
            } else if (strcasecmp(argv[i], "BY") == 0) {
                if (i + 1 >= argc) {
                    free(get_patterns);
                    return dbuf_error(reply, "syntax error"), 0;
                }
                by_pattern = argv[++i];
                dontsort = strchr(by_pattern, '*') == NULL;
            } else if (strcasecmp(argv[i], "GET") == 0) {
                if (i + 1 >= argc) {
                    free(get_patterns);
                    return dbuf_error(reply, "syntax error"), 0;
                }
                get_patterns[nget++] = argv[++i];
            } else {
                free(get_patterns);
                return dbuf_error(reply, "syntax error"), 0;
            }
        }
        /* SORT_RO refuses STORE once the options have parsed
           cleanly, before the key is even looked at, so nothing
           is written whatever the source holds. */
        if (read_only && store_dest) {
            free(get_patterns);
            return dbuf_error(reply, "STORE is not compatible with the read-only variant"), 0;
        }
        int t = store_type(g_store, argv[1]);
        char **members = NULL;
        size_t n = 0;
        int rc = 0;
        if (t == 2) {
            rc = store_lrange(g_store, argv[1], 0, -1, &members, &n);
        } else if (t == 3) {
            rc = store_smembers(g_store, argv[1], &members, &n);
        } else if (t == 5) {
            double *scores = NULL;
            rc = store_zrange(g_store, argv[1], 0, -1, 0,
                              &members, &scores, &n);
            free(scores); /* SORT orders by the members, not scores */
        } else if (t != 0) {
            free(get_patterns);
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        if (rc == -1) {
            /* Unreachable: the type check above already rejected
               non-sortable keys, and the loop is single-threaded. */
            free(get_patterns);
            return dbuf_error(reply, "WRONGTYPE Operation against a key holding the wrong kind of value"), 0;
        }
        if (rc == -2) {
            free(get_patterns);
            return dbuf_error(reply, "out of memory"), 0;
        }
        /* A set has no order to keep, so BY nosort with STORE
           forces an ALPHA sort of the members, as in Redis. */
        if (dontsort && t == 3 && store_dest) {
            dontsort = 0;
            alpha = 1;
            by_pattern = NULL;
        }
        struct sort_entry *entries = NULL;
        if (n > 0) {
            entries = calloc(n, sizeof(*entries));
            if (!entries) {
                for (size_t i = 0; i < n; i++) free(members[i]);
                free(members);
                free(get_patterns);
                return dbuf_error(reply, "out of memory"), 0;
            }
        }
        for (size_t i = 0; i < n; i++) {
            entries[i].member = members[i];
            entries[i].orig = i;
            if (dontsort) continue;
            const char *weight = members[i];
            if (by_pattern) {
                entries[i].byval = sort_lookup(by_pattern, members[i]);
                weight = entries[i].byval; /* NULL: score stays 0 */
            }
            if (!alpha && weight &&
                !parse_double(weight, &entries[i].score)) {
                for (size_t j = 0; j < n; j++) {
                    free(members[j]);
                    free(entries[j].byval);
                }
                free(members);
                free(entries);
                free(get_patterns);
                return dbuf_error(reply, "One or more scores can't be converted into double"), 0;
            }
        }
        free(members);
        if (!dontsort && n > 1)
            qsort(entries, n, sizeof(*entries),
                  alpha ? cmp_sort_alpha : cmp_sort_numeric);
        /* The LIMIT slice of the ordered result: ordered index k
           (0-based, after offset) is entries[start + k] ascending
           and entries[n - 1 - start - k] descending. */
        size_t start = limit_offset < 0 ? 0 : (size_t)limit_offset;
        size_t slice = 0;
        if (start < n) {
            slice = n - start;
            if (limit_count >= 0 && (unsigned long long)limit_count < slice)
                slice = (size_t)limit_count;
        }
        /* Materialize the answered values (the elements, or one
           GET lookup per pattern per element, NULL for nil)
           before STORE can overwrite a key they came from. */
        size_t width = nget ? (size_t)nget : 1;
        size_t nout = slice * width;
        char **out = NULL;
        if (nout > 0) {
            out = calloc(nout, sizeof(*out));
            if (!out) {
                for (size_t i = 0; i < n; i++) {
                    free(entries[i].member);
                    free(entries[i].byval);
                }
                free(entries);
                free(get_patterns);
                return dbuf_error(reply, "out of memory"), 0;
            }
        }
        for (size_t k = 0; k < slice; k++) {
            size_t idx = desc ? n - 1 - start - k : start + k;
            if (!nget) {
                out[k] = strdup(entries[idx].member);
            } else {
                for (int g = 0; g < nget; g++)
                    out[k * width + (size_t)g] =
                        sort_lookup(get_patterns[g], entries[idx].member);
            }
        }
        free(get_patterns);
        for (size_t i = 0; i < n; i++) {
            free(entries[i].member);
            free(entries[i].byval);
        }
        free(entries);
        if (!store_dest) {
            dbuf_array_header(reply, (long long)nout);
            for (size_t k = 0; k < nout; k++) {
                if (out[k])
                    dbuf_bulk(reply, out[k], strlen(out[k]));
                else
                    dbuf_null(reply);
                free(out[k]);
            }
            free(out);
            return 0;
        }
        /* STORE: only a real change is written, as in SDIFFSTORE.
           An empty slice to a missing destination, or values the
           destination already holds as a list with no TTL to
           clear, changes nothing. A nil GET is stored as an
           empty string, as in Redis. */
        int changed = 1;
        if (nout == 0 && store_type(g_store, store_dest) == 0) {
            changed = 0;
        } else if (store_type(g_store, store_dest) == 2 &&
                   store_ttl_ms(g_store, store_dest) == -1) {
            char **dmembers = NULL;
            size_t dn = 0;
            int drc = store_lrange(g_store, store_dest, 0, -1,
                                   &dmembers, &dn);
            if (drc == -2) {
                for (size_t k = 0; k < nout; k++) free(out[k]);
                free(out);
                return dbuf_error(reply, "out of memory"), 0;
            }
            if (drc == 0 && dn == nout) {
                changed = 0;
                for (size_t k = 0; k < nout; k++) {
                    if (strcmp(dmembers[k], out[k] ? out[k] : "") != 0) {
                        changed = 1;
                        break;
                    }
                }
            }
            for (size_t i = 0; i < dn; i++) free(dmembers[i]);
            free(dmembers);
        }
        if (changed) {
            store_del(g_store, store_dest);
            for (size_t k = 0; k < nout; k++) {
                if (store_rpush(g_store, store_dest,
                                out[k] ? out[k] : "") == -2) {
                    for (size_t j = 0; j < nout; j++) free(out[j]);
                    free(out);
                    return dbuf_error(reply, "out of memory"), 0;
                }
            }
            if (g_max_entries) store_evict_lru(g_store, g_max_entries);
        }
        for (size_t k = 0; k < nout; k++) free(out[k]);
        free(out);
        dbuf_int(reply, (long long)nout);
        return changed ? 1 : 0;
    }
    if (strcasecmp(cmd, "SELECT") == 0) {
        /* SELECT index — switch the connection's logical database,
           as in Redis. cinder has only one database (the same fact
           FLUSHDB/FLUSHALL already document), so index 0 is the
           only valid selection and answers OK without moving
           anything; any other integer is Redis's own out-of-range
           error, exactly as a Redis configured with databases 1
           answers, and a non-integer is the usual not-an-integer
           error. Nothing is AOF-logged or replicated and no WATCH
           is invalidated: selecting the database you are already
           in changes no state. Inside MULTI it queues and runs at
           EXEC through here, as in Redis, so a bad index inside a
           transaction is an error element in the EXEC array and
           the rest of the queue still runs. */
        if (argc != 2)
            return dbuf_error(reply, "wrong number of arguments for 'select' command"), 0;
        long long index = 0;
        if (!parse_ll(argv[1], &index))
            return dbuf_error(reply, "value is not an integer or out of range"), 0;
        if (index != 0)
            return dbuf_error(reply, "DB index is out of range"), 0;
        dbuf_simple(reply, "OK");
        return 0;
    }
    if (strcasecmp(cmd, "INFO") == 0) {
        /* INFO [section ...] — section filtering, as in Redis
           (multiple sections since Redis 7.0). cinder emits eight
           sections — Server, Clients, Stats, Keyspace,
           Replication, Commandstats, Latencystats, Errorstats —
           and those names (case-insensitive, duplicates
           collapsed, output in that canonical order whatever
           order they were asked in) select them. No argument,
           `default`, `all`, and `everything` all answer the
           eight: cinder has no non-default or module sections
           for `all`/`everything` to add. A name cinder does not
           emit — a Redis section it has no counterpart for
           (`memory`, `persistence`, `cpu`, `cluster`,
           `sentinel`, `modules`; the other counters Redis files
           under Stats and Persistence live under
           Server/Keyspace here), or any other unknown word — is
           ignored, as Redis ignores a section it does not know, so
           `INFO bogus` answers an empty bulk string and
           `INFO server bogus` answers the Server section alone.
           Clients is `connected_clients` /
           `client_recent_max_input_buffer` /
           `client_recent_max_output_buffer` /
           `blocked_clients` /
           `tracking_clients` / `watching_clients` /
           `total_watching_keys` / `total_blocking_keys` /
           `total_blocking_keys_on_nokey` /
           `clients_in_timeout_table` counted live
           off the connection table (see info_clients_counts):
           normal clients only, replica connections and this
           node's link to its primary excluded, as in Redis,
           blocked the subset parked on a blocking command,
           tracking the subset with CLIENT TRACKING on, and
           watching the subset with a live WATCH,
           total_watching_keys the sum of their watch-set
           sizes, total_blocking_keys the sum of the
           key counts of the parked blocking commands, and
           total_blocking_keys_on_nokey the subset of those
           parked keys that do not exist in the store at the
           moment INFO runs (checked per parked key with a
           side-effect-free peek, so the report counts no
           keyspace lookup and purges nothing), and
           clients_in_timeout_table the subset of the blocked
           clients whose parked command carries a deadline (a
           non-zero timeout/BLOCK; timeout 0 waits forever and
           is not in the table, as in Redis -- cinder has no
           WAIT, so blocking commands are the only entries),
           and client_recent_max_input_buffer the biggest
           pending input buffer among the counted clients
           (the qbuf CLIENT INFO/LIST reports per connection:
           bytes read but not yet executed -- a partial
           command, a CLIENT PAUSE-held command and whatever
           is pipelined behind it, or commands pipelined
           behind a parked blocking command; the INFO request
           itself is already consumed and does not count, so
           an idle server reads 0, as in Redis), and
           client_recent_max_output_buffer the biggest
           pending output buffer among them (the obl CLIENT
           INFO/LIST reports per connection: reply bytes
           composed but not yet written to the socket -- a
           slow reader's undelivered replies, or replies to
           commands pipelined ahead of this INFO in the same
           batch; the INFO reply itself is not yet queued
           and does not count, so an idle server reads 0,
           as in Redis; a reply parked in the deferred
           queue under --aof-fsync always is not in obl and
           does not count until it is released into the
           output buffer).
           Stats is `instantaneous_ops_per_sec` /
           `instantaneous_input_kbps` /
           `instantaneous_output_kbps` (the command and net
           byte rates sampled from total_commands_processed
           and total_net_input_bytes / total_net_output_bytes
           over the last 1.6 s at most -- see the sampler at
           the top of the file; kbps is bytes per second /
           1024 with two decimals, as in Redis; 0 until the
           sample window spans 100 ms and again once it has
           aged out on an idle server, and CONFIG RESETSTAT
           clears the window), then
           `sync_full` / `sync_partial_ok` /
           `sync_partial_err` (full syncs served, partial
           resyncs answered +CONTINUE, and partial resyncs
           refused and fallen back to a full sync -- see the
           counters at the top of the file), then
           `total_error_replies` (dispatched commands whose
           reply was a top-level error, counted where
           errorstats sees it -- same counter comment), ahead
           of `total_reads_processed` /
           `total_writes_processed`, Redis's relative order:
           read and write events on
           client sockets, as in Redis, not read/write commands
           (see the counters at the top of the file) -- one per
           read()/write() that transferred bytes, so this INFO's
           own request read is already counted and its reply
           write is not -- then `eventloop_cycles`, turns of
           the epoll loop, one per epoll_wait that returns,
           timeout turns included, so it advances on an idle
           server too and this INFO's own cycle is already in
           it (same counter comment), then
           `eventloop_duration_sum`, the processing time of
           completed cycles in microseconds, the time blocked
           in epoll_wait excluded and this INFO's own cycle
           not yet in it (same counter comment), then
           `eventloop_duration_cmd_sum`, the command-execution
           share of that processing time, summed where
           dispatch times each command, so this INFO lands
           from the next one on (same counter comment), then
           `instantaneous_eventloop_cycles_per_sec`, the
           recent cycle rate sampled from eventloop_cycles
           on loop turns, so an idle server reads its timeout
           cadence rather than 0, then
           `instantaneous_eventloop_duration_usec`, the
           recent average processing time of a cycle in
           microseconds -- eventloop_duration_sum's growth
           over the same sample window divided by
           eventloop_cycles' growth, the blocked wait
           excluded (same sampler comment), then
           `tracking_total_keys` / `tracking_total_items` /
           `tracking_total_prefixes`, the size of the
           CLIENT TRACKING table counted live off the
           connection table (see info_tracking_counts):
           distinct keys tracked in the default mode, the
           per-connection entries behind them, so a key two
           connections track is one key and two items, and
           the distinct BCAST prefixes, so a prefix two
           connections broadcast on is one prefix; BCAST
           connections keep no read table and contribute
           to neither of the first two, and default-mode
           connections contribute no prefixes. State, not
           statistics, like tracking_clients. Then
           `unexpected_error_replies`, the subset of
           total_error_replies streamed from the primary
           (see the counter at the top of the file), in
           Redis's place after the tracking totals, then
           `dump_payload_sanitizations`, client DUMP payloads
           put through RESTORE's whole-payload validation
           (same counter comment), in Redis's place after
           that, then `total_net_repl_input_bytes` /
           `total_net_repl_output_bytes`, the replication
           share of the Server section's net byte counters
           (same counter comment), then
           `instantaneous_input_repl_kbps` /
           `instantaneous_output_repl_kbps`, that pair's
           rates sampled from those counters on the same
           ring as the net kbps pair at the top of the
           section (same sampler comment), so normal client
           traffic moves the total rates and not these, a
           primary's streamed writes are its output rate,
           and a replica's are its input rate, then
           `concurrent_connections_peak`, the high-water
           mark of connected_clients, updated in the accept
           loop (see the counter at the top of the file), so
           a replica connection counts at accept, while it is
           still a normal client, and the outbound link to a
           primary never counts, then `rdb_saves`, completed
           snapshot saves -- a SAVE that wrote dump.rdb or a
           BGSAVE whose worker landed it (see the counter by
           the save status block); a failed save, a BGSAVE
           refused while one is in progress, and a snapshot
           received over the replication link count nothing,
           then `rdb_changes_since_last_save`, mutating
           commands propagated since the last snapshot that
           landed (same block): one per command that changed
           state, reads and no-op writes counting nothing, a
           SAVE clearing it, a BGSAVE clearing only the
           changes its snapshot held (writes during the save
           stay counted), a failed save clearing nothing,
           then `rdb_last_bgsave_time_sec`, how long the last
           BGSAVE took in whole seconds (serialize plus the
           worker's write), -1 until one finishes, a
           synchronous SAVE not moving it (same block), then
           `rdb_current_bgsave_time_sec`, the in-flight
           BGSAVE's age in whole seconds from that same
           start, -1 when none is in flight, then
           `rdb_last_cow_size`, the byte size of the last
           BGSAVE's serialized snapshot buffer -- cinder
           does not fork, so that buffer is its
           copy-on-write counterpart -- 0 until one
           finishes, a synchronous SAVE not moving it
           (same block), then
           `rdb_last_load_keys_expired`, how many keys
           the snapshot load at startup dropped as
           already expired, 0 when there was no snapshot
           to load, a SAVE or BGSAVE not moving it (same
           block), then
           `rdb_last_load_keys_loaded`, how many keys
           that same load actually restored, 0 when
           there was no snapshot to load, a SAVE or
           BGSAVE not moving it (same block), then
           `aof_enabled`, whether the append-only file
           is on, as in Redis: always 1 in cinder --
           the AOF is opened at startup (a server that
           cannot open it does not start), CONFIG GET
           appendonly answers yes and CONFIG SET
           appendonly is refused, so no setting turns
           it off; appendfsync chooses how it syncs,
           not whether it exists, then
           `aof_rewrite_in_progress`, whether an AOF
           rewrite is running, as in Redis: always 0
           in cinder -- it has no AOF rewrite (no
           BGREWRITEAOF; the AOF is only appended to
           and replayed, and compaction is the
           snapshot's job), so no rewrite is ever in
           flight, during a SAVE or BGSAVE included,
           then
           `aof_rewrite_scheduled`, whether an AOF
           rewrite is scheduled to run, as in Redis:
           always 0 in cinder -- with no AOF rewrite
           there is nothing to schedule (in Redis a
           rewrite asked for during a BGSAVE waits;
           cinder's SAVE/BGSAVE schedule no rewrite
           either), then
           `aof_last_rewrite_time_sec`, how long the
           last AOF rewrite took in whole seconds, as
           in Redis: always -1 in cinder -- with no
           AOF rewrite none has ever finished (in
           Redis -1 stands until the first rewrite
           completes; a SAVE or BGSAVE is a snapshot,
           not a rewrite, and does not move it), then
           `aof_current_rewrite_time_sec`, how long
           the in-flight AOF rewrite has been running
           in whole seconds, as in Redis: always -1
           in cinder -- with no AOF rewrite none is
           ever in flight (in Redis -1 stands when
           no rewrite is running; a SAVE or BGSAVE
           is a snapshot, not a rewrite, and does
           not move it), then
           `aof_last_bgrewrite_status`, whether the
           last AOF rewrite succeeded, as in Redis:
           always ok in cinder -- with no AOF
           rewrite none has ever run, let alone
           failed (in Redis ok stands until a
           rewrite fails, when it reads err; a SAVE
           or BGSAVE is a snapshot, not a rewrite,
           and does not move it), then
           `aof_last_write_status`, whether the last
           AOF write succeeded, as in Redis: ok while
           writes and their fdatasyncs land, err from
           the first failed write or sync until a sync
           covering every append succeeds again (a
           failed write's bytes stay staged and are
           retried, so err stands while any append is
           still unwritten), then
           `aof_last_cow_size`, the copy-on-write
           memory the last AOF rewrite used, in
           bytes, as in Redis: always 0 in cinder --
           with no AOF rewrite none has ever run to
           copy pages (in Redis 0 stands until the
           first rewrite; a SAVE or BGSAVE is a
           snapshot, not a rewrite, and does not
           move it), then
           `aof_current_cow_size`, the copy-on-write
           memory the in-flight AOF rewrite is
           using, in bytes, as in Redis: always 0
           in cinder -- with no AOF rewrite none
           is ever in flight to copy pages (in
           Redis 0 stands when no rewrite is
           running; a SAVE or BGSAVE is a
           snapshot, not a rewrite, and does not
           move it).
           CONFIG RESETSTAT zeroes all fourteen counters,
           clears the instantaneous-rate sample windows,
           resets the peak to the current connected-client
           count, and leaves the tracking table,
           rdb_changes_since_last_save,
           rdb_last_bgsave_time_sec,
           rdb_current_bgsave_time_sec,
           rdb_last_cow_size,
           rdb_last_load_keys_expired,
           rdb_last_load_keys_loaded, aof_enabled,
           aof_rewrite_in_progress,
           aof_rewrite_scheduled,
           aof_last_rewrite_time_sec,
           aof_current_rewrite_time_sec,
           aof_last_bgrewrite_status,
           aof_last_write_status,
           aof_last_cow_size and
           aof_current_cow_size alone -- the
           latter fifteen are persistence
           state, not statistics, as in Redis.
           Commandstats is one
           `cmdstat_<command>` line per command with recorded
           calls, in COMMAND-table order,
           in Redis's shape (`calls`, `usec`, `usec_per_call`,
           `rejected_calls`, `failed_calls`; a command only ever
           refused at the NOAUTH gate still gets a line, with
           calls=0 -- see the LATENCY section above
           dispatch_inner). Latencystats is one
           `latency_percentiles_usec_<command>` line per command
           with histogrammed calls (bucket bounds at the
           latency-tracking-info-percentiles percentiles,
           p50/p99/p99.9 by default; same section of the
           code). Errorstats is one
           `errorstat_<code>:count=<n>` line per wire error code
           seen since the last CONFIG RESETSTAT, in code order,
           counted at the same dispatch point (same section of
           the code). This INFO call itself is
           recorded after it answers, so it appears from the next
           INFO on. Read-only: nothing is logged or replicated,
           and it is safe to run on a replica. */
        int want_server = argc == 1;
        int want_clients = argc == 1;
        int want_stats = argc == 1;
        int want_keyspace = argc == 1;
        int want_replication = argc == 1;
        int want_commandstats = argc == 1;
        int want_latencystats = argc == 1;
        int want_errorstats = argc == 1;
        for (int i = 1; i < argc; i++) {
            if (strcasecmp(argv[i], "server") == 0)
                want_server = 1;
            else if (strcasecmp(argv[i], "clients") == 0)
                want_clients = 1;
            else if (strcasecmp(argv[i], "stats") == 0)
                want_stats = 1;
            else if (strcasecmp(argv[i], "keyspace") == 0)
                want_keyspace = 1;
            else if (strcasecmp(argv[i], "replication") == 0)
                want_replication = 1;
            else if (strcasecmp(argv[i], "commandstats") == 0)
                want_commandstats = 1;
            else if (strcasecmp(argv[i], "latencystats") == 0)
                want_latencystats = 1;
            else if (strcasecmp(argv[i], "errorstats") == 0)
                want_errorstats = 1;
            else if (strcasecmp(argv[i], "default") == 0 ||
                     strcasecmp(argv[i], "all") == 0 ||
                     strcasecmp(argv[i], "everything") == 0)
                want_server = want_clients = want_stats =
                    want_keyspace = want_replication =
                        want_commandstats = want_latencystats =
                            want_errorstats = 1;
            /* Unknown section: ignored, as in Redis. */
        }
        Dbuf info = {0};
        if (want_server) {
            dbuf_putf(&info, "# Server\r\n");
            dbuf_putf(&info, "cinder_version:%s\r\n", CINDER_VERSION);
            dbuf_putf(&info, "uptime_in_seconds:%lld\r\n", (now_ms() - g_start_ms) / 1000);
            dbuf_putf(&info, "total_commands_processed:%lld\r\n", g_commands_processed);
            dbuf_putf(&info, "total_connections_received:%lld\r\n",
                          g_connections_received);
            dbuf_putf(&info, "total_net_input_bytes:%lld\r\n",
                          g_net_input_bytes);
            dbuf_putf(&info, "total_net_output_bytes:%lld\r\n",
                          g_net_output_bytes);
            dbuf_putf(&info, "threads:%d\r\n", g_nthreads);
            dbuf_putf(&info, "requirepass_enabled:%d\r\n",
                          g_requirepass != NULL);
            dbuf_putf(&info, "threadpool_jobs_completed:%lld\r\n", tp_jobs_completed(g_pool));
            {
                int in_progress = 0, last_status = 0;
                long long last_ms = 0, last_save_sec = 0, rdb_saves = 0,
                    changes_since_last_save = 0,
                    last_bgsave_time_sec = -1,
                    current_bgsave_time_sec = -1,
                    last_cow_size = 0;
                bgsave_info(&in_progress, &last_status, &last_ms,
                            &last_save_sec, &rdb_saves,
                            &changes_since_last_save,
                            &last_bgsave_time_sec,
                            &current_bgsave_time_sec,
                            &last_cow_size);
                dbuf_putf(&info, "bgsave_in_progress:%d\r\n", in_progress);
                dbuf_putf(&info, "last_bgsave_status:%s\r\n",
                          last_status == 0 ? "none" : last_status == 1 ? "ok" : "error");
                dbuf_putf(&info, "last_bgsave_time_ms:%lld\r\n", last_ms);
                dbuf_putf(&info, "rdb_last_save_time:%lld\r\n", last_save_sec);
            }
        }
        if (want_clients) {
            size_t connected = 0, blocked = 0, tracking = 0, watching = 0;
            size_t watching_keys = 0, blocking_keys = 0;
            size_t blocking_keys_on_nokey = 0, in_timeout_table = 0;
            size_t recent_max_input_buffer = 0;
            size_t recent_max_output_buffer = 0;
            info_clients_counts(&connected, &blocked,
                                &recent_max_input_buffer,
                                &recent_max_output_buffer,
                                &tracking, &watching,
                                &watching_keys,
                                &blocking_keys,
                                &blocking_keys_on_nokey,
                                &in_timeout_table);
            dbuf_putf(&info, "# Clients\r\n");
            dbuf_putf(&info, "connected_clients:%zu\r\n", connected);
            dbuf_putf(&info,
                          "client_recent_max_input_buffer:%zu\r\n",
                          recent_max_input_buffer);
            dbuf_putf(&info,
                          "client_recent_max_output_buffer:%zu\r\n",
                          recent_max_output_buffer);
            dbuf_putf(&info, "blocked_clients:%zu\r\n", blocked);
            dbuf_putf(&info, "tracking_clients:%zu\r\n", tracking);
            dbuf_putf(&info, "watching_clients:%zu\r\n", watching);
            dbuf_putf(&info, "total_watching_keys:%zu\r\n",
                          watching_keys);
            dbuf_putf(&info, "total_blocking_keys:%zu\r\n",
                          blocking_keys);
            dbuf_putf(&info,
                          "total_blocking_keys_on_nokey:%zu\r\n",
                          blocking_keys_on_nokey);
            dbuf_putf(&info, "clients_in_timeout_table:%zu\r\n",
                          in_timeout_table);
        }
        if (want_stats) {
            dbuf_putf(&info, "# Stats\r\n");
            {
                long long stats_now = now_ms();
                dbuf_putf(&info,
                              "instantaneous_ops_per_sec:%lld\r\n",
                              instantaneous_ops_per_sec(stats_now));
                dbuf_putf(&info,
                              "instantaneous_input_kbps:%.2f\r\n",
                              instantaneous_input_kbps(stats_now));
                dbuf_putf(&info,
                              "instantaneous_output_kbps:%.2f\r\n",
                              instantaneous_output_kbps(stats_now));
            }
            dbuf_putf(&info, "sync_full:%lld\r\n", g_sync_full);
            dbuf_putf(&info, "sync_partial_ok:%lld\r\n",
                          g_sync_partial_ok);
            dbuf_putf(&info, "sync_partial_err:%lld\r\n",
                          g_sync_partial_err);
            dbuf_putf(&info, "total_error_replies:%lld\r\n",
                          g_error_replies);
            dbuf_putf(&info, "total_reads_processed:%lld\r\n",
                          g_reads_processed);
            dbuf_putf(&info, "total_writes_processed:%lld\r\n",
                          g_writes_processed);
            dbuf_putf(&info, "eventloop_cycles:%lld\r\n",
                          g_eventloop_cycles);
            dbuf_putf(&info, "eventloop_duration_sum:%lld\r\n",
                          g_eventloop_duration_sum);
            dbuf_putf(&info,
                          "eventloop_duration_cmd_sum:%lld\r\n",
                          g_eventloop_duration_cmd_sum);
            dbuf_putf(&info,
                          "instantaneous_eventloop_cycles_per_sec"
                          ":%lld\r\n",
                          instantaneous_eventloop_cycles_per_sec(
                              now_ms()));
            dbuf_putf(&info,
                          "instantaneous_eventloop_duration_usec"
                          ":%lld\r\n",
                          instantaneous_eventloop_duration_usec(
                              now_ms()));
            {
                size_t tracking_keys = 0, tracking_items = 0;
                size_t tracking_prefixes = 0;
                info_tracking_counts(&tracking_keys,
                                     &tracking_items,
                                     &tracking_prefixes);
                dbuf_putf(&info, "tracking_total_keys:%zu\r\n",
                          tracking_keys);
                dbuf_putf(&info, "tracking_total_items:%zu\r\n",
                          tracking_items);
                dbuf_putf(&info,
                          "tracking_total_prefixes:%zu\r\n",
                          tracking_prefixes);
            }
            dbuf_putf(&info,
                      "unexpected_error_replies:%lld\r\n",
                      g_unexpected_error_replies);
            dbuf_putf(&info,
                      "dump_payload_sanitizations:%lld\r\n",
                      g_dump_payload_sanitizations);
            dbuf_putf(&info,
                      "total_net_repl_input_bytes:%lld\r\n",
                      g_net_repl_input_bytes);
            dbuf_putf(&info,
                      "total_net_repl_output_bytes:%lld\r\n",
                      g_net_repl_output_bytes);
            {
                long long repl_now = now_ms();
                dbuf_putf(&info,
                          "instantaneous_input_repl_kbps"
                          ":%.2f\r\n",
                          instantaneous_input_repl_kbps(
                              repl_now));
                dbuf_putf(&info,
                          "instantaneous_output_repl_kbps"
                          ":%.2f\r\n",
                          instantaneous_output_repl_kbps(
                              repl_now));
            }
            dbuf_putf(&info,
                      "concurrent_connections_peak:%lld\r\n",
                      g_concurrent_connections_peak);
            {
                int in_progress = 0, last_status = 0;
                long long last_ms = 0, last_save_sec = 0, rdb_saves = 0,
                    changes_since_last_save = 0,
                    last_bgsave_time_sec = -1,
                    current_bgsave_time_sec = -1,
                    last_cow_size = 0;
                bgsave_info(&in_progress, &last_status, &last_ms,
                            &last_save_sec, &rdb_saves,
                            &changes_since_last_save,
                            &last_bgsave_time_sec,
                            &current_bgsave_time_sec,
                            &last_cow_size);
                dbuf_putf(&info, "rdb_saves:%lld\r\n", rdb_saves);
                dbuf_putf(&info,
                          "rdb_changes_since_last_save:%lld\r\n",
                          changes_since_last_save);
                dbuf_putf(&info,
                          "rdb_last_bgsave_time_sec:%lld\r\n",
                          last_bgsave_time_sec);
                dbuf_putf(&info,
                          "rdb_current_bgsave_time_sec:%lld\r\n",
                          current_bgsave_time_sec);
                dbuf_putf(&info, "rdb_last_cow_size:%lld\r\n",
                          last_cow_size);
                dbuf_putf(&info,
                          "rdb_last_load_keys_expired:%lld\r\n",
                          g_rdb_last_load_keys_expired);
                dbuf_putf(&info,
                          "rdb_last_load_keys_loaded:%lld\r\n",
                          g_rdb_last_load_keys_loaded);
                /* aof_enabled, as in Redis: always 1 --
                   the AOF is opened at startup and a
                   server that cannot open it does not
                   start, CONFIG GET appendonly answers
                   yes, and CONFIG SET appendonly is
                   refused, so nothing turns it off.
                   Persistence state, not a statistic:
                   CONFIG RESETSTAT leaves it standing. */
                dbuf_putf(&info, "aof_enabled:1\r\n");
                /* aof_rewrite_in_progress, as in Redis:
                   always 0 -- cinder has no AOF rewrite
                   (no BGREWRITEAOF; the AOF is only
                   appended to and replayed), so none is
                   ever running, SAVE/BGSAVE included.
                   Persistence state, not a statistic:
                   CONFIG RESETSTAT leaves it standing. */
                dbuf_putf(&info,
                          "aof_rewrite_in_progress:0\r\n");
                /* aof_rewrite_scheduled, as in Redis:
                   always 0 -- cinder has no AOF rewrite,
                   so none is ever scheduled to run,
                   SAVE/BGSAVE included (in Redis a
                   rewrite asked for during a BGSAVE
                   waits). Persistence state, not a
                   statistic: CONFIG RESETSTAT leaves
                   it standing. */
                dbuf_putf(&info,
                          "aof_rewrite_scheduled:0\r\n");
                /* aof_last_rewrite_time_sec, as in
                   Redis: always -1 -- cinder has no
                   AOF rewrite, so none has ever
                   finished to time (Redis reports -1
                   until the first rewrite completes);
                   SAVE/BGSAVE are snapshots, not
                   rewrites, and do not move it.
                   Persistence state, not a statistic:
                   CONFIG RESETSTAT leaves it
                   standing. */
                dbuf_putf(&info,
                          "aof_last_rewrite_time_sec:-1\r\n");
                /* aof_current_rewrite_time_sec, as in
                   Redis: always -1 -- cinder has no
                   AOF rewrite, so none is ever in
                   flight to time (Redis reports -1
                   when no rewrite is running);
                   SAVE/BGSAVE are snapshots, not
                   rewrites, and do not move it.
                   Persistence state, not a statistic:
                   CONFIG RESETSTAT leaves it
                   standing. */
                dbuf_putf(&info,
                          "aof_current_rewrite_time_sec:-1\r\n");
                /* aof_last_bgrewrite_status, as in
                   Redis: always ok -- cinder has no
                   AOF rewrite, so none has ever run,
                   let alone failed (Redis reports ok
                   until a rewrite fails, when it
                   reads err); SAVE/BGSAVE are
                   snapshots, not rewrites, and do
                   not move it. Persistence state,
                   not a statistic: CONFIG RESETSTAT
                   leaves it standing. */
                dbuf_putf(&info,
                          "aof_last_bgrewrite_status:ok\r\n");
                /* aof_last_write_status, as in Redis:
                   ok while AOF writes and their
                   fdatasyncs land, err from the first
                   failed write or sync until a sync
                   covering every append succeeds
                   again. Unlike the rewrite fields
                   above this one is live state: the
                   flush thread records the errno of
                   the last failed write/sync and
                   clears it on the next full success.
                   Persistence state, not a statistic:
                   CONFIG RESETSTAT leaves it
                   standing. */
                {
                    AofFlushInfo fi;
                    aof_flush_info(&fi);
                    dbuf_putf(&info,
                              "aof_last_write_status:%s\r\n",
                              fi.last_flush_error ? "err" : "ok");
                }
                /* aof_last_cow_size, as in Redis:
                   always 0 -- cinder has no AOF
                   rewrite, so none has ever run to
                   copy pages (Redis reports 0 until
                   the first rewrite completes);
                   SAVE/BGSAVE are snapshots, not
                   rewrites, and do not move it.
                   Persistence state, not a
                   statistic: CONFIG RESETSTAT
                   leaves it standing. */
                dbuf_putf(&info,
                          "aof_last_cow_size:0\r\n");
                /* aof_current_cow_size, as in Redis:
                   always 0 -- cinder has no AOF
                   rewrite, so none is ever in
                   flight to copy pages (Redis
                   reports 0 when no rewrite is
                   running); SAVE/BGSAVE are
                   snapshots, not rewrites, and do
                   not move it. Persistence state,
                   not a statistic: CONFIG
                   RESETSTAT leaves it standing. */
                dbuf_putf(&info,
                          "aof_current_cow_size:0\r\n");
            }
        }
        if (want_keyspace) {
            dbuf_putf(&info, "# Keyspace\r\n");
            dbuf_putf(&info, "keys:%zu\r\n", store_size(g_store));
            dbuf_putf(&info, "keyspace_hits:%lld\r\n",
                          g_store->stat_keyspace_hits);
            dbuf_putf(&info, "keyspace_misses:%lld\r\n",
                          g_store->stat_keyspace_misses);
            dbuf_putf(&info, "expired_keys:%lld\r\n",
                          g_store->stat_expired_keys);
            dbuf_putf(&info, "evicted_keys:%lld\r\n",
                          g_store->stat_evicted_keys);
            dbuf_putf(&info, "max_entries:%zu\r\n", g_max_entries);
            dbuf_putf(&info, "aof_fsync_policy:%s\r\n", aof_policy_name());
            {
                AofFlushInfo fi;
                aof_flush_info(&fi);
                dbuf_putf(&info, "aof_flush_thread:%d\r\n", fi.thread_running);
                dbuf_putf(&info, "aof_flush_in_progress:%d\r\n", fi.flush_in_progress);
                dbuf_putf(&info, "aof_flushes_completed:%lld\r\n", fi.flushes_completed);
                dbuf_putf(&info, "aof_dirty:%d\r\n", fi.dirty);
                dbuf_putf(&info, "aof_last_fsync_seconds_ago:%lld\r\n", fi.seconds_since_fsync);
                dbuf_putf(&info, "aof_pending_appends:%lld\r\n", fi.pending_appends);
                dbuf_putf(&info, "aof_deferred_replies:%zu\r\n", g_deferred_count);
            }
        }
        if (want_replication) {
            dbuf_putf(&info, "# Replication\r\n");
            dbuf_putf(&info, "role:%s\r\n", repl_is_replica() ? "replica" : "master");
            if (repl_is_replica()) {
                dbuf_putf(&info, "master_host:%s\r\n", g_master_host);
                dbuf_putf(&info, "master_port:%lld\r\n", g_master_port);
                dbuf_putf(&info, "master_link_status:up\r\n");
                dbuf_putf(&info, "master_replid:%s\r\n",
                          g_primary_replid[0] ? g_primary_replid : "?");
                dbuf_putf(&info, "master_repl_offset:%lld\r\n", g_slave_repl_offset);
                dbuf_putf(&info, "slave_repl_offset:%lld\r\n", g_slave_repl_offset);
            } else {
                dbuf_putf(&info, "master_replid:%s\r\n", g_replid);
                dbuf_putf(&info, "master_repl_offset:%lld\r\n", g_master_repl_offset);
            }
            dbuf_putf(&info, "connected_replicas:%zu\r\n", repl_connected_replicas());
            dbuf_putf(&info, "repl_backlog_active:%d\r\n", g_backlog_cap > 0 ? 1 : 0);
            dbuf_putf(&info, "repl_backlog_size:%zu\r\n", g_backlog_cap);
            dbuf_putf(&info, "repl_backlog_first_byte_offset:%lld\r\n", g_backlog_start);
            dbuf_putf(&info, "repl_backlog_histlen:%zu\r\n", g_backlog_len);
            dbuf_putf(&info, "repl_backlog_restored:%d\r\n", g_backlog_restored);
            repl_info_replicas(&info);
        }
        if (want_commandstats) {
            dbuf_putf(&info, "# Commandstats\r\n");
            for (size_t i = 0;
                 i < sizeof(g_command_names) /
                         sizeof(g_command_names[0]);
                 i++) {
                const LatencyHistogram *h = &g_latency_histograms[i];
                if (h->calls == 0 && h->rejected_calls == 0)
                    continue;
                char lower[64];
                size_t li = 0;
                for (const char *p = g_command_names[i];
                     *p && li < sizeof(lower) - 1; p++)
                    lower[li++] = (char)tolower((unsigned char)*p);
                lower[li] = '\0';
                dbuf_putf(&info,
                          "cmdstat_%s:calls=%lld,usec=%lld,"
                          "usec_per_call=%.2f,rejected_calls=%lld,"
                          "failed_calls=%lld\r\n",
                          lower, h->calls, h->usec,
                          h->calls
                              ? (double)h->usec / (double)h->calls
                              : 0.0,
                          h->rejected_calls, h->failed_calls);
            }
        }
        if (want_latencystats) {
            dbuf_putf(&info, "# Latencystats\r\n");
            for (size_t i = 0;
                 i < sizeof(g_command_names) /
                         sizeof(g_command_names[0]);
                 i++) {
                const LatencyHistogram *h = &g_latency_histograms[i];
                if (h->hist_calls == 0)
                    continue;
                char lower[64];
                size_t li = 0;
                for (const char *p = g_command_names[i];
                     *p && li < sizeof(lower) - 1; p++)
                    lower[li++] = (char)tolower((unsigned char)*p);
                lower[li] = '\0';
                dbuf_putf(&info, "latency_percentiles_usec_%s:",
                          lower);
                for (size_t j = 0;
                     j < g_latency_info_percentiles_len; j++) {
                    char label[32];
                    latency_percentile_format(
                        g_latency_info_percentiles[j], label,
                        sizeof(label));
                    dbuf_putf(&info, "%sp%s=%.3f", j ? "," : "",
                              label,
                              (double)latency_percentile_usec(
                                  h, g_latency_info_percentiles[j]));
                }
                dbuf_putf(&info, "\r\n");
            }
        }
        if (want_errorstats) {
            dbuf_putf(&info, "# Errorstats\r\n");
            /* Code order, not arrival order: selection-sort the
               (tiny) table's indices by code for the reply. */
            size_t order[ERRORSTAT_MAX_CODES];
            for (size_t i = 0; i < g_errorstats_len; i++)
                order[i] = i;
            for (size_t i = 0; i < g_errorstats_len; i++)
                for (size_t j = i + 1; j < g_errorstats_len; j++)
                    if (strcmp(g_errorstats[order[j]].code,
                               g_errorstats[order[i]].code) < 0) {
                        size_t t = order[i];
                        order[i] = order[j];
                        order[j] = t;
                    }
            for (size_t i = 0; i < g_errorstats_len; i++) {
                const ErrorStat *e = &g_errorstats[order[i]];
                dbuf_putf(&info, "errorstat_%s:count=%lld\r\n",
                          e->code, e->count);
            }
        }
        dbuf_bulk(reply, info.data ? info.data : "", info.len);
        free(info.data);
        return 0;
    }
    if (strcasecmp(cmd, "COMMAND") == 0) {
        dbuf_array_header(reply,
                          (long long)(sizeof(g_command_names) /
                                      sizeof(g_command_names[0])));
        for (size_t i = 0;
             i < sizeof(g_command_names) / sizeof(g_command_names[0]);
             i++)
            dbuf_bulk(reply, g_command_names[i],
                      strlen(g_command_names[i]));
        return 0;
    }
    if (strcasecmp(cmd, "SAVE") == 0) {
        if (argc != 1)
            return dbuf_error(reply, "wrong number of arguments for 'save' command"), 0;
        /* Snapshot the whole dataset to dump.rdb, then force the AOF
           to disk too, as SAVE did before snapshots existed. */
        if (rdb_save(g_store, g_rdb_path) < 0)
            return dbuf_error(reply, "ERR failed to write snapshot"), 0;
        pthread_mutex_lock(&g_bgsave_mu);
        g_rdb_last_save_time = now_ms() / 1000;
        g_rdb_saves++;
        g_rdb_dirty_at_last_save = g_rdb_dirty;
        pthread_mutex_unlock(&g_bgsave_mu);
        aof_fsync();
        dbuf_simple(reply, "OK");
        return 0;
    }
    if (strcasecmp(cmd, "BGSAVE") == 0) {
        if (argc != 1)
            return dbuf_error(reply, "wrong number of arguments for 'bgsave' command"), 0;
        /* One background save at a time: a second BGSAVE while one is
           in progress is rejected rather than queued behind it, so a
           client never waits on a stale snapshot. */
        int in_progress = 0, last_status = 0;
        long long last_ms = 0, last_save_sec = 0, rdb_saves = 0,
            changes_since_last_save = 0,
            last_bgsave_time_sec = -1,
            current_bgsave_time_sec = -1,
            last_cow_size = 0;
        bgsave_info(&in_progress, &last_status, &last_ms,
                    &last_save_sec, &rdb_saves,
                    &changes_since_last_save,
                    &last_bgsave_time_sec,
                    &current_bgsave_time_sec,
                    &last_cow_size);
        if (in_progress)
            return dbuf_error(reply, "background save already in progress"), 0;
        /* The BGSAVE's clock starts here, before serializing:
           rdb_last_bgsave_time_sec covers the whole background
           save, not just the worker's write, and
           rdb_current_bgsave_time_sec ages from this same
           start while the worker runs. */
        long long bgsave_started_ms = now_ms();
        /* Serialize on the event-loop thread: the snapshot is a
           consistent picture of the store, and the worker only ever
           touches the bytes, never the store. */
        char *data = NULL;
        size_t len = 0;
        if (rdb_serialize(g_store, &data, &len) < 0)
            return dbuf_error(reply, "failed to serialize snapshot"), 0;
        BgsaveJob *job = malloc(sizeof(*job));
        if (!job) {
            free(data);
            return dbuf_error(reply, "ERR out of memory"), 0;
        }
        job->data = data;
        job->len = len;
        /* The snapshot holds every change counted up to here and
           none after, whenever the worker lands it. */
        job->dirty_at_snapshot = g_rdb_dirty;
        job->started_ms = bgsave_started_ms;
        snprintf(job->path, sizeof(job->path), "%s", g_rdb_path);
        pthread_mutex_lock(&g_bgsave_mu);
        g_bgsave_in_progress = 1;
        g_bgsave_started_ms = bgsave_started_ms;
        pthread_mutex_unlock(&g_bgsave_mu);
        if (tp_submit(g_pool, bgsave_run, job) < 0) {
            pthread_mutex_lock(&g_bgsave_mu);
            g_bgsave_in_progress = 0;
            g_bgsave_started_ms = 0;
            pthread_mutex_unlock(&g_bgsave_mu);
            free(job->data);
            free(job);
            return dbuf_error(reply, "background save could not start"), 0;
        }
        dbuf_simple(reply, "Background saving started");
        return 0;
    }
    if (strcasecmp(cmd, "LASTSAVE") == 0) {
        if (argc != 1)
            return dbuf_error(reply, "wrong number of arguments for 'lastsave' command"), 0;
        /* The epoch seconds of the last successful SAVE/BGSAVE, 0
           when no save has landed yet in this process — the same
           value INFO reports as rdb_last_save_time, as in real
           Redis. Read-only: nothing is logged or replicated. */
        int in_progress = 0, last_status = 0;
        long long last_ms = 0, last_save_sec = 0, rdb_saves = 0,
            changes_since_last_save = 0,
            last_bgsave_time_sec = -1,
            current_bgsave_time_sec = -1,
            last_cow_size = 0;
        bgsave_info(&in_progress, &last_status, &last_ms,
                    &last_save_sec, &rdb_saves,
                    &changes_since_last_save,
                    &last_bgsave_time_sec,
                    &current_bgsave_time_sec,
                    &last_cow_size);
        dbuf_int(reply, last_save_sec);
        return 0;
    }
    dbuf_error(reply, "unknown command");
    return 0;
}


/* Time one command's execution and record it in the slow log,
   as a latency sample, and/or in its command's latency
   histogram, whichever are on, always in its commandstats
   line (as a failed call when the reply is a top-level error),
   and -- when the reply is an error -- in INFO
   errorstats under the reply's wire code, in INFO stats'
   total_error_replies (and in unexpected_error_replies when
   the command was streamed from the primary), and in INFO
   stats' eventloop_duration_cmd_sum (see the SLOWLOG and
   LATENCY sections above
   dispatch_inner). SLOWLOG itself is never slow-logged and
   LATENCY itself is never sampled, but both are histogrammed
   and commandstats-counted like any other command, as in
   Redis. An AOF replay is none of these. */
static int dispatch(char **argv, int argc, Dbuf *reply) {
    int want_slowlog = g_slowlog_threshold_us >= 0 &&
                       g_slowlog_max_len > 0 &&
                       strcasecmp(argv[0], "SLOWLOG") != 0;
    int want_latency = g_latency_threshold_ms > 0 &&
                       strcasecmp(argv[0], "LATENCY") != 0;
    if (g_replaying)
        return dispatch_inner(argv, argc, reply);
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    int rc = dispatch_inner(argv, argc, reply);
    clock_gettime(CLOCK_MONOTONIC, &t1);
    long long us = (long long)(t1.tv_sec - t0.tv_sec) * 1000000 +
                   (t1.tv_nsec - t0.tv_nsec) / 1000;
    if (want_slowlog) slowlog_record(argv, argc, us);
    if (want_latency) latency_record_command(us);
    int failed = errorstats_record(reply);
    if (failed) {
        g_error_replies++;
        if (g_applying_replication)
            g_unexpected_error_replies++;
    }
    if (us > 0) g_eventloop_duration_cmd_sum += us;
    latency_histogram_record(argv[0], us, failed);
    return rc;
}

/* ---------- clients ---------- */

/* One queued command inside a MULTI/EXEC transaction: a deep copy of
   the argv the client sent, owned by the queue. */
typedef struct {
    char **argv;
    int argc;
} QueuedCmd;

/* One key a client WATCHed: the key, the version it had when watched
   (0 = it did not exist), and the store's flush generation then, so
   a FLUSHALL invalidates even a watch on a key that did not exist. */
typedef struct {
    char *key;
    unsigned long long version;
    unsigned long long flush_seq;
} WatchedKey;

typedef struct Client {
    int fd;
    unsigned long long gen; /* generation: distinguishes this client
                               from a later one that reuses its fd, so
                               a deferred reply is never delivered to
                               the wrong connection */
    char inbuf[INBUF_CAP];
    size_t inlen;
    size_t in_consumed; /* bytes at the head of inbuf already
        executed in the batch currently running (the running
        command included), so inlen - in_consumed is the pending
        input -- a partial command, a pause-held command and
        whatever is pipelined behind it, or commands pipelined
        behind a parked blocking command. That pending count is
        CLIENT INFO/LIST's qbuf and what INFO clients'
        client_recent_max_input_buffer takes the max of, as in
        Redis, where the running command is already consumed
        and does not count. Reset to 0 when the batch's consumed
        head is memmoved away, so between batches the whole
        inlen is pending. */
    Dbuf out;           /* reply bytes composed but not yet
                           written to the socket: CLIENT
                           INFO/LIST's obl, and what INFO
                           clients'
                           client_recent_max_output_buffer
                           takes the max of, as in Redis.
                           The running command's reply is
                           composed in a local buffer and
                           queued here only after it runs, so
                           it does not count; replies to
                           commands pipelined ahead of it in
                           the same batch do. A reply parked
                           in the deferred queue (always
                           fsync) joins this buffer only when
                           released, and counts from then. */
    int dead;
    int close_after_reply; /* CLIENT KILL matched this connection
        itself (SKIPME no, or the old ip:port form): the kill count
        still has to reach it, so the caller flushes the reply
        (deferred_flush_client, like QUIT) and only then marks it
        dead; marking it dead in handle_client would skip the batch
        write and the count would never arrive */
    char *name;         /* CLIENT SETNAME / HELLO SETNAME label,
                           NULL when unnamed (CLIENT GETNAME is nil);
                           never contains spaces or newlines, so it
                           can ride in a CLIENT INFO/LIST line */
    char *lib_name;     /* CLIENT SETINFO lib-name, NULL when unset */
    char *lib_ver;      /* CLIENT SETINFO lib-ver, NULL when unset */
    int no_evict;       /* CLIENT NO-EVICT: exempt from client
                           eviction (cinder evicts no clients, so
                           the flag is recorded and reported, and
                           there is nothing to be exempt from) */
    int no_touch;       /* CLIENT NO-TOUCH: this connection's
                           accesses do not move keys' LRU/idle
                           stamps (store.no_touch while it runs) */
    int reply_off;      /* CLIENT REPLY OFF: command replies are
                           suppressed until CLIENT REPLY ON (or
                           RESET); commands still run, errors too
                           are suppressed, as in Redis */
    int reply_skip_next;/* CLIENT REPLY SKIP: the next top-level
                           command's reply is suppressed, then
                           replies resume (a queued SKIP inside
                           MULTI is consumed by the next queued
                           command, or by the first command after
                           EXEC when it is queued last) */
    int suppress_current_reply; /* the running top-level command's
                           reply is suppressed (reply_off or a
                           consumed reply_skip_next, decided when
                           the command starts; CLIENT REPLY ON and
                           RESET are exempt from reply_off so they
                           can turn replies back on) */
    int blocked_suppress; /* suppress_current_reply captured when
                           this connection parked on a blocking
                           command, so its eventual reply (data,
                           timeout, or CLIENT UNBLOCK) is the one
                           suppressed, whenever it lands */
    int resume_buffered;/* a blocking command just ended and
                           pipelined commands already sit in
                           inbuf: re-present this client to the
                           loop once, since no socket readiness
                           will fire for bytes already read */
    int tracking;       /* CLIENT TRACKING ON: server-assisted
                           client-side caching for this connection */
    int tracking_bcast; /* broadcast mode: invalidate by prefix,
                           no per-key read table */
    int tracking_optin; /* track only after CLIENT CACHING YES */
    int tracking_optout;/* track unless CLIENT CACHING NO */
    int tracking_noloop;/* own writes do not invalidate own cache */
    long long tracking_redir; /* generation of the connection
                           invalidations are delivered to, 0 = this
                           connection itself */
    char **tracking_prefixes; /* BCAST prefixes ("" = everything) */
    size_t tracking_prefix_len, tracking_prefix_cap;
    char **tracked_keys; /* default mode: keys this connection
                           read since tracking started (or since
                           they were last invalidated) */
    size_t tracked_len, tracked_cap;
    int caching_next;   /* CLIENT CACHING YES/NO for the next data
                           command: 1, 0, or -1 = not given */
    long long connected_ms; /* accept/connect time, for CLIENT INFO age */
    long long last_cmd_ms;  /* last command time, for CLIENT INFO idle */
    char last_cmd[32];  /* last command name, lowercased and sanitized
                           to [a-z0-9_-] for CLIENT INFO's cmd= field;
                           empty until the first command */
    int authenticated;  /* AUTH state: 1 from connect when no
                           --requirepass is set, else only after a
                           successful AUTH (or HELLO ... AUTH);
                           RESET drops it back to the connect state.
                           The replication link bypasses the gate:
                           commands streamed from a primary are
                           already trusted, as is the AOF replay */
    int in_multi;       /* inside a MULTI/EXEC transaction: commands
                           queue instead of executing */
    QueuedCmd *queue;   /* queued commands, in the order received */
    size_t queue_len;
    size_t queue_cap;
    WatchedKey *watch;  /* keys this client WATCHed, with the version
                           each had when watched */
    size_t watch_len;
    size_t watch_cap;
    unsigned long long deferred_last_target; /* append seq of this
        client's most recent deferred reply (0 = none pending) */
    size_t deferred_count; /* replies of this client still queued */
    XReadArgs *xread_block; /* non-NULL while parked on an XREAD
        BLOCK: the parsed request, with "$" already resolved and a
        deadline in deadline_ms (-1 = BLOCK 0, wait forever). While
        parked the client sends nothing more, so its EPOLLIN
        interest is dropped until the read is answered. */
    XReadGroupBlock *xreadgroup_block; /* non-NULL while parked on
        an XREADGROUP BLOCK: the same deal as xread_block, plus a
        copy of the original command, which is what gets AOF-logged
        and replicated when the read finally delivers. */
    MpopBlock *mpop_block; /* non-NULL while parked on a blocking pop
        with nothing to pop yet: the parsed request, with an
        absolute deadline (-1 = timeout 0, wait forever). A real
        pop at wake time is logged rewritten as the plain pop. */
    int pause_blocked;  /* a complete command sits unexecuted in
        inbuf because CLIENT PAUSE held it; EPOLLIN is suppressed
        while the pause lasts (level-triggered readiness would
        otherwise spin on the buffered bytes), and the loop
        re-presents this client when the pause ends */
    int epoll_registered; /* this fd is registered with epoll (its
        interest may currently be 0 events while blocked) */
    int is_replica;     /* primary side: this client is a replica (SYNC'd);
                           only PING is accepted from it, writes are
                           streamed to it */
    int is_repl_link;   /* replica side: this socket is the outbound link
                           to our primary; commands on it are applied */
    int repl_connecting; /* outbound link still completing its connect */
    long long repl_offset; /* primary side: stream offset of the last
                              byte queued to this replica */
    int repl_syncing;    /* replica side: still applying the initial
                            full-sync dump; dump bytes are the snapshot,
                            not the live stream, so they do not advance
                            the slave offset */
    uint32_t epoll_events; /* interest currently registered with epoll
                              for this fd (0 until client_add registers
                              it); client_sync_interest keeps it in step
                              with out.len / repl_connecting */
} Client;

static int g_epollfd = -1; /* created once in main, before the loop */
static int g_aof_wakeup_fd = -1; /* eventfd the AOF flush thread writes
                                    to after every completed sync */

static size_t g_clients_cap;
static unsigned long long g_client_gen; /* bumped per client_add */

static void client_add(int fd) {
    if (g_nclients >= g_clients_cap) {
        size_t ncap = g_clients_cap ? g_clients_cap * 2 : 64;
        Client *nc = realloc(g_clients, ncap * sizeof(Client));
        if (!nc) { close(fd); return; }
        g_clients = nc;
        g_clients_cap = ncap;
    }
    Client *c = &g_clients[g_nclients++];
    memset(c, 0, sizeof(*c));
    c->fd = fd;
    c->gen = ++g_client_gen;
    c->connected_ms = now_ms();
    c->last_cmd_ms = c->connected_ms;
    c->authenticated = g_requirepass == NULL;
    c->caching_next = -1;
    /* Register with epoll for reads; EPOLLOUT is added by
       client_sync_interest when the client has output pending or its
       outbound replication connect is still completing. */
    if (g_epollfd >= 0) {
        struct epoll_event ev;
        memset(&ev, 0, sizeof(ev));
        ev.events = EPOLLIN;
        ev.data.fd = fd;
        if (epoll_ctl(g_epollfd, EPOLL_CTL_ADD, fd, &ev) == 0) {
            c->epoll_events = EPOLLIN;
            c->epoll_registered = 1;
        } else
            perror("epoll_ctl ADD");
    }
}

/* Drop a client's whole MULTI/EXEC queue, freeing the deep-copied
   argv strings. A no-op on a client that never queued anything. */
static void multi_clear(Client *c) {
    for (size_t i = 0; i < c->queue_len; i++) {
        for (int j = 0; j < c->queue[i].argc; j++)
            free(c->queue[i].argv[j]);
        free(c->queue[i].argv);
    }
    free(c->queue);
    c->queue = NULL;
    c->queue_len = 0;
    c->queue_cap = 0;
}

/* Queue one command for a client inside MULTI: deep-copy argv, so
   the queue survives the event loop reusing the input buffer.
   Returns 0 on success, -1 on allocation failure. */
static int multi_queue(Client *c, char **argv, int argc) {
    if (c->queue_len == c->queue_cap) {
        size_t ncap = c->queue_cap ? c->queue_cap * 2 : 8;
        QueuedCmd *nq = realloc(c->queue, ncap * sizeof(QueuedCmd));
        if (!nq) return -1;
        c->queue = nq;
        c->queue_cap = ncap;
    }
    QueuedCmd *q = &c->queue[c->queue_len];
    q->argv = malloc((argc > 0 ? argc : 1) * sizeof(char *));
    if (!q->argv) return -1;
    q->argc = argc;
    for (int i = 0; i < argc; i++) {
        q->argv[i] = strdup(argv[i]);
        if (!q->argv[i]) {
            for (int j = 0; j < i; j++) free(q->argv[j]);
            free(q->argv);
            return -1;
        }
    }
    c->queue_len++;
    return 0;
}

/* Drop a client's whole WATCH set, freeing the key copies. A no-op
   on a client that never watched anything. */
static void watch_clear(Client *c) {
    for (size_t i = 0; i < c->watch_len; i++)
        free(c->watch[i].key);
    free(c->watch);
    c->watch = NULL;
    c->watch_len = 0;
    c->watch_cap = 0;
}

/* Record a key in a client's WATCH set with the version it has right
   now (0 when it does not exist) and the store's flush generation.
   Re-watching a key refreshes its recorded version, as in Redis.
   Returns 0 on success, -1 on allocation failure. */
static int watch_add(Client *c, const char *key) {
    unsigned long long ver = store_key_version(g_store, key);
    unsigned long long fs = store_flush_seq(g_store);
    for (size_t i = 0; i < c->watch_len; i++) {
        if (strcmp(c->watch[i].key, key) == 0) {
            c->watch[i].version = ver;
            c->watch[i].flush_seq = fs;
            return 0;
        }
    }
    if (c->watch_len == c->watch_cap) {
        size_t ncap = c->watch_cap ? c->watch_cap * 2 : 8;
        WatchedKey *nw = realloc(c->watch, ncap * sizeof(WatchedKey));
        if (!nw) return -1;
        c->watch = nw;
        c->watch_cap = ncap;
    }
    c->watch[c->watch_len].key = strdup(key);
    if (!c->watch[c->watch_len].key) return -1;
    c->watch[c->watch_len].version = ver;
    c->watch[c->watch_len].flush_seq = fs;
    c->watch_len++;
    return 0;
}

/* Has any key this client WATCHed changed since it was watched: a
   different version now (created, modified, deleted, or expired —
   expiry deletes the entry, so its version reads 0), or a FLUSHALL
   since, which bumps the flush generation even for keys that never
   existed. 1 = dirty, EXEC must abort. */
static int watch_dirty(Client *c) {
    unsigned long long fs = store_flush_seq(g_store);
    for (size_t i = 0; i < c->watch_len; i++) {
        if (c->watch[i].flush_seq != fs) return 1;
        if (store_key_version(g_store, c->watch[i].key) !=
            c->watch[i].version)
            return 1;
    }
    return 0;
}

/* ---------- CLIENT TRACKING / NO-EVICT / NO-TOUCH ----------
 * Server-assisted client-side caching, as in Redis. In the
 * default mode the keys a tracking connection reads are recorded
 * (the store's on_access hook, gated to read-only data commands
 * by ctx_begin below; misses count, a cached nil goes stale when
 * the key is created), and when any of them really changes —
 * written, deleted, expired, evicted (the store's on_change
 * hook, the same real-change points that bump a key's WATCH
 * version, so a no-op write invalidates nothing) — the connection
 * is sent an invalidation message, ["invalidate", [key, ...]],
 * and those keys leave its table until it reads them again. In
 * BCAST mode there is no read table: every change to a key under
 * one of the connection's prefixes invalidates. OPTIN/OPTOUT
 * gate the recording per command through CLIENT CACHING YES/NO;
 * NOLOOP keeps the connection's own writes from invalidating its
 * own cache; REDIRECT delivers the messages to another
 * connection instead. A FLUSHALL/FLUSHDB invalidates everything
 * with ["invalidate", nil], as in Redis.
 *
 * Delivery is the one deviation, stated plainly: cinder speaks
 * RESP2 only and has no pub/sub, so there is no
 * __redis__:invalidate channel and no RESP3 push type — the
 * message is a plain RESP array sent on the target connection
 * itself (the tracking connection, or the REDIRECT target), and
 * a client using tracking must be ready to read it between
 * replies. If the REDIRECT target has gone away, the message
 * falls back to the tracking connection rather than being
 * dropped, so a cache is never left silently stale; CLIENT INFO
 * flags that state R, as Redis does. Messages are queued while a
 * command runs and flushed right after its reply, so a writer
 * that also tracks reads its own +OK before its invalidation.
 *
 * NO-TOUCH rides the same per-command context: while a no-touch
 * connection's command runs, store.no_touch keeps entry_access
 * from moving LRU/idle stamps. NO-EVICT is a recorded flag only:
 * Redis exempts the connection from client eviction under
 * maxmemory-clients, and cinder has no client eviction to exempt
 * it from. All of it is per-client state: never AOF-logged or
 * replicated, NOAUTH-gated, queued inside MULTI, dropped by
 * RESET and by disconnect. */

static Client *g_ctx_client; /* connection whose command is running */
static int g_record_tracking; /* its read lookups go in its table */
static int g_tracking_clients; /* connections with tracking on */
static char **g_changed_keys; /* keys changed by the running command */
static size_t g_changed_len, g_changed_cap;
static int g_changed_flush; /* the running command flushed the dataset */

static void client_reply(Client *c, Dbuf *reply,
                         unsigned long long target);

static int str_list_contains(char **list, size_t len, const char *value) {
    for (size_t i = 0; i < len; i++)
        if (strcmp(list[i], value) == 0) return 1;
    return 0;
}

static int str_list_add(char ***list, size_t *len, size_t *cap,
                        const char *value) {
    if (str_list_contains(*list, *len, value)) return 0;
    if (*len == *cap) {
        size_t ncap = *cap ? *cap * 2 : 8;
        char **nl = realloc(*list, ncap * sizeof(char *));
        if (!nl) return -1;
        *list = nl;
        *cap = ncap;
    }
    (*list)[*len] = strdup(value);
    if (!(*list)[*len]) return -1;
    (*len)++;
    return 0;
}

static void str_list_clear(char ***list, size_t *len, size_t *cap) {
    for (size_t i = 0; i < *len; i++) free((*list)[i]);
    free(*list);
    *list = NULL;
    *len = 0;
    *cap = 0;
}

static void str_list_remove(char **list, size_t *len, const char *value) {
    for (size_t i = 0; i < *len; i++) {
        if (strcmp(list[i], value) == 0) {
            free(list[i]);
            list[i] = list[--(*len)];
            return;
        }
    }
}

/* Drop a connection's whole tracking state (TRACKING OFF, RESET,
   disconnect). */
static void tracking_clear(Client *c) {
    if (c->tracking) g_tracking_clients--;
    c->tracking = 0;
    c->tracking_bcast = 0;
    c->tracking_optin = 0;
    c->tracking_optout = 0;
    c->tracking_noloop = 0;
    c->tracking_redir = 0;
    c->caching_next = -1;
    str_list_clear(&c->tracking_prefixes, &c->tracking_prefix_len,
                   &c->tracking_prefix_cap);
    str_list_clear(&c->tracked_keys, &c->tracked_len, &c->tracked_cap);
}

/* Store hooks (installed in main). They only record names; the
   invalidation messages go out in flush_invalidations, after the
   running command's reply. With no tracking connection they are
   a single counter check, so the AOF replay and ordinary
   commands pay nothing for them. */
static void tracking_on_access(void *arg, const char *key) {
    (void)arg;
    Client *c = g_ctx_client;
    if (!c || !c->tracking || c->tracking_bcast || !g_record_tracking)
        return;
    str_list_add(&c->tracked_keys, &c->tracked_len, &c->tracked_cap, key);
}

static void tracking_on_change(void *arg, const char *key) {
    (void)arg;
    if (!g_tracking_clients || g_changed_flush) return;
    str_list_add(&g_changed_keys, &g_changed_len, &g_changed_cap, key);
}

static void tracking_on_flush(void *arg) {
    (void)arg;
    if (!g_tracking_clients) return;
    str_list_clear(&g_changed_keys, &g_changed_len, &g_changed_cap);
    g_changed_flush = 1;
}

/* Send the invalidations the command that just ran earned.
   origin_gen is the connection that ran it (0 for the expiry
   scan): a NOLOOP tracking connection is skipped for its own
   writes, and its keys stay in its table for the next writer. */
static void flush_invalidations(unsigned long long origin_gen) {
    if (!g_changed_flush && g_changed_len == 0) return;
    for (size_t i = 0; i < g_nclients; i++) {
        Client *cl = &g_clients[i];
        if (!cl->tracking || cl->dead) continue;
        Dbuf msg = {0};
        if (g_changed_flush) {
            dbuf_array_header(&msg, 2);
            dbuf_bulk(&msg, "invalidate", 10);
            dbuf_null_array(&msg);
            str_list_clear(&cl->tracked_keys, &cl->tracked_len,
                           &cl->tracked_cap);
        } else {
            /* Collect first: removing from the tracked table
               while walking the changed list is fine, but the
               message needs the count up front. */
            const char **hit = NULL;
            size_t nhit = 0, cap = 0;
            for (size_t k = 0; k < g_changed_len; k++) {
                const char *key = g_changed_keys[k];
                if (cl->tracking_noloop && cl->gen == origin_gen)
                    continue;
                int match;
                if (cl->tracking_bcast) {
                    match = 0;
                    for (size_t p = 0; p < cl->tracking_prefix_len; p++) {
                        const char *pre = cl->tracking_prefixes[p];
                        if (strncmp(key, pre, strlen(pre)) == 0) {
                            match = 1;
                            break;
                        }
                    }
                } else {
                    match = str_list_contains(cl->tracked_keys,
                                              cl->tracked_len, key);
                }
                if (!match) continue;
                if (nhit == cap) {
                    size_t ncap = cap ? cap * 2 : 8;
                    const char **nh = realloc(hit, ncap * sizeof(char *));
                    if (!nh) break;
                    hit = nh;
                    cap = ncap;
                }
                hit[nhit++] = key;
                if (!cl->tracking_bcast)
                    str_list_remove(cl->tracked_keys, &cl->tracked_len,
                                    key);
            }
            if (nhit) {
                dbuf_array_header(&msg, 2);
                dbuf_bulk(&msg, "invalidate", 10);
                dbuf_array_header(&msg, (long long)nhit);
                for (size_t k = 0; k < nhit; k++)
                    dbuf_bulk(&msg, hit[k], strlen(hit[k]));
            }
            free(hit);
        }
        if (msg.len) {
            Client *target = cl;
            if (cl->tracking_redir) {
                target = NULL;
                for (size_t j = 0; j < g_nclients; j++) {
                    Client *t = &g_clients[j];
                    if ((long long)t->gen == cl->tracking_redir &&
                        !t->dead && !t->is_replica && !t->is_repl_link) {
                        target = t;
                        break;
                    }
                }
                /* Target gone: fall back to the tracking
                   connection itself rather than dropping the
                   invalidation and leaving its cache stale. */
                if (!target) target = cl;
            }
            client_reply(target, &msg, 0);
        }
        free(msg.data);
    }
    str_list_clear(&g_changed_keys, &g_changed_len, &g_changed_cap);
    g_changed_flush = 0;
}

/* ---------- CLIENT PAUSE / UNPAUSE ----------
 * CLIENT PAUSE <timeout-ms> [WRITE|ALL] holds commands from normal
 * clients unexecuted until the timeout passes or CLIENT UNPAUSE
 * resumes them, as in Redis: ALL (the default) holds everything,
 * WRITE holds only writes so reads keep answering — the failover
 * shape, where writes stop while a replica catches up. A held
 * command is not consumed: it stays at the head of its client's
 * input buffer, everything pipelined behind it waits in order, and
 * it runs (and is counted, stamped, AOF-logged) only when the pause
 * ends, exactly as if it had arrived then. CLIENT itself is exempt,
 * as in Redis, so UNPAUSE (and LIST/KILL) can always get through;
 * AUTH/HELLO/QUIT/RESET are exempt too, so a fresh connection can
 * authenticate and unpause, and a pooled one can still be reset or
 * closed. The replication link is exempt (a primary's stream must
 * keep applying) and so is a replica connection, which only ever
 * sends PING. A second PAUSE never shortens a pause already running
 * and a WRITE pause never downgrades an ALL pause, matching Redis's
 * pauseClients; PAUSE 0 therefore does not unpause. Parked blocking
 * commands keep their deadlines during a pause (their wake-up write
 * is held like any other, so they time out on schedule), and key
 * expiry keeps running: only command execution is held. */

static int client_pause_active(void) {
    if (!g_pause_until_ms) return 0;
    if (now_ms() >= g_pause_until_ms) {
        g_pause_until_ms = 0;
        g_pause_write_only = 0;
        g_pause_resume_pending = 1;
        return 0;
    }
    return 1;
}

/* Is this command safe to run during a WRITE pause: a read, or an
   admin/connection command Redis does not flag as a write (SAVE,
   SYNC, MULTI, ...). Everything not listed is held, unknown
   commands included, so a write can never sneak through under a
   name this list forgot. EXEC is held (it runs whatever was
   queued, writes included); a write command inside MULTI is held
   before it can queue, so it answers QUEUED only after the pause.
   SORT and GEORADIUS/BYMEMBER read unless they STORE; GETEX reads
   unless it sets a TTL; CONFIG reads only for GET/HELP, a SET waits;
   SLOWLOG reads for GET/LEN/HELP, a RESET waits; LATENCY reads
   for LATEST/HISTORY/GRAPH/DOCTOR/HISTOGRAM/HELP, a RESET
   waits. */
static int command_runs_during_write_pause(char **argv, int argc) {
    static const char *readonly[] = {
        "PING", "ECHO", "QUIT", "SHUTDOWN", "GET", "MGET", "STRLEN",
        "GETRANGE", "GETBIT", "BITCOUNT", "EXISTS", "TYPE", "DUMP",
        "OBJECT", "MEMORY", "TTL", "PTTL", "LLEN", "LRANGE", "LINDEX", "LPOS",
        "SMEMBERS", "SSCAN", "SISMEMBER", "SMISMEMBER", "SRANDMEMBER",
        "SCARD", "SDIFF", "SINTER", "SINTERCARD", "SUNION",
        "PFCOUNT", "GEODIST", "GEOPOS", "GEOHASH", "GEOSEARCH",
        "GEORADIUS_RO", "GEORADIUSBYMEMBER_RO", "HGET", "HEXISTS",
        "HLEN", "HSTRLEN", "HGETALL", "HMGET", "HKEYS", "HVALS",
        "HRANDFIELD", "HSCAN", "HTTL", "HPTTL", "XRANGE", "XREVRANGE",
        "XLEN", "XREAD", "XPENDING", "XINFO", "ZSCORE", "ZMSCORE",
        "ZDIFF", "ZUNION", "ZINTER", "ZINTERCARD", "ZCARD", "ZRANGE",
        "ZREVRANGE", "ZRANGEBYSCORE", "ZREVRANGEBYSCORE",
        "ZRANGEBYLEX", "ZREVRANGEBYLEX", "ZLEXCOUNT", "ZCOUNT",
        "ZRANK", "ZREVRANK", "ZRANDMEMBER", "ZSCAN", "KEYS", "SCAN",
        "RANDOMKEY", "SORT_RO", "DBSIZE", "INFO", "COMMAND", "SAVE",
        "BGSAVE", "LASTSAVE", "MULTI", "DISCARD", "WATCH", "UNWATCH",
        "SELECT", "RESET", "AUTH", "HELLO", "CLIENT", "SYNC",
        "PSYNC", "REPLICAOF",
    };
    const char *cmd = argv[0];
    if (strcasecmp(cmd, "SORT") == 0 ||
        strcasecmp(cmd, "GEORADIUS") == 0 ||
        strcasecmp(cmd, "GEORADIUSBYMEMBER") == 0) {
        for (int i = 1; i < argc; i++)
            if (strcasecmp(argv[i], "STORE") == 0 ||
                strcasecmp(argv[i], "STOREDIST") == 0)
                return 0;
        return 1;
    }
    if (strcasecmp(cmd, "CONFIG") == 0)
        return argc >= 2 && (strcasecmp(argv[1], "GET") == 0 ||
                             strcasecmp(argv[1], "HELP") == 0);
    if (strcasecmp(cmd, "SLOWLOG") == 0)
        return argc >= 2 && (strcasecmp(argv[1], "GET") == 0 ||
                             strcasecmp(argv[1], "LEN") == 0 ||
                             strcasecmp(argv[1], "HELP") == 0);
    if (strcasecmp(cmd, "LATENCY") == 0)
        return argc >= 2 && (strcasecmp(argv[1], "LATEST") == 0 ||
                             strcasecmp(argv[1], "HISTORY") == 0 ||
                             strcasecmp(argv[1], "GRAPH") == 0 ||
                             strcasecmp(argv[1], "DOCTOR") == 0 ||
                             strcasecmp(argv[1], "HISTOGRAM") == 0 ||
                             strcasecmp(argv[1], "HELP") == 0);
    if (strcasecmp(cmd, "GETEX") == 0) {
        for (int i = 2; i < argc; i++)
            if (strcasecmp(argv[i], "EX") == 0 ||
                strcasecmp(argv[i], "PX") == 0 ||
                strcasecmp(argv[i], "EXAT") == 0 ||
                strcasecmp(argv[i], "PXAT") == 0 ||
                strcasecmp(argv[i], "PERSIST") == 0)
                return 0;
        return 1;
    }
    for (size_t i = 0; i < sizeof(readonly) / sizeof(readonly[0]); i++)
        if (strcasecmp(cmd, readonly[i]) == 0) return 1;
    return 0;
}

/* Should this client's next command wait out the pause? */
static int command_pause_held(Client *c, char **argv, int argc) {
    if (c->is_repl_link || c->is_replica) return 0;
    if (!client_pause_active()) return 0;
    const char *cmd = argv[0];
    if (strcasecmp(cmd, "CLIENT") == 0 ||
        strcasecmp(cmd, "AUTH") == 0 ||
        strcasecmp(cmd, "HELLO") == 0 ||
        strcasecmp(cmd, "QUIT") == 0 ||
        strcasecmp(cmd, "RESET") == 0)
        return 0;
    if (g_pause_write_only &&
        command_runs_during_write_pause(argv, argc))
        return 0;
    return 1;
}

/* Does this command's key lookups go into the running
   connection's tracking table: a read-only data command (the
   WRITE-pause list, minus the admin/connection commands and the
   key-name listings, whose replies are not cached values), with
   OPTIN/OPTOUT gating through CLIENT CACHING. SORT/GEORADIUS
   without STORE and a bare GETEX already read as read-only
   there; GETEX with a TTL option is a write and records
   nothing, as in Redis. */
static int command_records_tracking(Client *c, char **argv, int argc) {
    if (!c->tracking || c->tracking_bcast) return 0;
    if (c->tracking_optin && c->caching_next != 1) return 0;
    if (c->tracking_optout && c->caching_next == 0) return 0;
    static const char *not_data[] = {
        "PING", "ECHO", "QUIT", "SHUTDOWN", "KEYS", "SCAN",
        "RANDOMKEY", "DBSIZE", "INFO", "COMMAND", "SAVE", "BGSAVE",
        "LASTSAVE", "MULTI", "DISCARD", "WATCH", "UNWATCH",
        "SELECT", "RESET", "AUTH", "HELLO", "CLIENT", "CONFIG", "SLOWLOG", "LATENCY", "SYNC",
        "PSYNC", "REPLICAOF", "EXEC",
    };
    for (size_t i = 0; i < sizeof(not_data) / sizeof(not_data[0]); i++)
        if (strcasecmp(argv[0], not_data[i]) == 0) return 0;
    return command_runs_during_write_pause(argv, argc);
}

/* Start running one command for a connection: install its
   NO-TOUCH flag in the store and decide whether its read
   lookups are tracked. ctx_end clears both and consumes the
   CLIENT CACHING flag, which applies to one data command —
   CLIENT/admin commands in between do not consume it. */
static void ctx_begin(Client *c, char **argv, int argc) {
    g_ctx_client = c;
    /* The running connection's identity for a slow log entry,
       only while the log is on, so ordinary commands pay
       nothing for it. ctx_end clears both. */
    free(g_slowlog_client_name);
    g_slowlog_client_name = NULL;
    g_slowlog_client_addr[0] = '\0';
    if (c && g_slowlog_threshold_us >= 0 && g_slowlog_max_len > 0) {
        struct sockaddr_in peer;
        socklen_t plen = sizeof(peer);
        char ip[64];
        if (getpeername(c->fd, (struct sockaddr *)&peer, &plen) == 0 &&
            inet_ntop(AF_INET, &peer.sin_addr, ip, sizeof(ip)))
            snprintf(g_slowlog_client_addr,
                     sizeof(g_slowlog_client_addr), "%s:%d", ip,
                     ntohs(peer.sin_port));
        if (c->name) g_slowlog_client_name = strdup(c->name);
    }
    g_store->no_touch = c ? c->no_touch : 0;
    /* INFO's keyspace hits/misses count the lookups a command
       makes. A blocking retry (argv NULL, re-tried every loop
       iteration while parked) counts nothing -- the command's
       first try already counted, and a parked waiter must not
       mint a miss per iteration. AOF replay and snapshot loads
       never reach here, so they count nothing either; a
       replicated command does, as it runs through here. */
    store_stats_begin_command(g_store, argv != NULL);
    g_record_tracking = c && argv ? command_records_tracking(c, argv, argc)
                                   : 0;
}

static void ctx_end(Client *c, char **argv, int argc) {
    if (c && argv && strcasecmp(argv[0], "CLIENT") != 0 &&
        command_runs_during_write_pause(argv, argc))
        c->caching_next = -1;
    g_ctx_client = NULL;
    g_record_tracking = 0;
    g_store->no_touch = 0;
    g_store->stats_counting = 0;
    free(g_slowlog_client_name);
    g_slowlog_client_name = NULL;
    g_slowlog_client_addr[0] = '\0';
}

/* Recompute a client's epoll interest from its current state and
   update the registration only when it changed. Called once per loop
   iteration for every client, before epoll_wait: the poll() loop this
   replaces recomputed interest every iteration for free, and with
   epoll the same recompute is what catches output queued for a client
   by another client's command (forward_to_replicas) or by a full sync
   (send_full_sync / backlog_send). */
static void client_sync_interest(Client *c) {
    if (g_epollfd < 0 || !c->epoll_registered) return;
    /* A client parked on XREAD or XREADGROUP BLOCK sends nothing
       more until its read is answered, so drop EPOLLIN while it
       waits: with level-triggered epoll a pipelined byte behind the
       block would otherwise wake the loop forever. EPOLLRDHUP
       stays, so a peer that goes away while blocked is noticed and
       dropped instead of parked until its deadline. A client whose
       next command CLIENT PAUSE is holding gets the same treatment
       for the same reason; a client with nothing held keeps EPOLLIN
       so its CLIENT UNPAUSE can still arrive. */
    uint32_t want = (c->xread_block || c->xreadgroup_block ||
                     c->mpop_block ||
                     (c->pause_blocked && client_pause_active()))
                        ? EPOLLRDHUP : EPOLLIN;
    if (c->out.len > 0 || c->repl_connecting) want |= EPOLLOUT;
    if (want == c->epoll_events) return;
    struct epoll_event ev;
    memset(&ev, 0, sizeof(ev));
    ev.events = want;
    ev.data.fd = c->fd;
    if (epoll_ctl(g_epollfd, EPOLL_CTL_MOD, c->fd, &ev) == 0)
        c->epoll_events = want;
    else
        perror("epoll_ctl MOD");
}

static void client_remove(size_t idx) {
    if (g_epollfd >= 0)
        epoll_ctl(g_epollfd, EPOLL_CTL_DEL, g_clients[idx].fd, NULL);
    close(g_clients[idx].fd);
    free(g_clients[idx].out.data);
    free(g_clients[idx].name);
    free(g_clients[idx].lib_name);
    free(g_clients[idx].lib_ver);
    /* A client that disconnects mid-transaction drops its queue with
       it: nothing queued ever executes. */
    multi_clear(&g_clients[idx]);
    watch_clear(&g_clients[idx]);
    tracking_clear(&g_clients[idx]);
    /* ... and a client that disconnects while parked on XREAD or
       XREADGROUP BLOCK drops its parked request with it. */
    if (g_clients[idx].xread_block) {
        xread_args_free(g_clients[idx].xread_block);
        free(g_clients[idx].xread_block);
        g_clients[idx].xread_block = NULL;
    }
    if (g_clients[idx].xreadgroup_block) {
        xreadgroup_block_free(g_clients[idx].xreadgroup_block);
        free(g_clients[idx].xreadgroup_block);
        g_clients[idx].xreadgroup_block = NULL;
    }
    if (g_clients[idx].mpop_block) {
        mpop_block_free(g_clients[idx].mpop_block);
        free(g_clients[idx].mpop_block);
        g_clients[idx].mpop_block = NULL;
    }
    g_clients[idx] = g_clients[--g_nclients];
}

static int set_nonblocking(int fd) {
    int flags = fcntl(fd, F_GETFL, 0);
    if (flags < 0) return -1;
    return fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}

/* Disable Nagle on a socket: a small reply must not wait for an ACK
   before it goes out, which is exactly the latency a sequential
   request/reply client pays — real Redis sets TCP_NODELAY on every
   client socket for the same reason. Best effort: a failed
   setsockopt never fails the connection. */
static void set_tcp_nodelay(int fd) {
    int one = 1;
    setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

/* ---------- deferred replies (the `always` fsync slice) ----------
 * Under `always` a mutating command's reply must wait for the fsync
 * covering its AOF append, but the fdatasync runs on the flush
 * thread, not on the event loop. The reply is therefore parked in a
 * FIFO queue keyed by the append sequence number it waits for, and
 * released in order once aof_synced_through() reaches it. The queue
 * is global (one ordering across all clients, matching command
 * execution order) and entries carry the client's fd plus its
 * generation, because the client array compacts on removal and an fd
 * can be reused: an entry whose client is gone, or whose generation
 * no longer matches, is dropped at drain time.
 *
 * Per-client order is the subtle part: while a client has a reply
 * parked, every later reply to that client — even a read that needs
 * no sync — is parked behind it too, keyed by the client's most
 * recent parked target. Otherwise a GET sent after a SET could
 * overtake the SET's +OK on the wire. client_reply() is the single
 * choke point that enforces this; every command path routes its
 * reply through it. */

typedef struct DeferredReply {
    int fd;
    unsigned long long gen;
    unsigned long long target; /* append seq the reply waits for */
    char *data;                /* reply bytes; owned by this entry */
    size_t len;
    struct DeferredReply *next;
} DeferredReply;

static DeferredReply *g_deferred_head;
static DeferredReply *g_deferred_tail;

/* Park a reply in the queue; takes ownership of reply->data. */
static void defer_reply(Client *c, Dbuf *reply, unsigned long long target) {
    DeferredReply *e = malloc(sizeof(*e));
    if (!e) {
        /* Out of memory: deliver immediately rather than drop the
           reply. The durability guarantee is weakened for this one
           command, but the client is never left hanging. */
        dbuf_put(&c->out, reply->data, reply->len);
        return;
    }
    e->fd = c->fd;
    e->gen = c->gen;
    e->target = target;
    e->data = reply->data;
    e->len = reply->len;
    e->next = NULL;
    reply->data = NULL;
    reply->len = 0;
    if (g_deferred_tail) g_deferred_tail->next = e;
    else g_deferred_head = e;
    g_deferred_tail = e;
    g_deferred_count++;
    c->deferred_count++;
    c->deferred_last_target = target;
}

/* Deliver a reply to a client, deferring it when the `always` policy
   requires a sync that has not landed yet, or when the client already
   has replies parked (later replies must not overtake them). `target`
   is the append sequence number the reply waits for, or 0 when the
   reply needs no sync. Takes ownership of reply->data only when it
   parks the reply; otherwise the caller still owns it. */
static void client_reply(Client *c, Dbuf *reply, unsigned long long target) {
    if (reply->len == 0) return;
    if (c->deferred_count > 0) {
        defer_reply(c, reply, target ? target : c->deferred_last_target);
        return;
    }
    if (target > 0 && aof_always_policy() &&
        aof_synced_through() < target) {
        defer_reply(c, reply, target);
        return;
    }
    dbuf_put(&c->out, reply->data, reply->len);
}

/* ---------- CLIENT REPLY / UNBLOCK ----------
 * CLIENT REPLY ON|OFF|SKIP controls whether this connection is
 * answered, as in Redis: ON (the default) answers every command
 * and answers OK itself, even when it is turning replies back
 * on; OFF answers nothing, not even its own OK or later errors,
 * until ON; SKIP answers nothing itself and suppresses exactly
 * the next command's reply. Commands still run while suppressed
 * (writes land, are AOF-logged, and replicate); only the reply
 * bytes are dropped, decided when the command starts so a
 * pipelined REPLY ON cannot resurrect a suppressed SET's +OK
 * behind it, and captured for a blocking command so its late
 * reply is the suppressed one. RESET re-enables replies and
 * answers +RESET itself, as in Redis, which is what makes it
 * safe for a pooled connection handed back reply-off. Tracking
 * invalidations are not command replies (Redis sends them as
 * RESP3 pushes, which bypass reply suppression), so they keep
 * going through client_reply directly and are never suppressed:
 * a reply-off cache must not be left silently stale. The
 * replication stream likewise bypasses suppression; it is not
 * a reply. Inside MULTI, REPLY queues like the rest of CLIENT:
 * the EXEC array is one reply, suppressed or not by the state
 * when EXEC starts, each queued REPLY answers OK as an array
 * element, and the state it sets applies from its place in the
 * queue on (a queued SKIP is consumed by the next queued
 * command, or by the first command after EXEC when queued
 * last).
 *
 * CLIENT UNBLOCK <id> [TIMEOUT|ERROR] ends another connection's
 * blocking command (BLPOP/BRPOP/BLMPOP/BZMPOP/BZPOPMIN/
 * BZPOPMAX/BLMOVE/BRPOPLPUSH, XREAD/XREADGROUP BLOCK — the
 * blocking commands cinder has; there is no WAIT to unblock):
 * TIMEOUT, the default, answers it exactly as its own timeout
 * would (nil array, nil bulk for the moves), ERROR answers
 * -UNBLOCKED. It answers 1 when a blocked client was unblocked,
 * 0 when the id names no blocked client. Commands pipelined
 * behind the blocking command wait in the target's buffer
 * until it ends, then run in order. Per-client state like the
 * rest of the family: never AOF-logged or replicated,
 * NOAUTH-gated, queued inside MULTI and run at EXEC. */

/* A suppressed reply that waited on an AOF sync still parks an
   empty marker in the deferred queue, so a later visible reply
   (the CLIENT REPLY ON a loader sends as its completion marker,
   say) cannot overtake the sync the suppressed write's +OK
   would have waited for under `always`. */
static void suppressed_reply_marker(Client *c,
                                    unsigned long long target) {
    if (!target || !aof_always_policy()) return;
    if (c->deferred_count == 0 && aof_synced_through() >= target)
        return;
    Dbuf empty = {0};
    defer_reply(c, &empty, target);
}

/* Deliver the running top-level command's reply, unless CLIENT
   REPLY suppresses it. Every command path in the event loop
   (and handle_exec, for the EXEC array) routes through here;
   client_reply itself stays the unsuppressed path for tracking
   invalidations. */
static void command_reply(Client *c, Dbuf *reply,
                          unsigned long long target) {
    if (c->suppress_current_reply) {
        suppressed_reply_marker(c, target);
        return;
    }
    client_reply(c, reply, target);
}

/* Deliver a parked blocking command's reply (data, timeout, or
   CLIENT UNBLOCK), suppressed when the command started under
   CLIENT REPLY OFF/SKIP. The caller clears the parked state
   and calls blocked_finish. */
static void blocked_reply(Client *c, Dbuf *reply,
                          unsigned long long target) {
    if (c->blocked_suppress) {
        suppressed_reply_marker(c, target);
        return;
    }
    client_reply(c, reply, target);
}

/* A blocking command just ended: its suppression capture is
   spent, and commands pipelined behind it in inbuf must be
   re-presented to the loop (no readiness fires for bytes
   already read). */
static void blocked_finish(Client *c) {
    c->blocked_suppress = 0;
    if (c->inlen > 0 && !c->dead) c->resume_buffered = 1;
}

/* CLIENT UNBLOCK's work on a blocked target: answer it as its
   timeout would, or with -UNBLOCKED, drop the parked request,
   and let its pipelined commands resume. Returns 1 when the
   target was blocked, 0 otherwise. */
static int client_unblock(Client *target, int unblock_error) {
    if (!target->xread_block && !target->xreadgroup_block &&
        !target->mpop_block)
        return 0;
    Dbuf reply = {0};
    if (unblock_error)
        dbuf_putf(&reply, "-UNBLOCKED client unblocked via "
                          "CLIENT UNBLOCK\r\n");
    else if (target->mpop_block && target->mpop_block->is_move)
        dbuf_null(&reply); /* BLMOVE/BRPOPLPUSH time out nil bulk */
    else
        dbuf_null_array(&reply);
    blocked_reply(target, &reply, 0);
    free(reply.data);
    if (target->xread_block) {
        xread_args_free(target->xread_block);
        free(target->xread_block);
        target->xread_block = NULL;
    }
    if (target->xreadgroup_block) {
        xreadgroup_block_free(target->xreadgroup_block);
        free(target->xreadgroup_block);
        target->xreadgroup_block = NULL;
    }
    if (target->mpop_block) {
        mpop_block_free(target->mpop_block);
        free(target->mpop_block);
        target->mpop_block = NULL;
    }
    blocked_finish(target);
    return 1;
}

/* Release every parked reply whose sync has landed, in queue order.
   Targets are non-decreasing along the queue (appends are sequential
   and a sync covers a prefix of them), so checking the head is
   enough: once the head is covered, so is everything before it. */
static void deferred_drain(void) {
    while (g_deferred_head) {
        DeferredReply *e = g_deferred_head;
        if (aof_synced_through() < e->target) break;
        g_deferred_head = e->next;
        if (!g_deferred_head) g_deferred_tail = NULL;
        g_deferred_count--;
        Client *c = NULL;
        for (size_t i = 0; i < g_nclients; i++)
            if (g_clients[i].fd == e->fd && g_clients[i].gen == e->gen) {
                c = &g_clients[i];
                break;
            }
        if (c) {
            dbuf_put(&c->out, e->data, e->len);
            if (c->deferred_count > 0) c->deferred_count--;
            if (c->deferred_count == 0) c->deferred_last_target = 0;
        }
        /* No matching client: it disconnected while the reply was
           parked; the reply is dropped with it. */
        free(e->data);
        free(e);
    }
}

/* Wait for the syncs covering a client's parked replies, deliver
   them, and flush the client's socket before it closes (used for
   QUIT: without this, a +OK parked behind a write would never reach
   the client). */
static void deferred_flush_client(Client *c) {
    /* Even with nothing parked, the QUIT +OK itself sits in c->out
       and the caller marks the client dead right after, which skips
       the batch write at the end of the read loop — so flush
       unconditionally, waiting only when replies are parked. */
    if (c->deferred_count > 0) {
        aof_wait_for(c->deferred_last_target);
        deferred_drain();
    }
    if (c->out.len > 0) {
        int flags = fcntl(c->fd, F_GETFL, 0);
        if (flags >= 0) fcntl(c->fd, F_SETFL, flags & ~O_NONBLOCK);
        size_t off = 0;
        while (off < c->out.len) {
            ssize_t w = write(c->fd, c->out.data + off, c->out.len - off);
            if (w <= 0) break;
            g_net_output_bytes += w;
            if (c->is_replica || c->is_repl_link)
                g_net_repl_output_bytes += w;
            g_writes_processed++;
            off += (size_t)w;
        }
    }
}

/* ---------- replication ----------
 * Primary side: a client sends SYNC, is marked a replica, and gets a
 * full sync (FLUSHALL plus one rebuild command per key, as RESP
 * arrays) followed by a +FULLSYNC marker. After that, every mutating
 * command from any other client is forwarded to it verbatim.
 * A client may instead send PSYNC <replid> <offset> to resume from a
 * stream offset. If it names this server's run id and the offset is
 * still inside the replication backlog, the answer is
 * +CONTINUE <replid> <offset> followed by only the missed bytes;
 * otherwise it is +FULLRESYNC <replid> <offset> followed by a full
 * sync. The backlog holds the most recent bytes of the live write
 * stream, so a short disconnect resumes instead of re-syncing.
 * Offsets: the primary counts every byte of the live write stream it
 * forwards (master_repl_offset) and tracks, per replica, the offset
 * of the last byte queued to it. A replica learns the primary's run
 * id and offset from +FULLRESYNC and counts the stream bytes it
 * applies (slave_repl_offset); dump bytes do not count, so a caught-up
 * replica's slave offset equals the primary's master offset.
 * Replica side: REPLICAOF host port opens a non-blocking connection
 * to the primary, sends PSYNC, and applies every command arriving on
 * that link through the normal dispatcher (and its own AOF, so the
 * replicated data is durable). REPLICAOF NO ONE is promotion: the
 * link drops, the replica state (primary run id and stream offset)
 * is forgotten, and the node is a primary again, keeping the data it
 * replicated; a later REPLICAOF to the old primary full-syncs. The
 * replica state is also written to replication.state in the data dir
 * on a clean shutdown and reloaded (then consumed) on startup, so a
 * replica that restarts cleanly resumes from its offset with a
 * partial resync instead of full-syncing; an unclean stop leaves no
 * state file, so the next REPLICAOF full-syncs rather than risk
 * replaying commands from a stale offset. The primary side persists
 * too: on a clean shutdown the run id, master offset and backlog
 * bytes go to repl-backlog in the data dir and are reloaded (then
 * consumed) on startup, so a replica that reconnects after the
 * primary restarts can still partial-resync; an unclean stop leaves
 * no file, so the next start takes a fresh run id and replicas
 * full-sync.
 * A replica can itself accept SYNC/PSYNC and forward what it applies,
 * so replicas chain; a command is never sent back down the link it
 * arrived on, so there is no loop. */

static Client *find_repl_link(void) {
    for (size_t i = 0; i < g_nclients; i++)
        if (g_clients[i].is_repl_link) return &g_clients[i];
    return NULL;
}

static int repl_is_replica(void) { return find_repl_link() != NULL; }

static size_t repl_connected_replicas(void) {
    size_t n = 0;
    for (size_t i = 0; i < g_nclients; i++)
        if (g_clients[i].is_replica) n++;
    return n;
}

/* The connected_clients count on its own -- normal clients
   only, replica connections, the outbound link to the primary,
   and connections already marked dead awaiting the sweep
   excluded, the same exclusions info_clients_counts applies.
   concurrent_connections_peak is this count's high-water mark:
   the accept loop raises the peak to it after each accept, and
   CONFIG RESETSTAT resets the peak to it. */
static size_t connected_clients_count(void) {
    size_t n = 0;
    for (size_t i = 0; i < g_nclients; i++)
        if (!g_clients[i].dead && !g_clients[i].is_replica &&
            !g_clients[i].is_repl_link)
            n++;
    return n;
}

/* INFO clients, counted live off the connection table, as in
   Redis: connected_clients is the normal clients only -- replica
   connections (is_replica, counted under Replication as
   connected_replicas) and this node's outbound link to its
   primary (is_repl_link) are not clients, and a connection
   already marked dead awaiting the sweep no longer counts.
   blocked_clients is the subset parked on a blocking command
   (the same three parks CLIENT INFO's B flag reports: XREAD /
   XREADGROUP BLOCK and the blocking pops); a command held by
   CLIENT PAUSE is not blocked in Redis's sense and does not
   count. tracking_clients is the subset with CLIENT TRACKING
   on (any mode -- default, BCAST, OPTIN/OPTOUT, NOLOOP, with
   or without REDIRECT), counted here off the same table
   rather than read from g_tracking_clients so the dead /
   replica / link exclusions above apply to it too.
   watching_clients is the subset with a live WATCH (a
   non-empty watch set, however many keys it holds and
   whether or not a watched key has since changed -- the
   watch stands until UNWATCH, EXEC, DISCARD, RESET, or
   disconnect clears it), and total_watching_keys is the
   sum of those watch-set sizes over the counted clients
   (the same key watched by two connections counts twice,
   as in Redis, whose total is per watched-key entry, not
   distinct keys; re-watching a key on one connection
   refreshes its entry rather than adding one).
   total_blocking_keys is the sum of the key counts of
   the parked blocking commands over the counted clients:
   the stream count of a parked XREAD / XREADGROUP BLOCK
   and the key count of a parked blocking pop (for
   BLMOVE/BRPOPLPUSH the one source key; the destination
   is written, not waited on, so it does not count). The
   same key waited on by two connections counts twice,
   per parked-command entry, not distinct keys.
   total_blocking_keys_on_nokey is the subset of those
   parked keys that do not exist in the store when INFO
   runs, as in Redis: each parked key is checked live
   (store_exists_peek -- no keyspace hit/miss counted, no
   tracking hook fired, nothing purged, an expired key
   reading as missing), so a key created while a client
   waits -- an existing stream with no new entries, a
   wrong-type value a blocking pop skips -- drops out of
   this count while staying in total_blocking_keys, and
   deleting it puts it back. The same missing key waited
   on by two connections counts twice here too.
   clients_in_timeout_table is the subset of the blocked
   clients whose parked command carries a deadline, as in
   Redis, whose timeout table holds exactly the clients
   that will be woken by a timeout: a non-zero timeout on
   a blocking pop/move or a non-zero BLOCK on XREAD /
   XREADGROUP (deadline_ms >= 0 on the parked request).
   Timeout 0 / BLOCK 0 waits forever, carries no deadline,
   and is not counted, however long it parks; nor is a
   BLOCK so large its deadline would overflow, which
   cinder parks with no deadline rather than a wrapped
   one. Cinder has no WAIT/WAITAOF, so parked blocking
   commands are the only entries its table can hold, and
   a command held by CLIENT PAUSE is not an entry either
   (the pause deadline is the server's, not the client's).
   Waking, timing out, CLIENT UNBLOCK, and disconnect
   drop the entry with the park.
   client_recent_max_input_buffer is the biggest pending
   input buffer among the counted clients, as in Redis:
   the qbuf CLIENT INFO/LIST reports per connection
   (inlen - in_consumed -- bytes read but not yet
   executed: a partial command, a CLIENT PAUSE-held
   command and whatever is pipelined behind it, or
   commands pipelined behind a parked blocking command).
   The running INFO request is already consumed, so it
   does not count and an idle server reads 0; a buffer
   drains out of the max as its command completes, and
   disconnect drops it with the connection.
   client_recent_max_output_buffer is the biggest
   pending output buffer among the counted clients, as
   in Redis: the obl CLIENT INFO/LIST reports per
   connection (out.len -- reply bytes composed but not
   yet written to the socket: a slow reader's
   undelivered replies, tracking invalidations queued
   for it, or replies to commands pipelined ahead of
   the INFO request in the same batch). The INFO reply
   itself is composed in a local buffer and queued only
   after INFO runs, so it does not count and an idle
   server reads 0; a buffer drains out of the max as
   the socket accepts its bytes (dropping to the next
   biggest still pending), and disconnect drops it with
   the connection. A reply parked in the deferred
   queue under --aof-fsync always is not in obl, so it
   does not count until the sync releases it into the
   output buffer -- the same boundary CLIENT INFO's
   obl draws. All are counted off the same walk so all
   ten values always describe one moment. State, not
   statistics: CONFIG RESETSTAT leaves all ten alone.
   Fields Redis reports that cinder does not track
   (maxclients -- cinder sets no client limit, ...)
   are omitted rather than invented. */
static void info_clients_counts(size_t *connected, size_t *blocked,
                                size_t *recent_max_input_buffer,
                                size_t *recent_max_output_buffer,
                                size_t *tracking, size_t *watching,
                                size_t *watching_keys,
                                size_t *blocking_keys,
                                size_t *blocking_keys_on_nokey,
                                size_t *in_timeout_table) {
    size_t conn = 0, blk = 0, trk = 0, wat = 0, wkeys = 0, bkeys = 0;
    size_t bkeys_nokey = 0, timeout_table = 0, max_input = 0;
    size_t max_output = 0;
    for (size_t i = 0; i < g_nclients; i++) {
        Client *cl = &g_clients[i];
        if (cl->dead || cl->is_replica || cl->is_repl_link)
            continue;
        conn++;
        if (cl->inlen > cl->in_consumed &&
            cl->inlen - cl->in_consumed > max_input)
            max_input = cl->inlen - cl->in_consumed;
        if (cl->out.len > max_output)
            max_output = cl->out.len;
        if (cl->xread_block || cl->xreadgroup_block || cl->mpop_block)
            blk++;
        if ((cl->xread_block && cl->xread_block->deadline_ms >= 0) ||
            (cl->xreadgroup_block &&
             cl->xreadgroup_block->args.deadline_ms >= 0) ||
            (cl->mpop_block && cl->mpop_block->deadline_ms >= 0))
            timeout_table++;
        if (cl->xread_block) {
            bkeys += cl->xread_block->nstreams;
            for (size_t k = 0; k < cl->xread_block->nstreams; k++)
                if (!store_exists_peek(g_store,
                                       cl->xread_block->keys[k]))
                    bkeys_nokey++;
        }
        if (cl->xreadgroup_block) {
            bkeys += cl->xreadgroup_block->args.nstreams;
            for (size_t k = 0;
                 k < cl->xreadgroup_block->args.nstreams; k++)
                if (!store_exists_peek(
                        g_store,
                        cl->xreadgroup_block->args.keys[k]))
                    bkeys_nokey++;
        }
        if (cl->mpop_block && cl->mpop_block->numkeys > 0) {
            bkeys += (size_t)cl->mpop_block->numkeys;
            for (long long k = 0; k < cl->mpop_block->numkeys; k++)
                if (!store_exists_peek(g_store,
                                       cl->mpop_block->keys[k]))
                    bkeys_nokey++;
        }
        if (cl->tracking)
            trk++;
        if (cl->watch_len)
            wat++;
        wkeys += cl->watch_len;
    }
    *connected = conn;
    *recent_max_input_buffer = max_input;
    *recent_max_output_buffer = max_output;
    *blocked = blk;
    *tracking = trk;
    *watching = wat;
    *watching_keys = wkeys;
    *blocking_keys = bkeys;
    *blocking_keys_on_nokey = bkeys_nokey;
    *in_timeout_table = timeout_table;
}

/* INFO stats' tracking_total_keys / tracking_total_items /
   tracking_total_prefixes, as in Redis: the size of the
   client-tracking table, counted live off the connection
   table with the same exclusions info_clients_counts applies
   (dead, replica, and primary-link connections do not
   count). Cinder keeps the table per connection -- each
   default-mode tracking connection's tracked_keys list,
   deduplicated within the connection when a read records a
   key, and each BCAST connection's tracking_prefixes list,
   deduplicated within the connection when TRACKING ON
   parses it (a BCAST connection with no PREFIX holds the
   empty prefix, which matches everything) -- where Redis
   keeps one table keyed by key and one keyed by prefix,
   with the tracking clients under each, so the totals are
   read off those lists: tracking_total_items is the sum of
   the tracked_keys sizes (the key/client entries, a key two
   connections track counting twice), tracking_total_keys
   is the number of distinct keys across those lists (that
   same key counting once), and tracking_total_prefixes is
   the number of distinct prefixes across the BCAST lists
   (a prefix two connections broadcast on counting once,
   the shared empty prefix included). BCAST connections
   keep no read table, so they contribute to neither of the
   first two, and default-mode connections -- OPTIN /
   OPTOUT included, contributing the reads they actually
   recorded -- contribute no prefixes. A key leaves the
   first two totals when its invalidation is flushed, but a
   prefix survives invalidations and a flush alike; a
   connection's entries of either kind go with TRACKING
   OFF, a re-issued TRACKING ON, RESET, or disconnect,
   exactly as the table itself moves. State, not
   statistics: CONFIG RESETSTAT leaves all three alone, as
   it leaves tracking_clients. A distinct count sorts a
   borrowed-pointer copy of the entries rather than
   comparing every pair, so a large table costs O(n log n)
   string compares at INFO time; if that copy cannot be
   allocated the count falls back to the pairwise walk
   rather than reporting a wrong number. */
static int tracking_key_cmp(const void *a, const void *b) {
    const char *ka = *(char *const *)a;
    const char *kb = *(char *const *)b;
    return strcmp(ka, kb);
}

/* The list one connection contributes to a distinct count:
   its BCAST prefixes when prefixes is set, its tracked keys
   otherwise. NULL when the connection contributes nothing
   (not tracking, or tracking in the other mode). */
static char **tracking_list(Client *cl, int prefixes,
                            size_t *len) {
    if (!cl->tracking) return NULL;
    if (prefixes) {
        if (!cl->tracking_bcast) return NULL;
        *len = cl->tracking_prefix_len;
        return cl->tracking_prefixes;
    }
    if (cl->tracking_bcast) return NULL;
    *len = cl->tracked_len;
    return cl->tracked_keys;
}

static int tracking_counted(Client *cl) {
    return !cl->dead && !cl->is_replica && !cl->is_repl_link;
}

/* Distinct strings across every counted connection's list
   of the chosen kind. */
static size_t tracking_distinct_count(int prefixes) {
    size_t entries = 0;
    for (size_t i = 0; i < g_nclients; i++) {
        Client *cl = &g_clients[i];
        size_t len = 0;
        if (tracking_counted(cl) &&
            tracking_list(cl, prefixes, &len))
            entries += len;
    }
    if (entries == 0) return 0;
    char **items = malloc(entries * sizeof(char *));
    if (items) {
        size_t n = 0;
        for (size_t i = 0; i < g_nclients; i++) {
            Client *cl = &g_clients[i];
            size_t len = 0;
            char **list = tracking_counted(cl)
                              ? tracking_list(cl, prefixes, &len)
                              : NULL;
            for (size_t k = 0; k < len; k++)
                items[n++] = list[k];
        }
        qsort(items, n, sizeof(char *), tracking_key_cmp);
        size_t distinct = 0;
        for (size_t i = 0; i < n; i++)
            if (i == 0 || strcmp(items[i], items[i - 1]) != 0)
                distinct++;
        free(items);
        return distinct;
    }
    /* Allocation failed: count distinct entries by checking
       each against the entries before it. */
    size_t distinct = 0;
    for (size_t i = 0; i < g_nclients; i++) {
        Client *cl = &g_clients[i];
        size_t len = 0;
        char **list = tracking_counted(cl)
                          ? tracking_list(cl, prefixes, &len)
                          : NULL;
        for (size_t k = 0; k < len; k++) {
            int seen = 0;
            for (size_t j = 0; j <= i && !seen; j++) {
                Client *prev = &g_clients[j];
                size_t prev_len = 0;
                char **prev_list =
                    tracking_counted(prev)
                        ? tracking_list(prev, prefixes, &prev_len)
                        : NULL;
                if (!prev_list) continue;
                size_t upto = j == i ? k : prev_len;
                if (str_list_contains(prev_list, upto, list[k]))
                    seen = 1;
            }
            if (!seen) distinct++;
        }
    }
    return distinct;
}

static void info_tracking_counts(size_t *total_keys,
                                 size_t *total_items,
                                 size_t *total_prefixes) {
    size_t items = 0;
    for (size_t i = 0; i < g_nclients; i++) {
        Client *cl = &g_clients[i];
        if (tracking_counted(cl) && cl->tracking &&
            !cl->tracking_bcast)
            items += cl->tracked_len;
    }
    *total_items = items;
    *total_keys = tracking_distinct_count(0);
    *total_prefixes = tracking_distinct_count(1);
}

/* Mark the outbound replication link dead; the sweep at the end of
   the loop iteration closes it. */
static void repl_link_close(void) {
    Client *link = find_repl_link();
    if (link) link->dead = 1;
}

/* Drop any persisted replication state from the data dir. */
static void repl_state_discard(void) {
    if (g_repl_state_path[0]) unlink(g_repl_state_path);
}

/* Forget which primary this node replicates from: the stream position
   (primary run id and slave offset) and the master's address. Used by
   promotion (REPLICAOF NO ONE) and when attaching to a different
   primary, so a later REPLICAOF starts from a full sync. The dataset
   is untouched. */
static void repl_forget_master(void) {
    g_master_host[0] = '\0';
    g_master_port = 0;
    g_primary_replid[0] = '\0';
    g_slave_repl_offset = 0;
    repl_state_discard();
}

/* Persist the replication stream position to the data dir. Only
   called on a clean shutdown, when the offset is exact: every applied
   command is already in the AOF, and no more will be applied after
   this, so reloading it resumes precisely where this process left
   off. Best effort: a failure to write just means the next REPLICAOF
   full-syncs. */
static void repl_state_save(void) {
    if (!g_repl_state_path[0] || !g_primary_replid[0]) return;
    FILE *f = fopen(g_repl_state_path, "w");
    if (!f) return;
    fprintf(f, "cinder-repl-state-v1\n%s\n%lld\n%s\n%lld\n",
            g_primary_replid, g_slave_repl_offset,
            g_master_host, g_master_port);
    fclose(f);
}

/* Reload a persisted stream position, written by repl_state_save on
   a clean shutdown. The file is consumed (deleted) as soon as it is
   read, so a stale position can never be replayed after an unclean
   stop: a process that dies without a clean shutdown leaves no file,
   and the next REPLICAOF full-syncs. A corrupt file is ignored. */
static void repl_state_load(void) {
    if (!g_repl_state_path[0]) return;
    FILE *f = fopen(g_repl_state_path, "r");
    if (!f) return;
    char magic[64] = "", rid[64] = "", host[256] = "";
    char offbuf[64] = "", portbuf[64] = "";
    int ok = 0;
    if (fgets(magic, sizeof(magic), f) && fgets(rid, sizeof(rid), f) &&
        fgets(offbuf, sizeof(offbuf), f) && fgets(host, sizeof(host), f) &&
        fgets(portbuf, sizeof(portbuf), f)) {
        /* Strip trailing newlines. */
        magic[strcspn(magic, "\r\n")] = '\0';
        rid[strcspn(rid, "\r\n")] = '\0';
        offbuf[strcspn(offbuf, "\r\n")] = '\0';
        host[strcspn(host, "\r\n")] = '\0';
        portbuf[strcspn(portbuf, "\r\n")] = '\0';
        long long off = -1, port = 0;
        int hex = strlen(rid) == 40;
        for (int i = 0; hex && i < 40; i++)
            if (!isxdigit((unsigned char)rid[i])) hex = 0;
        if (strcmp(magic, "cinder-repl-state-v1") == 0 && hex &&
            parse_ll(offbuf, &off) && off >= 0 && host[0] &&
            parse_ll(portbuf, &port) && port > 0 && port <= 65535) {
            snprintf(g_primary_replid, sizeof(g_primary_replid), "%s", rid);
            g_slave_repl_offset = off;
            snprintf(g_master_host, sizeof(g_master_host), "%s", host);
            g_master_port = port;
            ok = 1;
        }
    }
    fclose(f);
    unlink(g_repl_state_path);
    if (ok)
        printf("cinder: resumed replication state: primary %s:%lld, replid %s, offset %lld\n",
               g_master_host, g_master_port, g_primary_replid, g_slave_repl_offset);
}

/* Persist this node's replication identity (run id and master
   offset) and the backlog bytes to the data dir. Only called on a
   clean shutdown, when the AOF on disk holds exactly the commands
   the backlog covers, so reloading them resumes the stream
   precisely where this process left off and a replica that
   reconnects afterwards can partial-resync instead of full-syncing.
   Best effort: a failure to write just means the next start takes a
   fresh run id and the replicas full-sync. Written via a temp file
   plus rename, so a crash mid-write never leaves a torn file. */
static void repl_backlog_save(void) {
    if (!g_repl_backlog_path[0]) return;
    char tmp[1050];
    snprintf(tmp, sizeof(tmp), "%s.tmp", g_repl_backlog_path);
    FILE *f = fopen(tmp, "w");
    if (!f) return;
    /* With an empty backlog the first-byte offset is the master
       offset, so the header stays self-consistent (len 0 means no
       bytes follow, whatever the start says). */
    long long start = g_backlog_len == 0 ? g_master_repl_offset : g_backlog_start;
    fprintf(f, "cinder-repl-backlog-v1\n%s\n%lld\n%lld\n%zu\n",
            g_replid, g_master_repl_offset, start, g_backlog_len);
    if (g_backlog_len > 0) {
        size_t first = g_backlog_cap - g_backlog_head;
        if (first > g_backlog_len) first = g_backlog_len;
        if (fwrite(g_backlog + g_backlog_head, 1, first, f) != first ||
            fwrite(g_backlog, 1, g_backlog_len - first, f) != g_backlog_len - first) {
            fclose(f);
            unlink(tmp);
            return;
        }
    }
    if (fclose(f) != 0) {
        unlink(tmp);
        return;
    }
    rename(tmp, g_repl_backlog_path);
}

/* Reload a persisted replication identity and backlog, written by
   repl_backlog_save on a clean shutdown. The file is consumed
   (deleted) as soon as it is read, so a stale identity can never be
   replayed after an unclean stop: a process that dies without a
   clean shutdown leaves no file, and the next start takes a fresh
   run id, so replicas full-sync rather than risk resuming from a
   stream position the dataset no longer matches. A corrupt file is
   ignored the same way. When this server restarts with a smaller
   --repl-backlog-size than the saved backlog, only the newest bytes
   that fit are kept; with the backlog disabled only the run id and
   offset survive, so a caught-up replica still gets +CONTINUE with
   no missed bytes. */
static void repl_backlog_load(void) {
    if (!g_repl_backlog_path[0]) return;
    FILE *f = fopen(g_repl_backlog_path, "r");
    if (!f) return;
    char magic[64] = "", rid[64] = "";
    char offbuf[64] = "", startbuf[64] = "", lenbuf[64] = "";
    long long off = -1, start = -1, len = -1;
    int ok = 0;
    if (fgets(magic, sizeof(magic), f) && fgets(rid, sizeof(rid), f) &&
        fgets(offbuf, sizeof(offbuf), f) && fgets(startbuf, sizeof(startbuf), f) &&
        fgets(lenbuf, sizeof(lenbuf), f)) {
        magic[strcspn(magic, "\r\n")] = '\0';
        rid[strcspn(rid, "\r\n")] = '\0';
        offbuf[strcspn(offbuf, "\r\n")] = '\0';
        startbuf[strcspn(startbuf, "\r\n")] = '\0';
        lenbuf[strcspn(lenbuf, "\r\n")] = '\0';
        int hex = strlen(rid) == 40;
        for (int i = 0; hex && i < 40; i++)
            if (!isxdigit((unsigned char)rid[i])) hex = 0;
        if (strcmp(magic, "cinder-repl-backlog-v1") == 0 && hex &&
            parse_ll(offbuf, &off) && off >= 0 &&
            parse_ll(startbuf, &start) && start >= 0 && start <= off &&
            parse_ll(lenbuf, &len) && len >= 0 &&
            (len == 0 || off - start == len)) {
            ok = 1;
        }
    }
    if (ok && len > 0 && g_backlog_cap > 0 && g_backlog) {
        /* Keep only the tail that fits this run's backlog. */
        long long skip = 0, keep = len;
        if ((unsigned long long)len > g_backlog_cap) {
            skip = len - (long long)g_backlog_cap;
            keep = (long long)g_backlog_cap;
        }
        if (fseek(f, skip, SEEK_CUR) != 0) {
            ok = 0;
        } else {
            size_t got = fread(g_backlog, 1, (size_t)keep, f);
            if (got != (size_t)keep) {
                ok = 0;
            } else {
                g_backlog_head = 0;
                g_backlog_len = (size_t)keep;
                g_backlog_start = start + skip;
            }
        }
    }
    fclose(f);
    unlink(g_repl_backlog_path);
    if (ok) {
        snprintf(g_replid, sizeof(g_replid), "%s", rid);
        g_master_repl_offset = off;
        if (g_backlog_len == 0) g_backlog_start = off;
        g_backlog_restored = 1;
        printf("cinder: resumed replication backlog: replid %s, offset %lld, %zu bytes\n",
               g_replid, g_master_repl_offset, g_backlog_len);
    }
}

/* Record raw stream bytes in the backlog. The bytes cover offsets
   [g_master_repl_offset, g_master_repl_offset + n); the caller bumps
   the offset afterwards. When the buffer is full the oldest bytes drop
   off the front and g_backlog_start advances past them. */
static void backlog_append(const char *data, size_t n) {
    if (g_backlog_cap == 0 || !g_backlog || n == 0) return;
    if (g_backlog_len == 0)
        g_backlog_start = g_master_repl_offset;
    if (n >= g_backlog_cap) {
        /* Only the tail of this one command fits; everything older
           is gone. */
        memcpy(g_backlog, data + (n - g_backlog_cap), g_backlog_cap);
        g_backlog_head = 0;
        g_backlog_len = g_backlog_cap;
        g_backlog_start = g_master_repl_offset + (long long)(n - g_backlog_cap);
        return;
    }
    if (g_backlog_len + n > g_backlog_cap) {
        size_t drop = g_backlog_len + n - g_backlog_cap;
        g_backlog_head = (g_backlog_head + drop) % g_backlog_cap;
        g_backlog_len -= drop;
        g_backlog_start += (long long)drop;
    }
    size_t tail = (g_backlog_head + g_backlog_len) % g_backlog_cap;
    size_t first = g_backlog_cap - tail;
    if (first >= n) {
        memcpy(g_backlog + tail, data, n);
    } else {
        memcpy(g_backlog + tail, data, first);
        memcpy(g_backlog, data + first, n - first);
    }
    g_backlog_len += n;
}

/* True when stream offset `off` is still in the backlog: the bytes
   from `off` to the current master offset are all held. An offset of
   exactly the master offset is in the backlog too (nothing missed). */
static int backlog_contains(long long off) {
    return g_backlog_cap > 0 && g_backlog != NULL &&
           off >= g_backlog_start && off <= g_master_repl_offset;
}

/* Queue the backlog bytes from stream offset `from` (inclusive) to
   the current master offset into a replica's output buffer. The
   caller checks backlog_contains(from) first, and sends the +CONTINUE
   line before calling this, so the line precedes the stream bytes. */
static void backlog_send(Client *c, long long from) {
    size_t n = (size_t)(g_master_repl_offset - from);
    if (n == 0) return;
    size_t pos = (g_backlog_head + (size_t)(from - g_backlog_start)) % g_backlog_cap;
    size_t first = g_backlog_cap - pos;
    if (first >= n) {
        dbuf_put(&c->out, g_backlog + pos, n);
    } else {
        dbuf_put(&c->out, g_backlog + pos, first);
        dbuf_put(&c->out, g_backlog, n - first);
    }
}

/* Forward one raw command (as received, RESP array or inline) to
   every connected replica. The offset counts stream bytes whether or
   not a replica is currently attached, like Redis's
   master_repl_offset; each replica records the offset of the last
   byte queued to it. The backlog records the same bytes, so a replica
   that drops can resume from any offset still inside it. */
static void forward_to_replicas(const char *raw, size_t rawlen) {
    backlog_append(raw, rawlen);
    g_master_repl_offset += (long long)rawlen;
    for (size_t i = 0; i < g_nclients; i++) {
        if (g_clients[i].is_replica) {
            dbuf_put(&g_clients[i].out, raw, rawlen);
            g_clients[i].repl_offset = g_master_repl_offset;
        }
    }
}

/* One `replicaN:ip=...,port=...,offset=...` line per connected replica
   for INFO. */
static void repl_info_replicas(Dbuf *info) {
    size_t n = 0;
    for (size_t i = 0; i < g_nclients; i++) {
        if (!g_clients[i].is_replica) continue;
        struct sockaddr_in peer;
        socklen_t plen = sizeof(peer);
        char ip[64] = "?";
        int port = 0;
        if (getpeername(g_clients[i].fd, (struct sockaddr *)&peer, &plen) == 0) {
            inet_ntop(AF_INET, &peer.sin_addr, ip, sizeof(ip));
            port = ntohs(peer.sin_port);
        }
        dbuf_putf(info, "replica%zu:ip=%s,port=%d,offset=%lld\r\n",
                  n++, ip, port, g_clients[i].repl_offset);
    }
}

/* Encode one command as a RESP array into out. argv strings are
   borrowed; the caller keeps them alive for the call. */
static void emit_resp_cmd(Dbuf *out, char **argv, int argc) {
    dbuf_array_header(out, argc);
    for (int i = 0; i < argc; i++) dbuf_bulk(out, argv[i], strlen(argv[i]));
}

/* One entry of the full sync: the commands that rebuild this key on
   the replica. Strings carry their remaining TTL as PX; other types
   get a PEXPIRE after the rebuild. */

/* One member of a sorted set being emitted as a ZADD pair: the
   score string and the member are borrowed into the argv array,
   which the caller keeps alive for the emit. */
struct zadd_emit_ctx {
    char **av;
    char (*scores)[32];
    size_t i;
};

static int emit_zadd_member(const char *member, double score, void *arg) {
    struct zadd_emit_ctx *ctx = arg;
    format_score(ctx->scores[ctx->i], sizeof(ctx->scores[ctx->i]), score);
    ctx->av[2 + 2 * ctx->i] = ctx->scores[ctx->i];
    ctx->av[3 + 2 * ctx->i] = (char *)member;
    ctx->i++;
    return 0;
}

struct xadd_emit_ctx {
    Dbuf *out;
    const char *key;
    char idbuf[48];
};

/* One stream entry being rebuilt on a replica: a single XADD with
   the entry's explicit ID, so the replica's stream ends up with the
   same entries in the same order. */
static int emit_xadd_entry(uint64_t ms, uint64_t seq, char *const *fields,
                           char *const *values, size_t nfields, void *arg) {
    struct xadd_emit_ctx *ctx = arg;
    snprintf(ctx->idbuf, sizeof(ctx->idbuf), "%llu-%llu",
             (unsigned long long)ms, (unsigned long long)seq);
    char **av = malloc((3 + 2 * nfields) * sizeof(char *));
    if (!av) return 1;
    av[0] = "XADD";
    av[1] = (char *)ctx->key;
    av[2] = ctx->idbuf;
    for (size_t i = 0; i < nfields; i++) {
        av[3 + 2 * i] = fields[i];
        av[4 + 2 * i] = values[i];
    }
    emit_resp_cmd(ctx->out, av, 3 + (int)(2 * nfields));
    free(av);
    return 0;
}

static int sync_emit_entry(const Entry *e, void *arg) {
    Dbuf *out = arg;
    long long ttl = e->expire_at > 0 ? e->expire_at - now_ms() : -1;
    if (e->expire_at > 0 && ttl <= 0) return 0; /* expired since the scan */
    char ttlbuf[32];
    if (e->type == ENTRY_STRING) {
        /* A value holding zero bytes (SETRANGE padding) cannot ride
           a single SET: the replica's dispatcher reads argv as C
           strings, so the value would truncate at the first NUL.
           Rebuild it instead as a SET of the leading non-zero run
           (carrying the PX when the key has a TTL) plus one SETRANGE
           per later non-zero run; SETRANGE zero-pads the gaps, so
           the replica ends up byte-identical. A value whose last
           byte is a zero byte (SETBIT can produce one) loses its
           tail in that rebuild, since a NUL cannot ride an argv
           string either, so a trailing SETBIT of the last bit
           extends the value back to its full length. */
        size_t i = 0, len = e->value_len;
        int first = 1;
        while (i <= len) {
            size_t j = i;
            while (j < len && e->value[j] != '\0') j++;
            if (first) {
                dbuf_array_header(out, ttl > 0 ? 5 : 3);
                dbuf_bulk(out, "SET", 3);
                dbuf_bulk(out, e->key, strlen(e->key));
                dbuf_bulk(out, e->value + i, j - i);
                if (ttl > 0) {
                    snprintf(ttlbuf, sizeof(ttlbuf), "%lld", ttl);
                    dbuf_bulk(out, "PX", 2);
                    dbuf_bulk(out, ttlbuf, strlen(ttlbuf));
                }
                first = 0;
            } else if (j > i) {
                char offbuf[32];
                snprintf(offbuf, sizeof(offbuf), "%zu", i);
                dbuf_array_header(out, 4);
                dbuf_bulk(out, "SETRANGE", 8);
                dbuf_bulk(out, e->key, strlen(e->key));
                dbuf_bulk(out, offbuf, strlen(offbuf));
                dbuf_bulk(out, e->value + i, j - i);
            }
            i = j + 1; /* skip the NUL (or step past the end) */
        }
        if (len > 0 && e->value[len - 1] == '\0') {
            /* SETBIT of the last bit (to 0) zero-pads the value out
               to this byte, restoring the trailing zero bytes the
               SET/SETRANGE rebuild above could not carry. */
            char offbuf[32];
            snprintf(offbuf, sizeof(offbuf), "%zu", (len - 1) * 8);
            dbuf_array_header(out, 4);
            dbuf_bulk(out, "SETBIT", 6);
            dbuf_bulk(out, e->key, strlen(e->key));
            dbuf_bulk(out, offbuf, strlen(offbuf));
            dbuf_bulk(out, "0", 1);
        }
        return 0;
    }
    if (e->type == ENTRY_LIST) {
        List *l = e->list;
        if (l->len == 0) return 0;
        char **av = malloc((2 + l->len) * sizeof(char *));
        if (!av) return 0;
        av[0] = "RPUSH";
        av[1] = (char *)e->key;
        for (size_t i = 0; i < l->len; i++)
            av[2 + i] = l->items[(l->head + i) % l->cap];
        emit_resp_cmd(out, av, 2 + (int)l->len);
        free(av);
    } else if (e->type == ENTRY_SET) {
        Set *st = e->set;
        if (st->len == 0) return 0;
        char **av = malloc((2 + st->len) * sizeof(char *));
        if (!av) return 0;
        av[0] = "SADD";
        av[1] = (char *)e->key;
        for (size_t i = 0; i < st->len; i++) av[2 + i] = st->members[i];
        emit_resp_cmd(out, av, 2 + (int)st->len);
        free(av);
    } else if (e->type == ENTRY_HASH) {
        Hash *h = e->hash;
        long long now = now_ms();
        /* Only the fields still alive ride the rebuild: an expired
           field is left out, as with a key whose TTL passed. A hash
           with no live field left rebuilds nothing at all. */
        size_t alive = 0;
        for (size_t i = 0; i < h->len; i++)
            if (h->field_expire[i] == -1 || h->field_expire[i] > now)
                alive++;
        if (alive == 0) return 0;
        char **av = malloc((2 + 2 * alive) * sizeof(char *));
        if (!av) return 0;
        av[0] = "HSET";
        av[1] = (char *)e->key;
        size_t j = 0;
        for (size_t i = 0; i < h->len; i++) {
            if (h->field_expire[i] != -1 && h->field_expire[i] <= now)
                continue;
            av[2 + 2 * j] = h->fields[i];
            av[3 + 2 * j] = h->values[i];
            j++;
        }
        emit_resp_cmd(out, av, 2 + (int)(2 * alive));
        free(av);
        /* Field TTLs ride as absolute HPEXPIREATs, so the replica's
           fields die at the same instant as the primary's. */
        for (size_t i = 0; i < h->len; i++) {
            if (h->field_expire[i] == -1 || h->field_expire[i] <= now)
                continue;
            char msbuf[32];
            snprintf(msbuf, sizeof(msbuf), "%lld", h->field_expire[i]);
            char *av2[] = {"HPEXPIREAT", (char *)e->key, msbuf,
                           "FIELDS", "1", h->fields[i]};
            emit_resp_cmd(out, av2, 6);
        }
    } else if (e->type == ENTRY_ZSET) {
        ZSet *z = e->zset;
        if (z->len == 0) return 0;
        /* One ZADD carrying every member; scores are %.17g strings,
           which parse back to the exact same doubles. The skip
           list hands members over in (score, member) order, but
           order does not matter for the rebuild — ZADD re-sorts
           on the replica. */
        char **av = malloc((2 + 2 * z->len) * sizeof(char *));
        char (*scores)[32] = malloc(z->len * sizeof(*scores));
        if (!av || !scores) {
            free(av);
            free(scores);
            return 0;
        }
        av[0] = "ZADD";
        av[1] = (char *)e->key;
        struct zadd_emit_ctx emit_ctx = {av, scores, 0};
        zset_foreach(z, emit_zadd_member, &emit_ctx);
        emit_resp_cmd(out, av, 2 + (int)(2 * z->len));
        free(av);
        free(scores);
    } else if (e->type == ENTRY_STREAM) {
        Stream *st = e->stream;
        if (st->len == 0) return 0;
        struct xadd_emit_ctx emit_ctx = {.out = out, .key = e->key};
        stream_foreach(st, emit_xadd_entry, &emit_ctx);
    }
    if (ttl > 0) {
        snprintf(ttlbuf, sizeof(ttlbuf), "%lld", ttl);
        char *av[] = {"PEXPIRE", (char *)e->key, ttlbuf};
        emit_resp_cmd(out, av, 3);
    }
    return 0;
}

/* Queue the full sync into a replica client's output buffer. FLUSHALL
   first: a full sync replaces the replica's dataset, it does not merge
   into it. The +FULLSYNC marker tells the replica the dump is done. */
static void send_full_sync(Client *c) {
    char *flush[] = {"FLUSHALL"};
    emit_resp_cmd(&c->out, flush, 1);
    store_foreach(g_store, sync_emit_entry, &c->out);
    dbuf_simple(&c->out, "FULLSYNC OK");
    printf("cinder: full sync queued for replica (fd %d, %zu keys)\n",
           c->fd, store_size(g_store));
    fflush(stdout);
}

/* Ask the primary for a sync, resuming from the offset we already
   have when we know this primary's run id. The primary answers
   +CONTINUE and streams only the missed bytes when the offset is
   still in its backlog, +FULLRESYNC and a full sync otherwise. */
static void send_psync_request(Client *link) {
    /* A primary with --requirepass NOAUTHs the PSYNC itself, so
       authenticate first when --masterauth is set, as Redis's
       masterauth does. The +OK lands on the link as a simple-string
       line and is skipped like the sync markers; a -WRONGPASS is
       logged by the link reader instead of hanging silently. */
    if (g_masterauth) {
        char *av[] = {"AUTH", g_masterauth};
        emit_resp_cmd(&link->out, av, 2);
    }
    if (g_primary_replid[0])
        dbuf_putf(&link->out, "PSYNC %s %lld\r\n",
                  g_primary_replid, g_slave_repl_offset);
    else
        dbuf_put(&link->out, "PSYNC ? -1\r\n", 12);
}

/* Open the outbound link to a primary. On success the socket is a
   client with is_repl_link set; PSYNC is sent as soon as the connect
   completes (immediately for localhost, on EPOLLOUT otherwise). */
static int replicaof_connect(const char *host, int port, Dbuf *reply) {
    char portstr[16];
    snprintf(portstr, sizeof(portstr), "%d", port);
    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host, portstr, &hints, &res) != 0 || !res) {
        dbuf_error(reply, "could not resolve replication host");
        if (res) freeaddrinfo(res);
        return -1;
    }
    int fd = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (fd < 0) {
        freeaddrinfo(res);
        dbuf_error(reply, "could not create replication socket");
        return -1;
    }
    set_nonblocking(fd);
    set_tcp_nodelay(fd);
    int rc = connect(fd, res->ai_addr, res->ai_addrlen);
    freeaddrinfo(res);
    if (rc < 0 && errno != EINPROGRESS) {
        close(fd);
        dbuf_error(reply, "could not connect to primary");
        return -1;
    }
    client_add(fd);
    /* client_add may have moved the array; find the new client by fd. */
    Client *link = NULL;
    for (size_t i = 0; i < g_nclients; i++)
        if (g_clients[i].fd == fd) { link = &g_clients[i]; break; }
    if (!link) {
        close(fd);
        dbuf_error(reply, "out of memory");
        return -1;
    }
    link->is_repl_link = 1;
    link->repl_syncing = 1; /* the dump that follows is the snapshot */
    if (rc == 0) {
        link->repl_connecting = 0;
        send_psync_request(link);
    } else {
        link->repl_connecting = 1;
    }
    return 0;
}

/* REPLICAOF host port | REPLICAOF NO ONE. Runs in the main loop (not
   dispatch): it creates a socket, which dispatch must never do, and
   it is never AOF-logged. NO ONE is promotion: the replica detaches
   from its primary, forgets the replication stream, and becomes a
   primary itself, keeping the data it replicated. */
static void handle_replicaof(char **argv, int argc, Dbuf *reply) {
    if (argc == 3 && strcasecmp(argv[1], "NO") == 0 &&
        strcasecmp(argv[2], "ONE") == 0) {
        repl_link_close();
        repl_forget_master();
        dbuf_simple(reply, "OK");
        return;
    }
    if (argc != 3) {
        dbuf_error(reply, "wrong number of arguments for 'replicaof' command");
        return;
    }
    long long port;
    if (!parse_ll(argv[2], &port) || port <= 0 || port > 65535) {
        dbuf_error(reply, "invalid port");
        return;
    }
    /* A new primary means the stored run id and offset are for a
       different replication stream; forget them. Reconnecting to the
       same primary keeps them, so PSYNC can ask to resume. */
    if (strcasecmp(argv[1], g_master_host) != 0 || port != g_master_port)
        repl_forget_master();
    repl_link_close(); /* drop any previous link first */
    if (replicaof_connect(argv[1], (int)port, reply) < 0) return;
    snprintf(g_master_host, sizeof(g_master_host), "%s", argv[1]);
    g_master_port = port;
    dbuf_simple(reply, "OK");
}

/* ---------- AOF replay ---------- */

static void replay_aof(const char *path) {
    FILE *f = fopen(path, "rb");
    if (!f) return;
    fseek(f, 0, SEEK_END);
    long size = ftell(f);
    fseek(f, 0, SEEK_SET);
    if (size <= 0) { fclose(f); return; }
    char *data = malloc((size_t)size);
    if (!data) { fclose(f); return; }
    if (fread(data, 1, (size_t)size, f) != (size_t)size) { free(data); fclose(f); return; }
    fclose(f);
    g_replaying = 1;
    size_t off = 0;
    long long loaded = 0;
    while (off < (size_t)size) {
        char **argv = NULL;
        int argc = 0;
        size_t consumed = 0;
        int rc = resp_parse_command(data + off, (size_t)size - off, &argv, &argc, &consumed);
        if (rc != 1) break;
        Dbuf reply = {0};
        dispatch(argv, argc, &reply);
        free(reply.data);
        /* A replayed command logs nothing, so a rewrite it stashed
           (SPOP -> SREM) is dropped here instead of leaking. */
        rewrite_clear();
        for (int i = 0; i < argc; i++) free(argv[i]);
        free(argv);
        off += consumed;
        loaded++;
    }
    g_replaying = 0;
    free(data);
    printf("cinder: replayed %lld commands from AOF, %zu keys loaded\n",
           loaded, store_size(g_store));
}

/* 40 hex chars, like a Redis run id; fresh every process start, so a
   restarted server never claims to be the same replication run. */
static void gen_replid(char out[41]) {
    static const char hex[] = "0123456789abcdef";
    unsigned char buf[20];
    FILE *f = fopen("/dev/urandom", "rb");
    if (f) {
        size_t got = fread(buf, 1, sizeof(buf), f);
        fclose(f);
        if (got == sizeof(buf)) {
            for (int i = 0; i < 20; i++) {
                out[2 * i] = hex[buf[i] >> 4];
                out[2 * i + 1] = hex[buf[i] & 0xf];
            }
            out[40] = '\0';
            return;
        }
    }
    for (int i = 0; i < 20; i++) {
        unsigned v = (unsigned)rand();
        out[2 * i] = hex[(v >> 4) & 0xf];
        out[2 * i + 1] = hex[v & 0xf];
    }
    out[40] = '\0';
}

/* ---------- AUTH / HELLO / CLIENT ----------
 * Per-client state, handled here rather than in dispatch (dispatch
 * has no client), and never AOF-logged or replicated. With
 * --requirepass set, a connection starts unauthenticated and the
 * event loop answers everything but AUTH, HELLO, QUIT, and RESET
 * with NOAUTH, as in Redis; HELLO still answers NOAUTH itself
 * unless it carries a good AUTH option. There is exactly one user,
 * "default", whose password is the --requirepass value; without
 * --requirepass that user is nopass, so AUTH default <anything>
 * succeeds while the one-argument AUTH is Redis's "called without
 * any password configured" error. Inside MULTI both commands queue
 * and run at EXEC (handle_exec special-cases them, like UNWATCH),
 * so a queued AUTH takes effect only when the transaction runs.
 * CLIENT is the same kind of per-client state (id, name, lib info,
 * the connection table itself), so it lives here too, queues inside
 * MULTI the same way, and is gated by NOAUTH like everything else
 * that is not AUTH/HELLO/QUIT/RESET. */

/* Constant-time password compare: the loop always runs over the
   longer string and never exits early on a mismatch, so the reply
   timing does not leak how much of a guess was right. */
static int password_equal(const char *given, const char *want) {
    size_t glen = strlen(given), wlen = strlen(want);
    size_t n = glen > wlen ? glen : wlen;
    unsigned int diff = glen != wlen;
    for (size_t i = 0; i < n; i++) {
        unsigned char a = i < glen ? (unsigned char)given[i] : 0;
        unsigned char b = i < wlen ? (unsigned char)want[i] : 0;
        diff |= (unsigned int)(a ^ b);
    }
    return diff == 0;
}

static int check_credentials(const char *user, const char *pass) {
    if (user && strcmp(user, "default") != 0) return 0;
    if (!g_requirepass) return 1; /* default user is nopass */
    return password_equal(pass, g_requirepass);
}

static void handle_auth(Client *c, char **argv, int argc, Dbuf *reply) {
    if (argc == 2) {
        if (!g_requirepass) {
            dbuf_error(reply, "AUTH <password> called without any password "
                              "configured for the default user. Are you sure "
                              "your configuration is correct?");
            return;
        }
        if (!password_equal(argv[1], g_requirepass)) {
            dbuf_putf(reply, "-WRONGPASS invalid username-password pair "
                             "or user is disabled.\r\n");
            return;
        }
    } else if (argc == 3) {
        if (!check_credentials(argv[1], argv[2])) {
            dbuf_putf(reply, "-WRONGPASS invalid username-password pair "
                             "or user is disabled.\r\n");
            return;
        }
    } else {
        dbuf_error(reply, "wrong number of arguments for 'auth' command");
        return;
    }
    /* A failed AUTH above leaves the current state alone: re-authing
       with a wrong password does not deauthenticate the connection,
       as in Redis. */
    c->authenticated = 1;
    dbuf_simple(reply, "OK");
}

/* A CLIENT SETNAME / SETINFO label (and HELLO's SETNAME): no spaces,
   newlines, or other control characters, as in Redis, so the label
   can ride unquoted in a CLIENT INFO/LIST line. The empty string is
   valid and clears the label. Returns 0, or -1 on allocation
   failure (the old label is kept then). */
static int client_label_valid(const char *value) {
    for (const unsigned char *p = (const unsigned char *)value; *p; p++)
        if (*p <= ' ' || *p == 127) return 0;
    return 1;
}

static int client_set_label(char **dst, const char *value) {
    if (!*value) {
        free(*dst);
        *dst = NULL;
        return 0;
    }
    char *copy = strdup(value);
    if (!copy) return -1;
    free(*dst);
    *dst = copy;
    return 0;
}

/* HELLO [protover [AUTH username password] [SETNAME name]]: the
   handshake RESP clients open with. cinder speaks RESP2 only, so
   protover 3 (or anything but 2) is NOPROTO, and the reply is the
   flat key/value array RESP2 uses for the map. SETNAME stores the
   connection name CLIENT GETNAME/INFO/LIST read back; it is applied
   only once the handshake itself succeeds, so a NOAUTH or WRONGPASS
   HELLO names nothing. */
static void handle_hello(Client *c, char **argv, int argc, Dbuf *reply) {
    long long protover = 2;
    if (argc >= 2) {
        if (!parse_ll(argv[1], &protover)) {
            dbuf_error(reply, "Protocol version is not an integer or "
                              "out of range");
            return;
        }
        if (protover != 2) {
            dbuf_putf(reply, "-NOPROTO sorry, this protocol version is "
                             "not supported\r\n");
            return;
        }
    }
    const char *user = NULL, *pass = NULL, *setname = NULL;
    for (int i = 2; i < argc; i++) {
        if (strcasecmp(argv[i], "AUTH") == 0 && i + 2 < argc) {
            user = argv[i + 1];
            pass = argv[i + 2];
            i += 2;
        } else if (strcasecmp(argv[i], "SETNAME") == 0 && i + 1 < argc) {
            setname = argv[i + 1];
            i++;
        } else {
            dbuf_error(reply, "syntax error");
            return;
        }
    }
    if (user && !check_credentials(user, pass)) {
        dbuf_putf(reply, "-WRONGPASS invalid username-password pair "
                         "or user is disabled.\r\n");
        return;
    }
    if (user) c->authenticated = 1;
    if (!c->authenticated) {
        /* Refused before execution, like the event loop's gate:
           HELLO's rejected_calls counts it. */
        commandstats_record_rejected("HELLO");
        dbuf_putf(reply, "-NOAUTH Authentication required.\r\n");
        return;
    }
    if (setname) {
        if (!client_label_valid(setname)) {
            dbuf_error(reply, "Client names cannot contain spaces, "
                              "newlines or special characters.");
            return;
        }
        if (client_set_label(&c->name, setname) < 0) {
            dbuf_error(reply, "ERR out of memory");
            return;
        }
    }
    dbuf_array_header(reply, 14);
    dbuf_bulk(reply, "server", 6);
    dbuf_bulk(reply, "cinder", 6);
    dbuf_bulk(reply, "version", 7);
    dbuf_bulk(reply, CINDER_VERSION, strlen(CINDER_VERSION));
    dbuf_bulk(reply, "proto", 5);
    dbuf_int(reply, 2);
    dbuf_bulk(reply, "id", 2);
    dbuf_int(reply, (long long)c->gen);
    dbuf_bulk(reply, "mode", 4);
    dbuf_bulk(reply, "standalone", 10);
    dbuf_bulk(reply, "role", 4);
    const char *role = repl_is_replica() ? "replica" : "master";
    dbuf_bulk(reply, role, strlen(role));
    dbuf_bulk(reply, "modules", 7);
    dbuf_array_header(reply, 0);
}

/* One CLIENT INFO/LIST line for a connection, in Redis's
   space-separated key=value form, carrying only fields cinder
   really tracks: the connection id (the same generation HELLO
   reports), peer/local addresses, fd, name, age and idle seconds,
   flags (M = our link to a primary, S = a replica connection,
   B = parked on a blocking command, x = inside MULTI, d = a
   watched key changed, e = CLIENT NO-EVICT, t = CLIENT
   TRACKING, T = CLIENT NO-TOUCH, r = CLIENT REPLY OFF,
   s = CLIENT REPLY SKIP pending, R = the tracking REDIRECT
   target is gone, N = none of those), the one database,
   the MULTI queue length (-1 outside MULTI), buffered input and
   output bytes, epoll interest as events, the last command, the
   one user, RESP2, and the CLIENT SETINFO labels. Fields Redis
   reports that cinder does not track (argv-mem, tot-mem, the
   pub/sub counters, ...) are omitted rather than invented.
   No trailing newline; CLIENT LIST adds one per line. */
/* One end of a connection as "ip:port" ("?" when the socket has no
   peer/local address to report): the addr=/laddr= fields of a CLIENT
   INFO/LIST line, and what CLIENT KILL's ADDR/LADDR filters match
   against, so the address LIST prints is exactly the address KILL
   accepts. */
static void client_sock_addr(Client *cl, int local, char *buf, size_t cap) {
    struct sockaddr_in sa;
    socklen_t slen = sizeof(sa);
    char ip[64];
    int rc = local ? getsockname(cl->fd, (struct sockaddr *)&sa, &slen)
                   : getpeername(cl->fd, (struct sockaddr *)&sa, &slen);
    if (rc == 0 && inet_ntop(AF_INET, &sa.sin_addr, ip, sizeof(ip)))
        snprintf(buf, cap, "%s:%d", ip, ntohs(sa.sin_port));
    else
        snprintf(buf, cap, "?");
}

static void client_info_line(Client *cl, Dbuf *out) {
    char addr[80], laddr[80];
    client_sock_addr(cl, 0, addr, sizeof(addr));
    client_sock_addr(cl, 1, laddr, sizeof(laddr));
    char flags[16];
    size_t fi = 0;
    if (cl->is_repl_link) flags[fi++] = 'M';
    if (cl->is_replica) flags[fi++] = 'S';
    if (cl->xread_block || cl->xreadgroup_block || cl->mpop_block)
        flags[fi++] = 'B';
    if (cl->in_multi) flags[fi++] = 'x';
    if (watch_dirty(cl)) flags[fi++] = 'd';
    if (cl->no_evict) flags[fi++] = 'e';
    if (cl->tracking) flags[fi++] = 't';
    if (cl->no_touch) flags[fi++] = 'T';
    if (cl->reply_off) flags[fi++] = 'r';
    if (cl->reply_skip_next) flags[fi++] = 's';
    if (cl->tracking && cl->tracking_redir) {
        int found = 0;
        for (size_t j = 0; j < g_nclients; j++)
            if ((long long)g_clients[j].gen == cl->tracking_redir &&
                !g_clients[j].dead)
                found = 1;
        if (!found) flags[fi++] = 'R';
    }
    if (fi == 0) flags[fi++] = 'N';
    flags[fi] = '\0';
    char events[4];
    size_t ei = 0;
    if (cl->epoll_events & EPOLLIN) events[ei++] = 'r';
    if ((cl->epoll_events & EPOLLOUT) || cl->out.len > 0)
        events[ei++] = 'w';
    if (ei == 0) events[ei++] = '-';
    events[ei] = '\0';
    long long now = now_ms();
    long long age = (now - cl->connected_ms) / 1000;
    long long idle = (now - cl->last_cmd_ms) / 1000;
    if (age < 0) age = 0;
    if (idle < 0) idle = 0;
    dbuf_putf(out,
              "id=%llu addr=%s laddr=%s fd=%d name=%s age=%lld "
              "idle=%lld flags=%s db=0 multi=%lld qbuf=%zu obl=%zu "
              "events=%s cmd=%s user=default resp=2 lib-name=%s "
              "lib-ver=%s redir=%lld",
              cl->gen, addr, laddr, cl->fd,
              cl->name ? cl->name : "", age, idle, flags,
              cl->in_multi ? (long long)cl->queue_len : -1,
              cl->inlen > cl->in_consumed
                  ? cl->inlen - cl->in_consumed : 0,
              cl->out.len, events,
              cl->last_cmd[0] ? cl->last_cmd : "NULL",
              cl->lib_name ? cl->lib_name : "",
              cl->lib_ver ? cl->lib_ver : "",
              cl->tracking && cl->tracking_redir ? cl->tracking_redir
                                                  : -1);
}

/* CLIENT ID|INFO|LIST|SETNAME|GETNAME|SETINFO|KILL|PAUSE|UNPAUSE|
   TRACKING|TRACKINGINFO|GETREDIR|CACHING|NO-EVICT|NO-TOUCH|REPLY|
   UNBLOCK|HELP,
   as in Redis: inspect and label connections, terminate
   them, and hold or resume their commands (PAUSE/UNPAUSE, whose
   mechanics live with the pause helpers above). Per-
   client state, so it is handled here rather than in dispatch,
   queues inside MULTI and runs at EXEC, and is never AOF-logged or
   replicated. CLIENT LIST takes Redis's [TYPE
   normal|master|replica|pubsub] and [ID id ...] filters (both may
   appear; pubsub matches nothing, cinder has no pub/sub). CLIENT
   KILL takes the old CLIENT KILL <ip:port> form (which can kill the
   caller itself, as in Redis) and the filter form [ID id] [TYPE
   normal|master|replica|pubsub] [USER username] [ADDR ip:port]
   [LADDR ip:port] [SKIPME yes|no] [MAXAGE seconds], filters ANDed,
   answering how many connections it terminated. SKIPME defaults to
   yes in the filter form; with SKIPME no (or the old form naming
   its own address) the caller is terminated too, after its reply
   is flushed (close_after_reply). USER matches only "default", the
   one user there is; MAXAGE matches connections older than that
   many seconds; TYPE slave is accepted as replica, as in Redis's
   old syntax. A killed connection is marked dead and swept at the
   end of the loop iteration, dropping its MULTI queue, WATCH set,
   and any parked blocking request with it, exactly as a disconnect
   does; a connection already dead (killed earlier in the same
   iteration, say) is not counted again. TRACKING and friends
   are the client-side-caching state described with the tracking
   helpers above, as are REPLY (whether this connection is
   answered at all) and UNBLOCK (ending another connection's
   blocking command). in_exec is set when the command was
   queued in MULTI and runs at EXEC: a queued REPLY OFF/SKIP
   answers OK as an EXEC array element (the array is one
   reply; suppressing an element would corrupt its count),
   while at top level OFF/SKIP answer nothing, as in Redis. */
static void handle_client(Client *c, char **argv, int argc, Dbuf *reply,
                          int in_exec) {
    if (argc < 2) {
        dbuf_error(reply, "wrong number of arguments for 'client' command");
        return;
    }
    const char *sub = argv[1];
    if (strcasecmp(sub, "HELP") == 0 && argc == 2) {
        static const char *help[] = {
            "CLIENT <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
            "ID",
            "    Return the ID of the current connection.",
            "INFO",
            "    Return information about the current connection.",
            "LIST [TYPE <normal|master|replica|pubsub>] [ID <id> [<id> ...]]",
            "    Return information about connections, one per line.",
            "SETNAME <name>",
            "    Set the name of the current connection (empty clears it).",
            "GETNAME",
            "    Return the name of the current connection, or nil.",
            "SETINFO <lib-name|lib-ver> <value>",
            "    Set a client library attribute of the current connection.",
            "KILL <ip:port>",
            "    Kill the connection made from <ip:port>.",
            "KILL [ID <id>] [TYPE <normal|master|replica|pubsub>]",
            "     [USER <username>] [ADDR <ip:port>] [LADDR <ip:port>]",
            "     [SKIPME <yes|no>] [MAXAGE <seconds>]",
            "    Kill connections matching every filter given and return",
            "    how many were killed (SKIPME defaults to yes).",
            "PAUSE <timeout> [WRITE|ALL]",
            "    Suspend commands from clients for <timeout> ms",
            "    (WRITE suspends only write commands).",
            "UNPAUSE",
            "    Resume commands suspended by CLIENT PAUSE.",
            "TRACKING <ON|OFF> [REDIRECT <id>] [BCAST]",
            "         [PREFIX <prefix> [...]] [OPTIN] [OPTOUT] [NOLOOP]",
            "    Control server-assisted client-side caching.",
            "TRACKINGINFO",
            "    Report tracking status for the current connection.",
            "GETREDIR",
            "    Return the client ID tracking is redirected to, or -1.",
            "CACHING <YES|NO>",
            "    Track (or not) the keys in the next read command.",
            "NO-EVICT <ON|OFF>",
            "    Protect the current connection from client eviction.",
            "NO-TOUCH <ON|OFF>",
            "    Do not touch LRU/idle stamps of accessed keys.",
            "REPLY <ON|OFF|SKIP>",
            "    Control whether the server replies to commands",
            "    (OFF and SKIP themselves get no reply).",
            "UNBLOCK <client-id> [TIMEOUT|ERROR]",
            "    Unblock a client blocked in a blocking command.",
            "HELP",
            "    Return this help.",
        };
        dbuf_array_header(reply, (long long)(sizeof(help) / sizeof(help[0])));
        for (size_t i = 0; i < sizeof(help) / sizeof(help[0]); i++)
            dbuf_bulk(reply, help[i], strlen(help[i]));
        return;
    }
    if (strcasecmp(sub, "ID") == 0 && argc == 2) {
        dbuf_int(reply, (long long)c->gen);
        return;
    }
    if (strcasecmp(sub, "GETNAME") == 0 && argc == 2) {
        if (c->name) dbuf_bulk(reply, c->name, strlen(c->name));
        else dbuf_null(reply);
        return;
    }
    if (strcasecmp(sub, "SETNAME") == 0 && argc == 3) {
        if (!client_label_valid(argv[2])) {
            dbuf_error(reply, "Client names cannot contain spaces, "
                              "newlines or special characters.");
            return;
        }
        if (client_set_label(&c->name, argv[2]) < 0) {
            dbuf_error(reply, "ERR out of memory");
            return;
        }
        dbuf_simple(reply, "OK");
        return;
    }
    if (strcasecmp(sub, "SETINFO") == 0 && argc == 4) {
        char **dst;
        if (strcasecmp(argv[2], "lib-name") == 0) dst = &c->lib_name;
        else if (strcasecmp(argv[2], "lib-ver") == 0) dst = &c->lib_ver;
        else {
            /* Echo the attribute only when it is safe to put on an
               error line; a label with spaces/newlines would break
               the RESP framing of the reply itself. */
            if (client_label_valid(argv[2]) && strlen(argv[2]) < 64)
                dbuf_putf(reply, "-ERR Unrecognized CLIENT SETINFO "
                                 "attribute '%s'\r\n", argv[2]);
            else
                dbuf_error(reply, "Unrecognized CLIENT SETINFO attribute");
            return;
        }
        if (!client_label_valid(argv[3])) {
            dbuf_error(reply, "lib-name/lib-ver cannot contain spaces, "
                              "newlines or special characters.");
            return;
        }
        if (client_set_label(dst, argv[3]) < 0) {
            dbuf_error(reply, "ERR out of memory");
            return;
        }
        dbuf_simple(reply, "OK");
        return;
    }
    if (strcasecmp(sub, "INFO") == 0 && argc == 2) {
        Dbuf line = {0};
        client_info_line(c, &line);
        dbuf_bulk(reply, line.data ? line.data : "", line.len);
        free(line.data);
        return;
    }
    if (strcasecmp(sub, "LIST") == 0) {
        /* TYPE filter: 0 = all, 1 = normal, 2 = master (our link
           to a primary), 3 = replica, 4 = pubsub (none exist). */
        int type = 0;
        long long *ids = NULL;
        size_t nids = 0;
        const char *err = NULL;
        for (int i = 2; i < argc && !err; i++) {
            if (strcasecmp(argv[i], "TYPE") == 0) {
                if (i + 1 >= argc) { err = "syntax error"; break; }
                const char *t = argv[++i];
                if (strcasecmp(t, "normal") == 0) type = 1;
                else if (strcasecmp(t, "master") == 0) type = 2;
                else if (strcasecmp(t, "replica") == 0) type = 3;
                else if (strcasecmp(t, "pubsub") == 0) type = 4;
                else if (client_label_valid(t) && strlen(t) < 64) {
                    dbuf_putf(reply, "-ERR Unknown client type '%s'\r\n", t);
                    free(ids);
                    return;
                } else err = "syntax error";
            } else if (strcasecmp(argv[i], "ID") == 0) {
                if (i + 1 >= argc) { err = "syntax error"; break; }
                /* IDs run until the next TYPE/ID keyword or the end. */
                while (i + 1 < argc &&
                       strcasecmp(argv[i + 1], "TYPE") != 0 &&
                       strcasecmp(argv[i + 1], "ID") != 0) {
                    long long id;
                    if (!parse_ll(argv[i + 1], &id)) {
                        err = "Client ID must be a number";
                        break;
                    }
                    long long *nids_buf = realloc(
                        ids, (nids + 1) * sizeof(long long));
                    if (!nids_buf) { err = "ERR out of memory"; break; }
                    ids = nids_buf;
                    ids[nids++] = id;
                    i++;
                }
            } else err = "syntax error";
        }
        if (err) {
            free(ids);
            dbuf_error(reply, err);
            return;
        }
        Dbuf lines = {0};
        for (size_t i = 0; i < g_nclients; i++) {
            Client *cl = &g_clients[i];
            int cl_type = cl->is_repl_link ? 2 : cl->is_replica ? 3 : 1;
            if (type && type != cl_type) continue;
            if (nids) {
                size_t k;
                for (k = 0; k < nids; k++)
                    if (ids[k] == (long long)cl->gen) break;
                if (k == nids) continue;
            }
            client_info_line(cl, &lines);
            dbuf_put(&lines, "\n", 1);
        }
        free(ids);
        dbuf_bulk(reply, lines.data ? lines.data : "", lines.len);
        free(lines.data);
        return;
    }
    if (strcasecmp(sub, "KILL") == 0) {
        if (argc < 3) {
            dbuf_error(reply, "syntax error");
            return;
        }
        /* Filters; every one given must match (AND). type uses the
           LIST numbering: 0 = any, 1 = normal, 2 = master (our link
           to a primary), 3 = replica, 4 = pubsub (none exist). */
        long long id = 0;
        int type = 0, skipme = 1;
        const char *user = NULL, *addr = NULL, *laddr = NULL;
        long long maxage = -1; /* seconds; -1 = no MAXAGE filter */
        if (argc == 3) {
            /* Old style CLIENT KILL <ip:port>: with this form the
               caller can kill itself, as in Redis. */
            addr = argv[2];
            skipme = 0;
        } else {
            for (int i = 2; i < argc; i += 2) {
                if (i + 1 >= argc) {
                    dbuf_error(reply, "syntax error");
                    return;
                }
                const char *opt = argv[i], *val = argv[i + 1];
                if (strcasecmp(opt, "ID") == 0) {
                    if (!parse_ll(val, &id) || id <= 0) {
                        dbuf_error(reply, "Client ID must be a number");
                        return;
                    }
                } else if (strcasecmp(opt, "TYPE") == 0) {
                    if (strcasecmp(val, "normal") == 0) type = 1;
                    else if (strcasecmp(val, "master") == 0) type = 2;
                    else if (strcasecmp(val, "replica") == 0 ||
                             strcasecmp(val, "slave") == 0) type = 3;
                    else if (strcasecmp(val, "pubsub") == 0) type = 4;
                    else if (client_label_valid(val) && strlen(val) < 64) {
                        dbuf_putf(reply, "-ERR Unknown client type "
                                         "'%s'\r\n", val);
                        return;
                    } else {
                        dbuf_error(reply, "syntax error");
                        return;
                    }
                } else if (strcasecmp(opt, "USER") == 0) {
                    user = val;
                } else if (strcasecmp(opt, "ADDR") == 0) {
                    addr = val;
                } else if (strcasecmp(opt, "LADDR") == 0) {
                    laddr = val;
                } else if (strcasecmp(opt, "SKIPME") == 0) {
                    if (strcasecmp(val, "yes") == 0) skipme = 1;
                    else if (strcasecmp(val, "no") == 0) skipme = 0;
                    else {
                        dbuf_error(reply, "syntax error");
                        return;
                    }
                } else if (strcasecmp(opt, "MAXAGE") == 0) {
                    if (!parse_ll(val, &maxage) || maxage < 0) {
                        dbuf_error(reply, "syntax error");
                        return;
                    }
                } else {
                    dbuf_error(reply, "syntax error");
                    return;
                }
            }
        }
        long long now = now_ms();
        long long killed = 0;
        for (size_t i = 0; i < g_nclients; i++) {
            Client *cl = &g_clients[i];
            if (cl->dead) continue; /* already going away */
            if (cl == c && skipme) continue;
            if (id && id != (long long)cl->gen) continue;
            int cl_type = cl->is_repl_link ? 2 : cl->is_replica ? 3 : 1;
            if (type && type != cl_type) continue;
            /* One user, "default" (what CLIENT INFO reports for
               every connection), so any other USER matches nothing. */
            if (user && strcmp(user, "default") != 0) continue;
            if (addr) {
                char buf[80];
                client_sock_addr(cl, 0, buf, sizeof(buf));
                if (strcmp(buf, addr) != 0) continue;
            }
            if (laddr) {
                char buf[80];
                client_sock_addr(cl, 1, buf, sizeof(buf));
                if (strcmp(buf, laddr) != 0) continue;
            }
            /* Older than maxage seconds, strictly: MAXAGE 0 kills
               every connection that has existed for any time at
               all. The division keeps a huge maxage from
               overflowing a multiplication into a match. */
            if (maxage >= 0) {
                long long age_ms = now - cl->connected_ms;
                if (age_ms / 1000 < maxage ||
                    (age_ms / 1000 == maxage && age_ms % 1000 == 0))
                    continue;
            }
            killed++;
            if (cl == c) c->close_after_reply = 1;
            else cl->dead = 1;
        }
        dbuf_int(reply, killed);
        return;
    }
    if ((strcasecmp(sub, "NO-EVICT") == 0 ||
         strcasecmp(sub, "NO-TOUCH") == 0) && argc == 3) {
        int *flag = strcasecmp(sub, "NO-EVICT") == 0 ? &c->no_evict
                                                     : &c->no_touch;
        if (strcasecmp(argv[2], "ON") == 0) *flag = 1;
        else if (strcasecmp(argv[2], "OFF") == 0) *flag = 0;
        else {
            dbuf_error(reply, "syntax error");
            return;
        }
        dbuf_simple(reply, "OK");
        return;
    }
    if (strcasecmp(sub, "GETREDIR") == 0 && argc == 2) {
        dbuf_int(reply, c->tracking && c->tracking_redir
                            ? c->tracking_redir : -1);
        return;
    }
    if (strcasecmp(sub, "CACHING") == 0 && argc == 3) {
        if (!c->tracking || (!c->tracking_optin && !c->tracking_optout)) {
            dbuf_error(reply, "CLIENT CACHING can be called only when "
                              "the client is in OPTIN or OPTOUT mode");
            return;
        }
        if (strcasecmp(argv[2], "YES") == 0) c->caching_next = 1;
        else if (strcasecmp(argv[2], "NO") == 0) c->caching_next = 0;
        else {
            dbuf_error(reply, "syntax error");
            return;
        }
        dbuf_simple(reply, "OK");
        return;
    }
    if (strcasecmp(sub, "TRACKINGINFO") == 0 && argc == 2) {
        dbuf_array_header(reply, 6);
        dbuf_bulk(reply, "flags", 5);
        int nflags = 1 + c->tracking_bcast + c->tracking_optin +
                     c->tracking_optout + c->tracking_noloop;
        dbuf_array_header(reply, nflags);
        const char *onoff = c->tracking ? "on" : "off";
        dbuf_bulk(reply, onoff, strlen(onoff));
        if (c->tracking_bcast) dbuf_bulk(reply, "bcast", 5);
        if (c->tracking_optin) dbuf_bulk(reply, "optin", 5);
        if (c->tracking_optout) dbuf_bulk(reply, "optout", 6);
        if (c->tracking_noloop) dbuf_bulk(reply, "noloop", 6);
        dbuf_bulk(reply, "redirect", 8);
        dbuf_int(reply, c->tracking && c->tracking_redir
                            ? c->tracking_redir : -1);
        dbuf_bulk(reply, "prefixes", 8);
        dbuf_array_header(reply, (long long)c->tracking_prefix_len);
        for (size_t i = 0; i < c->tracking_prefix_len; i++)
            dbuf_bulk(reply, c->tracking_prefixes[i],
                      strlen(c->tracking_prefixes[i]));
        return;
    }
    if (strcasecmp(sub, "TRACKING") == 0 && argc >= 3) {
        if (strcasecmp(argv[2], "OFF") == 0) {
            if (argc != 3) {
                dbuf_error(reply, "syntax error");
                return;
            }
            tracking_clear(c);
            dbuf_simple(reply, "OK");
            return;
        }
        if (strcasecmp(argv[2], "ON") != 0) {
            dbuf_error(reply, "syntax error");
            return;
        }
        /* Parse into locals first: a malformed TRACKING ON leaves
           the connection's current tracking state alone. */
        long long redir = 0;
        int bcast = 0, optin = 0, optout = 0, noloop = 0;
        char **prefixes = NULL;
        size_t nprefix = 0, capprefix = 0;
        const char *err = NULL;
        for (int i = 3; i < argc && !err; i++) {
            if (strcasecmp(argv[i], "REDIRECT") == 0) {
                if (i + 1 >= argc || !parse_ll(argv[i + 1], &redir) ||
                    redir <= 0)
                    err = "syntax error";
                else i++;
            } else if (strcasecmp(argv[i], "BCAST") == 0) {
                bcast = 1;
            } else if (strcasecmp(argv[i], "OPTIN") == 0) {
                optin = 1;
            } else if (strcasecmp(argv[i], "OPTOUT") == 0) {
                optout = 1;
            } else if (strcasecmp(argv[i], "NOLOOP") == 0) {
                noloop = 1;
            } else if (strcasecmp(argv[i], "PREFIX") == 0) {
                if (i + 1 >= argc) err = "syntax error";
                else if (str_list_add(&prefixes, &nprefix, &capprefix,
                                      argv[++i]) < 0)
                    err = "ERR out of memory";
            } else err = "syntax error";
        }
        if (!err && optin && optout)
            err = "You can't specify both OPTIN and OPTOUT";
        if (!err && bcast && (optin || optout))
            err = "OPTIN or OPTOUT options are not compatible with BCAST";
        if (!err && nprefix && !bcast)
            err = "PREFIX option requires BCAST mode to be enabled";
        if (!err && redir) {
            /* The target must be a live normal connection now;
               if it goes away later, delivery falls back to this
               connection (see flush_invalidations). Redirecting
               to itself is just no redirect. */
            if (redir == (long long)c->gen) {
                redir = 0;
            } else {
                int found = 0;
                for (size_t j = 0; j < g_nclients; j++) {
                    Client *t = &g_clients[j];
                    if ((long long)t->gen == redir && !t->dead &&
                        !t->is_replica && !t->is_repl_link)
                        found = 1;
                }
                if (!found)
                    err = "The client ID you want redirect to does "
                          "not exist";
            }
        }
        if (err) {
            str_list_clear(&prefixes, &nprefix, &capprefix);
            dbuf_error(reply, err);
            return;
        }
        if (bcast && nprefix == 0 &&
            str_list_add(&prefixes, &nprefix, &capprefix, "") < 0) {
            str_list_clear(&prefixes, &nprefix, &capprefix);
            dbuf_error(reply, "ERR out of memory");
            return;
        }
        /* Re-issuing TRACKING ON replaces the options and drops
           the recorded table, as a fresh start. */
        tracking_clear(c);
        c->tracking = 1;
        g_tracking_clients++;
        c->tracking_bcast = bcast;
        c->tracking_optin = optin;
        c->tracking_optout = optout;
        c->tracking_noloop = noloop;
        c->tracking_redir = redir;
        c->tracking_prefixes = prefixes;
        c->tracking_prefix_len = nprefix;
        c->tracking_prefix_cap = capprefix;
        dbuf_simple(reply, "OK");
        return;
    }
    if (strcasecmp(sub, "PAUSE") == 0 && (argc == 3 || argc == 4)) {
        long long timeout;
        if (!parse_ll(argv[2], &timeout)) {
            dbuf_error(reply, "value is not an integer or out of range");
            return;
        }
        if (timeout < 0) {
            dbuf_error(reply, "timeout is negative");
            return;
        }
        int write_only = 0; /* ALL is the default, as in Redis */
        if (argc == 4) {
            if (strcasecmp(argv[3], "WRITE") == 0) write_only = 1;
            else if (strcasecmp(argv[3], "ALL") == 0) write_only = 0;
            else {
                dbuf_error(reply, "syntax error");
                return;
            }
        }
        long long now = now_ms();
        long long until = timeout > LLONG_MAX - now ? LLONG_MAX
                                                    : now + timeout;
        /* A pause already running is never shortened, and WRITE
           never downgrades ALL, as in Redis's pauseClients. */
        int was_active = client_pause_active();
        if (!was_active || until > g_pause_until_ms)
            g_pause_until_ms = until;
        if (!was_active || !write_only || g_pause_write_only)
            g_pause_write_only = write_only;
        dbuf_simple(reply, "OK");
        return;
    }
    if (strcasecmp(sub, "UNPAUSE") == 0 && argc == 2) {
        /* Resuming when nothing is paused is still OK, as in
           Redis. The held commands themselves run on the next
           loop iteration, which the resume flag makes immediate. */
        if (g_pause_until_ms) g_pause_resume_pending = 1;
        g_pause_until_ms = 0;
        g_pause_write_only = 0;
        dbuf_simple(reply, "OK");
        return;
    }
    if (strcasecmp(sub, "REPLY") == 0 && argc == 3) {
        if (strcasecmp(argv[2], "ON") == 0) {
            c->reply_off = 0;
            dbuf_simple(reply, "OK");
        } else if (strcasecmp(argv[2], "OFF") == 0) {
            c->reply_off = 1;
            if (in_exec) dbuf_simple(reply, "OK");
            /* Top level: no reply, as in Redis. */
        } else if (strcasecmp(argv[2], "SKIP") == 0) {
            c->reply_skip_next = 1;
            if (in_exec) dbuf_simple(reply, "OK");
        } else {
            dbuf_error(reply, "syntax error");
        }
        return;
    }
    if (strcasecmp(sub, "UNBLOCK") == 0 &&
        (argc == 3 || argc == 4)) {
        /* The reason is validated before the id, as in Redis. */
        int unblock_error = 0;
        if (argc == 4) {
            if (strcasecmp(argv[3], "TIMEOUT") == 0)
                unblock_error = 0;
            else if (strcasecmp(argv[3], "ERROR") == 0)
                unblock_error = 1;
            else {
                dbuf_error(reply, "CLIENT UNBLOCK reason should "
                                  "be TIMEOUT or ERROR");
                return;
            }
        }
        long long id;
        if (!parse_ll(argv[2], &id)) {
            dbuf_error(reply, "value is not an integer or out "
                              "of range");
            return;
        }
        long long unblocked = 0;
        for (size_t i = 0; i < g_nclients; i++) {
            Client *target = &g_clients[i];
            if ((long long)target->gen == id && !target->dead) {
                unblocked = client_unblock(target, unblock_error);
                break;
            }
        }
        dbuf_int(reply, unblocked);
        return;
    }
    dbuf_error(reply, "Unknown subcommand or wrong number of arguments "
                      "for 'CLIENT'. Try CLIENT HELP.");
}

/* Execute a queued MULTI/EXEC transaction: run every queued command
   in order through the normal dispatcher, collecting each reply into
   one array. A mutating command is AOF-logged and forwarded to
   replicas exactly as if the client had sent it outside a
   transaction, so the AOF and the replication stream hold the
   individual commands, never MULTI/EXEC themselves. An error inside
   the transaction does not abort it: the error reply takes its place
   in the array and the rest still run, like real Redis. The whole
   array waits for the sync covering the last append it made, like
   any mutating reply. A QUIT queued in the transaction closes the
   client once the array is sent; a queued SHUTDOWN stops the server
   (via *shutdown_out). WATCH is optimistic locking: if any key the
   client watched changed since it was watched — created, modified,
   deleted, expired, or flushed away — EXEC aborts, answers a nil
   array, and the queue never runs. The watch set is cleared after
   EXEC either way, and after DISCARD, as in Redis. A queued UNWATCH
   runs at EXEC and clears the set, which is a no-op by then: the
   dirty check already ran. */
static void handle_exec(Client *c, int *shutdown_out) {
    Dbuf reply = {0};
    if (watch_dirty(c)) {
        /* Optimistic lock lost: the queue never runs, the client gets
           a nil multi-bulk reply, and the watch set is gone. */
        dbuf_null_array(&reply);
        multi_clear(c);
        watch_clear(c);
        c->in_multi = 0;
        command_reply(c, &reply, 0);
        free(reply.data);
        return;
    }
    dbuf_array_header(&reply, (long long)c->queue_len);
    unsigned long long last_seq = 0;
    int quit = 0;
    for (size_t i = 0; i < c->queue_len; i++) {
        QueuedCmd *q = &c->queue[i];
        Dbuf sub = {0};
        /* A queued CLIENT REPLY SKIP is consumed by the next
           queued command (its element still rides in the array;
           the array is one reply), or, queued last, by the
           first command after EXEC. */
        c->reply_skip_next = 0;
        if (strcasecmp(q->argv[0], "UNWATCH") == 0) {
            /* UNWATCH queues like any other command inside MULTI (as
               in real Redis) and runs at EXEC: it clears the watch
               set and answers +OK, and is never AOF-logged. */
            watch_clear(c);
            dbuf_simple(&sub, "OK");
            dbuf_put(&reply, sub.data, sub.len);
            free(sub.data);
            continue;
        }
        if (strcasecmp(q->argv[0], "AUTH") == 0 ||
            strcasecmp(q->argv[0], "HELLO") == 0 ||
            strcasecmp(q->argv[0], "CLIENT") == 0) {
            /* AUTH/HELLO/CLIENT queue inside MULTI too and run at
               EXEC, as in Redis: they are per-client state dispatch
               cannot touch, so they run here and are never
               AOF-logged. A queued AUTH therefore authenticates only
               from EXEC on, a queued CLIENT SETNAME names the
               connection only from EXEC on, and a wrong one is an
               error element in the array while the rest of the
               queue still runs. */
            if (strcasecmp(q->argv[0], "AUTH") == 0)
                handle_auth(c, q->argv, q->argc, &sub);
            else if (strcasecmp(q->argv[0], "HELLO") == 0)
                handle_hello(c, q->argv, q->argc, &sub);
            else
                handle_client(c, q->argv, q->argc, &sub, 1);
            dbuf_put(&reply, sub.data, sub.len);
            free(sub.data);
            continue;
        }
        ctx_begin(c, q->argv, q->argc);
        int drc = dispatch(q->argv, q->argc, &sub);
        ctx_end(c, q->argv, q->argc);
        if (drc == 1 && !g_replaying) {
            last_seq = propagate_command(q->argv, q->argc, NULL, 0);
        }
        dbuf_put(&reply, sub.data, sub.len);
        free(sub.data);
        if (drc == 2) quit = 1;
        if (drc == 3) *shutdown_out = 1;
    }
    multi_clear(c);
    watch_clear(c);
    c->in_multi = 0;
    command_reply(c, &reply, last_seq);
    free(reply.data);
    if (quit || c->close_after_reply) {
        /* QUIT (or a queued CLIENT KILL that matched this connection
           itself) behind parked replies: wait for the syncs and
           flush the socket, or the client never sees the array. */
        deferred_flush_client(c);
        c->dead = 1;
    }
}

/* XREAD on a live client: parse, answer at once when data is
   already there (even with BLOCK), and otherwise park the client
   on the request until an entry arrives or the timeout passes.
   BLOCK 0 waits forever. A read, so nothing is logged or
   replicated. */
static void handle_xread(Client *c, char **argv, int argc) {
    Dbuf reply = {0};
    if (argc < 2) {
        dbuf_error(&reply, "wrong number of arguments for 'xread' command");
        command_reply(c, &reply, 0);
        free(reply.data);
        return;
    }
    XReadArgs a;
    if (xread_parse(argv, argc, &a, &reply) != 0) {
        command_reply(c, &reply, 0);
        free(reply.data);
        return;
    }
    /* With or without BLOCK, data already there answers at once, as
       in Redis, so a waiting client never misses entries that
       arrived before the read. */
    int rc = xread_collect(&reply, &a);
    if (a.block_ms < 0 || rc != 0) {
        xread_args_free(&a);
        if (rc == -1)
            dbuf_error(&reply, "WRONGTYPE Operation against a key holding the wrong kind of value");
        else if (rc == -2)
            dbuf_error(&reply, "out of memory");
        command_reply(c, &reply, 0);
        free(reply.data);
        return;
    }
    /* Nothing yet: park. "$" was resolved at parse time, so entries
       added from here on qualify; the deadline is absolute, and
       BLOCK 0 has none. No lock is held while waiting — the store
       is single-threaded and the parked request is just data; the
       loop re-checks it every iteration. */
    free(reply.data);
    if (a.block_ms == 0) {
        a.deadline_ms = -1;
    } else {
        long long now = now_ms();
        a.deadline_ms = a.block_ms > LLONG_MAX - now ? -1 : now + a.block_ms;
    }
    XReadArgs *parked = malloc(sizeof(*parked));
    if (!parked) {
        xread_args_free(&a);
        Dbuf err = {0};
        dbuf_error(&err, "out of memory");
        command_reply(c, &err, 0);
        free(err.data);
        return;
    }
    *parked = a;
    c->xread_block = parked;
    c->blocked_suppress = c->suppress_current_reply;
    /* Interest drops EPOLLIN at the next sync, so a pipelined byte
       behind the block cannot spin the loop. */
}

/* XREADGROUP on a live client: parse, answer at once when data is
   already there (even with BLOCK), and otherwise park the client on
   the request until an entry arrives or the timeout passes. BLOCK 0
   waits forever. A ">" read that delivers entries is a write, so
   it is logged to the AOF and replicated like one — at once when
   the data was already there, and at wake time when the client was
   parked (from the deep-copied command kept in the parked block:
   the client sent nothing more, so the original bytes are gone). */
static void handle_xreadgroup(Client *c, char **argv, int argc) {
    Dbuf reply = {0};
    XReadGroupArgs a;
    if (xreadgroup_parse(argv, argc, &a, &reply) != 0) {
        command_reply(c, &reply, 0);
        free(reply.data);
        return;
    }
    /* With or without BLOCK, data already there answers at once, as
       in Redis, so a waiting client never misses entries that
       arrived before the read. */
    int changed = 0;
    int rc = xreadgroup_collect(&reply, &a, &changed);
    if (a.block_ms < 0 || rc != 0) {
        unsigned long long aof_seq = 0;
        if (rc == 1 && changed && !g_replaying) {
            rdb_note_change(); /* propagates without propagate_command */
            aof_seq = aof_append(argv, argc);
            Dbuf raw = {0};
            emit_resp_cmd(&raw, argv, argc);
            forward_to_replicas(raw.data, raw.len);
            free(raw.data);
        }
        xreadgroup_args_free(&a);
        if (rc == -1)
            dbuf_error(&reply, "WRONGTYPE Operation against a key holding the wrong kind of value");
        else if (rc == -2)
            dbuf_error(&reply, "out of memory");
        command_reply(c, &reply, aof_seq);
        free(reply.data);
        return;
    }
    /* Nothing yet: park. The deadline is absolute, and BLOCK 0 has
       none. No lock is held while waiting — the store is
       single-threaded and the parked request is just data; the loop
       re-checks it every iteration. */
    free(reply.data);
    if (a.block_ms == 0) {
        a.deadline_ms = -1;
    } else {
        long long now = now_ms();
        a.deadline_ms = a.block_ms > LLONG_MAX - now ? -1 : now + a.block_ms;
    }
    XReadGroupBlock *parked = malloc(sizeof(*parked));
    if (!parked) {
        xreadgroup_args_free(&a);
        Dbuf err = {0};
        dbuf_error(&err, "out of memory");
        command_reply(c, &err, 0);
        free(err.data);
        return;
    }
    memset(parked, 0, sizeof(*parked));
    parked->args = a;
    parked->argc = argc;
    parked->argv = malloc((argc > 0 ? argc : 1) * sizeof(char *));
    if (!parked->argv) {
        xreadgroup_args_free(&a);
        free(parked);
        Dbuf err = {0};
        dbuf_error(&err, "out of memory");
        command_reply(c, &err, 0);
        free(err.data);
        return;
    }
    int oom = 0;
    for (int i = 0; i < argc; i++) {
        parked->argv[i] = strdup(argv[i]);
        if (!parked->argv[i]) oom = 1;
    }
    if (oom) {
        xreadgroup_block_free(parked);
        free(parked);
        Dbuf err = {0};
        dbuf_error(&err, "out of memory");
        command_reply(c, &err, 0);
        free(err.data);
        return;
    }
    c->xreadgroup_block = parked;
    c->blocked_suppress = c->suppress_current_reply;
    /* Interest drops EPOLLIN at the next sync, so a pipelined byte
       behind the block cannot spin the loop. */
}

/* Blocking pop/move (BLMPOP/BZMPOP/BLPOP/BRPOP/BZPOPMIN/
   BZPOPMAX/BLMOVE/BRPOPLPUSH) on
   a live client: parse, pop at once when a key can pop (even with
   a timeout, as in Redis), error at once on a wrong-type key, and
   otherwise park the client until a push/ZADD makes a key
   poppable or the timeout passes. Timeout 0 waits forever. A real
   pop is logged and replicated rewritten as the plain pop it
   performed, at once here and at wake time in
   mpop_blocked_check. */
static void handle_mpop(Client *c, char **argv, int argc) {
    Dbuf reply = {0};
    MpopBlock b;
    if (mpop_parse(argv, argc, 1, &b, &reply) != 0) {
        command_reply(c, &reply, 0);
        free(reply.data);
        return;
    }
    int rc = mpop_try(&b, 0, &reply);
    if (rc != 0) {
        unsigned long long aof_seq = 0;
        if (rc == 1 && !g_replaying) {
            int rargc = 0;
            char **rargv = mpop_rewrite_argv(&b, &rargc);
            if (rargv) {
                aof_seq = propagate_command(rargv, rargc, NULL, 0);
                for (int i = 0; i < rargc; i++) free(rargv[i]);
                free(rargv);
            }
        }
        mpop_block_free(&b);
        if (rc == -1)
            dbuf_error(&reply, "WRONGTYPE Operation against a key holding the wrong kind of value");
        else if (rc == -2)
            dbuf_error(&reply, "out of memory");
        command_reply(c, &reply, aof_seq);
        free(reply.data);
        return;
    }
    free(reply.data);
    MpopBlock *parked = malloc(sizeof(*parked));
    if (!parked) {
        mpop_block_free(&b);
        Dbuf err = {0};
        dbuf_error(&err, "out of memory");
        command_reply(c, &err, 0);
        free(err.data);
        return;
    }
    *parked = b;
    c->mpop_block = parked;
    c->blocked_suppress = c->suppress_current_reply;
}

/* Re-check every client parked on a blocking pop/move, in
   client order so earlier waiters go first: answer the ones
   that can pop/move now (logging it rewritten as the plain
   operation), and time out the ones past their deadline with a
   nil array (nil bulk for BLMOVE/BRPOPLPUSH). Runs once per loop
   iteration next to xread_blocked_check, so a wake-up costs at
   most one iteration after the push that releases it. */
static void mpop_blocked_check(void) {
    long long now = now_ms();
    for (size_t i = 0; i < g_nclients; i++) {
        Client *c = &g_clients[i];
        if (!c->mpop_block) continue;
        MpopBlock *b = c->mpop_block;
        Dbuf reply = {0};
        ctx_begin(c, NULL, 0);
        int rc = mpop_try(b, 1, &reply);
        if (rc == 0 && b->deadline_ms >= 0 && now >= b->deadline_ms) {
            if (b->is_move) dbuf_null(&reply);
            else dbuf_null_array(&reply);
            blocked_reply(c, &reply, 0);
            free(reply.data);
            mpop_block_free(b);
            free(b);
            c->mpop_block = NULL;
            blocked_finish(c);
            flush_invalidations(c->gen);
            ctx_end(c, NULL, 0);
            continue;
        }
        if (rc == 0) {
            free(reply.data);
            flush_invalidations(c->gen);
            ctx_end(c, NULL, 0);
            continue;
        }
        unsigned long long aof_seq = 0;
        if (rc == 1 && !g_replaying) {
            int rargc = 0;
            char **rargv = mpop_rewrite_argv(b, &rargc);
            if (rargv) {
                aof_seq = propagate_command(rargv, rargc, NULL, 0);
                for (int j = 0; j < rargc; j++) free(rargv[j]);
                free(rargv);
            }
        }
        if (rc == -2)
            dbuf_error(&reply, "out of memory");
        blocked_reply(c, &reply, aof_seq);
        free(reply.data);
        mpop_block_free(b);
        free(b);
        c->mpop_block = NULL;
        blocked_finish(c);
        flush_invalidations(c->gen);
        ctx_end(c, NULL, 0);
    }
}

/* Re-check every client parked on XREAD or XREADGROUP BLOCK:
   answer the ones with new entries, time out the ones past their
   deadline (a nil array, as in Redis), and error the ones whose key
   stopped being a stream while they waited. Runs once per loop
   iteration, next to deferred_drain, so a wake-up costs at most one
   iteration after the XADD that should release it (the epoll_wait
   timeout is 100 ms, so a timeout lands within 100 ms of its
   deadline). A parked XREADGROUP that delivers is a write, so it is
   AOF-logged and replicated at wake time, from the command copy
   kept in the parked block. */
static void xread_blocked_check(void) {
    long long now = now_ms();
    for (size_t i = 0; i < g_nclients; i++) {
        Client *c = &g_clients[i];
        if (c->xread_block) {
            XReadArgs *a = c->xread_block;
            Dbuf reply = {0};
            ctx_begin(c, NULL, 0);
            if (a->deadline_ms >= 0 && now >= a->deadline_ms) {
                dbuf_null_array(&reply);
                blocked_reply(c, &reply, 0);
                free(reply.data);
                xread_args_free(a);
                free(a);
                c->xread_block = NULL;
                blocked_finish(c);
                flush_invalidations(c->gen);
                ctx_end(c, NULL, 0);
                continue;
            }
            int rc = xread_collect(&reply, a);
            if (rc == 0) {
                /* Still nothing: stay parked. */
                free(reply.data);
                flush_invalidations(c->gen);
                ctx_end(c, NULL, 0);
                continue;
            }
            if (rc == -1)
                dbuf_error(&reply, "WRONGTYPE Operation against a key holding the wrong kind of value");
            else if (rc == -2)
                dbuf_error(&reply, "out of memory");
            blocked_reply(c, &reply, 0);
            free(reply.data);
            xread_args_free(a);
            free(a);
            c->xread_block = NULL;
            blocked_finish(c);
            flush_invalidations(c->gen);
            ctx_end(c, NULL, 0);
            continue;
        }
        if (!c->xreadgroup_block) continue;
        XReadGroupBlock *b = c->xreadgroup_block;
        Dbuf reply = {0};
        ctx_begin(c, NULL, 0);
        if (b->args.deadline_ms >= 0 && now >= b->args.deadline_ms) {
            dbuf_null_array(&reply);
            blocked_reply(c, &reply, 0);
            free(reply.data);
            xreadgroup_block_free(b);
            free(b);
            c->xreadgroup_block = NULL;
            blocked_finish(c);
            flush_invalidations(c->gen);
            ctx_end(c, NULL, 0);
            continue;
        }
        int changed = 0;
        int rc = xreadgroup_collect(&reply, &b->args, &changed);
        if (rc == 0) {
            /* Still nothing: stay parked. */
            free(reply.data);
            flush_invalidations(c->gen);
            ctx_end(c, NULL, 0);
            continue;
        }
        unsigned long long aof_seq = 0;
        if (rc == 1 && changed && !g_replaying) {
            rdb_note_change(); /* propagates without propagate_command */
            aof_seq = aof_append(b->argv, b->argc);
            Dbuf raw = {0};
            emit_resp_cmd(&raw, b->argv, b->argc);
            forward_to_replicas(raw.data, raw.len);
            free(raw.data);
        }
        if (rc == -1)
            dbuf_error(&reply, "WRONGTYPE Operation against a key holding the wrong kind of value");
        else if (rc == -2)
            dbuf_error(&reply, "out of memory");
        blocked_reply(c, &reply, aof_seq);
        free(reply.data);
        xreadgroup_block_free(b);
        free(b);
        c->xreadgroup_block = NULL;
        blocked_finish(c);
        flush_invalidations(c->gen);
        ctx_end(c, NULL, 0);
    }
}

/* ---------- main ---------- */

static void usage(const char *prog) {
    fprintf(stderr,
        "Usage: %s [--port N] [--data-dir DIR] [--max-entries N] [--aof-fsync POLICY]\n"
        "       [--repl-backlog-size N] [--threads N] [--requirepass PASSWORD]\n"
        "       [--masterauth PASSWORD]\n"
        "  --port        TCP port to listen on (default 6379)\n"
        "  --data-dir    directory for the append-only log (default ./data)\n"
        "  --max-entries evict approximately-LRU keys past this many (default 0 = unlimited)\n"
        "  --aof-fsync   AOF fsync policy: always (default) or everysec\n"
        "  --repl-backlog-size bytes of recent replication stream kept for\n"
        "                partial resync (default 1048576, 0 disables it)\n"
        "  --threads     worker threads for background saves (default 1, 1..32)\n"
        "  --requirepass clients must AUTH with this password before any\n"
        "                other command (default none; empty disables it)\n"
        "  --masterauth  password sent as AUTH to the primary before PSYNC,\n"
        "                for a primary started with --requirepass\n",
        prog);
}

int main(int argc, char **argv) {
    int port = 6379;
    const char *data_dir = "./data";
    static struct option long_opts[] = {
        {"port", required_argument, NULL, 'p'},
        {"data-dir", required_argument, NULL, 'd'},
        {"max-entries", required_argument, NULL, 'm'},
        {"aof-fsync", required_argument, NULL, 'f'},
        {"repl-backlog-size", required_argument, NULL, 'b'},
        {"threads", required_argument, NULL, 't'},
        {"requirepass", required_argument, NULL, 'r'},
        {"masterauth", required_argument, NULL, 'a'},
        {"help", no_argument, NULL, 'h'},
        {NULL, 0, NULL, 0},
    };
    int opt;
    while ((opt = getopt_long(argc, argv, "p:d:m:f:b:t:r:a:h", long_opts, NULL)) != -1) {
        switch (opt) {
        case 'p': port = atoi(optarg); break;
        case 'd': data_dir = optarg; break;
        case 'm': g_max_entries = (size_t)atoll(optarg); break;
        case 'f':
            if (aof_set_policy(optarg) < 0) {
                fprintf(stderr, "cinder: unknown AOF fsync policy %s (want always or everysec)\n",
                        optarg);
                return 1;
            }
            break;
        case 'b': {
            long long n = atoll(optarg);
            if (n < 0) {
                fprintf(stderr, "cinder: invalid replication backlog size %s\n", optarg);
                return 1;
            }
            g_backlog_cap = (size_t)n;
            break;
        }
        case 't': {
            long long n = atoll(optarg);
            if (n < 1 || n > 32) {
                fprintf(stderr, "cinder: invalid thread count %s (want 1..32)\n", optarg);
                return 1;
            }
            g_nthreads = (int)n;
            break;
        }
        case 'r':
        case 'a': {
            /* Copy the password out, then wipe the argv copy so it
               does not sit in the process list for the life of the
               server. An empty value disables the setting, as an
               empty requirepass does in Redis. */
            char **slot = opt == 'r' ? &g_requirepass : &g_masterauth;
            free(*slot);
            *slot = NULL;
            if (optarg[0] != '\0') {
                *slot = strdup(optarg);
                if (!*slot) {
                    fprintf(stderr, "cinder: out of memory\n");
                    return 1;
                }
            }
            memset(optarg, '*', strlen(optarg));
            break;
        }
        case 'h': usage(argv[0]); return 0;
        default: usage(argv[0]); return 1;
        }
    }
    if (port <= 0 || port > 65535) {
        fprintf(stderr, "cinder: invalid port %d\n", port);
        return 1;
    }
    g_port = port;
    snprintf(g_data_dir, sizeof(g_data_dir), "%s", data_dir);

    srand((unsigned)(now_ms() ^ (long long)getpid()));
    gen_replid(g_replid);
    /* The replication backlog is allocated once, up front; a failed
       allocation disables partial resync rather than failing the start. */
    if (g_backlog_cap > 0) {
        g_backlog = malloc(g_backlog_cap);
        if (!g_backlog) {
            fprintf(stderr,
                    "cinder: warning: cannot allocate %zu-byte replication backlog; partial resync disabled\n",
                    g_backlog_cap);
            g_backlog_cap = 0;
        }
    }
    g_store = store_new();
    if (!g_store) {
        fprintf(stderr, "cinder: out of memory\n");
        return 1;
    }
    /* CLIENT TRACKING hooks: record read lookups and real key
       changes while commands run (see the tracking helpers).
       Inert until a connection turns tracking on, so the
       snapshot load and AOF replay below pay nothing. */
    g_store->on_access = tracking_on_access;
    g_store->on_change = tracking_on_change;
    g_store->on_flush = tracking_on_flush;
    g_start_ms = now_ms();

    /* The worker pool starts before the AOF replay: a background save
       is only ever requested by a live client, but the pool is part
       of the server's steady state, so it is up before any command
       runs. */
    g_pool = tp_create(g_nthreads);
    if (!g_pool) {
        fprintf(stderr, "cinder: cannot start thread pool (%d threads)\n", g_nthreads);
        return 1;
    }

    if (mkdir(data_dir, 0755) < 0 && errno != EEXIST) {
        fprintf(stderr, "cinder: cannot create data dir %s: %s\n", data_dir, strerror(errno));
        return 1;
    }
    char aof_path[1024];
    snprintf(aof_path, sizeof(aof_path), "%s/appendonly.aof", data_dir);
    snprintf(g_rdb_path, sizeof(g_rdb_path), "%s/dump.rdb", data_dir);
    snprintf(g_repl_state_path, sizeof(g_repl_state_path),
             "%s/replication.state", data_dir);
    snprintf(g_repl_backlog_path, sizeof(g_repl_backlog_path),
             "%s/repl-backlog", data_dir);
    if (aof_open(aof_path) < 0) {
        fprintf(stderr, "cinder: cannot open AOF %s: %s\n", aof_path, strerror(errno));
        return 1;
    }
    /* Load the snapshot first, then replay the AOF over it. The AOF
       holds the complete history, so replaying it after the snapshot
       reproduces the exact final state; a missing snapshot is normal
       (nothing saved yet), a corrupt one is only a warning. */
    errno = 0;
    long long rdb_keys = rdb_load(g_store, g_rdb_path,
                                  &g_rdb_last_load_keys_expired,
                                  &g_rdb_last_load_keys_loaded);
    if (rdb_keys >= 0)
        printf("cinder: loaded %lld keys from snapshot %s\n", rdb_keys, g_rdb_path);
    else if (errno != ENOENT)
        fprintf(stderr, "cinder: warning: snapshot %s is corrupt (%s); continuing with AOF replay\n",
                g_rdb_path, strerror(errno));
    replay_aof(aof_path);
    /* A clean-shutdown replication state file resumes the stream
       position a replica had when it last stopped; see
       repl_state_load. A persisted backlog likewise resumes this
       node's run id, offset and backlog; see repl_backlog_load. */
    repl_state_load();
    repl_backlog_load();

    signal(SIGINT, on_signal);
    signal(SIGTERM, on_signal);
    signal(SIGPIPE, SIG_IGN);

    int listener = socket(AF_INET, SOCK_STREAM, 0);
    if (listener < 0) {
        perror("socket");
        return 1;
    }
    int one = 1;
    setsockopt(listener, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    struct sockaddr_in addr;
    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons((uint16_t)port);
    if (bind(listener, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        return 1;
    }
    if (listen(listener, 128) < 0) {
        perror("listen");
        return 1;
    }
    set_nonblocking(listener);
    printf("cinder %s listening on port %d (data dir %s, max entries %zu, aof fsync %s, repl backlog %zu bytes, threads %d, auth %s)\n",
           CINDER_VERSION, port, data_dir, g_max_entries, aof_policy_name(), g_backlog_cap, g_nthreads,
           g_requirepass ? "required" : "off");
    fflush(stdout);

    /* The event loop is epoll-based: the listener and every client fd
       are registered once (client_add / client_remove), and each
       iteration syncs each client's interest (EPOLLOUT while it has
       output pending or a replication connect is completing) before
       waiting. Level-triggered, like the poll() loop it replaces, so a
       ready fd is reported on every wait until its condition clears.
       Unlike that loop, the ready set is fixed when epoll_wait returns,
       so a client added mid-iteration (REPLICAOF) cannot run past the
       end of the event array. */
    g_epollfd = epoll_create1(0);
    if (g_epollfd < 0) {
        perror("epoll_create1");
        return 1;
    }
    struct epoll_event lev;
    memset(&lev, 0, sizeof(lev));
    lev.events = EPOLLIN;
    lev.data.fd = listener;
    if (epoll_ctl(g_epollfd, EPOLL_CTL_ADD, listener, &lev) < 0) {
        perror("epoll_ctl listener");
        return 1;
    }
    /* The AOF flush thread wakes the loop through this fd after every
       completed sync, so a reply deferred on that sync goes out at
       once instead of waiting for the next epoll_wait timeout. */
    g_aof_wakeup_fd = aof_wakeup_fd();
    if (g_aof_wakeup_fd >= 0) {
        struct epoll_event wev;
        memset(&wev, 0, sizeof(wev));
        wev.events = EPOLLIN;
        wev.data.fd = g_aof_wakeup_fd;
        if (epoll_ctl(g_epollfd, EPOLL_CTL_ADD, g_aof_wakeup_fd, &wev) < 0)
            perror("epoll_ctl aof wakeup");
    }

    long long loop = 0;
    while (g_running) {
        /* Release replies whose sync landed (the backstop for the
           wakeup fd, which usually drains them as soon as the sync
           completes). This runs before the interest sync, so a reply
           released here is registered for EPOLLOUT in the same
           iteration and written without waiting out a timeout. */
        deferred_drain();
        /* Answer or time out clients parked on XREAD BLOCK. This runs
           before the interest sync, so a client released here is
           registered for EPOLLIN again in the same iteration and
           can send its next command without waiting out a timeout. */
        xread_blocked_check();
        mpop_blocked_check();
        /* A CLIENT PAUSE whose timeout just passed ends here, before
           the interest sync re-enables EPOLLIN on the clients it
           held; client_pause_active flags the resume so their
           buffered commands are re-presented below. */
        client_pause_active();
        for (size_t i = 0; i < g_nclients; i++)
            client_sync_interest(&g_clients[i]);
        /* Wake at the pause deadline, not up to 100 ms after it,
           and at once when held commands are waiting to resume
           (a pause ending, or a blocking command that ended
           with pipelined commands already in its buffer). */
        int wait_ms = 100;
        for (size_t i = 0; i < g_nclients; i++)
            if (g_clients[i].resume_buffered && !g_clients[i].dead)
                wait_ms = 0;
        if (g_pause_resume_pending && !g_pause_until_ms) wait_ms = 0;
        else if (g_pause_until_ms) {
            long long left = g_pause_until_ms - now_ms();
            if (left < wait_ms) wait_ms = left > 0 ? (int)left : 0;
        }
        /* Close the previous cycle for INFO stats'
           eventloop_duration_sum: everything since its wait
           returned -- event handling, the sweep, and this
           iteration's housekeeping above -- is processing;
           the wait about to block is not. */
        if (g_eventloop_cycle_start_us) {
            long long dur = monotonic_us() -
                g_eventloop_cycle_start_us;
            if (dur > 0) g_eventloop_duration_sum += dur;
            g_eventloop_cycle_start_us = 0;
        }
        struct epoll_event events[128];
        int nev = epoll_wait(g_epollfd, events, 128, wait_ms);
        if (nev < 0) {
            if (errno == EINTR) continue;
            perror("epoll_wait");
            break;
        }
        /* One turn of the loop, counted for INFO stats'
           eventloop_cycles: the wait returned, with events or
           on its timeout; an EINTR above turned nothing. Its
           processing clock for eventloop_duration_sum starts
           here and closes just before the next wait. */
        g_eventloop_cycles++;
        g_eventloop_cycle_start_us = monotonic_us();
        /* Feed the instantaneous eventloop fields' ring
           where the loop turns, idle timeout turns included
           (see the sampler at the top of the file); the
           sampler throttles itself to one sample per
           100 ms, so a busy loop pays a comparison a turn. */
        cycles_sample(now_ms());
        if (g_pause_resume_pending && !client_pause_active()) {
            /* Held commands already sit in their clients' input
               buffers, so no socket readiness will ever fire for
               them: present those clients to the event handling
               below as if readable. The read there finds nothing
               new (EAGAIN) and falls through to the buffered
               bytes. If the event array filled up, the rest wait
               for the next iteration, which the still-set flag
               makes immediate. */
            int room = 128 - nev;
            int presented = 0, remaining = 0;
            for (size_t i = 0; i < g_nclients; i++) {
                Client *cl = &g_clients[i];
                if (!cl->pause_blocked || cl->dead) continue;
                if (presented >= room) { remaining = 1; break; }
                /* A real EPOLLIN event for this fd may already
                   be in the array (new bytes arrived as the
                   pause ended); that event processes the buffer
                   in order, so a second presentation would only
                   re-read EAGAIN. An EPOLLOUT-only event does
                   not process the buffer, so it does not count. */
                int already = 0;
                for (int e = 0; e < nev; e++)
                    if (events[e].data.fd == cl->fd &&
                        (events[e].events & EPOLLIN))
                        already = 1;
                if (already) continue;
                events[nev].events = EPOLLIN;
                events[nev].data.fd = cl->fd;
                nev++;
                presented++;
            }
            if (!remaining) g_pause_resume_pending = 0;
        }
        {
            /* Same re-presentation for a client whose blocking
               command just ended (data, timeout, or CLIENT
               UNBLOCK) with pipelined commands already in its
               input buffer: present it once as readable so
               those commands run in order behind the blocking
               reply. A client with a real event already queued
               processes its buffer through that event. If the
               array filled up, the flag stays set and the next
               iteration is immediate. */
            int room = 128 - nev;
            int presented = 0;
            for (size_t i = 0; i < g_nclients; i++) {
                Client *cl = &g_clients[i];
                if (!cl->resume_buffered) continue;
                if (cl->dead || cl->xread_block ||
                    cl->xreadgroup_block || cl->mpop_block) {
                    cl->resume_buffered = 0;
                    continue;
                }
                if (presented >= room) break;
                int already = 0;
                for (int e = 0; e < nev; e++)
                    if (events[e].data.fd == cl->fd &&
                        (events[e].events & EPOLLIN))
                        already = 1;
                cl->resume_buffered = 0;
                if (already) continue;
                events[nev].events = EPOLLIN;
                events[nev].data.fd = cl->fd;
                nev++;
                presented++;
            }
        }
        for (int e = 0; e < nev; e++) {
            uint32_t re = events[e].events;
            int fd = events[e].data.fd;
            if (fd == listener) {
                if (re & EPOLLIN) {
                    for (;;) {
                        int cfd = accept(listener, NULL, NULL);
                        if (cfd < 0) break;
                            g_connections_received++;
                        set_nonblocking(cfd);
                        set_tcp_nodelay(cfd);
                        client_add(cfd);
                        /* A new normal client is the one
                           moment connected_clients can rise,
                           so the peak is raised here, not
                           sampled at INFO: a client gone
                           before the next INFO still counts.
                           (If client_add ran out of memory it
                           closed the socket and added nothing,
                           and the count is unchanged.) */
                        {
                            long long connected_now =
                                (long long)
                                    connected_clients_count();
                            if (connected_now >
                                g_concurrent_connections_peak)
                                g_concurrent_connections_peak =
                                    connected_now;
                        }
                    }
                }
                continue;
            }
            if (fd == g_aof_wakeup_fd) {
                /* A flush-thread sync landed: drain the wakeup pipe
                   and release the replies it covers. */
                uint64_t v;
                while (read(fd, &v, sizeof(v)) > 0) { }
                deferred_drain();
                continue;
            }
            /* Find the client by fd: the client array compacts on
               removal, so an index is never stable across the loop. */
            size_t idx = g_nclients; /* sentinel: already gone */
            for (size_t i = 0; i < g_nclients; i++)
                if (g_clients[i].fd == fd) { idx = i; break; }
            if (idx == g_nclients) continue;
            /* Already dead this iteration (CLIENT KILL from another
               connection, say): its ready event must not let it run
               commands queued behind the kill. The sweep below
               removes it. */
            if (g_clients[idx].dead) continue;
            Client *c = &g_clients[idx];
            if (re & (EPOLLERR | EPOLLHUP)) { c->dead = 1; continue; }
            if ((c->xread_block || c->xreadgroup_block || c->mpop_block ||
                 c->pause_blocked) &&
                (re & EPOLLRDHUP)) {
                /* A client parked on XREAD or XREADGROUP BLOCK, or
                   held by CLIENT PAUSE, went away: drop the parked
                   request (or held command) with it instead of
                   waiting out its deadline (its EPOLLIN is
                   suppressed while blocked, so without this the
                   half-close would not be noticed until the read
                   timed out, and level-triggered RDHUP would spin
                   the loop meanwhile). */
                c->dead = 1;
                continue;
            }
            if (c->is_repl_link && c->repl_connecting && (re & EPOLLOUT)) {
                /* Non-blocking connect finished: check for an error,
                   then ask the primary for a full sync. */
                int err = 0;
                socklen_t elen = sizeof(err);
                if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR, &err, &elen) < 0 ||
                    err != 0) {
                    fprintf(stderr, "cinder: replication link failed: %s\n",
                            strerror(err ? err : ECONNREFUSED));
                    c->dead = 1;
                    continue;
                }
                c->repl_connecting = 0;
                send_psync_request(c);
            }
            if (re & EPOLLOUT && c->out.len > 0) {
                ssize_t w = write(c->fd, c->out.data, c->out.len);
                if (w > 0) {
                    g_net_output_bytes += w;
                    if (c->is_replica || c->is_repl_link)
                        g_net_repl_output_bytes += w;
                    g_writes_processed++;
                    memmove(c->out.data, c->out.data + w, c->out.len - (size_t)w);
                    c->out.len -= (size_t)w;
                } else if (w < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
                    c->dead = 1;
                    continue;
                }
            }
            if (re & EPOLLIN) {
                /* A full buffer (a held CLIENT PAUSE pipeline can
                   fill it) must not read with size 0: that returns
                   0 and would look like a disconnect. The buffered
                   commands run first and make room. */
                ssize_t r = c->inlen < sizeof(c->inbuf)
                    ? read(c->fd, c->inbuf + c->inlen,
                           sizeof(c->inbuf) - c->inlen)
                    : (errno = EAGAIN, -1);
                if (r == 0) { c->dead = 1; continue; }
                if (r < 0) {
                    if (errno != EAGAIN && errno != EWOULDBLOCK) {
                        c->dead = 1;
                        continue;
                    }
                    /* Nothing new on the socket. Normally that is
                       the end of it, but a client re-presented
                       after CLIENT PAUSE holds its commands in
                       inbuf already: fall through and run those. */
                    if (c->inlen == 0) continue;
                } else {
                    c->inlen += (size_t)r;
                    g_net_input_bytes += r;
                    if (c->is_replica || c->is_repl_link)
                        g_net_repl_input_bytes += r;
                    g_reads_processed++;
                }
                /* Execute every complete command in the buffer. */
                size_t off = 0;
                int shutdown = 0;
                while (off < c->inlen) {
                    /* The primary ends a full sync with a +FULLSYNC
                       marker line, which is not a command; skip it
                       (and any -ERR line) on the replication link.
                       Learn the primary's run id and stream offset
                       from +FULLRESYNC, and mark the end of the dump
                       with +FULLSYNC: dump bytes are the snapshot,
                       not the live stream, so they do not advance the
                       slave offset. */
                    if (c->is_repl_link &&
                        (c->inbuf[off] == '+' || c->inbuf[off] == '-')) {
                        size_t j = off;
                        int found = 0;
                        while (j + 1 < c->inlen) {
                            if (c->inbuf[j] == '\r' && c->inbuf[j + 1] == '\n') {
                                found = 1;
                                break;
                            }
                            j++;
                        }
                        if (!found) break; /* need more data */
                        if (c->inbuf[off] == '+') {
                            size_t linelen = j - off;
                            if (linelen >= 12 &&
                                memcmp(c->inbuf + off, "+FULLRESYNC ", 12) == 0 &&
                                linelen < 100) {
                                char line[100];
                                char rid[41];
                                long long o;
                                memcpy(line, c->inbuf + off, linelen);
                                line[linelen] = '\0';
                                if (sscanf(line + 12, "%40s %lld", rid, &o) == 2) {
                                    snprintf(g_primary_replid,
                                             sizeof(g_primary_replid), "%s", rid);
                                    g_slave_repl_offset = o;
                                    c->repl_syncing = 1;
                                }
                            } else if (linelen >= 10 &&
                                       memcmp(c->inbuf + off, "+CONTINUE ", 10) == 0 &&
                                       linelen < 100) {
                                /* Partial resync: the stream resumes
                                   at the offset we asked for, so the
                                   bytes that follow are live stream,
                                   not a dump. Take the offset from
                                   the line and stay out of syncing
                                   mode, so each applied command
                                   advances the slave offset. */
                                char line[100];
                                char rid[41];
                                long long o;
                                memcpy(line, c->inbuf + off, linelen);
                                line[linelen] = '\0';
                                if (sscanf(line + 10, "%40s %lld", rid, &o) == 2) {
                                    snprintf(g_primary_replid,
                                             sizeof(g_primary_replid), "%s", rid);
                                    g_slave_repl_offset = o;
                                }
                                c->repl_syncing = 0;
                            } else if (linelen >= 9 &&
                                       memcmp(c->inbuf + off, "+FULLSYNC", 9) == 0) {
                                c->repl_syncing = 0;
                            }
                        } else {
                            /* An error line from the primary is a
                               refused handshake — NOAUTH/WRONGPASS
                               when its --requirepass and our
                               --masterauth disagree. Log it rather
                               than skipping it silently, or the
                               replica just never syncs and nothing
                               says why. */
                            fprintf(stderr, "cinder: primary refused "
                                            "replication handshake: %.*s\n",
                                    (int)(j - off), c->inbuf + off);
                        }
                        off = j + 2;
                        continue;
                    }
                    char **cargv = NULL;
                    int cargc = 0;
                    size_t consumed = 0;
                    int prc = resp_parse_command(c->inbuf + off, c->inlen - off,
                                                 &cargv, &cargc, &consumed);
                    if (prc == 0) break; /* need more data */
                    if (prc < 0) {
                        /* Even this error is suppressed under
                           CLIENT REPLY OFF/SKIP, as in Redis;
                           the connection still closes. */
                        if (!c->reply_off && !c->reply_skip_next)
                            dbuf_error(&c->out, "Protocol error");
                        c->reply_skip_next = 0;
                        c->dead = 1;
                        break;
                    }
                    if (command_pause_held(c, cargv, cargc)) {
                        /* CLIENT PAUSE holds this command: leave it
                           unconsumed at the head of the buffer (and
                           everything pipelined behind it in order)
                           until the pause ends. It is counted and
                           stamped only when it finally runs. Replies
                           already made in this batch still flush
                           below. */
                        c->pause_blocked = 1;
                        for (int k = 0; k < cargc; k++) free(cargv[k]);
                        free(cargv);
                        break;
                    }
                    c->pause_blocked = 0;
                    /* This command is consumed as it runs, so
                       pending input (qbuf, INFO clients'
                       client_recent_max_input_buffer) is what
                       sits behind it in the buffer, not the
                       command itself or the batch before it. */
                    c->in_consumed = off + consumed;
                    /* CLIENT REPLY: decide this command's reply
                       suppression now, when it starts running
                       (a pause-held command consumes a pending
                       SKIP only when it finally runs, and a
                       pipelined REPLY ON cannot resurrect a
                       suppressed reply behind it). REPLY ON and
                       a well-formed RESET are exempt from
                       reply_off so they can turn replies back
                       on and answer; a pending SKIP still
                       suppresses REPLY ON, as in Redis, while
                       RESET clears it and answers. The
                       replication link's replies are discarded
                       anyway and it never sets either flag. */
                    c->suppress_current_reply = 0;
                    if (!c->is_repl_link) {
                        /* A REPLY ON queued inside MULTI does
                           not turn replies on until EXEC, so
                           its QUEUED is suppressed like the
                           rest of the transaction. */
                        int reply_on = !c->in_multi &&
                            strcasecmp(cargv[0], "CLIENT") == 0 &&
                            cargc == 3 &&
                            strcasecmp(cargv[1], "REPLY") == 0 &&
                            strcasecmp(cargv[2], "ON") == 0;
                        int reset =
                            strcasecmp(cargv[0], "RESET") == 0 &&
                            cargc == 1;
                        if (reset)
                            c->suppress_current_reply = 0;
                        else if (reply_on)
                            c->suppress_current_reply =
                                c->reply_skip_next;
                        else
                            c->suppress_current_reply =
                                c->reply_off || c->reply_skip_next;
                        c->reply_skip_next = 0;
                    }
                    g_commands_processed++;
                    ops_sample(now_ms());
                    /* CLIENT INFO's idle/cmd: stamp every command
                       this connection sends (the replication link's
                       streamed commands included), with the name
                       lowercased and sanitized so a crafted command
                       name cannot break the INFO line's fields. */
                    c->last_cmd_ms = now_ms();
                    {
                        size_t li = 0;
                        for (const char *p = cargv[0]; *p &&
                             li < sizeof(c->last_cmd) - 1; p++, li++) {
                            unsigned char ch =
                                (unsigned char)tolower((unsigned char)*p);
                            c->last_cmd[li] =
                                (isalnum(ch) || ch == '_' || ch == '-')
                                    ? (char)ch : '_';
                        }
                        c->last_cmd[li] = '\0';
                    }
                    const char *raw = c->inbuf + off;
                    size_t rawlen = consumed;
                    /* Per-command context for CLIENT NO-TOUCH /
                       TRACKING: the store hooks read it while
                       this command runs, whichever branch below
                       runs it (dispatch, EXEC, a blocking
                       handler, the replication link). */
                    ctx_begin(c, cargv, cargc);
                    if (c->is_repl_link) {
                        /* A command streamed from the primary: apply
                           it, log it to our own AOF, and forward it
                           to our own replicas. The reply is discarded;
                           the primary never reads it. QUIT/SHUTDOWN
                           from a primary are ignored. The slave offset
                           is a stream position, so it advances for
                           every byte received on the link, even a
                           command that turns out to be a no-op locally
                           (a DEL of an already-expired key, say):
                           otherwise the offset would lag the stream
                           and a later PSYNC would replay commands
                           already applied. Dump bytes are the
                           exception: while repl_syncing they are the
                           snapshot, not the stream. */
                        Dbuf reply = {0};
                        g_applying_replication = 1;
                        int drc = dispatch(cargv, cargc, &reply);
                        g_applying_replication = 0;
                        free(reply.data);
                        if (!c->repl_syncing)
                            g_slave_repl_offset += (long long)rawlen;
                        if (drc == 1) {
                            propagate_command(cargv, cargc, raw, rawlen);
                        } else {
                            /* A dispatch that rewrote itself always
                               returns 1, so nothing is stashed here;
                               drop any rewrite defensively. */
                            rewrite_clear();
                        }
                    } else if (!c->authenticated &&
                               strcasecmp(cargv[0], "AUTH") != 0 &&
                               strcasecmp(cargv[0], "HELLO") != 0 &&
                               strcasecmp(cargv[0], "QUIT") != 0 &&
                               strcasecmp(cargv[0], "RESET") != 0) {
                        /* --requirepass gate: until AUTH succeeds,
                           only AUTH, HELLO, QUIT, and RESET run, as
                           in Redis — SYNC/PSYNC included, so a
                           replica must authenticate (its
                           --masterauth) before it can sync, and
                           MIGRATE's forwarded AUTH is what lets it
                           into a protected destination. HELLO passes
                           the gate so it can carry its own AUTH; a
                           bare HELLO still answers NOAUTH itself.
                           The replication link above bypasses this:
                           a primary's stream is trusted, and the AOF
                           replay never reaches here. */
                        /* Refused before execution: this
                           command's rejected_calls counts it
                           (unknown names record nothing). */
                        commandstats_record_rejected(cargv[0]);
                        Dbuf reply = {0};
                        dbuf_putf(&reply, "-NOAUTH Authentication "
                                          "required.\r\n");
                        command_reply(c, &reply, 0);
                        free(reply.data);
                    } else if (c->in_multi &&
                               strcasecmp(cargv[0], "MULTI") != 0 &&
                               strcasecmp(cargv[0], "EXEC") != 0 &&
                               strcasecmp(cargv[0], "DISCARD") != 0 &&
                               strcasecmp(cargv[0], "WATCH") != 0 &&
                               strcasecmp(cargv[0], "RESET") != 0) {
                        /* Inside MULTI, every other command queues
                           instead of executing: the client gets
                           +QUEUED and the command runs at EXEC, in
                           order, atomically with the rest. WATCH is
                           not queued: it runs at once and errors
                           inside MULTI, as in Redis. RESET is not
                           queued either: it runs at once and throws
                           the transaction away, which is the point
                           of it for a pooled connection handed back
                           mid-MULTI, as in Redis. UNWATCH does
                           queue, as in Redis, and runs at EXEC. An
                           XREAD or XREADGROUP with BLOCK cannot
                           queue: there is no client to park at EXEC
                           time, so it errors at once, as in Redis. */
                        Dbuf reply = {0};
                        if ((strcasecmp(cargv[0], "XREAD") == 0 ||
                             strcasecmp(cargv[0], "XREADGROUP") == 0) &&
                            xread_has_block(cargv, cargc))
                            dbuf_error(&reply, "BLOCK is not allowed in MULTI/EXEC");
                        else if (multi_queue(c, cargv, cargc) < 0)
                            dbuf_error(&reply, "ERR out of memory");
                        else
                            dbuf_simple(&reply, "QUEUED");
                        command_reply(c, &reply, 0);
                        free(reply.data);
                    } else if (strcasecmp(cargv[0], "SYNC") == 0 && cargc == 1) {
                        /* A replica asking for a full sync. */
                        c->is_replica = 1;
                        g_sync_full++;
                        send_full_sync(c);
                    } else if (strcasecmp(cargv[0], "PSYNC") == 0 && cargc == 3) {
                        /* A replica asking to resume from an offset.
                           Same run id and an offset still in the
                           backlog: partial resync, stream only the
                           missed bytes. Anything else: full resync. */
                        long long want = -1;
                        parse_ll(cargv[2], &want);
                        c->is_replica = 1;
                        if (strcasecmp(cargv[1], g_replid) == 0 &&
                            backlog_contains(want)) {
                            g_sync_partial_ok++;
                            dbuf_putf(&c->out, "+CONTINUE %s %lld\r\n",
                                      g_replid, want);
                            backlog_send(c, want);
                        } else {
                            /* "?" asks for a full sync outright;
                               any other run id was a partial
                               resync attempt this node refused. */
                            if (strcmp(cargv[1], "?") != 0)
                                g_sync_partial_err++;
                            g_sync_full++;
                            dbuf_putf(&c->out, "+FULLRESYNC %s %lld\r\n",
                                      g_replid, g_master_repl_offset);
                            send_full_sync(c);
                        }
                    } else if (strcasecmp(cargv[0], "REPLICAOF") == 0) {
                        Dbuf reply = {0};
                        handle_replicaof(cargv, cargc, &reply);
                        command_reply(c, &reply, 0);
                        free(reply.data);
                        /* handle_replicaof may add a client, which
                           can move the client array. */
                        c = &g_clients[idx];
                    } else if (c->is_replica) {
                        /* A replica connection is read-only; it only
                           ever sends PING to check the link. */
                        if (strcasecmp(cargv[0], "PING") == 0) {
                            Dbuf reply = {0};
                            dispatch(cargv, cargc, &reply);
                            command_reply(c, &reply, 0);
                            free(reply.data);
                        } else {
                            Dbuf reply = {0};
                            dbuf_error(&reply, "replica connection is read-only");
                            command_reply(c, &reply, 0);
                            free(reply.data);
                        }
                    } else {
                        /* MULTI/EXEC/DISCARD/WATCH/UNWATCH/RESET are
                           transaction control, handled here rather than in dispatch:
                           they are per-client state, not store
                           operations, and they are never AOF-logged or
                           replicated — only the commands EXEC runs are.
                           AUTH/HELLO/CLIENT are the same kind of
                           per-client state; inside MULTI they queued
                           above and run at EXEC. */
                        if (strcasecmp(cargv[0], "AUTH") == 0) {
                            Dbuf reply = {0};
                            handle_auth(c, cargv, cargc, &reply);
                            command_reply(c, &reply, 0);
                            free(reply.data);
                        } else if (strcasecmp(cargv[0], "HELLO") == 0) {
                            Dbuf reply = {0};
                            handle_hello(c, cargv, cargc, &reply);
                            command_reply(c, &reply, 0);
                            free(reply.data);
                        } else if (strcasecmp(cargv[0], "CLIENT") == 0) {
                            /* Per-client state like AUTH/HELLO;
                               inside MULTI it queued above and runs
                               at EXEC. The NOAUTH gate above already
                               refused it on an unauthenticated
                               connection, as in Redis. */
                            Dbuf reply = {0};
                            handle_client(c, cargv, cargc, &reply, 0);
                            command_reply(c, &reply, 0);
                            free(reply.data);
                            if (c->close_after_reply) {
                                /* CLIENT KILL matched this
                                   connection itself: the count
                                   still has to reach it, so flush
                                   (waiting out any parked replies,
                                   like QUIT) before closing. The
                                   dead mark also stops any pipelined
                                   commands behind the KILL. */
                                deferred_flush_client(c);
                                c->dead = 1;
                            }
                        } else if (strcasecmp(cargv[0], "MULTI") == 0) {
                            Dbuf reply = {0};
                            if (cargc != 1)
                                dbuf_error(&reply, "wrong number of arguments for 'multi' command");
                            else if (c->in_multi)
                                dbuf_error(&reply, "MULTI calls can not be nested");
                            else {
                                c->in_multi = 1;
                                dbuf_simple(&reply, "OK");
                            }
                            command_reply(c, &reply, 0);
                            free(reply.data);
                        } else if (strcasecmp(cargv[0], "EXEC") == 0) {
                            if (cargc != 1) {
                                Dbuf reply = {0};
                                dbuf_error(&reply, "wrong number of arguments for 'exec' command");
                                command_reply(c, &reply, 0);
                                free(reply.data);
                            } else if (!c->in_multi) {
                                Dbuf reply = {0};
                                dbuf_error(&reply, "EXEC without MULTI");
                                command_reply(c, &reply, 0);
                                free(reply.data);
                            } else {
                                handle_exec(c, &shutdown);
                            }
                        } else if (strcasecmp(cargv[0], "DISCARD") == 0) {
                            Dbuf reply = {0};
                            if (cargc != 1)
                                dbuf_error(&reply, "wrong number of arguments for 'discard' command");
                            else if (!c->in_multi)
                                dbuf_error(&reply, "DISCARD without MULTI");
                            else {
                                multi_clear(c);
                                watch_clear(c);
                                c->in_multi = 0;
                                dbuf_simple(&reply, "OK");
                            }
                            command_reply(c, &reply, 0);
                            free(reply.data);
                        } else if (strcasecmp(cargv[0], "WATCH") == 0) {
                            Dbuf reply = {0};
                            if (cargc < 2)
                                dbuf_error(&reply, "wrong number of arguments for 'watch' command");
                            else if (c->in_multi)
                                dbuf_error(&reply, "WATCH inside MULTI is not allowed");
                            else {
                                int bad = 0;
                                for (int k = 1; k < cargc; k++) {
                                    if (watch_add(c, cargv[k]) < 0) {
                                        bad = 1;
                                        break;
                                    }
                                }
                                if (bad)
                                    dbuf_error(&reply, "ERR out of memory");
                                else
                                    dbuf_simple(&reply, "OK");
                            }
                            command_reply(c, &reply, 0);
                            free(reply.data);
                        } else if (strcasecmp(cargv[0], "UNWATCH") == 0) {
                            Dbuf reply = {0};
                            if (cargc != 1)
                                dbuf_error(&reply, "wrong number of arguments for 'unwatch' command");
                            else {
                                watch_clear(c);
                                dbuf_simple(&reply, "OK");
                            }
                            command_reply(c, &reply, 0);
                            free(reply.data);
                        } else if (strcasecmp(cargv[0], "RESET") == 0) {
                            /* RESET — put the connection back to a
                               fresh state and answer +RESET, as in
                               Redis: any MULTI in progress is
                               discarded with its queue, the
                               WATCH set is cleared, and the AUTH
                               state drops back to the connect state
                               (unauthenticated under --requirepass),
                               which is what makes RESET safe for a
                               pooled connection handed back. The
                               CLIENT SETNAME/SETINFO labels drop too,
                               as in Redis, and so do client tracking,
                               the NO-EVICT/NO-TOUCH flags, and the
                               CLIENT REPLY OFF/SKIP state (replies
                               come back on, and +RESET itself is
                               answered even from reply-off). Redis
                               also drops the selected database and
                               the RESP protocol version; cinder has
                               one database and RESP2 only, so there
                               is nothing else to drop.
                               It runs at once even inside
                               MULTI (see the queue exemption above)
                               and is never AOF-logged or replicated:
                               it is per-client state, not a store
                               operation. A wrong-argument RESET
                               errors and resets nothing, so a
                               transaction in progress survives it. */
                            Dbuf reply = {0};
                            if (cargc != 1)
                                dbuf_error(&reply, "wrong number of arguments for 'reset' command");
                            else {
                                multi_clear(c);
                                watch_clear(c);
                                c->in_multi = 0;
                                c->authenticated = g_requirepass == NULL;
                                free(c->name);
                                c->name = NULL;
                                free(c->lib_name);
                                c->lib_name = NULL;
                                free(c->lib_ver);
                                c->lib_ver = NULL;
                                tracking_clear(c);
                                c->no_evict = 0;
                                c->no_touch = 0;
                                c->reply_off = 0;
                                c->reply_skip_next = 0;
                                dbuf_simple(&reply, "RESET");
                            }
                            command_reply(c, &reply, 0);
                            free(reply.data);
                        } else if (strcasecmp(cargv[0], "XREAD") == 0) {
                            /* XREAD needs the client itself for BLOCK
                               (it parks the client until data arrives),
                               so it is handled here rather than in
                               dispatch; the non-blocking form still
                               runs through dispatch at EXEC. */
                            handle_xread(c, cargv, cargc);
                        } else if (strcasecmp(cargv[0], "BLMPOP") == 0 ||
                                   strcasecmp(cargv[0], "BZMPOP") == 0 ||
                                   strcasecmp(cargv[0], "BLPOP") == 0 ||
                                   strcasecmp(cargv[0], "BRPOP") == 0 ||
                                   strcasecmp(cargv[0], "BZPOPMIN") == 0 ||
                                   strcasecmp(cargv[0], "BZPOPMAX") == 0 ||
                                   strcasecmp(cargv[0], "BLMOVE") == 0 ||
                                   strcasecmp(cargv[0], "BRPOPLPUSH") == 0) {
                            /* Blocking pop/move needs the
                               client itself to park on; inside
                               MULTI it queued above and dispatch
                               tries once at EXEC. */
                            handle_mpop(c, cargv, cargc);
                        } else if (strcasecmp(cargv[0], "XREADGROUP") == 0) {
                            /* XREADGROUP needs the client itself for
                               BLOCK, for the same reason; the
                               non-blocking form still runs through
                               dispatch at EXEC. */
                            handle_xreadgroup(c, cargv, cargc);
                        } else {
                            Dbuf reply = {0};
                            int drc = dispatch(cargv, cargc, &reply);
                            unsigned long long aof_seq = 0;
                            if (drc == 1 && !g_replaying) {
                                aof_seq = propagate_command(cargv, cargc, raw, rawlen);
                            } else {
                                rewrite_clear();
                            }
                            /* Under `always` a mutating reply parks until
                               the flush thread's sync covers its append;
                               client_reply also parks later replies behind
                               it, so per-client order never breaks. */
                            command_reply(c, &reply, aof_seq);
                            free(reply.data);
                            if (drc == 2) {
                                /* QUIT behind parked replies: wait for the
                                   syncs and flush the socket, or the
                                   client never sees the +OKs. */
                                deferred_flush_client(c);
                                c->dead = 1;
                            }
                            if (drc == 3) shutdown = 1;
                        }
                    }
                    /* Invalidations go out after this command's
                       reply, so a tracking writer reads its own
                       reply first. */
                    flush_invalidations(c->gen);
                    ctx_end(c, cargv, cargc);
                    c->suppress_current_reply = 0;
                    for (int k = 0; k < cargc; k++) free(cargv[k]);
                    free(cargv);
                    off += consumed;
                    /* A command that just parked on a blocking
                       read/pop ends this batch: commands
                       pipelined behind it wait in inbuf until
                       the block ends (data, timeout, or CLIENT
                       UNBLOCK), then run in order — they must
                       not overtake the blocking reply. */
                    if (c->dead || shutdown || c->xread_block ||
                        c->xreadgroup_block || c->mpop_block)
                        break;
                }
                if (off > 0) {
                    memmove(c->inbuf, c->inbuf + off, c->inlen - off);
                    c->inlen -= off;
                }
                /* Whatever remains buffered is all pending. */
                c->in_consumed = 0;
                /* Push the replies out at once instead of waiting for
                   the next iteration's EPOLLOUT turn: a sequential
                   client otherwise pays a whole extra epoll_wait plus
                   an interest re-sync per request before it sees its
                   reply. One non-blocking write for the whole batch,
                   so a pipeline still costs one write, not one per
                   command; a partial write leaves the rest buffered
                   and the EPOLLOUT branch above picks it up as
                   before. Replies parked on an `always` sync never
                   reach c->out until their sync lands, so this cannot
                   overtake one. */
                if (!c->dead && c->out.len > 0) {
                    ssize_t w = write(c->fd, c->out.data, c->out.len);
                    if (w > 0) {
                        g_net_output_bytes += w;
                        if (c->is_replica || c->is_repl_link)
                            g_net_repl_output_bytes += w;
                        g_writes_processed++;
                        memmove(c->out.data, c->out.data + w,
                                c->out.len - (size_t)w);
                        c->out.len -= (size_t)w;
                    } else if (w < 0 && errno != EAGAIN &&
                               errno != EWOULDBLOCK) {
                        c->dead = 1;
                    }
                }
                if (shutdown) g_running = 0;
            }
        }
        /* Sweep dead clients. */
        for (size_t i = 0; i < g_nclients;) {
            if (g_clients[i].dead) client_remove(i);
            else i++;
        }
        /* everysec AOF policy: flush pending writes once a second. */
        aof_tick();
        /* Appends are staged in memory during the read batch; write
           them to the file in one syscall now, before waking the
           flush thread, so the sync the kick triggers covers them. */
        aof_flush_staged();
        /* `always` AOF policy: wake the flush thread for the appends
           made this iteration, now that the burst is fully appended. */
        aof_kick();
        if ((++loop % 100) == 0) {
            store_expire_scan(g_store, 20);
            /* Keys the scan expired invalidate tracked caches
               like any other deletion. */
            flush_invalidations(0);
        }
    }

    printf("\ncinder: shutting down, %zu keys in memory\n", store_size(g_store));
    /* Wait for the pool to drain before the store is freed and the
       process exits, so a background save that already started
       always lands its snapshot. */
    tp_shutdown(g_pool);
    g_pool = NULL;
    /* Persist the replication stream position, if this node is a
       replica, so a clean restart can resume from it, and the
       replication identity and backlog, so replicas can still
       partial-resync after this node restarts. */
    repl_state_save();
    repl_backlog_save();
    /* Deferred `always`-policy replies: wait for the syncs covering
       them and deliver them into the clients' out buffers before
       flushing the sockets below, or a SHUTDOWN +OK parked behind a
       write would never reach its client. */
    aof_fsync();
    deferred_drain();
    /* Flush any pending replies (notably the SHUTDOWN +OK) before
       closing client sockets: switch them back to blocking briefly. */
    for (size_t i = 0; i < g_nclients; i++) {
        Client *c = &g_clients[i];
        if (c->out.len > 0) {
            int flags = fcntl(c->fd, F_GETFL, 0);
            if (flags >= 0) fcntl(c->fd, F_SETFL, flags & ~O_NONBLOCK);
            size_t off = 0;
            while (off < c->out.len) {
                ssize_t w = write(c->fd, c->out.data + off, c->out.len - off);
                if (w <= 0) break;
                g_net_output_bytes += w;
                if (c->is_replica || c->is_repl_link)
                    g_net_repl_output_bytes += w;
                g_writes_processed++;
                off += (size_t)w;
            }
        }
    }
    for (size_t i = 0; i < g_nclients; i++) {
        close(g_clients[i].fd);
        free(g_clients[i].out.data);
        free(g_clients[i].name);
        free(g_clients[i].lib_name);
        free(g_clients[i].lib_ver);
        tracking_clear(&g_clients[i]);
    }
    free(g_clients);
    free(g_backlog);
    close(g_epollfd);
    close(listener);
    aof_close();
    store_free(g_store);
    return 0;
}

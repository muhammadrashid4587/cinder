#define _GNU_SOURCE
#include "aof.h"
#include "resp.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <sys/eventfd.h>
#include <time.h>
#include <unistd.h>

static int aof_fd = -1;
static AofFsyncPolicy aof_policy = AOF_FSYNC_ALWAYS;
/* Monotonic ms of the last completed fdatasync; 0 = none yet. */
static long long aof_last_fsync_ms;
static int aof_dirty; /* writes since the last fdatasync */
/* eventfd the flush thread writes to after every completed sync, so
   the event loop wakes at once to release replies deferred on that
   sync instead of waiting for its next timeout (-1 if the eventfd
   could not be created; the loop then still drains deferred replies
   once per iteration as a backstop). */
static int aof_wakeup_fd_v = -1;

/* Background flush thread (the everysec slice of the background-AOF
   work): the once-a-second fdatasync runs here instead of on the event
   loop, so a slow disk never stalls command handling. All shared state
   below is guarded by aof_mu; the thread is woken on aof_cv whenever
   a sync is due or forced, and wakes itself every 100 ms as a
   backstop. If the thread cannot be started, the code falls back to
   synchronous syncs on the calling thread, as before. */
static pthread_t aof_thread;
static int aof_thread_running;
static pthread_mutex_t aof_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t aof_cv = PTHREAD_COND_INITIALIZER;
static unsigned long long aof_append_count;   /* total aof_append calls */
static unsigned long long aof_synced_count; /* appends covered by the last completed sync */
/* Appends whose bytes have reached the file (a prefix of the appends,
   in order). The flush thread may only claim a sync covers appends up
   to this count: bytes still staged in memory are not on disk yet, so
   a sync that ran before they were written must not mark them
   covered, or a reply deferred on one could go out before its write
   is durable. */
static unsigned long long aof_written_count;
/* Staging buffer: aof_append encodes each command's RESP record here
   instead of malloc'ing a buffer and write()ing it to the file per
   command. aof_flush_staged() writes the whole batch to the file in
   one write() call, once per event-loop iteration, so a 50-deep
   pipeline costs one file write instead of fifty. Only the event-loop
   thread ever appends or flushes, so no lock guards the buffer
   itself; aof_written_count is the only shared piece and is updated
   under aof_mu. */
static char *aof_stage;
static size_t aof_stage_len;
static size_t aof_stage_cap;
static long long aof_flush_count;             /* syncs completed by the thread */
static int aof_flush_requested;               /* aof_fsync() wants a sync now */
static int aof_flush_in_progress;             /* thread is inside fdatasync */
static int aof_last_flush_error;              /* errno of the last failed AOF write or sync, 0 = none */
static int aof_stop;                          /* thread should exit after a final sync */

static long long mono_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static void *aof_flush_thread(void *arg) {
    (void)arg;
    for (;;) {
        pthread_mutex_lock(&aof_mu);
        for (;;) {
            if (aof_stop && !aof_dirty && !aof_flush_requested) {
                pthread_mutex_unlock(&aof_mu);
                return NULL;
            }
            long long now = mono_ms();
            int due = aof_policy == AOF_FSYNC_EVERYSEC && aof_dirty &&
                      now - aof_last_fsync_ms >= 1000;
            /* Bytes already written to the file but not yet covered by
               a completed sync are work that must not wait for a
               signal under `always`: the thread may have consumed an
               earlier sync request while those bytes were still
               staged in memory (the sync it ran then could not cover
               them), and the loop's kick only signals when a request
               is flagged, so without this check the thread could
               sleep forever with a deferred reply parked on the
               uncovered appends. Under `everysec` replies are never
               deferred, so unsynced bytes wait for the one-second
               cadence as before. A pass that finds nothing unsynced
               still sleeps, so this cannot spin. */
            int pending = aof_policy == AOF_FSYNC_ALWAYS &&
                          aof_written_count > aof_synced_count;
            if (aof_flush_requested || due || pending) break;
            if (aof_stop) break; /* stopping with pending data: one final sync */
            /* Wake periodically so a due flush is not missed when
               nothing pokes the thread. */
            struct timespec ts;
            clock_gettime(CLOCK_REALTIME, &ts);
            ts.tv_nsec += 100 * 1000000;
            if (ts.tv_nsec >= 1000000000L) {
                ts.tv_sec++;
                ts.tv_nsec -= 1000000000L;
            }
            pthread_cond_timedwait(&aof_cv, &aof_mu, &ts);
        }
        /* Sync: snapshot the append count first, so a write landing
           mid-sync is not mistaken for synced data. A waiter in
           aof_wait_for() watches aof_synced_count against the count at
           its call time; if appends arrived during this sync, the
           request stays set and the next pass covers them. The
           snapshot is the written count, not the append count: bytes
           still staged in memory are not in the file yet, so a sync
           cannot cover them however the counts line up. */
        unsigned long long covered = aof_written_count;
        aof_flush_requested = 0;
        aof_flush_in_progress = 1;
        pthread_mutex_unlock(&aof_mu);
        int rc = fdatasync(aof_fd);
        int saved_errno = errno;
        pthread_mutex_lock(&aof_mu);
        aof_flush_in_progress = 0;
        if (rc == 0) {
            aof_last_fsync_ms = mono_ms();
            aof_synced_count = covered;
            if (aof_append_count == covered) aof_dirty = 0;
            aof_flush_count++;
            /* Clear the write status only once every
               append's bytes have reached the file: a
               sync of the older prefix succeeding must
               not mask a write that failed and whose
               bytes are still staged. */
            if (aof_written_count == aof_append_count)
                aof_last_flush_error = 0;
        } else {
            /* Failed sync: record it, unblock any waiter (the disk is
               broken; hanging SAVE forever helps nobody), and keep the
               data marked dirty so the next due pass retries. */
            aof_last_flush_error = saved_errno;
            aof_synced_count = covered;
        }
        if (aof_stop) {
            /* Final sync attempted: exit even if it failed or new
               writes landed mid-sync; the process is going away. */
            aof_dirty = 0;
            aof_flush_requested = 0;
        }
        pthread_cond_broadcast(&aof_cv);
        pthread_mutex_unlock(&aof_mu);
        /* Wake the event loop: a sync just landed, so replies
           deferred on it can go out now. EAGAIN only means a wakeup
           is already pending, so the write is best effort. */
        if (aof_wakeup_fd_v >= 0) {
            uint64_t one = 1;
            ssize_t w = write(aof_wakeup_fd_v, &one, sizeof(one));
            (void)w;
        }
    }
}

int aof_set_policy(const char *name) {
    /* Also called at runtime (CONFIG SET appendfsync), so the
       switch takes aof_mu — the flush thread reads the policy under
       it — and wakes the thread: switching to `always` with unsynced
       bytes outstanding must sync them now, not at the next timer
       wakeup, and switching to `everysec` leaves any sync already
       requested (and any reply deferred on it) to complete. */
    AofFsyncPolicy policy;
    if (strcmp(name, "always") == 0)
        policy = AOF_FSYNC_ALWAYS;
    else if (strcmp(name, "everysec") == 0)
        policy = AOF_FSYNC_EVERYSEC;
    else
        return -1;
    pthread_mutex_lock(&aof_mu);
    aof_policy = policy;
    pthread_cond_broadcast(&aof_cv);
    pthread_mutex_unlock(&aof_mu);
    return 0;
}

const char *aof_policy_name(void) {
    return aof_policy == AOF_FSYNC_ALWAYS ? "always" : "everysec";
}

int aof_always_policy(void) {
    return aof_policy == AOF_FSYNC_ALWAYS;
}

int aof_wakeup_fd(void) {
    return aof_wakeup_fd_v;
}

int aof_open(const char *path) {
    aof_fd = open(path, O_WRONLY | O_CREAT | O_APPEND, 0644);
    if (aof_fd < 0) return -1;
    /* A failed eventfd only costs wakeup latency (the loop still
       drains deferred replies once per iteration); it never fails
       the start. */
    aof_wakeup_fd_v = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (pthread_create(&aof_thread, NULL, aof_flush_thread, NULL) == 0)
        aof_thread_running = 1;
    /* If the thread fails to start, aof_append()/aof_fsync() fall back
       to synchronous syncs on the calling thread. */
    return 0;
}

unsigned long long aof_synced_through(void) {
    pthread_mutex_lock(&aof_mu);
    unsigned long long n = aof_synced_count;
    pthread_mutex_unlock(&aof_mu);
    return n;
}

/* Write every staged byte to the file in one write() call, so a
   burst of appends costs one syscall instead of one per command.
   Only the event-loop thread calls this (once per iteration, before
   aof_kick, and from aof_wait_for/aof_close), so the buffer needs no
   lock; the written count is updated under aof_mu so the flush
   thread's coverage snapshot sees it. A short or failed write keeps
   the unwritten tail staged for the next call instead of dropping
   it, and the written count does not advance past it. */
void aof_flush_staged(void) {
    if (aof_fd < 0 || aof_stage_len == 0) return;
    size_t off = 0;
    int write_errno = 0;
    while (off < aof_stage_len) {
        ssize_t w = write(aof_fd, aof_stage + off, aof_stage_len - off);
        if (w < 0 && errno == EINTR) continue;
        if (w <= 0) {
            write_errno = w < 0 ? errno : EIO;
            break;
        }
        off += (size_t)w;
    }
    if (write_errno) {
        /* The unwritten tail stays staged for the next
           call; record the failure so INFO's
           aof_last_write_status reads err until a sync
           covering every append succeeds. */
        pthread_mutex_lock(&aof_mu);
        aof_last_flush_error = write_errno;
        pthread_mutex_unlock(&aof_mu);
    }
    if (off > 0) {
        if (off < aof_stage_len)
            memmove(aof_stage, aof_stage + off, aof_stage_len - off);
        aof_stage_len -= off;
    }
    if (aof_stage_len == 0) {
        pthread_mutex_lock(&aof_mu);
        aof_written_count = aof_append_count;
        /* Bytes just landed on disk that no completed sync covers
           yet: under `always` flag a sync request so the loop's kick
           wakes the thread for them at once, instead of waiting out
           its 100 ms timer. (The thread also re-checks for unsynced
           bytes itself before sleeping, so a request consumed
           while these bytes were still staged cannot strand them.)
           Under `everysec` replies are never deferred, so the
           request stays unflagged and the one-second cadence rules. */
        if (aof_policy == AOF_FSYNC_ALWAYS &&
            aof_written_count > aof_synced_count)
            aof_flush_requested = 1;
        pthread_mutex_unlock(&aof_mu);
    }
}

unsigned long long aof_append(char **argv, int argc) {
    if (aof_fd < 0 || argc <= 0) return 0;
    /* Size the record exactly: "*N\r\n" plus, per arg, "$len\r\n" + arg + "\r\n". */
    size_t total = 32;
    for (int i = 0; i < argc; i++)
        total += 32 + strlen(argv[i]) + 2;
    /* Grow the staging buffer (doubling) and encode the record
       straight into it: no per-command malloc, and no file write
       until aof_flush_staged() runs at the end of the iteration. */
    if (aof_stage_len + total > aof_stage_cap) {
        size_t want = aof_stage_cap ? aof_stage_cap : 4096;
        while (want < aof_stage_len + total) want *= 2;
        char *grown = realloc(aof_stage, want);
        if (!grown) return 0;
        aof_stage = grown;
        aof_stage_cap = want;
    }
    size_t len = aof_stage_len;
    if (resp_put_array_header(aof_stage, aof_stage_cap, &len, argc) < 0)
        return 0;
    for (int i = 0; i < argc; i++) {
        if (resp_put_bulk(aof_stage, aof_stage_cap, &len, argv[i],
                          strlen(argv[i])) < 0)
            return 0;
    }
    aof_stage_len = len;

    pthread_mutex_lock(&aof_mu);
    aof_append_count++;
    unsigned long long seq = aof_append_count;
    aof_dirty = 1;
    long long now = mono_ms();
    int due = now - aof_last_fsync_ms >= 1000;
    pthread_mutex_unlock(&aof_mu);

    if (aof_policy == AOF_FSYNC_ALWAYS) {
        /* The record is staged, not yet in the file; the loop flushes
           it before the kick below, so by the time the flush thread
           syncs, the bytes are on disk and the sync covers this
           append. The caller defers the reply until
           aof_synced_through() reaches the returned sequence number,
           so the event loop never blocks on the disk and replies
           still go out in command order. The request is only flagged
           here, not signalled: the event loop calls aof_kick() once
           per iteration, after the whole read batch is processed, so
           a burst of appends (one pipeline, or one iteration's worth
           of clients) coalesces into a single sync instead of one
           sync per command — signalling per append made the thread
           chase the loop and sync each command separately, which
           collapsed pipelined throughput. Without a thread, fall back
           to the old inline sync, flushing the staged bytes first:
           the sequence number is already covered when we return. */
        if (aof_thread_running) {
            pthread_mutex_lock(&aof_mu);
            aof_flush_requested = 1;
            pthread_mutex_unlock(&aof_mu);
        } else {
            aof_flush_staged();
            int rc = fdatasync(aof_fd);
            int saved_errno = errno;
            pthread_mutex_lock(&aof_mu);
            aof_last_fsync_ms = mono_ms();
            aof_synced_count = aof_append_count;
            aof_dirty = 0;
            if (rc != 0)
                aof_last_flush_error = saved_errno;
            else if (aof_stage_len == 0)
                aof_last_flush_error = 0;
            pthread_mutex_unlock(&aof_mu);
        }
    } else if (aof_thread_running) {
        /* everysec: the record is staged; the loop flushes it to the
           file before the next kick, and only the sync is deferred.
           Poke the thread when a second has passed so it does not
           wait for its next 100 ms wakeup. */
        if (due) {
            pthread_mutex_lock(&aof_mu);
            pthread_cond_signal(&aof_cv);
            pthread_mutex_unlock(&aof_mu);
        }
    } else {
        /* No flush thread: fall back to the old in-loop sync, flushing
           the staged bytes first. */
        aof_flush_staged();
        if (due) {
            int rc = fdatasync(aof_fd);
            int saved_errno = errno;
            pthread_mutex_lock(&aof_mu);
            aof_last_fsync_ms = mono_ms();
            aof_synced_count = aof_append_count;
            aof_dirty = 0;
            if (rc != 0)
                aof_last_flush_error = saved_errno;
            else if (aof_stage_len == 0)
                aof_last_flush_error = 0;
            pthread_mutex_unlock(&aof_mu);
        }
    }
    return seq;
}

void aof_wait_for(unsigned long long target) {
    if (aof_fd < 0) return;
    /* Bytes still staged are not in the file yet, so no sync can
       cover them: flush first, or the wait below could return while
       the target append is still only in memory. */
    aof_flush_staged();
    if (!aof_thread_running) {
        int rc = fdatasync(aof_fd);
        int saved_errno = errno;
        pthread_mutex_lock(&aof_mu);
        if (rc == 0) {
            aof_last_fsync_ms = mono_ms();
            aof_synced_count = aof_append_count;
            aof_dirty = 0;
            if (aof_stage_len == 0)
                aof_last_flush_error = 0;
        } else {
            aof_last_flush_error = saved_errno;
        }
        pthread_mutex_unlock(&aof_mu);
        return;
    }
    /* Ask the flush thread for a sync and wait until a sync has
       completed that covers every append up to `target`, so SAVE
       (and a clean shutdown, and a QUIT behind deferred replies)
       still forces the data to disk. */
    pthread_mutex_lock(&aof_mu);
    if (aof_synced_count < target) {
        aof_flush_requested = 1;
        pthread_cond_signal(&aof_cv);
        while (aof_synced_count < target)
            pthread_cond_wait(&aof_cv, &aof_mu);
    }
    pthread_mutex_unlock(&aof_mu);
}

void aof_fsync(void) {
    if (aof_fd < 0) return;
    /* Wait for a sync covering every append made before this call. */
    pthread_mutex_lock(&aof_mu);
    unsigned long long target = aof_append_count;
    pthread_mutex_unlock(&aof_mu);
    aof_wait_for(target);
}

void aof_tick(void) {
    if (aof_policy != AOF_FSYNC_EVERYSEC || !aof_thread_running) return;
    /* Cheap poke: the thread wakes itself every 100 ms anyway, but
       the tick fires the due flush without waiting for that. */
    pthread_mutex_lock(&aof_mu);
    if (aof_dirty && mono_ms() - aof_last_fsync_ms >= 1000)
        pthread_cond_signal(&aof_cv);
    pthread_mutex_unlock(&aof_mu);
}

void aof_kick(void) {
    if (!aof_thread_running) return;
    /* One poke per event-loop iteration, after the read batch is
       processed: a pending sync request becomes a real wakeup now
       that the burst it belongs to is fully appended. Cheap no-op
       when nothing is requested. */
    pthread_mutex_lock(&aof_mu);
    if (aof_flush_requested)
        pthread_cond_signal(&aof_cv);
    pthread_mutex_unlock(&aof_mu);
}

void aof_flush_info(AofFlushInfo *out) {
    pthread_mutex_lock(&aof_mu);
    out->thread_running = aof_thread_running;
    out->flush_in_progress = aof_flush_in_progress;
    out->flushes_completed = aof_flush_count;
    out->dirty = aof_dirty;
    out->last_flush_error = aof_last_flush_error;
    out->seconds_since_fsync =
        aof_last_fsync_ms == 0 ? -1 : (mono_ms() - aof_last_fsync_ms) / 1000;
    out->pending_appends =
        (long long)(aof_append_count - aof_synced_count);
    pthread_mutex_unlock(&aof_mu);
}

void aof_reset_flush_count(void) {
    pthread_mutex_lock(&aof_mu);
    aof_flush_count = 0;
    pthread_mutex_unlock(&aof_mu);
}

void aof_close(void) {
    if (aof_fd < 0) return;
    /* Flush any staged bytes to the file before stopping the thread:
       its final sync can only cover bytes that are already written,
       and it exits once the stop flag is set. */
    aof_flush_staged();
    if (aof_thread_running) {
        /* Flush pending everysec data so a clean shutdown loses
           nothing, then join the thread before closing the file. */
        pthread_mutex_lock(&aof_mu);
        aof_stop = 1;
        aof_flush_requested = 1;
        pthread_cond_signal(&aof_cv);
        pthread_mutex_unlock(&aof_mu);
        pthread_join(aof_thread, NULL);
        aof_thread_running = 0;
    } else {
        aof_fsync();
    }
    close(aof_fd);
    aof_fd = -1;
    free(aof_stage);
    aof_stage = NULL;
    aof_stage_len = aof_stage_cap = 0;
    if (aof_wakeup_fd_v >= 0) {
        close(aof_wakeup_fd_v);
        aof_wakeup_fd_v = -1;
    }
}

#define _GNU_SOURCE
#include "rdb.h"

#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#define RDB_VERSION 7
#define RDB_MAGIC "CINDER"
#define RDB_MAGIC_LEN 6
#define RDB_END 0xFF

/* CRC64 checksum, Jones polynomial (0xad93d23594c935a9), as in real
   Redis's RDB files: reflected, starting from 0, no final xor. A
   format version 7 snapshot carries the checksum of every byte
   before it as 8 little-endian bytes after the end marker, so a
   torn or bit-rotted snapshot is rejected wholesale instead of
   loading silently wrong. The table is built lazily on first use;
   every caller runs on the event-loop thread (SAVE, BGSAVE's
   serialize step, and the startup load), so no locking is needed. */
static uint64_t crc64_table[256];
static int crc64_table_ready;

static void crc64_build_table(void) {
    if (crc64_table_ready) return;
    const uint64_t poly = 0xad93d23594c935a9ULL;
    for (int i = 0; i < 256; i++) {
        uint64_t crc = (uint64_t)i;
        for (int j = 0; j < 8; j++)
            crc = (crc & 1) ? (crc >> 1) ^ poly : crc >> 1;
        crc64_table[i] = crc;
    }
    crc64_table_ready = 1;
}

static uint64_t crc64(uint64_t crc, const unsigned char *buf, size_t len) {
    crc64_build_table();
    for (size_t i = 0; i < len; i++)
        crc = crc64_table[(crc ^ buf[i]) & 0xff] ^ (crc >> 8);
    return crc;
}

/* ---------- writers ---------- */

static int w_u8(FILE *f, unsigned char v) {
    return fwrite(&v, 1, 1, f) == 1 ? 0 : -1;
}

static int w_u32(FILE *f, uint32_t v) {
    unsigned char b[4] = {(unsigned char)(v & 0xff),
                          (unsigned char)((v >> 8) & 0xff),
                          (unsigned char)((v >> 16) & 0xff),
                          (unsigned char)((v >> 24) & 0xff)};
    return fwrite(b, 1, 4, f) == 4 ? 0 : -1;
}

static int w_i64(FILE *f, int64_t v) {
    unsigned char b[8];
    for (int i = 0; i < 8; i++) b[i] = (unsigned char)((v >> (8 * i)) & 0xff);
    return fwrite(b, 1, 8, f) == 8 ? 0 : -1;
}

static int w_str(FILE *f, const char *s) {
    size_t n = strlen(s);
    if (n > UINT32_MAX) return -1;
    if (w_u32(f, (uint32_t)n) < 0) return -1;
    return fwrite(s, 1, n, f) == n ? 0 : -1;
}

/* Length-aware w_str: writes n bytes verbatim, NUL bytes included,
   so a SETRANGE-padded string value round-trips through a snapshot. */
static int w_bytes(FILE *f, const char *s, size_t n) {
    if (n > UINT32_MAX) return -1;
    if (w_u32(f, (uint32_t)n) < 0) return -1;
    return fwrite(s, 1, n, f) == n ? 0 : -1;
}

/* fsync the directory holding path, so the rename below is durable. */
static void fsync_dir_of(const char *path) {
    char dir[1024];
    const char *slash = strrchr(path, '/');
    if (!slash) {
        snprintf(dir, sizeof(dir), ".");
    } else if (slash == path) {
        snprintf(dir, sizeof(dir), "/");
    } else {
        size_t n = (size_t)(slash - path);
        if (n >= sizeof(dir)) n = sizeof(dir) - 1;
        memcpy(dir, path, n);
        dir[n] = '\0';
    }
    int dfd = open(dir, O_RDONLY);
    if (dfd >= 0) {
        fsync(dfd);
        close(dfd);
    }
}

typedef struct {
    FILE *f;
    int err;
} SaveCtx;

/* One member of a sorted set being written to the snapshot: the
   score is a %.17g string, which round-trips a double exactly, so
   the snapshot needs no binary float format and stays portable. */
static int save_zset_member(const char *member, double score, void *arg) {
    SaveCtx *ctx = arg;
    char scorebuf[32];
    snprintf(scorebuf, sizeof(scorebuf), "%.17g", score);
    if (w_str(ctx->f, member) < 0 || w_str(ctx->f, scorebuf) < 0) {
        ctx->err = 1;
        return 1;
    }
    return 0;
}

/* One stream entry being written to the snapshot: its ID as a
   "ms-seq" string, then the field count and the pairs. */
static int save_stream_entry(uint64_t ms, uint64_t seq, char *const *fields,
                             char *const *values, size_t nfields, void *arg) {
    SaveCtx *ctx = arg;
    char idbuf[48];
    snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
             (unsigned long long)ms, (unsigned long long)seq);
    if (w_str(ctx->f, idbuf) < 0 || w_u32(ctx->f, (uint32_t)nfields) < 0) {
        ctx->err = 1;
        return 1;
    }
    for (size_t i = 0; i < nfields; i++) {
        if (w_str(ctx->f, fields[i]) < 0 || w_str(ctx->f, values[i]) < 0) {
            ctx->err = 1;
            return 1;
        }
    }
    return 0;
}

/* One consumer group being written to the snapshot: its name, its
   last-delivered ID as a "ms-seq" string, how many new entries it
   has read (-1 = never read), its consumer names — each followed,
   since format version 6, by its last-interaction and
   last-successful-read times as absolute ms since epoch, so a
   restored consumer keeps the idle/inactive times it had when
   saved — then its pending entries, each as an ID string, a
   consumer name, and the recorded delivery time and count. */
static int save_stream_group(const StreamGroup *g, void *arg) {
    SaveCtx *ctx = arg;
    char idbuf[48];
    snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
             (unsigned long long)g->last_ms, (unsigned long long)g->last_seq);
    if (w_str(ctx->f, g->name) < 0 || w_str(ctx->f, idbuf) < 0 ||
        w_i64(ctx->f, g->entries_read) < 0 ||
        w_u32(ctx->f, (uint32_t)g->nconsumers) < 0) {
        ctx->err = 1;
        return 1;
    }
    for (size_t i = 0; i < g->nconsumers; i++) {
        if (w_str(ctx->f, g->consumers[i].name) < 0 ||
            w_i64(ctx->f, g->consumers[i].seen_time) < 0 ||
            w_i64(ctx->f, g->consumers[i].active_time) < 0) {
            ctx->err = 1;
            return 1;
        }
    }
    if (w_u32(ctx->f, (uint32_t)g->npel) < 0) { ctx->err = 1; return 1; }
    for (size_t i = 0; i < g->npel; i++) {
        snprintf(idbuf, sizeof(idbuf), "%llu-%llu",
                 (unsigned long long)g->pel[i].ms,
                 (unsigned long long)g->pel[i].seq);
        if (w_str(ctx->f, idbuf) < 0 ||
            w_str(ctx->f, g->pel[i].consumer) < 0 ||
            w_i64(ctx->f, g->pel[i].delivery_time) < 0 ||
            w_i64(ctx->f, g->pel[i].delivery_count) < 0) {
            ctx->err = 1;
            return 1;
        }
    }
    return 0;
}

/* Write one value (everything in a snapshot record after the type
   byte, the expiry, and the key) to f: the string bytes, the list /
   set members, the hash pairs with one absolute expiry per field,
   the sorted-set member/score pairs, or the stream entries with
   their counters and consumer groups. now and hash_alive are the
   caller's single reading of the clock and the live-field count,
   so the count written and the fields written agree. Shared by
   save_entry (a whole snapshot record) and rdb_dump (the same
   encoding as a DUMP payload, with no key or key expiry).
   Returns 0 on success, -1 on a write error. */
static int write_value(FILE *f, const Entry *e, long long now,
                       size_t hash_alive) {
    SaveCtx ctx = {.f = f, .err = 0};
    if (e->type == ENTRY_STRING) {
        if (w_bytes(f, e->value, e->value_len) < 0) return -1;
    } else if (e->type == ENTRY_LIST) {
        List *l = e->list;
        if (w_u32(f, (uint32_t)l->len) < 0) return -1;
        for (size_t i = 0; i < l->len; i++) {
            if (w_str(f, l->items[(l->head + i) % l->cap]) < 0) return -1;
        }
    } else if (e->type == ENTRY_SET) {
        Set *st = e->set;
        if (w_u32(f, (uint32_t)st->len) < 0) return -1;
        for (size_t i = 0; i < st->len; i++) {
            if (w_str(f, st->members[i]) < 0) return -1;
        }
    } else if (e->type == ENTRY_HASH) {
        Hash *h = e->hash;
        /* Version 2 writes one absolute expiry per field alongside
           the pair, so a field TTL survives the snapshot; expired
           fields are left out, as with a key whose TTL passed. */
        if (w_u32(f, (uint32_t)hash_alive) < 0) return -1;
        for (size_t i = 0; i < h->len; i++) {
            if (h->field_expire[i] != -1 && h->field_expire[i] <= now)
                continue;
            if (w_str(f, h->fields[i]) < 0 || w_str(f, h->values[i]) < 0 ||
                w_i64(f, h->field_expire[i]) < 0) return -1;
        }
    } else if (e->type == ENTRY_ZSET) {
        ZSet *z = e->zset;
        if (w_u32(f, (uint32_t)z->len) < 0) return -1;
        if (zset_foreach(z, save_zset_member, &ctx) != 0) return -1;
    } else if (e->type == ENTRY_STREAM) {
        Stream *st = e->stream;
        if (w_u32(f, (uint32_t)st->len) < 0) return -1;
        if (stream_foreach(st, save_stream_entry, &ctx) != 0) return -1;
        /* Version 5 writes the stream's entries-added count and
           its max-deleted-entry-id after its entries, so a
           snapshot keeps the counters a MAXLEN trim would
           otherwise lose. Version 4 writes the stream's consumer
           groups after its entries, so a group survives the
           snapshot with its cursor, its read count, its
           consumers, and its pending list. */
        if (w_i64(f, (int64_t)st->entries_added) < 0) return -1;
        char delbuf[48];
        snprintf(delbuf, sizeof(delbuf), "%llu-%llu",
                 (unsigned long long)st->max_del_ms,
                 (unsigned long long)st->max_del_seq);
        if (w_str(f, delbuf) < 0) return -1;
        if (w_u32(f, (uint32_t)st->ngroups) < 0) return -1;
        if (stream_group_foreach(st, save_stream_group, &ctx) != 0)
            return -1;
    }
    return ctx.err ? -1 : 0;
}

static int save_entry(const Entry *e, void *arg) {
    SaveCtx *ctx = arg;
    if (ctx->err) return 1;
    FILE *f = ctx->f;
    /* A hash whose fields have all expired saves nothing at all:
       the record would reload as a key that never comes into being,
       and counting it as loaded would be wrong. The expiry instant
       is read once so the live count and the written fields agree. */
    long long now = now_ms();
    size_t hash_alive = 0;
    if (e->type == ENTRY_HASH) {
        Hash *h = e->hash;
        for (size_t i = 0; i < h->len; i++)
            if (h->field_expire[i] == -1 || h->field_expire[i] > now)
                hash_alive++;
        if (hash_alive == 0) return 0;
    }
    if (w_u8(f, (unsigned char)e->type) < 0 || w_i64(f, e->expire_at) < 0 ||
        w_str(f, e->key) < 0) {
        ctx->err = 1;
        return 1;
    }
    if (write_value(f, e, now, hash_alive) < 0) {
        ctx->err = 1;
        return 1;
    }
    return 0;
}

/* Write the whole snapshot (magic, version, one record per key,
   end marker) to an already-open stream. Shared by rdb_save (which
   writes straight to the temp file) and rdb_serialize (which writes
   to a memory stream, so the event loop can hand the bytes to a
   worker thread instead of doing disk I/O itself). */
static int rdb_write_stream(FILE *f, Store *s) {
    if (fwrite(RDB_MAGIC, 1, RDB_MAGIC_LEN, f) != RDB_MAGIC_LEN) return -1;
    if (w_u32(f, RDB_VERSION) < 0) return -1;
    SaveCtx ctx = {.f = f, .err = 0};
    store_foreach(s, save_entry, &ctx);
    if (ctx.err) return -1;
    if (w_u8(f, RDB_END) < 0) return -1;
    return 0;
}

/* Compute the CRC64 of the snapshot bytes already in tmp and
   append it as 8 little-endian bytes, so the file carries the
   format version 7 checksum. The read-back costs one sequential
   pass over the file; it keeps SAVE streaming straight to disk
   instead of buffering the whole snapshot in memory. Returns 0 on
   success, -1 on any I/O error. */
static int append_crc64(const char *tmp) {
    FILE *f = fopen(tmp, "rb");
    if (!f) return -1;
    uint64_t crc = 0;
    unsigned char buf[65536];
    size_t n;
    while ((n = fread(buf, 1, sizeof buf, f)) > 0)
        crc = crc64(crc, buf, n);
    int bad = ferror(f) != 0;
    if (fclose(f) != 0) bad = 1;
    if (bad) return -1;
    f = fopen(tmp, "ab");
    if (!f) return -1;
    unsigned char out[8];
    for (int i = 0; i < 8; i++) out[i] = (unsigned char)((crc >> (8 * i)) & 0xff);
    int rc = 0;
    if (fwrite(out, 1, 8, f) != 8) rc = -1;
    if (fflush(f) != 0) rc = -1;
    if (fsync(fileno(f)) != 0) rc = -1;
    if (fclose(f) != 0) rc = -1;
    return rc;
}

int rdb_save(Store *s, const char *path) {
    char *tmp = malloc(strlen(path) + 5);
    if (!tmp) return -1;
    snprintf(tmp, strlen(path) + 5, "%s.tmp", path);
    FILE *f = fopen(tmp, "wb");
    if (!f) {
        int e = errno;
        free(tmp);
        errno = e;
        return -1;
    }
    int rc = -1;
    if (rdb_write_stream(f, s) < 0) goto done;
    if (fflush(f) != 0) goto done;
    if (fsync(fileno(f)) != 0) goto done;
    if (fclose(f) != 0) {
        f = NULL; /* already closed (or failed); don't close twice */
        goto done;
    }
    f = NULL;
    if (append_crc64(tmp) != 0) goto done;
    if (rename(tmp, path) != 0) goto done;
    fsync_dir_of(path);
    rc = 0;
done:
    if (f) fclose(f);
    if (rc != 0) unlink(tmp);
    free(tmp);
    return rc;
}

/* Serialize the store to a freshly malloc'd buffer (*out, *outlen).
   The caller owns the buffer. Returns 0 on success, -1 on error
   (errno set when it comes from the stream). No disk I/O happens
   here: the bytes are meant to be handed to a worker thread, which
   writes them with rdb_write_snapshot. */
int rdb_serialize(Store *s, char **out, size_t *outlen) {
    char *buf = NULL;
    size_t len = 0;
    FILE *f = open_memstream(&buf, &len);
    if (!f) return -1;
    int wrc = rdb_write_stream(f, s);
    int crc = fclose(f);
    /* On a failed fclose the C library releases the buffer, so
       nothing is freed here on either error path; on success buf/len
       are the serialized snapshot. */
    if (wrc < 0 || crc != 0) return -1;
    /* Format version 7 appends the CRC64 of the bytes above as 8
       little-endian bytes after the end marker, so the worker
       thread's file carries the same checksum a SAVE writes. */
    uint64_t sum = crc64(0, (unsigned char *)buf, len);
    char *grown = realloc(buf, len + 8);
    if (!grown) {
        free(buf);
        return -1;
    }
    for (int i = 0; i < 8; i++)
        grown[len + i] = (char)((sum >> (8 * i)) & 0xff);
    *out = grown;
    *outlen = len + 8;
    return 0;
}

/* Write already-serialized snapshot bytes to path atomically: to
   path + tmp_suffix, fsync, rename over path, fsync the directory.
   Safe to call from a worker thread: it touches only the bytes it
   was given and the files it creates. The caller picks tmp_suffix so
   a background save (".bgsave.tmp") never clobbers a concurrent
   synchronous SAVE (".tmp"); both snapshots are valid, and the last
   rename wins. Returns 0 on success, -1 on any I/O error. */
int rdb_write_snapshot(const char *path, const char *tmp_suffix,
                       const char *data, size_t len) {
    size_t tmplen = strlen(path) + strlen(tmp_suffix) + 1;
    char *tmp = malloc(tmplen);
    if (!tmp) return -1;
    snprintf(tmp, tmplen, "%s%s", path, tmp_suffix);
    FILE *f = fopen(tmp, "wb");
    if (!f) {
        int e = errno;
        free(tmp);
        errno = e;
        return -1;
    }
    int rc = -1;
    if (fwrite(data, 1, len, f) == len && fflush(f) == 0 &&
        fsync(fileno(f)) == 0 && fclose(f) == 0) {
        f = NULL; /* closed by the fclose above */
        if (rename(tmp, path) == 0) {
            fsync_dir_of(path);
            rc = 0;
        }
    }
    if (f) fclose(f);
    if (rc != 0) unlink(tmp);
    free(tmp);
    return rc;
}

/* ---------- readers ---------- */

typedef struct {
    const unsigned char *data;
    size_t len;
    size_t off;
} Reader;

static int r_u8(Reader *r, unsigned char *out) {
    if (r->off + 1 > r->len) return -1;
    *out = r->data[r->off++];
    return 0;
}

static int r_u32(Reader *r, uint32_t *out) {
    if (r->off + 4 > r->len) return -1;
    *out = (uint32_t)r->data[r->off] |
           ((uint32_t)r->data[r->off + 1] << 8) |
           ((uint32_t)r->data[r->off + 2] << 16) |
           ((uint32_t)r->data[r->off + 3] << 24);
    r->off += 4;
    return 0;
}

static int r_i64(Reader *r, int64_t *out) {
    if (r->off + 8 > r->len) return -1;
    uint64_t v = 0;
    for (int i = 0; i < 8; i++) v |= (uint64_t)r->data[r->off + i] << (8 * i);
    r->off += 8;
    *out = (int64_t)v;
    return 0;
}

/* Length-aware string read: *len_out is the stored byte length, NUL
   bytes included, so a SETRANGE-padded value loads back whole.
   The buffer is NUL-terminated at [*len_out]. Caller frees. */
static int r_str_len(Reader *r, char **out, size_t *len_out) {
    uint32_t n;
    if (r_u32(r, &n) < 0) return -1;
    if (r->off + n > r->len) return -1;
    char *s = malloc((size_t)n + 1);
    if (!s) return -1;
    memcpy(s, r->data + r->off, n);
    s[n] = '\0';
    r->off += n;
    *out = s;
    if (len_out) *len_out = n;
    return 0;
}

/* Read a length-prefixed string, NUL-terminated. Caller frees. */
static int r_str(Reader *r, char **out) {
    return r_str_len(r, out, NULL);
}

/* Parse a "ms-seq" stream ID string into its parts. Returns 1 on
   success, 0 when the string is not a well-formed ID (no digits,
   no dash, trailing junk, or overflow). "0-0" parses fine: it is
   a legal group cursor. */
static int parse_stream_id(const char *s, uint64_t *ms_out,
                           uint64_t *seq_out) {
    const char *dash = strchr(s, '-');
    if (!dash || dash == s) return 0;
    uint64_t ms = 0, seq = 0;
    for (const char *p = s; p < dash; p++) {
        if (*p < '0' || *p > '9') return 0;
        if (ms > (UINT64_MAX - (uint64_t)(*p - '0')) / 10) return 0;
        ms = ms * 10 + (uint64_t)(*p - '0');
    }
    const char *q = dash + 1;
    if (*q == '\0') return 0;
    for (; *q; q++) {
        if (*q < '0' || *q > '9') return 0;
        if (seq > (UINT64_MAX - (uint64_t)(*q - '0')) / 10) return 0;
        seq = seq * 10 + (uint64_t)(*q - '0');
    }
    *ms_out = ms;
    *seq_out = seq;
    return 1;
}

long long rdb_load(Store *s, const char *path,
                   long long *keys_expired,
                   long long *keys_loaded) {
    if (keys_expired) *keys_expired = 0;
    if (keys_loaded) *keys_loaded = 0;
    FILE *f = fopen(path, "rb");
    if (!f) return -1; /* errno ENOENT when there is no snapshot yet */
    fseek(f, 0, SEEK_END);
    long size = ftell(f);
    fseek(f, 0, SEEK_SET);
    if (size < 0) {
        fclose(f);
        errno = EINVAL;
        return -1;
    }
    unsigned char *data = malloc((size_t)size ? (size_t)size : 1);
    if (!data) {
        fclose(f);
        return -1;
    }
    if (size > 0 && fread(data, 1, (size_t)size, f) != (size_t)size) {
        free(data);
        fclose(f);
        errno = EINVAL;
        return -1;
    }
    fclose(f);

    Reader r = {.data = data, .len = (size_t)size, .off = 0};
    long long loaded = 0; /* restored: INFO stats'
        rdb_last_load_keys_loaded */
    long long expired_keys = 0; /* dropped as already expired:
        INFO stats' rdb_last_load_keys_expired */
    if (r.len < RDB_MAGIC_LEN ||
        memcmp(r.data, RDB_MAGIC, RDB_MAGIC_LEN) != 0) {
        free(data);
        errno = EINVAL;
        return -1;
    }
    r.off = RDB_MAGIC_LEN;
    uint32_t version;
    /* Version 1 snapshots (no per-field expiry) still load: their
       hash fields simply come back without a TTL. Version 2 adds
       per-field expiries; version 3 adds streams; version 4 adds
       stream consumer groups; version 5 adds the stream's
       entries-added and max-deleted-entry-id counters and each
       group's entries-read count; version 6 adds each consumer's
       last-interaction and last-successful-read times; version 7
       appends a CRC64 checksum of every byte before it, as 8
       little-endian bytes after the end marker. A version 4
       snapshot's streams come back with entries-added equal to
       the entries the snapshot carries and their groups never
       having read; a version 5 snapshot's consumers come back as
       just seen, at load time. */
    if (r_u32(&r, &version) < 0 ||
        (version != 1 && version != 2 && version != 3 && version != 4 &&
         version != 5 && version != 6 && version != 7)) {
        free(data);
        errno = EINVAL;
        return -1;
    }
    if (version == 7) {
        /* Verify the checksum before any record is parsed, so a
           corrupt snapshot loads nothing at all instead of a
           half-parsed dataset the AOF replay would then have to
           correct key by key. The effective length drops the 8
           checksum bytes, so the trailing-length check at the end
           still applies to the records themselves. */
        if (r.len < RDB_MAGIC_LEN + 4 + 1 + 8) {
            free(data);
            errno = EINVAL;
            return -1;
        }
        uint64_t stored = 0;
        for (int i = 0; i < 8; i++)
            stored |= (uint64_t)r.data[r.len - 8 + i] << (8 * i);
        if (crc64(0, r.data, r.len - 8) != stored) {
            free(data);
            errno = EINVAL;
            return -1;
        }
        r.len -= 8;
    }
    for (;;) {
        unsigned char type;
        if (r_u8(&r, &type) < 0) goto malformed;
        if (type == RDB_END) break;
        if (type > ENTRY_STREAM) goto malformed;
        int64_t expire_at;
        char *key = NULL;
        if (r_i64(&r, &expire_at) < 0) goto malformed;
        if (r_str(&r, &key) < 0) goto malformed;
        /* A key whose TTL already passed is gone, as if it had been
           lazily expired before the save. */
        int expired = expire_at != -1 && expire_at <= now_ms();
        if (type == ENTRY_STRING) {
            char *val = NULL;
            size_t vlen = 0;
            if (r_str_len(&r, &val, &vlen) < 0) { free(key); goto malformed; }
            if (!expired) store_set_len(s, key, val, vlen, expire_at);
            free(val);
        } else if (type == ENTRY_LIST || type == ENTRY_SET) {
            uint32_t n;
            if (r_u32(&r, &n) < 0) { free(key); goto malformed; }
            for (uint32_t i = 0; i < n; i++) {
                char *el = NULL;
                if (r_str(&r, &el) < 0) { free(key); goto malformed; }
                if (!expired) {
                    if (type == ENTRY_LIST) store_rpush(s, key, el);
                    else store_sadd(s, key, el);
                }
                free(el);
            }
            if (!expired && expire_at != -1) store_expire(s, key, expire_at);
        } else if (type == ENTRY_STREAM) {
            uint32_t n;
            if (r_u32(&r, &n) < 0) { free(key); goto malformed; }
            for (uint32_t i = 0; i < n; i++) {
                char *id = NULL;
                if (r_str(&r, &id) < 0) { free(key); goto malformed; }
                uint32_t nf;
                if (r_u32(&r, &nf) < 0) {
                    free(id);
                    free(key);
                    goto malformed;
                }
                /* calloc, so a short read leaves the rest NULL and
                   the cleanup below stays safe. */
                char **pairs = calloc(2 * (size_t)nf + 1, sizeof(char *));
                if (!pairs) {
                    free(id);
                    free(key);
                    goto malformed;
                }
                int bad = 0;
                for (uint32_t j = 0; j < nf; j++) {
                    if (r_str(&r, &pairs[2 * j]) < 0 ||
                        r_str(&r, &pairs[2 * j + 1]) < 0) {
                        bad = 1;
                        break;
                    }
                }
                if (!bad && !expired) {
                    /* The IDs in the snapshot are strictly
                       increasing, so this cannot fail on a file the
                       writer produced. */
                    char idbuf[48];
                    if (store_xadd(s, key, id, pairs, (int)nf, -1,
                                   STREAM_TRIM_KEEPREF, idbuf) != 0)
                        bad = 1;
                }
                for (uint32_t j = 0; j < nf; j++) {
                    free(pairs[2 * j]);
                    free(pairs[2 * j + 1]);
                }
                free(pairs);
                free(id);
                if (bad) { free(key); goto malformed; }
            }
            /* Version 5 carries the stream's entries-added count
               and max-deleted-entry-id after its entries. The
               entries just replayed counted only the entries the
               snapshot carries, so the recorded counters overwrite
               them below; a version 4 snapshot has no counters to
               read, and its streams come back with entries-added
               equal to their entry count. An expired stream's
               counters are still read (to keep the reader aligned)
               but not restored, like its entries above. */
            int64_t entries_added = -1;
            uint64_t mdms = 0, mdseq = 0;
            if (version >= 5) {
                if (r_i64(&r, &entries_added) < 0 || entries_added < 0) {
                    free(key);
                    goto malformed;
                }
                char *maxdel = NULL;
                if (r_str(&r, &maxdel) < 0) {
                    free(key);
                    goto malformed;
                }
                if (!parse_stream_id(maxdel, &mdms, &mdseq)) {
                    free(maxdel);
                    free(key);
                    goto malformed;
                }
                free(maxdel);
            }
            /* Version 4 carries the stream's consumer groups after
               its entries: name, last-delivered ID, entries-read
               (version 5), consumer names — each followed, since
               version 6, by its last-interaction and
               last-successful-read times — then pending entries
               with their recorded delivery times and counts. Older
               snapshots have no groups; theirs come back from the
               AOF replay that follows, as before. An expired
               stream's groups are still read (to keep the reader
               aligned) but not restored, like its entries above.
               A stream the snapshot carries no entries for (one
               created empty by XGROUP CREATE MKSTREAM) has no
               stream yet from the replay, so it is created here
               before its groups are restored — without this, its
               groups would fail to load. */
            if (version >= 4) {
                uint32_t ng;
                if (r_u32(&r, &ng) < 0) { free(key); goto malformed; }
                if (!expired && ng > 0 &&
                    store_stream_ensure(s, key) != 0) {
                    free(key);
                    goto malformed;
                }
                if (!expired && version >= 5) {
                    int src = store_stream_set_counters(
                        s, key, (unsigned long long)entries_added,
                        mdms, mdseq);
                    if (src != 0 && src != -3) {
                        free(key);
                        goto malformed;
                    }
                }
                for (uint32_t gi = 0; gi < ng; gi++) {
                    char *gname = NULL, *lastid = NULL;
                    if (r_str(&r, &gname) < 0) { free(key); goto malformed; }
                    if (r_str(&r, &lastid) < 0) {
                        free(gname);
                        free(key);
                        goto malformed;
                    }
                    uint64_t lms, lseq;
                    if (!parse_stream_id(lastid, &lms, &lseq)) {
                        free(lastid);
                        free(gname);
                        free(key);
                        goto malformed;
                    }
                    free(lastid);
                    /* Version 5 carries how many new entries the
                       group has read, right after its cursor; an
                       older snapshot's groups never read, as far as
                       the snapshot knows, so they restore as -1. */
                    int64_t eread = -1;
                    if (version >= 5) {
                        if (r_i64(&r, &eread) < 0 || eread < -1) {
                            free(gname);
                            free(key);
                            goto malformed;
                        }
                    }
                    uint32_t nc;
                    if (r_u32(&r, &nc) < 0) {
                        free(gname);
                        free(key);
                        goto malformed;
                    }
                    /* calloc, so a short read leaves the rest NULL
                       and the cleanup below stays safe. */
                    char **cons = calloc(nc ? nc : 1, sizeof(char *));
                    if (!cons) {
                        free(gname);
                        free(key);
                        goto malformed;
                    }
                    /* Version 6 carries each consumer's
                       last-interaction and last-successful-read
                       times after its name; older snapshots have
                       none, so their consumers restore as just
                       seen, at load time. A negative time is
                       corrupt: times are absolute ms since epoch. */
                    int bad = 0;
                    long long *seen = NULL, *active = NULL;
                    if (version >= 6) {
                        seen = calloc(nc ? nc : 1, sizeof(*seen));
                        active = calloc(nc ? nc : 1, sizeof(*active));
                        if (!seen || !active) bad = 1;
                    }
                    for (uint32_t ci = 0; !bad && ci < nc; ci++) {
                        if (r_str(&r, &cons[ci]) < 0) { bad = 1; break; }
                        if (version >= 6) {
                            /* r_i64 takes int64_t, the store keeps
                               long long: read through temporaries. */
                            int64_t st = 0, at = 0;
                            if (r_i64(&r, &st) < 0 || st < 0 ||
                                r_i64(&r, &at) < 0 || at < 0) {
                                bad = 1;
                                break;
                            }
                            seen[ci] = st;
                            active[ci] = at;
                        }
                    }
                    uint32_t np = 0;
                    StreamPending *pel = NULL;
                    if (!bad && (r_u32(&r, &np) < 0 || np > r.len - r.off))
                bad = 1;
                    if (!bad) {
                        pel = calloc(np ? np : 1, sizeof(*pel));
                        if (!pel) bad = 1;
                    }
                    for (uint32_t pi = 0; !bad && pi < np; pi++) {
                        char *pid = NULL, *pcon = NULL;
                        if (r_str(&r, &pid) < 0) { bad = 1; break; }
                        uint64_t pms, pseq;
                        if (!parse_stream_id(pid, &pms, &pseq)) {
                            free(pid);
                            bad = 1;
                            break;
                        }
                        free(pid);
                        if (r_str(&r, &pcon) < 0) { bad = 1; break; }
                        int64_t dtime = 0, dcount = 0;
                        if (r_i64(&r, &dtime) < 0 ||
                            r_i64(&r, &dcount) < 0) {
                            free(pcon);
                            bad = 1;
                            break;
                        }
                        pel[pi].ms = pms;
                        pel[pi].seq = pseq;
                        pel[pi].consumer = pcon;
                        pel[pi].delivery_time = dtime;
                        pel[pi].delivery_count = dcount;
                    }
                    if (!bad && !expired &&
                        store_xgroup_restore(s, key, gname, lms, lseq,
                                             eread,
                                             cons, nc, seen, active,
                                             pel, np) != 0)
                        bad = 1;
                    for (uint32_t ci = 0; ci < nc; ci++) free(cons[ci]);
                    free(cons);
                    free(seen);
                    free(active);
                    if (pel) {
                        for (uint32_t pi = 0; pi < np; pi++)
                            free(pel[pi].consumer);
                        free(pel);
                    }
                    free(gname);
                    if (bad) { free(key); goto malformed; }
                }
            }
            if (!expired && expire_at != -1) store_expire(s, key, expire_at);
        } else { /* ENTRY_HASH or ENTRY_ZSET */
            uint32_t n;
            if (r_u32(&r, &n) < 0) { free(key); goto malformed; }
            for (uint32_t i = 0; i < n; i++) {
                char *field = NULL, *val = NULL;
                if (r_str(&r, &field) < 0) { free(key); goto malformed; }
                if (r_str(&r, &val) < 0) {
                    free(field);
                    free(key);
                    goto malformed;
                }
                /* Version 2 and later hash records carry one
                   absolute field expiry per pair, after the value. */
                int64_t field_expire = -1;
                if (type == ENTRY_HASH && version >= 2) {
                    if (r_i64(&r, &field_expire) < 0) {
                        free(field);
                        free(val);
                        free(key);
                        goto malformed;
                    }
                }
                if (!expired) {
                    if (type == ENTRY_HASH) {
                        store_hset(s, key, field, val);
                        if (field_expire != -1)
                            store_hexpire_field(s, key, field, field_expire,
                                                HFIELD_EXPIRE_NONE);
                    } else {
                        /* The score string is %.17g from the writer,
                           so it parses back to the exact double. */
                        store_zadd(s, key, field, strtod(val, NULL));
                    }
                }
                free(field);
                free(val);
            }
            if (!expired && expire_at != -1) store_expire(s, key, expire_at);
        }
        /* Every field's expiry had already passed while loading, so
           the key never came into being: do not count it. The check
           runs before key is freed. */
        int key_gone = !expired && type == ENTRY_HASH &&
                       store_type(s, key) == 0;
        free(key);
        if (!expired && !key_gone) loaded++;
        else expired_keys++;
    }
    if (r.off != r.len) goto malformed;
    free(data);
    if (keys_expired) *keys_expired = expired_keys;
    if (keys_loaded) *keys_loaded = loaded;
    return loaded;

malformed:
    if (keys_expired) *keys_expired = expired_keys;
    if (keys_loaded) *keys_loaded = loaded;
    free(data);
    errno = EINVAL;
    return -1;
}

/* ---------- DUMP / RESTORE payloads ---------- */

#define DUMP_VERSION 1
/* Type byte + version (2) + CRC64 (8): the shortest legal payload
   is a one-byte record, and even that needs the trailer. */
#define DUMP_TRAILER_LEN 10

int rdb_dump(Store *s, const char *key, char **out, size_t *outlen) {
    const Entry *e = store_entry(s, key);
    if (!e) return 1;
    /* store_entry purged any expired hash fields, so a hash left
       with none — like a list, set, or sorted set with no members,
       which the store normally deletes as it empties — has no
       value to dump and answers as missing. An empty stream is a
       real value (XGROUP CREATE MKSTREAM makes one) and dumps. */
    long long now = now_ms();
    size_t hash_alive = 0;
    if (e->type == ENTRY_HASH) {
        Hash *h = e->hash;
        for (size_t i = 0; i < h->len; i++)
            if (h->field_expire[i] == -1 || h->field_expire[i] > now)
                hash_alive++;
        if (hash_alive == 0) return 1;
    } else if ((e->type == ENTRY_LIST && e->list->len == 0) ||
               (e->type == ENTRY_SET && e->set->len == 0) ||
               (e->type == ENTRY_ZSET && e->zset->len == 0)) {
        return 1;
    }
    char *buf = NULL;
    size_t len = 0;
    FILE *f = open_memstream(&buf, &len);
    if (!f) return -1;
    int bad = w_u8(f, (unsigned char)e->type) < 0 ||
              write_value(f, e, now, hash_alive) < 0;
    if (fclose(f) != 0) bad = 1;
    if (bad) {
        free(buf);
        return -1;
    }
    /* Trailer, as in Redis: the format version (2 little-endian
       bytes) and the CRC64 of every byte before it (8
       little-endian bytes). The checksum covers the version too,
       so a payload from a newer format fails the version check
       below rather than parsing as something it is not. */
    char *grown = realloc(buf, len + DUMP_TRAILER_LEN);
    if (!grown) {
        free(buf);
        return -1;
    }
    buf = grown;
    buf[len] = (char)(DUMP_VERSION & 0xff);
    buf[len + 1] = (char)((DUMP_VERSION >> 8) & 0xff);
    uint64_t sum = crc64(0, (unsigned char *)buf, len + 2);
    for (int i = 0; i < 8; i++)
        buf[len + 2 + i] = (char)((sum >> (8 * i)) & 0xff);
    len += DUMP_TRAILER_LEN;
    /* Hex-encode: see rdb.h for why the payload is not raw binary. */
    static const char hexd[] = "0123456789abcdef";
    char *hex = malloc(len * 2 + 1);
    if (!hex) {
        free(buf);
        return -1;
    }
    for (size_t i = 0; i < len; i++) {
        unsigned char b = (unsigned char)buf[i];
        hex[2 * i] = hexd[b >> 4];
        hex[2 * i + 1] = hexd[b & 0x0f];
    }
    hex[len * 2] = '\0';
    free(buf);
    *out = hex;
    *outlen = len * 2;
    return 0;
}

static int hex_val(char c) {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
}

/* Parse one payload record (type byte + value, the trailer already
   stripped and verified) into the scratch store under key. Stricter
   than the snapshot loader, which trusts a file the writer made and
   lets the AOF replay correct it: a RESTORE payload is client
   input, so counts must be non-empty where the type cannot be
   empty, duplicates are rejected instead of deduplicated, stream
   IDs must strictly increase, and scores must parse whole. Returns
   0 on success, -1 on a malformed payload, -2 on out of memory.
   On failure the scratch store may hold a partial value; the
   caller frees it whole and the real dataset was never touched. */
static int restore_parse(Store *tmp, const char *key,
                         const unsigned char *data, size_t len) {
    Reader r = {.data = data, .len = len, .off = 0};
    unsigned char type;
    if (r_u8(&r, &type) < 0 || type > ENTRY_STREAM) return -1;
    long long now = now_ms();
    if (type == ENTRY_STRING) {
        char *val = NULL;
        size_t vlen = 0;
        if (r_str_len(&r, &val, &vlen) < 0) return -1;
        int ok = store_set_len(tmp, key, val, vlen, -1);
        free(val);
        if (!ok) return -2;
    } else if (type == ENTRY_LIST || type == ENTRY_SET) {
        uint32_t n;
        if (r_u32(&r, &n) < 0 || n == 0 || n > r.len - r.off)
            return -1;
        for (uint32_t i = 0; i < n; i++) {
            char *el = NULL;
            if (r_str(&r, &el) < 0) return -1;
            long long rc = type == ENTRY_LIST
                               ? store_rpush(tmp, key, el)
                               : store_sadd(tmp, key, el);
            free(el);
            if (rc == -2) return -2;
            /* A set member the payload lists twice adds nothing
               the second time: the writer never emits one. */
            if (rc < 1) return -1;
        }
    } else if (type == ENTRY_HASH) {
        uint32_t n;
        if (r_u32(&r, &n) < 0 || n == 0 || n > r.len - r.off)
            return -1;
        size_t alive = 0;
        for (uint32_t i = 0; i < n; i++) {
            char *field = NULL, *val = NULL;
            int64_t field_expire;
            if (r_str(&r, &field) < 0) return -1;
            if (r_str(&r, &val) < 0 ||
                r_i64(&r, &field_expire) < 0 ||
                field_expire < -1) {
                free(field);
                free(val);
                return -1;
            }
            /* A field whose expiry already passed is dropped, as
               in a snapshot load; if every field is dropped the
               payload describes no live value and is rejected
               below instead of restoring an empty hash. */
            if (field_expire != -1 && field_expire <= now) {
                free(field);
                free(val);
                continue;
            }
            long long rc = store_hset(tmp, key, field, val);
            if (rc == 1 && field_expire != -1)
                store_hexpire_field(tmp, key, field, field_expire,
                                    HFIELD_EXPIRE_NONE);
            free(field);
            free(val);
            if (rc == -2) return -2;
            if (rc != 1) return -1; /* duplicate field */
            alive++;
        }
        if (alive == 0) return -1;
    } else if (type == ENTRY_ZSET) {
        uint32_t n;
        if (r_u32(&r, &n) < 0 || n == 0 || n > r.len - r.off)
            return -1;
        for (uint32_t i = 0; i < n; i++) {
            char *member = NULL, *score = NULL;
            if (r_str(&r, &member) < 0) return -1;
            if (r_str(&r, &score) < 0) {
                free(member);
                return -1;
            }
            char *end = NULL;
            double v = strtod(score, &end);
            /* The writer emits %.17g, which parses back whole;
               "inf" is a real score (ZADD accepts it), NaN is
               not. */
            int bad = end == score || *end != '\0' || v != v;
            free(score);
            if (bad) {
                free(member);
                return -1;
            }
            long long rc = store_zadd(tmp, key, member, v);
            free(member);
            if (rc == -2) return -2;
            if (rc != 1) return -1; /* duplicate member */
        }
    } else { /* ENTRY_STREAM */
        uint32_t n;
        if (r_u32(&r, &n) < 0) return -1;
        uint64_t prev_ms = 0, prev_seq = 0;
        for (uint32_t i = 0; i < n; i++) {
            char *id = NULL;
            if (r_str(&r, &id) < 0) return -1;
            uint64_t ms, seq;
            int id_ok = parse_stream_id(id, &ms, &seq) &&
                        (ms != 0 || seq != 0) &&
                        (i == 0 || ms > prev_ms ||
                         (ms == prev_ms && seq > prev_seq));
            uint32_t nf = 0;
            if (!id_ok || r_u32(&r, &nf) < 0 || nf == 0 ||
                nf > r.len - r.off) {
                free(id);
                return -1;
            }
            prev_ms = ms;
            prev_seq = seq;
            char **pairs = calloc(2 * (size_t)nf, sizeof(char *));
            if (!pairs) {
                free(id);
                return -2;
            }
            int bad = 0;
            for (uint32_t j = 0; j < nf && !bad; j++)
                bad = r_str(&r, &pairs[2 * j]) < 0 ||
                      r_str(&r, &pairs[2 * j + 1]) < 0;
            int rc = 0;
            if (!bad) {
                char idbuf[48];
                rc = store_xadd(tmp, key, id, pairs, (int)nf, -1,
                                STREAM_TRIM_KEEPREF, idbuf);
            }
            for (uint32_t j = 0; j < 2 * (size_t)nf; j++) free(pairs[j]);
            free(pairs);
            free(id);
            if (bad) return -1;
            if (rc == -2) return -2;
            if (rc != 0) return -1;
        }
        int64_t entries_added;
        char *maxdel = NULL;
        uint64_t mdms, mdseq;
        if (r_i64(&r, &entries_added) < 0 ||
            entries_added < (int64_t)n || r_str(&r, &maxdel) < 0) {
            free(maxdel);
            return -1;
        }
        int md_ok = parse_stream_id(maxdel, &mdms, &mdseq);
        free(maxdel);
        if (!md_ok) return -1;
        /* An empty stream still has to exist for its counters and
           groups to land on. */
        if (store_stream_ensure(tmp, key) != 0) return -2;
        if (store_stream_set_counters(
                tmp, key, (unsigned long long)entries_added,
                mdms, mdseq) != 0)
            return -1;
        uint32_t ng;
        if (r_u32(&r, &ng) < 0) return -1;
        for (uint32_t gi = 0; gi < ng; gi++) {
            char *gname = NULL, *lastid = NULL;
            if (r_str(&r, &gname) < 0) return -1;
            if (r_str(&r, &lastid) < 0) {
                free(gname);
                return -1;
            }
            uint64_t lms, lseq;
            int last_ok = parse_stream_id(lastid, &lms, &lseq);
            free(lastid);
            int64_t eread;
            uint32_t nc;
            if (!last_ok || r_i64(&r, &eread) < 0 || eread < -1 ||
                r_u32(&r, &nc) < 0 || nc > r.len - r.off) {
                free(gname);
                return -1;
            }
            char **cons = calloc(nc ? nc : 1, sizeof(char *));
            long long *seen = calloc(nc ? nc : 1, sizeof(*seen));
            long long *active = calloc(nc ? nc : 1, sizeof(*active));
            if (!cons || !seen || !active) {
                free(cons);
                free(seen);
                free(active);
                free(gname);
                return -2;
            }
            int bad = 0;
            for (uint32_t ci = 0; ci < nc && !bad; ci++) {
                int64_t st = 0, at = 0;
                bad = r_str(&r, &cons[ci]) < 0 ||
                      r_i64(&r, &st) < 0 || st < 0 ||
                      r_i64(&r, &at) < 0 || at < 0;
                if (!bad) {
                    seen[ci] = st;
                    active[ci] = at;
                }
            }
            uint32_t np = 0;
            StreamPending *pel = NULL;
            if (!bad && (r_u32(&r, &np) < 0 || np > r.len - r.off))
                bad = 1;
            if (!bad) {
                pel = calloc(np ? np : 1, sizeof(*pel));
                if (!pel) bad = 1;
            }
            for (uint32_t pi = 0; pi < np && !bad; pi++) {
                char *pid = NULL, *pcon = NULL;
                int64_t dtime = 0, dcount = 0;
                bad = r_str(&r, &pid) < 0 ||
                      !parse_stream_id(pid, &pel[pi].ms, &pel[pi].seq) ||
                      r_str(&r, &pcon) < 0 ||
                      r_i64(&r, &dtime) < 0 || dtime < 0 ||
                      r_i64(&r, &dcount) < 0 || dcount < 0;
                free(pid);
                pel[pi].consumer = pcon;
                pel[pi].delivery_time = dtime;
                pel[pi].delivery_count = dcount;
            }
            int rc = 0;
            if (!bad)
                rc = store_xgroup_restore(tmp, key, gname, lms, lseq,
                                          eread, cons, nc, seen,
                                          active, pel, np);
            for (uint32_t ci = 0; ci < nc; ci++) free(cons[ci]);
            free(cons);
            free(seen);
            free(active);
            if (pel) {
                for (uint32_t pi = 0; pi < np; pi++)
                    free(pel[pi].consumer);
                free(pel);
            }
            free(gname);
            if (bad) return -1;
            if (rc == -2) return -2;
            if (rc != 0) return -1; /* duplicate group, or no stream */
        }
    }
    /* Nothing may trail the record: extra bytes are a payload the
       writer never produced, checksum or not. */
    if (r.off != r.len) return -1;
    if (store_type(tmp, key) == 0) return -1;
    return 0;
}

int rdb_restore(Store *s, const char *key, const char *payload,
                long long expire_at, int replace, long long idle_ms,
                int *sanitized) {
    if (sanitized) *sanitized = 0;
    /* BUSYKEY before the payload is even looked at, as in Redis:
       a restore onto an existing key without REPLACE fails the
       same way whatever the payload holds. */
    if (!replace && store_exists(s, key)) return 1;
    size_t hexlen = strlen(payload);
    if (hexlen % 2 != 0 || hexlen / 2 < DUMP_TRAILER_LEN + 1)
        return -1;
    size_t len = hexlen / 2;
    unsigned char *data = malloc(len);
    if (!data) return -2;
    for (size_t i = 0; i < len; i++) {
        int hi = hex_val(payload[2 * i]);
        int lo = hex_val(payload[2 * i + 1]);
        if (hi < 0 || lo < 0) {
            free(data);
            return -1;
        }
        data[i] = (unsigned char)((hi << 4) | lo);
    }
    unsigned version = data[len - DUMP_TRAILER_LEN] |
                       ((unsigned)data[len - DUMP_TRAILER_LEN + 1] << 8);
    uint64_t stored = 0;
    for (int i = 0; i < 8; i++)
        stored |= (uint64_t)data[len - 8 + i] << (8 * i);
    if (version != DUMP_VERSION ||
        crc64(0, data, len - 8) != stored) {
        free(data);
        return -3;
    }
    Store *tmp = store_new();
    if (!tmp) {
        free(data);
        return -2;
    }
    /* The placeholder name only ever lives in the scratch store;
       store_adopt renames the entry as it moves it. Reaching the
       parse is the deep sanitization: the payload is validated
       whole, stricter than a snapshot record, before any of it is
       adopted, so it counts whether the parse accepts it or not.
       A payload refused earlier -- BUSYKEY, malformed hex, a wrong
       version or checksum -- was never sanitized. */
    if (sanitized) *sanitized = 1;
    int rc = restore_parse(tmp, "cinder:restore", data,
                           len - DUMP_TRAILER_LEN);
    free(data);
    if (rc != 0) {
        store_free(tmp);
        return rc;
    }
    rc = store_adopt(s, tmp, "cinder:restore", key, expire_at,
                     idle_ms);
    store_free(tmp);
    return rc == 0 ? 0 : -2;
}

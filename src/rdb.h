#ifndef CINDER_RDB_H
#define CINDER_RDB_H

#include "store.h"

/* RDB-style snapshot: a compact binary dump of the whole dataset,
 * written alongside the AOF.
 *
 * Format (all integers little-endian):
 *   "CINDER" magic (6 bytes), uint32 version (= 7), then one record
 *   per non-expired key:
 *     uint8  type      (0 = string, 1 = list, 2 = set, 3 = hash,
 *                        4 = sorted set, 5 = stream)
 *     int64  expire_at (ms since epoch, -1 = no expiry)
 *     string key       (uint32 length + bytes)
 *     string value              for strings
 *     uint32 count, then count strings      for lists and sets
 *     uint32 count, then count field+value string pairs for hashes
 *     uint32 count, then count stream entries (each an "ms-seq"
 *       string, a field count, then the pairs), then — version 5
 *       and later — the stream's entries-added count (int64) and
 *       max-deleted-entry-id ("ms-seq" string), then — version 4
 *       and later — uint32 group count and one record per consumer
 *       group: name string, last-delivered ID "ms-seq" string,
 *       int64 entries-read (version 5 and later), uint32 consumer
 *       count then the consumer names — each followed, since
 *       version 6, by its last-interaction and
 *       last-successful-read times (int64 ms since epoch) —
 *       uint32 pending count then one pending entry each (ID
 *       string, consumer string, int64 delivery time, int64
 *       delivery count), for streams
 *   and a final uint8 0xFF end marker, then — version 7 and
 *   later — the CRC64 checksum (Jones polynomial, as in real
 *   Redis's RDB files) of every byte before it, as 8
 *   little-endian bytes. Version 1, 2, 3, 4, 5, and 6 snapshots
 *   still load; they carry no checksum, so they are checked only
 *   by parsing, as before.
 *
 * Values are C strings, like everywhere else in cinder: embedded NUL
 * bytes are not supported (the RESP layer and the AOF treat values
 * the same way).
 *
 * The snapshot is written to path.tmp, fsynced, and renamed over
 * path, so a crash mid-save never leaves a torn snapshot behind.
 * Loading skips entries whose TTL already passed. Loading happens
 * on startup before the AOF is replayed; the AOF holds the complete
 * history, so replaying it after the snapshot reproduces the exact
 * final state either way, and a corrupt snapshot is harmless. */

/* Write a snapshot of the store to path. Returns 0 on success,
   -1 on any I/O error (errno set). */
int rdb_save(Store *s, const char *path);

/* Serialize a snapshot of the store to a freshly malloc'd buffer.
   No disk I/O: the bytes are for a worker thread to write with
   rdb_write_snapshot. Returns 0 on success, -1 on error. */
int rdb_serialize(Store *s, char **out, size_t *outlen);

/* Write already-serialized snapshot bytes to path atomically
   (path + tmp_suffix, fsync, rename, fsync the directory). Safe
   from a worker thread. Returns 0 on success, -1 on error. */
int rdb_write_snapshot(const char *path, const char *tmp_suffix,
                       const char *data, size_t len);

/* Load a snapshot into the store. Meant for a fresh (empty) store at
   startup. Returns the number of keys loaded, or -1 when the file is
   missing (errno ENOENT) or malformed (errno EINVAL). Keys parsed
   before a malformed record stay loaded; the AOF replay that follows
   corrects any gap. A version 7 snapshot whose checksum does not
   match is rejected before any record is parsed, so it loads
   nothing at all. When keys_expired is non-NULL it receives how
   many keys the load dropped as already expired -- a record whose
   TTL had passed, or a hash left with no field once its fields'
   expiries had all passed -- INFO stats' rdb_last_load_keys_expired.
   It is 0 when no snapshot was there to load, and on a malformed
   snapshot it counts the expired keys parsed before the bad
   record, the same partial load the return value describes. When
   keys_loaded is non-NULL it receives how many keys the load
   actually restored -- the same count the return value carries on
   success -- INFO stats' rdb_last_load_keys_loaded. It is 0 when
   no snapshot was there to load (or a version 7 checksum refused
   it before any record was parsed), and on a malformed snapshot
   it counts the keys restored before the bad record, the same
   partial load keys_expired describes. A key dropped as already
   expired counts in keys_expired, never in keys_loaded. */
long long rdb_load(Store *s, const char *path,
                   long long *keys_expired,
                   long long *keys_loaded);

/* DUMP / RESTORE payloads (format version 1). The payload is the
 * value encoding of one snapshot record — the type byte and the
 * value bytes exactly as save_entry writes them, without the key
 * or the key's expiry (RESTORE takes its TTL as an argument, as in
 * Redis; a hash field's expiry is part of the value and rides
 * along as the absolute time the snapshot format records) —
 * followed by the format version as 2 little-endian bytes and the
 * CRC64 (Jones polynomial, as above) of every byte before it as 8
 * little-endian bytes, the same trailer shape as a Redis DUMP
 * payload. The whole thing is then hex-encoded (lowercase): a raw
 * binary payload cannot survive cinder's command path, whose argv
 * are C strings with no lengths, so a payload holding a NUL byte
 * would truncate in the AOF and on the replication stream. Hex
 * costs twice the bytes and keeps RESTORE an ordinary command
 * that logs, replicates, and replays exactly; the trade is that
 * the payload is cinder's own — a Redis DUMP payload does not
 * RESTORE here, and vice versa. */

/* Serialize the value at key into a freshly malloc'd hex payload
   (*out, *outlen; the caller frees it). Returns 0 on success,
   1 when the key is missing (or expired, or a hash whose fields
   have all expired), -1 on out of memory. A read: it stamps no
   access and touches no version. */
int rdb_dump(Store *s, const char *key, char **out, size_t *outlen);

/* Restore a payload produced by rdb_dump at key, with expire_at
   as the key's absolute expiry in ms since epoch (-1 = none) and
   idle_ms backdating the last-access stamp when >= 0 (RESTORE
   IDLETIME). The payload is parsed into a scratch store first and
   adopted whole only when it parses exactly, so a bad payload
   leaves the dataset — including an existing key at the
   destination — exactly as it was. Returns 0 on success, 1 when
   the key already exists and replace is 0 (checked before the
   payload is looked at, as in Redis), -1 when the payload is not
   a well-formed value, -2 on out of memory, -3 when the payload
   version or checksum is wrong. *sanitized (when non-NULL) is set
   to 1 when the payload got as far as that whole-payload parse --
   hex decoded, version and checksum verified -- whether the parse
   then accepted it or not, and left 0 when it never did (BUSYKEY,
   malformed hex, a wrong version or checksum): the deep
   sanitization INFO stats' dump_payload_sanitizations counts. */
int rdb_restore(Store *s, const char *key, const char *payload,
                long long expire_at, int replace, long long idle_ms,
                int *sanitized);

#endif

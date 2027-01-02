# cinder

A Redis-compatible in-memory key-value store, written in C from scratch.
Single-threaded, `epoll`-based event loop for commands, RESP protocol, strings, lists,
sets, hashes, sorted sets, HyperLogLog (`PFADD`/`PFCOUNT`/`PFMERGE`), geo
(`GEOADD`/`GEODIST`/`GEOPOS`/`GEOHASH`/`GEOSEARCH`/`GEOSEARCHSTORE`/`GEORADIUS`/
`GEORADIUSBYMEMBER`/`GEORADIUS_RO`/`GEORADIUSBYMEMBER_RO`) and streams
(`XADD` / `XTRIM` / `XDEL` / `XRANGE` / `XREVRANGE` / `XLEN` / `XREAD` / `XGROUP` /
`XREADGROUP` / `XACK` / `XPENDING` / `XCLAIM` / `XAUTOCLAIM` / `XINFO`) with TTLs, approximate LRU eviction, and an append-only file for
durability, plus a small worker thread pool (`--threads`, default 1)
that runs background saves (`BGSAVE`) off the event loop, and a dedicated
flush thread that does the once-a-second AOF sync under `everysec`,
so a slow disk never stalls the loop. No dependencies
beyond libc. Real `redis-cli` and any RESP
client library can talk to it.

Version 0.194.0.

## Why

Built as a systems portfolio project: the interesting parts of a database
(hash table, wire protocol, event loop, durability) with nothing hidden
behind a framework.

## Build and run

```sh
make
./cinder --port 6379 --data-dir ./data --aof-fsync everysec
```

`--aof-fsync` is `always` (default) or `everysec`: under `always` every
mutating command is `fdatasync`ed by a dedicated flush thread before
it is acknowledged (the reply waits for the sync; see Architecture),
under `everysec` writes go to the log immediately and a background flush
thread syncs the file at most once a second, so the event loop never
waits on the disk and up to a second of acknowledged writes can be
lost on a machine crash. `SAVE` forces a sync under either policy.

`--requirepass PASSWORD` requires clients to `AUTH` before any other
command (see `AUTH` below); `--masterauth PASSWORD` is the password
this node sends as `AUTH` to its primary before `PSYNC`, for a primary
that itself has `--requirepass`. An empty value disables either one.
The password is copied out of `argv` at startup and the `argv` copy is
wiped, so it does not sit in the process list.

Then, with `redis-cli` (or any RESP client):

```
127.0.0.1:6379> SET name cinder
OK
127.0.0.1:6379> GET name
"cinder"
127.0.0.1:6379> SET temp v EX 60
OK
127.0.0.1:6379> INCR counter
(integer) 1
```

## Commands

| Command | Notes |
| --- | --- |
| `PING [msg]`, `ECHO msg` | Connectivity |
| `SET key value [EX s \| PX ms] [NX \| XX]` | String set with TTL and conditional write |
| `MSET key value [key value ...]` | Set several string keys at once (overwrites a non-string key with a string) |
| `GET key` | String get |
| `MGET key [key ...]` | Get several string keys at once (`nil` for a missing key or a key holding a non-string value) |
| `GETDEL key` | Return the value and delete the key (`nil` when missing) |
| `GETEX key [EX s \| PX ms \| PERSIST]` | Return the value and set, refresh, or remove its TTL (`nil` when missing; no option leaves the TTL alone) |
| `SETNX key value` | Set only when the key does not exist; returns `1` when set, `0` when the key already exists (whatever type it holds) |
| `SETEX key seconds value` | Set a string with a TTL in seconds (`invalid expire time` when the TTL is not a positive integer; overwrites any type, like `SET`) |
| `GETSET key value` | Return the old value and set the new one (`nil` when missing; clears the TTL) |
| `APPEND key value` | Append to a string, creating the key when missing, and return the new length; preserves the TTL |
| `STRLEN key` | Length of a string (`0` when missing) |
| `GETRANGE key start end` | Substring; negative indexes count from the end, out-of-range ends are clamped, empty string when missing or the range is empty |
| `SETRANGE key offset value` | Overwrite a string starting at `offset`, creating the key zero-padded when missing; returns the new length; preserves the TTL; an empty value changes nothing |
| `SETBIT key offset value` | Set one bit (`0` or `1`, bit 0 is the high bit of byte 0), creating the key zero-padded when missing; returns the old bit; preserves the TTL; setting a bit that already holds the value changes nothing and is not logged |
| `GETBIT key offset` | Bit value (`0` when missing or out of range) |
| `BITCOUNT key [start end]` | Count set bits, optionally over a byte range (negative indexes count from the end, out-of-range ends are clamped); `0` when missing |
| `BITOP op dest key [key ...]` | Bitwise `AND` / `OR` / `XOR` across string keys (`NOT` takes exactly one key); a missing source counts as an empty string, the result is as long as the longest input, it overwrites the destination and clears its TTL; when every source is missing the result is empty and the destination is deleted, returning `0` |
| `BITFIELD key [GET type off] [SET type off value] [INCRBY type off inc] [OVERFLOW WRAP \| SAT \| FAIL]` | Packed integer fields in a string key: types `i1`–`i64` / `u1`–`u63` (`u64` is not supported, RESP integers are signed 64-bit), offsets in bits or `#n` for the n-th field of the width; `GET` reads a field (`0` when missing), `SET` returns the old value, `INCRBY` returns the new value; `OVERFLOW` sets the policy for the `SET`/`INCRBY` operations that follow it (default `WRAP`, `SAT` clamps, `FAIL` answers nil and leaves the field unchanged); a write creates the key zero-padded when missing and preserves the TTL; one reply element per operation, in order |
| `DEL key [key ...]`, `EXISTS key [key ...]` | Multi-key delete / existence |
| `TYPE key` | The type of the value at `key` (`string`, `list`, `set`, `hash`, `zset`, `stream`, or `none` when missing) |
| `RENAME key newkey` | Rename `key` to `newkey`, whatever type it holds, overwriting `newkey` when it exists and keeping the key's TTL; an error when the source is missing (`ERR no such key`) or the two names are the same |
| `RENAMENX key newkey` | The same rename, only when `newkey` does not exist; answers `1` when it renamed, `0` when the destination already existed (and then nothing changes) |
| `COPY source dest [REPLACE]` | Copy the value at `source` to `dest`, whatever type it holds, keeping the source's TTL; the source is untouched. Answers `1` when it copied, `0` when the source is missing or the destination already exists and `REPLACE` was not given; copying a key to itself is an error, as is any option other than `REPLACE` (there is only one database here, so the Redis `DB` option does not apply). A stream's entries are copied but its consumer groups are not, as in Redis; a hash copy keeps each field's expiry. A real copy is AOF-logged and replicated as the raw command, invalidates a `WATCH` on the destination but not on the source, and survives a restart through the AOF and RDB snapshots |
| `UNLINK key [key ...]` | Delete keys, answering how many were deleted — the same replies, AOF logging, replication, and `WATCH` invalidation as `DEL`. Redis deletes asynchronously on a background thread; cinder is single-threaded with no reclamation thread, so `UNLINK` deletes synchronously here, exactly like `DEL` — the only difference from `DEL` is the name |
| `OBJECT ENCODING key` | The value's real internal encoding: `raw` for a string (cinder stores every string as a separately allocated buffer, so there is no `int`/`embstr` distinction), `quicklist` for a list (a single circular buffer, reported under the Redis list-encoding name), `hashtable` for a set or hash (array plus hash-table dict), `skiplist` for a sorted set, `stream` for a stream; `nil` when the key is missing |
| `OBJECT IDLETIME key` | Whole seconds since the key was last read or written, from a wall-clock stamp kept next to the LRU clock (the LRU clock counts accesses, not seconds); `nil` when the key is missing. `OBJECT` itself is introspection and does not reset the idle time, or `IDLETIME` could never report anything |
| `OBJECT REFCOUNT key`, `OBJECT FREQ key` | Not supported, and answered with an error rather than an invented number: cinder tracks no reference counts, and it evicts by LRU, not LFU, so there is no access frequency to report; `nil` when the key is missing |
| `OBJECT HELP` | The subcommands above, as a list of lines |
| `MEMORY USAGE key [SAMPLES count]` | Bytes the key's allocations own, as in Redis: the entry and key string, the container struct and its capacity arrays (spare capacity included), the index dicts a set/hash/zset carries, skip-list nodes at their real allocated height, and a stream's entries, groups, consumers, and pending list — an exact walk of the real structures, not a sampled estimate, so `SAMPLES` is accepted and validated for client compatibility but every count (including `0`, all) answers the same number; `nil` when the key is missing. Allocator rounding/fragmentation, the shared keyspace bucket array, and tombstones are not counted: libc `malloc` tracks no per-allocation overhead to report, and the shared structures belong to no one key. A read like `OBJECT`: never AOF-logged or replicated, it stamps no access (asking does not reset `OBJECT IDLETIME` or make a cold key look hot to the LRU), invalidates no `WATCH`, queues inside `MULTI`, and answers during a `CLIENT PAUSE ... WRITE` |
| `MEMORY STATS`, `MEMORY DOCTOR`, `MEMORY MALLOC-STATS`, `MEMORY PURGE` | Not supported, and answered with an error rather than an invented report: cinder keeps no allocator statistics and has no allocator to purge |
| `MEMORY HELP` | The subcommands above, as a list of lines |
| `CONFIG GET pattern [pattern ...]` | The server parameters cinder actually has, as name/value pairs matching the glob pattern(s) (`*`/`?`, case-insensitive, each parameter once however patterns overlap; an unmatched pattern contributes nothing): `port`, `dir`, `databases` (always `1`), `appendonly` (always `yes`), `appendfsync`, `requirepass`, `masterauth`, `max-entries` (cinder's key-count limit, not Redis's byte-denominated `maxmemory`, which is not listed), `repl-backlog-size`, `threads`, `slowlog-log-slower-than`, `slowlog-max-len`, `latency-monitor-threshold`, `latency-tracking`, `latency-tracking-info-percentiles`. A parameter cinder does not implement is absent, never reported with an invented value |
| `CONFIG SET param value [param value ...]` | Set parameters at runtime, every pair validated before any is applied (one bad pair changes nothing): `appendfsync` (`always`/`everysec`; `no` is refused), `requirepass` and `masterauth` (empty clears; a new `requirepass` gates new connections and `RESET` at once, already-authenticated connections stay authenticated), `max-entries` (non-negative, `0` = unlimited; a lowered limit evicts from the next write on), `slowlog-log-slower-than` / `slowlog-max-len` (see `SLOWLOG` below; a lowered `slowlog-max-len` drops the oldest entries at once), `latency-monitor-threshold` (see `LATENCY` below; non-negative milliseconds, `0` = disabled), `latency-tracking` (`yes`/`no`, default `yes`; turning it off stops histogram recording, the counts already gathered stay), and `latency-tracking-info-percentiles` (the percentiles `INFO latencystats` exports, default `50 99 99.9` as in Redis: 1 to 16 space-separated percentiles, each above 0 and at most 100 with at most six decimal places, exported in the order given and read back normalised, so `50.0` is `50`; percentiles are stored as exact decimal integers, so a rank like 99.9% of 1000 calls is exactly 999). `port`, `dir`, `databases`, `appendonly`, `repl-backlog-size` and `threads` are fixed at startup and answer an error naming the startup flag; an unknown parameter is Redis's `Unknown option...` error. Per-node admin state: never AOF-logged or replicated, does not persist across a restart, queues inside `MULTI`, `CONFIG GET` answers during a `CLIENT PAUSE ... WRITE` while `CONFIG SET` waits |
| `CONFIG RESETSTAT` | Zero the cumulative statistics cinder actually keeps and answer `OK`, as in Redis: `INFO`'s `total_commands_processed`, the per-command latency histograms and `INFO commandstats`/`latencystats`/`errorstats` lines, `threadpool_jobs_completed`, `aof_flushes_completed`, the keyspace counters `keyspace_hits`/`keyspace_misses`/`expired_keys`/`evicted_keys`, the connection/network counters `total_connections_received`/`total_net_input_bytes`/`total_net_output_bytes`, `total_net_repl_input_bytes`/`total_net_repl_output_bytes`, the read/write-event counters `total_reads_processed`/`total_writes_processed`, the event-loop counters `eventloop_cycles`/`eventloop_duration_sum`/`eventloop_duration_cmd_sum`, and the replication-sync counters `sync_full`/`sync_partial_ok`/`sync_partial_err`, `total_error_replies`/`unexpected_error_replies`/`dump_payload_sanitizations`, the instantaneous-rate sample windows, and `rdb_saves`, and reset `concurrent_connections_peak` to the connected-client count at the reset (not to 0, as in Redis). Nothing else moves: the slow log and the latency monitor keep their entries and samples (they have their own `RESET`s, as in Redis), and uptime, key count, replication offsets/backlog, last-save state, `rdb_changes_since_last_save`, and `rdb_last_bgsave_time_sec`/`rdb_current_bgsave_time_sec`/`rdb_last_cow_size`/`rdb_last_load_keys_expired`/`rdb_last_load_keys_loaded`/`aof_enabled`/`aof_rewrite_in_progress`/`aof_rewrite_scheduled`/`aof_last_rewrite_time_sec`/`aof_current_rewrite_time_sec`/`aof_last_bgrewrite_status`/`aof_last_write_status`/`aof_last_cow_size`/`aof_current_cow_size` are state, not statistics, so they stand. The reset counts itself away — the next `INFO` reads `total_commands_processed:1`, itself — while `CONFIG`'s own histogram and commandstats line restart at the `RESETSTAT` call, since the recorder runs after dispatch. Per-node admin state: never AOF-logged or replicated, queues inside `MULTI`, and waits out a `CLIENT PAUSE ... WRITE` like `CONFIG SET` |
| `CONFIG REWRITE` | Not supported, and answered with an error rather than a pretend success: there is no config file to rewrite (settings come from the command line) |
| `CONFIG HELP` | The subcommands above, as a list of lines |
| `SLOWLOG GET [count]` | The newest slow log entries first (10 by default, `-1` for all), each `[id, timestamp, duration-us, argv, client-addr, client-name]` — the six-element form Redis used before 8.10. A command is recorded when its execution (dispatch only: no network or reply time; a queued command is timed at `EXEC`) takes at least `slowlog-log-slower-than` microseconds (default `10000`; `0` records everything, a negative value disables the log), keeping the newest `slowlog-max-len` entries (default `128`; `0` records nothing), both settable through `CONFIG SET`. The stored argv is capped at 32 arguments, each truncated to 128 bytes with a `... (N more bytes)` suffix, as in Redis. `SLOWLOG` itself, the per-client family (`CLIENT`/`AUTH`/`HELLO`), transaction control, the blocking commands (whose wait is not execution), and AOF replay are not recorded; a command applied from the replication link is recorded on the replica with the primary's address. Per-node admin state: never AOF-logged or replicated, not persisted across a restart, queues inside `MULTI`, `GET`/`LEN`/`HELP` answer during a `CLIENT PAUSE ... WRITE` while `RESET` waits |
| `SLOWLOG LEN` | The number of entries in the slow log |
| `SLOWLOG RESET` | Drop every entry and answer `OK`; entry ids keep increasing for the life of the process, as in Redis |
| `SLOWLOG HELP` | The subcommands above, as a list of lines |
| `LATENCY LATEST` | The latest sample of every latency event that has samples, each `[event, timestamp, latest-latency-ms, max-latency-ms]`. Sampling is off until `latency-monitor-threshold` (a `CONFIG` parameter, milliseconds, default `0` = disabled, as in Redis) is set positive; then a command whose execution (dispatch only, as for `SLOWLOG`) takes at least that long adds a `[timestamp, latency-ms]` sample to the `command` event, keeping the newest 160 samples. `command` is the only event cinder measures — there is no fork to time and the AOF fsync runs on the flush thread, so Redis's `fork` / `aof-fsync` events are never invented. `LATENCY` itself, the per-client family, transaction control, the blocking commands, and AOF replay are not sampled; a command applied from the replication link is sampled on the replica. Per-node admin state: never AOF-logged or replicated, not persisted across a restart, queues inside `MULTI`, `LATEST`/`HISTORY`/`GRAPH`/`DOCTOR`/`HISTOGRAM`/`HELP` answer during a `CLIENT PAUSE ... WRITE` while `RESET` waits |
| `LATENCY HISTORY event` | The event's samples, oldest first, as `[timestamp, latency-ms]` pairs; an unknown event (or one with no samples) answers an empty array |
| `LATENCY GRAPH event` | An ASCII graph of the event's samples, one bar per sample scaled to the highest, under a `high` / `low` / all-time-high header; an event with no samples is an error (`No latency samples available for event '...'`), as in Redis |
| `LATENCY DOCTOR` | A short human-readable report: that monitoring is disabled, that no event at or above the threshold has been observed, or per event its sample count, latest and highest latency, pointing at `SLOWLOG GET` for the commands behind the spikes |
| `LATENCY RESET [event ...]` | Drop the samples of the named events (all of them with no argument) and answer how many events were reset; an event counts once it has ever recorded a sample, and keeps counting on later resets, as in Redis, while an unknown event counts for nothing |
| `LATENCY HISTOGRAM [command ...]` | Per-command latency histograms, in the Redis reply shape (flattened, as RESP2 carries a map): `[name, ["calls", n, "histogram", [bucket-us, cumulative-count, ...]], ...]`, empty buckets left out, names lower-case. While `latency-tracking` is `yes` (the `CONFIG` default, as in Redis) every command that runs through dispatch — execution only, a queued command timed at `EXEC`, a replicated command counted on the replica, AOF replay never, success or error alike, `LATENCY` and `SLOWLOG` themselves included — adds its duration to its command's histogram, whether or not it crossed the monitor threshold. Buckets are powers of two microseconds (`1`, `2`, `4`, … `2^30`), a call landing in the smallest bucket at or above its duration, the top bucket also catching anything slower so the cumulative counts always end at `calls`. With no argument, every command with recorded calls, in `COMMAND`-table order; named commands answer in the order asked, each once, and an unknown name or one with no calls is left out. Keyed by the top-level command name only — cinder does not split subcommands the way Redis splits `config\|get`, so `CONFIG` is one histogram — and commands handled outside dispatch (the per-client family, transaction control, a blocking command's wait) and unknown command names get no histogram, though a blocking command queued in `MULTI` records its single try at `EXEC`. `LATENCY RESET` does not clear the histograms, as in Redis, and neither does turning tracking off (that stops only the buckets — `INFO commandstats` keeps counting, as in Redis); `CONFIG RESETSTAT` is the reset. Per node, never AOF-logged or replicated |
| `LATENCY HELP` | The subcommands above, as a list of lines |
| `EXPIRE key s [NX \| XX \| GT \| LT]`, `PEXPIRE key ms [NX \| XX \| GT \| LT]` | Set a TTL, with the Redis 7 conditions: `NX` only when the key has no expiry, `XX` only when it has one, `GT` only when the new expiry is later than the current one, `LT` only when it is earlier (a key with no expiry counts as infinite, so `GT` never accepts it and `LT` always does); answers `1` when the expiry was set, `0` when the key is missing or the condition was not met, and a condition not met changes nothing, so it is not logged and does not invalidate a `WATCH` |
| `EXPIREAT key unix-time-s [NX \| XX \| GT \| LT]`, `PEXPIREAT key unix-time-ms [NX \| XX \| GT \| LT]` | The same expiry, as an absolute Unix time (seconds / milliseconds) instead of a relative one, with the same `NX` / `XX` / `GT` / `LT` conditions; an absolute time already past deletes the key at once and answers `1`, as in Redis; a time too large to convert to milliseconds is an error |
| `TTL key`, `PTTL key` | Remaining TTL (`-2` missing, `-1` no expiry) |
| `PERSIST key` | Remove the key's expiry, whatever type it holds; answers `1` when a timeout was actually removed, `0` when the key is missing or has no expiry — and that no-op changes nothing, so it is not logged or replicated and does not invalidate a `WATCH` |
| `INCR`, `DECR`, `INCRBY`, `DECRBY` | Integer counters; preserves TTL |
| `LPUSH key e [e ...]`, `RPUSH key e [e ...]` | Push to head / tail; creates the list; returns new length |
| `LPOP key [count]`, `RPOP key [count]` | Pop from head / tail; popping the last element deletes the key. The bare form answers one element as a bulk string (`nil` bulk when missing); with `count` (Redis 6.2) it pops up to `count` elements and answers them as an array in pop order (head-first for `LPOP`, tail-first for `RPOP`), a count past the end pops the whole list, and a partial pop preserves the TTL. A missing key with a count, and `count` 0 against an existing list, answer a nil array (not an empty array); `count` 0 against a wrong-type key is still `WRONGTYPE`, and a negative count is `value is out of range, must be positive`. Only a pop that removed something is AOF-logged and replicated (as the raw command, which replays deterministically) and invalidates a `WATCH`; a nil pop logs nothing |
| `LLEN key` | List length (`0` when missing) |
| `LRANGE key start stop` | Elements, inclusive, negative indexes from the end |
| `LINDEX key index` | Element at index, negative indexes count from the end (`nil` when missing or out of range) |
| `LSET key index element` | Set the element at index (`no such key` when missing, `index out of range` when out of range); preserves the TTL; setting an element to the value it already holds changes nothing and is not logged |
| `LINSERT key BEFORE\|AFTER pivot element` | Insert before or after the first occurrence of `pivot`; returns the new length, `0` when the pivot is not in the list, `-1` when the key is missing; preserves the TTL |
| `LPUSHX key e [e ...]`, `RPUSHX key e [e ...]` | Push to head / tail only when the key already holds a list; returns the new length, `0` when the key is missing (creates nothing, logs nothing) |
| `LTRIM key start stop` | Keep only elements from `start` to `stop` inclusive, negative indexes from the end; an empty range deletes the key; preserves the TTL |
| `LPOS key element [RANK rank] [COUNT count] [MAXLEN len]` | Index of the `rank`-th element equal to `element` (`RANK 1` from the head, `RANK -1` from the tail; `nil` when missing or no match). With `COUNT` it answers an array of up to `count` indexes starting at the `rank`-th match, in search order (a negative rank descends), `COUNT 0` meaning every match from there on, and a missing key or no match answering an empty array; `MAXLEN` limits how many elements are examined from the search end (`0` = the whole list). `RANK 0`, a negative `COUNT`, and a negative `MAXLEN` are errors, as is an unknown option; a read, so nothing is logged or replicated |
| `LREM key count element` | Remove elements equal to `element`: up to `count` of them from the head for a positive count, up to `-count` from the tail for a negative one, every one for `0`; answers how many were removed (`0` when missing or no match). Removing the last element deletes the key, a partial removal preserves the TTL, and only a removal that removed something is AOF-logged and replicated (as the raw command, which replays deterministically) and invalidates a `WATCH`; a no-op removal logs nothing |
| `LMOVE source dest LEFT\|RIGHT LEFT\|RIGHT` | Move the head or tail element of `source` to the head or tail of `dest` (creating `dest` when missing); returns the moved element, `nil` when the source is missing or empty; emptying the source deletes it; same-key moves rotate the list; the destination keeps its TTL |
| `BLMOVE source dest LEFT\|RIGHT LEFT\|RIGHT timeout` | Blocking `LMOVE`: moves at once when the source has an element, otherwise parks the client until a push makes the source non-empty or `timeout` seconds (a double, last argument; `0` waits forever) pass, answering the moved element as a bulk string, or a nil bulk (not a nil array) on timeout; same-key moves rotate; a wrong-type source, or a wrong-type destination once the source has an element, errors at once and leaves the source untouched, while a key that turns wrong-type while parked is skipped on re-check, so fixing it while the element is still there can still release the waiter; inside `MULTI` it tries once at `EXEC` instead of blocking |
| `RPOPLPUSH source dest` | Deprecated alias for `LMOVE source dest RIGHT LEFT`: move the tail element of `source` to the head of `dest` (creating `dest` when missing); returns the moved element, `nil` when the source is missing or empty; emptying the source deletes it; same-key moves rotate the list; the destination keeps its TTL; only a real move is AOF-logged and replicated (as the raw command, which replays deterministically) and invalidates a `WATCH` |
| `BRPOPLPUSH source dest timeout` | Deprecated alias for `BLMOVE source dest RIGHT LEFT timeout`: moves at once when the source has an element, otherwise parks the client until a push makes the source non-empty or `timeout` seconds (a double, last argument; `0` waits forever) pass, answering the moved element as a bulk string, or a nil bulk (not a nil array) on timeout; same-key moves rotate; a wrong-type source, or a wrong-type destination once the source has an element, errors at once and leaves the source untouched, while a key that turns wrong-type while parked is skipped on re-check; a real move is AOF-logged and replicated rewritten as the plain `RPOPLPUSH` it performed, never as `BRPOPLPUSH`, so replay and replicas never park; inside `MULTI` it tries once at `EXEC` instead of blocking |
| `LMPOP numkeys key [key ...] <LEFT \| RIGHT> [COUNT count]` | Pop `count` (default 1, must be positive) elements from the head (`LEFT`) or tail (`RIGHT`) of the first non-empty list in the key list, answering `[key, [element, ...]]`, or `nil` when every key is missing/empty; a count past the end pops the whole list and popping the last element deletes the key; keys are scanned in order, so a wrong-type key met before any non-empty list is a `WRONGTYPE` error and keys after the one popped from are never looked at. |
| `BLMPOP timeout numkeys key [key ...] <LEFT \| RIGHT> [COUNT count]` | Blocking `LMPOP`: pops at once when a key can pop, otherwise parks the client until a push makes a key poppable or `timeout` seconds (a double; `0` waits forever) pass, answering a nil array on timeout; `COUNT` pops up to that many of what is there at wake time, it does not wait for the full count; a wrong-type key errors at once, and one that turns wrong-type while parked is skipped so a later key can still release the waiter; inside `MULTI` it tries once at `EXEC` instead of blocking |
| `BLPOP key [key ...] timeout`, `BRPOP key [key ...] timeout` | Blocking single-element pop from the head (`BLPOP`) or tail (`BRPOP`) of the first non-empty list in the key list, answering flat `[key, element]`; when every key is missing/empty the client parks until a push makes a key poppable or `timeout` seconds (a double, last argument; `0` waits forever) pass, answering a nil array on timeout; a wrong-type key met before any non-empty list errors at once, and one that turns wrong-type while parked is skipped so a later key can still release the waiter; inside `MULTI` it tries once at `EXEC` instead of blocking |
| `SADD key member [member ...]` | Add to set; returns number added (duplicates ignored); creates the set |
| `SREM key member [member ...]` | Remove from set; returns number removed; emptying the set deletes the key |
| `SMEMBERS key` | All members (insertion order) |
| `SSCAN key cursor [MATCH pattern] [COUNT n]` | Cursor-based iteration over a set's members: start at cursor `0`, repeat with the returned cursor until it comes back `0`; each call returns the next cursor and an array of matching members; `MATCH` filters member names with the same glob as `KEYS`, `COUNT` (default 10) is a hint for how many matching members to return per call |
| `SISMEMBER key member` | `1` if member, `0` if not |
| `SMISMEMBER key member [member ...]` | `1` / `0` per member, in order, as an array (`0` for every member when the key is missing); each member is one O(1) lookup, as in `SISMEMBER`, and it is a read, so nothing is logged or replicated |
| `SRANDMEMBER key [count]` | A random member (bulk reply, `nil` when missing), or `count` of them as an array; a positive count returns distinct members (at most the whole set), a negative count samples with replacement so members may repeat, `0` returns an empty array; a read, so nothing is logged or replicated, and it is safe to run on a replica |
| `SPOP key [count]` | Remove and return a random member (bulk reply, `nil` when missing or empty), or `count` of them as an array; a positive count pops distinct members (at most the whole set), `0` returns an empty array and removes nothing, a negative count is an error (`value is out of range`); popping the last member deletes the key. A real pop is AOF-logged and replicated as `SREM` with the members it actually popped, as in real Redis, so a replay or a replica removes exactly those members instead of re-rolling the random choice, and it invalidates a `WATCH` on the key; a pop that removes nothing logs nothing |
| `SCARD key` | Set size (`0` when missing) |
| `SDIFF key [key ...]` | Members of the first set that are in none of the other sets, in the first set's insertion order; a missing key counts as an empty set; a read, so nothing is logged or replicated |
| `SDIFFSTORE destination key [key ...]` | Store the difference of several sets at `destination` and return the number of members stored; only members of the first set that are in none of the others are stored; the destination is overwritten whatever it held and its TTL is cleared, it may be one of the inputs, and an empty result deletes it; a missing key counts as an empty set; a store that reproduces the destination exactly changes nothing, so it is not logged, not replicated, and does not invalidate a `WATCH` |
| `SINTER key [key ...]` | Members present in every input set, in the first set's insertion order; a missing key counts as an empty set, so one missing input makes the answer empty; a read, so nothing is logged or replicated |
| `SINTERSTORE destination key [key ...]` | Store the intersection of several sets at `destination` and return the number of members stored; only members present in every input set are stored; the destination is overwritten whatever it held and its TTL is cleared, it may be one of the inputs, and an empty result deletes it; a missing key counts as an empty set; a store that reproduces the destination exactly changes nothing, so it is not logged, not replicated, and does not invalidate a `WATCH` |
| `SINTERCARD numkeys key [key ...] [LIMIT limit]` | Cardinality of the intersection of several sets, without returning the members; `LIMIT limit` stops counting as soon as the cardinality reaches `limit` (`0`, the default, means no limit, and a negative limit is an error); a missing key counts as an empty set, so one missing input makes the answer `0`; a read, so nothing is logged or replicated |
| `SUNION key [key ...]` | Members present in any of the input sets, each once, in first-seen order (each input's members in its insertion order, skipping members an earlier input already contributed); a missing key counts as an empty set; a read, so nothing is logged or replicated |
| `SUNIONSTORE destination key [key ...]` | Store the union of several sets at `destination` and return the number of members stored; the destination is overwritten whatever it held and its TTL is cleared, it may be one of the inputs, and an empty result deletes it; a missing key counts as an empty set; a store that reproduces the destination exactly changes nothing, so it is not logged, not replicated, and does not invalidate a `WATCH` |
| `SMOVE source destination member` | Move `member` from the set at `source` to the set at `destination`, creating the destination when missing, and return `1`; `0` when the source is missing or does not hold the member, and then the destination is not created; a member the destination already holds still leaves the source and answers `1`; emptying the source deletes it, and both keys keep their TTLs; a same-key move of a present member answers `1` but changes nothing, so it is not logged, not replicated, and does not invalidate a `WATCH` |
| `PFADD key element [element ...]` | Add elements to the HyperLogLog at `key`, creating it when missing; returns `1` when a register changed, `0` when every element hashed into a register that already held at least that value; a plain string key is an error (`WRONGTYPE Key is not a valid HyperLogLog string value.`), as is any non-string key; preserves the TTL |
| `PFCOUNT key [key ...]` | Estimate the cardinality of the union of the HyperLogLogs at `key` (or several keys, merged register-wise); a missing key counts as empty (`0` for no keys at all); a plain string or non-string key is an error, as for `PFADD` |
| `PFMERGE destkey sourcekey [sourcekey ...]` | Merge the HyperLogLogs at `sourcekey` into `destkey` (registers merged by maximum), creating it when missing and overwriting it when it exists (its TTL is cleared); a missing source counts as empty, so merging only missing sources creates an empty HyperLogLog; sources are never modified, and the destination may itself be a source; a plain string or non-string key at either end is an error, as for `PFADD`; a merge that reproduces the destination exactly changes nothing, so it is not logged, not replicated, and does not invalidate a `WATCH` |
| `GEOADD key [NX \| XX] [CH] longitude latitude member [longitude latitude member ...]` | Add members at coordinates, stored as a sorted set whose scores are 52-bit geohashes (longitude in [-180, 180], latitude in [-85.05112878, 85.05112878]); returns the number of newly added members (moving an existing member answers `0`); `NX` only adds new members, `XX` only updates existing ones, `CH` counts changed members (added plus updated) instead of only new ones, and `NX` with `XX` is an error; every coordinate is parsed and range-checked before any member is added, so a bad triple adds nothing; a re-add at the same coordinates is a no-op, so it is not logged, not replicated, and does not invalidate a `WATCH`; preserves the TTL |
| `GEODIST key member1 member2 [m \| km \| ft \| mi]` | Haversine distance between two members in metres by default (or the named unit), as a bulk string with four decimals (`166274.1516` for Palermo/Catania, as in real Redis); the members' geohash scores are decoded back to the centres of their geohash cells, as in Redis; `nil` when the key or a member is missing; a member of a plain sorted set decodes whatever score it holds, as in Redis |
| `GEOPOS key member [member ...]` | The position of each member as a `[longitude, latitude]` array, each coordinate a bulk string with `%.17g` precision (the centres of their geohash cells, as in Redis); a missing member — or one whose score does not decode as a geohash (NaN, negative, 2^64 or more, or exactly 0) — answers a null array, and a missing key answers one null array per member; a member of a plain sorted set decodes whatever score it holds, as in Redis |
| `GEOHASH key member [member ...]` | The 11-character base32 geohash string of each member's position (`sqc8b49rny0` for Palermo, `sqdtr74hyu0` for Catania, as in real Redis); the score is decoded to the centre of its geohash cell and re-encoded over the standard ranges (longitude [-180, 180], latitude [-90, 90]), because the stored hash uses latitude [-85.05112878, 85.05112878] instead, and the last character is always `0` (52 bits cannot fill the 55 an 11-character string holds); `nil` for a missing member or one whose score does not decode, and a missing key answers one `nil` per member |
| `GEOSEARCH key <FROMMEMBER member \| FROMLONLAT longitude latitude> <BYRADIUS radius <m \| km \| ft \| mi> \| BYBOX width height <m \| km \| ft \| mi>> [ASC \| DESC] [COUNT count [ANY]] [WITHCOORD] [WITHDIST] [WITHHASH]` | The members inside the circle or the box around the centre (the box is `width` east-west by `height` north-south, each converted to degrees at the centre's latitude); distances are haversine over the decoded cell centres, as in Redis, and since 0.93.0 the search prunes by geohash cell, as in Redis: it scans only the score ranges of the cells covering the shape (the 3x3 neighbourhood of the centre cell at the finest step whose cells are at least as wide as the shape's half-extents, plus the overflow scores at or above 2^52 when the shape reaches longitude 180 or latitude 85.05112878), so a small search over a large set costs O(log N + hits) instead of O(N); a shape too large for any cell cover falls back to the full scan. The scan still pre-filters on the shape's latitude/longitude bounding box (computed once per search), so a member outside the box skips the haversine; a circle's box is a superset of the circle, bounded in longitude at the latitude nearest the pole the circle reaches, and a box search's box is the test itself, so the results are unchanged. `ASC` / `DESC` sort by distance (nearest-first is also the default when neither is given; Redis leaves the order unspecified without them), `COUNT` limits the hits (without `ANY` it sorts first, with `ANY` it takes the first N in (score, member) order), `WITHDIST` adds the distance in the shape's unit as a `%.4f` bulk string, `WITHHASH` adds the 52-bit geohash score as an integer, `WITHCOORD` adds the `[longitude, latitude]` cell centre, in that order after the member; a missing key answers an empty array, a missing `FROMMEMBER` member is an error (`could not decode requested zset member`), and members whose scores do not decode as geohashes are skipped |
| `GEOSEARCHSTORE destination source <FROMMEMBER member \| FROMLONLAT longitude latitude> <BYRADIUS radius <m \| km \| ft \| mi> \| BYBOX width height <m \| km \| ft \| mi>> [ASC \| DESC] [COUNT count [ANY]] [STOREDIST]` | The same search as `GEOSEARCH`, stored at the destination as a sorted set instead of returned: the hits keep their 52-bit geohash scores, or with `STOREDIST` their distances in the shape's unit, and the command answers the number of members stored. The destination is overwritten whatever it held and its TTL is cleared, an empty result deletes it, and the destination may be the source key itself; the `WITH*` options are not accepted here, as in Redis |
| `GEORADIUS key longitude latitude radius <m \| km \| ft \| mi> [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count [ANY]] [ASC \| DESC] [STORE key \| STOREDIST key]`, `GEORADIUSBYMEMBER key member radius <m \| km \| ft \| mi> [same options]` | The legacy radius search, as in Redis: the same search as `GEOSEARCH` with a positional centre (`GEORADIUSBYMEMBER` takes the centre from a member), plus `STORE` (stores the hits at the destination with their geohash scores) and `STOREDIST` (stores them with their distances in the radius unit as scores) — either overwrites the destination whatever it held and clears its TTL, an empty result deletes it, and the destination may be the source key itself; `STORE` / `STOREDIST` answer the number of members stored and cannot be combined with the `WITH*` options |
| `GEORADIUS_RO key longitude latitude radius <m \| km \| ft \| mi> [WITHCOORD] [WITHDIST] [WITHHASH] [COUNT count [ANY]] [ASC \| DESC]`, `GEORADIUSBYMEMBER_RO key member radius <m \| km \| ft \| mi> [same options]` | The read-only variants of the legacy radius search, as in Redis: exactly the same search as `GEORADIUS` / `GEORADIUSBYMEMBER` — same positional centre, same `WITH*` options, `COUNT [ANY]`, and `ASC` / `DESC` — but `STORE` and `STOREDIST` are refused with an error, so the commands never write, never log to the AOF, and never replicate, and are safe to run on a replica |
| `HSET key field value [field value ...]` | Set fields; returns number of new fields (updates return `0` for that field) |
| `HMSET key field value [field value ...]` | Deprecated twin of `HSET` (deprecated since Redis 4.0): sets fields the same way — creating the key, updating in place, a repeated field's last value winning, the key's TTL kept, an overwritten field's own expiry cleared — but answers `OK` instead of the new-field count; a dangling field with no value is a syntax error, and nothing is written; a write, so it is AOF-logged and replicated under its own name |
| `MULTI`, `EXEC`, `DISCARD` | Transactions: `MULTI` queues commands (`+QUEUED` per command, nested `MULTI` is an error), `EXEC` runs the queue in order and returns one reply per command (an error inside the transaction takes its place in the array and the rest still run), `DISCARD` drops the queue; `EXEC`/`DISCARD` without `MULTI` are errors. Queued writes are invisible to other clients until `EXEC` runs, and the commands `EXEC` runs are AOF-logged and replicated individually, never `MULTI`/`EXEC` themselves |
| `WATCH key [key ...]`, `UNWATCH` | Optimistic locking for `MULTI`/`EXEC`: `WATCH` records the version each key has right now (0 when it does not exist); if any watched key is created, modified, deleted, expired, or flushed away before `EXEC`, `EXEC` aborts with a nil array and the queue never runs. `UNWATCH` clears the watch set, as do `EXEC` and `DISCARD`; `WATCH` inside `MULTI` is an error, while `UNWATCH` inside `MULTI` queues and runs at `EXEC`, as in real Redis. A write that changes nothing (SADD of a member already present, HSET of an identical value) does not invalidate a watch. A watched key that did not exist, was created and deleted again before `EXEC`, still aborts: the deletion leaves a tombstone version behind (the last 1024 deleted keys are remembered), so the round trip reads as a change |
| `HGET key field` | Field value (`nil` when missing) |
| `HDEL key field [field ...]` | Delete fields; returns number removed; emptying the hash deletes the key |
| `HEXISTS key field` | `1` if the field exists, `0` if not |
| `HLEN key` | Number of fields (`0` when missing) |
| `HSTRLEN key field` | Length of a field's value (`0` when the key or the field is missing, or the value is empty); a read, so nothing is logged or replicated |
| `HGETALL key` | Flat `[field, value, ...]` array in insertion order |
| `HMGET key field [field ...]` | Field values in order (`nil` for a missing field or key) |
| `HSETNX key field value` | Set only when the field does not exist; returns `1` when set, `0` when the field already exists |
| `HINCRBY key field increment` | Add to a field's integer value, creating the field and the key when missing; returns the new value; preserves the TTL; a zero increment on an existing field changes nothing and is not logged |
| `HKEYS key` | All field names (insertion order; empty array when missing) |
| `HVALS key` | All field values (insertion order; empty array when missing) |
| `HRANDFIELD key [count [WITHVALUES]]` | Random field(s): bare answers one field (`nil` when missing), a positive `count` answers that many distinct fields (the whole hash when `count` is larger), a negative `count` answers `-count` fields sampled with replacement, and `0` an empty array; `WITHVALUES` (only after a count) interleaves each field's value, the flat `[field, value, ...]` layout `HGETALL` returns; expired fields are never picked; a read, so nothing is logged or replicated |
| `HINCRBYFLOAT key field increment` | Add to a field's float value, creating the field and the key when missing; returns the new value; preserves the TTL; a non-float field is an error, an increment that would produce a non-finite result is an error, and a zero increment on an existing field changes nothing and is not logged |
| `HSCAN key cursor [MATCH pattern] [COUNT n]` | Cursor-based iteration over a hash's fields: start at cursor `0`, repeat with the returned cursor until it comes back `0`; each call returns the next cursor and a flat `[field, value, ...]` array of matching pairs; `MATCH` filters field names with the same glob as `KEYS`, `COUNT` (default 10) is a hint for how many matching pairs to return per call |
| `HEXPIRE key seconds [NX \| XX \| GT \| LT] FIELDS numfields field [field ...]`, `HPEXPIRE key ms [NX \| XX \| GT \| LT] FIELDS numfields field [field ...]` | Set a per-field expiry on one or more hash fields (seconds / milliseconds from now), with the `NX` / `XX` / `GT` / `LT` conditions (a field with no expiry counts as an infinite TTL for `GT` / `LT`); one integer reply per field: `1` the expiry was set, `0` the condition was not met, `-2` the key or the field does not exist, `2` the field was deleted at once (a zero TTL); a negative TTL is an error; overwriting a field with `HSET` clears its expiry, while `HINCRBY` / `HINCRBYFLOAT` keep it |
| `HEXPIREAT key seconds [NX \| XX \| GT \| LT] FIELDS numfields field [field ...]`, `HPEXPIREAT key ms [NX \| XX \| GT \| LT] FIELDS numfields field [field ...]` | The same per-field expiry, as an absolute Unix time (seconds / milliseconds); an absolute time already past deletes the field at once and answers `2` per field, with the same per-field replies and conditions as `HEXPIRE` |
| `HTTL key FIELDS numfields field [field ...]`, `HPTTL key FIELDS numfields field [field ...]` | Remaining TTL of one or more hash fields, in seconds / milliseconds; one integer reply per field: `-1` the field has no expiry, `-2` the key or the field does not exist |
| `HPERSIST key FIELDS numfields field [field ...]` | Remove the expiry from one or more hash fields; one integer reply per field: `1` an expiry was removed, `-1` the field had none, `-2` the key or the field does not exist |
| `XADD key [MAXLEN [~] threshold [KEEPREF \| DELREF \| ACKED]] id field value [field value ...]` | Append one entry to a stream, creating it when missing; the ID is `*` (auto: the current ms, sequence 0, or one past the top ID when the ms is not ahead of it), `ms-seq` (explicit), or `ms-*` / `ms-` (partial: the ms given, the sequence auto-filled); answers the new ID as a bulk string. An ID equal to or smaller than the top ID is an error, as is `0-0` and a malformed ID; `MAXLEN` trims the oldest entries until at most `threshold` remain (`~` trims exactly the same way), and trimming the last entry deletes the key. The optional ref option after the threshold says how the trim treats entries still pending in a consumer group's list, as in `XTRIM`: `KEEPREF` (the default) leaves them pending, `DELREF` drops them from every pending list as they are trimmed, `ACKED` trims only entries no group still holds pending, stopping at the first pending entry; a second ref option is a syntax error. Preserves the TTL, invalidates a `WATCH`, and is AOF-logged with the resolved ID (so a replay reproduces the exact entries) and replicated; a replica re-resolves `*` itself, so the entry order and contents match there but the ms part of an auto ID can differ. The entries are read back with `XRANGE` / `XREVRANGE` / `XLEN` / `XREAD` below |
| `XTRIM key MAXLEN [~ \| =] threshold [KEEPREF \| DELREF \| ACKED]` | Trim the oldest entries of a stream until at most `threshold` remain, and answer how many entries were removed. The highest ID trimmed away becomes the stream's `max-deleted-entry-id` (visible through `XINFO STREAM`); trimming to `0` deletes the key, as `MAXLEN 0` on `XADD` does; the key's TTL is preserved when it survives, and a trim that removes nothing changes nothing, so it is not logged and does not invalidate a `WATCH`. Trimmed entries stay in the consumer groups' pending lists by default (`KEEPREF`); `DELREF` drops them from every pending list as they are trimmed, and `ACKED` trims only entries no group still holds pending, stopping at the first pending entry. `MINID threshold` trims the same way but by ID instead of length: every entry with an ID below `threshold` goes (a bare ms means `ms-0`, so `MINID 3000` trims everything below `3000-0`), with the same `~` / `=` prefix and the same three ref options. A real trim is AOF-logged and replicated, invalidates a `WATCH`, and survives a restart through the AOF and RDB snapshots (the snapshot carries the entries that remain) |
| `XDEL key id [id ...]` | Delete entries from a stream by ID, answering how many were deleted; a repeated ID counts once, and an ID that is not in the stream counts for nothing. IDs are `ms-seq`, a bare ms (the whole millisecond: `ms-0`), `-` (`0-0`) or `+` (the maximum ID), as in `XRANGE`'s bounds; `>` is not a stream ID and is an error, as in Redis. A missing key deletes nothing. Deleted entries stay in the consumer groups' pending lists, as in Redis, so `XPENDING` still reports them and a later `XAUTOCLAIM` sweep reports them as deleted; the highest ID deleted becomes the stream's `max-deleted-entry-id`, as `XINFO STREAM` reports it. Deleting the last entry leaves an empty stream behind, as in Redis — the key survives, with its top ID and groups intact, so a later `XADD` keeps sequencing from the same top ID. A real delete is AOF-logged and replicated, invalidates a `WATCH`, and survives a restart through the AOF and RDB snapshots |
| `XRANGE key start end [COUNT count]` | The entries whose IDs fall in `[start, end]` inclusive, in ID order, each as `[id, [field, value, ...]]`; bounds are `-` (the minimum ID), `+` (the maximum ID), `ms` (the whole millisecond: `ms-0` as a start bound, `ms-MAX` as an end bound) or `ms-seq`; `COUNT` limits the entries returned (`0` returns none, a negative count is an error). An empty array when the key is missing or the range is empty, including a start above the end. Read-only, so no AOF, RDB, or replication change was needed, and it is safe to run on a replica |
| `XREVRANGE key end start [COUNT count]` | The entries whose IDs fall in `[start, end]` inclusive, in reverse ID order (highest first), each as `[id, [field, value, ...]]`; the bounds are given end-first, as in Redis, and parsed the same way as `XRANGE`'s (`-` / `+` / `ms` / `ms-seq`, a bare ms covering the whole millisecond); `COUNT` takes the highest IDs first (`0` returns none, a negative count is an error). An empty array when the key is missing or the range is empty, including a start above the end. Read-only, so no AOF, RDB, or replication change was needed, and it is safe to run on a replica |
| `XLEN key` | Number of entries in a stream (`0` when missing); read-only |
| `XREAD [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]` | The entries after each ID, one `[key, [[id, [field, value, ...]], ...]]` element per stream that has any (streams with nothing new are left out); IDs are `ms-seq`, a bare `ms` (the whole millisecond: entries after `ms-0`), or `$` (the stream's top ID at read time, resolved once, so only entries added after the read qualify); `>` is an error (it needs `XREADGROUP`, below). `COUNT` limits the entries per stream; `BLOCK` waits for new entries instead of answering at once — an empty array when there is nothing and no `BLOCK`, a nil array when a `BLOCK` times out, `BLOCK 0` waits forever. A blocked client parks with no lock held (the loop re-checks it every iteration, so it wakes within one iteration of the `XADD` that releases it, and a disconnect while parked drops the request) and sends nothing more until its read is answered, so its `EPOLLIN` interest is dropped while it waits. `BLOCK` is refused inside `MULTI`/`EXEC`; a plain `XREAD` queues and runs at `EXEC`. Read-only, so no AOF, RDB, or replication change was needed, and it is safe to run on a replica |
| `XGROUP CREATE key group id [MKSTREAM]` | Create a consumer group on a stream, starting at `id`: `$` (the top ID at creation, so only entries added later are delivered), `0` (from the beginning) or an explicit `ms-seq`; `MKSTREAM` creates the stream empty when it is missing. An existing group name is a `BUSYGROUP` error, a missing stream without `MKSTREAM` is an error. A real write, so it is AOF-logged and replicated, invalidates a `WATCH`, and survives a restart through the AOF and, since 0.71.0, through RDB snapshots too |
| `XGROUP SETID key group id [ENTRIESREAD entries-read]` | Move an existing consumer group's last-delivered ID to `id`: `$` (the stream's top ID) or an explicit `ms-seq`, so the next `>` read delivers the entries after it — entries already delivered are delivered again. The group's pending list is untouched, so entries already delivered stay pending for their consumers. The optional `ENTRIESREAD` sets the group's entries-read counter (a non-negative integer) as well; without it the counter is unchanged, and a group that never read still reports nil. A missing key or group is a `NOGROUP` error. A real write, so it is AOF-logged and replicated, invalidates a `WATCH`, and survives a restart through the AOF and RDB snapshots; a set that changes neither the ID nor the counter changes nothing, so it is not logged and does not invalidate a `WATCH`. |
| `XGROUP DESTROY key group` | Drop a whole consumer group — its cursor, its consumers, and its pending list — and answer `1`, or `0` when there was no such group. The stream and its entries survive, and the group name can be created again. A missing key is a `NOGROUP` error. A real destroy is AOF-logged and replicated, invalidates a `WATCH`, and survives a restart through the AOF and RDB snapshots (the snapshot simply carries no group); destroying a group that does not exist changes nothing, so it is not logged and does not invalidate a `WATCH` |
| `XGROUP DELCONSUMER key group consumer` | Drop one consumer from a group and, with it, the pending entries it held — as in real Redis those entries become unclaimable, so claim or acknowledge them first — and answer how many pending entries the consumer had (`0` when it had none, or when there was no such consumer). The group, its cursor, the other consumers and their pending entries survive, and the stream is untouched. A missing key or group is a `NOGROUP` error. A real delete is AOF-logged and replicated, invalidates a `WATCH`, and survives a restart through the AOF and RDB snapshots (the snapshot carries the group's consumer list and pending list); deleting a consumer that does not exist changes nothing, so it is not logged and does not invalidate a `WATCH` |
| `XGROUP CREATECONSUMER key group consumer` | Create a consumer on a group before it ever reads — as in real Redis a consumer otherwise comes into being only when it first reads — and answer `1`, or `0` when the consumer already existed. The consumer holds no pending entries until a `>` read delivers some to it. A missing key or group is a `NOGROUP` error. A real create is AOF-logged and replicated, invalidates a `WATCH`, and survives a restart through the AOF and RDB snapshots (the snapshot carries the group's consumer list); creating a consumer that already exists changes nothing, so it is not logged and does not invalidate a `WATCH` |
| `XREADGROUP GROUP group consumer [COUNT count] [BLOCK milliseconds] STREAMS key [key ...] id [id ...]` | Read a stream as a consumer of a group, one `[key, [[id, [field, value, ...]], ...]]` element per stream that has any, as in `XREAD`. `>` delivers the entries after the group's cursor, records them in the group's pending list (PEL) with a delivery count and time, and advances the cursor; an explicit ID returns the group's pending entries for this consumer after that ID, without changing delivery state. `$` is not valid here. `COUNT` limits the entries per stream; `BLOCK` waits for new entries instead of answering at once — an empty array when there is nothing and no `BLOCK`, a nil array when a `BLOCK` times out, `BLOCK 0` waits forever (a blocked client parks with no lock held, as with `XREAD`'s `BLOCK`, and a disconnect while parked drops the request; `BLOCK` is refused inside `MULTI`/`EXEC`). A `>` read that delivers entries is AOF-logged and replicated like a write (an AOF replay re-delivers, so delivery counts go up by one per replay, and a replayed `BLOCK` read answers at once); a read that delivers nothing, or a pending-only read, is not logged. A missing key or group is a `NOGROUP` error |
| `XCLAIM key group consumer min-idle-time id [id ...] [IDLE ms] [TIME ms-unix-time] [RETRYCOUNT count] [FORCE] [JUSTID]` | Take over pending entries of a group for another consumer, usually because the consumer that held them died: an entry is claimed when it has been idle at least `min-idle-time` since its last delivery, or when `FORCE` is given (which also claims entries that are in the stream but not pending at all, creating a PEL entry for them). A claimed entry is moved to this consumer, its delivery time is set to now (or to `IDLE` ms ago, or to the absolute `TIME` given — `IDLE` and `TIME` cannot be combined) and its delivery count is bumped (or set by `RETRYCOUNT`); `JUSTID` answers only the IDs. A repeated ID in one call is claimed once. A real claim is AOF-logged and replicated like a write (an AOF replay re-claims, so delivery counts go up by one per replay). IDs that are not in the stream (trimmed, or never added), are not idle enough, or are not pending (without `FORCE`) are left out of the reply, where Redis answers nil for them. A missing key or group is a `NOGROUP` error |
| `XAUTOCLAIM key group consumer min-idle-time start [COUNT count] [JUSTID]` | Sweep a group's pending list from `start` (the pending entries with an ID at or above it, in ID order), claiming for this consumer the entries idle longer than `min-idle-time` — strictly longer, as in Redis, so an entry idle exactly that long is filtered out — up to `COUNT` of them (default 100, at most `COUNT` * 10 pending entries examined, as in Redis, so a call may claim fewer than `COUNT` when most of what it saw was not idle yet). The reply is `[next-start, claimed, deleted]`: `claimed` is the entries in `XRANGE` form (or only their IDs with `JUSTID`, which also leaves their delivery counts alone), `deleted` is the pending entries whose stream entry is gone (trimmed or `XDEL`ed), dropped from the PEL as they are found, and `next-start` is the first pending entry the sweep did not reach, or `0-0` when it walked to the end of the PEL — pass it back as `start` to continue the scan, and run the scan again from `0-0` later to pick up entries that were not idle yet, since entries skipped before the cursor are not revisited by continuing it. A claimed entry is moved to this consumer, its delivery time set to now and its delivery count bumped (or left alone under `JUSTID`). A real claim, or a dropped deleted entry, is AOF-logged and replicated like a write (an AOF replay re-claims, so delivery counts go up by one per replay, as with `XREADGROUP`). A missing key or group is a `NOGROUP` error |
| `XACK key group id [id ...]` | Drop entries from a group's pending list, answering how many were dropped (`0` for an ID that was not pending). A missing key or group is a `NOGROUP` error. A real change, so it is AOF-logged and replicated when it drops anything |
| `XPENDING key group [start end count [consumer]]` | Inspect a group's pending list: with no range, the summary — how many entries are pending, the lowest and highest pending IDs (`nil` when the list is empty), and a per-consumer count of pending entries; with `start end count` (and optionally one `consumer`), the pending entries in that ID range, each as `[id, consumer, idle-ms, deliveries]`, where `idle-ms` is the milliseconds since the entry was last delivered and `deliveries` is how many times it has been delivered. Bounds are `-` / `+` / `ms` / `ms-seq`, as in `XRANGE`, and `count` must be a positive integer. A missing key or group is a `NOGROUP` error. Read-only, so no AOF, RDB, or replication change was needed, and it is safe to run on a replica |
| `XINFO CONSUMERS key group` | Inspect a group's consumers, one entry per consumer in the order the consumers first read (or were created), each as a flat `[name, pending, idle, inactive]` array — RESP2 has no map type, so maps come back as flat key/value arrays, as in real Redis. `pending` is how many of the group's pending entries the consumer holds, `idle` is the milliseconds since the consumer last attempted to interact (an `XREADGROUP` or `XCLAIM`, whether or not it got anything back), and `inactive` is the milliseconds since it last successfully read (an `XREADGROUP` that delivered entries); a consumer created by `XGROUP CREATECONSUMER` starts with both at its creation time. A missing key or group is a `NOGROUP` error. Read-only, so no AOF, RDB, or replication change was needed, and it is safe to run on a replica. Since RDB format version 6 (0.82.0) the times are carried in snapshots too, so a restored consumer keeps the idle/inactive times it had when saved |
| `XINFO STREAM key` | Inspect a stream: its `length`, `last-generated-id`, `max-deleted-entry-id` (the highest ID a `MAXLEN` trim took away, `0-0` when nothing was trimmed), `entries-added` (every entry ever added, including trimmed ones), `groups` (how many consumer groups it has), and its `first-entry` and `last-entry` (nil when it is empty), each as `[id, [field, value, ...]]`. A missing key is an error (`ERR no such key`), as in real Redis. A stream here is a flat array, not a radix tree, so there are no `radix-tree-keys`/`radix-tree-nodes` fields to report. Read-only, so no AOF, RDB, or replication change was needed, and it is safe to run on a replica |
| `XINFO GROUPS key` | Inspect a stream's consumer groups, one entry per group in creation order, each as a flat `[name, consumers, pending, last-delivered-id, entries-read]` array. `entries-read` is how many new entries the group has read (a pending re-read does not count) and is nil for a group that has never read, as in Redis 7.0. A missing key answers an empty array, as in real Redis. Read-only, so no AOF, RDB, or replication change was needed, and it is safe to run on a replica |
| `ZADD key [NX \| XX] [GT \| LT] [CH] [INCR] score member [score member ...]` | Add members with scores; returns number of newly added members (updating a member's score returns `0` for that member; re-adding a member with its current score changes nothing). `NX` only adds new members, `XX` only updates existing ones, `GT`/`LT` only update when the new score is greater/smaller than the current one (new members are still added), `CH` counts changed members instead of only new ones, `INCR` acts like `ZINCRBY` for a single member and returns the new score (nil when a condition blocks the update). `NX` conflicts with `XX`, `GT` and `LT`; `GT` conflicts with `LT`; `INCR` takes exactly one pair; an increment that yields NaN is an error |
| `ZSCORE key member` | Member's score (`nil` when missing) |
| `ZMSCORE key member [member ...]` | Scores of several members at once, in order (`nil` for a missing member, an array of `nil`s when the key is missing) |
| `ZDIFF numkeys key [key ...] [WITHSCORES]` | Members of the first sorted set that are in none of the other sets, lowest score first; `WITHSCORES` interleaves each score after its member; a missing key counts as an empty set |
| `ZINTER numkeys key [key ...] [WEIGHTS w ...] [AGGREGATE SUM\|MIN\|MAX] [WITHSCORES]` | Members present in every input sorted set, lowest score first; each score is weighted per key and then aggregated (`SUM` by default, or `MIN`/`MAX`); `WITHSCORES` interleaves each score after its member; a missing key counts as an empty set |
| `ZINTERCARD numkeys key [key ...] [LIMIT limit]` | Cardinality of the intersection of several sorted sets, without returning the members; scores play no part; `LIMIT limit` stops counting as soon as the cardinality reaches `limit` (`0`, the default, means no limit, and a negative limit is an error); a missing key counts as an empty set, so one missing input makes the answer `0`; a read, so nothing is logged or replicated |
| `ZUNIONSTORE destination numkeys key [key ...] [WEIGHTS w ...] [AGGREGATE SUM\|MIN\|MAX]` | Store the union of several sorted sets at `destination` and return the number of members stored; each score is weighted per key and then aggregated (`SUM` by default, or `MIN`/`MAX`); the destination is overwritten whatever it held and its TTL is cleared, it may be one of the inputs, and an empty result deletes it; a missing key counts as an empty set |
| `ZINTERSTORE destination numkeys key [key ...] [WEIGHTS w ...] [AGGREGATE SUM\|MIN\|MAX]` | Store the intersection of several sorted sets at `destination` and return the number of members stored; only members present in every input set are stored, each score weighted per key and then aggregated (`SUM` by default, or `MIN`/`MAX`); the destination is overwritten whatever it held and its TTL is cleared, it may be one of the inputs, and an empty result deletes it; a missing key counts as an empty set |
| `ZDIFFSTORE destination numkeys key [key ...]` | Store the difference of several sorted sets at `destination` and return the number of members stored; only members of the first set that are in none of the others are stored, with the scores from the first set (no `WEIGHTS` / `AGGREGATE` / `WITHSCORES` options); the destination is overwritten whatever it held and its TTL is cleared, it may be one of the inputs, and an empty result deletes it; a missing key counts as an empty set |
| `ZCARD key` | Number of members (`0` when missing) |
| `ZRANGE key start stop [WITHSCORES]` | Members in index range, lowest score first; negative indices count from the end, `WITHSCORES` interleaves each score after its member |
| `ZREVRANGE key start stop [WITHSCORES]` | Same range, highest score first |
| `ZRANGEBYSCORE key min max [WITHSCORES] [LIMIT offset count]` | Members whose scores fall in `[min, max]`; bounds may be `-inf`/`+inf` or exclusive with a leading `(` (e.g. `(5`); `LIMIT` skips `offset` matches and returns at most `count` (negative `count` means all); `WITHSCORES` interleaves each score after its member |
| `ZREVRANGEBYSCORE key max min [WITHSCORES] [LIMIT offset count]` | Same range, highest score first; bounds are `max` first, as in Redis, with the same exclusive/inf/`WITHSCORES`/`LIMIT` handling |
| `ZRANGEBYLEX key min max [LIMIT offset count] [REV]` | Members whose names fall in `[min, max]` lexicographically, regardless of score; bounds are `-` (-inf) / `+` (+inf) or inclusive `[x` / exclusive `(x`; `REV` returns them in reverse member order with the bounds given max-first, as in Redis; `LIMIT` skips `offset` matches and returns at most `count` (negative `count` means all) |
| `ZREVRANGEBYLEX key max min [LIMIT offset count]` | Deprecated max-first spelling of `ZRANGEBYLEX ... REV`: members whose names fall in `[min, max]` lexicographically, in reverse member order, with the same `-`/`+`/`[x`/`(x` bounds and `LIMIT` handling; no `REV` token of its own; a read, so nothing is logged or replicated |
| `ZLEXCOUNT key min max` | Number of members whose names fall in `[min, max]` lexicographically, with the same bounds as `ZRANGEBYLEX` but no `REV` — the count does not depend on order; `0` when missing or the range is empty, including a finite min above the max |
| `ZCOUNT key min max` | Number of members whose scores fall in `[min, max]`, with the same bounds as `ZRANGEBYSCORE` (`-inf`/`+inf`, or a leading `(` for an exclusive endpoint); `0` when missing or the range is empty, including a finite min above the max; a read, so nothing is logged or replicated |
| `ZREM key member [member ...]` | Remove members; returns number removed (the key is deleted when the last member is removed) |
| `ZREMRANGEBYSCORE key min max` | Remove the members whose scores fall in `[min, max]`, with the same bounds as `ZRANGEBYSCORE` (`-inf`/`+inf`, or a leading `(` for an exclusive endpoint); returns the number removed, `0` when missing or the range is empty, including a finite min above the max, and the key is deleted when the last member is removed |
| `ZREMRANGEBYRANK key start stop` | Remove the members ranked `[start, stop]` (0-based, negative indices count from the end, as in `ZRANGE`, out-of-range ends clamped); returns the number removed, `0` when missing or the range is empty, and the key is deleted when the last member is removed |
| `ZREMRANGEBYLEX key min max` | Remove the members whose names fall in `[min, max]` lexicographically, with the same bounds as `ZRANGEBYLEX` (`-`/`+` or `[x`/`(x`); returns the number removed, `0` when missing or the range is empty, including a finite min above the max, and the key is deleted when the last member is removed |
| `ZRANK key member` | 0-based rank of a member, lowest score first (`nil` when missing) |
| `ZREVRANK key member` | 0-based rank of a member, highest score first (`nil` when missing) |
| `ZINCRBY key increment member` | Add to a member's score (creating member and key when missing); returns the new score |
| `ZPOPMIN key [count]`, `ZPOPMAX key [count]` | Remove and return the lowest- / highest-scoring member(s) with their scores, flat `[member, score, ...]`; `count` defaults to 1 and must be positive, a count past the end pops the whole set, an empty array when missing, and popping the last member deletes the key |
| `ZMPOP numkeys key [key ...] <MIN \| MAX> [COUNT count]` | Pop `count` (default 1, must be positive) lowest- (`MIN`) or highest-scoring (`MAX`) members from the first non-empty sorted set in the key list, answering `[key, [[member, score], ...]]` with nested pairs (unlike `ZPOPMIN`'s flat array), or `nil` when every key is missing/empty; a count past the end pops the whole set and popping the last member deletes the key; keys are scanned in order, so a wrong-type key met before any non-empty set is a `WRONGTYPE` error and keys after the one popped from are never looked at. |
| `BZMPOP timeout numkeys key [key ...] <MIN \| MAX> [COUNT count]` | Blocking `ZMPOP`, with the same parking, timeout, `COUNT`, wrong-type, and `MULTI` behaviour as `BLMPOP` |
| `BZPOPMIN key [key ...] timeout`, `BZPOPMAX key [key ...] timeout` | Blocking single-element pop of the lowest- (`BZPOPMIN`) or highest-scoring (`BZPOPMAX`) member of the first non-empty sorted set in the key list, answering flat `[key, member, score]`, with the same parking, timeout, wrong-type, and `MULTI` behaviour as `BLPOP` |
| `ZRANDMEMBER key [count [WITHSCORES]]` | A random member (bulk reply, `nil` when missing), or `count` of them as an array; a positive count returns distinct members (at most the whole set), a negative count samples with replacement so members may repeat, `0` returns an empty array, and `WITHSCORES` interleaves each score after its member |
| `ZSCAN key cursor [MATCH pattern] [COUNT n] [WITHSCORES]` | Cursor-based iteration over a sorted set's members, in (score, member) order: start at cursor `0`, repeat with the returned cursor until it comes back `0`; each call returns the next cursor and an array of matching members; `MATCH` filters member names with the same glob as `KEYS`, `COUNT` (default 10) is a hint for how many matching members to return per call, `WITHSCORES` interleaves each score after its member |
| `KEYS pattern` | Glob match (`*` and `?`) |
| `SCAN cursor [MATCH pattern] [COUNT n]` | Cursor-based keyspace iteration: start at cursor `0`, repeat with the returned cursor until it comes back `0`; `MATCH` filters with the same glob as `KEYS`, `COUNT` (default 10) is a hint for how many matching keys to return per call |
| `FLUSHDB [ASYNC \| SYNC]`, `FLUSHALL [ASYNC \| SYNC]` | Delete every key and answer `OK` — cinder has only one database, so the two do the same thing here (in Redis `FLUSHDB` clears the selected database, `FLUSHALL` clears them all). The optional `ASYNC`/`SYNC` token is validated as Redis validates it (anything else, or any further argument, is a syntax error and flushes nothing), but the flush itself is always synchronous: there is no lazy-free thread to hand the old dataset to. A flush counts as a mutation even on an empty dataset, so it is always AOF-logged and replicated under its own name, and it invalidates every `WATCH`, even one on a key that never existed |
| `RANDOMKEY` | One live key chosen uniformly at random, whatever type it holds (`nil` when the dataset is empty); expired keys are never picked — they are purged lazily during the walk, as `KEYS` purges them, so a dataset of only expired keys also answers `nil`. The pick is reservoir sampling over the whole table (one pass, O(n)), so every live key is equally likely however the keys fall across buckets. A read, so nothing is AOF-logged or replicated and no `WATCH` is invalidated by the pick itself |
| `SELECT index` | Switch the connection's logical database, as in Redis — but cinder has only one database, so `0` is the only valid index and answers `OK` without moving anything; any other integer is `ERR DB index is out of range`, exactly as a Redis configured with `databases 1` answers, and a non-integer is the usual not-an-integer error. Nothing is AOF-logged or replicated and no `WATCH` is invalidated. Inside `MULTI` it queues and runs at `EXEC`, so a bad index there is an error element in the `EXEC` array and the rest of the queue still runs |
| `RESET` | Put the connection back to a fresh state and answer `RESET`, as in Redis: any `MULTI` in progress is discarded with its queue and the `WATCH` set is cleared. It runs at once even inside `MULTI` (never `QUEUED`), which is the point of it for a pooled connection handed back mid-transaction. The `AUTH` state drops back to the connect state too (unauthenticated under `--requirepass`), which is what makes `RESET` safe for a pooled connection handed back, and the `CLIENT SETNAME`/`SETINFO` labels drop with it. Client tracking, the `CLIENT NO-EVICT`/`NO-TOUCH` flags, and the `CLIENT REPLY OFF`/`SKIP` state drop with it too, as in Redis — replies come back on, and `+RESET` itself is answered even from reply-off. Redis also drops the selected database and the RESP protocol version; cinder has one database and RESP2 only, so there is nothing else to drop. A wrong-argument `RESET` errors and resets nothing. Never AOF-logged or replicated |
| `AUTH [username] password` | Authenticate the connection, as in Redis. With `--requirepass` set, a connection starts unauthenticated and everything but `AUTH`, `HELLO`, `QUIT`, and `RESET` answers `NOAUTH Authentication required.` — `SYNC`/`PSYNC` included, so a replica authenticates with `--masterauth` before it can sync. There is one user, `default`, whose password is the `--requirepass` value; the compare is constant-time. A wrong password or unknown user is `WRONGPASS`, and a failed re-`AUTH` does not deauthenticate an already-authenticated connection. Without `--requirepass` the default user is nopass: `AUTH default <anything>` answers `OK`, while the one-argument form is Redis's `AUTH <password> called without any password configured...` error. Inside `MULTI` it queues and runs at `EXEC`, so it authenticates only from `EXEC` on. Never AOF-logged or replicated; `INFO` reports `requirepass_enabled` |
| `HELLO [protover [AUTH username password] [SETNAME name]]` | The handshake RESP clients open with, as in Redis: answers the flat key/value array (`server`, `version`, `proto`, `id`, `mode`, `role`, `modules`) RESP2 uses for the map. cinder speaks RESP2 only, so any protover but `2` is `NOPROTO`. An `AUTH` option authenticates the connection (`WRONGPASS` when it does not match); without one, an unauthenticated connection still answers `NOAUTH`. `SETNAME` stores the connection name `CLIENT GETNAME`/`INFO`/`LIST` read back (applied only once the handshake succeeds, so a `NOAUTH`/`WRONGPASS` `HELLO` names nothing; a name with spaces or newlines is refused). Inside `MULTI` it queues and runs at `EXEC` |
| `CLIENT ID`, `CLIENT INFO`, `CLIENT LIST [TYPE normal\|master\|replica\|pubsub] [ID id ...]`, `CLIENT SETNAME name`, `CLIENT GETNAME`, `CLIENT SETINFO lib-name\|lib-ver value`, `CLIENT KILL [ip:port] [ID id] [TYPE normal\|master\|replica\|pubsub] [USER username] [ADDR ip:port] [LADDR ip:port] [SKIPME yes\|no] [MAXAGE seconds]`, `CLIENT PAUSE timeout [WRITE\|ALL]`, `CLIENT UNPAUSE`, `CLIENT TRACKING ON\|OFF [REDIRECT id] [BCAST] [PREFIX prefix ...] [OPTIN] [OPTOUT] [NOLOOP]`, `CLIENT TRACKINGINFO`, `CLIENT GETREDIR`, `CLIENT CACHING YES\|NO`, `CLIENT NO-EVICT ON\|OFF`, `CLIENT NO-TOUCH ON\|OFF`, `CLIENT REPLY ON\|OFF\|SKIP`, `CLIENT UNBLOCK id [TIMEOUT\|ERROR]`, `CLIENT HELP` | Inspect, label, terminate, suspend, silence, unblock, and cache-track connections, as in Redis: `ID` is the connection id `HELLO` also reports; `SETNAME`/`GETNAME` carry the connection name (empty `SETNAME` clears it, `GETNAME` is `nil` when unnamed; names with spaces or newlines are refused, so they can ride unquoted in an info line); `SETINFO` records the client library name/version RESP libraries announce on connect (the only two attributes Redis accepts; an unknown attribute or a value with spaces/newlines is an error, empty clears). `INFO` answers this connection and `LIST` every connection (one per line, `TYPE`/`ID` filters as in Redis; `master` is this node's link to its primary, `replica` a replica connection, `pubsub` matches nothing — there is no pub/sub) in Redis's space-separated `key=value` form, with only the fields cinder really tracks: `id`, `addr`, `laddr`, `fd`, `name`, `age`, `idle`, `flags` (`M` primary link, `S` replica, `B` parked on a blocking command, `x` in `MULTI`, `d` watched key changed, `e` `NO-EVICT`, `t` tracking, `T` `NO-TOUCH`, `r` `REPLY OFF`, `s` `REPLY SKIP` pending, `R` tracking redirect target gone, `N` none), `db=0`, `multi` (queue length, `-1` outside `MULTI`), `qbuf`, `obl`, `events`, `cmd` (last command), `user=default`, `resp=2`, `lib-name`, `lib-ver`, `redir` (the tracking redirect target, `-1` when none) — fields cinder does not track (`argv-mem`, `tot-mem`, pub/sub counters) are omitted rather than invented. Per-client state, so never AOF-logged or replicated; gated by `NOAUTH` on a `--requirepass` server like everything but `AUTH`/`HELLO`/`QUIT`/`RESET`; inside `MULTI` it queues and runs at `EXEC`, so a queued `SETNAME` lands only when the transaction runs. `KILL` terminates connections and answers how many it killed: the old `CLIENT KILL ip:port` form, or filters (`ID`, `TYPE` — `slave` accepted as `replica`, `USER` matching only `default`, the one user there is, `ADDR`/`LADDR` matching the addresses `LIST` prints, `MAXAGE` matching connections older than that many seconds) ANDed together, with `SKIPME` defaulting to `yes` in the filter form so a broad kill spares the caller; `SKIPME no`, or the old form naming its own address, kills the caller too, after its count (or its `EXEC` array) has been flushed, and commands pipelined behind that `KILL` never run. A killed connection drops its `MULTI` queue, `WATCH` set, and any parked blocking request with it, exactly as a disconnect does, and a connection already going away is not counted twice. `PAUSE timeout [WRITE\|ALL]` holds commands from normal clients unexecuted for `timeout` milliseconds (negative is `timeout is negative`, a non-integer is the usual integer error, any other mode is a syntax error), and `UNPAUSE` resumes them early (still `OK` when nothing is paused): `ALL`, the default, holds everything, `WRITE` holds only writes so reads keep answering — the failover shape. A held command is not consumed or counted; it stays at the head of its client's input buffer with everything pipelined behind it in order, and runs as if it had arrived when the pause ends, by timeout or `UNPAUSE`. `CLIENT` itself is exempt, as in Redis, so `UNPAUSE`/`LIST`/`KILL` always get through, and `AUTH`/`HELLO`/`QUIT`/`RESET` are exempt too, so a fresh connection can authenticate and unpause; the replication link and replica connections are exempt, so a primary's stream keeps applying. A second `PAUSE` never shortens a pause already running and `WRITE` never downgrades `ALL` (so `PAUSE 0` does not unpause). `EXEC` is held under `WRITE` so queued writes cannot sneak past, and a write inside `MULTI` is held before it can queue; a `PAUSE` queued in `MULTI` starts at `EXEC`, and the rest of that transaction still runs. Parked blocking commands keep their deadlines during a pause and key expiry keeps running — only command execution is held. `TRACKING ON` is server-assisted client-side caching: in the default mode the keys the connection reads are recorded (misses too, so a cached `nil` is invalidated when the key is created) and when one really changes — written, deleted, expired, evicted, by any connection including a replica's stream; a no-op write changes nothing and invalidates nothing, the same real-change rule `WATCH` uses — the connection is sent `["invalidate", [key, ...]]` and those keys leave its table until it reads them again; a flush sends `["invalidate", nil]`. `BCAST` drops the read table and invalidates every change under one of its `PREFIX`es (no prefix means everything); `OPTIN` records only reads after `CLIENT CACHING YES`, `OPTOUT` records unless `CLIENT CACHING NO` (the flag applies to the next read command); `NOLOOP` keeps the connection's own writes from invalidating its own cache; `REDIRECT id` delivers the messages to another connection (`GETREDIR` reports it, `-1` when none; a target that does not exist is an error, and one that goes away later falls back to delivering to the tracking connection itself, flagged `R` in `INFO`, rather than dropping the invalidation). `TRACKINGINFO` reports `flags`/`redirect`/`prefixes`. Delivery is the one deviation, stated plainly: cinder is RESP2-only with no pub/sub, so there is no `__redis__:invalidate` channel and no RESP3 push type — the message is a plain RESP array on the target connection, sent after the triggering command's reply, and a tracking client must be ready to read it between replies. `NO-TOUCH ON` keeps this connection's accesses from moving keys' LRU/idle stamps (a key it creates still gets its creation stamp, so it is not born idle), for monitoring scans that must not make cold keys look hot. `NO-EVICT ON` records the exemption flag (`e` in `INFO`); Redis exempts the connection from client eviction under `maxmemory-clients`, and cinder evicts no clients, so there is nothing to be exempt from. `RESET` and disconnect drop tracking and both flags. `REPLY ON|OFF|SKIP` controls whether the connection is answered at all, as in Redis: `ON` (the default) answers every command and answers `OK` itself, even when turning replies back on; `OFF` answers nothing — not its own `OK`, not later errors — until `ON`; `SKIP` answers nothing itself and suppresses exactly the next command's reply (a pending `SKIP` suppresses even a following `REPLY ON`'s `OK`, and chained `SKIP`s chain). Commands still run while suppressed — writes land, are AOF-logged, and replicate; only the reply bytes are dropped, decided when the command starts, so a pipelined `REPLY ON` cannot resurrect a suppressed `SET`'s `+OK` behind it, and a suppressed write under `--aof-fsync always` still parks an empty marker in the deferred-reply queue so the `ON` a loader sends as its completion marker cannot overtake the sync. A blocking command started under `OFF`/`SKIP` has its eventual reply suppressed whenever it lands. `RESET` re-enables replies and answers `+RESET` itself, even from `OFF` or a pending `SKIP`, as in Redis. Inside `MULTI`, `REPLY` queues like the rest of the family: the `EXEC` array is one reply, suppressed or not by the state when `EXEC` starts, each queued `REPLY` answers `OK` as an array element, and the state applies from its place in the queue on (a queued `SKIP` is consumed by the next queued command, or by the first command after `EXEC` when queued last) — that element shape is cinder's stated choice where Redis's is unspecified. Tracking invalidations are never suppressed (Redis sends them as RESP3 pushes, which bypass reply suppression; a reply-off cache must not be left silently stale), and neither is the replication stream, which is not a reply. `UNBLOCK id [TIMEOUT|ERROR]` ends another connection's blocking command — the blocking pops/moves and `XREAD`/`XREADGROUP BLOCK`, the blocking commands cinder has (there is no `WAIT` to unblock) — answering it exactly as its own timeout would (nil array, nil bulk for `BLMOVE`/`BRPOPLPUSH`) under `TIMEOUT`, the default, or `-UNBLOCKED client unblocked via CLIENT UNBLOCK` under `ERROR`; it answers `1` when a blocked client was unblocked and `0` when the id names no blocked client (unknown, not blocked, already gone), with the reason validated before the id and a non-integer id the usual integer error, as in Redis. Commands pipelined behind a blocking command wait in that connection's buffer until the block ends — by data, timeout, or `UNBLOCK` — then run in order behind the blocking reply. `CLIENT` is exempt from `PAUSE`, so `UNBLOCK` lands during one. That completes the `CLIENT` family |
| `SORT key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC \| DESC] [ALPHA] [STORE destination]` | The elements of a list, set, or sorted set (by member, not score) in sorted order, as in Redis: numeric ascending by default, with every element — or, with `BY`, every external weight — required to parse as a double (`One or more scores can't be converted into double` otherwise, checked over the whole key before `LIMIT` applies), `ALPHA` for bytewise order, `DESC` for the exact reverse of `ASC`, and equal numeric scores breaking ties by member name so the order is deterministic (Redis leaves equal-score order unspecified). `BY pattern` sorts by the external values the pattern names — the first `*` is replaced by the element, and a `->field` after it reads that field of a hash (`BY user:*->score`); a missing or wrong-type weight counts as `0` numerically and sorts before any present value under `ALPHA`. A `BY` pattern with no `*` (`BY nosort`) skips sorting: a list keeps its order and a sorted set its score order, `DESC` reversing either, while a set stored with `STORE` is forced `ALPHA`, as in Redis, so the stored list is deterministic. Each `GET pattern` answers one value per element in the slice, in pattern order — `#` is the element itself, `GET user:*->name` reads a hash field, and a missing or wrong-type lookup, or a pattern with no `*`, answers `nil`; without `GET` the elements themselves are answered. `LIMIT` skips `offset` elements of the ordered result and returns at most `count` (negative `count` means all the rest, negative `offset` is clamped to `0`). A missing key answers an empty array; a string, hash, or stream key is `WRONGTYPE`. Options may come in any order and the last of a repeated option wins (`GET` accumulates). `STORE` writes the answered values to the destination as a list instead of answering them — overwriting whatever it held, clearing its TTL, deleting it when the slice is empty, a `nil` `GET` stored as an empty string, as in Redis — and answers how many values were stored; the destination may be the source key or a `BY`/`GET` key, since every value is copied out first. Only a real change is a mutation: a `STORE` reproducing the destination list exactly (no TTL to clear), or an empty slice stored to a missing destination, is not AOF-logged or replicated and invalidates no `WATCH`; a plain `SORT` is a read |
| `SORT_RO key [BY pattern] [LIMIT offset count] [GET pattern ...] [ASC \| DESC] [ALPHA]` | The read-only variant of `SORT`, as in Redis: exactly the same sort — `BY`/`GET` patterns with hash fields, `BY nosort`, `LIMIT`, `ASC`/`DESC`, `ALPHA`, the same missing-key, `WRONGTYPE`, and scores errors — but `STORE` is refused (`STORE is not compatible with the read-only variant`), so it never writes, never logs to the AOF, and never replicates, and is safe to run on a replica. The refusal comes after the option list parses, so a malformed `SORT_RO` (a `STORE` with no destination, an unknown option) is the usual syntax error first |
| `DUMP key` | Serialize the value at `key`, whatever type it holds, into a payload `RESTORE` can recreate it from (`nil` when missing), as in Redis. The payload is the snapshot value encoding — a hash field's expiry rides along, the key's TTL does not, `RESTORE` takes its own — with a format-version and CRC64 trailer, hex-encoded: cinder's command arguments are C strings with no lengths, so a raw binary payload would truncate at its first NUL byte in the AOF and on the replication stream, and hex keeps `RESTORE` an ordinary command that logs, replicates, and replays exactly. The trade is that the payload is cinder's own: a Redis `DUMP` payload does not `RESTORE` here, and vice versa. A read, so nothing is logged or replicated and no `WATCH` is invalidated |
| `RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]` | Recreate the value a `DUMP` payload carries at `key` and answer `OK`, as in Redis. `ttl` is in milliseconds, `0` for no expiry, or an absolute Unix time in milliseconds under `ABSTTL` (`0` still means no expiry; an absolute time already past restores a key that is already gone). An existing key without `REPLACE` is `BUSYKEY`, checked before the payload is looked at; with `REPLACE` it is overwritten whatever it held. The payload is parsed into a scratch store and adopted whole only when it parses exactly — counts non-empty where the type cannot be, no duplicates, stream IDs strictly increasing, nothing trailing — so a bad payload (`DUMP payload version or checksum are wrong`, or `Bad data format`) changes nothing, destination included, even with `REPLACE`. A hash field whose expiry already passed is dropped, and a payload whose every field has expired is `Bad data format` rather than an empty hash. `IDLETIME` backdates the idle stamp `OBJECT IDLETIME` reports (the logical LRU clock still stamps the key as just accessed); `FREQ` is refused, as `OBJECT FREQ` is, since cinder evicts by LRU, not LFU. A real restore invalidates a `WATCH` on the key and is AOF-logged and replicated rewritten in canonical form (absolute expiry, `REPLACE`, the payload as given), so a replay or a replica lands on the same expiry instant instead of re-arming a relative TTL. A client payload that reaches the whole-payload parse counts in `INFO stats`' `dump_payload_sanitizations`, adopted or refused as `Bad data format`; one refused before the parse (`BUSYKEY`, malformed hex, a wrong version or checksum, or a `RESTORE` refused on its arguments) counts nothing |
| `MIGRATE host port key destination-db timeout [COPY] [REPLACE] [AUTH password] [AUTH2 user password] [KEYS key [key ...]]` | Move keys to another cinder instance, as in Redis, building on `DUMP`/`RESTORE`: the key argument is one key, or `""` with `KEYS` naming them (duplicates migrate once, missing keys are skipped, and when none exists the answer is `NOKEY` and no connection is made). Each existing key is `RESTORE`d on the destination with its absolute expiry (`ABSTTL`, so the expiry instant survives the move), `REPLACE` only when asked, one key at a time in order, and the source key is deleted only after the destination answers `OK` for it, unless `COPY` keeps it. `AUTH`/`AUTH2` and `SELECT destination-db` are sent first, in that order — a destination started with `--requirepass` accepts the migration when the password matches, a destination without one refuses the `AUTH`, and any db but `0` is refused either way (one database); the payload is cinder's own (see `DUMP`), so the destination has to be a cinder either way. A destination error (`BUSYKEY` without `REPLACE`, say) stops the migration at that key and is reported as `Target instance replied with error: ...`; keys already migrated stay migrated and deleted, the failed key and the ones after it stay here. A connect/read/write failure or an idle timeout (`timeout` bounds each connect, write, and read wait, in milliseconds; `0` waits indefinitely) is `IOERR`, with the same partial-progress rule. Synchronous on the event loop, as in Redis, so the loop stalls for the duration, and migrating to this same server times out because the loop cannot answer itself. The local mutation is exactly the deletions, so it is AOF-logged and replicated rewritten as `DEL` of the keys actually deleted — the AOF and replicas never re-run a `MIGRATE`, a `COPY` migration and a `NOKEY` log nothing, and a real deletion invalidates a `WATCH` on the key |
| `DBSIZE`, `INFO [section ...]` | Admin / introspection. `INFO` filters by section as in Redis (several sections at once, as since Redis 7.0): cinder emits eight sections — `server`, `clients`, `stats`, `keyspace`, `replication`, `commandstats`, `latencystats`, `errorstats` — selected case-insensitively, duplicates collapsed, answered in that order whatever order they were asked in. No argument, `default`, `all`, and `everything` all answer the eight, since cinder has no non-default or module sections for `all`/`everything` to add. A name cinder does not emit — a Redis section it has no counterpart for (`memory`, `persistence`, `cpu`, `cluster`, `sentinel`, `modules`; the other counters Redis files under Stats and Persistence live under Server/Keyspace here), or any other unknown word — is ignored, as Redis ignores a section it does not know, so `INFO bogus` answers an empty bulk string and `INFO server bogus` answers the Server section alone. Read-only, so it is safe to run on a replica. The Clients section is `connected_clients`/`client_recent_max_input_buffer`/`client_recent_max_output_buffer`/`blocked_clients`/`tracking_clients`/`watching_clients`/`total_watching_keys`/`total_blocking_keys`/`total_blocking_keys_on_nokey`/`clients_in_timeout_table` counted live off the connection table, as in Redis: normal clients only — replica connections (counted under Replication as `connected_replicas`) and this node's outbound link to its primary are not clients, and a connection already marked dead awaiting the sweep no longer counts — with `blocked_clients` the subset parked on a blocking command (the `XREAD`/`XREADGROUP BLOCK` and blocking-pop parks `CLIENT INFO`'s `B` flag reports; a command held by `CLIENT PAUSE` does not count) and `tracking_clients` the subset with `CLIENT TRACKING` on in any mode (default, `BCAST`, `OPTIN`/`OPTOUT`, `NOLOOP`, with or without `REDIRECT`; re-issuing `TRACKING ON` still counts the connection once, `TRACKING OFF` and disconnect drop it) and `watching_clients` the subset with a live `WATCH` (a non-empty watch set, however many keys it holds and whether or not a watched key has since changed; re-watching counts the connection once, and `UNWATCH`/`EXEC`/`DISCARD`/`RESET` and disconnect drop it) and `total_watching_keys` the sum of those watch-set sizes over the counted clients (the same key watched by two connections counts twice, as in Redis, whose total is per watched-key entry, not distinct keys; re-watching a key on one connection refreshes its entry rather than adding one) and `total_blocking_keys` the sum of the key counts of the parked blocking commands over the counted clients (the stream count of a parked `XREAD`/`XREADGROUP BLOCK` and the key count of a parked blocking pop — for `BLMOVE`/`BRPOPLPUSH` the one source key, since the destination is written, not waited on; the same key waited on by two connections counts twice, per parked-command entry, not distinct keys) and `total_blocking_keys_on_nokey` the subset of those parked keys that do not exist in the store at the moment `INFO` runs (each parked key checked live with a side-effect-free peek — no keyspace hit/miss counted, no tracking read recorded, nothing purged, an expired key reading as missing — so a key created while a client waits, an existing stream with no new entries or a wrong-type value a blocking pop skips, drops out of this count while staying in `total_blocking_keys`, deleting it puts it back, and the same missing key waited on by two connections counts twice here too) and `clients_in_timeout_table` the subset of the blocked clients whose parked command carries a deadline (a non-zero timeout on a blocking pop/move or a non-zero `BLOCK` on `XREAD`/`XREADGROUP`, as in Redis, whose timeout table holds exactly the clients a timeout will wake; timeout/`BLOCK` 0 waits forever and is not counted, a `BLOCK` so large its deadline would overflow parks with no deadline and is not counted either, and cinder has no `WAIT`, so parked blocking commands are the only entries — a command held by `CLIENT PAUSE` is not one, the pause deadline being the server's, not the client's) and `client_recent_max_input_buffer` the biggest pending input buffer among the counted clients, in Redis's place after `connected_clients` (the `qbuf` `CLIENT INFO`/`LIST` reports per connection: bytes read but not yet executed — a partial command still arriving, a `CLIENT PAUSE`-held command and whatever is pipelined behind it, or commands pipelined behind a parked blocking command; the running command is already consumed and does not count, so an idle server reads 0, a buffer drains out of the max as its command completes, and disconnect drops it with the connection) and `client_recent_max_output_buffer` the biggest pending output buffer among them, in Redis's place after the input buffer (the `obl` `CLIENT INFO`/`LIST` reports per connection: reply bytes composed but not yet written to the socket — a slow reader's undelivered replies, tracking invalidations queued for it, or replies to commands pipelined ahead of the `INFO` request in the same batch; the `INFO` reply itself is not yet queued and does not count, so an idle server reads 0, a buffer drains out of the max as the socket accepts its bytes, and disconnect drops it with the connection; a reply parked in the deferred queue under `--aof-fsync always` is not in `obl` and does not count until the sync releases it into the output buffer). State, not statistics, so `CONFIG RESETSTAT` leaves all ten alone; fields Redis reports that cinder does not track (`maxclients` — cinder sets no client limit) are omitted rather than invented. `INFO`'s Keyspace section carries Redis's keyspace counters: `keyspace_hits`/`keyspace_misses` count the key lookups commands make (a handler's type check plus the operation on the same key is one lookup, as in Redis, not two hash probes; a repeat lookup with the other outcome, like `DEL` of the same key twice, counts both), `expired_keys` counts keys removed because their TTL ran out — lazily on access, by the periodic expiry scan, by a `KEYS`/`RANDOMKEY` walk, or a hash emptied by its last field expiring — and `evicted_keys` counts keys the approximate-LRU `max-entries` eviction dropped. Lookups count while a command runs, a replicated command included; AOF replay, snapshot loads, and a parked blocking command's retries count nothing (its first try already counted). A flush, a `DEL`, and an overwrite are neither expired nor evicted. `CONFIG RESETSTAT` zeroes all four. `INFO` also carries Redis's connection/network counters beside `total_commands_processed`: `total_connections_received` counts sockets `accept()` took off the listener (the outbound replication link is dialed, not received, so it never counts), and `total_net_input_bytes`/`total_net_output_bytes` count bytes actually read from and written to client sockets — normal clients, replica connections, and this node's link to its primary alike, the same set Redis counts; `MIGRATE`'s outbound socket is not a client and counts for neither, as in Redis. The reset zeroes all three too: its own request bytes are counted away with the rest, its `+OK` is the first output bytes after it, and an `INFO` right after reads its own request as the input total, since a reply is counted when written, not when composed. The Stats section is `instantaneous_ops_per_sec`/`instantaneous_input_kbps`/`instantaneous_output_kbps`, then `sync_full`/`sync_partial_ok`/`sync_partial_err`, then `total_error_replies`, then `total_reads_processed`/`total_writes_processed`, then `eventloop_cycles`/`eventloop_duration_sum`/`eventloop_duration_cmd_sum`/`instantaneous_eventloop_cycles_per_sec`/`instantaneous_eventloop_duration_usec`, then `tracking_total_keys`/`tracking_total_items`/`tracking_total_prefixes`, then `unexpected_error_replies`, then `dump_payload_sanitizations`, then `total_net_repl_input_bytes`/`total_net_repl_output_bytes`, then `instantaneous_input_repl_kbps`/`instantaneous_output_repl_kbps`, then `concurrent_connections_peak`, then `rdb_saves`, then `rdb_changes_since_last_save`, then `rdb_last_bgsave_time_sec`, then `rdb_current_bgsave_time_sec`, then `rdb_last_cow_size`, then `rdb_last_load_keys_expired`, then `rdb_last_load_keys_loaded`, then `aof_enabled`, then `aof_rewrite_in_progress`, then `aof_rewrite_scheduled`, then `aof_last_rewrite_time_sec`, then `aof_current_rewrite_time_sec`, then `aof_last_bgrewrite_status`, then `aof_last_write_status`, then `aof_last_cow_size`, then `aof_current_cow_size`. The three instantaneous rates are sampled from `total_commands_processed` and `total_net_input_bytes`/`total_net_output_bytes` over a short window, as in Redis: one sample (time, command count, input bytes, output bytes) is recorded where commands are counted, at most once every 100 ms, into a 16-entry ring (Redis's sampling shape), and a rate is its counter's growth since the oldest sample still inside the last 1.6 s divided by that sample's age, with the current counter as the endpoint, so a burst shows at the next `INFO` — for input that endpoint includes the asking `INFO`'s own request bytes, for output it excludes its reply, counted when written rather than composed, the same boundary the cumulative counters draw. The kbps pair is bytes per second / 1024 with two decimals, as in Redis. The rates read 0 until the window spans 100 ms (at startup, or right after a reset) and decay back to 0 once every sample has aged out, so an idle server reports 0 however busy it was before; whatever the sampled counters count they count (replicated commands and replication-link bytes included, AOF replay not), and `CONFIG RESETSTAT` clears the sample window with the counters. Then the sync counters: full syncs served to a replica connection (`SYNC`, `PSYNC ? -1` asking for one outright, and a `PSYNC` whose partial resync was refused and fell back to a full sync), partial resyncs answered `+CONTINUE` from the backlog, and partial resyncs refused — a `PSYNC` naming a run id other than `?` that is unknown, or an offset no longer (or not yet) in the backlog, or an unparseable offset — each refusal also counting in `sync_full` for the fallback, while `PSYNC ? -1` is an explicit full-sync request, not a refused partial, so it adds to `sync_full` only; counted where `SYNC`/`PSYNC` decide, on the primary serving the sync, so a malformed `SYNC`/`PSYNC` (wrong arity) and one refused at the `NOAUTH` gate serve no sync and count nothing, and `CONFIG RESETSTAT` zeroes all three. `total_error_replies` counts dispatched commands whose reply was a top-level error, counted where errorstats already sees that reply leave dispatch, so it is the sum of the Errorstats section's counts (save an error whose code found that section's table full, which still counts here): a queued command counts at `EXEC`, a replicated command counts on the replica, an unknown command name counts under its `ERR`, and AOF replay never counts; errors answered outside dispatch (the `NOAUTH` gate, `AUTH`'s `WRONGPASS`, `HELLO`'s `NOPROTO`, a blocking client's `UNBLOCKED`), successes, and array replies holding error elements a handler built itself count nothing, and `CONFIG RESETSTAT` zeroes it. Then `total_reads_processed`/`total_writes_processed`: read and write *events* on client sockets, as in Redis, not read/write commands — one per `read()`/`write()` that transferred bytes, over the same socket set as the net byte counters (normal clients, replica connections, and this node's link to its primary; `MIGRATE`'s outbound socket counts for neither), so a pipeline that arrives in one read and is answered in one batch write is one of each however many commands it carries, a command arriving in two chunks is two reads, a reply the socket takes in pieces is a write per piece, and an attempt that transfers nothing (`EAGAIN`, a peer that closed) counts nothing. The asking `INFO`'s own request read is already counted and its reply write is not; `CONFIG RESETSTAT` zeroes both, its own request read counted away and its `+OK` the first write after it, so an `INFO stats` right after reads 1/1 with the sync counters at 0. Then `eventloop_cycles`: turns of the epoll loop, counted where the loop turns — one per `epoll_wait` that returns, timeout turns included, so an idle server still advances it about ten a second (the wait times out every 100 ms for the periodic checks) and a busy one counts a cycle per batch of ready sockets, however many commands the batch carries; a wait interrupted by a signal turns nothing and counts nothing. The asking `INFO`'s own cycle is already counted, since the wait that delivered its request returned before it ran, and `CONFIG RESETSTAT` zeroes it with its own cycle counted away, so an `INFO` right after reads at least 1 — its own cycle — plus any idle timeout turns since the reset, which makes the exact value timing-dependent. Then `eventloop_duration_sum`: the processing time of completed loop cycles in microseconds, as in Redis — a cycle starts where `eventloop_cycles` counts it (`epoll_wait` returning) and closes just before the next `epoll_wait`, so the sum covers handling the events a wait returned, the sweep and periodic work at the end of the turn, and the housekeeping at the top of the next, everything the loop does except block in `epoll_wait`, whose idle time is not processing and counts nothing (an idle stretch advances `eventloop_cycles` while adding only the timeout turns' handling time). A cycle still in progress is not in the sum yet, so the asking `INFO` sees completed cycles only, its own cycle's duration landing when that cycle closes; `CONFIG RESETSTAT` zeroes the sum and restarts the in-progress cycle's clock at the reset, so only the post-reset remainder of that cycle is added when it closes and an `INFO` right after reads that remainder plus any idle turns since. Then `eventloop_duration_cmd_sum`: the command-execution share of that processing time in microseconds, as in Redis — summed where dispatch times each command, the same timing point commandstats uses, so a queued command lands at `EXEC`, a replicated command counts on the replica, and AOF replay counts nothing; commands handled outside dispatch (the per-client family, transaction control, a blocking command's wait) add nothing, the boundary commandstats draws, while an unknown name does run through dispatch and adds its tiny time though it gets no commandstats line. The recorder runs after dispatch, so the asking `INFO` is not in its own reply and lands from the next one on; idle time adds no command execution beyond the asking `INFO`s themselves. `CONFIG RESETSTAT` zeroes it, the reset call's own execution then restarting it, as `CONFIG`'s commandstats line restarts at the reset call, so an `INFO` right after reads only that remainder. Then `instantaneous_eventloop_cycles_per_sec`: the recent cycle rate, sampled from `eventloop_cycles` the same way the command/net rates are sampled from their counters — a 16-entry ring, at most one sample every 100 ms, the rate the counter's growth since the oldest sample still inside the last 1.6 s divided by that sample's age, with the current counter as the endpoint, so the asking `INFO`'s own cycle is in it — but fed where the loop turns rather than where commands are counted, idle timeout turns included, since cycles advance with no command to sample at and Redis samples this counter from its cron for the same reason: an idle server reads its timeout cadence, about ten a second, not 0, and a burst of sequential commands, a cycle each, drives it well above that. It reads 0 until the window spans 100 ms, at startup or right after a reset, and `CONFIG RESETSTAT` clears its ring with the counter, so an `INFO` right after reads 0 unless idle turns since the reset have already spanned the minimum window. Then `instantaneous_eventloop_duration_usec`: the recent average processing time of a loop cycle in microseconds, read off the same ring — each sample also records `eventloop_duration_sum`, and the average is that sum's growth since the oldest sample still inside the last 1.6 s divided by `eventloop_cycles`' growth over the same span, so it is the mean over the completed cycles in the window (both endpoints sit at a cycle's start, the asking `INFO`'s own cycle counted but its duration not yet in the sum, and the offsets cancel). The blocked `epoll_wait` is excluded as it is from the sum, so an idle server averages its timeout turns' handling time, far under the 100 ms wait, and sequential commands average their cycles' handling the same way. It reads 0 until the window spans 100 ms, at startup or right after a reset, and `CONFIG RESETSTAT` clears it with the ring, so an `INFO` right after reads 0 on the same terms as the cycle rate. Then `tracking_total_keys`/`tracking_total_items`/`tracking_total_prefixes`: the size of the `CLIENT TRACKING` table, counted live off the connection table with the same exclusions `tracking_clients` draws (dead, replica, and primary-link connections do not count) — cinder keeps the table per connection, each default-mode connection's recorded read keys and each `BCAST` connection's prefixes deduplicated within the connection, where Redis keeps one table keyed by key and one keyed by prefix with the tracking clients under each, so `tracking_total_keys` is the distinct keys across those lists, `tracking_total_items` the per-connection entries behind them, and `tracking_total_prefixes` the distinct `BCAST` prefixes: a key two connections track is one key and two items, a prefix two connections broadcast on is one prefix, a re-read on one connection adds neither, and a miss records like a hit. `BCAST` connections keep no read table (they invalidate by prefix) and contribute to neither of the first two, as in Redis, and default-mode connections contribute no prefixes; `OPTIN`/`OPTOUT` connections contribute the reads they actually recorded. A `BCAST` connection with no `PREFIX` holds the empty prefix, which counts once however many connections share it. An invalidated key leaves the first two totals until it is re-read, but a prefix survives the invalidations it earns and a flush alike; a connection's entries of either kind go with `TRACKING OFF`, a re-issued `TRACKING ON`, `RESET`, or disconnect, exactly as the table itself moves. State, not statistics, so `CONFIG RESETSTAT` leaves all three alone, as it leaves `tracking_clients`. Then `unexpected_error_replies`: the subset of `total_error_replies` whose error came from a command no client asked this node to run — in Redis, errors from an AOF load or from replication, a streamed command that should have applied cleanly because it succeeded on the primary. Cinder counts the replication half at the same dispatch point `total_error_replies` uses: a dispatched top-level error while a command streamed from the primary is applying (a live write, or a full-sync dump command arriving over the link), so it is always a subset of the total and the two rise together on the replica. A normal client's error — a queued command's at `EXEC`, an unknown name, a `WRONGTYPE` — is expected and counts in the total only; errors answered outside dispatch count in neither; and AOF replay keeps the boundary the total already draws, counting in neither, where Redis also counts its AOF-load errors as unexpected. `CONFIG RESETSTAT` zeroes it with the total. Then `dump_payload_sanitizations`: `DUMP` payloads put through the deep whole-payload validation `RESTORE` already does — parsed strict into a scratch store and adopted only when the parse is exact. Cinder always validates that way, with no `sanitize-dump-payload` config to skip it, but the counter follows Redis's default (`sanitize-dump-payload clients`): only a payload a client asked this node to restore counts, so a `RESTORE` streamed from the primary or replayed from the AOF is validated the same way and counts nothing. A payload that reaches the parse counts whether it is adopted or refused as `Bad data format` — the sanitization ran either way — while one refused before the parse (`BUSYKEY`, checked before the payload is looked at, malformed hex, a wrong version or checksum, or a `RESTORE` refused on its arguments) counts nothing, and `DUMP` itself, which only serializes, counts nothing. A queued `RESTORE` counts at `EXEC`, and a `MIGRATE` destination counts the `RESTORE` it receives as the client request it is. `CONFIG RESETSTAT` zeroes it. Then `total_net_repl_input_bytes`/`total_net_repl_output_bytes`: the replication share of the Server section's net byte counters, counted at the same read/write sites and only for bytes that actually transferred, so each is always a subset of its total. A socket counts while it is a replication socket at the moment of transfer — a replica connection on the primary, or this node's outbound link to its primary; a normal client's bytes count in the totals only, and `MIGRATE`'s outbound socket counts in neither pair. That boundary draws the handshake line: on the primary the `SYNC`/`PSYNC` request (and any `AUTH` ahead of it) is read while the connection is still a normal client, so it is not replication input, while everything written back once it is marked a replica — the `+FULLRESYNC`/`+CONTINUE` line, the full-sync dump or backlog replay, the live stream, and the `+PONG` or read-only error answering a replica's `PING` — is replication output, as is a `PING` read from the replica after that. On the replica the link is a replication socket from creation, so the `AUTH` (when `--masterauth` is set) and `PSYNC` request written on it are replication output and the `+OK`, sync markers, dump, backlog replay, and live stream read back are replication input; replies to streamed commands are discarded and never written, so they add no output. A chained replica counts both sides independently, input on its link to its primary and output to its own replicas. `CONFIG RESETSTAT` zeroes both with the totals. Then `instantaneous_input_repl_kbps`/`instantaneous_output_repl_kbps`: those counters' rates, sampled from them on the same ring and over the same window as the total kbps pair at the top of the section — one sample (time, command count, input bytes, output bytes, repl input bytes, repl output bytes) at most every 100 ms into a 16-entry ring, a rate its counter's growth since the oldest sample still inside the last 1.6 s divided by that sample's age, with the current counter as the endpoint — in the same kilobytes-per-second form (bytes per second / 1024, two decimals). Normal client traffic alone leaves both at 0.00 while it moves the total rates, and the asking `INFO`, a normal client, moves neither endpoint; a primary's streamed writes are its output repl rate and a replica's are its input repl rate, with nothing coming back on either, and a chained replica rates both sides independently. They read 0.00 until the window spans 100 ms and decay back to 0.00 once every sample has aged out, and `CONFIG RESETSTAT` clears the sample window with the counters, so the next `INFO` reads 0.00. Then `concurrent_connections_peak`: the high-water mark of `connected_clients` — normal clients only, replica connections and this node's outbound link to its primary excluded, a connection already marked dead awaiting the sweep no longer counted — updated in the accept loop right after a new connection joins the table, not sampled at `INFO`, so a client that connects and disconnects between two `INFO` calls still moves it, and a connection that later becomes a replica counts at accept, while it is still a normal client, then drops out of `connected_clients` once marked a replica with the peak keeping its count; the outbound link is dialed, not accepted, and never counts. `CONFIG RESETSTAT` resets it to the connected-client count at the reset, as in Redis, not to 0: the clients still connected are the new window's peak until more arrive. Then `rdb_saves`: completed snapshot saves since startup or the last `CONFIG RESETSTAT` — a `SAVE` that wrote `dump.rdb`, or a `BGSAVE` whose worker landed it, counted where the save completes (the worker thread for `BGSAVE`, under the same mutex as the rest of the save status), so a `BGSAVE` still in flight counts nothing yet and a save that fails counts nothing at all; a `BGSAVE` refused while one is in progress and the snapshot a replica receives over the replication link (loaded here, not saved here) count nothing either. `CONFIG RESETSTAT` zeroes it with the other cumulative statistics, while last-save state (`rdb_last_save_time`/`LASTSAVE`) stands; a save already in flight across a reset counts when it lands, in the new window. Then `rdb_changes_since_last_save`: mutating commands propagated (to the AOF and replicas) since the last snapshot that actually landed — one per command that changed state, however many keys it touched, counted where propagation happens (plus `XREADGROUP`'s direct-append delivery path), so reads, no-op writes (a refused `SET NX`, a `DEL` of a missing key), and errors count nothing, a write streamed from a primary counts on the replica, and AOF replay and snapshot load at startup, restoring already-persisted state, count nothing. A `SAVE` clears it; a `BGSAVE` clears only the changes its snapshot held — the dirty count is captured at serialize time and installed by the worker only if the write lands, so writes during the save stay counted after it completes and a failed save clears nothing. It is persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing, as in Redis. Then `rdb_last_bgsave_time_sec`: how long the last `BGSAVE` took, in whole seconds, as in Redis — cinder's span is the serialize on the event loop plus the worker's write, the whole background save — `-1` until a `BGSAVE` finishes in this process, recorded by the worker when it finishes either way (`last_bgsave_status` says whether it landed), so a small snapshot reads `0`. A synchronous `SAVE` is not a background save and does not move it, and neither does the snapshot a replica receives over the replication link. Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `rdb_current_bgsave_time_sec`: how long the background save in flight has been running, in whole seconds, as in Redis — aged from the same pre-serialize start `rdb_last_bgsave_time_sec` will eventually measure, so it covers the worker's write still to come as well as the serialize already done — and `-1` when no `BGSAVE` is in flight, before the first one, after one lands or fails, and across a synchronous `SAVE`, which is never a background save in flight. A `BGSAVE` refused while one is already running starts no new clock; the running save keeps aging from its own start. Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing, and a save in flight across a reset keeps aging. Then `rdb_last_cow_size`: the byte size of the last `BGSAVE`'s copy-on-write memory, as in Redis — cinder does not fork, so the serialized snapshot buffer the worker writes is its counterpart, and this is that buffer's length, installed by the worker when it finishes either way (`last_bgsave_status` says whether it landed), so after a successful `BGSAVE` it is exactly `dump.rdb`'s size. `0` until a `BGSAVE` finishes in this process. A synchronous `SAVE` writes straight to its temp file with no such buffer and does not move it, and neither does the snapshot a replica receives over the replication link. Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `rdb_last_load_keys_expired`: how many keys the snapshot load at startup dropped as already expired, as in Redis — a record whose TTL had passed while the snapshot sat on disk, or a hash left with no field once its fields' expiries had all passed. Set once by that load and never moved again in this process: `0` when there was no snapshot to load, and a `SAVE` or `BGSAVE` is not a load, nor is the AOF replay that follows it, nor the command stream a replica receives over the replication link. Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `rdb_last_load_keys_loaded`: how many keys that same load actually restored, as in Redis — the loader's loaded count, so a key dropped as already expired counts in `rdb_last_load_keys_expired`, never here, and on a malformed snapshot it is the keys restored before the bad record, the same partial load the expired count describes. Set once by that load and never moved again in this process: `0` when there was no snapshot to load, and a `SAVE` or `BGSAVE` is not a load, nor is the AOF replay that follows it (keys it restores or overwrites do not move this), nor the command stream a replica receives over the replication link. Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `aof_enabled`: whether the append-only file is on, as in Redis — always `1` in cinder, whose AOF is opened at startup (a server that cannot open it does not start), with `CONFIG GET appendonly` answering `yes` and `CONFIG SET appendonly` refused, so no setting turns it off; `appendfsync` chooses how it syncs, not whether it exists. Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `aof_rewrite_in_progress`: whether an AOF rewrite is running, as in Redis — always `0` in cinder, which has no AOF rewrite (no `BGREWRITEAOF`; the AOF is only appended to and replayed, and compaction is the snapshot's job), so no rewrite is ever in flight, during a `SAVE` or `BGSAVE` included. Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `aof_rewrite_scheduled`: whether an AOF rewrite is scheduled to run, as in Redis — always `0` in cinder, which has no AOF rewrite to schedule (in Redis a rewrite asked for during a `BGSAVE` waits for it to finish; cinder's `SAVE`/`BGSAVE` schedule no rewrite either). Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `aof_last_rewrite_time_sec`: how long the last AOF rewrite took in whole seconds, as in Redis — always `-1` in cinder, which has no AOF rewrite, so none has ever finished to time (in Redis `-1` stands until the first rewrite completes; a `SAVE` or `BGSAVE` is a snapshot, not a rewrite, and does not move it). Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `aof_current_rewrite_time_sec`: how long the in-flight AOF rewrite has been running in whole seconds, as in Redis — always `-1` in cinder, which has no AOF rewrite, so none is ever in flight to time (in Redis `-1` stands when no rewrite is running; a `SAVE` or `BGSAVE` is a snapshot, not a rewrite, and does not move it). Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `aof_last_bgrewrite_status`: whether the last AOF rewrite succeeded, as in Redis — always `ok` in cinder, which has no AOF rewrite, so none has ever run, let alone failed (in Redis `ok` stands until a rewrite fails, when it reads `err`; a `SAVE` or `BGSAVE` is a snapshot, not a rewrite, and does not move it). Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `aof_last_write_status`: whether the last AOF write succeeded, as in Redis — live state in cinder, unlike the rewrite fields: `ok` while writes and their `fdatasync`s land, `err` from the first failed write or sync until a sync covering every append succeeds again (a failed write's bytes stay staged and are retried, so `err` stands while any append is still unwritten). Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `aof_last_cow_size`: the copy-on-write memory the last AOF rewrite used, in bytes, as in Redis — always `0` in cinder, which has no AOF rewrite, so none has ever run to copy pages (in Redis `0` stands until the first rewrite; a `SAVE` or `BGSAVE` is a snapshot, not a rewrite, and does not move it). Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. Then `aof_current_cow_size`: the copy-on-write memory the in-flight AOF rewrite is using, in bytes, as in Redis — always `0` in cinder, which has no AOF rewrite, so none is ever in flight to copy pages (in Redis `0` stands when no rewrite is running; a `SAVE` or `BGSAVE` is a snapshot, not a rewrite, and does not move it). Persistence state, not a statistic: `CONFIG RESETSTAT` leaves it standing. The Commandstats section is one `cmdstat_<command>:calls=<n>,usec=<n>,usec_per_call=<x.xx>,rejected_calls=<n>,failed_calls=<n>` line per command with recorded calls or rejections, in `COMMAND`-table order, as in Redis: calls, total execution microseconds, and `failed_calls` — of those calls, the ones whose reply was a top-level error, read back from the reply at the same dispatch point errorstats counts it, so a queued command's failure lands at `EXEC`, an unknown name (no line at all) fails nowhere here though errorstats still counts its `ERR`, and a success never increments it — for every command that runs through dispatch — execution only, a queued command counted at `EXEC`, a replicated command counted on the replica, AOF replay never, success or error alike — whether or not `latency-tracking` is on (that switch gates only the `LATENCY HISTOGRAM` buckets, as in Redis). Keyed by the top-level command name only (no `config|get` split), and commands handled outside dispatch (the per-client family, transaction control, a blocking command's wait) and unknown command names get no line, though a blocking command queued in `MULTI` records its single try at `EXEC`. The recorder runs after dispatch, so an `INFO commandstats` reply does not include the `INFO` call asking (it appears from the next one on) and `CONFIG RESETSTAT` restarts `CONFIG`'s own line at the reset call; `CONFIG RESETSTAT` zeroes the section with the histograms. `rejected_calls` counts calls refused before execution at the `NOAUTH` gate (a bare `HELLO` answering `NOAUTH` itself included), recorded at the gate per known command name, so a command only ever refused still gets a line with `calls=0` and `usec_per_call=0.00`, an unknown name refused at the gate gets none, and a rejection adds no calls, microseconds, histogram bucket, or errorstats count; `CONFIG RESETSTAT` zeroes `rejected_calls` and `failed_calls` with the rest of the line. The Errorstats section is one `errorstat_<code>:count=<n>` line per error code seen since the last `CONFIG RESETSTAT`, in code order, as in Redis: the code is the first token of the error reply on the wire (`ERR` for most cinder errors, `BUSYKEY` and `IOERR` where the reply carries those codes), counted at the same dispatch point as commandstats — a top-level error reply counts once, a queued command counts at `EXEC` (its error element was a top-level error in its own dispatch), a replicated command counts on the replica, AOF replay never, and an unknown command name counts under `ERR`, as its reply says, even though it gets no commandstats line. Errors answered outside dispatch (the `NOAUTH` gate, `AUTH`'s `WRONGPASS`, `HELLO`'s `NOPROTO`, a blocking client's `UNBLOCKED`) are not counted, the same boundary commandstats draws; successes count nothing, a code with no errors since the reset has no line, and `CONFIG RESETSTAT` zeroes the section. The Latencystats section is one `latency_percentiles_usec_<command>:p50=<usec>,p99=<usec>,p99.9=<usec>` line per command with histogrammed calls, in `COMMAND`-table order, as in Redis, at the percentiles `latency-tracking-info-percentiles` names (default `50 99 99.9`, exported in the order given, labels normalised so `50.0` labels `p50`): read straight off the per-command latency histograms, so `latency-tracking` gates it — calls made while tracking was off are in Commandstats but in no percentile — a queued command lands at `EXEC`, a replicated command on the replica, AOF replay and `NOAUTH`-rejected calls never, the asking `INFO` appears from the next one on, and `CONFIG RESETSTAT` zeroes it with the histograms. Each percentile is the upper bound of the smallest power-of-two bucket whose cumulative count reaches that percentile's rank — the resolution the histogram actually keeps, as `LATENCY HISTOGRAM` exposes it, not an interpolated value |
| `COMMAND`, `SAVE` | `COMMAND` lists supported commands; `SAVE` writes a snapshot of the dataset to `dump.rdb` and forces the AOF to disk |
| `BGSAVE` | Snapshot the dataset to `dump.rdb` in the background: the event loop serializes the store to memory and a worker thread writes the file, so the server keeps answering commands while it saves; answers `Background saving started`, a second `BGSAVE` while one is in progress is an error, and `INFO` reports `bgsave_in_progress`, `last_bgsave_status`, and `rdb_last_save_time` (epoch seconds of the last successful `SAVE` or `BGSAVE`, `0` until one lands) |
| `LASTSAVE` | Epoch seconds of the last successful `SAVE` or `BGSAVE` (`0` when no save has landed yet in this process) — the same value `INFO` reports as `rdb_last_save_time`; read-only, so it is safe to run on a replica |
| `SYNC` | Ask this server for a full sync: it marks the connection a replica, streams a rebuild of the whole dataset (one command per key, with TTLs), then streams every later write live |
| `PSYNC replid offset` | Ask to resume replication from a stream offset; when the replid matches this server's run id and the offset is still in the replication backlog (the last 1 MB of the write stream by default, `--repl-backlog-size`), the primary answers `+CONTINUE <replid> <offset>` and streams only the missed bytes, otherwise `+FULLRESYNC <replid> <offset>` and a full sync. The run id and backlog survive a clean restart of the primary (written to `repl-backlog` in the data dir on shutdown, reloaded on startup), so a replica reconnecting after one still partial-resyncs; an unclean stop takes a fresh run id and forces a full sync |
| `REPLICAOF host port`, `REPLICAOF NO ONE` | Make this server a replica of `host:port` (PSYNC, then streamed writes, applied and AOF-logged locally); `NO ONE` promotes it to primary: the link drops, the replica state (primary run id and stream offset) is forgotten, the replicated data stays, and the node accepts writes as a primary. Reattaching to the old primary afterwards full-syncs |
| `QUIT`, `SHUTDOWN` | Close connection / stop the server |

## Architecture

```
src/
  server.c   TCP listener, epoll event loop, command dispatch
  store.c    hash table (djb2, chaining, resize at 0.75 load), TTLs,
             strings, lists (circular-buffer lists, O(1) push/pop),
             sets (unordered member arrays, plus a member-to-index
             hash table for O(1) membership),
             hashes (parallel field/value arrays, insertion order,
             plus a field-to-index hash table for O(1) lookup and a
             per-field expiry array for hash field TTLs; since 0.96.0
             the put reports whether the stored state moved, so
             `HSET` looks the field up once instead of twice)
             and sorted sets (skip list ordered by score then
             member, plus a member-to-node hash table for O(1)
             lookup), and HyperLogLogs (a string value with a
             4-byte magic header and 2^14 one-byte registers,
             as in Redis — see `store_pfadd`), and streams
             (append-only entry arrays in ID order, each entry an
             ID plus field/value pairs, with the top ID cached so
             the next auto ID needs no scan)
  resp.c     RESP parser (array + inline commands) and encoders
  aof.c      append-only log: every mutation is a RESP array, replayed on start;
             fsync policy `always` or `everysec`; each append is
             encoded into a staging buffer and the loop writes the
             whole batch to the file in one `write()` once per
             iteration, before waking the flush thread, so a pipeline
             costs one file write instead of one per command; the
             flush thread only claims a sync covers the appends whose
             bytes actually reached the file, and under `always` it
             re-checks for unsynced bytes before sleeping, so a sync
             request consumed while bytes were still staged cannot
             strand a deferred reply. Under `everysec` a
             dedicated flush thread does the once-a-second `fdatasync`
             off the event loop, `SAVE` forces a sync through it (it
             waits until a sync covers every append made before the
             call), a clean shutdown flushes and joins the thread, and
             `INFO` reports `aof_flush_in_progress`,
             `aof_flushes_completed` and `aof_dirty`. Under `always`
             the same thread does every sync and the reply waits for
             it: the append returns a sequence number, the reply is
             parked in a FIFO queue keyed by that number and released
             in order once the sync covers it, and a later reply to
             the same client parks behind it too, so per-client order
             never breaks. The loop wakes the thread once per
             iteration (`aof_kick`), after the read batch is
             processed, so one pipeline coalesces into one sync
             instead of one sync per command; the thread wakes the
             loop back through an eventfd after each sync, and
             `INFO` reports `aof_pending_appends` and
             `aof_deferred_replies`
  rdb.c      RDB-style snapshots: `SAVE` writes the whole dataset (all
             types, TTLs as absolute expiries, hash field TTLs as one
             absolute expiry per field, streams as one record per
             entry with its explicit ID, plus each stream's consumer
             groups with their cursor, consumers, and pending
             entries — and, since format version 6, each consumer's
             last-interaction and last-successful-read times, so a
             restored consumer keeps the idle/inactive times it had
             when saved) to `dump.rdb` in a compact
             binary format, atomically via `dump.rdb.tmp` + rename; the
             snapshot is loaded on startup before the AOF is replayed;
             format version 7, which version 1, 2, 3, 4, 5, and 6 snapshots
             still load from (a version 1 snapshot's hash fields just
             come back without a TTL, a version 3 snapshot's
             streams just come back without their groups, a
             version 4 snapshot's streams come back with
             entries-added equal to the entries the snapshot carries
             and their groups never having read, and a version 5
             snapshot's consumers come back as just seen, at load
             time). Version 7 appends a CRC64 checksum (Jones
             polynomial, as in real Redis) of every byte before it
             after the end marker, verified before any record is
             parsed, so a torn or bit-rotted snapshot is rejected
             wholesale and loads nothing instead of a half-parsed
             dataset — a corrupt snapshot is still only a warning
             at startup, and the AOF replay that follows fills the
             gap;
             `rdb_serialize` renders the same bytes to memory so a
             worker thread can write them for `BGSAVE`
  threadpool.c FIFO job queue with N worker threads (`--threads`); jobs
             touch no shared state unless they take a lock
```

- **Store**: chained hash table, doubling resize, lazy expiry on access plus
  a periodic scan of 20 random buckets per 100 event-loop iterations.
  The same laziness covers hash field TTLs: a field whose expiry
  passed is dropped on the next access to its key (and by the same
  periodic scan), and the key goes when its last field does.
- **Eviction**: Redis-style approximate LRU. When `--max-entries` is set, the
  server samples 5 entries and evicts the least recently used of the sample.
- **Durability**: every mutating command is appended to `appendonly.aof` as a
  RESP array and synced according to `--aof-fsync`: under `always` (the
  default) the flush thread `fdatasync`s after every write and the
  reply is deferred until that sync covers the command's append, so
  no acknowledged write is lost on a crash and the event loop never
  waits on the disk; under `everysec` the thread syncs at most once a
  second, and always syncs on a clean shutdown or `SAVE`. On startup the file is replayed through the
  same dispatcher live clients use, so the log is the dataset. `SAVE`
  additionally writes a snapshot of the whole dataset to `dump.rdb`
  (strings, lists, sets, hashes, sorted sets and streams, with TTLs stored as absolute
  expiries; keys whose TTL already passed are left out), atomically via
  `dump.rdb.tmp`, `fsync`, and rename, so a crash mid-save never leaves
  a torn snapshot. On startup the snapshot is loaded first and the AOF
  is replayed over it — the AOF holds the complete history, so the
  replay reproduces the exact final state either way, and a corrupt
  snapshot is only a warning, never a failed start.
- **Event loop**: one thread, non-blocking sockets, per-client input/output
  buffers. A slow client never blocks other clients. The loop is
  `epoll`-based (level-triggered): the listener and every client fd are
  registered once, and each iteration re-syncs each client's interest
  (`EPOLLOUT` while it has output pending or a replication connect is
  still completing) before `epoll_wait`. Unlike the `poll()` loop it
  replaced, no fd array is allocated per iteration, and the ready set is
  fixed when `epoll_wait` returns, so a client added mid-iteration
  cannot run past the end of the event array. After a client's read
  batch is processed, the loop tries one non-blocking write of that
  client's pending output at once, instead of leaving it for the next
  iteration's `EPOLLOUT` turn — a sequential client otherwise pays a
  whole extra `epoll_wait` plus an interest re-sync per request before
  it sees its reply; a partial write leaves the rest buffered for the
  `EPOLLOUT` branch as before. Accepted client sockets, and the
  outbound replication socket, set `TCP_NODELAY`, as real Redis does,
  so a small reply never waits on Nagle for an ACK. The loop also watches the
  AOF flush thread's wakeup eventfd, so a reply deferred on a sync is
  released as soon as that sync lands, and it drains the deferred-reply
  queue once per iteration as a backstop.
- **Thread pool**: a FIFO job queue with N worker threads (`--threads`,
  default 1, max 32). Commands still run only on the event-loop thread —
  the store is never touched off it, so the single-threaded correctness
  guarantees are unchanged — and the pool exists for work that is safe
  to move. Today that is `BGSAVE`: the loop serializes the store to
  memory (a consistent picture, taken while the loop owns the store),
  then a worker writes those bytes to `dump.rdb.bgsave.tmp`, fsyncs,
  and renames it over `dump.rdb`, while the server keeps answering
  commands. A second `BGSAVE` while one is in progress is rejected
  rather than queued, and `SAVE` racing a `BGSAVE` uses a different
  temp file, so both snapshots stay valid and the last rename wins.
  On shutdown the loop waits for the pool to drain, so a save that
  already started always lands its snapshot. `INFO` reports
  `threads`, `threadpool_jobs_completed`, `bgsave_in_progress`,
  `last_bgsave_status` (`none`/`ok`/`error`) and `last_bgsave_time_ms`.
- **Replication**: a replica connects with `REPLICAOF host port` (non-blocking
  connect, `PSYNC` sent when it completes) and the primary streams a full
  sync — `FLUSHALL` plus one rebuild command per key (`SET` with `PX` for
  TTL'd strings, `RPUSH`/`SADD`/`HSET` for the other types, one `XADD`
  with an explicit ID per stream entry, `PEXPIRE` after
  the rebuild; keys whose TTL already passed are left out, and a hash
  rebuild carries only its live fields, each with an absolute
  `HPEXPIREAT` when it has a field TTL) — followed by
  a `+FULLSYNC` marker. After that, every mutating command the primary
  executes is forwarded verbatim (the raw RESP bytes) to all connected
  replicas. The replica applies streamed commands through the same
  dispatcher live clients use and logs them to its own AOF, so replicated
  data survives a replica restart, and a replica can itself accept `SYNC`
  and forward what it applies, so replicas chain. A replica connection is
  read-only on the primary (only `PING` is accepted); `INFO` reports
  `role:master|replica` and `connected_replicas`. Offsets: the primary
  counts every byte of the live write stream it forwards
  (`master_repl_offset`, under a fresh 40-hex run id per process) and
  reports each replica's offset (`replicaN:ip=...,port=...,offset=...`);
  a replica learns the primary's run id and offset from the `+FULLRESYNC`
  line and counts the stream bytes it applies (`slave_repl_offset`), so a
  caught-up replica's slave offset equals the primary's master offset.
  The primary also keeps a replication backlog — a ring buffer of the
  most recent bytes of the write stream (the last 1 MB by default,
  `--repl-backlog-size`, `0` disables it) — so a `PSYNC` that names the
  primary's run id with an offset still inside the backlog gets a
  partial resync (`+CONTINUE` plus only the missed bytes) instead of
  a full sync; an unknown run id or an offset that has aged out of the
  backlog falls back to `+FULLRESYNC` and a full sync. The run id,
  master offset and backlog bytes are also written to `repl-backlog`
  in the data dir on a clean shutdown and reloaded (then consumed) on
  startup, so a primary restart does not by itself force every
  replica to full-sync; an unclean stop leaves no file, so the next
  start takes a fresh run id and replicas full-sync, and restarting
  with a smaller `--repl-backlog-size` keeps only the newest bytes
  that fit. The replica's
  slave offset is a stream position: it advances for every byte
  received on the replication link, even a command that turns out to
  be a no-op locally, so a later `PSYNC` never replays a command twice.
  **Failover**: `REPLICAOF NO ONE` promotes a replica to primary — the
  link drops, the replica state (primary run id and stream offset) is
  forgotten, and the node keeps the data it replicated and accepts
  writes as a primary; its own run id and stream offset are untouched,
  so replicas chained off it keep working. A promoted node that
  `REPLICAOF`s its old primary again full-syncs, since the stream
  position is gone. A replica that shuts down cleanly also writes its
  stream position to `replication.state` in the data dir, and reloads
  it (consuming the file) on startup, so a clean restart resumes from
  its offset with a partial resync instead of full-syncing; an unclean
  stop leaves no state file, so the next `REPLICAOF` full-syncs rather
  than risk replaying commands from a stale offset.

## Benchmarks

Measured with `tools/bench.py` (one client, 5,000 requests per
operation, pipeline depth 50, mean of 3 runs each), cinder 0.16.0 and
real Redis 8.12.0 back-to-back on the same dev VM. Redis ran with
persistence off (`--save '' --appendonly no`); cinder ran with its
AOF on. The VM is a shared, noisy host, so treat these as
same-ballpark numbers (±20% run to run), not lab precision. The
Redis column is the mean of 9 runs in the 0.13.0 sessions; the cinder
columns are the 0.16.0 means, re-measured for this release.

| Operation | cinder `always` | cinder `everysec` | Redis 8.12.0 |
| --- | ---: | ---: | ---: |
| `SET` | ~12,000 | ~25,000 | ~35,000 |
| `GET` | ~33,000 | ~35,000 | ~34,000 |
| `INCR` | ~15,000 | ~26,000 | ~34,000 |
| `LPUSH` | ~16,000 | ~26,000 | ~35,000 |
| `HSET` | ~15,000 | ~25,000 | ~35,000 |
| `SET` pipelined | ~131,000 | ~127,000 | ~240,000 |
| `GET` pipelined | ~254,000 | ~231,000 | ~228,000 |

Sequential single-client throughput is latency-bound. Re-measured
for 0.84.0 with the same tool (`tools/bench.py`, 5,000 requests per
operation, pipeline depth 50, mean of the runs shown): under
`everysec`, pipelined SET is now ~205k ops/sec (up from ~115k before
the batched-append change, and ~127k in the 0.16.0 table below),
pipelined GET ~223k, sequential SET ~30k, GET ~37k, INCR ~28k,
LPUSH ~31k, HSET ~30k — pipelined SET is now within ~15% of the
~240k real Redis measured in the 0.13.0 session, instead of ~1.4x
behind. The `always` column was not re-measured for 0.84.0: this
VM's `fdatasync` currently costs ~25 ms (measured directly), so
every `always` write waits on the disk and the numbers would measure
the disk, not the code — one sync still covers a whole pipeline batch,
so pipelined SET under `always` costs one ~25 ms sync per 50
commands on this disk (~2.4k ops/sec here, ~131k when the disk was
fast). The 0.16.0 table, kept below, was measured when the disk was
fast.

Re-measured for 0.95.0 with the same tool (`tools/bench.py`, 5,000 requests per
operation, pipeline depth 50, mean of 3 runs each), cinder 0.95.0 under
`everysec` against real Redis 7.0.15 — the version `apt` ships on this VM,
installed for this run; the 8.12.0 column in the table below is from the
0.13.0/0.16.0 sessions and was not re-measured — back-to-back on the same
host, Redis with persistence off (`--save '' --appendonly no`), cinder with
its AOF on:

| Operation | cinder `everysec` | Redis 7.0.15 |
| --- | ---: | ---: |
| `SET` | ~31,000 | ~31,000 |
| `GET` | ~38,000 | ~34,000 |
| `INCR` | ~30,000 | ~35,000 |
| `LPUSH` | ~27,000 | ~39,000 |
| `HSET` | ~24,000 | ~36,000 |
| `SET` pipelined | ~206,000 | ~271,000 |
| `GET` pipelined | ~221,000 | ~206,000 |

Sequential `SET` and `GET` are at parity; `INCR` is ~15% behind, `LPUSH`
~31% and `HSET` ~33% behind; pipelined `SET` is ~24% behind and pipelined
`GET` is at parity. The run-to-run spread was wide (Redis pipelined `GET`
fell to ~103k in one run and ~257k in the other two), so treat these as
same-ballpark numbers on a shared host, not lab precision. The `always`
column was not re-measured for 0.95.0: a sequential write under `always`
still waits on one `fdatasync` per write (~25 ms on this disk, as measured
for 0.84.0), so the numbers would measure the disk, not the code.

Re-measured for 0.96.0 with the same tool (`tools/bench.py`, 5,000 requests per
operation, pipeline depth 50, mean of 6 runs each), cinder 0.96.0 under
`everysec` against the same real Redis 7.0.15 back-to-back on the same
host, after the sequential-latency work in the 0.96.0 roadmap entry
(TCP_NODELAY, the reply written at once after a read batch, and one
field-dict lookup per `HSET` instead of two):

| Operation | cinder `everysec` | Redis 7.0.15 |
| --- | ---: | ---: |
| `SET` | ~20,000 | ~25,000 |
| `GET` | ~25,000 | ~25,000 |
| `INCR` | ~23,000 | ~23,000 |
| `LPUSH` | ~22,000 | ~24,000 |
| `HSET` | ~22,000 | ~23,000 |
| `SET` pipelined | ~163,000 | ~198,000 |
| `GET` pipelined | ~202,000 | ~144,000 |

Sequential `INCR`, `LPUSH` and `HSET` are now within ~7% of Redis on
the mean (they were ~15%, ~31% and ~33% behind at 0.95.0), `GET` is at
parity and `SET` ~18% behind. The pipelined columns swung far more
this session than at 0.95.0 — both servers ranged ~63k–272k across
runs, pipelined `SET` for Redis as well as for cinder — so read the
pipelined means as same-ballpark, not a verdict. The absolute numbers
are lower than the 0.95.0 session for both servers (the host was
busier), so the comparison is in the ratios, not the absolutes.
`SET` still pays one `fdatasync` per write under the `always` policy
— verified with `strace`, 20 sequential SETs cost 21 `fdatasync`s
(the extra one on shutdown), all of them on the flush thread, never
on the event loop — and 2 under `everysec` (one at the first write,
one on shutdown). The `everysec` column moved a little from the
0.13.0 session (~32–35k then, ~25–26k now); the `everysec` path is
unchanged apart from per-iteration housekeeping, so that is host
noise on a shared VM, not a code change.

Re-measured for 0.97.0 with the same tool (`tools/bench.py`, 20,000
requests per operation, pipeline depth 50, mean of 3 runs each),
cinder 0.97.0 under `everysec` against the same real Redis 7.0.15
back-to-back on the same host, after the `SET` lookup work in the
0.97.0 roadmap entry (one hash lookup per plain `SET` instead of
two, and one hash of the key in `store_set_len` instead of two):

| Operation | cinder `everysec` | Redis 7.0.15 |
| --- | ---: | ---: |
| `SET` | ~11,000 | ~13,000 |
| `GET` | ~12,000 | ~14,000 |
| `INCR` | ~10,000 | ~15,000 |
| `LPUSH` | ~11,000 | ~14,000 |
| `HSET` | ~10,000 | ~13,000 |
| `SET` pipelined | ~57,000 | ~88,000 |
| `GET` pipelined | ~85,000 | ~101,000 |

Read this table with care: the host was heavily loaded this
session, so every ratio moved at once — `GET`, `INCR`, `LPUSH` and
`HSET` all read worse than at 0.96.0 even though none of their code
changed, and a 5,000-request re-run of the same tool in the same
session put `SET` anywhere from ~4k to ~12k for both servers. The
table above is the 20,000-request mean, which is steadier, but it
still measures the host as much as the code. The cleaner signal is
a longer `SET`-only run: 50,000 sequential `SET`s of fresh keys,
cinder and Redis interleaved round by round on the same host. Before
the change that run gave cinder ~8.6k vs Redis ~12.0k (a 0.72 ratio,
~28% behind); after it, cinder ~13.2k vs Redis ~11.5k (a 1.15 ratio,
at parity or a little ahead). The lookup removal is real — a plain
`SET` now does one store lookup and one hash — but its effect is
close to the host noise floor on the short bench, so the remaining
sequential gap, if any, is in the per-command costs the change did
not touch (the AOF record encode, the reply formatting, and the
allocations for a new key), not in the store lookup. Reproduce with:

```sh
python3 tools/bench.py --port 7777 --compare-port 7780 --label redis
```

`GEOSEARCH` is not in that table: on a 20,000-member worldwide
set under `everysec`, a 100 km radius search costs ~1.0 ms since
0.90.0 (the bounding-box pre-filter; ~3 ms before it), a 1000 km
radius search ~1.5 ms, and a 200x200 km box ~1.0 ms — medians of
200 pipelined searches each, same host, so the per-search cost is
dominated by the O(N) scan itself, not the haversine.

## Tests

```sh
make test   # builds, then runs tests/smoke.py: 30+ RESP checks, including
            # INCR checks (INCR preserves the key's TTL, the stored value
            # grows across digit boundaries, 99→100 and 999→1000, and
            # INCR on an expired key restarts at the delta), list
            # checks (push/pop both ends, length, range with negative
            # indexes, wrong-type errors, list TTL expiry), set checks
            # (add/dedup, membership, remove, wrong-type errors, set
            # TTL expiry, emptying a set deletes the key, `SMISMEMBER`
            # answering one 1/0 per member in order including a missing
            # key, a duplicate member, and a wrong-type key, and
            # `COMMAND` listing it, and a 100-member
            # set exercising the member dict: dict growth, a duplicate add,
            # removing a middle member and finding the member that swapped
            # into its hole, removing the last member, re-adding a removed
            # member, and the full member list), hash checks
            # (multi-field set, update, get, delete, exists, length,
            # getall in insertion order, wrong-type errors, hash TTL
            # expiry, emptying a hash deletes the key), hash-misc
            # checks (`HMGET` in order with `nil` for missing fields,
            # `HSETNX` setting only a new field, `HINCRBY` on an
            # existing, a new, and a missing key's field, negative
            # and zero increments, a non-integer field and a bad
            # increment, overflow, wrong-type and wrong-argument
            # errors, the TTL surviving an `HINCRBY`, `COMMAND`
            # listing all three, a real `HINCRBY` invalidating a
            # `WATCH` while a zero increment does not, and an
            # `HINCRBY` surviving an AOF restart), hash field TTL
            # checks (`HEXPIRE` / `HPEXPIRE` / `HEXPIREAT` /
            # `HPEXPIREAT` setting expiries and `HTTL` / `HPTTL`
            # reading them back, `-2` for a missing key or field
            # and `-1` for no expiry, wrong-type and wrong-argument
            # errors, the `NX` / `XX` / `GT` / `LT` conditions
            # including a field with no expiry counting as infinite
            # for `GT` / `LT`, a zero TTL and a past absolute time
            # deleting the field at once with reply `2`, lazy
            # expiry hiding expired fields from `HGET` / `HLEN` /
            # `HGETALL` / `HKEYS` / `HEXISTS` / `HTTL` and deleting
            # the key when its last field goes, `HPERSIST` removing
            # an expiry and `-1` when there was none, `HSET`
            # clearing a field's TTL even for an identical value
            # while `HINCRBY` / `HINCRBYFLOAT` keep it, a real
            # `HEXPIRE` invalidating a `WATCH` while a condition
            # not met does not, a field expiring after the `WATCH`
            # aborting the `EXEC`, `COMMAND` listing all seven,
            # an RDB snapshot carrying a field TTL and skipping an
            # expired field, and a replication full sync carrying
            # a field TTL while skipping an expired field, plus a
            # streamed `HEXPIRE` landing on the replica), sorted-set
            # checks (multi-member add, score update, re-add with the
            # same score is a no-op, duplicate member in one call
            # takes the last score, bad-score error applies nothing,
            # wrong-type errors, sorted-set TTL expiry, AOF restart
            # and RDB snapshot and replication full-sync checks for
            # scores), ZADD option checks (`NX`/`XX`/`GT`/`LT`/`CH`/
            # `INCR`, including the conflict errors, nil replies when
            # a condition blocks an `INCR`, `GT`/`LT` comparing the
            # resulting score under `INCR`, and the NaN-result error),
            # and score-range checks (inclusive and exclusive
            # bounds, infinities, WITHSCORES, LIMIT offset/count,
            # reversed bounds, missing key, bad bounds and options),
            # and reversed score-range checks (max-first bounds,
            # exclusive bounds and infinities, WITHSCORES, LIMIT
            # offset/count, ties in reverse member order, missing
            # key, bad bounds and options), and pop/random checks
            # (`ZPOPMIN` / `ZPOPMAX` popping one, several, and past
            # the end, deleting the key when emptied, empty array
            # for a missing key, bad and non-positive counts;
            # `ZRANDMEMBER` single and count forms, distinct and
            # with-replacement sampling, `WITHSCORES` pairing each
            # score with its member, missing key, bad count and
            # option, and wrong-type errors for all three), and
            # `ZSCAN` checks (full iteration in score order, `MATCH`
            # filtering, `COUNT` pagination across three pages,
            # `WITHSCORES` pairing each score with its member, a
            # `COUNT` of 0, a cursor past the end, a missing key,
            # bad cursor and options, a duplicate `WITHSCORES`,
            # and `COMMAND` listing it), and `ZREVRANK` checks
            # (highest member ranks 0, lowest ranks last, `nil`
            # for a missing key or member, wrong-type and
            # wrong-argument errors, and `COMMAND` listing it), and
            # HyperLogLog checks (`PFADD` returning 1 for a new key,
            # 0 for re-adding the same elements and 1 for a new one,
            # small counts coming back exact, duplicates in one call
            # counting once, `PFCOUNT` of a missing key returning 0,
            # a plain string key and a list key both erroring, the
            # TTL surviving a `PFADD`, a 1000-element estimate within
            # 5% and a 1500-element union of two overlapping sets
            # within 5%, a no-op `PFADD` not invalidating a `WATCH`
            # while a changing one does, and `COMMAND` listing
            # both), and `PFMERGE` checks (merging two HyperLogLogs
            # into a new destination counts the union, sources are
            # untouched, a missing source counts as empty and
            # merging only missing sources creates an empty
            # destination, a plain string or list key errors at
            # either end, merging a destination into itself is a
            # no-op that does not invalidate a `WATCH`, overwriting
            # a destination clears its TTL, and `COMMAND` lists
            # it; the HyperLogLog that survives the AOF restart is
            # itself the product of a `PFMERGE`), and GEO checks
            # (`GEOADD` adding two members and answering the count,
            # `GEODIST` in metres, kilometres, feet and miles
            # matching real Redis's Palermo/Catania example
            # (166274.1516 m), the same member answering 0.0000,
            # `nil` for a missing member or key, a bad unit and the
            # wrong argument count, the scores visible through
            # `ZSCORE` as the 52-bit geohashes, a re-add at the same
            # coordinates and a move both answering 0 with the
            # distance changing after the move and coming back exact
            # after moving back, out-of-range and non-numeric
            # coordinates and a bad triple adding nothing,
            # wrong-type errors on a list key, the TTL surviving a
            # `GEOADD`, a no-op `GEOADD` not invalidating a `WATCH`
            # while a move does, `COMMAND` listing both, and the
            # geo set that survives the AOF restart answering the
            # exact distance again), and `GEOADD` option checks
            # (`NX` adding only new members and skipping an
            # existing one without moving it, `XX` updating only
            # existing members and skipping a new one, `CH`
            # counting added plus updated members including a
            # mixed call and answering 0 for a same-coordinates
            # re-add, `NX` with `CH` and `XX` with `CH`, `NX`
            # with `XX` erroring in either order, options alone
            # or with an incomplete triple erroring, a duplicate
            # member in one call keeping the first coordinates,
            # lowercase options, a wrong-type error under `NX`,
            # and a no-op update under `XX` not invalidating a
            # `WATCH`), and `GEOPOS` / `GEOHASH` checks
            # (`GEOPOS` answering the decoded cell centres as
            # `[longitude, latitude]` bulk-string pairs, a null
            # array for a missing member and one null array per
            # member for a missing key; `GEOHASH` answering
            # `sqc8b49rny0` / `sqdtr74hyu0` for Palermo/Catania,
            # as in real Redis, with the last character always
            # `0`, and `nil` for a missing member or key; both
            # decoding whatever score a member of a plain sorted
            # set holds, while a member with a `0` or negative
            # score answers `nil`; wrong-type and wrong-argument
            # errors, and `COMMAND` listing both), and
            # `GEOSEARCH` / `GEOSEARCHSTORE` / `GEORADIUS` /
            # `GEORADIUSBYMEMBER` / `GEORADIUS_RO` /
            # `GEORADIUSBYMEMBER_RO`
            # checks (`GEOSEARCH` by radius and by box around
            # (15, 37), nearest-first by default and with `ASC` /
            # `DESC`, `COUNT` and `COUNT ... ANY` (the `ANY` form
            # takes the first hit in (score, member) order),
            # `WITHDIST` / `WITHHASH` / `WITHCOORD` in that order
            # after the member, `FROMMEMBER` starting from Palermo
            # itself at `0.0000`, a missing member and a missing
            # key, bad options and units, and wrong-type errors;
            # `GEOSEARCHSTORE` storing the hits with geohash scores
            # or distances (`STOREDIST`), by radius, by box, and
            # from a member, `COUNT` limiting to the nearest hit,
            # `WITHDIST` erroring, the destination's TTL cleared on
            # overwrite, an empty result deleting the destination,
            # the destination allowed to be the source key itself,
            # and wrong-type errors; `GEORADIUS` and
            # `GEORADIUSBYMEMBER` answering the
            # same search, and `GEORADIUS ... STORE` / `STOREDIST`
            # storing the hits with geohash scores / distances,
            # an empty result creating nothing, and `STORE` with a
            # `WITH*` option erroring; `GEORADIUS_RO` and
            # `GEORADIUSBYMEMBER_RO` answering the same search
            # with the `WITH*` options, `COUNT` / `COUNT ... ANY`,
            # and `ASC` / `DESC`, while `STORE` and `STOREDIST`
            # are refused and write nothing; `COMMAND` listing
            # all six), and `EXPIRE` / `PEXPIRE` condition checks
            # (`NX` setting only a key with no expiry, `XX` only
            # one that has one, `GT` only a later expiry and `LT`
            # only an earlier one, a key with no expiry counting
            # as infinite so `GT` never accepts it and `LT`
            # always does, a lowercase option, the same conditions
            # on `PEXPIRE`, a missing key answering `0`, a bad
            # option and too many arguments erroring, and a real
            # conditional `EXPIRE` invalidating a `WATCH` while a
            # condition not met does not), and bounding-box pre-filter checks (a
            # worldwide grid plus edge members, with the expected
            # sets computed in the test by haversine: a 100 km
            # circle and its `DESC` form, a 1000 km circle around
            # (0, 80) that must still find the member at (55, 85),
            # a 200x200 km box straddling the antimeridian, a
            # 20020 km circle covering the whole earth, the same
            # high-latitude circle through `GEORADIUS` and through
            # `GEOSEARCHSTORE`), and
            # an AOF
            # restart test (data, a list, a set, a hash, a sorted set,
            # a HyperLogLog and a geo set survive a SHUTDOWN and reload),
            # and everysec-policy checks (INFO
            # reports the policy, the AOF holds the record before any
            # sync, data survives a SIGKILL + restart, unknown policy
            # is a startup error), and RDB snapshot checks (SAVE writes
            # dump.rdb with all six types and a HyperLogLog, a key whose TTL passed
            # before the save is left out, and a restart with the AOF
            # deleted restores every key from the snapshot alone, with
            # a surviving TTL preserved), and RDB checksum checks
            # (the snapshot is format version 7 and its trailing 8
            # bytes are the CRC64 of every byte before them,
            # recomputed independently in the test; flipping one
            # byte inside a stored value makes the restart reject
            # the whole snapshot and load nothing, not the
            # corrupted value; and a hand-built version 6 snapshot
            # with no checksum still loads, then re-saves as
            # version 7), and replication checks
            # (REPLICAOF streams a full sync of all six types and a
            # HyperLogLog with a surviving TTL, skips a key whose TTL passed first, then
            # streams live SET/INCR/DEL/LPUSH/PFADD writes; REPLICAOF NO ONE
            # detaches and later writes stop flowing; a replica restart
            # rebuilds the replicated data from its own AOF), and
            # replication offset checks (the primary's master_repl_offset
            # grows by exactly the bytes of a forwarded command, the
            # replica's slave_repl_offset catches up to it and reports
            # the same run id, INFO lists the replica with its offset,
            # and PSYNC answers +FULLRESYNC with the run id and offset
            # then streams a full sync), and partial resync checks (a
            # replica that shuts down cleanly and restarts resumes from
            # its persisted stream position, replays only the missed
            # writes and keeps a key written directly to it, proving
            # no FLUSHALL ran; with a 128-byte backlog, ten 70-byte
            # writes push the offset out of the backlog, so the
            # reconnect falls back to a full resync and the local-only
            # key is wiped), and failover checks (REPLICAOF NO ONE
            # promotes a replica to primary: INFO reports role:master
            # with no master_host, the replicated data stays, the
            # promoted node accepts writes, the old primary's later
            # writes stop flowing, promoting again is a no-op, and
            # reattaching to the old primary full-syncs, wiping the
            # writes made while promoted), and a concurrent-clients
            # check (64 clients SET/GET at once, exercising the epoll
            # loop with dozens of ready fds in one epoll_wait batch), and
            # background-save checks (`BGSAVE` with `--threads 2` writes
            # `dump.rdb` with all six types, skips a key whose TTL passed,
            # reports `threads:2` and `last_bgsave_status:ok` in `INFO`, a
            # second `BGSAVE` completes after the first, and a restart
            # with the AOF deleted restores every key from the background
            # snapshot alone, with a surviving TTL preserved; `--threads 0`
            # is a startup error), and a benchmark-tool check
            # (`tools/bench.py` runs against a live server, exits 0, and
            # prints one table row per operation, and `INFO` reports
            # version 0.87.0), and `always`-policy checks (a pipeline
            # mixing writes and reads returns its replies in command
            # order, two clients writing at once each get their own
            # +OK, a QUIT sent in the same packet as a SET still
            # returns both +OKs, `INFO` reports
            # `aof_deferred_replies` and `aof_pending_appends`, and a
            # write acknowledged before a SIGKILL is on disk after the
            # restart), and a disconnect-storm check (32 clients
            # pipeline five SETs each and close without reading, so
            # their +OKs are still parked when they go away, and a
            # fresh client reusing a dead client's fd sees only its
            # own replies — no parked reply leaks onto it, the
            # deferred queue drains to empty, and the storm's writes
            # still land), and transaction checks (`EXEC`/`DISCARD`
            # without `MULTI` are errors, nested `MULTI` is an error,
            # queued writes are invisible to a second client until
            # `EXEC` runs, `EXEC` returns one reply per command with
            # an error taking its place in the array and the rest
            # still running, `DISCARD` drops the queue, an empty
            # `EXEC` returns an empty array, a nested array reply
            # comes back nested inside the `EXEC` array, and `COMMAND`
            # lists `MULTI`, `EXEC` and `DISCARD`), and WATCH checks
            # (a clean `EXEC` runs, a `SET`/`DEL`/create/expiry/`FLUSHALL`
            # of a watched key by another client aborts `EXEC` with a
            # nil array and the queued write never runs, `UNWATCH`/`EXEC`/
            # `DISCARD` clear the watch set, `WATCH` inside `MULTI` is
            # an error while `UNWATCH` inside `MULTI` queues and runs
            # at `EXEC`, a no-op `SADD` does not invalidate a watch,
            # and `COMMAND` lists `WATCH` and `UNWATCH`), and string-misc
            # checks (`SETNX` sets only when absent and returns `0`
            # for a key that already exists, even a list; `SETEX`
            # sets the value plus a TTL and rejects a bad TTL;
            # `GETSET` returns the old value and clears the TTL;
            # `APPEND` appends or creates and preserves the TTL;
            # `STRLEN` returns the length, `0` for a missing key,
            # and wrong-type errors for the commands that take one),
            # and string-range checks (`GETRANGE` with negative
            # indexes and out-of-range clamping, empty string for a
            # missing key or an empty range, wrong-type and bad-index
            # errors; `SETRANGE` overwriting, extending, creating a
            # missing key zero-padded, preserving the TTL, an empty
            # value changing nothing and creating nothing, negative
            # and bad offsets; a zero-padded value reads back whole
            # through `GET`/`GETRANGE`/`STRLEN`, `APPEND` appends
            # after the padding, `INCR` on it is not an integer, and
            # the padding survives an AOF restart and an RDB
            # snapshot reload), and string-bit checks (`SETBIT`
            # returns the old bit, creates a missing key zero-padded
            # even for a `0` bit, grows past the end, preserves the
            # TTL, and a no-op set changes nothing; `GETBIT` returns
            # `0` for a missing key or an out-of-range offset;
            # `BITCOUNT` counts the whole value and byte ranges with
            # negative indexes and clamping; bad offsets, bad bit
            # values, wrong-type and wrong-argument errors; `COMMAND`
            # lists all three; and a replication full sync rebuilds
            # bit keys byte-identically, including values ending in a
            # zero byte), and `BITOP` checks (`AND`/`OR`/`XOR`/`NOT`
            # results, a missing source counting as empty, an
            # all-missing result deleting the destination, `NOT` of a
            # missing key, the destination TTL being cleared, the
            # destination also being a source, bad-op and
            # wrong-argument and wrong-type errors, and `COMMAND`
            # listing `BITOP`), and `BITFIELD` checks (`GET` on a
            # missing key reading `0` without creating it, `SET`
            # returning the old value and `GET` reading it back
            # signed and unsigned, `SET` wrapping an out-of-range
            # value, multi-byte fields read as `u16`/`i16`, `#n`
            # offsets addressing the n-th field of the width,
            # `INCRBY` with positive and negative increments, several
            # operations in one call replying in order, `OVERFLOW
            # WRAP`/`SAT`/`FAIL` on `INCRBY` and on `SET`, the policy
            # resetting to `WRAP` on the next call, `i64`/`u63`
            # fields and `u64` rejected, `BITFIELD` preserving the
            # TTL, a syntax error anywhere executing nothing,
            # bad-type/bad-offset/bad-value/wrong-argument/wrong-type
            # errors, the max bit offset, a `BITFIELD` write
            # invalidating a `WATCH` while a no-op write does not,
            # `COMMAND` listing `BITFIELD`, and an AOF restart
            # replaying a `BITFIELD` key), and list-index checks
            # (`LINDEX` reading by positive and negative index,
            # `nil` for a missing key or an out-of-range index;
            # `LSET` setting by positive and negative index,
            # `no such key` and `index out of range` errors, a
            # no-op set changing nothing, and the TTL surviving a
            # set; `LINSERT` inserting `BEFORE`/`AFTER` the first
            # occurrence of a pivot, `0` when the pivot is absent,
            # `-1` when the key is missing, a bad direction error,
            # and wrong-type errors for all three; `COMMAND`
            # listing all three; `LPUSHX` / `RPUSHX` pushing
            # onto an existing list only, `0` and no key created
            # for a missing key; `LTRIM` keeping a middle and a
            # negative range, a whole-list trim changing nothing,
            # an empty range deleting the key, and the TTL
            # surviving a trim; `LMOVE` moving head-to-head and
            # tail-to-tail between lists, emptying the source,
            # `nil` for a missing source, rotating one list when
            # source and destination are the same key, a bad
            # direction error, and wrong-type errors on either
            # key leaving the source untouched; `COMMAND` listing
            # all four), and stream checks (`XADD` with explicit,
            # partial and auto IDs, the equal-or-smaller, `0-0`
            # and malformed-ID errors, wrong-type and
            # wrong-argument errors, `MAXLEN` exact and `~`
            # forms including `MAXLEN 0` deleting the key, the
            # TTL surviving an `XADD`, a real `XADD` invalidating
            # a `WATCH`, `COMMAND` listing it, and an AOF restart,
            # an RDB snapshot and a replication full sync each
            # carrying a stream's entries and top ID, plus a live
            # streamed `XADD` landing on the replica), and `XADD`
            # `MAXLEN` ref options (`KEEPREF` leaving trimmed
            # entries in the pending list while `DELREF` drops
            # them, `ACKED` trimming nothing while every entry is
            # pending and only the acked prefix after one entry is
            # acked, stopping at the next pending entry, and two
            # ref options erroring), and `XTRIM`
            # checks (trimming to a `MAXLEN` and answering the count,
            # the `~` form, the oldest entries going first and the
            # highest trimmed ID becoming the max-deleted-entry-id,
            # a no-op trim changing nothing, trimming to `0`
            # deleting the key, the TTL surviving a trim, a missing
            # key trimming nothing, wrong-type and bad-`MAXLEN`
            # errors, a real trim invalidating a
            # `WATCH` while a no-op trim does not, and `COMMAND`
            # listing it), and `XTRIM` `MINID` / ref-option checks
            # (trimming below an ID, a bare-ms threshold meaning
            # `ms-0`, the `~` and `=` prefixes, a no-op trim,
            # trimming everything deleting the key, a missing key
            # trimming nothing, a bad `MINID` ID, a bad strategy
            # and a bad or conflicting ref option; `KEEPREF`
            # leaving trimmed entries in the pending list while
            # `DELREF` drops them; `ACKED` trimming nothing while
            # every entry is pending, trimming only the acked
            # prefix after one entry is acked, stopping at the
            # next pending entry, and the same stop under `MINID`,
            # until every entry is acked and the stream drains),
            # and `XRANGE` /
            # `XLEN` checks (the full range, a sub-range, bare-ms
            # start and end bounds, an empty and a reversed range,
            # `COUNT` and `COUNT 0`, a missing key reading as empty,
            # wrong-type, bad-bound, bad-count and bad-option errors,
            # and `COMMAND` listing both), and `XREVRANGE` checks
            # (the full range highest-first, a sub-range, bare-ms
            # bounds, an empty range and a start above the end,
            # `COUNT` taking the highest IDs and `COUNT 0`, a
            # missing key reading as empty, wrong-type, bad-bound,
            # bad-count and bad-option errors, and `COMMAND`
            # listing it), and `XREAD` checks
            # (multi-stream reads from `0`, after an ID, and by
            # bare-ms ID; `$` resolving once per call and seeing
            # only entries added after it; per-stream `COUNT`;
            # a missing key and a stream with nothing new left
            # out of the reply; wrong-type, unbalanced-list, `>`,
            # bad-ID, bad-`COUNT`, bad-`BLOCK`, duplicate-`COUNT`,
            # bad-option and no-`STREAMS` errors; `BLOCK` with
            # data already there answering at once, a `BLOCK`
            # timeout answering nil after ~300 ms, a blocked read
            # waking when another client adds an entry after its
            # `$` (`BLOCK 0` too) with the woken client still
            # usable, a disconnect while parked on `BLOCK 0`
            # leaving the server alive, `BLOCK` refused inside
            # `MULTI` while a plain `XREAD` queues and runs at
            # `EXEC`, and `COMMAND` listing it), and consumer-group
            # checks (`XGROUP CREATE` from `0` and `$`, `MKSTREAM`
            # creating the stream, the `BUSYGROUP` error, a missing
            # stream, wrong-type and bad-ID errors, an unknown
            # subcommand; `XGROUP SETID` moving the cursor back so
            # the next `>` read re-delivers, `$` jumping to the top,
            # the pending list untouched, the `NOGROUP`, wrong-type,
            # bad-ID and wrong-argument errors, and a real move
            # invalidating a `WATCH` while a no-op set does not;
            # `XGROUP DESTROY` dropping a group with its consumers
            # and pending list and answering `1`, `0` for a group
            # that does not exist, the stream and its entries
            # surviving, the name creatable again, the `NOGROUP`,
            # wrong-type and wrong-argument errors, and a real
            # destroy invalidating a `WATCH` while destroying a
            # missing group does not; `XREADGROUP` delivering with `>` and
            # re-reading pending entries with an explicit ID, per
            # consumer, `COUNT` limiting a delivery, multi-stream
            # reads, the `NOGROUP`, wrong-type, `$`, bad-ID,
            # `BLOCK`-not-supported, bad-`COUNT` and unbalanced-list
            # errors; `XACK` dropping one, several, and already-acked
            # entries, with the `NOGROUP` and bad-ID errors; and
            # `XPENDING` summaries for two groups and an empty group,
            # the extended form's ID, consumer, non-negative idle
            # time and delivery count, `COUNT` limiting, an empty
            # range, the one-consumer filter, and the `NOGROUP`,
            # wrong-type, bad-ID, bad-`COUNT` and wrong-argument
            # errors, with `COMMAND` listing all four)
```

## Roadmap

- [x] Lists (`LPUSH`/`RPUSH`/`LPOP`/`RPOP`/`LLEN`/`LRANGE`, AOF-persisted, TTLs)
- [x] Sets (`SADD`/`SREM`/`SMEMBERS`/`SISMEMBER`/`SCARD`, AOF-persisted, TTLs)
- [x] Hashes (`HSET`/`HGET`/`HDEL`/`HEXISTS`/`HLEN`/`HGETALL`, AOF-persisted, TTLs)
- [x] `everysec` AOF fsync policy
- [x] RDB-style snapshots alongside the AOF (`SAVE` writes `dump.rdb`, loaded on startup)
- [x] Replication (primary/replica over RESP)
- [x] Replication offsets and `PSYNC` handshake (`master_repl_offset`,
      per-replica offsets, run id; always a full resync for now)
- [x] Replication backlog: keep recent stream bytes so `PSYNC` can
      resume from an offset instead of full-syncing (1 MB ring buffer
      by default, `--repl-backlog-size`; `+CONTINUE` partial resync,
      `+FULLRESYNC` fallback when the offset aged out)
- [x] Failover: promote a replica to primary (`REPLICAOF NO ONE`
      detaches, forgets the stream position, keeps the replicated data,
      and reports `role:master` in `INFO`; a clean replica restart
      resumes from its persisted stream position instead of
      full-syncing)
- [x] `epoll` backend for the event loop (replaces `poll()`; listener
      and client fds registered once, interest re-synced per iteration,
      no per-iteration fd array allocation)
- [x] Thread pool for the event loop (FIFO job queue, `--threads`,
      default 1; `BGSAVE` serializes on the loop and a worker writes
      the snapshot off-loop, `INFO` reports pool size and save status)
- [x] Benchmarks against real Redis on the same hardware
      (`tools/bench.py`: sequential and pipelined SET/GET/INCR/LPUSH/
      HSET vs Redis 8.12.0, mean of 3 runs each, recorded in the
      Benchmarks section — same ballpark on SET/GET/HSET and
      pipelined GET, ~2x behind on INCR/LPUSH)
- [x] Close the INCR/LPUSH gap vs real Redis (`store_incr` does the
      whole increment in one hash lookup and updates the stored value
      in place, preserving the TTL; LPUSH/RPUSH drop the redundant
      type pre-check — both now measure at parity with Redis 8.12.0
      on the same hardware, mean of 3 interleaved A/B runs each;
      pipelined SET, ~1.4x behind, is the remaining gap)
- [x] Background AOF flush, `everysec` slice (0.15.0): the once-a-second
      `fdatasync` runs on a dedicated flush thread, so a slow disk never
      stalls the event loop; `SAVE` still forces a sync (it waits for a
      sync covering every append before the call) and a clean shutdown
      flushes and joins the thread; `INFO` reports the flush state
- [x] Background AOF flush, `always` slice (0.16.0): the `fdatasync`
      runs on the flush thread and the reply waits for it — deferred
      replies in a FIFO queue keyed by append sequence number, with
      per-client ordering (a later reply parks behind an earlier one),
      a per-iteration kick so one pipeline coalesces into one sync,
      an eventfd wakeup so the reply goes out as soon as its sync
      lands, and `QUIT`/`SHUTDOWN` flushing parked replies before
      closing; `INFO` reports `aof_deferred_replies` and
      `aof_pending_appends`. Sequential writes under `always` now cost
      a thread round trip (~12–16k ops/sec on this VM, down from
      ~33–36k with the inline sync); pipelined writes hold at ~131k
- [x] `MULTI`/`EXEC` transactions (0.17.0): `MULTI` queues commands
      (`+QUEUED` each), `EXEC` runs the queue in order and returns
      one reply per command, `DISCARD` drops the queue; nested
      `MULTI` and `EXEC`/`DISCARD` without `MULTI` are errors, an
      error inside a transaction takes its place in the array and the
      rest still run, queued writes are invisible to other clients
      until `EXEC`, and the commands `EXEC` runs are AOF-logged and
      replicated individually
- [x] Optimistic locking: `WATCH`/`UNWATCH` (0.18.0): every key
      carries a modification version (a global sequence, bumped on
      every real change to a key; a no-op write does not bump it),
      `WATCH` records the version each key has then, and `EXEC`
      aborts with a nil array when any watched key moved — created,
      modified, deleted, expired, or flushed away (`FLUSHALL` bumps
      a separate generation, so even a watch on a key that never
      existed is invalidated). `UNWATCH`, `EXEC` and `DISCARD` clear
      the watch set; `WATCH` inside `MULTI` is an error, `UNWATCH`
      inside `MULTI` queues and runs at `EXEC`, as in real Redis.
      Since 0.88.0 a deletion leaves a tombstone version behind (the
      last 1024 deleted keys are remembered), so a watched key that
      did not exist, was created and deleted again before `EXEC`,
      still aborts the transaction instead of reading as version 0
      again; a watch taken after the round trip records the
      tombstone version, so it is not spuriously dirty
- [x] `GETDEL` / `GETEX` (0.19.0): `GETDEL` returns the value and
      deletes the key, `GETEX` returns the value and sets (`EX`/`PX`),
      refreshes, or removes (`PERSIST`) its TTL; both are
      `WRONGTYPE` on a non-string key, `nil` when missing, AOF-logged
      and replicated only when they actually change state (a missing
      key, a bare `GETEX`, or `PERSIST` on a key with no TTL logs
      nothing)
- [x] `MSET` / `MGET` (0.20.0): `MSET` sets several string keys in one
      call (overwriting a list/set/hash key with a string, as in Redis;
      a duplicate key in one call takes the last value), `MGET` returns
      the values in order with `nil` for a missing key or a key holding
      a non-string value — unlike `GET`, a wrong-type key is `nil`, not
      a `WRONGTYPE` error; `MSET` is AOF-logged and replicated, `MGET`
      is read-only. Limitation: on an out-of-memory failure midway
      through an `MSET`, the pairs set before the failure stay set
      (same partial-apply behaviour as `HSET` in this codebase)
- [x] Sorted sets, basics (0.21.0): `ZADD` / `ZSCORE` / `ZCARD`,
      members kept in a sorted array ordered by (score, member),
      AOF-logged, RDB-persisted (scores as `%.17g` strings, which
      round-trip exactly) and replicated via full sync; `ZADD` parses
      every score before applying any pair, so a bad score changes
      nothing, and re-adding a member with its current score is a
      no-op that neither logs nor invalidates a `WATCH`. Limitations:
      no range-by-score command yet (`ZRANGEBYSCORE`), no `NX`/`XX`/
      `GT`/`LT`/`CH`/`INCR` options on `ZADD`, and member lookup is a
      linear scan, so large sorted sets are slower than a skip list
      would be
- [x] Sorted-set ranges and removal (0.22.0): `ZRANGE` / `ZREVRANGE`
      (negative indices, optional `WITHSCORES`), `ZREM`, `ZRANK`,
      `ZINCRBY`; `ZREM` deletes the key when the last member goes,
      `ZINCRBY` with an increment of 0 on an existing member is a
      no-op like the `ZADD` same-score case. `ZREM` and `ZINCRBY`
      are mutating commands, so they are AOF-logged and replicated
      like `ZADD`; the snapshot and full sync already carried whole
      sorted sets, so they needed no change
- [x] Sorted-set ranges by score (0.23.0): `ZRANGEBYSCORE key min max
      [WITHSCORES] [LIMIT offset count]`, bounds inclusive by default
      and exclusive with a leading `(` (e.g. `(5`), `-inf`/`+inf`
      supported, a negative `LIMIT` count means all matches; a
      read-only command, so no AOF, RDB, or replication change was
      needed. The store scans the already score-sorted member array
      in one pass, so no new data structure. Limitation: member
      lookup is still a linear scan, so large sorted sets are slower
      than a skip list would be
- [x] Sorted-set ranges by score, reversed (0.24.0):
      `ZREVRANGEBYSCORE key max min [WITHSCORES] [LIMIT offset
      count]`, bounds max-first as in Redis, same exclusive/inf/
      `WITHSCORES`/`LIMIT` handling as `ZRANGEBYSCORE`, highest
      score first (on a score tie, the last member first); also
      read-only, so no AOF, RDB, or replication change was needed.
      The reversed scan walks the same sorted array from the top
      down. Limitation: member lookup is still a linear scan, so
      large sorted sets are slower than a skip list would be
- [x] Sorted-set `ZADD` options (0.25.0): `NX` / `XX` / `GT` / `LT` /
      `CH` / `INCR`, following Redis semantics — `NX` only adds new
      members, `XX` only updates existing ones, `GT`/`LT` only update
      when the new score is greater/smaller (new members are still
      added, and `XX` combines with `GT`/`LT`), `CH` counts changed
      members instead of only new ones, `INCR` acts like `ZINCRBY`
      for a single member and returns the new score (nil when a
      condition blocks the update, and `GT`/`LT` compare the
      resulting score). Conflicting options are errors with Redis's
      messages (`NX` with `XX`/`GT`/`LT`, `GT` with `LT`, more than
      one pair with `INCR`, an increment that yields NaN). The
      options are parsed before the first score, every score is
      parsed before any pair is applied, and the raw command is
      AOF-logged and replicated only when something actually changed,
      so the log replays identically. Limitation: member lookup is
      still a linear scan, so large sorted sets are slower than a
      skip list would be
- [x] `SCAN` (0.26.0): cursor-based keyspace iteration,
      `SCAN cursor [MATCH pattern] [COUNT n]`, returning `[cursor,
      [keys...]]` until the cursor comes back `0`. The cursor is a
      bucket index walked in reverse-bit order — the same trick
      Redis's `dictScan` uses — so a table resize mid-iteration still
      visits every bucket exactly once: keys present for the whole
      iteration come back at least once. `MATCH` reuses the `KEYS`
      glob, `COUNT` defaults to 10 and is a hint (one bucket's
      matches are all returned, so a batch can exceed it slightly).
      Read-only, so no AOF, RDB, or replication change was needed.
      Limitation: keys added or deleted mid-iteration may be missed
      or returned twice, as in Redis, and a scan over a mostly-empty
      table with a selective `MATCH` can walk the whole table in one
      call before returning anything
- [x] String misc commands (0.27.0): `SETNX` / `SETEX` / `GETSET` /
      `APPEND` / `STRLEN`. `SETNX` returns `1` only when it sets
      (a key that exists, of any type, answers `0`); `SETEX` sets
      the value plus a TTL in seconds and rejects a non-positive
      TTL; `GETSET` returns the old value (`nil` when missing) and
      clears the TTL; `APPEND` grows the stored string in place
      and preserves the TTL, creating the key when missing; `STRLEN`
      returns the length, `0` for a missing key. All five are
      AOF-logged and replicated when they change state (a `SETNX`
      that does not set logs nothing); the mutating ones bump the
      key's version, so `WATCH` sees them. `COMMAND` lists all five
- [x] String ranges: `GETRANGE` / `SETRANGE` (0.28.0): substring
      read and overwrite with Redis index semantics (negative
      indexes, clamping, empty string for a missing key or an empty
      range); `SETRANGE` creates a missing key zero-padded, extends
      with zero bytes, preserves the TTL, and an empty value changes
      nothing. String values are now length-tracked (`value_len` on
      the entry), so a zero-padded value reads back whole through
      `GET`/`MGET`/`GETDEL`/`GETEX`/`GETSET`/`STRLEN`/`GETRANGE`,
      `APPEND` appends after the padding, `INCR` rejects it as not
      an integer, RDB snapshots store the full bytes, and a
      replication full sync rebuilds it as `SET` plus `SETRANGE`
      per non-zero run (the dispatcher reads argv as C strings, so
      a single `SET` would truncate at the first zero byte). The
      AOF log and live replication carry the raw `SETRANGE` command,
      so those paths needed no change. Limitation: a client-sent
      value holding a zero byte is still truncated at the first zero
      byte by `SET`, as before, because the dispatcher reads argv
      as C strings

- [x] String bit commands: `SETBIT` / `GETBIT` / `BITCOUNT` (0.29.0):
      bit operations on string values, building on the length-tracked
      strings this release added. `SETBIT` returns the old bit, bit 0
      is the high bit of byte 0, the offset caps at 2^32-1 (the last
      bit of a 512 MB string), a missing key is created zero-padded
      even when the bit being set is 0, a write past the end extends
      the value with zero bytes, and the TTL is preserved; setting a
      bit that already holds the requested value changes nothing, so
      it is not AOF-logged or replicated and does not invalidate a
      `WATCH`. `GETBIT` returns `0` for a missing key or an
      out-of-range offset. `BITCOUNT` counts set bits over the whole
      value or an optional byte range (negative indexes, clamping,
      empty range counts 0). `COMMAND` lists all three. A replication
      full sync rebuilds bit values byte-identically: the `SET` /
      `SETRANGE` rebuild cannot carry a trailing zero byte, so a
      value ending in one gets a trailing `SETBIT` of its last bit,
      which zero-pads it back to its full length

- [x] `BITOP` (0.30.0): bitwise `AND` / `OR` / `XOR` / `NOT` across
      string keys, the follow-on to the bit commands. A missing source
      key counts as an empty string, so the result is as long as the
      longest input; the result overwrites the destination key and
      clears its TTL, as in Redis; when every source is missing the
      result is empty and the destination key is deleted, returning 0.
      A result identical to the destination changes nothing, so it is
      not AOF-logged or replicated and does not invalidate a `WATCH`.
      The raw command is logged when it changes state, so AOF replay
      and live replication reproduce it, and the snapshot and full
      sync already carried whole strings, so they needed no change.
      Limitation: the whole result is computed in memory before it is
      written, so a `BITOP` over 512 MB strings transiently holds two
      copies of the longest input

- [x] `BITFIELD` (0.31.0): packed integer fields in a string key,
      the natural follow-on to the bit commands. `GET` / `SET` /
      `INCRBY` over `i1`–`i64` / `u1`–`u63` fields at arbitrary bit
      offsets (`#n` addresses the n-th field of the width), several
      operations in one call replying in order, and `OVERFLOW
      WRAP` / `SAT` / `FAIL` for the `SET` / `INCRBY` operations
      that follow it in the call (default `WRAP`; `SAT` clamps to
      the type's range; `FAIL` answers nil and leaves the field
      unchanged). A write creates the key zero-padded when missing
      and preserves the TTL, as in Redis; a `GET`-only call creates
      nothing. The whole call is parsed before anything executes,
      so a syntax error anywhere changes nothing, and only a real
      change is AOF-logged or replicated or invalidates a `WATCH`.
      Limitation: `u64` is rejected, as in Redis, because RESP
      integers are signed 64-bit, and the whole field is read and
      written bit by bit, so a 64-bit field costs 64 bit operations

- [x] List index commands: `LINDEX` / `LSET` / `LINSERT`
      (0.32.0): read, overwrite, and insert at an index in a list,
      with Redis index semantics (negative indexes count from the
      end). `LINDEX` answers `nil` for a missing key or an
      out-of-range index; `LSET` errors `no such key` and `index
      out of range` and preserves the TTL, and setting an element
      to the value it already holds is a no-op (no AOF log, no
      replication, no `WATCH` invalidation); `LINSERT` inserts
      before or after the first occurrence of a pivot and returns
      the new length, `0` when the pivot is absent, `-1` when
      the key is missing. The list is a circular buffer, so a
      middle insert linearizes it first (a grow already does);
      the mutating two are AOF-logged and replicated as raw
      commands, so the snapshot and full sync needed no change.
      Limitation: a middle insert is O(n) pointer moves, as a
      linked list would not be

- [x] `LPUSHX` / `RPUSHX` / `LTRIM` / `LMOVE` (0.33.0): the
      remaining list writes. `LPUSHX` / `RPUSHX` push only onto
      an existing list and return `0` for a missing key without
      creating it, so a no-op push is not AOF-logged or
      replicated; `LTRIM` keeps the given range (negative
      indexes from the end) and deletes the key on an empty
      range, preserving the TTL; `LMOVE` moves the head or tail
      element between two lists (or rotates one list when
      source and destination are the same key), deletes the
      source when emptied, creates the destination when
      missing, and errors `WRONGTYPE` on either key before
      touching the source, so a bad destination loses nothing.
      All four are AOF-logged and replicated as raw commands
      when they change state, so the snapshot and full sync
      needed no change. Limitation: a trim is O(n) pointer
      moves after linearizing the circular buffer, as a
      middle insert already is

- [x] Sorted-set pop and random member: `ZPOPMIN` / `ZPOPMAX` /
      `ZRANDMEMBER` (0.34.0): `ZPOPMIN` / `ZPOPMAX` remove and
      return the lowest- / highest-scoring member(s) with their
      scores, flat `[member, score, ...]`, with an optional
      positive `count` (default 1, a count past the end pops the
      whole set); popping the last member deletes the key, and
      a missing key answers an empty array. `ZRANDMEMBER`
      returns one random member, or `count` of them: a positive
      count returns distinct members (at most the whole set, by
      a partial Fisher-Yates shuffle), a negative count samples
      with replacement so members may repeat, `0` returns an
      empty array, and `WITHSCORES` interleaves each score
      after its member. The pops are mutating, so they are
      AOF-logged and replicated as raw commands — the replay
      pops the same members, since the sorted order is
      deterministic — and `ZRANDMEMBER` is read-only, so it
      logs nothing. Limitation: member lookup is still a
      linear scan, so large sorted sets are slower than a
      skip list would be

- [x] Sorted-set skip list (0.35.0): the sorted array is gone —
      a sorted set is now a skip list ordered by (score, member)
      with span counts, plus a hash table from member to node,
      so `ZADD` / `ZREM` / `ZSCORE` / `ZRANK` / `ZRANGE` /
      `ZRANGEBYSCORE` / `ZINCRBY` / `ZPOPMIN` / `ZPOPMAX` /
      `ZRANDMEMBER` are O(log n) (member lookup O(1)) instead of
      linear scans with memmoves. The public store API is
      unchanged; the snapshot writer and the replication emitter
      now walk the set through a `zset_foreach` iterator over
      level 0 of the skip list, and RDB load still rebuilds via
      `store_zadd`. This retires the "slower than a skip list"
      limitation on every sorted-set entry above. Limitation:
      sets still use linear scans

- [x] Hash misc commands: `HMGET` / `HSETNX` / `HINCRBY`
      (0.36.0): the remaining core hash family. `HMGET` returns
      the field values in order, `nil` for a missing field or
      key; `HSETNX` sets only when the field does not exist and
      returns `1` when it sets, `0` when the field was already
      there (a no-op set logs nothing and does not invalidate a
      `WATCH`); `HINCRBY` adds to a field's integer value,
      creating the field and the key when missing, and returns
      the new value — a non-integer field is an error, an
      increment that would overflow is an error and changes
      nothing, a zero increment on an existing field is a no-op
      (no log, no `WATCH` invalidation), and the TTL survives,
      as in Redis. The mutating two are AOF-logged and
      replicated as raw commands when they change state, so the
      snapshot and full sync needed no change.

- [x] Hash misc commands, continued: `HKEYS` / `HVALS` /
      `HINCRBYFLOAT` / `HSCAN` (0.37.0): `HKEYS` and `HVALS`
      return the field names or values in insertion order from
      the same flat array `HGETALL` builds; `HINCRBYFLOAT` adds
      to a field's float value like `HINCRBY` does for integers
      — a non-float field is an error, a result that would not
      be finite is an error and changes nothing, a zero
      increment on an existing field is a no-op (no log, no
      `WATCH` invalidation), and the TTL survives; `HSCAN`
      iterates a hash's fields with a cursor that is an index
      into the insertion-ordered fields, with `MATCH` glob
      filtering on field names and `COUNT` as a per-call hint.
      The hash family is now complete for the core commands.
      Limitation: hashes still use a linear scan (retired in
      0.38.0)

- [x] Hash-table-backed hash type (0.38.0): a hash is still its
      fields and values in insertion order, but field lookup no
      longer scans them — a hash table maps each field to its
      index in the arrays, modelled on the sorted set's member
      dict, so `HSET` / `HGET` / `HDEL` / `HEXISTS` / `HSETNX` /
      `HINCRBY` / `HINCRBYFLOAT` are O(1) instead of O(n).
      `HGETALL` / `HKEYS` / `HVALS` / `HSCAN` still walk the
      arrays in insertion order, so their replies are unchanged;
      deleting a field memmoves the tail of the arrays and
      re-indexes the fields that moved, so `HDEL` stays O(n).
      The public store API is unchanged, TTL preservation, AOF
      logging, `WATCH` invalidation and replication needed no
      change — the snapshot writer and the replication emitter
      still walk the same arrays — and RDB load still rebuilds
      via `store_hset`. This retires the "hashes still use a
      linear scan" limitation above. Limitation: sets still use
      a linear scan

- [x] Hash-table-backed set type (0.39.0): a set is still its
      members in an unordered array, but membership no longer
      scans it — a hash table maps each member to its index in
      the array, modelled on the hash type's field dict, so
      `SADD` / `SREM` / `SISMEMBER` are O(1) instead of O(n).
      `SMEMBERS` still walks the array, so its reply is
      unchanged; deleting a member swaps the last member into
      the hole, as before, and re-indexes the member that moved,
      so `SREM` stays correct. The public store API is
      unchanged, TTL preservation, AOF logging, `WATCH`
      invalidation and replication needed no change — the
      snapshot writer and the replication emitter still walk
      the same array — and RDB load still rebuilds via
      `store_sadd`. This retires the "sets still use a linear
      scan" limitation above, so no core type is left on a
      linear scan.

- [x] `SSCAN` (0.40.0): cursor-based iteration over a set's
      members, `SSCAN key cursor [MATCH pattern] [COUNT n]`,
      modelled on `HSCAN` — the cursor is an index into the
      set's members array, `MATCH` filters member names with
      the same glob as `KEYS`, `COUNT` (default 10) is a hint
      for how many matching members to return per call, and a
      missing key answers `["0", []]`. A member added or
      removed between calls may be skipped or returned twice,
      as with `SCAN`. The store gains `store_sscan`; the
      command is read-only, so AOF logging, `WATCH`
      invalidation and replication needed no change.

- [x] `ZSCAN` (0.41.0): cursor-based iteration over a sorted
      set's members, `ZSCAN key cursor [MATCH pattern] [COUNT n]
      [WITHSCORES]`, completing the SCAN family — the cursor is
      a skip-list rank (0-based), so members come back in
      (score, member) order, `MATCH` filters member names with
      the same glob as `KEYS`, `COUNT` (default 10) is a hint
      for how many matching members to return per call, and
      `WITHSCORES` interleaves each score after its member, as
      in `ZRANGE`. A missing key answers `["0", []]`, and a
      member added or removed between calls may be skipped or
      returned twice, as with `SCAN`. The store gains
      `store_zscan`; the command is read-only, so AOF logging,
      `WATCH` invalidation and replication needed no change.

- [x] `ZREVRANK` (0.42.0): 0-based rank of a member, highest
      score first — the reverse-rank path `store_zrank` already
      had (`reverse` counts down from the top) finally gets a
      command on it, mirroring `ZRANK`: `nil` for a missing key
      or member, a `WRONGTYPE` error on a non-sorted-set key,
      listed by `COMMAND`. Read-only, so AOF logging, `WATCH`
      invalidation and replication needed no change.

- [x] `ZRANGEBYLEX` (0.43.0): lexicographic range over sorted-set
      members, `ZRANGEBYLEX key min max [LIMIT offset count]
      [REV]` — the skip list is ordered by (score, member), so a
      lex range cannot walk it in member order: the store's
      `store_zrangebylex` collects the members in range with a
      level-0 scan and sorts them by member, then applies `LIMIT`
      and `REV`. Bounds are `-` / `+` or `[x` / `(x`; a bare
      member or the wrong infinity is a syntax error, and a finite
      min above the max answers an empty array, like
      `ZRANGEBYSCORE`'s reversed bounds. A missing key answers
      `[]`, a non-sorted-set key is a `WRONGTYPE` error, listed by
      `COMMAND`. Read-only, so AOF logging, `WATCH` invalidation
      and replication needed no change.

- [x] `ZLEXCOUNT` (0.44.0): count of the members in a lexicographic
      range, `ZLEXCOUNT key min max`, with the same bounds as
      `ZRANGEBYLEX` (`-` / `+` or `[x` / `(x`) but no `REV` — the
      count does not depend on order. The store gains
      `store_zlexcount`, which counts with a level-0 scan and never
      allocates, so it is O(n) time and O(1) memory where
      `ZRANGEBYLEX` collects and sorts. A missing key answers `0`,
      as does an empty range including a finite min above the max,
      and a non-sorted-set key is a `WRONGTYPE` error, listed by
      `COMMAND`. Read-only, so AOF logging, `WATCH` invalidation
      and replication needed no change.

- [x] `ZREMRANGEBYSCORE` (0.45.0): remove the members in a score
      range, `ZREMRANGEBYSCORE key min max`, with the same bounds
      as `ZRANGEBYSCORE` (`-inf` / `+inf`, or a leading `(` for an
      exclusive endpoint). The store gains
      `store_zremrangebyscore`, which finds the first match with
      the skip list in O(log n) and walks the matching slice once
      at level 0, dropping each member through `zset_remove` (the
      next node is saved before each removal, since removing frees
      the node). A missing key answers `0`, as does an empty range
      including a finite min above the max, and a non-sorted-set
      key is a `WRONGTYPE` error, listed by `COMMAND`. Removing
      the last member deletes the key, as with `ZREM`. A removal
      is logged to the AOF and replicated and invalidates `WATCH`
      on the key; removing nothing is a no-op, so it is none of
      those.

- [x] Version fix (0.45.1): `CINDER_VERSION` still said 0.42.0
      while the README was at 0.45.0, so `INFO` reported the stale
      version and the smoke test pinned it. The define and the
      smoke-test expectation now both say 0.45.0; no behaviour
      change.

- [x] Large-command fix (0.45.2): the RESP parser capped the
      argument count at 1024, so a single `ZADD` of 1001 members
      (2004 arguments) was a protocol error and the server closed
      the connection with no reply — the queued `-ERR Protocol
      error` is never flushed before a dead client is removed.
      The cap is now `RESP_MAX_ARGC` (65536): the per-client
      input buffer is 64 KiB and every argument costs at least
      6 bytes, so a command that fits in the buffer can never
      carry more than ~10,900 arguments, and the ceiling bounds
      the argv allocation to 512 KiB. A 1001-member `ZADD` now
      answers `:1001` and the connection stays alive, covered by
      a smoke test on a throwaway client. `CINDER_VERSION` and
      the smoke-test expectation move to 0.45.2 with the README,
      so the three can no longer drift apart.

- [x] `ZREMRANGEBYRANK` (0.46.0): remove the members ranked
      `[start, stop]`, `ZREMRANGEBYRANK key start stop`, with
      0-based ranks and negative indices counting from the end, as
      in `ZRANGE`, and out-of-range ends clamped. The store gains
      `store_zremrangebyrank`, which finds the node at rank
      start + 1 with the skip list in O(log n) and walks the
      slice once at level 0, dropping each member through
      `zset_remove` (the next node is saved before each removal,
      since removing frees the node). A missing key answers `0`,
      as does an empty range including start above stop, and a
      non-sorted-set key is a `WRONGTYPE` error, listed by
      `COMMAND`. Removing the last member deletes the key, as with
      `ZREM`. A removal is logged to the AOF and replicated and
      invalidates `WATCH` on the key; removing nothing is a no-op,
      so it is none of those.

- [x] `ZREMRANGEBYLEX` (0.47.0): remove the members whose names
      fall in `[min, max]` lexicographically, `ZREMRANGEBYLEX key
      min max`, with the same bounds as `ZRANGEBYLEX` (`-` / `+` or
      `[x` / `(x`) but no `REV` — the removed set does not depend
      on order. The store gains `store_zremrangebylex`, which finds
      the matching slice with a level-0 scan (the skip list is
      ordered by (score, member), so a lex range cannot walk it in
      order) and drops each member through `zset_remove` (the next
      node is saved before each removal, since removing frees the
      node). A missing key answers `0`, as does an empty range
      including a finite min above the max, and a non-sorted-set
      key is a `WRONGTYPE` error, listed by `COMMAND`. Removing
      the last member deletes the key, as with `ZREM`. A removal
      is logged to the AOF and replicated and invalidates `WATCH`
      on the key; removing nothing is a no-op, so it is none of
      those.

- [x] `ZMSCORE` (0.48.0): return the scores of several members of a
      sorted set in one command, `ZMSCORE key member [member ...]`,
      in the order requested, `nil` for a member that is not in the
      set and an array of `nil`s when the key is missing, as in real
      Redis. It reuses `store_zscore`, so it needs no new store
      code; the handler pre-checks the key type (missing or sorted
      set, else `WRONGTYPE`) and writes one bulk score or `nil`
      per member, following the `HMGET` pattern. A missing key
      answers an array of `nil`s, not a `nil` array, because that
      is what real Redis returns. It is a read, so it is not
      logged to the AOF, not replicated, and does not invalidate
      `WATCH`, and it is listed by `COMMAND`.

- [x] `ZDIFF` (0.49.0): return the members of the first sorted
      set that are in none of the other sets, `ZDIFF numkeys key
      [key ...] [WITHSCORES]`, lowest score first, with the scores
      from the first set when `WITHSCORES` is given, as in real
      Redis. A missing key counts as an empty set and a
      non-sorted-set key is a `WRONGTYPE` error; the handler checks
      the type of every input key before reading any set. It
      reuses `store_zrange` for the first set and `store_zscore`
      for membership in the others, so it needs no new store code.
      It is a read, so it is not logged to the AOF, not
      replicated, and does not invalidate `WATCH`, and it is
      listed by `COMMAND`.

- [x] `ZUNION` (0.50.0): return the union of several sorted sets,
      `ZUNION numkeys key [key ...] [WITHSCORES]`, lowest score
      first, with a member that is in several sets appearing once
      with the sum of its scores, as in real Redis. A missing key
      counts as an empty set and a non-sorted-set key is a
      `WRONGTYPE` error; the handler checks the type of every
      input key before reading any set. It reuses `store_zrange`
      for each input set and sorts the merged members by score,
      member name breaking ties, so it needs no new store code.
      It is a read, so it is not logged to the AOF, not
      replicated, and does not invalidate `WATCH`, and it is
      listed by `COMMAND`.

- [x] `ZINTER` (0.51.0): return the intersection of several sorted
      sets, `ZINTER numkeys key [key ...] [WEIGHTS w ...]
      [AGGREGATE SUM|MIN|MAX] [WITHSCORES]`, lowest score first,
      with only the members present in every input set and each
      score weighted per key and then aggregated (`SUM` by
      default), as in real Redis. The options may appear in any
      order; a bad weight is a float error, a bad or repeated
      option is a syntax error. A missing key counts as an empty
      set and a non-sorted-set key is a `WRONGTYPE` error; the
      handler checks the type of every input key before reading
      any set. It reuses `store_zrange` for the first set and
      `store_zscore` for membership in the others, and sorts the
      result by score, member name breaking ties, so it needs no
      new store code. It is a read, so it is not logged to the
      AOF, not replicated, and does not invalidate `WATCH`, and
      it is listed by `COMMAND`.

- [x] `ZUNIONSTORE` (0.52.0): store the union of several sorted
      sets at a destination key, `ZUNIONSTORE destination numkeys
      key [key ...] [WEIGHTS w ...] [AGGREGATE SUM|MIN|MAX]`, and
      return the number of members stored, as in real Redis. Each
      score is weighted per key and then aggregated (`SUM` by
      default, or `MIN`/`MAX`), with the options in any order and
      the same float/syntax errors as `ZINTER`. The destination is
      overwritten whatever it held, its TTL is cleared, it may be
      one of the input keys (the union is computed before the
      destination is touched), and an empty result deletes it
      instead of leaving an empty set. A missing key counts as an
      empty set and a non-sorted-set input key is a `WRONGTYPE`
      error; the handler checks the type of every input key
      before reading any set. It reuses `store_zrange` for each
      input set and `store_zadd` for the write, so it needs no new
      store code. Only a real change is written: a `ZUNIONSTORE`
      that reproduces the destination exactly is a no-op, so it
      is not logged to the AOF, not replicated, and does not
      invalidate `WATCH`, like a no-op `ZADD`; a real write is
      all three, and it is listed by `COMMAND`.

- [x] `ZINTERSTORE` (0.53.0): store the intersection of several
      sorted sets at a destination key, `ZINTERSTORE destination
      numkeys key [key ...] [WEIGHTS w ...] [AGGREGATE SUM|MIN|MAX]`,
      and return the number of members stored, as in real Redis.
      Only the members present in every input set are stored, each
      score weighted per key and then aggregated (`SUM` by default,
      or `MIN`/`MAX`), with the options in any order and the same
      float/syntax errors as `ZINTER`. The destination is
      overwritten whatever it held, its TTL is cleared, it may be
      one of the input keys (the intersection is computed before
      the destination is touched), and an empty result deletes it
      instead of leaving an empty set. A missing key counts as an
      empty set and a non-sorted-set input key is a `WRONGTYPE`
      error; the handler checks the type of every input key
      before reading any set. It reuses `store_zrange` for the
      first set and `store_zscore` for membership in the others
      and `store_zadd` for the write, so it needs no new store
      code. Only a real change is written: a `ZINTERSTORE` that
      reproduces the destination exactly is a no-op, so it is
      not logged to the AOF, not replicated, and does not
      invalidate `WATCH`, like a no-op `ZADD`; a real write is
      all three, and it is listed by `COMMAND`.

- [x] `ZDIFFSTORE` (0.54.0): store the difference of several sorted
      sets at a destination key, `ZDIFFSTORE destination numkeys
      key [key ...]`, and return the number of members stored, as in
      real Redis. Only the members of the first set that are in none
      of the other sets are stored, with the scores from the first
      set; there are no `WEIGHTS` / `AGGREGATE` / `WITHSCORES`
      options, so any argument past the input keys is a syntax
      error. The destination is overwritten whatever it held, its
      TTL is cleared, it may be one of the input keys (the
      difference is computed before the destination is touched),
      and an empty result deletes it instead of leaving an empty
      set. A missing key counts as an empty set and a non-sorted-set
      input key is a `WRONGTYPE` error; the handler checks the type
      of every input key before reading any set. It reuses
      `store_zrange` for the first set and `store_zscore` for
      membership in the others and `store_zadd` for the write, so
      it needs no new store code, and the kept members stay in
      score order, so the result needs no resort. Only a real change
      is written: a `ZDIFFSTORE` that reproduces the destination
      exactly is a no-op, so it is not logged to the AOF, not
      replicated, and does not invalidate `WATCH`, like a no-op
      `ZADD`; a real write is all three, and it is listed by
      `COMMAND`. This completes the sorted-set store family
      (`ZUNIONSTORE` / `ZINTERSTORE` / `ZDIFFSTORE`).

- [x] HyperLogLog, first slice (0.55.0): `PFADD` / `PFCOUNT`,
      as in real Redis. A HyperLogLog is stored as a string value
      with a 4-byte magic header and 2^14 one-byte registers
      (MurmurHash64A, fixed seed, so an AOF replay rebuilds exactly
      the same registers), which is the layout Redis itself uses:
      `TYPE` would report "string", RDB snapshots carry it as a
      string, and the replication full sync rebuilds it
      byte-identically through the string path. `PFADD` returns 1
      when a register changed and 0 when it did not, preserves the
      TTL, and a no-op add is not logged, not replicated, and does
      not invalidate `WATCH`; `PFCOUNT` estimates the cardinality
      of one key or the union of several (registers merged by
      maximum), with linear counting for small ranges, and a
      missing key counts as empty. A plain string key is an error
      (`WRONGTYPE Key is not a valid HyperLogLog string value.`),
      as is any non-string key. Second slice (0.56.0): `PFMERGE`,
      which merges the registers of one or more sources into a
      destination by maximum, creating it when missing and
      overwriting it (TTL cleared) when it exists; a missing source
      counts as empty, sources are never modified, and a merge that
      reproduces the destination exactly is a no-op, like a no-op
      `PFADD`.

- [x] Geo, first slice (0.57.0): `GEOADD` / `GEODIST`, as in real
      Redis. A geo set is a sorted set whose scores are 52-bit
      geohashes (26 latitude bits and 26 longitude bits
      interleaved, latitude in the even bit positions, over
      longitude [-180, 180] and latitude [-85.05112878,
      85.05112878]), so `TYPE` reports "zset", `ZRANGE` / `ZSCORE`
      see the geohash scores, RDB snapshots carry them as `%.17g`
      strings (a 52-bit integer round-trips exactly), the
      replication full sync rebuilds them through `ZADD`, and an
      AOF replay re-runs `GEOADD` deterministically. `GEOADD`
      returns the number of newly added members (moving an existing
      member answers `0`); every coordinate is parsed and
      range-checked before any member is added, so a bad triple
      adds nothing, and a re-add at the same coordinates is a no-op
      that is not logged, not replicated, and does not invalidate a
      `WATCH`. `GEODIST` decodes the members' scores back to the
      centres of their geohash cells and measures the haversine
      distance (earth radius 6372797.560856 m, as in Redis),
      answering a bulk string with four decimals in metres by
      default or `km` / `ft` / `mi` — Palermo/Catania answers
      166274.1516 m, exactly as real Redis does — and `nil` for a
      missing key or member. Limitation: no `GEORADIUS` /
      `GEOSEARCH` yet, and `GEOADD` takes no `NX` / `XX` / `CH`
      options (those come with a later slice, as `ZADD`'s options
      did after its first slice).

- [x] Geo, second slice (0.58.0): `GEOPOS` / `GEOHASH`, as in real
      Redis. `GEOPOS` decodes each member's geohash score back to
      the centre of its geohash cell and answers a `[longitude,
      latitude]` array of bulk strings (`%.17g`, the same digits
      Redis's `%.17Lg` prints); a missing member — or one whose
      score does not decode as a geohash (NaN, negative, 2^64 or
      more, or exactly 0) — answers a null array, and a missing
      key answers one null array per member. `GEOHASH` decodes the
      score to the cell centre and re-encodes it over the standard
      ranges (longitude [-180, 180], latitude [-90, 90]), because
      the stored hash uses latitude [-85.05112878, 85.05112878]
      instead — Palermo answers `sqc8b49rny0` and Catania
      `sqdtr74hyu0`, exactly as real Redis does — and the eleventh
      character is always `0`, since 52 bits cannot fill the 55 an
      11-character string holds. Both are read-only (nothing
      logged, nothing replicated), both decode whatever score a
      member of a plain sorted set holds, and both are listed by
      `COMMAND`. Limitation: no `GEORADIUS` / `GEOSEARCH` yet,
      and `GEOADD` takes no `NX` / `XX` / `CH` options.

- [x] Geo, third slice (0.59.0): `GEOSEARCH` / `GEORADIUS` /
      `GEORADIUSBYMEMBER`, as in real Redis. `GEOSEARCH` takes
      its centre from a member (`FROMMEMBER`) or coordinates
      (`FROMLONLAT`) and its shape as a circle (`BYRADIUS`) or a
      box (`BYBOX`, width east-west by height north-south,
      converted to degrees at the centre's latitude), with `ASC` /
      `DESC` sorting by distance, `COUNT [ANY]` limiting the hits,
      and `WITHDIST` / `WITHHASH` / `WITHCOORD` adding the
      distance (in the shape's unit), the 52-bit geohash score,
      and the decoded cell centre after each member, in that
      order. `GEORADIUS` and `GEORADIUSBYMEMBER` are the legacy
      positional forms, with `STORE` (geohash scores) and
      `STOREDIST` (distances in the radius unit) writing the hits
      to a destination sorted set, overwriting it whatever it held
      and clearing its TTL, an empty result deleting it, and the
      destination allowed to be the source key itself. The search
      is a full scan of the set — Redis prunes by geohash cell,
      cinder tests every member's decoded position against the
      shape — so it costs O(N) in the size of the set; the
      results are the same, since the test is the same haversine
      distance (circle) or degree-box test (box). Results are
      nearest-first by default, where Redis leaves the order
      unspecified without `ASC` / `DESC`. A `STORE` / `STOREDIST`
      write is logged to the AOF and replicated like any other
      write, and replays deterministically. Limitation: no
      `GEOSEARCHSTORE` or `GEORADIUS_RO` / `GEORADIUSBYMEMBER_RO`
      yet, and `GEOADD` still takes no `NX` / `XX` / `CH`
      options.

- [x] Geo, fourth slice (0.60.0): `GEOSEARCHSTORE`, as in real
      Redis. It runs the same `GEOSEARCH` search — centre from a
      member (`FROMMEMBER`) or coordinates (`FROMLONLAT`), circle
      (`BYRADIUS`) or box (`BYBOX`), `ASC` / `DESC` sorting,
      `COUNT [ANY]` limiting — and writes the hits to a
      destination sorted set instead of returning them, answering
      the number of members stored. The hits keep their 52-bit
      geohash scores, or with `STOREDIST` their distances in the
      shape's unit; the destination is overwritten whatever it
      held and its TTL is cleared, an empty result deletes it, and
      the destination may be the source key itself. The `WITH*`
      options are a syntax error here, as in Redis. The write is
      logged to the AOF and replicated like any other write, and
      replays deterministically. Limitation: `GEOADD` still takes
      no `NX` / `XX` / `CH` options.

- [x] Geo, fifth slice (0.61.0): `GEORADIUS_RO` /
      `GEORADIUSBYMEMBER_RO`, as in real Redis. They are exactly
      the `GEORADIUS` / `GEORADIUSBYMEMBER` search — same
      positional centre, same `WITHDIST` / `WITHHASH` /
      `WITHCOORD`, `COUNT [ANY]`, and `ASC` / `DESC` — but
      `STORE` and `STOREDIST` are refused with an error, so the
      commands never write, never log to the AOF, and never
      replicate, and are safe to run on a replica. Both are
      listed by `COMMAND`.

- [x] Geo, sixth slice (0.62.0): `GEOADD` `NX` / `XX` / `CH`
      options, as in real Redis. `NX` only adds new members,
      `XX` only updates existing ones, `CH` counts changed
      members (added plus updated) instead of only newly added
      ones, and `NX` with `XX` is an error; the options come
      after the key and before the first longitude, and are
      case-insensitive. A pair the options skip changes nothing
      and is not logged, and a no-op update at the same
      coordinates still neither logs nor invalidates a `WATCH`,
      as before. A duplicate member in one call sees the
      coordinates the earlier triple just set, so `NX` keeps the
      first pair and skips the second. The options are part of
      the logged command, so AOF replay and replication
      reproduce the same result.

- [x] Hash field TTLs (0.63.0): `HEXPIRE` / `HPEXPIRE` /
      `HEXPIREAT` / `HPEXPIREAT` / `HTTL` / `HPTTL` / `HPERSIST` —
      per-field expiries inside a hash, Redis 7.4 style, with the
      same lazy-expiry and AOF/RDB/replication treatment as key
      TTLs, so a field whose TTL passed reads as missing and an
      emptied hash deletes its key. Each field carries its own
      absolute expiry (ms); `HEXPIRE` / `HPEXPIRE` take a relative
      TTL, `HEXPIREAT` / `HPEXPIREAT` an absolute Unix time, all
      four accept the `NX` / `XX` / `GT` / `LT` conditions (a field
      with no expiry counts as an infinite TTL for `GT` / `LT`),
      and each answers one integer per field: `-2` the key or the
      field does not exist, `0` the condition was not met, `1` the
      expiry was set, `2` the field was deleted at once (a zero
      relative TTL, or an absolute time already past). `HTTL` /
      `HPTTL` answer the remaining TTL per field (`-1` no expiry,
      `-2` missing), `HPERSIST` removes it (`1` removed, `-1` had
      none, `-2` missing). Fields expire lazily on access and in
      the periodic sweep, and either expiry invalidates a `WATCH`;
      a set that changes nothing (a condition not met, a field
      already holding exactly that expiry) neither logs nor
      invalidates one. Overwriting a field with `HSET` clears that
      field's expiry, as in Redis, while `HINCRBY` /
      `HINCRBYFLOAT` keep it. Expiries are AOF-logged verbatim (so
      a relative `HEXPIRE` / `HPEXPIRE` re-arms from replay time
      after a restart, exactly as `EXPIRE` does — `HEXPIREAT` /
      `HPEXPIREAT` replay exactly), carried in RDB snapshots
      (format version 2; version 1 snapshots still load, their
      fields just come back without a TTL), and streamed in the
      replication full sync as absolute `HPEXPIREAT`s. All seven
      are listed by `COMMAND`.

- [x] Streams, `XADD` only (0.64.0): append-only streams with
      `ms-seq` IDs — auto (`*`), explicit (`ms-seq`) and partial
      (`ms-*` / `ms-`) — plus `MAXLEN [~] threshold`, which trims
      the oldest entries (and deletes the key when the trim empties
      it). `XADD` preserves the key's TTL, invalidates a `WATCH`,
      and is AOF-logged with the resolved ID, carried in RDB
      snapshots (format version 3; versions 1 and 2 still load)
      and in the replication full sync as one explicit-ID `XADD`
      per entry, with live `XADD`s streamed after the sync. A
      replica re-resolves `*` from the raw bytes it receives, so
      the entry order and contents match but the ms part of an auto
      ID can differ there.
- [x] Stream reads, `XRANGE` / `XLEN` (0.65.0): `XRANGE key start end
      [COUNT count]` returns the entries in `[start, end]` as
      `[id, [field, value, ...]]` pairs, with `-` / `+` / `ms` /
      `ms-seq` bounds (a bare ms covers the whole millisecond) and an
      optional `COUNT`; `XLEN key` counts the entries. Both are
      read-only, so no AOF, RDB, or replication change was needed,
      and they are safe on a replica.
- [x] Multi-stream reads, `XREAD` (0.66.0): `XREAD [COUNT count]
      [BLOCK milliseconds] STREAMS key [key ...] id [id ...]`
      returns the entries after each ID as one `[key, entries]`
      element per stream that has any, with `$` resolved once to
      the top ID at read time and `COUNT` applied per stream.
      `BLOCK` parks the client with no lock held until an entry
      arrives or the timeout passes (nil on timeout, `BLOCK 0`
      waits forever), and is refused inside `MULTI`/`EXEC`.
      Read-only, so no AOF, RDB, or replication change was needed,
      and it is safe on a replica.
- [x] Reverse stream reads, `XREVRANGE` (0.67.0): `XREVRANGE key end
      start [COUNT count]` returns the entries in `[start, end]`
      highest-first, with the bounds given end-first and parsed
      the same way as `XRANGE`'s, and `COUNT` taking the highest
      IDs first. Read-only, so no AOF, RDB, or replication change
      was needed, and it is safe on a replica.
- [x] Consumer groups, `XGROUP` / `XREADGROUP` / `XACK` (0.68.0):
      `XGROUP CREATE key group id [MKSTREAM]` makes a group starting
      at `$` (only later entries), `0` (from the beginning) or an
      explicit ID, creating the stream empty with `MKSTREAM`;
      `XREADGROUP GROUP group consumer [COUNT count] STREAMS key ...
      id ...` delivers new entries with `>` (recorded in the
      group's pending list with delivery count and time, cursor
      advanced) or re-reads pending entries for the consumer with
      an explicit ID, across several streams; `XACK key group id
      ...` drops entries from the pending list. Groups live on the
      stream, so deleting the key drops them with it. A `>` read
      that delivers, a group creation and a real ack are AOF-logged
      and replicated; groups are not in RDB snapshots yet, and an
      AOF replay re-delivers, so delivery counts go up by one per
      replay. `XCLAIM` and `BLOCK` for `XREADGROUP` landed in
      0.70.0, below.
- [x] `XPENDING` for consumer groups (0.69.0): `XPENDING key group`
      answers the summary — how many entries are pending, the
      lowest and highest pending IDs, and a per-consumer count of
      pending entries — and `XPENDING key group start end count
      [consumer]` lists the pending entries in that ID range as
      `[id, consumer, idle-ms, deliveries]`, optionally for one
      consumer only. Read-only, so no AOF, RDB, or replication
      change was needed, and it is safe on a replica.
- [x] `XCLAIM` and `BLOCK` for `XREADGROUP` (0.70.0): `XCLAIM key
      group consumer min-idle-time id ... [IDLE ms] [TIME
      ms-unix-time] [RETRYCOUNT count] [FORCE] [JUSTID]` takes over
      pending entries for another consumer once they have been idle
      long enough (or with `FORCE`, even when they have not, and
      even entries that are not pending at all), moving them to
      this consumer with a fresh delivery time and a bumped (or
      `RETRYCOUNT`-set) delivery count, answering the entries or
      just their IDs with `JUSTID`; `XREADGROUP ... BLOCK ms`
      parks the client until new entries arrive or the timeout
      passes (nil on timeout, `BLOCK 0` waits forever), as
      `XREAD`'s `BLOCK` does, and is refused inside `MULTI`/`EXEC`.
      A real claim and a `>` read that delivers are AOF-logged and
      replicated; an AOF replay re-claims and re-delivers, so
      delivery counts go up by one per replay, and a replayed
      `BLOCK` read answers at once. One documented deviation:
      `XCLAIM` leaves IDs that are not in the stream out of the
      reply, where Redis answers nil for them. Consumer groups are
      now complete; the remaining known gap is that groups are not
      in RDB snapshots yet.
- [x] Consumer groups in RDB snapshots (0.71.0): the snapshot
      format is now version 4, and a stream's record carries its
      consumer groups after its entries — each group's name, its
      last-delivered ID, its consumer names, and its pending
      entries with their recorded delivery times and delivery
      counts, so a group restored from a snapshot reports the same
      idle times and counts it had when saved and keeps working
      from the same cursor. Version 1, 2, and 3 snapshots still
      load (a version 3 snapshot's streams just come back without
      their groups, which the AOF replay then rebuilds, as
      before), and the same bytes ride a replication full sync.
      One honest note: when both a snapshot and an AOF are
      present, the AOF replay after the snapshot load still
      re-delivers entries the snapshot already restored, so
      delivery counts go up by one per replay, as they always
      have; a restart from the snapshot alone is exact.
- [x] `XGROUP SETID` for consumer groups (0.72.0): `XGROUP SETID
      key group id` moves a group's last-delivered ID — `$` for
      the stream's top ID, or an explicit `ms-seq` — so the next
      `>` read delivers the entries after it, including entries
      already delivered once; the pending list is untouched, so
      entries already delivered stay pending for their consumers.
      A missing key or group is a `NOGROUP` error. A real move is
      AOF-logged and replicated and invalidates a `WATCH`, and
      survives a restart through the AOF and through RDB snapshots
      (the cursor is part of the group the snapshot carries); a set
      to the ID the group already holds changes nothing, so it is
      not logged and does not invalidate a `WATCH`. The
      `ENTRIESREAD` option arrived in 0.78.0. The remaining
      `XGROUP` subcommands (`DELCONSUMER`, `CREATECONSUMER`)
      arrived in 0.74.0 and 0.75.0.
- [x] `XGROUP DESTROY` for consumer groups (0.73.0): `XGROUP
      DESTROY key group` drops a whole consumer group — its
      cursor, its consumers, and its pending list — and answers
      `1`, or `0` when there was no such group. The stream and
      its entries survive, and the name can be created again
      afterwards. A missing key is a `NOGROUP` error, as for the
      other group commands. A real destroy is AOF-logged and
      replicated and invalidates a `WATCH`, and survives a restart
      through the AOF and through RDB snapshots (a destroyed group
      is simply absent from the snapshot); destroying a group
      that does not exist changes nothing, so it is not logged
      and does not invalidate a `WATCH`. The last `XGROUP`
      subcommand (`CREATECONSUMER`) arrived in 0.75.0.
- [x] `XGROUP DELCONSUMER` for consumer groups (0.74.0):
      `XGROUP DELCONSUMER key group consumer` drops one consumer
      from a group and, with it, the pending entries it held, and
      answers how many pending entries the consumer had — `0`
      when it had none, or when there was no such consumer. As in
      real Redis, the deleted consumer's pending entries become
      unclaimable: they are removed from the pending list, not
      left pending for another consumer to claim, so claim or
      acknowledge them before deleting the consumer. The group,
      its cursor, the other consumers and their pending entries
      survive, and the stream is untouched. A missing key or group
      is a `NOGROUP` error. A real delete is AOF-logged and
      replicated and invalidates a `WATCH`, and survives a restart
      through the AOF and through RDB snapshots (the snapshot
      carries the group's consumer list and pending list);
      deleting a consumer that does not exist changes nothing, so
      it is not logged and does not invalidate a `WATCH`. The
      last `XGROUP` subcommand (`CREATECONSUMER`) arrived in
      0.75.0.
- [x] `XGROUP CREATECONSUMER` for consumer groups (0.75.0):
      `XGROUP CREATECONSUMER key group consumer` creates a
      consumer on a group before it ever reads — as in real
      Redis a consumer otherwise comes into being only when it
      first reads — and answers `1`, or `0` when the consumer
      already existed. The consumer holds no pending entries
      until a `>` read delivers some to it. A missing key or
      group is a `NOGROUP` error. A real create is AOF-logged
      and replicated and invalidates a `WATCH`, and survives a
      restart through the AOF and through RDB snapshots (the
      snapshot carries the group's consumer list); creating a
      consumer that already exists changes nothing, so it is
      not logged and does not invalidate a `WATCH`. With it,
      every `XGROUP` subcommand in real Redis is implemented.
- [x] `XINFO CONSUMERS` for consumer groups (0.76.0): `XINFO
      CONSUMERS key group` answers one entry per consumer, in
      the order the consumers first read (or were created), each
      as a flat `[name, pending, idle, inactive]` array, as real
      Redis answers it over RESP2. `pending` is how many of the
      group's pending entries the consumer holds; `idle` is the
      milliseconds since the consumer last attempted to interact
      (an `XREADGROUP` or `XCLAIM`, whether or not it got
      anything back) and `inactive` the milliseconds since it
      last successfully read (an `XREADGROUP` that delivered
      entries). Each consumer now carries its own seen and active
      times, stamped at creation and refreshed by reads and
      claims; a snapshot restores the consumer names but not the
      times, so a restored consumer reads as just seen, at load
      time, and the snapshot format stays version 4. A missing
      key or group is a `NOGROUP` error. Read-only, so no AOF,
      RDB, or replication change was needed, and it is safe to
      run on a replica. Limitation: the `STREAM` and `GROUPS`
      subcommands are not implemented yet — cinder does not track
      the per-group entries-read counter or the stream's
      entries-added and max-deleted-entry-id that they would
      report.
- [x] `XINFO STREAM` and `XINFO GROUPS` for consumer groups
      (0.77.0): `XINFO STREAM key` answers a flat
      `[length, last-generated-id, max-deleted-entry-id,
      entries-added, groups, first-entry, last-entry]` array, as
      real Redis answers it over RESP2, and `XINFO GROUPS key`
      answers one flat `[name, consumers, pending,
      last-delivered-id, entries-read]` array per group, in
      creation order. Every `XADD` now counts towards the
      stream's entries-added (including entries a `MAXLEN` trim
      takes away again, whose highest ID becomes the
      max-deleted-entry-id), and every `XREADGROUP` with `>`
      counts towards the group's entries-read (a pending re-read
      does not); a group that never read reports entries-read as
      nil, as in Redis 7.0. `STREAM` errors on a missing key, as
      in real Redis; `GROUPS` answers an empty array for one. The
      snapshot format is now version 5: a stream's record carries
      its entries-added and max-deleted-entry-id, and each group
      its entries-read, so all three survive a restart; version
      1, 2, 3, and 4 snapshots still load (a version 4
      snapshot's streams come back with entries-added equal to
      the entries the snapshot carries and their groups never
      having read). The loader also creates an empty stream
      before restoring its groups, so a stream created empty by
      `XGROUP CREATE MKSTREAM` now survives a snapshot — before,
      the loader called the snapshot corrupt and dropped the
      whole snapshot. `XINFO HELP` lists the four
      subcommands. Both are read-only, so no AOF or replication
      change was needed, and they are safe to run on a replica.
      Limitation: a stream is a flat array, not a radix tree, so
      `XINFO STREAM` has no `radix-tree-keys`/`radix-tree-nodes`
      fields; a full sync rebuilds a replica's streams from
      `XADD`s only, so its groups (and their entries-read) come
      back only through the live command stream, not a fresh
      full sync.
- [x] `XGROUP SETID ENTRIESREAD` for consumer groups (0.78.0):
      `XGROUP SETID key group id [ENTRIESREAD entries-read]` sets
      a group's entries-read counter as well as its last-delivered
      ID, so a group rebuilt from a snapshot or a replica can be
      given the count it had; without the option the counter is
      unchanged, and a group that never read still reports nil in
      `XINFO GROUPS`. A non-negative integer is required (a
      negative or non-integer value is an error, as is any other
      option name). A set that changes only the counter is still
      a real write: it is AOF-logged with the full command and
      replicated, invalidates a `WATCH`, and survives a restart
      through the AOF and through version 5 RDB snapshots, which
      already carried each group's entries-read since 0.77.0; a
      set that changes neither the ID nor the counter changes
      nothing, so it is not logged and does not invalidate a
      `WATCH`. No snapshot format change was needed.

- [x] `XTRIM` for streams (0.79.0): `XTRIM key MAXLEN [~]
      threshold` trims the oldest entries of a stream until at most
      `threshold` remain and answers how many were removed — the
      standalone form of the `MAXLEN` trim `XADD` already had, so
      the trim loop is now a shared helper (`stream_trim_front`)
      used by both. The highest ID trimmed away becomes the
      stream's `max-deleted-entry-id`, trimming to `0` deletes the
      key, the key's TTL is preserved when it survives, and a trim
      that removes nothing changes nothing, so it is not logged
      and does not invalidate a `WATCH`. Trimmed entries stay in
      the consumer groups' pending lists (Redis's `KEEPREF`
      behaviour, the default there); a pending read already skips
      entries that are no longer in the stream. A real trim is
      AOF-logged and replicated and invalidates a `WATCH`, and
      survives a restart through the AOF and through RDB snapshots
      (the snapshot carries the entries that remain). Only the
      `MAXLEN` strategy is implemented so far; `MINID` and the
      `KEEPREF` / `DELREF` / `ACKED` options arrived in 0.80.0.

- [x] `XTRIM` `MINID` and the `KEEPREF` / `DELREF` / `ACKED` options
      (0.80.0): `XTRIM key MINID [~ | =] threshold [KEEPREF | DELREF |
      ACKED]` trims every entry with an ID below `threshold` (a bare
      ms means `ms-0`), and both strategies now take one ref option:
      `KEEPREF` (the default) leaves trimmed entries in the groups'
      pending lists, `DELREF` drops each trimmed entry from every
      pending list as it goes, and `ACKED` trims only entries no
      group still holds pending, stopping at the first pending entry
      since entries leave in ID order. The trim loop is now one
      shared helper per strategy (`stream_trim_front_mode` /
      `stream_trim_minid`, dropping through `stream_drop_front`),
      so `XADD`'s `MAXLEN` keeps its `KEEPREF` behaviour unchanged.
      A real trim is AOF-logged and replicated and invalidates a
      `WATCH`, and survives a restart through the AOF and through
      RDB snapshots, as `MAXLEN` already did. Limitation: `XADD`'s
      `MAXLEN` still always keeps refs — the options are only on
      `XTRIM` so far.

- [x] `XADD` `MAXLEN` ref options (0.81.0): `XADD`'s `MAXLEN`
      trim now takes the same `KEEPREF` / `DELREF` / `ACKED`
      option `XTRIM` gained in 0.80.0, in the same place —
      after the threshold — retiring that release's
      limitation. `store_xadd` takes the ref mode through to
      the shared `stream_trim_front_mode` helper, so the
      `KEEPREF` default path is byte-identical to before;
      the RDB loader passes `KEEPREF` (it never trims).
      A second ref option is a syntax error, as in `XTRIM`.

- [x] RDB consumer times (0.82.0): format version 6 carries each
      stream consumer's last-interaction (`seen_time`) and
      last-successful-read (`active_time`) times — two absolute
      ms-since-epoch int64s after the consumer's name in the
      snapshot — so `XINFO CONSUMERS` reports the idle/inactive
      times a consumer had when saved instead of reading as just
      seen after a restart, retiring that command's recorded
      limitation. `store_xgroup_restore` takes the recorded times
      (NULL for pre-v6 snapshots, which still restore consumers
      as just seen, as before); a negative time is corrupt and
      rejects the snapshot. The same bytes flow through `BGSAVE`
      and a replication full sync, which both serialize through
      `rdb_serialize`. Limitation: the times are absolute
      wall-clock ms, so a snapshot restored on a machine whose
      clock is skewed reads skewed idle/inactive times until the
      consumers next interact.
- [x] Replication backlog survives a clean primary restart (0.83.0):
      on a clean shutdown the run id, master offset and backlog bytes
      are written to `repl-backlog` in the data dir (temp file plus
      rename, so a crash mid-write never leaves a torn file) and
      reloaded, then consumed, on startup, so a replica that
      reconnects after the primary restarts still gets `+CONTINUE`
      with only the missed bytes instead of a full sync; `INFO`
      reports `repl_backlog_restored:1` when a boot reloaded one. A
      corrupt file is ignored and the next start takes a fresh run
      id; restarting with a smaller `--repl-backlog-size` keeps only
      the newest bytes that fit, and with the backlog disabled only
      the run id and offset survive. Limitation: an unclean stop
      still takes a fresh run id and forces a full sync, and an
      offset that aged out of the 1 MB window still full-syncs — the
      persistence extends partial resync across restarts, not past
      the backlog window.
- [x] Batched AOF appends (0.84.0): `aof_append` encodes each
      command's RESP record into a staging buffer instead of
      malloc'ing a buffer and `write()`ing it to the file per command,
      and the loop writes the whole batch to the file in one `write()`
      once per iteration, before waking the flush thread — so a
      50-deep pipeline costs one file write instead of fifty, and
      pipelined SET under `everysec` measures ~205k ops/sec on the
      same VM (up from ~115k, against ~240k for real Redis 8.12.0 in
      the 0.13.0 session), closing the ~1.4x gap the roadmap carried
      since 0.13.0. The flush thread only ever claims a sync covers
      the appends whose bytes actually reached the file (a separate
      written count), so a sync that runs while bytes are still staged
      cannot mark them durable. The same change fixed a missed-wakeup
      race it introduced at first: the thread could consume a sync
      request while the bytes were still staged, and the loop's kick
      then found no request flagged, so a deferred reply stayed
      parked forever — the thread now re-checks for unsynced bytes
      before sleeping under `always`, and the flush re-flags a request
      when it lands bytes no sync covers yet. Under `everysec` the
      one-second cadence still rules, so nothing about that policy's
      sync timing changed.
- [x] RDB snapshot checksum (0.85.0): format version 7 appends a
      CRC64 checksum (Jones polynomial, as in real Redis) of every
      byte before it as 8 little-endian bytes after the end marker,
      so a torn or bit-rotted snapshot is detected instead of
      loading silently wrong — a single flipped byte inside a value
      still parses, so only the checksum catches it. The loader
      verifies the checksum before any record is parsed, so a
      corrupt version 7 snapshot loads nothing at all instead of a
      half-parsed dataset; a corrupt snapshot is still only a
      warning at startup and the AOF replay that follows fills the
      gap. `SAVE` appends the checksum after a read-back pass over
      the temp file, so it keeps streaming straight to disk, and
      `BGSAVE`'s serialize step appends it to the in-memory bytes,
      so both paths write identical files. Version 1–6 snapshots
      still load, checked by parsing only, as before. Limitation:
      a version 6 or older snapshot has no checksum, so corruption
      in one is caught only when it breaks parsing.
- [x] `INFO` reports `rdb_last_save_time` (0.86.0): the Unix epoch
      seconds of the last successful `SAVE` or `BGSAVE`, as in real
      Redis, `0` until the first save lands in this process. It only
      moves on a save that actually landed — a failed `BGSAVE` leaves
      it alone, unlike `last_bgsave_time_ms`, which records when the
      last background save finished either way. The drain path already
      drops a parked reply whose client is gone, matched by fd and
      generation — the disconnect-storm test exercising it is 0.87.0,
      below.
- [x] Epoll disconnect-storm test for the deferred `always`-policy
      replies (0.87.0): 32 clients pipeline five SETs each and close
      without reading, so their +OKs are still parked when they go
      away, and a fresh client reusing a dead client's fd sees only
      its own replies — the drain drops a parked reply whose client
      is gone, matched by fd and generation, so no reply is ever
      written to a closed fd and no stale entry stays in the queue;
      the storm's writes still land, and `INFO` reports
      `aof_deferred_replies:0` and `aof_pending_appends:0` once the
      sync lands.
- [x] `WATCH` create-plus-delete round trip (0.88.0): a deletion
      leaves a tombstone version behind — the store remembers the
      last 1024 deleted keys with the sequence their deletion
      stamped, every real key removal notes one (DEL, expiry, LRU
      eviction, a container emptied to nothing), and `WATCH` reads
      the tombstone version for a missing key — so a watched key
      that did not exist, was created and deleted again before
      `EXEC`, aborts the transaction instead of reading as version
      0 again, and a delete-plus-recreate aborts too. A watch taken
      after the round trip records the tombstone version, so it is
      not spuriously dirty, and a no-op write still does not
      invalidate a watch. Limitation: the table holds 1024
      tombstones, so under very heavy delete churn a round trip
      older than the table can still slip past a watch. Next: RDB
      snapshots.
- [x] `GEOSEARCH` / `GEORADIUS` bounding-box pre-filter (0.90.0):
      the scan is still O(N) in the size of the set — Redis prunes
      by geohash cell, cinder does not — but the shape's
      latitude/longitude bounding box is computed once per search
      and a member outside it skips the haversine, so a small
      search over a large worldwide set costs ~1 ms instead of
      ~3 ms (20k members, median of repeated runs on the same
      host: a 100 km radius search 1.0 ms, a 1000 km radius search
      1.5 ms, a 200x200 km box 1.0 ms). A circle's box is a
      superset of the circle — the longitude half-extent is
      bounded at the latitude nearest the pole the circle
      reaches, where a degree of longitude is shortest, and is
      clamped to 180 when the circle reaches a pole — and a box
      search's box is the inside test itself, so the results are
      unchanged; the sharp case is a member at (55, 85) inside a
      1000 km circle around (0, 80), 55 degrees of longitude
      away, past the bound a naive cos(centre-latitude) extent
      would give. All six search commands share the one scan, so
      `GEOSEARCH` / `GEOSEARCHSTORE` / `GEORADIUS` /
      `GEORADIUSBYMEMBER` and the `_RO` variants all benefit.
      Limitation: the scan still decodes every member's geohash
      score, so a search over a huge set still costs O(N) decode
      work; true geohash-cell pruning would need the skip list
      ordered by score to serve range scans.

- [x] `EXPIRE` / `PEXPIRE` conditions (0.91.0): the Redis 7
      `NX` / `XX` / `GT` / `LT` options on both commands —
      `NX` sets the expiry only when the key has none, `XX`
      only when it has one, `GT` only when the new expiry is
      later than the current one, `LT` only when it is earlier,
      with a key that has no expiry counting as infinite for
      `GT` / `LT` (the same rule the hash-field `HEXPIRE`
      conditions already use). A condition not met answers `0`
      and changes nothing, so it is not AOF-logged or replicated
      and does not invalidate a `WATCH`; setting the expiry the
      key already has answers `1` without touching the version
      either. The raw command is logged when it changes state,
      so AOF replay and live replication reproduce it.
      Limitation: `EXPIREAT` / `PEXPIREAT` do not exist yet, so
      the conditions are not available in absolute-time form.

- [x] `GEOSEARCH` / `GEORADIUS` geohash-cell pruning (0.93.0):
      the search now prunes by geohash cell, as in Redis, instead
      of decoding every member: a cell at step k is one contiguous
      score range, so the skip list serves the ranges of the 3x3
      neighbourhood of the centre cell at the finest step whose
      cells are at least as wide as the shape's half-extents in
      each axis, and the ranges are merged where they overlap or
      touch, so a member is visited at most once and a
      `COUNT ... ANY` search still sees (score, member) order. On
      a 200k-member worldwide set a 100 km radius search costs
      0.04 ms instead of ~90 ms, a 200x200 km box 0.05 ms, and a
      1000 km radius search 2.7–4.1 ms (mostly collecting and
      replying its 843 hits), medians of repeated runs on the same
      host. The sharp case is a member at exactly longitude 180 or
      latitude 85.05112878, which encodes to a score at or above
      2^52, outside every cell range: when the shape reaches the
      top latitude or the antimeridian the search also scans the
      overflow scores in [2^52, 2^52 + 2^53]. All six search
      commands share the one scan, so `GEOSEARCH` /
      `GEOSEARCHSTORE` / `GEORADIUS` / `GEORADIUSBYMEMBER` and the
      `_RO` variants all benefit. Limitation: a shape too large
      for any cell cover (a radius past half the earth) still falls
      back to the full scan.

- [x] `XDEL` / `XAUTOCLAIM` (0.94.0): the last two stream
      commands were missing, so a stream entry could only leave
      through a trim. `XDEL key id [id ...]` deletes entries by
      ID and answers how many went (a repeated ID counts once, a
      missing one for nothing); the deleted IDs stay in the
      consumer groups' pending lists, as in Redis, the highest
      one becomes the stream's `max-deleted-entry-id`, and
      deleting the last entry leaves an empty stream behind
      instead of dropping the key, so the top ID and the groups
      survive. `XAUTOCLAIM key group consumer min-idle-time
      start [COUNT count] [JUSTID]` sweeps a group's PEL from
      `start`, claiming the entries idle strictly longer than
      `min-idle-time` for the consumer (up to `COUNT`, default
      100, at most `COUNT` * 10 entries examined, as in Redis)
      and dropping pending entries whose stream entry is gone,
      answering `[next-start, claimed, deleted]` — `next-start`
      is the first pending entry the sweep did not reach, or
      `0-0` at the end of the PEL — and `JUSTID` answers only
      the IDs and leaves the delivery counts alone, as in Redis.
      Both commands are AOF-logged and replicated when they
      change state, and both are covered by the smoke tests.
      Limitation: a sweep continued from its cursor does not
      revisit entries it skipped as not idle yet, as in Redis —
      run the scan again from `0-0` to pick those up.
- [x] Re-benchmark against real Redis (0.95.0): the 0.16.0 table
      was five releases stale, so the comparison was re-run with
      the same tool (`tools/bench.py`, 5,000 requests per
      operation, pipeline depth 50, mean of 3 runs each) against
      real Redis 7.0.15, installed from `apt` for this run — the
      8.12.0 in the old table was not re-measured. Sequential
      `SET` and `GET` are at parity; `INCR` is ~15% behind,
      `LPUSH` ~31% and `HSET` ~33% behind; pipelined `SET` is
      ~24% behind and pipelined `GET` is at parity. The new
      numbers are recorded in the Benchmarks section, with the
      old table kept below them. The `always` column was not
      re-measured: a sequential write still waits on one
      `fdatasync` per write on this disk, so it would measure
      the disk, not the code.
- [x] Close the sequential latency gap vs real Redis (0.96.0):
      the pipelined numbers were already at or above Redis, so
      the per-command work was not the gap — the gap was
      round-trip latency, one extra `epoll_wait` cycle per
      sequential request. Three changes: after a client's read
      batch is processed, the loop tries one non-blocking write
      of that client's pending output at once instead of leaving
      it for the next iteration's `EPOLLOUT` turn (a pipeline
      still costs one write, not one per command; a partial write
      leaves the rest buffered for the `EPOLLOUT` branch, and
      replies parked on an `always` sync never reach the output
      buffer until their sync lands, so nothing overtakes one);
      accepted client sockets, and the outbound replication
      socket, set `TCP_NODELAY`, as real Redis does, so a small
      reply never waits on Nagle for an ACK; and `HSET` does the
      field-dict lookup once — `hash_put` now reports whether
      the stored state moved, so the no-op check that used to
      look the field up a second time is gone. Re-measured with
      the same tool (mean of 6 runs each): sequential `INCR` /
      `LPUSH` / `HSET` are now within ~7% of Redis 7.0.15
      (`GET` at parity, `SET` ~18% behind), and the numbers are
      recorded in the Benchmarks section. The pipelined columns
      swung too wildly on this host to conclude anything from
      them this session (both servers ranged ~63k–272k).
- [x] Close the sequential `SET` gap vs real Redis (0.97.0): profiling
      showed a plain `SET` did two store lookups — the handler ran
      `store_exists` unconditionally even though only `NX`/`XX` need
      it, and `store_set_len` hashed the key twice (once to find it,
      once to place it). The handler now checks existence only when
      `NX` or `XX` was given, and `store_set_len` hashes once and
      shares it between the lookup (`store_find_hashed`) and the
      insert. Re-measured with the same tool (20,000 requests per
      operation, mean of 3 runs): sequential `SET` is ~20% behind
      Redis 7.0.15 on that bench, about where it was at 0.96.0 — but
      that session's host was heavily loaded and every ratio moved at
      once, including ops whose code did not change, so the short
      bench is mostly measuring the host. The longer `SET`-only run
      (50,000 sequential `SET`s, the two servers interleaved round by
      round) is the cleaner signal: cinder went from ~28% behind
      Redis before the change to at parity or a little ahead after
      it. Both measurements are recorded honestly in the Benchmarks
      section; the remaining per-command costs (AOF encode, reply
      formatting, per-key allocations) are untouched and are the
      next place to look if the gap reappears on a quieter host.
- [x] `TYPE` / `RENAME` / `RENAMENX` (0.98.0): three basic key
      commands were missing, so a client could not ask what a key
      holds or move a key to a new name. `TYPE` answers the value's
      type (`string`, `list`, `set`, `hash`, `zset`, `stream`, or
      `none` when missing), from the `store_type` helper the
      wrong-type checks already used. `RENAME` moves the entry
      itself — value, type, TTL and LRU clock travel with it — to
      the new name, overwriting the destination whatever it held,
      and `RENAMENX` does the same only when the destination does
      not exist, answering `1` when it renamed and `0` when it did
      not. Renaming a missing source is an error (`ERR no such
      key`), as is renaming a key to itself, and a rename that
      moves nothing logs nothing; a real rename is AOF-logged and
      replicated as the raw command, so a replay renames the same
      key and the replica matches exactly. The source key notes a
      tombstone and the moved entry gets a new version, so a
      `WATCH` on either name sees the change, including the
      create-plus-delete round trip that ends in a rename.
- [x] `COPY` / `UNLINK` (0.99.0): two more basic key commands. `COPY`
      deep-copies the value at the source to the destination, whatever
      type it holds — strings (including HyperLogLog values, which are
      strings), lists, sets, hashes (each field's expiry travels
      too), sorted sets, and streams (entries, top ID, entries-added
      and max-deleted ID, but no consumer groups, as in Redis) — and
      keeps the source's TTL, answering `1` when it copied and `0`
      when the source is missing or the destination exists without
      `REPLACE`. Copying a key to itself is an error, as is any
      option other than `REPLACE`. The copy is built whole before
      the store is touched, so an out-of-memory failure leaves the
      dataset exactly as it was. `UNLINK` deletes keys like `DEL`
      (same replies, logging, replication, and `WATCH` invalidation),
      only synchronously: cinder is single-threaded with no
      reclamation thread, so there is no background free to hand the
      work to, and the README says so plainly instead of pretending
      otherwise. A real copy invalidates a `WATCH` on the
      destination but not on the source, which it leaves untouched.
      Limitation (fixed in 0.100.0): there was as yet no `OBJECT`, so
      the key-command set was not yet complete.
- [x] `OBJECT` (0.100.0): key introspection. `OBJECT ENCODING` answers
      the value's real internal representation — `raw` for a string,
      `quicklist` for a list, `hashtable` for a set or hash, `skiplist`
      for a sorted set, `stream` for a stream — and `nil` for a missing
      key. The names are the Redis ones, and the README table says
      plainly where cinder's structure differs from the name: strings
      have a single heap-buffer representation (no `int`/`embstr`), and
      a list is one circular buffer rather than a linked list of
      listpacks. `OBJECT IDLETIME` answers whole seconds since the key
      was last read or written, from a wall-clock stamp (`last_access_ms`
      on the entry) that `entry_access` keeps next to the logical LRU
      clock at every site that used to stamp the clock alone — the
      logical clock counts accesses, not seconds, so it cannot answer
      this on its own, and the eviction order it drives is unchanged.
      `OBJECT` is a read: it is not AOF-logged or replicated, it does
      not invalidate a `WATCH`, and it does not stamp the key — stamping
      it would make `IDLETIME` always answer 0. `OBJECT REFCOUNT` and
      `OBJECT FREQ` are honest errors, not invented numbers: cinder
      tracks no reference counts and evicts by LRU, not LFU. A missing
      key answers `nil` for every subcommand, as in Redis.
- [x] `SMISMEMBER` (0.101.0): multi-membership check, Redis 6.2.
      `SMISMEMBER key member [member ...]` answers one `1`/`0` per
      member, in order, as an array — `0` for every member when the
      key is missing, a duplicate member answered once per occurrence.
      Each member is one O(1) dict lookup through the same
      `store_sismember` `SISMEMBER` uses, and the key's type is probed
      once up front so a wrong-type key errors before any reply bytes
      are written. A read: nothing is AOF-logged or replicated, no
      `WATCH` is invalidated, and it is safe to run on a replica.
- [x] `SRANDMEMBER` (0.102.0): random member(s) from a set, the set
      counterpart to `ZRANDMEMBER` (0.34.0) — the set command family
      had no random sampling while the sorted-set family did.
      `SRANDMEMBER key [count]` answers one random member as a bulk
      string, or `count` of them as an array: a positive count returns
      distinct members (at most the whole set), a negative count
      samples with replacement so members may repeat, `0` returns an
      empty array, and a missing key answers `nil` (bare) or an empty
      array (with a count). Distinct sampling is a partial
      Fisher-Yates shuffle over indexes into the set's member array,
      as in `ZRANDMEMBER`, except the member array is directly
      indexable so no skip-list rank lookup is involved. A read:
      nothing is AOF-logged or replicated, no `WATCH` is invalidated,
      and it is safe to run on a replica. There is no `WITHSCORES`
      option — sets have no scores — and a non-integer count is the
      same `value is not an integer or out of range` error
      `ZRANDMEMBER` gives.
- [x] `SPOP` (0.103.0): remove and return random member(s) from a
      set, the mutating counterpart to `SRANDMEMBER` (0.102.0).
      `SPOP key [count]` answers one popped member as a bulk string,
      or `count` of them as an array: a positive count pops distinct
      members (at most the whole set), `0` returns an empty array and
      removes nothing, a negative count is the `value is out of range`
      error real Redis gives, and a missing or empty key answers `nil`
      (bare) or an empty array (with a count); popping the last member
      deletes the key, as in `SREM`. The members are picked by the
      same partial Fisher-Yates shuffle `SRANDMEMBER` uses, picked
      first and removed after, so an out-of-memory failure while
      picking leaves the set untouched. A real pop is a write: it is
      AOF-logged and replicated as `SREM` with the members it actually
      popped, as in real Redis, so a replay or a replica removes
      exactly those members instead of re-rolling the random choice —
      the raw `SPOP` command cannot be logged, because a replay would
      pop different members and the set would come back wrong. The
      rewrite needs more argv slots than `SPOP` arrived with, so
      unlike `XADD`'s in-place rewrite it is stashed for the caller
      that logs the command (`propagate_command`, which also forwards
      the rewritten form to replicas; `EXEC` already re-encodes from
      argv, so a queued `SPOP` flows through the same path), and a
      pop that removes nothing logs nothing and does not invalidate a
      `WATCH`.
- [x] `SDIFF` / `SDIFFSTORE` (0.104.0): the set difference family,
      the plain-set counterpart to `ZDIFF` / `ZDIFFSTORE` (0.49.0 /
      0.54.0) — the set family had no multi-set operation while the
      sorted-set family did. `SDIFF key [key ...]` answers the
      members of the first set that are in none of the other sets, in
      the first set's insertion order; a missing key counts as an
      empty set, and a non-set key is a `WRONGTYPE` error, checked
      for every input before any set is read so a bad key errors
      before any reply bytes are written. Each member is tested with
      `store_sismember`, which answers `0` for a missing key, so the
      missing-key case needs no special casing. `SDIFFSTORE
      destination key [key ...]` stores that difference and answers
      the number of members stored: the destination is overwritten
      whatever it held and its TTL is cleared, it may be one of the
      inputs since the difference is computed before the destination
      is touched, and an empty result deletes it instead of leaving
      an empty set. The difference itself is deterministic, so the
      raw command is what is AOF-logged and replicated — no rewrite
      like `SPOP` needs. Only a real change is written: a store
      that reproduces the destination exactly (same members, order
      aside, since sets are unordered) changes nothing, so it is not
      logged, not replicated, and does not invalidate a `WATCH`, as
      in `ZDIFFSTORE`.
- [x] `SINTER` / `SINTERSTORE` (0.105.0): the set intersection
      family, the plain-set counterpart to `ZINTER` / `ZINTERSTORE`
      (0.49.0 / 0.54.0) — the same shape as `SDIFF` / `SDIFFSTORE`
      (0.104.0), with the membership test inverted. `SINTER key [key
      ...]` answers the members present in every input set, in the
      first set's insertion order; a missing key counts as an empty
      set, so one missing input makes the answer empty, and a
      non-set key is a `WRONGTYPE` error, checked for every input
      before any set is read. Each member is tested with
      `store_sismember`, which answers `0` for a missing key, so the
      missing-key case needs no special casing. `SINTERSTORE
      destination key [key ...]` stores that intersection and
      answers the number of members stored: the destination is
      overwritten whatever it held and its TTL is cleared, it may be
      one of the inputs since the intersection is computed before
      the destination is touched, and an empty result deletes it
      instead of leaving an empty set. The intersection itself is
      deterministic, so the raw command is what is AOF-logged and
      replicated — no rewrite like `SPOP` needs. Only a real change
      is written: a store that reproduces the destination exactly
      (same members, order aside, since sets are unordered) changes
      nothing, so it is not logged, not replicated, and does not
      invalidate a `WATCH`, as in `ZINTERSTORE`.
- [x] `SUNION` / `SUNIONSTORE` (0.106.0): the set union family,
      completing the plain-set multi-set operations alongside
      `SDIFF` / `SDIFFSTORE` (0.104.0) and `SINTER` / `SINTERSTORE`
      (0.105.0), and the plain-set counterpart to `ZUNION` /
      `ZUNIONSTORE`. `SUNION key [key ...]` answers every member of
      every input set, each once, in first-seen order — each
      input's members in its insertion order, skipping any member
      an earlier input already contributed; a missing key counts as
      an empty set, and a non-set key is a `WRONGTYPE` error,
      checked for every input before any set is read. The shared
      `collect_sunion` helper tests each member against the earlier
      inputs with `store_sismember`, which answers `0` for a
      missing key, so the missing-key case needs no special casing
      and naming the same key twice contributes its members once.
      `SUNIONSTORE destination key [key ...]` stores that union and
      answers the number of members stored: the destination is
      overwritten whatever it held and its TTL is cleared, it may
      be one of the inputs (first or later) since the union is
      computed before the destination is touched, and an empty
      result deletes it instead of leaving an empty set. The union
      itself is deterministic, so the raw command is what is
      AOF-logged and replicated — no rewrite like `SPOP` needs.
      Only a real change is written: a store that reproduces the
      destination exactly (same members, order aside, since sets
      are unordered) changes nothing, so it is not logged, not
      replicated, and does not invalidate a `WATCH`, as in
      `ZUNIONSTORE`.
- [x] `SINTERCARD` (0.107.0): cardinality of a set intersection
      without returning the members, as in Redis 7.0 —
      `SINTERCARD numkeys key [key ...] [LIMIT limit]`, the
      counting counterpart to `SINTER` / `SINTERSTORE` (0.105.0).
      `numkeys` follows the `ZDIFF` / `ZINTER` convention (at
      least 1, and the keys must actually follow); the optional
      `LIMIT` stops counting as soon as the cardinality reaches
      it, `LIMIT 0` means no limit, and a negative limit is an
      error (`LIMIT can't be negative`), as in Redis. A missing
      key counts as an empty set, so one missing input makes the
      answer `0`, and a non-set key is a `WRONGTYPE` error,
      checked for every input before any set is read. The count
      iterates the smallest input set (the intersection can be
      no larger) and tests each member against the others with
      `store_sismember`, so a missing input answers `0` with no
      special casing and `LIMIT` can stop the scan early. A
      read, so nothing is AOF-logged or replicated and no
      `WATCH` is invalidated; safe to run on a replica.
- [x] `SMOVE` (0.108.0): move one member between sets, the
      set counterpart to `LMOVE` and the last plain-set command
      Redis has that cinder lacked — `SMOVE source destination
      member` answers `1` when the member moved, `0` when the
      source is missing or does not hold it, and in that case
      the destination is not created. A member the destination
      already holds still leaves the source and answers `1`;
      emptying the source deletes it; the destination is
      created when missing and both keys keep their TTLs. A
      wrong-type key at either end is a `WRONGTYPE` error and
      moves nothing: the destination is type-checked before
      membership (so it errors even for a member the source
      does not hold), while a missing source answers `0` before
      the destination is looked at, both as in Redis. The move
      itself is `store_smove`, which adds to the destination
      first — the step that can fail — so an out-of-memory
      failure leaves the source untouched, as in `store_lmove`.
      A real move is deterministic, so the raw command is what
      is AOF-logged and replicated, no rewrite like `SPOP`
      needs; only the keys that actually changed have their
      versions touched, so a `WATCH` on a destination that
      already held the member survives the move, and a
      same-key move of a present member answers `1` but
      changes nothing, so it is not logged, not replicated,
      and does not invalidate a `WATCH`, like `SADD` of a
      member already present.
- [x] `ZINTERCARD` (0.109.0): cardinality of a sorted-set
      intersection without returning the members, as in Redis
      7.0 — `ZINTERCARD numkeys key [key ...] [LIMIT limit]`,
      the sorted-set counterpart to `SINTERCARD` (0.107.0) and
      the counting counterpart to `ZINTER`. `numkeys` follows
      the `ZINTER` convention (at least 1, and the keys must
      actually follow); the optional `LIMIT` stops counting as
      soon as the cardinality reaches it, `LIMIT 0` means no
      limit, and a negative limit is an error (`LIMIT can't be
      negative`), as in Redis. Scores play no part. A missing
      key counts as an empty set, so one missing input makes
      the answer `0`, and a non-sorted-set key is a
      `WRONGTYPE` error, checked for every input before any
      set is read. The count iterates the smallest input set
      (the intersection can be no larger) and tests each member
      against the others with `store_zscore`, so a missing
      input answers `0` with no special casing and `LIMIT` can
      stop the scan early. A read, so nothing is AOF-logged or
      replicated and no `WATCH` is invalidated; safe to run on
      a replica. Next: audit the remaining Redis sorted-set
      commands for the next gap (for example `ZMPOP`/`BZMPOP`
      multi-key pop, if not already present).
- [x] `ZMPOP` (0.110.0): multi-key sorted-set pop, as in Redis
      7.0 — `ZMPOP numkeys key [key ...] <MIN|MAX> [COUNT count]`
      pops from the first non-empty sorted set in the list and
      answers `[key, [[member, score], ...]]` with nested pairs,
      unlike `ZPOPMIN` / `ZPOPMAX`'s flat array, or `nil` when
      every key is missing/empty. `COUNT` defaults to 1 and must
      be positive (the `ZPOPMIN` count convention); a count past
      the end pops the whole set, and popping the last member
      deletes the key. Keys are scanned in order, as in Redis: a
      missing key is skipped, a wrong-type key met before any
      non-empty set is a `WRONGTYPE` error that pops nothing, and
      keys after the one popped from are never looked at. The pop
      is deterministic — the first non-empty key and the popped
      members are fixed by the sorted order — so the raw command
      is what is AOF-logged and replicated, no rewrite like
      `SPOP` needs, and only a real pop is written: a `nil` pop
      changes nothing, so it is not logged, not replicated, and
      does not invalidate a `WATCH`, while a real pop touches the
      popped key's version through `store_zpop`. `BZMPOP` is
      honestly not implemented: cinder has no blocking-pop
      infrastructure to park on (no `BLPOP`/`BZPOPMIN`; only the
      stream-specific `XREAD`/`XREADGROUP` `BLOCK` parking), so
      it stays an unknown command rather than a fake
      non-blocking alias, and `COMMAND` does not list it. Next:
      `BZMPOP` on a real parked-client mechanism (generalizing
      the `XREAD` parking), or audit the remaining Redis
      sorted-set/list commands (for example `LMPOP`) for the
      next gap.
- [x] `LMPOP` (0.111.0): multi-key list pop, as in Redis 7.0 —
      `LMPOP numkeys key [key ...] <LEFT|RIGHT> [COUNT count]`
      pops from the first non-empty list in the list and answers
      `[key, [element, ...]]`, or `nil` when every key is
      missing/empty, mirroring `ZMPOP` (0.110.0). `COUNT` defaults
      to 1 and must be positive; a count past the end pops the
      whole list, and popping the last element deletes the key.
      Keys are scanned in order: a missing key is skipped, a
      wrong-type key met before any non-empty list is a
      `WRONGTYPE` error that pops nothing, and keys after the one
      popped from are never looked at. The pop is deterministic —
      the first non-empty key and the popped elements are fixed by
      list order — so the raw command is what is AOF-logged and
      replicated, no rewrite like `SPOP` needs, and only a real
      pop is written: a `nil` pop changes nothing, so it is not
      logged, not replicated, and does not invalidate a `WATCH`,
      while a real pop touches the popped key's version through
      `store_lpop`/`store_rpop` (tombstoned when emptied).
      `BLMPOP` is honestly not implemented for the same reason as
      `BZMPOP`: no blocking-pop infrastructure to park on, so it
      stays an unknown command and `COMMAND` does not list it.
      Next: `BLMPOP`/`BZMPOP` on a real parked-client mechanism
      (generalizing the `XREAD` parking), or audit the remaining
      Redis list commands for the next gap.
- [x] `BLMPOP` / `BZMPOP` (0.112.0): blocking multi-key pop, as
      in Redis 7.0 — `BLMPOP timeout numkeys key ... <LEFT|RIGHT>
      [COUNT count]` and `BZMPOP timeout numkeys key ... <MIN|MAX>
      [COUNT count]`, retiring the 0.110.0/0.111.0 limitation.
      The `XREAD` `BLOCK` parking generalizes: a parsed
      `MpopBlock` parks on the client (EPOLLIN dropped,
      EPOLLRDHUP kept, so a disconnect drops the waiter), and
      the loop re-checks parked clients every iteration in
      client order, so earlier waiters pop first and a wake-up
      costs at most one iteration after the push/ZADD. `timeout`
      is seconds as a double (`0` waits forever, negative is
      `timeout is negative`); a timeout answers a nil array and
      changes nothing. Data already there pops at once, `COUNT`
      does not wait for the full count, and a wrong-type key
      errors at once — but one that turns wrong-type while
      parked is skipped on re-check, so a later key can still
      release the waiter instead of erroring it. `LMPOP`/`ZMPOP`
      and the blocking forms now share one parse/try helper
      (`mpop_parse`/`mpop_try`). A real pop is AOF-logged and
      replicated rewritten as the plain `LMPOP`/`ZMPOP` it
      performed (verified in the AOF: no `BLMPOP` record), so
      replay and replicas never park; inside `MULTI` the
      blocking form tries once at `EXEC` and answers nil when
      empty, as in Redis. Limitations: waiters are re-checked
      by polling each loop iteration rather than signalled per
      key (at most one iteration / 100 ms epoll timeout of
      wake latency), waiter order is client-array order, which
      compaction on disconnect can perturb, and there is still
      no single-key `BLPOP`/`BRPOP`/`BZPOPMIN`/`BZPOPMAX` — the
      parked mechanism now exists to build them on. Next: those
      single-key blocking pops, or audit the remaining Redis
      list/zset commands for the next gap.
- [x] `BLPOP` / `BRPOP` / `BZPOPMIN` / `BZPOPMAX` (0.113.0): the
      single-element blocking pops, retiring the last limitation
      of 0.112.0, on the same parked-client mechanism as
      `BLMPOP`/`BZMPOP` — `BLPOP key [key ...] timeout` (and
      `BRPOP`, `BZPOPMIN`, `BZPOPMAX`) scans the keys in order,
      pops exactly one element/member from the first non-empty
      list/sorted set, and answers flat (`[key, element]` /
      `[key, member, score]`, not the nested multi-key reply).
      `timeout` is last, seconds as a double (`0` waits forever,
      negative is `timeout is negative`, non-numeric is
      `timeout is not a float or out of range`); a timeout
      answers a nil array and changes nothing. Data already
      there pops at once, a wrong-type key met before any
      poppable key errors at once, and one that turns wrong-type
      while parked is skipped on re-check so a later key can
      still release the waiter — the same choices as `BLMPOP`.
      `mpop_parse`/`mpop_try` grew a `single` mode (count fixed
      at 1, flat reply) and record which key popped, so a real
      pop is AOF-logged and replicated rewritten as the plain
      `LPOP`/`RPOP`/`ZPOPMIN`/`ZPOPMAX` on that key — replay and
      replicas never park, and a nil pop logs nothing and
      invalidates no `WATCH`. Inside `MULTI` the command tries
      once at `EXEC` and answers nil when empty, as in Redis.
      Limitations: the same polling re-check as `BLMPOP` (at
      most one loop iteration / 100 ms epoll timeout of wake
      latency, waiter order is client-array order), and there
      is still no `BLMOVE` — the blocking form of `LMOVE` is
      the remaining blocking-command gap. Next: `BLMOVE` on the
      parked mechanism, or audit the remaining Redis
      list/zset commands for the next gap.
- [x] `BLMOVE` (0.114.0): the blocking form of `LMOVE`, as in
      Redis 6.2 — `BLMOVE source dest <LEFT|RIGHT> <LEFT|RIGHT>
      timeout`, retiring the last blocking-command gap of
      0.113.0, on the same parked-client mechanism as
      `BLMPOP`/`BLPOP` (`MpopBlock` grew a move mode: source in
      `keys[0]`, an owned destination, and the to-side). It moves
      at once when the source has an element (creating the
      destination, emptying deletes the source, same-key moves
      rotate, destination keeps its TTL — all `store_lmove`
      semantics), otherwise parks until a push makes the source
      non-empty. `timeout` is last, seconds as a double (`0`
      waits forever, negative is `timeout is negative`,
      non-numeric is `timeout is not a float or out of range`);
      a timeout answers a nil bulk, not the nil array of the
      blocking pops, and changes nothing. A wrong-type source,
      or a wrong-type destination once the source has an
      element, errors at once and leaves the source untouched;
      a missing source with a wrong-type destination parks and
      times out nil, because the destination is only checked
      once there is an element to move. A source or destination
      that turns wrong-type while parked is skipped on re-check
      instead of erroring the waiter, so fixing it (deleting
      the destination, the source becoming a list again) while
      the element is still there can still release the waiter,
      and otherwise it simply times out — the same choice as
      `BLMPOP`/`BLPOP`. A real move is AOF-logged and replicated
      rewritten as the plain `LMOVE` it performed (verified in
      the AOF: no `BLMOVE` record), so replay and replicas never
      park; a nil move logs nothing and invalidates no `WATCH`.
      Inside `MULTI` it tries once at `EXEC` and answers nil
      when the source is empty, as in Redis. That completes the
      blocking list/zset family (`BLPOP`/`BRPOP`/`BLMPOP`/
      `BZMPOP`/`BZPOPMIN`/`BZPOPMAX`/`BLMOVE`). Limitations: the
      same polling re-check as the other blocking commands (at
      most one loop iteration / 100 ms epoll timeout of wake
      latency, waiter order is client-array order, which
      compaction on disconnect can perturb), and no deprecated
      `BRPOPLPUSH` alias. Next: audit the remaining Redis
      list/zset commands for the next gap (for example the
      `LPOP`/`RPOP` count argument).
- [x] `LPOP`/`RPOP` count argument (0.115.0): the Redis 6.2
      `LPOP key [count]` / `RPOP key [count]` form, closing the
      gap the 0.114.0 audit flagged (the count form used to be a
      wrong-arguments error, and that error even named `lpop`
      for `RPOP`). The bare form is unchanged (one element as a
      bulk string, nil bulk when missing); with a count the
      reply is an array of up to `count` elements in pop order
      (head-first for `LPOP`, tail-first for `RPOP`), a count
      past the end pops the whole list, popping the last
      element deletes the key, and a partial pop preserves the
      TTL. A missing key with a count and `count` 0 against an
      existing list both answer a nil array (`*-1`, checked on
      the wire in the smoke test), not an empty array and not a
      nil bulk, as in Redis; `count` 0 against a wrong-type key
      is still `WRONGTYPE`, a negative count is `value is out
      of range, must be positive`, and a non-integer count
      errors before the key is looked at. The store grew
      `store_lpop_count`/`store_rpop_count` (the reply array is
      allocated, capped at the list length, before any element
      moves, so an OOM pops nothing; a partial pop touches the
      entry version once, an emptied key leaves a tombstone).
      Only a pop that removed something is AOF-logged and
      replicated, as the raw command — the popped elements are
      fixed by the list order, so replay and replicas pop
      exactly the same ones with no rewrite — and only a real
      pop invalidates a `WATCH`; count-0 and missing-key pops
      log nothing (verified in the AOF) and leave a watch
      intact. Inside `MULTI` the count form queues and pops at
      `EXEC`, as in Redis. Next: audit the remaining list
      commands — `LPOS` and `LREM` are still missing entirely,
      as is the deprecated `BRPOPLPUSH` alias.

- [x] `LPOS` / `LREM` (0.116.0): the last two ordinary list
      commands, closing the gap the 0.115.0 audit flagged.
      `LPOS key element [RANK rank] [COUNT count] [MAXLEN len]`
      answers the index of the rank-th match (rank 1 from the
      head, -1 from the tail) as an integer or nil; with `COUNT`
      it answers an array of up to `count` indexes starting at
      the rank-th match in search order, so a negative rank
      descends (`RANK -2 COUNT 2` on `a b a c a b` is `[2, 0]`),
      `COUNT 0` means every match from there on, and a missing
      key or no match answers an empty array rather than nil.
      `MAXLEN` limits how many elements are examined from the
      search end, `0` meaning the whole list. `RANK 0`, a
      negative `COUNT`, and a negative `MAXLEN` error with the
      Redis messages, unknown or valueless options are a syntax
      error, and bad options error before the key is looked at;
      it is a read, so nothing is logged or replicated.
      `LREM key count element` removes up to `count` matches
      from the head, up to `-count` from the tail, or every
      match for `0`, answering how many were removed; removing
      the last element deletes the key (tombstoned, so a `WATCH`
      sees it), a partial removal preserves the TTL, and only a
      removal that removed something is AOF-logged and
      replicated, as the raw command, and invalidates a `WATCH`
      — a missing-key or no-match removal logs nothing
      (verified in the AOF). The store grew `store_lpos` (the
      index array is capped at the list length, so a huge
      `COUNT` allocates only what can match) and `store_lrem`
      (in-place compaction in logical order, so a rotated
      circular buffer keeps its head offset and there is no
      allocation or out-of-memory path; a negative count first
      counts the matches so the removals come off the tail, and
      `LLONG_MIN` counts/ranks cannot overflow). Inside `MULTI`
      both queue and run at `EXEC`, as in Redis. Next: the
      deprecated `BRPOPLPUSH` alias is the only list command
      left unimplemented; audit the other families for the next
      gap.

- [x] `RPOPLPUSH` / `BRPOPLPUSH` (0.117.0): the deprecated
      aliases, the only list commands left after 0.116.0.
      `RPOPLPUSH source dest` is `LMOVE source dest RIGHT LEFT`
      and `BRPOPLPUSH source dest timeout` is the blocking form
      on the same parked-client mechanism as `BLMOVE` (the
      shared `MpopBlock` grew an `is_rpoplpush` flag fixing the
      directions), answering the moved element as a bulk string
      or a nil bulk on timeout, same-key moves rotating, a
      wrong-type source (or destination, once the source has an
      element) erroring at once with the source untouched, and
      a key that turns wrong-type while parked being skipped on
      re-check so fixing it can still release the waiter.
      Inside `MULTI` `BRPOPLPUSH` tries once at `EXEC` and
      answers nil when the source is empty, as in Redis. A real
      `BRPOPLPUSH` move is AOF-logged and replicated rewritten
      as the plain `RPOPLPUSH` it performed (verified in the
      AOF: no `BRPOPLPUSH` record), so replay and replicas move
      deterministically instead of parking; a real `RPOPLPUSH`
      logs as the raw command, and a nil/timeout move logs
      nothing and invalidates no `WATCH`. `COMMAND` lists both.
      Limitations: the same polling re-check as the other
      blocking commands (at most one loop iteration / 100 ms
      epoll timeout of wake latency, waiter order is
      client-array order, which compaction on disconnect can
      perturb). That completes the list family; next: audit the
      other families (hash, set, sorted set, stream, generic)
      for the next missing ordinary command.

- [x] `HSTRLEN` (0.118.0): the hash-family audit's smallest
      missing ordinary command. `HSTRLEN key field` answers the
      length of a field's value, `0` when the key or the field is
      missing or the value is empty, and `WRONGTYPE` on a non-hash
      key, as in Redis. The store grew `store_hstrlen`, which
      looks the field up in place instead of copying the value out
      the way `store_hget` does; expired fields are purged by the
      usual lazy-expiry path first, so an expired field answers
      `0`. A read, so nothing is AOF-logged or replicated, and it
      is safe to run on a replica; inside `MULTI` it queues and
      runs at `EXEC`, as in Redis. `COMMAND` lists it. Next: keep
      auditing the other families — `ZCOUNT` and
      `ZREVRANGEBYLEX` (sorted set), `HRANDFIELD` and the
      deprecated `HMSET` (hash), and `FLUSHDB` / `RANDOMKEY`
      (generic) are still missing.

- [x] `ZCOUNT` (0.119.0): the sorted-set audit's smallest
      missing ordinary command. `ZCOUNT key min max` answers how
      many members' scores fall in `[min, max]`, with the same
      bounds as `ZRANGEBYSCORE` — plain doubles, `-inf`/`+inf`,
      or a leading `(` for an exclusive endpoint — `0` for a
      missing key, an empty slice, equal bounds with either
      endpoint exclusive, or a finite min above the max, and
      `WRONGTYPE` on a non-sorted-set key, as in Redis; a bad or
      NaN bound is `value is not a valid float` before the key is
      looked at. The store grew `store_zcount`, which finds the
      first match through the skip list in O(log n) and walks
      only the matching slice at level 0, allocating nothing, so
      there is no out-of-memory path. A read, so nothing is
      AOF-logged or replicated, and it is safe to run on a
      replica; inside `MULTI` it queues and runs at `EXEC`, as
      in Redis. `COMMAND` lists it. Next: keep auditing the
      other families — `ZREVRANGEBYLEX` (sorted set),
      `HRANDFIELD` and the deprecated `HMSET` (hash), and
      `FLUSHDB` / `RANDOMKEY` (generic) are still missing.

- [x] `ZREVRANGEBYLEX` (0.120.0): the sorted-set audit's next
      missing ordinary command, and the deprecated max-first
      spelling of `ZRANGEBYLEX ... REV`.
      `ZREVRANGEBYLEX key max min [LIMIT offset count]` answers
      the members whose names fall in `[min, max]`
      lexicographically, in reverse member order regardless of
      score, with the same bounds as `ZRANGEBYLEX` — `+` (+inf,
      max only), `-` (-inf, min only), inclusive `[x`, exclusive
      `(x` — and the same `LIMIT` handling (skip `offset` of the
      reversed matches, return at most `count`, negative `count`
      means all); an empty array for a missing key, an empty
      slice, or a finite max below the min, and `WRONGTYPE` on a
      non-sorted-set key, as in Redis. It takes no `REV` token of
      its own (one is a syntax error, as is `WITHSCORES`), and a
      bare member or the wrong infinity is a syntax error before
      the key is looked at. It shares the `ZRANGEBYLEX` handler
      and `store_zrangebylex` with the reverse flag forced on, so
      there is no second range implementation to drift. A read,
      so nothing is AOF-logged or replicated, and it is safe to
      run on a replica; inside `MULTI` it queues and runs at
      `EXEC`, as in Redis. `COMMAND` lists it. Next: keep
      auditing the other families — `HRANDFIELD` and the
      deprecated `HMSET` (hash), and `FLUSHDB` / `RANDOMKEY`
      (generic) are still missing.

- [x] `HRANDFIELD` (0.121.0): the hash audit's next missing
      ordinary command. `HRANDFIELD key [count [WITHVALUES]]`
      answers one random field bare (`nil` for a missing key),
      `count` distinct fields for a positive count (the whole
      hash when the count is larger), `-count` fields sampled
      with replacement for a negative count, and an empty array
      for `0` or a missing key with a count, with `WRONGTYPE`
      on a non-hash key, as in Redis. `WITHVALUES` interleaves
      each picked field's value in the flat `[field, value, ...]`
      layout `HGETALL` returns, and is only accepted after a
      count — bare `HRANDFIELD key WITHVALUES` fails the integer
      parse, as in Redis, and any other trailing token is a
      syntax error. The store grew `store_hrandfield`, the hash
      twin of `store_srandmember`: distinct sampling is a partial
      Fisher-Yates shuffle over indexes into the hash's field
      array, so no field comes back twice, and expired fields
      are already purged by the usual lazy-expiry path, so they
      are never picked. A read, so nothing is AOF-logged or
      replicated, and it is safe to run on a replica; inside
      `MULTI` it queues and runs at `EXEC`, as in Redis.
      `COMMAND` lists it. Next: keep auditing the other
      families — the deprecated `HMSET` (hash), and `FLUSHDB` /
      `RANDOMKEY` (generic) are still missing.
- [x] `HMSET` (0.122.0): the hash audit's last missing ordinary
      command, and the deprecated one — deprecated since Redis
      4.0, when `HSET` grew multiple field/value pairs, but old
      clients still send it. `HMSET key field value [field value
      ...]` writes exactly as `HSET` does (creating the key,
      updating in place, a repeated field's last value winning,
      the key's TTL kept, an overwritten field's own expiry
      cleared, `WRONGTYPE` on a non-hash key), but answers `OK`
      instead of the new-field count, as in Redis. A dangling
      field with no value is a syntax error rather than a
      wrong-argument count — the one place its argument checking
      differs from `HSET`'s — and writes nothing, since the check
      runs before any field is set; too few arguments is the
      usual wrong-argument error naming `hmset`. It shares
      `HSET`'s handler and store path, so there is no second
      write implementation to drift. A write, so it is
      AOF-logged and replicated under its own name (replay and
      replicas run the same handler), invalidates a `WATCH`
      through the usual store version bump, and inside `MULTI`
      it queues and runs at `EXEC`, as in Redis. `COMMAND` lists
      it. Next: keep auditing the other families — `FLUSHDB` /
      `RANDOMKEY` (generic) are still missing.

- [x] `PERSIST` (0.123.0): the generic audit's smallest missing
      ordinary command — `GETEX ... PERSIST` and `HPERSIST`
      existed, but the plain key-level `PERSIST` did not.
      `PERSIST key` removes the key's expiry, whatever type it
      holds, answering `1` when a timeout was actually removed
      and `0` when the key is missing (or expired) or has no
      expiry to remove, as in Redis. Only a real removal is a
      mutation: it is AOF-logged and replicated under its own
      name (replay and replicas run the same handler) and
      invalidates a `WATCH` through the usual store version
      bump, while the no-op answers change nothing, so they log
      and replicate nothing and leave a `WATCH` alone — the same
      rule `GETEX PERSIST` already followed. The handler checks
      the current TTL before calling `store_expire`, which on
      its own answers `1` when the key already has exactly the
      expiry asked for, `-1` included. Inside `MULTI` it queues
      and runs at `EXEC`, as in Redis. `COMMAND` lists it. Next:
      keep auditing the other families — `FLUSHDB` /
      `RANDOMKEY` (generic) are still missing.
- [x] `FLUSHDB` (0.124.0): the generic audit's next missing
      ordinary command — `FLUSHALL` existed, its per-database
      twin did not. `FLUSHDB [ASYNC | SYNC]` deletes every key
      and answers `OK`, exactly as `FLUSHALL` does here, since
      cinder has only one database (in Redis `FLUSHDB` clears
      the selected database and `FLUSHALL` clears them all).
      The audit also fixed `FLUSHALL`'s argument checking: it
      used to accept and ignore any arguments, so `FLUSHALL
      BOGUS` flushed; now both commands validate the optional
      `ASYNC`/`SYNC` token as Redis does — anything else, or
      any further argument, is a syntax error and flushes
      nothing. The flush itself is always synchronous even
      under `ASYNC`: there is no lazy-free thread to hand the
      old dataset to, the same honesty `UNLINK` documents. A
      flush is a mutation even on an empty dataset, so it is
      always AOF-logged and replicated under its own name
      (replay and replicas run the same handler), and it
      invalidates every `WATCH` through the flush generation,
      even a watch on a key that never existed. Inside `MULTI`
      it queues and runs at `EXEC`, as in Redis. `COMMAND`
      lists it. Next: keep auditing the other families —
      `RANDOMKEY` (generic) is still missing.
- [x] `RANDOMKEY` (0.125.0): the generic audit's last missing
      ordinary command. `RANDOMKEY` answers one live key chosen
      uniformly at random, whatever type it holds, and `nil`
      when the dataset is empty, as in Redis; any argument is
      the usual wrong-argument error. The store grew
      `store_randomkey`, which walks the whole table once and
      reservoir-samples the live keys — keeping the n-th live
      key with probability 1/n — so every live key is equally
      likely however the keys fall across buckets, where picking
      a random bucket first would favour keys in sparse buckets.
      The walk purges expired keys and hashes emptied by field
      expiry exactly as `store_keys_matching` does, so an expired
      key is never picked and a dataset of only expired keys
      answers `nil`; that lazy purge is the only state it can
      move, the same one any read triggers. The pick itself
      touches no version and stamps no access time, as with
      `KEYS`. A read, so nothing is AOF-logged or replicated,
      and it is safe to run on a replica; inside `MULTI` it
      queues and runs at `EXEC`, as in Redis. `COMMAND` lists
      it. Next: keep auditing the other families — `SELECT` /
      `RESET` (connection) and `SORT` / `DUMP` / `RESTORE`
      (generic) are still missing.
- [x] `SELECT` / `RESET` (0.126.0): the connection family's
      missing pair, neither of which existed. `SELECT index`
      switches the connection's logical database in Redis;
      cinder has only one database (the fact `FLUSHDB` already
      documents), so `0` is the only valid index and answers
      `OK` without moving anything, any other integer is
      Redis's own `ERR DB index is out of range` — exactly what
      a Redis configured with `databases 1` answers — and a
      non-integer is the usual not-an-integer error. It lives
      in dispatch, so inside `MULTI` it queues and runs at
      `EXEC` as in Redis, a bad index becoming an error element
      in the `EXEC` array while the rest of the queue still
      runs; nothing is AOF-logged or replicated and no `WATCH`
      is invalidated. `RESET` puts the connection back to a
      fresh state and answers `+RESET`: a `MULTI` in progress
      is discarded with its queue and the `WATCH` set is
      cleared. It is handled with the other transaction-control
      commands and exempted from `MULTI` queueing, so it runs
      at once even mid-transaction — the point of it for a
      pooled connection handed back dirty — and a
      wrong-argument `RESET` errors and resets nothing, leaving
      a transaction in progress intact. Redis's `RESET` also
      drops `AUTH` state, the selected database, client
      tracking, and the RESP protocol version; cinder has no
      `AUTH`, one database, no tracking, and RESP2 only, so
      there is nothing else to drop, and the README says so.
      Never AOF-logged or replicated. `COMMAND` lists both.
      Next: keep auditing the other families — `SORT` /
      `DUMP` / `RESTORE` (generic) are still missing.
- [x] `SORT` (0.127.0): the generic audit's next missing
      ordinary command, first slice. `SORT key [LIMIT offset
      count] [ASC | DESC] [ALPHA] [STORE destination]` answers
      the elements of a list, set, or sorted set (by member,
      not score) in sorted order, as in Redis: numeric
      ascending by default, every element required to parse as
      a double — one that does not is Redis's `One or more
      scores can't be converted into double`, checked over the
      whole key before `LIMIT` applies, so even `LIMIT 0 0`
      errors — `ALPHA` for bytewise order, `DESC` served by
      walking the ascending array backwards so it is the exact
      reverse of `ASC`, and equal numeric scores breaking ties
      by member name so the order is deterministic (Redis
      leaves equal-score order unspecified). `LIMIT` skips
      `offset` elements of the ordered result and returns at
      most `count`, a negative count meaning all the rest and
      a negative offset clamped to 0, as in Redis. A missing
      key answers an empty array and a string, hash, or stream
      key is `WRONGTYPE`; options may come in any order with
      the last of a repeated option winning. `STORE` writes
      the ordered slice to the destination as a list —
      overwriting whatever it held, clearing its TTL, deleting
      it when the slice is empty — and answers the slice
      length; the destination may be the source key, since the
      elements are copied out first. Only a real change is a
      mutation, the `SDIFFSTORE` rule: a `STORE` reproducing
      the destination list exactly with no TTL to clear, or an
      empty slice stored to a missing destination, is not
      AOF-logged or replicated and invalidates no `WATCH`,
      while a changing `STORE` is logged and replicated under
      its own name (replay recomputes the same slice from the
      same source) and invalidates a `WATCH` on the
      destination. A plain `SORT` is a read, safe on a
      replica; inside `MULTI` it queues and runs at `EXEC`, as
      in Redis. `COMMAND` lists it. Next: `SORT ... BY` /
      `GET` patterns, then `DUMP` / `RESTORE` (generic) are
      still missing.
- [x] `SORT ... BY` / `GET` patterns (0.128.0): the second
      `SORT` slice. `BY pattern` sorts by external weights —
      the first `*` in the pattern is replaced by the element
      and a `->field` after it reads a hash field
      (`BY user:*->score`); a missing or wrong-type weight
      counts as `0` numerically and sorts before any present
      value under `ALPHA`, and a non-numeric weight is the
      same `One or more scores can't be converted into
      double` error as a non-numeric element, checked over
      the whole key before `LIMIT`. A `BY` pattern with no
      `*` (`BY nosort`) skips sorting: a list keeps its order
      and a sorted set its score order, `DESC` reversing
      either, and no element needs to parse as a number,
      while a set stored with `STORE` is forced `ALPHA`, as
      in Redis, so the stored list is deterministic. Each
      `GET pattern` answers one value per element in the
      slice, in pattern order — `#` is the element itself, a
      hash field reads through `->`, and a missing or
      wrong-type lookup, or a pattern with no `*`, answers
      `nil`. `STORE` writes the answered values (a `nil`
      `GET` as an empty string, as in Redis) and answers how
      many were stored; every value is copied out before the
      destination is touched, so it may be the source key or
      a `BY`/`GET` key. The no-op rule carries over: a
      `STORE` reproducing the destination exactly is not
      AOF-logged or replicated and invalidates no `WATCH`,
      while a changing one is logged and replicated under
      its own name (replay recomputes the same values from
      the same weights) and invalidates a `WATCH` on the
      destination. A plain `SORT` is a read, safe on a
      replica; inside `MULTI` it queues and runs at `EXEC`,
      as in Redis. Next: `SORT_RO`, then `DUMP` / `RESTORE`
      (generic) are still missing.
- [x] `SORT_RO` (0.129.0): the read-only variant of `SORT`,
      as in Redis, closing the `SORT` family. It shares the
      whole sort path — lists, sets, and sorted sets by
      member, numeric or `ALPHA`, `DESC` the exact reverse,
      `LIMIT` slicing, `BY`/`GET` patterns with hash fields
      and `BY nosort`, the same missing-key empty array,
      `WRONGTYPE`, and scores errors — but `STORE` is
      refused with `STORE is not compatible with the
      read-only variant` (the `GEORADIUS_RO` phrasing), so
      it never writes, is never AOF-logged or replicated,
      invalidates no `WATCH`, and is safe to run on a
      replica. The refusal comes after the whole option
      list parses and before the key is looked at, so a
      malformed `SORT_RO` — a `STORE` with no destination,
      an unknown option after it — is the usual syntax
      error first, and a refused `STORE` writes nothing
      whatever the source holds. Inside `MULTI` it queues
      and runs at `EXEC`, as in Redis. `COMMAND` lists it.
- [x] `DUMP` / `RESTORE` (0.130.0): serialize a value of any
      type into a payload and recreate it under another key,
      closing the generic family `SORT` opened. The payload is
      the snapshot value encoding itself — `write_value` was
      split out of `save_entry` so a snapshot record and a
      `DUMP` payload share one encoder — with the key and the
      key's TTL left out (a hash field's expiry is part of the
      value and rides along) and a format-version plus CRC64
      trailer, the trailer shape Redis uses, then hex-encoded:
      cinder's argv are C strings with no lengths, so a raw
      binary payload would truncate at its first NUL byte in
      the AOF and on the replication stream, and hex keeps
      `RESTORE` an ordinary command that logs, replicates,
      and replays exactly, at twice the bytes. The trade is
      stated plainly: the payload is cinder's own, so a Redis
      `DUMP` payload does not `RESTORE` here and vice versa.
      `RESTORE` parses the payload into a scratch store,
      stricter than the snapshot loader (non-empty counts, no
      duplicate members or fields, stream IDs strictly
      increasing, scores parsing whole, nothing trailing the
      record), and adopts the parsed entry whole through the
      new `store_adopt` only when it parses exactly, so a bad
      payload — wrong version or checksum, or a value that
      does not parse — changes nothing, destination included,
      even with `REPLACE`; `BUSYKEY` without `REPLACE` is
      checked before the payload, as in Redis. `ttl` is
      milliseconds, `0` for no expiry, absolute under
      `ABSTTL`; `IDLETIME` backdates the wall-clock idle
      stamp `OBJECT IDLETIME` reports, and `FREQ` is refused
      as `OBJECT FREQ` is (LRU, not LFU). A real restore
      invalidates a `WATCH` on the key and propagates
      rewritten in canonical form — absolute expiry,
      `REPLACE`, the payload as given — so an AOF replay or a
      replica lands on the same expiry instant instead of
      re-arming a relative TTL, which the restart section of
      the smoke tests proves. `DUMP` is a read, safe on a
      replica; inside `MULTI` both queue and run at `EXEC`,
      as in Redis. `COMMAND` lists both.
- [x] `MIGRATE` (0.131.0): move keys to another cinder
      instance over a real socket, closing the generic family
      `DUMP`/`RESTORE` opened. The full Redis syntax —
      `MIGRATE host port key destination-db timeout [COPY]
      [REPLACE] [AUTH password] [AUTH2 user password]
      [KEYS key ...]`, the key either one key or `""` with
      `KEYS` — with every existing key dumped up front
      (deduplicated, missing keys skipped), so `NOKEY` needs
      no connection at all. `AUTH`/`AUTH2` and `SELECT
      destination-db` go to the destination first, in that
      order; cinder has no `AUTH` and one database, so a
      cinder destination refuses both an `AUTH` and a db
      other than 0, and since the payload is cinder's own
      the destination has to be a cinder either way — both
      limits stated, not hidden. Keys are `RESTORE`d one at
      a time, in order, with the absolute expiry (`ABSTTL`)
      so the expiry instant survives the move, and the
      source key is deleted only after the destination
      answers `+OK` for it (`COPY` keeps it). A destination
      error stops at that key as `Target instance replied
      with error: ...` and a connect/read/write failure or
      idle timeout is `IOERR`; either way keys already
      migrated stay migrated and deleted and the rest stay
      here, which the smoke tests prove against a second
      server, including the partial-`BUSYKEY` case. The
      local mutation is exactly the deletions, so
      propagation rewrites the command as `DEL` of the keys
      actually deleted — built before connecting, trimmed
      to what landed — and the handler refuses to run from
      the AOF or the replication stream, so a migration is
      never replayed; `COPY`, `NOKEY`, and a failure before
      any key landed log nothing. Synchronous on the event
      loop, as in Redis: the loop stalls up to the timeout
      per idle wait, and migrating to this same server
      times out, since the loop cannot answer itself.
      Inside `MULTI` it queues and runs at `EXEC`;
      `COMMAND` lists it. The smoke tests also honor
      `TMPDIR` for their scratch data dirs now, instead of
      hardcoding `/tmp`, and `tools/bench.py` pre-populates
      only the GET keys a run will read, so a small
      `--requests` run no longer pays for 2000 warmup `SET`s.
- [x] `AUTH` / `--requirepass` and `HELLO` (0.132.0): a
      `--requirepass` server starts every connection
      unauthenticated and answers everything but `AUTH`,
      `HELLO`, `QUIT`, and `RESET` with `NOAUTH`, as in
      Redis — `SYNC`/`PSYNC` included, so replication into
      a protected primary goes through the new
      `--masterauth` (sent as `AUTH` before `PSYNC`; a
      refused handshake is logged instead of hanging
      silently), and `MIGRATE`'s forwarded `AUTH`/`AUTH2`
      now actually lands on a protected destination, which
      the smoke tests prove end to end. One user,
      `default`, constant-time password compare, `WRONGPASS`
      for a wrong password or unknown user, a failed
      re-`AUTH` leaving the connection authenticated, and
      without `--requirepass` the default user is nopass
      (`AUTH default <anything>` is `OK`, the one-argument
      form is Redis's no-password-configured error). `HELLO`
      answers the RESP2 handshake array with an optional
      inline `AUTH` (bare `HELLO` on a protected server is
      still `NOAUTH`; protover other than 2 is `NOPROTO`;
      `SETNAME` accepted and ignored). Both queue inside
      `MULTI` and run at `EXEC`; `RESET` drops the auth
      state back to the connect state; an empty
      `--requirepass` disables auth; the password is wiped
      from `argv` after startup; `INFO` reports
      `requirepass_enabled` and `COMMAND` lists both. The
      unauthenticated-`QUIT` test also exposed that a plain
      `QUIT`'s `+OK` was never flushed when no reply was
      parked behind a write (the client was marked dead
      before the batch write); the flush is unconditional
      now. Next:
      the `CLIENT` family (`CLIENT ID`/`INFO`/`SETNAME`/
      `SETINFO`), so `HELLO SETNAME` has somewhere to land.
- [x] `CLIENT` family (0.133.0): `CLIENT ID`/`INFO`/`LIST`/
      `SETNAME`/`GETNAME`/`SETINFO`/`HELP`, so `HELLO SETNAME`
      has somewhere to land — the name it stores is the name
      `CLIENT GETNAME` reads back, applied only once the
      handshake succeeds (a `NOAUTH`/`WRONGPASS` `HELLO` names
      nothing, a name with spaces or newlines is refused).
      Each connection now carries a name, `lib-name`/`lib-ver`
      labels (the two `SETINFO` attributes Redis accepts;
      unknown attributes and space/newline values are errors,
      empty clears), connect and last-command stamps, and a
      sanitized last-command name. `INFO`/`LIST` answer in
      Redis's space-separated `key=value` form with only the
      fields cinder really tracks — id (the generation `HELLO`
      reports), peer/local addresses, fd, name, age, idle,
      flags (`M` primary link, `S` replica, `B` blocked, `x`
      in `MULTI`, `d` watched key changed, `N` none), `db=0`,
      `multi`, `qbuf`, `obl`, `events`, `cmd`, `user=default`,
      `resp=2`, `lib-name`, `lib-ver` — omitting the ones it
      does not (`argv-mem`, `tot-mem`, pub/sub counters)
      rather than inventing them. `LIST` takes Redis's
      `TYPE normal|master|replica|pubsub` and `ID id ...`
      filters (`pubsub` matches nothing; there is no pub/sub).
      Per-client state like `AUTH`/`HELLO`: never AOF-logged
      or replicated, `NOAUTH`-gated on a `--requirepass`
      server, queued inside `MULTI` and run at `EXEC` (a
      queued `SETNAME` lands only then), and `RESET` drops
      the labels with the rest of the connection state.
      `COMMAND` lists it. Next: `CLIENT KILL` and
      `CLIENT PAUSE`/`UNPAUSE`, the rest of the family that
      acts on other connections instead of describing them.
- [x] `CLIENT KILL` (0.134.0): terminate connections, as in
      Redis — the old `CLIENT KILL <ip:port>` form and the filter
      form (`ID`, `TYPE normal|master|replica|pubsub` with
      `slave` accepted as `replica`, `USER` matching only
      `default`, the one user there is, `ADDR`/`LADDR` matching
      exactly the addresses `CLIENT LIST` prints, `MAXAGE`
      matching connections older than that many seconds), filters
      ANDed, answering how many connections were killed. `SKIPME`
      defaults to `yes` in the filter form, so a broad kill spares
      the caller; `SKIPME no`, or the old form naming its own
      address (Redis's old-form rule), kills the caller too — the
      count, or the `EXEC` array when queued in `MULTI`, is
      flushed first (waiting out any parked `always`-sync replies,
      like `QUIT`), and commands pipelined behind the `KILL`
      never run. A victim is marked dead and swept at the end of
      the loop iteration, dropping its `MULTI` queue, `WATCH`
      set, and any parked blocking request exactly as a
      disconnect does; its ready epoll event later in the same
      iteration cannot run commands queued behind the kill, and a
      connection already going away is not counted twice.
      Per-client state like the rest of the family: never
      AOF-logged or replicated, `NOAUTH`-gated, queued inside
      `MULTI` and run at `EXEC`. Next: `CLIENT PAUSE`/`UNPAUSE`,
      the rest of the family that acts on other connections
      instead of describing them.
- [x] `CLIENT PAUSE`/`UNPAUSE` (0.135.0): hold commands from
      normal clients unexecuted for a timeout in milliseconds,
      as in Redis — `ALL` (the default) holds everything,
      `WRITE` holds only writes so reads keep answering, the
      failover shape. A held command is not consumed or counted:
      it stays at the head of its client's input buffer, with
      everything pipelined behind it in order, EPOLLIN suppressed
      so the buffered bytes cannot spin the loop, and it runs as
      if it had arrived when the pause ends — by timeout (the
      loop wakes at the deadline) or by `UNPAUSE`, which
      re-presents the held clients since their bytes are already
      in userspace and no readiness would fire for them.
      `CLIENT` itself is exempt, as in Redis, so
      `UNPAUSE`/`LIST`/`KILL` always get through, and
      `AUTH`/`HELLO`/`QUIT`/`RESET` are exempt too, so a fresh
      connection can authenticate and unpause; the replication
      link and replica connections are exempt, so a primary's
      stream keeps applying. A second `PAUSE` never shortens a
      pause already running and `WRITE` never downgrades `ALL`,
      matching Redis's `pauseClients`, so `PAUSE 0` does not
      unpause; a negative timeout and a non-integer are Redis's
      errors. `EXEC` is held under `WRITE` so queued writes
      cannot sneak past, a write inside `MULTI` is held before
      it can queue, and a `PAUSE` queued in `MULTI` starts at
      `EXEC` with the rest of that transaction still running.
      Parked blocking commands keep their deadlines during a
      pause and key expiry keeps running — only command
      execution is held. Per-client state like the rest of the
      family: never AOF-logged or replicated, `NOAUTH`-gated,
      queued inside `MULTI` and run at `EXEC`. Next: the rest
      of the `CLIENT` family (`TRACKING`, `NO-EVICT`/`NO-TOUCH`)
      or the next command family the roadmap has not covered.
- [x] `CLIENT TRACKING` / `NO-EVICT` / `NO-TOUCH` (0.136.0):
      the rest of the `CLIENT` family that acts on the
      connection itself. `TRACKING ON` is server-assisted
      client-side caching: the store grew three hooks —
      `on_access` on every key lookup, `on_change` at the same
      real-change points that bump a key's `WATCH` version
      (`entry_touch`, now the single version-stamp site, and
      deletion tombstones), `on_flush` on a flush — so a no-op
      write invalidates nothing and expiry/eviction invalidate
      like any deletion. In the default mode the keys a
      tracking connection reads are recorded (gated to read-only
      data commands, misses included) and a real change to one
      sends `["invalidate", [key, ...]]` after the triggering
      command's reply and drops it from the table until re-read;
      a flush sends `["invalidate", nil]`. `BCAST` invalidates
      by `PREFIX` with no read table, `OPTIN`/`OPTOUT` gate
      recording through `CLIENT CACHING YES|NO` (next read
      command), `NOLOOP` spares the writer's own cache,
      `REDIRECT id` delivers to another connection
      (`GETREDIR`/`TRACKINGINFO` report the state; a vanished
      target falls back to the tracking connection, flagged `R`,
      rather than dropping the message). Delivery is the stated
      deviation: RESP2-only, no pub/sub, so no
      `__redis__:invalidate` channel and no push type — a plain
      array on the target connection, read between replies.
      `NO-TOUCH` rides a per-command store flag so the
      connection's accesses stop moving LRU/idle stamps (new
      keys still get a creation stamp); `NO-EVICT` is the
      recorded `e` flag only, since cinder evicts no clients
      for it to exempt the connection from. Per-client state
      like the rest of the family: never AOF-logged or
      replicated, `NOAUTH`-gated, queued inside `MULTI` (a
      queued read records at `EXEC`), dropped by `RESET` and
      disconnect. Next: `CLIENT REPLY`/`UNBLOCK`, the last of
      the family, or the next command family the roadmap has
      not covered.
- [x] `CLIENT REPLY` / `UNBLOCK` (0.137.0): the last of
      the `CLIENT` family. `REPLY ON|OFF|SKIP` suppresses
      command replies per connection, as in Redis: `OFF` and
      `SKIP` answer nothing themselves, errors are suppressed
      too, commands still run and replicate, `ON` answers
      `OK` even when turning replies back on (a pending
      `SKIP` still suppresses that `OK`), and `RESET`
      re-enables replies and answers itself. Suppression is
      decided when a command starts and routed through one
      choke point (`command_reply`), so a pipelined `ON`
      cannot resurrect a suppressed reply, a blocking
      command's late reply is the suppressed one, and a
      suppressed write under `always` parks an empty deferred
      marker so a later visible reply cannot overtake its
      sync. Tracking invalidations bypass suppression, as
      Redis's RESP3 pushes do. Inside `MULTI` the `EXEC`
      array is one reply (state at `EXEC` start decides),
      queued `REPLY`s answer `OK` as elements, and a queued
      `SKIP` is consumed by the next queued command or the
      first after `EXEC`. `UNBLOCK id [TIMEOUT|ERROR]` ends
      a parked blocking pop/move or `XREAD`/`XREADGROUP
      BLOCK` as its timeout would (nil bulk for the moves)
      or with `-UNBLOCKED`, answering 1/0; there is no
      `WAIT` to unblock. Commands pipelined behind a
      blocking command now wait in the buffer until the
      block ends and then run in order, instead of
      overtaking the blocking reply. Per-client state like
      the rest of the family: never AOF-logged or
      replicated, `NOAUTH`-gated, queued inside `MULTI`.
      Next: the next command family the roadmap has not
      covered.
- [x] `MEMORY USAGE` / `HELP` (0.138.0): the first of the
      `MEMORY` family, next to `OBJECT`. `USAGE key [SAMPLES
      count]` answers the requested bytes of every allocation
      the key owns, walked exactly from the real structures in
      the store — entry and key string, container and capacity
      arrays (spare capacity included), the set/hash/zset index
      dicts (bucket arrays plus per-member entries, borrowed
      key strings counted once in the arrays), skip-list nodes
      at their real allocated height (the node now records it,
      instead of the walk guessing a random height), and a
      stream's entries, groups, consumers, and pending list.
      `SAMPLES` is accepted and validated for client
      compatibility but changes nothing: Redis samples nested
      elements to estimate large aggregates, cinder's values
      are flat and the walk is exact, so `0` and `5` answer the
      same number. The stated exclusions: allocator
      rounding/fragmentation (libc `malloc` tracks no
      per-allocation overhead), the shared keyspace bucket
      array, and tombstones. `STATS`/`DOCTOR`/`MALLOC-STATS`/
      `PURGE` are honest errors like `OBJECT REFCOUNT` — no
      allocator statistics are kept and there is no allocator
      to purge — listed as such in `MEMORY HELP`. A read like
      `OBJECT`: `nil` for a missing key, never AOF-logged or
      replicated, stamps no access (asking resets neither
      `OBJECT IDLETIME` nor LRU heat), invalidates no `WATCH`,
      `NOAUTH`-gated, queued inside `MULTI`, and on the
      read-only list so it answers during a `CLIENT PAUSE
      ... WRITE`. `COMMAND` lists it. Next: `CONFIG` or
      `SLOWLOG`, the next uncovered admin family.
- [x] `CONFIG GET` / `SET` / `HELP` (0.139.0): the first of
      the `CONFIG` family. `GET` takes glob patterns (several
      at once, case-insensitive, each parameter once however
      they overlap) over only the parameters cinder really
      has — Redis names where the meaning matches (`port`,
      `dir`, `databases` 1, `appendonly` yes, `appendfsync`,
      `requirepass`, `masterauth`, `repl-backlog-size`) and
      cinder's own where it does not (`max-entries`, a key
      count rather than a `maxmemory` byte limit cinder does
      not enforce; `threads`, the BGSAVE pool) — so an
      unimplemented parameter is absent from `GET *`, never
      an invented value. `SET` validates every pair before
      applying any, so a bad pair in a multi-pair call
      changes nothing: `appendfsync` switches the AOF policy
      live (the flush thread is woken under its lock, a sync
      already requested and any reply deferred on it still
      complete; `no` is refused), `requirepass`/`masterauth`
      set or clear (empty clears; a new password gates new
      connections and `RESET` at once while authenticated
      connections stay in), `max-entries` moves the eviction
      limit (enforced from the next write, where the startup
      limit is enforced). The startup-fixed rest — `port`,
      `dir`, `databases`, `appendonly`,
      `repl-backlog-size`, `threads` — answer an honest
      error naming the flag to restart with, and
      `RESETSTAT`/`REWRITE` are honest errors too (counters
      are per-subsystem with no single reset; there is no
      config file). Per-node admin state: never AOF-logged
      or replicated, not persisted across a restart,
      `NOAUTH`-gated, queued inside `MULTI`, `GET` answers
      during a `CLIENT PAUSE ... WRITE` while `SET` waits,
      and `COMMAND` lists it. Next: `SLOWLOG`, the next
      uncovered admin family.
- [x] `SLOWLOG GET` / `LEN` / `RESET` / `HELP` (0.140.0):
      the slow log, timed around dispatch so what is measured
      is execution only — no network or reply time, a queued
      command timed when `EXEC` runs it. A command taking at
      least `slowlog-log-slower-than` microseconds (default
      10000, `0` records everything, negative disables) is
      recorded as `[id, timestamp, duration-us, argv,
      client-addr, client-name]`, the six-element form Redis
      used before 8.10, keeping the newest `slowlog-max-len`
      entries (default 128, `0` records nothing); both are
      `CONFIG` parameters now, and a lowered max-len drops
      the oldest entries at once. The stored argv is capped
      at 32 arguments, each truncated to 128 bytes with a
      `... (N more bytes)` suffix, as in Redis, and ids
      increase for the life of the process across `RESET`.
      The running connection's address and name ride in
      per-command context installed by `ctx_begin`, only
      while the log is on. Not recorded, stated plainly:
      `SLOWLOG` itself, the per-client family and
      transaction control (handled outside dispatch), the
      blocking commands (their wait is not execution), and
      AOF replay; a command applied from the replication
      link is recorded on the replica with the primary's
      address. Per-node admin state: never AOF-logged or
      replicated, not persisted, `NOAUTH`-gated, queued
      inside `MULTI`, `GET`/`LEN`/`HELP` answer during a
      `CLIENT PAUSE ... WRITE` while `RESET` waits, and
      `COMMAND` lists it. Next: `LATENCY`, the next
      uncovered admin family.
- [x] `LATENCY LATEST` / `HISTORY` / `GRAPH` / `DOCTOR` /
      `RESET` / `HELP` (0.141.0): the latency monitor, sampled
      around dispatch like `SLOWLOG`, so a sample is execution
      only. Off by default (`latency-monitor-threshold` is a
      `CONFIG` parameter now, milliseconds, `0` = disabled, as
      in Redis); when positive, a command taking at least that
      long adds a `[timestamp, latency-ms]` sample to the
      `command` event, keeping the newest 160 (Redis's
      `LATENCY_TS_LEN`) plus the highest since the last reset.
      `LATEST` answers `[event, timestamp, latest, max]` per
      event with samples, `HISTORY` the samples oldest first
      (empty for an unknown event), `GRAPH` one ASCII bar per
      sample under a high/low/all-time-high header (an error
      when there are no samples, as in Redis), `DOCTOR` a short
      report that says plainly when monitoring is disabled or
      nothing has crossed the threshold, and `RESET` drops
      samples and counts the events reset — an event counts
      once it has ever sampled and keeps counting, as in Redis.
      `command` is the only event: no fork to time, the AOF
      fsync is on the flush thread, so `fork` / `aof-fsync` are
      never invented, and `HISTOGRAM` is an honest error (no
      per-command buckets yet). `LATENCY` itself, the per-client
      family, transaction control, the blocking commands, and
      AOF replay are not sampled; a replicated command is
      sampled on the replica. Per-node admin state: never
      AOF-logged or replicated, not persisted, `NOAUTH`-gated,
      queued inside `MULTI`, the reads answer during a
      `CLIENT PAUSE ... WRITE` while `RESET` waits, and
      `COMMAND` lists it. (Also fixed a missing comma in
      `CONFIG HELP` that concatenated two help lines.) Next:
      `LATENCY HISTOGRAM`, per-command buckets, completing the
      family.
- [x] `LATENCY HISTOGRAM [command ...]` (0.142.0): per-command
      latency histograms, completing the `LATENCY` family.
      While `latency-tracking` is `yes` (a new `CONFIG`
      parameter, on by default as in Redis) every dispatched
      command adds its execution time to its own histogram,
      success or error, `LATENCY`/`SLOWLOG` included, whether or
      not it crossed the monitor threshold. Buckets are powers
      of two microseconds, 1 to 2^30, the top bucket catching
      anything slower so cumulative counts end at the call
      count; the reply is Redis's flattened map
      `[name, ["calls", n, "histogram", [bucket, cumulative,
      ...]], ...]`, empty buckets left out, no argument meaning
      every command with calls (table order), named commands in
      asked order once each, unknown or uncalled names left
      out. Keyed by top-level name only (no `config|get` split),
      through a small hash over the command-name table, which
      moved to file scope for this and for `COMMAND`; unknown
      names get no histogram, so invented names cannot grow
      it, and the per-client family, transaction control, and a
      blocking wait are not recorded (a blocking command in
      `MULTI` records its one try at `EXEC`). `LATENCY RESET`
      and turning tracking off leave the counts standing, as in
      Redis; they live for the life of the process, per node,
      and `HISTOGRAM` answers during a `CLIENT PAUSE ... WRITE`.
      Next: `CONFIG RESETSTAT`, now that the histograms are a
      counter set with an obvious reset, deciding which other
      counters it zeroes with them.
- [x] `CONFIG RESETSTAT` (0.143.0): the statistics reset, now
      that the histograms gave it a counter set with an obvious
      reset. It zeroes exactly the cumulative counters cinder
      keeps -- `total_commands_processed`, the per-command
      latency histograms, `threadpool_jobs_completed`, and
      `aof_flushes_completed` (the last two through new reset
      entry points in the thread pool and the AOF, each under
      the lock its counter already lives behind; the AOF's
      append/synced counts deferred replies wait on are
      untouched, so no waiter is released or stranded) -- and
      nothing else: the slow log and latency monitor keep
      their entries and samples (their own `RESET`s, as in
      Redis), and uptime, keys, replication offsets, and
      last-save state stand, being state rather than
      statistics. Counters cinder does not keep (keyspace
      hits/misses, expired/evicted, connections, network
      bytes) stay uninvented in `INFO` and unreset here. The
      reset counts itself away (the next `INFO` reads 1,
      itself) while `CONFIG`'s histogram restarts at the
      `RESETSTAT` call, the recorder running after dispatch.
      Per-node admin state: never AOF-logged or replicated,
      queued inside `MULTI`, held by a `CLIENT PAUSE ...
      WRITE` like `CONFIG SET`. (Also fixed `CINDER_VERSION`,
      still 0.141.0 after the 0.142.0 histogram release.)
      Next: the `INFO` counters Redis reports that cinder
      does not keep yet -- keyspace hits/misses and
      expired/evicted keys first -- so `RESETSTAT` has the
      full set to zero.
- [x] `INFO` keyspace counters (0.144.0): `keyspace_hits`,
      `keyspace_misses`, `expired_keys`, and `evicted_keys` in
      `INFO`'s Keyspace section, the counters Redis reports that
      cinder did not keep, so `CONFIG RESETSTAT` now zeroes
      them with the rest. Hits/misses count in the store's one
      lookup path, gated to while a command runs (the per-
      command context `CLIENT TRACKING`/`NO-TOUCH` already
      install): a replicated command counts, AOF replay,
      snapshot loads, the expiry scan, and a parked blocking
      command's per-iteration retries do not (its first try
      counted). A back-to-back repeat lookup of the same key
      with the same outcome inside one command counts once --
      handlers type-check then operate, and that is Redis's one
      logical lookup, not two hash probes -- while a repeat
      with the other outcome (`DEL k k`: hit, then miss) counts
      both. `expired_keys` increments at every removal-by-
      expiry site: lazy purge on lookup, the periodic scan,
      the `KEYS`/`RANDOMKEY` walks, and a hash emptied by its
      last field expiring; `evicted_keys` in the approximate-
      LRU eviction loop. A flush, `DEL`, or overwrite counts as
      neither. Smoke checks pin exact counts across
      `SET`/`GET`/`EXISTS`/`MGET`, an expired key, a capped
      server evicting under 2500 writes, and `RESETSTAT`
      zeroing all four. Next: the remaining `INFO` counters
      Redis reports -- `total_connections_received` and the
      network byte counts -- completing the set `RESETSTAT`
      zeroes, then `INFO [section]` filtering.

- [x] `INFO` connection/network counters (0.145.0):
      `total_connections_received`, `total_net_input_bytes`,
      and `total_net_output_bytes` beside
      `total_commands_processed`, completing the counter set
      `CONFIG RESETSTAT` zeroes (it now zeroes these three
      too). Connections count at `accept()` -- the outbound
      replication link is dialed, not received, and never
      counts; bytes count where they actually move, at the
      event loop's socket read and at every client-socket
      write site (the immediate batch write, the `EPOLLOUT`
      drain, the `QUIT` deferred flush, and the shutdown
      flush), over normal clients, replica connections, and
      the link to a primary alike, as Redis counts them.
      `MIGRATE`'s outbound socket is not a client and counts
      for neither. Smoke checks pin exact values across a
      `RESETSTAT` (the next `INFO` reads 0 connections, its
      own 14 request bytes in, the reset's `+OK` out) and a
      fresh connection's `PING`. Next: `INFO [section]`
      filtering.

- [x] `INFO [section ...]` filtering (0.146.0): section
      selection as in Redis, several sections at once (Redis
      7.0+). The three sections cinder emits -- `server`,
      `keyspace`, `replication` -- are selected
      case-insensitively, duplicates collapsed, output in that
      canonical order; no argument, `default`, `all`, and
      `everything` all answer the three, there being no
      non-default or module sections for `all`/`everything` to
      add. A name cinder does not emit -- a Redis section with
      no counterpart here (`clients`, `memory`, `persistence`,
      `stats`, `cpu`, `commandstats`, `latencystats`,
      `cluster`, `sentinel`, `modules`, `errorstats`; the
      counters Redis files under Stats and Persistence live
      under Server/Keyspace here), or any unknown word -- is
      ignored, as Redis ignores a section it does not know, so
      `INFO bogus` is an empty bulk string and
      `INFO server bogus` is the Server section alone. Smoke
      checks pin each section alone (and the other sections'
      fields absent), multi-section order/dedup, the three
      aliases, and the unknown/unemitted cases. Next: an
      `INFO commandstats` section from the per-command latency
      histograms cinder already keeps (`cmdstat_<cmd>:calls=...`
      in Redis's shape), the first section beyond the original
      three.

- [x] `INFO commandstats` (0.147.0): the first section beyond
      the original three, in Redis's shape -- one
      `cmdstat_<command>:calls=<n>,usec=<n>,usec_per_call=<x.xx>`
      line per command with recorded calls, in `COMMAND`-table
      order, part of the default/`all`/`everything` answer and
      selectable on its own. It shares the per-command table
      the latency histograms already kept, split in two: calls
      and total execution microseconds are recorded for every
      dispatched command whether or not `latency-tracking` is
      on (that switch now gates only the histogram buckets and
      their call count, whose cumulative counts still end at
      that count), as in Redis, while the timing point is the
      histograms' own -- execution only, queued commands at
      `EXEC`, replicated commands on the replica, AOF replay
      never, success or error alike, the per-client family,
      transaction control, a blocking wait, and unknown names
      unrecorded. Dispatch therefore always times now (the
      clock used to be skipped when slowlog, latency, and
      tracking were all off). The recorder runs after dispatch,
      so `INFO commandstats` does not include the `INFO` asking
      and `CONFIG RESETSTAT` -- which zeroes the section with
      the histograms -- restarts `CONFIG`'s own line at the
      reset call. Redis's `rejected_calls`/`failed_calls` are
      not tracked separately and are omitted, not zeroed.
      Smoke checks pin exact call counts after a `RESETSTAT`
      (`ping` 3, `set` 1, `config` 1, `info` absent then 1),
      the usec/usec_per_call shape, canonical section order,
      and counting continuing with `latency-tracking` off while
      the histogram stays gated. Next: an `INFO errorstats`
      section (`errorstat_<code>:count=<n>` in Redis's shape),
      counting error replies by their error code at the same
      dispatch point.

- [x] `INFO errorstats` (0.148.0): the second section beyond
      the original three, in Redis's shape -- one
      `errorstat_<code>:count=<n>` line per error code seen
      since the last `CONFIG RESETSTAT`, in code order so the
      section is deterministic whatever order errors arrived
      in, part of the default/`all`/`everything` answer and
      selectable on its own. The code is the first token of
      the error reply on the wire (`ERR` for most cinder
      errors, `BUSYKEY`/`IOERR` where the reply carries those
      codes), read back from the reply at the same dispatch
      point commandstats records at: a top-level error reply
      counts once, a queued command counts at `EXEC` (its
      error element was a top-level error in its own
      dispatch), a replicated command counts on the replica,
      AOF replay never, and an unknown command name counts
      under `ERR`, as its reply says, even though it gets no
      commandstats line. Errors answered outside dispatch --
      the `NOAUTH` gate, `AUTH`'s `WRONGPASS`, `HELLO`'s
      `NOPROTO`, a blocking client's `UNBLOCKED` -- are not
      counted, the same boundary commandstats draws, and a
      code with no errors since the reset has no line.
      `CONFIG RESETSTAT` zeroes the section, as in Redis.
      Smoke checks pin the empty section after a reset, exact
      counts (`ERR` 5 across a non-integer `INCR`, a
      wrong-type `LPUSH`, wrong-arity `GET`, an unknown
      command, and a queued `INCR` erroring at `EXEC`;
      `BUSYKEY` 1 from a `RESTORE` onto an existing key),
      code order, a successful `INFO` adding nothing,
      canonical section order, and the second reset emptying
      it again. Next: `failed_calls` on the commandstats
      lines, now that dispatch reads the reply's error code --
      per-command error counts beside `calls`/`usec`, as in
      Redis (`rejected_calls` stays omitted until cinder has
      a pre-execution rejection to count).

- [x] `failed_calls` on `INFO commandstats` (0.149.0): each
      `cmdstat_<command>` line now ends
      `,failed_calls=<n>`, as in Redis -- of that command's
      dispatched calls, the ones whose reply was a top-level
      error. It is the same test errorstats applies to the
      reply at the same dispatch point (the errorstats recorder
      now answers whether the reply was such an error, and the
      commandstats recorder takes that answer), so the two
      sections agree by construction: a queued command's
      failure lands at `EXEC`, a replicated command's on the
      replica, AOF replay never, errors answered outside
      dispatch and successes never, and an unknown name gets
      no line to fail on though errorstats still counts its
      `ERR`. A command with only successes reports
      `failed_calls=0` -- a real zero, counted, not invented.
      Redis's `rejected_calls` (refused before execution) stays
      omitted until cinder has a pre-execution rejection to
      count. `CONFIG RESETSTAT` zeroes it with the rest of the
      line (the table memset already covered the new field).
      Smoke checks pin zeros on the all-success lines, exact
      calls/failed pairs after the errorstats sequence
      (`incr` 2/2 across the direct and queued failures,
      `lpush`/`get`/`restore` 1/1, `set`/`dump`/`config`/`info`
      all zero-failed, no line for the unknown command or
      transaction control), and the reset zeroing it. Next:
      `rejected_calls` needs a pre-execution rejection first --
      the `NOAUTH` gate is the natural one, counted per command
      where Redis counts it, which means recording at the gate
      rather than in dispatch.

- [x] `rejected_calls` on `INFO commandstats` (0.150.0): each
      `cmdstat_<command>` line now carries Redis's
      `rejected_calls` between `usec_per_call` and
      `failed_calls` -- calls refused before execution, which in
      cinder is the `NOAUTH` gate: the event loop's gate and a
      bare `HELLO` answering `NOAUTH` itself, recorded at the
      gate per known command name rather than in dispatch. A
      command only ever refused still gets a line, with
      `calls=0` and `usec_per_call=0.00`; an unknown name refused
      at the gate gets none (no entry, as with dispatched calls),
      and a rejection is not a dispatched call -- no calls/usec,
      no histogram bucket, no errorstats count (that section
      keeps its dispatch boundary). `CONFIG RESETSTAT` zeroes it
      with the rest of the line (the table memset already covered
      the new field). Smoke checks pin zeros on the all-success
      lines, exact calls/rejected/failed triples on a
      `--requirepass` server (`ping` 1/2/0 across the two gated
      calls and the one after `AUTH`, `client` 0/4/0, `hello`
      0/1/0 from the bare `HELLO`, no line for the gated unknown
      command or `AUTH`), the rejected-only `usec_per_call`, and
      the reset zeroing it before a fresh gated `PING` restarts
      its line as rejected-only. Next: an `INFO latencystats`
      section (`latency_percentiles_usec_<command>` from the
      per-command histograms cinder already keeps), the last
      Redis section with a counterpart here.

- [x] `INFO latencystats` (0.151.0): the sixth section, in
      Redis's shape -- one
      `latency_percentiles_usec_<command>:p50=<usec>,p99=<usec>,p99.9=<usec>`
      line per command with histogrammed calls, in
      `COMMAND`-table order between Commandstats and
      Errorstats, part of the default/`all`/`everything` answer
      and selectable on its own. It reads straight off the
      per-command latency histograms, so `latency-tracking`
      gates it (calls made while tracking was off are in
      commandstats but in no percentile), a queued command
      lands at `EXEC`, a replicated command on the replica,
      AOF replay and `NOAUTH`-rejected calls never, the asking
      `INFO` appears from the next one on, and
      `CONFIG RESETSTAT` zeroes it with the histograms (the
      reset call's own `config` line restarts it). Each
      percentile is the upper bound of the smallest
      power-of-two bucket whose cumulative count reaches that
      percentile's rank -- the resolution the histogram
      actually keeps, as `LATENCY HISTOGRAM` exposes it, not
      an interpolated value. The percentiles are Redis's
      default p50/p99/p99.9; its configurable
      `latency-tracking-info-percentiles` is not implemented.
      Smoke checks pin the section alone with only `config`
      after a reset, the exact command set after
      `PING`/`SET`, the percentile shape (ordered powers of
      two), exact agreement with `ping`'s `LATENCY HISTOGRAM`
      buckets, canonical section order, tracking-off gating,
      and the reset. Next: the
      `latency-tracking-info-percentiles` CONFIG parameter, so
      the exported percentiles are configurable as in Redis.

- [x] `latency-tracking-info-percentiles` CONFIG (0.152.0):
      the percentiles `INFO latencystats` exports are
      configurable, as in Redis -- a real `CONFIG` parameter
      (in `CONFIG GET *`, settable at runtime, validated with
      every other pair before any is applied, named in
      `CONFIG HELP`), default `50 99 99.9`. A value is 1 to
      16 space-separated percentiles, each above 0 and at
      most 100 with at most six decimal places, exported in
      the order given; anything else (empty, zero, over 100,
      signed, junk, comma-separated, a seventh decimal
      place, a seventeenth percentile) is refused whole and
      the old value stands. Percentiles are stored as exact
      decimal integers (millionths of a percent), so parsing,
      the normalised read-back (`50.0` reads as `50`), the
      `p<label>` INFO labels, and the rank arithmetic are
      all exact -- 99.9% of 1000 calls ranks exactly 999,
      never a floating-point neighbour -- and each exported
      value is still the power-of-two bucket bound the
      histogram actually keeps. Smoke checks pin the default
      in `CONFIG GET *`, normalisation, label order and
      ordering for `50 90 99.99 100` with `p100` at ping's
      top histogram bucket, every refused shape leaving the
      value unchanged, multi-pair atomicity, a `25 75`
      relabelling, and restoring the default. Next: an
      `INFO clients` section (`connected_clients` /
      `blocked_clients` from the real connection table),
      the next Redis section with a counterpart here.

- [x] `INFO clients` (0.153.0): the seventh section, in
      Redis's shape and place (after Server) --
      `connected_clients` / `blocked_clients` counted live
      off the real connection table at the moment `INFO`
      runs. Normal clients only, as in Redis: replica
      connections (already counted under Replication as
      `connected_replicas`) and this node's outbound link to
      its primary are not clients, and a connection marked
      dead awaiting the sweep no longer counts;
      `blocked_clients` is the subset parked on a blocking
      command (the `XREAD` / `XREADGROUP BLOCK` and
      blocking-pop parks `CLIENT INFO`'s `B` flag reports --
      a command held by `CLIENT PAUSE` is not blocked in
      Redis's sense and does not count). Part of the
      default/`all`/`everything` answer and selectable on
      its own; state, not statistics, so
      `CONFIG RESETSTAT` leaves both alone, and fields
      Redis reports that cinder does not track
      (`maxclients` -- cinder sets no client limit -- the
      recent buffer peaks) stay omitted rather than
      invented. Smoke checks pin the section alone and in
      canonical order, exact counts as connections open
      (1, then 2), a `BLPOP`-parked connection raising
      `blocked_clients` to 1 and dropping back to 0 when
      woken, and the count returning to 1 once the extra
      connections close. Next: `tracking_clients` on the
      same section (connections with `CLIENT TRACKING` on,
      which cinder already tracks per connection), the
      next Redis clients field with a counterpart here.

- [x] `tracking_clients` on `INFO clients` (0.154.0): the
      third Clients field, after `blocked_clients` as in
      Redis -- the subset of the counted normal clients with
      `CLIENT TRACKING` on, in any mode (default, `BCAST`,
      `OPTIN`/`OPTOUT`, `NOLOOP`, with or without
      `REDIRECT`). Counted live off the same connection-table
      walk as `connected_clients`/`blocked_clients` rather
      than read from the internal tracking counter, so the
      dead/replica/link exclusions apply to it too and the
      three counts always describe one moment; re-issuing
      `TRACKING ON` (which replaces the options) counts the
      connection once, `TRACKING OFF` and disconnect drop
      it, and `CONFIG RESETSTAT` leaves it alone (state, not
      a statistic). Smoke checks pin the field at 0 in every
      exact Clients dict, 1 after `TRACKING ON`, still 1
      after a `BCAST` re-issue, 2 with a second `OPTIN`
      connection, unchanged across `CONFIG RESETSTAT`, 1
      after `TRACKING OFF`, and 0 once both tracking
      connections close. Next: `watching_clients` on the
      same section (connections with a live `WATCH`, which
      cinder already tracks per connection), the next Redis
      clients field with a counterpart here (`pubsub_clients`
      has none -- cinder has no pub/sub).

- [x] `watching_clients` on `INFO clients` (0.155.0): the
      fourth Clients field, after `tracking_clients` as in
      Redis (`pubsub_clients`, which sits between them
      there, has no counterpart -- cinder has no pub/sub)
      -- the subset of the counted normal clients with a
      live `WATCH`: a non-empty watch set, however many
      keys it holds and whether or not a watched key has
      since changed (the watch stands until it is cleared).
      Counted live off the same connection-table walk as
      the other three fields, so the dead/replica/link
      exclusions apply to it too and all four counts
      describe one moment; re-watching a key (or watching
      more keys) counts the connection once, the watch
      stands inside `MULTI`, and `UNWATCH`, `EXEC`,
      `DISCARD`, `RESET`, and disconnect drop it.
      `CONFIG RESETSTAT` leaves it alone (state, not a
      statistic). Smoke checks pin the field at 0 in every
      exact Clients dict, 1 after `WATCH`, still 1 after
      re-watching the same key plus another, 2 with a
      second watching connection, unchanged across
      `CONFIG RESETSTAT`, 1 after `UNWATCH`, still 1
      inside `MULTI`, 0 after `EXEC`, 2 again with both
      connections watching, 1 after `DISCARD`, and 0 once
      both watching connections close. Next:
      `total_watching_keys` on the same section (the sum
      of the watch-set sizes cinder already tracks per
      connection), the next Redis clients field with a
      counterpart here.

- [x] `total_watching_keys` on `INFO clients` (0.156.0): the
      fifth Clients field, after `watching_clients` as in
      Redis -- the sum of the watch-set sizes over the
      counted normal clients. The same key watched by two
      connections counts twice, as in Redis, whose total is
      per watched-key entry, not distinct keys; re-watching
      a key on one connection refreshes its entry rather
      than adding one. Counted live off the same
      connection-table walk as the other four fields, so the
      dead/replica/link exclusions apply to it too and all
      five counts describe one moment; `UNWATCH`, `EXEC`,
      `DISCARD`, `RESET`, and disconnect drop a connection's
      keys from the sum, and `CONFIG RESETSTAT` leaves it
      alone (state, not a statistic). Smoke checks pin the
      field at 0 in every exact Clients dict before any
      `WATCH`, 1 after `WATCH`, 2 after re-watching the same
      key plus another, 3 with a second connection watching
      one of the same keys, unchanged across
      `CONFIG RESETSTAT`, 1 after `UNWATCH`, 0 after `EXEC`,
      2 again with both connections watching one key each,
      1 after `DISCARD`, and 0 once both watching
      connections close. Next: `total_blocking_keys` on the
      same section (the sum of the key counts of the parked
      blocking commands cinder already tracks per
      connection), the next Redis clients field with a
      counterpart here.

- [x] `total_blocking_keys` on `INFO clients` (0.157.0): the
      sixth Clients field, after `total_watching_keys` as in
      Redis -- the sum of the key counts of the parked
      blocking commands over the counted normal clients:
      the stream count of a parked `XREAD` / `XREADGROUP
      BLOCK` and the key count of a parked blocking pop
      (for `BLMOVE`/`BRPOPLPUSH` the one source key; the
      destination is written, not waited on, so it does not
      count). The same key waited on by two connections
      counts twice, per parked-command entry, not distinct
      keys. Counted live off the same connection-table walk
      as the other five fields, so the dead/replica/link
      exclusions apply to it too and all six counts describe
      one moment; waking, timing out, `CLIENT UNBLOCK`, and
      disconnect drop a connection's keys from the sum, and
      `CONFIG RESETSTAT` leaves it alone (state, not a
      statistic). Smoke checks pin the field at 0 in every
      exact Clients dict before any blocking command, 1 for
      the one-key `BLPOP`, 2 for a two-key `BLPOP`, 3 with a
      second connection waiting on one of the same keys,
      unchanged across `CONFIG RESETSTAT`, 1 after the first
      blocker wakes, 0 after the second wakes and both close,
      2 for a two-stream `XREAD BLOCK`, 3 with a parked
      `XREADGROUP BLOCK` beside it, 1 after the `XREAD`
      wakes, and 0 once the `XREADGROUP` wakes and both
      stream connections close. Next:
      `total_blocking_keys_on_nokey` on the same section
      (the parked keys that do not exist in the store, which
      cinder can check per parked key), the next Redis
      clients field with a counterpart here.

- [x] `total_blocking_keys_on_nokey` on `INFO clients`
      (0.158.0): the seventh Clients field, after
      `total_blocking_keys` as in Redis -- the subset of the
      parked blocking keys that do not exist in the store at
      the moment `INFO` runs. Each parked key (blocking-pop
      keys, `XREAD` / `XREADGROUP BLOCK` streams; a
      `BLMOVE`/`BRPOPLPUSH` destination is not waited on, so
      it is in neither total) is checked live off the same
      connection-table walk as the other six fields, with a
      new side-effect-free store peek: no keyspace hit/miss
      counted, no `CLIENT TRACKING` read recorded, no
      LRU/idle stamp moved, and nothing purged -- an expired
      key, or a hash whose fields have all expired, simply
      reads as missing, and the lazy purge still happens on
      the next real access. So the count is judged at `INFO`
      time, not park time: an existing stream with no new
      entries and a wrong-type value created under a parked
      `BLPOP` are in `total_blocking_keys` but not here,
      deleting the key puts it back, and the same missing
      key waited on by two connections counts twice, per
      parked-command entry. `CONFIG RESETSTAT` leaves it
      alone (state, not a statistic). Smoke checks pin the
      field at 0 in every exact Clients dict before any
      blocking command, 1 for the one-key `BLPOP` on a
      missing key, 2 for a two-key `BLPOP`, 3 with a second
      connection waiting on one of the same missing keys,
      unchanged across `CONFIG RESETSTAT`, 1 after the first
      blocker wakes (the popped list is gone), 0 after the
      second wakes, 2 for a two-stream `XREAD BLOCK` on
      missing streams, still 2 with a parked
      `XREADGROUP BLOCK` on an existing (`MKSTREAM`) stream
      beside it (total 3), 0 once only that existing-stream
      blocker remains, and, in a dedicated live-judgement
      pass, 1 parked on a missing key with the peek counting
      no keyspace lookup, 0 after the key is created as a
      string under the waiter, unchanged across
      `CONFIG RESETSTAT`, 1 again after the key is deleted,
      and 0 once the blocker wakes and closes. Next:
      `clients_in_timeout_table` on the same section (the
      parked blocking commands carrying a deadline, which
      cinder already tracks per connection), the next Redis
      clients field with a counterpart here.

- [x] `clients_in_timeout_table` on `INFO clients`
      (0.159.0): the eighth Clients field, after
      `total_blocking_keys_on_nokey` as in Redis -- the
      subset of the blocked clients whose parked command
      carries a deadline, as in Redis, whose timeout table
      holds exactly the clients a timeout will wake. A
      non-zero timeout on a blocking pop/move or a non-zero
      `BLOCK` on `XREAD` / `XREADGROUP` counts
      (`deadline_ms >= 0` on the parked request, checked
      live off the same connection-table walk as the other
      seven fields, so the dead/replica/link exclusions
      apply to it too and all eight counts describe one
      moment); timeout/`BLOCK` 0 waits forever, carries no
      deadline, and is not counted however long it parks,
      and neither is a `BLOCK` so large its deadline would
      overflow, which cinder parks with no deadline rather
      than a wrapped one. Cinder has no `WAIT`/`WAITAOF`,
      so parked blocking commands are the only entries its
      table can hold, and a command held by `CLIENT PAUSE`
      is not an entry either (the pause deadline is the
      server's, not the client's). Waking, timing out,
      `CLIENT UNBLOCK`, and disconnect drop the entry with
      the park, and `CONFIG RESETSTAT` leaves it alone
      (state, not a statistic). Smoke checks pin the field
      at 0 in every exact Clients dict before this pass
      (every earlier blocker waited forever), 1 for a
      60-second `BLPOP`, still 1 with a second
      wait-forever `BLPOP` parked beside it, unchanged
      across `CONFIG RESETSTAT`, 0 after the timed blocker
      wakes while the forever one still parks, 1 for a
      1-second `BLPOP` and 0 again once its deadline passes
      and it answers the nil array, 1 for a timed
      `XREAD BLOCK`, 2 with a timed `XREADGROUP BLOCK`
      beside it, 1 after the `XREAD` wakes, and 0 once the
      `XREADGROUP` wakes and both stream connections close.
      Next: `client_recent_max_input_buffer` on the same
      section (the biggest input buffer among the counted
      clients, the `qbuf` cinder already reports per
      connection in `CLIENT INFO`/`LIST`), the next Redis
      clients field with a counterpart here.

- [x] `client_recent_max_input_buffer` on `INFO clients`
      (0.160.0): the ninth Clients field, in Redis's place
      after `connected_clients` (`cluster_connections` /
      `maxclients` between them there have no counterpart
      -- cinder is not clustered and sets no client limit)
      -- the biggest pending input buffer among the
      counted normal clients, counted live off the same
      connection-table walk as the other eight fields, so
      the dead/replica/link exclusions apply to it too and
      all nine values describe one moment. Pending is the
      `qbuf` `CLIENT INFO`/`LIST` reports per connection
      (a new per-connection consumed-head marker makes
      both exact): bytes read but not yet executed -- a
      partial command still arriving, a `CLIENT
      PAUSE`-held command and whatever is pipelined
      behind it, or commands pipelined behind a parked
      blocking command. The running command is already
      consumed and does not count, so an idle server
      reads 0, as in Redis, and bytes pipelined behind
      the `INFO` request itself do count; a buffer drains
      out of the max as its command completes (dropping
      to the next biggest still pending), disconnect
      drops it with the connection, and `CONFIG
      RESETSTAT` leaves it alone (state, not a
      statistic). Smoke checks pin the field at 0 in
      every exact Clients dict before this pass, the exact
      byte count of a partial `GET` still arriving, the
      same count as that connection's `qbuf` in `CLIENT
      LIST` with `CLIENT INFO`'s own `qbuf` at 0, still
      the bigger count with a smaller partial parked
      beside it, unchanged across `CONFIG RESETSTAT`, the
      smaller count once the big partial completes, 0
      once the smaller connection closes, the exact count
      of a partial `PING` pipelined behind the `INFO`
      request itself, and 0 once both partial connections
      close. Next: `client_recent_max_output_buffer` on
      the same section (the biggest output buffer among
      the counted clients, the `obl` cinder already
      reports per connection in `CLIENT INFO`/`LIST`),
      the next Redis clients field with a counterpart
      here.

- [x] `client_recent_max_output_buffer` on `INFO clients`
      (0.161.0): the tenth Clients field, in Redis's place
      after `client_recent_max_input_buffer` -- the biggest
      pending output buffer among the counted normal
      clients, counted live off the same connection-table
      walk as the other nine fields, so the
      dead/replica/link exclusions apply to it too and
      all ten values describe one moment. Pending is the
      `obl` `CLIENT INFO`/`LIST` reports per connection:
      reply bytes composed but not yet written to the
      socket -- a slow reader's undelivered replies,
      tracking invalidations queued for it, or replies
      to commands pipelined ahead of the `INFO` request
      in the same batch. The `INFO` reply itself is not
      yet queued and does not count, so an idle server
      reads 0, as in Redis; a buffer drains out of the
      max as the socket accepts its bytes, disconnect
      drops it with the connection, and `CONFIG
      RESETSTAT` leaves it alone (state, not a
      statistic). A reply parked in the deferred queue
      under `--aof-fsync always` is not in `obl`, so it
      does not count until the sync releases it into
      the output buffer -- the same boundary `CLIENT
      INFO`'s `obl` draws. Smoke checks pin the field
      at 0 in every exact Clients dict before this pass,
      the exact byte count of a big `GET` reply
      pipelined ahead of the `INFO` request itself,
      `CLIENT INFO`'s own `obl` at 0, the exact count
      of a pipelined `+PONG`, a slow reader's
      undelivered replies raising it from another
      connection with `CLIENT LIST`'s `obl` to match,
      unchanged across `CONFIG RESETSTAT`, and 0 once
      the slow reader closes. That completes the Redis
      Clients fields with a counterpart here
      (`cluster_connections` / `maxclients` /
      `pubsub_clients` have none). Next: an `INFO stats`
      section (`total_reads_processed` /
      `total_writes_processed`, counted at the same
      dispatch point as commandstats), the next Redis
      section with counters cinder can keep honestly.

- [x] `INFO stats` (0.162.0): the eighth section, in
      Redis's place after Clients --
      `total_reads_processed` / `total_writes_processed`.
      These are read/write *events* on client sockets in
      Redis, not read/write commands, so they are counted
      where the bytes move, beside the net byte counters,
      not at the commandstats dispatch point the previous
      entry guessed: one per `read()`/`write()` that
      transferred bytes, over the same socket set as
      `total_net_input_bytes`/`total_net_output_bytes`
      (normal clients, replica connections, and this
      node's link to its primary; `MIGRATE`'s outbound
      socket counts for neither). A pipeline that arrives
      in one read and is answered in one batch write is
      one of each however many commands it carries, a
      command arriving in two chunks is two reads, a reply
      the socket takes in pieces is a write per piece
      (the `EPOLLOUT`, batch-end, deferred-flush, and
      shutdown write paths all count), and an attempt that
      transfers nothing (`EAGAIN`, a peer that closed)
      counts nothing. The asking `INFO`'s own request read
      is already counted and its reply write is not;
      `CONFIG RESETSTAT` zeroes both, its own request read
      counted away and its `+OK` the first write after it.
      Part of the default/`all`/`everything` answer and
      selectable on its own; the other counters Redis
      files under Stats stay under Server/Keyspace here,
      and fields with no counterpart (`rejected_connections`
      -- cinder sets no client limit -- the instantaneous
      rates, the I/O-thread splits) stay omitted rather
      than invented. Smoke checks pin the section alone and
      in canonical order, 1/1 right after a `RESETSTAT`, a
      `SET` and a `GET` as one event each either way, a
      two-`PING` pipeline as one read and one write, a
      partial command as two reads with the exact totals
      across the polling that observes it, and 1/1 again
      after a second `RESETSTAT`. Next: `sync_full` /
      `sync_partial_ok` / `sync_partial_err` on the same
      section, counted where `SYNC`/`PSYNC` already decide
      between a full sync, a partial resync, and a refused
      partial, the next Redis stats fields with a
      counterpart here.

- [x] `sync_full` / `sync_partial_ok` / `sync_partial_err`
      on `INFO stats` (0.163.0): the next three Stats fields,
      in Redis's relative order ahead of
      `total_reads_processed` / `total_writes_processed`,
      counted where `SYNC`/`PSYNC` already decide between a
      full sync, a partial resync, and a refused partial.
      `sync_full` counts full syncs served to a replica
      connection -- `SYNC`, `PSYNC ? -1` asking for one
      outright, and a `PSYNC` whose partial resync was
      refused and fell back to a full sync;
      `sync_partial_ok` counts `PSYNC`s answered `+CONTINUE`
      from the backlog; `sync_partial_err` counts `PSYNC`s
      that named a run id other than `?` and were refused --
      an unknown run id, an offset no longer (or not yet)
      in the backlog, or an unparseable offset -- each
      refusal also counting in `sync_full` for the
      fallback. `PSYNC ? -1` is an explicit full-sync
      request, not a refused partial, so it adds to
      `sync_full` only. Counted on the primary serving the
      sync, so a malformed `SYNC`/`PSYNC` (wrong arity) and
      one refused at the `NOAUTH` gate serve no sync and
      count nothing; `CONFIG RESETSTAT` zeroes all three,
      as in Redis. Smoke checks pin the three at 0 in every
      exact Stats dict, `PSYNC ? -1` and `SYNC` as
      `sync_full` only, an unknown run id / a future offset
      / an unparseable offset as refused partials falling
      back to full, a `PSYNC` at the current offset as
      `+CONTINUE` with `sync_partial_ok` only, and all
      three zeroed again by `RESETSTAT`. Next:
      `total_error_replies` on the same section, counted
      where errorstats already sees a top-level error reply
      leave dispatch, the next Redis stats field with a
      counterpart here.

- [x] `total_error_replies` on `INFO stats` (0.164.0): the
      next Stats field, in Redis's relative order after
      `sync_partial_err` and ahead of
      `total_reads_processed` / `total_writes_processed`,
      counted in `dispatch()` where errorstats already sees
      a top-level error reply leave dispatch, so it is the
      sum of the Errorstats section's counts -- save an error
      whose code found that section's fixed table full, which
      still counts here, the counter being a plain total, not
      a sum over the table. A queued command counts at
      `EXEC`, a replicated command counts on the replica, an
      unknown command name counts under its `ERR`, and AOF
      replay never counts; errors answered outside dispatch
      (the `NOAUTH` gate, `AUTH`'s `WRONGPASS`, `HELLO`'s
      `NOPROTO`, a blocking client's `UNBLOCKED`),
      successes, and array replies holding error elements a
      handler built itself count nothing, the same boundary
      errorstats and commandstats draw. `CONFIG RESETSTAT`
      zeroes it, as in Redis. Smoke checks pin it at 0 in
      every exact Stats dict, the field order, a dispatched
      `INCR` error / an unknown command / a queued error at
      `EXEC` as three (matching errorstats' `ERR` count),
      successes adding nothing, `RESETSTAT` zeroing it, and
      a protected server's `NOAUTH` / `WRONGPASS` / `NOPROTO`
      answers leaving it at 0. Next:
      `instantaneous_ops_per_sec` on the same section,
      sampled from `total_commands_processed` over a short
      window, the next Redis stats field with a counterpart
      here.

- [x] `instantaneous_ops_per_sec` on `INFO stats`
      (0.165.0): the next Stats field, in Redis's relative
      order ahead of `sync_full`, a rate sampled from
      `total_commands_processed` over a short window rather
      than a cumulative counter. A sample (time, command
      count) is recorded where commands are counted, at most
      once every 100 ms, into a 16-entry ring -- Redis's own
      sampling shape -- and the reported rate is the commands
      counted since the oldest sample still inside the last
      1.6 s, divided by that sample's age, with the current
      count as the endpoint, so a burst shows at the next
      `INFO` rather than at the next sample. It reads 0 until
      the window spans 100 ms, so startup and the `INFO` right
      after a `CONFIG RESETSTAT` (which clears the sample
      window with the counter, as in Redis) both read 0, and
      it decays back to 0 once every sample has aged out of
      the window, so an idle server reports 0 however busy it
      was before. Whatever `total_commands_processed` counts
      it counts: replicated commands included, AOF replay
      not, since replay never bumps the counter. Smoke checks
      pin it at 0 in every exact Stats dict right after a
      `RESETSTAT`, first in the field order, rising under a
      100-`PING` burst once the window has spanned 100 ms,
      cleared back to 0 by `RESETSTAT`, and decayed to 0
      after 1.75 s idle; away from a reset the exact Stats
      dicts pin it as a non-negative integer, its value there
      being timing-dependent. Next:
      `instantaneous_input_kbps` /
      `instantaneous_output_kbps` on the same section,
      sampled the same way from
      `total_net_input_bytes` / `total_net_output_bytes`, the
      next Redis stats fields with a counterpart here.

- [x] `instantaneous_input_kbps` /
      `instantaneous_output_kbps` on `INFO stats` (0.166.0):
      the next two Stats fields, in Redis's relative order
      after `instantaneous_ops_per_sec` and ahead of
      `sync_full`, sampled the same way from
      `total_net_input_bytes` / `total_net_output_bytes` --
      the one 16-entry ring now records the command count and
      both byte counters in each sample, still where commands
      are counted, at most once every 100 ms, and a rate is
      its counter's growth since the oldest sample still
      inside the last 1.6 s divided by that sample's age, with
      the current counter as the endpoint. Reported as Redis
      reports them: kilobytes per second (bytes per second /
      1024) with two decimals. The asking `INFO`'s own request
      bytes are in the input endpoint and its reply is not in
      the output one, the same boundary the cumulative
      counters draw. Both read `0.00` until the window spans
      100 ms -- startup and the `INFO` right after a `CONFIG
      RESETSTAT`, which clears the sample window with the
      counters, as in Redis -- and decay back to `0.00` once
      every sample has aged out, so an idle server reports 0
      however busy it was before; whatever the byte counters
      count they count, replication-link bytes included.
      Smoke checks pin the pair at `0.00` in every exact Stats
      dict right after a `RESETSTAT`, the field order, both
      rising above 1 kbps under a 100-`PING` burst once the
      window has spanned 100 ms, and both decayed to `0.00`
      after 1.75 s idle; away from a reset the exact Stats
      dicts pin their two-decimal shape, their values there
      being timing-dependent. Next: `eventloop_cycles` on the
      same section, counted where the epoll loop turns, the
      next Redis stats field with a counterpart here.

- [x] `eventloop_cycles` on `INFO stats` (0.167.0): the
      next Stats field, in Redis's relative order after
      `total_writes_processed`, turns of the epoll loop
      counted where the loop turns -- one per `epoll_wait`
      that returns, timeout turns included, so an idle
      server advances it about ten a second (the wait times
      out every 100 ms for the periodic checks) and a busy
      one counts a cycle per batch of ready sockets,
      however many commands the batch carries; a wait
      interrupted by a signal (`EINTR`) turns nothing and
      counts nothing. The asking `INFO`'s own cycle is
      already counted, since the wait that delivered its
      request returned before it ran, and each sequential
      command is delivered by its own turn, so the count
      strictly rises from one `INFO` to the next.
      `CONFIG RESETSTAT` zeroes it, its own cycle counted
      away, so an `INFO` right after reads at least 1 --
      its own cycle -- plus any idle timeout turns since
      the reset. Smoke checks pin it as an integer of at
      least 1 in every exact Stats dict (its exact value
      there being timing-dependent), last in the field
      order, strictly rising across sequential `INFO`s,
      advancing while idle, and zeroed by `RESETSTAT` back
      under a count built up before the reset. Next:
      `eventloop_duration_sum` on the same section, the
      loop-turn time summed where cycles are counted, the
      next Redis stats field with a counterpart here.

- [x] `eventloop_duration_sum` on `INFO stats` (0.168.0):
      the next Stats field, in Redis's relative order
      after `eventloop_cycles`, the processing time of
      completed loop cycles in microseconds -- a cycle
      starts where cycles count it (`epoll_wait`
      returning) and closes just before the next wait, so
      the sum covers event handling, the sweep and
      periodic work, and the next turn's housekeeping,
      everything except blocking in `epoll_wait`, whose
      idle time counts nothing. A cycle in progress is
      not in the sum yet, so the asking `INFO` sees
      completed cycles only and sequential `INFO`s never
      see it fall. `CONFIG RESETSTAT` zeroes it and
      restarts the in-progress cycle's clock, so only the
      post-reset remainder lands when that cycle closes.
      Smoke checks pin it as a non-negative integer in
      every exact Stats dict, last in the field order,
      never falling across sequential `INFO`s, growing
      by far less than an idle stretch while cycles
      advance through it, rising under a 200-`PING`
      burst, and zeroed by `RESETSTAT` back under a sum
      built up before the reset. Next:
      `eventloop_duration_cmd_sum` on the same section,
      the command-execution share of the same cycles,
      the next Redis stats field with a counterpart here.

- [x] `eventloop_duration_cmd_sum` on `INFO stats`
      (0.169.0): the next Stats field, in Redis's relative
      order after `eventloop_duration_sum`, the
      command-execution share of the loop's processing
      time in microseconds -- summed where dispatch times
      each command, the same timing point commandstats
      uses, so a queued command lands at `EXEC`, a
      replicated command counts on the replica, and AOF
      replay counts nothing; commands handled outside
      dispatch (the per-client family, transaction
      control, a blocking command's wait) add nothing,
      while an unknown name runs through dispatch and
      adds its tiny time. The asking `INFO` is not in its
      own reply and lands from the next one on, so
      sequential `INFO`s never see it fall, and idle time
      adds no command execution beyond the asking `INFO`s
      themselves. `CONFIG RESETSTAT` zeroes it, the reset
      call's own execution restarting it. Smoke checks
      pin it as a non-negative integer in every exact
      Stats dict, last in the field order, never falling
      across sequential `INFO`s, growing by far less than
      an idle stretch while cycles advance through it,
      rising under a 200-`PING` burst, and zeroed by
      `RESETSTAT` back under a sum built up before the
      reset. Next: `instantaneous_eventloop_cycles_per_sec`
      on the same section, the recent cycle rate sampled
      like the other instantaneous rates, the next Redis
      stats field with a counterpart here.

- [x] `instantaneous_eventloop_cycles_per_sec` on
      `INFO stats` (0.170.0): the next Stats field, in
      Redis's relative order after
      `eventloop_duration_cmd_sum`, the recent turn rate
      of the epoll loop -- sampled from
      `eventloop_cycles` like the other instantaneous
      rates (16-entry ring, at most one sample per
      100 ms, growth since the oldest sample inside the
      last 1.6 s over its age, current counter as the
      endpoint so the asking `INFO`'s own cycle is in
      it), but into its own ring fed where the loop
      turns, idle timeout turns included, since cycles
      advance with no command to sample at: an idle
      server reads its timeout cadence, about ten a
      second, not 0, and sequential commands, a cycle
      each, drive it well above that. It reads 0 until
      the window spans 100 ms and `CONFIG RESETSTAT`
      clears the ring with the counter. Smoke checks pin
      it as a non-negative integer in every exact Stats
      dict, last in the field order, under the timeout
      cadence right after `RESETSTAT`, at that cadence
      (1-99) after an idle sleep, above it and above 25
      under 100 sequential `PING`s, and cleared back
      under the burst rate by `RESETSTAT`. Next:
      `instantaneous_eventloop_duration_usec` on the
      same section, the recent average cycle duration,
      the next Redis stats field with a counterpart
      here.

- [x] `instantaneous_eventloop_duration_usec` on
      `INFO stats` (0.171.0): the next Stats field, in
      Redis's relative order after
      `instantaneous_eventloop_cycles_per_sec`, the recent
      average processing time of a loop cycle in
      microseconds -- read off the same ring the cycle rate
      uses, each sample now also recording
      `eventloop_duration_sum`, the average that sum's
      growth since the oldest sample inside the last 1.6 s
      divided by `eventloop_cycles`' growth over the same
      span. Both endpoints sit at a cycle's start (the
      sample where the loop turns, the asking `INFO`
      inside its own cycle, counted but its duration not
      yet in the sum), so the offsets cancel and the
      quotient is the mean over the completed cycles
      between them, the blocked `epoll_wait` excluded as
      it is from the sum: an idle server averages its
      timeout turns' handling time, far under the 100 ms
      wait, and sequential commands average their cycles'
      handling the same way. It reads 0 until the window
      spans 100 ms and `CONFIG RESETSTAT` clears it with
      the ring. Smoke checks pin it as a non-negative
      integer in every exact Stats dict, last in the field
      order, 0 right after `RESETSTAT`, above 0 and far
      under the wait after an idle sleep and under 100
      sequential `PING`s, and cleared back to 0 by
      `RESETSTAT`. Next: `tracking_total_keys` /
      `tracking_total_items` on the same section, the
      size of the client-tracking table cinder already
      keeps for `CLIENT TRACKING`, the next Redis stats
      fields with a counterpart here.

- [x] `tracking_total_keys` / `tracking_total_items` on
      `INFO stats` (0.172.0): the next Stats fields, in
      Redis's relative order after
      `instantaneous_eventloop_duration_usec`, the size
      of the client-tracking table counted live off the
      connection table with the exclusions
      `tracking_clients` draws (dead, replica, and
      primary-link connections do not count). Cinder
      keeps the table per connection -- each
      default-mode connection's recorded read keys,
      deduplicated within the connection -- where Redis
      keeps one table keyed by key with the tracking
      clients under it, so `tracking_total_keys` is the
      distinct keys across those lists (counted by
      sorting a borrowed-pointer copy of the entries,
      with a pairwise fallback if that copy cannot be
      allocated) and `tracking_total_items` is the sum
      of the list sizes: a key two connections track is
      one key and two items, a re-read adds neither,
      and a miss records like a hit. `BCAST` keeps no
      read table and contributes neither, as in Redis;
      an invalidated key leaves both totals until
      re-read, and a connection's entries go with
      `TRACKING OFF`, a re-issued `TRACKING ON`,
      `RESET`, a flush, or disconnect. State, not
      statistics, so `CONFIG RESETSTAT` leaves both
      alone. Smoke checks pin both at 0 in every exact
      Stats dict, last in the field order, then walk
      two tracking connections through shared and
      unshared reads (4 keys, 5 items), a `BCAST`
      connection adding neither, `RESETSTAT` leaving
      them, an invalidation dropping the shared key
      from both, a re-read re-entering it, and
      `TRACKING OFF` and disconnect draining them back
      to 0. Next: `tracking_total_prefixes` on the same
      section, the `BCAST` prefixes the tracking table
      above deliberately excludes, the next Redis stats
      field with a counterpart here.

- [x] `tracking_total_prefixes` on `INFO stats`
      (0.173.0): the next Stats field, in Redis's relative
      order after `tracking_total_items`, the distinct
      `BCAST` prefixes the tracking totals above
      deliberately excluded, counted live off the
      connection table with the exclusions
      `tracking_clients` draws (dead, replica, and
      primary-link connections do not count). Cinder keeps
      the prefixes per connection -- each `BCAST`
      connection's list, deduplicated within the
      connection when `TRACKING ON` parses it, a `BCAST`
      connection with no `PREFIX` holding the empty
      prefix -- where Redis keeps one table keyed by
      prefix with the tracking clients under it, so the
      total is the distinct prefixes across those lists
      (counted by the same sorted borrowed-pointer copy
      the distinct-keys count uses, now shared between
      the two, with the same pairwise fallback if that
      copy cannot be allocated): a prefix two connections
      broadcast on counts once, the shared empty prefix
      included, and default-mode tracking contributes
      none. A prefix survives the invalidations it earns
      and a flush alike, unlike a tracked key; a
      connection's prefixes go with `TRACKING OFF`, a
      re-issued `TRACKING ON`, `RESET`, or disconnect.
      State, not statistics, so `CONFIG RESETSTAT` leaves
      it alone. Smoke checks pin it at 0 in every exact
      Stats dict, last in the field order, then walk
      `BCAST` connections through a duplicate `PREFIX` on
      one connection, a prefix shared with a second, a
      default-mode connection adding none, two
      no-`PREFIX` connections sharing the empty prefix,
      `RESETSTAT` leaving the total, an invalidation
      under a tracked prefix leaving it, and
      `TRACKING OFF`, a re-issued `TRACKING ON`, and
      disconnect draining it back to 0. Next:
      `unexpected_error_replies` on the same section, the
      subset of `total_error_replies` Redis counts apart
      at the same dispatch point, the next Redis stats
      field with a counterpart here.

- [x] `unexpected_error_replies` on `INFO stats`
      (0.174.0): the next Stats field, in Redis's relative
      order after `tracking_total_prefixes`, the subset of
      `total_error_replies` whose error came from a command
      no client asked this node to run -- in Redis, errors
      from an AOF load or from replication. Cinder counts
      the replication half at the same dispatch point the
      total uses: a dispatched top-level error while a
      command streamed from the primary is applying (a live
      write, or a full-sync dump command over the link), so
      it is always a subset of the total. A normal client's
      error counts in the total only, errors answered
      outside dispatch in neither, and AOF replay keeps the
      total's no-count boundary, where Redis also counts
      its AOF-load errors as unexpected. `CONFIG RESETSTAT`
      zeroes it with the total. Smoke checks pin it at 0 in
      every exact Stats dict, last in the field order, at 0
      after a normal client's three dispatched errors and
      after a protected server's outside-dispatch answers,
      then on a replica: 0 after a clean sync and live
      writes (its own client errors expected), 1 -- with
      the total up by the same one -- after the primary
      streams an `RPUSH` onto a key the replica diverged
      with a local `SET`, and both zeroed by `RESETSTAT`
      on the replica. Next: `dump_payload_sanitizations`
      on the same section, counted where `RESTORE` already
      validates a `DUMP` payload whole before adopting it,
      the next Redis stats field with a counterpart here.

- [x] `dump_payload_sanitizations` on `INFO stats`
      (0.175.0): the next Stats field, in Redis's relative
      order after `unexpected_error_replies`, `DUMP`
      payloads put through the deep whole-payload
      validation `RESTORE` already does -- parsed strict
      into a scratch store (counts non-empty where the
      type cannot be, no duplicates, stream IDs strictly
      increasing, nothing trailing) and adopted only when
      the parse is exact. Cinder always validates that
      way, with no `sanitize-dump-payload` config to skip
      it, but the counter follows Redis's default
      (`sanitize-dump-payload clients`): only a payload a
      client asked this node to restore counts, so a
      `RESTORE` streamed from the primary or replayed
      from the AOF is validated the same way and counts
      nothing, the boundary the other cumulative counters
      draw for replay. A payload that reaches the parse
      counts whether it is adopted or refused as
      `Bad data format` -- the sanitization ran either
      way -- while one refused before the parse
      (`BUSYKEY`, checked before the payload is looked
      at, malformed hex, a wrong version or checksum, or
      a `RESTORE` refused on its arguments) counts
      nothing, and `DUMP` itself, which only serializes,
      counts nothing. A queued `RESTORE` counts at
      `EXEC`, and a `MIGRATE` destination counts the
      `RESTORE` it receives as the client request it is.
      `CONFIG RESETSTAT` zeroes it. Smoke checks pin it
      at 0 in every exact Stats dict, last in the field
      order, then walk a client `DUMP` (no count), a
      restore (1), `BUSYKEY` with a good and a garbage
      payload, a tampered checksum, malformed hex, and
      argument refusals (still 1), a forged payload with
      a valid version and CRC64 trailer whose value does
      not parse (2, refused), a queued `RESTORE` counted
      only at `EXEC` (3, read from a second connection
      while queued), and `RESETSTAT` zeroing it; on a
      replica, a client `RESTORE` on the primary counts
      there and the streamed copy counts nothing on the
      replica. Next: `total_net_repl_input_bytes` /
      `total_net_repl_output_bytes` on the same section,
      the replication-link share of the net byte counters
      cinder already counts over that link, the next
      Redis stats fields with a counterpart here.

- [x] `total_net_repl_input_bytes` /
      `total_net_repl_output_bytes` on `INFO stats`
      (0.176.0): the next Stats fields, after
      `dump_payload_sanitizations`, the replication share
      of the net byte counters the Server section already
      reports, counted at the same read/write sites and
      only for bytes that actually transferred, so each
      is always a subset of its total. A socket counts
      while it is a replication socket at the moment of
      transfer -- a replica connection on the primary, or
      this node's outbound link to its primary; a normal
      client's bytes count in the totals only, and
      `MIGRATE`'s outbound socket in neither pair. That
      boundary draws the handshake line: on the primary
      the `SYNC`/`PSYNC` request (and any `AUTH` ahead of
      it) is read while the connection is still a normal
      client, so it is not replication input, while
      everything written back once it is marked a replica
      -- the `+FULLRESYNC`/`+CONTINUE` line, the
      full-sync dump or backlog replay, the live stream,
      and the `+PONG` or read-only error answering a
      replica's `PING` -- is replication output, as is a
      `PING` read from the replica after that. On the
      replica the link is a replication socket from
      creation, so the `AUTH` (when `--masterauth` is
      set) and `PSYNC` request written on it are
      replication output and the `+OK`, sync markers,
      dump, backlog replay, and live stream read back
      are replication input; replies to streamed
      commands are discarded and never written, so they
      add no output. A chained replica counts both sides
      independently. `CONFIG RESETSTAT` zeroes both with
      the totals. Smoke checks pin both at 0 in every
      exact Stats dict, last in the field order, then on
      a primary/replica pair: the primary's repl input
      still 0 after the handshake (its `PSYNC` arrived as
      a normal client), its repl output byte-for-byte
      the replica's repl input, the replica's repl
      output exactly its 12-byte `PSYNC` request, both
      zeroed by `RESETSTAT`, normal `PING`s on either
      node moving neither, one streamed `SET` moving
      exactly its 35 wire bytes out of the primary and
      into the replica with nothing back, a second
      streamed `SET` accumulating to twice that, and
      `RESETSTAT` zeroing each node independently. Next:
      `instantaneous_input_repl_kbps` /
      `instantaneous_output_repl_kbps` on the same
      section, sampled from these counters the way the
      existing kbps pair is sampled from the totals, the
      next Redis stats fields with a counterpart here.

- [x] `instantaneous_input_repl_kbps` /
      `instantaneous_output_repl_kbps` on `INFO stats`
      (0.177.0): the next Stats fields, after
      `total_net_repl_input_bytes` /
      `total_net_repl_output_bytes`, those counters' rates
      sampled from them on the same ring and over the same
      window as the total kbps pair -- one sample (time,
      command count, input bytes, output bytes, repl input
      bytes, repl output bytes) at most every 100 ms into
      a 16-entry ring, a rate its counter's growth since
      the oldest sample still inside the last 1.6 s
      divided by that sample's age, with the current
      counter as the endpoint -- in the same
      kilobytes-per-second form (bytes per second / 1024,
      two decimals). Normal client traffic alone leaves
      both at 0.00 while it moves the total rates, and the
      asking `INFO`, a normal client, moves neither
      endpoint; a primary's streamed writes are its output
      repl rate and a replica's are its input repl rate,
      with nothing coming back on either, and a chained
      replica rates both sides independently. They read
      0.00 until the window spans 100 ms and decay back to
      0.00 once every sample has aged out, and
      `CONFIG RESETSTAT` clears the sample window with the
      counters. Smoke checks pin both at 0.00 in every
      exact Stats dict after a reset, last in the field
      order, and their two-decimal shape away from one,
      then on a primary/replica pair: both 0.00 after
      `RESETSTAT`, a normal `PING` burst on either node
      moving neither, a burst of twenty streamed 4 KiB
      `SET`s reading as the primary's output rate and the
      replica's input rate with the other side of each
      pair still 0.00, `RESETSTAT` clearing both, a
      second streamed burst raising them again, and both
      decaying to 0.00 after an idle stretch past the
      sample window. Next: `concurrent_connections_peak`
      on the same section, the high-water mark of the
      connected-client count cinder already counts live
      for `connected_clients`, the next Redis stats field
      with a counterpart here.

- [x] `concurrent_connections_peak` on `INFO stats`
      (0.178.0): the next Stats field, after
      `instantaneous_input_repl_kbps` /
      `instantaneous_output_repl_kbps`, the high-water
      mark of the connected-client count `INFO clients`
      already reports live as `connected_clients` --
      normal clients only, replica connections and this
      node's outbound link to its primary excluded, a
      connection already marked dead awaiting the sweep
      no longer counted. It is updated in the accept
      loop, right after a new connection joins the table,
      not sampled at `INFO`, so a client that connects
      and disconnects between two `INFO` calls still
      moves it; a connection that later becomes a replica
      counts at accept, while it is still a normal
      client, then drops out of `connected_clients` once
      marked a replica, the peak keeping its count; the
      outbound link is dialed, not accepted, and never
      counts. `CONFIG RESETSTAT` resets it to the
      connected-client count at the reset, as in Redis,
      not to 0. Smoke checks pin it as an integer of at
      least 1 in every exact Stats dict (its exact value
      depends on which clients have overlapped) and last
      in every field-order list, then walk it exactly,
      synchronising on `connected_clients`: reset with
      one client reads 1, two more clients raise it to 3,
      their disconnects leave it at 3, one client back
      does not lower it, `RESETSTAT` with two connected
      resets it to 2, that client leaving holds it at 2,
      and a final reset reads 1; on a primary/replica
      pair, the replica's peak reset to 1 before
      `REPLICAOF` is still 1 after the link is dialed,
      and the primary reads `connected_clients` 1 with
      the peak at 2, the replica having counted at
      accept. Next: `rdb_saves` on the same section, the
      count of completed snapshot saves cinder already
      takes with `SAVE`/`BGSAVE`, the next Redis stats
      field with a counterpart here (the fork/COW fields
      between have none: cinder saves from a thread pool,
      it does not fork).

- [x] `rdb_saves` on `INFO stats` (0.179.0): the next
      Stats field, after `concurrent_connections_peak`,
      the count of completed snapshot saves -- a `SAVE`
      that wrote `dump.rdb`, or a `BGSAVE` whose worker
      landed it -- counted where the save completes,
      under the save status block's mutex (the `BGSAVE`
      worker is one of the two increment sites), so a
      `BGSAVE` still in flight counts nothing yet. A
      failed save, a `BGSAVE` refused while one is in
      progress, and the snapshot a replica receives over
      the replication link (loaded here, not saved here)
      count nothing. `CONFIG RESETSTAT` zeroes it with
      the other cumulative statistics, while last-save
      state (`rdb_last_save_time` / `LASTSAVE`) stands;
      a save in flight across a reset counts when it
      lands, in the new window. Smoke checks pin it at
      0 in every exact Stats dict after a reset and last
      in every field-order list, then walk it on a fresh
      server: 0 before any save, 1 after a `BGSAVE`, 3
      after two `SAVE`s, 4 after a second `BGSAVE`,
      zeroed by `RESETSTAT` with `LASTSAVE` standing,
      and 1 again after a post-reset `SAVE`. Next:
      `rdb_changes_since_last_save` on the same
      section, the writes-since-save count cinder can
      keep beside `rdb_last_save_time`, the next Redis
      persistence field with a counterpart here.

- [x] `rdb_changes_since_last_save` on `INFO stats`
      (0.180.0): the next Stats field, after `rdb_saves`,
      mutating commands propagated since the last snapshot
      that actually landed -- a dirty counter incremented
      where propagation happens (plus `XREADGROUP`'s
      direct-append delivery path, which propagates
      without it), one per command that changed state
      however many keys it touched, minus the dirty value
      the last landed snapshot captured. Reads, no-op
      writes (a refused `SET NX`, a `DEL` of a missing
      key), and errors count nothing; a write streamed
      from a primary counts on the replica; AOF replay
      and snapshot load at startup restore
      already-persisted state and count nothing. A `SAVE`
      clears it; a `BGSAVE` captures the dirty value at
      serialize time and its worker installs it only if
      the write lands, so writes during the save -- not
      in its snapshot -- stay counted after it completes,
      and a failed save clears nothing. It is persistence
      state, not a statistic, so `CONFIG RESETSTAT`
      leaves it standing, as in Redis (unlike `rdb_saves`
      beside it). Smoke checks pin it as a non-negative
      integer in every exact Stats dict (on the
      long-lived server its value is history, since
      `RESETSTAT` does not zero it) and last in every
      field-order list, then walk it exactly on the fresh
      BGSAVE server: 0 before any write, 6 after six
      mutating commands with a `GET`, a refused `SET NX`,
      and a missing-key `DEL` adding none, 0 after the
      `BGSAVE` lands, 2 after a `SET` and its `DEL`, 0
      after `SAVE`, 1 for a write issued after the second
      `BGSAVE` serialized, 2 after deleting that key,
      standing across `RESETSTAT` while `rdb_saves`
      zeroes, and 0 after the post-reset `SAVE`. Next:
      `rdb_last_bgsave_time_sec` on the same section, the
      duration of the last background save in whole
      seconds (`-1` until one finishes), the next Redis
      persistence field with a counterpart here.

- [x] `rdb_last_bgsave_time_sec` on `INFO stats`
      (0.181.0): the next Stats field, after
      `rdb_changes_since_last_save`, how long the last
      `BGSAVE` took in whole seconds, as in Redis (a
      duration, not an epoch second or an age: the epoch
      form is `rdb_last_save_time`, already reported).
      The clock starts in the `BGSAVE` handler before
      serializing, so the span covers the serialize on
      the event loop plus the worker's write -- the whole
      background save cinder actually runs -- and the
      worker installs the duration under the save status
      block's mutex when it finishes either way, with
      `last_bgsave_status` saying whether it landed.
      `-1` until a `BGSAVE` finishes in this process; a
      synchronous `SAVE` is not a background save and
      does not move it, and neither does a snapshot
      received over the replication link. Persistence
      state, not a statistic: `CONFIG RESETSTAT` leaves
      it standing (unlike `rdb_saves` beside it). Smoke
      checks pin it as `-1` or a non-negative integer in
      every exact Stats dict and last in every
      field-order list, then walk it on the fresh BGSAVE
      server: `-1` before any save, a small duration
      (0 in practice, never an epoch) after the first
      `BGSAVE`, unmoved by two `SAVE`s, a small duration
      again after the second `BGSAVE`, and standing
      across `RESETSTAT` and the post-reset `SAVE`.
      Next: `rdb_current_bgsave_time_sec` on the same
      section, the duration of the background save in
      flight (`-1` when none is), the next Redis
      persistence field with a counterpart here.

- [x] `rdb_current_bgsave_time_sec` on `INFO stats`
      (0.182.0): the next Stats field, after
      `rdb_last_bgsave_time_sec`, how long the background
      save in flight has been running in whole seconds,
      as in Redis, `-1` when none is. The start time is
      kept in the save status block under its mutex --
      the same pre-serialize clock the eventual
      `rdb_last_bgsave_time_sec` measures, installed
      when the worker is submitted and cleared by the
      worker when it finishes either way (and by the
      handler if the submit itself fails) -- and the
      field is its age at the moment `INFO` runs. A
      synchronous `SAVE` is never in flight here and
      reads `-1` across it, a `BGSAVE` refused while one
      is running starts no new clock, and a snapshot
      received over the replication link is not a save
      in flight. Persistence state, not a statistic:
      `CONFIG RESETSTAT` leaves it standing, and a save
      in flight across a reset keeps aging. Smoke
      checks pin it as `-1` or a non-negative integer
      in every exact Stats dict and last in every
      field-order list, then walk it on the fresh
      BGSAVE server: `-1` before any save, `-1` or a
      small age while the first `BGSAVE` is polled to
      completion (the small snapshot may land before
      the first poll, so no in-flight sample is
      required), `-1` after it lands, after two
      `SAVE`s, after the second `BGSAVE`, and across
      `RESETSTAT` and the post-reset `SAVE`. Next:
      `rdb_last_cow_size` on the same section, the byte
      size of the last `BGSAVE`'s serialized snapshot
      buffer -- cinder does not fork, so the buffer the
      worker writes is its copy-on-write counterpart --
      the next Redis persistence field with a
      counterpart here.

- [x] `rdb_last_cow_size` on `INFO stats` (0.183.0): the
      next Stats field, after
      `rdb_current_bgsave_time_sec`, the byte size of the
      last `BGSAVE`'s copy-on-write memory, as in Redis.
      Cinder does not fork, so the serialized snapshot
      buffer the worker writes is its counterpart: the
      worker installs that buffer's length under the save
      status block's mutex when it finishes either way,
      with `last_bgsave_status` saying whether it landed,
      so after a successful `BGSAVE` the field is exactly
      `dump.rdb`'s size. `0` until a `BGSAVE` finishes in
      this process; a synchronous `SAVE` writes straight
      to its temp file with no such buffer and does not
      move it, and neither does a snapshot received over
      the replication link. Persistence state, not a
      statistic: `CONFIG RESETSTAT` leaves it standing.
      Smoke checks pin it as a non-negative integer in
      every exact Stats dict and last in every
      field-order list, then walk it on the fresh
      BGSAVE server: `0` before any save, exactly
      `dump.rdb`'s size (and positive) after the first
      `BGSAVE`, unmoved by two `SAVE`s, exactly the new
      `dump.rdb`'s size after the second `BGSAVE`, and
      standing across `RESETSTAT` and the post-reset
      `SAVE`. Next: `rdb_last_load_keys_expired` on the
      same section, the keys the last snapshot load
      dropped as already expired, the next Redis
      persistence field with a counterpart here.

- [x] `rdb_last_load_keys_expired` on `INFO stats`
      (0.184.0): the next Stats field, after
      `rdb_last_cow_size`, how many keys the snapshot
      load at startup dropped as already expired, as in
      Redis. The loader counts every record it skips
      because its TTL had passed, and a hash left with
      no field once its fields' expiries had all
      passed, and hands the count out beside the keys
      loaded; on a malformed snapshot it counts the
      expired keys parsed before the bad record, the
      same partial load the loaded count describes. Set
      once by that load, before the event loop starts,
      and never moved again in this process: `0` when
      there was no snapshot to load, and a `SAVE` or
      `BGSAVE` is not a load, nor is the AOF replay
      that follows it, nor the command stream a replica
      receives over the replication link. Persistence
      state, not a statistic: `CONFIG RESETSTAT`
      leaves it standing. Smoke checks pin it as a
      non-negative integer in every exact Stats dict
      and last in every field-order list, then walk it
      on the BGSAVE server: `0` on the fresh server and
      unmoved by saves and `RESETSTAT`, `0` after a
      reload whose snapshot held no passed TTL, then
      exactly `2` after seeding two keys alive at
      `SAVE` time, restarting past their TTL with the
      AOF deleted, and finding both gone, the keeper
      loaded, and the count standing across
      `RESETSTAT` and a later `SAVE`. Next:
      `rdb_last_load_keys_loaded` on the same section,
      the keys that same load actually restored, the
      next Redis persistence field with a counterpart
      here.

- [x] `rdb_last_load_keys_loaded` on `INFO stats`
      (0.185.0): the next Stats field, after
      `rdb_last_load_keys_expired`, how many keys the
      snapshot load at startup actually restored, as in
      Redis. The loader hands its loaded count out beside
      the expired count; a key dropped as already expired
      counts there, never here, and on a malformed
      snapshot it counts the keys restored before the bad
      record, the same partial load the expired count
      describes. Set once by that load, before the event
      loop starts, and never moved again in this process:
      `0` when there was no snapshot to load, and a `SAVE`
      or `BGSAVE` is not a load, nor is the AOF replay
      that follows it, nor the command stream a replica
      receives over the replication link. Persistence
      state, not a statistic: `CONFIG RESETSTAT`
      leaves it standing. Smoke checks pin it as a
      non-negative integer in every exact Stats dict
      and last in every field-order list, then walk it
      on the BGSAVE server: `0` on the fresh server and
      unmoved by saves and `RESETSTAT`, exactly `5`
      after a reload whose five keys the load restored,
      unmoved by the `SAVE` that seeds two expiring keys
      and a keeper, then exactly `6` after restarting
      past their TTL with the AOF deleted -- eight
      records, two dropped as expired, six restored,
      `DBSIZE` agreeing -- and standing across
      `RESETSTAT` and a later `SAVE`. Next:
      `aof_enabled` on the same section, whether the
      append-only file is on (always, in cinder), the
      next Redis persistence field with a counterpart
      here.

- [x] `aof_enabled` on `INFO stats` (0.186.0): the
      next Stats field, after
      `rdb_last_load_keys_loaded`, whether the
      append-only file is on, as in Redis. Always `1`
      in cinder: the AOF is opened at startup (a
      server that cannot open it does not start),
      `CONFIG GET appendonly` answers `yes`, and
      `CONFIG SET appendonly` is refused, so no
      setting turns it off; `appendfsync` chooses how
      it syncs, not whether it exists. Persistence
      state, not a statistic: `CONFIG RESETSTAT`
      leaves it standing. Smoke checks pin it at `1`
      in every exact Stats dict and last in every
      field-order list, then walk it on the BGSAVE
      server: `1` on the fresh server, unmoved by
      `SAVE`s, standing across `RESETSTAT`, `1` after
      the snapshot reload, and standing across the
      final `RESETSTAT` and `SAVE`. Next:
      `aof_rewrite_in_progress` on the same section,
      whether an AOF rewrite is running (never, in
      cinder, which has no rewrite), the next Redis
      persistence field with a counterpart here.

- [x] `aof_rewrite_in_progress` on `INFO stats`
      (0.187.0): the next Stats field, after
      `aof_enabled`, whether an AOF rewrite is
      running, as in Redis. Always `0` in cinder:
      it has no AOF rewrite (no `BGREWRITEAOF`; the
      AOF is only appended to and replayed, and
      compaction is the snapshot's job), so no
      rewrite is ever in flight, during a `SAVE` or
      `BGSAVE` included. Persistence state, not a
      statistic: `CONFIG RESETSTAT` leaves it
      standing. Smoke checks pin it at `0` in every
      exact Stats dict and last in every field-order
      list, then walk it on the BGSAVE server: `0`
      on the fresh server, unmoved by `SAVE`s,
      standing across `RESETSTAT`, `0` after the
      snapshot reload, and standing across the final
      `RESETSTAT` and `SAVE`. Next:
      `aof_rewrite_scheduled` on the same section,
      whether an AOF rewrite is scheduled (never, in
      cinder, which has no rewrite to schedule), the
      next Redis persistence field with a counterpart
      here.

- [x] `aof_rewrite_scheduled` on `INFO stats`
      (0.188.0): the next Stats field, after
      `aof_rewrite_in_progress`, whether an AOF
      rewrite is scheduled to run, as in Redis.
      Always `0` in cinder: it has no AOF rewrite
      (no `BGREWRITEAOF`; the AOF is only appended
      to and replayed), so none is ever scheduled,
      during a `SAVE` or `BGSAVE` included (in
      Redis a rewrite asked for during a `BGSAVE`
      waits for it to finish). Persistence state,
      not a statistic: `CONFIG RESETSTAT` leaves
      it standing. Smoke checks pin it at `0` in
      every exact Stats dict and last in every
      field-order list, then walk it on the BGSAVE
      server: `0` on the fresh server, unmoved by
      `SAVE`s, standing across `RESETSTAT`, `0`
      after the snapshot reload, and standing
      across the final `RESETSTAT` and `SAVE`.
      Next: `aof_last_rewrite_time_sec` on the
      same section, how long the last AOF rewrite
      took (never, in cinder, which has no
      rewrite), the next Redis persistence field
      with a counterpart here.


- [x] `aof_last_rewrite_time_sec` on `INFO stats`
      (0.189.0): the next Stats field, after
      `aof_rewrite_scheduled`, how long the last
      AOF rewrite took in whole seconds, as in
      Redis. Always `-1` in cinder: it has no AOF
      rewrite (no `BGREWRITEAOF`; the AOF is only
      appended to and replayed), so none has ever
      finished to time, and a `SAVE` or `BGSAVE`
      is a snapshot, not a rewrite (in Redis `-1`
      stands until the first rewrite completes).
      Persistence state, not a statistic: `CONFIG
      RESETSTAT` leaves it standing. Smoke checks
      pin it at `-1` in every exact Stats dict and
      last in every field-order list, then walk it
      on the BGSAVE server: `-1` on the fresh
      server, unmoved by `SAVE`s, standing across
      `RESETSTAT`, `-1` after the snapshot reload,
      and standing across the final `RESETSTAT`
      and `SAVE`. Next:
      `aof_current_rewrite_time_sec` on the same
      section, how long the in-flight AOF rewrite
      has been running (never, in cinder, which
      has no rewrite), the next Redis persistence
      field with a counterpart here.


- [x] `aof_current_rewrite_time_sec` on `INFO stats`
      (0.190.0): the next Stats field, after
      `aof_last_rewrite_time_sec`, how long the
      in-flight AOF rewrite has been running in
      whole seconds, as in Redis. Always `-1` in
      cinder: it has no AOF rewrite (no
      `BGREWRITEAOF`; the AOF is only appended to
      and replayed), so none is ever in flight to
      time, and a `SAVE` or `BGSAVE` is a
      snapshot, not a rewrite (in Redis `-1`
      stands when no rewrite is running).
      Persistence state, not a statistic: `CONFIG
      RESETSTAT` leaves it standing. Smoke checks
      pin it at `-1` in every exact Stats dict and
      last in every field-order list, then walk it
      on the BGSAVE server: `-1` on the fresh
      server, unmoved by `SAVE`s, standing across
      `RESETSTAT`, `-1` after the snapshot reload,
      and standing across the final `RESETSTAT`
      and `SAVE`. Next:
      `aof_last_bgrewrite_status` on the same
      section, whether the last AOF rewrite
      succeeded (never run, in cinder, which has
      no rewrite), the next Redis persistence
      field with a counterpart here.


- [x] `aof_last_bgrewrite_status` on `INFO stats`
      (0.191.0): the next Stats field, after
      `aof_current_rewrite_time_sec`, whether the
      last AOF rewrite succeeded, as in Redis.
      Always `ok` in cinder: it has no AOF rewrite
      (no `BGREWRITEAOF`; the AOF is only appended
      to and replayed), so none has ever run, let
      alone failed, and a `SAVE` or `BGSAVE` is a
      snapshot, not a rewrite (in Redis `ok`
      stands until a rewrite fails, when it reads
      `err`). Persistence state, not a statistic:
      `CONFIG RESETSTAT` leaves it standing. Smoke
      checks pin it at `ok` in every exact Stats
      dict and last in every field-order list,
      then walk it on the BGSAVE server: `ok` on
      the fresh server, unmoved by `SAVE`s,
      standing across `RESETSTAT`, `ok` after the
      snapshot reload, and standing across the
      final `RESETSTAT` and `SAVE`. Next:
      `aof_last_write_status` on the same
      section, whether the last AOF write
      succeeded, the next Redis persistence
      field with a counterpart here.


- [x] `aof_last_write_status` on `INFO stats`
      (0.192.0): the next Stats field, after
      `aof_last_bgrewrite_status`, whether the
      last AOF write succeeded, as in Redis.
      Live state, unlike the rewrite fields:
      `ok` while AOF writes and their
      `fdatasync`s land, `err` from the first
      failed write or sync until a sync covering
      every append succeeds again. Write
      failures are now recorded alongside sync
      failures (a failed write's bytes stay
      staged and are retried, and a sync of the
      older prefix does not clear the error
      while any append is still unwritten), on
      the flush thread and the inline fallback
      paths alike. Persistence state, not a
      statistic: `CONFIG RESETSTAT` leaves it
      standing. Smoke checks pin it at `ok` in
      every exact Stats dict and last in every
      field-order list, then walk it on the
      BGSAVE server: `ok` on the fresh server,
      unmoved by `SAVE`s, standing across
      `RESETSTAT`, `ok` after the snapshot
      reload, and standing across the final
      `RESETSTAT` and `SAVE`. Next:
      `aof_last_cow_size` on the same section,
      the copy-on-write size of the last AOF
      rewrite, the next Redis persistence field
      with a counterpart here.


- [x] `aof_last_cow_size` on `INFO stats`
      (0.193.0): the next Stats field, after
      `aof_last_write_status`, the copy-on-write
      memory the last AOF rewrite used, in
      bytes, as in Redis. Always `0` in cinder:
      it has no AOF rewrite (no `BGREWRITEAOF`;
      the AOF is only appended to and replayed),
      so none has ever run to copy pages, and a
      `SAVE` or `BGSAVE` is a snapshot, not a
      rewrite (in Redis `0` stands until the
      first rewrite completes). Persistence
      state, not a statistic: `CONFIG RESETSTAT`
      leaves it standing. Smoke checks pin it at
      `0` in every exact Stats dict and last in
      every field-order list, then walk it on
      the BGSAVE server: `0` on the fresh
      server, unmoved by `SAVE`s, standing
      across `RESETSTAT`, `0` after the snapshot
      reload, and standing across the final
      `RESETSTAT` and `SAVE`. Next:
      `aof_current_cow_size` on the same
      section, the copy-on-write size of the
      in-flight AOF rewrite, the next Redis
      persistence field with a counterpart here.


- [x] `aof_current_cow_size` on `INFO stats`
      (0.194.0): the next Stats field, after
      `aof_last_cow_size`, the copy-on-write
      memory the in-flight AOF rewrite is
      using, in bytes, as in Redis. Always `0`
      in cinder: it has no AOF rewrite (no
      `BGREWRITEAOF`; the AOF is only appended
      to and replayed), so none is ever in
      flight to copy pages, and a `SAVE` or
      `BGSAVE` is a snapshot, not a rewrite
      (in Redis `0` stands when no rewrite is
      running). Persistence state, not a
      statistic: `CONFIG RESETSTAT` leaves it
      standing. Smoke checks pin it at `0` in
      every exact Stats dict and last in every
      field-order list, then walk it on the
      BGSAVE server: `0` on the fresh server,
      unmoved by `SAVE`s, standing across
      `RESETSTAT`, `0` after the snapshot
      reload, and standing across the final
      `RESETSTAT` and `SAVE`. Next:
      `aof_rewrite_buffer_length` on the same
      section, the size of the AOF rewrite
      buffer, the next Redis persistence field
      with a counterpart here.

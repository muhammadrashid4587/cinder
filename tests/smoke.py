"""Smoke tests for cinder: speaks raw RESP over a socket, no redis-py needed.

Starts the server on a scratch port with a scratch data dir, runs through
the core commands, checks AOF durability across a restart, and shuts it down.
"""
import math
import os
import random
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time

PORT = 7777
TMPDIR = os.environ.get("TMPDIR") or "/tmp"
os.makedirs(TMPDIR, exist_ok=True)
DATA_DIR = os.path.join(TMPDIR, "cinder-smoke-data")
BIN = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "cinder")

FAILURES = []


def check(name, got, want):
    if got != want:
        FAILURES.append(f"{name}: got {got!r}, want {want!r}")
        print(f"FAIL {name}: got {got!r}, want {want!r}")
    else:
        print(f"ok   {name}")


class Client:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.buf = b""

    def _read_exact(self, n):
        while len(self.buf) < n:
            chunk = self.s.recv(65536)
            if not chunk:
                raise EOFError("server closed connection")
            self.buf += chunk
        out, self.buf = self.buf[:n], self.buf[n:]
        return out

    def _read_line(self):
        while b"\r\n" not in self.buf:
            chunk = self.s.recv(65536)
            if not chunk:
                raise EOFError("server closed connection")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def cmd(self, *args):
        parts = [f"*{len(args)}\r\n".encode()]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode()
            parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
        self.s.sendall(b"".join(parts))
        return self._read_reply()

    def _read_reply(self):
        line = self._read_line()
        kind, payload = line[:1], line[1:]
        if kind == b"+":
            return payload.decode()
        if kind == b"-":
            return ("error", payload.decode())
        if kind == b":":
            return int(payload)
        if kind == b"$":
            n = int(payload)
            if n == -1:
                return None
            return self._read_exact(n + 2)[:-2].decode()
        if kind == b"*":
            n = int(payload)
            if n == -1:
                return None
            return [self._read_reply() for _ in range(n)]
        raise ValueError(f"bad reply kind {kind!r}")

    def close(self):
        self.s.close()


def wait_for_port(port, proc, timeout=10):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"server exited early with code {proc.returncode}")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("server did not start listening in time")


def start_server(extra_args=None, port=PORT, data_dir=DATA_DIR, fresh=True):
    if fresh:
        shutil.rmtree(data_dir, ignore_errors=True)
    proc = subprocess.Popen(
        [BIN, "--port", str(port), "--data-dir", data_dir] + (extra_args or []),
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    wait_for_port(port, proc)
    return proc


def main():
    proc = start_server()
    try:
        c = Client(PORT)
        check("PING", c.cmd("PING"), "PONG")
        check("PING msg", c.cmd("PING", "hello"), "hello")
        check("SET", c.cmd("SET", "name", "cinder"), "OK")
        check("GET", c.cmd("GET", "name"), "cinder")
        check("GET missing", c.cmd("GET", "nope"), None)
        check("SET NX existing", c.cmd("SET", "name", "x", "NX"), None)
        check("SET NX new", c.cmd("SET", "fresh", "1", "NX"), "OK")
        check("SET XX missing", c.cmd("SET", "ghost", "1", "XX"), None)
        check("SET XX existing", c.cmd("SET", "fresh", "2", "XX"), "OK")
        check("GET fresh", c.cmd("GET", "fresh"), "2")
        check("INCR new", c.cmd("INCR", "counter"), 1)
        check("INCR", c.cmd("INCR", "counter"), 2)
        check("INCRBY", c.cmd("INCRBY", "counter", "10"), 12)
        check("DECR", c.cmd("DECR", "counter"), 11)
        # INCR preserves the key's TTL and grows the stored value in place.
        check("SET EX ttlctr", c.cmd("SET", "ttlctr", "5", "EX", "100"), "OK")
        check("INCR preserves TTL", c.cmd("INCR", "ttlctr"), 6)
        check("TTL after INCR ~", 99 <= c.cmd("TTL", "ttlctr") <= 100, True)
        check("SET grow", c.cmd("SET", "grow", "99"), "OK")
        check("INCR 99->100", c.cmd("INCR", "grow"), 100)
        check("SET grow 999", c.cmd("SET", "grow", "999"), "OK")
        check("INCR 999->1000", c.cmd("INCR", "grow"), 1000)
        check("DECRBY negative", c.cmd("DECRBY", "grow", "1001"), -1)
        check("SET PX blinkctr", c.cmd("SET", "blinkctr", "41", "PX", "50"), "OK")
        time.sleep(0.1)
        check("INCR expired restarts", c.cmd("INCR", "blinkctr"), 1)
        check("INCR non-int", c.cmd("INCR", "name"), ("error", "ERR value is not an integer or out of range"))
        check("SET EX", c.cmd("SET", "temp", "v", "EX", "100"), "OK")
        check("TTL temp ~", 99 <= c.cmd("TTL", "temp") <= 100, True)
        check("PTTL temp ~", 99000 <= c.cmd("PTTL", "temp") <= 100000, True)
        check("SET PX short", c.cmd("SET", "blink", "v", "PX", "50"), "OK")
        time.sleep(0.1)
        check("GET expired", c.cmd("GET", "blink"), None)
        check("TTL expired", c.cmd("TTL", "blink"), -2)
        check("TTL no expiry", c.cmd("TTL", "name"), -1)
        check("EXPIRE", c.cmd("EXPIRE", "name", "100"), 1)
        check("EXPIRE missing", c.cmd("EXPIRE", "ghost", "100"), 0)
        # EXPIRE / PEXPIRE with NX / XX / GT / LT conditions (Redis 7):
        # a key with no expiry counts as an infinite TTL, so GT never
        # accepts it and LT always does; a condition not met answers 0
        # and changes nothing (no WATCH invalidation, no AOF log).
        check("SET expcond", c.cmd("SET", "expcond", "v"), "OK")
        check("EXPIRE NX no expiry", c.cmd("EXPIRE", "expcond", "100", "NX"), 1)
        check("TTL expcond ~", 99 <= c.cmd("TTL", "expcond") <= 100, True)
        check("EXPIRE NX has expiry", c.cmd("EXPIRE", "expcond", "50", "NX"), 0)
        check("TTL expcond still ~", 99 <= c.cmd("TTL", "expcond") <= 100, True)
        check("EXPIRE XX has expiry", c.cmd("EXPIRE", "expcond", "500", "XX"), 1)
        check("TTL expcond 500 ~", 499 <= c.cmd("TTL", "expcond") <= 500, True)
        check("EXPIRE GT shorter", c.cmd("EXPIRE", "expcond", "10", "GT"), 0)
        check("EXPIRE GT longer", c.cmd("EXPIRE", "expcond", "900", "GT"), 1)
        check("TTL expcond 900 ~", 899 <= c.cmd("TTL", "expcond") <= 900, True)
        check("EXPIRE LT longer", c.cmd("EXPIRE", "expcond", "1000", "LT"), 0)
        check("EXPIRE LT shorter", c.cmd("EXPIRE", "expcond", "10", "LT"), 1)
        check("TTL expcond 10 ~", 9 <= c.cmd("TTL", "expcond") <= 10, True)
        check("SET expcond2", c.cmd("SET", "expcond2", "v"), "OK")
        check("EXPIRE XX no expiry", c.cmd("EXPIRE", "expcond2", "100", "XX"), 0)
        check("TTL expcond2 none", c.cmd("TTL", "expcond2"), -1)
        check("EXPIRE GT no expiry", c.cmd("EXPIRE", "expcond2", "100", "GT"), 0)
        check("EXPIRE LT no expiry", c.cmd("EXPIRE", "expcond2", "100", "LT"), 1)
        check("TTL expcond2 100 ~", 99 <= c.cmd("TTL", "expcond2") <= 100, True)
        check("EXPIRE lowercase nx", c.cmd("EXPIRE", "expcond2", "200", "nx"), 0)
        check("PEXPIRE NX has expiry", c.cmd("PEXPIRE", "expcond2", "5000", "NX"), 0)
        check("PEXPIRE XX has expiry", c.cmd("PEXPIRE", "expcond2", "5000", "XX"), 1)
        check("PTTL expcond2 ~", 4900 <= c.cmd("PTTL", "expcond2") <= 5000, True)
        check("EXPIRE cond missing", c.cmd("EXPIRE", "ghost", "100", "NX"), 0)
        check("EXPIRE bad option", c.cmd("EXPIRE", "expcond", "100", "NOPE"),
              ("error", "ERR syntax error"))
        check("EXPIRE too many args", c.cmd("EXPIRE", "expcond", "100", "NX", "XX"),
              ("error", "ERR wrong number of arguments for 'expire' command"))
        # EXPIREAT / PEXPIREAT: absolute Unix times, same conditions;
        # a time already past deletes the key at once, as in Redis.
        now_s = int(time.time())
        now_ms = int(time.time() * 1000)
        check("SET expat", c.cmd("SET", "expat", "v"), "OK")
        check("EXPIREAT", c.cmd("EXPIREAT", "expat", str(now_s + 100)), 1)
        check("TTL expat ~", 99 <= c.cmd("TTL", "expat") <= 100, True)
        check("EXPIREAT NX has expiry", c.cmd("EXPIREAT", "expat", str(now_s + 200), "NX"), 0)
        check("EXPIREAT XX has expiry", c.cmd("EXPIREAT", "expat", str(now_s + 500), "XX"), 1)
        check("TTL expat 500 ~", 499 <= c.cmd("TTL", "expat") <= 500, True)
        check("EXPIREAT GT shorter", c.cmd("EXPIREAT", "expat", str(now_s + 10), "GT"), 0)
        check("EXPIREAT GT longer", c.cmd("EXPIREAT", "expat", str(now_s + 900), "GT"), 1)
        check("EXPIREAT LT longer", c.cmd("EXPIREAT", "expat", str(now_s + 1000), "LT"), 0)
        check("EXPIREAT LT shorter", c.cmd("EXPIREAT", "expat", str(now_s + 10), "LT"), 1)
        check("TTL expat 10 ~", 9 <= c.cmd("TTL", "expat") <= 10, True)
        check("PEXPIREAT", c.cmd("PEXPIREAT", "expat", str(now_ms + 5000)), 1)
        # Lower bound is loose: now_ms was captured several commands
        # ago, and under load that gap alone can exceed 100 ms.
        check("PTTL expat ~", 4000 <= c.cmd("PTTL", "expat") <= 5000, True)
        check("EXPIREAT missing", c.cmd("EXPIREAT", "ghost", str(now_s + 100)), 0)
        check("EXPIREAT past deletes", c.cmd("EXPIREAT", "expat", str(now_s - 100)), 1)
        check("GET expat gone", c.cmd("GET", "expat"), None)
        check("TTL expat gone", c.cmd("TTL", "expat"), -2)
        # A past time whose condition is not met deletes nothing:
        # GT never accepts a key with no expiry (it counts as infinite).
        check("SET expat2", c.cmd("SET", "expat2", "v"), "OK")
        check("EXPIREAT past GT no expiry", c.cmd("EXPIREAT", "expat2", str(now_s - 100), "GT"), 0)
        check("GET expat2 kept", c.cmd("GET", "expat2"), "v")
        check("PEXPIREAT past deletes", c.cmd("PEXPIREAT", "expat2", str(now_ms - 1000)), 1)
        check("GET expat2 gone", c.cmd("GET", "expat2"), None)
        check("EXPIREAT bad time", c.cmd("EXPIREAT", "name", "abc"),
              ("error", "ERR invalid expire time in 'expireat' command"))
        check("PEXPIREAT bad option", c.cmd("PEXPIREAT", "name", str(now_ms + 1000), "NOPE"),
              ("error", "ERR syntax error"))
        check("EXPIREAT too many args", c.cmd("EXPIREAT", "name", str(now_s + 100), "NX", "XX"),
              ("error", "ERR wrong number of arguments for 'expireat' command"))
        check("EXPIREAT overflow", c.cmd("EXPIREAT", "name", "9223372036854775807"),
              ("error", "ERR invalid expire time in 'expireat' command"))
        check("COMMAND lists EXPIREAT", "EXPIREAT" in c.cmd("COMMAND"), True)
        check("COMMAND lists PEXPIREAT", "PEXPIREAT" in c.cmd("COMMAND"), True)
        # A real conditional EXPIRE invalidates a WATCH; a condition
        # not met does not.
        ce = Client(PORT)
        check("WATCH expcond", c.cmd("WATCH", "expcond"), "OK")
        check("MULTI expcond", c.cmd("MULTI"), "OK")
        check("queued expcond", c.cmd("SET", "expcond", "w"), "QUEUED")
        check("EXPIRE watch write", ce.cmd("EXPIRE", "expcond", "300", "XX"), 1)
        check("EXEC expcond aborts", c.cmd("EXEC"), None)
        check("WATCH expcond noop", c.cmd("WATCH", "expcond"), "OK")
        check("MULTI expcond noop", c.cmd("MULTI"), "OK")
        check("queued expcond noop", c.cmd("SET", "expcond", "w"), "QUEUED")
        check("EXPIRE watch noop", ce.cmd("EXPIRE", "expcond", "10", "GT"), 0)
        check("EXEC expcond noop runs", c.cmd("EXEC"), ["OK"])
        ce.close()
        check("DEL expcond keys", c.cmd("DEL", "expcond", "expcond2"), 2)
        check("EXISTS", c.cmd("EXISTS", "name", "fresh", "ghost"), 2)
        check("DEL", c.cmd("DEL", "fresh", "ghost"), 1)
        check("DEL again", c.cmd("DEL", "fresh"), 0)
        check("DEL incr extras", c.cmd("DEL", "ttlctr", "grow", "blinkctr"), 3)
        # TYPE / RENAME / RENAMENX: the type of every value kind, a
        # rename that moves the value and keeps the TTL, overwriting
        # the destination, and the conditional rename.
        check("TYPE missing", c.cmd("TYPE", "tnope"), "none")
        check("SET tstr", c.cmd("SET", "tstr", "v"), "OK")
        check("LPUSH tlist", c.cmd("LPUSH", "tlist", "a"), 1)
        check("SADD tset", c.cmd("SADD", "tset", "m"), 1)
        check("HSET thash", c.cmd("HSET", "thash", "f", "v"), 1)
        check("ZADD tzset", c.cmd("ZADD", "tzset", "1", "m"), 1)
        xid = c.cmd("XADD", "tstream", "*", "f", "v")
        check("XADD tstream id", isinstance(xid, str), True)
        check("TYPE string", c.cmd("TYPE", "tstr"), "string")
        check("TYPE list", c.cmd("TYPE", "tlist"), "list")
        check("TYPE set", c.cmd("TYPE", "tset"), "set")
        check("TYPE hash", c.cmd("TYPE", "thash"), "hash")
        check("TYPE zset", c.cmd("TYPE", "tzset"), "zset")
        check("TYPE stream", c.cmd("TYPE", "tstream"), "stream")
        check("RENAME", c.cmd("RENAME", "tstr", "tstr2"), "OK")
        check("GET after RENAME old", c.cmd("GET", "tstr"), None)
        check("GET after RENAME new", c.cmd("GET", "tstr2"), "v")
        check("TYPE after RENAME old", c.cmd("TYPE", "tstr"), "none")
        check("TYPE after RENAME new", c.cmd("TYPE", "tstr2"), "string")
        check("SET tttl", c.cmd("SET", "tttl", "v", "EX", "100"), "OK")
        check("RENAME keeps TTL", c.cmd("RENAME", "tttl", "tttl2"), "OK")
        check("TTL after RENAME ~", 99 <= c.cmd("TTL", "tttl2") <= 100, True)
        check("SET tdst", c.cmd("SET", "tdst", "old"), "OK")
        check("RENAME overwrites dest", c.cmd("RENAME", "tstr2", "tdst"), "OK")
        check("GET dest after RENAME", c.cmd("GET", "tdst"), "v")
        check("TYPE dest after RENAME", c.cmd("TYPE", "tdst"), "string")
        check("RENAME list", c.cmd("RENAME", "tlist", "tlist2"), "OK")
        check("LRANGE renamed list", c.cmd("LRANGE", "tlist2", "0", "-1"), ["a"])
        check("TYPE renamed list", c.cmd("TYPE", "tlist2"), "list")
        check("RENAME missing", c.cmd("RENAME", "tnope", "tnew"),
              ("error", "ERR no such key"))
        check("RENAME same key", c.cmd("RENAME", "tdst", "tdst"),
              ("error", "ERR source and destination objects are the same"))
        check("SET tnx1", c.cmd("SET", "tnx1", "a"), "OK")
        check("SET tnx2", c.cmd("SET", "tnx2", "b"), "OK")
        check("RENAMENX dest exists", c.cmd("RENAMENX", "tnx1", "tnx2"), 0)
        check("GET tnx1 kept", c.cmd("GET", "tnx1"), "a")
        check("GET tnx2 kept", c.cmd("GET", "tnx2"), "b")
        check("RENAMENX dest missing", c.cmd("RENAMENX", "tnx1", "tnx3"), 1)
        check("GET tnx1 gone", c.cmd("GET", "tnx1"), None)
        check("GET tnx3", c.cmd("GET", "tnx3"), "a")
        check("RENAMENX missing source", c.cmd("RENAMENX", "tnope", "tnew"),
              ("error", "ERR no such key"))
        check("COMMAND lists TYPE", "TYPE" in c.cmd("COMMAND"), True)
        check("COMMAND lists RENAME", "RENAME" in c.cmd("COMMAND"), True)
        check("COMMAND lists RENAMENX", "RENAMENX" in c.cmd("COMMAND"), True)
        # A rename invalidates a WATCH on the source key.
        cw = Client(PORT)
        check("WATCH tdst", c.cmd("WATCH", "tdst"), "OK")
        check("MULTI tdst", c.cmd("MULTI"), "OK")
        check("queued tdst", c.cmd("SET", "tdst", "q"), "QUEUED")
        check("RENAME watched key", cw.cmd("RENAME", "tdst", "tdst9"), "OK")
        check("EXEC after RENAME aborts", c.cmd("EXEC"), None)
        check("GET renamed watched key", c.cmd("GET", "tdst9"), "v")
        cw.close()
        check("RENAME cleanup", c.cmd("DEL", "tset", "thash", "tzset", "tstream",
                                       "tttl2", "tlist2", "tnx2", "tnx3", "tdst9"), 9)
        # COPY / UNLINK: a deep copy of every value kind (the copy is
        # independent of the source afterwards), REPLACE, TTLs, and
        # the multi-key delete.
        check("SET cstr", c.cmd("SET", "cstr", "v"), "OK")
        check("COPY string", c.cmd("COPY", "cstr", "cstr2"), 1)
        check("GET copied string", c.cmd("GET", "cstr2"), "v")
        check("TYPE copied string", c.cmd("TYPE", "cstr2"), "string")
        check("GET source after COPY", c.cmd("GET", "cstr"), "v")
        check("COPY missing source", c.cmd("COPY", "cnope", "cnew"), 0)
        check("COPY dest exists", c.cmd("COPY", "cstr", "cstr2"), 0)
        check("GET dest kept after COPY", c.cmd("GET", "cstr2"), "v")
        check("SET cexist", c.cmd("SET", "cexist", "old"), "OK")
        check("COPY REPLACE", c.cmd("COPY", "cstr", "cexist", "REPLACE"), 1)
        check("GET replaced dest", c.cmd("GET", "cexist"), "v")
        check("COPY bad option", c.cmd("COPY", "cstr", "cstr2", "FOO"),
              ("error", "ERR syntax error"))
        check("COPY same key", c.cmd("COPY", "cstr", "cstr"),
              ("error", "ERR source and destination objects are the same"))
        check("SET cttl", c.cmd("SET", "cttl", "v", "EX", "100"), "OK")
        check("COPY keeps TTL", c.cmd("COPY", "cttl", "cttl2"), 1)
        check("TTL after COPY ~", 99 <= c.cmd("TTL", "cttl2") <= 100, True)
        check("LPUSH clist", c.cmd("LPUSH", "clist", "a"), 1)
        check("COPY list", c.cmd("COPY", "clist", "clist2"), 1)
        check("LPUSH source list", c.cmd("LPUSH", "clist", "b"), 2)
        check("LRANGE copied list", c.cmd("LRANGE", "clist2", "0", "-1"), ["a"])
        check("SADD cset", c.cmd("SADD", "cset", "m"), 1)
        check("COPY set", c.cmd("COPY", "cset", "cset2"), 1)
        check("SADD source set", c.cmd("SADD", "cset", "n"), 1)
        check("SMEMBERS copied set", c.cmd("SMEMBERS", "cset2"), ["m"])
        check("HSET chash", c.cmd("HSET", "chash", "f", "v"), 1)
        check("HEXPIRE chash field", c.cmd("HEXPIRE", "chash", "60", "FIELDS", "1", "f"), [1])
        check("COPY hash", c.cmd("COPY", "chash", "chash2"), 1)
        check("HGET copied hash", c.cmd("HGET", "chash2", "f"), "v")
        check("HTTL copied hash field ~", 55 <= c.cmd("HTTL", "chash2", "FIELDS", "1", "f")[0] <= 60, True)
        check("HSET source hash", c.cmd("HSET", "chash", "f", "w"), 0)
        check("HGET copied hash kept", c.cmd("HGET", "chash2", "f"), "v")
        check("ZADD czset", c.cmd("ZADD", "czset", "1", "m"), 1)
        check("COPY zset", c.cmd("COPY", "czset", "czset2"), 1)
        check("ZADD source zset", c.cmd("ZADD", "czset", "2", "n"), 1)
        check("ZRANGE copied zset", c.cmd("ZRANGE", "czset2", "0", "-1"), ["m"])
        check("ZSCORE copied zset", c.cmd("ZSCORE", "czset2", "m"), "1")
        check("XADD cstream 1", c.cmd("XADD", "cstream", "1000-1", "f", "v"), "1000-1")
        check("XADD cstream 2", c.cmd("XADD", "cstream", "1000-2", "f", "w"), "1000-2")
        check("XGROUP cstream", c.cmd("XGROUP", "CREATE", "cstream", "g", "0"), "OK")
        check("COPY stream", c.cmd("COPY", "cstream", "cstream2"), 1)
        check("XLEN copied stream", c.cmd("XLEN", "cstream2"), 2)
        check("XRANGE copied stream", c.cmd("XRANGE", "cstream2", "-", "+"),
              [["1000-1", ["f", "v"]], ["1000-2", ["f", "w"]]])
        check("XINFO GROUPS copied stream", c.cmd("XINFO", "GROUPS", "cstream2"), [])
        check("XADD source stream", c.cmd("XADD", "cstream", "1000-3", "f", "x"), "1000-3")
        check("XLEN copied stream kept", c.cmd("XLEN", "cstream2"), 2)
        check("LPUSH cdst", c.cmd("LPUSH", "cdst", "a"), 1)
        check("COPY REPLACE over list", c.cmd("COPY", "cstr", "cdst", "REPLACE"), 1)
        check("TYPE replaced dest", c.cmd("TYPE", "cdst"), "string")
        # A copy invalidates a WATCH on the destination, but not on
        # the source, which it leaves untouched.
        check("SET wsrc", c.cmd("SET", "wsrc", "v"), "OK")
        check("SET wdst", c.cmd("SET", "wdst", "old"), "OK")
        cw = Client(PORT)
        check("WATCH wdst", c.cmd("WATCH", "wdst"), "OK")
        check("MULTI wdst", c.cmd("MULTI"), "OK")
        check("queued wdst", c.cmd("SET", "wdst", "q"), "QUEUED")
        check("COPY watched dest", cw.cmd("COPY", "wsrc", "wdst", "REPLACE"), 1)
        check("EXEC after COPY dest aborts", c.cmd("EXEC"), None)
        check("GET watched dest copied", c.cmd("GET", "wdst"), "v")
        check("WATCH wsrc", c.cmd("WATCH", "wsrc"), "OK")
        check("MULTI wsrc", c.cmd("MULTI"), "OK")
        check("queued wsrc", c.cmd("SET", "wsrc", "q"), "QUEUED")
        check("COPY watched source", cw.cmd("COPY", "wsrc", "wcopy"), 1)
        check("EXEC after COPY source runs", c.cmd("EXEC"), ["OK"])
        check("GET watched source set", c.cmd("GET", "wsrc"), "q")
        check("GET copied source", c.cmd("GET", "wcopy"), "v")
        cw.close()
        check("SET ul1", c.cmd("SET", "ul1", "a"), "OK")
        check("SET ul2", c.cmd("SET", "ul2", "b"), "OK")
        check("UNLINK", c.cmd("UNLINK", "ul1", "ul2", "ulnope"), 2)
        check("GET after UNLINK", c.cmd("GET", "ul1"), None)
        check("UNLINK missing", c.cmd("UNLINK", "ulnope"), 0)
        check("UNLINK no args", c.cmd("UNLINK"),
              ("error", "ERR wrong number of arguments for 'unlink' command"))
        check("COMMAND lists COPY", "COPY" in c.cmd("COMMAND"), True)
        check("COMMAND lists UNLINK", "UNLINK" in c.cmd("COMMAND"), True)
        check("COPY cleanup", c.cmd("DEL", "cstr", "cstr2", "cexist", "cttl", "cttl2",
                                     "clist", "clist2", "cset", "cset2", "chash", "chash2",
                                     "czset", "czset2", "cstream", "cstream2", "cdst",
                                     "wsrc", "wdst", "wcopy"), 19)
        # OBJECT: ENCODING answers the real internal representation
        # per type, IDLETIME counts whole seconds since the last
        # access, REFCOUNT/FREQ are honest errors, and a missing key
        # answers nil for every subcommand.
        check("SET ostr", c.cmd("SET", "ostr", "v"), "OK")
        check("OBJECT ENCODING string", c.cmd("OBJECT", "ENCODING", "ostr"), "raw")
        check("OBJECT IDLETIME fresh", c.cmd("OBJECT", "IDLETIME", "ostr"), 0)
        check("LPUSH olist", c.cmd("LPUSH", "olist", "a"), 1)
        check("OBJECT ENCODING list", c.cmd("OBJECT", "ENCODING", "olist"), "quicklist")
        check("SADD oset", c.cmd("SADD", "oset", "m"), 1)
        check("OBJECT ENCODING set", c.cmd("OBJECT", "ENCODING", "oset"), "hashtable")
        check("HSET ohash", c.cmd("HSET", "ohash", "f", "v"), 1)
        check("OBJECT ENCODING hash", c.cmd("OBJECT", "ENCODING", "ohash"), "hashtable")
        check("ZADD ozset", c.cmd("ZADD", "ozset", "1", "m"), 1)
        check("OBJECT ENCODING zset", c.cmd("OBJECT", "ENCODING", "ozset"), "skiplist")
        check("XADD ostream", c.cmd("XADD", "ostream", "1000-1", "f", "v"), "1000-1")
        check("OBJECT ENCODING stream", c.cmd("OBJECT", "ENCODING", "ostream"), "stream")
        check("OBJECT ENCODING missing", c.cmd("OBJECT", "ENCODING", "onope"), None)
        check("OBJECT IDLETIME missing", c.cmd("OBJECT", "IDLETIME", "onope"), None)
        check("OBJECT REFCOUNT missing", c.cmd("OBJECT", "REFCOUNT", "onope"), None)
        check("OBJECT FREQ missing", c.cmd("OBJECT", "FREQ", "onope"), None)
        check("OBJECT REFCOUNT", c.cmd("OBJECT", "REFCOUNT", "ostr"),
              ("error", "ERR OBJECT REFCOUNT is not supported: cinder does not track reference counts"))
        check("OBJECT FREQ", c.cmd("OBJECT", "FREQ", "ostr"),
              ("error", "ERR OBJECT FREQ is not supported: cinder evicts by LRU, not LFU, so it tracks no access frequency"))
        check("OBJECT bad subcommand", c.cmd("OBJECT", "BOGUS", "ostr"),
              ("error", "ERR Unknown subcommand or wrong number of arguments for 'object'. Try OBJECT HELP."))
        check("OBJECT no args", c.cmd("OBJECT"),
              ("error", "ERR wrong number of arguments for 'object' command"))
        check("OBJECT too many args", c.cmd("OBJECT", "ENCODING", "ostr", "extra"),
              ("error", "ERR wrong number of arguments for 'object' command"))
        check("OBJECT HELP", c.cmd("OBJECT", "HELP")[0].startswith("OBJECT <subcommand>"), True)
        check("COMMAND lists OBJECT", "OBJECT" in c.cmd("COMMAND"), True)
        # IDLETIME grows while the key sits idle, OBJECT itself does
        # not reset it, and a real read does.
        check("SET oidles key", c.cmd("SET", "oidle", "v"), "OK")
        time.sleep(1.2)
        check("OBJECT IDLETIME after sleep", c.cmd("OBJECT", "IDLETIME", "oidle") >= 1, True)
        check("OBJECT ENCODING idle key", c.cmd("OBJECT", "ENCODING", "oidle"), "raw")
        check("OBJECT IDLETIME not reset by OBJECT", c.cmd("OBJECT", "IDLETIME", "oidle") >= 1, True)
        check("GET idle key", c.cmd("GET", "oidle"), "v")
        check("OBJECT IDLETIME after GET", c.cmd("OBJECT", "IDLETIME", "oidle"), 0)
        # OBJECT does not invalidate a WATCH.
        check("SET owkey", c.cmd("SET", "owkey", "v"), "OK")
        cw = Client(PORT)
        check("WATCH owkey", c.cmd("WATCH", "owkey"), "OK")
        check("MULTI owkey", c.cmd("MULTI"), "OK")
        check("queued owkey", c.cmd("SET", "owkey", "q"), "QUEUED")
        check("OBJECT watched key", cw.cmd("OBJECT", "ENCODING", "owkey"), "raw")
        check("EXEC after OBJECT runs", c.cmd("EXEC"), ["OK"])
        check("GET watched key set", c.cmd("GET", "owkey"), "q")
        cw.close()
        check("OBJECT cleanup", c.cmd("DEL", "ostr", "olist", "oset", "ohash",
                                       "ozset", "ostream", "oidle", "owkey"), 8)
        # MEMORY USAGE: exact requested bytes of the allocations a
        # key owns, per type; nil when missing; SAMPLES accepted
        # but the walk is exact, so every count answers the same.
        check("MEMORY USAGE missing", c.cmd("MEMORY", "USAGE", "mnope"), None)
        check("MEMORY USAGE missing SAMPLES",
              c.cmd("MEMORY", "USAGE", "mnope", "SAMPLES", "0"), None)
        check("SET mstr", c.cmd("SET", "mstr", "v" * 10), "OK")
        mstr_usage = c.cmd("MEMORY", "USAGE", "mstr")
        check("MEMORY USAGE string positive", mstr_usage > 10, True)
        check("MEMORY USAGE SAMPLES 0 same",
              c.cmd("MEMORY", "USAGE", "mstr", "SAMPLES", "0"), mstr_usage)
        check("MEMORY USAGE SAMPLES 5 same",
              c.cmd("MEMORY", "USAGE", "mstr", "samples", "5"), mstr_usage)
        # Growing the value by exactly 100 bytes grows usage by
        # exactly 100: same entry, same key, longer allocation.
        check("SET mstr longer", c.cmd("SET", "mstr", "v" * 110), "OK")
        check("MEMORY USAGE string delta",
              c.cmd("MEMORY", "USAGE", "mstr") - mstr_usage, 100)
        check("RPUSH mlist", c.cmd("RPUSH", "mlist", "a"), 1)
        mlist_usage = c.cmd("MEMORY", "USAGE", "mlist")
        check("RPUSH mlist more",
              c.cmd("RPUSH", "mlist", *["x" * 50] * 20), 21)
        check("MEMORY USAGE list grows",
              c.cmd("MEMORY", "USAGE", "mlist") > mlist_usage + 1000, True)
        check("SADD mset", c.cmd("SADD", "mset", "m"), 1)
        mset_usage = c.cmd("MEMORY", "USAGE", "mset")
        check("SADD mset more",
              c.cmd("SADD", "mset", *[f"member-{i}" for i in range(50)]), 50)
        check("MEMORY USAGE set grows",
              c.cmd("MEMORY", "USAGE", "mset") > mset_usage, True)
        check("HSET mhash", c.cmd("HSET", "mhash", "f", "v"), 1)
        mhash_usage = c.cmd("MEMORY", "USAGE", "mhash")
        check("HSET mhash more",
              c.cmd("HSET", "mhash",
                    *[x for i in range(50) for x in (f"f{i}", "v" * 20)]), 50)
        check("MEMORY USAGE hash grows",
              c.cmd("MEMORY", "USAGE", "mhash") > mhash_usage + 1000, True)
        check("ZADD mzset", c.cmd("ZADD", "mzset", "1", "m"), 1)
        mzset_usage = c.cmd("MEMORY", "USAGE", "mzset")
        check("ZADD mzset more",
              c.cmd("ZADD", "mzset",
                    *[x for i in range(50) for x in (str(i), f"m{i}")]), 50)
        check("MEMORY USAGE zset grows",
              c.cmd("MEMORY", "USAGE", "mzset") > mzset_usage, True)
        check("XADD mstream", c.cmd("XADD", "mstream", "1000-1", "f", "v"),
              "1000-1")
        mstream_usage = c.cmd("MEMORY", "USAGE", "mstream")
        check("XADD mstream more",
              c.cmd("XADD", "mstream", "1000-2", "f", "v" * 200), "1000-2")
        check("MEMORY USAGE stream grows",
              c.cmd("MEMORY", "USAGE", "mstream") > mstream_usage + 200, True)
        mstream_usage = c.cmd("MEMORY", "USAGE", "mstream")
        check("XGROUP CREATE mstream",
              c.cmd("XGROUP", "CREATE", "mstream", "mg", "0"), "OK")
        check("XGROUP CREATECONSUMER mstream",
              c.cmd("XGROUP", "CREATECONSUMER", "mstream", "mg", "mc"), 1)
        check("MEMORY USAGE stream group counted",
              c.cmd("MEMORY", "USAGE", "mstream") > mstream_usage, True)
        # Errors and the unsupported subcommands are honest, not
        # invented reports.
        check("MEMORY no args", c.cmd("MEMORY"),
              ("error", "ERR wrong number of arguments for 'memory' command"))
        check("MEMORY USAGE no key", c.cmd("MEMORY", "USAGE"),
              ("error", "ERR wrong number of arguments for 'memory|usage' command"))
        check("MEMORY USAGE SAMPLES no count",
              c.cmd("MEMORY", "USAGE", "mstr", "SAMPLES"),
              ("error", "ERR wrong number of arguments for 'memory|usage' command"))
        check("MEMORY USAGE bad option",
              c.cmd("MEMORY", "USAGE", "mstr", "BOGUS", "1"),
              ("error", "ERR syntax error"))
        check("MEMORY USAGE SAMPLES not a number",
              c.cmd("MEMORY", "USAGE", "mstr", "SAMPLES", "x"),
              ("error", "ERR value is not an integer or out of range"))
        check("MEMORY USAGE SAMPLES negative",
              c.cmd("MEMORY", "USAGE", "mstr", "SAMPLES", "-1"),
              ("error", "ERR syntax error"))
        check("MEMORY USAGE extra arg",
              c.cmd("MEMORY", "USAGE", "mstr", "SAMPLES", "1", "extra"),
              ("error", "ERR wrong number of arguments for 'memory|usage' command"))
        check("MEMORY bad subcommand", c.cmd("MEMORY", "BOGUS"),
              ("error", "ERR Unknown subcommand or wrong number of arguments for 'memory'. Try MEMORY HELP."))
        check("MEMORY STATS unsupported", c.cmd("MEMORY", "STATS"),
              ("error", "ERR MEMORY STATS is not supported: cinder keeps no allocator statistics and has no allocator to purge"))
        check("MEMORY PURGE unsupported", c.cmd("MEMORY", "PURGE"),
              ("error", "ERR MEMORY PURGE is not supported: cinder keeps no allocator statistics and has no allocator to purge"))
        check("MEMORY HELP",
              c.cmd("MEMORY", "HELP")[0].startswith("MEMORY <subcommand>"), True)
        check("COMMAND lists MEMORY", "MEMORY" in c.cmd("COMMAND"), True)
        # A read like OBJECT: it does not invalidate a WATCH, it
        # queues inside MULTI, and it answers during a WRITE pause.
        check("WATCH mstr", c.cmd("WATCH", "mstr"), "OK")
        check("MULTI mstr", c.cmd("MULTI"), "OK")
        check("queued mstr", c.cmd("SET", "mstr", "q"), "QUEUED")
        check("MEMORY USAGE queued", c.cmd("MEMORY", "USAGE", "mstr"), "QUEUED")
        mw = Client(PORT)
        check("MEMORY USAGE watched key",
              mw.cmd("MEMORY", "USAGE", "mstr") > 0, True)
        exec_reply = c.cmd("EXEC")
        check("EXEC after MEMORY runs first", exec_reply[0], "OK")
        check("EXEC MEMORY USAGE element", exec_reply[1] > 0, True)
        mw.close()
        check("CLIENT PAUSE write for MEMORY",
              c.cmd("CLIENT", "PAUSE", "10000", "WRITE"), "OK")
        pause_start = time.time()
        check("MEMORY USAGE during WRITE pause",
              c.cmd("MEMORY", "USAGE", "mstr") > 0, True)
        check("MEMORY USAGE not held by WRITE pause",
              time.time() - pause_start < 2, True)
        check("CLIENT UNPAUSE after MEMORY", c.cmd("CLIENT", "UNPAUSE"), "OK")
        check("MEMORY cleanup", c.cmd("DEL", "mstr", "mlist", "mset", "mhash",
                                       "mzset", "mstream"), 6)
        # CONFIG GET/SET: only parameters cinder really has, Redis
        # names where the meaning matches. GET takes glob patterns
        # (case-insensitive, several at once, each parameter once);
        # SET applies appendfsync/requirepass/masterauth/max-entries
        # at runtime and honestly refuses the startup-fixed rest.
        # Every setting touched here is restored before moving on.
        def config_get(*patterns):
            flat = c.cmd("CONFIG", "GET", *patterns)
            return dict(zip(flat[::2], flat[1::2]))
        check("CONFIG GET port", config_get("port"), {"port": str(PORT)})
        check("CONFIG GET case-insensitive",
              config_get("PoRt"), {"port": str(PORT)})
        check("CONFIG GET glob",
              sorted(config_get("append*")),
              ["appendfsync", "appendonly"])
        check("CONFIG GET appendonly", config_get("appendonly"),
              {"appendonly": "yes"})
        check("CONFIG GET databases", config_get("databases"),
              {"databases": "1"})
        check("CONFIG GET dir is data dir",
              config_get("dir")["dir"].endswith("cinder-smoke-data"), True)
        check("CONFIG GET unknown pattern", c.cmd("CONFIG", "GET", "maxmemory"), [])
        check("CONFIG GET several patterns deduped",
              c.cmd("CONFIG", "GET", "port", "po*", "databases"),
              ["port", str(PORT), "databases", "1"])
        all_config = config_get("*")
        check("CONFIG GET * params", sorted(all_config),
              ["appendfsync", "appendonly", "databases", "dir",
               "latency-monitor-threshold", "latency-tracking",
               "latency-tracking-info-percentiles",
               "masterauth",
               "max-entries", "port", "repl-backlog-size",
               "requirepass", "slowlog-log-slower-than",
               "slowlog-max-len", "threads"])
        check("CONFIG GET * defaults",
              (all_config["appendfsync"], all_config["max-entries"],
               all_config["requirepass"], all_config["masterauth"],
               all_config["repl-backlog-size"], all_config["threads"],
               all_config["slowlog-log-slower-than"],
               all_config["slowlog-max-len"],
               all_config["latency-monitor-threshold"],
               all_config["latency-tracking"],
               all_config["latency-tracking-info-percentiles"]),
              ("always", "0", "", "", "1048576", "1", "10000", "128",
               "0", "yes", "50 99 99.9"))
        check("CONFIG SET appendfsync everysec",
              c.cmd("CONFIG", "SET", "appendfsync", "everysec"), "OK")
        check("CONFIG GET appendfsync everysec",
              config_get("appendfsync"), {"appendfsync": "everysec"})
        check("SET under everysec", c.cmd("SET", "cfgkey", "1"), "OK")
        check("CONFIG SET appendfsync ALWAYS",
              c.cmd("CONFIG", "SET", "appendfsync", "ALWAYS"), "OK")
        check("SET back under always", c.cmd("SET", "cfgkey", "2"), "OK")
        check("GET cfgkey", c.cmd("GET", "cfgkey"), "2")
        check("CONFIG SET appendfsync no refused",
              c.cmd("CONFIG", "SET", "appendfsync", "no"),
              ("error", "ERR Invalid argument 'no' for CONFIG SET "
                        "'appendfsync': cinder supports always and "
                        "everysec, not no"))
        check("CONFIG SET max-entries",
              c.cmd("CONFIG", "SET", "max-entries", "100000"), "OK")
        check("CONFIG GET max-entries", config_get("max-entries"),
              {"max-entries": "100000"})
        check("CONFIG SET max-entries negative refused",
              c.cmd("CONFIG", "SET", "max-entries", "-1")[0], "error")
        check("CONFIG SET max-entries junk refused",
              c.cmd("CONFIG", "SET", "max-entries", "lots")[0], "error")
        check("CONFIG SET several pairs",
              c.cmd("CONFIG", "SET", "max-entries", "0",
                    "masterauth", "s3cret"), "OK")
        check("CONFIG GET masterauth", config_get("masterauth"),
              {"masterauth": "s3cret"})
        # One bad pair in a multi-pair SET applies none of them.
        check("CONFIG SET bad pair refused",
              c.cmd("CONFIG", "SET", "masterauth", "changed",
                    "bogus-param", "x"),
              ("error", "ERR Unknown option or number of arguments "
                        "for CONFIG SET - 'bogus-param'"))
        check("CONFIG SET bad pair applied nothing",
              config_get("masterauth"), {"masterauth": "s3cret"})
        check("CONFIG SET masterauth clear",
              c.cmd("CONFIG", "SET", "masterauth", ""), "OK")
        for fixed, flag in [("port", "--port"), ("dir", "--data-dir"),
                            ("repl-backlog-size", "--repl-backlog-size"),
                            ("threads", "--threads")]:
            reply = c.cmd("CONFIG", "SET", fixed, "1")
            check(f"CONFIG SET {fixed} startup-fixed",
                  reply[0] == "error" and flag in reply[1], True)
        check("CONFIG SET databases refused",
              c.cmd("CONFIG", "SET", "databases", "16")[0], "error")
        check("CONFIG SET appendonly refused",
              c.cmd("CONFIG", "SET", "appendonly", "no")[0], "error")
        check("CONFIG SET unknown refused",
              c.cmd("CONFIG", "SET", "maxmemory", "0"),
              ("error", "ERR Unknown option or number of arguments "
                        "for CONFIG SET - 'maxmemory'"))
        # requirepass at runtime gates new connections at once; the
        # connection that set it stays authenticated.
        check("CONFIG SET requirepass",
              c.cmd("CONFIG", "SET", "requirepass", "cfgpass"), "OK")
        check("CONFIG GET requirepass", config_get("requirepass"),
              {"requirepass": "cfgpass"})
        cfg_anon = Client(PORT)
        check("new connection NOAUTH after CONFIG SET requirepass",
              cfg_anon.cmd("PING"),
              ("error", "NOAUTH Authentication required."))
        check("AUTH with CONFIG-set requirepass",
              cfg_anon.cmd("AUTH", "cfgpass"), "OK")
        check("PING after AUTH", cfg_anon.cmd("PING"), "PONG")
        cfg_anon.close()
        check("CONFIG SET requirepass clear",
              c.cmd("CONFIG", "SET", "requirepass", ""), "OK")
        cfg_fresh = Client(PORT)
        check("fresh connection after requirepass cleared",
              cfg_fresh.cmd("PING"), "PONG")
        cfg_fresh.close()
        check("CONFIG no args", c.cmd("CONFIG"),
              ("error", "ERR wrong number of arguments for 'config' command"))
        check("CONFIG GET no pattern", c.cmd("CONFIG", "GET"),
              ("error", "ERR wrong number of arguments for 'config|get' command"))
        check("CONFIG SET odd args",
              c.cmd("CONFIG", "SET", "appendfsync"),
              ("error", "ERR wrong number of arguments for 'config|set' command"))
        check("CONFIG bad subcommand", c.cmd("CONFIG", "BOGUS"),
              ("error", "ERR Unknown subcommand or wrong number of "
                        "arguments for 'config'. Try CONFIG HELP."))
        check("CONFIG RESETSTAT extra arg refused",
              c.cmd("CONFIG", "RESETSTAT", "x"),
              ("error", "ERR Unknown subcommand or wrong number of "
                        "arguments for 'config'. Try CONFIG HELP."))
        check("CONFIG REWRITE unsupported",
              c.cmd("CONFIG", "REWRITE")[0], "error")
        check("CONFIG HELP",
              c.cmd("CONFIG", "HELP")[0].startswith("CONFIG <subcommand>"),
              True)
        check("COMMAND lists CONFIG", "CONFIG" in c.cmd("COMMAND"), True)
        # CONFIG queues inside MULTI and runs at EXEC.
        check("MULTI for CONFIG", c.cmd("MULTI"), "OK")
        check("CONFIG GET queued", c.cmd("CONFIG", "GET", "port"), "QUEUED")
        check("EXEC CONFIG element", c.cmd("EXEC"),
              [["port", str(PORT)]])
        # During a WRITE pause CONFIG GET answers, CONFIG SET waits.
        check("CLIENT PAUSE write for CONFIG",
              c.cmd("CLIENT", "PAUSE", "10000", "WRITE"), "OK")
        pause_start = time.time()
        check("CONFIG GET during WRITE pause",
              config_get("port"), {"port": str(PORT)})
        check("CONFIG GET not held by WRITE pause",
              time.time() - pause_start < 2, True)
        check("CLIENT UNPAUSE after CONFIG",
              c.cmd("CLIENT", "UNPAUSE"), "OK")
        check("CONFIG cleanup", c.cmd("DEL", "cfgkey"), 1)

        # SLOWLOG: threshold 0 records every dispatched command;
        # SLOWLOG itself and the per-client family (CLIENT) are
        # not recorded. Entries are newest first, [id, timestamp,
        # duration-us, argv, client-addr, client-name]. Every
        # setting touched here is restored before moving on.
        check("SLOWLOG RESET", c.cmd("SLOWLOG", "RESET"), "OK")
        check("SLOWLOG LEN empty", c.cmd("SLOWLOG", "LEN"), 0)
        check("SLOWLOG GET empty", c.cmd("SLOWLOG", "GET"), [])
        check("CONFIG SET slowlog threshold 0",
              c.cmd("CONFIG", "SET", "slowlog-log-slower-than", "0"),
              "OK")
        check("SLOWLOG RESET after threshold",
              c.cmd("SLOWLOG", "RESET"), "OK")
        check("PING for SLOWLOG", c.cmd("PING"), "PONG")
        check("SET for SLOWLOG", c.cmd("SET", "slowkey", "v"), "OK")
        check("GET for SLOWLOG", c.cmd("GET", "slowkey"), "v")
        check("SLOWLOG LEN 3", c.cmd("SLOWLOG", "LEN"), 3)
        slow = c.cmd("SLOWLOG", "GET", "-1")
        check("SLOWLOG GET newest first",
              [e[3] for e in slow],
              [["GET", "slowkey"], ["SET", "slowkey", "v"], ["PING"]])
        check("SLOWLOG entry ids increase",
              slow[0][0] == slow[1][0] + 1 == slow[2][0] + 2, True)
        check("SLOWLOG entry timestamp ~",
              abs(slow[0][1] - time.time()) < 60, True)
        check("SLOWLOG entry duration",
              isinstance(slow[0][2], int) and slow[0][2] >= 0, True)
        check("SLOWLOG entry client addr",
              slow[0][4].startswith("127.0.0.1:"), True)
        check("SLOWLOG entry client name empty", slow[0][5], "")
        check("SLOWLOG GET 2", len(c.cmd("SLOWLOG", "GET", "2")), 2)
        check("SLOWLOG GET 0", c.cmd("SLOWLOG", "GET", "0"), [])
        check("SLOWLOG GET default caps at 10",
              len(c.cmd("SLOWLOG", "GET")) <= 10, True)
        check("CLIENT SETNAME for SLOWLOG",
              c.cmd("CLIENT", "SETNAME", "slowtester"), "OK")
        check("PING named for SLOWLOG", c.cmd("PING"), "PONG")
        check("SLOWLOG entry client name",
              c.cmd("SLOWLOG", "GET", "1")[0][5], "slowtester")
        check("CLIENT SETNAME clear after SLOWLOG",
              c.cmd("CLIENT", "SETNAME", ""), "OK")
        # A long argument is truncated in the stored argv.
        check("SET long for SLOWLOG",
              c.cmd("SET", "slowkey", "x" * 200), "OK")
        check("SLOWLOG arg truncated",
              c.cmd("SLOWLOG", "GET", "1")[0][3][2],
              "x" * 128 + "... (72 more bytes)")
        # The stored argv is capped at 32 arguments.
        mset_args = []
        for i in range(20):
            mset_args += [f"slowm{i}", "v"]
        check("MSET for SLOWLOG", c.cmd("MSET", *mset_args), "OK")
        check("SLOWLOG argv capped",
              len(c.cmd("SLOWLOG", "GET", "1")[0][3]), 32)
        check("DEL SLOWLOG keys",
              c.cmd("DEL", "slowkey",
                    *[f"slowm{i}" for i in range(20)]), 21)
        # max-len keeps only the newest entries.
        check("CONFIG SET slowlog-max-len 3",
              c.cmd("CONFIG", "SET", "slowlog-max-len", "3"), "OK")
        check("SLOWLOG RESET for max-len",
              c.cmd("SLOWLOG", "RESET"), "OK")
        for _ in range(5):
            c.cmd("PING")
        check("SLOWLOG LEN capped", c.cmd("SLOWLOG", "LEN"), 3)
        slow = c.cmd("SLOWLOG", "GET", "-1")
        check("SLOWLOG capped ids consecutive",
              slow[0][0] == slow[1][0] + 1 == slow[2][0] + 2, True)
        last_slow_id = slow[0][0]
        # RESET drops entries but ids keep increasing.
        check("SLOWLOG RESET keeps ids",
              c.cmd("SLOWLOG", "RESET"), "OK")
        check("PING after SLOWLOG RESET", c.cmd("PING"), "PONG")
        check("SLOWLOG id after RESET",
              c.cmd("SLOWLOG", "GET", "1")[0][0] > last_slow_id, True)
        # A lowered max-len trims at once.
        check("CONFIG SET slowlog-max-len 0",
              c.cmd("CONFIG", "SET", "slowlog-max-len", "0"), "OK")
        check("SLOWLOG LEN max-len 0", c.cmd("SLOWLOG", "LEN"), 0)
        check("PING max-len 0 not recorded", c.cmd("PING"), "PONG")
        check("SLOWLOG LEN still 0", c.cmd("SLOWLOG", "LEN"), 0)
        # A negative threshold disables the log.
        check("CONFIG SET slowlog restore max-len",
              c.cmd("CONFIG", "SET", "slowlog-max-len", "128"), "OK")
        check("CONFIG SET slowlog threshold -1",
              c.cmd("CONFIG", "SET", "slowlog-log-slower-than", "-1"),
              "OK")
        check("SLOWLOG RESET disabled", c.cmd("SLOWLOG", "RESET"), "OK")
        check("PING threshold -1 not recorded", c.cmd("PING"), "PONG")
        check("SLOWLOG LEN disabled", c.cmd("SLOWLOG", "LEN"), 0)
        check("CONFIG SET slowlog threshold junk",
              c.cmd("CONFIG", "SET", "slowlog-log-slower-than",
                    "soon")[0], "error")
        check("CONFIG SET slowlog-max-len negative",
              c.cmd("CONFIG", "SET", "slowlog-max-len", "-1")[0],
              "error")
        check("CONFIG SET slowlog restore threshold",
              c.cmd("CONFIG", "SET", "slowlog-log-slower-than",
                    "10000"), "OK")
        check("CONFIG GET slowlog restored",
              config_get("slowlog-*"),
              {"slowlog-log-slower-than": "10000",
               "slowlog-max-len": "128"})
        check("SLOWLOG RESET restore", c.cmd("SLOWLOG", "RESET"), "OK")
        check("SLOWLOG no args", c.cmd("SLOWLOG"),
              ("error", "ERR wrong number of arguments for "
                        "'slowlog' command"))
        check("SLOWLOG bad subcommand", c.cmd("SLOWLOG", "BOGUS"),
              ("error", "ERR Unknown subcommand or wrong number of "
                        "arguments for 'slowlog'. Try SLOWLOG HELP."))
        check("SLOWLOG GET junk count",
              c.cmd("SLOWLOG", "GET", "lots"),
              ("error", "ERR value is not an integer or out of range"))
        check("SLOWLOG GET extra arg",
              c.cmd("SLOWLOG", "GET", "1", "2")[0], "error")
        check("SLOWLOG LEN extra arg",
              c.cmd("SLOWLOG", "LEN", "1")[0], "error")
        check("SLOWLOG HELP",
              c.cmd("SLOWLOG", "HELP")[0].startswith(
                  "SLOWLOG <subcommand>"), True)
        check("COMMAND lists SLOWLOG", "SLOWLOG" in c.cmd("COMMAND"),
              True)
        # SLOWLOG queues inside MULTI and runs at EXEC.
        check("MULTI for SLOWLOG", c.cmd("MULTI"), "OK")
        check("SLOWLOG LEN queued", c.cmd("SLOWLOG", "LEN"), "QUEUED")
        check("EXEC SLOWLOG element", c.cmd("EXEC"), [0])
        # During a WRITE pause GET/LEN answer, RESET waits.
        check("CLIENT PAUSE write for SLOWLOG",
              c.cmd("CLIENT", "PAUSE", "400", "WRITE"), "OK")
        pause_start = time.time()
        check("SLOWLOG LEN during WRITE pause",
              c.cmd("SLOWLOG", "LEN"), 0)
        check("SLOWLOG LEN not held by WRITE pause",
              time.time() - pause_start < 0.3, True)
        check("SLOWLOG RESET held by WRITE pause",
              c.cmd("SLOWLOG", "RESET"), "OK")
        check("SLOWLOG RESET waited out pause",
              time.time() - pause_start >= 0.35, True)

        # LATENCY: disabled by default (threshold 0, as in Redis);
        # at 1 ms a BITCOUNT over a 2 MB string is sampled as the
        # "command" event, the only event cinder measures. Every
        # setting touched here is restored before moving on.
        check("LATENCY LATEST empty", c.cmd("LATENCY", "LATEST"), [])
        check("LATENCY DOCTOR disabled",
              "disabled" in c.cmd("LATENCY", "DOCTOR"), True)
        check("LATENCY HISTORY command empty",
              c.cmd("LATENCY", "HISTORY", "command"), [])
        check("LATENCY HISTORY unknown empty",
              c.cmd("LATENCY", "HISTORY", "fork"), [])
        check("LATENCY GRAPH no samples",
              c.cmd("LATENCY", "GRAPH", "command")[0], "error")
        check("LATENCY GRAPH unknown event",
              c.cmd("LATENCY", "GRAPH", "fork"),
              ("error", "ERR No latency samples available for "
                        "event 'fork'"))
        check("LATENCY RESET nothing seen",
              c.cmd("LATENCY", "RESET"), 0)
        check("LATENCY RESET unknown",
              c.cmd("LATENCY", "RESET", "fork"), 0)
        check("CONFIG SET latency threshold junk",
              c.cmd("CONFIG", "SET", "latency-monitor-threshold",
                    "soon")[0], "error")
        check("CONFIG SET latency threshold negative",
              c.cmd("CONFIG", "SET", "latency-monitor-threshold",
                    "-1")[0], "error")
        check("CONFIG SET latency threshold 1",
              c.cmd("CONFIG", "SET", "latency-monitor-threshold",
                    "1"), "OK")
        check("CONFIG GET latency threshold",
              config_get("latency-monitor-threshold"),
              {"latency-monitor-threshold": "1"})
        check("LATENCY DOCTOR no events yet",
              "No latency events" in c.cmd("LATENCY", "DOCTOR"), True)
        check("SETRANGE latkey",
              c.cmd("SETRANGE", "latkey", "2000000", "x"), 2000001)
        latest = []
        for _ in range(50):
            c.cmd("BITCOUNT", "latkey")
            latest = c.cmd("LATENCY", "LATEST")
            if latest:
                break
        check("LATENCY LATEST one event", len(latest), 1)
        check("LATENCY LATEST event name", latest[0][0], "command")
        check("LATENCY LATEST timestamp ~",
              abs(latest[0][1] - time.time()) < 60, True)
        check("LATENCY LATEST latency >= threshold",
              latest[0][2] >= 1, True)
        check("LATENCY LATEST max >= latest",
              latest[0][3] >= latest[0][2], True)
        history = c.cmd("LATENCY", "HISTORY", "command")
        check("LATENCY HISTORY non-empty", len(history) >= 1, True)
        check("LATENCY HISTORY samples",
              all(abs(ts - time.time()) < 60 and ms >= 1
                  for ts, ms in history), True)
        check("LATENCY HISTORY case-insensitive",
              c.cmd("LATENCY", "HISTORY", "COMMAND"), history)
        graph = c.cmd("LATENCY", "GRAPH", "command")
        check("LATENCY GRAPH header",
              graph.startswith("command - high "), True)
        check("LATENCY GRAPH bars", "#" in graph, True)
        check("LATENCY DOCTOR reports event",
              "command" in c.cmd("LATENCY", "DOCTOR") and
              "highest" in c.cmd("LATENCY", "DOCTOR"), True)
        # LATENCY HISTOGRAM: tracking is on by default, so every
        # dispatched command has been counted since startup. The
        # reply is the flattened map [name, ["calls", n,
        # "histogram", [bucket-us, cumulative, ...]], ...].
        def histogram(*names):
            flat = c.cmd("LATENCY", "HISTOGRAM", *names)
            return {flat[i]: flat[i + 1]
                    for i in range(0, len(flat), 2)}
        ping_hist = histogram("ping")
        check("LATENCY HISTOGRAM ping shape",
              (list(ping_hist), ping_hist["ping"][0],
               ping_hist["ping"][2]),
              (["ping"], "calls", "histogram"))
        ping_calls = ping_hist["ping"][1]
        check("LATENCY HISTOGRAM ping counted", ping_calls >= 1, True)
        buckets = ping_hist["ping"][3]
        bounds = buckets[::2]
        cumulative = buckets[1::2]
        check("LATENCY HISTOGRAM buckets powers of two",
              all(b & (b - 1) == 0 for b in bounds) and
              bounds == sorted(set(bounds)), True)
        check("LATENCY HISTOGRAM cumulative ends at calls",
              cumulative == sorted(cumulative) and
              cumulative[-1] == ping_calls, True)
        c.cmd("PING")
        c.cmd("PING")
        c.cmd("PING")
        check("LATENCY HISTOGRAM counts each call",
              histogram("PING")["ping"][1], ping_calls + 3)
        check("LATENCY HISTOGRAM unknown left out",
              histogram("nosuchcommand"), {})
        check("LATENCY HISTOGRAM duplicate named once",
              list(histogram("ping", "PING", "nosuchcommand")),
              ["ping"])
        check("LATENCY HISTOGRAM named order",
              list(histogram("set", "ping")), ["set", "ping"])
        all_hist = histogram()
        check("LATENCY HISTOGRAM all has ping and set",
              "ping" in all_hist and "set" in all_hist, True)
        check("LATENCY HISTOGRAM all cumulative ends at calls",
              all(v[3][-1] == v[1] for v in all_hist.values()), True)
        # A command with no calls yet is left out (nothing above
        # has run GEORADIUSBYMEMBER_RO).
        check("LATENCY HISTOGRAM uncalled left out",
              histogram("georadiusbymember_ro"), {})
        # latency-tracking off stops recording (the counts already
        # gathered stay); back on resumes.
        check("CONFIG SET latency-tracking junk",
              c.cmd("CONFIG", "SET", "latency-tracking",
                    "maybe")[0], "error")
        check("CONFIG SET latency-tracking no",
              c.cmd("CONFIG", "SET", "latency-tracking", "no"), "OK")
        check("CONFIG GET latency-tracking no",
              config_get("latency-tracking"),
              {"latency-tracking": "no"})
        ping_calls = histogram("ping")["ping"][1]
        c.cmd("PING")
        check("LATENCY HISTOGRAM tracking off records nothing",
              histogram("ping")["ping"][1], ping_calls)
        check("CONFIG SET latency-tracking yes",
              c.cmd("CONFIG", "SET", "latency-tracking", "yes"),
              "OK")
        c.cmd("PING")
        check("LATENCY HISTOGRAM tracking back on records",
              histogram("ping")["ping"][1], ping_calls + 1)
        check("LATENCY RESET command",
              c.cmd("LATENCY", "RESET", "command"), 1)
        check("LATENCY LATEST after RESET",
              c.cmd("LATENCY", "LATEST"), [])
        check("LATENCY HISTORY after RESET",
              c.cmd("LATENCY", "HISTORY", "command"), [])
        # The event is still known, so resetting it again counts.
        check("LATENCY RESET seen event again",
              c.cmd("LATENCY", "RESET"), 1)
        check("LATENCY RESET unknown after samples",
              c.cmd("LATENCY", "RESET", "fork"), 0)
        check("LATENCY RESET keeps histograms",
              histogram("ping")["ping"][1] >= 1, True)
        # CONFIG RESETSTAT: zeroes the cumulative counters cinder
        # keeps (commands processed, latency histograms, finished
        # thread-pool jobs, completed AOF syncs) and nothing else:
        # the slow log and the latency monitor keep their samples.
        def info_fields():
            fields = {}
            for line in c.cmd("INFO").split("\r\n"):
                if ":" in line and not line.startswith("#"):
                    k, v = line.split(":", 1)
                    fields[k] = v
            return fields
        check("CONFIG SET slowlog threshold 0 for RESETSTAT",
              c.cmd("CONFIG", "SET", "slowlog-log-slower-than", "0"),
              "OK")
        check("SLOWLOG RESET for RESETSTAT",
              c.cmd("SLOWLOG", "RESET"), "OK")
        c.cmd("PING")
        for _ in range(50):  # a latency-monitor sample, as above
            c.cmd("BITCOUNT", "latkey")
            if c.cmd("LATENCY", "LATEST"):
                break
        check("SLOWLOG has entries before RESETSTAT",
              c.cmd("SLOWLOG", "LEN") >= 1, True)
        check("LATENCY LATEST before RESETSTAT",
              c.cmd("LATENCY", "LATEST") != [], True)
        before = info_fields()
        check("INFO commands before RESETSTAT",
              int(before["total_commands_processed"]) > 10, True)
        check("CONFIG RESETSTAT", c.cmd("CONFIG", "RESETSTAT"), "OK")
        # The reset counted itself away; INFO is the first command
        # counted since, so it reads 1.
        after = info_fields()
        check("INFO commands after RESETSTAT",
              after["total_commands_processed"], "1")
        check("INFO threadpool jobs after RESETSTAT",
              after["threadpool_jobs_completed"], "0")
        check("INFO aof flushes after RESETSTAT",
              int(after["aof_flushes_completed"]) <= 1 and
              int(after["aof_flushes_completed"]) <
              int(before["aof_flushes_completed"]), True)
        check("INFO keys survive RESETSTAT",
              after["keys"], before["keys"])
        check("HISTOGRAM ping cleared by RESETSTAT",
              histogram("ping"), {})
        # The histogram recorder runs after dispatch, so CONFIG's
        # own histogram restarts at the RESETSTAT call itself.
        check("HISTOGRAM config restarts at RESETSTAT",
              histogram("config")["config"][1], 1)
        check("SLOWLOG survives RESETSTAT",
              c.cmd("SLOWLOG", "LEN") >= 1, True)
        check("LATENCY LATEST survives RESETSTAT",
              c.cmd("LATENCY", "LATEST") != [], True)
        check("CONFIG SET slowlog threshold restored",
              c.cmd("CONFIG", "SET", "slowlog-log-slower-than",
                    "10000"), "OK")
        check("SLOWLOG RESET after RESETSTAT",
              c.cmd("SLOWLOG", "RESET"), "OK")
        # Queues inside MULTI and runs at EXEC.
        check("MULTI for RESETSTAT", c.cmd("MULTI"), "OK")
        check("CONFIG RESETSTAT queued",
              c.cmd("CONFIG", "RESETSTAT"), "QUEUED")
        check("EXEC RESETSTAT element", c.cmd("EXEC"), ["OK"])
        check("INFO commands after EXEC RESETSTAT",
              info_fields()["total_commands_processed"], "1")
        # A write-side admin command: held by a WRITE pause.
        check("CLIENT PAUSE write for RESETSTAT",
              c.cmd("CLIENT", "PAUSE", "400", "WRITE"), "OK")
        pause_start = time.time()
        check("CONFIG RESETSTAT held by WRITE pause",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("CONFIG RESETSTAT waited out pause",
              time.time() - pause_start >= 0.35, True)
        # Restore the state the checks below assume: no latency
        # samples, and a ping in the histograms.
        check("LATENCY RESET after RESETSTAT",
              c.cmd("LATENCY", "RESET"), 1)
        check("PING after RESETSTAT", c.cmd("PING"), "PONG")
        # INFO keyspace counters: hits/misses count a command's key
        # lookups (a type check plus the operation is one lookup,
        # not two), expired_keys counts keys removed because their
        # TTL ran out, evicted_keys keys the LRU eviction dropped.
        # CONFIG RESETSTAT zeroes all four, and INFO itself looks
        # up no key, so the counts below are exact.
        check("CONFIG RESETSTAT for keyspace stats",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        ks = info_fields()
        check("INFO keyspace stats zeroed",
              (ks["keyspace_hits"], ks["keyspace_misses"],
               ks["expired_keys"], ks["evicted_keys"]),
              ("0", "0", "0", "0"))
        check("SET ks:a", c.cmd("SET", "ks:a", "1"), "OK")  # miss
        check("GET ks:a", c.cmd("GET", "ks:a"), "1")  # hit
        check("GET ks:missing", c.cmd("GET", "ks:missing"), None)
        check("EXISTS ks pair",
              c.cmd("EXISTS", "ks:a", "ks:missing"), 1)  # hit + miss
        check("MGET ks pair",
              c.cmd("MGET", "ks:a", "ks:missing"), ["1", None])
        check("SET ks:exp PX", c.cmd("SET", "ks:exp", "v", "PX", "30"),
              "OK")  # miss
        time.sleep(0.08)
        # Whether the expiry scan or this GET's lazy purge removes
        # it, exactly one expired key and one more miss land.
        check("GET ks:exp expired", c.cmd("GET", "ks:exp"), None)
        ks = info_fields()
        check("INFO keyspace hits/misses/expired",
              (ks["keyspace_hits"], ks["keyspace_misses"],
               ks["expired_keys"], ks["evicted_keys"]),
              ("3", "6", "1", "0"))
        # Eviction needs a dataset dense enough for the sampled
        # approximate LRU to find victims, so it gets its own
        # server capped at 2000 entries and 2500 writes.
        evict_dir = os.path.join(TMPDIR, "cinder-smoke-evict")
        evict_proc = start_server(
            ["--max-entries", "2000", "--aof-fsync", "everysec"],
            port=7782, data_dir=evict_dir)
        try:
            ev = Client(7782)
            for i in range(2500):
                ev.cmd("SET", f"ev:{i}", "v")
            ev_info = {}
            for line in ev.cmd("INFO").split("\r\n"):
                if ":" in line and not line.startswith("#"):
                    k, v = line.split(":", 1)
                    ev_info[k] = v
            check("INFO evicted_keys counts LRU evictions",
                  int(ev_info["evicted_keys"]) > 0, True)
            check("eviction kept dataset under writes",
                  ev.cmd("DBSIZE") < 2500, True)
            check("CONFIG RESETSTAT zeroes evicted_keys",
                  ev.cmd("CONFIG", "RESETSTAT"), "OK")
            ev_info = {}
            for line in ev.cmd("INFO").split("\r\n"):
                if ":" in line and not line.startswith("#"):
                    k, v = line.split(":", 1)
                    ev_info[k] = v
            check("INFO evicted_keys after RESETSTAT",
                  ev_info["evicted_keys"], "0")
            ev.cmd("SHUTDOWN")
            ev.close()
            evict_proc.wait(timeout=5)
        finally:
            if evict_proc.poll() is None:
                evict_proc.terminate()
                evict_proc.wait(timeout=5)
        check("CONFIG RESETSTAT zeroes keyspace stats",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        ks = info_fields()
        check("INFO keyspace stats after RESETSTAT",
              (ks["keyspace_hits"], ks["keyspace_misses"],
               ks["expired_keys"], ks["evicted_keys"]),
              ("0", "0", "0", "0"))
        check("DEL ks:a", c.cmd("DEL", "ks:a"), 1)
        c.cmd("CONFIG", "RESETSTAT")
        # INFO connection/network counters: the RESETSTAT above
        # zeroed all three, its own request bytes with them, so
        # this INFO sees exactly its own 14 request bytes in and
        # the RESETSTAT's +OK (5 bytes) out, and no connection
        # received since. A fresh connection that PINGs moves all
        # three by exactly its request/reply sizes plus this
        # INFO's request; the first INFO's reply is counted once
        # it has been written, so its wire size is computable.
        raw_info = c.cmd("INFO")
        net = {}
        for line in raw_info.split("\r\n"):
            if ":" in line and not line.startswith("#"):
                k, v = line.split(":", 1)
                net[k] = v
        check("INFO net counters after RESETSTAT",
              (net["total_connections_received"],
               net["total_net_input_bytes"],
               net["total_net_output_bytes"]),
              ("0", "14", "5"))
        info_wire = len(raw_info.encode()) + \
            len(str(len(raw_info.encode()))) + 5  # $<n>\r\n + \r\n
        c2 = Client(PORT)
        check("PING on second connection", c2.cmd("PING"), "PONG")
        net = info_fields()
        check("INFO net counters after new connection",
              (net["total_connections_received"],
               net["total_net_input_bytes"],
               net["total_net_output_bytes"]),
              ("1", "42", str(5 + info_wire + len("+PONG\r\n"))))
        c2.close()
        # INFO [section ...] filtering: the eight sections cinder
        # emits, selected case-insensitively, duplicates collapsed
        # and output in canonical order; default/all/everything
        # answer all eight (no non-default or module sections to
        # add); an unknown section — including a Redis section
        # cinder does not emit, like memory — is ignored, as in
        # Redis, so it alone answers an empty bulk string.
        def info_sections(raw):
            return [line[2:] for line in raw.split("\r\n")
                    if line.startswith("# ")]
        all_sections = ["Server", "Clients", "Stats", "Keyspace",
                        "Replication", "Commandstats",
                        "Latencystats", "Errorstats"]
        check("INFO default sections",
              info_sections(c.cmd("INFO")), all_sections)
        server_info = c.cmd("INFO", "server")
        check("INFO server section only",
              (info_sections(server_info),
               "cinder_version:" in server_info,
               "keys:" in server_info, "role:" in server_info),
              (["Server"], True, False, False))
        keyspace_info = c.cmd("INFO", "keyspace")
        check("INFO keyspace section only",
              (info_sections(keyspace_info),
               "keyspace_hits:" in keyspace_info,
               "cinder_version:" in keyspace_info,
               "role:" in keyspace_info),
              (["Keyspace"], True, False, False))
        repl_info = c.cmd("INFO", "replication")
        check("INFO replication section only",
              (info_sections(repl_info), "role:" in repl_info,
               "cinder_version:" in repl_info,
               "keys:" in repl_info),
              (["Replication"], True, False, False))
        check("INFO multiple sections canonical order, deduped",
              info_sections(c.cmd("INFO", "replication", "SERVER",
                                  "replication")),
              ["Server", "Replication"])
        for alias in ("default", "all", "everything", "ALL"):
            check(f"INFO {alias} sections",
                  info_sections(c.cmd("INFO", alias)), all_sections)
        check("INFO unknown section is empty",
              c.cmd("INFO", "bogus"), "")
        check("INFO unemitted Redis section is empty",
              c.cmd("INFO", "memory"), "")
        check("INFO unknown beside known is ignored",
              info_sections(c.cmd("INFO", "bogus", "keyspace")),
              ["Keyspace"])
        # INFO stats: total_reads_processed /
        # total_writes_processed count read/write *events* on
        # client sockets, as in Redis, not read/write commands:
        # one per read()/write() that transferred bytes. The
        # RESETSTAT's own request read is counted away with the
        # rest and its +OK is the first write after it, so the
        # INFO stats right after reads 1/1 (its own request, that
        # +OK; its reply write is not counted yet). A SET and a
        # GET are one event each either way, a two-PING pipeline
        # arriving in one read and answered in one batch write is
        # one of each, and a command arriving in two chunks is
        # two reads. CONFIG RESETSTAT zeroes both.
        def stats_fields(raw):
            fields = {}
            for line in raw.split("\r\n"):
                if ":" in line and not line.startswith("#"):
                    k, v = line.split(":", 1)
                    fields[k] = v
            return fields

        def stats_without_cycles(raw):
            # eventloop_cycles turns on the 100 ms epoll
            # timeout too, so its exact value depends on
            # timing even right after a RESETSTAT (the asking
            # INFO's own cycle, plus any idle turns since),
            # eventloop_duration_sum /
            # eventloop_duration_cmd_sum are measured time,
            # instantaneous_eventloop_cycles_per_sec is a
            # sampled rate, and
            # instantaneous_eventloop_duration_usec is a
            # sampled average, and
            # concurrent_connections_peak is a high-water
            # mark over the server's whole history (or since
            # the last RESETSTAT, which resets it to the
            # count then connected), so its exact value
            # depends on which clients have overlapped, and
            # rdb_changes_since_last_save counts every
            # mutating command since the last landed snapshot
            # and rdb_last_bgsave_time_sec is the last
            # BGSAVE's duration in whole seconds (-1 until
            # one finishes) and
            # rdb_current_bgsave_time_sec the in-flight
            # BGSAVE's age in whole seconds (-1 when none
            # is) and rdb_last_cow_size the last BGSAVE's
            # serialized snapshot buffer size in bytes (0
            # until one finishes) and
            # rdb_last_load_keys_expired the keys the
            # startup snapshot load dropped as already
            # expired and rdb_last_load_keys_loaded the
            # keys it actually restored (both 0 when there
            # was no snapshot; RESETSTAT zeroes none of
            # them: persistence state, not statistics),
            # while aof_enabled, always 1 (the AOF is
            # always on in cinder), and
            # aof_rewrite_in_progress, always 0 (cinder
            # has no AOF rewrite), and
            # aof_rewrite_scheduled, always 0 (nothing
            # to schedule), and
            # aof_last_rewrite_time_sec, always -1 (no
            # rewrite has ever finished), and
            # aof_current_rewrite_time_sec, always -1
            # (no rewrite is ever in flight), and
            # aof_last_bgrewrite_status, always ok
            # (no rewrite has ever failed), and
            # aof_last_write_status, ok while AOF
            # writes land, and aof_last_cow_size,
            # always 0 (no AOF rewrite has ever run),
            # and aof_current_cow_size, always 0 (no
            # rewrite is ever in flight),
            # stay in the
            # exact
            # dicts below; on this long-lived server
            # their exact values are
            # history, not the window; pin cycles and the
            # peak as integers of at least 1 (the asking
            # client itself), the durations, the rate, the
            # average, and the changes count as non-negative
            # integers, and the BGSAVE durations as -1 or a
            # non-negative integer, and compare every other
            # field exactly. The peak's, the changes count's
            # and the BGSAVE durations' exact moves are
            # pinned by the dedicated checks below (the
            # latter four on the fresh BGSAVE server).
            fields = stats_fields(raw)
            cycles = fields.pop("eventloop_cycles", "")
            duration = fields.pop("eventloop_duration_sum", "")
            cmd_duration = fields.pop(
                "eventloop_duration_cmd_sum", "")
            cycles_rate = fields.pop(
                "instantaneous_eventloop_cycles_per_sec", "")
            duration_avg = fields.pop(
                "instantaneous_eventloop_duration_usec", "")
            peak = fields.pop(
                "concurrent_connections_peak", "")
            changes = fields.pop(
                "rdb_changes_since_last_save", "")
            bgsave_sec = fields.pop(
                "rdb_last_bgsave_time_sec", "")
            current_bgsave_sec = fields.pop(
                "rdb_current_bgsave_time_sec", "")
            cow_size = fields.pop(
                "rdb_last_cow_size", "")
            load_expired = fields.pop(
                "rdb_last_load_keys_expired", "")
            load_loaded = fields.pop(
                "rdb_last_load_keys_loaded", "")
            return fields, (cycles.isdigit()
                            and int(cycles) >= 1
                            and duration.isdigit()
                            and cmd_duration.isdigit()
                            and cycles_rate.isdigit()
                            and duration_avg.isdigit()
                            and peak.isdigit()
                            and int(peak) >= 1
                            and changes.isdigit()
                            and (bgsave_sec == "-1"
                                 or bgsave_sec.isdigit())
                            and (current_bgsave_sec == "-1"
                                 or current_bgsave_sec
                                 .isdigit())
                            and cow_size.isdigit()
                            and load_expired.isdigit()
                            and load_loaded.isdigit())

        def stats_without_ops(raw):
            # The instantaneous rates are sampled, so away from
            # a RESETSTAT their exact values depend on timing;
            # pin their shapes (ops a non-negative integer, the
            # kbps pairs Redis's two-decimal form) and compare
            # every other field exactly.
            fields, cycles_ok = stats_without_cycles(raw)
            ops = fields.pop("instantaneous_ops_per_sec", "")
            ikbps = fields.pop("instantaneous_input_kbps", "")
            okbps = fields.pop("instantaneous_output_kbps", "")
            irkbps = fields.pop(
                "instantaneous_input_repl_kbps", "")
            orkbps = fields.pop(
                "instantaneous_output_repl_kbps", "")

            def kbps_shape(v):
                whole, dot, frac = v.partition(".")
                return (whole.isdigit() and dot == "."
                        and len(frac) == 2 and frac.isdigit())

            return fields, (ops.isdigit() and kbps_shape(ikbps)
                            and kbps_shape(okbps)
                            and kbps_shape(irkbps)
                            and kbps_shape(orkbps) and cycles_ok)

        check("INFO stats canonical order",
              info_sections(c.cmd("INFO", "stats", "server")),
              ["Server", "Stats"])
        check("CONFIG RESETSTAT for INFO stats",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        stats_raw = c.cmd("INFO", "stats")
        check("INFO stats section only",
              info_sections(stats_raw), ["Stats"])
        check("INFO stats after RESETSTAT",
              stats_without_cycles(stats_raw),
              ({"instantaneous_ops_per_sec": "0",
               "instantaneous_input_kbps": "0.00",
               "instantaneous_output_kbps": "0.00",
               "sync_full": "0",
               "sync_partial_ok": "0",
               "sync_partial_err": "0",
               "total_error_replies": "0",
               "total_reads_processed": "1",
               "total_writes_processed": "1",
               "tracking_total_keys": "0",
               "tracking_total_items": "0",
               "tracking_total_prefixes": "0",
               "unexpected_error_replies": "0",
               "dump_payload_sanitizations": "0",
               "total_net_repl_input_bytes": "0",
               "total_net_repl_output_bytes": "0",
               "instantaneous_input_repl_kbps": "0.00",
               "instantaneous_output_repl_kbps": "0.00",
               "rdb_saves": "0",
               "aof_enabled": "1",
               "aof_rewrite_in_progress": "0",
               "aof_rewrite_scheduled": "0",
               "aof_last_rewrite_time_sec": "-1",
               "aof_current_rewrite_time_sec": "-1",

               "aof_last_bgrewrite_status": "ok",
               "aof_last_write_status": "ok",
               "aof_last_cow_size": "0",
               "aof_current_cow_size": "0"}, True))
        check("SET for INFO stats", c.cmd("SET", "stats:k", "v"),
              "OK")
        check("GET for INFO stats", c.cmd("GET", "stats:k"), "v")
        check("INFO stats counts events, not commands",
              stats_without_ops(c.cmd("INFO", "STATS")),
              ({"sync_full": "0",
               "sync_partial_ok": "0",
               "sync_partial_err": "0",
               "total_error_replies": "0",
               "total_reads_processed": "4",
               "total_writes_processed": "4",
               "tracking_total_keys": "0",
               "tracking_total_items": "0",
               "tracking_total_prefixes": "0",
               "unexpected_error_replies": "0",
               "dump_payload_sanitizations": "0",
               "total_net_repl_input_bytes": "0",
               "total_net_repl_output_bytes": "0",
               "rdb_saves": "0",
               "aof_enabled": "1",
               "aof_rewrite_in_progress": "0",
               "aof_rewrite_scheduled": "0",
               "aof_last_rewrite_time_sec": "-1",
               "aof_current_rewrite_time_sec": "-1",

               "aof_last_bgrewrite_status": "ok",
               "aof_last_write_status": "ok",
               "aof_last_cow_size": "0",
               "aof_current_cow_size": "0"}, True))
        c.s.sendall(b"*1\r\n$4\r\nPING\r\n" * 2)
        check("pipelined PINGs for INFO stats",
              [c._read_reply(), c._read_reply()],
              ["PONG", "PONG"])
        check("INFO stats pipeline is one read, one write",
              stats_without_ops(c.cmd("INFO", "stats")),
              ({"sync_full": "0",
               "sync_partial_ok": "0",
               "sync_partial_err": "0",
               "total_error_replies": "0",
               "total_reads_processed": "6",
               "total_writes_processed": "6",
               "tracking_total_keys": "0",
               "tracking_total_items": "0",
               "tracking_total_prefixes": "0",
               "unexpected_error_replies": "0",
               "dump_payload_sanitizations": "0",
               "total_net_repl_input_bytes": "0",
               "total_net_repl_output_bytes": "0",
               "rdb_saves": "0",
               "aof_enabled": "1",
               "aof_rewrite_in_progress": "0",
               "aof_rewrite_scheduled": "0",
               "aof_last_rewrite_time_sec": "-1",
               "aof_current_rewrite_time_sec": "-1",

               "aof_last_bgrewrite_status": "ok",
               "aof_last_write_status": "ok",
               "aof_last_cow_size": "0",
               "aof_current_cow_size": "0"}, True))
        # A partial command is a read event of its own: poll INFO
        # clients until the partial sits in the input buffer (each
        # poll is itself one read and one write, counted here),
        # then complete it and check the exact totals.
        partial_stats = Client(PORT)
        partial_stats_payload = b"*1\r\n$4\r\nPIN"
        partial_stats.s.sendall(partial_stats_payload)
        polls = 0
        deadline = time.time() + 5.0
        while time.time() < deadline:
            polls += 1
            if stats_fields(c.cmd(
                    "INFO", "clients")).get(
                    "client_recent_max_input_buffer") == \
                    str(len(partial_stats_payload)):
                break
            time.sleep(0.01)
        partial_stats.s.sendall(b"G\r\n")
        check("partial PING completes for INFO stats",
              partial_stats._read_reply(), "PONG")
        check("INFO stats partial command is two reads",
              stats_without_ops(c.cmd("INFO", "stats")),
              ({"sync_full": "0",
               "sync_partial_ok": "0",
               "sync_partial_err": "0",
               "total_error_replies": "0",
               "total_reads_processed": str(9 + polls),
               "total_writes_processed": str(8 + polls),
               "tracking_total_keys": "0",
               "tracking_total_items": "0",
               "tracking_total_prefixes": "0",
               "unexpected_error_replies": "0",
               "dump_payload_sanitizations": "0",
               "total_net_repl_input_bytes": "0",
               "total_net_repl_output_bytes": "0",
               "rdb_saves": "0",
               "aof_enabled": "1",
               "aof_rewrite_in_progress": "0",
               "aof_rewrite_scheduled": "0",
               "aof_last_rewrite_time_sec": "-1",
               "aof_current_rewrite_time_sec": "-1",

               "aof_last_bgrewrite_status": "ok",
               "aof_last_write_status": "ok",
               "aof_last_cow_size": "0",
               "aof_current_cow_size": "0"}, True))
        partial_stats.close()
        check("CONFIG RESETSTAT zeroes INFO stats",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO stats zeroed by RESETSTAT",
              stats_without_cycles(c.cmd("INFO", "stats")),
              ({"instantaneous_ops_per_sec": "0",
               "instantaneous_input_kbps": "0.00",
               "instantaneous_output_kbps": "0.00",
               "sync_full": "0",
               "sync_partial_ok": "0",
               "sync_partial_err": "0",
               "total_error_replies": "0",
               "total_reads_processed": "1",
               "total_writes_processed": "1",
               "tracking_total_keys": "0",
               "tracking_total_items": "0",
               "tracking_total_prefixes": "0",
               "unexpected_error_replies": "0",
               "dump_payload_sanitizations": "0",
               "total_net_repl_input_bytes": "0",
               "total_net_repl_output_bytes": "0",
               "instantaneous_input_repl_kbps": "0.00",
               "instantaneous_output_repl_kbps": "0.00",
               "rdb_saves": "0",
               "aof_enabled": "1",
               "aof_rewrite_in_progress": "0",
               "aof_rewrite_scheduled": "0",
               "aof_last_rewrite_time_sec": "-1",
               "aof_current_rewrite_time_sec": "-1",

               "aof_last_bgrewrite_status": "ok",
               "aof_last_write_status": "ok",
               "aof_last_cow_size": "0",
               "aof_current_cow_size": "0"}, True))
        check("DEL INFO stats key cleanup",
              c.cmd("DEL", "stats:k"), 1)
        # INFO stats concurrent_connections_peak: the
        # high-water mark of connected_clients (normal
        # clients only), last in the field order, updated
        # where a client is accepted rather than sampled at
        # INFO, so a client gone before the next INFO still
        # counts. RESETSTAT resets it to the count connected
        # at the reset, not to 0. Poll connected_clients to
        # synchronise with the server's accept/sweep before
        # each exact reading.
        def connected_clients():
            return stats_fields(c.cmd(
                "INFO", "clients")).get("connected_clients")

        def wait_connected(want):
            deadline = time.time() + 5.0
            got = None
            while time.time() < deadline:
                got = connected_clients()
                if got == want:
                    break
                time.sleep(0.01)
            return got

        def connections_peak():
            return stats_fields(c.cmd(
                "INFO", "stats")).get(
                    "concurrent_connections_peak")

        check("peak test starts with one client",
              wait_connected("1"), "1")
        check("CONFIG RESETSTAT for connections peak",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("connections peak resets to current count",
              connections_peak(), "1")
        peak_extra1 = Client(PORT)
        peak_extra2 = Client(PORT)
        check("peak test three clients connected",
              wait_connected("3"), "3")
        check("connections peak rises with clients",
              connections_peak(), "3")
        peak_extra1.close()
        peak_extra2.close()
        check("peak test back to one client",
              wait_connected("1"), "1")
        check("connections peak survives disconnects",
              connections_peak(), "3")
        peak_extra1 = Client(PORT)
        check("peak test two clients connected",
              wait_connected("2"), "2")
        check("connections peak not lowered by fewer clients",
              connections_peak(), "3")
        check("CONFIG RESETSTAT peak with two connected",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("connections peak reset to two",
              connections_peak(), "2")
        peak_extra1.close()
        check("peak test one client again",
              wait_connected("1"), "1")
        check("connections peak holds after reset window",
              connections_peak(), "2")
        check("CONFIG RESETSTAT peak back to one",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("connections peak reset to one",
              connections_peak(), "1")
        # INFO stats sync counters: sync_full /
        # sync_partial_ok / sync_partial_err, counted where
        # SYNC/PSYNC decide. PSYNC ? -1 and SYNC are explicit
        # full syncs (sync_full only); a PSYNC naming an unknown
        # run id, a future offset, or an unparseable offset is a
        # refused partial (sync_partial_err, and sync_full for
        # the fallback); a PSYNC at the current offset is a
        # partial resync (+CONTINUE, sync_partial_ok only).
        # CONFIG RESETSTAT zeroes all three.
        def sync_counts():
            f = stats_fields(c.cmd("INFO", "stats"))
            return (f.get("sync_full"), f.get("sync_partial_ok"),
                    f.get("sync_partial_err"))

        def raw_sync(payload, marker):
            rs = socket.create_connection(("127.0.0.1", PORT),
                                          timeout=5.0)
            try:
                rs.sendall(payload)
                data = b""
                while marker not in data:
                    chunk = rs.recv(65536)
                    if not chunk:
                        break
                    data += chunk
                return data
            finally:
                rs.close()

        check("INFO stats sync counters start zeroed",
              sync_counts(), ("0", "0", "0"))
        check("PSYNC ? -1 is a full sync",
              b"+FULLRESYNC " in raw_sync(b"PSYNC ? -1\r\n",
                                          b"FULLSYNC OK"), True)
        check("INFO stats after PSYNC ? -1",
              sync_counts(), ("1", "0", "0"))
        check("SYNC is a full sync",
              b"FULLSYNC OK" in raw_sync(b"SYNC\r\n",
                                         b"FULLSYNC OK"), True)
        check("INFO stats after SYNC",
              sync_counts(), ("2", "0", "0"))
        check("PSYNC unknown run id falls back to full",
              b"+FULLRESYNC " in raw_sync(
                  b"PSYNC 0000000000000000000000000000000000000000"
                  b" 0\r\n", b"FULLSYNC OK"), True)
        check("INFO stats after refused partial (run id)",
              sync_counts(), ("3", "0", "1"))
        repl_fields = stats_fields(c.cmd("INFO", "replication"))
        sync_replid = repl_fields["master_replid"]
        sync_offset = int(repl_fields["master_repl_offset"])
        check("PSYNC at current offset partial-resyncs",
              raw_sync(f"PSYNC {sync_replid} {sync_offset}\r\n"
                       .encode(), b"\r\n"),
              f"+CONTINUE {sync_replid} {sync_offset}\r\n"
              .encode())
        check("INFO stats after partial resync",
              sync_counts(), ("3", "1", "1"))
        check("PSYNC future offset falls back to full",
              b"+FULLRESYNC " in raw_sync(
                  f"PSYNC {sync_replid} {sync_offset + 999999}\r\n"
                  .encode(), b"FULLSYNC OK"), True)
        check("INFO stats after refused partial (offset)",
              sync_counts(), ("4", "1", "2"))
        check("PSYNC unparseable offset falls back to full",
              b"+FULLRESYNC " in raw_sync(
                  f"PSYNC {sync_replid} notanumber\r\n".encode(),
                  b"FULLSYNC OK"), True)
        check("INFO stats after refused partial (bad offset)",
              sync_counts(), ("5", "1", "3"))
        check("CONFIG RESETSTAT zeroes sync counters",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO stats sync counters zeroed by RESETSTAT",
              stats_without_cycles(c.cmd("INFO", "stats")),
              ({"instantaneous_ops_per_sec": "0",
               "instantaneous_input_kbps": "0.00",
               "instantaneous_output_kbps": "0.00",
               "sync_full": "0",
               "sync_partial_ok": "0",
               "sync_partial_err": "0",
               "total_error_replies": "0",
               "total_reads_processed": "1",
               "total_writes_processed": "1",
               "tracking_total_keys": "0",
               "tracking_total_items": "0",
               "tracking_total_prefixes": "0",
               "unexpected_error_replies": "0",
               "dump_payload_sanitizations": "0",
               "total_net_repl_input_bytes": "0",
               "total_net_repl_output_bytes": "0",
               "instantaneous_input_repl_kbps": "0.00",
               "instantaneous_output_repl_kbps": "0.00",
               "rdb_saves": "0",
               "aof_enabled": "1",
               "aof_rewrite_in_progress": "0",
               "aof_rewrite_scheduled": "0",
               "aof_last_rewrite_time_sec": "-1",
               "aof_current_rewrite_time_sec": "-1",

               "aof_last_bgrewrite_status": "ok",
               "aof_last_write_status": "ok",
               "aof_last_cow_size": "0",
               "aof_current_cow_size": "0"}, True))
        # INFO stats total_error_replies: dispatched commands
        # whose reply was a top-level error, counted where
        # errorstats sees it -- a queued error at EXEC, an
        # unknown command under its ERR, successes never -- in
        # Redis's place after sync_partial_err, zeroed by
        # CONFIG RESETSTAT. (Errors answered outside dispatch
        # are pinned at 0 on the protected server below.)
        check("CONFIG RESETSTAT for total_error_replies",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        ter_raw = c.cmd("INFO", "stats")
        check("INFO stats total_error_replies field order",
              [line.split(":")[0] for line in ter_raw.split("\r\n")
               if ":" in line and not line.startswith("#")],
              ["instantaneous_ops_per_sec",
               "instantaneous_input_kbps",
               "instantaneous_output_kbps", "sync_full",
               "sync_partial_ok", "sync_partial_err",
               "total_error_replies", "total_reads_processed",
               "total_writes_processed", "eventloop_cycles",
               "eventloop_duration_sum",
               "eventloop_duration_cmd_sum",
               "instantaneous_eventloop_cycles_per_sec",
               "instantaneous_eventloop_duration_usec",
               "tracking_total_keys", "tracking_total_items",
               "tracking_total_prefixes",
               "unexpected_error_replies",
               "dump_payload_sanitizations",
               "total_net_repl_input_bytes",
               "total_net_repl_output_bytes",
               "instantaneous_input_repl_kbps",
               "instantaneous_output_repl_kbps",
               "concurrent_connections_peak",
               "rdb_saves",
               "rdb_changes_since_last_save",
               "rdb_last_bgsave_time_sec",
               "rdb_current_bgsave_time_sec",
               "rdb_last_cow_size",
               "rdb_last_load_keys_expired",
               "rdb_last_load_keys_loaded",
               "aof_enabled",
               "aof_rewrite_in_progress",
               "aof_rewrite_scheduled",
               "aof_last_rewrite_time_sec",
               "aof_current_rewrite_time_sec",

               "aof_last_bgrewrite_status",
               "aof_last_write_status",
               "aof_last_cow_size",
               "aof_current_cow_size"])
        check("INFO stats total_error_replies zeroed",
              stats_without_cycles(ter_raw),
              ({"instantaneous_ops_per_sec": "0",
               "instantaneous_input_kbps": "0.00",
               "instantaneous_output_kbps": "0.00",
               "sync_full": "0",
               "sync_partial_ok": "0",
               "sync_partial_err": "0",
               "total_error_replies": "0",
               "total_reads_processed": "1",
               "total_writes_processed": "1",
               "tracking_total_keys": "0",
               "tracking_total_items": "0",
               "tracking_total_prefixes": "0",
               "unexpected_error_replies": "0",
               "dump_payload_sanitizations": "0",
               "total_net_repl_input_bytes": "0",
               "total_net_repl_output_bytes": "0",
               "instantaneous_input_repl_kbps": "0.00",
               "instantaneous_output_repl_kbps": "0.00",
               "rdb_saves": "0",
               "aof_enabled": "1",
               "aof_rewrite_in_progress": "0",
               "aof_rewrite_scheduled": "0",
               "aof_last_rewrite_time_sec": "-1",
               "aof_current_rewrite_time_sec": "-1",

               "aof_last_bgrewrite_status": "ok",
               "aof_last_write_status": "ok",
               "aof_last_cow_size": "0",
               "aof_current_cow_size": "0"}, True))
        check("SET for total_error_replies",
              c.cmd("SET", "ter:k", "v"), "OK")
        check("INCR error for total_error_replies",
              c.cmd("INCR", "ter:k"),
              ("error", "ERR value is not an integer or out of range"))
        check("unknown command for total_error_replies",
              c.cmd("NOSUCHCMD"), ("error", "ERR unknown command"))
        check("MULTI for total_error_replies", c.cmd("MULTI"), "OK")
        check("queue INCR for total_error_replies",
              c.cmd("INCR", "ter:k"), "QUEUED")
        check("EXEC error element for total_error_replies",
              c.cmd("EXEC"),
              [("error",
                "ERR value is not an integer or out of range")])
        check("PING success for total_error_replies",
              c.cmd("PING"), "PONG")
        check("INFO stats total_error_replies counts dispatched",
              stats_fields(c.cmd("INFO", "stats")).get(
                  "total_error_replies"), "3")
        check("INFO errorstats ERR matches total_error_replies",
              "errorstat_ERR:count=3" in c.cmd("INFO", "errorstats"),
              True)
        # Those three errors were a normal client's, so they
        # are expected: unexpected_error_replies (the subset
        # streamed from a primary) stays 0.
        check("INFO stats unexpected_error_replies normal errors",
              stats_fields(c.cmd("INFO", "stats")).get(
                  "unexpected_error_replies"), "0")
        check("DEL total_error_replies key cleanup",
              c.cmd("DEL", "ter:k"), 1)
        check("CONFIG RESETSTAT zeroes total_error_replies",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO stats total_error_replies zeroed again",
              stats_without_cycles(c.cmd("INFO", "stats")),
              ({"instantaneous_ops_per_sec": "0",
               "instantaneous_input_kbps": "0.00",
               "instantaneous_output_kbps": "0.00",
               "sync_full": "0",
               "sync_partial_ok": "0",
               "sync_partial_err": "0",
               "total_error_replies": "0",
               "total_reads_processed": "1",
               "total_writes_processed": "1",
               "tracking_total_keys": "0",
               "tracking_total_items": "0",
               "tracking_total_prefixes": "0",
               "unexpected_error_replies": "0",
               "dump_payload_sanitizations": "0",
               "total_net_repl_input_bytes": "0",
               "total_net_repl_output_bytes": "0",
               "instantaneous_input_repl_kbps": "0.00",
               "instantaneous_output_repl_kbps": "0.00",
               "rdb_saves": "0",
               "aof_enabled": "1",
               "aof_rewrite_in_progress": "0",
               "aof_rewrite_scheduled": "0",
               "aof_last_rewrite_time_sec": "-1",
               "aof_current_rewrite_time_sec": "-1",

               "aof_last_bgrewrite_status": "ok",
               "aof_last_write_status": "ok",
               "aof_last_cow_size": "0",
               "aof_current_cow_size": "0"}, True))
        # INFO stats instantaneous_ops_per_sec: a rate sampled
        # from total_commands_processed, in Redis's place ahead
        # of sync_full. It reads 0 right after RESETSTAT (the
        # sample window is cleared with the counter, and the
        # asking INFO alone does not span the 100 ms minimum
        # window), rises under a burst once the window has
        # spanned that minimum, is cleared back to 0 by
        # RESETSTAT, and decays to 0 once the samples age out
        # of the 1.6 s window on an idle server.
        def ops_per_sec():
            return int(stats_fields(
                c.cmd("INFO", "stats"))["instantaneous_ops_per_sec"])

        def ping_burst(n):
            c.s.sendall(b"*1\r\n$4\r\nPING\r\n" * n)
            return [c._read_reply() for _ in range(n)]

        check("CONFIG RESETSTAT for instantaneous_ops_per_sec",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        ops_raw = c.cmd("INFO", "stats")
        check("INFO stats instantaneous_ops_per_sec field order",
              [line.split(":")[0] for line in ops_raw.split("\r\n")
               if ":" in line and not line.startswith("#")][0],
              "instantaneous_ops_per_sec")
        check("INFO stats instantaneous_ops_per_sec zeroed",
              stats_fields(ops_raw)["instantaneous_ops_per_sec"],
              "0")
        time.sleep(0.2)
        check("PING burst for instantaneous_ops_per_sec",
              ping_burst(100), ["PONG"] * 100)
        check("INFO stats instantaneous_ops_per_sec under burst",
              ops_per_sec() > 50, True)
        check("CONFIG RESETSTAT clears instantaneous_ops_per_sec",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO stats instantaneous_ops_per_sec cleared",
              stats_fields(c.cmd("INFO", "stats"))
              ["instantaneous_ops_per_sec"], "0")
        time.sleep(0.2)
        check("PING burst again for instantaneous_ops_per_sec",
              ping_burst(100), ["PONG"] * 100)
        check("INFO stats instantaneous_ops_per_sec rises again",
              ops_per_sec() > 50, True)
        time.sleep(1.75)
        check("INFO stats instantaneous_ops_per_sec decays idle",
              ops_per_sec(), 0)
        check("CONFIG RESETSTAT after instantaneous_ops_per_sec",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        # INFO stats instantaneous_input_kbps /
        # instantaneous_output_kbps: the net byte rates sampled
        # the same way from total_net_input_bytes /
        # total_net_output_bytes, in Redis's place after
        # instantaneous_ops_per_sec and its two-decimal kbps
        # form (bytes per second / 1024). They read 0.00 right
        # after RESETSTAT (the sample window is cleared with
        # the counters), rise under a burst once the window has
        # spanned 100 ms, and decay to 0.00 once the samples age
        # out of the 1.6 s window on an idle server.
        def kbps_pair():
            f = stats_fields(c.cmd("INFO", "stats"))
            return (float(f["instantaneous_input_kbps"]),
                    float(f["instantaneous_output_kbps"]))

        check("CONFIG RESETSTAT for instantaneous kbps",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        kbps_raw = c.cmd("INFO", "stats")
        check("INFO stats instantaneous kbps field order",
              [line.split(":")[0]
               for line in kbps_raw.split("\r\n")
               if ":" in line and not line.startswith("#")][:3],
              ["instantaneous_ops_per_sec",
               "instantaneous_input_kbps",
               "instantaneous_output_kbps"])
        check("INFO stats instantaneous kbps zeroed",
              (stats_fields(kbps_raw)
               ["instantaneous_input_kbps"],
               stats_fields(kbps_raw)
               ["instantaneous_output_kbps"]),
              ("0.00", "0.00"))
        time.sleep(0.2)
        check("PING burst for instantaneous kbps",
              ping_burst(100), ["PONG"] * 100)
        ikbps, okbps = kbps_pair()
        check("INFO stats instantaneous kbps under burst",
              (ikbps > 1.0, okbps > 1.0), (True, True))
        time.sleep(1.75)
        check("INFO stats instantaneous kbps decays idle",
              kbps_pair(), (0.0, 0.0))
        check("CONFIG RESETSTAT after instantaneous kbps",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        # INFO stats eventloop_cycles: turns of the epoll
        # loop, one per epoll_wait that returns, in Redis's
        # place after total_writes_processed. Timeout turns
        # count, so it advances on an idle server (the wait
        # times out every 100 ms), and each sequential INFO
        # is delivered by its own turn, so it strictly rises
        # from one to the next. CONFIG RESETSTAT zeroes it,
        # its own cycle counted away, so the INFO right after
        # reads at least 1 (its own cycle) and well under the
        # count built up before the reset.
        def eventloop_cycles():
            return int(stats_fields(
                c.cmd("INFO", "stats"))["eventloop_cycles"])

        check("CONFIG RESETSTAT for eventloop_cycles",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        cycles_raw = c.cmd("INFO", "stats")
        check("INFO stats eventloop_cycles field order",
              [line.split(":")[0] for line in cycles_raw.split("\r\n")
               if ":" in line and not line.startswith("#")][-31:],
              ["eventloop_cycles", "eventloop_duration_sum",
               "eventloop_duration_cmd_sum",
               "instantaneous_eventloop_cycles_per_sec",
               "instantaneous_eventloop_duration_usec",
               "tracking_total_keys", "tracking_total_items",
               "tracking_total_prefixes",
               "unexpected_error_replies",
               "dump_payload_sanitizations",
               "total_net_repl_input_bytes",
               "total_net_repl_output_bytes",
               "instantaneous_input_repl_kbps",
               "instantaneous_output_repl_kbps",
               "concurrent_connections_peak",
               "rdb_saves",
               "rdb_changes_since_last_save",
               "rdb_last_bgsave_time_sec",
               "rdb_current_bgsave_time_sec",
               "rdb_last_cow_size",
               "rdb_last_load_keys_expired",
               "rdb_last_load_keys_loaded",
               "aof_enabled",
               "aof_rewrite_in_progress",
               "aof_rewrite_scheduled",
               "aof_last_rewrite_time_sec",
               "aof_current_rewrite_time_sec",

               "aof_last_bgrewrite_status",
               "aof_last_write_status",
               "aof_last_cow_size",
               "aof_current_cow_size"])
        cycles_first = int(
            stats_fields(cycles_raw)["eventloop_cycles"])
        check("INFO stats eventloop_cycles after RESETSTAT",
              cycles_first >= 1, True)
        cycles_seq = [eventloop_cycles() for _ in range(5)]
        check("INFO stats eventloop_cycles rises per INFO",
              all(b > a for a, b in zip(
                  [cycles_first] + cycles_seq, cycles_seq)),
              True)
        # Idle: sleep, then one INFO. Its own turn accounts
        # for +1, so +2 or more means a timeout turn counted
        # while nothing was sent. Retry a few sleeps so a
        # starved server (parallel load) that got no turn in
        # during one sleep does not flake the check.
        cycles_before_idle = cycles_seq[-1]
        cycles_idle_ok = False
        for _ in range(5):
            time.sleep(0.35)
            cycles_now = eventloop_cycles()
            if cycles_now >= cycles_before_idle + 2:
                cycles_idle_ok = True
                break
            cycles_before_idle = cycles_now
        check("INFO stats eventloop_cycles advances idle",
              cycles_idle_ok, True)
        cycles_before_reset = cycles_before_idle
        while cycles_before_reset < 100:
            cycles_before_reset = eventloop_cycles()
        check("CONFIG RESETSTAT zeroes eventloop_cycles",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        cycles_after_reset = eventloop_cycles()
        check("INFO stats eventloop_cycles zeroed by RESETSTAT",
              1 <= cycles_after_reset < 100, True)
        # INFO stats eventloop_duration_sum: processing time
        # of completed loop cycles in microseconds, in
        # Redis's place after eventloop_cycles. The time
        # blocked in epoll_wait is not processing, so an
        # idle stretch advances cycles while adding far
        # less than the stretch to the sum; a burst of
        # commands adds real processing time; the asking
        # INFO's own cycle is not in the sum yet (it lands
        # when the cycle closes, before the next wait), so
        # sequential INFOs never see it fall. CONFIG
        # RESETSTAT zeroes it, restarting the in-progress
        # cycle's clock, so the INFO right after reads only
        # the post-reset remainder plus any idle turns since.
        def eventloop_stats():
            f = stats_fields(c.cmd("INFO", "stats"))
            return (int(f["eventloop_cycles"]),
                    int(f["eventloop_duration_sum"]))

        check("CONFIG RESETSTAT for eventloop_duration_sum",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        dur_raw = c.cmd("INFO", "stats")
        check("INFO stats eventloop_duration_sum field order",
              [line.split(":")[0]
               for line in dur_raw.split("\r\n")
               if ":" in line and not line.startswith("#")][-30:],
              ["eventloop_duration_sum",
               "eventloop_duration_cmd_sum",
               "instantaneous_eventloop_cycles_per_sec",
               "instantaneous_eventloop_duration_usec",
               "tracking_total_keys", "tracking_total_items",
               "tracking_total_prefixes",
               "unexpected_error_replies",
               "dump_payload_sanitizations",
               "total_net_repl_input_bytes",
               "total_net_repl_output_bytes",
               "instantaneous_input_repl_kbps",
               "instantaneous_output_repl_kbps",
               "concurrent_connections_peak",
               "rdb_saves",
               "rdb_changes_since_last_save",
               "rdb_last_bgsave_time_sec",
               "rdb_current_bgsave_time_sec",
               "rdb_last_cow_size",
               "rdb_last_load_keys_expired",
               "rdb_last_load_keys_loaded",
               "aof_enabled",
               "aof_rewrite_in_progress",
               "aof_rewrite_scheduled",
               "aof_last_rewrite_time_sec",
               "aof_current_rewrite_time_sec",

               "aof_last_bgrewrite_status",
               "aof_last_write_status",
               "aof_last_cow_size",
               "aof_current_cow_size"])
        dur_first = int(stats_fields(dur_raw)
                        ["eventloop_duration_sum"])
        check("INFO stats eventloop_duration_sum after RESETSTAT",
              dur_first >= 0, True)
        dur_seq = [eventloop_stats()[1] for _ in range(5)]
        check("INFO stats eventloop_duration_sum never falls",
              all(b >= a for a, b in zip(
                  [dur_first] + dur_seq, dur_seq)), True)
        # Idle: cycles advance on timeout turns but the sum
        # grows by far less than the slept time, since the
        # blocked wait is excluded. Retry a few sleeps so a
        # starved server under parallel load does not flake.
        idle_cycles, idle_dur = eventloop_stats()
        idle_ok = False
        for _ in range(5):
            time.sleep(0.35)
            now_cycles, now_dur = eventloop_stats()
            if (now_cycles >= idle_cycles + 2
                    and now_dur - idle_dur < 175000):
                idle_ok = True
                break
            idle_cycles, idle_dur = now_cycles, now_dur
        check("INFO stats eventloop_duration_sum excludes idle wait",
              idle_ok, True)
        # A command burst is processing time: build the sum
        # up well past any post-reset remainder.
        dur_before_burst = eventloop_stats()[1]
        check("PING burst for eventloop_duration_sum",
              ping_burst(200), ["PONG"] * 200)
        dur_after_burst = eventloop_stats()[1]
        check("INFO stats eventloop_duration_sum rises under burst",
              dur_after_burst > dur_before_burst, True)
        dur_built = dur_after_burst
        for _ in range(20):
            if dur_built >= 50000:
                break
            ping_burst(200)
            dur_built = eventloop_stats()[1]
        check("CONFIG RESETSTAT zeroes eventloop_duration_sum",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        dur_after_reset = eventloop_stats()[1]
        check("INFO stats eventloop_duration_sum zeroed by RESETSTAT",
              0 <= dur_after_reset < dur_built, True)
        # INFO stats eventloop_duration_cmd_sum: the
        # command-execution share of the loop's processing
        # time, in Redis's place after
        # eventloop_duration_sum, summed where dispatch
        # times each command. The asking INFO is not in its
        # own reply (the recorder runs after dispatch), so
        # sequential INFOs never see it fall; idle time adds
        # no command execution beyond the asking INFOs
        # themselves, so it grows by far less than an idle
        # stretch while cycles advance; a burst of commands
        # adds real execution time. CONFIG RESETSTAT zeroes
        # it, the reset call's own execution restarting it,
        # so the INFO right after reads only that remainder.
        def eventloop_cmd_stats():
            f = stats_fields(c.cmd("INFO", "stats"))
            return (int(f["eventloop_cycles"]),
                    int(f["eventloop_duration_cmd_sum"]))

        check("CONFIG RESETSTAT for eventloop_duration_cmd_sum",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        cmd_raw = c.cmd("INFO", "stats")
        check("INFO stats eventloop_duration_cmd_sum field order",
              [line.split(":")[0]
               for line in cmd_raw.split("\r\n")
               if ":" in line and not line.startswith("#")][-29:],
              ["eventloop_duration_cmd_sum",
               "instantaneous_eventloop_cycles_per_sec",
               "instantaneous_eventloop_duration_usec",
               "tracking_total_keys", "tracking_total_items",
               "tracking_total_prefixes",
               "unexpected_error_replies",
               "dump_payload_sanitizations",
               "total_net_repl_input_bytes",
               "total_net_repl_output_bytes",
               "instantaneous_input_repl_kbps",
               "instantaneous_output_repl_kbps",
               "concurrent_connections_peak",
               "rdb_saves",
               "rdb_changes_since_last_save",
               "rdb_last_bgsave_time_sec",
               "rdb_current_bgsave_time_sec",
               "rdb_last_cow_size",
               "rdb_last_load_keys_expired",
               "rdb_last_load_keys_loaded",
               "aof_enabled",
               "aof_rewrite_in_progress",
               "aof_rewrite_scheduled",
               "aof_last_rewrite_time_sec",
               "aof_current_rewrite_time_sec",

               "aof_last_bgrewrite_status",
               "aof_last_write_status",
               "aof_last_cow_size",
               "aof_current_cow_size"])
        cmd_first = int(stats_fields(cmd_raw)
                        ["eventloop_duration_cmd_sum"])
        check("INFO stats eventloop_duration_cmd_sum after RESETSTAT",
              cmd_first >= 0, True)
        cmd_seq = [eventloop_cmd_stats()[1] for _ in range(5)]
        check("INFO stats eventloop_duration_cmd_sum never falls",
              all(b >= a for a, b in zip(
                  [cmd_first] + cmd_seq, cmd_seq)), True)
        # Idle: cycles advance on timeout turns but no
        # commands execute beyond the asking INFOs, so the
        # sum grows by far less than the slept time. Retry
        # a few sleeps so a starved server under parallel
        # load does not flake.
        idle_cycles, idle_cmd = eventloop_cmd_stats()
        idle_cmd_ok = False
        for _ in range(5):
            time.sleep(0.35)
            now_cycles, now_cmd = eventloop_cmd_stats()
            if (now_cycles >= idle_cycles + 2
                    and now_cmd - idle_cmd < 175000):
                idle_cmd_ok = True
                break
            idle_cycles, idle_cmd = now_cycles, now_cmd
        check("INFO stats eventloop_duration_cmd_sum excludes idle",
              idle_cmd_ok, True)
        # A command burst is execution time: build the sum
        # up well past any post-reset remainder.
        cmd_before_burst = eventloop_cmd_stats()[1]
        check("PING burst for eventloop_duration_cmd_sum",
              ping_burst(200), ["PONG"] * 200)
        cmd_after_burst = eventloop_cmd_stats()[1]
        check("INFO stats eventloop_duration_cmd_sum rises under burst",
              cmd_after_burst > cmd_before_burst, True)
        cmd_built = cmd_after_burst
        for _ in range(20):
            if cmd_built >= 5000:
                break
            ping_burst(200)
            cmd_built = eventloop_cmd_stats()[1]
        check("CONFIG RESETSTAT zeroes eventloop_duration_cmd_sum",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        cmd_after_reset = eventloop_cmd_stats()[1]
        check("INFO stats eventloop_duration_cmd_sum zeroed by RESETSTAT",
              0 <= cmd_after_reset < cmd_built, True)
        # INFO stats instantaneous_eventloop_cycles_per_sec:
        # the recent cycle rate, in Redis's place after
        # eventloop_duration_cmd_sum, sampled from
        # eventloop_cycles into its own ring fed on loop
        # turns (idle timeout turns included), so unlike
        # the command-sampled rates an idle server reads
        # its timeout cadence (about ten a second), not 0,
        # and a burst of sequential commands -- a cycle
        # each -- drives it well above that. CONFIG
        # RESETSTAT clears the ring with the counter, so
        # the rate drops back under the burst rate (to 0
        # unless idle turns since the reset already span
        # the 100 ms minimum window).
        def cycles_per_sec():
            return int(stats_fields(c.cmd("INFO", "stats"))[
                "instantaneous_eventloop_cycles_per_sec"])

        check("CONFIG RESETSTAT for cycles_per_sec",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        rate_raw = c.cmd("INFO", "stats")
        check("INFO stats cycles_per_sec field order",
              [line.split(":")[0]
               for line in rate_raw.split("\r\n")
               if ":" in line and not line.startswith("#")][-28:],
              ["instantaneous_eventloop_cycles_per_sec",
               "instantaneous_eventloop_duration_usec",
               "tracking_total_keys", "tracking_total_items",
               "tracking_total_prefixes",
               "unexpected_error_replies",
               "dump_payload_sanitizations",
               "total_net_repl_input_bytes",
               "total_net_repl_output_bytes",
               "instantaneous_input_repl_kbps",
               "instantaneous_output_repl_kbps",
               "concurrent_connections_peak",
               "rdb_saves",
               "rdb_changes_since_last_save",
               "rdb_last_bgsave_time_sec",
               "rdb_current_bgsave_time_sec",
               "rdb_last_cow_size",
               "rdb_last_load_keys_expired",
               "rdb_last_load_keys_loaded",
               "aof_enabled",
               "aof_rewrite_in_progress",
               "aof_rewrite_scheduled",
               "aof_last_rewrite_time_sec",
               "aof_current_rewrite_time_sec",

               "aof_last_bgrewrite_status",
               "aof_last_write_status",
               "aof_last_cow_size",
               "aof_current_cow_size"])
        rate_first = int(stats_fields(rate_raw)[
            "instantaneous_eventloop_cycles_per_sec"])
        check("INFO stats cycles_per_sec after RESETSTAT",
              0 <= rate_first < 100, True)
        # Idle: timeout turns feed the sampler, so after a
        # sleep the rate is the timeout cadence, not 0.
        # Retry a few sleeps so a starved server under
        # parallel load does not flake the check.
        idle_rate = 0
        idle_rate_ok = False
        for _ in range(5):
            time.sleep(0.35)
            idle_rate = cycles_per_sec()
            if 1 <= idle_rate < 100:
                idle_rate_ok = True
                break
        check("INFO stats cycles_per_sec idle cadence",
              idle_rate_ok, True)
        # Sequential PINGs are a cycle each, far faster
        # than the timeout cadence.
        check("sequential PINGs for cycles_per_sec",
              [c.cmd("PING") for _ in range(100)],
              ["PONG"] * 100)
        burst_rate = cycles_per_sec()
        check("INFO stats cycles_per_sec rises under burst",
              burst_rate > idle_rate and burst_rate > 25,
              True)
        check("CONFIG RESETSTAT clears cycles_per_sec",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        rate_after_reset = cycles_per_sec()
        check("INFO stats cycles_per_sec cleared by RESETSTAT",
              rate_after_reset < burst_rate, True)
        # INFO stats instantaneous_eventloop_duration_usec:
        # the recent average processing time of a loop cycle
        # in microseconds, in Redis's place after
        # instantaneous_eventloop_cycles_per_sec -- the same
        # ring, each sample also recording
        # eventloop_duration_sum, the average that sum's
        # growth over the window divided by the cycles'
        # growth. The blocked epoll_wait is not processing,
        # so an idle server averages its timeout turns'
        # handling time, far under the 100 ms wait, not the
        # wait itself; sequential commands average their
        # cycles' handling the same way. It reads 0 until
        # the window spans 100 ms, and CONFIG RESETSTAT
        # clears the ring with the counters, so the INFO
        # right after reads 0 (retried a few times so a
        # starved client delayed past the minimum window
        # does not flake the check).
        def duration_usec():
            return int(stats_fields(c.cmd("INFO", "stats"))[
                "instantaneous_eventloop_duration_usec"])

        def duration_usec_after_reset():
            for _ in range(5):
                c.cmd("CONFIG", "RESETSTAT")
                raw = c.cmd("INFO", "stats")
                value = int(stats_fields(raw)[
                    "instantaneous_eventloop_duration_usec"])
                if value == 0:
                    return raw, value
            return raw, value

        check("CONFIG RESETSTAT for duration_usec",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        avg_raw, avg_first = duration_usec_after_reset()
        check("INFO stats duration_usec field order",
              [line.split(":")[0]
               for line in avg_raw.split("\r\n")
               if ":" in line and not line.startswith("#")][-27:],
              ["instantaneous_eventloop_duration_usec",
               "tracking_total_keys", "tracking_total_items",
               "tracking_total_prefixes",
               "unexpected_error_replies",
               "dump_payload_sanitizations",
               "total_net_repl_input_bytes",
               "total_net_repl_output_bytes",
               "instantaneous_input_repl_kbps",
               "instantaneous_output_repl_kbps",
               "concurrent_connections_peak",
               "rdb_saves",
               "rdb_changes_since_last_save",
               "rdb_last_bgsave_time_sec",
               "rdb_current_bgsave_time_sec",
               "rdb_last_cow_size",
               "rdb_last_load_keys_expired",
               "rdb_last_load_keys_loaded",
               "aof_enabled",
               "aof_rewrite_in_progress",
               "aof_rewrite_scheduled",
               "aof_last_rewrite_time_sec",
               "aof_current_rewrite_time_sec",

               "aof_last_bgrewrite_status",
               "aof_last_write_status",
               "aof_last_cow_size",
               "aof_current_cow_size"])
        check("INFO stats duration_usec after RESETSTAT",
              avg_first, 0)
        # Idle: timeout turns feed the sampler, so after a
        # sleep the average is their handling time -- above
        # 0 and far under the 100 ms wait it excludes.
        # Retry a few sleeps so a starved server under
        # parallel load does not flake the check.
        idle_avg = 0
        idle_avg_ok = False
        for _ in range(5):
            time.sleep(0.35)
            idle_avg = duration_usec()
            if 1 <= idle_avg < 100000:
                idle_avg_ok = True
                break
        check("INFO stats duration_usec idle average",
              idle_avg_ok, True)
        # Sequential PINGs are a cycle each; their average
        # handling time is likewise real processing time,
        # far under the wait.
        check("sequential PINGs for duration_usec",
              [c.cmd("PING") for _ in range(100)],
              ["PONG"] * 100)
        burst_avg = duration_usec()
        check("INFO stats duration_usec under burst",
              1 <= burst_avg < 100000, True)
        _, avg_after_reset = duration_usec_after_reset()
        check("INFO stats duration_usec cleared by RESETSTAT",
              avg_after_reset, 0)
        # INFO stats tracking_total_keys /
        # tracking_total_items: the size of the CLIENT
        # TRACKING table, in Redis's place after
        # instantaneous_eventloop_duration_usec, counted
        # live off the per-connection read tables --
        # distinct keys tracked in the default mode, and
        # the per-connection entries behind them, so a key
        # two connections track is one key and two items,
        # a re-read on one connection adds neither, and a
        # miss records like a hit. BCAST keeps no read
        # table and contributes neither. An invalidated
        # key leaves both totals until re-read, TRACKING
        # OFF and disconnect drop a connection's entries,
        # and CONFIG RESETSTAT leaves the table alone
        # (state, not statistics).
        def tracking_counts():
            f = stats_fields(c.cmd("INFO", "stats"))
            return (f.get("tracking_total_keys"),
                    f.get("tracking_total_items"))

        trstats_raw = c.cmd("INFO", "stats")
        check("INFO stats tracking totals field order",
              [line.split(":")[0]
               for line in trstats_raw.split("\r\n")
               if ":" in line and not line.startswith("#")][-26:],
              ["tracking_total_keys", "tracking_total_items",
               "tracking_total_prefixes",
               "unexpected_error_replies",
               "dump_payload_sanitizations",
               "total_net_repl_input_bytes",
               "total_net_repl_output_bytes",
               "instantaneous_input_repl_kbps",
               "instantaneous_output_repl_kbps",
               "concurrent_connections_peak",
               "rdb_saves",
               "rdb_changes_since_last_save",
               "rdb_last_bgsave_time_sec",
               "rdb_current_bgsave_time_sec",
               "rdb_last_cow_size",
               "rdb_last_load_keys_expired",
               "rdb_last_load_keys_loaded",
               "aof_enabled",
               "aof_rewrite_in_progress",
               "aof_rewrite_scheduled",
               "aof_last_rewrite_time_sec",
               "aof_current_rewrite_time_sec",

               "aof_last_bgrewrite_status",
               "aof_last_write_status",
               "aof_last_cow_size",
               "aof_current_cow_size"])
        check("INFO stats tracking totals start at zero",
              tracking_counts(), ("0", "0"))
        check("SET trstats keys",
              (c.cmd("SET", "trstats:a", "1"),
               c.cmd("SET", "trstats:b", "2")), ("OK", "OK"))
        trstats = Client(PORT)
        check("TRACKING ON for tracking totals",
              trstats.cmd("CLIENT", "TRACKING", "ON"), "OK")
        check("tracked reads for tracking totals",
              (trstats.cmd("GET", "trstats:a"),
               trstats.cmd("GET", "trstats:b"),
               trstats.cmd("GET", "trstats:a"),
               trstats.cmd("GET", "trstats:missing")),
              ("1", "2", "1", None))
        check("INFO stats tracking totals one connection",
              tracking_counts(), ("3", "3"))
        trstats2 = Client(PORT)
        check("TRACKING ON second for tracking totals",
              trstats2.cmd("CLIENT", "TRACKING", "ON"), "OK")
        check("tracked reads second for tracking totals",
              (trstats2.cmd("GET", "trstats:a"),
               trstats2.cmd("GET", "trstats:only2")),
              ("1", None))
        check("INFO stats tracking shared key counts once",
              tracking_counts(), ("4", "5"))
        trstats_bcast = Client(PORT)
        check("TRACKING ON BCAST for tracking totals",
              trstats_bcast.cmd("CLIENT", "TRACKING", "ON",
                                "BCAST", "PREFIX", "trstats:"),
              "OK")
        check("BCAST read for tracking totals",
              trstats_bcast.cmd("GET", "trstats:a"), "1")
        check("INFO stats tracking BCAST adds neither",
              tracking_counts(), ("4", "5"))
        trstats_bcast.close()
        check("CONFIG RESETSTAT leaves tracking totals",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO stats tracking totals survive RESETSTAT",
              tracking_counts(), ("4", "5"))
        check("SET shared tracked key invalidates both",
              c.cmd("SET", "trstats:a", "99"), "OK")
        check("invalidate trstats:a first connection",
              trstats._read_reply(),
              ["invalidate", ["trstats:a"]])
        check("invalidate trstats:a second connection",
              trstats2._read_reply(),
              ["invalidate", ["trstats:a"]])
        check("INFO stats tracking invalidated key leaves",
              tracking_counts(), ("3", "3"))
        check("re-read invalidated key for tracking totals",
              trstats.cmd("GET", "trstats:a"), "99")
        check("INFO stats tracking re-read re-enters",
              tracking_counts(), ("4", "4"))
        check("TRACKING OFF for tracking totals",
              trstats.cmd("CLIENT", "TRACKING", "OFF"), "OK")
        check("INFO stats tracking OFF drops entries",
              tracking_counts(), ("1", "1"))
        trstats.close()
        trstats2.close()
        trstats_gone = None
        deadline = time.time() + 5.0
        while time.time() < deadline:
            trstats_gone = tracking_counts()
            if trstats_gone == ("0", "0"):
                break
            time.sleep(0.01)
        check("INFO stats tracking gone after close",
              trstats_gone, ("0", "0"))
        check("DEL trstats keys cleanup",
              c.cmd("DEL", "trstats:a", "trstats:b"), 2)
        # INFO stats tracking_total_prefixes: the distinct
        # BCAST prefixes, in Redis's place after
        # tracking_total_items, counted live off the
        # per-connection prefix lists -- a prefix two
        # connections broadcast on counts once, a duplicate
        # PREFIX on one connection is deduplicated when
        # TRACKING ON parses it, a BCAST connection with no
        # PREFIX holds the empty prefix (shared the same
        # way), and default-mode tracking contributes none.
        # A prefix survives the invalidations it earns;
        # TRACKING OFF, a re-issued TRACKING ON, and
        # disconnect drop it, and CONFIG RESETSTAT leaves
        # it alone (state, not statistics).
        def tracking_prefixes():
            return stats_fields(c.cmd("INFO", "stats")).get(
                "tracking_total_prefixes")

        check("INFO stats tracking prefixes start at zero",
              tracking_prefixes(), "0")
        trpfx = Client(PORT)
        check("TRACKING ON BCAST for tracking prefixes",
              trpfx.cmd("CLIENT", "TRACKING", "ON", "BCAST",
                        "PREFIX", "trpfx:", "PREFIX", "trpfx:",
                        "PREFIX", "other:"), "OK")
        check("INFO stats tracking prefixes one connection",
              tracking_prefixes(), "2")
        trpfx2 = Client(PORT)
        check("TRACKING ON BCAST second for prefixes",
              trpfx2.cmd("CLIENT", "TRACKING", "ON", "BCAST",
                         "PREFIX", "trpfx:", "PREFIX", "third:"),
              "OK")
        check("INFO stats tracking shared prefix counts once",
              tracking_prefixes(), "3")
        trpfx_default = Client(PORT)
        check("TRACKING ON default for tracking prefixes",
              trpfx_default.cmd("CLIENT", "TRACKING", "ON"),
              "OK")
        check("tracked read for tracking prefixes",
              trpfx_default.cmd("GET", "trpfx:missing"), None)
        check("INFO stats tracking default adds no prefix",
              tracking_prefixes(), "3")
        check("TRACKING OFF default for tracking prefixes",
              trpfx_default.cmd("CLIENT", "TRACKING", "OFF"),
              "OK")
        trpfx_default.close()
        trpfx_all = Client(PORT)
        check("TRACKING ON BCAST no prefix for prefixes",
              trpfx_all.cmd("CLIENT", "TRACKING", "ON", "BCAST"),
              "OK")
        check("INFO stats tracking empty prefix counts",
              tracking_prefixes(), "4")
        trpfx_all2 = Client(PORT)
        check("TRACKING ON BCAST no prefix second",
              trpfx_all2.cmd("CLIENT", "TRACKING", "ON",
                             "BCAST"), "OK")
        check("INFO stats tracking shared empty prefix once",
              tracking_prefixes(), "4")
        check("CONFIG RESETSTAT leaves tracking prefixes",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO stats tracking prefixes survive RESETSTAT",
              tracking_prefixes(), "4")
        check("SET under tracked prefix invalidates",
              c.cmd("SET", "trpfx:a", "1"), "OK")
        check("invalidate trpfx:a first BCAST connection",
              trpfx._read_reply(),
              ["invalidate", ["trpfx:a"]])
        check("invalidate trpfx:a second BCAST connection",
              trpfx2._read_reply(),
              ["invalidate", ["trpfx:a"]])
        check("invalidate trpfx:a empty-prefix connection",
              trpfx_all._read_reply(),
              ["invalidate", ["trpfx:a"]])
        check("invalidate trpfx:a second empty-prefix conn",
              trpfx_all2._read_reply(),
              ["invalidate", ["trpfx:a"]])
        check("INFO stats tracking prefix survives invalidate",
              tracking_prefixes(), "4")
        check("TRACKING OFF for tracking prefixes",
              trpfx.cmd("CLIENT", "TRACKING", "OFF"), "OK")
        check("INFO stats tracking OFF drops its prefixes",
              tracking_prefixes(), "3")
        check("TRACKING ON BCAST again replaces prefixes",
              trpfx2.cmd("CLIENT", "TRACKING", "ON", "BCAST",
                         "PREFIX", "fresh:"), "OK")
        check("INFO stats tracking re-ON replaces prefixes",
              tracking_prefixes(), "2")
        trpfx.close()
        trpfx2.close()
        trpfx_all.close()
        trpfx_all2.close()
        trpfx_gone = None
        deadline = time.time() + 5.0
        while time.time() < deadline:
            trpfx_gone = tracking_prefixes()
            if trpfx_gone == "0":
                break
            time.sleep(0.01)
        check("INFO stats tracking prefixes gone after close",
              trpfx_gone, "0")
        check("DEL trpfx key cleanup",
              c.cmd("DEL", "trpfx:a"), 1)
        # INFO stats dump_payload_sanitizations: client DUMP
        # payloads put through RESTORE's deep whole-payload
        # validation, in Redis's place after
        # unexpected_error_replies. A payload that reaches the
        # strict parse counts whether it is adopted or refused
        # as Bad data format; one refused before the parse --
        # BUSYKEY (checked before the payload is looked at),
        # malformed hex, a wrong checksum, or a RESTORE refused
        # on its arguments -- counts nothing, and DUMP, which
        # only serializes, counts nothing. A queued RESTORE
        # counts at EXEC, and CONFIG RESETSTAT zeroes it. (A
        # RESTORE streamed from a primary is validated the same
        # way and counts nothing on the replica, Redis's
        # sanitize-dump-payload clients default; that boundary
        # is pinned in the replication section below.)
        def sanitizations():
            return stats_fields(c.cmd("INFO", "stats")).get(
                "dump_payload_sanitizations")

        check("CONFIG RESETSTAT for dump sanitizations",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        dps_raw = c.cmd("INFO", "stats")
        check("INFO stats dump sanitizations field order",
              [line.split(":")[0]
               for line in dps_raw.split("\r\n")
               if ":" in line and not line.startswith("#")][-23:],
              ["unexpected_error_replies",
               "dump_payload_sanitizations",
               "total_net_repl_input_bytes",
               "total_net_repl_output_bytes",
               "instantaneous_input_repl_kbps",
               "instantaneous_output_repl_kbps",
               "concurrent_connections_peak",
               "rdb_saves",
               "rdb_changes_since_last_save",
               "rdb_last_bgsave_time_sec",
               "rdb_current_bgsave_time_sec",
               "rdb_last_cow_size",
               "rdb_last_load_keys_expired",
               "rdb_last_load_keys_loaded",
               "aof_enabled",
               "aof_rewrite_in_progress",
               "aof_rewrite_scheduled",
               "aof_last_rewrite_time_sec",
               "aof_current_rewrite_time_sec",

               "aof_last_bgrewrite_status",
               "aof_last_write_status",
               "aof_last_cow_size",
               "aof_current_cow_size"])
        check("INFO stats dump sanitizations start at zero",
              sanitizations(), "0")
        check("SET dps source", c.cmd("SET", "dps:src", "hello"),
              "OK")
        dps_payload = c.cmd("DUMP", "dps:src")
        check("DUMP counts no sanitization", sanitizations(), "0")
        check("RESTORE for dump sanitizations",
              c.cmd("RESTORE", "dps:dst", "0", dps_payload), "OK")
        check("INFO stats dump sanitizations counts restore",
              sanitizations(), "1")
        check("RESTORE busykey for dump sanitizations",
              c.cmd("RESTORE", "dps:dst", "0", dps_payload),
              ("error", "BUSYKEY Target key name already exists."))
        check("RESTORE busykey garbage for dump sanitizations",
              c.cmd("RESTORE", "dps:dst", "0", "garbage"),
              ("error", "BUSYKEY Target key name already exists."))
        dps_tampered = (dps_payload[:4] +
                        ("0" if dps_payload[4] != "0" else "1") +
                        dps_payload[5:])
        check("RESTORE tampered for dump sanitizations",
              c.cmd("RESTORE", "dps:dst", "0", dps_tampered,
                    "REPLACE"),
              ("error",
               "ERR DUMP payload version or checksum are wrong"))
        check("RESTORE garbage for dump sanitizations",
              c.cmd("RESTORE", "dps:bad", "0", "nothex!!"),
              ("error", "ERR Bad data format"))
        check("RESTORE negative ttl for dump sanitizations",
              c.cmd("RESTORE", "dps:bad", "-1", dps_payload),
              ("error", "ERR Invalid TTL value, must be >= 0"))
        check("RESTORE unknown option for dump sanitizations",
              c.cmd("RESTORE", "dps:bad", "0", dps_payload,
                    "BOGUS"),
              ("error", "ERR syntax error"))
        check("INFO stats dump sanitizations refusals add none",
              sanitizations(), "1")
        # A payload with a valid version and CRC64 trailer whose
        # value does not parse (here: a type byte no value has)
        # reaches the deep parse and counts, refused or not.
        dps_crc_table = []
        for _i in range(256):
            _crc = _i
            for _ in range(8):
                _crc = ((_crc >> 1) ^ 0xad93d23594c935a9
                        if _crc & 1 else _crc >> 1)
            dps_crc_table.append(_crc)
        dps_body = b"\xff\x01\x00"
        dps_sum = 0
        for _b in dps_body:
            dps_sum = (dps_crc_table[(dps_sum ^ _b) & 0xff]
                       ^ (dps_sum >> 8))
        dps_forged = (dps_body
                      + dps_sum.to_bytes(8, "little")).hex()
        check("RESTORE forged bad type for dump sanitizations",
              c.cmd("RESTORE", "dps:bad", "0", dps_forged),
              ("error", "ERR Bad data format"))
        check("INFO stats dump sanitizations counts bad parse",
              sanitizations(), "2")
        check("MULTI for dump sanitizations", c.cmd("MULTI"), "OK")
        check("RESTORE queued for dump sanitizations",
              c.cmd("RESTORE", "dps:tx", "0", dps_payload),
              "QUEUED")
        dps_other = Client(PORT)
        check("queued RESTORE counts no sanitization yet",
              stats_fields(dps_other.cmd("INFO", "stats")).get(
                  "dump_payload_sanitizations"), "2")
        dps_other.close()
        check("EXEC for dump sanitizations", c.cmd("EXEC"), ["OK"])
        check("INFO stats dump sanitizations counts at EXEC",
              sanitizations(), "3")
        check("CONFIG RESETSTAT zeroes dump sanitizations",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO stats dump sanitizations zeroed",
              sanitizations(), "0")
        check("DEL dps keys cleanup",
              c.cmd("DEL", "dps:src", "dps:dst", "dps:tx"), 3)
        # INFO clients: connected_clients /
        # client_recent_max_input_buffer /
        # client_recent_max_output_buffer / blocked_clients /
        # tracking_clients / watching_clients /
        # total_watching_keys / total_blocking_keys /
        # total_blocking_keys_on_nokey /
        # clients_in_timeout_table counted live off
        # the connection table
        # (normal clients only; the
        # replica/link exclusions have no counterpart on this
        # standalone server). Poll first until the closed second
        # connection above is reaped, so the counts are exact.
        def clients_fields(raw):
            fields = {}
            for line in raw.split("\r\n"):
                if ":" in line and not line.startswith("#"):
                    k, v = line.split(":", 1)
                    fields[k] = v
            return fields

        def wait_clients(want, timeout=5.0):
            deadline = time.time() + timeout
            got = None
            while time.time() < deadline:
                got = clients_fields(c.cmd("INFO", "clients"))
                if (got.get("connected_clients"),
                        got.get("client_recent_max_input_buffer"),
                        got.get("client_recent_max_output_buffer"),
                        got.get("blocked_clients"),
                        got.get("tracking_clients"),
                        got.get("watching_clients"),
                        got.get("total_watching_keys"),
                        got.get("total_blocking_keys"),
                        got.get("total_blocking_keys_on_nokey"),
                        got.get("clients_in_timeout_table")) == want:
                    return got
                time.sleep(0.01)
            return got

        check("INFO clients settles to this connection",
              wait_clients(("1", "0", "0", "0", "0", "0", "0", "0", "0", "0")),
              {"connected_clients": "1",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        clients_raw = c.cmd("INFO", "CLIENTS")
        check("INFO clients section only",
              info_sections(clients_raw), ["Clients"])
        check("INFO clients canonical order",
              info_sections(c.cmd("INFO", "keyspace", "clients",
                                  "server")),
              ["Server", "Clients", "Keyspace"])
        extra = Client(PORT)
        check("PING on extra connection for INFO clients",
              extra.cmd("PING"), "PONG")
        check("INFO clients counts extra connection",
              clients_fields(c.cmd("INFO", "clients")),
              {"connected_clients": "2",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        blocked_result = {}
        blocker = Client(PORT)

        def run_blocker():
            blocked_result["r"] = blocker.cmd(
                "BLPOP", "info-clients:empty", "0")

        blocker_thread = threading.Thread(target=run_blocker)
        blocker_thread.start()
        check("INFO clients counts blocked connection",
              wait_clients(("3", "0", "0", "1", "0", "0", "0", "1", "1", "0")),
              {"connected_clients": "3",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "1",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "1",
               "total_blocking_keys_on_nokey": "1", "clients_in_timeout_table": "0"})
        check("RPUSH wakes INFO clients blocker",
              c.cmd("RPUSH", "info-clients:empty", "v"), 1)
        blocker_thread.join(timeout=5)
        check("INFO clients blocker reply",
              blocked_result.get("r"), ["info-clients:empty", "v"])
        check("INFO clients unblocked after wake",
              wait_clients(("3", "0", "0", "0", "0", "0", "0", "0", "0", "0")),
              {"connected_clients": "3",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        blocker.close()
        extra.close()
        check("INFO clients back to this connection",
              wait_clients(("1", "0", "0", "0", "0", "0", "0", "0", "0", "0")),
              {"connected_clients": "1",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        # tracking_clients: the subset with CLIENT TRACKING on, any
        # mode. Re-issuing TRACKING ON replaces the options and
        # must not double-count the connection; OFF and closing
        # the connection drop it back out.
        tracker = Client(PORT)
        check("TRACKING ON for INFO clients",
              tracker.cmd("CLIENT", "TRACKING", "ON"), "OK")
        check("INFO clients counts tracking connection",
              clients_fields(c.cmd("INFO", "clients")),
              {"connected_clients": "2",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "1", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        check("TRACKING ON BCAST re-issue for INFO clients",
              tracker.cmd("CLIENT", "TRACKING", "ON", "BCAST",
                          "PREFIX", "info-clients:"), "OK")
        check("INFO clients re-issued tracking counts once",
              clients_fields(c.cmd("INFO", "clients"))
              .get("tracking_clients"), "1")
        tracker2 = Client(PORT)
        check("TRACKING ON OPTIN second connection",
              tracker2.cmd("CLIENT", "TRACKING", "ON", "OPTIN"), "OK")
        check("INFO clients counts both tracking connections",
              wait_clients(("3", "0", "0", "0", "2", "0", "0", "0", "0", "0")),
              {"connected_clients": "3",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "2", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        check("CONFIG RESETSTAT leaves tracking_clients",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO clients tracking survives RESETSTAT",
              clients_fields(c.cmd("INFO", "clients"))
              .get("tracking_clients"), "2")
        check("TRACKING OFF for INFO clients",
              tracker.cmd("CLIENT", "TRACKING", "OFF"), "OK")
        check("INFO clients tracking drops after OFF",
              clients_fields(c.cmd("INFO", "clients"))
              .get("tracking_clients"), "1")
        tracker.close()
        tracker2.close()
        check("INFO clients tracking gone after close",
              wait_clients(("1", "0", "0", "0", "0", "0", "0", "0", "0", "0")),
              {"connected_clients": "1",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        # watching_clients: the subset with a live WATCH (a
        # non-empty watch set, however many keys it holds).
        # Re-watching counts the connection once; UNWATCH, EXEC
        # and DISCARD clear it, RESETSTAT leaves it, and closing
        # a watching connection drops it.
        watcher = Client(PORT)
        watcher2 = Client(PORT)
        check("WATCH for INFO clients",
              watcher.cmd("WATCH", "info-clients:w1"), "OK")
        check("INFO clients counts watching connection",
              clients_fields(c.cmd("INFO", "clients")),
              {"connected_clients": "3",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "1",
               "total_watching_keys": "1",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        check("re-WATCH same and another key for INFO clients",
              watcher.cmd("WATCH", "info-clients:w1",
                          "info-clients:w2"), "OK")
        check("INFO clients re-watch counts once",
              clients_fields(c.cmd("INFO", "clients"))
              .get("watching_clients"), "1")
        check("INFO clients total_watching_keys after re-watch",
              clients_fields(c.cmd("INFO", "clients"))
              .get("total_watching_keys"), "2")
        check("WATCH second connection for INFO clients",
              watcher2.cmd("WATCH", "info-clients:w1"), "OK")
        check("INFO clients counts both watching connections",
              wait_clients(("3", "0", "0", "0", "0", "2", "3", "0", "0", "0")),
              {"connected_clients": "3",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "2",
               "total_watching_keys": "3",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        check("CONFIG RESETSTAT leaves watching_clients",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO clients watching survives RESETSTAT",
              clients_fields(c.cmd("INFO", "clients"))
              .get("watching_clients"), "2")
        check("INFO clients total_watching_keys survives RESETSTAT",
              clients_fields(c.cmd("INFO", "clients"))
              .get("total_watching_keys"), "3")
        check("UNWATCH for INFO clients",
              watcher.cmd("UNWATCH"), "OK")
        check("INFO clients watching drops after UNWATCH",
              clients_fields(c.cmd("INFO", "clients"))
              .get("watching_clients"), "1")
        check("INFO clients total_watching_keys drops after UNWATCH",
              clients_fields(c.cmd("INFO", "clients"))
              .get("total_watching_keys"), "1")
        check("MULTI on watching connection",
              watcher2.cmd("MULTI"), "OK")
        check("INFO clients watching stands inside MULTI",
              clients_fields(c.cmd("INFO", "clients"))
              .get("watching_clients"), "1")
        check("PING queued on watching connection",
              watcher2.cmd("PING"), "QUEUED")
        check("EXEC on watching connection",
              watcher2.cmd("EXEC"), ["PONG"])
        check("INFO clients watching cleared by EXEC",
              clients_fields(c.cmd("INFO", "clients"))
              .get("watching_clients"), "0")
        check("INFO clients total_watching_keys cleared by EXEC",
              clients_fields(c.cmd("INFO", "clients"))
              .get("total_watching_keys"), "0")
        check("WATCH again for INFO clients DISCARD",
              watcher.cmd("WATCH", "info-clients:w1"), "OK")
        check("WATCH again second connection for DISCARD",
              watcher2.cmd("WATCH", "info-clients:w2"), "OK")
        check("INFO clients both watching again",
              clients_fields(c.cmd("INFO", "clients"))
              .get("watching_clients"), "2")
        check("INFO clients total_watching_keys both again",
              clients_fields(c.cmd("INFO", "clients"))
              .get("total_watching_keys"), "2")
        check("MULTI before DISCARD for INFO clients",
              watcher.cmd("MULTI"), "OK")
        check("DISCARD for INFO clients",
              watcher.cmd("DISCARD"), "OK")
        check("INFO clients watching cleared by DISCARD",
              clients_fields(c.cmd("INFO", "clients"))
              .get("watching_clients"), "1")
        check("INFO clients total_watching_keys cleared by DISCARD",
              clients_fields(c.cmd("INFO", "clients"))
              .get("total_watching_keys"), "1")
        watcher.close()
        watcher2.close()
        check("INFO clients watching gone after close",
              wait_clients(("1", "0", "0", "0", "0", "0", "0", "0", "0", "0")),
              {"connected_clients": "1",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        # total_blocking_keys: the sum of the key counts of the
        # parked blocking commands, and
        # total_blocking_keys_on_nokey the subset of those
        # parked keys that do not exist when INFO runs (the
        # XREADGROUP key below exists via MKSTREAM, so it is in
        # the first total but not the second). The same key
        # waited on by two connections counts twice in both;
        # wake, RESETSTAT, and close behave as for the other
        # Clients fields. All three park kinds count: blocking
        # pops, XREAD BLOCK, and XREADGROUP BLOCK.
        check("DEL INFO clients blocking keys",
              c.cmd("DEL", "info-clients:b1", "info-clients:b2",
                    "info-clients:xs1", "info-clients:xs2",
                    "info-clients:xg"), 0)
        blocking_results = {}
        blocker = Client(PORT)
        blocker2 = Client(PORT)

        def run_blocker2():
            blocking_results["b2"] = blocker2.cmd(
                "BLPOP", "info-clients:b1", "0")

        def run_blocker():
            blocking_results["b1"] = blocker.cmd(
                "BLPOP", "info-clients:b1", "info-clients:b2", "0")

        blocker_thread = threading.Thread(target=run_blocker)
        blocker_thread.start()
        check("INFO clients total_blocking_keys two-key BLPOP",
              wait_clients(("3", "0", "0", "1", "0", "0", "0", "2", "2", "0")),
              {"connected_clients": "3",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "1",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "2",
               "total_blocking_keys_on_nokey": "2", "clients_in_timeout_table": "0"})
        blocker2_thread = threading.Thread(target=run_blocker2)
        blocker2_thread.start()
        check("INFO clients total_blocking_keys same key twice",
              wait_clients(("3", "0", "0", "2", "0", "0", "0", "3", "3", "0"))
              .get("total_blocking_keys"), "3")
        check("CONFIG RESETSTAT leaves total_blocking_keys",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO clients total_blocking_keys survives RESETSTAT",
              clients_fields(c.cmd("INFO", "clients"))
              .get("total_blocking_keys"), "3")
        check("INFO clients on_nokey survives RESETSTAT",
              clients_fields(c.cmd("INFO", "clients"))
              .get("total_blocking_keys_on_nokey"), "3")
        check("RPUSH wakes first INFO clients blocker",
              c.cmd("RPUSH", "info-clients:b1", "v"), 1)
        blocker_thread.join(timeout=5)
        check("INFO clients two-key blocker reply",
              blocking_results.get("b1"), ["info-clients:b1", "v"])
        check("INFO clients total_blocking_keys drops after wake",
              wait_clients(("3", "0", "0", "1", "0", "0", "0", "1", "1", "0"))
              .get("total_blocking_keys"), "1")
        check("RPUSH wakes second INFO clients blocker",
              c.cmd("RPUSH", "info-clients:b1", "w"), 1)
        blocker2_thread.join(timeout=5)
        check("INFO clients second blocker reply",
              blocking_results.get("b2"), ["info-clients:b1", "w"])
        blocker.close()
        blocker2.close()
        check("INFO clients total_blocking_keys gone after close",
              wait_clients(("1", "0", "0", "0", "0", "0", "0", "0", "0", "0"))
              .get("total_blocking_keys"), "0")
        check("XGROUP CREATE for INFO clients blocking",
              c.cmd("XGROUP", "CREATE", "info-clients:xg", "g",
                    "$", "MKSTREAM"), "OK")
        xblocker = Client(PORT)
        xgblocker = Client(PORT)

        def run_xblocker():
            blocking_results["x"] = xblocker.cmd(
                "XREAD", "BLOCK", "0", "STREAMS",
                "info-clients:xs1", "info-clients:xs2", "$", "$")

        def run_xgblocker():
            blocking_results["xg"] = xgblocker.cmd(
                "XREADGROUP", "GROUP", "g", "consumer", "BLOCK",
                "0", "STREAMS", "info-clients:xg", ">")

        xblocker_thread = threading.Thread(target=run_xblocker)
        xblocker_thread.start()
        check("INFO clients total_blocking_keys XREAD two streams",
              wait_clients(("3", "0", "0", "1", "0", "0", "0", "2", "2", "0"))
              .get("total_blocking_keys"), "2")
        xgblocker_thread = threading.Thread(target=run_xgblocker)
        xgblocker_thread.start()
        check("INFO clients total_blocking_keys XREADGROUP adds one",
              wait_clients(("3", "0", "0", "2", "0", "0", "0", "3", "2", "0"))
              .get("total_blocking_keys"), "3")
        check("INFO clients on_nokey skips existing XREADGROUP key",
              clients_fields(c.cmd("INFO", "clients"))
              .get("total_blocking_keys_on_nokey"), "2")
        check("XADD wakes INFO clients XREAD blocker",
              c.cmd("XADD", "info-clients:xs1", "*", "f", "v")
              is not None, True)
        xblocker_thread.join(timeout=5)
        check("INFO clients XREAD blocker woke",
              blocking_results.get("x") is not None, True)
        check("INFO clients total_blocking_keys XREADGROUP remains",
              wait_clients(("3", "0", "0", "1", "0", "0", "0", "1", "0", "0"))
              .get("total_blocking_keys"), "1")
        check("XADD wakes INFO clients XREADGROUP blocker",
              c.cmd("XADD", "info-clients:xg", "*", "f", "v")
              is not None, True)
        xgblocker_thread.join(timeout=5)
        check("INFO clients XREADGROUP blocker woke",
              blocking_results.get("xg") is not None, True)
        xblocker.close()
        xgblocker.close()
        check("INFO clients blocking gone after stream close",
              wait_clients(("1", "0", "0", "0", "0", "0", "0", "0", "0", "0")),
              {"connected_clients": "1",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        check("DEL INFO clients blocking keys cleanup",
              c.cmd("DEL", "info-clients:b1", "info-clients:b2",
                    "info-clients:xs1", "info-clients:xs2",
                    "info-clients:xg"), 2)
        # total_blocking_keys_on_nokey is judged live, not at
        # park time: creating the waited-on key (as a string,
        # which a parked BLPOP skips on retry) drops it out of
        # the on_nokey count while total_blocking_keys stands,
        # and deleting it puts it back. The peek behind it
        # counts no keyspace hit/miss of its own.
        check("DEL INFO clients on_nokey key",
              c.cmd("DEL", "info-clients:nk"), 0)
        nkblocker = Client(PORT)

        def run_nkblocker():
            blocking_results["nk"] = nkblocker.cmd(
                "BLPOP", "info-clients:nk", "0")

        nkblocker_thread = threading.Thread(target=run_nkblocker)
        nkblocker_thread.start()
        check("INFO clients on_nokey one missing BLPOP key",
              wait_clients(("2", "0", "0", "1", "0", "0", "0", "1", "1", "0")),
              {"connected_clients": "2",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "1",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "1",
               "total_blocking_keys_on_nokey": "1", "clients_in_timeout_table": "0"})
        ks_before = clients_fields(c.cmd("INFO", "keyspace"))
        c.cmd("INFO", "clients")
        ks_after = clients_fields(c.cmd("INFO", "keyspace"))
        check("INFO clients on_nokey peek counts no lookup",
              (ks_after.get("keyspace_hits"),
               ks_after.get("keyspace_misses")),
              (ks_before.get("keyspace_hits"),
               ks_before.get("keyspace_misses")))
        check("SET waited-on key wrong type for on_nokey",
              c.cmd("SET", "info-clients:nk", "s"), "OK")
        check("INFO clients on_nokey drops when key created",
              wait_clients(("2", "0", "0", "1", "0", "0", "0", "1", "0", "0")),
              {"connected_clients": "2",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "1",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "1",
               "total_blocking_keys_on_nokey": "0", "clients_in_timeout_table": "0"})
        check("CONFIG RESETSTAT leaves on_nokey created key",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO clients on_nokey created survives RESETSTAT",
              clients_fields(c.cmd("INFO", "clients"))
              .get("total_blocking_keys_on_nokey"), "0")
        check("DEL waited-on key for on_nokey",
              c.cmd("DEL", "info-clients:nk"), 1)
        check("INFO clients on_nokey back when key deleted",
              wait_clients(("2", "0", "0", "1", "0", "0", "0", "1", "1", "0"))
              .get("total_blocking_keys_on_nokey"), "1")
        check("RPUSH wakes on_nokey blocker",
              c.cmd("RPUSH", "info-clients:nk", "v"), 1)
        nkblocker_thread.join(timeout=5)
        check("INFO clients on_nokey blocker reply",
              blocking_results.get("nk"), ["info-clients:nk", "v"])
        nkblocker.close()
        check("INFO clients on_nokey gone after close",
              wait_clients(("1", "0", "0", "0", "0", "0", "0", "0", "0", "0"))
              .get("total_blocking_keys_on_nokey"), "0")
        check("DEL INFO clients on_nokey key cleanup",
              c.cmd("DEL", "info-clients:nk"), 0)
        # clients_in_timeout_table: the subset of blocked
        # clients whose parked command carries a deadline.
        # Every blocker above waited forever (timeout/BLOCK
        # 0), so the field read 0 in every exact dict; a
        # non-zero timeout/BLOCK puts the client in the
        # table until it wakes, times out, or closes, and
        # RESETSTAT leaves it alone. All three park kinds
        # count: blocking pops, XREAD BLOCK, XREADGROUP
        # BLOCK.
        check("DEL INFO clients timeout-table keys",
              c.cmd("DEL", "info-clients:tt", "info-clients:tt2",
                    "info-clients:tt3", "info-clients:xt",
                    "info-clients:tg"), 0)
        ttblocker = Client(PORT)
        ttblocker2 = Client(PORT)

        def run_ttblocker():
            blocking_results["tt"] = ttblocker.cmd(
                "BLPOP", "info-clients:tt", "60")

        def run_ttblocker2():
            blocking_results["tt2"] = ttblocker2.cmd(
                "BLPOP", "info-clients:tt2", "0")

        tt_thread = threading.Thread(target=run_ttblocker)
        tt_thread.start()
        check("INFO clients timed BLPOP in timeout table",
              wait_clients(("3", "0", "0", "1", "0", "0", "0", "1", "1",
                            "1")),
              {"connected_clients": "3",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "1",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "1",
               "total_blocking_keys_on_nokey": "1",
               "clients_in_timeout_table": "1"})
        tt2_thread = threading.Thread(target=run_ttblocker2)
        tt2_thread.start()
        check("INFO clients forever BLPOP not in timeout table",
              wait_clients(("3", "0", "0", "2", "0", "0", "0", "2", "2",
                            "1")).get("clients_in_timeout_table"),
              "1")
        check("CONFIG RESETSTAT leaves clients_in_timeout_table",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO clients timeout table survives RESETSTAT",
              clients_fields(c.cmd("INFO", "clients"))
              .get("clients_in_timeout_table"), "1")
        check("RPUSH wakes timed INFO clients blocker",
              c.cmd("RPUSH", "info-clients:tt", "v"), 1)
        tt_thread.join(timeout=5)
        check("INFO clients timed blocker reply",
              blocking_results.get("tt"), ["info-clients:tt", "v"])
        check("INFO clients timeout table drops after wake",
              wait_clients(("3", "0", "0", "1", "0", "0", "0", "1", "1",
                            "0")).get("clients_in_timeout_table"),
              "0")
        check("RPUSH wakes forever INFO clients blocker",
              c.cmd("RPUSH", "info-clients:tt2", "w"), 1)
        tt2_thread.join(timeout=5)
        check("INFO clients forever blocker reply",
              blocking_results.get("tt2"),
              ["info-clients:tt2", "w"])
        # A deadline that actually passes drops the entry
        # with the park, answering the nil array.
        def run_ttblocker3():
            blocking_results["tt3"] = ttblocker.cmd(
                "BLPOP", "info-clients:tt3", "1")

        tt3_thread = threading.Thread(target=run_ttblocker3)
        tt3_thread.start()
        check("INFO clients short BLPOP in timeout table",
              wait_clients(("3", "0", "0", "1", "0", "0", "0", "1", "1",
                            "1")).get("clients_in_timeout_table"),
              "1")
        tt3_thread.join(timeout=5)
        check("INFO clients short blocker timed out",
              blocking_results.get("tt3"), None)
        check("INFO clients timeout table drops after timeout",
              wait_clients(("3", "0", "0", "0", "0", "0", "0", "0", "0",
                            "0")).get("clients_in_timeout_table"),
              "0")
        ttblocker.close()
        ttblocker2.close()
        check("XGROUP CREATE for INFO clients timeout table",
              c.cmd("XGROUP", "CREATE", "info-clients:tg", "g",
                    "$", "MKSTREAM"), "OK")
        xtblocker = Client(PORT)
        xgtblocker = Client(PORT)

        def run_xtblocker():
            blocking_results["xt"] = xtblocker.cmd(
                "XREAD", "BLOCK", "60000", "STREAMS",
                "info-clients:xt", "$")

        def run_xgtblocker():
            blocking_results["xgt"] = xgtblocker.cmd(
                "XREADGROUP", "GROUP", "g", "consumer", "BLOCK",
                "60000", "STREAMS", "info-clients:tg", ">")

        xt_thread = threading.Thread(target=run_xtblocker)
        xt_thread.start()
        check("INFO clients timed XREAD in timeout table",
              wait_clients(("3", "0", "0", "1", "0", "0", "0", "1", "1",
                            "1")).get("clients_in_timeout_table"),
              "1")
        xgt_thread = threading.Thread(target=run_xgtblocker)
        xgt_thread.start()
        check("INFO clients timed XREADGROUP adds to table",
              wait_clients(("3", "0", "0", "2", "0", "0", "0", "2", "1",
                            "2")).get("clients_in_timeout_table"),
              "2")
        check("XADD wakes timed XREAD blocker",
              c.cmd("XADD", "info-clients:xt", "*", "f", "v")
              is not None, True)
        xt_thread.join(timeout=5)
        check("INFO clients timed XREAD blocker woke",
              blocking_results.get("xt") is not None, True)
        check("INFO clients timeout table XREADGROUP remains",
              wait_clients(("3", "0", "0", "1", "0", "0", "0", "1", "0",
                            "1")).get("clients_in_timeout_table"),
              "1")
        check("XADD wakes timed XREADGROUP blocker",
              c.cmd("XADD", "info-clients:tg", "*", "f", "v")
              is not None, True)
        xgt_thread.join(timeout=5)
        check("INFO clients timed XREADGROUP blocker woke",
              blocking_results.get("xgt") is not None, True)
        xtblocker.close()
        xgtblocker.close()
        check("INFO clients timeout table gone after close",
              wait_clients(("1", "0", "0", "0", "0", "0", "0", "0", "0",
                            "0")),
              {"connected_clients": "1",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0",
               "clients_in_timeout_table": "0"})
        check("DEL INFO clients timeout-table keys cleanup",
              c.cmd("DEL", "info-clients:tt", "info-clients:tt2",
                    "info-clients:tt3", "info-clients:xt",
                    "info-clients:tg"), 2)
        # client_recent_max_input_buffer: the biggest pending
        # input buffer among the counted clients (the qbuf
        # CLIENT INFO/LIST reports per connection). The INFO
        # request itself is already consumed, so the field
        # read 0 in every exact dict above; a partial command
        # still arriving is pending and raises it, a smaller
        # partial does not lower it, RESETSTAT leaves it,
        # completing the command drains it back to the next
        # biggest, and closing a connection drops its buffer.
        partial = Client(PORT)
        partial_payload = (b"*2\r\n$3\r\nGET\r\n$100\r\n"
                           + b"x" * 50)
        partial.s.sendall(partial_payload)
        check("INFO clients max input buffer partial command",
              wait_clients(("2", str(len(partial_payload)), "0",
                            "0", "0", "0", "0", "0", "0", "0")),
              {"connected_clients": "2",
               "client_recent_max_input_buffer":
                   str(len(partial_payload)),
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0",
               "clients_in_timeout_table": "0"})
        check("CLIENT LIST qbuf matches max input buffer",
              f"qbuf={len(partial_payload)} " in
              c.cmd("CLIENT", "LIST"), True)
        check("CLIENT INFO qbuf excludes own request",
              "qbuf=0 " in c.cmd("CLIENT", "INFO"), True)
        partial2 = Client(PORT)
        partial2_payload = b"*2\r\n$3\r\nGET\r\n$10\r\nabc"
        partial2.s.sendall(partial2_payload)
        check("INFO clients smaller partial does not lower max",
              wait_clients(("3", str(len(partial_payload)), "0",
                            "0", "0", "0", "0", "0", "0", "0"))
              .get("client_recent_max_input_buffer"),
              str(len(partial_payload)))
        check("CONFIG RESETSTAT leaves max input buffer",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO clients max input survives RESETSTAT",
              clients_fields(c.cmd("INFO", "clients"))
              .get("client_recent_max_input_buffer"),
              str(len(partial_payload)))
        partial.s.sendall(b"x" * 50 + b"\r\n")
        check("partial GET completes for max input buffer",
              partial._read_reply(), None)
        check("INFO clients max input drops to smaller partial",
              wait_clients(("3", str(len(partial2_payload)), "0",
                            "0", "0", "0", "0", "0", "0", "0"))
              .get("client_recent_max_input_buffer"),
              str(len(partial2_payload)))
        partial2.close()
        check("INFO clients max input gone after smaller closes",
              wait_clients(("2", "0", "0", "0", "0", "0", "0", "0",
                            "0", "0"))
              .get("client_recent_max_input_buffer"), "0")
        # Bytes pipelined behind the INFO request itself are
        # pending and count; the request does not.
        behind = b"*1\r\n$4\r\nPIN"
        c.s.sendall(b"*2\r\n$4\r\nINFO\r\n$7\r\nclients\r\n"
                    + behind)
        check("INFO clients counts input pipelined behind it",
              clients_fields(c._read_reply())
              .get("client_recent_max_input_buffer"),
              str(len(behind)))
        c.s.sendall(b"G\r\n")
        check("pipelined PING completes behind INFO clients",
              c._read_reply(), "PONG")
        partial.close()
        check("INFO clients max input gone after close",
              wait_clients(("1", "0", "0", "0", "0", "0", "0", "0",
                            "0", "0")),
              {"connected_clients": "1",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0",
               "clients_in_timeout_table": "0"})
        # client_recent_max_output_buffer: the biggest pending
        # output buffer among the counted clients (the obl
        # CLIENT INFO/LIST reports per connection). The INFO
        # reply itself is not yet queued when INFO runs, so the
        # field read 0 in every exact dict above; a reply to a
        # command pipelined ahead of INFO in the same batch is
        # still sitting in the output buffer and counts at its
        # exact byte size, and a slow reader's undelivered
        # replies raise it from another connection until it
        # closes. RESETSTAT leaves it (state, not a statistic).
        big_value = "y" * 60000
        check("SET big value for max output buffer",
              c.cmd("SET", "info-clients:big", big_value), "OK")
        get_cmd = b"*2\r\n$3\r\nGET\r\n$16\r\ninfo-clients:big\r\n"
        info_cmd = b"*2\r\n$4\r\nINFO\r\n$7\r\nclients\r\n"
        c.s.sendall(get_cmd + info_cmd)
        check("pipelined GET ahead of INFO clients",
              c._read_reply(), big_value)
        check("INFO clients counts output pipelined ahead of it",
              clients_fields(c._read_reply())
              .get("client_recent_max_output_buffer"),
              str(len(big_value) + len(b"$60000\r\n") + 2))
        check("CLIENT INFO obl excludes own reply",
              "obl=0 " in c.cmd("CLIENT", "INFO"), True)
        c.s.sendall(b"*1\r\n$4\r\nPING\r\n" + info_cmd)
        check("pipelined PING ahead of INFO clients",
              c._read_reply(), "PONG")
        check("INFO clients smaller pipelined output exact",
              clients_fields(c._read_reply())
              .get("client_recent_max_output_buffer"),
              str(len(b"+PONG\r\n")))
        # A reader that never reads: 200 pipelined GETs of the
        # big value compose far more reply bytes than the
        # socket buffers take, so the rest stays pending in
        # that connection's output buffer, visible from here.
        slow = Client(PORT)
        slow.s.sendall(get_cmd * 200)
        max_output = 0
        deadline = time.time() + 5
        while time.time() < deadline:
            fields = clients_fields(c.cmd("INFO", "clients"))
            max_output = int(
                fields.get("client_recent_max_output_buffer", "0"))
            if fields.get("connected_clients") == "2" \
                    and max_output > 0:
                break
            time.sleep(0.01)
        check("INFO clients max output from slow reader",
              max_output > 0, True)
        # The same pending bytes are that connection's obl in
        # CLIENT LIST (bounded by the INFO reads either side of
        # it, since the buffer only drains).
        list_obl = max(
            int(field.split("=", 1)[1])
            for line in c.cmd("CLIENT", "LIST").splitlines()
            for field in line.split(" ")
            if field.startswith("obl="))
        after = int(clients_fields(c.cmd("INFO", "clients"))
                    .get("client_recent_max_output_buffer", "0"))
        check("CLIENT LIST obl matches max output buffer",
              max_output >= list_obl >= after > 0, True)
        check("CONFIG RESETSTAT leaves max output buffer",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO clients max output survives RESETSTAT",
              int(clients_fields(c.cmd("INFO", "clients"))
                  .get("client_recent_max_output_buffer", "0")) > 0,
              True)
        slow.close()
        check("INFO clients max output gone after close",
              wait_clients(("1", "0", "0", "0", "0", "0", "0", "0",
                            "0", "0")),
              {"connected_clients": "1",
               "client_recent_max_input_buffer": "0",
               "client_recent_max_output_buffer": "0",
               "blocked_clients": "0",
               "tracking_clients": "0", "watching_clients": "0",
               "total_watching_keys": "0",
               "total_blocking_keys": "0",
               "total_blocking_keys_on_nokey": "0",
               "clients_in_timeout_table": "0"})
        check("DEL INFO clients big value cleanup",
              c.cmd("DEL", "info-clients:big"), 1)
        # INFO commandstats: one cmdstat_<command> line per command
        # with recorded calls, Redis's shape. Calls/usec are
        # recorded for every dispatched command whether or not
        # latency-tracking is on (that gates only the histogram
        # buckets), the recorder runs after dispatch (so this INFO
        # is not in its own reply), and CONFIG RESETSTAT restarts
        # CONFIG's own line at the reset call.
        def cmdstats(raw):
            stats = {}
            for line in raw.split("\r\n"):
                if line.startswith("cmdstat_"):
                    name, rest = line[len("cmdstat_"):].split(":", 1)
                    stats[name] = dict(
                        kv.split("=", 1) for kv in rest.split(","))
            return stats
        check("CONFIG RESETSTAT for commandstats",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        c.cmd("PING")
        c.cmd("PING")
        c.cmd("PING")
        check("SET for commandstats", c.cmd("SET", "cs:k", "v"), "OK")
        cs_raw = c.cmd("INFO", "commandstats")
        cs = cmdstats(cs_raw)
        check("INFO commandstats section only",
              info_sections(cs_raw), ["Commandstats"])
        check("INFO commandstats exact calls",
              {k: v["calls"] for k, v in cs.items()},
              {"ping": "3", "set": "1", "config": "1"})
        check("INFO commandstats usec shape",
              all(int(v["usec"]) >= 0 and
                  abs(float(v["usec_per_call"]) -
                      int(v["usec"]) / int(v["calls"])) < 0.01
                  for v in cs.values()), True)
        check("INFO commandstats rejected_calls zero on success",
              {k: v["rejected_calls"] for k, v in cs.items()},
              {"ping": "0", "set": "0", "config": "0"})
        check("INFO commandstats failed_calls zero on success",
              {k: v["failed_calls"] for k, v in cs.items()},
              {"ping": "0", "set": "0", "config": "0"})
        # The INFO above recorded itself after answering.
        check("INFO commandstats counts prior INFO",
              cmdstats(c.cmd("INFO", "COMMANDSTATS"))["info"]["calls"],
              "1")
        check("INFO commandstats canonical order",
              info_sections(c.cmd("INFO", "commandstats", "server")),
              ["Server", "Commandstats"])
        check("INFO server has no cmdstat lines",
              "cmdstat_" in c.cmd("INFO", "server"), False)
        # latency-tracking off stops the histogram, not commandstats.
        check("CONFIG SET latency-tracking no for commandstats",
              c.cmd("CONFIG", "SET", "latency-tracking", "no"), "OK")
        ping_hist_calls = histogram("ping")["ping"][1]
        c.cmd("PING")
        check("INFO commandstats counts with tracking off",
              cmdstats(c.cmd("INFO", "commandstats"))["ping"]["calls"],
              "4")
        check("LATENCY HISTOGRAM still gated by tracking",
              histogram("ping")["ping"][1], ping_hist_calls)
        check("CONFIG SET latency-tracking yes after commandstats",
              c.cmd("CONFIG", "SET", "latency-tracking", "yes"), "OK")
        check("DEL cs:k", c.cmd("DEL", "cs:k"), 1)
        # INFO errorstats: one errorstat_<code>:count=<n> line per
        # wire error code, counted at the same dispatch point as
        # commandstats -- a queued command at EXEC, an unknown
        # command under ERR (its reply's code, though it has no
        # commandstats line), successes never -- in code order,
        # zeroed by CONFIG RESETSTAT.
        def errorstats(raw):
            stats = {}
            for line in raw.split("\r\n"):
                if line.startswith("errorstat_"):
                    code, rest = line[len("errorstat_"):].split(":", 1)
                    stats[code] = rest
            return stats
        check("CONFIG RESETSTAT for errorstats",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        es_raw = c.cmd("INFO", "errorstats")
        check("INFO errorstats section only, empty after reset",
              (info_sections(es_raw), errorstats(es_raw)),
              (["Errorstats"], {}))
        check("SET for errorstats", c.cmd("SET", "es:k", "v"), "OK")
        check("INCR non-integer for errorstats",
              c.cmd("INCR", "es:k"),
              ("error", "ERR value is not an integer or out of range"))
        check("LPUSH wrong type for errorstats",
              c.cmd("LPUSH", "es:k", "x"),
              ("error", "ERR WRONGTYPE Operation against a key "
                        "holding the wrong kind of value"))
        check("GET wrong args for errorstats", c.cmd("GET"),
              ("error", "ERR wrong number of arguments for 'get' "
                        "command"))
        check("unknown command for errorstats",
              c.cmd("NOSUCHCMD"),
              ("error", "ERR unknown command"))
        # A queued error counts at EXEC, as an error element.
        check("MULTI for errorstats", c.cmd("MULTI"), "OK")
        check("queue INCR for errorstats", c.cmd("INCR", "es:k"),
              "QUEUED")
        check("EXEC error element for errorstats", c.cmd("EXEC"),
              [("error",
                "ERR value is not an integer or out of range")])
        # BUSYKEY carries its own wire code, not ERR.
        es_payload = c.cmd("DUMP", "es:k")
        check("RESTORE busykey for errorstats",
              c.cmd("RESTORE", "es:k", "0", es_payload),
              ("error", "BUSYKEY Target key name already exists."))
        es_raw = c.cmd("INFO", "ERRORSTATS")
        check("INFO errorstats exact counts",
              errorstats(es_raw),
              {"BUSYKEY": "count=1", "ERR": "count=5"})
        check("INFO errorstats code order",
              [line.split(":")[0] for line in es_raw.split("\r\n")
               if line.startswith("errorstat_")],
              ["errorstat_BUSYKEY", "errorstat_ERR"])
        # A successful INFO adds nothing; the counts stand.
        check("INFO errorstats success not counted",
              errorstats(c.cmd("INFO", "errorstats")),
              {"BUSYKEY": "count=1", "ERR": "count=5"})
        check("INFO errorstats canonical order",
              info_sections(c.cmd("INFO", "errorstats",
                                  "commandstats", "server")),
              ["Server", "Commandstats", "Errorstats"])
        check("INFO server has no errorstat lines",
              "errorstat_" in c.cmd("INFO", "server"), False)
        # failed_calls rides the same dispatch point: the direct
        # and queued INCR failures both land on incr (at EXEC for
        # the queued one), successes stay at zero, and the unknown
        # command and transaction control get no line at all.
        fc = cmdstats(c.cmd("INFO", "commandstats"))
        check("INFO commandstats failed_calls exact",
              {k: (v["calls"], v["failed_calls"])
               for k, v in fc.items()},
              {"config": ("1", "0"), "set": ("1", "0"),
               "incr": ("2", "2"), "lpush": ("1", "1"),
               "get": ("1", "1"), "dump": ("1", "0"),
               "restore": ("1", "1"), "info": ("5", "0")})
        check("INFO commandstats no line for unknown/txn control",
              any(k in fc for k in ("nosuchcmd", "multi", "exec")),
              False)
        check("DEL es:k", c.cmd("DEL", "es:k"), 1)
        check("CONFIG RESETSTAT zeroes errorstats",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO errorstats empty after second reset",
              errorstats(c.cmd("INFO", "errorstats")), {})
        check("CONFIG RESETSTAT zeroes failed_calls",
              {k: (v["calls"], v["failed_calls"]) for k, v in
               cmdstats(c.cmd("INFO", "commandstats")).items()},
              {"config": ("1", "0"), "info": ("1", "0")})
        # INFO latencystats: one latency_percentiles_usec_<command>
        # line per command with histogrammed calls, p50/p99/p99.9
        # as power-of-two bucket bounds read off the same
        # histograms LATENCY HISTOGRAM exposes -- so
        # latency-tracking gates it, the asking INFO appears from
        # the next one on, and CONFIG RESETSTAT zeroes it (the
        # reset call's own CONFIG line restarts it).
        def latencystats(raw):
            stats = {}
            for line in raw.split("\r\n"):
                if line.startswith("latency_percentiles_usec_"):
                    name, rest = line[len(
                        "latency_percentiles_usec_"):].split(":", 1)
                    stats[name] = dict(
                        kv.split("=", 1) for kv in rest.split(","))
            return stats
        check("CONFIG RESETSTAT for latencystats",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        ls_raw = c.cmd("INFO", "latencystats")
        check("INFO latencystats section only, config after reset",
              (info_sections(ls_raw), sorted(latencystats(ls_raw))),
              (["Latencystats"], ["config"]))
        c.cmd("PING")
        c.cmd("PING")
        c.cmd("PING")
        check("SET for latencystats", c.cmd("SET", "ls:k", "v"), "OK")
        ls_raw = c.cmd("INFO", "LATENCYSTATS")
        ls = latencystats(ls_raw)
        check("INFO latencystats exact commands",
              sorted(ls), ["config", "info", "ping", "set"])
        check("INFO latencystats percentile shape",
              all(sorted(v) == ["p50", "p99", "p99.9"] and
                  float(v["p50"]) <= float(v["p99"]) <=
                  float(v["p99.9"]) and
                  all(float(x) >= 1 and
                      float(x).is_integer() and
                      int(float(x)) & (int(float(x)) - 1) == 0
                      for x in v.values())
                  for v in ls.values()), True)
        # The ping percentiles agree with its LATENCY HISTOGRAM:
        # each is the smallest bucket bound whose cumulative
        # count reaches ceil(percentile * calls).
        ping_hist = histogram("ping")["ping"]
        ping_buckets = list(zip(ping_hist[3][::2],
                                ping_hist[3][1::2]))
        def expected_percentile(permille):
            rank = -(-permille * ping_hist[1] // 1000)
            return float(next(bound for bound, cum in ping_buckets
                              if cum >= rank))
        check("INFO latencystats agrees with LATENCY HISTOGRAM",
              {k: float(v) for k, v in ls["ping"].items()},
              {"p50": expected_percentile(500),
               "p99": expected_percentile(990),
               "p99.9": expected_percentile(999)})
        check("INFO latencystats canonical order",
              info_sections(c.cmd("INFO", "errorstats",
                                  "latencystats", "commandstats",
                                  "server")),
              ["Server", "Commandstats", "Latencystats",
               "Errorstats"])
        check("INFO server has no latency percentile lines",
              "latency_percentiles_usec_" in c.cmd("INFO", "server"),
              False)
        # Tracking off: commandstats keeps counting ping, its
        # percentiles do not move.
        check("CONFIG SET latency-tracking no for latencystats",
              c.cmd("CONFIG", "SET", "latency-tracking", "no"), "OK")
        ping_line = latencystats(
            c.cmd("INFO", "latencystats"))["ping"]
        c.cmd("PING")
        check("INFO latencystats gated by tracking",
              latencystats(c.cmd("INFO", "latencystats"))["ping"],
              ping_line)
        check("CONFIG SET latency-tracking yes after latencystats",
              c.cmd("CONFIG", "SET", "latency-tracking", "yes"),
              "OK")
        # latency-tracking-info-percentiles: the exported
        # percentiles are configurable, in the order given,
        # normalised on read-back (50.0 is 50).
        check("CONFIG GET latency percentiles default",
              config_get("latency-tracking-info-percentiles"),
              {"latency-tracking-info-percentiles": "50 99 99.9"})
        check("CONFIG SET latency percentiles",
              c.cmd("CONFIG", "SET",
                    "latency-tracking-info-percentiles",
                    "50.0  90 99.99 100"), "OK")
        check("CONFIG GET latency percentiles normalised",
              config_get("latency-tracking-info-percentiles"),
              {"latency-tracking-info-percentiles":
               "50 90 99.99 100"})
        ls = latencystats(c.cmd("INFO", "latencystats"))
        check("INFO latencystats configured percentiles in order",
              list(ls["ping"]), ["p50", "p90", "p99.99", "p100"])
        check("INFO latencystats configured values ordered",
              [float(ls["ping"][k]) for k in
               ("p50", "p90", "p99.99", "p100")] ==
              sorted(float(v) for v in ls["ping"].values()), True)
        # p100 is the top histogram bucket bound for ping.
        ping_hist = histogram("ping")["ping"]
        check("INFO latencystats p100 is top bucket",
              float(ls["ping"]["p100"]),
              float(ping_hist[3][-2]))
        # Every invalid list is refused whole, value unchanged:
        # empty, zero, over 100, signed, junk, comma-separated,
        # a seventh decimal place, and a seventeenth percentile.
        for bad in ("", "0", "100.1", "-1", "abc", "50 abc",
                    "50,99", "99.1234567",
                    " ".join(str(i) for i in range(1, 18))):
            check(f"CONFIG SET latency percentiles {bad!r} refused",
                  c.cmd("CONFIG", "SET",
                        "latency-tracking-info-percentiles",
                        bad)[0], "error")
        check("CONFIG latency percentiles unchanged after refusals",
              config_get("latency-tracking-info-percentiles"),
              {"latency-tracking-info-percentiles":
               "50 90 99.99 100"})
        # A bad pair in a multi-pair SET applies none of them.
        check("CONFIG SET latency percentiles bad pair refused",
              c.cmd("CONFIG", "SET",
                    "latency-tracking-info-percentiles", "25 75",
                    "bogus-param", "x")[0], "error")
        check("CONFIG latency percentiles bad pair applied nothing",
              config_get("latency-tracking-info-percentiles"),
              {"latency-tracking-info-percentiles":
               "50 90 99.99 100"})
        check("CONFIG SET latency percentiles 25 75",
              c.cmd("CONFIG", "SET",
                    "latency-tracking-info-percentiles", "25 75"),
              "OK")
        check("INFO latencystats 25 75 labels",
              list(latencystats(
                  c.cmd("INFO", "latencystats"))["ping"]),
              ["p25", "p75"])
        check("CONFIG SET latency percentiles restore default",
              c.cmd("CONFIG", "SET",
                    "latency-tracking-info-percentiles",
                    "50 99 99.9"), "OK")
        check("DEL ls:k", c.cmd("DEL", "ls:k"), 1)
        check("CONFIG RESETSTAT zeroes latencystats",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO latencystats after reset",
              sorted(latencystats(c.cmd("INFO", "latencystats"))),
              ["config"])
        # The RESETSTATs above cleared the latency histograms;
        # restore the ping sample the LATENCY checks below assume.
        check("PING after keyspace stats", c.cmd("PING"), "PONG")
        # Back to disabled: the same heavy command records nothing.
        check("CONFIG SET latency threshold 0",
              c.cmd("CONFIG", "SET", "latency-monitor-threshold",
                    "0"), "OK")
        c.cmd("BITCOUNT", "latkey")
        check("LATENCY LATEST disabled records nothing",
              c.cmd("LATENCY", "LATEST"), [])
        check("DEL latkey", c.cmd("DEL", "latkey"), 1)
        check("SLOWLOG RESET after LATENCY",
              c.cmd("SLOWLOG", "RESET"), "OK")
        check("LATENCY no args", c.cmd("LATENCY"),
              ("error", "ERR wrong number of arguments for "
                        "'latency' command"))
        check("LATENCY bad subcommand", c.cmd("LATENCY", "BOGUS"),
              ("error", "ERR Unknown subcommand or wrong number of "
                        "arguments for 'latency'. Try LATENCY HELP."))
        check("LATENCY LATEST extra arg",
              c.cmd("LATENCY", "LATEST", "1")[0], "error")
        check("LATENCY HISTORY no event",
              c.cmd("LATENCY", "HISTORY")[0], "error")
        check("LATENCY HELP",
              c.cmd("LATENCY", "HELP")[0].startswith(
                  "LATENCY <subcommand>"), True)
        check("COMMAND lists LATENCY", "LATENCY" in c.cmd("COMMAND"),
              True)
        # LATENCY queues inside MULTI and runs at EXEC.
        check("MULTI for LATENCY", c.cmd("MULTI"), "OK")
        check("LATENCY LATEST queued",
              c.cmd("LATENCY", "LATEST"), "QUEUED")
        check("EXEC LATENCY element", c.cmd("EXEC"), [[]])
        # During a WRITE pause LATEST answers, RESET waits.
        check("CLIENT PAUSE write for LATENCY",
              c.cmd("CLIENT", "PAUSE", "400", "WRITE"), "OK")
        pause_start = time.time()
        check("LATENCY LATEST during WRITE pause",
              c.cmd("LATENCY", "LATEST"), [])
        check("LATENCY HISTOGRAM during WRITE pause",
              "ping" in histogram("ping"), True)
        check("LATENCY LATEST not held by WRITE pause",
              time.time() - pause_start < 0.3, True)
        check("LATENCY RESET held by WRITE pause",
              c.cmd("LATENCY", "RESET"), 1)
        check("LATENCY RESET waited out pause",
              time.time() - pause_start >= 0.35, True)
        check("KEYS *", sorted(c.cmd("KEYS", "*")), ["counter", "name", "temp"])
        check("KEYS c*", c.cmd("KEYS", "c*"), ["counter"])
        # SCAN: cursor-based iteration with MATCH and COUNT. The helper
        # drives the cursor to 0 and returns every key seen plus the
        # number of round trips it took.
        def scan_all(*args):
            seen = []
            cursor = "0"
            rounds = 0
            while True:
                cursor, keys = c.cmd("SCAN", cursor, *args)
                seen.extend(keys)
                rounds += 1
                if rounds > 10000:
                    raise AssertionError("SCAN did not terminate")
                if cursor == "0":
                    break
            return seen, rounds
        keys, rounds = scan_all()
        check("SCAN all keys", sorted(keys), ["counter", "name", "temp"])
        check("SCAN default COUNT one round", rounds, 1)
        keys, _ = scan_all("MATCH", "c*")
        check("SCAN MATCH c*", sorted(keys), ["counter"])
        keys, _ = scan_all("MATCH", "zzz*")
        check("SCAN MATCH none", keys, [])
        keys, rounds = scan_all("COUNT", "1")
        check("SCAN COUNT 1 all keys", sorted(keys),
              ["counter", "name", "temp"])
        check("SCAN COUNT 1 took >1 round", rounds > 1, True)
        keys, _ = scan_all("MATCH", "c*", "COUNT", "1")
        check("SCAN MATCH+COUNT", sorted(keys), ["counter"])
        check("SCAN bad cursor", c.cmd("SCAN", "abc"),
              ("error", "ERR invalid cursor"))
        check("SCAN negative cursor", c.cmd("SCAN", "-1"),
              ("error", "ERR invalid cursor"))
        check("SCAN bad option", c.cmd("SCAN", "0", "NOPE"),
              ("error", "ERR syntax error"))
        check("SCAN COUNT missing value", c.cmd("SCAN", "0", "COUNT"),
              ("error", "ERR syntax error"))
        check("SCAN COUNT bad value", c.cmd("SCAN", "0", "COUNT", "x"),
              ("error", "ERR value is not an integer or out of range"))
        check("SCAN COUNT negative", c.cmd("SCAN", "0", "COUNT", "-1"),
              ("error", "ERR syntax error"))
        check("SCAN duplicate MATCH",
              c.cmd("SCAN", "0", "MATCH", "*", "MATCH", "*"),
              ("error", "ERR syntax error"))
        check("SCAN no args", c.cmd("SCAN"),
              ("error", "ERR wrong number of arguments for 'scan' command"))
        # SCAN across a table resize: 800 keys push the table 1024 ->
        # 2048 before the scan starts, then 800 more mid-iteration push
        # it to 4096. Keys present for the whole iteration must all
        # come back, even though the buckets moved under the cursor.
        for i in range(800):
            c.cmd("SET", f"scan:{i}", str(i))
        seen = []
        cursor = "0"
        rounds = 0
        grown = False
        while True:
            cursor, keys = c.cmd("SCAN", cursor, "MATCH", "scan:*",
                                 "COUNT", "1")
            seen.extend(keys)
            rounds += 1
            if rounds > 10000:
                raise AssertionError("SCAN did not terminate")
            if not grown and rounds == 5:
                for i in range(800):
                    c.cmd("SET", f"scan2:{i}", str(i))
                grown = True
            if cursor == "0":
                break
        check("SCAN resize all 800 keys", sorted(set(seen)),
              sorted(f"scan:{i}" for i in range(800)))
        check("SCAN resize terminated in bounds", rounds < 5000, True)
        # Cleanup in two DELs: one command may carry at most 1024
        # RESP array elements, so 1600 keys do not fit in a single DEL.
        check("SCAN resize cleanup 1",
              c.cmd("DEL", *[f"scan:{i}" for i in range(800)]), 800)
        check("SCAN resize cleanup 2",
              c.cmd("DEL", *[f"scan2:{i}" for i in range(800)]), 800)
        check("DBSIZE", c.cmd("DBSIZE"), 3)
        # GETDEL / GETEX: get-and-delete and get-and-retime a string key.
        check("SET getdel", c.cmd("SET", "gd", "gone"), "OK")
        check("GETDEL", c.cmd("GETDEL", "gd"), "gone")
        check("GET after GETDEL", c.cmd("GET", "gd"), None)
        check("GETDEL missing", c.cmd("GETDEL", "gd"), None)
        check("SET getex", c.cmd("SET", "ge", "val", "EX", "100"), "OK")
        check("GETEX no option", c.cmd("GETEX", "ge"), "val")
        check("TTL after GETEX no-op ~", 99 <= c.cmd("TTL", "ge") <= 100, True)
        check("GETEX EX", c.cmd("GETEX", "ge", "EX", "200"), "val")
        check("TTL after GETEX EX ~", 199 <= c.cmd("TTL", "ge") <= 200, True)
        check("GETEX PX", c.cmd("GETEX", "ge", "PX", "150000"), "val")
        check("PTTL after GETEX PX ~", 149000 <= c.cmd("PTTL", "ge") <= 150000, True)
        check("GETEX PERSIST", c.cmd("GETEX", "ge", "PERSIST"), "val")
        check("TTL after GETEX PERSIST", c.cmd("TTL", "ge"), -1)
        check("GETEX PERSIST no TTL", c.cmd("GETEX", "ge", "PERSIST"), "val")
        check("TTL still -1", c.cmd("TTL", "ge"), -1)
        check("GETEX missing", c.cmd("GETEX", "ghost"), None)
        check("GETEX bad expire", c.cmd("GETEX", "ge", "EX", "0"),
              ("error", "ERR invalid expire time in 'getex' command"))
        check("GETEX bad option", c.cmd("GETEX", "ge", "XX"), ("error", "ERR syntax error"))
        check("GETEX too many args", c.cmd("GETEX", "ge", "EX", "10", "PX"),
              ("error", "ERR wrong number of arguments for 'getex' command"))
        check("RPUSH getdel list", c.cmd("RPUSH", "gdl", "a"), 1)
        check("GETDEL wrongtype", c.cmd("GETDEL", "gdl"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("GETEX wrongtype", c.cmd("GETEX", "gdl"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("GETDEL/GETEX cleanup", c.cmd("DEL", "ge", "gdl"), 2)
        # String misc: SETNX / SETEX / GETSET / APPEND / STRLEN.
        check("SETNX new", c.cmd("SETNX", "nx", "one"), 1)
        check("GET after SETNX", c.cmd("GET", "nx"), "one")
        check("SETNX existing", c.cmd("SETNX", "nx", "two"), 0)
        check("GET after SETNX existing", c.cmd("GET", "nx"), "one")
        check("SETNX wrong args", c.cmd("SETNX", "nx"),
              ("error", "ERR wrong number of arguments for 'setnx' command"))
        check("RPUSH setnx list", c.cmd("RPUSH", "nxl", "a"), 1)
        check("SETNX over list is 0", c.cmd("SETNX", "nxl", "x"), 0)
        check("SETNX leaves list alone", c.cmd("LRANGE", "nxl", "0", "-1"), ["a"])
        check("SETEX", c.cmd("SETEX", "sx", "100", "val"), "OK")
        check("GET after SETEX", c.cmd("GET", "sx"), "val")
        check("TTL after SETEX ~", 99 <= c.cmd("TTL", "sx") <= 100, True)
        check("SETEX bad ttl 0", c.cmd("SETEX", "sx", "0", "val"),
              ("error", "ERR invalid expire time in 'setex' command"))
        check("SETEX bad ttl text", c.cmd("SETEX", "sx", "ten", "val"),
              ("error", "ERR invalid expire time in 'setex' command"))
        check("SETEX wrong args", c.cmd("SETEX", "sx", "100"),
              ("error", "ERR wrong number of arguments for 'setex' command"))
        check("SETEX overwrites list", c.cmd("SETEX", "nxl", "100", "now-string"), "OK")
        check("GET overwritten list", c.cmd("GET", "nxl"), "now-string")
        check("GETSET missing", c.cmd("GETSET", "gs", "first"), None)
        check("GET after GETSET missing", c.cmd("GET", "gs"), "first")
        check("GETSET", c.cmd("GETSET", "gs", "second"), "first")
        check("GET after GETSET", c.cmd("GET", "gs"), "second")
        check("SET EX getset ttl", c.cmd("SET", "gs", "v", "EX", "100"), "OK")
        check("GETSET clears TTL", c.cmd("GETSET", "gs", "w"), "v")
        check("TTL after GETSET", c.cmd("TTL", "gs"), -1)
        check("GETSET wrong args", c.cmd("GETSET", "gs"),
              ("error", "ERR wrong number of arguments for 'getset' command"))
        check("RPUSH getset list", c.cmd("RPUSH", "gsl", "a"), 1)
        check("GETSET wrongtype", c.cmd("GETSET", "gsl", "x"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("APPEND new", c.cmd("APPEND", "ap", "hello"), 5)
        check("GET after APPEND new", c.cmd("GET", "ap"), "hello")
        check("APPEND", c.cmd("APPEND", "ap", " world"), 11)
        check("GET after APPEND", c.cmd("GET", "ap"), "hello world")
        check("APPEND empty", c.cmd("APPEND", "ap", ""), 11)
        check("SET EX append ttl", c.cmd("SET", "ap", "x", "EX", "100"), "OK")
        check("APPEND preserves TTL", c.cmd("APPEND", "ap", "y"), 2)
        check("TTL after APPEND ~", 99 <= c.cmd("TTL", "ap") <= 100, True)
        check("APPEND wrong args", c.cmd("APPEND", "ap"),
              ("error", "ERR wrong number of arguments for 'append' command"))
        check("APPEND wrongtype", c.cmd("APPEND", "gsl", "x"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("STRLEN", c.cmd("STRLEN", "ap"), 2)
        check("STRLEN missing", c.cmd("STRLEN", "ghost"), 0)
        check("STRLEN wrong args", c.cmd("STRLEN"),
              ("error", "ERR wrong number of arguments for 'strlen' command"))
        check("STRLEN wrongtype", c.cmd("STRLEN", "gsl"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("COMMAND lists SETNX", "SETNX" in c.cmd("COMMAND"), True)
        check("COMMAND lists SETEX", "SETEX" in c.cmd("COMMAND"), True)
        check("COMMAND lists GETSET", "GETSET" in c.cmd("COMMAND"), True)
        check("COMMAND lists APPEND", "APPEND" in c.cmd("COMMAND"), True)
        check("COMMAND lists STRLEN", "STRLEN" in c.cmd("COMMAND"), True)
        check("string misc cleanup", c.cmd("DEL", "nx", "sx", "gs", "gsl", "ap", "nxl"), 6)
        # String ranges: GETRANGE / SETRANGE.
        check("SET grange", c.cmd("SET", "gr", "Hello World"), "OK")
        check("RPUSH grange list", c.cmd("RPUSH", "grl", "a"), 1)
        check("GETRANGE 0 4", c.cmd("GETRANGE", "gr", "0", "4"), "Hello")
        check("GETRANGE 6 -1", c.cmd("GETRANGE", "gr", "6", "-1"), "World")
        check("GETRANGE -5 -1", c.cmd("GETRANGE", "gr", "-5", "-1"), "World")
        check("GETRANGE 0 -1", c.cmd("GETRANGE", "gr", "0", "-1"), "Hello World")
        check("GETRANGE clamp stop", c.cmd("GETRANGE", "gr", "0", "100"), "Hello World")
        check("GETRANGE clamp start", c.cmd("GETRANGE", "gr", "-100", "2"), "Hel")
        check("GETRANGE start > stop", c.cmd("GETRANGE", "gr", "5", "2"), "")
        check("GETRANGE past end", c.cmd("GETRANGE", "gr", "20", "30"), "")
        check("GETRANGE missing", c.cmd("GETRANGE", "ghost", "0", "-1"), "")
        check("GETRANGE bad index", c.cmd("GETRANGE", "gr", "x", "1"),
              ("error", "ERR value is not an integer or out of range"))
        check("GETRANGE wrong args", c.cmd("GETRANGE", "gr", "0"),
              ("error", "ERR wrong number of arguments for 'getrange' command"))
        check("GETRANGE wrongtype", c.cmd("GETRANGE", "grl", "0", "-1"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("SETRANGE overwrite", c.cmd("SETRANGE", "gr", "6", "Redis"), 11)
        check("GET after SETRANGE", c.cmd("GET", "gr"), "Hello Redis")
        check("SETRANGE at end", c.cmd("SETRANGE", "gr", "11", "!"), 12)
        check("GET after SETRANGE at end", c.cmd("GET", "gr"), "Hello Redis!")
        # A missing key is created zero-padded up to the offset.
        check("SETRANGE missing creates", c.cmd("SETRANGE", "sr", "6", "Redis"), 11)
        check("STRLEN padded", c.cmd("STRLEN", "sr"), 11)
        check("GET padded", c.cmd("GET", "sr"), "\x00" * 6 + "Redis")
        check("GETRANGE padded head", c.cmd("GETRANGE", "sr", "0", "5"), "\x00" * 6)
        check("GETRANGE padded tail", c.cmd("GETRANGE", "sr", "6", "-1"), "Redis")
        check("SETRANGE into padding", c.cmd("SETRANGE", "sr", "0", "Hello"), 11)
        check("GET after SETRANGE into padding", c.cmd("GET", "sr"), "Hello\x00Redis")
        check("APPEND after padding", c.cmd("APPEND", "sr", "!"), 12)
        check("GET after APPEND padded", c.cmd("GET", "sr"), "Hello\x00Redis!")
        check("INCR padded is not an integer", c.cmd("INCR", "sr"),
              ("error", "ERR value is not an integer or out of range"))
        # SETRANGE preserves the TTL.
        check("SET EX setrange ttl", c.cmd("SET", "srt", "hello", "EX", "100"), "OK")
        check("SETRANGE preserves TTL", c.cmd("SETRANGE", "srt", "5", " world"), 11)
        check("TTL after SETRANGE ~", 99 <= c.cmd("TTL", "srt") <= 100, True)
        # An empty value changes nothing and creates nothing.
        check("SETRANGE empty missing", c.cmd("SETRANGE", "ghost", "5", ""), 0)
        check("EXISTS after empty SETRANGE", c.cmd("EXISTS", "ghost"), 0)
        check("SETRANGE empty existing", c.cmd("SETRANGE", "gr", "0", ""), 12)
        check("GET after empty SETRANGE", c.cmd("GET", "gr"), "Hello Redis!")
        check("SETRANGE negative offset", c.cmd("SETRANGE", "gr", "-1", "x"),
              ("error", "ERR offset is out of range"))
        check("SETRANGE bad offset", c.cmd("SETRANGE", "gr", "x", "y"),
              ("error", "ERR value is not an integer or out of range"))
        check("SETRANGE wrong args", c.cmd("SETRANGE", "gr", "0"),
              ("error", "ERR wrong number of arguments for 'setrange' command"))
        check("SETRANGE wrongtype", c.cmd("SETRANGE", "grl", "0", "x"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("COMMAND lists GETRANGE", "GETRANGE" in c.cmd("COMMAND"), True)
        check("COMMAND lists SETRANGE", "SETRANGE" in c.cmd("COMMAND"), True)
        check("string ranges cleanup", c.cmd("DEL", "gr", "sr", "srt", "grl"), 4)
        # String bits: SETBIT / GETBIT / BITCOUNT.
        check("GETBIT missing", c.cmd("GETBIT", "ghost", "7"), 0)
        check("BITCOUNT missing", c.cmd("BITCOUNT", "ghost"), 0)
        check("SETBIT new returns old 0", c.cmd("SETBIT", "bits", "7", "1"), 0)
        check("GETBIT set bit", c.cmd("GETBIT", "bits", "7"), 1)
        check("GETBIT unset bit", c.cmd("GETBIT", "bits", "0"), 0)
        check("BITCOUNT one bit", c.cmd("BITCOUNT", "bits"), 1)
        check("SETBIT same bit returns old 1", c.cmd("SETBIT", "bits", "7", "1"), 1)
        check("SETBIT clear returns old 1", c.cmd("SETBIT", "bits", "7", "0"), 1)
        check("GETBIT cleared", c.cmd("GETBIT", "bits", "7"), 0)
        check("BITCOUNT after clear", c.cmd("BITCOUNT", "bits"), 0)
        # Bit 0 is the high bit of byte 0: SETBIT 0 makes 0x80.
        check("SETBIT high bit", c.cmd("SETBIT", "bits", "0", "1"), 0)
        check("GETBIT high bit", c.cmd("GETBIT", "bits", "0"), 1)
        check("BITCOUNT high bit", c.cmd("BITCOUNT", "bits"), 1)
        # A bit past the end grows the value zero-padded.
        check("SETBIT far bit", c.cmd("SETBIT", "bits", "15", "1"), 0)
        check("STRLEN after far SETBIT", c.cmd("STRLEN", "bits"), 2)
        check("BITCOUNT two bits", c.cmd("BITCOUNT", "bits"), 2)
        check("BITCOUNT byte 0", c.cmd("BITCOUNT", "bits", "0", "0"), 1)
        check("BITCOUNT byte 1", c.cmd("BITCOUNT", "bits", "1", "1"), 1)
        check("BITCOUNT negative range", c.cmd("BITCOUNT", "bits", "-1", "-1"), 1)
        check("BITCOUNT empty range", c.cmd("BITCOUNT", "bits", "1", "0"), 0)
        check("BITCOUNT past end", c.cmd("BITCOUNT", "bits", "5", "10"), 0)
        check("BITCOUNT clamp end", c.cmd("BITCOUNT", "bits", "0", "100"), 2)
        check("GETBIT past end", c.cmd("GETBIT", "bits", "100"), 0)
        # SETBIT with value 0 still creates the key, zero-padded.
        check("SETBIT zero creates", c.cmd("SETBIT", "zb", "7", "0"), 0)
        check("EXISTS after zero SETBIT", c.cmd("EXISTS", "zb"), 1)
        check("STRLEN zero SETBIT", c.cmd("STRLEN", "zb"), 1)
        check("BITCOUNT zero SETBIT", c.cmd("BITCOUNT", "zb"), 0)
        check("GET zero SETBIT", c.cmd("GET", "zb"), "\x00")
        # SETBIT preserves the TTL.
        check("SET EX bit ttl", c.cmd("SET", "bt", "x", "EX", "100"), "OK")
        check("SETBIT preserves TTL", c.cmd("SETBIT", "bt", "7", "1"), 0)
        check("TTL after SETBIT ~", 99 <= c.cmd("TTL", "bt") <= 100, True)
        # Errors.
        check("SETBIT bad offset", c.cmd("SETBIT", "bits", "x", "1"),
              ("error", "ERR bit offset is not an integer or out of range"))
        check("SETBIT negative offset", c.cmd("SETBIT", "bits", "-1", "1"),
              ("error", "ERR bit offset is not an integer or out of range"))
        check("SETBIT huge offset", c.cmd("SETBIT", "bits", "4294967296", "1"),
              ("error", "ERR bit offset is not an integer or out of range"))
        check("SETBIT bad bit", c.cmd("SETBIT", "bits", "0", "2"),
              ("error", "ERR bit is not an integer or out of range"))
        check("SETBIT wrong args", c.cmd("SETBIT", "bits", "0"),
              ("error", "ERR wrong number of arguments for 'setbit' command"))
        check("GETBIT bad offset", c.cmd("GETBIT", "bits", "x"),
              ("error", "ERR bit offset is not an integer or out of range"))
        check("GETBIT negative offset", c.cmd("GETBIT", "bits", "-1"),
              ("error", "ERR bit offset is not an integer or out of range"))
        check("GETBIT wrong args", c.cmd("GETBIT", "bits"),
              ("error", "ERR wrong number of arguments for 'getbit' command"))
        check("BITCOUNT bad range", c.cmd("BITCOUNT", "bits", "x", "1"),
              ("error", "ERR value is not an integer or out of range"))
        check("BITCOUNT wrong args", c.cmd("BITCOUNT", "bits", "0"),
              ("error", "ERR wrong number of arguments for 'bitcount' command"))
        check("RPUSH bit list", c.cmd("RPUSH", "bl", "a"), 1)
        check("SETBIT wrongtype", c.cmd("SETBIT", "bl", "0", "1"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("GETBIT wrongtype", c.cmd("GETBIT", "bl", "0"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("BITCOUNT wrongtype", c.cmd("BITCOUNT", "bl"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("COMMAND lists SETBIT", "SETBIT" in c.cmd("COMMAND"), True)
        check("COMMAND lists GETBIT", "GETBIT" in c.cmd("COMMAND"), True)
        check("COMMAND lists BITCOUNT", "BITCOUNT" in c.cmd("COMMAND"), True)
        # BITOP: bitwise AND / OR / XOR / NOT across string keys.
        check("SET bitop a", c.cmd("SET", "ba", "foobar"), "OK")
        check("SET bitop b", c.cmd("SET", "bb", "abcdef"), "OK")
        check("BITOP AND", c.cmd("BITOP", "AND", "bd", "ba", "bb"), 6)
        check("GET BITOP AND", c.cmd("GET", "bd"), "`bc`ab")
        check("BITOP OR", c.cmd("BITOP", "OR", "bd", "ba", "bb"), 6)
        check("GET BITOP OR", c.cmd("GET", "bd"), "goofev")
        check("BITOP XOR", c.cmd("BITOP", "XOR", "bd", "ba", "bb"), 6)
        check("GET BITOP XOR", c.cmd("GET", "bd"), "\x07\r\x0c\x06\x04\x14")
        # A missing source counts as an empty string: AND with it is all zeros.
        check("BITOP AND missing", c.cmd("BITOP", "AND", "bd", "ba", "ghost"), 6)
        check("GET BITOP AND missing", c.cmd("GET", "bd"), "\x00\x00\x00\x00\x00\x00")
        # Every source missing: empty result, the destination is deleted.
        check("BITOP all missing", c.cmd("BITOP", "AND", "bd", "ghost1", "ghost2"), 0)
        check("EXISTS after empty BITOP", c.cmd("EXISTS", "bd"), 0)
        check("BITOP all missing no dest", c.cmd("BITOP", "OR", "bd", "ghost1", "ghost2"), 0)
        # NOT inverts the single source; checked by length and bit count
        # (the bytes themselves are not valid UTF-8, so GET is not compared).
        check("BITOP NOT", c.cmd("BITOP", "NOT", "bd", "ba"), 6)
        check("STRLEN BITOP NOT", c.cmd("STRLEN", "bd"), 6)
        check("BITCOUNT BITOP NOT", c.cmd("BITCOUNT", "bd"), 22)
        check("BITOP NOT missing", c.cmd("BITOP", "NOT", "bd", "ghost"), 0)
        check("EXISTS after NOT missing", c.cmd("EXISTS", "bd"), 0)
        # BITOP overwrites the destination and clears its TTL, like SET.
        check("SET EX bitop ttl", c.cmd("SET", "bd", "x", "EX", "100"), "OK")
        check("BITOP clears TTL", c.cmd("BITOP", "AND", "bd", "ba", "bb"), 6)
        check("TTL after BITOP", c.cmd("TTL", "bd"), -1)
        # The destination may also be a source key.
        check("BITOP dest is source", c.cmd("BITOP", "AND", "ba", "ba", "bb"), 6)
        check("GET dest is source", c.cmd("GET", "ba"), "`bc`ab")
        # Errors.
        check("BITOP bad op", c.cmd("BITOP", "NAND", "bd", "ba", "bb"),
              ("error", "ERR syntax error"))
        check("BITOP AND one key", c.cmd("BITOP", "AND", "bd", "ba"),
              ("error", "ERR wrong number of arguments for 'bitop' command"))
        check("BITOP NOT two keys", c.cmd("BITOP", "NOT", "bd", "ba", "bb"),
              ("error", "ERR BITOP NOT must be called with a single source key."))
        check("BITOP wrong args", c.cmd("BITOP", "AND", "bd"),
              ("error", "ERR wrong number of arguments for 'bitop' command"))
        check("BITOP wrongtype source", c.cmd("BITOP", "AND", "bd", "ba", "bl"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("BITOP wrongtype dest", c.cmd("BITOP", "AND", "bl", "ba", "bb"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("COMMAND lists BITOP", "BITOP" in c.cmd("COMMAND"), True)
        check("string bits cleanup", c.cmd("DEL", "bits", "zb", "bt", "bl", "ba", "bb", "bd"), 7)
        # BITFIELD: packed integer fields in a string key.
        # GET on a missing key reads 0 and creates nothing.
        check("BITFIELD GET missing", c.cmd("BITFIELD", "bf", "GET", "i8", "0"), [0])
        check("BITFIELD GET missing no key", c.cmd("EXISTS", "bf"), 0)
        # SET returns the old value; GET reads it back, signed and unsigned.
        check("BITFIELD SET i8", c.cmd("BITFIELD", "bf", "SET", "i8", "0", "65"), [0])
        check("BITFIELD GET i8", c.cmd("BITFIELD", "bf", "GET", "i8", "0"), [65])
        check("BITFIELD GET u8", c.cmd("BITFIELD", "bf", "GET", "u8", "0"), [65])
        check("BITFIELD STRLEN", c.cmd("STRLEN", "bf"), 1)
        # A negative value in a signed field reads back unsigned as 255.
        check("BITFIELD SET negative", c.cmd("BITFIELD", "bf", "SET", "i8", "0", "-1"), [65])
        check("BITFIELD GET i8 negative", c.cmd("BITFIELD", "bf", "GET", "i8", "0"), [-1])
        check("BITFIELD GET u8 negative", c.cmd("BITFIELD", "bf", "GET", "u8", "0"), [255])
        # SET wraps a value that does not fit the width: 200 in i8 is -56.
        check("BITFIELD SET wraps", c.cmd("BITFIELD", "bf", "SET", "i8", "0", "200"), [-1])
        check("BITFIELD GET wrapped", c.cmd("BITFIELD", "bf", "GET", "i8", "0"), [-56])
        # A second byte field: the u16 across both bytes is 0xC8FF.
        check("BITFIELD SET second byte", c.cmd("BITFIELD", "bf", "SET", "u8", "8", "255"), [0])
        check("BITFIELD GET u16", c.cmd("BITFIELD", "bf", "GET", "u16", "0"), [51455])
        check("BITFIELD GET i16", c.cmd("BITFIELD", "bf", "GET", "i16", "0"), [-14081])
        check("BITFIELD STRLEN two bytes", c.cmd("STRLEN", "bf"), 2)
        # #n addresses the n-th field of the encoding's width.
        check("BITFIELD SET hash offset", c.cmd("BITFIELD", "bf", "SET", "u8", "#1", "66"), [255])
        check("BITFIELD GET hash u8", c.cmd("BITFIELD", "bf", "GET", "u8", "#1"), [66])
        check("BITFIELD GET hash u16", c.cmd("BITFIELD", "bf", "GET", "u16", "0"), [51266])
        # INCRBY returns the new value, including negative increments.
        check("BITFIELD INCRBY", c.cmd("BITFIELD", "bf", "INCRBY", "i8", "0", "10"), [-46])
        check("BITFIELD INCRBY negative", c.cmd("BITFIELD", "bf", "INCRBY", "i8", "0", "-5"), [-51])
        # Several operations in one call run in order, one reply each.
        check("BITFIELD multi op", c.cmd("BITFIELD", "bf", "GET", "i8", "0", "SET", "i8", "8", "42", "INCRBY", "i8", "16", "5"), [-51, 66, 5])
        check("BITFIELD STRLEN three bytes", c.cmd("STRLEN", "bf"), 3)
        # OVERFLOW WRAP (the default) wraps around: -51 + 200 = 149 -> -107.
        check("BITFIELD OVERFLOW WRAP", c.cmd("BITFIELD", "bf", "OVERFLOW", "WRAP", "INCRBY", "i8", "0", "200"), [-107])
        # OVERFLOW SAT clamps at the type's range, both ends.
        check("BITFIELD OVERFLOW SAT", c.cmd("BITFIELD", "bf", "OVERFLOW", "SAT", "INCRBY", "i8", "0", "300"), [127])
        check("BITFIELD OVERFLOW SAT low", c.cmd("BITFIELD", "bf", "OVERFLOW", "SAT", "INCRBY", "i8", "0", "-300"), [-128])
        # OVERFLOW FAIL answers nil and leaves the field unchanged.
        check("BITFIELD OVERFLOW FAIL", c.cmd("BITFIELD", "bf", "OVERFLOW", "FAIL", "INCRBY", "i8", "0", "-1"), [None])
        check("BITFIELD FAIL unchanged", c.cmd("BITFIELD", "bf", "GET", "i8", "0"), [-128])
        # OVERFLOW applies to SET too: FAIL refuses, SAT clamps.
        check("BITFIELD SET FAIL overflow", c.cmd("BITFIELD", "bf", "OVERFLOW", "FAIL", "SET", "i8", "0", "200"), [None])
        check("BITFIELD SET FAIL unchanged", c.cmd("BITFIELD", "bf", "GET", "i8", "0"), [-128])
        check("BITFIELD SET SAT overflow", c.cmd("BITFIELD", "bf", "OVERFLOW", "SAT", "SET", "i8", "0", "200"), [-128])
        check("BITFIELD SET SAT clamped", c.cmd("BITFIELD", "bf", "GET", "i8", "0"), [127])
        # The overflow policy resets to WRAP on the next call.
        check("BITFIELD overflow resets", c.cmd("BITFIELD", "bf", "INCRBY", "i8", "0", "1"), [-128])
        # 64-bit fields on a fresh key; u64 is rejected, u63 is the max.
        check("BITFIELD SET i64", c.cmd("BITFIELD", "bf64", "SET", "i64", "0", "-1"), [0])
        check("BITFIELD GET i64", c.cmd("BITFIELD", "bf64", "GET", "i64", "0"), [-1])
        check("BITFIELD GET u63", c.cmd("BITFIELD", "bf64", "GET", "u63", "0"), [9223372036854775807])
        check("BITFIELD SET u63", c.cmd("BITFIELD", "bf64", "SET", "u63", "0", "9223372036854775807"), [9223372036854775807])
        check("BITFIELD GET u63 max", c.cmd("BITFIELD", "bf64", "GET", "u63", "0"), [9223372036854775807])
        check("BITFIELD INCRBY u63 wrap", c.cmd("BITFIELD", "bf64", "INCRBY", "u63", "0", "1"), [0])
        check("BITFIELD STRLEN i64", c.cmd("STRLEN", "bf64"), 8)
        check("BITFIELD u64 rejected", c.cmd("BITFIELD", "bf", "GET", "u64", "0"),
              ("error", "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is the only unsigned 64 bit type."))
        # BITFIELD preserves the TTL.
        check("SET EX bitfield ttl", c.cmd("SET", "bft", "x", "EX", "100"), "OK")
        check("BITFIELD preserves TTL", c.cmd("BITFIELD", "bft", "SET", "i8", "0", "1"), [120])
        check("TTL after BITFIELD ~", 99 <= c.cmd("TTL", "bft") <= 100, True)
        # A syntax error anywhere means nothing executes.
        check("BITFIELD syntax error atomic", c.cmd("BITFIELD", "bf", "SET", "i8", "0", "99", "BOGUS", "i8", "0"),
              ("error", "ERR syntax error"))
        check("BITFIELD atomic GET", c.cmd("BITFIELD", "bf", "GET", "i8", "0"), [-128])
        # Errors.
        check("BITFIELD bad type", c.cmd("BITFIELD", "bf", "GET", "x8", "0"),
              ("error", "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is the only unsigned 64 bit type."))
        check("BITFIELD i0", c.cmd("BITFIELD", "bf", "GET", "i0", "0"),
              ("error", "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is the only unsigned 64 bit type."))
        check("BITFIELD bad subcommand", c.cmd("BITFIELD", "bf", "BOGUS", "i8", "0"),
              ("error", "ERR syntax error"))
        check("BITFIELD bad overflow", c.cmd("BITFIELD", "bf", "OVERFLOW", "MAYBE", "GET", "i8", "0"),
              ("error", "ERR Invalid OVERFLOW type"))
        check("BITFIELD bad offset", c.cmd("BITFIELD", "bf", "GET", "i8", "x"),
              ("error", "ERR bit offset is not an integer or out of range"))
        check("BITFIELD negative offset", c.cmd("BITFIELD", "bf", "GET", "i8", "-1"),
              ("error", "ERR bit offset is not an integer or out of range"))
        check("BITFIELD offset past max", c.cmd("BITFIELD", "bf", "GET", "i8", "4294967289"),
              ("error", "ERR bit offset is not an integer or out of range"))
        check("BITFIELD max offset GET", c.cmd("BITFIELD", "bf", "GET", "i8", "4294967288"), [0])
        check("BITFIELD bad value", c.cmd("BITFIELD", "bf", "SET", "i8", "0", "x"),
              ("error", "ERR value is not an integer or out of range"))
        check("BITFIELD wrong args", c.cmd("BITFIELD"),
              ("error", "ERR wrong number of arguments for 'bitfield' command"))
        check("BITFIELD no ops", c.cmd("BITFIELD", "bf"), [])
        check("RPUSH bitfield list", c.cmd("RPUSH", "bfl", "a"), 1)
        check("BITFIELD wrongtype", c.cmd("BITFIELD", "bfl", "GET", "i8", "0"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("COMMAND lists BITFIELD", "BITFIELD" in c.cmd("COMMAND"), True)
        # A BITFIELD write invalidates a WATCH; a no-op write does not.
        c2 = Client(PORT)
        check("BITFIELD watch", c2.cmd("WATCH", "bf"), "OK")
        check("BITFIELD watch multi", c2.cmd("MULTI"), "OK")
        check("BITFIELD watch queued", c2.cmd("SET", "bf", "z"), "QUEUED")
        check("BITFIELD watch write", c.cmd("BITFIELD", "bf", "SET", "i8", "0", "7"), [-128])
        check("BITFIELD watch exec aborts", c2.cmd("EXEC"), None)
        check("BITFIELD watch value kept", c.cmd("BITFIELD", "bf", "GET", "i8", "0"), [7])
        check("BITFIELD watch noop", c2.cmd("WATCH", "bf"), "OK")
        check("BITFIELD watch noop multi", c2.cmd("MULTI"), "OK")
        check("BITFIELD watch noop queued", c2.cmd("SET", "bf", "z"), "QUEUED")
        check("BITFIELD noop write", c.cmd("BITFIELD", "bf", "SET", "i8", "0", "7"), [7])
        check("BITFIELD watch noop exec runs", c2.cmd("EXEC"), ["OK"])
        check("BITFIELD watch noop value", c.cmd("GET", "bf"), "z")
        c2.close()
        check("bitfield cleanup", c.cmd("DEL", "bf", "bf64", "bft", "bfl"), 4)
        # MSET / MGET: set and get several string keys at once.
        check("MSET", c.cmd("MSET", "m1", "one", "m2", "two", "m3", "three"), "OK")
        check("MGET all", c.cmd("MGET", "m1", "m2", "m3"), ["one", "two", "three"])
        check("MGET missing", c.cmd("MGET", "m1", "ghost", "m3"), ["one", None, "three"])
        check("MSET odd args", c.cmd("MSET", "m1", "one", "m2"),
              ("error", "ERR wrong number of arguments for 'mset' command"))
        check("MSET no args", c.cmd("MSET"),
              ("error", "ERR wrong number of arguments for 'mset' command"))
        check("MGET no args", c.cmd("MGET"),
              ("error", "ERR wrong number of arguments for 'mget' command"))
        check("RPUSH mget list", c.cmd("RPUSH", "ml", "a"), 1)
        check("MGET wrongtype is nil", c.cmd("MGET", "m1", "ml"), ["one", None])
        check("MSET overwrites list", c.cmd("MSET", "ml", "now-string"), "OK")
        check("GET overwritten list", c.cmd("GET", "ml"), "now-string")
        check("MSET/MGET cleanup", c.cmd("DEL", "m1", "m2", "m3", "ml"), 4)
        check("SET persist", c.cmd("SET", "durable", "yes"), "OK")
        info = c.cmd("INFO")
        check("INFO has keys", "keys:4" in info, True)
        check("INFO default fsync policy", "aof_fsync_policy:always" in info, True)
        check("unknown cmd", c.cmd("NOPE"), ("error", "ERR unknown command"))
        check("FLUSHALL", c.cmd("FLUSHALL"), "OK")
        check("DBSIZE after flush", c.cmd("DBSIZE"), 0)
        # FLUSHDB: one database here, so it clears everything just
        # like FLUSHALL. Both take an optional ASYNC/SYNC token;
        # anything else is a syntax error and flushes nothing.
        check("SET flushdb:a", c.cmd("SET", "flushdb:a", "1"), "OK")
        check("HSET flushdb:h", c.cmd("HSET", "flushdb:h", "f", "v"), 1)
        check("RPUSH flushdb:l", c.cmd("RPUSH", "flushdb:l", "x"), 1)
        check("FLUSHDB bogus option", c.cmd("FLUSHDB", "BOGUS"),
              ("error", "ERR syntax error"))
        check("FLUSHDB extra arg", c.cmd("FLUSHDB", "ASYNC", "extra"),
              ("error", "ERR syntax error"))
        check("FLUSHALL bogus option", c.cmd("FLUSHALL", "BOGUS"),
              ("error", "ERR syntax error"))
        check("DBSIZE after rejected flushes", c.cmd("DBSIZE"), 3)
        check("flushdb lowercase sync", c.cmd("flushdb", "sync"), "OK")
        check("DBSIZE after FLUSHDB", c.cmd("DBSIZE"), 0)
        check("GET after FLUSHDB", c.cmd("GET", "flushdb:a"), None)
        check("TYPE after FLUSHDB", c.cmd("TYPE", "flushdb:h"), "none")
        check("FLUSHDB empty", c.cmd("FLUSHDB"), "OK")
        check("SET flushall:async", c.cmd("SET", "flushall:async", "1"), "OK")
        check("FLUSHALL async lowercase", c.cmd("FLUSHALL", "async"), "OK")
        check("DBSIZE after FLUSHALL ASYNC", c.cmd("DBSIZE"), 0)
        check("COMMAND lists FLUSHDB", "FLUSHDB" in c.cmd("COMMAND"), True)
        # FLUSHDB invalidates a WATCH even on a key that never
        # existed, through the same flush generation as FLUSHALL.
        check("WATCH flushdb:never", c.cmd("WATCH", "flushdb:never"), "OK")
        check("SET flushdb:x", c.cmd("SET", "flushdb:x", "1"), "OK")
        check("FLUSHDB watch", c.cmd("FLUSHDB"), "OK")
        check("MULTI flushdb watch", c.cmd("MULTI"), "OK")
        check("MULTI flushdb SET queued", c.cmd("SET", "flushdb:y", "2"), "QUEUED")
        check("EXEC flushdb watch aborts", c.cmd("EXEC"), None)
        check("DBSIZE after FLUSHDB watch", c.cmd("DBSIZE"), 0)
        # RANDOMKEY: nil on an empty dataset, otherwise one of the
        # live keys, whatever type it holds. The dataset is empty
        # here (the FLUSHDB above), so build it up key by key.
        check("RANDOMKEY empty", c.cmd("RANDOMKEY"), None)
        check("RANDOMKEY extra arg", c.cmd("RANDOMKEY", "x"),
              ("error", "ERR wrong number of arguments for 'randomkey' command"))
        check("SET randomkey:only", c.cmd("SET", "randomkey:only", "1"), "OK")
        check("RANDOMKEY single key", c.cmd("RANDOMKEY"), "randomkey:only")
        check("randomkey lowercase", c.cmd("randomkey"), "randomkey:only")
        check("HSET randomkey:h", c.cmd("HSET", "randomkey:h", "f", "v"), 1)
        check("RPUSH randomkey:l", c.cmd("RPUSH", "randomkey:l", "x"), 1)
        picks = {c.cmd("RANDOMKEY") for _ in range(200)}
        check("RANDOMKEY picks only live keys",
              picks <= {"randomkey:only", "randomkey:h", "randomkey:l"}, True)
        check("RANDOMKEY reaches every key",
              picks == {"randomkey:only", "randomkey:h", "randomkey:l"}, True)
        check("COMMAND lists RANDOMKEY", "RANDOMKEY" in c.cmd("COMMAND"), True)
        # A read: RANDOMKEY does not invalidate a WATCH.
        check("WATCH randomkey:only", c.cmd("WATCH", "randomkey:only"), "OK")
        check("RANDOMKEY under watch in set",
              c.cmd("RANDOMKEY") in
              {"randomkey:only", "randomkey:h", "randomkey:l"}, True)
        check("MULTI randomkey watch", c.cmd("MULTI"), "OK")
        check("MULTI randomkey SET queued",
              c.cmd("SET", "randomkey:tx", "1"), "QUEUED")
        check("EXEC randomkey watch runs", c.cmd("EXEC"), ["OK"])
        check("DEL randomkey:tx", c.cmd("DEL", "randomkey:tx"), 1)
        # Expired keys are never picked: once the short-lived keys
        # lapse, only the survivor can come back, and a dataset of
        # only expired keys answers nil. The hash loses its last
        # field to field expiry, which deletes the key.
        check("SET randomkey:short PX",
              c.cmd("SET", "randomkey:short", "1", "PX", "50"), "OK")
        check("HSET randomkey:fh", c.cmd("HSET", "randomkey:fh", "f", "v"), 1)
        check("HPEXPIRE randomkey:fh",
              c.cmd("HPEXPIRE", "randomkey:fh", "50", "FIELDS", "1", "f"), [1])
        time.sleep(0.15)
        picks = {c.cmd("RANDOMKEY") for _ in range(50)}
        check("RANDOMKEY never picks expired",
              picks <= {"randomkey:only", "randomkey:h", "randomkey:l"}, True)
        check("DEL randomkey live keys",
              c.cmd("DEL", "randomkey:only", "randomkey:h", "randomkey:l"), 3)
        check("SET randomkey:gone PX",
              c.cmd("SET", "randomkey:gone", "1", "PX", "50"), "OK")
        time.sleep(0.15)
        check("RANDOMKEY only expired keys", c.cmd("RANDOMKEY"), None)
        check("DBSIZE after RANDOMKEY expiry purge", c.cmd("DBSIZE"), 0)
        # SELECT: cinder has one database, so 0 is the only valid
        # index; anything else is Redis's out-of-range error, as a
        # Redis configured with databases 1 answers.
        check("SELECT 0", c.cmd("SELECT", "0"), "OK")
        check("select 0 lowercase", c.cmd("select", "0"), "OK")
        check("SELECT 1 out of range", c.cmd("SELECT", "1"),
              ("error", "ERR DB index is out of range"))
        check("SELECT -1 out of range", c.cmd("SELECT", "-1"),
              ("error", "ERR DB index is out of range"))
        check("SELECT non-integer", c.cmd("SELECT", "foo"),
              ("error", "ERR value is not an integer or out of range"))
        check("SELECT no arg", c.cmd("SELECT"),
              ("error", "ERR wrong number of arguments for 'select' command"))
        check("SELECT extra arg", c.cmd("SELECT", "0", "1"),
              ("error", "ERR wrong number of arguments for 'select' command"))
        check("COMMAND lists SELECT", "SELECT" in c.cmd("COMMAND"), True)
        # Selecting database 0 moves nothing: the data is still here.
        check("SET select:k", c.cmd("SET", "select:k", "v"), "OK")
        check("SELECT 0 with data", c.cmd("SELECT", "0"), "OK")
        check("GET select:k after SELECT", c.cmd("GET", "select:k"), "v")
        check("DEL select:k", c.cmd("DEL", "select:k"), 1)
        # Inside MULTI, SELECT queues and runs at EXEC; a bad index
        # is an error element and the rest of the queue still runs.
        check("MULTI select", c.cmd("MULTI"), "OK")
        check("MULTI SELECT 0 queued", c.cmd("SELECT", "0"), "QUEUED")
        check("MULTI SELECT 3 queued", c.cmd("SELECT", "3"), "QUEUED")
        check("MULTI select SET queued", c.cmd("SET", "select:tx", "1"), "QUEUED")
        check("EXEC select", c.cmd("EXEC"),
              ["OK", ("error", "ERR DB index is out of range"), "OK"])
        check("DEL select:tx", c.cmd("DEL", "select:tx"), 1)
        # RESET: fresh connection state, +RESET reply.
        check("RESET plain", c.cmd("RESET"), "RESET")
        check("reset lowercase", c.cmd("reset"), "RESET")
        check("RESET extra arg", c.cmd("RESET", "x"),
              ("error", "ERR wrong number of arguments for 'reset' command"))
        check("COMMAND lists RESET", "RESET" in c.cmd("COMMAND"), True)
        # RESET clears the WATCH set: the watch below is dirtied by
        # the SET, so without the RESET the EXEC would abort nil.
        check("WATCH reset:k", c.cmd("WATCH", "reset:k"), "OK")
        check("SET reset:k dirties watch", c.cmd("SET", "reset:k", "1"), "OK")
        check("RESET clears watch", c.cmd("RESET"), "RESET")
        check("MULTI reset watch", c.cmd("MULTI"), "OK")
        check("MULTI reset SET queued", c.cmd("SET", "reset:tx", "1"), "QUEUED")
        check("EXEC after RESET runs", c.cmd("EXEC"), ["OK"])
        check("DEL reset keys", c.cmd("DEL", "reset:k", "reset:tx"), 2)
        # RESET inside MULTI runs at once (never QUEUED) and throws
        # the transaction away: the queued SET never lands and a
        # following EXEC has no transaction to run.
        check("MULTI reset discard", c.cmd("MULTI"), "OK")
        check("MULTI reset queued SET", c.cmd("SET", "reset:queued", "1"), "QUEUED")
        check("RESET inside MULTI", c.cmd("RESET"), "RESET")
        check("EXEC after RESET in MULTI", c.cmd("EXEC"),
              ("error", "ERR EXEC without MULTI"))
        check("GET reset:queued never landed", c.cmd("GET", "reset:queued"), None)
        # A wrong-argument RESET resets nothing: the transaction
        # in progress survives it and still executes.
        check("MULTI reset bad arg", c.cmd("MULTI"), "OK")
        check("MULTI reset bad arg SET queued",
              c.cmd("SET", "reset:q2", "1"), "QUEUED")
        check("RESET bad arg inside MULTI", c.cmd("RESET", "x"),
              ("error", "ERR wrong number of arguments for 'reset' command"))
        check("EXEC after bad RESET runs", c.cmd("EXEC"), ["OK"])
        check("DEL reset:q2", c.cmd("DEL", "reset:q2"), 1)
        # RESET is per-client: another client's transaction is
        # untouched by this client's RESET.
        c2 = Client(PORT)
        try:
            check("MULTI other client", c2.cmd("MULTI"), "OK")
            check("MULTI other client SET queued",
                  c2.cmd("SET", "reset:other", "1"), "QUEUED")
            check("RESET this client only", c.cmd("RESET"), "RESET")
            check("EXEC other client runs", c2.cmd("EXEC"), ["OK"])
        finally:
            c2.close()
        check("DEL reset:other", c.cmd("DEL", "reset:other"), 1)
        check("DBSIZE after SELECT/RESET", c.cmd("DBSIZE"), 0)
        # CLIENT: id/name/lib-info labels and the connection table,
        # as in Redis. HELLO SETNAME lands in the same name (proved
        # in the AUTH section below); RESET drops the labels.
        def client_fields(line):
            return dict(tok.split("=", 1) for tok in line.split())
        cid = c.cmd("CLIENT", "ID")
        check("CLIENT ID positive int", isinstance(cid, int) and cid > 0,
              True)
        check("CLIENT GETNAME unnamed", c.cmd("CLIENT", "GETNAME"), None)
        check("CLIENT SETNAME", c.cmd("CLIENT", "SETNAME", "worker-1"),
              "OK")
        check("CLIENT GETNAME", c.cmd("client", "getname"), "worker-1")
        check("CLIENT SETNAME bad name",
              c.cmd("CLIENT", "SETNAME", "bad name"),
              ("error", "ERR Client names cannot contain spaces, "
                        "newlines or special characters."))
        check("CLIENT GETNAME after bad SETNAME",
              c.cmd("CLIENT", "GETNAME"), "worker-1")
        check("CLIENT SETNAME empty clears",
              c.cmd("CLIENT", "SETNAME", ""), "OK")
        check("CLIENT GETNAME cleared", c.cmd("CLIENT", "GETNAME"), None)
        check("CLIENT SETNAME again",
              c.cmd("CLIENT", "SETNAME", "worker-1"), "OK")
        check("CLIENT SETINFO lib-name",
              c.cmd("CLIENT", "SETINFO", "lib-name", "testlib"), "OK")
        check("CLIENT SETINFO lib-ver",
              c.cmd("CLIENT", "SETINFO", "lib-ver", "1.2.3"), "OK")
        check("CLIENT SETINFO unknown attr",
              c.cmd("CLIENT", "SETINFO", "lib-foo", "x"),
              ("error", "ERR Unrecognized CLIENT SETINFO attribute "
                        "'lib-foo'"))
        check("CLIENT SETINFO bad value",
              c.cmd("CLIENT", "SETINFO", "lib-name", "bad value"),
              ("error", "ERR lib-name/lib-ver cannot contain spaces, "
                        "newlines or special characters."))
        cinfo = client_fields(c.cmd("CLIENT", "INFO"))
        check("CLIENT INFO id", cinfo.get("id"), str(cid))
        check("CLIENT INFO name", cinfo.get("name"), "worker-1")
        check("CLIENT INFO lib-name", cinfo.get("lib-name"), "testlib")
        check("CLIENT INFO lib-ver", cinfo.get("lib-ver"), "1.2.3")
        check("CLIENT INFO db", cinfo.get("db"), "0")
        check("CLIENT INFO flags", cinfo.get("flags"), "N")
        check("CLIENT INFO multi", cinfo.get("multi"), "-1")
        check("CLIENT INFO cmd", cinfo.get("cmd"), "client")
        check("CLIENT INFO user", cinfo.get("user"), "default")
        check("CLIENT INFO resp", cinfo.get("resp"), "2")
        check("CLIENT INFO addr",
              cinfo.get("addr", "").startswith("127.0.0.1:"), True)
        check("CLIENT INFO age/idle numeric",
              cinfo.get("age", "").isdigit()
              and cinfo.get("idle", "").isdigit(), True)
        clist = c.cmd("CLIENT", "LIST")
        check("CLIENT LIST has self",
              f"id={cid} " in clist and "name=worker-1" in clist, True)
        check("CLIENT LIST TYPE normal has self",
              f"id={cid} " in c.cmd("CLIENT", "LIST", "TYPE", "normal"),
              True)
        check("CLIENT LIST TYPE replica lacks self",
              f"id={cid} " in c.cmd("CLIENT", "LIST", "TYPE", "replica"),
              False)
        check("CLIENT LIST TYPE pubsub empty",
              c.cmd("CLIENT", "LIST", "TYPE", "pubsub"), "")
        by_id = c.cmd("CLIENT", "LIST", "ID", str(cid))
        check("CLIENT LIST ID self one line",
              by_id.count("\n"), 1)
        check("CLIENT LIST ID self fields",
              client_fields(by_id).get("name"), "worker-1")
        check("CLIENT LIST ID unknown empty",
              c.cmd("CLIENT", "LIST", "ID", "999999999"), "")
        check("CLIENT LIST TYPE bogus",
              c.cmd("CLIENT", "LIST", "TYPE", "bogus"),
              ("error", "ERR Unknown client type 'bogus'"))
        check("CLIENT LIST ID not a number",
              c.cmd("CLIENT", "LIST", "ID", "x"),
              ("error", "ERR Client ID must be a number"))
        check("CLIENT LIST syntax",
              c.cmd("CLIENT", "LIST", "FOO"),
              ("error", "ERR syntax error"))
        check("CLIENT no subcommand", c.cmd("CLIENT"),
              ("error", "ERR wrong number of arguments for 'client' "
                        "command"))
        unknown_client = ("error", "ERR Unknown subcommand or wrong "
                                   "number of arguments for 'CLIENT'. "
                                   "Try CLIENT HELP.")
        check("CLIENT unknown subcommand", c.cmd("CLIENT", "TRACKING"),
              unknown_client)
        check("CLIENT KILL bare syntax", c.cmd("CLIENT", "KILL"),
              ("error", "ERR syntax error"))
        check("CLIENT ID extra arg", c.cmd("CLIENT", "ID", "x"),
              unknown_client)
        chelp = c.cmd("CLIENT", "HELP")
        check("CLIENT HELP lists ID",
              any(line.startswith("ID") for line in chelp), True)
        check("CLIENT HELP lists KILL",
              any(line.startswith("KILL") for line in chelp), True)
        check("COMMAND lists CLIENT", "CLIENT" in c.cmd("COMMAND"), True)
        # A second connection has its own id and name; LIST sees both.
        c2 = Client(PORT)
        try:
            cid2 = c2.cmd("CLIENT", "ID")
            check("CLIENT ID distinct", cid2 != cid, True)
            check("CLIENT SETNAME other",
                  c2.cmd("CLIENT", "SETNAME", "other-2"), "OK")
            both = c.cmd("CLIENT", "LIST", "ID", str(cid), str(cid2))
            check("CLIENT LIST ID both lines", both.count("\n"), 2)
            check("CLIENT LIST ID both names",
                  "name=worker-1" in both and "name=other-2" in both,
                  True)
        finally:
            c2.close()
        # CLIENT KILL: terminate other connections by filter, as in
        # Redis. Filters AND together, SKIPME defaults to yes in the
        # filter form (the old ip:port form can kill the caller),
        # and the answer is how many connections were terminated.
        def expect_closed(name, cl):
            try:
                cl.cmd("PING")
                closed = False
            except (EOFError, ConnectionResetError, BrokenPipeError):
                closed = True
            check(name, closed, True)
        victim = Client(PORT)
        vid = victim.cmd("CLIENT", "ID")
        vinfo = client_fields(victim.cmd("CLIENT", "INFO"))
        check("CLIENT KILL unknown ID",
              c.cmd("CLIENT", "KILL", "ID", "999999999"), 0)
        check("CLIENT KILL ID type mismatch",
              c.cmd("CLIENT", "KILL", "ID", str(vid), "TYPE", "replica"), 0)
        check("CLIENT KILL ID user mismatch",
              c.cmd("CLIENT", "KILL", "ID", str(vid), "USER", "nosuch"), 0)
        check("CLIENT KILL ID addr mismatch",
              c.cmd("CLIENT", "KILL", "ID", str(vid),
                    "ADDR", "127.0.0.1:1"), 0)
        check("CLIENT KILL ID laddr mismatch",
              c.cmd("CLIENT", "KILL", "ID", str(vid),
                    "LADDR", "127.0.0.1:1"), 0)
        check("CLIENT KILL MAXAGE huge",
              c.cmd("CLIENT", "KILL", "ID", str(vid),
                    "MAXAGE", "999999"), 0)
        check("CLIENT KILL victim alive after misses",
              victim.cmd("PING"), "PONG")
        check("CLIENT KILL ID not a number",
              c.cmd("CLIENT", "KILL", "ID", "x"),
              ("error", "ERR Client ID must be a number"))
        check("CLIENT KILL TYPE bogus",
              c.cmd("CLIENT", "KILL", "TYPE", "bogus"),
              ("error", "ERR Unknown client type 'bogus'"))
        check("CLIENT KILL SKIPME bogus",
              c.cmd("CLIENT", "KILL", "SKIPME", "maybe"),
              ("error", "ERR syntax error"))
        check("CLIENT KILL MAXAGE negative",
              c.cmd("CLIENT", "KILL", "MAXAGE", "-1"),
              ("error", "ERR syntax error"))
        check("CLIENT KILL unknown option",
              c.cmd("CLIENT", "KILL", "FOO", "bar"),
              ("error", "ERR syntax error"))
        check("CLIENT KILL dangling option",
              c.cmd("CLIENT", "KILL", "ID", str(vid), "TYPE"),
              ("error", "ERR syntax error"))
        check("CLIENT KILL victim alive after errors",
              victim.cmd("PING"), "PONG")
        # Every filter matching at once kills exactly the victim;
        # the addr/laddr LIST prints are the ones KILL accepts.
        check("CLIENT KILL all filters",
              c.cmd("CLIENT", "KILL", "ID", str(vid), "TYPE", "normal",
                    "USER", "default", "ADDR", vinfo["addr"],
                    "LADDR", vinfo["laddr"], "MAXAGE", "999999",
                    "SKIPME", "yes"), 0)
        # (MAXAGE above is the one filter that cannot match a fresh
        # connection; without it the same kill lands.)
        check("CLIENT KILL all matching filters",
              c.cmd("CLIENT", "KILL", "ID", str(vid), "TYPE", "normal",
                    "USER", "default", "ADDR", vinfo["addr"],
                    "LADDR", vinfo["laddr"]), 1)
        expect_closed("CLIENT KILL victim closed", victim)
        victim.close()
        check("CLIENT LIST killed ID gone",
              c.cmd("CLIENT", "LIST", "ID", str(vid)), "")
        check("CLIENT KILL same ID again",
              c.cmd("CLIENT", "KILL", "ID", str(vid)), 0)
        # Old form: CLIENT KILL <ip:port>.
        victim = Client(PORT)
        vaddr = client_fields(victim.cmd("CLIENT", "INFO"))["addr"]
        check("CLIENT KILL old form", c.cmd("CLIENT", "KILL", vaddr), 1)
        expect_closed("CLIENT KILL old form closed", victim)
        victim.close()
        # TYPE pubsub matches nothing; TYPE normal kills the other
        # normal connection and SKIPME (default yes) spares the caller.
        victim = Client(PORT)
        check("CLIENT KILL TYPE pubsub",
              c.cmd("CLIENT", "KILL", "TYPE", "pubsub"), 0)
        check("CLIENT KILL TYPE normal",
              c.cmd("CLIENT", "KILL", "TYPE", "normal"), 1)
        expect_closed("CLIENT KILL TYPE normal closed", victim)
        victim.close()
        check("CLIENT KILL caller spared by SKIPME", c.cmd("PING"), "PONG")
        # MAXAGE 0: older than zero seconds is every connection
        # that has existed at all; the caller is still skipped.
        victim = Client(PORT)
        victim.cmd("PING")
        time.sleep(0.02)
        check("CLIENT KILL MAXAGE 0",
              c.cmd("CLIENT", "KILL", "MAXAGE", "0"), 1)
        expect_closed("CLIENT KILL MAXAGE 0 closed", victim)
        victim.close()
        # A victim parked on a blocking command is dropped with its
        # parked request, and the key it waited on stays usable.
        victim = Client(PORT)
        vid = victim.cmd("CLIENT", "ID")
        blocked = {}
        def blocked_victim():
            try:
                blocked["r"] = victim.cmd("BLPOP", "kill:empty", "0")
            except (EOFError, ConnectionResetError, BrokenPipeError):
                blocked["r"] = "closed"
        bt = threading.Thread(target=blocked_victim)
        bt.start()
        time.sleep(0.3)
        check("CLIENT KILL blocked victim",
              c.cmd("CLIENT", "KILL", "ID", str(vid)), 1)
        bt.join(timeout=6)
        check("CLIENT KILL blocked victim released", bt.is_alive(), False)
        check("CLIENT KILL blocked victim saw close",
              blocked.get("r"), "closed")
        victim.close()
        check("RPUSH after blocked kill", c.cmd("RPUSH", "kill:empty", "x"), 1)
        check("LPOP after blocked kill", c.cmd("LPOP", "kill:empty"), "x")
        # A victim inside MULTI drops its queue with it: the queued
        # SET never lands.
        victim = Client(PORT)
        vid = victim.cmd("CLIENT", "ID")
        check("MULTI kill victim", victim.cmd("MULTI"), "OK")
        check("MULTI kill victim queued",
              victim.cmd("SET", "kill:queued", "1"), "QUEUED")
        check("CLIENT KILL MULTI victim",
              c.cmd("CLIENT", "KILL", "ID", str(vid)), 1)
        expect_closed("CLIENT KILL MULTI victim closed", victim)
        victim.close()
        check("GET kill:queued never landed",
              c.cmd("GET", "kill:queued"), None)
        # Killing yourself: SKIPME yes (explicit or default) spares
        # you; SKIPME no answers the count first, then closes, and
        # commands pipelined behind the KILL never run.
        sk = Client(PORT)
        skid = sk.cmd("CLIENT", "ID")
        check("CLIENT KILL self SKIPME yes",
              sk.cmd("CLIENT", "KILL", "ID", str(skid), "SKIPME", "yes"), 0)
        check("CLIENT KILL self alive", sk.cmd("PING"), "PONG")
        sk.s.sendall(b"*6\r\n$6\r\nCLIENT\r\n$4\r\nKILL\r\n"
                     b"$2\r\nID\r\n$" + str(len(str(skid))).encode() +
                     b"\r\n" + str(skid).encode() +
                     b"\r\n$6\r\nSKIPME\r\n$2\r\nno\r\n"
                     b"*3\r\n$3\r\nSET\r\n$14\r\nkill:pipelined\r\n"
                     b"$1\r\n1\r\n")
        check("CLIENT KILL self SKIPME no count", sk._read_reply(), 1)
        expect_closed("CLIENT KILL self closed", sk)
        sk.close()
        check("GET kill:pipelined never landed",
              c.cmd("GET", "kill:pipelined"), None)
        # The old form naming your own address kills you too.
        sk = Client(PORT)
        skaddr = client_fields(sk.cmd("CLIENT", "INFO"))["addr"]
        check("CLIENT KILL old form self", sk.cmd("CLIENT", "KILL", skaddr), 1)
        expect_closed("CLIENT KILL old form self closed", sk)
        sk.close()
        # Inside MULTI, KILL queues and runs at EXEC: a victim dies
        # only then, and a self-kill answers the EXEC array first.
        victim = Client(PORT)
        vid = victim.cmd("CLIENT", "ID")
        check("MULTI kill", c.cmd("MULTI"), "OK")
        check("MULTI CLIENT KILL queued",
              c.cmd("CLIENT", "KILL", "ID", str(vid)), "QUEUED")
        check("CLIENT KILL victim alive before EXEC",
              victim.cmd("PING"), "PONG")
        check("EXEC kill", c.cmd("EXEC"), [1])
        expect_closed("CLIENT KILL EXEC victim closed", victim)
        victim.close()
        sk = Client(PORT)
        skid = sk.cmd("CLIENT", "ID")
        check("MULTI self kill", sk.cmd("MULTI"), "OK")
        check("MULTI self CLIENT KILL queued",
              sk.cmd("CLIENT", "KILL", "ID", str(skid), "SKIPME", "no"),
              "QUEUED")
        check("EXEC self kill array", sk.cmd("EXEC"), [1])
        expect_closed("CLIENT KILL EXEC self closed", sk)
        sk.close()
        # CLIENT PAUSE/UNPAUSE: hold commands unexecuted, as in
        # Redis. ALL (the default) holds everything but CLIENT
        # itself (and AUTH/HELLO/QUIT/RESET); WRITE holds only
        # writes, reads keep answering. Held commands stay in
        # order and run when the pause ends, by UNPAUSE or timeout.
        import select as _select
        def send_raw(cl, *args):
            parts = [f"*{len(args)}\r\n".encode()]
            for a in args:
                b = str(a).encode()
                parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
            cl.s.sendall(b"".join(parts))
        def no_reply(cl, wait=0.3):
            if cl.buf:
                return False
            r, _, _ = _select.select([cl.s], [], [], wait)
            return not r
        check("CLIENT HELP lists PAUSE",
              any(line.startswith("PAUSE") for line in c.cmd("CLIENT", "HELP")),
              True)
        check("CLIENT HELP lists UNPAUSE",
              any(line.startswith("UNPAUSE")
                  for line in c.cmd("CLIENT", "HELP")), True)
        check("CLIENT PAUSE no timeout", c.cmd("CLIENT", "PAUSE"),
              unknown_client)
        check("CLIENT PAUSE negative", c.cmd("CLIENT", "PAUSE", "-1"),
              ("error", "ERR timeout is negative"))
        check("CLIENT PAUSE not a number", c.cmd("CLIENT", "PAUSE", "x"),
              ("error", "ERR value is not an integer or out of range"))
        check("CLIENT PAUSE bogus mode",
              c.cmd("CLIENT", "PAUSE", "100", "bogus"),
              ("error", "ERR syntax error"))
        check("CLIENT PAUSE extra arg",
              c.cmd("CLIENT", "PAUSE", "100", "ALL", "extra"),
              unknown_client)
        check("CLIENT UNPAUSE extra arg",
              c.cmd("CLIENT", "UNPAUSE", "x"), unknown_client)
        check("CLIENT UNPAUSE not paused", c.cmd("CLIENT", "UNPAUSE"),
              "OK")
        check("CLIENT PAUSE 0", c.cmd("CLIENT", "PAUSE", "0"), "OK")
        check("PING after PAUSE 0", c.cmd("PING"), "PONG")
        v = Client(PORT)
        try:
            # ALL: another client's SET and PING wait; CLIENT on the
            # pausing connection still answers, and UNPAUSE releases
            # the held commands in order.
            check("SET pause:all before", c.cmd("SET", "pause:all", "0"),
                  "OK")
            check("CLIENT PAUSE all", c.cmd("CLIENT", "PAUSE", "10000"),
                  "OK")
            send_raw(v, "SET", "pause:all", "1")
            send_raw(v, "PING")
            check("CLIENT PAUSE all holds SET/PING", no_reply(v), True)
            check("CLIENT exempt during PAUSE",
                  isinstance(c.cmd("CLIENT", "ID"), int), True)
            check("CLIENT LIST exempt during PAUSE",
                  "id=" in c.cmd("CLIENT", "LIST"), True)
            check("CLIENT UNPAUSE", c.cmd("CLIENT", "UNPAUSE"), "OK")
            check("held SET runs after UNPAUSE", v._read_reply(), "OK")
            check("held PING runs after UNPAUSE", v._read_reply(),
                  "PONG")
            check("GET pause:all", c.cmd("GET", "pause:all"), "1")
            # Pipelined behind the PAUSE on the same connection: the
            # SET waits too, and another connection unpauses it.
            send_raw(v, "CLIENT", "PAUSE", "10000")
            send_raw(v, "SET", "pause:pipe", "1")
            check("pipelined PAUSE answers", v._read_reply(), "OK")
            check("pipelined SET held", no_reply(v), True)
            check("UNPAUSE from other client",
                  c.cmd("CLIENT", "UNPAUSE"), "OK")
            check("pipelined SET runs", v._read_reply(), "OK")
            check("GET pause:pipe", c.cmd("GET", "pause:pipe"), "1")
            # WRITE: reads answer, writes wait, and a read pipelined
            # behind a held write waits with it (order is kept).
            check("CLIENT PAUSE write",
                  c.cmd("CLIENT", "PAUSE", "10000", "WRITE"), "OK")
            check("GET during WRITE pause", v.cmd("GET", "pause:all"),
                  "1")
            check("PING during WRITE pause", v.cmd("PING"), "PONG")
            send_raw(v, "SET", "pause:write", "2")
            send_raw(v, "PING")
            check("WRITE pause holds SET and pipelined PING",
                  no_reply(v), True)
            check("UNPAUSE write", c.cmd("CLIENT", "UNPAUSE"), "OK")
            check("held write SET runs", v._read_reply(), "OK")
            check("held write PING runs", v._read_reply(), "PONG")
            check("GET pause:write", c.cmd("GET", "pause:write"), "2")
            # EXEC cannot sneak queued writes past a WRITE pause.
            check("MULTI before WRITE pause", v.cmd("MULTI"), "OK")
            check("queued SET before WRITE pause",
                  v.cmd("SET", "pause:exec", "1"), "QUEUED")
            check("CLIENT PAUSE write for EXEC",
                  c.cmd("CLIENT", "PAUSE", "10000", "write"), "OK")
            send_raw(v, "EXEC")
            check("WRITE pause holds EXEC", no_reply(v), True)
            check("UNPAUSE for EXEC", c.cmd("CLIENT", "UNPAUSE"), "OK")
            check("held EXEC runs", v._read_reply(), ["OK"])
            check("GET pause:exec", c.cmd("GET", "pause:exec"), "1")
            # A write inside MULTI is held before it can queue.
            check("MULTI for held queue", v.cmd("MULTI"), "OK")
            check("CLIENT PAUSE write for queue",
                  c.cmd("CLIENT", "PAUSE", "10000", "WRITE"), "OK")
            send_raw(v, "SET", "pause:queued", "1")
            check("WRITE pause holds queueing SET", no_reply(v), True)
            check("UNPAUSE for queue", c.cmd("CLIENT", "UNPAUSE"), "OK")
            check("held SET queues after UNPAUSE", v._read_reply(),
                  "QUEUED")
            check("EXEC held queue", v.cmd("EXEC"), ["OK"])
            # Re-PAUSE never shortens or downgrades: WRITE then ALL
            # upgrades, a short WRITE after that changes nothing.
            check("CLIENT PAUSE write again",
                  c.cmd("CLIENT", "PAUSE", "10000", "WRITE"), "OK")
            check("CLIENT PAUSE all upgrade",
                  c.cmd("CLIENT", "PAUSE", "10000", "ALL"), "OK")
            send_raw(v, "GET", "pause:all")
            check("ALL upgrade holds GET", no_reply(v), True)
            check("CLIENT PAUSE short write no downgrade",
                  c.cmd("CLIENT", "PAUSE", "10", "WRITE"), "OK")
            check("still held after short WRITE", no_reply(v), True)
            check("UNPAUSE upgrade", c.cmd("CLIENT", "UNPAUSE"), "OK")
            check("held GET runs after UNPAUSE", v._read_reply(), "1")
            # Timeout expiry releases held commands on its own.
            check("CLIENT PAUSE short", c.cmd("CLIENT", "PAUSE", "400"),
                  "OK")
            t0 = time.time()
            send_raw(v, "PING")
            check("held PING after timeout", v._read_reply(), "PONG")
            check("pause timeout honoured",
                  0.25 <= time.time() - t0 < 4, True)
            # PAUSE queued in MULTI starts at EXEC.
            check("MULTI pause", c.cmd("MULTI"), "OK")
            check("MULTI CLIENT PAUSE queued",
                  c.cmd("CLIENT", "PAUSE", "10000"), "QUEUED")
            check("PING before EXEC pause", v.cmd("PING"), "PONG")
            check("EXEC pause", c.cmd("EXEC"), ["OK"])
            send_raw(v, "PING")
            check("EXEC PAUSE holds PING", no_reply(v), True)
            check("UNPAUSE EXEC pause", c.cmd("CLIENT", "UNPAUSE"),
                  "OK")
            check("held PING after EXEC pause", v._read_reply(),
                  "PONG")
            # A client that disconnects while its command is held is
            # dropped with the held command, not parked until the
            # pause ends.
            gone = Client(PORT)
            gid = gone.cmd("CLIENT", "ID")
            check("CLIENT PAUSE for disconnect",
                  c.cmd("CLIENT", "PAUSE", "10000"), "OK")
            send_raw(gone, "SET", "pause:gone", "1")
            check("disconnect SET held", no_reply(gone), True)
            gone.close()
            time.sleep(0.3)
            check("held client gone after disconnect",
                  c.cmd("CLIENT", "LIST", "ID", str(gid)), "")
            check("UNPAUSE disconnect", c.cmd("CLIENT", "UNPAUSE"),
                  "OK")
            check("GET pause:gone never landed",
                  c.cmd("GET", "pause:gone"), None)
            check("DEL pause keys",
                  c.cmd("DEL", "pause:all", "pause:pipe", "pause:write",
                        "pause:exec", "pause:queued"), 5)
        finally:
            # Never leave the server paused for the rest of the run.
            try:
                c.cmd("CLIENT", "UNPAUSE")
            except Exception:
                pass
            v.close()
        # CLIENT TRACKING / NO-EVICT / NO-TOUCH: server-assisted
        # client-side caching. Default mode records the keys a
        # tracking connection reads (misses too) and sends
        # ["invalidate", [key, ...]] when one really changes;
        # BCAST invalidates by prefix with no read table;
        # OPTIN/OPTOUT gate recording through CLIENT CACHING;
        # NOLOOP spares the writer's own cache; REDIRECT delivers
        # to another connection. RESP2 has no push type and there
        # is no pub/sub channel, so the message is a plain array
        # on the target connection.
        t = Client(PORT)
        try:
            check("CLIENT HELP lists TRACKING",
                  any(line.startswith("TRACKING")
                      for line in c.cmd("CLIENT", "HELP")), True)
            check("CLIENT HELP lists NO-EVICT",
                  any(line.startswith("NO-EVICT")
                      for line in c.cmd("CLIENT", "HELP")), True)
            check("CLIENT HELP lists NO-TOUCH",
                  any(line.startswith("NO-TOUCH")
                      for line in c.cmd("CLIENT", "HELP")), True)
            check("TRACKINGINFO off", t.cmd("CLIENT", "TRACKINGINFO"),
                  ["flags", ["off"], "redirect", -1, "prefixes", []])
            check("GETREDIR off", t.cmd("CLIENT", "GETREDIR"), -1)
            check("CACHING without OPTIN",
                  t.cmd("CLIENT", "CACHING", "YES"),
                  ("error", "ERR CLIENT CACHING can be called only when "
                            "the client is in OPTIN or OPTOUT mode"))
            check("TRACKING no arg", t.cmd("CLIENT", "TRACKING"),
                  unknown_client)
            check("TRACKING bogus", t.cmd("CLIENT", "TRACKING", "MAYBE"),
                  ("error", "ERR syntax error"))
            check("TRACKING PREFIX without BCAST",
                  t.cmd("CLIENT", "TRACKING", "ON", "PREFIX", "tr:"),
                  ("error", "ERR PREFIX option requires BCAST mode to "
                            "be enabled"))
            check("TRACKING OPTIN OPTOUT",
                  t.cmd("CLIENT", "TRACKING", "ON", "OPTIN", "OPTOUT"),
                  ("error", "ERR You can't specify both OPTIN and OPTOUT"))
            check("TRACKING BCAST OPTIN",
                  t.cmd("CLIENT", "TRACKING", "ON", "BCAST", "OPTIN"),
                  ("error", "ERR OPTIN or OPTOUT options are not "
                            "compatible with BCAST"))
            check("TRACKING REDIRECT missing client",
                  t.cmd("CLIENT", "TRACKING", "ON", "REDIRECT", "999999"),
                  ("error", "ERR The client ID you want redirect to "
                            "does not exist"))
            check("TRACKING REDIRECT not a number",
                  t.cmd("CLIENT", "TRACKING", "ON", "REDIRECT", "x"),
                  ("error", "ERR syntax error"))
            check("TRACKING OFF extra arg",
                  t.cmd("CLIENT", "TRACKING", "OFF", "x"),
                  ("error", "ERR syntax error"))
            # Default mode: reads are recorded, changes invalidate.
            check("SET tr:k", c.cmd("SET", "tr:k", "v1"), "OK")
            check("TRACKING ON", t.cmd("CLIENT", "TRACKING", "ON"), "OK")
            check("TRACKINGINFO on", t.cmd("CLIENT", "TRACKINGINFO"),
                  ["flags", ["on"], "redirect", -1, "prefixes", []])
            check("tracking flag in INFO",
                  "t" in client_fields(
                      t.cmd("CLIENT", "INFO"))["flags"], True)
            check("GET tr:k tracked", t.cmd("GET", "tr:k"), "v1")
            check("GET tr:missing tracked", t.cmd("GET", "tr:missing"),
                  None)
            check("SET tr:other untracked",
                  c.cmd("SET", "tr:other", "x"), "OK")
            check("no invalidation for untracked", no_reply(t), True)
            check("SET tr:k by other", c.cmd("SET", "tr:k", "v2"), "OK")
            check("invalidate tr:k", t._read_reply(),
                  ["invalidate", ["tr:k"]])
            check("SET tr:missing by other",
                  c.cmd("SET", "tr:missing", "x"), "OK")
            check("invalidate tr:missing", t._read_reply(),
                  ["invalidate", ["tr:missing"]])
            # Once invalidated, a key leaves the table until re-read.
            check("SET tr:k again", c.cmd("SET", "tr:k", "v3"), "OK")
            check("no second invalidation without re-read",
                  no_reply(t), True)
            check("re-read tr:k", t.cmd("GET", "tr:k"), "v3")
            check("DEL tr:k", c.cmd("DEL", "tr:k"), 1)
            check("invalidate on DEL", t._read_reply(),
                  ["invalidate", ["tr:k"]])
            # A no-op write changes nothing and invalidates nothing.
            check("SADD tr:s", c.cmd("SADD", "tr:s", "m"), 1)
            check("SMEMBERS tr:s tracked", t.cmd("SMEMBERS", "tr:s"),
                  ["m"])
            check("SADD same member no-op",
                  c.cmd("SADD", "tr:s", "m"), 0)
            check("no invalidation for no-op", no_reply(t), True)
            # Own write without NOLOOP invalidates after the reply.
            check("own SET tr:s member", t.cmd("SADD", "tr:s", "n"), 1)
            check("invalidate own write", t._read_reply(),
                  ["invalidate", ["tr:s"]])
            # Expiry invalidates (lazy purge on the next access).
            check("SET tr:exp", c.cmd("SET", "tr:exp", "v", "PX", "300"),
                  "OK")
            check("GET tr:exp tracked", t.cmd("GET", "tr:exp"), "v")
            time.sleep(0.45)
            check("GET tr:exp expired", c.cmd("GET", "tr:exp"), None)
            check("invalidate on expiry", t._read_reply(),
                  ["invalidate", ["tr:exp"]])
            # FLUSHDB invalidates everything with a nil key list.
            check("GET tr:other tracked", t.cmd("GET", "tr:other"), "x")
            check("FLUSHDB tracking", c.cmd("FLUSHDB"), "OK")
            check("invalidate flush", t._read_reply(),
                  ["invalidate", None])
            check("TRACKING OFF", t.cmd("CLIENT", "TRACKING", "OFF"),
                  "OK")
            check("SET after TRACKING OFF", c.cmd("SET", "tr:k", "v"),
                  "OK")
            check("no invalidation after OFF", no_reply(t), True)
            # NOLOOP: own writes spare the cache, others do not.
            check("TRACKING ON NOLOOP",
                  t.cmd("CLIENT", "TRACKING", "ON", "NOLOOP"), "OK")
            check("TRACKINGINFO noloop", t.cmd("CLIENT", "TRACKINGINFO"),
                  ["flags", ["on", "noloop"], "redirect", -1,
                   "prefixes", []])
            check("GET tr:k noloop", t.cmd("GET", "tr:k"), "v")
            check("own SET noloop", t.cmd("SET", "tr:k", "mine"), "OK")
            check("no invalidation own write noloop", no_reply(t), True)
            check("other SET noloop", c.cmd("SET", "tr:k", "theirs"),
                  "OK")
            check("invalidate other write noloop", t._read_reply(),
                  ["invalidate", ["tr:k"]])
            # BCAST: prefix invalidation with no read table.
            check("TRACKING ON BCAST PREFIX",
                  t.cmd("CLIENT", "TRACKING", "ON", "BCAST",
                        "PREFIX", "tr:"), "OK")
            check("TRACKINGINFO bcast", t.cmd("CLIENT", "TRACKINGINFO"),
                  ["flags", ["on", "bcast"], "redirect", -1,
                   "prefixes", ["tr:"]])
            check("SET tr:bcast unread", c.cmd("SET", "tr:bcast", "1"),
                  "OK")
            check("invalidate bcast", t._read_reply(),
                  ["invalidate", ["tr:bcast"]])
            check("SET zz:bcast", c.cmd("SET", "zz:bcast", "1"), "OK")
            check("no invalidation outside prefix", no_reply(t), True)
            check("TRACKING ON BCAST default prefix",
                  t.cmd("CLIENT", "TRACKING", "ON", "BCAST"), "OK")
            check("TRACKINGINFO bcast default",
                  t.cmd("CLIENT", "TRACKINGINFO"),
                  ["flags", ["on", "bcast"], "redirect", -1,
                   "prefixes", [""]])
            check("SET zz:bcast again", c.cmd("SET", "zz:bcast", "2"),
                  "OK")
            check("invalidate bcast all", t._read_reply(),
                  ["invalidate", ["zz:bcast"]])
            # OPTIN: only reads after CLIENT CACHING YES record.
            check("TRACKING ON OPTIN",
                  t.cmd("CLIENT", "TRACKING", "ON", "OPTIN"), "OK")
            check("GET tr:k optin uncached", t.cmd("GET", "tr:k"),
                  "theirs")
            check("SET tr:k optin", c.cmd("SET", "tr:k", "x"), "OK")
            check("no invalidation optin uncached", no_reply(t), True)
            check("CACHING YES", t.cmd("CLIENT", "CACHING", "YES"), "OK")
            check("GET tr:k optin cached", t.cmd("GET", "tr:k"), "x")
            check("GET tr:other optin after caching consumed",
                  t.cmd("GET", "tr:other"), None)
            check("SET tr:k optin cached", c.cmd("SET", "tr:k", "y"),
                  "OK")
            check("invalidate optin cached", t._read_reply(),
                  ["invalidate", ["tr:k"]])
            check("SET tr:other optin", c.cmd("SET", "tr:other", "z"),
                  "OK")
            check("no invalidation caching consumed", no_reply(t), True)
            # OPTOUT: reads record unless CLIENT CACHING NO.
            check("TRACKING ON OPTOUT",
                  t.cmd("CLIENT", "TRACKING", "ON", "OPTOUT"), "OK")
            check("CACHING NO", t.cmd("CLIENT", "CACHING", "NO"), "OK")
            check("GET tr:k optout skipped", t.cmd("GET", "tr:k"), "y")
            check("SET tr:k optout", c.cmd("SET", "tr:k", "1"), "OK")
            check("no invalidation optout skipped", no_reply(t), True)
            check("GET tr:k optout plain", t.cmd("GET", "tr:k"), "1")
            check("SET tr:k optout plain", c.cmd("SET", "tr:k", "2"),
                  "OK")
            check("invalidate optout plain", t._read_reply(),
                  ["invalidate", ["tr:k"]])
            check("CACHING bogus", t.cmd("CLIENT", "CACHING", "MAYBE"),
                  ("error", "ERR syntax error"))
            # REDIRECT: messages land on the target connection.
            redir = Client(PORT)
            rid = redir.cmd("CLIENT", "ID")
            check("TRACKING ON REDIRECT",
                  t.cmd("CLIENT", "TRACKING", "ON", "REDIRECT",
                        str(rid)), "OK")
            check("GETREDIR", t.cmd("CLIENT", "GETREDIR"), rid)
            check("GET tr:k redirect", t.cmd("GET", "tr:k"), "2")
            check("SET tr:k redirect", c.cmd("SET", "tr:k", "3"), "OK")
            check("invalidate on redirect target", redir._read_reply(),
                  ["invalidate", ["tr:k"]])
            check("no invalidation on tracking conn", no_reply(t), True)
            # Target gone: delivery falls back to the tracking
            # connection, flagged R in CLIENT INFO.
            check("GET tr:k redirect again", t.cmd("GET", "tr:k"), "3")
            redir.close()
            time.sleep(0.3)
            check("SET tr:k redirect gone", c.cmd("SET", "tr:k", "4"),
                  "OK")
            check("invalidate fallback to tracking conn",
                  t._read_reply(), ["invalidate", ["tr:k"]])
            check("redirect gone flag R",
                  "R" in client_fields(
                      t.cmd("CLIENT", "INFO"))["flags"], True)
            check("TRACKING OFF redirect",
                  t.cmd("CLIENT", "TRACKING", "OFF"), "OK")
            # Inside MULTI, TRACKING queues and the queued read
            # records at EXEC.
            check("MULTI tracking", t.cmd("MULTI"), "OK")
            check("MULTI TRACKING queued",
                  t.cmd("CLIENT", "TRACKING", "ON"), "QUEUED")
            check("MULTI GET queued", t.cmd("GET", "tr:k"), "QUEUED")
            check("EXEC tracking", t.cmd("EXEC"), ["OK", "4"])
            check("SET tr:k after EXEC", c.cmd("SET", "tr:k", "5"),
                  "OK")
            check("invalidate EXEC read", t._read_reply(),
                  ["invalidate", ["tr:k"]])
            check("TRACKING OFF multi",
                  t.cmd("CLIENT", "TRACKING", "OFF"), "OK")
            # NO-EVICT: recorded flag (cinder evicts no clients).
            check("NO-EVICT ON", t.cmd("CLIENT", "NO-EVICT", "ON"), "OK")
            check("no-evict flag e",
                  "e" in client_fields(
                      t.cmd("CLIENT", "INFO"))["flags"], True)
            check("NO-EVICT bogus", t.cmd("CLIENT", "NO-EVICT", "MAYBE"),
                  ("error", "ERR syntax error"))
            check("NO-EVICT extra arg",
                  t.cmd("CLIENT", "NO-EVICT", "ON", "x"), unknown_client)
            check("NO-EVICT OFF", t.cmd("CLIENT", "NO-EVICT", "OFF"),
                  "OK")
            check("no-evict flag cleared",
                  "e" in client_fields(
                      t.cmd("CLIENT", "INFO"))["flags"], False)
            # NO-TOUCH: accesses do not move the idle stamp, but a
            # key created under it is not born idle.
            check("SET nt:k", c.cmd("SET", "nt:k", "v"), "OK")
            time.sleep(1.15)
            check("NO-TOUCH ON", t.cmd("CLIENT", "NO-TOUCH", "ON"), "OK")
            check("no-touch flag T",
                  "T" in client_fields(
                      t.cmd("CLIENT", "INFO"))["flags"], True)
            check("GET nt:k no-touch", t.cmd("GET", "nt:k"), "v")
            check("IDLETIME not reset by no-touch GET",
                  c.cmd("OBJECT", "IDLETIME", "nt:k") >= 1, True)
            check("SET nt:new no-touch", t.cmd("SET", "nt:new", "v"),
                  "OK")
            check("IDLETIME fresh under no-touch",
                  c.cmd("OBJECT", "IDLETIME", "nt:new"), 0)
            check("NO-TOUCH OFF", t.cmd("CLIENT", "NO-TOUCH", "OFF"),
                  "OK")
            check("GET nt:k touch", t.cmd("GET", "nt:k"), "v")
            check("IDLETIME reset after NO-TOUCH OFF",
                  c.cmd("OBJECT", "IDLETIME", "nt:k"), 0)
            check("NO-TOUCH bogus", t.cmd("CLIENT", "NO-TOUCH", "MAYBE"),
                  ("error", "ERR syntax error"))
            # RESET drops tracking and both flags.
            check("TRACKING ON before RESET",
                  t.cmd("CLIENT", "TRACKING", "ON"), "OK")
            check("NO-EVICT ON before RESET",
                  t.cmd("CLIENT", "NO-EVICT", "ON"), "OK")
            check("NO-TOUCH ON before RESET",
                  t.cmd("CLIENT", "NO-TOUCH", "ON"), "OK")
            check("RESET tracking", t.cmd("RESET"), "RESET")
            check("TRACKINGINFO after RESET",
                  t.cmd("CLIENT", "TRACKINGINFO"),
                  ["flags", ["off"], "redirect", -1, "prefixes", []])
            rflags = client_fields(t.cmd("CLIENT", "INFO"))["flags"]
            check("flags after RESET",
                  any(f in rflags for f in "etT"), False)
            check("DEL tracking keys",
                  c.cmd("DEL", "tr:k", "tr:missing", "tr:other", "tr:s",
                        "tr:bcast", "zz:bcast", "nt:k", "nt:new"), 6)
        finally:
            t.close()
        # CLIENT REPLY / UNBLOCK: the last of the CLIENT family.
        # REPLY OFF/SKIP answer nothing themselves and suppress
        # later replies (errors included) while commands still
        # run; ON answers OK even when turning replies back on;
        # RESET re-enables replies and answers itself. UNBLOCK
        # ends another connection's blocking command as its
        # timeout would, or with -UNBLOCKED under ERROR.
        check("CLIENT HELP lists REPLY",
              any(line.startswith("REPLY")
                  for line in c.cmd("CLIENT", "HELP")), True)
        check("CLIENT HELP lists UNBLOCK",
              any(line.startswith("UNBLOCK")
                  for line in c.cmd("CLIENT", "HELP")), True)
        check("CLIENT REPLY bogus", c.cmd("CLIENT", "REPLY", "MAYBE"),
              ("error", "ERR syntax error"))
        check("CLIENT REPLY no arg", c.cmd("CLIENT", "REPLY"),
              unknown_client)
        check("CLIENT REPLY extra arg",
              c.cmd("CLIENT", "REPLY", "ON", "x"), unknown_client)
        check("CLIENT UNBLOCK no arg", c.cmd("CLIENT", "UNBLOCK"),
              unknown_client)
        check("CLIENT UNBLOCK extra arg",
              c.cmd("CLIENT", "UNBLOCK", "1", "TIMEOUT", "x"),
              unknown_client)
        check("CLIENT UNBLOCK bogus reason",
              c.cmd("CLIENT", "UNBLOCK", "1", "MAYBE"),
              ("error", "ERR CLIENT UNBLOCK reason should be "
                        "TIMEOUT or ERROR"))
        check("CLIENT UNBLOCK reason before id",
              c.cmd("CLIENT", "UNBLOCK", "x", "MAYBE"),
              ("error", "ERR CLIENT UNBLOCK reason should be "
                        "TIMEOUT or ERROR"))
        check("CLIENT UNBLOCK not a number",
              c.cmd("CLIENT", "UNBLOCK", "x"),
              ("error", "ERR value is not an integer or out of range"))
        check("CLIENT UNBLOCK unknown id",
              c.cmd("CLIENT", "UNBLOCK", "999999999"), 0)
        check("CLIENT UNBLOCK negative id",
              c.cmd("CLIENT", "UNBLOCK", "-1"), 0)
        check("CLIENT UNBLOCK self not blocked",
              c.cmd("CLIENT", "UNBLOCK", str(cid)), 0)
        r = Client(PORT)
        try:
            rid2 = r.cmd("CLIENT", "ID")
            check("CLIENT REPLY ON when on",
                  r.cmd("client", "reply", "on"), "OK")
            # SKIP suppresses exactly the next reply; the command
            # still runs.
            send_raw(r, "CLIENT", "REPLY", "SKIP")
            send_raw(r, "SET", "reply:skip", "1")
            send_raw(r, "PING")
            check("REPLY SKIP then SET then PING", r._read_reply(),
                  "PONG")
            check("REPLY SKIP SET landed", c.cmd("GET", "reply:skip"),
                  "1")
            check("no extra reply after SKIP", no_reply(r), True)
            # SKIP suppresses an error reply too.
            check("SET reply:err", c.cmd("SET", "reply:err", "abc"),
                  "OK")
            send_raw(r, "CLIENT", "REPLY", "SKIP")
            send_raw(r, "INCR", "reply:err")
            send_raw(r, "PING")
            check("REPLY SKIP suppresses error", r._read_reply(),
                  "PONG")
            check("REPLY SKIP error changed nothing",
                  c.cmd("GET", "reply:err"), "abc")
            # A pending SKIP suppresses REPLY ON's own OK.
            send_raw(r, "CLIENT", "REPLY", "SKIP")
            send_raw(r, "CLIENT", "REPLY", "ON")
            send_raw(r, "PING")
            check("REPLY SKIP suppresses ON OK", r._read_reply(),
                  "PONG")
            # Chained SKIP: the second SKIP is the skipped
            # command and skips the PING after it.
            send_raw(r, "CLIENT", "REPLY", "SKIP")
            send_raw(r, "CLIENT", "REPLY", "SKIP")
            send_raw(r, "PING")
            send_raw(r, "PING")
            check("REPLY SKIP chained", r._read_reply(), "PONG")
            check("REPLY SKIP chained one PONG", no_reply(r), True)
            # The s flag shows in LIST while a SKIP is pending.
            send_raw(r, "CLIENT", "REPLY", "SKIP")
            time.sleep(0.2)
            check("reply skip flag s",
                  "s" in client_fields(
                      c.cmd("CLIENT", "LIST", "ID",
                            str(rid2)))["flags"], True)
            send_raw(r, "PING")
            send_raw(r, "PING")
            check("REPLY SKIP flag PINGs", r._read_reply(), "PONG")
            # OFF suppresses everything (itself, writes, errors,
            # reads) until ON, whose OK is answered.
            send_raw(r, "CLIENT", "REPLY", "OFF")
            time.sleep(0.2)
            check("reply off flag r",
                  "r" in client_fields(
                      c.cmd("CLIENT", "LIST", "ID",
                            str(rid2)))["flags"], True)
            send_raw(r, "SET", "reply:off", "2")
            send_raw(r, "INCR", "reply:err")
            send_raw(r, "CLIENT", "REPLY", "BOGUS")
            send_raw(r, "PING")
            check("REPLY OFF silence", no_reply(r), True)
            check("REPLY OFF SET landed", c.cmd("GET", "reply:off"),
                  "2")
            send_raw(r, "CLIENT", "REPLY", "ON")
            send_raw(r, "PING")
            check("REPLY ON answers OK", r._read_reply(), "OK")
            check("PING after REPLY ON", r._read_reply(), "PONG")
            check("reply off flag cleared",
                  "r" in client_fields(
                      r.cmd("CLIENT", "INFO"))["flags"], False)
            # OFF then SKIP: the SKIP is pending for the ON, so
            # its OK is suppressed and the PING answers.
            send_raw(r, "CLIENT", "REPLY", "OFF")
            send_raw(r, "CLIENT", "REPLY", "SKIP")
            send_raw(r, "CLIENT", "REPLY", "ON")
            send_raw(r, "PING")
            check("REPLY OFF SKIP ON", r._read_reply(), "PONG")
            check("REPLY OFF SKIP ON one reply", no_reply(r), True)
            # RESET re-enables replies and answers itself, from
            # OFF and from a pending SKIP alike.
            send_raw(r, "CLIENT", "REPLY", "OFF")
            send_raw(r, "RESET")
            check("RESET from REPLY OFF", r._read_reply(), "RESET")
            check("PING after RESET from OFF", r.cmd("PING"), "PONG")
            send_raw(r, "CLIENT", "REPLY", "SKIP")
            send_raw(r, "RESET")
            check("RESET from REPLY SKIP", r._read_reply(), "RESET")
            check("PING after RESET from SKIP", r.cmd("PING"), "PONG")
            # Inside MULTI, REPLY queues: the EXEC array answers
            # (OFF is an OK element) and the state applies from
            # EXEC on.
            check("MULTI reply off", r.cmd("MULTI"), "OK")
            check("MULTI REPLY OFF queued",
                  r.cmd("CLIENT", "REPLY", "OFF"), "QUEUED")
            check("MULTI SET reply queued",
                  r.cmd("SET", "reply:multi", "1"), "QUEUED")
            check("EXEC reply off", r.cmd("EXEC"), ["OK", "OK"])
            send_raw(r, "PING")
            send_raw(r, "CLIENT", "REPLY", "ON")
            send_raw(r, "PING")
            check("REPLY OFF after EXEC ON", r._read_reply(), "OK")
            check("PING after EXEC OFF/ON", r._read_reply(), "PONG")
            # A SKIP queued last suppresses the first command
            # after EXEC.
            check("MULTI reply skip", r.cmd("MULTI"), "OK")
            check("MULTI SET skip queued",
                  r.cmd("SET", "reply:multi", "2"), "QUEUED")
            check("MULTI REPLY SKIP queued",
                  r.cmd("CLIENT", "REPLY", "SKIP"), "QUEUED")
            check("EXEC reply skip", r.cmd("EXEC"), ["OK", "OK"])
            send_raw(r, "PING")
            send_raw(r, "PING")
            check("REPLY SKIP queued last", r._read_reply(), "PONG")
            # A queued SKIP is consumed by the next queued
            # command: SKIP then ON in one transaction leaves
            # replies on after EXEC.
            check("MULTI reply skip on", r.cmd("MULTI"), "OK")
            check("MULTI REPLY SKIP queued 2",
                  r.cmd("CLIENT", "REPLY", "SKIP"), "QUEUED")
            check("MULTI REPLY ON queued",
                  r.cmd("CLIENT", "REPLY", "ON"), "QUEUED")
            check("EXEC reply skip on", r.cmd("EXEC"), ["OK", "OK"])
            check("PING after EXEC SKIP ON", r.cmd("PING"), "PONG")
            # OFF before MULTI with ON queued: QUEUED and the
            # EXEC array are suppressed, replies resume after.
            send_raw(r, "CLIENT", "REPLY", "OFF")
            send_raw(r, "MULTI")
            send_raw(r, "CLIENT", "REPLY", "ON")
            send_raw(r, "SET", "reply:multi", "3")
            send_raw(r, "EXEC")
            send_raw(r, "PING")
            check("REPLY OFF MULTI ON EXEC", r._read_reply(), "PONG")
            check("REPLY OFF MULTI one reply", no_reply(r), True)
            check("REPLY OFF MULTI SET landed",
                  c.cmd("GET", "reply:multi"), "3")
            # QUIT under OFF closes with no +OK.
            q = Client(PORT)
            send_raw(q, "CLIENT", "REPLY", "OFF")
            send_raw(q, "QUIT")
            expect_closed("QUIT under REPLY OFF closed", q)
            q.close()
            # Self-KILL under OFF: the count is suppressed, the
            # connection still closes.
            q = Client(PORT)
            qid = q.cmd("CLIENT", "ID")
            send_raw(q, "CLIENT", "REPLY", "OFF")
            send_raw(q, "CLIENT", "KILL", "ID", str(qid),
                     "SKIPME", "no")
            expect_closed("self KILL under REPLY OFF closed", q)
            q.close()
        finally:
            r.close()
        # UNBLOCK: end a parked blocking command from another
        # connection, as its timeout would or with -UNBLOCKED.
        b = Client(PORT)
        try:
            bid = b.cmd("CLIENT", "ID")
            send_raw(b, "BLPOP", "reply:empty", "0")
            check("BLPOP parked for UNBLOCK", no_reply(b), True)
            check("CLIENT UNBLOCK BLPOP",
                  c.cmd("CLIENT", "UNBLOCK", str(bid)), 1)
            check("UNBLOCK BLPOP nil array", b._read_line(), b"*-1")
            check("PING after UNBLOCK", b.cmd("PING"), "PONG")
            check("CLIENT UNBLOCK again",
                  c.cmd("CLIENT", "UNBLOCK", str(bid)), 0)
            send_raw(b, "BLPOP", "reply:empty", "0")
            check("BLPOP parked for UNBLOCK ERROR",
                  no_reply(b), True)
            check("CLIENT UNBLOCK ERROR",
                  c.cmd("CLIENT", "UNBLOCK", str(bid), "ERROR"), 1)
            check("UNBLOCK ERROR reply", b._read_reply(),
                  ("error", "UNBLOCKED client unblocked via "
                            "CLIENT UNBLOCK"))
            # The moves time out with a nil bulk, UNBLOCK too.
            send_raw(b, "BLMOVE", "reply:src", "reply:dst",
                     "LEFT", "RIGHT", "0")
            check("BLMOVE parked for UNBLOCK", no_reply(b), True)
            check("CLIENT UNBLOCK BLMOVE timeout",
                  c.cmd("CLIENT", "UNBLOCK", str(bid), "timeout"), 1)
            check("UNBLOCK BLMOVE nil bulk", b._read_line(), b"$-1")
            # XREAD / XREADGROUP BLOCK park and unblock the same.
            check("XADD reply stream",
                  c.cmd("XADD", "reply:stream", "*", "f", "v")
                  is not None, True)
            send_raw(b, "XREAD", "BLOCK", "0", "STREAMS",
                     "reply:stream", "$")
            check("XREAD parked for UNBLOCK", no_reply(b), True)
            check("CLIENT UNBLOCK XREAD",
                  c.cmd("CLIENT", "UNBLOCK", str(bid)), 1)
            check("UNBLOCK XREAD nil", b._read_reply(), None)
            check("XGROUP CREATE reply",
                  c.cmd("XGROUP", "CREATE", "reply:stream", "g",
                        "$"), "OK")
            send_raw(b, "XREADGROUP", "GROUP", "g", "consumer",
                     "BLOCK", "0", "STREAMS", "reply:stream", ">")
            check("XREADGROUP parked for UNBLOCK",
                  no_reply(b), True)
            check("CLIENT UNBLOCK XREADGROUP ERROR",
                  c.cmd("CLIENT", "UNBLOCK", str(bid), "ERROR"), 1)
            check("UNBLOCK XREADGROUP error reply",
                  b._read_reply(),
                  ("error", "UNBLOCKED client unblocked via "
                            "CLIENT UNBLOCK"))
            # Commands pipelined behind a blocking command wait
            # for it, then run in order after the UNBLOCK.
            send_raw(b, "BLPOP", "reply:empty", "0")
            send_raw(b, "PING")
            check("pipelined PING waits behind BLPOP",
                  no_reply(b), True)
            check("CLIENT UNBLOCK pipelined",
                  c.cmd("CLIENT", "UNBLOCK", str(bid)), 1)
            check("UNBLOCK pipelined nil first", b._read_reply(),
                  None)
            check("pipelined PING after UNBLOCK",
                  b._read_reply(), "PONG")
            # A blocking reply started under OFF/SKIP is the
            # suppressed one, whenever UNBLOCK lands it.
            send_raw(b, "CLIENT", "REPLY", "OFF")
            send_raw(b, "BLPOP", "reply:empty", "0")
            check("BLPOP parked under REPLY OFF",
                  no_reply(b), True)
            check("CLIENT UNBLOCK under OFF",
                  c.cmd("CLIENT", "UNBLOCK", str(bid)), 1)
            send_raw(b, "CLIENT", "REPLY", "ON")
            send_raw(b, "PING")
            check("UNBLOCK reply suppressed under OFF",
                  b._read_reply(), "OK")
            check("PING after UNBLOCK OFF/ON", b._read_reply(),
                  "PONG")
            send_raw(b, "CLIENT", "REPLY", "SKIP")
            send_raw(b, "BLPOP", "reply:empty", "0")
            check("BLPOP parked under REPLY SKIP",
                  no_reply(b), True)
            check("CLIENT UNBLOCK under SKIP",
                  c.cmd("CLIENT", "UNBLOCK", str(bid), "ERROR"), 1)
            send_raw(b, "PING")
            check("UNBLOCK error suppressed under SKIP",
                  b._read_reply(), "PONG")
            # UNBLOCK queued in MULTI runs at EXEC.
            send_raw(b, "BLPOP", "reply:empty", "0")
            check("BLPOP parked for MULTI UNBLOCK",
                  no_reply(b), True)
            check("MULTI unblock", c.cmd("MULTI"), "OK")
            check("MULTI UNBLOCK queued",
                  c.cmd("CLIENT", "UNBLOCK", str(bid)), "QUEUED")
            check("EXEC unblock", c.cmd("EXEC"), [1])
            check("UNBLOCK MULTI nil", b._read_reply(), None)
            # CLIENT is exempt from PAUSE, so UNBLOCK lands
            # during one; the target's reply is delivered.
            send_raw(b, "BLPOP", "reply:empty", "0")
            check("BLPOP parked for PAUSE UNBLOCK",
                  no_reply(b), True)
            check("CLIENT PAUSE for UNBLOCK",
                  c.cmd("CLIENT", "PAUSE", "10000"), "OK")
            try:
                check("CLIENT UNBLOCK during PAUSE",
                      c.cmd("CLIENT", "UNBLOCK", str(bid)), 1)
                check("UNBLOCK during PAUSE nil", b._read_reply(),
                      None)
            finally:
                c.cmd("CLIENT", "UNPAUSE")
            check("PING after PAUSE UNBLOCK", b.cmd("PING"), "PONG")
            check("DEL reply keys",
                  c.cmd("DEL", "reply:skip", "reply:err",
                        "reply:off", "reply:multi",
                        "reply:stream"), 5)
        finally:
            b.close()
        # Inside MULTI, CLIENT queues and runs at EXEC: the SETNAME
        # lands only when the transaction runs.
        check("MULTI client", c.cmd("MULTI"), "OK")
        check("MULTI CLIENT SETNAME queued",
              c.cmd("CLIENT", "SETNAME", "queued-name"), "QUEUED")
        check("MULTI CLIENT GETNAME queued",
              c.cmd("CLIENT", "GETNAME"), "QUEUED")
        check("MULTI CLIENT ID queued", c.cmd("CLIENT", "ID"), "QUEUED")
        check("EXEC client", c.cmd("EXEC"),
              ["OK", "queued-name", cid])
        check("CLIENT GETNAME after EXEC", c.cmd("CLIENT", "GETNAME"),
              "queued-name")
        # RESET drops the name and lib labels with the rest of the
        # connection state.
        check("RESET clears client labels", c.cmd("RESET"), "RESET")
        check("CLIENT GETNAME after RESET", c.cmd("CLIENT", "GETNAME"),
              None)
        rinfo = client_fields(c.cmd("CLIENT", "INFO"))
        check("CLIENT INFO lib-name after RESET",
              rinfo.get("lib-name"), "")
        check("CLIENT INFO lib-ver after RESET", rinfo.get("lib-ver"), "")
        # SORT: numeric ascending by default over lists, sets, and
        # sorted sets (by member, not score); ALPHA is bytewise,
        # DESC reverses, LIMIT slices the ordered result, and
        # STORE writes the slice to a destination list.
        check("SORT missing", c.cmd("SORT", "sort:ghost"), [])
        check("SORT no arg", c.cmd("SORT"),
              ("error", "ERR wrong number of arguments for 'sort' command"))
        check("RPUSH sort:l", c.cmd("RPUSH", "sort:l", "10", "2", "-1", "2.5"), 4)
        check("SORT list numeric", c.cmd("SORT", "sort:l"),
              ["-1", "2", "2.5", "10"])
        check("SORT list DESC", c.cmd("SORT", "sort:l", "DESC"),
              ["10", "2.5", "2", "-1"])
        check("SORT list ASC explicit", c.cmd("sort", "sort:l", "asc"),
              ["-1", "2", "2.5", "10"])
        check("SORT list ALPHA", c.cmd("SORT", "sort:l", "ALPHA"),
              ["-1", "10", "2", "2.5"])
        check("SORT list ALPHA DESC", c.cmd("SORT", "sort:l", "DESC", "ALPHA"),
              ["2.5", "2", "10", "-1"])
        check("SORT LIMIT", c.cmd("SORT", "sort:l", "LIMIT", "1", "2"),
              ["2", "2.5"])
        check("SORT LIMIT negative count",
              c.cmd("SORT", "sort:l", "LIMIT", "2", "-1"), ["2.5", "10"])
        check("SORT LIMIT DESC", c.cmd("SORT", "sort:l", "DESC", "LIMIT", "1", "2"),
              ["2.5", "2"])
        check("SORT LIMIT past end", c.cmd("SORT", "sort:l", "LIMIT", "9", "2"), [])
        check("SORT LIMIT zero count", c.cmd("SORT", "sort:l", "LIMIT", "0", "0"), [])
        check("SORT LIMIT negative offset clamped",
              c.cmd("SORT", "sort:l", "LIMIT", "-3", "2"), ["-1", "2"])
        check("SORT LIMIT non-integer",
              c.cmd("SORT", "sort:l", "LIMIT", "x", "2"),
              ("error", "ERR value is not an integer or out of range"))
        check("SORT LIMIT missing count", c.cmd("SORT", "sort:l", "LIMIT", "1"),
              ("error", "ERR syntax error"))
        check("SORT unknown option", c.cmd("SORT", "sort:l", "BOGUS"),
              ("error", "ERR syntax error"))
        # BY with every weight missing: all scores are 0, so the
        # member-name tie-break decides.
        check("SORT BY all weights missing",
              c.cmd("SORT", "sort:l", "BY", "w:*"),
              ["-1", "10", "2", "2.5"])
        check("SORT source untouched", c.cmd("LRANGE", "sort:l", "0", "-1"),
              ["10", "2", "-1", "2.5"])
        check("SADD sort:s", c.cmd("SADD", "sort:s", "3", "1", "20"), 3)
        check("SORT set numeric", c.cmd("SORT", "sort:s"), ["1", "3", "20"])
        check("ZADD sort:z", c.cmd("ZADD", "sort:z", "9", "30", "1", "4"), 2)
        check("SORT zset by member not score", c.cmd("SORT", "sort:z"),
              ["4", "30"])
        check("RPUSH sort:words", c.cmd("RPUSH", "sort:words", "pear", "apple"), 2)
        check("SORT non-numeric", c.cmd("SORT", "sort:words"),
              ("error", "ERR One or more scores can't be converted into double"))
        check("SORT non-numeric LIMIT 0 still errors",
              c.cmd("SORT", "sort:words", "LIMIT", "0", "0"),
              ("error", "ERR One or more scores can't be converted into double"))
        check("SORT words ALPHA", c.cmd("SORT", "sort:words", "ALPHA"),
              ["apple", "pear"])
        check("SET sort:str", c.cmd("SET", "sort:str", "1"), "OK")
        check("SORT string wrongtype", c.cmd("SORT", "sort:str"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("HSET sort:h", c.cmd("HSET", "sort:h", "f", "1"), 1)
        check("SORT hash wrongtype", c.cmd("SORT", "sort:h"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        # STORE: writes the ordered slice as a list, answers its
        # length, overwrites any type, and clears the TTL.
        check("SORT STORE", c.cmd("SORT", "sort:l", "STORE", "sort:out"), 4)
        check("SORT STORE list", c.cmd("LRANGE", "sort:out", "0", "-1"),
              ["-1", "2", "2.5", "10"])
        check("SORT STORE type", c.cmd("TYPE", "sort:out"), "list")
        check("SORT STORE LIMIT DESC",
              c.cmd("SORT", "sort:l", "DESC", "LIMIT", "0", "2",
                    "STORE", "sort:out"), 2)
        check("SORT STORE limited list", c.cmd("LRANGE", "sort:out", "0", "-1"),
              ["10", "2.5"])
        check("PEXPIRE sort:out", c.cmd("PEXPIRE", "sort:out", "60000"), 1)
        check("SORT STORE clears TTL",
              c.cmd("SORT", "sort:s", "STORE", "sort:out"), 3)
        check("PTTL after SORT STORE", c.cmd("PTTL", "sort:out"), -1)
        check("SORT STORE overwrites hash",
              c.cmd("SORT", "sort:s", "STORE", "sort:h"), 3)
        check("SORT STORE overwrote type", c.cmd("TYPE", "sort:h"), "list")
        check("SORT STORE same key", c.cmd("SORT", "sort:l", "STORE", "sort:l"), 4)
        check("SORT STORE same key list", c.cmd("LRANGE", "sort:l", "0", "-1"),
              ["-1", "2", "2.5", "10"])
        check("SORT STORE empty deletes dest",
              c.cmd("SORT", "sort:ghost", "STORE", "sort:out"), 0)
        check("SORT STORE dest deleted", c.cmd("TYPE", "sort:out"), "none")
        check("SORT STORE empty to missing dest",
              c.cmd("SORT", "sort:ghost", "STORE", "sort:never"), 0)
        check("SORT STORE never created", c.cmd("TYPE", "sort:never"), "none")
        check("SORT STORE missing dest arg",
              c.cmd("SORT", "sort:l", "STORE"),
              ("error", "ERR syntax error"))
        check("COMMAND lists SORT", "SORT" in c.cmd("COMMAND"), True)
        # A plain SORT is a read and does not invalidate a WATCH;
        # a STORE that changes the destination does, and a STORE
        # reproducing it exactly does not.
        check("WATCH sort:l", c.cmd("WATCH", "sort:l"), "OK")
        check("SORT under watch", c.cmd("SORT", "sort:l"),
              ["-1", "2", "2.5", "10"])
        check("MULTI sort watch", c.cmd("MULTI"), "OK")
        check("MULTI sort SET queued", c.cmd("SET", "sort:tx", "1"), "QUEUED")
        check("EXEC sort watch runs", c.cmd("EXEC"), ["OK"])
        check("DEL sort:tx", c.cmd("DEL", "sort:tx"), 1)
        check("WATCH sort:l store", c.cmd("WATCH", "sort:l"), "OK")
        check("SORT STORE identical under watch",
              c.cmd("SORT", "sort:l", "STORE", "sort:l"), 4)
        check("MULTI sort store watch", c.cmd("MULTI"), "OK")
        check("MULTI sort store SET queued",
              c.cmd("SET", "sort:tx", "1"), "QUEUED")
        check("EXEC identical STORE watch runs", c.cmd("EXEC"), ["OK"])
        check("DEL sort:tx again", c.cmd("DEL", "sort:tx"), 1)
        check("WATCH sort:dest", c.cmd("WATCH", "sort:dest"), "OK")
        check("SORT STORE changing dest",
              c.cmd("SORT", "sort:s", "STORE", "sort:dest"), 3)
        check("MULTI sort dest watch", c.cmd("MULTI"), "OK")
        check("MULTI sort dest SET queued",
              c.cmd("SET", "sort:tx", "1"), "QUEUED")
        check("EXEC changing STORE watch aborts", c.cmd("EXEC"), None)
        check("GET sort:tx never landed", c.cmd("GET", "sort:tx"), None)
        # Inside MULTI, SORT queues and runs at EXEC.
        check("MULTI sort", c.cmd("MULTI"), "OK")
        check("MULTI SORT queued", c.cmd("SORT", "sort:s", "DESC"), "QUEUED")
        check("EXEC sort", c.cmd("EXEC"), [["20", "3", "1"]])
        # SORT BY/GET patterns: external weights and values, hash
        # fields via ->, GET # for the element itself, and
        # BY nosort to keep the native order.
        check("RPUSH sort:ids", c.cmd("RPUSH", "sort:ids", "1", "2", "3", "4"), 4)
        check("SET w:1", c.cmd("SET", "w:1", "30"), "OK")
        check("SET w:2", c.cmd("SET", "w:2", "10"), "OK")
        check("SET w:4", c.cmd("SET", "w:4", "20"), "OK")
        # w:3 is missing, so its weight is 0 and it sorts first.
        check("SORT BY weights", c.cmd("SORT", "sort:ids", "BY", "w:*"),
              ["3", "2", "4", "1"])
        check("SORT BY weights DESC",
              c.cmd("SORT", "sort:ids", "BY", "w:*", "DESC"),
              ["1", "4", "2", "3"])
        check("SORT BY weights LIMIT",
              c.cmd("SORT", "sort:ids", "BY", "w:*", "LIMIT", "1", "2"),
              ["2", "4"])
        check("SORT BY missing pattern", c.cmd("SORT", "sort:ids", "BY"),
              ("error", "ERR syntax error"))
        check("SORT GET missing pattern", c.cmd("SORT", "sort:ids", "GET"),
              ("error", "ERR syntax error"))
        # A wrong-type weight counts as missing, not an error.
        check("RPUSH w:3", c.cmd("RPUSH", "w:3", "x"), 1)
        check("SORT BY wrong-type weight",
              c.cmd("SORT", "sort:ids", "BY", "w:*"), ["3", "2", "4", "1"])
        check("DEL w:3", c.cmd("DEL", "w:3"), 1)
        # A non-numeric weight is the scores error, over the whole
        # key even when LIMIT would return nothing.
        check("SET w:2 heavy", c.cmd("SET", "w:2", "heavy"), "OK")
        check("SORT BY non-numeric weight",
              c.cmd("SORT", "sort:ids", "BY", "w:*"),
              ("error", "ERR One or more scores can't be converted into double"))
        check("SORT BY non-numeric LIMIT 0 still errors",
              c.cmd("SORT", "sort:ids", "BY", "w:*", "LIMIT", "0", "0"),
              ("error", "ERR One or more scores can't be converted into double"))
        check("SET w:2 back", c.cmd("SET", "w:2", "10"), "OK")
        # ALPHA BY compares the external values bytewise, a missing
        # one sorting before any present one.
        check("SET name:1", c.cmd("SET", "name:1", "pear"), "OK")
        check("SET name:2", c.cmd("SET", "name:2", "apple"), "OK")
        check("SET name:4", c.cmd("SET", "name:4", "kiwi"), "OK")
        check("SORT BY name ALPHA",
              c.cmd("SORT", "sort:ids", "BY", "name:*", "ALPHA"),
              ["3", "2", "4", "1"])
        # Hash fields: BY user:*->score, GET user:*->name.
        check("HSET user:1", c.cmd("HSET", "user:1", "score", "5", "name", "ann"), 2)
        check("HSET user:2", c.cmd("HSET", "user:2", "score", "1", "name", "bob"), 2)
        check("HSET user:3", c.cmd("HSET", "user:3", "score", "9"), 1)
        check("HSET user:4", c.cmd("HSET", "user:4", "score", "3", "name", "dee"), 2)
        check("SORT BY hash field",
              c.cmd("SORT", "sort:ids", "BY", "user:*->score"),
              ["2", "4", "1", "3"])
        check("SORT GET hash field",
              c.cmd("SORT", "sort:ids", "BY", "user:*->score",
                    "GET", "user:*->name"),
              ["bob", "dee", "ann", None])
        check("SORT GET # and hash field",
              c.cmd("SORT", "sort:ids", "BY", "user:*->score",
                    "GET", "#", "GET", "user:*->name"),
              ["2", "bob", "4", "dee", "1", "ann", "3", None])
        # GET external strings: missing and wrong-type lookups are
        # nil, a pattern with no * is nil, GET # is the element.
        check("SET obj:1", c.cmd("SET", "obj:1", "one"), "OK")
        check("SET obj:2", c.cmd("SET", "obj:2", "two"), "OK")
        check("SET obj:4", c.cmd("SET", "obj:4", "four"), "OK")
        check("RPUSH obj:3", c.cmd("RPUSH", "obj:3", "y"), 1)
        check("SORT BY GET objects",
              c.cmd("SORT", "sort:ids", "BY", "w:*", "GET", "obj:*"),
              [None, "two", "four", "one"])
        check("SORT GET # only",
              c.cmd("SORT", "sort:ids", "BY", "w:*", "GET", "#"),
              ["3", "2", "4", "1"])
        check("SORT GET fixed pattern",
              c.cmd("SORT", "sort:ids", "BY", "w:*", "GET", "obj:1",
                    "LIMIT", "0", "2"),
              [None, None])
        check("DEL obj:3", c.cmd("DEL", "obj:3"), 1)
        # BY nosort keeps native order (and needs no numeric
        # elements); DESC reverses it. Any pattern without *
        # behaves the same.
        check("SORT BY nosort words",
              c.cmd("SORT", "sort:words", "BY", "nosort"),
              ["pear", "apple"])
        check("SORT BY nosort DESC",
              c.cmd("SORT", "sort:words", "BY", "nosort", "DESC"),
              ["apple", "pear"])
        check("SORT BY constant pattern",
              c.cmd("SORT", "sort:words", "BY", "whatever", "GET", "#"),
              ["pear", "apple"])
        check("SORT zset BY nosort score order",
              c.cmd("SORT", "sort:z", "BY", "nosort"), ["4", "30"])
        check("SORT zset BY nosort DESC",
              c.cmd("SORT", "sort:z", "BY", "nosort", "DESC"), ["30", "4"])
        # A set has no native order, so BY nosort with STORE
        # forces ALPHA, as in Redis.
        check("SADD sort:ns",
              c.cmd("SADD", "sort:ns", "banana", "apple", "cherry"), 3)
        check("SORT set BY nosort STORE",
              c.cmd("SORT", "sort:ns", "BY", "nosort", "STORE", "sort:nsout"), 3)
        check("SORT set BY nosort stored alpha",
              c.cmd("LRANGE", "sort:nsout", "0", "-1"),
              ["apple", "banana", "cherry"])
        check("SORT set BY nosort STORE DESC",
              c.cmd("SORT", "sort:ns", "BY", "nosort", "DESC",
                    "STORE", "sort:nsout"), 3)
        check("SORT set BY nosort stored DESC",
              c.cmd("LRANGE", "sort:nsout", "0", "-1"),
              ["cherry", "banana", "apple"])
        # STORE with GET stores the fetched values, a nil as an
        # empty string, and answers how many were stored.
        check("SORT BY GET STORE",
              c.cmd("SORT", "sort:ids", "BY", "w:*", "GET", "obj:*",
                    "STORE", "sort:gout"), 4)
        check("SORT BY GET stored",
              c.cmd("LRANGE", "sort:gout", "0", "-1"),
              ["", "two", "four", "one"])
        # Repeating it reproduces the destination, so it does not
        # invalidate a WATCH on it.
        check("WATCH sort:gout", c.cmd("WATCH", "sort:gout"), "OK")
        check("SORT BY GET STORE identical",
              c.cmd("SORT", "sort:ids", "BY", "w:*", "GET", "obj:*",
                    "STORE", "sort:gout"), 4)
        check("MULTI sort gout watch", c.cmd("MULTI"), "OK")
        check("MULTI sort gout SET queued",
              c.cmd("SET", "sort:tx", "1"), "QUEUED")
        check("EXEC identical GET STORE watch runs", c.cmd("EXEC"), ["OK"])
        check("DEL sort:tx gout", c.cmd("DEL", "sort:tx"), 1)
        # The destination may be a GET key: values are copied out
        # before it is overwritten.
        check("SORT GET STORE over GET key",
              c.cmd("SORT", "sort:ids", "BY", "w:*", "GET", "obj:*",
                    "STORE", "obj:2"), 4)
        check("SORT GET STORE over GET key list",
              c.cmd("LRANGE", "obj:2", "0", "-1"),
              ["", "two", "four", "one"])
        # SORT_RO: the read-only variant — the same sort,
        # including BY/GET patterns and BY nosort, but STORE is
        # refused and nothing is ever written.
        check("SORT_RO list numeric", c.cmd("SORT_RO", "sort:l"),
              ["-1", "2", "2.5", "10"])
        check("SORT_RO lowercase DESC LIMIT",
              c.cmd("sort_ro", "sort:l", "desc", "limit", "1", "2"),
              ["2.5", "2"])
        check("SORT_RO set numeric", c.cmd("SORT_RO", "sort:s"),
              ["1", "3", "20"])
        check("SORT_RO zset by member", c.cmd("SORT_RO", "sort:z"),
              ["4", "30"])
        check("SORT_RO BY GET hash field",
              c.cmd("SORT_RO", "sort:ids", "BY", "user:*->score",
                    "GET", "#", "GET", "user:*->name"),
              ["2", "bob", "4", "dee", "1", "ann", "3", None])
        check("SORT_RO BY nosort words",
              c.cmd("SORT_RO", "sort:words", "BY", "nosort"),
              ["pear", "apple"])
        check("SORT_RO missing", c.cmd("SORT_RO", "sort:ghost"), [])
        check("SORT_RO no arg", c.cmd("SORT_RO"),
              ("error", "ERR wrong number of arguments for 'sort_ro' command"))
        check("SORT_RO string wrongtype", c.cmd("SORT_RO", "sort:str"),
              ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value"))
        check("SORT_RO non-numeric", c.cmd("SORT_RO", "sort:words"),
              ("error", "ERR One or more scores can't be converted into double"))
        check("SORT_RO unknown option", c.cmd("SORT_RO", "sort:l", "BOGUS"),
              ("error", "ERR syntax error"))
        check("SORT_RO STORE refused",
              c.cmd("SORT_RO", "sort:l", "STORE", "sort:rodest"),
              ("error", "ERR STORE is not compatible with the read-only variant"))
        check("SORT_RO STORE wrote nothing",
              c.cmd("EXISTS", "sort:rodest"), 0)
        check("SORT_RO STORE over source refused",
              c.cmd("SORT_RO", "sort:s", "STORE", "sort:l"),
              ("error", "ERR STORE is not compatible with the read-only variant"))
        check("SORT_RO STORE source untouched",
              c.cmd("LRANGE", "sort:l", "0", "-1"),
              ["-1", "2", "2.5", "10"])
        # A malformed option list is the syntax error first,
        # before the STORE refusal.
        check("SORT_RO STORE missing dest arg",
              c.cmd("SORT_RO", "sort:l", "STORE"),
              ("error", "ERR syntax error"))
        check("SORT_RO STORE then bogus option",
              c.cmd("SORT_RO", "sort:l", "STORE", "sort:rodest", "BOGUS"),
              ("error", "ERR syntax error"))
        check("COMMAND lists SORT_RO", "SORT_RO" in c.cmd("COMMAND"), True)
        # A read: it does not invalidate a WATCH, and inside
        # MULTI it queues and runs at EXEC.
        check("WATCH sort:l ro", c.cmd("WATCH", "sort:l"), "OK")
        check("SORT_RO under watch", c.cmd("SORT_RO", "sort:l"),
              ["-1", "2", "2.5", "10"])
        check("MULTI sort_ro watch", c.cmd("MULTI"), "OK")
        check("MULTI sort_ro SET queued",
              c.cmd("SET", "sort:tx", "1"), "QUEUED")
        check("EXEC sort_ro watch runs", c.cmd("EXEC"), ["OK"])
        check("DEL sort:tx ro", c.cmd("DEL", "sort:tx"), 1)
        check("MULTI sort_ro", c.cmd("MULTI"), "OK")
        check("MULTI SORT_RO queued",
              c.cmd("SORT_RO", "sort:s", "DESC"), "QUEUED")
        check("EXEC sort_ro", c.cmd("EXEC"), [["20", "3", "1"]])
        check("SORT BY/GET cleanup",
              c.cmd("DEL", "sort:ids", "w:1", "w:2", "w:4",
                    "name:1", "name:2", "name:4",
                    "user:1", "user:2", "user:3", "user:4",
                    "obj:1", "obj:2", "obj:4",
                    "sort:ns", "sort:nsout", "sort:gout"), 17)
        check("SORT cleanup",
              c.cmd("DEL", "sort:l", "sort:s", "sort:z", "sort:words",
                    "sort:str", "sort:h", "sort:dest"), 7)
        check("DBSIZE after SORT", c.cmd("DBSIZE"), 0)
        # DUMP / RESTORE: serialize a value of any type into a
        # payload and recreate it under another key. The payload is
        # hex (cinder's argv are C strings, so a raw binary payload
        # would truncate at its first NUL byte in the AOF), with a
        # version and CRC64 trailer; the key's TTL is not in it,
        # RESTORE takes its own, as in Redis.
        check("DUMP missing", c.cmd("DUMP", "dnope"), None)
        check("DUMP no arg", c.cmd("DUMP"),
              ("error", "ERR wrong number of arguments for 'dump' command"))
        check("SET dstr", c.cmd("SET", "dstr", "hello"), "OK")
        dstr_payload = c.cmd("DUMP", "dstr")
        check("DUMP payload is hex",
              all(ch in "0123456789abcdef" for ch in dstr_payload), True)
        check("RESTORE string", c.cmd("RESTORE", "dstr2", "0", dstr_payload),
              "OK")
        check("GET restored string", c.cmd("GET", "dstr2"), "hello")
        check("TTL restored no expiry", c.cmd("TTL", "dstr2"), -1)
        # The source TTL does not ride along; the RESTORE ttl is
        # the restored key's, in milliseconds.
        check("SET dttl", c.cmd("SET", "dttl", "v", "EX", "100"), "OK")
        check("RESTORE with ttl",
              c.cmd("RESTORE", "dttl2", "50000", c.cmd("DUMP", "dttl")),
              "OK")
        check("TTL restored ~50", 49 <= c.cmd("TTL", "dttl2") <= 50, True)
        check("RESTORE ABSTTL",
              c.cmd("RESTORE", "dabs",
                    str(int(time.time() * 1000) + 60000), dstr_payload,
                    "ABSTTL"), "OK")
        check("TTL restored absttl ~60", 59 <= c.cmd("TTL", "dabs") <= 60,
              True)
        # An absolute expiry already past restores a key that is
        # already gone, as in Redis.
        check("RESTORE ABSTTL past",
              c.cmd("RESTORE", "dpast",
                    str(int(time.time() * 1000) - 1000), dstr_payload,
                    "ABSTTL"), "OK")
        check("EXISTS absttl past", c.cmd("EXISTS", "dpast"), 0)
        # BUSYKEY without REPLACE, checked before the payload.
        check("RESTORE busykey", c.cmd("RESTORE", "dstr2", "0", dstr_payload),
              ("error", "BUSYKEY Target key name already exists."))
        check("RESTORE busykey bad payload first",
              c.cmd("RESTORE", "dstr2", "0", "garbage"),
              ("error", "BUSYKEY Target key name already exists."))
        check("GET busykey kept", c.cmd("GET", "dstr2"), "hello")
        check("RPUSH drepl", c.cmd("RPUSH", "drepl", "x"), 1)
        check("RESTORE REPLACE over list",
              c.cmd("RESTORE", "drepl", "0", dstr_payload, "REPLACE"), "OK")
        check("TYPE replaced by restore", c.cmd("TYPE", "drepl"), "string")
        check("GET replaced by restore", c.cmd("GET", "drepl"), "hello")
        # A tampered payload fails the checksum and changes
        # nothing, not even with REPLACE; garbage and a truncated
        # payload are Bad data format.
        tampered = (dstr_payload[:4] +
                    ("0" if dstr_payload[4] != "0" else "1") +
                    dstr_payload[5:])
        check("RESTORE tampered", c.cmd("RESTORE", "dbad", "0", tampered),
              ("error", "ERR DUMP payload version or checksum are wrong"))
        check("EXISTS tampered", c.cmd("EXISTS", "dbad"), 0)
        check("RESTORE tampered REPLACE keeps dest",
              c.cmd("RESTORE", "dstr2", "0", tampered, "REPLACE"),
              ("error", "ERR DUMP payload version or checksum are wrong"))
        check("GET dest kept after tampered", c.cmd("GET", "dstr2"), "hello")
        check("RESTORE garbage", c.cmd("RESTORE", "dbad", "0", "nothex!!"),
              ("error", "ERR Bad data format"))
        check("RESTORE truncated",
              c.cmd("RESTORE", "dbad", "0", dstr_payload[:10]),
              ("error", "ERR Bad data format"))
        check("RESTORE odd hex", c.cmd("RESTORE", "dbad", "0", "abc"),
              ("error", "ERR Bad data format"))
        check("RESTORE negative ttl",
              c.cmd("RESTORE", "dbad", "-1", dstr_payload),
              ("error", "ERR Invalid TTL value, must be >= 0"))
        check("RESTORE non-integer ttl",
              c.cmd("RESTORE", "dbad", "soon", dstr_payload),
              ("error", "ERR value is not an integer or out of range"))
        check("RESTORE unknown option",
              c.cmd("RESTORE", "dbad", "0", dstr_payload, "BOGUS"),
              ("error", "ERR syntax error"))
        check("RESTORE too few args", c.cmd("RESTORE", "dbad", "0"),
              ("error", "ERR wrong number of arguments for 'restore' command"))
        # IDLETIME backdates the idle stamp; FREQ is refused, as
        # OBJECT FREQ is (LRU, not LFU).
        check("RESTORE IDLETIME",
              c.cmd("RESTORE", "didle", "0", dstr_payload,
                    "IDLETIME", "3600"), "OK")
        check("OBJECT IDLETIME restored",
              c.cmd("OBJECT", "IDLETIME", "didle"), 3600)
        check("RESTORE FREQ refused",
              c.cmd("RESTORE", "dbad", "0", dstr_payload, "FREQ", "10"),
              ("error", "ERR RESTORE FREQ is not supported: cinder evicts by LRU, not LFU, so it tracks no access frequency"))
        # Every other type round-trips, including a hash field's
        # expiry, a -inf score, a zero-padded string, and a stream
        # with its consumer group and pending entry.
        check("RPUSH dlist", c.cmd("RPUSH", "dlist", "a", "b", "c"), 3)
        check("RESTORE list",
              c.cmd("RESTORE", "dlist2", "0", c.cmd("DUMP", "dlist")), "OK")
        check("LRANGE restored list", c.cmd("LRANGE", "dlist2", "0", "-1"),
              ["a", "b", "c"])
        check("SADD dset", c.cmd("SADD", "dset", "a", "b"), 2)
        check("RESTORE set",
              c.cmd("RESTORE", "dset2", "0", c.cmd("DUMP", "dset")), "OK")
        check("SMEMBERS restored set",
              sorted(c.cmd("SMEMBERS", "dset2")), ["a", "b"])
        check("HSET dhash", c.cmd("HSET", "dhash", "f", "v", "g", "w"), 2)
        check("HEXPIRE dhash f",
              c.cmd("HEXPIRE", "dhash", "100", "FIELDS", "1", "f"), [1])
        check("RESTORE hash",
              c.cmd("RESTORE", "dhash2", "0", c.cmd("DUMP", "dhash")), "OK")
        check("HGETALL restored hash", c.cmd("HGETALL", "dhash2"),
              ["f", "v", "g", "w"])
        check("HTTL restored hash field",
              99 <= c.cmd("HTTL", "dhash2", "FIELDS", "1", "f")[0] <= 100,
              True)
        check("ZADD dzset",
              c.cmd("ZADD", "dzset", "1.5", "x", "-inf", "y"), 2)
        check("RESTORE zset",
              c.cmd("RESTORE", "dzset2", "0", c.cmd("DUMP", "dzset")), "OK")
        check("ZRANGE restored zset",
              c.cmd("ZRANGE", "dzset2", "0", "-1", "WITHSCORES"),
              ["y", "-inf", "x", "1.5"])
        check("SETRANGE dpad", c.cmd("SETRANGE", "dpad", "3", "x"), 4)
        check("RESTORE padded",
              c.cmd("RESTORE", "dpad2", "0", c.cmd("DUMP", "dpad")), "OK")
        check("GET restored padded", c.cmd("GET", "dpad2"), "\x00" * 3 + "x")
        check("XADD dstream", c.cmd("XADD", "dstream", "1000-1", "f", "v"),
              "1000-1")
        check("XGROUP CREATE dstream",
              c.cmd("XGROUP", "CREATE", "dstream", "g", "0"), "OK")
        check("XREADGROUP dstream",
              c.cmd("XREADGROUP", "GROUP", "g", "cons",
                    "STREAMS", "dstream", ">"),
              [["dstream", [["1000-1", ["f", "v"]]]]])
        check("RESTORE stream",
              c.cmd("RESTORE", "dstream2", "0", c.cmd("DUMP", "dstream")),
              "OK")
        check("XRANGE restored stream", c.cmd("XRANGE", "dstream2", "-", "+"),
              [["1000-1", ["f", "v"]]])
        check("XINFO GROUPS restored stream",
              c.cmd("XINFO", "GROUPS", "dstream2"),
              [["name", "g", "consumers", 1, "pending", 1,
                "last-delivered-id", "1000-1", "entries-read", 1]])
        check("XPENDING restored stream", c.cmd("XPENDING", "dstream2", "g"),
              [1, "1000-1", "1000-1", [["cons", 1]]])
        # An empty stream (XGROUP CREATE MKSTREAM) is a real value
        # and round-trips too.
        check("XGROUP CREATE dempty MKSTREAM",
              c.cmd("XGROUP", "CREATE", "dempty", "g", "0", "MKSTREAM"),
              "OK")
        check("RESTORE empty stream",
              c.cmd("RESTORE", "dempty2", "0", c.cmd("DUMP", "dempty")),
              "OK")
        check("TYPE restored empty stream", c.cmd("TYPE", "dempty2"),
              "stream")
        check("XLEN restored empty stream", c.cmd("XLEN", "dempty2"), 0)
        # DUMP is a read (no WATCH invalidation); RESTORE is a
        # write and invalidates a WATCH on its key.
        cw = Client(PORT)
        check("WATCH dstr", c.cmd("WATCH", "dstr"), "OK")
        check("DUMP under watch", cw.cmd("DUMP", "dstr"), dstr_payload)
        check("MULTI dump watch", c.cmd("MULTI"), "OK")
        check("queued dump watch", c.cmd("SET", "dtx", "1"), "QUEUED")
        check("EXEC dump watch runs", c.cmd("EXEC"), ["OK"])
        check("WATCH dstr2 restore", c.cmd("WATCH", "dstr2"), "OK")
        check("MULTI restore watch", c.cmd("MULTI"), "OK")
        check("queued restore watch", c.cmd("SET", "dtx", "2"), "QUEUED")
        check("RESTORE watched key",
              cw.cmd("RESTORE", "dstr2", "0", dstr_payload, "REPLACE"),
              "OK")
        check("EXEC restore watch aborts", c.cmd("EXEC"), None)
        cw.close()
        # Inside MULTI both queue and run at EXEC.
        check("MULTI dump/restore", c.cmd("MULTI"), "OK")
        check("MULTI DUMP queued", c.cmd("DUMP", "dstr"), "QUEUED")
        check("MULTI RESTORE queued",
              c.cmd("RESTORE", "dtx2", "0", dstr_payload), "QUEUED")
        check("EXEC dump/restore", c.cmd("EXEC"), [dstr_payload, "OK"])
        check("COMMAND lists DUMP", "DUMP" in c.cmd("COMMAND"), True)
        check("COMMAND lists RESTORE", "RESTORE" in c.cmd("COMMAND"), True)
        check("DUMP/RESTORE cleanup",
              c.cmd("DEL", "dstr", "dstr2", "dttl", "dttl2", "dabs",
                    "drepl", "didle", "dlist", "dlist2", "dset", "dset2",
                    "dhash", "dhash2", "dzset", "dzset2", "dpad", "dpad2",
                    "dstream", "dstream2", "dempty", "dempty2", "dtx",
                    "dtx2"), 23)
        check("DBSIZE after DUMP/RESTORE", c.cmd("DBSIZE"), 0)
        # MIGRATE: move keys to a second cinder over a real socket,
        # building on DUMP/RESTORE. The source key is deleted only
        # after the destination answers +OK (COPY keeps it), the
        # absolute expiry rides along, and propagation rewrites
        # the command as the DEL it performed, so the AOF never
        # re-runs a migration.
        check("MIGRATE too few args", c.cmd("MIGRATE", "127.0.0.1", "7778"),
              ("error", "ERR wrong number of arguments for 'migrate' command"))
        check("MIGRATE bad port",
              c.cmd("MIGRATE", "127.0.0.1", "99999", "k", "0", "5000"),
              ("error", "ERR invalid port"))
        check("MIGRATE db non-integer",
              c.cmd("MIGRATE", "127.0.0.1", "7778", "k", "x", "5000"),
              ("error", "ERR value is not an integer or out of range"))
        check("MIGRATE db negative",
              c.cmd("MIGRATE", "127.0.0.1", "7778", "k", "-1", "5000"),
              ("error", "ERR DB index is out of range"))
        check("MIGRATE timeout non-integer",
              c.cmd("MIGRATE", "127.0.0.1", "7778", "k", "0", "soon"),
              ("error", "ERR timeout is not an integer or out of range"))
        check("MIGRATE timeout negative",
              c.cmd("MIGRATE", "127.0.0.1", "7778", "k", "0", "-1"),
              ("error", "ERR timeout is negative"))
        check("MIGRATE unknown option",
              c.cmd("MIGRATE", "127.0.0.1", "7778", "k", "0", "5000",
                    "BOGUS"),
              ("error", "ERR syntax error"))
        check("MIGRATE empty key no KEYS",
              c.cmd("MIGRATE", "127.0.0.1", "7778", "", "0", "5000"),
              ("error", "ERR syntax error"))
        check("MIGRATE key and KEYS",
              c.cmd("MIGRATE", "127.0.0.1", "7778", "k", "0", "5000",
                    "KEYS", "k"),
              ("error", "ERR syntax error"))
        check("MIGRATE KEYS no keys",
              c.cmd("MIGRATE", "127.0.0.1", "7778", "", "0", "5000",
                    "KEYS"),
              ("error", "ERR syntax error"))
        check("MIGRATE AUTH no password",
              c.cmd("MIGRATE", "127.0.0.1", "7778", "k", "0", "5000",
                    "AUTH"),
              ("error", "ERR syntax error"))
        check("MIGRATE AUTH and AUTH2",
              c.cmd("MIGRATE", "127.0.0.1", "7778", "k", "0", "5000",
                    "AUTH", "p", "AUTH2", "u", "p"),
              ("error", "ERR syntax error"))
        # NOKEY needs no connection: the port is unreachable and
        # the answer is still NOKEY, for one key and for KEYS.
        check("MIGRATE missing NOKEY",
              c.cmd("MIGRATE", "127.0.0.1", "7799", "migghost", "0",
                    "500"),
              "NOKEY")
        check("MIGRATE KEYS all missing NOKEY",
              c.cmd("MIGRATE", "127.0.0.1", "7799", "", "0", "500",
                    "KEYS", "migghost", "migghost2"),
              "NOKEY")
        mig_dest = start_server(
            port=7778,
            data_dir=os.path.join(TMPDIR, "cinder-smoke-migrate"))
        try:
            d = Client(7778)
            # A plain move, TTL preserved as an absolute expiry.
            check("SET mig1", c.cmd("SET", "mig1", "hello", "EX", "100"),
                  "OK")
            check("MIGRATE mig1",
                  c.cmd("MIGRATE", "127.0.0.1", "7778", "mig1", "0",
                        "5000"),
                  "OK")
            check("MIGRATE source gone", c.cmd("EXISTS", "mig1"), 0)
            check("MIGRATE dest value", d.cmd("GET", "mig1"), "hello")
            check("MIGRATE dest TTL ~", 99 <= d.cmd("TTL", "mig1") <= 100,
                  True)
            # COPY keeps the source; without REPLACE the second
            # attempt is the destination's BUSYKEY, reported as a
            # target error, and nothing moves; REPLACE overwrites.
            check("SET mig2", c.cmd("SET", "mig2", "v1"), "OK")
            check("MIGRATE COPY",
                  c.cmd("MIGRATE", "127.0.0.1", "7778", "mig2", "0",
                        "5000", "COPY"),
                  "OK")
            check("MIGRATE COPY source kept", c.cmd("GET", "mig2"), "v1")
            check("MIGRATE COPY dest value", d.cmd("GET", "mig2"), "v1")
            check("MIGRATE BUSYKEY",
                  c.cmd("MIGRATE", "127.0.0.1", "7778", "mig2", "0",
                        "5000"),
                  ("error", "ERR Target instance replied with error: "
                            "BUSYKEY Target key name already exists."))
            check("MIGRATE BUSYKEY source kept", c.cmd("GET", "mig2"),
                  "v1")
            check("SET mig2 v2", c.cmd("SET", "mig2", "v2"), "OK")
            check("MIGRATE REPLACE",
                  c.cmd("MIGRATE", "127.0.0.1", "7778", "mig2", "0",
                        "5000", "REPLACE"),
                  "OK")
            check("MIGRATE REPLACE source gone", c.cmd("EXISTS", "mig2"),
                  0)
            check("MIGRATE REPLACE dest value", d.cmd("GET", "mig2"),
                  "v2")
            # KEYS moves several types at once; missing keys are
            # skipped and a duplicate migrates once.
            check("RPUSH miglist", c.cmd("RPUSH", "miglist", "a", "b"), 2)
            check("HSET mighash", c.cmd("HSET", "mighash", "f", "v"), 1)
            check("SET migstr", c.cmd("SET", "migstr", "s"), "OK")
            check("MIGRATE KEYS",
                  c.cmd("MIGRATE", "127.0.0.1", "7778", "", "0", "5000",
                        "KEYS", "miglist", "migghost", "migstr",
                        "miglist", "mighash"),
                  "OK")
            check("MIGRATE KEYS sources gone",
                  c.cmd("EXISTS", "miglist", "migstr", "mighash"), 0)
            check("MIGRATE KEYS dest list",
                  d.cmd("LRANGE", "miglist", 0, -1), ["a", "b"])
            check("MIGRATE KEYS dest hash",
                  d.cmd("HGETALL", "mighash"), ["f", "v"])
            check("MIGRATE KEYS dest string", d.cmd("GET", "migstr"),
                  "s")
            # Partial progress: the key before the BUSYKEY stays
            # migrated and deleted; the failed key and the one
            # after it stay on the source.
            check("SET migp1", c.cmd("SET", "migp1", "a"), "OK")
            check("SET migp2", c.cmd("SET", "migp2", "b"), "OK")
            check("SET migp3", c.cmd("SET", "migp3", "c"), "OK")
            check("SET dest migp2", d.cmd("SET", "migp2", "existing"),
                  "OK")
            check("MIGRATE partial BUSYKEY",
                  c.cmd("MIGRATE", "127.0.0.1", "7778", "", "0", "5000",
                        "KEYS", "migp1", "migp2", "migp3"),
                  ("error", "ERR Target instance replied with error: "
                            "BUSYKEY Target key name already exists."))
            check("MIGRATE partial first moved",
                  (c.cmd("EXISTS", "migp1"), d.cmd("GET", "migp1")),
                  (0, "a"))
            check("MIGRATE partial failed kept",
                  (c.cmd("GET", "migp2"), d.cmd("GET", "migp2")),
                  ("b", "existing"))
            check("MIGRATE partial rest kept",
                  (c.cmd("GET", "migp3"), d.cmd("EXISTS", "migp3")),
                  ("c", 0))
            check("MIGRATE partial cleanup",
                  c.cmd("DEL", "migp2", "migp3"), 2)
            # AUTH is forwarded; a destination with no
            # --requirepass refuses it (the one-argument form is
            # Redis's no-password-configured error, AUTH2 with a
            # non-default user is WRONGPASS), and any db but 0,
            # as a target error. The AUTH section below migrates
            # into a --requirepass destination successfully.
            check("SET migauth", c.cmd("SET", "migauth", "v"), "OK")
            check("MIGRATE AUTH refused by no-password dest",
                  c.cmd("MIGRATE", "127.0.0.1", "7778", "migauth", "0",
                        "5000", "AUTH", "secret"),
                  ("error", "ERR Target instance replied with error: "
                            "ERR AUTH <password> called without any "
                            "password configured for the default user. "
                            "Are you sure your configuration is "
                            "correct?"))
            check("MIGRATE AUTH2 refused by no-password dest",
                  c.cmd("MIGRATE", "127.0.0.1", "7778", "migauth", "0",
                        "5000", "AUTH2", "user", "secret"),
                  ("error", "ERR Target instance replied with error: "
                            "WRONGPASS invalid username-password pair "
                            "or user is disabled."))
            check("MIGRATE db 1 refused by cinder dest",
                  c.cmd("MIGRATE", "127.0.0.1", "7778", "migauth", "1",
                        "5000"),
                  ("error", "ERR Target instance replied with error: "
                            "ERR DB index is out of range"))
            check("MIGRATE refused source kept", c.cmd("GET", "migauth"),
                  "v")
            check("DEL migauth", c.cmd("DEL", "migauth"), 1)
            # An unreachable destination is IOERR and keeps the
            # source; migrating to this same server times out
            # (the loop is busy migrating and cannot answer
            # itself) and the server answers normally after.
            check("SET migdown", c.cmd("SET", "migdown", "v"), "OK")
            mig_down = c.cmd("MIGRATE", "127.0.0.1", "7799", "migdown",
                             "0", "500")
            check("MIGRATE connect IOERR",
                  mig_down[0] == "error" and mig_down[1].startswith(
                      "IOERR error connecting to the destination "
                      "instance:"),
                  True)
            check("MIGRATE IOERR source kept", c.cmd("GET", "migdown"),
                  "v")
            check("MIGRATE to self times out",
                  c.cmd("MIGRATE", "127.0.0.1", str(PORT), "migdown",
                        "0", "200"),
                  ("error", "IOERR error or timeout reading from the "
                            "destination instance"))
            check("MIGRATE self source kept", c.cmd("GET", "migdown"),
                  "v")
            check("PING after self MIGRATE", c.cmd("PING"), "PONG")
            check("DEL migdown", c.cmd("DEL", "migdown"), 1)
            # A real migration deletes locally, so it invalidates
            # a WATCH on the key; inside MULTI it queues.
            check("SET migwatch", c.cmd("SET", "migwatch", "v"), "OK")
            cw = Client(PORT)
            check("WATCH migwatch", c.cmd("WATCH", "migwatch"), "OK")
            check("MULTI migrate watch", c.cmd("MULTI"), "OK")
            check("queued migrate watch", c.cmd("SET", "migtx", "1"),
                  "QUEUED")
            check("MIGRATE watched key",
                  cw.cmd("MIGRATE", "127.0.0.1", "7778", "migwatch",
                         "0", "5000"),
                  "OK")
            check("EXEC migrate watch aborts", c.cmd("EXEC"), None)
            cw.close()
            check("SET migmulti", c.cmd("SET", "migmulti", "v"), "OK")
            check("MULTI migrate", c.cmd("MULTI"), "OK")
            check("MULTI MIGRATE queued",
                  c.cmd("MIGRATE", "127.0.0.1", "7778", "migmulti",
                        "0", "5000"),
                  "QUEUED")
            check("EXEC migrate", c.cmd("EXEC"), ["OK"])
            check("MIGRATE multi dest", d.cmd("GET", "migmulti"), "v")
            check("COMMAND lists MIGRATE",
                  "MIGRATE" in c.cmd("COMMAND"), True)
            d.close()
        finally:
            mig_dest.terminate()
            mig_dest.wait(timeout=5)
        check("DBSIZE after MIGRATE", c.cmd("DBSIZE"), 0)
        check("SET after flush", c.cmd("SET", "after", "flush"), "OK")
        # Many concurrent clients at once: exercises the epoll loop with
        # dozens of ready fds in a single epoll_wait batch, and the
        # fd-to-client lookup when the client array is large.
        conc = [Client(PORT) for _ in range(64)]
        try:
            for i, cc in enumerate(conc):
                check(f"concurrent SET {i}", cc.cmd("SET", f"conc:{i}", str(i)), "OK")
            ok = all(cc.cmd("GET", f"conc:{i}") == str(i) for i, cc in enumerate(conc))
            check("concurrent GET all", ok, True)
            check("DBSIZE after concurrent", c.cmd("DBSIZE"), 65)
            # Clean up: later tests (AOF restart) count exact keys.
            check("concurrent DEL all", c.cmd("DEL", *[f"conc:{i}" for i in range(64)]), 64)
            check("DBSIZE after concurrent cleanup", c.cmd("DBSIZE"), 1)
        finally:
            for cc in conc:
                cc.close()
        # Lists: push/pop at both ends, length, range, wrong type, TTL.
        check("RPUSH", c.cmd("RPUSH", "mylist", "a", "b", "c"), 3)
        check("LLEN", c.cmd("LLEN", "mylist"), 3)
        check("LRANGE all", c.cmd("LRANGE", "mylist", "0", "-1"), ["a", "b", "c"])
        check("LPUSH", c.cmd("LPUSH", "mylist", "z"), 4)
        check("LRANGE after LPUSH", c.cmd("LRANGE", "mylist", "0", "-1"), ["z", "a", "b", "c"])
        check("LRANGE neg", c.cmd("LRANGE", "mylist", "-2", "-1"), ["b", "c"])
        check("LRANGE empty range", c.cmd("LRANGE", "mylist", "2", "1"), [])
        check("LRANGE out of range", c.cmd("LRANGE", "mylist", "10", "20"), [])
        check("LPOP", c.cmd("LPOP", "mylist"), "z")
        check("RPOP", c.cmd("RPOP", "mylist"), "c")
        check("LLEN after pops", c.cmd("LLEN", "mylist"), 2)
        check("LPOP missing", c.cmd("LPOP", "ghostlist"), None)
        check("RPOP missing", c.cmd("RPOP", "ghostlist"), None)
        check("LLEN missing", c.cmd("LLEN", "ghostlist"), 0)
        check("LRANGE missing", c.cmd("LRANGE", "ghostlist", "0", "-1"), [])
        wrongtype = ("error", "ERR WRONGTYPE Operation against a key holding the wrong kind of value")
        check("LPUSH wrongtype", c.cmd("LPUSH", "after", "x"), wrongtype)
        check("RPUSH wrongtype", c.cmd("RPUSH", "after", "x"), wrongtype)
        check("LPOP wrongtype", c.cmd("LPOP", "after"), wrongtype)
        check("LLEN wrongtype", c.cmd("LLEN", "after"), wrongtype)
        check("LRANGE wrongtype", c.cmd("LRANGE", "after", "0", "-1"), wrongtype)
        check("GET list wrongtype", c.cmd("GET", "mylist"), wrongtype)
        check("INCR list wrongtype", c.cmd("INCR", "mylist"), wrongtype)
        check("LPUSH ttl list", c.cmd("LPUSH", "blinklist", "a"), 1)
        check("PEXPIRE list", c.cmd("PEXPIRE", "blinklist", "50"), 1)
        time.sleep(0.1)
        check("LLEN expired list", c.cmd("LLEN", "blinklist"), 0)
        check("LRANGE expired list", c.cmd("LRANGE", "blinklist", "0", "-1"), [])
        check("RPUSH solo", c.cmd("RPUSH", "solo", "only"), 1)
        check("LPOP solo", c.cmd("LPOP", "solo"), "only")
        check("EXISTS after last pop", c.cmd("EXISTS", "solo"), 0)
        check("DEL list", c.cmd("DEL", "mylist"), 1)
        # List index commands: LINDEX / LSET / LINSERT.
        check("RPUSH idxlist", c.cmd("RPUSH", "idxlist", "a", "b", "c", "d"), 4)
        check("LINDEX 0", c.cmd("LINDEX", "idxlist", "0"), "a")
        check("LINDEX -1", c.cmd("LINDEX", "idxlist", "-1"), "d")
        check("LINDEX 2", c.cmd("LINDEX", "idxlist", "2"), "c")
        check("LINDEX out of range", c.cmd("LINDEX", "idxlist", "4"), None)
        check("LINDEX neg out of range", c.cmd("LINDEX", "idxlist", "-5"), None)
        check("LINDEX missing", c.cmd("LINDEX", "ghostlist", "0"), None)
        check("LSET 1", c.cmd("LSET", "idxlist", "1", "B"), "OK")
        check("LRANGE after LSET", c.cmd("LRANGE", "idxlist", "0", "-1"), ["a", "B", "c", "d"])
        check("LSET -1", c.cmd("LSET", "idxlist", "-1", "D"), "OK")
        check("LINDEX after LSET", c.cmd("LINDEX", "idxlist", "3"), "D")
        check("LSET no-op same value", c.cmd("LSET", "idxlist", "0", "a"), "OK")
        check("LRANGE after no-op LSET", c.cmd("LRANGE", "idxlist", "0", "-1"), ["a", "B", "c", "D"])
        check("LSET missing", c.cmd("LSET", "ghostlist", "0", "x"),
              ("error", "ERR no such key"))
        check("LSET out of range", c.cmd("LSET", "idxlist", "4", "x"),
              ("error", "ERR index out of range"))
        check("LSET wrongtype", c.cmd("LSET", "after", "0", "x"), wrongtype)
        check("LINDEX wrongtype", c.cmd("LINDEX", "after", "0"), wrongtype)
        check("LINSERT BEFORE", c.cmd("LINSERT", "idxlist", "BEFORE", "B", "X"), 5)
        check("LRANGE after LINSERT BEFORE", c.cmd("LRANGE", "idxlist", "0", "-1"),
              ["a", "X", "B", "c", "D"])
        check("LINSERT AFTER", c.cmd("LINSERT", "idxlist", "AFTER", "D", "Y"), 6)
        check("LRANGE after LINSERT AFTER", c.cmd("LRANGE", "idxlist", "0", "-1"),
              ["a", "X", "B", "c", "D", "Y"])
        check("LINSERT pivot absent", c.cmd("LINSERT", "idxlist", "BEFORE", "zzz", "Q"), 0)
        check("LINSERT missing", c.cmd("LINSERT", "ghostlist", "BEFORE", "a", "x"), -1)
        check("LINSERT bad direction", c.cmd("LINSERT", "idxlist", "SIDEWAYS", "a", "x"),
              ("error", "ERR syntax error"))
        check("LINSERT wrongtype", c.cmd("LINSERT", "after", "BEFORE", "a", "x"), wrongtype)
        check("RPUSH ttllist", c.cmd("RPUSH", "ttllist", "a", "b"), 2)
        check("PEXPIRE ttllist", c.cmd("PEXPIRE", "ttllist", "10000"), 1)
        check("LSET ttl list", c.cmd("LSET", "ttllist", "0", "z"), "OK")
        check("TTL survives LSET", c.cmd("TTL", "ttllist") > 0, True)
        check("LINSERT ttl list", c.cmd("LINSERT", "ttllist", "AFTER", "z", "w"), 3)
        check("TTL survives LINSERT", c.cmd("TTL", "ttllist") > 0, True)
        # LPUSHX / RPUSHX / LTRIM / LMOVE.
        check("RPUSH trimlist", c.cmd("RPUSH", "trimlist", "a", "b", "c", "d", "e"), 5)
        check("LPUSHX existing", c.cmd("LPUSHX", "trimlist", "z"), 6)
        check("RPUSHX existing", c.cmd("RPUSHX", "trimlist", "f"), 7)
        check("LRANGE after LPUSHX/RPUSHX", c.cmd("LRANGE", "trimlist", "0", "-1"),
              ["z", "a", "b", "c", "d", "e", "f"])
        check("LPUSHX missing", c.cmd("LPUSHX", "ghostlist", "x"), 0)
        check("RPUSHX missing", c.cmd("RPUSHX", "ghostlist", "x"), 0)
        check("EXISTS after LPUSHX missing", c.cmd("EXISTS", "ghostlist"), 0)
        check("LPUSHX multi", c.cmd("LPUSHX", "trimlist", "y", "x"), 9)
        check("LRANGE after LPUSHX multi", c.cmd("LRANGE", "trimlist", "0", "-1"),
              ["x", "y", "z", "a", "b", "c", "d", "e", "f"])
        check("LPUSHX wrongtype", c.cmd("LPUSHX", "after", "x"), wrongtype)
        check("RPUSHX wrongtype", c.cmd("RPUSHX", "after", "x"), wrongtype)
        check("LTRIM middle", c.cmd("LTRIM", "trimlist", "2", "4"), "OK")
        check("LRANGE after LTRIM", c.cmd("LRANGE", "trimlist", "0", "-1"), ["z", "a", "b"])
        check("LTRIM negative", c.cmd("LTRIM", "trimlist", "-2", "-1"), "OK")
        check("LRANGE after LTRIM neg", c.cmd("LRANGE", "trimlist", "0", "-1"), ["a", "b"])
        check("LTRIM whole list", c.cmd("LTRIM", "trimlist", "0", "-1"), "OK")
        check("LRANGE after whole LTRIM", c.cmd("LRANGE", "trimlist", "0", "-1"), ["a", "b"])
        check("LTRIM empty range deletes", c.cmd("LTRIM", "trimlist", "5", "2"), "OK")
        check("EXISTS after empty LTRIM", c.cmd("EXISTS", "trimlist"), 0)
        check("LTRIM missing", c.cmd("LTRIM", "ghostlist", "0", "-1"), "OK")
        check("LTRIM wrongtype", c.cmd("LTRIM", "after", "0", "-1"), wrongtype)
        check("LTRIM ttl list", c.cmd("LTRIM", "ttllist", "0", "1"), "OK")
        check("LRANGE after LTRIM ttl", c.cmd("LRANGE", "ttllist", "0", "-1"), ["z", "w"])
        check("TTL survives LTRIM", c.cmd("TTL", "ttllist") > 0, True)
        check("RPUSH srclist", c.cmd("RPUSH", "srclist", "a", "b", "c"), 3)
        check("LMOVE left left", c.cmd("LMOVE", "srclist", "dstlist", "LEFT", "LEFT"), "a")
        check("LRANGE source after LMOVE", c.cmd("LRANGE", "srclist", "0", "-1"), ["b", "c"])
        check("LRANGE dest after LMOVE", c.cmd("LRANGE", "dstlist", "0", "-1"), ["a"])
        check("LMOVE right right", c.cmd("LMOVE", "srclist", "dstlist", "RIGHT", "RIGHT"), "c")
        check("LRANGE dest after LMOVE RR", c.cmd("LRANGE", "dstlist", "0", "-1"), ["a", "c"])
        check("LMOVE empties source", c.cmd("LMOVE", "srclist", "dstlist", "LEFT", "RIGHT"), "b")
        check("EXISTS after LMOVE empties", c.cmd("EXISTS", "srclist"), 0)
        check("LRANGE dest after emptying", c.cmd("LRANGE", "dstlist", "0", "-1"), ["a", "c", "b"])
        check("LMOVE missing source", c.cmd("LMOVE", "ghostlist", "dstlist", "LEFT", "RIGHT"), None)
        check("LMOVE same key", c.cmd("LMOVE", "dstlist", "dstlist", "LEFT", "RIGHT"), "a")
        check("LRANGE after same-key LMOVE", c.cmd("LRANGE", "dstlist", "0", "-1"), ["c", "b", "a"])
        check("LMOVE bad direction", c.cmd("LMOVE", "dstlist", "dstlist", "UP", "RIGHT"),
              ("error", "ERR syntax error"))
        check("LMOVE wrongtype source", c.cmd("LMOVE", "after", "dstlist", "LEFT", "RIGHT"), wrongtype)
        check("LMOVE wrongtype dest", c.cmd("LMOVE", "dstlist", "after", "LEFT", "RIGHT"), wrongtype)
        check("LRANGE dest after wrongtype LMOVE", c.cmd("LRANGE", "dstlist", "0", "-1"),
              ["c", "b", "a"])
        cmds = c.cmd("COMMAND")
        check("COMMAND lists LINDEX", "LINDEX" in cmds, True)
        check("COMMAND lists LSET", "LSET" in cmds, True)
        check("COMMAND lists LINSERT", "LINSERT" in cmds, True)
        check("COMMAND lists LPUSHX", "LPUSHX" in cmds, True)
        check("COMMAND lists RPUSHX", "RPUSHX" in cmds, True)
        check("COMMAND lists LTRIM", "LTRIM" in cmds, True)
        check("COMMAND lists LMOVE", "LMOVE" in cmds, True)
        check("DEL idxlist", c.cmd("DEL", "idxlist", "ttllist"), 2)
        check("DEL dstlist", c.cmd("DEL", "dstlist"), 1)
        # Sets: add/dedup, membership, remove, wrong type, TTL, emptying.
        check("SADD", c.cmd("SADD", "myset", "a", "b", "c"), 3)
        check("SADD dup", c.cmd("SADD", "myset", "b", "d"), 1)
        check("SCARD", c.cmd("SCARD", "myset"), 4)
        check("SISMEMBER yes", c.cmd("SISMEMBER", "myset", "a"), 1)
        check("SISMEMBER no", c.cmd("SISMEMBER", "myset", "zzz"), 0)
        check("SMISMEMBER mixed", c.cmd("SMISMEMBER", "myset", "a", "zzz", "b", "c"), [1, 0, 1, 1])
        check("SMISMEMBER one", c.cmd("SMISMEMBER", "myset", "d"), [1])
        check("SMISMEMBER missing", c.cmd("SMISMEMBER", "ghostset", "a", "b"), [0, 0])
        check("SMISMEMBER dup member", c.cmd("SMISMEMBER", "myset", "a", "a"), [1, 1])
        check("SMISMEMBER no members", c.cmd("SMISMEMBER", "myset"),
              ("error", "ERR wrong number of arguments for 'smismember' command"))
        check("SMISMEMBER wrongtype", c.cmd("SMISMEMBER", "after", "x"), wrongtype)
        check("COMMAND lists SMISMEMBER", "SMISMEMBER" in cmds, True)
        # SRANDMEMBER. myset holds a, b, c, d.
        check("SRANDMEMBER one in set", c.cmd("SRANDMEMBER", "myset") in ["a", "b", "c", "d"], True)
        check("SRANDMEMBER missing", c.cmd("SRANDMEMBER", "ghostset"), None)
        check("SRANDMEMBER all", sorted(c.cmd("SRANDMEMBER", "myset", "4")), ["a", "b", "c", "d"])
        check("SRANDMEMBER over count", sorted(c.cmd("SRANDMEMBER", "myset", "10")),
              ["a", "b", "c", "d"])
        check("SRANDMEMBER zero", c.cmd("SRANDMEMBER", "myset", "0"), [])
        got = c.cmd("SRANDMEMBER", "myset", "-5")
        check("SRANDMEMBER negative count len", len(got), 5)
        check("SRANDMEMBER negative count members",
              all(m in ["a", "b", "c", "d"] for m in got), True)
        check("SRANDMEMBER bad count", c.cmd("SRANDMEMBER", "myset", "xx"),
              ("error", "ERR value is not an integer or out of range"))
        check("SRANDMEMBER wrongtype", c.cmd("SRANDMEMBER", "after"), wrongtype)
        check("SRANDMEMBER wrongtype count", c.cmd("SRANDMEMBER", "after", "2"), wrongtype)
        check("COMMAND lists SRANDMEMBER", "SRANDMEMBER" in cmds, True)
        # SPOP. popset holds a, b, c, d.
        check("SADD popset", c.cmd("SADD", "popset", "a", "b", "c", "d"), 4)
        popped = c.cmd("SPOP", "popset")
        check("SPOP one in set", popped in ["a", "b", "c", "d"], True)
        check("SPOP removed it", popped not in c.cmd("SMEMBERS", "popset"), True)
        check("SCARD after SPOP", c.cmd("SCARD", "popset"), 3)
        check("SPOP missing", c.cmd("SPOP", "ghostset"), None)
        check("SPOP missing count", c.cmd("SPOP", "ghostset", "2"), [])
        rest = c.cmd("SMEMBERS", "popset")
        popped2 = c.cmd("SPOP", "popset", "2")
        check("SPOP count len", len(popped2), 2)
        check("SPOP count distinct", len(set(popped2)), 2)
        check("SPOP count members", all(m in rest for m in popped2), True)
        check("SCARD after SPOP count", c.cmd("SCARD", "popset"), 1)
        check("SPOP count zero", c.cmd("SPOP", "popset", "0"), [])
        check("SCARD after SPOP zero", c.cmd("SCARD", "popset"), 1)
        check("SPOP over count", len(c.cmd("SPOP", "popset", "10")), 1)
        check("EXISTS after SPOP empties", c.cmd("EXISTS", "popset"), 0)
        check("SPOP negative count", c.cmd("SPOP", "popset", "-1"),
              ("error", "ERR value is out of range"))
        check("SPOP bad count", c.cmd("SPOP", "popset", "xx"),
              ("error", "ERR value is not an integer or out of range"))
        check("SPOP no key", c.cmd("SPOP"),
              ("error", "ERR wrong number of arguments for 'spop' command"))
        check("SPOP wrongtype", c.cmd("SPOP", "after"), wrongtype)
        check("SPOP wrongtype count", c.cmd("SPOP", "after", "2"), wrongtype)
        check("COMMAND lists SPOP", "SPOP" in cmds, True)
        # A real SPOP invalidates a WATCH on the key; a no-op SPOP
        # (missing key) does not. And a SPOP queued in MULTI pops at
        # EXEC, through the same log-and-replicate path.
        cp = Client(PORT)
        check("SADD popset2", c.cmd("SADD", "popset2", "x", "y", "z"), 3)
        check("WATCH popset2", c.cmd("WATCH", "popset2"), "OK")
        check("MULTI popset2", c.cmd("MULTI"), "OK")
        check("queued popset2", c.cmd("SET", "wkey", "v"), "QUEUED")
        check("SPOP watch write", cp.cmd("SPOP", "popset2") in ["x", "y", "z"], True)
        check("EXEC popset2 aborts", c.cmd("EXEC"), None)
        check("wkey not set", c.cmd("EXISTS", "wkey"), 0)
        check("WATCH ghostset", c.cmd("WATCH", "ghostset"), "OK")
        check("MULTI ghostset", c.cmd("MULTI"), "OK")
        check("queued ghostset", c.cmd("SET", "wkey2", "v"), "QUEUED")
        check("SPOP watch noop", cp.cmd("SPOP", "ghostset"), None)
        check("EXEC ghostset runs", c.cmd("EXEC"), ["OK"])
        check("SADD popset3", c.cmd("SADD", "popset3", "p", "q"), 2)
        check("MULTI popset3", c.cmd("MULTI"), "OK")
        check("queued SPOP popset3", c.cmd("SPOP", "popset3"), "QUEUED")
        check("EXEC SPOP popset3", c.cmd("EXEC")[0] in ["p", "q"], True)
        check("SCARD after EXEC SPOP", c.cmd("SCARD", "popset3"), 1)
        cp.close()
        check("DEL popset keys", c.cmd("DEL", "popset2", "popset3", "wkey2"), 3)
        # SDIFF. dset1 holds a, b, c; dset2 holds b, d; dset3 holds c.
        check("SADD dset1", c.cmd("SADD", "dset1", "a", "b", "c"), 3)
        check("SADD dset2", c.cmd("SADD", "dset2", "b", "d"), 2)
        check("SADD dset3", c.cmd("SADD", "dset3", "c"), 1)
        check("SDIFF one", c.cmd("SDIFF", "dset1"), ["a", "b", "c"])
        check("SDIFF two", c.cmd("SDIFF", "dset1", "dset2"), ["a", "c"])
        check("SDIFF three", c.cmd("SDIFF", "dset1", "dset2", "dset3"), ["a"])
        check("SDIFF missing other", c.cmd("SDIFF", "dset1", "ghostset"), ["a", "b", "c"])
        check("SDIFF missing first", c.cmd("SDIFF", "ghostset"), [])
        check("SDIFF missing first two", c.cmd("SDIFF", "ghostset", "dset1"), [])
        check("SDIFF wrongtype", c.cmd("SDIFF", "dset1", "after"), wrongtype)
        check("SDIFF wrongtype first", c.cmd("SDIFF", "after", "dset1"), wrongtype)
        check("SDIFF no keys", c.cmd("SDIFF"),
              ("error", "ERR wrong number of arguments for 'sdiff' command"))
        check("COMMAND lists SDIFF", "SDIFF" in c.cmd("COMMAND"), True)
        # SDIFFSTORE. The difference of dset1 minus dset2 is a, c.
        check("SDIFFSTORE one", c.cmd("SDIFFSTORE", "dfdest2", "dset1"), 3)
        check("SDIFFSTORE one members", c.cmd("SMEMBERS", "dfdest2"), ["a", "b", "c"])
        check("SDIFFSTORE two", c.cmd("SDIFFSTORE", "dfdest2", "dset1", "dset2"), 2)
        check("SDIFFSTORE two members", c.cmd("SMEMBERS", "dfdest2"), ["a", "c"])
        check("SDIFFSTORE missing other", c.cmd("SDIFFSTORE", "dfdest2", "dset1", "ghostset"), 3)
        check("SDIFFSTORE missing other members", c.cmd("SMEMBERS", "dfdest2"),
              ["a", "b", "c"])
        check("SDIFFSTORE missing first", c.cmd("SDIFFSTORE", "dfdest2", "ghostset", "dset2"), 0)
        check("SDIFFSTORE missing first dest gone", c.cmd("EXISTS", "dfdest2"), 0)
        # Overwriting a string destination replaces it, and the
        # destination's TTL is cleared by the overwrite.
        check("SDIFFSTORE string dest setup", c.cmd("SET", "strdest4", "old"), "OK")
        check("SDIFFSTORE overwrites string", c.cmd("SDIFFSTORE", "strdest4", "dset1", "dset2"), 2)
        check("SDIFFSTORE string dest is set", c.cmd("TYPE", "strdest4"), "set")
        check("SDIFFSTORE string dest GET wrongtype", c.cmd("GET", "strdest4"), wrongtype)
        check("SDIFFSTORE restore diff", c.cmd("SDIFFSTORE", "dfdest2", "dset1", "dset2"), 2)
        check("SDIFFSTORE TTL setup", c.cmd("EXPIRE", "dfdest2", "100"), 1)
        check("SDIFFSTORE overwrites TTL", c.cmd("SDIFFSTORE", "dfdest2", "dset1"), 3)
        check("SDIFFSTORE TTL cleared", c.cmd("TTL", "dfdest2"), -1)
        # An empty result deletes the destination instead of leaving
        # an empty set, and a missing destination stays missing.
        check("SDIFFSTORE empty deletes", c.cmd("SDIFFSTORE", "dfdest2", "dset1", "dset1"), 0)
        check("SDIFFSTORE empty dest gone", c.cmd("EXISTS", "dfdest2"), 0)
        check("SDIFFSTORE empty missing dest", c.cmd("SDIFFSTORE", "newdest3", "ghostset"), 0)
        check("SDIFFSTORE empty missing dest gone", c.cmd("EXISTS", "newdest3"), 0)
        check("SDIFFSTORE wrongtype", c.cmd("SDIFFSTORE", "dfdest2", "dset1", "after"), wrongtype)
        check("SDIFFSTORE wrong args", c.cmd("SDIFFSTORE", "dfdest2"),
              ("error", "ERR wrong number of arguments for 'sdiffstore' command"))
        check("COMMAND lists SDIFFSTORE", "SDIFFSTORE" in c.cmd("COMMAND"), True)
        # A SDIFFSTORE that reproduces the destination exactly is a
        # no-op and does not invalidate a WATCH; one that changes it
        # does. Restore the plain difference into dfdest2 first.
        check("SDIFFSTORE restore difference", c.cmd("SDIFFSTORE", "dfdest2", "dset1", "dset2"), 2)
        check("WATCH sdiffstore noop", c.cmd("WATCH", "dfdest2"), "OK")
        check("SDIFFSTORE noop", c.cmd("SDIFFSTORE", "dfdest2", "dset1", "dset2"), 2)
        check("MULTI sdiffstore noop watch", c.cmd("MULTI"), "OK")
        check("MULTI sdiffstore noop SET queued", c.cmd("SET", "wtestkey2", "v1"), "QUEUED")
        check("EXEC sdiffstore noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wtestkey2 after sdiffstore noop EXEC", c.cmd("GET", "wtestkey2"), "v1")
        check("WATCH sdiffstore change", c.cmd("WATCH", "dfdest2"), "OK")
        check("SDIFFSTORE change", c.cmd("SDIFFSTORE", "dfdest2", "dset1"), 3)
        check("MULTI sdiffstore change watch", c.cmd("MULTI"), "OK")
        check("MULTI sdiffstore change SET queued", c.cmd("SET", "wtestkey2", "v2"), "QUEUED")
        check("EXEC sdiffstore change watch aborts", c.cmd("EXEC"), None)
        check("wtestkey2 unchanged after sdiffstore abort", c.cmd("GET", "wtestkey2"), "v1")
        # The destination may be one of the inputs: the difference
        # is computed before the destination is overwritten.
        check("SDIFFSTORE dest is input", c.cmd("SDIFFSTORE", "dset1", "dset1", "dset2"), 2)
        check("SDIFFSTORE dest is input members", c.cmd("SMEMBERS", "dset1"), ["a", "c"])
        check("SDIFF cleanup", c.cmd("DEL", "dset1", "dset2", "dset3", "dfdest2", "strdest4",
                                     "wtestkey2"), 6)
        # SINTER. iset1 holds a, b, c; iset2 holds b, d; iset3 holds b, c.
        check("SADD iset1", c.cmd("SADD", "iset1", "a", "b", "c"), 3)
        check("SADD iset2", c.cmd("SADD", "iset2", "b", "d"), 2)
        check("SADD iset3", c.cmd("SADD", "iset3", "b", "c"), 2)
        check("SINTER one", c.cmd("SINTER", "iset1"), ["a", "b", "c"])
        check("SINTER two", c.cmd("SINTER", "iset1", "iset2"), ["b"])
        check("SINTER three", c.cmd("SINTER", "iset1", "iset2", "iset3"), ["b"])
        check("SINTER missing other", c.cmd("SINTER", "iset1", "ghostset"), [])
        check("SINTER missing first", c.cmd("SINTER", "ghostset"), [])
        check("SINTER missing first two", c.cmd("SINTER", "ghostset", "iset1"), [])
        check("SINTER wrongtype", c.cmd("SINTER", "iset1", "after"), wrongtype)
        check("SINTER wrongtype first", c.cmd("SINTER", "after", "iset1"), wrongtype)
        check("SINTER no keys", c.cmd("SINTER"),
              ("error", "ERR wrong number of arguments for 'sinter' command"))
        check("COMMAND lists SINTER", "SINTER" in c.cmd("COMMAND"), True)
        # SINTERSTORE. The intersection of iset1 and iset2 is b.
        check("SINTERSTORE one", c.cmd("SINTERSTORE", "idest2", "iset1"), 3)
        check("SINTERSTORE one members", c.cmd("SMEMBERS", "idest2"), ["a", "b", "c"])
        check("SINTERSTORE two", c.cmd("SINTERSTORE", "idest2", "iset1", "iset2"), 1)
        check("SINTERSTORE two members", c.cmd("SMEMBERS", "idest2"), ["b"])
        check("SINTERSTORE missing other", c.cmd("SINTERSTORE", "idest2", "iset1", "ghostset"), 0)
        check("SINTERSTORE missing other dest gone", c.cmd("EXISTS", "idest2"), 0)
        check("SINTERSTORE missing first", c.cmd("SINTERSTORE", "idest2", "ghostset", "iset2"), 0)
        check("SINTERSTORE missing first dest gone", c.cmd("EXISTS", "idest2"), 0)
        # Overwriting a string destination replaces it, and the
        # destination's TTL is cleared by the overwrite.
        check("SINTERSTORE string dest setup", c.cmd("SET", "strdest5", "old"), "OK")
        check("SINTERSTORE overwrites string", c.cmd("SINTERSTORE", "strdest5", "iset1", "iset2"), 1)
        check("SINTERSTORE string dest is set", c.cmd("TYPE", "strdest5"), "set")
        check("SINTERSTORE string dest GET wrongtype", c.cmd("GET", "strdest5"), wrongtype)
        check("SINTERSTORE restore intersection", c.cmd("SINTERSTORE", "idest2", "iset1", "iset2"), 1)
        check("SINTERSTORE TTL setup", c.cmd("EXPIRE", "idest2", "100"), 1)
        check("SINTERSTORE overwrites TTL", c.cmd("SINTERSTORE", "idest2", "iset1"), 3)
        check("SINTERSTORE TTL cleared", c.cmd("TTL", "idest2"), -1)
        # An empty result deletes the destination instead of leaving
        # an empty set, and a missing destination stays missing.
        check("SINTERSTORE empty deletes", c.cmd("SINTERSTORE", "idest2", "iset1", "ghostset"), 0)
        check("SINTERSTORE empty dest gone", c.cmd("EXISTS", "idest2"), 0)
        check("SINTERSTORE empty missing dest", c.cmd("SINTERSTORE", "newdest4", "ghostset"), 0)
        check("SINTERSTORE empty missing dest gone", c.cmd("EXISTS", "newdest4"), 0)
        check("SINTERSTORE wrongtype", c.cmd("SINTERSTORE", "idest2", "iset1", "after"), wrongtype)
        check("SINTERSTORE wrong args", c.cmd("SINTERSTORE", "idest2"),
              ("error", "ERR wrong number of arguments for 'sinterstore' command"))
        check("COMMAND lists SINTERSTORE", "SINTERSTORE" in c.cmd("COMMAND"), True)
        # A SINTERSTORE that reproduces the destination exactly is a
        # no-op and does not invalidate a WATCH; one that changes it
        # does. Restore the plain intersection into idest2 first.
        check("SINTERSTORE restore intersection 2", c.cmd("SINTERSTORE", "idest2", "iset1", "iset2"), 1)
        check("WATCH sinterstore noop", c.cmd("WATCH", "idest2"), "OK")
        check("SINTERSTORE noop", c.cmd("SINTERSTORE", "idest2", "iset1", "iset2"), 1)
        check("MULTI sinterstore noop watch", c.cmd("MULTI"), "OK")
        check("MULTI sinterstore noop SET queued", c.cmd("SET", "wtestkey3", "v1"), "QUEUED")
        check("EXEC sinterstore noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wtestkey3 after sinterstore noop EXEC", c.cmd("GET", "wtestkey3"), "v1")
        check("WATCH sinterstore change", c.cmd("WATCH", "idest2"), "OK")
        check("SINTERSTORE change", c.cmd("SINTERSTORE", "idest2", "iset1"), 3)
        check("MULTI sinterstore change watch", c.cmd("MULTI"), "OK")
        check("MULTI sinterstore change SET queued", c.cmd("SET", "wtestkey3", "v2"), "QUEUED")
        check("EXEC sinterstore change watch aborts", c.cmd("EXEC"), None)
        check("wtestkey3 unchanged after sinterstore abort", c.cmd("GET", "wtestkey3"), "v1")
        # The destination may be one of the inputs: the intersection
        # is computed before the destination is overwritten.
        check("SINTERSTORE dest is input", c.cmd("SINTERSTORE", "iset1", "iset1", "iset2"), 1)
        check("SINTERSTORE dest is input members", c.cmd("SMEMBERS", "iset1"), ["b"])
        # SINTERCARD. iset1 was overwritten above to just b, so
        # rebuild the three sets: iset1 a,b,c; iset2 b,d; iset3 b,c.
        check("SINTERCARD setup del", c.cmd("DEL", "iset1", "iset2", "iset3"), 3)
        check("SINTERCARD setup 1", c.cmd("SADD", "iset1", "a", "b", "c"), 3)
        check("SINTERCARD setup 2", c.cmd("SADD", "iset2", "b", "d"), 2)
        check("SINTERCARD setup 3", c.cmd("SADD", "iset3", "b", "c"), 2)
        check("SINTERCARD one", c.cmd("SINTERCARD", "1", "iset1"), 3)
        check("SINTERCARD two", c.cmd("SINTERCARD", "2", "iset1", "iset3"), 2)
        check("SINTERCARD three", c.cmd("SINTERCARD", "3", "iset1", "iset2", "iset3"), 1)
        check("SINTERCARD same key twice", c.cmd("SINTERCARD", "2", "iset1", "iset1"), 3)
        check("SINTERCARD missing other", c.cmd("SINTERCARD", "2", "iset1", "ghostset"), 0)
        check("SINTERCARD missing first", c.cmd("SINTERCARD", "2", "ghostset", "iset1"), 0)
        check("SINTERCARD limit below", c.cmd("SINTERCARD", "2", "iset1", "iset3", "LIMIT", "1"), 1)
        check("SINTERCARD limit exact", c.cmd("SINTERCARD", "2", "iset1", "iset3", "LIMIT", "2"), 2)
        check("SINTERCARD limit above", c.cmd("SINTERCARD", "2", "iset1", "iset3", "LIMIT", "99"), 2)
        check("SINTERCARD limit zero unlimited",
              c.cmd("SINTERCARD", "2", "iset1", "iset3", "LIMIT", "0"), 2)
        check("SINTERCARD limit lowercase",
              c.cmd("SINTERCARD", "2", "iset1", "iset3", "limit", "1"), 1)
        check("SINTERCARD wrongtype", c.cmd("SINTERCARD", "2", "iset1", "after"), wrongtype)
        check("SINTERCARD wrongtype first", c.cmd("SINTERCARD", "2", "after", "iset1"), wrongtype)
        check("SINTERCARD no keys", c.cmd("SINTERCARD", "0"),
              ("error", "ERR wrong number of arguments for 'sintercard' command"))
        check("SINTERCARD zero numkeys", c.cmd("SINTERCARD", "0", "iset1"),
              ("error", "ERR at least 1 input key is needed for 'sintercard' command"))
        check("SINTERCARD bad numkeys", c.cmd("SINTERCARD", "x", "iset1"),
              ("error", "ERR at least 1 input key is needed for 'sintercard' command"))
        check("SINTERCARD numkeys too large", c.cmd("SINTERCARD", "3", "iset1", "iset3"),
              ("error", "ERR wrong number of arguments for 'sintercard' command"))
        check("SINTERCARD extra arg", c.cmd("SINTERCARD", "1", "iset1", "iset3"),
              ("error", "ERR syntax error"))
        check("SINTERCARD limit missing value", c.cmd("SINTERCARD", "1", "iset1", "LIMIT"),
              ("error", "ERR syntax error"))
        check("SINTERCARD limit negative",
              c.cmd("SINTERCARD", "1", "iset1", "LIMIT", "-1"),
              ("error", "ERR LIMIT can't be negative"))
        check("SINTERCARD limit not integer",
              c.cmd("SINTERCARD", "1", "iset1", "LIMIT", "x"),
              ("error", "ERR value is not an integer or out of range"))
        check("COMMAND lists SINTERCARD", "SINTERCARD" in c.cmd("COMMAND"), True)
        # A read: it does not invalidate a WATCH on an input.
        check("WATCH sintercard", c.cmd("WATCH", "iset1"), "OK")
        check("SINTERCARD under watch", c.cmd("SINTERCARD", "2", "iset1", "iset3"), 2)
        check("MULTI sintercard watch", c.cmd("MULTI"), "OK")
        check("MULTI sintercard SET queued", c.cmd("SET", "wtestkey3", "v1"), "QUEUED")
        check("EXEC sintercard watch runs", c.cmd("EXEC"), ["OK"])
        check("SINTER cleanup", c.cmd("DEL", "iset1", "iset2", "iset3", "idest2", "strdest5",
                                      "wtestkey3"), 6)
        # SUNION. uset1 holds a, b, c; uset2 holds b, d; uset3 holds
        # c, e. Members come back once each, in first-seen order.
        check("SADD uset1", c.cmd("SADD", "uset1", "a", "b", "c"), 3)
        check("SADD uset2", c.cmd("SADD", "uset2", "b", "d"), 2)
        check("SADD uset3", c.cmd("SADD", "uset3", "c", "e"), 2)
        check("SUNION one", c.cmd("SUNION", "uset1"), ["a", "b", "c"])
        check("SUNION two", c.cmd("SUNION", "uset1", "uset2"), ["a", "b", "c", "d"])
        check("SUNION three", c.cmd("SUNION", "uset1", "uset2", "uset3"),
              ["a", "b", "c", "d", "e"])
        check("SUNION order follows inputs", c.cmd("SUNION", "uset2", "uset1"),
              ["b", "d", "a", "c"])
        check("SUNION same key twice", c.cmd("SUNION", "uset1", "uset1"), ["a", "b", "c"])
        check("SUNION missing other", c.cmd("SUNION", "uset1", "ghostset"), ["a", "b", "c"])
        check("SUNION missing first", c.cmd("SUNION", "ghostset", "uset2"), ["b", "d"])
        check("SUNION all missing", c.cmd("SUNION", "ghostset", "ghostset2"), [])
        check("SUNION wrongtype", c.cmd("SUNION", "uset1", "after"), wrongtype)
        check("SUNION wrongtype first", c.cmd("SUNION", "after", "uset1"), wrongtype)
        check("SUNION no keys", c.cmd("SUNION"),
              ("error", "ERR wrong number of arguments for 'sunion' command"))
        check("COMMAND lists SUNION", "SUNION" in c.cmd("COMMAND"), True)
        # SUNIONSTORE. The union of uset1 and uset2 is a, b, c, d.
        check("SUNIONSTORE one", c.cmd("SUNIONSTORE", "udest2", "uset1"), 3)
        check("SUNIONSTORE one members", c.cmd("SMEMBERS", "udest2"), ["a", "b", "c"])
        check("SUNIONSTORE two", c.cmd("SUNIONSTORE", "udest2", "uset1", "uset2"), 4)
        check("SUNIONSTORE two members", c.cmd("SMEMBERS", "udest2"), ["a", "b", "c", "d"])
        check("SUNIONSTORE three", c.cmd("SUNIONSTORE", "udest2", "uset1", "uset2", "uset3"), 5)
        check("SUNIONSTORE three members", c.cmd("SMEMBERS", "udest2"),
              ["a", "b", "c", "d", "e"])
        check("SUNIONSTORE missing other", c.cmd("SUNIONSTORE", "udest2", "uset1", "ghostset"), 3)
        check("SUNIONSTORE missing other members", c.cmd("SMEMBERS", "udest2"),
              ["a", "b", "c"])
        check("SUNIONSTORE missing first", c.cmd("SUNIONSTORE", "udest2", "ghostset", "uset2"), 2)
        check("SUNIONSTORE missing first members", c.cmd("SMEMBERS", "udest2"), ["b", "d"])
        # Overwriting a string destination replaces it, and the
        # destination's TTL is cleared by the overwrite.
        check("SUNIONSTORE string dest setup", c.cmd("SET", "strdest6", "old"), "OK")
        check("SUNIONSTORE overwrites string", c.cmd("SUNIONSTORE", "strdest6", "uset1", "uset2"), 4)
        check("SUNIONSTORE string dest is set", c.cmd("TYPE", "strdest6"), "set")
        check("SUNIONSTORE string dest GET wrongtype", c.cmd("GET", "strdest6"), wrongtype)
        check("SUNIONSTORE restore union", c.cmd("SUNIONSTORE", "udest2", "uset1", "uset2"), 4)
        check("SUNIONSTORE TTL setup", c.cmd("EXPIRE", "udest2", "100"), 1)
        check("SUNIONSTORE overwrites TTL", c.cmd("SUNIONSTORE", "udest2", "uset1"), 3)
        check("SUNIONSTORE TTL cleared", c.cmd("TTL", "udest2"), -1)
        # An empty result deletes the destination instead of leaving
        # an empty set, and a missing destination stays missing.
        check("SUNIONSTORE empty deletes", c.cmd("SUNIONSTORE", "udest2", "ghostset"), 0)
        check("SUNIONSTORE empty dest gone", c.cmd("EXISTS", "udest2"), 0)
        check("SUNIONSTORE empty missing dest", c.cmd("SUNIONSTORE", "newdest5", "ghostset"), 0)
        check("SUNIONSTORE empty missing dest gone", c.cmd("EXISTS", "newdest5"), 0)
        check("SUNIONSTORE wrongtype", c.cmd("SUNIONSTORE", "udest2", "uset1", "after"), wrongtype)
        check("SUNIONSTORE wrong args", c.cmd("SUNIONSTORE", "udest2"),
              ("error", "ERR wrong number of arguments for 'sunionstore' command"))
        check("COMMAND lists SUNIONSTORE", "SUNIONSTORE" in c.cmd("COMMAND"), True)
        # A SUNIONSTORE that reproduces the destination exactly is a
        # no-op and does not invalidate a WATCH; one that changes it
        # does. Restore the plain union into udest2 first.
        check("SUNIONSTORE restore union 2", c.cmd("SUNIONSTORE", "udest2", "uset1", "uset2"), 4)
        check("WATCH sunionstore noop", c.cmd("WATCH", "udest2"), "OK")
        check("SUNIONSTORE noop", c.cmd("SUNIONSTORE", "udest2", "uset2", "uset1"), 4)
        check("MULTI sunionstore noop watch", c.cmd("MULTI"), "OK")
        check("MULTI sunionstore noop SET queued", c.cmd("SET", "wtestkey4", "v1"), "QUEUED")
        check("EXEC sunionstore noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wtestkey4 after sunionstore noop EXEC", c.cmd("GET", "wtestkey4"), "v1")
        check("WATCH sunionstore change", c.cmd("WATCH", "udest2"), "OK")
        check("SUNIONSTORE change", c.cmd("SUNIONSTORE", "udest2", "uset1"), 3)
        check("MULTI sunionstore change watch", c.cmd("MULTI"), "OK")
        check("MULTI sunionstore change SET queued", c.cmd("SET", "wtestkey4", "v2"), "QUEUED")
        check("EXEC sunionstore change watch aborts", c.cmd("EXEC"), None)
        check("wtestkey4 unchanged after sunionstore abort", c.cmd("GET", "wtestkey4"), "v1")
        # The destination may be one of the inputs, first or later:
        # the union is computed before the destination is overwritten.
        check("SUNIONSTORE dest is first input", c.cmd("SUNIONSTORE", "uset1", "uset1", "uset2"), 4)
        check("SUNIONSTORE dest is first input members", c.cmd("SMEMBERS", "uset1"),
              ["a", "b", "c", "d"])
        check("SUNIONSTORE dest is later input", c.cmd("SUNIONSTORE", "uset2", "uset3", "uset2"), 4)
        check("SUNIONSTORE dest is later input members", c.cmd("SMEMBERS", "uset2"),
              ["c", "e", "b", "d"])
        check("SUNION cleanup", c.cmd("DEL", "uset1", "uset2", "uset3", "udest2", "strdest6",
                                      "wtestkey4"), 6)
        # SMOVE. msrc holds a, b, c; mdst holds c, d.
        check("SADD msrc", c.cmd("SADD", "msrc", "a", "b", "c"), 3)
        check("SADD mdst", c.cmd("SADD", "mdst", "c", "d"), 2)
        check("SMOVE basic", c.cmd("SMOVE", "msrc", "mdst", "a"), 1)
        check("SMOVE source after", sorted(c.cmd("SMEMBERS", "msrc")), ["b", "c"])
        check("SMOVE dest after", c.cmd("SMEMBERS", "mdst"), ["c", "d", "a"])
        # A member the destination already holds still moves: it
        # leaves the source and the reply is 1.
        check("SMOVE already in dest", c.cmd("SMOVE", "msrc", "mdst", "c"), 1)
        check("SMOVE source after dup", c.cmd("SMEMBERS", "msrc"), ["b"])
        check("SMOVE dest after dup", c.cmd("SMEMBERS", "mdst"), ["c", "d", "a"])
        # An absent member moves nothing and does not create the
        # destination; a missing source is the same.
        check("SMOVE absent member", c.cmd("SMOVE", "msrc", "mdst", "zzz"), 0)
        check("SMOVE absent to new dest", c.cmd("SMOVE", "msrc", "mnew", "zzz"), 0)
        check("SMOVE absent dest not created", c.cmd("EXISTS", "mnew"), 0)
        check("SMOVE missing source", c.cmd("SMOVE", "ghostset", "mnew", "a"), 0)
        check("SMOVE missing source dest not created", c.cmd("EXISTS", "mnew"), 0)
        # Same key: a present member answers 1 and stays put, an
        # absent one answers 0.
        check("smove same key lowercase", c.cmd("smove", "msrc", "msrc", "b"), 1)
        check("SMOVE same key members", c.cmd("SMEMBERS", "msrc"), ["b"])
        check("SMOVE same key absent", c.cmd("SMOVE", "msrc", "msrc", "zzz"), 0)
        # Moving the last member deletes the source and creates
        # the destination.
        check("SMOVE last member", c.cmd("SMOVE", "msrc", "mnew", "b"), 1)
        check("SMOVE emptied source gone", c.cmd("EXISTS", "msrc"), 0)
        check("SMOVE created dest members", c.cmd("SMEMBERS", "mnew"), ["b"])
        # Wrong type on either end is an error and moves nothing.
        # The destination is checked before membership, so it
        # errors even for a member the source does not hold; a
        # missing source answers 0 before the destination is
        # looked at, as in Redis.
        check("SMOVE wrongtype source", c.cmd("SMOVE", "after", "mdst", "x"), wrongtype)
        check("SMOVE wrongtype dest", c.cmd("SMOVE", "mdst", "after", "c"), wrongtype)
        check("SMOVE wrongtype dest absent member",
              c.cmd("SMOVE", "mdst", "after", "zzz"), wrongtype)
        check("SMOVE missing source wrongtype dest",
              c.cmd("SMOVE", "ghostset", "after", "a"), 0)
        check("SMOVE dest unchanged after errors",
              c.cmd("SMEMBERS", "mdst"), ["c", "d", "a"])
        check("SMOVE wrong args few", c.cmd("SMOVE", "mdst", "mnew"),
              ("error", "ERR wrong number of arguments for 'smove' command"))
        check("SMOVE wrong args many", c.cmd("SMOVE", "mdst", "mnew", "c", "extra"),
              ("error", "ERR wrong number of arguments for 'smove' command"))
        check("COMMAND lists SMOVE", "SMOVE" in c.cmd("COMMAND"), True)
        # Both TTLs survive a move; a created destination has none
        # (mnew above), an existing one keeps its own.
        check("SADD msrc ttl", c.cmd("SADD", "msrc", "x", "y"), 2)
        check("EXPIRE msrc", c.cmd("EXPIRE", "msrc", "100"), 1)
        check("EXPIRE mdst", c.cmd("EXPIRE", "mdst", "100"), 1)
        check("SMOVE ttl", c.cmd("SMOVE", "msrc", "mdst", "x"), 1)
        check("SMOVE source TTL kept", 99 <= c.cmd("TTL", "msrc") <= 100, True)
        check("SMOVE dest TTL kept", 99 <= c.cmd("TTL", "mdst") <= 100, True)
        # A move that finds nothing, and a same-key move, change
        # nothing and do not invalidate a WATCH.
        check("WATCH smove noop", c.cmd("WATCH", "msrc", "mdst"), "OK")
        check("SMOVE noop under watch", c.cmd("SMOVE", "msrc", "mdst", "zzz"), 0)
        check("MULTI smove noop watch", c.cmd("MULTI"), "OK")
        check("MULTI smove noop SET queued", c.cmd("SET", "wsmove", "v1"), "QUEUED")
        check("EXEC smove noop watch runs", c.cmd("EXEC"), ["OK"])
        check("WATCH smove same key", c.cmd("WATCH", "mdst"), "OK")
        check("SMOVE same key under watch", c.cmd("SMOVE", "mdst", "mdst", "c"), 1)
        check("MULTI smove same key watch", c.cmd("MULTI"), "OK")
        check("MULTI smove same key SET queued", c.cmd("SET", "wsmove", "v2"), "QUEUED")
        check("EXEC smove same key watch runs", c.cmd("EXEC"), ["OK"])
        # A real move into the destination invalidates a WATCH on
        # it (and empties mnew, deleting it).
        check("WATCH smove dest change", c.cmd("WATCH", "mdst"), "OK")
        check("SMOVE into watched dest", c.cmd("SMOVE", "mnew", "mdst", "b"), 1)
        check("MULTI smove dest change watch", c.cmd("MULTI"), "OK")
        check("MULTI smove dest change SET queued", c.cmd("SET", "wsmove", "v3"), "QUEUED")
        check("EXEC smove dest change watch aborts", c.cmd("EXEC"), None)
        check("wsmove unchanged after smove abort", c.cmd("GET", "wsmove"), "v2")
        # Moving a member the destination already holds leaves the
        # destination untouched, so a WATCH on it alone survives.
        check("SADD msrc dup member", c.cmd("SADD", "msrc", "c"), 1)
        check("WATCH smove dest dup", c.cmd("WATCH", "mdst"), "OK")
        check("SMOVE dup into watched dest", c.cmd("SMOVE", "msrc", "mdst", "c"), 1)
        check("MULTI smove dest dup watch", c.cmd("MULTI"), "OK")
        check("MULTI smove dest dup SET queued", c.cmd("SET", "wsmove", "v3"), "QUEUED")
        check("EXEC smove dest dup watch runs", c.cmd("EXEC"), ["OK"])
        # A real move out of the source invalidates a WATCH on it,
        # including when the move empties and deletes it.
        check("WATCH smove source change", c.cmd("WATCH", "msrc"), "OK")
        check("SMOVE out of watched source", c.cmd("SMOVE", "msrc", "mdst", "y"), 1)
        check("MULTI smove source change watch", c.cmd("MULTI"), "OK")
        check("MULTI smove source change SET queued",
              c.cmd("SET", "wsmove", "v4"), "QUEUED")
        check("EXEC smove source change watch aborts", c.cmd("EXEC"), None)
        check("wsmove unchanged after source abort", c.cmd("GET", "wsmove"), "v3")
        check("SMOVE cleanup", c.cmd("DEL", "msrc", "mdst", "mnew", "wsmove"), 2)
        check("SMEMBERS", sorted(c.cmd("SMEMBERS", "myset")), ["a", "b", "c", "d"])
        check("SREM", c.cmd("SREM", "myset", "a", "zzz"), 1)
        check("SCARD after SREM", c.cmd("SCARD", "myset"), 3)
        check("SREM missing", c.cmd("SREM", "ghostset", "a"), 0)
        check("SCARD missing", c.cmd("SCARD", "ghostset"), 0)
        check("SISMEMBER missing", c.cmd("SISMEMBER", "ghostset", "a"), 0)
        check("SMEMBERS missing", c.cmd("SMEMBERS", "ghostset"), [])
        check("SADD wrongtype", c.cmd("SADD", "after", "x"), wrongtype)
        check("SREM wrongtype", c.cmd("SREM", "after", "x"), wrongtype)
        check("SCARD wrongtype", c.cmd("SCARD", "after"), wrongtype)
        check("SISMEMBER wrongtype", c.cmd("SISMEMBER", "after", "x"), wrongtype)
        check("SMEMBERS wrongtype", c.cmd("SMEMBERS", "after"), wrongtype)
        check("GET set wrongtype", c.cmd("GET", "myset"), wrongtype)
        check("INCR set wrongtype", c.cmd("INCR", "myset"), wrongtype)
        check("LPUSH set wrongtype", c.cmd("LPUSH", "myset", "x"), wrongtype)
        check("SADD ttl set", c.cmd("SADD", "blinkset", "a"), 1)
        check("PEXPIRE set", c.cmd("PEXPIRE", "blinkset", "50"), 1)
        time.sleep(0.1)
        check("SCARD expired set", c.cmd("SCARD", "blinkset"), 0)
        check("SREM empties set", c.cmd("SREM", "myset", "b", "c", "d"), 3)
        check("EXISTS after set emptied", c.cmd("EXISTS", "myset"), 0)
        check("SADD persist set", c.cmd("SADD", "pset", "x", "y", "z"), 3)
        # Large-set dict checks: 100 members force the member dict to
        # grow several times, and removing a middle member swaps the
        # last member into its hole, so the swapped member must still
        # be found (its dict index moved with it).
        big = ["m%d" % i for i in range(100)]
        check("SADD big set", c.cmd("SADD", "bigset", *big), 100)
        check("SCARD big set", c.cmd("SCARD", "bigset"), 100)
        check("SISMEMBER big first", c.cmd("SISMEMBER", "bigset", "m0"), 1)
        check("SISMEMBER big mid", c.cmd("SISMEMBER", "bigset", "m50"), 1)
        check("SISMEMBER big last", c.cmd("SISMEMBER", "bigset", "m99"), 1)
        check("SADD big dup", c.cmd("SADD", "bigset", "m50", "new"), 1)
        check("SREM big middle", c.cmd("SREM", "bigset", "m0"), 1)
        check("SISMEMBER swapped-in last", c.cmd("SISMEMBER", "bigset", "m99"), 1)
        check("SISMEMBER removed", c.cmd("SISMEMBER", "bigset", "m0"), 0)
        check("SCARD big after SREM", c.cmd("SCARD", "bigset"), 100)
        check("SREM big last", c.cmd("SREM", "bigset", "m99"), 1)
        check("SISMEMBER big last gone", c.cmd("SISMEMBER", "bigset", "m99"), 0)
        check("SADD big re-add", c.cmd("SADD", "bigset", "m0"), 1)
        check("SMEMBERS big count", len(c.cmd("SMEMBERS", "bigset")), 100)
        check("SMEMBERS big contents", sorted(c.cmd("SMEMBERS", "bigset")),
              sorted([m for m in big if m != "m99"] + ["new"]))
        check("DEL bigset", c.cmd("DEL", "bigset"), 1)
        check("RPUSH persist list", c.cmd("RPUSH", "plist", "x", "y", "z"), 3)
        # Hashes: set/get multiple fields, update, delete, wrong type,
        # TTL, emptying, and AOF persistence.
        check("HSET", c.cmd("HSET", "myhash", "f1", "v1", "f2", "v2"), 2)
        check("HSET update", c.cmd("HSET", "myhash", "f1", "v1b"), 0)
        check("HGET", c.cmd("HGET", "myhash", "f1"), "v1b")
        check("HGET missing field", c.cmd("HGET", "myhash", "ghost"), None)
        check("HGET missing key", c.cmd("HGET", "ghosthash", "f1"), None)
        check("HLEN", c.cmd("HLEN", "myhash"), 2)
        check("HLEN missing", c.cmd("HLEN", "ghosthash"), 0)
        check("HEXISTS yes", c.cmd("HEXISTS", "myhash", "f1"), 1)
        check("HEXISTS no", c.cmd("HEXISTS", "myhash", "ghost"), 0)
        check("HEXISTS missing", c.cmd("HEXISTS", "ghosthash", "f1"), 0)
        check("HSTRLEN", c.cmd("HSTRLEN", "myhash", "f1"), 3)
        check("HSTRLEN missing field", c.cmd("HSTRLEN", "myhash", "ghost"), 0)
        check("HSTRLEN missing key", c.cmd("HSTRLEN", "ghosthash", "f1"), 0)
        check("HSET empty value", c.cmd("HSET", "myhash", "empty", ""), 1)
        check("HSTRLEN empty value", c.cmd("HSTRLEN", "myhash", "empty"), 0)
        check("HDEL empty value", c.cmd("HDEL", "myhash", "empty"), 1)
        check("HSTRLEN wrong args", c.cmd("HSTRLEN", "myhash"),
              ("error", "ERR wrong number of arguments for 'hstrlen' command"))
        check("HGETALL", c.cmd("HGETALL", "myhash"), ["f1", "v1b", "f2", "v2"])
        check("HGETALL missing", c.cmd("HGETALL", "ghosthash"), [])
        check("HDEL", c.cmd("HDEL", "myhash", "f2", "ghost"), 1)
        check("HLEN after HDEL", c.cmd("HLEN", "myhash"), 1)
        check("HGETALL after HDEL", c.cmd("HGETALL", "myhash"), ["f1", "v1b"])
        check("HSET wrongtype", c.cmd("HSET", "after", "f", "v"), wrongtype)
        check("HGET wrongtype", c.cmd("HGET", "after", "f"), wrongtype)
        check("HDEL wrongtype", c.cmd("HDEL", "after", "f"), wrongtype)
        check("HLEN wrongtype", c.cmd("HLEN", "after"), wrongtype)
        check("HEXISTS wrongtype", c.cmd("HEXISTS", "after", "f"), wrongtype)
        check("HSTRLEN wrongtype", c.cmd("HSTRLEN", "after", "f"), wrongtype)
        check("HGETALL wrongtype", c.cmd("HGETALL", "after"), wrongtype)
        # HRANDFIELD. randhash holds a, b, c, d.
        check("HSET randhash", c.cmd("HSET", "randhash", "a", "1", "b", "2",
                                     "c", "3", "d", "4"), 4)
        check("HRANDFIELD one in hash",
              c.cmd("HRANDFIELD", "randhash") in ["a", "b", "c", "d"], True)
        check("HRANDFIELD missing", c.cmd("HRANDFIELD", "ghosthash"), None)
        check("HRANDFIELD missing count",
              c.cmd("HRANDFIELD", "ghosthash", "2"), [])
        check("HRANDFIELD missing withvalues",
              c.cmd("HRANDFIELD", "ghosthash", "2", "WITHVALUES"), [])
        check("HRANDFIELD all distinct",
              sorted(c.cmd("HRANDFIELD", "randhash", "4")),
              ["a", "b", "c", "d"])
        check("HRANDFIELD over count",
              sorted(c.cmd("HRANDFIELD", "randhash", "10")),
              ["a", "b", "c", "d"])
        check("HRANDFIELD zero", c.cmd("HRANDFIELD", "randhash", "0"), [])
        check("HRANDFIELD zero withvalues",
              c.cmd("HRANDFIELD", "randhash", "0", "WITHVALUES"), [])
        got = c.cmd("HRANDFIELD", "randhash", "-5")
        check("HRANDFIELD negative count len", len(got), 5)
        check("HRANDFIELD negative count fields",
              all(f in ["a", "b", "c", "d"] for f in got), True)
        got = c.cmd("HRANDFIELD", "randhash", "4", "WITHVALUES")
        check("HRANDFIELD withvalues pairs",
              dict(zip(got[::2], got[1::2])),
              {"a": "1", "b": "2", "c": "3", "d": "4"})
        got = c.cmd("HRANDFIELD", "randhash", "-3", "withvalues")
        check("HRANDFIELD negative withvalues len", len(got), 6)
        check("HRANDFIELD negative withvalues pairs",
              all(got[i + 1] == {"a": "1", "b": "2", "c": "3", "d": "4"}[got[i]]
                  for i in range(0, len(got), 2)), True)
        check("HRANDFIELD bad count", c.cmd("HRANDFIELD", "randhash", "xx"),
              ("error", "ERR value is not an integer or out of range"))
        check("HRANDFIELD withvalues no count",
              c.cmd("HRANDFIELD", "randhash", "WITHVALUES"),
              ("error", "ERR value is not an integer or out of range"))
        check("HRANDFIELD bad option",
              c.cmd("HRANDFIELD", "randhash", "2", "WITHSCORES"),
              ("error", "ERR syntax error"))
        check("HRANDFIELD wrong args", c.cmd("HRANDFIELD"),
              ("error", "ERR wrong number of arguments for 'hrandfield' command"))
        check("HRANDFIELD too many args",
              c.cmd("HRANDFIELD", "randhash", "2", "WITHVALUES", "extra"),
              ("error", "ERR wrong number of arguments for 'hrandfield' command"))
        check("HRANDFIELD wrongtype", c.cmd("HRANDFIELD", "after"), wrongtype)
        check("HRANDFIELD wrongtype count",
              c.cmd("HRANDFIELD", "after", "2", "WITHVALUES"), wrongtype)
        check("COMMAND lists HRANDFIELD",
              "HRANDFIELD" in c.cmd("COMMAND"), True)
        # HMSET: HSET's deprecated twin. Same writes (creating the
        # key, updating in place, a repeated field's last value
        # winning, the key TTL kept, a field's own expiry cleared),
        # but the reply is OK, a dangling field is a syntax error,
        # and too few arguments is the usual wrong-argument error.
        check("HMSET new hash", c.cmd("HMSET", "hmsetkey", "a", "1", "b", "2"), "OK")
        check("HMSET contents", c.cmd("HGETALL", "hmsetkey"), ["a", "1", "b", "2"])
        check("HMSET update", c.cmd("HMSET", "hmsetkey", "a", "1b", "c", "3"), "OK")
        check("HMSET repeated field", c.cmd("HMSET", "hmsetkey", "d", "4", "d", "4b"), "OK")
        check("HMSET contents after", c.cmd("HGETALL", "hmsetkey"),
              ["a", "1b", "b", "2", "c", "3", "d", "4b"])
        check("HMSET lowercase", c.cmd("hmset", "hmsetkey", "e", "5"), "OK")
        check("PEXPIRE hmsetkey", c.cmd("PEXPIRE", "hmsetkey", "60000"), 1)
        check("HEXPIRE hmsetkey b", c.cmd("HEXPIRE", "hmsetkey", "60", "FIELDS", "1", "b"), [1])
        check("HMSET same value", c.cmd("HMSET", "hmsetkey", "b", "2"), "OK")
        check("HMSET clears field TTL", c.cmd("HTTL", "hmsetkey", "FIELDS", "1", "b"), [-1])
        check("HMSET keeps key TTL", 0 < c.cmd("PTTL", "hmsetkey") <= 60000, True)
        check("HMSET dangling after pair", c.cmd("HMSET", "hmsetkey", "f", "6", "g"),
              ("error", "ERR syntax error"))
        check("HMSET no partial write", c.cmd("HEXISTS", "hmsetkey", "f"), 0)
        check("HMSET wrong args", c.cmd("HMSET", "hmsetkey", "f"),
              ("error", "ERR wrong number of arguments for 'hmset' command"))
        check("HMSET too few args", c.cmd("HMSET", "hmsetkey"),
              ("error", "ERR wrong number of arguments for 'hmset' command"))
        check("HMSET no args", c.cmd("HMSET"),
              ("error", "ERR wrong number of arguments for 'hmset' command"))
        check("HMSET wrongtype", c.cmd("HMSET", "after", "f", "v"), wrongtype)
        check("COMMAND lists HMSET", "HMSET" in c.cmd("COMMAND"), True)
        check("HMSET cleanup", c.cmd("DEL", "hmsetkey"), 1)
        # PERSIST: remove a key's expiry. 1 only when a timeout was
        # actually removed; 0 for a missing key and for a key with
        # no expiry, whatever type the key holds.
        check("PERSIST missing", c.cmd("PERSIST", "persistghost"), 0)
        check("SET persistkey", c.cmd("SET", "persistkey", "v"), "OK")
        check("PERSIST no expiry", c.cmd("PERSIST", "persistkey"), 0)
        check("PEXPIRE persistkey", c.cmd("PEXPIRE", "persistkey", "60000"), 1)
        check("PERSIST removes", c.cmd("PERSIST", "persistkey"), 1)
        check("TTL after PERSIST", c.cmd("TTL", "persistkey"), -1)
        check("PERSIST again", c.cmd("PERSIST", "persistkey"), 0)
        check("GET after PERSIST", c.cmd("GET", "persistkey"), "v")
        check("HSET persisthash", c.cmd("HSET", "persisthash", "f", "v"), 1)
        check("PEXPIRE persisthash", c.cmd("PEXPIRE", "persisthash", "60000"), 1)
        check("PERSIST hash lowercase", c.cmd("persist", "persisthash"), 1)
        check("TTL persisthash", c.cmd("TTL", "persisthash"), -1)
        check("SET persistblink", c.cmd("SET", "persistblink", "v", "PX", "50"), "OK")
        time.sleep(0.1)
        check("PERSIST expired", c.cmd("PERSIST", "persistblink"), 0)
        check("PERSIST wrong args", c.cmd("PERSIST", "persistkey", "extra"),
              ("error", "ERR wrong number of arguments for 'persist' command"))
        check("PERSIST no args", c.cmd("PERSIST"),
              ("error", "ERR wrong number of arguments for 'persist' command"))
        check("COMMAND lists PERSIST", "PERSIST" in c.cmd("COMMAND"), True)
        check("PERSIST cleanup", c.cmd("DEL", "persistkey", "persisthash"), 2)
        check("GET hash wrongtype", c.cmd("GET", "myhash"), wrongtype)
        check("LPUSH hash wrongtype", c.cmd("LPUSH", "myhash", "x"), wrongtype)
        check("SADD hash wrongtype", c.cmd("SADD", "myhash", "x"), wrongtype)
        check("HSET ttl hash", c.cmd("HSET", "blinkhash", "f", "v"), 1)
        check("PEXPIRE hash", c.cmd("PEXPIRE", "blinkhash", "50"), 1)
        time.sleep(0.1)
        check("HLEN expired hash", c.cmd("HLEN", "blinkhash"), 0)
        check("HGETALL expired hash", c.cmd("HGETALL", "blinkhash"), [])
        check("HDEL empties hash", c.cmd("HDEL", "myhash", "f1"), 1)
        check("EXISTS after hash emptied", c.cmd("EXISTS", "myhash"), 0)
        check("HSET persist hash", c.cmd("HSET", "phash", "a", "1", "b", "2"), 2)
        # HMGET / HSETNX / HINCRBY: multi-field read, conditional set,
        # integer fields, wrong type, TTL, and WATCH behaviour (the
        # WATCH checks live in the transaction section below).
        check("HSET hmhash", c.cmd("HSET", "hmhash", "a", "1", "b", "2", "s", "txt"), 3)
        check("HMGET", c.cmd("HMGET", "hmhash", "a", "b", "ghost"), ["1", "2", None])
        check("HMGET missing key", c.cmd("HMGET", "ghosthash", "a"), [None])
        check("HMGET wrongtype", c.cmd("HMGET", "after", "a"), wrongtype)
        check("HMGET wrong args", c.cmd("HMGET", "hmhash"),
              ("error", "ERR wrong number of arguments for 'hmget' command"))
        check("HSETNX new", c.cmd("HSETNX", "hmhash", "c", "3"), 1)
        check("HSETNX existing", c.cmd("HSETNX", "hmhash", "a", "9"), 0)
        check("HGET after HSETNX noop", c.cmd("HGET", "hmhash", "a"), "1")
        check("HSETNX missing key", c.cmd("HSETNX", "nxhash", "f", "v"), 1)
        check("HSETNX wrongtype", c.cmd("HSETNX", "after", "f", "v"), wrongtype)
        check("HSETNX wrong args", c.cmd("HSETNX", "hmhash", "a"),
              ("error", "ERR wrong number of arguments for 'hsetnx' command"))
        check("HINCRBY", c.cmd("HINCRBY", "hmhash", "a", "4"), 5)
        check("HINCRBY new field", c.cmd("HINCRBY", "hmhash", "ctr", "10"), 10)
        check("HINCRBY negative", c.cmd("HINCRBY", "hmhash", "ctr", "-3"), 7)
        check("HINCRBY zero noop", c.cmd("HINCRBY", "hmhash", "a", "0"), 5)
        check("HINCRBY missing key", c.cmd("HINCRBY", "incrhash", "n", "2"), 2)
        check("HINCRBY non-integer field", c.cmd("HINCRBY", "hmhash", "s", "1"),
              ("error", "ERR hash value is not an integer"))
        check("HINCRBY bad increment", c.cmd("HINCRBY", "hmhash", "a", "xx"),
              ("error", "ERR value is not an integer or out of range"))
        check("HINCRBY wrongtype", c.cmd("HINCRBY", "after", "f", "1"), wrongtype)
        check("HINCRBY wrong args", c.cmd("HINCRBY", "hmhash", "a"),
              ("error", "ERR wrong number of arguments for 'hincrby' command"))
        check("HSET hmhash big", c.cmd("HSET", "hmhash", "big", "9223372036854775807"), 1)
        check("HINCRBY overflow", c.cmd("HINCRBY", "hmhash", "big", "1"),
              ("error", "ERR increment or decrement would overflow"))
        check("HGET big unchanged after overflow", c.cmd("HGET", "hmhash", "big"), "9223372036854775807")
        check("HSET ttl hincrby", c.cmd("HSET", "blinkhincr", "n", "1"), 1)
        check("PEXPIRE hincrby", c.cmd("PEXPIRE", "blinkhincr", "100000"), 1)
        check("HINCRBY preserves TTL", c.cmd("HINCRBY", "blinkhincr", "n", "1"), 2)
        check("TTL after HINCRBY ~", 99 <= c.cmd("TTL", "blinkhincr") <= 100, True)
        # HKEYS / HVALS: insertion order, missing key, wrong type.
        check("HKEYS", c.cmd("HKEYS", "hmhash"),
              ["a", "b", "s", "c", "ctr", "big"])
        check("HVALS", c.cmd("HVALS", "hmhash"),
              ["5", "2", "txt", "3", "7", "9223372036854775807"])
        check("HKEYS missing key", c.cmd("HKEYS", "ghosthash"), [])
        check("HVALS missing key", c.cmd("HVALS", "ghosthash"), [])
        check("HKEYS wrongtype", c.cmd("HKEYS", "after"), wrongtype)
        check("HVALS wrongtype", c.cmd("HVALS", "after"), wrongtype)
        check("HKEYS wrong args", c.cmd("HKEYS", "hmhash", "x"),
              ("error", "ERR wrong number of arguments for 'hkeys' command"))
        check("HVALS wrong args", c.cmd("HVALS"),
              ("error", "ERR wrong number of arguments for 'hvals' command"))
        # HINCRBYFLOAT: float fields, new fields and keys, errors,
        # overflow, zero no-op, TTL.
        check("HSET floathash", c.cmd("HSET", "floathash", "x", "1.5", "s", "txt"), 2)
        check("HINCRBYFLOAT", c.cmd("HINCRBYFLOAT", "floathash", "x", "0.25"), "1.75")
        check("HINCRBYFLOAT new field", c.cmd("HINCRBYFLOAT", "floathash", "y", "2"), "2")
        check("HINCRBYFLOAT negative", c.cmd("HINCRBYFLOAT", "floathash", "y", "-0.5"), "1.5")
        check("HINCRBYFLOAT zero noop", c.cmd("HINCRBYFLOAT", "floathash", "x", "0"), "1.75")
        check("HINCRBYFLOAT missing key", c.cmd("HINCRBYFLOAT", "floatnew", "n", "3"), "3")
        check("HINCRBYFLOAT non-float field", c.cmd("HINCRBYFLOAT", "floathash", "s", "1"),
              ("error", "ERR hash value is not a float"))
        check("HINCRBYFLOAT bad increment", c.cmd("HINCRBYFLOAT", "floathash", "x", "xx"),
              ("error", "ERR value is not a valid float"))
        check("HINCRBYFLOAT inf increment", c.cmd("HINCRBYFLOAT", "floathash", "x", "inf"),
              ("error", "ERR increment or decrement would overflow"))
        check("HGET unchanged after inf increment", c.cmd("HGET", "floathash", "x"), "1.75")
        check("HSET floathash big", c.cmd("HSET", "floathash", "big", "1.7976931348623157e308"), 1)
        check("HINCRBYFLOAT overflow", c.cmd("HINCRBYFLOAT", "floathash", "big", "1.7976931348623157e308"),
              ("error", "ERR increment or decrement would overflow"))
        check("HGET big unchanged after float overflow", c.cmd("HGET", "floathash", "big"), "1.7976931348623157e308")
        check("HINCRBYFLOAT wrongtype", c.cmd("HINCRBYFLOAT", "after", "f", "1"), wrongtype)
        check("HINCRBYFLOAT wrong args", c.cmd("HINCRBYFLOAT", "floathash", "x"),
              ("error", "ERR wrong number of arguments for 'hincrbyfloat' command"))
        check("HSET ttl hincrbyfloat", c.cmd("HSET", "blinkfloat", "n", "1.5"), 1)
        check("PEXPIRE hincrbyfloat", c.cmd("PEXPIRE", "blinkfloat", "100000"), 1)
        check("HINCRBYFLOAT preserves TTL", c.cmd("HINCRBYFLOAT", "blinkfloat", "n", "0.5"), "2")
        check("TTL after HINCRBYFLOAT ~", 99 <= c.cmd("TTL", "blinkfloat") <= 100, True)
        # HSCAN: full iteration, MATCH, COUNT pagination, errors.
        check("HSET scanhash", c.cmd("HSET", "scanhash", "f1", "v1", "f2", "v2", "f3", "v3", "f4", "v4", "f5", "v5"), 5)
        check("HSCAN all", c.cmd("HSCAN", "scanhash", "0"),
              ["0", ["f1", "v1", "f2", "v2", "f3", "v3", "f4", "v4", "f5", "v5"]])
        check("HSCAN MATCH f1*", c.cmd("HSCAN", "scanhash", "0", "MATCH", "f1*"),
              ["0", ["f1", "v1"]])
        check("HSCAN MATCH none", c.cmd("HSCAN", "scanhash", "0", "MATCH", "zzz*"),
              ["0", []])
        check("HSCAN COUNT 2 page 1", c.cmd("HSCAN", "scanhash", "0", "COUNT", "2"),
              ["2", ["f1", "v1", "f2", "v2"]])
        check("HSCAN COUNT 2 page 2", c.cmd("HSCAN", "scanhash", "2", "COUNT", "2"),
              ["4", ["f3", "v3", "f4", "v4"]])
        check("HSCAN COUNT 2 page 3", c.cmd("HSCAN", "scanhash", "4", "COUNT", "2"),
              ["0", ["f5", "v5"]])
        check("HSCAN missing key", c.cmd("HSCAN", "ghosthash", "0"), ["0", []])
        check("HSCAN wrongtype", c.cmd("HSCAN", "after", "0"), wrongtype)
        check("HSCAN bad cursor", c.cmd("HSCAN", "scanhash", "abc"),
              ("error", "ERR invalid cursor"))
        check("HSCAN wrong args", c.cmd("HSCAN", "scanhash"),
              ("error", "ERR wrong number of arguments for 'hscan' command"))
        check("HSCAN bad option", c.cmd("HSCAN", "scanhash", "0", "NOPE"),
              ("error", "ERR syntax error"))
        # Hash field TTLs (HEXPIRE / HPEXPIRE / HEXPIREAT / HPEXPIREAT /
        # HTTL / HPTTL / HPERSIST): per-field expiry, lazy on access,
        # HSET clearing a field's TTL, HINCRBY keeping it, and the
        # NX/XX/GT/LT conditions.
        check("HSET ftexp", c.cmd("HSET", "ftexp", "perm", "p", "short", "s", "mid", "m"), 3)
        check("HEXPIRE", c.cmd("HEXPIRE", "ftexp", "60", "FIELDS", "2", "short", "mid"), [1, 1])
        check("HTTL perm no expiry", c.cmd("HTTL", "ftexp", "FIELDS", "1", "perm"), [-1])
        check("HTTL short ~60", 59 <= c.cmd("HTTL", "ftexp", "FIELDS", "1", "short")[0] <= 60, True)
        check("HTTL ghost field", c.cmd("HTTL", "ftexp", "FIELDS", "1", "ghost"), [-2])
        check("HTTL missing key", c.cmd("HTTL", "ghosthash", "FIELDS", "1", "f"), [-2])
        check("HPTTL short ms", 59000 <= c.cmd("HPTTL", "ftexp", "FIELDS", "1", "short")[0] <= 60000, True)
        check("HEXPIRE missing key", c.cmd("HEXPIRE", "ghosthash", "60", "FIELDS", "1", "f"), [-2])
        check("HEXPIRE missing field", c.cmd("HEXPIRE", "ftexp", "60", "FIELDS", "1", "ghost"), [-2])
        check("HEXPIRE wrongtype", c.cmd("HEXPIRE", "after", "60", "FIELDS", "1", "f"), wrongtype)
        check("HTTL wrongtype", c.cmd("HTTL", "after", "FIELDS", "1", "f"), wrongtype)
        check("HPERSIST wrongtype", c.cmd("HPERSIST", "after", "FIELDS", "1", "f"), wrongtype)
        check("HEXPIRE bad time", c.cmd("HEXPIRE", "ftexp", "xx", "FIELDS", "1", "short"),
              ("error", "ERR value is not an integer or out of range"))
        check("HEXPIRE negative", c.cmd("HEXPIRE", "ftexp", "-5", "FIELDS", "1", "short"),
              ("error", "ERR invalid expire time in 'hexpire' command"))
        check("HEXPIRE no FIELDS", c.cmd("HEXPIRE", "ftexp", "60", "short"),
              ("error", "ERR wrong number of arguments for 'hexpire' command"))
        check("HEXPIRE count mismatch", c.cmd("HEXPIRE", "ftexp", "60", "FIELDS", "2", "short"),
              ("error", "ERR wrong number of arguments for 'hexpire' command"))
        check("HEXPIRE bad option", c.cmd("HEXPIRE", "ftexp", "60", "NOPE", "FIELDS", "1", "short"),
              ("error", "ERR syntax error"))
        check("HEXPIRE conflicting options", c.cmd("HEXPIRE", "ftexp", "60", "NX", "XX", "FIELDS", "1", "short"),
              ("error", "ERR syntax error"))
        check("HPEXPIRE", c.cmd("HPEXPIRE", "ftexp", "5000", "FIELDS", "1", "mid"), [1])
        check("HPTTL mid ms", 4000 <= c.cmd("HPTTL", "ftexp", "FIELDS", "1", "mid")[0] <= 5000, True)
        check("HEXPIREAT", c.cmd("HEXPIREAT", "ftexp", str(int(time.time()) + 3600), "FIELDS", "1", "perm"), [1])
        check("HTTL expireat", 3599 <= c.cmd("HTTL", "ftexp", "FIELDS", "1", "perm")[0] <= 3600, True)
        check("HPEXPIREAT", c.cmd("HPEXPIREAT", "ftexp", str(int(time.time() * 1000) + 3600000), "FIELDS", "1", "short"), [1])
        check("HPTTL expireat ms", 3599000 <= c.cmd("HPTTL", "ftexp", "FIELDS", "1", "short")[0] <= 3600000, True)
        # NX / XX / GT / LT conditions: a field with no expiry counts
        # as an infinite TTL, so GT never accepts it and LT always does.
        check("HSET condhash", c.cmd("HSET", "condhash", "a", "1", "b", "2", "c", "3"), 3)
        check("HEXPIRE cond base", c.cmd("HEXPIRE", "condhash", "100", "FIELDS", "1", "a"), [1])
        check("HEXPIRE NX has expiry", c.cmd("HEXPIRE", "condhash", "50", "NX", "FIELDS", "1", "a"), [0])
        check("HEXPIRE NX no expiry", c.cmd("HEXPIRE", "condhash", "50", "NX", "FIELDS", "1", "b"), [1])
        check("HEXPIRE XX no expiry", c.cmd("HEXPIRE", "condhash", "50", "XX", "FIELDS", "1", "c"), [0])
        check("HEXPIRE XX has expiry", c.cmd("HEXPIRE", "condhash", "50", "XX", "FIELDS", "1", "a"), [1])
        check("HEXPIRE GT shorter", c.cmd("HEXPIRE", "condhash", "10", "GT", "FIELDS", "1", "a"), [0])
        check("HEXPIRE GT longer", c.cmd("HEXPIRE", "condhash", "500", "GT", "FIELDS", "1", "a"), [1])
        check("HEXPIRE GT no expiry", c.cmd("HEXPIRE", "condhash", "500", "GT", "FIELDS", "1", "c"), [0])
        check("HEXPIRE LT longer", c.cmd("HEXPIRE", "condhash", "900", "LT", "FIELDS", "1", "a"), [0])
        check("HEXPIRE LT shorter", c.cmd("HEXPIRE", "condhash", "10", "LT", "FIELDS", "1", "a"), [1])
        check("HEXPIRE LT no expiry", c.cmd("HEXPIRE", "condhash", "10", "LT", "FIELDS", "1", "c"), [1])
        check("HTTL cond a", 9 <= c.cmd("HTTL", "condhash", "FIELDS", "1", "a")[0] <= 10, True)
        check("HTTL cond b", 49 <= c.cmd("HTTL", "condhash", "FIELDS", "1", "b")[0] <= 50, True)
        check("HTTL cond c", 9 <= c.cmd("HTTL", "condhash", "FIELDS", "1", "c")[0] <= 10, True)
        # A zero relative TTL, or an absolute time already past,
        # deletes the field at once and answers 2.
        check("HSET zerohash", c.cmd("HSET", "zerohash", "a", "1", "b", "2"), 2)
        check("HEXPIRE zero deletes", c.cmd("HEXPIRE", "zerohash", "0", "FIELDS", "1", "a"), [2])
        check("HGET zero gone", c.cmd("HGET", "zerohash", "a"), None)
        check("HLEN zerohash", c.cmd("HLEN", "zerohash"), 1)
        check("HEXPIREAT past deletes", c.cmd("HEXPIREAT", "zerohash", "1", "FIELDS", "1", "b"), [2])
        check("EXISTS zerohash gone", c.cmd("EXISTS", "zerohash"), 0)
        # Lazy expiry: expired fields are invisible to every read,
        # and expiring the last field deletes the key.
        check("HSET lazyhash", c.cmd("HSET", "lazyhash", "fast", "1", "slow", "2", "keep", "3"), 3)
        check("HPEXPIRE lazy", c.cmd("HPEXPIRE", "lazyhash", "120", "FIELDS", "2", "fast", "slow"), [1, 1])
        time.sleep(0.2)
        check("HGET expired field", c.cmd("HGET", "lazyhash", "fast"), None)
        check("HLEN after field expiry", c.cmd("HLEN", "lazyhash"), 1)
        check("HGETALL after field expiry", c.cmd("HGETALL", "lazyhash"), ["keep", "3"])
        check("HTTL expired field", c.cmd("HTTL", "lazyhash", "FIELDS", "1", "fast"), [-2])
        check("HEXISTS expired field", c.cmd("HEXISTS", "lazyhash", "fast"), 0)
        check("HSTRLEN expired field", c.cmd("HSTRLEN", "lazyhash", "fast"), 0)
        check("HSTRLEN live field", c.cmd("HSTRLEN", "lazyhash", "keep"), 1)
        check("HRANDFIELD expired fields gone",
              c.cmd("HRANDFIELD", "lazyhash", "10"), ["keep"])
        check("HRANDFIELD expired withvalues",
              c.cmd("HRANDFIELD", "lazyhash", "10", "WITHVALUES"),
              ["keep", "3"])
        check("HKEYS after field expiry", c.cmd("HKEYS", "lazyhash"), ["keep"])
        check("HPEXPIRE last field", c.cmd("HPEXPIRE", "lazyhash", "120", "FIELDS", "1", "keep"), [1])
        time.sleep(0.2)
        check("EXISTS after last field expires", c.cmd("EXISTS", "lazyhash"), 0)
        # HPERSIST removes the expiry; the field then outlives it.
        check("HSET pershash", c.cmd("HSET", "pershash", "a", "1", "b", "2"), 2)
        check("HEXPIRE pershash", c.cmd("HEXPIRE", "pershash", "120", "FIELDS", "1", "a"), [1])
        check("HPERSIST removes", c.cmd("HPERSIST", "pershash", "FIELDS", "1", "a"), [1])
        check("HPERSIST again", c.cmd("HPERSIST", "pershash", "FIELDS", "1", "a"), [-1])
        check("HPERSIST never had one", c.cmd("HPERSIST", "pershash", "FIELDS", "1", "b"), [-1])
        check("HPERSIST missing field", c.cmd("HPERSIST", "pershash", "FIELDS", "1", "ghost"), [-2])
        check("HPERSIST missing key", c.cmd("HPERSIST", "ghosthash", "FIELDS", "1", "a"), [-2])
        time.sleep(0.2)
        check("HGET persisted field survives", c.cmd("HGET", "pershash", "a"), "1")
        # HSET overwriting a field clears that field's TTL, even when
        # the value is unchanged; HINCRBY / HINCRBYFLOAT keep it.
        check("HSET clearhash", c.cmd("HSET", "clearhash", "a", "1", "n", "5", "f", "1.5"), 3)
        check("HEXPIRE clearhash", c.cmd("HEXPIRE", "clearhash", "3600", "FIELDS", "3", "a", "n", "f"), [1, 1, 1])
        check("HSET same value clears TTL", c.cmd("HSET", "clearhash", "a", "1"), 0)
        check("HTTL a cleared by HSET", c.cmd("HTTL", "clearhash", "FIELDS", "1", "a"), [-1])
        check("HTTL n kept after HSET", 3599 <= c.cmd("HTTL", "clearhash", "FIELDS", "1", "n")[0] <= 3600, True)
        check("HINCRBY keeps field TTL", c.cmd("HINCRBY", "clearhash", "n", "1"), 6)
        check("HTTL n kept after HINCRBY", 3599 <= c.cmd("HTTL", "clearhash", "FIELDS", "1", "n")[0] <= 3600, True)
        check("HINCRBYFLOAT keeps field TTL", c.cmd("HINCRBYFLOAT", "clearhash", "f", "0.5"), "2")
        check("HTTL f kept after HINCRBYFLOAT", 3599 <= c.cmd("HTTL", "clearhash", "FIELDS", "1", "f")[0] <= 3600, True)
        # A field expiry invalidates a WATCH: setting the TTL is a
        # write, and the lazy purge on expiry is one too; a HEXPIRE
        # whose condition is not met changes nothing and does not.
        cw = Client(PORT)
        check("HSET watchhash", c.cmd("HSET", "watchhash", "a", "1", "b", "2"), 2)
        check("WATCH watchhash", cw.cmd("WATCH", "watchhash"), "OK")
        check("MULTI watchhash", cw.cmd("MULTI"), "OK")
        check("queued watchhash", cw.cmd("SET", "watchhash", "x"), "QUEUED")
        check("HEXPIRE watch write", c.cmd("HEXPIRE", "watchhash", "3600", "FIELDS", "1", "a"), [1])
        check("EXEC watchhash aborts", cw.cmd("EXEC"), None)
        check("WATCH watchhash noop", cw.cmd("WATCH", "watchhash"), "OK")
        check("MULTI watchhash noop", cw.cmd("MULTI"), "OK")
        check("queued watchhash noop", cw.cmd("SET", "watchhash", "x"), "QUEUED")
        check("HEXPIRE watch noop", c.cmd("HEXPIRE", "watchhash", "3600", "NX", "FIELDS", "1", "a"), [0])
        check("EXEC watchhash noop runs", cw.cmd("EXEC"), ["OK"])
        check("HSET watchhash2", c.cmd("HSET", "watchhash2", "a", "1", "b", "2"), 2)
        check("HPEXPIRE watchhash2", c.cmd("HPEXPIRE", "watchhash2", "150", "FIELDS", "1", "b"), [1])
        check("WATCH watchhash2", cw.cmd("WATCH", "watchhash2"), "OK")
        check("MULTI watchhash2", cw.cmd("MULTI"), "OK")
        check("queued watchhash2", cw.cmd("SET", "watchhash2", "x"), "QUEUED")
        time.sleep(0.2)
        check("EXEC watchhash2 aborts on expiry", cw.cmd("EXEC"), None)
        cw.close()
        check("COMMAND lists HEXPIRE", "HEXPIRE" in c.cmd("COMMAND"), True)
        check("COMMAND lists HPEXPIRE", "HPEXPIRE" in c.cmd("COMMAND"), True)
        check("COMMAND lists HEXPIREAT", "HEXPIREAT" in c.cmd("COMMAND"), True)
        check("COMMAND lists HPEXPIREAT", "HPEXPIREAT" in c.cmd("COMMAND"), True)
        check("COMMAND lists HTTL", "HTTL" in c.cmd("COMMAND"), True)
        check("COMMAND lists HPTTL", "HPTTL" in c.cmd("COMMAND"), True)
        check("COMMAND lists HPERSIST", "HPERSIST" in c.cmd("COMMAND"), True)
        # SSCAN: full iteration, MATCH, COUNT pagination, errors.
        check("SADD scanset", c.cmd("SADD", "scanset", "m1", "m2", "m3", "m4", "m5"), 5)
        check("SSCAN all", c.cmd("SSCAN", "scanset", "0"),
              ["0", ["m1", "m2", "m3", "m4", "m5"]])
        check("SSCAN MATCH m1*", c.cmd("SSCAN", "scanset", "0", "MATCH", "m1*"),
              ["0", ["m1"]])
        check("SSCAN MATCH none", c.cmd("SSCAN", "scanset", "0", "MATCH", "zzz*"),
              ["0", []])
        check("SSCAN COUNT 2 page 1", c.cmd("SSCAN", "scanset", "0", "COUNT", "2"),
              ["2", ["m1", "m2"]])
        check("SSCAN COUNT 2 page 2", c.cmd("SSCAN", "scanset", "2", "COUNT", "2"),
              ["4", ["m3", "m4"]])
        check("SSCAN COUNT 2 page 3", c.cmd("SSCAN", "scanset", "4", "COUNT", "2"),
              ["0", ["m5"]])
        check("SSCAN COUNT 0", c.cmd("SSCAN", "scanset", "0", "COUNT", "0"),
              ["0", []])
        check("SSCAN cursor past end", c.cmd("SSCAN", "scanset", "99"),
              ["0", []])
        check("SSCAN missing key", c.cmd("SSCAN", "ghostset", "0"), ["0", []])
        check("SSCAN wrongtype", c.cmd("SSCAN", "after", "0"), wrongtype)
        check("SSCAN bad cursor", c.cmd("SSCAN", "scanset", "abc"),
              ("error", "ERR invalid cursor"))
        check("SSCAN wrong args", c.cmd("SSCAN", "scanset"),
              ("error", "ERR wrong number of arguments for 'sscan' command"))
        check("SSCAN bad option", c.cmd("SSCAN", "scanset", "0", "NOPE"),
              ("error", "ERR syntax error"))
        check("COMMAND lists SSCAN", "SSCAN" in c.cmd("COMMAND"), True)
        check("COMMAND lists HMGET", "HMGET" in c.cmd("COMMAND"), True)
        check("COMMAND lists HSETNX", "HSETNX" in c.cmd("COMMAND"), True)
        check("COMMAND lists HINCRBY", "HINCRBY" in c.cmd("COMMAND"), True)
        check("COMMAND lists HKEYS", "HKEYS" in c.cmd("COMMAND"), True)
        check("COMMAND lists HVALS", "HVALS" in c.cmd("COMMAND"), True)
        check("COMMAND lists HINCRBYFLOAT", "HINCRBYFLOAT" in c.cmd("COMMAND"), True)
        check("COMMAND lists HSCAN", "HSCAN" in c.cmd("COMMAND"), True)
        check("COMMAND lists HSTRLEN", "HSTRLEN" in c.cmd("COMMAND"), True)
        # Hash dict: a hash big enough to grow the field table, with
        # deletes in the middle, so lookups after the delete exercise
        # the re-indexing of the fields that moved down a slot.
        big_fields = ["f%02d" % i for i in range(50)]
        big_args = []
        for f in big_fields:
            big_args += [f, "v" + f[1:]]
        check("HSET bighash 50 fields", c.cmd("HSET", "bighash", *big_args), 50)
        check("HLEN bighash", c.cmd("HLEN", "bighash"), 50)
        check("HGET bighash late field", c.cmd("HGET", "bighash", "f49"), "v49")
        check("HDEL bighash middle", c.cmd("HDEL", "bighash", "f10", "f25"), 2)
        check("HLEN bighash after HDEL", c.cmd("HLEN", "bighash"), 48)
        check("HGET bighash after deleted field", c.cmd("HGET", "bighash", "f26"), "v26")
        check("HGET bighash after deleted field 2", c.cmd("HGET", "bighash", "f11"), "v11")
        check("HGET bighash deleted field", c.cmd("HGET", "bighash", "f10"), None)
        check("HSET bighash update after delete", c.cmd("HSET", "bighash", "f26", "v26b"), 0)
        check("HGET bighash updated", c.cmd("HGET", "bighash", "f26"), "v26b")
        check("HSETNX bighash re-add deleted", c.cmd("HSETNX", "bighash", "f10", "new"), 1)
        check("HINCRBY bighash", c.cmd("HINCRBY", "bighash", "ctr", "5"), 5)
        big_keys = (["f%02d" % i for i in range(10)]
                    + ["f%02d" % i for i in range(11, 25)]
                    + ["f%02d" % i for i in range(26, 50)]
                    + ["f10", "ctr"])
        check("HKEYS bighash order", c.cmd("HKEYS", "bighash"), big_keys)
        big_vals = {"f%02d" % i: "v%02d" % i for i in range(50)}
        del big_vals["f25"]
        big_vals["f10"] = "new"
        big_vals["f26"] = "v26b"
        big_vals["ctr"] = "5"
        big_flat = [x for k in big_keys for x in (k, big_vals[k])]
        check("HGETALL bighash order", c.cmd("HGETALL", "bighash"), big_flat)
        check("HSCAN bighash all", c.cmd("HSCAN", "bighash", "0", "COUNT", "100"),
              ["0", big_flat])
        # Streams (XADD only): auto, explicit and partial IDs, the
        # equal-or-smaller and 0-0 errors, wrong-type and wrong-argument
        # errors, MAXLEN, TTL preservation, and a WATCH invalidated by
        # a real XADD. There is no read command yet, so the top ID is
        # probed through the errors a smaller ID produces.
        check("XADD explicit", c.cmd("XADD", "xstream", "1000-1", "a", "1", "b", "2"), "1000-1")
        check("XADD partial seq", c.cmd("XADD", "xstream", "1000-*", "a", "2"), "1000-2")
        check("XADD partial new ms", c.cmd("XADD", "xstream", "2000-*", "a", "3"), "2000-0")
        auto_id = c.cmd("XADD", "xstream", "*", "a", "4")
        check("XADD auto id shape",
              isinstance(auto_id, str) and len(auto_id.split("-")) == 2 and
              auto_id.split("-")[0].isdigit() and auto_id.split("-")[1].isdigit(),
              True)
        check("XADD auto id above 2000", int(auto_id.split("-")[0]) > 2000, True)
        check("XADD equal id", c.cmd("XADD", "xstream", auto_id, "a", "5"),
              ("error", "ERR The ID specified in XADD is equal or smaller than the target stream top item"))
        check("XADD smaller id", c.cmd("XADD", "xstream", "1000-2", "a", "5"),
              ("error", "ERR The ID specified in XADD is equal or smaller than the target stream top item"))
        check("XADD zero id", c.cmd("XADD", "xstream2", "0-0", "a", "1"),
              ("error", "ERR The ID specified in XADD must be greater than 0-0"))
        check("XADD bad id", c.cmd("XADD", "xstream2", "abc", "a", "1"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XADD bad id no dash", c.cmd("XADD", "xstream2", "1000", "a", "1"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XADD wrongtype", c.cmd("XADD", "after", "*", "a", "1"), wrongtype)
        check("XADD no args", c.cmd("XADD", "xstream"),
              ("error", "ERR wrong number of arguments for 'xadd' command"))
        check("XADD field without value", c.cmd("XADD", "xstream", "3000-1", "onlyfield"),
              ("error", "ERR wrong number of arguments for 'xadd' command"))
        check("XADD MAXLEN", c.cmd("XADD", "xlen", "MAXLEN", "2", "3000-1", "a", "1"), "3000-1")
        check("XADD MAXLEN 2", c.cmd("XADD", "xlen", "MAXLEN", "2", "3000-2", "a", "2"), "3000-2")
        check("XADD MAXLEN approx", c.cmd("XADD", "xlen", "MAXLEN", "~", "2", "3000-3", "a", "3"), "3000-3")
        check("XADD MAXLEN bad", c.cmd("XADD", "xlen", "MAXLEN", "x", "3000-4", "a", "4"),
              ("error", "ERR invalid MAXLEN"))
        check("XADD MAXLEN 0 deletes", c.cmd("XADD", "xlen0", "MAXLEN", "0", "100-1", "a", "1"), "100-1")
        check("XADD MAXLEN 0 gone", c.cmd("EXISTS", "xlen0"), 0)
        check("XADD MAXLEN 0 re-add", c.cmd("XADD", "xlen0", "100-2", "a", "1"), "100-2")
        # XADD MAXLEN ref options: KEEPREF (the default) leaves
        # trimmed entries in the group's pending list, DELREF
        # drops them, as in XTRIM.
        check("XADD ref setup 1", c.cmd("XADD", "xaddref", "1000-1", "a", "1"), "1000-1")
        check("XADD ref setup 2", c.cmd("XADD", "xaddref", "1000-2", "a", "2"), "1000-2")
        check("XADD ref setup 3", c.cmd("XADD", "xaddref", "1000-3", "a", "3"), "1000-3")
        check("XADD ref setup 4", c.cmd("XADD", "xaddref", "1000-4", "a", "4"), "1000-4")
        check("XADD ref group", c.cmd("XGROUP", "CREATE", "xaddref", "g", "0"), "OK")
        check("XADD ref read",
              c.cmd("XREADGROUP", "GROUP", "g", "c1", "STREAMS", "xaddref", ">"),
              [["xaddref", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]],
                             ["1000-3", ["a", "3"]], ["1000-4", ["a", "4"]]]]])
        check("XADD ref pending before", c.cmd("XPENDING", "xaddref", "g")[0], 4)
        check("XADD ref keepref",
              c.cmd("XADD", "xaddref", "MAXLEN", "2", "KEEPREF", "1000-5", "a", "5"), "1000-5")
        check("XADD ref len after keepref", c.cmd("XLEN", "xaddref"), 2)
        check("XADD ref pending kept", c.cmd("XPENDING", "xaddref", "g")[0], 4)
        check("XADD ref delref",
              c.cmd("XADD", "xaddref", "MAXLEN", "1", "DELREF", "1000-6", "a", "6"), "1000-6")
        check("XADD ref len after delref", c.cmd("XLEN", "xaddref"), 1)
        check("XADD ref pending dropped", c.cmd("XPENDING", "xaddref", "g")[0], 3)
        check("XADD ref conflicting",
              c.cmd("XADD", "xaddref", "MAXLEN", "1", "KEEPREF", "DELREF", "1000-7", "a", "7"),
              ("error", "ERR syntax error"))
        # XADD MAXLEN ACKED: the add's trim takes only entries no
        # group still holds pending, stopping at the first one.
        check("XADD acked setup 1", c.cmd("XADD", "xaddack", "1000-1", "a", "1"), "1000-1")
        check("XADD acked setup 2", c.cmd("XADD", "xaddack", "1000-2", "a", "2"), "1000-2")
        check("XADD acked setup 3", c.cmd("XADD", "xaddack", "1000-3", "a", "3"), "1000-3")
        check("XADD acked setup 4", c.cmd("XADD", "xaddack", "1000-4", "a", "4"), "1000-4")
        check("XADD acked group", c.cmd("XGROUP", "CREATE", "xaddack", "g", "0"), "OK")
        check("XADD acked read",
              c.cmd("XREADGROUP", "GROUP", "g", "c1", "STREAMS", "xaddack", ">"),
              [["xaddack", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]],
                             ["1000-3", ["a", "3"]], ["1000-4", ["a", "4"]]]]])
        check("XADD acked all pending",
              c.cmd("XADD", "xaddack", "MAXLEN", "0", "ACKED", "1000-5", "a", "5"), "1000-5")
        check("XADD acked len kept", c.cmd("XLEN", "xaddack"), 5)
        check("XADD acked ack one", c.cmd("XACK", "xaddack", "g", "1000-1"), 1)
        check("XADD acked trims acked prefix",
              c.cmd("XADD", "xaddack", "MAXLEN", "0", "ACKED", "1000-6", "a", "6"), "1000-6")
        check("XADD acked len after", c.cmd("XLEN", "xaddack"), 5)
        check("XADD acked stops at pending",
              c.cmd("XADD", "xaddack", "MAXLEN", "0", "ACKED", "1000-7", "a", "7"), "1000-7")
        check("XADD acked len still", c.cmd("XLEN", "xaddack"), 6)
        check("XADD ref cleanup", c.cmd("DEL", "xaddref", "xaddack"), 2)
        # XADD preserves the key's TTL, as in Redis.
        check("XADD ttl setup", c.cmd("XADD", "xttl", "100-1", "a", "1"), "100-1")
        check("EXPIRE xttl", c.cmd("EXPIRE", "xttl", "100"), 1)
        check("XADD ttl keeps", c.cmd("XADD", "xttl", "100-2", "a", "2"), "100-2")
        check("TTL after XADD ~", 99 <= c.cmd("TTL", "xttl") <= 100, True)
        # A real XADD invalidates a WATCH on the key.
        cx = Client(PORT)
        check("WATCH xstream", c.cmd("WATCH", "xstream"), "OK")
        check("other client XADD", cx.cmd("XADD", "xstream", "9999999999999-0", "a", "9"),
              "9999999999999-0")
        check("MULTI xadd watch", c.cmd("MULTI"), "OK")
        check("MULTI xadd SET queued", c.cmd("SET", "xwatchkey", "v1"), "QUEUED")
        check("EXEC xadd watch aborts", c.cmd("EXEC"), None)
        check("xwatchkey unchanged after abort", c.cmd("GET", "xwatchkey"), None)
        cx.close()
        check("COMMAND lists XADD", "XADD" in c.cmd("COMMAND"), True)
        check("XADD cleanup", c.cmd("DEL", "xstream", "xstream2", "xlen", "xlen0", "xttl", "xwatchkey"), 4)
        # XTRIM: trim a stream to a MAXLEN, answering how many
        # entries were removed; the oldest go first, the TTL
        # survives, and trimming to 0 deletes the key. A no-op
        # trim changes nothing.
        check("XTRIM setup 1", c.cmd("XADD", "xtrimstream", "1000-1", "a", "1"), "1000-1")
        check("XTRIM setup 2", c.cmd("XADD", "xtrimstream", "1000-2", "a", "2"), "1000-2")
        check("XTRIM setup 3", c.cmd("XADD", "xtrimstream", "2000-0", "a", "3"), "2000-0")
        check("XTRIM setup 4", c.cmd("XADD", "xtrimstream", "3000-0", "a", "4"), "3000-0")
        check("XTRIM to 2", c.cmd("XTRIM", "xtrimstream", "MAXLEN", "2"), 2)
        check("XTRIM len after", c.cmd("XLEN", "xtrimstream"), 2)
        check("XTRIM oldest gone",
              c.cmd("XRANGE", "xtrimstream", "-", "+"),
              [["2000-0", ["a", "3"]], ["3000-0", ["a", "4"]]])
        check("XTRIM max-deleted",
              c.cmd("XINFO", "STREAM", "xtrimstream")[5], "1000-2")
        check("XTRIM no-op", c.cmd("XTRIM", "xtrimstream", "MAXLEN", "2"), 0)
        check("XTRIM approx", c.cmd("XTRIM", "xtrimstream", "MAXLEN", "~", "1"), 1)
        check("XTRIM len after approx", c.cmd("XLEN", "xtrimstream"), 1)
        check("XTRIM ttl setup", c.cmd("EXPIRE", "xtrimstream", "100"), 1)
        check("XTRIM ttl keeps", c.cmd("XTRIM", "xtrimstream", "MAXLEN", "1"), 0)
        check("TTL after XTRIM ~", 99 <= c.cmd("TTL", "xtrimstream") <= 100, True)
        check("XTRIM to 0 deletes", c.cmd("XTRIM", "xtrimstream", "MAXLEN", "0"), 1)
        check("XTRIM deleted gone", c.cmd("EXISTS", "xtrimstream"), 0)
        check("XTRIM missing key", c.cmd("XTRIM", "nope", "MAXLEN", "5"), 0)
        check("XTRIM wrongtype", c.cmd("XTRIM", "after", "MAXLEN", "5"), wrongtype)
        check("XTRIM bad maxlen", c.cmd("XTRIM", "xtrimstream", "MAXLEN", "x"),
              ("error", "ERR invalid MAXLEN"))
        check("XTRIM negative maxlen", c.cmd("XTRIM", "xtrimstream", "MAXLEN", "-1"),
              ("error", "ERR invalid MAXLEN"))
        check("XTRIM minid bad id", c.cmd("XTRIM", "xtrimstream", "MINID", "abc"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XTRIM minid bad strategy", c.cmd("XTRIM", "xtrimstream", "MINLEN", "5"),
              ("error", "ERR syntax error"))
        check("XTRIM bad ref option", c.cmd("XTRIM", "xtrimstream", "MAXLEN", "5", "BOGUS"),
              ("error", "ERR syntax error"))
        check("XTRIM conflicting refs", c.cmd("XTRIM", "xtrimstream", "MAXLEN", "5", "KEEPREF", "DELREF"),
              ("error", "ERR syntax error"))
        # XTRIM MINID: trim entries below an ID; a bare ms trims
        # below ms-0, and "~" and "=" are accepted like MAXLEN's.
        check("XTRIM MINID setup 1", c.cmd("XADD", "xminid", "1000-1", "a", "1"), "1000-1")
        check("XTRIM MINID setup 2", c.cmd("XADD", "xminid", "1000-2", "a", "2"), "1000-2")
        check("XTRIM MINID setup 3", c.cmd("XADD", "xminid", "2000-0", "a", "3"), "2000-0")
        check("XTRIM MINID setup 4", c.cmd("XADD", "xminid", "3000-0", "a", "4"), "3000-0")
        check("XTRIM MINID to 2000-0", c.cmd("XTRIM", "xminid", "MINID", "2000-0"), 2)
        check("XTRIM MINID len after", c.cmd("XLEN", "xminid"), 2)
        check("XTRIM MINID oldest gone",
              c.cmd("XRANGE", "xminid", "-", "+"),
              [["2000-0", ["a", "3"]], ["3000-0", ["a", "4"]]])
        check("XTRIM MINID max-deleted",
              c.cmd("XINFO", "STREAM", "xminid")[5], "1000-2")
        check("XTRIM MINID no-op", c.cmd("XTRIM", "xminid", "MINID", "2000-0"), 0)
        check("XTRIM MINID bare ms", c.cmd("XTRIM", "xminid", "MINID", "3000"), 1)
        check("XTRIM MINID exact =", c.cmd("XTRIM", "xminid", "MINID", "=", "3000-0"), 0)
        check("XTRIM MINID approx ~", c.cmd("XTRIM", "xminid", "MINID", "~", "9999"), 1)
        check("XTRIM MINID all gone", c.cmd("EXISTS", "xminid"), 0)
        check("XTRIM MINID missing key", c.cmd("XTRIM", "nope", "MINID", "1000-1"), 0)
        # XTRIM ref options: KEEPREF (the default) leaves trimmed
        # entries in the group's pending list; DELREF drops them.
        check("XTRIM ref setup 1", c.cmd("XADD", "xref", "1000-1", "a", "1"), "1000-1")
        check("XTRIM ref setup 2", c.cmd("XADD", "xref", "1000-2", "a", "2"), "1000-2")
        check("XTRIM ref setup 3", c.cmd("XADD", "xref", "1000-3", "a", "3"), "1000-3")
        check("XTRIM ref setup 4", c.cmd("XADD", "xref", "1000-4", "a", "4"), "1000-4")
        check("XTRIM ref group", c.cmd("XGROUP", "CREATE", "xref", "g", "0"), "OK")
        check("XTRIM ref read",
              c.cmd("XREADGROUP", "GROUP", "g", "c1", "STREAMS", "xref", ">"),
              [["xref", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]],
                         ["1000-3", ["a", "3"]], ["1000-4", ["a", "4"]]]]])
        check("XTRIM ref pending before", c.cmd("XPENDING", "xref", "g")[0], 4)
        check("XTRIM ref keepref", c.cmd("XTRIM", "xref", "MAXLEN", "2", "KEEPREF"), 2)
        check("XTRIM ref pending kept", c.cmd("XPENDING", "xref", "g")[0], 4)
        check("XTRIM ref delref", c.cmd("XTRIM", "xref", "MAXLEN", "1", "DELREF"), 1)
        check("XTRIM ref pending dropped", c.cmd("XPENDING", "xref", "g")[0], 3)
        check("XTRIM ref delref rest", c.cmd("XTRIM", "xref", "MAXLEN", "0", "DELREF"), 1)
        check("XTRIM ref gone", c.cmd("EXISTS", "xref"), 0)
        # XTRIM ACKED: only entries no group still holds pending are
        # trimmed, and the trim stops at the first pending entry.
        check("XTRIM acked setup 1", c.cmd("XADD", "xack", "1000-1", "a", "1"), "1000-1")
        check("XTRIM acked setup 2", c.cmd("XADD", "xack", "1000-2", "a", "2"), "1000-2")
        check("XTRIM acked setup 3", c.cmd("XADD", "xack", "1000-3", "a", "3"), "1000-3")
        check("XTRIM acked setup 4", c.cmd("XADD", "xack", "1000-4", "a", "4"), "1000-4")
        check("XTRIM acked group", c.cmd("XGROUP", "CREATE", "xack", "g", "0"), "OK")
        check("XTRIM acked read",
              c.cmd("XREADGROUP", "GROUP", "g", "c1", "STREAMS", "xack", ">"),
              [["xack", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]],
                         ["1000-3", ["a", "3"]], ["1000-4", ["a", "4"]]]]])
        check("XTRIM acked all pending", c.cmd("XTRIM", "xack", "MAXLEN", "0", "ACKED"), 0)
        check("XTRIM acked len kept", c.cmd("XLEN", "xack"), 4)
        check("XTRIM acked ack one", c.cmd("XACK", "xack", "g", "1000-1"), 1)
        check("XTRIM acked trims acked prefix", c.cmd("XTRIM", "xack", "MAXLEN", "0", "ACKED"), 1)
        check("XTRIM acked len after", c.cmd("XLEN", "xack"), 3)
        check("XTRIM acked stops at pending", c.cmd("XTRIM", "xack", "MAXLEN", "0", "ACKED"), 0)
        check("XTRIM acked minid blocked", c.cmd("XTRIM", "xack", "MINID", "1000-3", "ACKED"), 0)
        check("XTRIM acked ack next", c.cmd("XACK", "xack", "g", "1000-2"), 1)
        check("XTRIM acked minid trims", c.cmd("XTRIM", "xack", "MINID", "1000-3", "ACKED"), 1)
        check("XTRIM acked ack rest", c.cmd("XACK", "xack", "g", "1000-3", "1000-4"), 2)
        check("XTRIM acked drains", c.cmd("XTRIM", "xack", "MAXLEN", "0", "ACKED"), 2)
        check("XTRIM acked gone", c.cmd("EXISTS", "xack"), 0)
        check("XTRIM no args", c.cmd("XTRIM", "xtrimstream"),
              ("error", "ERR wrong number of arguments for 'xtrim' command"))
        # A real XTRIM invalidates a WATCH on the key; a no-op
        # trim does not.
        check("XTRIM watch setup", c.cmd("XADD", "xwatchtrim", "1000-1", "a", "1"), "1000-1")
        check("XTRIM watch setup 2", c.cmd("XADD", "xwatchtrim", "1000-2", "a", "2"), "1000-2")
        cx = Client(PORT)
        check("WATCH xtrim", c.cmd("WATCH", "xwatchtrim"), "OK")
        check("other client XTRIM", cx.cmd("XTRIM", "xwatchtrim", "MAXLEN", "1"), 1)
        check("MULTI xtrim watch", c.cmd("MULTI"), "OK")
        check("MULTI xtrim SET queued", c.cmd("SET", "xwatchtrimkey", "v1"), "QUEUED")
        check("EXEC xtrim watch aborts", c.cmd("EXEC"), None)
        check("xwatchtrimkey unchanged after abort", c.cmd("GET", "xwatchtrimkey"), None)
        check("WATCH xtrim again", c.cmd("WATCH", "xwatchtrim"), "OK")
        check("other client XTRIM no-op", cx.cmd("XTRIM", "xwatchtrim", "MAXLEN", "1"), 0)
        check("MULTI xtrim watch 2", c.cmd("MULTI"), "OK")
        check("MULTI xtrim SET queued 2", c.cmd("SET", "xwatchtrimkey", "v1"), "QUEUED")
        check("EXEC xtrim watch runs", c.cmd("EXEC"), ["OK"])
        cx.close()
        check("COMMAND lists XTRIM", "XTRIM" in c.cmd("COMMAND"), True)
        check("XTRIM cleanup", c.cmd("DEL", "xtrimstream", "xwatchtrim", "xwatchtrimkey"), 2)
        # XRANGE / XLEN: read a stream back, by ID range, by bare-ms
        # bound, and with COUNT; wrong-type, bad-bound and bad-option
        # errors. A missing key reads as empty.
        check("XRANGE setup 1", c.cmd("XADD", "xrstream", "1000-1", "a", "1", "b", "2"), "1000-1")
        check("XRANGE setup 2", c.cmd("XADD", "xrstream", "1000-2", "a", "3"), "1000-2")
        check("XRANGE setup 3", c.cmd("XADD", "xrstream", "2000-0", "a", "4"), "2000-0")
        check("XLEN", c.cmd("XLEN", "xrstream"), 3)
        check("XLEN missing", c.cmd("XLEN", "nope"), 0)
        check("XLEN wrongtype", c.cmd("XLEN", "after"), wrongtype)
        check("XRANGE all", c.cmd("XRANGE", "xrstream", "-", "+"),
              [["1000-1", ["a", "1", "b", "2"]], ["1000-2", ["a", "3"]],
               ["2000-0", ["a", "4"]]])
        check("XRANGE range", c.cmd("XRANGE", "xrstream", "1000-2", "2000-0"),
              [["1000-2", ["a", "3"]], ["2000-0", ["a", "4"]]])
        check("XRANGE bare ms start", c.cmd("XRANGE", "xrstream", "1000", "1000"),
              [["1000-1", ["a", "1", "b", "2"]], ["1000-2", ["a", "3"]]])
        check("XRANGE bare ms end", c.cmd("XRANGE", "xrstream", "-", "1000"),
              [["1000-1", ["a", "1", "b", "2"]], ["1000-2", ["a", "3"]]])
        check("XRANGE empty range", c.cmd("XRANGE", "xrstream", "3000", "+"), [])
        check("XRANGE reversed", c.cmd("XRANGE", "xrstream", "+", "-"), [])
        check("XRANGE count", c.cmd("XRANGE", "xrstream", "-", "+", "COUNT", "2"),
              [["1000-1", ["a", "1", "b", "2"]], ["1000-2", ["a", "3"]]])
        check("XRANGE count 0", c.cmd("XRANGE", "xrstream", "-", "+", "COUNT", "0"), [])
        check("XRANGE missing key", c.cmd("XRANGE", "nope", "-", "+"), [])
        check("XRANGE wrongtype", c.cmd("XRANGE", "after", "-", "+"), wrongtype)
        check("XRANGE bad bound", c.cmd("XRANGE", "xrstream", "abc", "+"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XRANGE bad count", c.cmd("XRANGE", "xrstream", "-", "+", "COUNT", "-1"),
              ("error", "ERR COUNT must be a positive integer"))
        check("XRANGE bad option", c.cmd("XRANGE", "xrstream", "-", "+", "FOO", "1"),
              ("error", "ERR syntax error"))
        check("XRANGE no args", c.cmd("XRANGE", "xrstream"),
              ("error", "ERR wrong number of arguments for 'xrange' command"))
        check("COMMAND lists XRANGE XLEN",
              "XRANGE" in c.cmd("COMMAND") and "XLEN" in c.cmd("COMMAND"), True)
        # XREVRANGE: the same range read back highest-first, with
        # the bounds given end-first; COUNT takes the highest IDs,
        # bare-ms bounds cover the whole millisecond, and the error
        # cases mirror XRANGE's.
        check("XREVRANGE all", c.cmd("XREVRANGE", "xrstream", "+", "-"),
              [["2000-0", ["a", "4"]], ["1000-2", ["a", "3"]],
               ["1000-1", ["a", "1", "b", "2"]]])
        check("XREVRANGE range", c.cmd("XREVRANGE", "xrstream", "2000-0", "1000-2"),
              [["2000-0", ["a", "4"]], ["1000-2", ["a", "3"]]])
        check("XREVRANGE bare ms", c.cmd("XREVRANGE", "xrstream", "1000", "1000"),
              [["1000-2", ["a", "3"]], ["1000-1", ["a", "1", "b", "2"]]])
        check("XREVRANGE bare ms end", c.cmd("XREVRANGE", "xrstream", "+", "1000"),
              [["2000-0", ["a", "4"]], ["1000-2", ["a", "3"]],
               ["1000-1", ["a", "1", "b", "2"]]])
        check("XREVRANGE empty range", c.cmd("XREVRANGE", "xrstream", "-", "+"), [])
        check("XREVRANGE start above end", c.cmd("XREVRANGE", "xrstream", "1000-1", "2000-0"), [])
        check("XREVRANGE count", c.cmd("XREVRANGE", "xrstream", "+", "-", "COUNT", "2"),
              [["2000-0", ["a", "4"]], ["1000-2", ["a", "3"]]])
        check("XREVRANGE count 0", c.cmd("XREVRANGE", "xrstream", "+", "-", "COUNT", "0"), [])
        check("XREVRANGE missing key", c.cmd("XREVRANGE", "nope", "+", "-"), [])
        check("XREVRANGE wrongtype", c.cmd("XREVRANGE", "after", "+", "-"), wrongtype)
        check("XREVRANGE bad bound", c.cmd("XREVRANGE", "xrstream", "abc", "-"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XREVRANGE bad count", c.cmd("XREVRANGE", "xrstream", "+", "-", "COUNT", "-1"),
              ("error", "ERR COUNT must be a positive integer"))
        check("XREVRANGE bad option", c.cmd("XREVRANGE", "xrstream", "+", "-", "FOO", "1"),
              ("error", "ERR syntax error"))
        check("XREVRANGE no args", c.cmd("XREVRANGE", "xrstream"),
              ("error", "ERR wrong number of arguments for 'xrevrange' command"))
        check("COMMAND lists XREVRANGE",
              "XREVRANGE" in c.cmd("COMMAND"), True)
        check("XRANGE cleanup", c.cmd("DEL", "xrstream"), 1)
        # XREAD: multi-stream reads, exclusive IDs, "$" resolved once
        # per call, per-stream COUNT, wrong-type and argument errors,
        # and BLOCK: a timeout answers nil, an XADD from another
        # client wakes a blocked reader (BLOCK 0 too), and BLOCK is
        # refused inside MULTI while a plain XREAD queues and runs
        # at EXEC.
        check("XREAD setup 1", c.cmd("XADD", "xr1", "1000-1", "a", "1", "b", "2"), "1000-1")
        check("XREAD setup 2", c.cmd("XADD", "xr1", "1000-2", "a", "3"), "1000-2")
        check("XREAD setup 3", c.cmd("XADD", "xr1", "2000-0", "a", "4"), "2000-0")
        check("XREAD setup 4", c.cmd("XADD", "xr2", "3000-0", "x", "9"), "3000-0")
        check("XREAD multi", c.cmd("XREAD", "STREAMS", "xr1", "xr2", "0", "0"),
              [["xr1", [["1000-1", ["a", "1", "b", "2"]], ["1000-2", ["a", "3"]],
                        ["2000-0", ["a", "4"]]]],
               ["xr2", [["3000-0", ["x", "9"]]]]])
        check("XREAD after id", c.cmd("XREAD", "STREAMS", "xr1", "1000-1"),
              [["xr1", [["1000-2", ["a", "3"]], ["2000-0", ["a", "4"]]]]])
        check("XREAD bare ms", c.cmd("XREAD", "STREAMS", "xr1", "1000"),
              [["xr1", [["1000-1", ["a", "1", "b", "2"]], ["1000-2", ["a", "3"]],
                        ["2000-0", ["a", "4"]]]]])
        check("XREAD dollar empty", c.cmd("XREAD", "STREAMS", "xr1", "$"), [])
        check("XREAD dollar then add", c.cmd("XADD", "xr1", "2000-1", "a", "5"), "2000-1")
        check("XREAD dollar sees new", c.cmd("XREAD", "STREAMS", "xr1", "$"), [])
        check("XREAD from before dollar", c.cmd("XREAD", "STREAMS", "xr1", "2000-0"),
              [["xr1", [["2000-1", ["a", "5"]]]]])
        check("XREAD count per stream",
              c.cmd("XREAD", "COUNT", "1", "STREAMS", "xr1", "xr2", "0", "0"),
              [["xr1", [["1000-1", ["a", "1", "b", "2"]]]],
               ["xr2", [["3000-0", ["x", "9"]]]]])
        check("XREAD missing key", c.cmd("XREAD", "STREAMS", "nope", "0"), [])
        check("XREAD skips empty stream",
              c.cmd("XREAD", "STREAMS", "xr1", "nope", "1000-1", "0"),
              [["xr1", [["1000-2", ["a", "3"]], ["2000-0", ["a", "4"]],
                        ["2000-1", ["a", "5"]]]]])
        check("XREAD wrongtype", c.cmd("XREAD", "STREAMS", "after", "0"), wrongtype)
        check("XREAD unbalanced", c.cmd("XREAD", "STREAMS", "xr1", "xr2", "0"),
              ("error", "ERR Unbalanced XREAD list of streams: for each stream key an ID or '$' must be specified."))
        check("XREAD gt", c.cmd("XREAD", "STREAMS", "xr1", ">"),
              ("error", "ERR The > ID can be specified only when calling XREADGROUP"))
        check("XREAD bad id", c.cmd("XREAD", "STREAMS", "xr1", "abc"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XREAD bad count", c.cmd("XREAD", "COUNT", "0", "STREAMS", "xr1", "0"),
              ("error", "ERR COUNT must be a positive integer"))
        check("XREAD bad block", c.cmd("XREAD", "BLOCK", "-5", "STREAMS", "xr1", "0"),
              ("error", "ERR BLOCK must be a non-negative integer"))
        check("XREAD dup count", c.cmd("XREAD", "COUNT", "1", "COUNT", "2", "STREAMS", "xr1", "0"),
              ("error", "ERR syntax error"))
        check("XREAD bad option", c.cmd("XREAD", "FOO", "1", "STREAMS", "xr1", "0"),
              ("error", "ERR syntax error"))
        check("XREAD no streams", c.cmd("XREAD", "xr1", "0"),
              ("error", "ERR syntax error"))
        check("XREAD no args", c.cmd("XREAD"),
              ("error", "ERR wrong number of arguments for 'xread' command"))
        # BLOCK with data already there answers at once, without waiting.
        check("XREAD block data ready",
              c.cmd("XREAD", "BLOCK", "5000", "STREAMS", "xr1", "0"),
              [["xr1", [["1000-1", ["a", "1", "b", "2"]], ["1000-2", ["a", "3"]],
                        ["2000-0", ["a", "4"]], ["2000-1", ["a", "5"]]]]])
        # BLOCK with nothing new times out with a nil array.
        t0 = time.time()
        check("XREAD block timeout",
              c.cmd("XREAD", "BLOCK", "300", "STREAMS", "xr1", "9999999-0"), None)
        check("XREAD block timeout took ~300ms", 0.25 <= time.time() - t0 < 5, True)
        # BLOCK wakes when another client adds an entry after the "$"
        # was resolved; the woken client keeps working afterwards.
        cb = Client(PORT)
        wake = {}
        def blocked_read():
            wake["r"] = cb.cmd("XREAD", "BLOCK", "5000", "STREAMS", "xr1", "$")
        bt = threading.Thread(target=blocked_read)
        bt.start()
        time.sleep(0.3)
        check("XREAD block wake add", c.cmd("XADD", "xr1", "2000-2", "a", "6"), "2000-2")
        bt.join(timeout=6)
        check("XREAD block woken", bt.is_alive(), False)
        check("XREAD block wake result", wake.get("r"),
              [["xr1", [["2000-2", ["a", "6"]]]]])
        check("XREAD blocked client alive", cb.cmd("PING"), "PONG")
        # BLOCK 0 waits forever until an entry arrives.
        wake0 = {}
        def blocked_read0():
            wake0["r"] = cb.cmd("XREAD", "BLOCK", "0", "STREAMS", "xr2", "$")
        bt0 = threading.Thread(target=blocked_read0)
        bt0.start()
        time.sleep(0.3)
        check("XREAD block 0 wake add", c.cmd("XADD", "xr2", "3000-1", "x", "10"), "3000-1")
        bt0.join(timeout=6)
        check("XREAD block 0 woken", bt0.is_alive(), False)
        check("XREAD block 0 wake result", wake0.get("r"),
              [["xr2", [["3000-1", ["x", "10"]]]]])
        cb.close()
        # A client that disconnects while parked on BLOCK 0 does not
        # wedge the server: the parked request is dropped with it.
        raw = socket.create_connection(("127.0.0.1", PORT), timeout=5)
        raw.sendall(b"*6\r\n$5\r\nXREAD\r\n$5\r\nBLOCK\r\n$1\r\n0\r\n$7\r\nSTREAMS\r\n$3\r\nxr1\r\n$1\r\n$\r\n")
        time.sleep(0.3)
        raw.close()
        time.sleep(0.3)
        check("server alive after blocked disconnect", c.cmd("PING"), "PONG")
        check("server process alive after blocked disconnect", proc.poll() is None, True)
        # BLOCK is refused inside MULTI; a plain XREAD queues and
        # runs at EXEC.
        check("MULTI xread", c.cmd("MULTI"), "OK")
        check("MULTI xread block refused",
              c.cmd("XREAD", "BLOCK", "100", "STREAMS", "xr1", "0"),
              ("error", "ERR BLOCK is not allowed in MULTI/EXEC"))
        check("MULTI xread queued", c.cmd("XREAD", "STREAMS", "xr1", "1000-1"), "QUEUED")
        check("EXEC xread", c.cmd("EXEC"),
              [[["xr1", [["1000-2", ["a", "3"]], ["2000-0", ["a", "4"]],
                         ["2000-1", ["a", "5"]], ["2000-2", ["a", "6"]]]]]])
        check("COMMAND lists XREAD", "XREAD" in c.cmd("COMMAND"), True)
        check("XREAD cleanup", c.cmd("DEL", "xr1", "xr2"), 2)
        # XGROUP / XREADGROUP / XACK: consumer groups, ">" delivery
        # with PEL tracking, pending re-reads with 0, acking, and the
        # error cases. A group created at 0 delivers everything;
        # one created at "$" only what comes after.
        check("XGROUP setup 1", c.cmd("XADD", "xg", "1000-1", "a", "1"), "1000-1")
        check("XGROUP setup 2", c.cmd("XADD", "xg", "1000-2", "a", "2"), "1000-2")
        check("XGROUP setup 3", c.cmd("XADD", "xg", "2000-0", "a", "3"), "2000-0")
        check("XGROUP create from start",
              c.cmd("XGROUP", "CREATE", "xg", "g1", "0"), "OK")
        check("XGROUP create dup", c.cmd("XGROUP", "CREATE", "xg", "g1", "0"),
              ("error", "ERR BUSYGROUP Consumer Group name already exists"))
        check("XGROUP create missing", c.cmd("XGROUP", "CREATE", "nope", "g1", "0"),
              ("error", "ERR The XGROUP subcommand requires the key to exist. Use MKSTREAM to create the stream."))
        check("XGROUP create mkstream",
              c.cmd("XGROUP", "CREATE", "xgm", "g1", "$", "MKSTREAM"), "OK")
        check("XGROUP mkstream exists", c.cmd("EXISTS", "xgm"), 1)
        check("XGROUP mkstream empty", c.cmd("XLEN", "xgm"), 0)
        check("XGROUP create dollar",
              c.cmd("XGROUP", "CREATE", "xg", "g2", "$"), "OK")
        check("XGROUP create wrongtype",
              c.cmd("XGROUP", "CREATE", "after", "g1", "0"), wrongtype)
        check("XGROUP create bad id", c.cmd("XGROUP", "CREATE", "xg", "g3", "abc"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XGROUP bad subcommand", c.cmd("XGROUP", "FOO", "xg", "g1", "0"),
              ("error", "ERR Unknown subcommand or wrong number of arguments for 'xgroup'"))
        # XGROUP SETID: move a group's last-delivered ID, so the
        # next ">" read delivers what comes after it; the pending
        # list is untouched, "$" jumps to the top, and a set to
        # the ID the group already holds changes nothing. A fresh
        # stream, so the xg state below is undisturbed.
        check("XGROUP SETID setup 1", c.cmd("XADD", "xgs", "1000-1", "a", "1"), "1000-1")
        check("XGROUP SETID setup 2", c.cmd("XADD", "xgs", "1000-2", "a", "2"), "1000-2")
        check("XGROUP SETID setup 3", c.cmd("XADD", "xgs", "2000-0", "a", "3"), "2000-0")
        check("XGROUP SETID create",
              c.cmd("XGROUP", "CREATE", "xgs", "gs", "0"), "OK")
        check("XGROUP SETID drain",
              c.cmd("XREADGROUP", "GROUP", "gs", "c1", "STREAMS", "xgs", ">"),
              [["xgs", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]],
                        ["2000-0", ["a", "3"]]]]])
        check("XGROUP SETID drain again empty",
              c.cmd("XREADGROUP", "GROUP", "gs", "c1", "STREAMS", "xgs", ">"), [])
        check("XGROUP SETID back",
              c.cmd("XGROUP", "SETID", "xgs", "gs", "1000-1"), "OK")
        check("XGROUP SETID re-delivers",
              c.cmd("XREADGROUP", "GROUP", "gs", "c1", "STREAMS", "xgs", ">"),
              [["xgs", [["1000-2", ["a", "2"]], ["2000-0", ["a", "3"]]]]])
        check("XGROUP SETID pending untouched",
              c.cmd("XPENDING", "xgs", "gs"),
              [3, "1000-1", "2000-0", [["c1", 3]]])
        check("XGROUP SETID dollar",
              c.cmd("XGROUP", "SETID", "xgs", "gs", "$"), "OK")
        check("XGROUP SETID dollar empty",
              c.cmd("XREADGROUP", "GROUP", "gs", "c1", "STREAMS", "xgs", ">"), [])
        check("XGROUP SETID noop",
              c.cmd("XGROUP", "SETID", "xgs", "gs", "$"), "OK")
        check("XGROUP SETID missing key",
              c.cmd("XGROUP", "SETID", "nope", "gs", "0"),
              ("error", "ERR NOGROUP No such key 'nope' or consumer group 'gs'"))
        check("XGROUP SETID missing group",
              c.cmd("XGROUP", "SETID", "xgs", "zz", "0"),
              ("error", "ERR NOGROUP No such key 'xgs' or consumer group 'zz'"))
        check("XGROUP SETID wrongtype",
              c.cmd("XGROUP", "SETID", "after", "g1", "0"), wrongtype)
        check("XGROUP SETID bad id", c.cmd("XGROUP", "SETID", "xgs", "gs", "abc"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XGROUP SETID wrong args",
              c.cmd("XGROUP", "SETID", "xgs", "gs"),
              ("error", "ERR wrong number of arguments for 'xgroup' command"))
        # A SETID that moves the cursor invalidates a WATCH on the
        # key; one to the ID the group already holds does not.
        cs = Client(PORT)
        check("WATCH xgs", c.cmd("WATCH", "xgs"), "OK")
        check("other client SETID move", cs.cmd("XGROUP", "SETID", "xgs", "gs", "1000-2"), "OK")
        check("MULTI setid watch", c.cmd("MULTI"), "OK")
        check("MULTI setid SET queued", c.cmd("SET", "xswatchkey", "v1"), "QUEUED")
        check("EXEC setid watch aborts", c.cmd("EXEC"), None)
        check("xswatchkey unchanged after abort", c.cmd("GET", "xswatchkey"), None)
        check("WATCH xgs noop", c.cmd("WATCH", "xgs"), "OK")
        check("other client SETID noop", cs.cmd("XGROUP", "SETID", "xgs", "gs", "1000-2"), "OK")
        check("MULTI setid noop watch", c.cmd("MULTI"), "OK")
        check("MULTI setid noop SET queued", c.cmd("SET", "xswatchkey", "v1"), "QUEUED")
        check("EXEC setid noop watch runs", c.cmd("EXEC"), ["OK"])
        check("xswatchkey after noop", c.cmd("GET", "xswatchkey"), "v1")
        cs.close()
        # XGROUP SETID ENTRIESREAD: set the group's entries-read
        # counter as well as (or instead of moving) its cursor.
        # The counter shows up in XINFO GROUPS, and a SETID that
        # changes only the counter is still a real write.
        check("XGROUP SETID entriesread",
              c.cmd("XGROUP", "SETID", "xgs", "gs", "1000-2", "ENTRIESREAD", "7"), "OK")
        check("XGROUP SETID entriesread visible",
              c.cmd("XINFO", "GROUPS", "xgs")[0][9], 7)
        check("XGROUP SETID entriesread new cursor",
              c.cmd("XGROUP", "SETID", "xgs", "gs", "1000-1", "ENTRIESREAD", "2"), "OK")
        check("XGROUP SETID entriesread cursor+count",
              c.cmd("XINFO", "GROUPS", "xgs"),
              [["name", "gs", "consumers", 1, "pending", 3,
                "last-delivered-id", "1000-1", "entries-read", 2]])
        check("XGROUP SETID entriesread zero",
              c.cmd("XGROUP", "SETID", "xgs", "gs", "1000-1", "ENTRIESREAD", "0"), "OK")
        check("XGROUP SETID entriesread zero visible",
              c.cmd("XINFO", "GROUPS", "xgs")[0][9], 0)
        check("XGROUP SETID entriesread bad option",
              c.cmd("XGROUP", "SETID", "xgs", "gs", "1000-1", "FOO", "2"),
              ("error", "ERR syntax error"))
        check("XGROUP SETID entriesread not int",
              c.cmd("XGROUP", "SETID", "xgs", "gs", "1000-1", "ENTRIESREAD", "abc"),
              ("error", "ERR value is not an integer or out of range"))
        check("XGROUP SETID entriesread negative",
              c.cmd("XGROUP", "SETID", "xgs", "gs", "1000-1", "ENTRIESREAD", "-1"),
              ("error", "ERR entries-read must be >= 0"))
        check("XGROUP SETID entriesread missing value",
              c.cmd("XGROUP", "SETID", "xgs", "gs", "1000-1", "ENTRIESREAD"),
              ("error", "ERR wrong number of arguments for 'xgroup' command"))
        # A SETID that changes only the counter invalidates a
        # WATCH on the key, like a cursor move does.
        cs = Client(PORT)
        check("WATCH xgs entriesread", c.cmd("WATCH", "xgs"), "OK")
        check("other client SETID entriesread only",
              cs.cmd("XGROUP", "SETID", "xgs", "gs", "1000-1", "ENTRIESREAD", "9"), "OK")
        check("MULTI entriesread watch", c.cmd("MULTI"), "OK")
        check("MULTI entriesread SET queued", c.cmd("SET", "xswatchkey", "v2"), "QUEUED")
        check("EXEC entriesread watch aborts", c.cmd("EXEC"), None)
        check("xswatchkey unchanged after abort", c.cmd("GET", "xswatchkey"), "v1")
        cs.close()
        # XGROUP DESTROY: drop a whole consumer group — cursor,
        # consumers and pending list — and answer 1, or 0 when
        # there was no such group; the stream and its entries
        # survive, and the name can be created again. A fresh
        # stream, so the xg state below is undisturbed.
        check("XGROUP DESTROY setup 1", c.cmd("XADD", "xgd", "1000-1", "a", "1"), "1000-1")
        check("XGROUP DESTROY setup 2", c.cmd("XADD", "xgd", "1000-2", "a", "2"), "1000-2")
        check("XGROUP DESTROY create",
              c.cmd("XGROUP", "CREATE", "xgd", "gd", "0"), "OK")
        check("XGROUP DESTROY drain",
              c.cmd("XREADGROUP", "GROUP", "gd", "c1", "STREAMS", "xgd", ">"),
              [["xgd", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]]]]])
        check("XGROUP DESTROY pending before",
              c.cmd("XPENDING", "xgd", "gd"),
              [2, "1000-1", "1000-2", [["c1", 2]]])
        check("XGROUP DESTROY", c.cmd("XGROUP", "DESTROY", "xgd", "gd"), 1)
        check("XGROUP DESTROY stream survives", c.cmd("XLEN", "xgd"), 2)
        check("XGROUP DESTROY group gone",
              c.cmd("XREADGROUP", "GROUP", "gd", "c1", "STREAMS", "xgd", ">"),
              ("error", "ERR NOGROUP No such key 'xgd' or consumer group 'gd'"))
        check("XGROUP DESTROY again", c.cmd("XGROUP", "DESTROY", "xgd", "gd"), 0)
        check("XGROUP DESTROY recreate",
              c.cmd("XGROUP", "CREATE", "xgd", "gd", "0"), "OK")
        check("XGROUP DESTROY recreate empty pending",
              c.cmd("XPENDING", "xgd", "gd"),
              [0, None, None, []])
        check("XGROUP DESTROY missing key",
              c.cmd("XGROUP", "DESTROY", "nope", "gd"),
              ("error", "ERR NOGROUP No such key 'nope' or consumer group 'gd'"))
        check("XGROUP DESTROY wrongtype",
              c.cmd("XGROUP", "DESTROY", "after", "gd"), wrongtype)
        check("XGROUP DESTROY wrong args",
              c.cmd("XGROUP", "DESTROY", "xgd"),
              ("error", "ERR wrong number of arguments for 'xgroup' command"))
        # A real DESTROY invalidates a WATCH on the key;
        # destroying a group that does not exist does not.
        check("XGROUP DESTROY destroy", c.cmd("XGROUP", "DESTROY", "xgd", "gd"), 1)
        cs = Client(PORT)
        check("WATCH xgd noop", c.cmd("WATCH", "xgd"), "OK")
        check("other client DESTROY missing", cs.cmd("XGROUP", "DESTROY", "xgd", "gd"), 0)
        check("MULTI destroy noop watch", c.cmd("MULTI"), "OK")
        check("MULTI destroy noop SET queued", c.cmd("SET", "xdwatchkey", "v1"), "QUEUED")
        check("EXEC destroy noop watch runs", c.cmd("EXEC"), ["OK"])
        check("xdwatchkey after noop", c.cmd("GET", "xdwatchkey"), "v1")
        check("XGROUP DESTROY recreate 2",
              c.cmd("XGROUP", "CREATE", "xgd", "gd", "0"), "OK")
        check("WATCH xgd", c.cmd("WATCH", "xgd"), "OK")
        check("other client DESTROY", cs.cmd("XGROUP", "DESTROY", "xgd", "gd"), 1)
        check("MULTI destroy watch", c.cmd("MULTI"), "OK")
        check("MULTI destroy SET queued", c.cmd("SET", "xdwatchkey", "v2"), "QUEUED")
        check("EXEC destroy watch aborts", c.cmd("EXEC"), None)
        check("xdwatchkey unchanged after abort", c.cmd("GET", "xdwatchkey"), "v1")
        cs.close()
        check("XGROUP DESTROY cleanup", c.cmd("DEL", "xgd"), 1)
        # XGROUP DELCONSUMER: drop one consumer and, with it, the
        # pending entries it held — as in real Redis they become
        # unclaimable, not left pending for another consumer — and
        # answer how many pending entries it had. The group, its
        # cursor and the other consumers survive.
        check("XGROUP DELCONSUMER setup 1", c.cmd("XADD", "xgdc", "1000-1", "a", "1"), "1000-1")
        check("XGROUP DELCONSUMER setup 2", c.cmd("XADD", "xgdc", "1000-2", "a", "2"), "1000-2")
        check("XGROUP DELCONSUMER setup 3", c.cmd("XADD", "xgdc", "2000-0", "a", "3"), "2000-0")
        check("XGROUP DELCONSUMER create",
              c.cmd("XGROUP", "CREATE", "xgdc", "gdc", "0"), "OK")
        check("XGROUP DELCONSUMER drain c1",
              c.cmd("XREADGROUP", "GROUP", "gdc", "c1", "STREAMS", "xgdc", ">"),
              [["xgdc", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]],
                         ["2000-0", ["a", "3"]]]]])
        check("XGROUP DELCONSUMER setup 4", c.cmd("XADD", "xgdc", "3000-0", "a", "4"), "3000-0")
        check("XGROUP DELCONSUMER drain c2",
              c.cmd("XREADGROUP", "GROUP", "gdc", "c2", "STREAMS", "xgdc", ">"),
              [["xgdc", [["3000-0", ["a", "4"]]]]])
        check("XGROUP DELCONSUMER pending before",
              c.cmd("XPENDING", "xgdc", "gdc"),
              [4, "1000-1", "3000-0", [["c1", 3], ["c2", 1]]])
        check("XGROUP DELCONSUMER c1", c.cmd("XGROUP", "DELCONSUMER", "xgdc", "gdc", "c1"), 3)
        check("XGROUP DELCONSUMER pending after",
              c.cmd("XPENDING", "xgdc", "gdc"),
              [1, "3000-0", "3000-0", [["c2", 1]]])
        # c1's entries are gone from the pending list, not left
        # for another consumer to claim: a plain XCLAIM of one
        # finds nothing pending to take over. (FORCE is not used
        # here: it claims entries that are in the stream but not
        # pending at all, so it would take the entry over.)
        check("XGROUP DELCONSUMER gone not claimable",
              c.cmd("XCLAIM", "xgdc", "gdc", "c2", "0", "1000-1"),
              [])
        check("XGROUP DELCONSUMER c1 pending read empty",
              c.cmd("XREADGROUP", "GROUP", "gdc", "c1", "STREAMS", "xgdc", "0"), [])
        check("XGROUP DELCONSUMER c1 again", c.cmd("XGROUP", "DELCONSUMER", "xgdc", "gdc", "c1"), 0)
        check("XGROUP DELCONSUMER c2", c.cmd("XGROUP", "DELCONSUMER", "xgdc", "gdc", "c2"), 1)
        check("XGROUP DELCONSUMER pending empty",
              c.cmd("XPENDING", "xgdc", "gdc"),
              [0, None, None, []])
        # A consumer with no pending entries is still deleted,
        # and answers 0: an empty ">" read brings c3 into being.
        check("XGROUP DELCONSUMER empty read c3",
              c.cmd("XREADGROUP", "GROUP", "gdc", "c3", "STREAMS", "xgdc", ">"), [])
        check("XGROUP DELCONSUMER c3 no pending", c.cmd("XGROUP", "DELCONSUMER", "xgdc", "gdc", "c3"), 0)
        check("XGROUP DELCONSUMER c3 again", c.cmd("XGROUP", "DELCONSUMER", "xgdc", "gdc", "c3"), 0)
        check("XGROUP DELCONSUMER missing key",
              c.cmd("XGROUP", "DELCONSUMER", "nope", "gdc", "c1"),
              ("error", "ERR NOGROUP No such key 'nope' or consumer group 'gdc'"))
        check("XGROUP DELCONSUMER missing group",
              c.cmd("XGROUP", "DELCONSUMER", "xgdc", "nogrp", "c1"),
              ("error", "ERR NOGROUP No such key 'xgdc' or consumer group 'nogrp'"))
        check("XGROUP DELCONSUMER wrongtype",
              c.cmd("XGROUP", "DELCONSUMER", "after", "gdc", "c1"), wrongtype)
        check("XGROUP DELCONSUMER wrong args",
              c.cmd("XGROUP", "DELCONSUMER", "xgdc", "gdc"),
              ("error", "ERR wrong number of arguments for 'xgroup' command"))
        # A real DELCONSUMER invalidates a WATCH on the key;
        # deleting a consumer that does not exist does not.
        check("XGROUP DELCONSUMER recreate c1",
              c.cmd("XREADGROUP", "GROUP", "gdc", "c1", "STREAMS", "xgdc", ">"), [])
        cs = Client(PORT)
        check("WATCH xgdc noop", c.cmd("WATCH", "xgdc"), "OK")
        check("other client DELCONSUMER missing", cs.cmd("XGROUP", "DELCONSUMER", "xgdc", "gdc", "ghost"), 0)
        check("MULTI delconsumer noop watch", c.cmd("MULTI"), "OK")
        check("MULTI delconsumer noop SET queued", c.cmd("SET", "xdcwatchkey", "v1"), "QUEUED")
        check("EXEC delconsumer noop watch runs", c.cmd("EXEC"), ["OK"])
        check("xdcwatchkey after noop", c.cmd("GET", "xdcwatchkey"), "v1")
        check("WATCH xgdc", c.cmd("WATCH", "xgdc"), "OK")
        check("other client DELCONSUMER", cs.cmd("XGROUP", "DELCONSUMER", "xgdc", "gdc", "c1"), 0)
        check("MULTI delconsumer watch", c.cmd("MULTI"), "OK")
        check("MULTI delconsumer SET queued", c.cmd("SET", "xdcwatchkey", "v2"), "QUEUED")
        check("EXEC delconsumer watch aborts", c.cmd("EXEC"), None)
        check("xdcwatchkey unchanged after abort", c.cmd("GET", "xdcwatchkey"), "v1")
        cs.close()
        check("XGROUP DELCONSUMER cleanup", c.cmd("DEL", "xgdc"), 1)
        # XGROUP CREATECONSUMER: create a consumer on a group
        # before it ever reads — as in real Redis a consumer
        # otherwise comes into being only when it first reads —
        # and answer 1, or 0 when the consumer already existed.
        # The pre-created consumer reads normally afterwards.
        check("XGROUP CREATECONSUMER setup 1", c.cmd("XADD", "xgcc", "1000-1", "a", "1"), "1000-1")
        check("XGROUP CREATECONSUMER setup 2", c.cmd("XADD", "xgcc", "1000-2", "a", "2"), "1000-2")
        check("XGROUP CREATECONSUMER create",
              c.cmd("XGROUP", "CREATE", "xgcc", "gcc", "0"), "OK")
        check("XGROUP CREATECONSUMER c1", c.cmd("XGROUP", "CREATECONSUMER", "xgcc", "gcc", "c1"), 1)
        check("XGROUP CREATECONSUMER c1 again", c.cmd("XGROUP", "CREATECONSUMER", "xgcc", "gcc", "c1"), 0)
        check("XGROUP CREATECONSUMER c2", c.cmd("XGROUP", "CREATECONSUMER", "xgcc", "gcc", "c2"), 1)
        check("XGROUP CREATECONSUMER read c1",
              c.cmd("XREADGROUP", "GROUP", "gcc", "c1", "STREAMS", "xgcc", ">"),
              [["xgcc", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]]]]])
        # c2 was created but never read, so it holds nothing
        # pending and does not appear in the summary.
        check("XGROUP CREATECONSUMER pending",
              c.cmd("XPENDING", "xgcc", "gcc"),
              [2, "1000-1", "1000-2", [["c1", 2]]])
        check("XGROUP CREATECONSUMER missing key",
              c.cmd("XGROUP", "CREATECONSUMER", "nope", "gcc", "c1"),
              ("error", "ERR NOGROUP No such key 'nope' or consumer group 'gcc'"))
        check("XGROUP CREATECONSUMER missing group",
              c.cmd("XGROUP", "CREATECONSUMER", "xgcc", "nogrp", "c1"),
              ("error", "ERR NOGROUP No such key 'xgcc' or consumer group 'nogrp'"))
        check("XGROUP CREATECONSUMER wrongtype",
              c.cmd("XGROUP", "CREATECONSUMER", "after", "gcc", "c1"), wrongtype)
        check("XGROUP CREATECONSUMER wrong args",
              c.cmd("XGROUP", "CREATECONSUMER", "xgcc", "gcc"),
              ("error", "ERR wrong number of arguments for 'xgroup' command"))
        # A real CREATECONSUMER invalidates a WATCH on the key;
        # creating a consumer that already exists does not.
        cs = Client(PORT)
        check("WATCH xgcc noop", c.cmd("WATCH", "xgcc"), "OK")
        check("other client CREATECONSUMER dup", cs.cmd("XGROUP", "CREATECONSUMER", "xgcc", "gcc", "c1"), 0)
        check("MULTI createconsumer noop watch", c.cmd("MULTI"), "OK")
        check("MULTI createconsumer noop SET queued", c.cmd("SET", "xccwatchkey", "v1"), "QUEUED")
        check("EXEC createconsumer noop watch runs", c.cmd("EXEC"), ["OK"])
        check("xccwatchkey after noop", c.cmd("GET", "xccwatchkey"), "v1")
        check("WATCH xgcc", c.cmd("WATCH", "xgcc"), "OK")
        check("other client CREATECONSUMER", cs.cmd("XGROUP", "CREATECONSUMER", "xgcc", "gcc", "cnew"), 1)
        check("MULTI createconsumer watch", c.cmd("MULTI"), "OK")
        check("MULTI createconsumer SET queued", c.cmd("SET", "xccwatchkey", "v2"), "QUEUED")
        check("EXEC createconsumer watch aborts", c.cmd("EXEC"), None)
        check("xccwatchkey unchanged after abort", c.cmd("GET", "xccwatchkey"), "v1")
        cs.close()
        check("XGROUP CREATECONSUMER cleanup", c.cmd("DEL", "xgcc", "xccwatchkey"), 2)
        # XINFO CONSUMERS: one entry per consumer, in the order the
        # consumers first read (or were created), each as [name,
        # pending, idle, inactive] — idle is the ms since the
        # consumer last attempted to interact (an XREADGROUP or
        # XCLAIM), inactive the ms since it last successfully
        # read. The times are ms since a live event, so only
        # their shape is pinned here; the sleep below proves they
        # grow while the consumers sit idle.
        check("XINFO CONSUMERS setup 1", c.cmd("XADD", "xic", "1000-1", "a", "1"), "1000-1")
        check("XINFO CONSUMERS setup 2", c.cmd("XADD", "xic", "1000-2", "a", "2"), "1000-2")
        check("XINFO CONSUMERS setup 3", c.cmd("XADD", "xic", "1000-3", "a", "3"), "1000-3")
        check("XINFO CONSUMERS group", c.cmd("XGROUP", "CREATE", "xic", "gic", "0"), "OK")
        check("XINFO CONSUMERS c1 precreate", c.cmd("XGROUP", "CREATECONSUMER", "xic", "gic", "c1"), 1)
        check("XINFO CONSUMERS c2 precreate", c.cmd("XGROUP", "CREATECONSUMER", "xic", "gic", "c2"), 1)
        check("XINFO CONSUMERS read c1",
              c.cmd("XREADGROUP", "GROUP", "gic", "c1", "STREAMS", "xic", ">"),
              [["xic", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]], ["1000-3", ["a", "3"]]]]])
        # c1 holds all 3 pending, c2 was created but never read, so
        # it holds none.
        def xinfo_norm(reply):
            if not isinstance(reply, list):
                return reply
            out = []
            for row in reply:
                if not isinstance(row, list) or len(row) != 8:
                    return reply
                d = dict(zip(row[::2], row[1::2]))
                if not (isinstance(d.get("idle"), int) and
                        isinstance(d.get("inactive"), int)):
                    return reply
                if (d["idle"] < 0 or d["inactive"] < 0 or
                        d["idle"] > 60000 or d["inactive"] > 60000):
                    return reply
                out.append(["name", d["name"], "pending", d["pending"],
                            "idle", 0, "inactive", 0])
            return out
        check("XINFO CONSUMERS",
              xinfo_norm(c.cmd("XINFO", "CONSUMERS", "xic", "gic")),
              [["name", "c1", "pending", 3, "idle", 0, "inactive", 0],
               ["name", "c2", "pending", 0, "idle", 0, "inactive", 0]])
        # Both times grow while the consumers sit idle: 120 ms
        # after c1's read, every idle and inactive is past 100.
        time.sleep(0.12)
        info = c.cmd("XINFO", "CONSUMERS", "xic", "gic")
        check("XINFO CONSUMERS idle grows",
              isinstance(info, list) and len(info) == 2 and all(
                  isinstance(row, list) and len(row) == 8 and
                  isinstance(row[5], int) and isinstance(row[7], int) and
                  row[5] >= 100 and row[7] >= 100 for row in info),
              True)
        # A claim moves a pending entry to the claiming consumer,
        # and an ack drops it — XINFO tracks both.
        check("XINFO CONSUMERS claim",
              c.cmd("XCLAIM", "xic", "gic", "c2", "0", "1000-1"),
              [["1000-1", ["a", "1"]]])
        check("XINFO CONSUMERS after claim",
              xinfo_norm(c.cmd("XINFO", "CONSUMERS", "xic", "gic")),
              [["name", "c1", "pending", 2, "idle", 0, "inactive", 0],
               ["name", "c2", "pending", 1, "idle", 0, "inactive", 0]])
        check("XINFO CONSUMERS ack", c.cmd("XACK", "xic", "gic", "1000-1", "1000-2", "1000-3"), 3)
        check("XINFO CONSUMERS after ack",
              xinfo_norm(c.cmd("XINFO", "CONSUMERS", "xic", "gic")),
              [["name", "c1", "pending", 0, "idle", 0, "inactive", 0],
               ["name", "c2", "pending", 0, "idle", 0, "inactive", 0]])
        check("XINFO CONSUMERS missing key",
              c.cmd("XINFO", "CONSUMERS", "nope", "gic"),
              ("error", "ERR NOGROUP No such key 'nope' or consumer group 'gic'"))
        check("XINFO CONSUMERS missing group",
              c.cmd("XINFO", "CONSUMERS", "xic", "nogrp"),
              ("error", "ERR NOGROUP No such key 'xic' or consumer group 'nogrp'"))
        check("XINFO CONSUMERS wrongtype",
              c.cmd("XINFO", "CONSUMERS", "after", "gic"), wrongtype)
        check("XINFO CONSUMERS wrong args",
              c.cmd("XINFO", "CONSUMERS", "xic"),
              ("error", "ERR wrong number of arguments for 'xinfo' command"))
        # XINFO STREAM and XINFO GROUPS: the stream at a glance and
        # one entry per group. entries-read counts only `>` reads
        # (a pending re-read does not count) and is nil for a group
        # that never read; entries-added counts every entry ever
        # added, including ones a MAXLEN trim took away, and
        # max-deleted-entry-id is the highest ID trimmed.
        check("XINFO STREAM setup 1", c.cmd("XADD", "xis", "1000-1", "a", "1"), "1000-1")
        check("XINFO STREAM setup 2", c.cmd("XADD", "xis", "1000-2", "a", "2"), "1000-2")
        check("XINFO STREAM setup 3", c.cmd("XADD", "xis", "1000-3", "a", "3"), "1000-3")
        check("XINFO STREAM group g1", c.cmd("XGROUP", "CREATE", "xis", "g1", "0"), "OK")
        check("XINFO STREAM group g2", c.cmd("XGROUP", "CREATE", "xis", "g2", "0"), "OK")
        check("XINFO STREAM read g1",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "COUNT", "2", "STREAMS", "xis", ">"),
              [["xis", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]]]]])
        check("XINFO STREAM",
              c.cmd("XINFO", "STREAM", "xis"),
              ["length", 3, "last-generated-id", "1000-3",
               "max-deleted-entry-id", "0-0", "entries-added", 3,
               "groups", 2,
               "first-entry", ["1000-1", ["a", "1"]],
               "last-entry", ["1000-3", ["a", "3"]]])
        check("XINFO GROUPS",
              c.cmd("XINFO", "GROUPS", "xis"),
              [["name", "g1", "consumers", 1, "pending", 2,
                "last-delivered-id", "1000-2", "entries-read", 2],
               ["name", "g2", "consumers", 0, "pending", 0,
                "last-delivered-id", "0-0", "entries-read", None]])
        # A pending re-read delivers the same entries again but
        # does not count towards entries-read.
        check("XINFO GROUPS pending re-read",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "xis", "0"),
              [["xis", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]]]]])
        check("XINFO GROUPS entries-read unchanged",
              c.cmd("XINFO", "GROUPS", "xis")[0][9], 2)
        # A MAXLEN trim takes the oldest entries away: the length
        # drops, entries-added stays, and the highest trimmed ID
        # becomes the max-deleted-entry-id.
        check("XINFO STREAM trim add", c.cmd("XADD", "xis", "MAXLEN", "2", "1000-4", "a", "4"), "1000-4")
        check("XINFO STREAM after trim",
              c.cmd("XINFO", "STREAM", "xis"),
              ["length", 2, "last-generated-id", "1000-4",
               "max-deleted-entry-id", "1000-2", "entries-added", 4,
               "groups", 2,
               "first-entry", ["1000-3", ["a", "3"]],
               "last-entry", ["1000-4", ["a", "4"]]])
        check("XINFO STREAM missing key",
              c.cmd("XINFO", "STREAM", "nope"),
              ("error", "ERR no such key 'nope'"))
        check("XINFO STREAM wrongtype",
              c.cmd("XINFO", "STREAM", "after"), wrongtype)
        check("XINFO GROUPS missing key", c.cmd("XINFO", "GROUPS", "nope"), [])
        check("XINFO GROUPS no groups setup", c.cmd("XADD", "xisng", "1000-1", "a", "1"), "1000-1")
        check("XINFO GROUPS no groups", c.cmd("XINFO", "GROUPS", "xisng"), [])
        check("XINFO GROUPS wrongtype",
              c.cmd("XINFO", "GROUPS", "after"), wrongtype)
        check("XINFO HELP",
              c.cmd("XINFO", "HELP"),
              ["XINFO <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
               "CONSUMERS <key> <group>", "GROUPS <key>", "STREAM <key>", "HELP"])
        check("XINFO unknown subcommand",
              c.cmd("XINFO", "BOGUS", "xis"),
              ("error", "ERR unknown subcommand 'BOGUS'. Try XINFO HELP."))
        check("XINFO STREAM wrong args",
              c.cmd("XINFO", "STREAM"),
              ("error", "ERR wrong number of arguments for 'xinfo' command"))
        # An empty stream (created by MKSTREAM, nothing added yet)
        # reports nil first and last entries and a 0-0 top ID.
        check("XINFO STREAM empty group", c.cmd("XGROUP", "CREATE", "xisempty", "ge", "0", "MKSTREAM"), "OK")
        check("XINFO STREAM empty",
              c.cmd("XINFO", "STREAM", "xisempty"),
              ["length", 0, "last-generated-id", "0-0",
               "max-deleted-entry-id", "0-0", "entries-added", 0,
               "groups", 1, "first-entry", None, "last-entry", None])
        check("XINFO STREAM cleanup", c.cmd("DEL", "xis", "xisng", "xisempty"), 3)
        check("XINFO CONSUMERS cleanup", c.cmd("DEL", "xic"), 1)
        check("XGROUP bad mkstream", c.cmd("XGROUP", "CREATE", "xg", "g3", "0", "FOO"),
              ("error", "ERR syntax error"))
        check("XREADGROUP new",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "xg", ">"),
              [["xg", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]],
                        ["2000-0", ["a", "3"]]]]])
        check("XREADGROUP new again empty",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "xg", ">"), [])
        check("XREADGROUP dollar group empty",
              c.cmd("XREADGROUP", "GROUP", "g2", "c1", "STREAMS", "xg", ">"), [])
        check("XREADGROUP pending 0",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "xg", "0"),
              [["xg", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]],
                        ["2000-0", ["a", "3"]]]]])
        check("XREADGROUP pending other consumer empty",
              c.cmd("XREADGROUP", "GROUP", "g1", "c2", "STREAMS", "xg", "0"), [])
        check("XREADGROUP pending after id",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "xg", "1000-1"),
              [["xg", [["1000-2", ["a", "2"]], ["2000-0", ["a", "3"]]]]])
        check("XREADGROUP new add", c.cmd("XADD", "xg", "2000-1", "a", "4"), "2000-1")
        check("XREADGROUP new count",
              c.cmd("XREADGROUP", "GROUP", "g2", "c1", "COUNT", "1",
                    "STREAMS", "xg", ">"),
              [["xg", [["2000-1", ["a", "4"]]]]])
        check("XREADGROUP count leaves rest",
              c.cmd("XREADGROUP", "GROUP", "g2", "c1", "STREAMS", "xg", ">"), [])
        check("XREADGROUP multi-stream",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS",
                    "xg", "xgm", ">", ">"),
              [["xg", [["2000-1", ["a", "4"]]]]])
        check("XACK one", c.cmd("XACK", "xg", "g1", "1000-1"), 1)
        check("XACK again", c.cmd("XACK", "xg", "g1", "1000-1"), 0)
        check("XACK multi", c.cmd("XACK", "xg", "g1", "1000-2", "2000-0"), 2)
        check("XREADGROUP pending after ack",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "xg", "0"),
              [["xg", [["2000-1", ["a", "4"]]]]])
        check("XREADGROUP nogroup",
              c.cmd("XREADGROUP", "GROUP", "zz", "c1", "STREAMS", "xg", ">"),
              ("error", "ERR NOGROUP No such key 'xg' or consumer group 'zz'"))
        check("XREADGROUP missing key",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "nope", ">"),
              ("error", "ERR NOGROUP No such key 'nope' or consumer group 'g1'"))
        check("XREADGROUP wrongtype",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "after", ">"),
              wrongtype)
        check("XREADGROUP dollar",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "xg", "$"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XREADGROUP bad id",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "xg", "abc"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        # XREADGROUP BLOCK: data already there answers at once, a
        # timeout answers nil, an XADD from another client wakes a
        # blocked reader (BLOCK 0 too), a disconnect while parked
        # does not wedge the server, and BLOCK is refused inside
        # MULTI while a plain XREADGROUP queues and runs at EXEC.
        # A fresh stream and group, so the wake-ups do not disturb
        # the xg state the checks below rely on.
        check("XREADGROUP block setup", c.cmd("XADD", "xgb", "1000-1", "f", "v"), "1000-1")
        check("XREADGROUP block group",
              c.cmd("XGROUP", "CREATE", "xgb", "gb", "0"), "OK")
        check("XREADGROUP block drain",
              c.cmd("XREADGROUP", "GROUP", "gb", "c1", "STREAMS", "xgb", ">"),
              [["xgb", [["1000-1", ["f", "v"]]]]])
        check("XREADGROUP block add", c.cmd("XADD", "xgb", "1000-2", "f", "w"), "1000-2")
        check("XREADGROUP block data ready",
              c.cmd("XREADGROUP", "GROUP", "gb", "c1", "BLOCK", "5000",
                    "STREAMS", "xgb", ">"),
              [["xgb", [["1000-2", ["f", "w"]]]]])
        t0 = time.time()
        check("XREADGROUP block timeout",
              c.cmd("XREADGROUP", "GROUP", "gb", "c1", "BLOCK", "300",
                    "STREAMS", "xgb", ">"), None)
        check("XREADGROUP block timeout took ~300ms", 0.25 <= time.time() - t0 < 5, True)
        cg = Client(PORT)
        wake = {}
        def blocked_group_read():
            wake["r"] = cg.cmd("XREADGROUP", "GROUP", "gb", "c1", "BLOCK",
                               "5000", "STREAMS", "xgb", ">")
        bt = threading.Thread(target=blocked_group_read)
        bt.start()
        time.sleep(0.3)
        check("XREADGROUP block wake add", c.cmd("XADD", "xgb", "1000-3", "f", "x"), "1000-3")
        bt.join(timeout=6)
        check("XREADGROUP block woken", bt.is_alive(), False)
        check("XREADGROUP block wake result", wake.get("r"),
              [["xgb", [["1000-3", ["f", "x"]]]]])
        check("XREADGROUP blocked client alive", cg.cmd("PING"), "PONG")
        # The woken read delivered, so the entry is pending for c1.
        check("XREADGROUP block wake pending",
              c.cmd("XPENDING", "xgb", "gb"),
              [3, "1000-1", "1000-3", [["c1", 3]]])
        wake0 = {}
        def blocked_group_read0():
            wake0["r"] = cg.cmd("XREADGROUP", "GROUP", "gb", "c1", "BLOCK",
                                "0", "STREAMS", "xgb", ">")
        bt0 = threading.Thread(target=blocked_group_read0)
        bt0.start()
        time.sleep(0.3)
        check("XREADGROUP block 0 wake add", c.cmd("XADD", "xgb", "1000-4", "f", "y"), "1000-4")
        bt0.join(timeout=6)
        check("XREADGROUP block 0 woken", bt0.is_alive(), False)
        check("XREADGROUP block 0 wake result", wake0.get("r"),
              [["xgb", [["1000-4", ["f", "y"]]]]])
        cg.close()
        # A client that disconnects while parked on BLOCK 0 does not
        # wedge the server: the parked request is dropped with it.
        raw = socket.create_connection(("127.0.0.1", PORT), timeout=5)
        raw.sendall(b"*9\r\n$10\r\nXREADGROUP\r\n$5\r\nGROUP\r\n$2\r\ngb\r\n$2\r\nc1\r\n$5\r\nBLOCK\r\n$1\r\n0\r\n$7\r\nSTREAMS\r\n$3\r\nxgb\r\n$1\r\n>\r\n")
        time.sleep(0.3)
        raw.close()
        time.sleep(0.3)
        check("server alive after group blocked disconnect", c.cmd("PING"), "PONG")
        check("server process alive after group blocked disconnect", proc.poll() is None, True)
        # BLOCK is refused inside MULTI; a plain XREADGROUP queues
        # and runs at EXEC.
        check("MULTI xreadgroup", c.cmd("MULTI"), "OK")
        check("MULTI xreadgroup block",
              c.cmd("XREADGROUP", "GROUP", "gb", "c1", "BLOCK", "100",
                    "STREAMS", "xgb", ">"),
              ("error", "ERR BLOCK is not allowed in MULTI/EXEC"))
        check("MULTI xreadgroup queued",
              c.cmd("XREADGROUP", "GROUP", "gb", "c1", "STREAMS", "xgb", ">"),
              "QUEUED")
        check("EXEC xreadgroup", c.cmd("EXEC"), [[]])
        check("XREADGROUP block cleanup", c.cmd("DEL", "xgb"), 1)
        check("XREADGROUP bad count",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "COUNT", "0",
                    "STREAMS", "xg", ">"),
              ("error", "ERR COUNT must be a positive integer"))
        check("XREADGROUP unbalanced",
              c.cmd("XREADGROUP", "GROUP", "g1", "c1", "STREAMS", "xg", "xgm", ">"),
              ("error", "ERR Unbalanced XREADGROUP list of streams: for each stream key an ID must be specified."))
        check("XACK nogroup", c.cmd("XACK", "xg", "zz", "1000-1"),
              ("error", "ERR NOGROUP No such key 'xg' or consumer group 'zz'"))
        check("XACK missing key", c.cmd("XACK", "nope", "g1", "1000-1"),
              ("error", "ERR NOGROUP No such key 'nope' or consumer group 'g1'"))
        check("XACK bad id", c.cmd("XACK", "xg", "g1", "abc"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        # XPENDING: the summary and the extended per-entry form.
        # At this point g1 has one pending entry (2000-1, delivered
        # once to c1) and so does g2; the idle time is
        # timing-dependent, so the extended reply is checked field
        # by field instead of by exact equality.
        check("XPENDING summary", c.cmd("XPENDING", "xg", "g1"),
              [1, "2000-1", "2000-1", [["c1", 1]]])
        check("XPENDING summary other group", c.cmd("XPENDING", "xg", "g2"),
              [1, "2000-1", "2000-1", [["c1", 1]]])
        pend = c.cmd("XPENDING", "xg", "g1", "-", "+", "10")
        check("XPENDING extended one entry", len(pend), 1)
        check("XPENDING extended id", pend[0][0], "2000-1")
        check("XPENDING extended consumer", pend[0][1], "c1")
        check("XPENDING extended idle non-negative",
              isinstance(pend[0][2], int) and pend[0][2] >= 0, True)
        check("XPENDING extended deliveries", pend[0][3], 1)
        check("XPENDING extended count limit",
              len(c.cmd("XPENDING", "xg", "g1", "-", "+", "1")), 1)
        check("XPENDING extended range empty",
              c.cmd("XPENDING", "xg", "g1", "1000-0", "1000-9", "10"), [])
        check("XPENDING extended this consumer",
              len(c.cmd("XPENDING", "xg", "g1", "-", "+", "10", "c1")), 1)
        check("XPENDING extended other consumer",
              c.cmd("XPENDING", "xg", "g1", "-", "+", "10", "c2"), [])
        check("XPENDING empty group create",
              c.cmd("XGROUP", "CREATE", "xg", "g3", "$"), "OK")
        check("XPENDING empty summary", c.cmd("XPENDING", "xg", "g3"),
              [0, None, None, []])
        check("XPENDING empty extended",
              c.cmd("XPENDING", "xg", "g3", "-", "+", "10"), [])
        check("XPENDING nogroup", c.cmd("XPENDING", "xg", "zz"),
              ("error", "ERR NOGROUP No such key 'xg' or consumer group 'zz'"))
        check("XPENDING missing key", c.cmd("XPENDING", "nope", "g1"),
              ("error", "ERR NOGROUP No such key 'nope' or consumer group 'g1'"))
        check("XPENDING wrongtype", c.cmd("XPENDING", "after", "g1"),
              wrongtype)
        check("XPENDING bad id", c.cmd("XPENDING", "xg", "g1", "abc", "+", "10"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XPENDING bad count", c.cmd("XPENDING", "xg", "g1", "-", "+", "0"),
              ("error", "ERR COUNT must be a positive integer"))
        check("XPENDING wrong args", c.cmd("XPENDING", "xg"),
              ("error", "ERR wrong number of arguments for 'xpending' command"))
        # XCLAIM: take over a pending entry for another consumer.
        # g1 still has one pending entry (2000-1, delivered once to
        # c1); a min-idle-time it has not reached yet claims nothing,
        # 0 claims it at once, and the delivery count bumps each
        # time it changes hands.
        check("XCLAIM too idle", c.cmd("XCLAIM", "xg", "g1", "c2", "60000", "2000-1"), [])
        check("XCLAIM basic", c.cmd("XCLAIM", "xg", "g1", "c2", "0", "2000-1"),
              [["2000-1", ["a", "4"]]])
        check("XPENDING after claim", c.cmd("XPENDING", "xg", "g1"),
              [1, "2000-1", "2000-1", [["c2", 1]]])
        pend = c.cmd("XPENDING", "xg", "g1", "-", "+", "10")
        check("XCLAIM deliveries bumped", pend[0][3], 2)
        check("XCLAIM new consumer", pend[0][1], "c2")
        check("XCLAIM justid", c.cmd("XCLAIM", "xg", "g1", "c3", "0", "2000-1", "JUSTID"),
              ["2000-1"])
        pend = c.cmd("XPENDING", "xg", "g1", "-", "+", "10")
        check("XCLAIM justid deliveries", pend[0][3], 3)
        check("XCLAIM justid consumer", pend[0][1], "c3")
        check("XCLAIM retrycount",
              c.cmd("XCLAIM", "xg", "g1", "c2", "0", "2000-1", "RETRYCOUNT", "5"),
              [["2000-1", ["a", "4"]]])
        pend = c.cmd("XPENDING", "xg", "g1", "-", "+", "10")
        check("XCLAIM retrycount set", pend[0][3], 5)
        check("XCLAIM idle",
              c.cmd("XCLAIM", "xg", "g1", "c2", "0", "2000-1", "IDLE", "1000"),
              [["2000-1", ["a", "4"]]])
        pend = c.cmd("XPENDING", "xg", "g1", "-", "+", "10")
        check("XCLAIM idle applied", pend[0][2] >= 1000, True)
        check("XCLAIM idle deliveries", pend[0][3], 6)
        check("XCLAIM time",
              c.cmd("XCLAIM", "xg", "g1", "c2", "0", "2000-1", "TIME", "1000"),
              [["2000-1", ["a", "4"]]])
        pend = c.cmd("XPENDING", "xg", "g1", "-", "+", "10")
        check("XCLAIM time applied", pend[0][2] > 1000000, True)
        check("XCLAIM time deliveries", pend[0][3], 7)
        # FORCE claims an entry that is in the stream but not
        # pending (1000-1 was acked earlier); without FORCE it is
        # left alone.
        check("XCLAIM not pending", c.cmd("XCLAIM", "xg", "g1", "c2", "0", "1000-1"), [])
        check("XCLAIM force",
              c.cmd("XCLAIM", "xg", "g1", "c2", "0", "1000-1", "FORCE"),
              [["1000-1", ["a", "1"]]])
        check("XPENDING after force claim", c.cmd("XPENDING", "xg", "g1"),
              [2, "1000-1", "2000-1", [["c2", 2]]])
        check("XCLAIM missing id", c.cmd("XCLAIM", "xg", "g1", "c2", "0", "9999-0"), [])
        check("XCLAIM multi",
              c.cmd("XCLAIM", "xg", "g1", "c2", "0", "1000-1", "2000-1", "9999-0"),
              [["1000-1", ["a", "1"]], ["2000-1", ["a", "4"]]])
        check("XCLAIM dup id once",
              c.cmd("XCLAIM", "xg", "g1", "c2", "0", "2000-1", "2000-1"),
              [["2000-1", ["a", "4"]]])
        check("XCLAIM nogroup", c.cmd("XCLAIM", "xg", "zz", "c2", "0", "2000-1"),
              ("error", "ERR NOGROUP No such key 'xg' or consumer group 'zz'"))
        check("XCLAIM missing key", c.cmd("XCLAIM", "nope", "g1", "c2", "0", "2000-1"),
              ("error", "ERR NOGROUP No such key 'nope' or consumer group 'g1'"))
        check("XCLAIM wrongtype", c.cmd("XCLAIM", "after", "g1", "c2", "0", "2000-1"),
              wrongtype)
        check("XCLAIM bad id", c.cmd("XCLAIM", "xg", "g1", "c2", "0", "abc"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XCLAIM no ids", c.cmd("XCLAIM", "xg", "g1", "c2", "0", "FORCE"),
              ("error", "ERR wrong number of arguments for 'xclaim' command"))
        check("XCLAIM few args", c.cmd("XCLAIM", "xg", "g1", "c2"),
              ("error", "ERR wrong number of arguments for 'xclaim' command"))
        check("XCLAIM bad min idle", c.cmd("XCLAIM", "xg", "g1", "c2", "-1", "2000-1"),
              ("error", "ERR Invalid min-idle-time"))
        check("XCLAIM idle and time",
              c.cmd("XCLAIM", "xg", "g1", "c2", "0", "2000-1", "IDLE", "10", "TIME", "20"),
              ("error", "ERR IDLE and TIME cannot be used at the same time"))
        check("XCLAIM bad retrycount",
              c.cmd("XCLAIM", "xg", "g1", "c2", "0", "2000-1", "RETRYCOUNT", "-1"),
              ("error", "ERR syntax error"))
        check("XCLAIM bad option",
              c.cmd("XCLAIM", "xg", "g1", "c2", "0", "2000-1", "FORCE", "FOO"),
              ("error", "ERR syntax error"))
        # XDEL: delete entries by ID, answering how many went.
        check("XDEL setup 1", c.cmd("XADD", "xdel", "1000-1", "a", "1"), "1000-1")
        check("XDEL setup 2", c.cmd("XADD", "xdel", "1000-2", "a", "2"), "1000-2")
        check("XDEL setup 3", c.cmd("XADD", "xdel", "2000-1", "a", "3"), "2000-1")
        check("XDEL one", c.cmd("XDEL", "xdel", "1000-2"), 1)
        check("XDEL len after", c.cmd("XLEN", "xdel"), 2)
        check("XDEL range after", c.cmd("XRANGE", "xdel", "-", "+"),
              [["1000-1", ["a", "1"]], ["2000-1", ["a", "3"]]])
        check("XDEL missing id", c.cmd("XDEL", "xdel", "9999-0"), 0)
        check("XDEL multi", c.cmd("XDEL", "xdel", "1000-1", "2000-1", "9999-0"), 2)
        check("XDEL emptied len", c.cmd("XLEN", "xdel"), 0)
        # Deleting the last entry leaves the key behind, as in
        # Redis: the top ID survives, so the next XADD keeps
        # sequencing from it.
        check("XDEL emptied key survives", c.cmd("EXISTS", "xdel"), 1)
        check("XDEL re-add after empty", c.cmd("XADD", "xdel", "2000-2", "a", "4"), "2000-2")
        check("XDEL dup id once", c.cmd("XDEL", "xdel", "2000-2", "2000-2"), 1)
        check("XDEL dash is no-op", c.cmd("XDEL", "xdel", "-"), 0)
        check("XDEL plus is no-op", c.cmd("XDEL", "xdel", "+"), 0)
        check("XDEL bare ms add", c.cmd("XADD", "xdel", "3000-0", "a", "5"), "3000-0")
        check("XDEL bare ms deletes", c.cmd("XDEL", "xdel", "3000"), 1)
        check("XDEL max deleted",
              c.cmd("XINFO", "STREAM", "xdel")[5], "3000-0")
        check("XDEL bad id", c.cmd("XDEL", "xdel", "abc"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XDEL gt is error", c.cmd("XDEL", "xdel", ">"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XDEL missing key", c.cmd("XDEL", "nope", "1000-1"), 0)
        check("XDEL wrongtype", c.cmd("XDEL", "after", "1000-1"), wrongtype)
        check("XDEL no ids", c.cmd("XDEL", "xdel"),
              ("error", "ERR wrong number of arguments for 'xdel' command"))
        # XAUTOCLAIM: sweep a group's PEL, claiming entries idle
        # longer than min-idle-time for another consumer.
        check("XAUTOCLAIM setup 1", c.cmd("XADD", "xac", "1000-1", "a", "1"), "1000-1")
        check("XAUTOCLAIM setup 2", c.cmd("XADD", "xac", "1000-2", "a", "2"), "1000-2")
        check("XAUTOCLAIM setup 3", c.cmd("XADD", "xac", "2000-1", "a", "3"), "2000-1")
        check("XAUTOCLAIM group", c.cmd("XGROUP", "CREATE", "xac", "g", "0"), "OK")
        check("XAUTOCLAIM read",
              c.cmd("XREADGROUP", "GROUP", "g", "c1", "STREAMS", "xac", ">"),
              [["xac", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]], ["2000-1", ["a", "3"]]]]])
        # Nothing is idle yet under a huge min-idle-time: the sweep
        # walks the whole PEL and answers 0-0 with nothing claimed.
        check("XAUTOCLAIM too idle",
              c.cmd("XAUTOCLAIM", "xac", "g", "c2", "60000", "0-0"),
              ["0-0", [], []])
        # min-idle-time 0 claims everything delivered before this
        # call — the sleep makes the idle time strictly longer
        # than 0, which is what XAUTOCLAIM requires.
        time.sleep(0.05)
        check("XAUTOCLAIM basic",
              c.cmd("XAUTOCLAIM", "xac", "g", "c2", "0", "0-0"),
              ["0-0", [["1000-1", ["a", "1"]], ["1000-2", ["a", "2"]], ["2000-1", ["a", "3"]]], []])
        check("XAUTOCLAIM pending moved", c.cmd("XPENDING", "xac", "g"),
              [3, "1000-1", "2000-1", [["c2", 3]]])
        pend = c.cmd("XPENDING", "xac", "g", "-", "+", "10")
        check("XAUTOCLAIM deliveries bumped", pend[0][3], 2)
        # COUNT limits the claims per call, and the cursor resumes
        # the sweep where it stopped.
        time.sleep(0.05)
        check("XAUTOCLAIM count 1",
              c.cmd("XAUTOCLAIM", "xac", "g", "c3", "0", "0-0", "COUNT", "1"),
              ["1000-2", [["1000-1", ["a", "1"]]], []])
        check("XAUTOCLAIM resume",
              c.cmd("XAUTOCLAIM", "xac", "g", "c3", "0", "1000-2", "COUNT", "1"),
              ["2000-1", [["1000-2", ["a", "2"]]], []])
        check("XAUTOCLAIM resume end",
              c.cmd("XAUTOCLAIM", "xac", "g", "c3", "0", "2000-1", "COUNT", "1"),
              ["0-0", [["2000-1", ["a", "3"]]], []])
        # JUSTID answers only the IDs and leaves the delivery
        # counts alone, as in Redis.
        time.sleep(0.05)
        check("XAUTOCLAIM justid",
              c.cmd("XAUTOCLAIM", "xac", "g", "c4", "0", "0-0", "COUNT", "1", "JUSTID"),
              ["1000-2", ["1000-1"], []])
        pend = c.cmd("XPENDING", "xac", "g", "-", "+", "10")
        check("XAUTOCLAIM justid consumer", pend[0][1], "c4")
        check("XAUTOCLAIM justid no bump", pend[0][3], 3)
        # An entry XDELed while pending is reported as deleted by
        # the next sweep, and dropped from the PEL.
        check("XAUTOCLAIM del xdel", c.cmd("XDEL", "xac", "1000-2"), 1)
        time.sleep(0.05)
        check("XAUTOCLAIM deleted",
              c.cmd("XAUTOCLAIM", "xac", "g", "c5", "0", "0-0"),
              ["0-0", [["1000-1", ["a", "1"]], ["2000-1", ["a", "3"]]], ["1000-2"]])
        check("XAUTOCLAIM pending after delete", c.cmd("XPENDING", "xac", "g")[0], 2)
        check("XAUTOCLAIM nogroup", c.cmd("XAUTOCLAIM", "xac", "zz", "c2", "0", "0-0"),
              ("error", "ERR NOGROUP No such key 'xac' or consumer group 'zz'"))
        check("XAUTOCLAIM missing key", c.cmd("XAUTOCLAIM", "nope", "g", "c2", "0", "0-0"),
              ("error", "ERR NOGROUP No such key 'nope' or consumer group 'g'"))
        check("XAUTOCLAIM wrongtype", c.cmd("XAUTOCLAIM", "after", "g", "c2", "0", "0-0"),
              wrongtype)
        check("XAUTOCLAIM bad id", c.cmd("XAUTOCLAIM", "xac", "g", "c2", "0", "abc"),
              ("error", "ERR Invalid stream ID specified as stream command argument"))
        check("XAUTOCLAIM bad min idle", c.cmd("XAUTOCLAIM", "xac", "g", "c2", "-1", "0-0"),
              ("error", "ERR Invalid min-idle-time"))
        check("XAUTOCLAIM bad count",
              c.cmd("XAUTOCLAIM", "xac", "g", "c2", "0", "0-0", "COUNT", "0"),
              ("error", "ERR COUNT must be a positive integer"))
        check("XAUTOCLAIM bad option", c.cmd("XAUTOCLAIM", "xac", "g", "c2", "0", "0-0", "FOO"),
              ("error", "ERR syntax error"))
        check("XAUTOCLAIM few args", c.cmd("XAUTOCLAIM", "xac", "g", "c2"),
              ("error", "ERR wrong number of arguments for 'xautoclaim' command"))
        check("COMMAND lists XGROUP XREADGROUP XACK XPENDING",
              "XGROUP" in c.cmd("COMMAND") and "XREADGROUP" in c.cmd("COMMAND")
              and "XACK" in c.cmd("COMMAND") and "XPENDING" in c.cmd("COMMAND")
              and "XDEL" in c.cmd("COMMAND") and "XAUTOCLAIM" in c.cmd("COMMAND"), True)
        check("XGROUP cleanup", c.cmd("DEL", "xg", "xgm", "xgs", "xswatchkey", "xdel", "xac"), 6)
        # Sorted sets: add/update, scores, wrong type, TTL, AOF
        # persistence. Members are ordered by (score, member); range
        # commands are not implemented yet.
        check("ZADD", c.cmd("ZADD", "myzset", "1.5", "a", "2", "b", "0.5", "c"), 3)
        check("ZADD update score", c.cmd("ZADD", "myzset", "3", "a"), 0)
        check("ZADD same score", c.cmd("ZADD", "myzset", "3", "a"), 0)
        check("ZADD dup member one call", c.cmd("ZADD", "myzset", "4", "b", "5", "b"), 0)
        check("ZCARD", c.cmd("ZCARD", "myzset"), 3)
        check("ZCARD missing", c.cmd("ZCARD", "ghostzset"), 0)
        check("ZSCORE updated", c.cmd("ZSCORE", "myzset", "a"), "3")
        check("ZSCORE float", c.cmd("ZSCORE", "myzset", "b"), "5")
        check("ZSCORE low", c.cmd("ZSCORE", "myzset", "c"), "0.5")
        check("ZSCORE missing member", c.cmd("ZSCORE", "myzset", "ghost"), None)
        check("ZSCORE missing key", c.cmd("ZSCORE", "ghostzset", "a"), None)
        check("ZADD bad score", c.cmd("ZADD", "myzset", "nan", "x"),
              ("error", "ERR value is not a valid float"))
        check("ZADD bad score second pair", c.cmd("ZADD", "myzset", "1", "ok", "xx", "x"),
              ("error", "ERR value is not a valid float"))
        check("ZSCORE unchanged after bad ZADD", c.cmd("ZSCORE", "myzset", "ok"), None)
        check("ZADD wrong args", c.cmd("ZADD", "myzset", "1"),
              ("error", "ERR wrong number of arguments for 'zadd' command"))
        check("ZADD wrongtype", c.cmd("ZADD", "after", "1", "x"), wrongtype)
        check("ZSCORE wrongtype", c.cmd("ZSCORE", "after", "x"), wrongtype)
        check("ZCARD wrongtype", c.cmd("ZCARD", "after"), wrongtype)
        check("GET zset wrongtype", c.cmd("GET", "myzset"), wrongtype)
        check("SADD zset wrongtype", c.cmd("SADD", "myzset", "x"), wrongtype)
        check("HSET zset wrongtype", c.cmd("HSET", "myzset", "f", "v"), wrongtype)
        check("ZADD ttl zset", c.cmd("ZADD", "blinkzset", "1", "a"), 1)
        check("PEXPIRE zset", c.cmd("PEXPIRE", "blinkzset", "50"), 1)
        time.sleep(0.1)
        check("ZCARD expired zset", c.cmd("ZCARD", "blinkzset"), 0)
        check("ZSCORE expired zset", c.cmd("ZSCORE", "blinkzset", "a"), None)
        check("ZADD persist zset", c.cmd("ZADD", "pzset", "1.5", "x", "2.25", "y", "10", "z"), 3)
        # ZADD options: NX/XX/GT/LT/CH/INCR, on a fresh key so the
        # range checks below keep seeing myzset as they expect.
        check("ZADD NX new", c.cmd("ZADD", "optzset", "NX", "1", "a", "2", "b"), 2)
        check("ZADD NX lowercase", c.cmd("ZADD", "optzset", "nx", "1", "low"), 1)
        check("ZADD NX skips existing", c.cmd("ZADD", "optzset", "NX", "9", "a", "3", "c"), 1)
        check("ZSCORE after NX skip", c.cmd("ZSCORE", "optzset", "a"), "1")
        check("ZADD XX updates only", c.cmd("ZADD", "optzset", "XX", "5", "a", "9", "d"), 0)
        check("ZSCORE after XX update", c.cmd("ZSCORE", "optzset", "a"), "5")
        check("ZSCORE after XX skip", c.cmd("ZSCORE", "optzset", "d"), None)
        check("ZADD XX missing member", c.cmd("ZADD", "optzset", "XX", "7", "ghost"), 0)
        check("ZADD GT rejects lower", c.cmd("ZADD", "optzset", "GT", "4", "a"), 0)
        check("ZSCORE after GT reject", c.cmd("ZSCORE", "optzset", "a"), "5")
        check("ZADD GT accepts higher", c.cmd("ZADD", "optzset", "GT", "6", "a"), 0)
        check("ZSCORE after GT accept", c.cmd("ZSCORE", "optzset", "a"), "6")
        check("ZADD GT adds new", c.cmd("ZADD", "optzset", "GT", "10", "new"), 1)
        check("ZADD LT rejects higher", c.cmd("ZADD", "optzset", "LT", "100", "a"), 0)
        check("ZSCORE after LT reject", c.cmd("ZSCORE", "optzset", "a"), "6")
        check("ZADD LT accepts lower", c.cmd("ZADD", "optzset", "LT", "2", "a"), 0)
        check("ZSCORE after LT accept", c.cmd("ZSCORE", "optzset", "a"), "2")
        check("ZADD LT adds new", c.cmd("ZADD", "optzset", "LT", "0", "new2"), 1)
        check("ZADD XX GT combined", c.cmd("ZADD", "optzset", "XX", "GT", "9", "a"), 0)
        check("ZSCORE after XX GT", c.cmd("ZSCORE", "optzset", "a"), "9")
        check("ZADD XX GT rejects lower", c.cmd("ZADD", "optzset", "XX", "GT", "1", "a"), 0)
        check("ZSCORE after XX GT reject", c.cmd("ZSCORE", "optzset", "a"), "9")
        check("ZADD CH counts updates", c.cmd("ZADD", "optzset", "CH", "9", "a", "3", "b"), 1)
        check("ZADD CH counts adds", c.cmd("ZADD", "optzset", "CH", "7", "e", "8", "f"), 2)
        check("ZADD CH NX skips", c.cmd("ZADD", "optzset", "CH", "NX", "99", "a"), 0)
        check("ZADD INCR existing", c.cmd("ZADD", "optzset", "INCR", "1.5", "a"), "10.5")
        check("ZADD INCR new member", c.cmd("ZADD", "optzset", "INCR", "2", "g"), "2")
        check("ZADD INCR NX blocked", c.cmd("ZADD", "optzset", "NX", "INCR", "10", "a"), None)
        check("ZSCORE after INCR NX block", c.cmd("ZSCORE", "optzset", "a"), "10.5")
        check("ZADD INCR XX missing", c.cmd("ZADD", "optzset", "XX", "INCR", "10", "ghost2"), None)
        check("ZSCORE after INCR XX miss", c.cmd("ZSCORE", "optzset", "ghost2"), None)
        check("ZADD INCR XX updates", c.cmd("ZADD", "optzset", "XX", "INCR", "1", "a"), "11.5")
        check("ZADD INCR GT accepts", c.cmd("ZADD", "optzset", "GT", "INCR", "1", "a"), "12.5")
        check("ZADD INCR GT rejects", c.cmd("ZADD", "optzset", "GT", "INCR", "-10", "a"), None)
        check("ZSCORE after INCR GT reject", c.cmd("ZSCORE", "optzset", "a"), "12.5")
        check("ZADD INCR LT accepts", c.cmd("ZADD", "optzset", "LT", "INCR", "-1", "a"), "11.5")
        check("ZADD INCR zero noop", c.cmd("ZADD", "optzset", "INCR", "0", "a"), "11.5")
        check("ZADD INCR inf member", c.cmd("ZADD", "optzset", "inf", "h"), 1)
        check("ZADD INCR NaN result", c.cmd("ZADD", "optzset", "INCR", "-inf", "h"),
              ("error", "ERR resulting score is not a number (NaN)"))
        check("ZSCORE after INCR NaN", c.cmd("ZSCORE", "optzset", "h"), "inf")
        check("ZADD INCR multi pair", c.cmd("ZADD", "optzset", "INCR", "1", "a", "2", "b"),
              ("error", "ERR INCR option supports a single increment-element pair"))
        check("ZADD NX XX conflict", c.cmd("ZADD", "optzset", "NX", "XX", "1", "a"),
              ("error", "ERR XX and NX options at the same time are not compatible"))
        check("ZADD GT LT conflict", c.cmd("ZADD", "optzset", "GT", "LT", "1", "a"),
              ("error", "ERR GT, LT, and/or NX options at the same time are not compatible"))
        check("ZADD NX GT conflict", c.cmd("ZADD", "optzset", "NX", "GT", "1", "a"),
              ("error", "ERR GT, LT, and/or NX options at the same time are not compatible"))
        check("ZADD option after pair", c.cmd("ZADD", "optzset", "1", "x", "NX"),
              ("error", "ERR wrong number of arguments for 'zadd' command"))
        check("ZADD options wrongtype", c.cmd("ZADD", "after", "NX", "1", "x"), wrongtype)
        check("ZADD options cleanup", c.cmd("DEL", "optzset"), 1)
        # A ZADD with more than 1024 arguments used to kill the
        # connection: the RESP parser capped the argument count at
        # 1024, so a ZADD of 1001 members (2004 args) was a protocol
        # error and the server closed the connection with no reply.
        # A throwaway client keeps a regression here from taking the
        # main client down with it.
        big = Client(PORT)
        try:
            pairs = [x for i in range(1001) for x in (str(i), f"m{i}")]
            check("ZADD 1001 members", big.cmd("ZADD", "manyargszset", *pairs), 1001)
            check("ZCARD 1001 members", big.cmd("ZCARD", "manyargszset"), 1001)
            check("ZSCORE of last big member", big.cmd("ZSCORE", "manyargszset", "m1000"), "1000")
            check("connection alive after big ZADD", big.cmd("PING"), "PONG")
            check("ZADD 1001 members cleanup", big.cmd("DEL", "manyargszset"), 1)
        except EOFError:
            check("ZADD 1001 members (connection closed)", "closed", 1001)
        finally:
            big.close()
        # Sorted-set ranges, rank, removal and increment. myzset holds
        # c=0.5, a=3, b=5 at this point.
        check("ZRANGE all", c.cmd("ZRANGE", "myzset", "0", "-1"), ["c", "a", "b"])
        check("ZRANGE first two", c.cmd("ZRANGE", "myzset", "0", "1"), ["c", "a"])
        check("ZRANGE negative", c.cmd("ZRANGE", "myzset", "-2", "-1"), ["a", "b"])
        check("ZRANGE withscores", c.cmd("ZRANGE", "myzset", "0", "-1", "WITHSCORES"),
              ["c", "0.5", "a", "3", "b", "5"])
        check("ZRANGE empty range", c.cmd("ZRANGE", "myzset", "2", "1"), [])
        check("ZRANGE out of range", c.cmd("ZRANGE", "myzset", "5", "10"), [])
        check("ZRANGE missing", c.cmd("ZRANGE", "ghostzset", "0", "-1"), [])
        check("ZREVRANGE all", c.cmd("ZREVRANGE", "myzset", "0", "-1"), ["b", "a", "c"])
        check("ZREVRANGE withscores", c.cmd("ZREVRANGE", "myzset", "0", "-1", "WITHSCORES"),
              ["b", "5", "a", "3", "c", "0.5"])
        check("ZREVRANGE negative", c.cmd("ZREVRANGE", "myzset", "-2", "-1"), ["a", "c"])
        check("ZRANK lowest", c.cmd("ZRANK", "myzset", "c"), 0)
        check("ZRANK middle", c.cmd("ZRANK", "myzset", "a"), 1)
        check("ZRANK highest", c.cmd("ZRANK", "myzset", "b"), 2)
        check("ZRANK missing member", c.cmd("ZRANK", "myzset", "ghost"), None)
        check("ZRANK missing key", c.cmd("ZRANK", "ghostzset", "a"), None)
        check("ZREVRANK highest", c.cmd("ZREVRANK", "myzset", "b"), 0)
        check("ZREVRANK middle", c.cmd("ZREVRANK", "myzset", "a"), 1)
        check("ZREVRANK lowest", c.cmd("ZREVRANK", "myzset", "c"), 2)
        check("ZREVRANK missing member", c.cmd("ZREVRANK", "myzset", "ghost"), None)
        check("ZREVRANK missing key", c.cmd("ZREVRANK", "ghostzset", "a"), None)
        check("ZINCRBY existing", c.cmd("ZINCRBY", "myzset", "2", "a"), "5")
        check("ZRANGE after tie", c.cmd("ZRANGE", "myzset", "0", "-1"), ["c", "a", "b"])
        check("ZINCRBY new member", c.cmd("ZINCRBY", "myzset", "1.5", "d"), "1.5")
        check("ZCARD after ZINCRBY", c.cmd("ZCARD", "myzset"), 4)
        check("ZINCRBY zero noop", c.cmd("ZINCRBY", "myzset", "0", "a"), "5")
        check("ZINCRBY new key", c.cmd("ZINCRBY", "newzset", "-2.5", "m"), "-2.5")
        check("ZINCRBY bad float", c.cmd("ZINCRBY", "myzset", "xx", "a"),
              ("error", "ERR value is not a valid float"))
        # Ranges by score. myzset holds c=0.5, d=1.5, a=5, b=5 here
        # (a before b on the score tie, member order).
        check("ZRANGEBYSCORE all", c.cmd("ZRANGEBYSCORE", "myzset", "0", "10"),
              ["c", "d", "a", "b"])
        check("ZRANGEBYSCORE slice", c.cmd("ZRANGEBYSCORE", "myzset", "1", "5"),
              ["d", "a", "b"])
        check("ZRANGEBYSCORE excl min", c.cmd("ZRANGEBYSCORE", "myzset", "(1", "5"),
              ["d", "a", "b"])
        check("ZRANGEBYSCORE excl max", c.cmd("ZRANGEBYSCORE", "myzset", "0", "(5"),
              ["c", "d"])
        check("ZRANGEBYSCORE excl both", c.cmd("ZRANGEBYSCORE", "myzset", "(0.5", "(5"),
              ["d"])
        check("ZRANGEBYSCORE infinities", c.cmd("ZRANGEBYSCORE", "myzset", "-inf", "+inf"),
              ["c", "d", "a", "b"])
        check("ZRANGEBYSCORE withscores",
              c.cmd("ZRANGEBYSCORE", "myzset", "-inf", "+inf", "WITHSCORES"),
              ["c", "0.5", "d", "1.5", "a", "5", "b", "5"])
        check("ZRANGEBYSCORE limit", c.cmd("ZRANGEBYSCORE", "myzset", "0", "10",
                                           "LIMIT", "1", "2"), ["d", "a"])
        check("ZRANGEBYSCORE limit all", c.cmd("ZRANGEBYSCORE", "myzset", "0", "10",
                                               "LIMIT", "0", "-1"),
              ["c", "d", "a", "b"])
        check("ZRANGEBYSCORE limit past end", c.cmd("ZRANGEBYSCORE", "myzset", "0", "10",
                                                    "LIMIT", "10", "5"), [])
        check("ZRANGEBYSCORE limit withscores",
              c.cmd("ZRANGEBYSCORE", "myzset", "0", "10", "WITHSCORES", "LIMIT", "2", "1"),
              ["a", "5"])
        check("ZRANGEBYSCORE reversed bounds", c.cmd("ZRANGEBYSCORE", "myzset", "10", "0"), [])
        check("ZRANGEBYSCORE empty slice", c.cmd("ZRANGEBYSCORE", "myzset", "2", "3"), [])
        check("ZRANGEBYSCORE missing", c.cmd("ZRANGEBYSCORE", "ghostzset", "-inf", "+inf"), [])
        check("ZRANGEBYSCORE wrong args", c.cmd("ZRANGEBYSCORE", "myzset", "0"),
              ("error", "ERR wrong number of arguments for 'zrangebyscore' command"))
        check("ZRANGEBYSCORE bad bound", c.cmd("ZRANGEBYSCORE", "myzset", "xx", "10"),
              ("error", "ERR value is not a valid float"))
        check("ZRANGEBYSCORE bad bound paren", c.cmd("ZRANGEBYSCORE", "myzset", "(", "10"),
              ("error", "ERR value is not a valid float"))
        check("ZRANGEBYSCORE bad option", c.cmd("ZRANGEBYSCORE", "myzset", "0", "10", "BOGUS"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYSCORE limit missing count",
              c.cmd("ZRANGEBYSCORE", "myzset", "0", "10", "LIMIT", "1"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYSCORE limit negative offset",
              c.cmd("ZRANGEBYSCORE", "myzset", "0", "10", "LIMIT", "-1", "5"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYSCORE wrongtype", c.cmd("ZRANGEBYSCORE", "after", "0", "10"), wrongtype)
        check("COMMAND lists ZRANGEBYSCORE", "ZRANGEBYSCORE" in c.cmd("COMMAND"), True)
        # Reversed ranges by score. Same myzset (c=0.5, d=1.5, a=5, b=5);
        # bounds are max-first, as in Redis, and ties come back in
        # reverse member order (b before a).
        check("ZREVRANGEBYSCORE all", c.cmd("ZREVRANGEBYSCORE", "myzset", "10", "0"),
              ["b", "a", "d", "c"])
        check("ZREVRANGEBYSCORE slice", c.cmd("ZREVRANGEBYSCORE", "myzset", "5", "1"),
              ["b", "a", "d"])
        check("ZREVRANGEBYSCORE excl max", c.cmd("ZREVRANGEBYSCORE", "myzset", "(5", "1"),
              ["d"])
        check("ZREVRANGEBYSCORE excl min", c.cmd("ZREVRANGEBYSCORE", "myzset", "5", "(1"),
              ["b", "a", "d"])
        check("ZREVRANGEBYSCORE excl both",
              c.cmd("ZREVRANGEBYSCORE", "myzset", "(5", "(0.5"), ["d"])
        check("ZREVRANGEBYSCORE infinities",
              c.cmd("ZREVRANGEBYSCORE", "myzset", "+inf", "-inf"),
              ["b", "a", "d", "c"])
        check("ZREVRANGEBYSCORE withscores",
              c.cmd("ZREVRANGEBYSCORE", "myzset", "+inf", "-inf", "WITHSCORES"),
              ["b", "5", "a", "5", "d", "1.5", "c", "0.5"])
        check("ZREVRANGEBYSCORE limit", c.cmd("ZREVRANGEBYSCORE", "myzset", "10", "0",
                                               "LIMIT", "1", "2"), ["a", "d"])
        check("ZREVRANGEBYSCORE limit all", c.cmd("ZREVRANGEBYSCORE", "myzset", "10", "0",
                                                   "LIMIT", "0", "-1"),
              ["b", "a", "d", "c"])
        check("ZREVRANGEBYSCORE limit past end",
              c.cmd("ZREVRANGEBYSCORE", "myzset", "10", "0", "LIMIT", "10", "5"), [])
        check("ZREVRANGEBYSCORE limit withscores",
              c.cmd("ZREVRANGEBYSCORE", "myzset", "10", "0", "WITHSCORES", "LIMIT", "2", "1"),
              ["d", "1.5"])
        check("ZREVRANGEBYSCORE reversed bounds",
              c.cmd("ZREVRANGEBYSCORE", "myzset", "0", "10"), [])
        check("ZREVRANGEBYSCORE empty slice",
              c.cmd("ZREVRANGEBYSCORE", "myzset", "3", "2"), [])
        check("ZREVRANGEBYSCORE missing",
              c.cmd("ZREVRANGEBYSCORE", "ghostzset", "+inf", "-inf"), [])
        check("ZREVRANGEBYSCORE wrong args", c.cmd("ZREVRANGEBYSCORE", "myzset", "10"),
              ("error", "ERR wrong number of arguments for 'zrevrangebyscore' command"))
        check("ZREVRANGEBYSCORE bad bound", c.cmd("ZREVRANGEBYSCORE", "myzset", "xx", "0"),
              ("error", "ERR value is not a valid float"))
        check("ZREVRANGEBYSCORE bad option",
              c.cmd("ZREVRANGEBYSCORE", "myzset", "10", "0", "BOGUS"),
              ("error", "ERR syntax error"))
        check("ZREVRANGEBYSCORE wrongtype",
              c.cmd("ZREVRANGEBYSCORE", "after", "10", "0"), wrongtype)
        check("COMMAND lists ZREVRANGEBYSCORE", "ZREVRANGEBYSCORE" in c.cmd("COMMAND"), True)
        # Lexicographic ranges. myzset holds c=0.5, d=1.5, a=5, b=5
        # here, so score order (c, d, a, b) and member order (a, b,
        # c, d) differ — a lex range must follow member order.
        check("ZRANGEBYLEX all", c.cmd("ZRANGEBYLEX", "myzset", "-", "+"),
              ["a", "b", "c", "d"])
        check("ZRANGEBYLEX slice", c.cmd("ZRANGEBYLEX", "myzset", "[a", "[c"),
              ["a", "b", "c"])
        check("ZRANGEBYLEX excl min", c.cmd("ZRANGEBYLEX", "myzset", "(a", "[c"),
              ["b", "c"])
        check("ZRANGEBYLEX excl max", c.cmd("ZRANGEBYLEX", "myzset", "[a", "(c"),
              ["a", "b"])
        check("ZRANGEBYLEX excl both", c.cmd("ZRANGEBYLEX", "myzset", "(a", "(d"),
              ["b", "c"])
        check("ZRANGEBYLEX from start", c.cmd("ZRANGEBYLEX", "myzset", "-", "[b"),
              ["a", "b"])
        check("ZRANGEBYLEX to end", c.cmd("ZRANGEBYLEX", "myzset", "[c", "+"),
              ["c", "d"])
        check("ZRANGEBYLEX rev all", c.cmd("ZRANGEBYLEX", "myzset", "+", "-",
                                           "REV"), ["d", "c", "b", "a"])
        check("ZRANGEBYLEX rev slice", c.cmd("ZRANGEBYLEX", "myzset", "[c", "[a",
                                             "REV"), ["c", "b", "a"])
        check("ZRANGEBYLEX rev excl", c.cmd("ZRANGEBYLEX", "myzset", "+", "(b",
                                            "REV"), ["d", "c"])
        check("ZRANGEBYLEX limit", c.cmd("ZRANGEBYLEX", "myzset", "-", "+",
                                         "LIMIT", "1", "2"), ["b", "c"])
        check("ZRANGEBYLEX limit all", c.cmd("ZRANGEBYLEX", "myzset", "-", "+",
                                             "LIMIT", "0", "-1"),
              ["a", "b", "c", "d"])
        check("ZRANGEBYLEX limit past end", c.cmd("ZRANGEBYLEX", "myzset", "-",
                                                  "+", "LIMIT", "10", "5"), [])
        check("ZRANGEBYLEX limit rev", c.cmd("ZRANGEBYLEX", "myzset", "+", "-",
                                             "LIMIT", "1", "2", "REV"),
              ["c", "b"])
        check("ZRANGEBYLEX rev before limit",
              c.cmd("ZRANGEBYLEX", "myzset", "+", "-", "REV", "LIMIT", "1", "2"),
              ["c", "b"])
        check("ZRANGEBYLEX min above max",
              c.cmd("ZRANGEBYLEX", "myzset", "[d", "[a"), [])
        check("ZRANGEBYLEX empty slice",
              c.cmd("ZRANGEBYLEX", "myzset", "[x", "[z"), [])
        check("ZRANGEBYLEX missing",
              c.cmd("ZRANGEBYLEX", "ghostzset", "-", "+"), [])
        check("ZRANGEBYLEX wrong args", c.cmd("ZRANGEBYLEX", "myzset", "[a"),
              ("error", "ERR wrong number of arguments for 'zrangebylex' command"))
        check("ZRANGEBYLEX bare bound", c.cmd("ZRANGEBYLEX", "myzset", "a", "[z"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYLEX plus as min", c.cmd("ZRANGEBYLEX", "myzset", "+", "[z"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYLEX minus as max", c.cmd("ZRANGEBYLEX", "myzset", "[a", "-"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYLEX empty bracket", c.cmd("ZRANGEBYLEX", "myzset", "[", "+"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYLEX bad option", c.cmd("ZRANGEBYLEX", "myzset", "-", "+",
                                              "WITHSCORES"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYLEX limit missing count",
              c.cmd("ZRANGEBYLEX", "myzset", "-", "+", "LIMIT", "1"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYLEX limit negative offset",
              c.cmd("ZRANGEBYLEX", "myzset", "-", "+", "LIMIT", "-1", "5"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYLEX duplicate limit",
              c.cmd("ZRANGEBYLEX", "myzset", "-", "+", "LIMIT", "0", "1",
                    "LIMIT", "0", "1"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYLEX duplicate rev",
              c.cmd("ZRANGEBYLEX", "myzset", "-", "+", "REV", "REV"),
              ("error", "ERR syntax error"))
        check("ZRANGEBYLEX wrongtype", c.cmd("ZRANGEBYLEX", "after", "-", "+"),
              wrongtype)
        # ZREVRANGEBYLEX: deprecated max-first spelling of
        # ZRANGEBYLEX ... REV, same myzset (a, b, c, d by member).
        check("ZREVRANGEBYLEX all", c.cmd("ZREVRANGEBYLEX", "myzset", "+", "-"),
              ["d", "c", "b", "a"])
        check("ZREVRANGEBYLEX slice",
              c.cmd("ZREVRANGEBYLEX", "myzset", "[c", "[a"), ["c", "b", "a"])
        check("ZREVRANGEBYLEX excl max",
              c.cmd("ZREVRANGEBYLEX", "myzset", "(c", "[a"), ["b", "a"])
        check("ZREVRANGEBYLEX excl min",
              c.cmd("ZREVRANGEBYLEX", "myzset", "[d", "(a"), ["d", "c", "b"])
        check("ZREVRANGEBYLEX excl both",
              c.cmd("ZREVRANGEBYLEX", "myzset", "(d", "(a"), ["c", "b"])
        check("ZREVRANGEBYLEX from end",
              c.cmd("ZREVRANGEBYLEX", "myzset", "+", "[c"), ["d", "c"])
        check("ZREVRANGEBYLEX to start",
              c.cmd("ZREVRANGEBYLEX", "myzset", "[b", "-"), ["b", "a"])
        check("ZREVRANGEBYLEX limit",
              c.cmd("ZREVRANGEBYLEX", "myzset", "+", "-", "LIMIT", "1", "2"),
              ["c", "b"])
        check("ZREVRANGEBYLEX limit all",
              c.cmd("ZREVRANGEBYLEX", "myzset", "+", "-", "LIMIT", "0", "-1"),
              ["d", "c", "b", "a"])
        check("ZREVRANGEBYLEX limit past end",
              c.cmd("ZREVRANGEBYLEX", "myzset", "+", "-", "LIMIT", "10", "5"), [])
        check("ZREVRANGEBYLEX max below min",
              c.cmd("ZREVRANGEBYLEX", "myzset", "[a", "[d"), [])
        check("ZREVRANGEBYLEX empty slice",
              c.cmd("ZREVRANGEBYLEX", "myzset", "[z", "[x"), [])
        check("ZREVRANGEBYLEX missing",
              c.cmd("ZREVRANGEBYLEX", "ghostzset", "+", "-"), [])
        check("ZREVRANGEBYLEX wrong args",
              c.cmd("ZREVRANGEBYLEX", "myzset", "[c"),
              ("error", "ERR wrong number of arguments for 'zrevrangebylex' command"))
        check("ZREVRANGEBYLEX bare bound",
              c.cmd("ZREVRANGEBYLEX", "myzset", "c", "[a"),
              ("error", "ERR syntax error"))
        check("ZREVRANGEBYLEX minus as max",
              c.cmd("ZREVRANGEBYLEX", "myzset", "-", "[a"),
              ("error", "ERR syntax error"))
        check("ZREVRANGEBYLEX plus as min",
              c.cmd("ZREVRANGEBYLEX", "myzset", "[c", "+"),
              ("error", "ERR syntax error"))
        check("ZREVRANGEBYLEX empty bracket",
              c.cmd("ZREVRANGEBYLEX", "myzset", "[", "-"),
              ("error", "ERR syntax error"))
        check("ZREVRANGEBYLEX rev token rejected",
              c.cmd("ZREVRANGEBYLEX", "myzset", "+", "-", "REV"),
              ("error", "ERR syntax error"))
        check("ZREVRANGEBYLEX bad option",
              c.cmd("ZREVRANGEBYLEX", "myzset", "+", "-", "WITHSCORES"),
              ("error", "ERR syntax error"))
        check("ZREVRANGEBYLEX limit missing count",
              c.cmd("ZREVRANGEBYLEX", "myzset", "+", "-", "LIMIT", "1"),
              ("error", "ERR syntax error"))
        check("ZREVRANGEBYLEX limit negative offset",
              c.cmd("ZREVRANGEBYLEX", "myzset", "+", "-", "LIMIT", "-1", "5"),
              ("error", "ERR syntax error"))
        check("ZREVRANGEBYLEX duplicate limit",
              c.cmd("ZREVRANGEBYLEX", "myzset", "+", "-", "LIMIT", "0", "1",
                    "LIMIT", "0", "1"),
              ("error", "ERR syntax error"))
        check("ZREVRANGEBYLEX wrongtype",
              c.cmd("ZREVRANGEBYLEX", "after", "+", "-"), wrongtype)
        check("COMMAND lists ZREVRANGEBYLEX",
              "ZREVRANGEBYLEX" in c.cmd("COMMAND"), True)
        # Lexicographic counts. Same myzset (a, b, c, d), same
        # bounds as ZRANGEBYLEX, but a count instead of the members.
        check("ZLEXCOUNT all", c.cmd("ZLEXCOUNT", "myzset", "-", "+"), 4)
        check("ZLEXCOUNT slice", c.cmd("ZLEXCOUNT", "myzset", "[a", "[c"), 3)
        check("ZLEXCOUNT excl min", c.cmd("ZLEXCOUNT", "myzset", "(a", "[c"), 2)
        check("ZLEXCOUNT excl max", c.cmd("ZLEXCOUNT", "myzset", "[a", "(c"), 2)
        check("ZLEXCOUNT excl both", c.cmd("ZLEXCOUNT", "myzset", "(a", "(d"), 2)
        check("ZLEXCOUNT from start", c.cmd("ZLEXCOUNT", "myzset", "-", "[b"), 2)
        check("ZLEXCOUNT to end", c.cmd("ZLEXCOUNT", "myzset", "[c", "+"), 2)
        check("ZLEXCOUNT min above max",
              c.cmd("ZLEXCOUNT", "myzset", "[d", "[a"), 0)
        check("ZLEXCOUNT empty slice",
              c.cmd("ZLEXCOUNT", "myzset", "[x", "[z"), 0)
        check("ZLEXCOUNT missing",
              c.cmd("ZLEXCOUNT", "ghostzset", "-", "+"), 0)
        check("ZLEXCOUNT wrong args", c.cmd("ZLEXCOUNT", "myzset", "[a"),
              ("error", "ERR wrong number of arguments for 'zlexcount' command"))
        check("ZLEXCOUNT bare bound", c.cmd("ZLEXCOUNT", "myzset", "a", "[z"),
              ("error", "ERR syntax error"))
        check("ZLEXCOUNT plus as min", c.cmd("ZLEXCOUNT", "myzset", "+", "[z"),
              ("error", "ERR syntax error"))
        check("ZLEXCOUNT minus as max", c.cmd("ZLEXCOUNT", "myzset", "[a", "-"),
              ("error", "ERR syntax error"))
        check("ZLEXCOUNT empty bracket", c.cmd("ZLEXCOUNT", "myzset", "[", "+"),
              ("error", "ERR syntax error"))
        check("ZLEXCOUNT wrongtype", c.cmd("ZLEXCOUNT", "after", "-", "+"),
              wrongtype)
        check("COMMAND lists ZLEXCOUNT", "ZLEXCOUNT" in c.cmd("COMMAND"), True)
        # Counts by score. Same myzset (c=0.5, d=1.5, a=5, b=5),
        # same bounds as ZRANGEBYSCORE, but a count instead of
        # the members.
        check("ZCOUNT all", c.cmd("ZCOUNT", "myzset", "-inf", "+inf"), 4)
        check("ZCOUNT slice", c.cmd("ZCOUNT", "myzset", "1", "5"), 3)
        check("ZCOUNT excl min", c.cmd("ZCOUNT", "myzset", "(1.5", "5"), 2)
        check("ZCOUNT excl max", c.cmd("ZCOUNT", "myzset", "0", "(5"), 2)
        check("ZCOUNT excl both", c.cmd("ZCOUNT", "myzset", "(0.5", "(5"), 1)
        check("ZCOUNT equal bounds", c.cmd("ZCOUNT", "myzset", "5", "5"), 2)
        check("ZCOUNT equal excl min", c.cmd("ZCOUNT", "myzset", "(5", "5"), 0)
        check("ZCOUNT equal excl max", c.cmd("ZCOUNT", "myzset", "5", "(5"), 0)
        check("ZCOUNT min above max", c.cmd("ZCOUNT", "myzset", "10", "0"), 0)
        check("ZCOUNT empty slice", c.cmd("ZCOUNT", "myzset", "2", "3"), 0)
        check("ZCOUNT missing", c.cmd("ZCOUNT", "ghostzset", "-inf", "+inf"), 0)
        check("ZCOUNT wrong args", c.cmd("ZCOUNT", "myzset", "0"),
              ("error", "ERR wrong number of arguments for 'zcount' command"))
        check("ZCOUNT bad bound", c.cmd("ZCOUNT", "myzset", "xx", "10"),
              ("error", "ERR value is not a valid float"))
        check("ZCOUNT bad bound paren", c.cmd("ZCOUNT", "myzset", "(", "10"),
              ("error", "ERR value is not a valid float"))
        check("ZCOUNT nan bound", c.cmd("ZCOUNT", "myzset", "nan", "10"),
              ("error", "ERR value is not a valid float"))
        check("ZCOUNT wrongtype", c.cmd("ZCOUNT", "after", "0", "10"), wrongtype)
        check("COMMAND lists ZCOUNT", "ZCOUNT" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZRANGEBYLEX", "ZRANGEBYLEX" in c.cmd("COMMAND"), True)
        # ZREMRANGEBYSCORE. rrzset holds a=1, b=2, c=3, d=4, e=5.
        check("ZADD rrzset", c.cmd("ZADD", "rrzset", "1", "a", "2", "b", "3", "c", "4", "d", "5", "e"), 5)
        check("ZREMRANGEBYSCORE mid", c.cmd("ZREMRANGEBYSCORE", "rrzset", "2", "4"), 3)
        check("ZRANGE after ZREMRANGEBYSCORE", c.cmd("ZRANGE", "rrzset", "0", "-1"), ["a", "e"])
        check("ZREMRANGEBYSCORE excl both empty",
              c.cmd("ZREMRANGEBYSCORE", "rrzset", "(1", "(5"), 0)
        check("ZCARD after excl empty", c.cmd("ZCARD", "rrzset"), 2)
        check("ZREMRANGEBYSCORE excl max", c.cmd("ZREMRANGEBYSCORE", "rrzset", "1", "(5"), 1)
        check("ZRANGE after excl max", c.cmd("ZRANGE", "rrzset", "0", "-1"), ["e"])
        check("ZREMRANGEBYSCORE all", c.cmd("ZREMRANGEBYSCORE", "rrzset", "-inf", "+inf"), 1)
        check("EXISTS emptied by ZREMRANGEBYSCORE", c.cmd("EXISTS", "rrzset"), 0)
        check("ZREMRANGEBYSCORE missing", c.cmd("ZREMRANGEBYSCORE", "ghostzset", "0", "10"), 0)
        check("ZADD rrzset2", c.cmd("ZADD", "rrzset2", "1", "a", "2", "b"), 2)
        check("ZREMRANGEBYSCORE min above max",
              c.cmd("ZREMRANGEBYSCORE", "rrzset2", "5", "1"), 0)
        check("ZCARD after reversed range", c.cmd("ZCARD", "rrzset2"), 2)
        check("ZREMRANGEBYSCORE empty point",
              c.cmd("ZREMRANGEBYSCORE", "rrzset2", "(2", "2"), 0)
        check("ZREMRANGEBYSCORE bad float",
              c.cmd("ZREMRANGEBYSCORE", "rrzset2", "xx", "5"),
              ("error", "ERR value is not a valid float"))
        check("ZREMRANGEBYSCORE NaN",
              c.cmd("ZREMRANGEBYSCORE", "rrzset2", "nan", "5"),
              ("error", "ERR value is not a valid float"))
        check("ZREMRANGEBYSCORE wrong args", c.cmd("ZREMRANGEBYSCORE", "rrzset2", "1"),
              ("error", "ERR wrong number of arguments for 'zremrangebyscore' command"))
        check("ZREMRANGEBYSCORE wrongtype", c.cmd("ZREMRANGEBYSCORE", "after", "0", "10"),
              wrongtype)
        check("COMMAND lists ZREMRANGEBYSCORE", "ZREMRANGEBYSCORE" in c.cmd("COMMAND"), True)
        # ZREMRANGEBYRANK. rrzset holds a=1, b=2, c=3, d=4, e=5.
        check("ZADD rrzset", c.cmd("ZADD", "rrzset", "1", "a", "2", "b", "3", "c", "4", "d", "5", "e"), 5)
        check("ZREMRANGEBYRANK mid", c.cmd("ZREMRANGEBYRANK", "rrzset", "1", "3"), 3)
        check("ZRANGE after ZREMRANGEBYRANK", c.cmd("ZRANGE", "rrzset", "0", "-1"), ["a", "e"])
        check("ZREMRANGEBYRANK negative", c.cmd("ZREMRANGEBYRANK", "rrzset", "-1", "-1"), 1)
        check("ZRANGE after negative ZREMRANGEBYRANK", c.cmd("ZRANGE", "rrzset", "0", "-1"), ["a"])
        check("ZREMRANGEBYRANK last one", c.cmd("ZREMRANGEBYRANK", "rrzset", "0", "0"), 1)
        check("EXISTS emptied by ZREMRANGEBYRANK", c.cmd("EXISTS", "rrzset"), 0)
        check("ZREMRANGEBYRANK missing", c.cmd("ZREMRANGEBYRANK", "ghostzset", "0", "-1"), 0)
        check("ZREMRANGEBYRANK reversed", c.cmd("ZREMRANGEBYRANK", "rrzset2", "1", "0"), 0)
        check("ZCARD after reversed rank range", c.cmd("ZCARD", "rrzset2"), 2)
        check("ZREMRANGEBYRANK out of range", c.cmd("ZREMRANGEBYRANK", "rrzset2", "5", "9"), 0)
        check("ZCARD after out-of-range rank range", c.cmd("ZCARD", "rrzset2"), 2)
        check("ZREMRANGEBYRANK clamped stop", c.cmd("ZREMRANGEBYRANK", "rrzset2", "0", "99"), 2)
        check("EXISTS emptied by clamped ZREMRANGEBYRANK", c.cmd("EXISTS", "rrzset2"), 0)
        check("ZREMRANGEBYRANK bad int",
              c.cmd("ZREMRANGEBYRANK", "myzset", "xx", "5"),
              ("error", "ERR value is not an integer or out of range"))
        check("ZREMRANGEBYRANK wrong args", c.cmd("ZREMRANGEBYRANK", "myzset", "1"),
              ("error", "ERR wrong number of arguments for 'zremrangebyrank' command"))
        check("ZREMRANGEBYRANK wrongtype", c.cmd("ZREMRANGEBYRANK", "after", "0", "-1"),
              wrongtype)
        check("COMMAND lists ZREMRANGEBYRANK", "ZREMRANGEBYRANK" in c.cmd("COMMAND"), True)
        # ZREMRANGEBYLEX. rlzset holds a=1, b=2, c=3, d=4, e=5.
        check("ZADD rlzset", c.cmd("ZADD", "rlzset", "1", "a", "2", "b", "3", "c", "4", "d", "5", "e"), 5)
        check("ZREMRANGEBYLEX mid", c.cmd("ZREMRANGEBYLEX", "rlzset", "[b", "[d"), 3)
        check("ZRANGE after ZREMRANGEBYLEX", c.cmd("ZRANGE", "rlzset", "0", "-1"), ["a", "e"])
        check("ZREMRANGEBYLEX excl both empty",
              c.cmd("ZREMRANGEBYLEX", "rlzset", "(a", "(e"), 0)
        check("ZCARD after excl empty", c.cmd("ZCARD", "rlzset"), 2)
        check("ZREMRANGEBYLEX excl max", c.cmd("ZREMRANGEBYLEX", "rlzset", "[a", "(e"), 1)
        check("ZRANGE after excl max", c.cmd("ZRANGE", "rlzset", "0", "-1"), ["e"])
        check("ZREMRANGEBYLEX from start", c.cmd("ZREMRANGEBYLEX", "rlzset", "-", "(e"), 0)
        check("ZREMRANGEBYLEX last one", c.cmd("ZREMRANGEBYLEX", "rlzset", "[e", "+"), 1)
        check("EXISTS emptied by ZREMRANGEBYLEX", c.cmd("EXISTS", "rlzset"), 0)
        check("ZREMRANGEBYLEX missing", c.cmd("ZREMRANGEBYLEX", "ghostzset", "-", "+"), 0)
        check("ZREMRANGEBYLEX min above max",
              c.cmd("ZREMRANGEBYLEX", "rlzset2", "[d", "[a"), 0)
        check("ZREMRANGEBYLEX empty slice",
              c.cmd("ZREMRANGEBYLEX", "rlzset2", "[x", "[z"), 0)
        check("ZREMRANGEBYLEX wrong args", c.cmd("ZREMRANGEBYLEX", "rlzset2", "[a"),
              ("error", "ERR wrong number of arguments for 'zremrangebylex' command"))
        check("ZREMRANGEBYLEX bare bound", c.cmd("ZREMRANGEBYLEX", "rlzset2", "a", "[z"),
              ("error", "ERR syntax error"))
        check("ZREMRANGEBYLEX plus as min", c.cmd("ZREMRANGEBYLEX", "rlzset2", "+", "[z"),
              ("error", "ERR syntax error"))
        check("ZREMRANGEBYLEX minus as max", c.cmd("ZREMRANGEBYLEX", "rlzset2", "[a", "-"),
              ("error", "ERR syntax error"))
        check("ZREMRANGEBYLEX empty bracket", c.cmd("ZREMRANGEBYLEX", "rlzset2", "[", "+"),
              ("error", "ERR syntax error"))
        # ZMSCORE. mszset holds a=1, b=2.5, c=-3.
        check("ZADD mszset", c.cmd("ZADD", "mszset", "1", "a", "2.5", "b", "-3", "c"), 3)
        check("ZMSCORE all", c.cmd("ZMSCORE", "mszset", "a", "b", "c"),
              ["1", "2.5", "-3"])
        check("ZMSCORE order", c.cmd("ZMSCORE", "mszset", "c", "a"), ["-3", "1"])
        check("ZMSCORE missing member", c.cmd("ZMSCORE", "mszset", "a", "ghost", "c"),
              ["1", None, "-3"])
        check("ZMSCORE missing key", c.cmd("ZMSCORE", "ghostzset", "a", "b"),
              [None, None])
        check("ZMSCORE one", c.cmd("ZMSCORE", "mszset", "b"), ["2.5"])
        check("ZMSCORE wrongtype", c.cmd("ZMSCORE", "after", "x"), wrongtype)
        check("ZMSCORE wrong args", c.cmd("ZMSCORE", "mszset"),
              ("error", "ERR wrong number of arguments for 'zmscore' command"))
        check("COMMAND lists ZMSCORE", "ZMSCORE" in c.cmd("COMMAND"), True)
        # ZDIFF. dzset1 holds a=1, b=2, c=3; dzset2 holds b=2, d=4.
        check("ZADD dzset1", c.cmd("ZADD", "dzset1", "1", "a", "2", "b", "3", "c"), 3)
        check("ZADD dzset2", c.cmd("ZADD", "dzset2", "2", "b", "4", "d"), 2)
        check("ZDIFF one", c.cmd("ZDIFF", "1", "dzset1"), ["a", "b", "c"])
        check("ZDIFF two", c.cmd("ZDIFF", "2", "dzset1", "dzset2"), ["a", "c"])
        check("ZDIFF withscores", c.cmd("ZDIFF", "2", "dzset1", "dzset2", "WITHSCORES"),
              ["a", "1", "c", "3"])
        check("ZDIFF missing other", c.cmd("ZDIFF", "2", "dzset1", "ghostzset"),
              ["a", "b", "c"])
        check("ZDIFF missing first", c.cmd("ZDIFF", "1", "ghostzset"), [])
        check("ZDIFF missing first two", c.cmd("ZDIFF", "2", "ghostzset", "dzset1"), [])
        check("ZDIFF wrongtype", c.cmd("ZDIFF", "2", "dzset1", "after"), wrongtype)
        check("ZDIFF wrong args", c.cmd("ZDIFF", "dzset1"),
              ("error", "ERR wrong number of arguments for 'zdiff' command"))
        check("ZDIFF too few keys", c.cmd("ZDIFF", "2", "dzset1"),
              ("error", "ERR wrong number of arguments for 'zdiff' command"))
        check("ZDIFF zero keys", c.cmd("ZDIFF", "0", "dzset1"),
              ("error", "ERR at least 1 input key is needed for 'zdiff' command"))
        check("ZDIFF bad option", c.cmd("ZDIFF", "1", "dzset1", "BOGUS"),
              ("error", "ERR syntax error"))
        check("COMMAND lists ZDIFF", "ZDIFF" in c.cmd("COMMAND"), True)
        check("ZDIFF cleanup", c.cmd("DEL", "dzset1", "dzset2"), 2)
        # ZUNION. uzset1 holds a=1, b=2, c=3; uzset2 holds b=10, d=4,
        # so b scores 12 in the union and the members order a, c, d, b.
        check("ZADD uzset1", c.cmd("ZADD", "uzset1", "1", "a", "2", "b", "3", "c"), 3)
        check("ZADD uzset2", c.cmd("ZADD", "uzset2", "10", "b", "4", "d"), 2)
        check("ZUNION one", c.cmd("ZUNION", "1", "uzset1"), ["a", "b", "c"])
        check("ZUNION two", c.cmd("ZUNION", "2", "uzset1", "uzset2"),
              ["a", "c", "d", "b"])
        check("ZUNION withscores", c.cmd("ZUNION", "2", "uzset1", "uzset2", "WITHSCORES"),
              ["a", "1", "c", "3", "d", "4", "b", "12"])
        check("ZUNION missing other", c.cmd("ZUNION", "2", "uzset1", "ghostzset"),
              ["a", "b", "c"])
        check("ZUNION missing first", c.cmd("ZUNION", "1", "ghostzset"), [])
        check("ZUNION missing first two", c.cmd("ZUNION", "2", "ghostzset", "uzset1"),
              ["a", "b", "c"])
        check("ZUNION wrongtype", c.cmd("ZUNION", "2", "uzset1", "after"), wrongtype)
        check("ZUNION wrong args", c.cmd("ZUNION", "uzset1"),
              ("error", "ERR wrong number of arguments for 'zunion' command"))
        check("ZUNION too few keys", c.cmd("ZUNION", "2", "uzset1"),
              ("error", "ERR wrong number of arguments for 'zunion' command"))
        check("ZUNION zero keys", c.cmd("ZUNION", "0", "uzset1"),
              ("error", "ERR at least 1 input key is needed for 'zunion' command"))
        check("ZUNION bad option", c.cmd("ZUNION", "1", "uzset1", "BOGUS"),
              ("error", "ERR syntax error"))
        check("COMMAND lists ZUNION", "ZUNION" in c.cmd("COMMAND"), True)
        check("ZUNION cleanup", c.cmd("DEL", "uzset1", "uzset2"), 2)
        # ZINTER. izset1 holds a=1, b=2, c=3; izset2 holds b=10, c=30, d=4,
        # so the intersection is b and c: SUM gives b=12, c=33.
        check("ZADD izset1", c.cmd("ZADD", "izset1", "1", "a", "2", "b", "3", "c"), 3)
        check("ZADD izset2", c.cmd("ZADD", "izset2", "10", "b", "30", "c", "4", "d"), 3)
        check("ZINTER one", c.cmd("ZINTER", "1", "izset1"), ["a", "b", "c"])
        check("ZINTER two", c.cmd("ZINTER", "2", "izset1", "izset2"), ["b", "c"])
        check("ZINTER withscores", c.cmd("ZINTER", "2", "izset1", "izset2", "WITHSCORES"),
              ["b", "12", "c", "33"])
        check("ZINTER weights", c.cmd("ZINTER", "2", "izset1", "izset2",
                                       "WEIGHTS", "2", "3", "WITHSCORES"),
              ["b", "34", "c", "96"])
        check("ZINTER aggregate min", c.cmd("ZINTER", "2", "izset1", "izset2",
                                            "AGGREGATE", "MIN", "WITHSCORES"),
              ["b", "2", "c", "3"])
        check("ZINTER aggregate max", c.cmd("ZINTER", "2", "izset1", "izset2",
                                            "AGGREGATE", "MAX", "WITHSCORES"),
              ["b", "10", "c", "30"])
        check("ZINTER weights min", c.cmd("ZINTER", "2", "izset1", "izset2",
                                          "WEIGHTS", "2", "1", "AGGREGATE", "MIN",
                                          "WITHSCORES"),
              ["b", "4", "c", "6"])
        check("ZINTER options any order", c.cmd("ZINTER", "2", "izset1", "izset2",
                                                "WITHSCORES", "AGGREGATE", "MAX"),
              ["b", "10", "c", "30"])
        check("ZINTER missing other", c.cmd("ZINTER", "2", "izset1", "ghostzset"), [])
        check("ZINTER missing first", c.cmd("ZINTER", "1", "ghostzset"), [])
        check("ZINTER missing first two", c.cmd("ZINTER", "2", "ghostzset", "izset1"), [])
        check("ZINTER wrongtype", c.cmd("ZINTER", "2", "izset1", "after"), wrongtype)
        check("ZINTER wrong args", c.cmd("ZINTER", "izset1"),
              ("error", "ERR wrong number of arguments for 'zinter' command"))
        check("ZINTER too few keys", c.cmd("ZINTER", "2", "izset1"),
              ("error", "ERR wrong number of arguments for 'zinter' command"))
        check("ZINTER zero keys", c.cmd("ZINTER", "0", "izset1"),
              ("error", "ERR at least 1 input key is needed for 'zinter' command"))
        check("ZINTER bad weight", c.cmd("ZINTER", "2", "izset1", "izset2",
                                         "WEIGHTS", "x", "1"),
              ("error", "ERR value is not a valid float"))
        check("ZINTER weights short", c.cmd("ZINTER", "2", "izset1", "izset2",
                                            "WEIGHTS", "1"),
              ("error", "ERR syntax error"))
        check("ZINTER bad aggregate", c.cmd("ZINTER", "2", "izset1", "izset2",
                                            "AGGREGATE", "MEAN"),
              ("error", "ERR syntax error"))
        check("ZINTER duplicate weights", c.cmd("ZINTER", "2", "izset1", "izset2",
                                                "WEIGHTS", "1", "1",
                                                "WEIGHTS", "1", "1"),
              ("error", "ERR syntax error"))
        check("ZINTER duplicate withscores", c.cmd("ZINTER", "2", "izset1", "izset2",
                                                   "WITHSCORES", "WITHSCORES"),
              ("error", "ERR syntax error"))
        check("ZINTER bad option", c.cmd("ZINTER", "1", "izset1", "BOGUS"),
              ("error", "ERR syntax error"))
        check("COMMAND lists ZINTER", "ZINTER" in c.cmd("COMMAND"), True)
        # ZINTERCARD. izset1 a,b,c; izset2 b,c,d; add izset3 b,c.
        check("ZADD izset3", c.cmd("ZADD", "izset3", "5", "b", "6", "c"), 2)
        check("ZINTERCARD one", c.cmd("ZINTERCARD", "1", "izset1"), 3)
        check("ZINTERCARD two", c.cmd("ZINTERCARD", "2", "izset1", "izset3"), 2)
        check("ZINTERCARD three", c.cmd("ZINTERCARD", "3", "izset1", "izset2", "izset3"), 2)
        check("ZINTERCARD smallest not first",
              c.cmd("ZINTERCARD", "2", "izset1", "izset2"), 2)
        check("ZINTERCARD same key twice", c.cmd("ZINTERCARD", "2", "izset1", "izset1"), 3)
        check("ZINTERCARD missing other", c.cmd("ZINTERCARD", "2", "izset1", "ghostzset"), 0)
        check("ZINTERCARD missing first", c.cmd("ZINTERCARD", "2", "ghostzset", "izset1"), 0)
        check("ZINTERCARD limit below", c.cmd("ZINTERCARD", "2", "izset1", "izset3", "LIMIT", "1"), 1)
        check("ZINTERCARD limit exact", c.cmd("ZINTERCARD", "2", "izset1", "izset3", "LIMIT", "2"), 2)
        check("ZINTERCARD limit above", c.cmd("ZINTERCARD", "2", "izset1", "izset3", "LIMIT", "99"), 2)
        check("ZINTERCARD limit zero unlimited",
              c.cmd("ZINTERCARD", "2", "izset1", "izset3", "LIMIT", "0"), 2)
        check("ZINTERCARD limit lowercase",
              c.cmd("ZINTERCARD", "2", "izset1", "izset3", "limit", "1"), 1)
        check("ZINTERCARD wrongtype", c.cmd("ZINTERCARD", "2", "izset1", "after"), wrongtype)
        check("ZINTERCARD wrongtype first", c.cmd("ZINTERCARD", "2", "after", "izset1"), wrongtype)
        check("ZINTERCARD no keys", c.cmd("ZINTERCARD", "0"),
              ("error", "ERR wrong number of arguments for 'zintercard' command"))
        check("ZINTERCARD zero numkeys", c.cmd("ZINTERCARD", "0", "izset1"),
              ("error", "ERR at least 1 input key is needed for 'zintercard' command"))
        check("ZINTERCARD bad numkeys", c.cmd("ZINTERCARD", "x", "izset1"),
              ("error", "ERR at least 1 input key is needed for 'zintercard' command"))
        check("ZINTERCARD numkeys too large", c.cmd("ZINTERCARD", "3", "izset1", "izset3"),
              ("error", "ERR wrong number of arguments for 'zintercard' command"))
        check("ZINTERCARD extra arg", c.cmd("ZINTERCARD", "1", "izset1", "izset3"),
              ("error", "ERR syntax error"))
        check("ZINTERCARD limit missing value", c.cmd("ZINTERCARD", "1", "izset1", "LIMIT"),
              ("error", "ERR syntax error"))
        check("ZINTERCARD limit negative",
              c.cmd("ZINTERCARD", "1", "izset1", "LIMIT", "-1"),
              ("error", "ERR LIMIT can't be negative"))
        check("ZINTERCARD limit not integer",
              c.cmd("ZINTERCARD", "1", "izset1", "LIMIT", "x"),
              ("error", "ERR value is not an integer or out of range"))
        check("COMMAND lists ZINTERCARD", "ZINTERCARD" in c.cmd("COMMAND"), True)
        # A read: it does not invalidate a WATCH on an input.
        check("WATCH zintercard", c.cmd("WATCH", "izset1"), "OK")
        check("ZINTERCARD under watch", c.cmd("ZINTERCARD", "2", "izset1", "izset3"), 2)
        check("MULTI zintercard watch", c.cmd("MULTI"), "OK")
        check("MULTI zintercard SET queued", c.cmd("SET", "wtestkey", "v1"), "QUEUED")
        check("EXEC zintercard watch runs", c.cmd("EXEC"), ["OK"])
        check("ZINTERCARD cleanup", c.cmd("DEL", "izset3", "wtestkey"), 2)
        check("ZINTER cleanup", c.cmd("DEL", "izset1", "izset2"), 2)
        # ZUNIONSTORE. stzset1 holds a=1, b=2, c=3; stzset2 holds
        # b=10, d=4, so the union is a=1, b=12, c=3, d=4.
        check("ZADD stzset1", c.cmd("ZADD", "stzset1", "1", "a", "2", "b", "3", "c"), 3)
        check("ZADD stzset2", c.cmd("ZADD", "stzset2", "10", "b", "4", "d"), 2)
        check("ZUNIONSTORE one", c.cmd("ZUNIONSTORE", "stdest", "1", "stzset1"), 3)
        check("ZUNIONSTORE one range", c.cmd("ZRANGE", "stdest", "0", "-1", "WITHSCORES"),
              ["a", "1", "b", "2", "c", "3"])
        check("ZUNIONSTORE two", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2"), 4)
        check("ZUNIONSTORE two range", c.cmd("ZRANGE", "stdest", "0", "-1", "WITHSCORES"),
              ["a", "1", "c", "3", "d", "4", "b", "12"])
        check("ZUNIONSTORE weights", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                           "WEIGHTS", "2", "3"), 4)
        check("ZUNIONSTORE weights range", c.cmd("ZRANGE", "stdest", "0", "-1", "WITHSCORES"),
              ["a", "2", "c", "6", "d", "12", "b", "34"])
        check("ZUNIONSTORE aggregate min", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                                 "AGGREGATE", "MIN"), 4)
        check("ZUNIONSTORE aggregate min range", c.cmd("ZRANGE", "stdest", "0", "-1", "WITHSCORES"),
              ["a", "1", "b", "2", "c", "3", "d", "4"])
        check("ZUNIONSTORE aggregate max", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                                 "AGGREGATE", "MAX"), 4)
        check("ZUNIONSTORE aggregate max range", c.cmd("ZRANGE", "stdest", "0", "-1", "WITHSCORES"),
              ["a", "1", "c", "3", "d", "4", "b", "10"])
        check("ZUNIONSTORE weights min", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                               "WEIGHTS", "2", "1", "AGGREGATE", "MIN"), 4)
        check("ZUNIONSTORE weights min range", c.cmd("ZRANGE", "stdest", "0", "-1", "WITHSCORES"),
              ["a", "2", "b", "4", "d", "4", "c", "6"])
        check("ZUNIONSTORE options any order", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                                     "AGGREGATE", "MAX", "WEIGHTS", "1", "1"), 4)
        check("ZUNIONSTORE options any order range", c.cmd("ZRANGE", "stdest", "0", "-1", "WITHSCORES"),
              ["a", "1", "c", "3", "d", "4", "b", "10"])
        # Overwriting a string destination replaces it, and the
        # destination's TTL is cleared by the overwrite.
        check("ZUNIONSTORE string dest setup", c.cmd("SET", "strdest", "old"), "OK")
        check("ZUNIONSTORE overwrites string", c.cmd("ZUNIONSTORE", "strdest", "1", "stzset1"), 3)
        check("ZUNIONSTORE string dest is zset", c.cmd("ZSCORE", "strdest", "a"), "1")
        check("ZUNIONSTORE string dest GET wrongtype", c.cmd("GET", "strdest"), wrongtype)
        check("ZUNIONSTORE TTL setup", c.cmd("EXPIRE", "stdest", "100"), 1)
        check("ZUNIONSTORE overwrites TTL", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2"), 4)
        check("ZUNIONSTORE TTL cleared", c.cmd("TTL", "stdest"), -1)
        # An empty result deletes the destination instead of leaving
        # an empty set, and a missing destination stays missing.
        check("ZUNIONSTORE empty deletes", c.cmd("ZUNIONSTORE", "stdest", "1", "ghostzset"), 0)
        check("ZUNIONSTORE empty dest gone", c.cmd("EXISTS", "stdest"), 0)
        check("ZUNIONSTORE empty missing dest", c.cmd("ZUNIONSTORE", "newdest", "1", "ghostzset"), 0)
        check("ZUNIONSTORE empty missing dest gone", c.cmd("EXISTS", "newdest"), 0)
        check("ZUNIONSTORE missing other", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "ghostzset"), 3)
        check("ZUNIONSTORE missing other range", c.cmd("ZRANGE", "stdest", "0", "-1"),
              ["a", "b", "c"])
        check("ZUNIONSTORE wrongtype", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "after"), wrongtype)
        check("ZUNIONSTORE wrong args", c.cmd("ZUNIONSTORE", "stdest"),
              ("error", "ERR wrong number of arguments for 'zunionstore' command"))
        check("ZUNIONSTORE too few keys", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1"),
              ("error", "ERR wrong number of arguments for 'zunionstore' command"))
        check("ZUNIONSTORE zero keys", c.cmd("ZUNIONSTORE", "stdest", "0", "stzset1"),
              ("error", "ERR at least 1 input key is needed for 'zunionstore' command"))
        check("ZUNIONSTORE bad weight", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                              "WEIGHTS", "x", "1"),
              ("error", "ERR value is not a valid float"))
        check("ZUNIONSTORE weights short", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                                 "WEIGHTS", "1"),
              ("error", "ERR syntax error"))
        check("ZUNIONSTORE bad aggregate", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                                 "AGGREGATE", "MEAN"),
              ("error", "ERR syntax error"))
        check("ZUNIONSTORE duplicate weights", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                                     "WEIGHTS", "1", "1",
                                                     "WEIGHTS", "1", "1"),
              ("error", "ERR syntax error"))
        check("ZUNIONSTORE duplicate aggregate", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                                       "AGGREGATE", "SUM",
                                                       "AGGREGATE", "MIN"),
              ("error", "ERR syntax error"))
        check("ZUNIONSTORE withscores rejected", c.cmd("ZUNIONSTORE", "stdest", "1", "stzset1",
                                                       "WITHSCORES"),
              ("error", "ERR syntax error"))
        check("ZUNIONSTORE bad option", c.cmd("ZUNIONSTORE", "stdest", "1", "stzset1", "BOGUS"),
              ("error", "ERR syntax error"))
        check("COMMAND lists ZUNIONSTORE", "ZUNIONSTORE" in c.cmd("COMMAND"), True)
        # A ZUNIONSTORE that reproduces the destination exactly is a
        # no-op and does not invalidate a WATCH; one that changes it
        # does. Restore the plain union into stdest first.
        check("ZUNIONSTORE restore union", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2"), 4)
        check("WATCH zunionstore noop", c.cmd("WATCH", "stdest"), "OK")
        check("ZUNIONSTORE noop", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2"), 4)
        check("MULTI zunionstore noop watch", c.cmd("MULTI"), "OK")
        check("MULTI zunionstore noop SET queued", c.cmd("SET", "wtestkey", "v1"), "QUEUED")
        check("EXEC zunionstore noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wtestkey after zunionstore noop EXEC", c.cmd("GET", "wtestkey"), "v1")
        check("WATCH zunionstore change", c.cmd("WATCH", "stdest"), "OK")
        check("ZUNIONSTORE change", c.cmd("ZUNIONSTORE", "stdest", "2", "stzset1", "stzset2",
                                          "WEIGHTS", "2", "1"), 4)
        check("MULTI zunionstore change watch", c.cmd("MULTI"), "OK")
        check("MULTI zunionstore change SET queued", c.cmd("SET", "wtestkey", "v2"), "QUEUED")
        check("EXEC zunionstore change watch aborts", c.cmd("EXEC"), None)
        check("wtestkey unchanged after zunionstore abort", c.cmd("GET", "wtestkey"), "v1")
        # The destination may be one of the inputs: the union is
        # computed before the destination is overwritten.
        check("ZUNIONSTORE dest is input", c.cmd("ZUNIONSTORE", "stzset1", "2", "stzset1", "stzset2"), 4)
        check("ZUNIONSTORE dest is input range", c.cmd("ZRANGE", "stzset1", "0", "-1", "WITHSCORES"),
              ["a", "1", "c", "3", "d", "4", "b", "12"])
        check("ZUNIONSTORE cleanup", c.cmd("DEL", "stzset1", "stzset2", "stdest", "strdest", "wtestkey"), 5)
        # ZINTERSTORE. itzset1 holds a=1, b=2, c=3; itzset2 holds
        # b=10, c=30, d=4, so the intersection is b=12, c=33.
        check("ZADD itzset1", c.cmd("ZADD", "itzset1", "1", "a", "2", "b", "3", "c"), 3)
        check("ZADD itzset2", c.cmd("ZADD", "itzset2", "10", "b", "30", "c", "4", "d"), 3)
        check("ZINTERSTORE one", c.cmd("ZINTERSTORE", "itdest", "1", "itzset1"), 3)
        check("ZINTERSTORE one range", c.cmd("ZRANGE", "itdest", "0", "-1", "WITHSCORES"),
              ["a", "1", "b", "2", "c", "3"])
        check("ZINTERSTORE two", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2"), 2)
        check("ZINTERSTORE two range", c.cmd("ZRANGE", "itdest", "0", "-1", "WITHSCORES"),
              ["b", "12", "c", "33"])
        check("ZINTERSTORE weights", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2",
                                           "WEIGHTS", "2", "3"), 2)
        check("ZINTERSTORE weights range", c.cmd("ZRANGE", "itdest", "0", "-1", "WITHSCORES"),
              ["b", "34", "c", "96"])
        check("ZINTERSTORE aggregate min", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2",
                                                 "AGGREGATE", "MIN"), 2)
        check("ZINTERSTORE aggregate min range", c.cmd("ZRANGE", "itdest", "0", "-1", "WITHSCORES"),
              ["b", "2", "c", "3"])
        check("ZINTERSTORE aggregate max", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2",
                                                 "AGGREGATE", "MAX"), 2)
        check("ZINTERSTORE aggregate max range", c.cmd("ZRANGE", "itdest", "0", "-1", "WITHSCORES"),
              ["b", "10", "c", "30"])
        check("ZINTERSTORE weights min", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2",
                                               "WEIGHTS", "2", "1", "AGGREGATE", "MIN"), 2)
        check("ZINTERSTORE weights min range", c.cmd("ZRANGE", "itdest", "0", "-1", "WITHSCORES"),
              ["b", "4", "c", "6"])
        # Overwriting a string destination replaces it, and the
        # destination's TTL is cleared by the overwrite.
        check("ZINTERSTORE string dest setup", c.cmd("SET", "strdest2", "old"), "OK")
        check("ZINTERSTORE overwrites string", c.cmd("ZINTERSTORE", "strdest2", "2", "itzset1", "itzset2"), 2)
        check("ZINTERSTORE string dest is zset", c.cmd("ZSCORE", "strdest2", "b"), "12")
        check("ZINTERSTORE TTL setup", c.cmd("EXPIRE", "itdest", "100"), 1)
        check("ZINTERSTORE overwrites TTL", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2"), 2)
        check("ZINTERSTORE TTL cleared", c.cmd("TTL", "itdest"), -1)
        # An empty result deletes the destination instead of leaving
        # an empty set; a missing first input set is empty too.
        check("ZINTERSTORE empty deletes", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "ghostzset"), 0)
        check("ZINTERSTORE empty dest gone", c.cmd("EXISTS", "itdest"), 0)
        check("ZINTERSTORE missing first", c.cmd("ZINTERSTORE", "itdest", "2", "ghostzset", "itzset2"), 0)
        check("ZINTERSTORE wrongtype", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "after"), wrongtype)
        check("ZINTERSTORE wrong args", c.cmd("ZINTERSTORE", "itdest"),
              ("error", "ERR wrong number of arguments for 'zinterstore' command"))
        check("ZINTERSTORE too few keys", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1"),
              ("error", "ERR wrong number of arguments for 'zinterstore' command"))
        check("ZINTERSTORE zero keys", c.cmd("ZINTERSTORE", "itdest", "0", "itzset1"),
              ("error", "ERR at least 1 input key is needed for 'zinterstore' command"))
        check("ZINTERSTORE bad weight", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2",
                                              "WEIGHTS", "x", "1"),
              ("error", "ERR value is not a valid float"))
        check("ZINTERSTORE weights short", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2",
                                                 "WEIGHTS", "1"),
              ("error", "ERR syntax error"))
        check("ZINTERSTORE bad aggregate", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2",
                                                 "AGGREGATE", "MEAN"),
              ("error", "ERR syntax error"))
        check("ZINTERSTORE duplicate weights", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2",
                                                     "WEIGHTS", "1", "1",
                                                     "WEIGHTS", "1", "1"),
              ("error", "ERR syntax error"))
        check("ZINTERSTORE duplicate aggregate", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2",
                                                       "AGGREGATE", "SUM",
                                                       "AGGREGATE", "MIN"),
              ("error", "ERR syntax error"))
        check("ZINTERSTORE withscores rejected", c.cmd("ZINTERSTORE", "itdest", "1", "itzset1",
                                                       "WITHSCORES"),
              ("error", "ERR syntax error"))
        check("ZINTERSTORE bad option", c.cmd("ZINTERSTORE", "itdest", "1", "itzset1", "BOGUS"),
              ("error", "ERR syntax error"))
        check("COMMAND lists ZINTERSTORE", "ZINTERSTORE" in c.cmd("COMMAND"), True)
        # A ZINTERSTORE that reproduces the destination exactly is a
        # no-op and does not invalidate a WATCH; one that changes it
        # does. Restore the plain intersection into itdest first.
        check("ZINTERSTORE restore intersection", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2"), 2)
        check("WATCH zinterstore noop", c.cmd("WATCH", "itdest"), "OK")
        check("ZINTERSTORE noop", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2"), 2)
        check("MULTI zinterstore noop watch", c.cmd("MULTI"), "OK")
        check("MULTI zinterstore noop SET queued", c.cmd("SET", "wtestkey", "v1"), "QUEUED")
        check("EXEC zinterstore noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wtestkey after zinterstore noop EXEC", c.cmd("GET", "wtestkey"), "v1")
        check("WATCH zinterstore change", c.cmd("WATCH", "itdest"), "OK")
        check("ZINTERSTORE change", c.cmd("ZINTERSTORE", "itdest", "2", "itzset1", "itzset2",
                                          "WEIGHTS", "2", "1"), 2)
        check("MULTI zinterstore change watch", c.cmd("MULTI"), "OK")
        check("MULTI zinterstore change SET queued", c.cmd("SET", "wtestkey", "v2"), "QUEUED")
        check("EXEC zinterstore change watch aborts", c.cmd("EXEC"), None)
        check("wtestkey unchanged after zinterstore abort", c.cmd("GET", "wtestkey"), "v1")
        # The destination may be one of the inputs: the intersection
        # is computed before the destination is overwritten.
        check("ZINTERSTORE dest is input", c.cmd("ZINTERSTORE", "itzset1", "2", "itzset1", "itzset2"), 2)
        check("ZINTERSTORE dest is input range", c.cmd("ZRANGE", "itzset1", "0", "-1", "WITHSCORES"),
              ["b", "12", "c", "33"])
        check("ZINTERSTORE cleanup", c.cmd("DEL", "itzset1", "itzset2", "itdest", "strdest2", "wtestkey"), 5)
        # ZDIFFSTORE. dfzset1 holds a=1, b=2, c=3, e=5; dfzset2 holds
        # b=10, c=30, d=4, so the difference is a=1, e=5, with the
        # scores from the first set.
        check("ZADD dfzset1", c.cmd("ZADD", "dfzset1", "1", "a", "2", "b", "3", "c", "5", "e"), 4)
        check("ZADD dfzset2", c.cmd("ZADD", "dfzset2", "10", "b", "30", "c", "4", "d"), 3)
        check("ZDIFFSTORE one", c.cmd("ZDIFFSTORE", "dfdest", "1", "dfzset1"), 4)
        check("ZDIFFSTORE one range", c.cmd("ZRANGE", "dfdest", "0", "-1", "WITHSCORES"),
              ["a", "1", "b", "2", "c", "3", "e", "5"])
        check("ZDIFFSTORE two", c.cmd("ZDIFFSTORE", "dfdest", "2", "dfzset1", "dfzset2"), 2)
        check("ZDIFFSTORE two range", c.cmd("ZRANGE", "dfdest", "0", "-1", "WITHSCORES"),
              ["a", "1", "e", "5"])
        check("ZDIFFSTORE missing other", c.cmd("ZDIFFSTORE", "dfdest", "2", "dfzset1", "ghostzset"), 4)
        check("ZDIFFSTORE missing other range", c.cmd("ZRANGE", "dfdest", "0", "-1", "WITHSCORES"),
              ["a", "1", "b", "2", "c", "3", "e", "5"])
        check("ZDIFFSTORE missing first", c.cmd("ZDIFFSTORE", "dfdest", "2", "ghostzset", "dfzset2"), 0)
        check("ZDIFFSTORE missing first dest gone", c.cmd("EXISTS", "dfdest"), 0)
        # Overwriting a string destination replaces it, and the
        # destination's TTL is cleared by the overwrite.
        check("ZDIFFSTORE string dest setup", c.cmd("SET", "strdest3", "old"), "OK")
        check("ZDIFFSTORE overwrites string", c.cmd("ZDIFFSTORE", "strdest3", "2", "dfzset1", "dfzset2"), 2)
        check("ZDIFFSTORE string dest is zset", c.cmd("ZSCORE", "strdest3", "a"), "1")
        check("ZDIFFSTORE string dest GET wrongtype", c.cmd("GET", "strdest3"), wrongtype)
        check("ZDIFFSTORE restore diff", c.cmd("ZDIFFSTORE", "dfdest", "2", "dfzset1", "dfzset2"), 2)
        check("ZDIFFSTORE TTL setup", c.cmd("EXPIRE", "dfdest", "100"), 1)
        check("ZDIFFSTORE overwrites TTL", c.cmd("ZDIFFSTORE", "dfdest", "1", "dfzset1"), 4)
        check("ZDIFFSTORE TTL cleared", c.cmd("TTL", "dfdest"), -1)
        # An empty result deletes the destination instead of leaving
        # an empty set, and a missing destination stays missing.
        check("ZDIFFSTORE empty deletes", c.cmd("ZDIFFSTORE", "dfdest", "2", "dfzset1", "dfzset1"), 0)
        check("ZDIFFSTORE empty dest gone", c.cmd("EXISTS", "dfdest"), 0)
        check("ZDIFFSTORE empty missing dest", c.cmd("ZDIFFSTORE", "newdest2", "1", "ghostzset"), 0)
        check("ZDIFFSTORE empty missing dest gone", c.cmd("EXISTS", "newdest2"), 0)
        check("ZDIFFSTORE wrongtype", c.cmd("ZDIFFSTORE", "dfdest", "2", "dfzset1", "after"), wrongtype)
        check("ZDIFFSTORE wrong args", c.cmd("ZDIFFSTORE", "dfdest"),
              ("error", "ERR wrong number of arguments for 'zdiffstore' command"))
        check("ZDIFFSTORE too few keys", c.cmd("ZDIFFSTORE", "dfdest", "2", "dfzset1"),
              ("error", "ERR wrong number of arguments for 'zdiffstore' command"))
        check("ZDIFFSTORE zero keys", c.cmd("ZDIFFSTORE", "dfdest", "0", "dfzset1"),
              ("error", "ERR at least 1 input key is needed for 'zdiffstore' command"))
        # ZDIFFSTORE takes no options: anything past the input keys
        # is a syntax error, including WEIGHTS and WITHSCORES.
        check("ZDIFFSTORE withscores rejected", c.cmd("ZDIFFSTORE", "dfdest", "1", "dfzset1",
                                                      "WITHSCORES"),
              ("error", "ERR syntax error"))
        check("ZDIFFSTORE weights rejected", c.cmd("ZDIFFSTORE", "dfdest", "2", "dfzset1", "dfzset2",
                                                   "WEIGHTS", "1", "1"),
              ("error", "ERR syntax error"))
        check("ZDIFFSTORE bad option", c.cmd("ZDIFFSTORE", "dfdest", "1", "dfzset1", "BOGUS"),
              ("error", "ERR syntax error"))
        check("COMMAND lists ZDIFFSTORE", "ZDIFFSTORE" in c.cmd("COMMAND"), True)
        # A ZDIFFSTORE that reproduces the destination exactly is a
        # no-op and does not invalidate a WATCH; one that changes it
        # does. Restore the plain difference into dfdest first.
        check("ZDIFFSTORE restore difference", c.cmd("ZDIFFSTORE", "dfdest", "2", "dfzset1", "dfzset2"), 2)
        check("WATCH zdiffstore noop", c.cmd("WATCH", "dfdest"), "OK")
        check("ZDIFFSTORE noop", c.cmd("ZDIFFSTORE", "dfdest", "2", "dfzset1", "dfzset2"), 2)
        check("MULTI zdiffstore noop watch", c.cmd("MULTI"), "OK")
        check("MULTI zdiffstore noop SET queued", c.cmd("SET", "wtestkey", "v1"), "QUEUED")
        check("EXEC zdiffstore noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wtestkey after zdiffstore noop EXEC", c.cmd("GET", "wtestkey"), "v1")
        check("WATCH zdiffstore change", c.cmd("WATCH", "dfdest"), "OK")
        check("ZDIFFSTORE change", c.cmd("ZDIFFSTORE", "dfdest", "1", "dfzset1"), 4)
        check("MULTI zdiffstore change watch", c.cmd("MULTI"), "OK")
        check("MULTI zdiffstore change SET queued", c.cmd("SET", "wtestkey", "v2"), "QUEUED")
        check("EXEC zdiffstore change watch aborts", c.cmd("EXEC"), None)
        check("wtestkey unchanged after zdiffstore abort", c.cmd("GET", "wtestkey"), "v1")
        # The destination may be one of the inputs: the difference
        # is computed before the destination is overwritten.
        check("ZDIFFSTORE dest is input", c.cmd("ZDIFFSTORE", "dfzset1", "2", "dfzset1", "dfzset2"), 2)
        check("ZDIFFSTORE dest is input range", c.cmd("ZRANGE", "dfzset1", "0", "-1", "WITHSCORES"),
              ["a", "1", "e", "5"])
        check("ZDIFFSTORE cleanup", c.cmd("DEL", "dfzset1", "dfzset2", "dfdest", "strdest3", "wtestkey"), 5)
        # Deleted again: the AOF restart below counts exactly 11 keys.
        check("ZMSCORE cleanup", c.cmd("DEL", "mszset"), 1)
        # HyperLogLog: PFADD / PFCOUNT. A new key takes the elements
        # and reports 1; re-adding the same elements moves no register
        # and reports 0; a new element reports 1 again. Small counts
        # come back exact through linear counting.
        check("PFADD new", c.cmd("PFADD", "hll", "a", "b", "c"), 1)
        check("PFCOUNT three", c.cmd("PFCOUNT", "hll"), 3)
        check("PFADD same", c.cmd("PFADD", "hll", "a", "b", "c"), 0)
        check("PFADD new element", c.cmd("PFADD", "hll", "d"), 1)
        check("PFCOUNT four", c.cmd("PFCOUNT", "hll"), 4)
        check("PFADD dup in one call", c.cmd("PFADD", "hlldup", "a", "a", "a"), 1)
        check("PFCOUNT dup in one call", c.cmd("PFCOUNT", "hlldup"), 1)
        check("PFCOUNT missing", c.cmd("PFCOUNT", "ghosthll"), 0)
        check("PFADD no elements", c.cmd("PFADD", "hll"),
              ("error", "ERR wrong number of arguments for 'pfadd' command"))
        check("PFCOUNT no keys", c.cmd("PFCOUNT"),
              ("error", "ERR wrong number of arguments for 'pfcount' command"))
        # A plain string is not a HyperLogLog value, and a list is the
        # usual wrong type; both errors name the problem.
        check("PFADD plain string", c.cmd("PFADD", "after", "x"),
              ("error", "ERR WRONGTYPE Key is not a valid HyperLogLog string value."))
        check("PFCOUNT plain string", c.cmd("PFCOUNT", "after"),
              ("error", "ERR WRONGTYPE Key is not a valid HyperLogLog string value."))
        check("PFADD list wrongtype", c.cmd("PFADD", "plist", "x"), wrongtype)
        check("PFCOUNT list wrongtype", c.cmd("PFCOUNT", "plist"), wrongtype)
        # PFADD preserves the TTL, as in Redis.
        check("PFADD TTL setup", c.cmd("EXPIRE", "hll", "100"), 1)
        check("PFADD TTL add", c.cmd("PFADD", "hll", "e"), 1)
        check("PFCOUNT five after TTL add", c.cmd("PFCOUNT", "hll"), 5)
        check("TTL survives PFADD", 99 <= c.cmd("TTL", "hll") <= 100, True)
        # PFCOUNT over several keys merges the registers, so the
        # union of two overlapping sets counts each element once.
        # 1000 distinct elements estimate within 5% (the standard
        # error at 2^14 registers is under 1%).
        check("PFADD hll1 thousand",
              c.cmd("PFADD", "hll1", *["user:%d" % i for i in range(1000)]), 1)
        check("PFCOUNT hll1 thousand",
              950 <= c.cmd("PFCOUNT", "hll1") <= 1050, True)
        check("PFADD hll2 thousand overlap",
              c.cmd("PFADD", "hll2", *["user:%d" % i for i in range(500, 1500)]), 1)
        check("PFCOUNT hll2 thousand",
              950 <= c.cmd("PFCOUNT", "hll2") <= 1050, True)
        check("PFCOUNT union fifteen hundred",
              1425 <= c.cmd("PFCOUNT", "hll1", "hll2") <= 1575, True)
        check("PFCOUNT union with missing", c.cmd("PFCOUNT", "hll1", "ghosthll"),
              c.cmd("PFCOUNT", "hll1"))
        # PFMERGE: the registers merge by maximum into the
        # destination, which is created when missing and overwritten
        # when it exists; a missing source counts as empty, and a
        # merge that reproduces the destination exactly is a no-op.
        check("PFADD mhll1", c.cmd("PFADD", "mhll1", "a", "b", "c"), 1)
        check("PFADD mhll2", c.cmd("PFADD", "mhll2", "c", "d", "e"), 1)
        check("PFMERGE new dest", c.cmd("PFMERGE", "mdest", "mhll1", "mhll2"), "OK")
        check("PFCOUNT merged five", c.cmd("PFCOUNT", "mdest"), 5)
        check("PFMERGE dest length", c.cmd("STRLEN", "mdest"), 16388)
        check("PFMERGE sources untouched", c.cmd("PFCOUNT", "mhll1"), 3)
        check("PFMERGE missing source", c.cmd("PFMERGE", "mdest2", "mhll1", "ghosthll"), "OK")
        check("PFCOUNT merged missing source", c.cmd("PFCOUNT", "mdest2"), 3)
        check("PFMERGE all missing", c.cmd("PFMERGE", "mdest3", "ghosthll", "ghosthll2"), "OK")
        check("PFCOUNT merged all missing", c.cmd("PFCOUNT", "mdest3"), 0)
        check("PFMERGE no sources", c.cmd("PFMERGE", "mdest"),
              ("error", "ERR wrong number of arguments for 'pfmerge' command"))
        # A plain string at the destination or a source is an error,
        # as is a list key at either end.
        check("PFMERGE plain string dest", c.cmd("PFMERGE", "after", "mhll1"),
              ("error", "ERR WRONGTYPE Key is not a valid HyperLogLog string value."))
        check("PFMERGE plain string source", c.cmd("PFMERGE", "mdest4", "after"),
              ("error", "ERR WRONGTYPE Key is not a valid HyperLogLog string value."))
        check("PFMERGE list dest", c.cmd("PFMERGE", "plist", "mhll1"), wrongtype)
        check("PFMERGE list source", c.cmd("PFMERGE", "mdest4", "plist"), wrongtype)
        # Merging a destination into itself changes nothing, and a
        # merge that reproduces the destination does not invalidate
        # a WATCH; overwriting a destination clears its TTL.
        check("PFMERGE into itself noop", c.cmd("PFMERGE", "mdest", "mdest"), "OK")
        check("WATCH mdest", c.cmd("WATCH", "mdest"), "OK")
        check("PFMERGE mdest noop", c.cmd("PFMERGE", "mdest", "mhll1", "mhll2"), "OK")
        check("MULTI mdest noop", c.cmd("MULTI"), "OK")
        check("MULTI mdest noop SET queued", c.cmd("SET", "wtestkey3", "v1"), "QUEUED")
        check("EXEC mdest noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wtestkey3 after mdest noop EXEC", c.cmd("GET", "wtestkey3"), "v1")
        check("PFMERGE TTL setup", c.cmd("EXPIRE", "mdest", "100"), 1)
        check("PFMERGE overwrite clears TTL", c.cmd("PFMERGE", "mdest", "mhll2"), "OK")
        check("TTL cleared by PFMERGE", c.cmd("TTL", "mdest"), -1)
        check("PFCOUNT mdest after overwrite", c.cmd("PFCOUNT", "mdest"), 3)
        check("COMMAND lists PFMERGE", "PFMERGE" in c.cmd("COMMAND"), True)
        check("COMMAND lists PFADD", "PFADD" in c.cmd("COMMAND"), True)
        check("COMMAND lists PFCOUNT", "PFCOUNT" in c.cmd("COMMAND"), True)
        # A PFADD that moves no register does not invalidate a WATCH;
        # one that changes a register does.
        check("PFADD hllwatch", c.cmd("PFADD", "hllwatch", "a", "b"), 1)
        check("WATCH hllwatch", c.cmd("WATCH", "hllwatch"), "OK")
        check("PFADD hllwatch noop", c.cmd("PFADD", "hllwatch", "a", "b"), 0)
        check("MULTI hllwatch noop", c.cmd("MULTI"), "OK")
        check("MULTI hllwatch noop SET queued", c.cmd("SET", "wtestkey2", "v1"), "QUEUED")
        check("EXEC hllwatch noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wtestkey2 after hllwatch noop EXEC", c.cmd("GET", "wtestkey2"), "v1")
        check("WATCH hllwatch 2", c.cmd("WATCH", "hllwatch"), "OK")
        check("PFADD hllwatch change", c.cmd("PFADD", "hllwatch", "c"), 1)
        check("MULTI hllwatch change", c.cmd("MULTI"), "OK")
        check("MULTI hllwatch change SET queued", c.cmd("SET", "wtestkey2", "v2"), "QUEUED")
        check("EXEC hllwatch change watch aborts", c.cmd("EXEC"), None)
        check("wtestkey2 unchanged after hllwatch abort", c.cmd("GET", "wtestkey2"), "v1")
        # GEO: GEOADD / GEODIST. A geo set is a sorted set whose
        # scores are 52-bit geohashes, so ZSCORE sees the geohash;
        # GEODIST decodes the members back to coordinates (the
        # centres of their geohash cells, as in Redis) and measures
        # the haversine distance. Palermo/Catania are the example
        # from the Redis docs: real Redis answers 166274.1516 m.
        check("GEOADD new", c.cmd("GEOADD", "geo", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania"), 2)
        check("GEODIST Palermo Catania m", c.cmd("GEODIST", "geo", "Palermo", "Catania"), "166274.1516")
        check("GEODIST Palermo Catania km", c.cmd("GEODIST", "geo", "Palermo", "Catania", "km"), "166.2742")
        check("GEODIST Palermo Catania ft", c.cmd("GEODIST", "geo", "Palermo", "Catania", "ft"), "545518.8700")
        check("GEODIST Palermo Catania mi", c.cmd("GEODIST", "geo", "Palermo", "Catania", "mi"), "103.3180")
        check("GEODIST same member", c.cmd("GEODIST", "geo", "Palermo", "Palermo"), "0.0000")
        check("GEODIST missing member", c.cmd("GEODIST", "geo", "Palermo", "Rome"), None)
        check("GEODIST missing key", c.cmd("GEODIST", "ghostgeo", "Palermo", "Catania"), None)
        check("GEODIST bad unit", c.cmd("GEODIST", "geo", "Palermo", "Catania", "parsecs"),
              ("error", "ERR unsupported unit provided. please use m, km, ft, mi"))
        check("GEODIST no members", c.cmd("GEODIST", "geo", "Palermo"),
              ("error", "ERR wrong number of arguments for 'geodist' command"))
        # The score is the 52-bit geohash itself, visible through
        # the sorted-set commands, as in Redis.
        check("GEOADD ZSCORE Palermo", c.cmd("ZSCORE", "geo", "Palermo"), "3479099956230698")
        check("GEOADD ZSCORE Catania", c.cmd("ZSCORE", "geo", "Catania"), "3479447370796909")
        check("GEOADD ZCARD", c.cmd("ZCARD", "geo"), 2)
        # GEOPOS answers the decoded cell centres, as in real Redis
        # (longitude first, then latitude, each a bulk string).
        check("GEOPOS Palermo Catania", c.cmd("GEOPOS", "geo", "Palermo", "Catania"),
              [["13.361389338970184", "38.115556395496299"],
               ["15.087267458438873", "37.502668423331613"]])
        check("GEOPOS single", c.cmd("GEOPOS", "geo", "Palermo"),
              [["13.361389338970184", "38.115556395496299"]])
        check("GEOPOS missing member", c.cmd("GEOPOS", "geo", "Palermo", "Rome"),
              [["13.361389338970184", "38.115556395496299"], None])
        check("GEOPOS missing key", c.cmd("GEOPOS", "ghostgeo", "Palermo", "Catania"),
              [None, None])
        check("GEOPOS no members", c.cmd("GEOPOS", "geo"),
              ("error", "ERR wrong number of arguments for 'geopos' command"))
        check("GEOPOS list wrongtype", c.cmd("GEOPOS", "plist", "x"), wrongtype)
        # GEOHASH answers the 11-character base32 geohash, as in
        # real Redis — Palermo/Catania are Redis's own example
        # values, and the last character is always '0' (52 bits
        # cannot fill the 55 an 11-character string holds).
        check("GEOHASH Palermo Catania", c.cmd("GEOHASH", "geo", "Palermo", "Catania"),
              ["sqc8b49rny0", "sqdtr74hyu0"])
        check("GEOHASH single", c.cmd("GEOHASH", "geo", "Palermo"), ["sqc8b49rny0"])
        check("GEOHASH missing member", c.cmd("GEOHASH", "geo", "Palermo", "Rome"),
              ["sqc8b49rny0", None])
        check("GEOHASH missing key", c.cmd("GEOHASH", "ghostgeo", "Palermo"), [None])
        check("GEOHASH no members", c.cmd("GEOHASH", "geo"),
              ("error", "ERR wrong number of arguments for 'geohash' command"))
        check("GEOHASH list wrongtype", c.cmd("GEOHASH", "plist", "x"), wrongtype)
        # A member of a plain sorted set decodes whatever score it
        # holds, as in Redis — but a score that is not a geohash
        # (0, or negative) has no position.
        check("GEOPOS plain zset setup", c.cmd("ZADD", "geoz", "3479099956230698", "Palermo", "0", "zero", "-5", "neg"), 3)
        check("GEOPOS plain zset", c.cmd("GEOPOS", "geoz", "Palermo"),
              [["13.361389338970184", "38.115556395496299"]])
        check("GEOHASH plain zset", c.cmd("GEOHASH", "geoz", "Palermo"), ["sqc8b49rny0"])
        check("GEOPOS zero score", c.cmd("GEOPOS", "geoz", "zero"), [None])
        check("GEOHASH zero score", c.cmd("GEOHASH", "geoz", "zero"), [None])
        check("GEOPOS negative score", c.cmd("GEOPOS", "geoz", "neg"), [None])
        check("GEOHASH negative score", c.cmd("GEOHASH", "geoz", "neg"), [None])
        check("GEOPOS plain zset cleanup", c.cmd("DEL", "geoz"), 1)
        # Re-adding a member at its current coordinates is a no-op
        # (0 added, no WATCH invalidation); moving it updates the
        # score and answers 0 too, since it was not newly added.
        check("GEOADD same coords", c.cmd("GEOADD", "geo", "13.361389", "38.115556", "Palermo"), 0)
        check("GEOADD move member", c.cmd("GEOADD", "geo", "13.5", "38.2", "Palermo"), 0)
        check("GEODIST after move differs", c.cmd("GEODIST", "geo", "Palermo", "Catania") != "166274.1516", True)
        check("GEOADD move back", c.cmd("GEOADD", "geo", "13.361389", "38.115556", "Palermo"), 0)
        check("GEODIST back to exact", c.cmd("GEODIST", "geo", "Palermo", "Catania"), "166274.1516")
        # Bad coordinates: out of range, not a number, and the wrong
        # argument count; a bad triple in a multi-member call adds
        # nothing, since every coordinate is parsed first.
        check("GEOADD bad lon", c.cmd("GEOADD", "geo", "200", "38.1", "Nowhere"),
              ("error", "ERR invalid longitude,latitude pair 200,38.1"))
        check("GEOADD bad lat", c.cmd("GEOADD", "geo", "13.3", "90", "Nowhere"),
              ("error", "ERR invalid longitude,latitude pair 13.3,90"))
        check("GEOADD bad number", c.cmd("GEOADD", "geo", "abc", "38.1", "Nowhere"),
              ("error", "ERR value is not a valid float"))
        check("GEOADD wrong argc", c.cmd("GEOADD", "geo", "13.3", "38.1"),
              ("error", "ERR wrong number of arguments for 'geoadd' command"))
        check("GEOADD partial apply", c.cmd("GEOADD", "geo2", "13.3", "38.1", "A", "200", "38.1", "B"),
              ("error", "ERR invalid longitude,latitude pair 200,38.1"))
        check("GEOADD partial apply adds nothing", c.cmd("ZCARD", "geo2"), 0)
        check("GEOADD list wrongtype", c.cmd("GEOADD", "plist", "13.3", "38.1", "x"), wrongtype)
        check("GEODIST list wrongtype", c.cmd("GEODIST", "plist", "x", "y"), wrongtype)
        # GEOADD preserves the TTL, as in Redis.
        check("GEOADD TTL setup", c.cmd("EXPIRE", "geo", "100"), 1)
        check("GEOADD TTL add", c.cmd("GEOADD", "geo", "12.5", "41.9", "Rome"), 1)
        check("GEOADD TTL member", c.cmd("GEODIST", "geo", "Palermo", "Rome") is not None, True)
        check("TTL survives GEOADD", 99 <= c.cmd("TTL", "geo") <= 100, True)
        # A no-op GEOADD does not invalidate a WATCH; a move does.
        check("GEOADD WATCH setup", c.cmd("WATCH", "geo"), "OK")
        check("GEOADD WATCH noop", c.cmd("GEOADD", "geo", "13.361389", "38.115556", "Palermo"), 0)
        check("MULTI geo noop", c.cmd("MULTI"), "OK")
        check("MULTI geo noop SET queued", c.cmd("SET", "wtestkey4", "v1"), "QUEUED")
        check("EXEC geo noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wtestkey4 after geo noop EXEC", c.cmd("GET", "wtestkey4"), "v1")
        check("GEOADD WATCH setup 2", c.cmd("WATCH", "geo"), "OK")
        check("GEOADD WATCH move", c.cmd("GEOADD", "geo", "13.5", "38.2", "Palermo"), 0)
        check("MULTI geo move", c.cmd("MULTI"), "OK")
        check("MULTI geo move SET queued", c.cmd("SET", "wtestkey4", "v2"), "QUEUED")
        check("EXEC geo move watch aborts", c.cmd("EXEC"), None)
        check("wtestkey4 unchanged after geo abort", c.cmd("GET", "wtestkey4"), "v1")
        check("COMMAND lists GEOADD", "GEOADD" in c.cmd("COMMAND"), True)
        check("COMMAND lists GEODIST", "GEODIST" in c.cmd("COMMAND"), True)
        check("COMMAND lists GEOPOS", "GEOPOS" in c.cmd("COMMAND"), True)
        check("COMMAND lists GEOHASH", "GEOHASH" in c.cmd("COMMAND"), True)
        # GEOADD NX / XX / CH options, as in Redis: NX adds only
        # new members, XX updates only existing ones, CH counts
        # changed members (added plus updated) instead of only new
        # ones, and NX with XX is an error.
        check("GEOADD NX new", c.cmd("GEOADD", "geoo", "NX", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania"), 2)
        check("GEOADD NX existing skipped", c.cmd("GEOADD", "geoo", "NX", "13.5", "38.2", "Palermo", "15.5", "37.5", "Catania"), 0)
        check("GEOADD NX skipped move", c.cmd("GEODIST", "geoo", "Palermo", "Catania"), "166274.1516")
        check("GEOADD XX new skipped", c.cmd("GEOADD", "geoo", "XX", "12.5", "41.9", "Rome"), 0)
        check("GEOADD XX skipped member absent", c.cmd("GEOPOS", "geoo", "Rome"), [None])
        check("GEOADD XX move", c.cmd("GEOADD", "geoo", "XX", "13.5", "38.2", "Palermo"), 0)
        check("GEOADD XX move changed dist", c.cmd("GEODIST", "geoo", "Palermo", "Catania") != "166274.1516", True)
        check("GEOADD XX move back", c.cmd("GEOADD", "geoo", "XX", "13.361389", "38.115556", "Palermo"), 0)
        check("GEOADD XX move back exact", c.cmd("GEODIST", "geoo", "Palermo", "Catania"), "166274.1516")
        check("GEOADD CH new", c.cmd("GEOADD", "geoo", "CH", "12.5", "41.9", "Rome"), 1)
        check("GEOADD CH update", c.cmd("GEOADD", "geoo", "CH", "13.5", "38.2", "Palermo"), 1)
        check("GEOADD CH mixed", c.cmd("GEOADD", "geoo", "CH", "13.361389", "38.115556", "Palermo", "12.6", "42.0", "Rome", "10.0", "45.0", "Milan"), 3)
        check("GEOADD CH no-op same coords", c.cmd("GEOADD", "geoo", "CH", "13.361389", "38.115556", "Palermo"), 0)
        check("GEOADD NX CH new", c.cmd("GEOADD", "geoo", "NX", "CH", "11.0", "46.0", "Turin"), 1)
        check("GEOADD NX CH existing", c.cmd("GEOADD", "geoo", "NX", "CH", "11.5", "46.5", "Turin"), 0)
        check("GEOADD XX CH update", c.cmd("GEOADD", "geoo", "XX", "CH", "11.5", "46.5", "Turin"), 1)
        check("GEOADD NX XX conflict", c.cmd("GEOADD", "geoo", "NX", "XX", "13.3", "38.1", "A"),
              ("error", "ERR XX and NX options at the same time are not compatible"))
        check("GEOADD XX NX conflict", c.cmd("GEOADD", "geoo", "XX", "NX", "13.3", "38.1", "A"),
              ("error", "ERR XX and NX options at the same time are not compatible"))
        check("GEOADD options only", c.cmd("GEOADD", "geoo", "NX"),
              ("error", "ERR wrong number of arguments for 'geoadd' command"))
        check("GEOADD options bad triple", c.cmd("GEOADD", "geoo", "NX", "13.3", "38.1"),
              ("error", "ERR wrong number of arguments for 'geoadd' command"))
        # A duplicate member in one call: the second triple sees the
        # member the first triple just added, so NX skips it and the
        # first coordinates win.
        check("GEOADD NX dup in one call", c.cmd("GEOADD", "geoo", "NX", "9.0", "44.0", "Genoa", "9.5", "44.5", "Genoa"), 1)
        check("GEOADD dup control", c.cmd("GEOADD", "geoo3", "9.0", "44.0", "Genoa"), 1)
        check("GEOADD NX dup first wins", c.cmd("GEOPOS", "geoo", "Genoa"), c.cmd("GEOPOS", "geoo3", "Genoa"))
        check("GEOADD nx lowercase", c.cmd("GEOADD", "geoo", "nx", "8.0", "43.0", "Pisa"), 1)
        check("GEOADD options ZCARD", c.cmd("ZCARD", "geoo"), 7)
        check("GEOADD NX list wrongtype", c.cmd("GEOADD", "plist", "NX", "13.3", "38.1", "x"), wrongtype)
        # A no-op update under XX does not invalidate a WATCH, like
        # the plain same-coordinates re-add.
        check("GEOADD XX WATCH setup", c.cmd("WATCH", "geoo"), "OK")
        check("GEOADD XX WATCH noop", c.cmd("GEOADD", "geoo", "XX", "13.361389", "38.115556", "Palermo"), 0)
        check("MULTI geo XX noop", c.cmd("MULTI"), "OK")
        check("MULTI geo XX noop SET queued", c.cmd("SET", "wtestkey5", "v1"), "QUEUED")
        check("EXEC geo XX noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wtestkey5 after geo XX noop EXEC", c.cmd("GET", "wtestkey5"), "v1")
        # GEOSEARCH / GEORADIUS / GEORADIUSBYMEMBER. geos holds
        # Palermo, Catania and Rome; the centre (15, 37) is about
        # 56 km from Catania and 190 km from Palermo, and Rome is
        # far outside 200 km.
        check("GEOADD geos", c.cmd("GEOADD", "geos", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania", "12.5", "41.9", "Rome"), 3)
        check("GEOSEARCH byradius ASC", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC"), ["Catania", "Palermo"])
        check("GEOSEARCH byradius DESC", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "DESC"), ["Palermo", "Catania"])
        check("GEOSEARCH byradius default order", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km"), ["Catania", "Palermo"])
        check("GEOSEARCH byradius 100km", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "100", "km"), ["Catania"])
        check("GEOSEARCH byradius COUNT 1", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC", "COUNT", "1"), ["Catania"])
        # COUNT ... ANY takes the first hit in (score, member) order
        # without sorting: Palermo's geohash score is the smaller one.
        check("GEOSEARCH byradius COUNT 1 ANY", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "COUNT", "1", "ANY"), ["Palermo"])
        check("GEOSEARCH withdist", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC", "WITHDIST"), [["Catania", "56.4413"], ["Palermo", "190.4424"]])
        check("GEOSEARCH withdist withhash withcoord", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC", "WITHDIST", "WITHHASH", "WITHCOORD"),
              [["Catania", "56.4413", 3479447370796909, ["15.087267458438873", "37.502668423331613"]],
               ["Palermo", "190.4424", 3479099956230698, ["13.361389338970184", "38.115556395496299"]]])
        check("GEOSEARCH bybox 400km", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYBOX", "400", "400", "km", "ASC"), ["Catania", "Palermo"])
        check("GEOSEARCH bybox 120km", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYBOX", "120", "120", "km", "ASC"), ["Catania"])
        check("GEOSEARCH bybox 100km empty", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYBOX", "100", "100", "km", "ASC"), [])
        check("GEOSEARCH frommember", c.cmd("GEOSEARCH", "geos", "FROMMEMBER", "Palermo", "BYRADIUS", "200", "km", "ASC", "WITHDIST"), [["Palermo", "0.0000"], ["Catania", "166.2742"]])
        check("GEOSEARCH frommember missing", c.cmd("GEOSEARCH", "geos", "FROMMEMBER", "Ghost", "BYRADIUS", "200", "km"),
              ("error", "ERR could not decode requested zset member"))
        check("GEOSEARCH missing key", c.cmd("GEOSEARCH", "ghostgeo", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km"), [])
        check("GEOSEARCH no shape", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37"),
              ("error", "ERR wrong number of arguments for 'geosearch' command"))
        check("GEOSEARCH no shape syntax", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "ASC"),
              ("error", "ERR syntax error"))
        check("GEOSEARCH bogus option", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "BOGUS"),
              ("error", "ERR syntax error"))
        check("GEOSEARCH both froms", c.cmd("GEOSEARCH", "geos", "FROMMEMBER", "Palermo", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km"),
              ("error", "ERR syntax error"))
        check("GEOSEARCH both sorts", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC", "DESC"),
              ("error", "ERR syntax error"))
        check("GEOSEARCH negative radius", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "-5", "km"),
              ("error", "ERR value is out of range, must be positive"))
        check("GEOSEARCH bad unit", c.cmd("GEOSEARCH", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "parsecs"),
              ("error", "ERR unsupported unit provided. please use m, km, ft, mi"))
        check("GEOSEARCH list wrongtype", c.cmd("GEOSEARCH", "plist", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km"), wrongtype)
        check("GEORADIUS", c.cmd("GEORADIUS", "geos", "15", "37", "200", "km", "ASC"), ["Catania", "Palermo"])
        check("GEORADIUSBYMEMBER", c.cmd("GEORADIUSBYMEMBER", "geos", "Palermo", "200", "km", "ASC"), ["Palermo", "Catania"])
        check("GEORADIUSBYMEMBER missing", c.cmd("GEORADIUSBYMEMBER", "geos", "Ghost", "200", "km"),
              ("error", "ERR could not decode requested zset member"))
        check("GEORADIUS STORE", c.cmd("GEORADIUS", "geos", "15", "37", "200", "km", "STORE", "geodest"), 2)
        check("GEORADIUS STORE zrange", c.cmd("ZRANGE", "geodest", "0", "-1", "WITHSCORES"), ["Palermo", "3479099956230698", "Catania", "3479447370796909"])
        check("GEORADIUS STOREDIST", c.cmd("GEORADIUS", "geos", "15", "37", "200", "km", "STOREDIST", "geodist"), 2)
        check("GEORADIUS STOREDIST zrange", c.cmd("ZRANGE", "geodist", "0", "-1", "WITHSCORES"), ["Catania", "56.441257870156797", "Palermo", "190.44242984775795"])
        # GEOSEARCHSTORE writes the same search to a destination
        # sorted set, as in real Redis: geohash scores by default,
        # distances in the shape's unit with STOREDIST.
        check("GEOSEARCHSTORE", c.cmd("GEOSEARCHSTORE", "gsdest", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "ASC"), 2)
        check("GEOSEARCHSTORE zrange", c.cmd("ZRANGE", "gsdest", "0", "-1", "WITHSCORES"), ["Palermo", "3479099956230698", "Catania", "3479447370796909"])
        check("GEOSEARCHSTORE STOREDIST", c.cmd("GEOSEARCHSTORE", "gsdist", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "STOREDIST"), 2)
        check("GEOSEARCHSTORE STOREDIST zrange", c.cmd("ZRANGE", "gsdist", "0", "-1", "WITHSCORES"), ["Catania", "56.441257870156797", "Palermo", "190.44242984775795"])
        check("GEOSEARCHSTORE bybox", c.cmd("GEOSEARCHSTORE", "gsdest", "geos", "FROMLONLAT", "15", "37", "BYBOX", "400", "400", "km"), 2)
        check("GEOSEARCHSTORE frommember", c.cmd("GEOSEARCHSTORE", "gsdest", "geos", "FROMMEMBER", "Palermo", "BYRADIUS", "200", "km"), 2)
        check("GEOSEARCHSTORE count", c.cmd("GEOSEARCHSTORE", "gsdest", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "COUNT", "1"), 1)
        check("GEOSEARCHSTORE count one", c.cmd("ZRANGE", "gsdest", "0", "-1"), ["Catania"])
        check("GEOSEARCHSTORE withdist error", c.cmd("GEOSEARCHSTORE", "gsdest", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km", "WITHDIST"),
              ("error", "ERR syntax error"))
        check("GEOSEARCHSTORE TTL setup", c.cmd("EXPIRE", "gsdest", "100"), 1)
        check("GEOSEARCHSTORE overwrites TTL", c.cmd("GEOSEARCHSTORE", "gsdest", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km"), 2)
        check("GEOSEARCHSTORE TTL cleared", c.cmd("TTL", "gsdest"), -1)
        check("GEOSEARCHSTORE empty", c.cmd("GEOSEARCHSTORE", "gsdest", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "1", "km"), 0)
        check("GEOSEARCHSTORE empty deletes dest", c.cmd("EXISTS", "gsdest"), 0)
        check("GEOSEARCHSTORE empty missing dest", c.cmd("GEOSEARCHSTORE", "gsnew", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "1", "km"), 0)
        check("GEOSEARCHSTORE empty missing dest gone", c.cmd("EXISTS", "gsnew"), 0)
        check("GEOSEARCHSTORE refill", c.cmd("GEOSEARCHSTORE", "gsdest", "geos", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km"), 2)
        # The destination may be the source key itself.
        check("GEOSEARCHSTORE self setup", c.cmd("GEOADD", "gsself", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania", "12.5", "41.9", "Rome"), 3)
        check("GEOSEARCHSTORE self", c.cmd("GEOSEARCHSTORE", "gsself", "gsself", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km"), 2)
        check("GEOSEARCHSTORE self members", c.cmd("ZRANGE", "gsself", "0", "-1"), ["Palermo", "Catania"])
        check("GEOSEARCHSTORE list wrongtype", c.cmd("GEOSEARCHSTORE", "gsdest", "plist", "FROMLONLAT", "15", "37", "BYRADIUS", "200", "km"), wrongtype)
        check("COMMAND lists GEOSEARCHSTORE", "GEOSEARCHSTORE" in c.cmd("COMMAND"), True)
        check("GEORADIUS STORE withdist error", c.cmd("GEORADIUS", "geos", "15", "37", "200", "km", "STORE", "geodest", "WITHDIST"),
              ("error", "ERR STORE option is not compatible with WITHDIST, WITHCOORD and WITHHASH options"))
        check("GEORADIUS STORE empty", c.cmd("GEORADIUS", "geos", "15", "37", "1", "km", "STORE", "geoempty"), 0)
        check("GEORADIUS STORE empty creates nothing", c.cmd("EXISTS", "geoempty"), 0)
        check("GEORADIUS list wrongtype", c.cmd("GEORADIUS", "plist", "15", "37", "200", "km"), wrongtype)
        check("COMMAND lists GEOSEARCH", "GEOSEARCH" in c.cmd("COMMAND"), True)
        check("COMMAND lists GEORADIUS", "GEORADIUS" in c.cmd("COMMAND"), True)
        check("COMMAND lists GEORADIUSBYMEMBER", "GEORADIUSBYMEMBER" in c.cmd("COMMAND"), True)
        # GEORADIUS_RO / GEORADIUSBYMEMBER_RO are the same search
        # but read-only: WITH* / COUNT / ASC / DESC all work, while
        # STORE and STOREDIST are refused and write nothing.
        check("GEORADIUS_RO", c.cmd("GEORADIUS_RO", "geos", "15", "37", "200", "km", "ASC"), ["Catania", "Palermo"])
        check("GEORADIUS_RO DESC", c.cmd("GEORADIUS_RO", "geos", "15", "37", "200", "km", "DESC"), ["Palermo", "Catania"])
        check("GEORADIUS_RO withdist", c.cmd("GEORADIUS_RO", "geos", "15", "37", "200", "km", "ASC", "WITHDIST"), [["Catania", "56.4413"], ["Palermo", "190.4424"]])
        check("GEORADIUS_RO withdist withhash withcoord", c.cmd("GEORADIUS_RO", "geos", "15", "37", "200", "km", "ASC", "WITHDIST", "WITHHASH", "WITHCOORD"),
              [["Catania", "56.4413", 3479447370796909, ["15.087267458438873", "37.502668423331613"]],
               ["Palermo", "190.4424", 3479099956230698, ["13.361389338970184", "38.115556395496299"]]])
        check("GEORADIUS_RO COUNT 1", c.cmd("GEORADIUS_RO", "geos", "15", "37", "200", "km", "ASC", "COUNT", "1"), ["Catania"])
        check("GEORADIUS_RO COUNT 1 ANY", c.cmd("GEORADIUS_RO", "geos", "15", "37", "200", "km", "COUNT", "1", "ANY"), ["Palermo"])
        check("GEORADIUS_RO missing key", c.cmd("GEORADIUS_RO", "ghostgeo", "15", "37", "200", "km"), [])
        check("GEORADIUS_RO list wrongtype", c.cmd("GEORADIUS_RO", "plist", "15", "37", "200", "km"), wrongtype)
        check("GEORADIUS_RO STORE refused", c.cmd("GEORADIUS_RO", "geos", "15", "37", "200", "km", "STORE", "rodest"),
              ("error", "ERR STORE and STOREDIST are not compatible with the read-only variant"))
        check("GEORADIUS_RO STORE wrote nothing", c.cmd("EXISTS", "rodest"), 0)
        check("GEORADIUS_RO STOREDIST refused", c.cmd("GEORADIUS_RO", "geos", "15", "37", "200", "km", "STOREDIST", "rodist"),
              ("error", "ERR STORE and STOREDIST are not compatible with the read-only variant"))
        check("GEORADIUS_RO STOREDIST wrote nothing", c.cmd("EXISTS", "rodist"), 0)
        check("GEORADIUSBYMEMBER_RO", c.cmd("GEORADIUSBYMEMBER_RO", "geos", "Palermo", "200", "km", "ASC"), ["Palermo", "Catania"])
        check("GEORADIUSBYMEMBER_RO withdist", c.cmd("GEORADIUSBYMEMBER_RO", "geos", "Palermo", "200", "km", "ASC", "WITHDIST"), [["Palermo", "0.0000"], ["Catania", "166.2742"]])
        check("GEORADIUSBYMEMBER_RO missing", c.cmd("GEORADIUSBYMEMBER_RO", "geos", "Ghost", "200", "km"),
              ("error", "ERR could not decode requested zset member"))
        check("GEORADIUSBYMEMBER_RO STORE refused", c.cmd("GEORADIUSBYMEMBER_RO", "geos", "Palermo", "200", "km", "STORE", "rodest"),
              ("error", "ERR STORE and STOREDIST are not compatible with the read-only variant"))
        check("GEORADIUSBYMEMBER_RO STORE wrote nothing", c.cmd("EXISTS", "rodest"), 0)
        check("COMMAND lists GEORADIUS_RO", "GEORADIUS_RO" in c.cmd("COMMAND"), True)
        check("COMMAND lists GEORADIUSBYMEMBER_RO", "GEORADIUSBYMEMBER_RO" in c.cmd("COMMAND"), True)
        # GEOSEARCH bounding-box pre-filter: the scan skips the
        # haversine for members outside the shape's lat/lon box, so
        # a worldwide set with a small search must answer exactly
        # what the unfiltered scan would. Expected sets are computed
        # here with the same haversine and degree-box rules, over
        # the coordinates as added (a geohash cell centre is under
        # a metre from the added coordinate, and every member sits
        # at least 5 km from a shape boundary, so the shift cannot
        # flip membership). The high-latitude circle is the sharp
        # case: (55, 85) is 914 km from (0, 80) but 55 degrees of
        # longitude away, past the bound a naive cos(centre-lat)
        # longitude half-extent would give (about 52 degrees) —
        # the filter must bound by the latitude nearest the pole
        # the circle reaches instead, or it would lose the member.
        geo_world = [("origin", 0.0, 0.0), ("near_east", 0.5, 0.0),
                     ("near_north", 0.0, 0.5), ("mid", 1.5, 1.0),
                     ("far", 10.0, 10.0), ("antipode", -170.0, -60.0),
                     ("poleward", 55.0, 85.0), ("poleward_out", 70.0, 85.0),
                     ("anti_west", -179.9, 0.0), ("anti_east", 179.9, 0.0),
                     ("anti_out", 179.0, 0.0)]
        for glon in range(-180, 181, 30):
            for glat in range(-60, 61, 30):
                geo_world.append((f"g{glon}_{glat}", float(glon), float(glat)))
        geo_args = []
        for name, lon, lat in geo_world:
            geo_args += [str(lon), str(lat), name]
        check("GEOADD geoworld", c.cmd("GEOADD", "geoworld", *geo_args), len(geo_world))
        earth_r = 6372797.560856
        def geo_dist(lon1, lat1, lon2, lat2):
            p1, p2 = math.radians(lat1), math.radians(lat2)
            a = (math.sin(math.radians(lat2 - lat1) / 2) ** 2 +
                 math.cos(p1) * math.cos(p2) *
                 math.sin(math.radians(lon2 - lon1) / 2) ** 2)
            return 2 * earth_r * math.asin(min(1.0, math.sqrt(a)))
        def geo_circle(clon, clat, radius_m, desc=False):
            hits = [(n, geo_dist(clon, clat, lo, la))
                    for n, lo, la in geo_world]
            hits = [h for h in hits if h[1] <= radius_m]
            hits.sort(key=lambda h: (-h[1], h[0]) if desc else (h[1], h[0]))
            return [h[0] for h in hits]
        def geo_box(clon, clat, width_m, height_m):
            m_per_deg = math.pi * earth_r / 180.0
            lat_half = (height_m / 2.0) / m_per_deg
            lon_half = (width_m / 2.0) / (m_per_deg * math.cos(math.radians(clat)))
            hits = []
            for n, lo, la in geo_world:
                dlon = abs(lo - clon)
                if dlon > 180.0:
                    dlon = 360.0 - dlon
                if abs(la - clat) <= lat_half and dlon <= lon_half:
                    hits.append((n, geo_dist(clon, clat, lo, la)))
            hits.sort(key=lambda h: (h[1], h[0]))
            return [h[0] for h in hits]
        # Membership is compared as a set: members at exactly equal
        # haversine distances (near_east / near_north, the symmetric
        # grid pairs) tie in Python but their decoded cell centres
        # differ by under a metre, so cinder's distance order among
        # them is not the name order — the pre-filter's property is
        # membership, and ordering is already covered above.
        check("GEOSEARCH prefilter circle 100km",
              sorted(c.cmd("GEOSEARCH", "geoworld", "FROMLONLAT", "0", "0", "BYRADIUS", "100", "km", "ASC")),
              sorted(geo_circle(0.0, 0.0, 100000.0)))
        check("GEOSEARCH prefilter circle 100km DESC",
              sorted(c.cmd("GEOSEARCH", "geoworld", "FROMLONLAT", "0", "0", "BYRADIUS", "100", "km", "DESC")),
              sorted(geo_circle(0.0, 0.0, 100000.0, desc=True)))
        check("GEOSEARCH prefilter high-lat circle",
              sorted(c.cmd("GEOSEARCH", "geoworld", "FROMLONLAT", "0", "80", "BYRADIUS", "1000", "km", "ASC")),
              sorted(geo_circle(0.0, 80.0, 1000000.0)))
        check("GEOSEARCH prefilter antimeridian box",
              sorted(c.cmd("GEOSEARCH", "geoworld", "FROMLONLAT", "179.95", "0", "BYBOX", "200", "200", "km", "ASC")),
              sorted(geo_box(179.95, 0.0, 200000.0, 200000.0)))
        check("GEOSEARCH prefilter whole earth",
              sorted(c.cmd("GEOSEARCH", "geoworld", "FROMLONLAT", "0", "0", "BYRADIUS", "20020", "km", "ASC")),
              sorted(geo_circle(0.0, 0.0, 20020000.0)))
        check("GEORADIUS prefilter high-lat circle",
              sorted(c.cmd("GEORADIUS", "geoworld", "0", "80", "1000", "km", "ASC")),
              sorted(geo_circle(0.0, 80.0, 1000000.0)))
        check("GEOSEARCHSTORE prefilter high-lat circle",
              c.cmd("GEOSEARCHSTORE", "geoworld_dest", "geoworld", "FROMLONLAT", "0", "80", "BYRADIUS", "1000", "km"), 1)
        check("GEOSEARCHSTORE prefilter stored", c.cmd("ZRANGE", "geoworld_dest", "0", "-1"), ["poleward"])
        # Geohash-cell pruning (0.93.0): the search scans only the
        # score ranges of the cells covering the shape, instead of
        # decoding every member. A seeded random worldwide set,
        # with expected membership computed from the members'
        # decoded positions (GEOPOS), so a cell centre sitting
        # near a shape boundary cannot flip a result — the
        # reference uses the same positions the server tests.
        rnd = random.Random(20261204)
        geo_rand = []
        for i in range(2000):
            geo_rand.append((f"r{i}", rnd.uniform(-180, 180),
                             rnd.uniform(-85, 85)))
        rand_args = []
        for name, lon, lat in geo_rand:
            rand_args += [f"{lon:.6f}", f"{lat:.6f}", name]
        # In batches of 500: one 2000-member GEOADD is ~80 KiB, past
        # the server's 64 KiB per-client input buffer, so the
        # connection would be dropped.
        rand_added = 0
        for i in range(0, len(rand_args), 1500):
            rand_added += c.cmd("GEOADD", "georand", *rand_args[i:i + 1500])
        check("GEOADD georand", rand_added, len(geo_rand))
        rand_pos = {}
        pos = c.cmd("GEOPOS", "georand", *[n for n, _, _ in geo_rand])
        for (name, _, _), p in zip(geo_rand, pos):
            rand_pos[name] = (float(p[0]), float(p[1]))
        def geo_rand_circle(clon, clat, radius_m, desc=False):
            hits = [(n, geo_dist(clon, clat, lo, la))
                    for n, (lo, la) in rand_pos.items()]
            hits = [h for h in hits if h[1] <= radius_m]
            hits.sort(key=lambda h: (-h[1], h[0]) if desc else (h[1], h[0]))
            return [h[0] for h in hits]
        def geo_rand_box(clon, clat, width_m, height_m):
            m_per_deg = math.pi * earth_r / 180.0
            lat_half = (height_m / 2.0) / m_per_deg
            lon_half = (width_m / 2.0) / (m_per_deg * math.cos(math.radians(clat)))
            hits = []
            for n, (lo, la) in rand_pos.items():
                dlon = abs(lo - clon)
                if dlon > 180.0:
                    dlon = 360.0 - dlon
                if abs(la - clat) <= lat_half and dlon <= lon_half:
                    hits.append((n, geo_dist(clon, clat, lo, la)))
            hits.sort(key=lambda h: (h[1], h[0]))
            return [h[0] for h in hits]
        check("GEOSEARCH pruning tiny circle",
              sorted(c.cmd("GEOSEARCH", "georand", "FROMLONLAT", "0", "0", "BYRADIUS", "100", "km", "ASC")),
              sorted(geo_rand_circle(0.0, 0.0, 100000.0)))
        check("GEOSEARCH pruning wide circle",
              sorted(c.cmd("GEOSEARCH", "georand", "FROMLONLAT", "0", "0", "BYRADIUS", "5000", "km", "ASC")),
              sorted(geo_rand_circle(0.0, 0.0, 5000000.0)))
        check("GEOSEARCH pruning wide circle DESC",
              sorted(c.cmd("GEOSEARCH", "georand", "FROMLONLAT", "0", "0", "BYRADIUS", "5000", "km", "DESC")),
              sorted(geo_rand_circle(0.0, 0.0, 5000000.0, desc=True)))
        check("GEOSEARCH pruning high-lat circle",
              sorted(c.cmd("GEOSEARCH", "georand", "FROMLONLAT", "170", "60", "BYRADIUS", "1000", "km", "ASC")),
              sorted(geo_rand_circle(170.0, 60.0, 1000000.0)))
        check("GEOSEARCH pruning antimeridian circle",
              sorted(c.cmd("GEOSEARCH", "georand", "FROMLONLAT", "-179.5", "0", "BYRADIUS", "200", "km", "ASC")),
              sorted(geo_rand_circle(-179.5, 0.0, 200000.0)))
        check("GEOSEARCH pruning antimeridian box",
              sorted(c.cmd("GEOSEARCH", "georand", "FROMLONLAT", "179.9", "0", "BYBOX", "300", "300", "km", "ASC")),
              sorted(geo_rand_box(179.9, 0.0, 300000.0, 300000.0)))
        check("GEOSEARCH pruning box",
              sorted(c.cmd("GEOSEARCH", "georand", "FROMLONLAT", "-73.9", "40.7", "BYBOX", "400", "400", "km", "ASC")),
              sorted(geo_rand_box(-73.9, 40.7, 400000.0, 400000.0)))
        check("GEOSEARCH pruning COUNT ANY",
              c.cmd("GEOSEARCH", "georand", "FROMLONLAT", "0", "0", "BYRADIUS", "1000", "km", "COUNT", "3", "ANY"),
              [n for n in c.cmd("ZRANGE", "georand", "0", "-1")
               if n in set(geo_rand_circle(0.0, 0.0, 1000000.0))][:3])
        check("GEORADIUS pruning wide circle",
              sorted(c.cmd("GEORADIUS", "georand", "0", "0", "5000", "km", "ASC")),
              sorted(geo_rand_circle(0.0, 0.0, 5000000.0)))
        check("GEOSEARCHSTORE pruning",
              c.cmd("GEOSEARCHSTORE", "georand_dest", "georand", "FROMLONLAT", "170", "60", "BYRADIUS", "1000", "km"),
              len(geo_rand_circle(170.0, 60.0, 1000000.0)))
        check("GEOSEARCHSTORE pruning stored",
              sorted(c.cmd("ZRANGE", "georand_dest", "0", "-1")),
              sorted(geo_rand_circle(170.0, 60.0, 1000000.0)))
        # Members on the encoding edges: longitude exactly 180 and
        # latitude exactly 85.05112878 encode to scores at or above
        # 2^52, outside every geohash cell range, so the search
        # must scan the overflow scores when the shape reaches the
        # top latitude or the antimeridian — or it would lose them.
        check("GEOADD geoedge", c.cmd("GEOADD", "geoedge", "180", "0", "east_edge",
                                      "0", "85.05112878", "north_edge",
                                      "-180", "0", "west_edge",
                                      "0", "-85.05112878", "south_edge"), 4)
        check("GEOSEARCH edge antimeridian",
              sorted(c.cmd("GEOSEARCH", "geoedge", "FROMLONLAT", "179.9", "0", "BYRADIUS", "100", "km")),
              ["east_edge", "west_edge"])
        check("GEOSEARCH edge north",
              c.cmd("GEOSEARCH", "geoedge", "FROMLONLAT", "0", "85", "BYRADIUS", "100", "km"),
              ["north_edge"])
        check("GEOSEARCH edge south",
              c.cmd("GEOSEARCH", "geoedge", "FROMLONLAT", "0", "-85", "BYRADIUS", "100", "km"),
              ["south_edge"])
        # A plain sorted-set member with a score of 1 decodes to a
        # position near (-180, -85.05); a search there must find it
        # through the cell ranges, while scores that do not decode
        # (0, -5) are still skipped.
        check("GEOSEARCH edge plain zset setup",
              c.cmd("ZADD", "geoplain", "1", "one", "0", "zero", "-5", "neg",
                    "3479099956230698", "Palermo"), 4)
        check("GEOSEARCH edge plain zset",
              c.cmd("GEOSEARCH", "geoplain", "FROMLONLAT", "-179.9", "-85", "BYRADIUS", "100", "km"),
              ["one"])
        check("GEOSEARCH pruning cleanup",
              c.cmd("DEL", "georand", "georand_dest", "geoedge", "geoplain"), 4)
        check("GEOSEARCH prefilter cleanup", c.cmd("DEL", "geoworld", "geoworld_dest"), 2)
        check("GEOSEARCH cleanup", c.cmd("DEL", "geos", "geodest", "geodist", "gsdest", "gsdist", "gsself"), 6)
        check("GEO cleanup", c.cmd("DEL", "geo", "geo2", "wtestkey4"), 2)
        # phll stays: the AOF restart below proves a HyperLogLog
        # survives a SHUTDOWN and reload — and phll is itself the
        # product of a PFMERGE, so the restart also proves a merged
        # HyperLogLog replays from the AOF byte-identically.
        # Everything else is cleaned up so the restart still sees
        # its expected key count.
        check("PFADD phll1", c.cmd("PFADD", "phll1", "a", "b"), 1)
        check("PFADD phll2", c.cmd("PFADD", "phll2", "b", "c"), 1)
        check("PFMERGE phll", c.cmd("PFMERGE", "phll", "phll1", "phll2"), "OK")
        check("PFCOUNT phll merged", c.cmd("PFCOUNT", "phll"), 3)
        check("HLL cleanup", c.cmd("DEL", "hll", "hlldup", "hll1", "hll2",
                                    "hllwatch", "wtestkey2", "mhll1", "mhll2",
                                    "mdest", "mdest2", "mdest3", "wtestkey3",
                                    "phll1", "phll2"), 14)
        check("ZREMRANGEBYLEX wrongtype", c.cmd("ZREMRANGEBYLEX", "after", "-", "+"),
              wrongtype)
        check("COMMAND lists ZREMRANGEBYLEX", "ZREMRANGEBYLEX" in c.cmd("COMMAND"), True)
        check("ZREM one", c.cmd("ZREM", "myzset", "b"), 1)
        check("ZCARD after ZREM", c.cmd("ZCARD", "myzset"), 3)
        check("ZRANK removed member", c.cmd("ZRANK", "myzset", "b"), None)
        check("ZREM missing member", c.cmd("ZREM", "myzset", "ghost"), 0)
        check("ZREM multi", c.cmd("ZREM", "myzset", "a", "c", "d"), 3)
        check("ZCARD emptied zset", c.cmd("ZCARD", "myzset"), 0)
        check("EXISTS emptied zset", c.cmd("EXISTS", "myzset"), 0)
        check("ZREM missing key", c.cmd("ZREM", "ghostzset", "a"), 0)
        check("ZRANGE wrong args", c.cmd("ZRANGE", "myzset", "0"),
              ("error", "ERR wrong number of arguments for 'zrange' command"))
        check("ZRANGE bad index", c.cmd("ZRANGE", "myzset", "x", "y"),
              ("error", "ERR value is not an integer or out of range"))
        check("ZRANGE bad option", c.cmd("ZRANGE", "myzset", "0", "-1", "BOGUS"),
              ("error", "ERR syntax error"))
        check("ZREVRANGE wrongtype", c.cmd("ZREVRANGE", "after", "0", "-1"), wrongtype)
        check("ZREM wrongtype", c.cmd("ZREM", "after", "x"), wrongtype)
        check("ZRANK wrongtype", c.cmd("ZRANK", "after", "x"), wrongtype)
        check("ZREVRANK wrongtype", c.cmd("ZREVRANK", "after", "x"), wrongtype)
        check("ZREVRANK wrong args", c.cmd("ZREVRANK", "myzset"),
              ("error", "ERR wrong number of arguments for 'zrevrank' command"))
        check("ZINCRBY wrongtype", c.cmd("ZINCRBY", "after", "1", "x"), wrongtype)
        check("COMMAND lists ZRANGE", "ZRANGE" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZREVRANGE", "ZREVRANGE" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZREM", "ZREM" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZRANK", "ZRANK" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZREVRANK", "ZREVRANK" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZINCRBY", "ZINCRBY" in c.cmd("COMMAND"), True)
        # ZPOPMIN / ZPOPMAX / ZRANDMEMBER. popzset holds a=1, b=2, c=3, d=4.
        check("ZADD popzset", c.cmd("ZADD", "popzset", "1", "a", "2", "b", "3", "c", "4", "d"), 4)
        check("ZPOPMIN one", c.cmd("ZPOPMIN", "popzset"), ["a", "1"])
        check("ZCARD after ZPOPMIN", c.cmd("ZCARD", "popzset"), 3)
        check("ZPOPMIN count", c.cmd("ZPOPMIN", "popzset", "2"), ["b", "2", "c", "3"])
        check("ZPOPMIN rest", c.cmd("ZPOPMIN", "popzset", "10"), ["d", "4"])
        check("EXISTS emptied by ZPOPMIN", c.cmd("EXISTS", "popzset"), 0)
        check("ZPOPMIN missing", c.cmd("ZPOPMIN", "ghostzset"), [])
        check("ZPOPMIN zero count", c.cmd("ZPOPMIN", "popzset", "0"),
              ("error", "ERR value is out of range, must be positive"))
        check("ZPOPMIN negative count", c.cmd("ZPOPMIN", "popzset", "-1"),
              ("error", "ERR value is out of range, must be positive"))
        check("ZPOPMIN bad count", c.cmd("ZPOPMIN", "popzset", "xx"),
              ("error", "ERR value is not an integer or out of range"))
        check("ZPOPMIN wrong args", c.cmd("ZPOPMIN", "popzset", "1", "2"),
              ("error", "ERR wrong number of arguments for 'zpopmin' command"))
        check("ZADD maxzset", c.cmd("ZADD", "maxzset", "1", "a", "2", "b", "3", "c"), 3)
        check("ZPOPMAX one", c.cmd("ZPOPMAX", "maxzset"), ["c", "3"])
        check("ZPOPMAX count", c.cmd("ZPOPMAX", "maxzset", "2"), ["b", "2", "a", "1"])
        check("EXISTS emptied by ZPOPMAX", c.cmd("EXISTS", "maxzset"), 0)
        check("ZPOPMAX missing", c.cmd("ZPOPMAX", "ghostzset"), [])
        check("ZPOPMAX wrongtype", c.cmd("ZPOPMAX", "after", "1"), wrongtype)
        check("ZPOPMIN wrongtype", c.cmd("ZPOPMIN", "after"), wrongtype)
        # ZMPOP. mpz1 holds a=1, b=2, c=3; mpz2 holds x=10, y=20.
        # The reply is [key, [[member, score], ...]], nested pairs
        # unlike ZPOPMIN's flat array, and nil when nothing pops.
        check("ZADD mpz1", c.cmd("ZADD", "mpz1", "1", "a", "2", "b", "3", "c"), 3)
        check("ZADD mpz2", c.cmd("ZADD", "mpz2", "10", "x", "20", "y"), 2)
        check("ZMPOP min first key", c.cmd("ZMPOP", "2", "mpz1", "mpz2", "MIN"),
              ["mpz1", [["a", "1"]]])
        check("ZMPOP max count", c.cmd("ZMPOP", "2", "mpz1", "mpz2", "MAX", "COUNT", "2"),
              ["mpz1", [["c", "3"], ["b", "2"]]])
        check("EXISTS emptied by ZMPOP", c.cmd("EXISTS", "mpz1"), 0)
        check("ZMPOP falls through to next key",
              c.cmd("ZMPOP", "3", "ghostzset", "mpz1", "mpz2", "min", "count", "1"),
              ["mpz2", [["x", "10"]]])
        check("ZMPOP count past end", c.cmd("ZMPOP", "1", "mpz2", "MAX", "COUNT", "99"),
              ["mpz2", [["y", "20"]]])
        check("ZMPOP all missing nil", c.cmd("ZMPOP", "2", "mpz1", "mpz2", "MIN"), None)
        # A wrong-type key before any non-empty set errors and pops
        # nothing; one after the popped key is never looked at.
        check("ZADD mpz3", c.cmd("ZADD", "mpz3", "1", "m", "2", "n"), 2)
        check("ZMPOP wrongtype first", c.cmd("ZMPOP", "2", "after", "mpz3", "MIN"), wrongtype)
        check("ZCARD after ZMPOP wrongtype", c.cmd("ZCARD", "mpz3"), 2)
        check("ZMPOP wrongtype after popped key",
              c.cmd("ZMPOP", "2", "mpz3", "after", "MIN"), ["mpz3", [["m", "1"]]])
        check("ZMPOP no args", c.cmd("ZMPOP"),
              ("error", "ERR wrong number of arguments for 'zmpop' command"))
        check("ZMPOP missing MIN/MAX", c.cmd("ZMPOP", "1", "mpz3"),
              ("error", "ERR wrong number of arguments for 'zmpop' command"))
        check("ZMPOP numkeys too large", c.cmd("ZMPOP", "3", "mpz3", "MIN"),
              ("error", "ERR wrong number of arguments for 'zmpop' command"))
        check("ZMPOP zero numkeys", c.cmd("ZMPOP", "0", "mpz3", "MIN"),
              ("error", "ERR at least 1 input key is needed for 'zmpop' command"))
        check("ZMPOP bad numkeys", c.cmd("ZMPOP", "x", "mpz3", "MIN"),
              ("error", "ERR at least 1 input key is needed for 'zmpop' command"))
        check("ZMPOP bad direction", c.cmd("ZMPOP", "1", "mpz3", "MIDDLE"),
              ("error", "ERR syntax error"))
        check("ZMPOP count missing value", c.cmd("ZMPOP", "1", "mpz3", "MIN", "COUNT"),
              ("error", "ERR syntax error"))
        check("ZMPOP duplicate count",
              c.cmd("ZMPOP", "1", "mpz3", "MIN", "COUNT", "1", "COUNT", "1"),
              ("error", "ERR syntax error"))
        check("ZMPOP bad option", c.cmd("ZMPOP", "1", "mpz3", "MIN", "BOGUS", "1"),
              ("error", "ERR syntax error"))
        check("ZMPOP zero count", c.cmd("ZMPOP", "1", "mpz3", "MIN", "COUNT", "0"),
              ("error", "ERR value is out of range, must be positive"))
        check("ZMPOP negative count", c.cmd("ZMPOP", "1", "mpz3", "MIN", "COUNT", "-1"),
              ("error", "ERR value is out of range, must be positive"))
        check("ZMPOP bad count", c.cmd("ZMPOP", "1", "mpz3", "MIN", "COUNT", "xx"),
              ("error", "ERR value is not an integer or out of range"))
        check("ZCARD after ZMPOP errors", c.cmd("ZCARD", "mpz3"), 1)
        check("COMMAND lists ZMPOP", "ZMPOP" in c.cmd("COMMAND"), True)
        check("COMMAND lists BZMPOP", "BZMPOP" in c.cmd("COMMAND"), True)
        # A nil pop changes nothing and does not invalidate a WATCH;
        # a real pop (here emptying and deleting mpz3) does.
        check("WATCH zmpop nil", c.cmd("WATCH", "mpz3"), "OK")
        check("ZMPOP nil under watch", c.cmd("ZMPOP", "1", "ghostzset", "MIN"), None)
        check("MULTI zmpop nil watch", c.cmd("MULTI"), "OK")
        check("MULTI zmpop nil SET queued", c.cmd("SET", "wzmpop", "v1"), "QUEUED")
        check("EXEC zmpop nil watch runs", c.cmd("EXEC"), ["OK"])
        check("WATCH zmpop real", c.cmd("WATCH", "mpz3"), "OK")
        check("ZMPOP real under watch", c.cmd("ZMPOP", "1", "mpz3", "MIN"),
              ["mpz3", [["n", "2"]]])
        check("MULTI zmpop real watch", c.cmd("MULTI"), "OK")
        check("MULTI zmpop real SET queued", c.cmd("SET", "wzmpop", "v2"), "QUEUED")
        check("EXEC zmpop real watch aborts", c.cmd("EXEC"), None)
        check("wzmpop unchanged after zmpop abort", c.cmd("GET", "wzmpop"), "v1")
        check("ZMPOP cleanup", c.cmd("DEL", "wzmpop"), 1)
        # LMPOP. mpl1 holds a,b,c; mpl2 holds x,y (head first).
        check("RPUSH mpl1", c.cmd("RPUSH", "mpl1", "a", "b", "c"), 3)
        check("RPUSH mpl2", c.cmd("RPUSH", "mpl2", "x", "y"), 2)
        check("LMPOP left first key", c.cmd("LMPOP", "2", "mpl1", "mpl2", "LEFT"),
              ["mpl1", ["a"]])
        check("LMPOP right count", c.cmd("LMPOP", "2", "mpl1", "mpl2", "RIGHT", "COUNT", "2"),
              ["mpl1", ["c", "b"]])
        check("EXISTS emptied by LMPOP", c.cmd("EXISTS", "mpl1"), 0)
        check("LMPOP falls through to next key",
              c.cmd("LMPOP", "3", "ghostlist", "mpl1", "mpl2", "left", "count", "1"),
              ["mpl2", ["x"]])
        check("LMPOP count past end", c.cmd("LMPOP", "1", "mpl2", "RIGHT", "COUNT", "99"),
              ["mpl2", ["y"]])
        check("LMPOP all missing nil", c.cmd("LMPOP", "2", "mpl1", "mpl2", "LEFT"), None)
        check("RPUSH mpl3", c.cmd("RPUSH", "mpl3", "m", "n"), 2)
        check("LMPOP wrongtype first", c.cmd("LMPOP", "2", "after", "mpl3", "LEFT"), wrongtype)
        check("LLEN after LMPOP wrongtype", c.cmd("LLEN", "mpl3"), 2)
        check("LMPOP wrongtype after popped key",
              c.cmd("LMPOP", "2", "mpl3", "after", "LEFT"), ["mpl3", ["m"]])
        check("LMPOP no args", c.cmd("LMPOP"),
              ("error", "ERR wrong number of arguments for 'lmpop' command"))
        check("LMPOP missing LEFT/RIGHT", c.cmd("LMPOP", "1", "mpl3"),
              ("error", "ERR wrong number of arguments for 'lmpop' command"))
        check("LMPOP numkeys too large", c.cmd("LMPOP", "3", "mpl3", "LEFT"),
              ("error", "ERR wrong number of arguments for 'lmpop' command"))
        check("LMPOP zero numkeys", c.cmd("LMPOP", "0", "mpl3", "LEFT"),
              ("error", "ERR at least 1 input key is needed for 'lmpop' command"))
        check("LMPOP bad numkeys", c.cmd("LMPOP", "x", "mpl3", "LEFT"),
              ("error", "ERR at least 1 input key is needed for 'lmpop' command"))
        check("LMPOP bad direction", c.cmd("LMPOP", "1", "mpl3", "MIDDLE"),
              ("error", "ERR syntax error"))
        check("LMPOP count missing value", c.cmd("LMPOP", "1", "mpl3", "LEFT", "COUNT"),
              ("error", "ERR syntax error"))
        check("LMPOP duplicate count",
              c.cmd("LMPOP", "1", "mpl3", "LEFT", "COUNT", "1", "COUNT", "1"),
              ("error", "ERR syntax error"))
        check("LMPOP bad option", c.cmd("LMPOP", "1", "mpl3", "LEFT", "BOGUS", "1"),
              ("error", "ERR syntax error"))
        check("LMPOP zero count", c.cmd("LMPOP", "1", "mpl3", "LEFT", "COUNT", "0"),
              ("error", "ERR value is out of range, must be positive"))
        check("LMPOP negative count", c.cmd("LMPOP", "1", "mpl3", "LEFT", "COUNT", "-1"),
              ("error", "ERR value is out of range, must be positive"))
        check("LMPOP bad count", c.cmd("LMPOP", "1", "mpl3", "LEFT", "COUNT", "xx"),
              ("error", "ERR value is not an integer or out of range"))
        check("LLEN after LMPOP errors", c.cmd("LLEN", "mpl3"), 1)
        check("COMMAND lists LMPOP", "LMPOP" in c.cmd("COMMAND"), True)
        check("COMMAND lists BLMPOP", "BLMPOP" in c.cmd("COMMAND"), True)
        check("WATCH lmpop nil", c.cmd("WATCH", "mpl3"), "OK")
        check("LMPOP nil under watch", c.cmd("LMPOP", "1", "ghostlist", "LEFT"), None)
        check("MULTI lmpop nil watch", c.cmd("MULTI"), "OK")
        check("MULTI lmpop nil SET queued", c.cmd("SET", "wlmpop", "v1"), "QUEUED")
        check("EXEC lmpop nil watch runs", c.cmd("EXEC"), ["OK"])
        check("WATCH lmpop real", c.cmd("WATCH", "mpl3"), "OK")
        check("LMPOP real under watch", c.cmd("LMPOP", "1", "mpl3", "LEFT"),
              ["mpl3", ["n"]])
        check("MULTI lmpop real watch", c.cmd("MULTI"), "OK")
        check("MULTI lmpop real SET queued", c.cmd("SET", "wlmpop", "v2"), "QUEUED")
        check("EXEC lmpop real watch aborts", c.cmd("EXEC"), None)
        check("wlmpop unchanged after lmpop abort", c.cmd("GET", "wlmpop"), "v1")
        check("LMPOP cleanup", c.cmd("DEL", "wlmpop"), 1)
        # BLMPOP/BZMPOP: blocking multi-key pop on the parked-client
        # mechanism. Data already there answers at once, a timeout
        # answers nil after ~the timeout, a push/ZADD from another
        # client wakes a waiter (timeout 0 too, COUNT does not wait
        # for the full count), earlier waiters pop first, a key
        # turning wrong-type while parked is skipped for a later
        # key, disconnecting while parked drops the waiter, and in
        # MULTI it tries once at EXEC instead of blocking.
        check("RPUSH bl1", c.cmd("RPUSH", "bl1", "a", "b"), 2)
        check("BLMPOP immediate", c.cmd("BLMPOP", "5", "2", "ghostlist", "bl1", "LEFT", "COUNT", "2"),
              ["bl1", ["a", "b"]])
        t0 = time.time()
        check("BLMPOP timeout nil", c.cmd("BLMPOP", "0.3", "1", "bl1", "LEFT"), None)
        check("BLMPOP timeout took ~300ms", 0.25 <= time.time() - t0 < 5, True)
        cb = Client(PORT)
        wake = {}
        def blocked_blmpop():
            wake["r"] = cb.cmd("BLMPOP", "5", "2", "bl1", "bl2", "RIGHT", "COUNT", "3")
        bt = threading.Thread(target=blocked_blmpop)
        bt.start()
        time.sleep(0.3)
        check("BLMPOP wake push", c.cmd("RPUSH", "bl2", "x"), 1)
        bt.join(timeout=6)
        check("BLMPOP woken", bt.is_alive(), False)
        check("BLMPOP wake result count not full", wake.get("r"), ["bl2", ["x"]])
        check("BLMPOP blocked client alive", cb.cmd("PING"), "PONG")
        # Two waiters on one key pop in the order they parked.
        wake1, wake2 = {}, {}
        def waiter(store):
            store["r"] = Client(PORT).cmd("BLMPOP", "0", "1", "blq", "LEFT")
        wt1 = threading.Thread(target=waiter, args=(wake1,))
        wt1.start()
        time.sleep(0.3)
        wt2 = threading.Thread(target=waiter, args=(wake2,))
        wt2.start()
        time.sleep(0.3)
        check("BLMPOP fifo push 1", c.cmd("RPUSH", "blq", "first"), 1)
        wt1.join(timeout=6)
        check("BLMPOP fifo first waiter", wake1.get("r"), ["blq", ["first"]])
        check("BLMPOP fifo second still parked", wt2.is_alive(), True)
        check("BLMPOP fifo push 2", c.cmd("RPUSH", "blq", "second"), 1)
        wt2.join(timeout=6)
        check("BLMPOP fifo second waiter", wake2.get("r"), ["blq", ["second"]])
        # A key that turns wrong-type while parked is skipped, so a
        # later key in the list can still release the waiter.
        wake3 = {}
        def blocked_wrongtype():
            wake3["r"] = cb.cmd("BLMPOP", "5", "2", "blwt", "bl3", "LEFT")
        bt3 = threading.Thread(target=blocked_wrongtype)
        bt3.start()
        time.sleep(0.3)
        check("BLMPOP parked key becomes string", c.cmd("SET", "blwt", "s"), "OK")
        check("BLMPOP parked later key push", c.cmd("RPUSH", "bl3", "y"), 1)
        bt3.join(timeout=6)
        check("BLMPOP wrongtype skipped result", wake3.get("r"), ["bl3", ["y"]])
        check("BLMPOP wrongtype immediate",
              c.cmd("BLMPOP", "1", "2", "after", "bl3", "LEFT"), wrongtype)
        check("BLMPOP negative timeout", c.cmd("BLMPOP", "-1", "1", "bl3", "LEFT"),
              ("error", "ERR timeout is negative"))
        check("BLMPOP bad timeout", c.cmd("BLMPOP", "xx", "1", "bl3", "LEFT"),
              ("error", "ERR timeout is not a float or out of range"))
        check("BLMPOP bad direction", c.cmd("BLMPOP", "1", "1", "bl3", "MIDDLE"),
              ("error", "ERR syntax error"))
        check("BLMPOP zero count", c.cmd("BLMPOP", "1", "1", "bl3", "LEFT", "COUNT", "0"),
              ("error", "ERR value is out of range, must be positive"))
        check("BLMPOP zero numkeys", c.cmd("BLMPOP", "1", "0", "bl3", "LEFT"),
              ("error", "ERR at least 1 input key is needed for 'blmpop' command"))
        check("BLMPOP no args", c.cmd("BLMPOP"),
              ("error", "ERR wrong number of arguments for 'blmpop' command"))
        # In MULTI, BLMPOP tries once at EXEC: nil when empty, a pop
        # when data is there, never a block.
        check("MULTI blmpop", c.cmd("MULTI"), "OK")
        check("MULTI blmpop queued", c.cmd("BLMPOP", "5", "1", "blq", "LEFT"), "QUEUED")
        check("EXEC blmpop empty nil", c.cmd("EXEC"), [None])
        check("RPUSH blq multi", c.cmd("RPUSH", "blq", "m"), 1)
        check("MULTI blmpop data", c.cmd("MULTI"), "OK")
        check("MULTI blmpop data queued", c.cmd("BLMPOP", "5", "1", "blq", "LEFT"), "QUEUED")
        check("EXEC blmpop data pops", c.cmd("EXEC"), [["blq", ["m"]]])
        # Disconnect while parked on timeout 0 drops the waiter; the
        # next push stays in the list for a real pop.
        raw = socket.create_connection(("127.0.0.1", PORT), timeout=5)
        raw.sendall(b"*5\r\n$6\r\nBLMPOP\r\n$1\r\n0\r\n$1\r\n1\r\n$3\r\nblq\r\n$4\r\nLEFT\r\n")
        time.sleep(0.3)
        raw.close()
        time.sleep(0.3)
        check("server alive after BLMPOP disconnect", c.cmd("PING"), "PONG")
        check("RPUSH after BLMPOP disconnect", c.cmd("RPUSH", "blq", "kept"), 1)
        check("LMPOP kept element", c.cmd("LMPOP", "1", "blq", "LEFT"), ["blq", ["kept"]])
        # BZMPOP mirrors BLMPOP over sorted sets.
        check("ZADD bz1", c.cmd("ZADD", "bz1", "1", "a", "2", "b"), 2)
        check("BZMPOP immediate", c.cmd("BZMPOP", "5", "1", "bz1", "MAX"),
              ["bz1", [["b", "2"]]])
        t0 = time.time()
        check("BZMPOP timeout nil", c.cmd("BZMPOP", "0.3", "2", "bz1", "ghostzset", "MIN", "COUNT", "5"),
              ["bz1", [["a", "1"]]])
        check("BZMPOP timeout nil real", c.cmd("BZMPOP", "0.3", "1", "bz1", "MIN"), None)
        check("BZMPOP timeout took ~300ms", 0.25 <= time.time() - t0 < 5, True)
        wake4 = {}
        def blocked_bzmpop():
            wake4["r"] = cb.cmd("BZMPOP", "0", "1", "bz2", "MIN", "COUNT", "2")
        bt4 = threading.Thread(target=blocked_bzmpop)
        bt4.start()
        time.sleep(0.3)
        check("BZMPOP wake zadd", c.cmd("ZADD", "bz2", "7", "z"), 1)
        bt4.join(timeout=6)
        check("BZMPOP woken", bt4.is_alive(), False)
        check("BZMPOP wake result", wake4.get("r"), ["bz2", [["z", "7"]]])
        check("BZMPOP wrongtype immediate",
              c.cmd("BZMPOP", "1", "1", "after", "MIN"), wrongtype)
        check("BZMPOP negative timeout", c.cmd("BZMPOP", "-0.5", "1", "bz2", "MIN"),
              ("error", "ERR timeout is negative"))
        check("BZMPOP bad direction", c.cmd("BZMPOP", "1", "1", "bz2", "MIDDLE"),
              ("error", "ERR syntax error"))
        cb.close()
        check("BLMPOP cleanup", c.cmd("DEL", "blwt"), 1)
        # BLPOP/BRPOP/BZPOPMIN/BZPOPMAX: the single-element blocking
        # pops on the same parked-client mechanism. Keys scan in
        # order, the timeout is last (a double, 0 waits forever),
        # exactly one element pops, and the reply is flat:
        # [key, element] / [key, member, score]. Timeout answers a
        # nil array; MULTI tries once at EXEC.
        cmds = c.cmd("COMMAND")
        check("COMMAND lists BLPOP/BRPOP/BZPOPMIN/BZPOPMAX",
              all(n in cmds for n in ("BLPOP", "BRPOP", "BZPOPMIN", "BZPOPMAX")), True)
        check("RPUSH bls1", c.cmd("RPUSH", "bls1", "a", "b", "c"), 3)
        check("BLPOP immediate scans keys", c.cmd("BLPOP", "ghostlist", "bls1", "5"),
              ["bls1", "a"])
        check("BRPOP immediate tail", c.cmd("BRPOP", "bls1", "5"), ["bls1", "c"])
        check("BLPOP last element", c.cmd("BLPOP", "bls1", "0"), ["bls1", "b"])
        check("BLPOP emptied key gone", c.cmd("EXISTS", "bls1"), 0)
        t0 = time.time()
        check("BLPOP timeout nil", c.cmd("BLPOP", "bls1", "0.3"), None)
        check("BLPOP timeout took ~300ms", 0.25 <= time.time() - t0 < 5, True)
        cb = Client(PORT)
        wake5 = {}
        def blocked_blpop():
            wake5["r"] = cb.cmd("BRPOP", "bls1", "bls2", "0")
        bt5 = threading.Thread(target=blocked_blpop)
        bt5.start()
        time.sleep(0.3)
        check("BRPOP wake push", c.cmd("LPUSH", "bls2", "x", "y"), 2)
        bt5.join(timeout=6)
        check("BRPOP woken", bt5.is_alive(), False)
        check("BRPOP wake result tail of later key", wake5.get("r"), ["bls2", "x"])
        check("BLPOP leftover", c.cmd("BLPOP", "bls2", "1"), ["bls2", "y"])
        # A key turning wrong-type while parked is skipped, as with
        # BLMPOP, so a later key can still release the waiter.
        wake6 = {}
        def blocked_blpop_wrongtype():
            wake6["r"] = cb.cmd("BLPOP", "blswt", "bls3", "5")
        bt6 = threading.Thread(target=blocked_blpop_wrongtype)
        bt6.start()
        time.sleep(0.3)
        check("BLPOP parked key becomes string", c.cmd("SET", "blswt", "s"), "OK")
        check("BLPOP parked later key push", c.cmd("RPUSH", "bls3", "z"), 1)
        bt6.join(timeout=6)
        check("BLPOP wrongtype skipped result", wake6.get("r"), ["bls3", "z"])
        check("BLPOP wrongtype immediate", c.cmd("BLPOP", "after", "bls3", "1"), wrongtype)
        check("BRPOP wrongtype immediate", c.cmd("BRPOP", "after", "1"), wrongtype)
        check("BLPOP negative timeout", c.cmd("BLPOP", "bls3", "-1"),
              ("error", "ERR timeout is negative"))
        check("BLPOP bad timeout", c.cmd("BLPOP", "bls3", "xx"),
              ("error", "ERR timeout is not a float or out of range"))
        check("BLPOP no args", c.cmd("BLPOP"),
              ("error", "ERR wrong number of arguments for 'blpop' command"))
        check("BRPOP key only", c.cmd("BRPOP", "bls3"),
              ("error", "ERR wrong number of arguments for 'brpop' command"))
        # In MULTI, BLPOP tries once at EXEC: nil when empty, a pop
        # when data is there, never a block.
        check("MULTI blpop", c.cmd("MULTI"), "OK")
        check("MULTI blpop queued", c.cmd("BLPOP", "bls3", "5"), "QUEUED")
        check("EXEC blpop empty nil", c.cmd("EXEC"), [None])
        check("RPUSH bls3 multi", c.cmd("RPUSH", "bls3", "m"), 1)
        check("MULTI brpop data", c.cmd("MULTI"), "OK")
        check("MULTI brpop queued", c.cmd("BRPOP", "bls3", "5"), "QUEUED")
        check("EXEC brpop data pops", c.cmd("EXEC"), [["bls3", "m"]])
        # BZPOPMIN/BZPOPMAX mirror BLPOP/BRPOP over sorted sets.
        check("ZADD bzs1", c.cmd("ZADD", "bzs1", "1", "a", "2", "b", "3", "c"), 3)
        check("BZPOPMIN immediate scans keys", c.cmd("BZPOPMIN", "ghostzset", "bzs1", "5"),
              ["bzs1", "a", "1"])
        check("BZPOPMAX immediate", c.cmd("BZPOPMAX", "bzs1", "5"), ["bzs1", "c", "3"])
        check("BZPOPMIN last member", c.cmd("BZPOPMIN", "bzs1", "0"), ["bzs1", "b", "2"])
        check("BZPOPMIN emptied key gone", c.cmd("EXISTS", "bzs1"), 0)
        t0 = time.time()
        check("BZPOPMAX timeout nil", c.cmd("BZPOPMAX", "bzs1", "0.3"), None)
        check("BZPOPMAX timeout took ~300ms", 0.25 <= time.time() - t0 < 5, True)
        wake7 = {}
        def blocked_bzpopmin():
            wake7["r"] = cb.cmd("BZPOPMIN", "bzs2", "0")
        bt7 = threading.Thread(target=blocked_bzpopmin)
        bt7.start()
        time.sleep(0.3)
        check("BZPOPMIN wake zadd", c.cmd("ZADD", "bzs2", "7", "z", "9", "w"), 2)
        bt7.join(timeout=6)
        check("BZPOPMIN woken", bt7.is_alive(), False)
        check("BZPOPMIN wake result one member", wake7.get("r"), ["bzs2", "z", "7"])
        check("BZPOPMAX leftover", c.cmd("BZPOPMAX", "bzs2", "1"), ["bzs2", "w", "9"])
        check("BZPOPMIN wrongtype immediate", c.cmd("BZPOPMIN", "after", "1"), wrongtype)
        check("BZPOPMAX negative timeout", c.cmd("BZPOPMAX", "bzs2", "-0.5"),
              ("error", "ERR timeout is negative"))
        check("BZPOPMIN bad timeout", c.cmd("BZPOPMIN", "bzs2", "xx"),
              ("error", "ERR timeout is not a float or out of range"))
        check("BZPOPMAX no args", c.cmd("BZPOPMAX"),
              ("error", "ERR wrong number of arguments for 'bzpopmax' command"))
        check("MULTI bzpopmin", c.cmd("MULTI"), "OK")
        check("MULTI bzpopmin queued", c.cmd("BZPOPMIN", "bzs2", "5"), "QUEUED")
        check("EXEC bzpopmin empty nil", c.cmd("EXEC"), [None])
        cb.close()
        check("BLPOP cleanup", c.cmd("DEL", "blswt"), 1)
        # BLMOVE: the blocking LMOVE on the same parked-client
        # mechanism. One source, one destination, timeout last (a
        # double, 0 waits forever); the reply is the moved element
        # as a bulk string, and a timeout answers a nil bulk, not
        # the nil array of the blocking pops. MULTI tries once.
        cmds = c.cmd("COMMAND")
        check("COMMAND lists BLMOVE", "BLMOVE" in cmds, True)
        check("RPUSH blmsrc", c.cmd("RPUSH", "blmsrc", "a", "b", "c"), 3)
        check("BLMOVE immediate left right",
              c.cmd("BLMOVE", "blmsrc", "blmdst", "LEFT", "RIGHT", "5"), "a")
        check("BLMOVE src after", c.cmd("LRANGE", "blmsrc", "0", "-1"), ["b", "c"])
        check("BLMOVE dst after", c.cmd("LRANGE", "blmdst", "0", "-1"), ["a"])
        check("BLMOVE immediate right left",
              c.cmd("BLMOVE", "blmsrc", "blmdst", "RIGHT", "LEFT", "5"), "c")
        check("BLMOVE dst head insert", c.cmd("LRANGE", "blmdst", "0", "-1"),
              ["c", "a"])
        check("BLMOVE same key rotates",
              c.cmd("BLMOVE", "blmdst", "blmdst", "LEFT", "RIGHT", "0"), "c")
        check("BLMOVE dst after rotate", c.cmd("LRANGE", "blmdst", "0", "-1"),
              ["a", "c"])
        check("BLMOVE last element",
              c.cmd("BLMOVE", "blmsrc", "blmdst", "LEFT", "LEFT", "0"), "b")
        check("BLMOVE emptied source gone", c.cmd("EXISTS", "blmsrc"), 0)
        t0 = time.time()
        check("BLMOVE timeout nil bulk",
              c.cmd("BLMOVE", "blmsrc", "blmdst", "LEFT", "RIGHT", "0.3"), None)
        check("BLMOVE timeout took ~300ms", 0.25 <= time.time() - t0 < 5, True)
        check("BLMOVE timeout changed nothing",
              c.cmd("LRANGE", "blmdst", "0", "-1"), ["b", "a", "c"])
        # A real move is AOF-logged rewritten as the plain LMOVE it
        # performed, never as BLMOVE, so replay never parks. The
        # PING round trip lets the staged AOF batch flush first.
        check("BLMOVE aof ping", c.cmd("PING"), "PONG")
        with open(os.path.join(DATA_DIR, "appendonly.aof"), "rb") as f:
            aof_bytes = f.read()
        check("AOF has no BLMOVE record", b"BLMOVE" in aof_bytes, False)
        check("AOF has LMOVE record", b"LMOVE" in aof_bytes, True)
        # Parked waiter wakes on a push and moves exactly one.
        cb = Client(PORT)
        wake8 = {}
        def blocked_blmove():
            wake8["r"] = cb.cmd("BLMOVE", "blmsrc", "blmdst", "LEFT", "RIGHT", "0")
        bt8 = threading.Thread(target=blocked_blmove)
        bt8.start()
        time.sleep(0.3)
        check("BLMOVE wake push", c.cmd("RPUSH", "blmsrc", "x", "y"), 2)
        bt8.join(timeout=6)
        check("BLMOVE woken", bt8.is_alive(), False)
        check("BLMOVE wake result", wake8.get("r"), "x")
        check("BLMOVE wake moved one only",
              c.cmd("LRANGE", "blmsrc", "0", "-1"), ["y"])
        check("BLMOVE wake dst", c.cmd("LRANGE", "blmdst", "0", "-1"),
              ["b", "a", "c", "x"])
        # Wrong type errors at once when the move can be attempted:
        # a wrong-type source, and a wrong-type destination while
        # the source has an element (source left untouched). A
        # missing source with a wrong-type destination parks and
        # times out nil instead, as the destination is only
        # checked once there is an element to move.
        check("BLMOVE wrongtype source",
              c.cmd("BLMOVE", "after", "blmdst", "LEFT", "RIGHT", "1"), wrongtype)
        check("BLMOVE wrongtype dest",
              c.cmd("BLMOVE", "blmsrc", "after", "LEFT", "RIGHT", "1"), wrongtype)
        check("BLMOVE wrongtype dest src untouched",
              c.cmd("LRANGE", "blmsrc", "0", "-1"), ["y"])
        check("BLMOVE missing src wrongtype dest times out",
              c.cmd("BLMOVE", "ghostlist", "after", "LEFT", "RIGHT", "0.3"), None)
        # A destination that turns wrong-type while parked does not
        # error or consume the element: the waiter stays parked,
        # and deleting the destination lets the move land.
        wake9 = {}
        def blocked_blmove_dest_wrongtype():
            wake9["r"] = cb.cmd("BLMOVE", "blmsrc2", "blmdst2",
                                "LEFT", "RIGHT", "5")
        bt9 = threading.Thread(target=blocked_blmove_dest_wrongtype)
        bt9.start()
        time.sleep(0.3)
        check("BLMOVE parked dest becomes string", c.cmd("SET", "blmdst2", "s"), "OK")
        check("BLMOVE parked src push", c.cmd("RPUSH", "blmsrc2", "z"), 1)
        time.sleep(0.3)
        check("BLMOVE dest wrongtype still parked", bt9.is_alive(), True)
        check("BLMOVE dest wrongtype src untouched",
              c.cmd("LRANGE", "blmsrc2", "0", "-1"), ["z"])
        check("BLMOVE parked dest deleted", c.cmd("DEL", "blmdst2"), 1)
        bt9.join(timeout=6)
        check("BLMOVE dest fixed woken", bt9.is_alive(), False)
        check("BLMOVE dest fixed result", wake9.get("r"), "z")
        check("BLMOVE dest fixed dst", c.cmd("LRANGE", "blmdst2", "0", "-1"), ["z"])
        check("BLMOVE dest fixed src gone", c.cmd("EXISTS", "blmsrc2"), 0)
        # A source that turns wrong-type while parked is skipped
        # the same way; once it is a list again the move lands.
        wake10 = {}
        def blocked_blmove_src_wrongtype():
            wake10["r"] = cb.cmd("BLMOVE", "blmsrc3", "blmdst3",
                                 "LEFT", "RIGHT", "5")
        bt10 = threading.Thread(target=blocked_blmove_src_wrongtype)
        bt10.start()
        time.sleep(0.3)
        check("BLMOVE parked src becomes string", c.cmd("SET", "blmsrc3", "s"), "OK")
        time.sleep(0.3)
        check("BLMOVE src wrongtype still parked", bt10.is_alive(), True)
        check("BLMOVE parked src deleted", c.cmd("DEL", "blmsrc3"), 1)
        check("BLMOVE parked src push", c.cmd("RPUSH", "blmsrc3", "w"), 1)
        bt10.join(timeout=6)
        check("BLMOVE src fixed woken", bt10.is_alive(), False)
        check("BLMOVE src fixed result", wake10.get("r"), "w")
        check("BLMOVE src fixed dst", c.cmd("LRANGE", "blmdst3", "0", "-1"), ["w"])
        cb.close()
        check("BLMOVE negative timeout",
              c.cmd("BLMOVE", "blmsrc", "blmdst", "LEFT", "RIGHT", "-1"),
              ("error", "ERR timeout is negative"))
        check("BLMOVE bad timeout",
              c.cmd("BLMOVE", "blmsrc", "blmdst", "LEFT", "RIGHT", "xx"),
              ("error", "ERR timeout is not a float or out of range"))
        check("BLMOVE bad from direction",
              c.cmd("BLMOVE", "blmsrc", "blmdst", "UP", "RIGHT", "1"),
              ("error", "ERR syntax error"))
        check("BLMOVE bad to direction",
              c.cmd("BLMOVE", "blmsrc", "blmdst", "LEFT", "DOWN", "1"),
              ("error", "ERR syntax error"))
        check("BLMOVE no args", c.cmd("BLMOVE"),
              ("error", "ERR wrong number of arguments for 'blmove' command"))
        check("BLMOVE too many args",
              c.cmd("BLMOVE", "blmsrc", "blmdst", "LEFT", "RIGHT", "1", "extra"),
              ("error", "ERR wrong number of arguments for 'blmove' command"))
        # In MULTI, BLMOVE tries once at EXEC: nil when the source
        # is empty, a move when data is there, never a block.
        check("MULTI blmove", c.cmd("MULTI"), "OK")
        check("MULTI blmove queued",
              c.cmd("BLMOVE", "ghostlist", "blmdst", "LEFT", "RIGHT", "5"),
              "QUEUED")
        check("EXEC blmove empty nil", c.cmd("EXEC"), [None])
        check("MULTI blmove data", c.cmd("MULTI"), "OK")
        check("MULTI blmove data queued",
              c.cmd("BLMOVE", "blmsrc", "blmdst", "LEFT", "RIGHT", "5"),
              "QUEUED")
        check("EXEC blmove data moves", c.cmd("EXEC"), ["y"])
        check("BLMOVE cleanup", c.cmd("DEL", "blmdst", "blmdst2", "blmdst3"), 3)
        # LPOP/RPOP count (Redis 6.2): the count form answers an
        # array in pop order, count 0 and a missing key answer a
        # nil array (not an empty array, not a nil bulk), a
        # negative count errors, and only a real pop is logged or
        # invalidates a WATCH. "after" is a string key.
        check("RPUSH cntl1", c.cmd("RPUSH", "cntl1", "a", "b", "c", "d"), 4)
        check("LPOP count 2", c.cmd("LPOP", "cntl1", "2"), ["a", "b"])
        check("LPOP count left", c.cmd("LRANGE", "cntl1", "0", "-1"), ["c", "d"])
        check("RPOP count 1 is array", c.cmd("RPOP", "cntl1", "1"), ["d"])
        check("LPOP count zero", c.cmd("LPOP", "cntl1", "0"), None)
        check("LPOP count zero popped nothing", c.cmd("LLEN", "cntl1"), 1)
        check("LPOP over count", c.cmd("LPOP", "cntl1", "10"), ["c"])
        check("EXISTS emptied by LPOP count", c.cmd("EXISTS", "cntl1"), 0)
        check("RPUSH cntl2", c.cmd("RPUSH", "cntl2", "a", "b", "c"), 3)
        check("RPOP count tail first", c.cmd("RPOP", "cntl2", "2"), ["c", "b"])
        check("RPOP over count", c.cmd("RPOP", "cntl2", "99"), ["a"])
        check("EXISTS emptied by RPOP count", c.cmd("EXISTS", "cntl2"), 0)
        check("LPOP missing count", c.cmd("LPOP", "cntghost", "3"), None)
        check("RPOP missing count zero", c.cmd("RPOP", "cntghost", "0"), None)
        # The nil-array vs nil-bulk distinction is on the wire:
        # count form missing/count-0 is *-1, bare missing is $-1.
        c.s.sendall(b"*3\r\n$4\r\nLPOP\r\n$8\r\ncntghost\r\n$1\r\n3\r\n")
        check("LPOP missing count wire nil array", c._read_line(), b"*-1")
        check("RPUSH cntzero", c.cmd("RPUSH", "cntzero", "x"), 1)
        c.s.sendall(b"*3\r\n$4\r\nRPOP\r\n$7\r\ncntzero\r\n$1\r\n0\r\n")
        check("RPOP count zero wire nil array", c._read_line(), b"*-1")
        c.s.sendall(b"*2\r\n$4\r\nLPOP\r\n$8\r\ncntghost\r\n")
        check("LPOP missing bare wire nil bulk", c._read_line(), b"$-1")
        check("LPOP negative count", c.cmd("LPOP", "cntzero", "-1"),
              ("error", "ERR value is out of range, must be positive"))
        check("RPOP negative count missing key",
              c.cmd("RPOP", "cntghost", "-2"),
              ("error", "ERR value is out of range, must be positive"))
        check("LPOP bad count", c.cmd("LPOP", "cntzero", "xx"),
              ("error", "ERR value is not an integer or out of range"))
        check("LPOP count wrongtype", c.cmd("LPOP", "after", "2"), wrongtype)
        check("RPOP count zero wrongtype", c.cmd("RPOP", "after", "0"),
              wrongtype)
        check("LPOP too many args", c.cmd("LPOP", "cntzero", "1", "2"),
              ("error", "ERR wrong number of arguments for 'lpop' command"))
        check("RPOP too many args", c.cmd("RPOP", "cntzero", "1", "2"),
              ("error", "ERR wrong number of arguments for 'rpop' command"))
        check("RPOP no args", c.cmd("RPOP"),
              ("error", "ERR wrong number of arguments for 'rpop' command"))
        check("cntzero untouched by errors", c.cmd("LRANGE", "cntzero", "0", "-1"),
              ["x"])
        # A partial count pop preserves the TTL.
        check("RPUSH cntttl", c.cmd("RPUSH", "cntttl", "a", "b", "c"), 3)
        check("PEXPIRE cntttl", c.cmd("PEXPIRE", "cntttl", "60000"), 1)
        check("LPOP count ttl", c.cmd("LPOP", "cntttl", "2"), ["a", "b"])
        check("PTTL kept after LPOP count", c.cmd("PTTL", "cntttl") > 0, True)
        # WATCH: a real count pop invalidates, count 0 / missing
        # count pops do not. MULTI queues the count form for EXEC.
        cw = Client(PORT)
        check("WATCH cntzero", c.cmd("WATCH", "cntzero"), "OK")
        check("MULTI cntzero watch", c.cmd("MULTI"), "OK")
        check("queued cntzero watch", c.cmd("SET", "cntwkey", "v"), "QUEUED")
        check("LPOP count zero under watch", cw.cmd("LPOP", "cntzero", "0"),
              None)
        check("EXEC cntzero watch runs", c.cmd("EXEC"), ["OK"])
        check("WATCH cntghost", c.cmd("WATCH", "cntghost"), "OK")
        check("MULTI cntghost watch", c.cmd("MULTI"), "OK")
        check("queued cntghost watch", c.cmd("SET", "cntwkey2", "v"), "QUEUED")
        check("LPOP missing count under watch", cw.cmd("LPOP", "cntghost", "3"),
              None)
        check("EXEC cntghost watch runs", c.cmd("EXEC"), ["OK"])
        check("WATCH cntttl", c.cmd("WATCH", "cntttl"), "OK")
        check("MULTI cntttl watch", c.cmd("MULTI"), "OK")
        check("queued cntttl watch", c.cmd("SET", "cntwkey3", "v"), "QUEUED")
        check("RPOP count under watch", cw.cmd("RPOP", "cntttl", "1"), ["c"])
        check("EXEC cntttl watch aborts", c.cmd("EXEC"), None)
        check("cntwkey3 not set", c.cmd("EXISTS", "cntwkey3"), 0)
        cw.close()
        check("RPUSH cntmulti", c.cmd("RPUSH", "cntmulti", "a", "b", "c"), 3)
        check("MULTI lpop count", c.cmd("MULTI"), "OK")
        check("MULTI lpop count queued", c.cmd("LPOP", "cntmulti", "2"),
              "QUEUED")
        check("EXEC lpop count", c.cmd("EXEC"), [["a", "b"]])
        # AOF: a real count pop is logged as the raw command (it
        # replays deterministically); the count-0 and missing-key
        # pops above logged nothing, so their unique key names
        # never appear. cntzero was pushed, so only check the
        # never-pushed ghost key and the exact cntl1 count record.
        check("LPOP count aof ping", c.cmd("PING"), "PONG")
        with open(os.path.join(DATA_DIR, "appendonly.aof"), "rb") as f:
            aof_bytes = f.read()
        check("AOF has LPOP count record",
              b"$4\r\nLPOP\r\n$5\r\ncntl1\r\n$1\r\n2\r\n" in aof_bytes, True)
        check("AOF has no missing count pop", b"cntghost" in aof_bytes, False)
        check("LPOP count cleanup",
              c.cmd("DEL", "cntzero", "cntmulti", "cntwkey", "cntwkey2"), 4)
        # LPOS / LREM: the last two ordinary list commands.
        # poslist is a b a c a b, so a sits at 0/2/4 and b at 1/5.
        # "after" is a string key.
        check("RPUSH poslist", c.cmd("RPUSH", "poslist", "a", "b", "a", "c", "a", "b"), 6)
        check("LPOS first", c.cmd("LPOS", "poslist", "a"), 0)
        check("LPOS rank 2", c.cmd("LPOS", "poslist", "a", "RANK", "2"), 2)
        check("LPOS rank 3", c.cmd("LPOS", "poslist", "a", "RANK", "3"), 4)
        check("LPOS rank -1", c.cmd("LPOS", "poslist", "a", "RANK", "-1"), 4)
        check("LPOS rank -2", c.cmd("LPOS", "poslist", "a", "RANK", "-2"), 2)
        check("LPOS rank past matches", c.cmd("LPOS", "poslist", "a", "RANK", "4"), None)
        check("LPOS count 0 all", c.cmd("LPOS", "poslist", "a", "COUNT", "0"), [0, 2, 4])
        check("LPOS count 2", c.cmd("LPOS", "poslist", "a", "COUNT", "2"), [0, 2])
        check("LPOS rank 2 count 0",
              c.cmd("LPOS", "poslist", "a", "RANK", "2", "COUNT", "0"), [2, 4])
        check("LPOS rank -1 count 0 descends",
              c.cmd("LPOS", "poslist", "a", "RANK", "-1", "COUNT", "0"), [4, 2, 0])
        check("LPOS rank -2 count 2",
              c.cmd("LPOS", "poslist", "a", "RANK", "-2", "COUNT", "2"), [2, 0])
        check("LPOS maxlen cuts search", c.cmd("LPOS", "poslist", "c", "MAXLEN", "3"), None)
        check("LPOS maxlen reaches", c.cmd("LPOS", "poslist", "c", "MAXLEN", "4"), 3)
        check("LPOS maxlen 0 unlimited", c.cmd("LPOS", "poslist", "b", "MAXLEN", "0"), 1)
        check("LPOS rank -1 maxlen 1 tail",
              c.cmd("LPOS", "poslist", "b", "RANK", "-1", "MAXLEN", "1"), 5)
        check("LPOS rank -1 maxlen 1 misses a",
              c.cmd("LPOS", "poslist", "a", "RANK", "-1", "MAXLEN", "1"), None)
        check("LPOS no match", c.cmd("LPOS", "poslist", "zzz"), None)
        check("LPOS no match count", c.cmd("LPOS", "poslist", "zzz", "COUNT", "0"), [])
        check("LPOS missing", c.cmd("LPOS", "lposghost", "a"), None)
        check("LPOS missing count", c.cmd("LPOS", "lposghost", "a", "COUNT", "3"), [])
        check("LPOS wrongtype", c.cmd("LPOS", "after", "a"), wrongtype)
        check("LPOS rank zero", c.cmd("LPOS", "poslist", "a", "RANK", "0"),
              ("error", "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ..., or use negative ranks to start from the end of the list"))
        check("LPOS count negative", c.cmd("LPOS", "poslist", "a", "COUNT", "-1"),
              ("error", "ERR COUNT can't be negative"))
        check("LPOS maxlen negative", c.cmd("LPOS", "poslist", "a", "MAXLEN", "-1"),
              ("error", "ERR MAXLEN can't be negative"))
        check("LPOS bad option", c.cmd("LPOS", "poslist", "a", "BOGUS", "1"),
              ("error", "ERR syntax error"))
        check("LPOS option missing value", c.cmd("LPOS", "poslist", "a", "RANK"),
              ("error", "ERR syntax error"))
        check("LPOS bad rank", c.cmd("LPOS", "poslist", "a", "RANK", "xx"),
              ("error", "ERR value is not an integer or out of range"))
        check("LPOS no args", c.cmd("LPOS"),
              ("error", "ERR wrong number of arguments for 'lpos' command"))
        # LREM: positive count from the head, negative from the
        # tail, 0 removes every match.
        check("RPUSH remlist", c.cmd("RPUSH", "remlist", "a", "b", "a", "c", "a", "b"), 6)
        check("LREM 2 a", c.cmd("LREM", "remlist", "2", "a"), 2)
        check("remlist after LREM 2 a", c.cmd("LRANGE", "remlist", "0", "-1"),
              ["b", "c", "a", "b"])
        check("LREM -1 b", c.cmd("LREM", "remlist", "-1", "b"), 1)
        check("remlist after LREM -1 b", c.cmd("LRANGE", "remlist", "0", "-1"),
              ["b", "c", "a"])
        check("LREM 0 a", c.cmd("LREM", "remlist", "0", "a"), 1)
        check("remlist after LREM 0 a", c.cmd("LRANGE", "remlist", "0", "-1"), ["b", "c"])
        check("LREM no match", c.cmd("LREM", "remlist", "5", "zzz"), 0)
        check("LREM missing", c.cmd("LREM", "lremghost", "1", "a"), 0)
        check("LREM wrongtype", c.cmd("LREM", "after", "1", "a"), wrongtype)
        check("LREM bad count", c.cmd("LREM", "remlist", "xx", "a"),
              ("error", "ERR value is not an integer or out of range"))
        check("LREM too few args", c.cmd("LREM", "remlist", "1"),
              ("error", "ERR wrong number of arguments for 'lrem' command"))
        check("RPUSH remneg", c.cmd("RPUSH", "remneg", "a", "b", "a"), 3)
        check("LREM over negative count", c.cmd("LREM", "remneg", "-99", "a"), 2)
        check("remneg after over LREM", c.cmd("LRANGE", "remneg", "0", "-1"), ["b"])
        check("RPUSH remall", c.cmd("RPUSH", "remall", "a", "a"), 2)
        check("LREM empties", c.cmd("LREM", "remall", "0", "a"), 2)
        check("EXISTS emptied by LREM", c.cmd("EXISTS", "remall"), 0)
        # A partial removal preserves the TTL.
        check("RPUSH remttl", c.cmd("RPUSH", "remttl", "a", "b", "a"), 3)
        check("PEXPIRE remttl", c.cmd("PEXPIRE", "remttl", "60000"), 1)
        check("LREM ttl", c.cmd("LREM", "remttl", "1", "a"), 1)
        check("PTTL kept after LREM", c.cmd("PTTL", "remttl") > 0, True)
        # A rotated circular buffer (head offset moved by LPOP /
        # LPUSH): circlist ends up y a x a x.
        check("RPUSH circlist", c.cmd("RPUSH", "circlist", "x", "a", "x", "a", "x"), 5)
        check("LPOP circlist", c.cmd("LPOP", "circlist"), "x")
        check("LPUSH circlist", c.cmd("LPUSH", "circlist", "y"), 5)
        check("LPOS rotated", c.cmd("LPOS", "circlist", "x"), 2)
        check("LPOS rotated rank -1", c.cmd("LPOS", "circlist", "x", "RANK", "-1"), 4)
        check("LREM rotated -1 x", c.cmd("LREM", "circlist", "-1", "x"), 1)
        check("circlist after LREM -1", c.cmd("LRANGE", "circlist", "0", "-1"),
              ["y", "a", "x", "a"])
        check("LREM rotated 1 x", c.cmd("LREM", "circlist", "1", "x"), 1)
        check("circlist after LREM 1", c.cmd("LRANGE", "circlist", "0", "-1"),
              ["y", "a", "a"])
        # WATCH: a no-op LREM leaves the watch intact, a real
        # removal invalidates it. MULTI queues both commands.
        check("RPUSH remwatch", c.cmd("RPUSH", "remwatch", "a", "b"), 2)
        cw = Client(PORT)
        check("WATCH remwatch", c.cmd("WATCH", "remwatch"), "OK")
        check("MULTI remwatch watch", c.cmd("MULTI"), "OK")
        check("queued remwatch watch", c.cmd("SET", "remwkey", "v"), "QUEUED")
        check("LREM no match under watch", cw.cmd("LREM", "remwatch", "1", "zzz"), 0)
        check("EXEC remwatch watch runs", c.cmd("EXEC"), ["OK"])
        check("WATCH remwatch again", c.cmd("WATCH", "remwatch"), "OK")
        check("MULTI remwatch watch again", c.cmd("MULTI"), "OK")
        check("queued remwatch watch again", c.cmd("SET", "remwkey2", "v"), "QUEUED")
        check("LREM real under watch", cw.cmd("LREM", "remwatch", "1", "a"), 1)
        check("EXEC remwatch watch aborts", c.cmd("EXEC"), None)
        check("remwkey2 not set", c.cmd("EXISTS", "remwkey2"), 0)
        cw.close()
        check("RPUSH remmulti", c.cmd("RPUSH", "remmulti", "a", "b", "a"), 3)
        check("MULTI lpos lrem", c.cmd("MULTI"), "OK")
        check("MULTI lpos queued", c.cmd("LPOS", "remmulti", "a", "COUNT", "0"), "QUEUED")
        check("MULTI lrem queued", c.cmd("LREM", "remmulti", "-1", "a"), "QUEUED")
        check("EXEC lpos lrem", c.cmd("EXEC"), [[0, 2], 1])
        check("COMMAND lists LPOS", "LPOS" in c.cmd("COMMAND"), True)
        check("COMMAND lists LREM", "LREM" in c.cmd("COMMAND"), True)
        # AOF: a real LREM is logged as the raw command (it replays
        # deterministically); LPOS is a read and a no-op/missing
        # LREM logs nothing, so the never-pushed ghost keys never
        # appear.
        check("LPOS LREM aof ping", c.cmd("PING"), "PONG")
        with open(os.path.join(DATA_DIR, "appendonly.aof"), "rb") as f:
            aof_bytes = f.read()
        check("AOF has LREM record",
              b"$4\r\nLREM\r\n$7\r\nremlist\r\n$1\r\n2\r\n$1\r\na\r\n" in aof_bytes, True)
        check("AOF has no LPOS ghost", b"lposghost" in aof_bytes, False)
        check("AOF has no LREM ghost", b"lremghost" in aof_bytes, False)
        check("LPOS LREM cleanup",
              c.cmd("DEL", "poslist", "circlist", "remlist", "remneg",
                    "remttl", "remwatch", "remwkey", "remmulti"), 8)
        # RPOPLPUSH / BRPOPLPUSH: the deprecated aliases for
        # LMOVE/BLMOVE RIGHT LEFT, closing the last list gap.
        # "after" is a string key.
        check("RPUSH rplsrc", c.cmd("RPUSH", "rplsrc", "a", "b", "c"), 3)
        check("RPUSH rpldst", c.cmd("RPUSH", "rpldst", "x"), 1)
        check("RPOPLPUSH tail to head",
              c.cmd("RPOPLPUSH", "rplsrc", "rpldst"), "c")
        check("RPOPLPUSH src after", c.cmd("LRANGE", "rplsrc", "0", "-1"),
              ["a", "b"])
        check("RPOPLPUSH dst after", c.cmd("LRANGE", "rpldst", "0", "-1"),
              ["c", "x"])
        check("RPOPLPUSH same key rotates",
              c.cmd("RPOPLPUSH", "rplsrc", "rplsrc"), "b")
        check("RPOPLPUSH rotated", c.cmd("LRANGE", "rplsrc", "0", "-1"),
              ["b", "a"])
        check("RPOPLPUSH missing nil",
              c.cmd("RPOPLPUSH", "rplghost", "rpldst"), None)
        check("RPOPLPUSH missing created no dst change",
              c.cmd("LRANGE", "rpldst", "0", "-1"), ["c", "x"])
        check("RPOPLPUSH wrongtype source",
              c.cmd("RPOPLPUSH", "after", "rpldst"), wrongtype)
        check("RPOPLPUSH wrongtype dest",
              c.cmd("RPOPLPUSH", "rplsrc", "after"), wrongtype)
        check("RPOPLPUSH wrongtype dest src untouched",
              c.cmd("LRANGE", "rplsrc", "0", "-1"), ["b", "a"])
        check("RPOPLPUSH no args", c.cmd("RPOPLPUSH"),
              ("error", "ERR wrong number of arguments for 'rpoplpush' command"))
        check("RPOPLPUSH too many args",
              c.cmd("RPOPLPUSH", "rplsrc", "rpldst", "extra"),
              ("error", "ERR wrong number of arguments for 'rpoplpush' command"))
        check("COMMAND lists RPOPLPUSH", "RPOPLPUSH" in c.cmd("COMMAND"), True)
        check("COMMAND lists BRPOPLPUSH", "BRPOPLPUSH" in c.cmd("COMMAND"), True)
        # BRPOPLPUSH immediate, timeout (nil bulk), and parked wake.
        check("BRPOPLPUSH immediate",
              c.cmd("BRPOPLPUSH", "rplsrc", "rpldst", "5"), "a")
        check("BRPOPLPUSH src after", c.cmd("LRANGE", "rplsrc", "0", "-1"),
              ["b"])
        check("BRPOPLPUSH dst after", c.cmd("LRANGE", "rpldst", "0", "-1"),
              ["a", "c", "x"])
        t0 = time.time()
        check("BRPOPLPUSH timeout nil bulk",
              c.cmd("BRPOPLPUSH", "rplghost2", "rpldst", "0.3"), None)
        check("BRPOPLPUSH timeout took ~300ms",
              0.25 <= time.time() - t0 < 5, True)
        cb = Client(PORT)
        wake_rpl = {}
        def blocked_brpoplpush():
            wake_rpl["r"] = cb.cmd("BRPOPLPUSH", "rplwait", "rpldst", "0")
        bt_rpl = threading.Thread(target=blocked_brpoplpush)
        bt_rpl.start()
        time.sleep(0.3)
        check("BRPOPLPUSH wake push", c.cmd("RPUSH", "rplwait", "p", "q"), 2)
        bt_rpl.join(timeout=6)
        check("BRPOPLPUSH woken", bt_rpl.is_alive(), False)
        check("BRPOPLPUSH wake result tail", wake_rpl.get("r"), "q")
        check("BRPOPLPUSH wake moved one only",
              c.cmd("LRANGE", "rplwait", "0", "-1"), ["p"])
        check("BRPOPLPUSH wake dst head",
              c.cmd("LRANGE", "rpldst", "0", "-1"), ["q", "a", "c", "x"])
        cb.close()
        check("BRPOPLPUSH wrongtype source",
              c.cmd("BRPOPLPUSH", "after", "rpldst", "1"), wrongtype)
        check("BRPOPLPUSH wrongtype dest",
              c.cmd("BRPOPLPUSH", "rplwait", "after", "1"), wrongtype)
        check("BRPOPLPUSH wrongtype dest src untouched",
              c.cmd("LRANGE", "rplwait", "0", "-1"), ["p"])
        check("BRPOPLPUSH missing src wrongtype dest times out",
              c.cmd("BRPOPLPUSH", "rplghost3", "after", "0.3"), None)
        check("BRPOPLPUSH negative timeout",
              c.cmd("BRPOPLPUSH", "rplwait", "rpldst", "-1"),
              ("error", "ERR timeout is negative"))
        check("BRPOPLPUSH bad timeout",
              c.cmd("BRPOPLPUSH", "rplwait", "rpldst", "xx"),
              ("error", "ERR timeout is not a float or out of range"))
        check("BRPOPLPUSH no args", c.cmd("BRPOPLPUSH"),
              ("error", "ERR wrong number of arguments for 'brpoplpush' command"))
        check("BRPOPLPUSH too many args",
              c.cmd("BRPOPLPUSH", "rplwait", "rpldst", "1", "extra"),
              ("error", "ERR wrong number of arguments for 'brpoplpush' command"))
        # In MULTI, BRPOPLPUSH tries once at EXEC; RPOPLPUSH queues.
        check("MULTI brpoplpush", c.cmd("MULTI"), "OK")
        check("MULTI brpoplpush queued",
              c.cmd("BRPOPLPUSH", "rplghost4", "rpldst", "5"), "QUEUED")
        check("EXEC brpoplpush empty nil", c.cmd("EXEC"), [None])
        check("MULTI rpoplpush", c.cmd("MULTI"), "OK")
        check("MULTI rpoplpush queued",
              c.cmd("RPOPLPUSH", "rplwait", "rpldst"), "QUEUED")
        check("EXEC rpoplpush moves", c.cmd("EXEC"), ["p"])
        check("rplwait emptied gone", c.cmd("EXISTS", "rplwait"), 0)
        # AOF: a real BRPOPLPUSH is logged rewritten as the plain
        # RPOPLPUSH it performed, never as BRPOPLPUSH, so replay
        # never parks; nil/timeout moves log nothing, so the ghost
        # keys never appear.
        check("RPOPLPUSH aof ping", c.cmd("PING"), "PONG")
        with open(os.path.join(DATA_DIR, "appendonly.aof"), "rb") as f:
            aof_bytes = f.read()
        check("AOF has no BRPOPLPUSH record",
              b"BRPOPLPUSH" in aof_bytes, False)
        check("AOF has RPOPLPUSH record",
              b"$9\r\nRPOPLPUSH\r\n$6\r\nrplsrc\r\n$6\r\nrpldst\r\n"
              in aof_bytes, True)
        check("AOF has no rpoplpush ghost", b"rplghost" in aof_bytes, False)
        check("RPOPLPUSH cleanup", c.cmd("DEL", "rplsrc", "rpldst"), 2)
        # ZRANDMEMBER. randzset holds x=1, y=2, z=3; the single-member
        # form is random, so the checks assert membership, not a
        # particular member, and the count forms sort before comparing.
        check("ZADD randzset", c.cmd("ZADD", "randzset", "1", "x", "2", "y", "3", "z"), 3)
        check("ZRANDMEMBER one in set", c.cmd("ZRANDMEMBER", "randzset") in ["x", "y", "z"], True)
        check("ZRANDMEMBER missing", c.cmd("ZRANDMEMBER", "ghostzset"), None)
        check("ZRANDMEMBER all", sorted(c.cmd("ZRANDMEMBER", "randzset", "3")), ["x", "y", "z"])
        check("ZRANDMEMBER over count", sorted(c.cmd("ZRANDMEMBER", "randzset", "10")),
              ["x", "y", "z"])
        check("ZRANDMEMBER zero", c.cmd("ZRANDMEMBER", "randzset", "0"), [])
        got = c.cmd("ZRANDMEMBER", "randzset", "-5")
        check("ZRANDMEMBER negative count len", len(got), 5)
        check("ZRANDMEMBER negative count members",
              all(m in ["x", "y", "z"] for m in got), True)
        got = c.cmd("ZRANDMEMBER", "randzset", "2", "WITHSCORES")
        check("ZRANDMEMBER withscores len", len(got), 4)
        want_scores = {"x": "1", "y": "2", "z": "3"}
        check("ZRANDMEMBER withscores scores match",
              all(want_scores[m] == s for m, s in zip(got[::2], got[1::2])), True)
        check("ZRANDMEMBER bad count", c.cmd("ZRANDMEMBER", "randzset", "xx"),
              ("error", "ERR value is not an integer or out of range"))
        check("ZRANDMEMBER bad option", c.cmd("ZRANDMEMBER", "randzset", "2", "BOGUS"),
              ("error", "ERR syntax error"))
        check("ZRANDMEMBER wrongtype", c.cmd("ZRANDMEMBER", "after"), wrongtype)
        check("ZRANDMEMBER wrongtype count", c.cmd("ZRANDMEMBER", "after", "2"), wrongtype)
        check("COMMAND lists ZPOPMIN", "ZPOPMIN" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZPOPMAX", "ZPOPMAX" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZRANDMEMBER", "ZRANDMEMBER" in c.cmd("COMMAND"), True)
        # ZSCAN: full iteration in score order, MATCH, COUNT
        # pagination, WITHSCORES, empty/missing key, errors.
        check("ZADD scanzset", c.cmd("ZADD", "scanzset", "1", "a1", "2", "a2", "3", "b1", "4", "b2", "5", "c1"), 5)
        check("ZSCAN all", c.cmd("ZSCAN", "scanzset", "0"),
              ["0", ["a1", "a2", "b1", "b2", "c1"]])
        check("ZSCAN WITHSCORES", c.cmd("ZSCAN", "scanzset", "0", "WITHSCORES"),
              ["0", ["a1", "1", "a2", "2", "b1", "3", "b2", "4", "c1", "5"]])
        check("ZSCAN MATCH a*", c.cmd("ZSCAN", "scanzset", "0", "MATCH", "a*"),
              ["0", ["a1", "a2"]])
        check("ZSCAN MATCH none", c.cmd("ZSCAN", "scanzset", "0", "MATCH", "zzz*"),
              ["0", []])
        check("ZSCAN COUNT 2 page 1", c.cmd("ZSCAN", "scanzset", "0", "COUNT", "2"),
              ["2", ["a1", "a2"]])
        check("ZSCAN COUNT 2 page 2", c.cmd("ZSCAN", "scanzset", "2", "COUNT", "2"),
              ["4", ["b1", "b2"]])
        check("ZSCAN COUNT 2 page 3", c.cmd("ZSCAN", "scanzset", "4", "COUNT", "2"),
              ["0", ["c1"]])
        check("ZSCAN COUNT 2 WITHSCORES page 1",
              c.cmd("ZSCAN", "scanzset", "0", "COUNT", "2", "WITHSCORES"),
              ["2", ["a1", "1", "a2", "2"]])
        check("ZSCAN COUNT 0", c.cmd("ZSCAN", "scanzset", "0", "COUNT", "0"),
              ["0", []])
        check("ZSCAN cursor past end", c.cmd("ZSCAN", "scanzset", "99"),
              ["0", []])
        check("ZSCAN missing key", c.cmd("ZSCAN", "ghostzset", "0"), ["0", []])
        check("ZSCAN wrongtype", c.cmd("ZSCAN", "after", "0"), wrongtype)
        check("ZSCAN bad cursor", c.cmd("ZSCAN", "scanzset", "abc"),
              ("error", "ERR invalid cursor"))
        check("ZSCAN wrong args", c.cmd("ZSCAN", "scanzset"),
              ("error", "ERR wrong number of arguments for 'zscan' command"))
        check("ZSCAN bad option", c.cmd("ZSCAN", "scanzset", "0", "NOPE"),
              ("error", "ERR syntax error"))
        check("ZSCAN duplicate WITHSCORES",
              c.cmd("ZSCAN", "scanzset", "0", "WITHSCORES", "WITHSCORES"),
              ("error", "ERR syntax error"))
        check("COMMAND lists ZSCAN", "ZSCAN" in c.cmd("COMMAND"), True)
        # Skip-list sorted sets at scale: 300 members added in
        # shuffled order, with repeated scores so member tiebreaks
        # matter, then the order, ranks, ranges and pops must all
        # agree with the same ordering computed here. The key is
        # deleted at the end so the AOF restart below still sees
        # its expected key count.
        rng = random.Random(42)
        pairs = [("m%03d" % i, rng.choice([1, 2, 3, 5, 8]))
                 for i in range(300)]
        rng.shuffle(pairs)
        args = []
        for member, score in pairs:
            args += [str(score), member]
        check("ZADD bigzset", c.cmd("ZADD", "bigzset", *args), 300)
        check("ZCARD bigzset", c.cmd("ZCARD", "bigzset"), 300)
        want = sorted(pairs, key=lambda p: (p[1], p[0]))
        check("ZRANGE bigzset all", c.cmd("ZRANGE", "bigzset", "0", "-1"),
              [m for m, _ in want])
        check("ZREVRANGE bigzset all", c.cmd("ZREVRANGE", "bigzset", "0", "-1"),
              [m for m, _ in reversed(want)])
        check("ZRANGE bigzset slice", c.cmd("ZRANGE", "bigzset", "100", "109"),
              [m for m, _ in want[100:110]])
        check("ZRANGE bigzset neg slice", c.cmd("ZRANGE", "bigzset", "-3", "-1"),
              [m for m, _ in want[-3:]])
        check("ZRANK bigzset first", c.cmd("ZRANK", "bigzset", want[0][0]), 0)
        check("ZRANK bigzset mid", c.cmd("ZRANK", "bigzset", want[150][0]), 150)
        check("ZRANK bigzset last", c.cmd("ZRANK", "bigzset", want[-1][0]), 299)
        check("ZSCORE bigzset mid", c.cmd("ZSCORE", "bigzset", want[150][0]),
              str(want[150][1]))
        check("ZRANGEBYSCORE bigzset 2", c.cmd("ZRANGEBYSCORE", "bigzset", "2", "2"),
              [m for m, s in want if s == 2])
        check("ZREVRANGEBYSCORE bigzset 2",
              c.cmd("ZREVRANGEBYSCORE", "bigzset", "2", "2"),
              [m for m, s in reversed([p for p in want if p[1] == 2])])
        check("ZRANGEBYSCORE bigzset limit",
              c.cmd("ZRANGEBYSCORE", "bigzset", "1", "3", "LIMIT", "5", "3"),
              [m for m, s in want if 1 <= s <= 3][5:8])
        # Rescore the first member across the set: it must move,
        # not duplicate, then an increment must bring it back.
        check("ZADD bigzset rescore", c.cmd("ZADD", "bigzset", "9", want[0][0]), 0)
        check("ZCARD after rescore", c.cmd("ZCARD", "bigzset"), 300)
        check("ZRANK after rescore", c.cmd("ZRANK", "bigzset", want[0][0]), 299)
        check("ZRANGE last after rescore",
              c.cmd("ZRANGE", "bigzset", "-1", "-1"), [want[0][0]])
        check("ZINCRBY bigzset", c.cmd("ZINCRBY", "bigzset", "-8", want[0][0]), "1")
        check("ZRANK after zincrby", c.cmd("ZRANK", "bigzset", want[0][0]), 0)
        check("ZPOPMIN bigzset", c.cmd("ZPOPMIN", "bigzset", "2"),
              [want[0][0], "1", want[1][0], str(want[1][1])])
        check("ZCARD after bigzset pops", c.cmd("ZCARD", "bigzset"), 298)
        check("ZRANGE first after pops", c.cmd("ZRANGE", "bigzset", "0", "0"),
              [want[2][0]])
        check("ZRANDMEMBER bigzset distinct",
              len(set(c.cmd("ZRANDMEMBER", "bigzset", "10"))), 10)
        check("ZREM bigzset mid", c.cmd("ZREM", "bigzset", want[150][0]), 1)
        check("ZRANK bigzset after rem", c.cmd("ZRANK", "bigzset", want[151][0]), 148)
        check("DEL bigzset", c.cmd("DEL", "bigzset"), 1)
        # Transactions: MULTI queues, EXEC runs the queue in order and
        # returns one reply per command, DISCARD drops the queue, and
        # the error cases. A second client proves the queued writes
        # are invisible until EXEC runs.
        c2 = Client(PORT)
        check("EXEC without MULTI", c.cmd("EXEC"), ("error", "ERR EXEC without MULTI"))
        check("DISCARD without MULTI", c.cmd("DISCARD"), ("error", "ERR DISCARD without MULTI"))
        check("MULTI", c.cmd("MULTI"), "OK")
        check("MULTI nested", c.cmd("MULTI"), ("error", "ERR MULTI calls can not be nested"))
        check("MULTI SET queued", c.cmd("SET", "txkey", "txval"), "QUEUED")
        check("MULTI INCR queued", c.cmd("INCR", "txctr"), "QUEUED")
        check("MULTI GET queued", c.cmd("GET", "txkey"), "QUEUED")
        check("txkey invisible before EXEC", c2.cmd("GET", "txkey"), None)
        check("EXEC", c.cmd("EXEC"), ["OK", 1, "txval"])
        check("txkey visible after EXEC", c2.cmd("GET", "txkey"), "txval")
        check("txctr after EXEC", c2.cmd("GET", "txctr"), "1")
        # An error inside a transaction does not abort it: the error
        # reply takes its place in the array and the rest still run.
        check("MULTI 2", c.cmd("MULTI"), "OK")
        check("MULTI bad INCR queued", c.cmd("INCR", "txkey"), "QUEUED")
        check("MULTI good SET queued", c.cmd("SET", "txkey2", "v2"), "QUEUED")
        check("EXEC with error", c.cmd("EXEC"),
              [("error", "ERR value is not an integer or out of range"), "OK"])
        check("txkey2 set despite error", c2.cmd("GET", "txkey2"), "v2")
        # DISCARD drops the queue: nothing queued ever executes.
        check("MULTI 3", c.cmd("MULTI"), "OK")
        check("MULTI discard SET queued", c.cmd("SET", "txgone", "x"), "QUEUED")
        check("DISCARD", c.cmd("DISCARD"), "OK")
        check("discarded key absent", c2.cmd("GET", "txgone"), None)
        # An empty transaction EXECs to an empty array, and a nested
        # array reply (LRANGE) comes back nested inside the EXEC array.
        check("MULTI empty", c.cmd("MULTI"), "OK")
        check("EXEC empty queue", c.cmd("EXEC"), [])
        check("MULTI 4", c.cmd("MULTI"), "OK")
        check("MULTI RPUSH queued", c.cmd("RPUSH", "txlist", "a", "b"), "QUEUED")
        check("MULTI LRANGE queued", c.cmd("LRANGE", "txlist", "0", "-1"), "QUEUED")
        check("EXEC nested array", c.cmd("EXEC"), [2, ["a", "b"]])
        check("COMMAND lists MULTI", "MULTI" in c.cmd("COMMAND"), True)
        check("COMMAND lists EXEC", "EXEC" in c.cmd("COMMAND"), True)
        check("COMMAND lists DISCARD", "DISCARD" in c.cmd("COMMAND"), True)
        # WATCH: optimistic locking for MULTI/EXEC. A watched key that
        # changes between WATCH and EXEC — by another client, by
        # expiry, or by FLUSHALL — aborts the transaction with a nil
        # array and the queued writes never run. UNWATCH, EXEC and
        # DISCARD all clear the watch set.
        check("WATCH no keys", c.cmd("WATCH"),
              ("error", "ERR wrong number of arguments for 'watch' command"))
        check("UNWATCH no watch", c.cmd("UNWATCH"), "OK")
        check("SET wkey", c.cmd("SET", "wkey", "v1"), "OK")
        check("WATCH wkey", c.cmd("WATCH", "wkey"), "OK")
        check("MULTI watch clean", c.cmd("MULTI"), "OK")
        check("MULTI watch SET queued", c.cmd("SET", "wkey", "v2"), "QUEUED")
        check("EXEC watch clean", c.cmd("EXEC"), ["OK"])
        check("wkey after clean EXEC", c.cmd("GET", "wkey"), "v2")
        # Dirty via SET by another client: EXEC aborts, queued write
        # never runs.
        check("WATCH wkey 2", c.cmd("WATCH", "wkey"), "OK")
        check("other client SET wkey", c2.cmd("SET", "wkey", "v3"), "OK")
        check("MULTI watch dirty", c.cmd("MULTI"), "OK")
        check("MULTI dirty SET queued", c.cmd("SET", "wkey", "v4"), "QUEUED")
        check("EXEC watch dirty aborts", c.cmd("EXEC"), None)
        check("wkey unchanged after abort", c.cmd("GET", "wkey"), "v3")
        # Dirty via creation of a watched-but-missing key.
        check("WATCH wmissing", c.cmd("WATCH", "wmissing"), "OK")
        check("other client creates wmissing", c2.cmd("SET", "wmissing", "x"), "OK")
        check("MULTI watch missing", c.cmd("MULTI"), "OK")
        check("MULTI missing SET queued", c.cmd("SET", "wkey", "v5"), "QUEUED")
        check("EXEC watch created aborts", c.cmd("EXEC"), None)
        check("wkey unchanged after create abort", c.cmd("GET", "wkey"), "v3")
        # Dirty via DEL of a watched key.
        check("WATCH wkey 3", c.cmd("WATCH", "wkey"), "OK")
        check("other client DEL wkey", c2.cmd("DEL", "wkey"), 1)
        check("MULTI watch deleted", c.cmd("MULTI"), "OK")
        check("MULTI deleted SET queued", c.cmd("SET", "wkey", "v6"), "QUEUED")
        check("EXEC watch deleted aborts", c.cmd("EXEC"), None)
        check("wkey still gone after abort", c.cmd("GET", "wkey"), None)
        # Dirty via a create-plus-delete round trip on a watched key
        # that did not exist: the key reads as missing before and
        # after, but the deletion leaves a tombstone version behind,
        # so EXEC still aborts instead of running the queue.
        check("WATCH wround", c.cmd("WATCH", "wround"), "OK")
        check("other client creates wround", c2.cmd("SET", "wround", "x"), "OK")
        check("other client deletes wround", c2.cmd("DEL", "wround"), 1)
        check("wround gone after round trip", c.cmd("GET", "wround"), None)
        check("MULTI watch round trip", c.cmd("MULTI"), "OK")
        check("MULTI round trip SET queued", c.cmd("SET", "wkey", "vRT"), "QUEUED")
        check("EXEC watch round trip aborts", c.cmd("EXEC"), None)
        check("wkey unchanged after round trip abort", c.cmd("GET", "wkey"), None)
        # Dirty via delete-plus-recreate of a watched key: the key
        # exists again at EXEC time, but at a newer version.
        check("SET wround2", c.cmd("SET", "wround2", "v1"), "OK")
        check("WATCH wround2", c.cmd("WATCH", "wround2"), "OK")
        check("other client deletes wround2", c2.cmd("DEL", "wround2"), 1)
        check("other client recreates wround2", c2.cmd("SET", "wround2", "v2"), "OK")
        check("MULTI watch recreate", c.cmd("MULTI"), "OK")
        check("MULTI recreate SET queued", c.cmd("SET", "wkey", "vRT2"), "QUEUED")
        check("EXEC watch recreate aborts", c.cmd("EXEC"), None)
        check("wround2 recreated value kept", c.cmd("GET", "wround2"), "v2")
        check("wkey unchanged after recreate abort", c.cmd("GET", "wkey"), None)
        # A tombstone left by an earlier round trip does not make a
        # fresh WATCH dirty: watching after the delete records the
        # tombstone version, and with no further change EXEC runs.
        check("WATCH wround again", c.cmd("WATCH", "wround"), "OK")
        check("MULTI watch stale tombstone", c.cmd("MULTI"), "OK")
        check("MULTI stale tombstone SET queued", c.cmd("SET", "wkey", "vOK"), "QUEUED")
        check("EXEC stale tombstone runs", c.cmd("EXEC"), ["OK"])
        check("wkey after stale tombstone EXEC", c.cmd("GET", "wkey"), "vOK")
        check("round trip cleanup", c.cmd("DEL", "wkey", "wround", "wround2"), 2)
        # Dirty via expiry of a watched key.
        check("SET wexp PX", c.cmd("SET", "wexp", "v", "PX", "100"), "OK")
        check("WATCH wexp", c.cmd("WATCH", "wexp"), "OK")
        time.sleep(0.15)
        check("MULTI watch expired", c.cmd("MULTI"), "OK")
        check("MULTI expired SET queued", c.cmd("SET", "wexp", "v2"), "QUEUED")
        check("EXEC watch expired aborts", c.cmd("EXEC"), None)
        check("wexp gone after expiry", c.cmd("GET", "wexp"), None)
        # UNWATCH clears the set: a dirty key no longer aborts.
        check("SET wkey again", c.cmd("SET", "wkey", "v7"), "OK")
        check("WATCH wkey 4", c.cmd("WATCH", "wkey"), "OK")
        check("other client SET wkey 2", c2.cmd("SET", "wkey", "v8"), "OK")
        check("UNWATCH", c.cmd("UNWATCH"), "OK")
        check("MULTI after UNWATCH", c.cmd("MULTI"), "OK")
        check("MULTI unwatch SET queued", c.cmd("SET", "wkey", "v9"), "QUEUED")
        check("EXEC after UNWATCH runs", c.cmd("EXEC"), ["OK"])
        check("wkey after UNWATCH EXEC", c.cmd("GET", "wkey"), "v9")
        # WATCH inside MULTI is an error; UNWATCH inside MULTI queues
        # and runs at EXEC, as in real Redis.
        check("MULTI watch err", c.cmd("MULTI"), "OK")
        check("WATCH inside MULTI", c.cmd("WATCH", "wkey"),
              ("error", "ERR WATCH inside MULTI is not allowed"))
        check("UNWATCH inside MULTI queues", c.cmd("UNWATCH"), "QUEUED")
        check("EXEC with queued UNWATCH", c.cmd("EXEC"), ["OK"])
        # EXEC clears the watch set: a later change does not abort.
        check("WATCH wkey 5", c.cmd("WATCH", "wkey"), "OK")
        check("MULTI watch clear", c.cmd("MULTI"), "OK")
        check("MULTI clear SET queued", c.cmd("SET", "wkey", "v10"), "QUEUED")
        check("EXEC clears watch", c.cmd("EXEC"), ["OK"])
        check("other client SET wkey 3", c2.cmd("SET", "wkey", "v11"), "OK")
        check("MULTI after EXEC", c.cmd("MULTI"), "OK")
        check("MULTI after EXEC SET queued", c.cmd("SET", "wkey", "v12"), "QUEUED")
        check("EXEC after EXEC runs", c.cmd("EXEC"), ["OK"])
        # DISCARD clears the watch set too.
        check("WATCH wkey 6", c.cmd("WATCH", "wkey"), "OK")
        check("MULTI discard watch", c.cmd("MULTI"), "OK")
        check("DISCARD clears watch", c.cmd("DISCARD"), "OK")
        check("other client SET wkey 4", c2.cmd("SET", "wkey", "v13"), "OK")
        check("MULTI after DISCARD", c.cmd("MULTI"), "OK")
        check("MULTI after DISCARD SET queued", c.cmd("SET", "wkey", "v14"), "QUEUED")
        check("EXEC after DISCARD runs", c.cmd("EXEC"), ["OK"])
        # A no-op write (SADD of a member already present) does not
        # invalidate a watch.
        check("SADD wset m", c.cmd("SADD", "wset", "m"), 1)
        check("WATCH wset", c.cmd("WATCH", "wset"), "OK")
        check("other client SADD dup", c2.cmd("SADD", "wset", "m"), 0)
        check("MULTI noop watch", c.cmd("MULTI"), "OK")
        check("MULTI noop SET queued", c.cmd("SET", "wkey", "v15"), "QUEUED")
        check("EXEC noop watch runs", c.cmd("EXEC"), ["OK"])
        # A real HINCRBY invalidates a watch; a no-op one (delta 0 on
        # an existing field) does not.
        check("HSET whash", c.cmd("HSET", "whash", "n", "1"), 1)
        check("WATCH whash", c.cmd("WATCH", "whash"), "OK")
        check("other client HINCRBY whash", c2.cmd("HINCRBY", "whash", "n", "1"), 2)
        check("MULTI hincrby watch", c.cmd("MULTI"), "OK")
        check("MULTI hincrby SET queued", c.cmd("SET", "wkey", "v16"), "QUEUED")
        check("EXEC hincrby watch aborts", c.cmd("EXEC"), None)
        check("wkey unchanged after hincrby abort", c.cmd("GET", "wkey"), "v15")
        check("WATCH whash 2", c.cmd("WATCH", "whash"), "OK")
        check("other client HINCRBY noop", c2.cmd("HINCRBY", "whash", "n", "0"), 2)
        check("MULTI hincrby noop watch", c.cmd("MULTI"), "OK")
        check("MULTI hincrby noop SET queued", c.cmd("SET", "wkey", "v17"), "QUEUED")
        check("EXEC hincrby noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wkey after hincrby noop EXEC", c.cmd("GET", "wkey"), "v17")
        # A real HINCRBYFLOAT invalidates a watch; a no-op one
        # (delta 0 on an existing field) does not.
        check("WATCH whash 3", c.cmd("WATCH", "whash"), "OK")
        check("other client HINCRBYFLOAT whash", c2.cmd("HINCRBYFLOAT", "whash", "n", "0.5"), "2.5")
        check("MULTI hincrbyfloat watch", c.cmd("MULTI"), "OK")
        check("MULTI hincrbyfloat SET queued", c.cmd("SET", "wkey", "v18"), "QUEUED")
        check("EXEC hincrbyfloat watch aborts", c.cmd("EXEC"), None)
        check("wkey unchanged after hincrbyfloat abort", c.cmd("GET", "wkey"), "v17")
        check("WATCH whash 4", c.cmd("WATCH", "whash"), "OK")
        check("other client HINCRBYFLOAT noop", c2.cmd("HINCRBYFLOAT", "whash", "n", "0"), "2.5")
        check("MULTI hincrbyfloat noop watch", c.cmd("MULTI"), "OK")
        check("MULTI hincrbyfloat noop SET queued", c.cmd("SET", "wkey", "v19"), "QUEUED")
        check("EXEC hincrbyfloat noop watch runs", c.cmd("EXEC"), ["OK"])
        check("wkey after hincrbyfloat noop EXEC", c.cmd("GET", "wkey"), "v19")
        check("watch keys cleanup", c.cmd("DEL", "wkey", "wmissing", "wset", "whash"), 4)
        # FLUSHALL invalidates even a watch on a key that never
        # existed; it wipes the dataset, so rebuild the four keys the
        # AOF restart section below expects (after, plist, pset, phash),
        # plus the HyperLogLog phll the restart proves survives.
        check("WATCH wnever", c.cmd("WATCH", "wnever"), "OK")
        check("FLUSHALL watch", c.cmd("FLUSHALL"), "OK")
        check("MULTI flush watch", c.cmd("MULTI"), "OK")
        check("MULTI flush SET queued", c.cmd("SET", "wkey", "v16"), "QUEUED")
        check("EXEC flush watch aborts", c.cmd("EXEC"), None)
        # The flush also wiped the transaction keys, so rebuild them
        # for the tx cleanup below, alongside the four keys the AOF
        # restart section expects.
        check("rebuild txkey", c.cmd("SET", "txkey", "txval"), "OK")
        check("rebuild txctr", c.cmd("SET", "txctr", "1"), "OK")
        check("rebuild txkey2", c.cmd("SET", "txkey2", "v2"), "OK")
        check("rebuild txlist", c.cmd("RPUSH", "txlist", "a", "b"), 2)
        check("rebuild after", c.cmd("SET", "after", "flush"), "OK")
        check("rebuild plist", c.cmd("RPUSH", "plist", "x", "y", "z"), 3)
        check("rebuild pset", c.cmd("SADD", "pset", "x", "y", "z"), 3)
        check("rebuild phash", c.cmd("HSET", "phash", "a", "1", "b", "2"), 2)
        check("rebuild pzset", c.cmd("ZADD", "pzset", "1.5", "x", "2.25", "y", "10", "z"), 3)
        check("rebuild phll", c.cmd("PFADD", "phll", "a", "b", "c"), 1)
        # pgeo stays too: the AOF restart below proves a geo set
        # replays from the AOF with its geohash scores intact.
        check("rebuild pgeo", c.cmd("GEOADD", "pgeo", "13.361389", "38.115556", "Palermo", "15.087269", "37.502669", "Catania"), 2)
        # pstream stays too: the AOF restart below proves a stream
        # replays from the AOF with its entries (and top ID) intact.
        check("rebuild pstream", c.cmd("XADD", "pstream", "1000-1", "f1", "v1", "f2", "v2"), "1000-1")
        check("rebuild pstream 2", c.cmd("XADD", "pstream", "1000-2", "f1", "v1"), "1000-2")
        # A zero-padded string, so the restart proves SETRANGE padding
        # survives an AOF replay byte-for-byte.
        check("rebuild prange", c.cmd("SETRANGE", "prange", "5", "pad"), 8)
        # prestore stays too: the AOF restart below proves a RESTORE
        # replays (canonical ABSTTL form) with its value and expiry.
        check("rebuild prestore source", c.cmd("SET", "prestoresrc", "restored"), "OK")
        prestore_payload = c.cmd("DUMP", "prestoresrc")
        check("rebuild prestore del source", c.cmd("DEL", "prestoresrc"), 1)
        check("rebuild prestore", c.cmd("RESTORE", "prestore", "100000", prestore_payload), "OK")
        check("COMMAND lists WATCH", "WATCH" in c.cmd("COMMAND"), True)
        check("COMMAND lists UNWATCH", "UNWATCH" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZADD", "ZADD" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZSCORE", "ZSCORE" in c.cmd("COMMAND"), True)
        check("COMMAND lists ZCARD", "ZCARD" in c.cmd("COMMAND"), True)
        # Clean up the transaction keys: the AOF restart below counts
        # exact keys (13: after, plist, pset, phash, pzset, prange, pfield, punion, pdiff, phll, pgeo, pstream, prestore).
        # ZINCRBY and ZREM on pzset before the restart, so the AOF
        # replay section below can prove they were logged; the
        # ZREMRANGEBYSCORE removes y (2.25) from pzset the same way.
        check("AOF pre-restart ZREMRANGEBYSCORE", c.cmd("ZREMRANGEBYSCORE", "pzset", "2", "3"), 1)
        check("AOF pre-restart ZINCRBY", c.cmd("ZINCRBY", "pzset", "1", "x"), "2.5")
        check("AOF pre-restart ZREM", c.cmd("ZREM", "pzset", "z"), 1)
        check("AOF pre-restart HINCRBY", c.cmd("HINCRBY", "phash", "a", "5"), 6)
        check("AOF pre-restart ZUNIONSTORE", c.cmd("ZUNIONSTORE", "punion", "1", "pzset"), 1)
        check("AOF pre-restart ZDIFFSTORE", c.cmd("ZDIFFSTORE", "pdiff", "1", "pzset"), 1)
        check("AOF pre-restart BITFIELD", c.cmd("BITFIELD", "pfield", "SET", "u8", "0", "65", "SET", "u8", "8", "66"), [0, 0])
        check("tx cleanup", c.cmd("DEL", "txkey", "txctr", "txkey2", "txlist"), 4)
        c2.close()
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # Restart: AOF must rebuild the dataset ("after" and the "plist" list
    # survived the flush).
    proc = subprocess.Popen(
        [BIN, "--port", str(PORT), "--data-dir", DATA_DIR],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )
    try:
        wait_for_port(PORT, proc)
        c = Client(PORT)
        check("AOF replay GET after", c.cmd("GET", "after"), "flush")
        check("AOF replay list", c.cmd("LRANGE", "plist", "0", "-1"), ["x", "y", "z"])
        check("AOF replay list len", c.cmd("LLEN", "plist"), 3)
        check("AOF replay set", sorted(c.cmd("SMEMBERS", "pset")), ["x", "y", "z"])
        check("AOF replay set card", c.cmd("SCARD", "pset"), 3)
        check("AOF replay hash", c.cmd("HGETALL", "phash"), ["a", "6", "b", "2"])
        check("AOF replay hash len", c.cmd("HLEN", "phash"), 2)
        check("AOF replay zset card", c.cmd("ZCARD", "pzset"), 1)
        check("AOF replay zset range-removed gone", c.cmd("ZSCORE", "pzset", "y"), None)
        check("AOF replay zset incr score", c.cmd("ZSCORE", "pzset", "x"), "2.5")
        check("AOF replay zset range", c.cmd("ZRANGE", "pzset", "0", "-1"), ["x"])
        check("AOF replay zset removed gone", c.cmd("ZSCORE", "pzset", "z"), None)
        check("AOF replay zunionstore card", c.cmd("ZCARD", "punion"), 1)
        check("AOF replay zunionstore score", c.cmd("ZSCORE", "punion", "x"), "2.5")
        check("AOF replay zunionstore range", c.cmd("ZRANGE", "punion", "0", "-1"), ["x"])
        check("AOF replay zdiffstore card", c.cmd("ZCARD", "pdiff"), 1)
        check("AOF replay zdiffstore score", c.cmd("ZSCORE", "pdiff", "x"), "2.5")
        check("AOF replay zdiffstore range", c.cmd("ZRANGE", "pdiff", "0", "-1"), ["x"])
        check("AOF replay padded GET", c.cmd("GET", "prange"), "\x00" * 5 + "pad")
        check("AOF replay restored GET", c.cmd("GET", "prestore"), "restored")
        check("AOF replay restored TTL", 0 < c.cmd("TTL", "prestore") <= 100, True)
        check("AOF replay padded STRLEN", c.cmd("STRLEN", "prange"), 8)
        check("AOF replay padded GETRANGE", c.cmd("GETRANGE", "prange", "0", "4"), "\x00" * 5)
        check("AOF replay bitfield", c.cmd("BITFIELD", "pfield", "GET", "u16", "0"), [16706])
        check("AOF replay hll", c.cmd("PFCOUNT", "phll"), 3)
        check("AOF replay geo dist", c.cmd("GEODIST", "pgeo", "Palermo", "Catania"), "166274.1516")
        check("AOF replay geo card", c.cmd("ZCARD", "pgeo"), 2)
        # The stream's entries survived the replay: an ID at or below
        # the top still errors, and a higher one appends.
        check("AOF replay stream top", c.cmd("XADD", "pstream", "1000-2", "f1", "v1"),
              ("error", "ERR The ID specified in XADD is equal or smaller than the target stream top item"))
        check("AOF replay stream append", c.cmd("XADD", "pstream", "1000-3", "f1", "v1"), "1000-3")
        check("AOF replay stream wrongtype", c.cmd("HSET", "pstream", "a", "1"), wrongtype)
        # The replayed PEXPIRE re-arms blinklist's 50 ms TTL from replay
        # time, so it is briefly alive again. The checks above run only
        # a few ms after the restart, so whether the TTL has passed by
        # the time they run depends on startup timing — poll until the
        # three keys are gone instead of assuming enough time passed.
        deadline = time.time() + 2
        while time.time() < deadline:
            if (c.cmd("LLEN", "blinklist") == 0 and
                    c.cmd("SCARD", "blinkset") == 0 and
                    c.cmd("HLEN", "blinkhash") == 0 and
                    c.cmd("ZCARD", "blinkzset") == 0):
                break
            time.sleep(0.01)
        check("AOF replay expired list gone", c.cmd("LLEN", "blinklist"), 0)
        check("AOF replay expired set gone", c.cmd("SCARD", "blinkset"), 0)
        check("AOF replay expired hash gone", c.cmd("HLEN", "blinkhash"), 0)
        check("AOF replay expired zset gone", c.cmd("ZCARD", "blinkzset"), 0)
        check("AOF replay DBSIZE", c.cmd("DBSIZE"), 13)
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # everysec policy: writes reach the AOF immediately (only the fsync
    # is deferred), INFO reports the policy, and data survives a SIGKILL
    # + restart because the records are already in the file.
    es_dir = os.path.join(TMPDIR, "cinder-smoke-everysec")
    proc = start_server(["--aof-fsync", "everysec"], data_dir=es_dir)
    try:
        c = Client(PORT)
        check("everysec INFO policy", "aof_fsync_policy:everysec" in c.cmd("INFO"), True)
        check("everysec INFO flush thread", "aof_flush_thread:1" in c.cmd("INFO"), True)
        check("everysec SET", c.cmd("SET", "eskey", "esval"), "OK")
        check("everysec GET", c.cmd("GET", "eskey"), "esval")
        with open(os.path.join(es_dir, "appendonly.aof"), "rb") as f:
            aof = f.read()
        check("everysec AOF has record", b"eskey" in aof and b"esval" in aof, True)
        # The background flush thread syncs on its own: poll INFO until
        # it reports a completed flush, with no SAVE in between.
        def flushes(info):
            for line in info.split("\r\n"):
                if line.startswith("aof_flushes_completed:"):
                    return int(line.split(":", 1)[1])
            return -1
        deadline = time.time() + 5
        while time.time() < deadline:
            if flushes(c.cmd("INFO")) >= 1:
                break
            time.sleep(0.1)
        check("everysec background flush ran", flushes(c.cmd("INFO")) >= 1, True)
        # A flush can complete while the SET's bytes are still staged
        # in memory (the sync then covers nothing new and leaves
        # dirty set, correctly), so a completed flush does not by
        # itself mean clean — poll until the flag clears instead.
        deadline = time.time() + 5
        while time.time() < deadline:
            if "aof_dirty:0" in c.cmd("INFO"):
                break
            time.sleep(0.1)
        check("everysec not dirty after flush", "aof_dirty:0" in c.cmd("INFO"), True)
        # SAVE still forces a sync: a key written right before SAVE,
        # with no time for the background flush, must survive SIGKILL.
        check("everysec SET 2", c.cmd("SET", "eskey2", "esval2"), "OK")
        check("everysec SAVE", c.cmd("SAVE"), "OK")
        c.close()
        proc.kill()  # unclean shutdown: no graceful flush
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)
    proc = start_server(["--aof-fsync", "everysec"], data_dir=es_dir, fresh=False)
    try:
        c = Client(PORT)
        check("everysec replay after SIGKILL", c.cmd("GET", "eskey"), "esval")
        check("everysec replay SAVE key after SIGKILL", c.cmd("GET", "eskey2"), "esval2")
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # `always` policy: the fsync runs on the flush thread and the reply
    # waits for it (deferred replies), so the event loop never blocks
    # on the disk — but replies still come back in command order, even
    # when a read follows a write in the same pipeline, and a write
    # acknowledged before a SIGKILL is on disk after the restart.
    def raw_cmd(*args):
        parts = [f"*{len(args)}\r\n".encode()]
        for a in args:
            b = a if isinstance(a, bytes) else str(a).encode()
            parts.append(f"${len(b)}\r\n".encode() + b + b"\r\n")
        return b"".join(parts)

    al_dir = os.path.join(TMPDIR, "cinder-smoke-always")
    proc = start_server(data_dir=al_dir)
    try:
        c = Client(PORT)
        info = c.cmd("INFO")
        check("always INFO policy", "aof_fsync_policy:always" in info, True)
        check("always INFO flush thread", "aof_flush_thread:1" in info, True)
        check("always INFO deferred field", "aof_deferred_replies:" in info, True)
        check("always INFO pending field", "aof_pending_appends:" in info, True)
        # A pipeline mixing writes and reads: the GETs must not
        # overtake the SETs' +OKs — the deferred replies keep
        # per-client order even though the reads need no sync.
        c.s.sendall(raw_cmd("SET", "pipe1", "v1") + raw_cmd("GET", "pipe1") +
                    raw_cmd("SET", "pipe2", "v2") + raw_cmd("GET", "pipe2") +
                    raw_cmd("INCR", "pipectr"))
        replies = [c._read_reply() for _ in range(5)]
        check("always pipeline order", replies, ["OK", "v1", "OK", "v2", 1])
        check("always queue drained", "aof_deferred_replies:0" in c.cmd("INFO"), True)
        # Two clients writing at once: each gets its own +OK, and the
        # values land.
        c2 = Client(PORT)
        check("always client2 SET", c2.cmd("SET", "other", "x"), "OK")
        check("always client1 GET other", c.cmd("GET", "other"), "x")
        check("always client2 GET pipe1", c2.cmd("GET", "pipe1"), "v1")
        c2.close()
        # QUIT sent in the same packet as a SET: the SET's reply is
        # still parked when QUIT runs, so the server must wait for
        # the sync and flush both +OKs before closing.
        cq = Client(PORT)
        cq.s.sendall(raw_cmd("SET", "quitkey", "qv") + raw_cmd("QUIT"))
        check("always QUIT SET reply", cq._read_reply(), "OK")
        check("always QUIT reply", cq._read_reply(), "OK")
        cq.close()
        # The acknowledged writes must be on disk: SIGKILL now, and
        # the restart must see them.
        check("always SET durable", c.cmd("SET", "killkey", "killval"), "OK")
        c.close()
        proc.kill()  # unclean shutdown: no graceful flush
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)
    proc = start_server(data_dir=al_dir, fresh=False)
    try:
        c = Client(PORT)
        check("always replay after SIGKILL", c.cmd("GET", "killkey"), "killval")
        check("always replay pipeline key", c.cmd("GET", "pipe1"), "v1")
        check("always replay QUIT key", c.cmd("GET", "quitkey"), "qv")
        check("always replay counter", c.cmd("GET", "pipectr"), "1")
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # Disconnect storm under `always`: clients that go away while
    # their deferred replies are still parked must not leak a reply
    # onto a later client that reuses their fd, and must not leave
    # stale entries in the deferred queue — the drain drops a parked
    # reply whose client is gone, matched by fd and generation.
    storm_dir = os.path.join(TMPDIR, "cinder-smoke-storm")
    proc = start_server(data_dir=storm_dir)
    try:
        # 32 clients pipeline five SETs each and close without
        # reading: every +OK parks behind the flush thread's
        # fdatasync, and the close lands before the sync does, so
        # the replies are still parked when the clients go away.
        nclients = 32
        for i in range(nclients):
            s = socket.create_connection(("127.0.0.1", PORT), timeout=5)
            s.sendall(b"".join(
                raw_cmd("SET", f"storm{i}-{j}", f"v{j}") for j in range(5)))
            s.close()
        # A client that disconnects with a parked reply, then a new
        # client that reuses its fd: the new client must see only
        # its own replies, never the dead client's +OK.
        a = Client(PORT)
        a_fd = a.s.fileno()
        a.s.sendall(raw_cmd("SET", "reusekey", "reuseval"))
        a.close()
        b = Client(PORT)
        check("storm fd reused", b.s.fileno(), a_fd)
        check("storm reuse PING", b.cmd("PING"), "PONG")
        # Give the flush thread time to land the sync and the drain
        # time to run: nothing more may arrive on the new client's
        # socket after its own reply.
        b.s.settimeout(0.8)
        try:
            extra = b.s.recv(4096)
        except socket.timeout:
            extra = b""
        check("storm reuse no stray reply", extra, b"")
        b.s.settimeout(5)
        check("storm reuse key landed", b.cmd("GET", "reusekey"), "reuseval")
        # The storm's writes all landed even though their replies
        # were dropped, and the deferred queue drained to empty.
        for i in (0, nclients // 2, nclients - 1):
            check(f"storm key {i}", b.cmd("GET", f"storm{i}-4"), "v4")
        deadline = time.time() + 5
        drained = False
        while time.time() < deadline:
            info = b.cmd("INFO")
            if ("aof_deferred_replies:0" in info and
                    "aof_pending_appends:0" in info):
                drained = True
                break
            time.sleep(0.1)
        check("storm queue drained", drained, True)
        # The server is still alive and answering after the storm.
        check("storm server alive", b.cmd("SET", "afterstorm", "yes"), "OK")
        check("storm server alive GET", b.cmd("GET", "afterstorm"), "yes")
        b.cmd("SHUTDOWN")
        b.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # RDB snapshots: SAVE writes dump.rdb with every key type, and a
    # restart with the AOF deleted restores from the snapshot alone.
    # A key whose TTL passed before the save is not in the snapshot,
    # and a surviving TTL is preserved as an absolute expiry.
    rdb_dir = os.path.join(TMPDIR, "cinder-smoke-rdb")
    proc = start_server(data_dir=rdb_dir)
    try:
        c = Client(PORT)
        check("rdb SET", c.cmd("SET", "snapstr", "hello"), "OK")
        check("rdb RPUSH", c.cmd("RPUSH", "snaplist", "x", "y", "z"), 3)
        check("rdb SADD", c.cmd("SADD", "snapset", "a", "b"), 2)
        check("rdb HSET", c.cmd("HSET", "snaphash", "f1", "v1", "f2", "v2"), 2)
        check("rdb ZADD", c.cmd("ZADD", "snapzset", "1.5", "a", "2", "b"), 2)
        check("rdb PFADD", c.cmd("PFADD", "snaphll", "a", "b", "c", "d"), 1)
        check("rdb SET ttl", c.cmd("SET", "snapttl", "v", "EX", "100"), "OK")
        check("rdb SET expiring", c.cmd("SET", "snapgone", "v", "PX", "50"), "OK")
        check("rdb SETRANGE pad", c.cmd("SETRANGE", "snappad", "3", "pad"), 6)
        check("rdb HSET fexp", c.cmd("HSET", "snapfexp", "f1", "v1", "f2", "v2", "f3", "v3"), 3)
        check("rdb XADD snapstream", c.cmd("XADD", "snapstream", "1000-1", "f1", "v1", "f2", "v2"), "1000-1")
        check("rdb XADD snapstream 2", c.cmd("XADD", "snapstream", "1000-2", "f1", "v1"), "1000-2")
        check("rdb SET snapstream ttl", c.cmd("EXPIRE", "snapstream", "100"), 1)
        check("rdb HPEXPIRE fexp gone", c.cmd("HPEXPIRE", "snapfexp", "50", "FIELDS", "1", "f2"), [1])
        check("rdb HEXPIREAT fexp", c.cmd("HEXPIREAT", "snapfexp", str(int(time.time()) + 3600), "FIELDS", "1", "f3"), [1])
        # Consumer groups on the stream: g1 has one pending entry
        # (1000-2, claimed once from alice to bob, so two
        # deliveries) and g2 was created at $ with nothing
        # delivered, so the snapshot must carry a group with a
        # pending list and a group with none.
        check("rdb XGROUP create", c.cmd("XGROUP", "CREATE", "snapstream", "g1", "0"), "OK")
        check("rdb XREADGROUP deliver",
              c.cmd("XREADGROUP", "GROUP", "g1", "alice", "STREAMS", "snapstream", ">"),
              [["snapstream", [["1000-1", ["f1", "v1", "f2", "v2"]],
                               ["1000-2", ["f1", "v1"]]]]])
        check("rdb XACK one", c.cmd("XACK", "snapstream", "g1", "1000-1"), 1)
        check("rdb XCLAIM to bob", c.cmd("XCLAIM", "snapstream", "g1", "bob", "0", "1000-2"),
              [["1000-2", ["f1", "v1"]]])
        check("rdb XPENDING pre-save", c.cmd("XPENDING", "snapstream", "g1"),
              [1, "1000-2", "1000-2", [["bob", 1]]])
        check("rdb XGROUP empty", c.cmd("XGROUP", "CREATE", "snapstream", "g2", "$"), "OK")
        # SETID ENTRIESREAD sets a counter the snapshot must
        # carry: g1 read two entries, so give it 9; g2 never read,
        # so its nil becomes 4.
        check("rdb XGROUP SETID entriesread g1",
              c.cmd("XGROUP", "SETID", "snapstream", "g1", "1000-2", "ENTRIESREAD", "9"), "OK")
        check("rdb XGROUP SETID entriesread g2",
              c.cmd("XGROUP", "SETID", "snapstream", "g2", "1000-2", "ENTRIESREAD", "4"), "OK")
        # An empty stream with a group: the snapshot carries no
        # entries for it, so the loader must still bring the
        # stream and its group back.
        check("rdb XGROUP empty stream", c.cmd("XGROUP", "CREATE", "snapempty", "ge", "0", "MKSTREAM"), "OK")
        # Format version 6 carries each consumer's last-interaction
        # and last-successful-read times: note alice's and bob's
        # idle/inactive now, let half a second pass so the times
        # are unmistakably non-zero, then save — after the reload
        # they must come back at least as large, not reset to ~0.
        pre_info = c.cmd("XINFO", "CONSUMERS", "snapstream", "g1")
        pre_times = {}
        for row in pre_info:
            d = dict(zip(row[::2], row[1::2]))
            pre_times[d["name"]] = (d["idle"], d["inactive"])
        time.sleep(0.5)
        check("rdb SAVE", c.cmd("SAVE"), "OK")
        with open(os.path.join(rdb_dir, "dump.rdb"), "rb") as f:
            snap = f.read()
        check("rdb file magic", snap[:6], b"CINDER")
        check("rdb file version", int.from_bytes(snap[6:10], "little"), 7)
        check("rdb file has keys", b"snapstr" in snap and b"snaphash" in snap and b"snapzset" in snap and b"snapstream" in snap, True)
        check("rdb file has groups", b"\x02\x00\x00\x00g1" in snap and b"\x02\x00\x00\x00g2" in snap, True)
        check("rdb file skips expired key", b"snapgone" not in snap, True)
        # Format version 7 appends a CRC64 checksum (Jones
        # polynomial, as in real Redis) of every byte before it as
        # the last 8 little-endian bytes; recompute it here and
        # compare with the trailer.
        _crc64_table = []
        for _i in range(256):
            _crc = _i
            for _ in range(8):
                _crc = (_crc >> 1) ^ 0xad93d23594c935a9 if _crc & 1 else _crc >> 1
            _crc64_table.append(_crc)
        _sum = 0
        for _b in snap[:-8]:
            _sum = _crc64_table[(_sum ^ _b) & 0xff] ^ (_sum >> 8)
        check("rdb file checksum", int.from_bytes(snap[-8:], "little"), _sum)
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)
    # Delete the AOF: the restart must restore from the snapshot alone.
    os.remove(os.path.join(rdb_dir, "appendonly.aof"))
    proc = start_server(data_dir=rdb_dir, fresh=False)
    try:
        c = Client(PORT)
        check("rdb reload GET", c.cmd("GET", "snapstr"), "hello")
        check("rdb reload list", c.cmd("LRANGE", "snaplist", "0", "-1"), ["x", "y", "z"])
        check("rdb reload set", sorted(c.cmd("SMEMBERS", "snapset")), ["a", "b"])
        check("rdb reload hash", c.cmd("HGETALL", "snaphash"), ["f1", "v1", "f2", "v2"])
        check("rdb reload hash field TTL", c.cmd("HGETALL", "snapfexp"), ["f1", "v1", "f3", "v3"])
        check("rdb reload hash field TTL value", 3595000 <= c.cmd("HPTTL", "snapfexp", "FIELDS", "1", "f3")[0] <= 3600000, True)
        check("rdb reload zset card", c.cmd("ZCARD", "snapzset"), 2)
        check("rdb reload zset score", c.cmd("ZSCORE", "snapzset", "a"), "1.5")
        check("rdb reload hll", c.cmd("PFCOUNT", "snaphll"), 4)
        # The groups came back with the snapshot: g1's pending
        # entry is still bob's with two deliveries, g2 is still
        # empty, and both cursors are still 1000-2.
        check("rdb reload group pending", c.cmd("XPENDING", "snapstream", "g1"),
              [1, "1000-2", "1000-2", [["bob", 1]]])
        pend = c.cmd("XPENDING", "snapstream", "g1", "-", "+", "10")
        check("rdb reload group pending one", len(pend), 1)
        check("rdb reload group pending id", pend[0][0], "1000-2")
        check("rdb reload group pending consumer", pend[0][1], "bob")
        check("rdb reload group pending idle non-negative",
              isinstance(pend[0][2], int) and pend[0][2] >= 0, True)
        check("rdb reload group pending deliveries", pend[0][3], 2)
        check("rdb reload group empty pending", c.cmd("XPENDING", "snapstream", "g2"),
              [0, None, None, []])
        # The consumers came back too: alice holds nothing pending
        # (her one entry was acked, the other claimed away) and
        # bob holds the one pending entry. Since format version 6
        # the snapshot carries their last-interaction and
        # last-successful-read times, so their idle/inactive times
        # kept growing across the restart instead of resetting to
        # ~0: each is at least what it was before the save (half a
        # second of idle plus the restart), allowing 50 ms of
        # clock slack the other way.
        check("rdb reload XINFO CONSUMERS",
              xinfo_norm(c.cmd("XINFO", "CONSUMERS", "snapstream", "g1")),
              [["name", "alice", "pending", 0, "idle", 0, "inactive", 0],
               ["name", "bob", "pending", 1, "idle", 0, "inactive", 0]])
        post_info = c.cmd("XINFO", "CONSUMERS", "snapstream", "g1")
        post_times = {}
        for row in post_info:
            d = dict(zip(row[::2], row[1::2]))
            post_times[d["name"]] = (d["idle"], d["inactive"])
        check("rdb reload consumer times preserved",
              all(name in post_times and
                  post_times[name][0] >= pre_times[name][0] - 50 and
                  post_times[name][0] >= 400 and
                  post_times[name][1] >= pre_times[name][1] - 50 and
                  post_times[name][1] >= 400
                  for name in ("alice", "bob")), True)
        # The snapshot carried the stream's counters and the
        # groups' read counts: two entries were ever added, and
        # the SETID-set counts (9 for g1, 4 for g2) came back,
        # not the counts the reads produced (2 and nil).
        check("rdb reload XINFO STREAM",
              c.cmd("XINFO", "STREAM", "snapstream"),
              ["length", 2, "last-generated-id", "1000-2",
               "max-deleted-entry-id", "0-0", "entries-added", 2,
               "groups", 2,
               "first-entry", ["1000-1", ["f1", "v1", "f2", "v2"]],
               "last-entry", ["1000-2", ["f1", "v1"]]])
        check("rdb reload XINFO GROUPS",
              c.cmd("XINFO", "GROUPS", "snapstream"),
              [["name", "g1", "consumers", 2, "pending", 1,
                "last-delivered-id", "1000-2", "entries-read", 9],
               ["name", "g2", "consumers", 0, "pending", 0,
                "last-delivered-id", "1000-2", "entries-read", 4]])
        # The empty stream and its group came back too.
        check("rdb reload empty stream group",
              c.cmd("XINFO", "GROUPS", "snapempty"),
              [["name", "ge", "consumers", 0, "pending", 0,
                "last-delivered-id", "0-0", "entries-read", None]])
        check("rdb reload empty stream",
              c.cmd("XINFO", "STREAM", "snapempty"),
              ["length", 0, "last-generated-id", "0-0",
               "max-deleted-entry-id", "0-0", "entries-added", 0,
               "groups", 1, "first-entry", None, "last-entry", None])
        check("rdb reload group exists",
              c.cmd("XGROUP", "CREATE", "snapstream", "g1", "0"),
              ("error", "ERR BUSYGROUP Consumer Group name already exists"))
        check("rdb reload group pending re-read",
              c.cmd("XREADGROUP", "GROUP", "g1", "bob", "STREAMS", "snapstream", "1000-1"),
              [["snapstream", [["1000-2", ["f1", "v1"]]]]])
        check("rdb reload group new empty",
              c.cmd("XREADGROUP", "GROUP", "g1", "alice", "STREAMS", "snapstream", ">"), [])
        check("rdb reload group dollar empty",
              c.cmd("XREADGROUP", "GROUP", "g2", "alice", "STREAMS", "snapstream", ">"), [])
        # The stream's entries and its TTL survived the snapshot: an
        # ID at or below the top still errors, a higher one appends,
        # and the TTL is still armed.
        check("rdb reload stream top", c.cmd("XADD", "snapstream", "1000-2", "f1", "v1"),
              ("error", "ERR The ID specified in XADD is equal or smaller than the target stream top item"))
        check("rdb reload stream append", c.cmd("XADD", "snapstream", "1000-3", "f1", "v1"), "1000-3")
        check("rdb reload stream TTL", 90000 <= c.cmd("PTTL", "snapstream") <= 100000, True)
        # Both groups keep delivering from their restored cursors.
        check("rdb reload group new deliver",
              c.cmd("XREADGROUP", "GROUP", "g1", "alice", "STREAMS", "snapstream", ">"),
              [["snapstream", [["1000-3", ["f1", "v1"]]]]])
        check("rdb reload group dollar deliver",
              c.cmd("XREADGROUP", "GROUP", "g2", "alice", "STREAMS", "snapstream", ">"),
              [["snapstream", [["1000-3", ["f1", "v1"]]]]])
        check("rdb reload group ack new", c.cmd("XACK", "snapstream", "g1", "1000-3"), 1)
        # Both groups' read counts kept counting after the reload:
        # g1 read one more entry (10 total, from the SETID-set 9),
        # g2 read its first (5 total, from the SETID-set 4).
        check("rdb reload XINFO GROUPS after reads",
              c.cmd("XINFO", "GROUPS", "snapstream"),
              [["name", "g1", "consumers", 2, "pending", 1,
                "last-delivered-id", "1000-3", "entries-read", 10],
               ["name", "g2", "consumers", 1, "pending", 1,
                "last-delivered-id", "1000-3", "entries-read", 5]])
        check("rdb reload stream wrongtype", c.cmd("HSET", "snapstream", "a", "1"), wrongtype)
        check("rdb reload TTL survives", 90000 <= c.cmd("PTTL", "snapttl") <= 100000, True)
        check("rdb reload expired gone", c.cmd("GET", "snapgone"), None)
        check("rdb reload padded GET", c.cmd("GET", "snappad"), "\x00" * 3 + "pad")
        check("rdb reload padded STRLEN", c.cmd("STRLEN", "snappad"), 6)
        check("rdb reload DBSIZE", c.cmd("DBSIZE"), 11)
        check("rdb reload SET still works", c.cmd("SET", "afterload", "1"), "OK")
        check("rdb SAVE again", c.cmd("SAVE"), "OK")
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # RDB checksum: a snapshot whose bytes were tampered with must
    # be rejected wholesale, not loaded with the corrupted value —
    # and a version 6 snapshot (no checksum) must still load.
    crc_dir = os.path.join(TMPDIR, "cinder-smoke-rdb-crc")
    proc = start_server(data_dir=crc_dir)
    try:
        c = Client(PORT)
        check("rdb crc SET", c.cmd("SET", "cksum", "hello"), "OK")
        check("rdb crc SAVE", c.cmd("SAVE"), "OK")
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)
    # Flip one byte inside the stored value: the file still parses
    # (same length, a legal string), so only the checksum can catch
    # it. Delete the AOF too, so the snapshot is the only source.
    snap_path = os.path.join(crc_dir, "dump.rdb")
    with open(snap_path, "rb") as f:
        tampered = bytearray(f.read())
    at = tampered.find(b"hello")
    assert at != -1
    tampered[at] = ord("j")  # "hello" -> "jello", same length
    with open(snap_path, "wb") as f:
        f.write(tampered)
    os.remove(os.path.join(crc_dir, "appendonly.aof"))
    proc = start_server(data_dir=crc_dir, fresh=False)
    try:
        c = Client(PORT)
        check("rdb corrupt checksum rejected", c.cmd("GET", "cksum"), None)
        check("rdb corrupt checksum DBSIZE", c.cmd("DBSIZE"), 0)
        check("rdb corrupt checksum still serves", c.cmd("SET", "afterbad", "1"), "OK")
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)
    # A hand-built version 6 snapshot (magic, version 6, one string
    # record, end marker, no checksum) still loads.
    v6_dir = os.path.join(TMPDIR, "cinder-smoke-rdb-v6")
    shutil.rmtree(v6_dir, ignore_errors=True)
    os.makedirs(v6_dir)
    def rdb_str(b):
        return struct.pack("<I", len(b)) + b
    snap6 = b"CINDER" + struct.pack("<I", 6)
    snap6 += bytes([0]) + struct.pack("<q", -1) + rdb_str(b"oldkey") + rdb_str(b"oldval")
    snap6 += b"\xff"
    with open(os.path.join(v6_dir, "dump.rdb"), "wb") as f:
        f.write(snap6)
    proc = start_server(data_dir=v6_dir, fresh=False)
    try:
        c = Client(PORT)
        check("rdb v6 snapshot loads", c.cmd("GET", "oldkey"), "oldval")
        check("rdb v6 snapshot SAVE upgrades", c.cmd("SAVE"), "OK")
        with open(os.path.join(v6_dir, "dump.rdb"), "rb") as f:
            upgraded = f.read()
        check("rdb v6 snapshot SAVE version", int.from_bytes(upgraded[6:10], "little"), 7)
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # A SETID with ENTRIESREAD is logged with the full command, so
    # an AOF replay restores the counter a group had — including a
    # counter a group got without ever reading.
    setid_dir = os.path.join(TMPDIR, "cinder-smoke-setid")
    proc = start_server(data_dir=setid_dir)
    try:
        c = Client(PORT)
        check("setid AOF XADD 1", c.cmd("XADD", "ss", "1000-1", "a", "1"), "1000-1")
        check("setid AOF XADD 2", c.cmd("XADD", "ss", "1000-2", "a", "2"), "1000-2")
        check("setid AOF XGROUP", c.cmd("XGROUP", "CREATE", "ss", "sg", "0"), "OK")
        check("setid AOF SETID entriesread",
              c.cmd("XGROUP", "SETID", "ss", "sg", "1000-1", "ENTRIESREAD", "6"), "OK")
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)
    proc = start_server(data_dir=setid_dir, fresh=False)
    try:
        c = Client(PORT)
        check("setid AOF replay XINFO GROUPS",
              c.cmd("XINFO", "GROUPS", "ss"),
              [["name", "sg", "consumers", 0, "pending", 0,
                "last-delivered-id", "1000-1", "entries-read", 6]])
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # Background saves: BGSAVE serializes on the event loop and a
    # worker thread writes dump.rdb, so the server stays responsive;
    # INFO reports the pool size and the save status, and a restart
    # with the AOF deleted restores from the background snapshot.
    bg_dir = os.path.join(TMPDIR, "cinder-smoke-bgsave")
    proc = start_server(["--threads", "2"], data_dir=bg_dir)
    try:
        c = Client(PORT)

        def bgsave_ms(info):
            for line in info.split("\r\n"):
                if line.startswith("last_bgsave_time_ms:"):
                    return int(line.split(":", 1)[1])
            return 0

        def rdb_last_save_time(info):
            for line in info.split("\r\n"):
                if line.startswith("rdb_last_save_time:"):
                    return int(line.split(":", 1)[1])
            return -1

        def rdb_saves():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith("rdb_saves:"):
                    return int(line.split(":", 1)[1])
            return -1

        def rdb_changes():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "rdb_changes_since_last_save:"):
                    return int(line.split(":", 1)[1])
            return -1

        def rdb_last_bgsave_sec():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "rdb_last_bgsave_time_sec:"):
                    return int(line.split(":", 1)[1])
            return -2

        def rdb_last_cow_size():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith("rdb_last_cow_size:"):
                    return int(line.split(":", 1)[1])
            return -1

        def rdb_last_load_expired():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "rdb_last_load_keys_expired:"):
                    return int(line.split(":", 1)[1])
            return -1

        def rdb_last_load_loaded():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "rdb_last_load_keys_loaded:"):
                    return int(line.split(":", 1)[1])
            return -1

        def aof_enabled():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith("aof_enabled:"):
                    return int(line.split(":", 1)[1])
            return -1

        def aof_rewrite_in_progress():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "aof_rewrite_in_progress:"):
                    return int(line.split(":", 1)[1])
            return -1

        def aof_rewrite_scheduled():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "aof_rewrite_scheduled:"):
                    return int(line.split(":", 1)[1])
            return -1

        def aof_last_rewrite_time_sec():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "aof_last_rewrite_time_sec:"):
                    return int(line.split(":", 1)[1])
            return -2

        def aof_current_rewrite_time_sec():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "aof_current_rewrite_time_sec:"):
                    return int(line.split(":", 1)[1])
            return -2

        def aof_last_bgrewrite_status():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "aof_last_bgrewrite_status:"):
                    return line.split(":", 1)[1]
            return "missing"

        def aof_last_write_status():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "aof_last_write_status:"):
                    return line.split(":", 1)[1]
            return "missing"

        def aof_last_cow_size():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "aof_last_cow_size:"):
                    return int(line.split(":", 1)[1])
            return -1

        def aof_current_cow_size():
            for line in c.cmd("INFO", "stats").split("\r\n"):
                if line.startswith(
                        "aof_current_cow_size:"):
                    return int(line.split(":", 1)[1])
            return -1

        def rdb_current_bgsave_sec(info=None):
            if info is None:
                info = c.cmd("INFO", "stats")
            for line in info.split("\r\n"):
                if line.startswith(
                        "rdb_current_bgsave_time_sec:"):
                    return int(line.split(":", 1)[1])
            return -2

        info = c.cmd("INFO")
        check("bgsave INFO threads", "threads:2" in info, True)
        check("bgsave INFO no save yet", "last_bgsave_status:none" in info, True)
        check("bgsave INFO rdb_last_save_time 0 before any save",
              rdb_last_save_time(info), 0)
        check("bgsave LASTSAVE 0 before any save", c.cmd("LASTSAVE"), 0)
        check("bgsave rdb_saves 0 before any save", rdb_saves(), 0)
        check("bgsave rdb_changes 0 before any write",
              rdb_changes(), 0)
        # rdb_last_bgsave_time_sec is the last BGSAVE's
        # duration in whole seconds, as in Redis: -1 until
        # one finishes in this process.
        check("bgsave rdb_last_bgsave_time_sec -1 before any",
              rdb_last_bgsave_sec(), -1)
        # rdb_current_bgsave_time_sec is the in-flight
        # BGSAVE's age in whole seconds, as in Redis: -1
        # when no background save is running.
        check("bgsave rdb_current_bgsave_time_sec -1 idle",
              rdb_current_bgsave_sec(), -1)
        # rdb_last_cow_size is the byte size of the last
        # BGSAVE's serialized snapshot buffer, as in Redis
        # (cinder does not fork; the buffer is its COW
        # counterpart): 0 until a BGSAVE finishes.
        check("bgsave rdb_last_cow_size 0 before any",
              rdb_last_cow_size(), 0)
        # rdb_last_load_keys_expired is how many keys the
        # startup snapshot load dropped as already expired,
        # as in Redis: this fresh server had no snapshot to
        # load, so 0, and no save moves it.
        check("bgsave rdb_last_load_keys_expired 0 fresh",
              rdb_last_load_expired(), 0)
        # rdb_last_load_keys_loaded is how many keys that
        # same load actually restored, as in Redis: no
        # snapshot on this fresh server, so 0, and no save
        # moves it.
        check("bgsave rdb_last_load_keys_loaded 0 fresh",
              rdb_last_load_loaded(), 0)
        # aof_enabled is whether the append-only file is
        # on, as in Redis: always 1 in cinder, whose AOF
        # is opened at startup and cannot be turned off
        # (CONFIG GET appendonly answers yes, CONFIG SET
        # appendonly is refused, both pinned above).
        check("bgsave aof_enabled 1 fresh",
              aof_enabled(), 1)
        # aof_rewrite_in_progress is whether an AOF
        # rewrite is running, as in Redis: always 0 in
        # cinder, which has no AOF rewrite (no
        # BGREWRITEAOF; the AOF is only appended to and
        # replayed).
        check("bgsave aof_rewrite_in_progress 0 fresh",
              aof_rewrite_in_progress(), 0)
        # aof_rewrite_scheduled is whether an AOF
        # rewrite is scheduled to run, as in Redis:
        # always 0 in cinder, which has no AOF rewrite
        # to schedule.
        check("bgsave aof_rewrite_scheduled 0 fresh",
              aof_rewrite_scheduled(), 0)
        # aof_last_rewrite_time_sec is how long the
        # last AOF rewrite took in whole seconds, as
        # in Redis: always -1 in cinder, which has no
        # AOF rewrite, so none has ever finished.
        check("bgsave aof_last_rewrite_time_sec -1 fresh",
              aof_last_rewrite_time_sec(), -1)
        # aof_current_rewrite_time_sec is how long the
        # in-flight AOF rewrite has been running in
        # whole seconds, as in Redis: always -1 in
        # cinder, which has no AOF rewrite, so none
        # is ever in flight.
        check("bgsave aof_current_rewrite_time_sec -1 fresh",
              aof_current_rewrite_time_sec(), -1)
        # aof_last_bgrewrite_status is whether the
        # last AOF rewrite succeeded, as in Redis:
        # always ok in cinder, which has no AOF
        # rewrite, so none has ever run or failed.
        check("bgsave aof_last_bgrewrite_status ok fresh",
              aof_last_bgrewrite_status(), "ok")
        # aof_last_write_status is whether the last
        # AOF write succeeded, as in Redis: ok on a
        # fresh server, and it stays ok while writes
        # and their fdatasyncs land (err only from a
        # failed write or sync).
        check("bgsave aof_last_write_status ok fresh",
              aof_last_write_status(), "ok")
        # aof_last_cow_size is the copy-on-write
        # memory the last AOF rewrite used, in
        # bytes, as in Redis: always 0 in cinder,
        # which has no AOF rewrite, so none has
        # ever run to copy pages.
        check("bgsave aof_last_cow_size 0 fresh",
              aof_last_cow_size(), 0)
        # aof_current_cow_size is the copy-on-write
        # memory the in-flight AOF rewrite is
        # using, in bytes, as in Redis: always 0
        # in cinder, which has no AOF rewrite, so
        # none is ever in flight to copy pages.
        check("bgsave aof_current_cow_size 0 fresh",
              aof_current_cow_size(), 0)
        check("bgsave LASTSAVE arity",
              c.cmd("LASTSAVE", "x"),
              ("error", "ERR wrong number of arguments for 'lastsave' command"))
        check("COMMAND lists LASTSAVE", "LASTSAVE" in c.cmd("COMMAND"), True)
        check("bgsave SET", c.cmd("SET", "bgstr", "hello"), "OK")
        check("bgsave RPUSH", c.cmd("RPUSH", "bglist", "x", "y"), 2)
        check("bgsave SADD", c.cmd("SADD", "bgset", "a", "b"), 2)
        check("bgsave HSET", c.cmd("HSET", "bghash", "f1", "v1"), 1)
        check("bgsave SET ttl", c.cmd("SET", "bgttl", "v", "EX", "100"), "OK")
        check("bgsave SET expiring", c.cmd("SET", "bggone", "v", "PX", "50"), "OK")
        # Six mutating commands, one change each however many
        # elements they carried; reads and no-op writes add none.
        check("bgsave rdb_changes 6 after six writes",
              rdb_changes(), 6)
        check("bgsave GET counts no change",
              c.cmd("GET", "bgstr"), "hello")
        check("bgsave SET NX refused counts no change",
              c.cmd("SET", "bgstr", "other", "NX"), None)
        check("bgsave DEL missing counts no change",
              c.cmd("DEL", "bgmissing"), 0)
        check("bgsave rdb_changes still 6", rdb_changes(), 6)
        time.sleep(0.1)
        check("bgsave BGSAVE", c.cmd("BGSAVE"), "Background saving started")
        # The save runs on a worker thread; poll INFO until it lands.
        deadline = time.time() + 5
        saved = False
        current_seen = []
        while time.time() < deadline:
            info = c.cmd("INFO")
            current_seen.append(rdb_current_bgsave_sec(info))
            if "last_bgsave_status:ok" in info:
                saved = True
                break
            time.sleep(0.05)
        check("bgsave completes", saved, True)
        # While it ran the field read -1 (already landed by
        # the poll) or a small age in whole seconds, never
        # an epoch; this small snapshot may land before the
        # first poll, so no in-flight sample is required.
        check("bgsave rdb_current_bgsave_time_sec while saving",
              all(v == -1 or 0 <= v <= 5
                  for v in current_seen), True)
        check("bgsave rdb_current_bgsave_time_sec -1 after",
              rdb_current_bgsave_sec(), -1)
        # The worker writes the serialized buffer verbatim,
        # so the field is exactly dump.rdb's size now.
        cow_size = rdb_last_cow_size()
        check("bgsave rdb_last_cow_size is snapshot size",
              cow_size,
              os.path.getsize(os.path.join(bg_dir, "dump.rdb")))
        check("bgsave rdb_last_cow_size positive",
              cow_size > 0, True)
        check("bgsave INFO not in progress", "bgsave_in_progress:0" in c.cmd("INFO"), True)
        check("bgsave rdb_saves 1 after BGSAVE", rdb_saves(), 1)
        check("bgsave rdb_changes 0 after BGSAVE lands",
              rdb_changes(), 0)
        # A duration, not an epoch or an age: this small
        # snapshot takes well under a few seconds (0 in
        # practice), where an epoch second would be ~1.7e9.
        bgsave_sec = rdb_last_bgsave_sec()
        check("bgsave rdb_last_bgsave_time_sec is a duration",
              0 <= bgsave_sec <= 5, True)
        # rdb_last_save_time is epoch seconds of the last successful
        # save: 0 until one lands, then within a few seconds of now,
        # and in step with last_bgsave_time_ms.
        t_save = rdb_last_save_time(c.cmd("INFO"))
        check("bgsave INFO rdb_last_save_time set", t_save > 0, True)
        check("bgsave INFO rdb_last_save_time near now",
              abs(t_save - int(time.time())) <= 5, True)
        check("bgsave INFO rdb_last_save_time matches bgsave ms",
              abs(t_save * 1000 - bgsave_ms(c.cmd("INFO"))) < 5000, True)
        # LASTSAVE reports the same epoch second as INFO, and is
        # within a few seconds of now once a save has landed.
        check("bgsave LASTSAVE matches INFO", c.cmd("LASTSAVE"), t_save)
        check("bgsave LASTSAVE near now",
              abs(c.cmd("LASTSAVE") - int(time.time())) <= 5, True)
        # A synchronous SAVE advances it too: two saves a second apart
        # must report a later epoch second. Two changes since the
        # BGSAVE (a SET and its DEL) clear when the SAVE lands.
        check("bgsave SET change", c.cmd("SET", "bgchg", "v"), "OK")
        check("bgsave DEL change", c.cmd("DEL", "bgchg"), 1)
        check("bgsave rdb_changes 2 before SAVE", rdb_changes(), 2)
        check("bgsave SAVE", c.cmd("SAVE"), "OK")
        check("bgsave rdb_changes 0 after SAVE", rdb_changes(), 0)
        t1 = rdb_last_save_time(c.cmd("INFO"))
        time.sleep(1.2)
        check("bgsave SAVE again", c.cmd("SAVE"), "OK")
        t2 = rdb_last_save_time(c.cmd("INFO"))
        check("bgsave INFO rdb_last_save_time advances on SAVE", t2 > t1, True)
        check("bgsave LASTSAVE advances on SAVE", c.cmd("LASTSAVE"), t2)
        check("bgsave rdb_saves 3 after two SAVEs", rdb_saves(), 3)
        # A synchronous SAVE is not a background save: it
        # leaves the last BGSAVE's duration standing.
        check("bgsave rdb_last_bgsave_time_sec unmoved by SAVE",
              rdb_last_bgsave_sec(), bgsave_sec)
        # A synchronous SAVE is never a background save in
        # flight: the current field stays -1 across it.
        check("bgsave rdb_current_bgsave_time_sec -1 after SAVE",
              rdb_current_bgsave_sec(), -1)
        # A synchronous SAVE writes straight to its temp
        # file with no serialized buffer: it does not move
        # the last BGSAVE's size.
        check("bgsave rdb_last_cow_size unmoved by SAVE",
              rdb_last_cow_size(), cow_size)
        check("bgsave rdb_last_load_keys_expired unmoved",
              rdb_last_load_expired(), 0)
        check("bgsave rdb_last_load_keys_loaded unmoved",
              rdb_last_load_loaded(), 0)
        check("bgsave aof_enabled unmoved by SAVE",
              aof_enabled(), 1)
        # A SAVE/BGSAVE is a snapshot, not an AOF
        # rewrite: the field stays 0 across both.
        check("bgsave aof_rewrite_in_progress unmoved",
              aof_rewrite_in_progress(), 0)
        # A SAVE/BGSAVE schedules no AOF rewrite either:
        # the field stays 0 across both.
        check("bgsave aof_rewrite_scheduled unmoved",
              aof_rewrite_scheduled(), 0)
        # A SAVE/BGSAVE is a snapshot, not a rewrite:
        # the last-rewrite duration stays -1.
        check("bgsave aof_last_rewrite_time_sec unmoved",
              aof_last_rewrite_time_sec(), -1)
        # Likewise the in-flight rewrite age stays -1:
        # no rewrite starts during a SAVE/BGSAVE.
        check("bgsave aof_current_rewrite_time_sec unmoved",
              aof_current_rewrite_time_sec(), -1)
        # Likewise the last rewrite status stays ok:
        # a SAVE/BGSAVE is not a rewrite.
        check("bgsave aof_last_bgrewrite_status unmoved",
              aof_last_bgrewrite_status(), "ok")
        # The writes behind the SAVE/BGSAVE landed,
        # so the last-write status stays ok.
        check("bgsave aof_last_write_status unmoved",
              aof_last_write_status(), "ok")
        # Likewise the last rewrite's COW size
        # stays 0: a SAVE/BGSAVE is not a rewrite.
        check("bgsave aof_last_cow_size unmoved",
              aof_last_cow_size(), 0)
        # Likewise the in-flight rewrite's COW
        # size stays 0: no rewrite is running.
        check("bgsave aof_current_cow_size unmoved",
              aof_current_cow_size(), 0)
        check("bgsave INFO jobs completed",
              "threadpool_jobs_completed:1" in c.cmd("INFO"), True)
        with open(os.path.join(bg_dir, "dump.rdb"), "rb") as f:
            snap = f.read()
        check("bgsave file magic", snap[:6], b"CINDER")
        check("bgsave file has keys", b"bgstr" in snap and b"bghash" in snap, True)
        check("bgsave file skips expired key", b"bggone" not in snap, True)
        # The server stayed responsive while the save ran, and a
        # second BGSAVE starts cleanly once the first has finished:
        # its completion timestamp must advance past the first save's.
        t_before = bgsave_ms(c.cmd("INFO"))
        check("bgsave again", c.cmd("BGSAVE"), "Background saving started")
        # Serialized before this reply, so this write is not in
        # the snapshot whenever the worker lands it: it stays
        # counted after completion either way.
        check("bgsave SET during BGSAVE",
              c.cmd("SET", "bgchg", "v"), "OK")
        deadline = time.time() + 5
        saved = False
        while time.time() < deadline:
            if bgsave_ms(c.cmd("INFO")) > t_before:
                saved = True
                break
            time.sleep(0.05)
        check("bgsave second completes", saved, True)
        check("bgsave GET while saving", c.cmd("GET", "bgstr"), "hello")
        check("bgsave rdb_saves 4 after second BGSAVE", rdb_saves(), 4)
        check("bgsave rdb_changes 1 for write during BGSAVE",
              rdb_changes(), 1)
        bgsave_sec = rdb_last_bgsave_sec()
        check("bgsave rdb_last_bgsave_time_sec after 2nd BGSAVE",
              0 <= bgsave_sec <= 5, True)
        check("bgsave rdb_current_bgsave_time_sec -1 after 2nd",
              rdb_current_bgsave_sec(), -1)
        cow_size = rdb_last_cow_size()
        check("bgsave rdb_last_cow_size 2nd snapshot size",
              cow_size,
              os.path.getsize(os.path.join(bg_dir, "dump.rdb")))
        check("bgsave DEL during-BGSAVE key",
              c.cmd("DEL", "bgchg"), 1)
        check("bgsave rdb_changes 2", rdb_changes(), 2)
        # rdb_saves is a cumulative statistic: RESETSTAT zeroes
        # it (last-save state stands), and the next completed
        # save counts from there. rdb_changes_since_last_save
        # is persistence state, not a statistic: it stands.
        check("bgsave CONFIG RESETSTAT for rdb_saves",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("bgsave rdb_saves zeroed by RESETSTAT", rdb_saves(), 0)
        check("bgsave rdb_changes survives RESETSTAT",
              rdb_changes(), 2)
        check("bgsave rdb_last_bgsave_time_sec survives RESETSTAT",
              rdb_last_bgsave_sec(), bgsave_sec)
        check("bgsave rdb_current_bgsave_time_sec survives RESETSTAT",
              rdb_current_bgsave_sec(), -1)
        check("bgsave rdb_last_cow_size survives RESETSTAT",
              rdb_last_cow_size(), cow_size)
        check("bgsave load expired survives RESETSTAT",
              rdb_last_load_expired(), 0)
        check("bgsave load loaded survives RESETSTAT",
              rdb_last_load_loaded(), 0)
        check("bgsave aof_enabled survives RESETSTAT",
              aof_enabled(), 1)
        check("bgsave aof_rewrite survives RESETSTAT",
              aof_rewrite_in_progress(), 0)
        check("bgsave aof_rewrite_scheduled survives RESETSTAT",
              aof_rewrite_scheduled(), 0)
        check("bgsave aof_last_rewrite survives RESETSTAT",
              aof_last_rewrite_time_sec(), -1)
        check("bgsave aof_current_rewrite survives RESETSTAT",
              aof_current_rewrite_time_sec(), -1)
        check("bgsave aof_last_bgrewrite survives RESETSTAT",
              aof_last_bgrewrite_status(), "ok")
        check("bgsave aof_last_write survives RESETSTAT",
              aof_last_write_status(), "ok")
        check("bgsave aof_last_cow survives RESETSTAT",
              aof_last_cow_size(), 0)
        check("bgsave aof_current_cow survives RESETSTAT",
              aof_current_cow_size(), 0)
        check("bgsave LASTSAVE survives RESETSTAT",
              c.cmd("LASTSAVE") > 0, True)
        check("bgsave SAVE after RESETSTAT", c.cmd("SAVE"), "OK")
        check("bgsave rdb_saves 1 after post-reset SAVE",
              rdb_saves(), 1)
        check("bgsave rdb_changes 0 after post-reset SAVE",
              rdb_changes(), 0)
        check("bgsave rdb_last_bgsave_time_sec stands post-reset",
              rdb_last_bgsave_sec(), bgsave_sec)
        check("bgsave rdb_current_bgsave_time_sec -1 post-reset",
              rdb_current_bgsave_sec(), -1)
        check("bgsave rdb_last_cow_size stands post-reset",
              rdb_last_cow_size(), cow_size)
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)
    # Delete the AOF: the restart must restore from the background
    # snapshot alone.
    os.remove(os.path.join(bg_dir, "appendonly.aof"))
    proc = start_server(["--threads", "2"], data_dir=bg_dir, fresh=False)
    try:
        c = Client(PORT)
        check("bgsave reload GET", c.cmd("GET", "bgstr"), "hello")
        check("bgsave reload list", c.cmd("LRANGE", "bglist", "0", "-1"), ["x", "y"])
        check("bgsave reload set", sorted(c.cmd("SMEMBERS", "bgset")), ["a", "b"])
        check("bgsave reload hash", c.cmd("HGETALL", "bghash"), ["f1", "v1"])
        check("bgsave reload TTL survives", 90000 <= c.cmd("PTTL", "bgttl") <= 100000, True)
        check("bgsave reload expired gone", c.cmd("GET", "bggone"), None)
        check("bgsave reload DBSIZE", c.cmd("DBSIZE"), 5)
        # The snapshot this restart loaded held no key whose
        # TTL had passed (bggone expired before it was ever
        # saved), so the load dropped none as expired.
        check("bgsave reload load expired 0",
              rdb_last_load_expired(), 0)
        # The five keys DBSIZE counts are exactly the keys
        # that load restored (the AOF was deleted, so the
        # replay added none of them).
        check("bgsave reload load loaded 5",
              rdb_last_load_loaded(), 5)
        check("bgsave reload aof_enabled 1",
              aof_enabled(), 1)
        check("bgsave reload aof_rewrite_in_progress 0",
              aof_rewrite_in_progress(), 0)
        check("bgsave reload aof_rewrite_scheduled 0",
              aof_rewrite_scheduled(), 0)
        check("bgsave reload aof_last_rewrite_time_sec -1",
              aof_last_rewrite_time_sec(), -1)
        check("bgsave reload aof_current_rewrite_time_sec -1",
              aof_current_rewrite_time_sec(), -1)
        check("bgsave reload aof_last_bgrewrite_status ok",
              aof_last_bgrewrite_status(), "ok")
        check("bgsave reload aof_last_write_status ok",
              aof_last_write_status(), "ok")
        check("bgsave reload aof_last_cow_size 0",
              aof_last_cow_size(), 0)
        check("bgsave reload aof_current_cow_size 0",
              aof_current_cow_size(), 0)
        # Seed two keys that are alive at SAVE time and dead
        # by the next restart, plus one keeper: the load
        # must drop exactly the two and say so.
        check("bgsave SET loadexp1",
              c.cmd("SET", "loadexp1", "v", "PX", "400"), "OK")
        check("bgsave SET loadexp2",
              c.cmd("SET", "loadexp2", "v", "PX", "400"), "OK")
        check("bgsave SET loadkeep",
              c.cmd("SET", "loadkeep", "v"), "OK")
        check("bgsave SAVE loadexp snapshot",
              c.cmd("SAVE"), "OK")
        check("bgsave load expired unmoved by SAVE",
              rdb_last_load_expired(), 0)
        check("bgsave load loaded unmoved by SAVE",
              rdb_last_load_loaded(), 5)
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # Restart past the seeded keys' TTL, AOF deleted again so
    # the snapshot load alone decides: both expiring keys are
    # dropped by the load and counted, the keeper loads.
    os.remove(os.path.join(bg_dir, "appendonly.aof"))
    time.sleep(0.5)
    proc = start_server(["--threads", "2"], data_dir=bg_dir, fresh=False)
    try:
        c = Client(PORT)
        check("bgsave load expired counted",
              rdb_last_load_expired(), 2)
        # Eight records in that snapshot, two dropped as
        # expired above, so six restored: the five from
        # the earlier reload plus the keeper.
        check("bgsave load loaded counted",
              rdb_last_load_loaded(), 6)
        check("bgsave load loaded DBSIZE agrees",
              c.cmd("DBSIZE"), 6)
        check("bgsave loadexp1 gone", c.cmd("GET", "loadexp1"), None)
        check("bgsave loadexp2 gone", c.cmd("GET", "loadexp2"), None)
        check("bgsave loadkeep loaded",
              c.cmd("GET", "loadkeep"), "v")
        # Persistence state, not a statistic: RESETSTAT and a
        # later SAVE both leave the load's count standing.
        check("bgsave CONFIG RESETSTAT load expired",
              c.cmd("CONFIG", "RESETSTAT"), "OK")
        check("bgsave load expired survives RESETSTAT 2",
              rdb_last_load_expired(), 2)
        check("bgsave load loaded survives RESETSTAT",
              rdb_last_load_loaded(), 6)
        check("bgsave aof_enabled survives RESETSTAT 2",
              aof_enabled(), 1)
        check("bgsave aof_rewrite survives RESETSTAT 2",
              aof_rewrite_in_progress(), 0)
        check("bgsave aof_rewrite_scheduled survives RESETSTAT 2",
              aof_rewrite_scheduled(), 0)
        check("bgsave aof_last_rewrite survives RESETSTAT 2",
              aof_last_rewrite_time_sec(), -1)
        check("bgsave aof_current_rewrite survives RESETSTAT 2",
              aof_current_rewrite_time_sec(), -1)
        check("bgsave aof_last_bgrewrite survives RESETSTAT 2",
              aof_last_bgrewrite_status(), "ok")
        check("bgsave aof_last_write survives RESETSTAT 2",
              aof_last_write_status(), "ok")
        check("bgsave aof_last_cow survives RESETSTAT 2",
              aof_last_cow_size(), 0)
        check("bgsave aof_current_cow survives RESETSTAT 2",
              aof_current_cow_size(), 0)
        check("bgsave SAVE after load expired",
              c.cmd("SAVE"), "OK")
        check("bgsave load expired stands post-SAVE",
              rdb_last_load_expired(), 2)
        check("bgsave load loaded stands post-SAVE",
              rdb_last_load_loaded(), 6)
        check("bgsave aof_enabled stands post-SAVE",
              aof_enabled(), 1)
        check("bgsave aof_rewrite stands post-SAVE",
              aof_rewrite_in_progress(), 0)
        check("bgsave aof_rewrite_scheduled stands post-SAVE",
              aof_rewrite_scheduled(), 0)
        check("bgsave aof_last_rewrite stands post-SAVE",
              aof_last_rewrite_time_sec(), -1)
        check("bgsave aof_current_rewrite stands post-SAVE",
              aof_current_rewrite_time_sec(), -1)
        check("bgsave aof_last_bgrewrite stands post-SAVE",
              aof_last_bgrewrite_status(), "ok")
        check("bgsave aof_last_write stands post-SAVE",
              aof_last_write_status(), "ok")
        check("bgsave aof_last_cow stands post-SAVE",
              aof_last_cow_size(), 0)
        check("bgsave aof_current_cow stands post-SAVE",
              aof_current_cow_size(), 0)
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # Benchmark tool: tools/bench.py runs against a live server and
    # exits 0 with a Markdown table (one row per operation). A small
    # run here just proves the tool works end to end; the real
    # numbers vs Redis live in the README Benchmarks section.
    bench_dir = os.path.join(TMPDIR, "cinder-smoke-bench")
    proc = start_server(data_dir=bench_dir)
    try:
        bench = subprocess.run(
            [sys.executable, os.path.join(os.path.dirname(
                os.path.abspath(__file__)), "..", "tools", "bench.py"),
             "--port", str(PORT), "--requests", "200", "--pipeline", "10"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
            timeout=60,
        )
        check("bench exits 0", bench.returncode, 0)
        check("bench reports SET", "| `SET` |" in bench.stdout, True)
        check("bench reports GET", "| `GET` |" in bench.stdout, True)
        check("bench reports pipelined", "| `SET-pipelined` |" in bench.stdout, True)
        c = Client(PORT)
        check("bench INFO version", "0.194.0" in c.cmd("INFO"), True)
        c.cmd("SHUTDOWN")
        c.close()
        proc.wait(timeout=5)
    finally:
        if proc.poll() is None:
            proc.terminate()
            proc.wait(timeout=5)

    # Replication: REPLICAOF streams a full sync, then live writes.
    # A key whose TTL passed before the sync is not in the dump.
    repl_primary_dir = os.path.join(TMPDIR, "cinder-smoke-repl-primary")
    repl_replica_dir = os.path.join(TMPDIR, "cinder-smoke-repl-replica")
    primary = start_server(data_dir=repl_primary_dir)
    replica = None
    try:
        p = Client(PORT)
        check("repl SET", p.cmd("SET", "repstr", "hello"), "OK")
        check("repl RPUSH", p.cmd("RPUSH", "replist", "x", "y", "z"), 3)
        check("repl SADD", p.cmd("SADD", "repset", "a", "b"), 2)
        check("repl HSET", p.cmd("HSET", "rephash", "f1", "v1", "f2", "v2"), 2)
        check("repl ZADD", p.cmd("ZADD", "repzset", "1.5", "a", "2", "b"), 2)
        check("repl PFADD", p.cmd("PFADD", "rephll", "a", "b", "c"), 1)
        check("repl SET ttl", p.cmd("SET", "repttl", "v", "EX", "100"), "OK")
        check("repl SET gone soon", p.cmd("SET", "repgone", "v", "PX", "50"), "OK")
        check("repl HSET fexp", p.cmd("HSET", "repfieldttl", "keep", "k", "gone", "g", "timed", "t"), 3)
        check("repl HPEXPIREAT fexp", p.cmd("HPEXPIREAT", "repfieldttl", str(int(time.time() * 1000) + 3600000), "FIELDS", "1", "timed"), [1])
        check("repl HPEXPIRE fexp short", p.cmd("HPEXPIRE", "repfieldttl", "50", "FIELDS", "1", "gone"), [1])
        check("repl XADD repstream", p.cmd("XADD", "repstream", "1000-1", "f1", "v1", "f2", "v2"), "1000-1")
        check("repl XADD repstream 2", p.cmd("XADD", "repstream", "1000-2", "f1", "v1"), "1000-2")
        # Bit keys, including values ending in a zero byte, which the
        # full sync rebuilds with a trailing SETBIT.
        check("repl SETBIT trailing NUL", p.cmd("SETBIT", "repbits", "7", "0"), 0)
        check("repl SETBIT mixed", p.cmd("SETBIT", "repbits2", "7", "1"), 0)
        check("repl SETBIT mixed tail", p.cmd("SETBIT", "repbits2", "15", "0"), 0)
        time.sleep(0.1)  # repgone expires before the sync: it must not appear
        replica = start_server(port=7778, data_dir=repl_replica_dir)
        r = Client(7778)
        # concurrent_connections_peak boundary: on the
        # replica-to-be, RESETSTAT with only r connected
        # resets the peak to 1; the outbound link REPLICAOF
        # then dials is not a client and must not raise it.
        # On the primary, the replica connection arrives as
        # a normal client and counts at accept (p plus it),
        # then drops out of connected_clients once it is
        # marked a replica, the peak keeping the 2.
        deadline = time.time() + 5
        repl_connected = None
        while time.time() < deadline:
            repl_connected = stats_fields(r.cmd(
                "INFO", "clients")).get("connected_clients")
            if repl_connected == "1":
                break
            time.sleep(0.01)
        check("repl peak test one client on replica",
              repl_connected, "1")
        check("CONFIG RESETSTAT peak on replica",
              r.cmd("CONFIG", "RESETSTAT"), "OK")
        check("repl connections peak before REPLICAOF",
              stats_fields(r.cmd("INFO", "stats")).get(
                  "concurrent_connections_peak"), "1")
        check("repl INFO master role", "role:master" in p.cmd("INFO"), True)
        check("repl REPLICAOF", r.cmd("REPLICAOF", "127.0.0.1", "7777"), "OK")
        check("repl REPLICAOF bad port", r.cmd("REPLICAOF", "127.0.0.1", "99999"),
              ("error", "ERR invalid port"))
        # The full sync arrives asynchronously; poll for it.
        deadline = time.time() + 5
        synced = False
        while time.time() < deadline:
            try:
                if (r.cmd("GET", "repstr") == "hello" and
                        r.cmd("LRANGE", "replist", "0", "-1") == ["x", "y", "z"]):
                    synced = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("repl full sync arrived", synced, True)
        check("repl sync set", sorted(r.cmd("SMEMBERS", "repset")), ["a", "b"])
        check("repl sync hash", r.cmd("HGETALL", "rephash"), ["f1", "v1", "f2", "v2"])
        check("repl sync zset", r.cmd("ZCARD", "repzset"), 2)
        check("repl sync zset score", r.cmd("ZSCORE", "repzset", "a"), "1.5")
        check("repl sync hll", r.cmd("PFCOUNT", "rephll"), 3)
        check("repl sync TTL survives", 90000 <= r.cmd("PTTL", "repttl") <= 100000, True)
        check("repl sync skips expired key", r.cmd("GET", "repgone"), None)
        check("repl sync hash field TTL", r.cmd("HGETALL", "repfieldttl"), ["keep", "k", "timed", "t"])
        check("repl sync hash field TTL value", 3500000 <= r.cmd("HPTTL", "repfieldttl", "FIELDS", "1", "timed")[0] <= 3600000, True)
        check("repl sync skips expired field", r.cmd("HGET", "repfieldttl", "gone"), None)
        check("repl sync bit key trailing NUL", r.cmd("STRLEN", "repbits"), 1)
        check("repl sync bit key bit", r.cmd("GETBIT", "repbits", "7"), 0)
        check("repl sync bit key mixed len", r.cmd("STRLEN", "repbits2"), 2)
        check("repl sync bit key mixed bit", r.cmd("GETBIT", "repbits2", "7"), 1)
        check("repl sync bit key mixed count", r.cmd("BITCOUNT", "repbits2"), 1)
        # The stream's entries rode the full sync: an ID at or below
        # the top still errors on the replica.
        check("repl sync stream top", r.cmd("XADD", "repstream", "1000-2", "f1", "v1"),
              ("error", "ERR The ID specified in XADD is equal or smaller than the target stream top item"))
        check("repl sync stream wrongtype", r.cmd("HSET", "repstream", "a", "1"), wrongtype)
        check("repl INFO replica role", "role:replica" in r.cmd("INFO"), True)
        check("repl INFO replicas", "connected_replicas:1" in p.cmd("INFO"), True)
        check("repl connections peak link not a client",
              stats_fields(r.cmd("INFO", "stats")).get(
                  "concurrent_connections_peak"), "1")
        check("repl connected clients primary excludes replica",
              stats_fields(p.cmd("INFO", "clients")).get(
                  "connected_clients"), "1")
        check("repl connections peak primary counted accept",
              stats_fields(p.cmd("INFO", "stats")).get(
                  "concurrent_connections_peak"), "2")
        # Live writes stream after the sync.
        check("repl live SET", p.cmd("SET", "newkey", "live"), "OK")
        check("repl live XADD", p.cmd("XADD", "repstream", "1000-3", "f3", "v3"), "1000-3")
        check("repl live INCR", p.cmd("INCR", "repcounter"), 1)
        check("repl live DEL", p.cmd("DEL", "repstr"), 1)
        check("repl live LPUSH", p.cmd("LPUSH", "replist", "front"), 4)
        check("repl live ZADD zset2", p.cmd("ZADD", "repz2", "10", "a", "1", "c"), 2)
        check("repl live PFADD", p.cmd("PFADD", "rephll", "d"), 1)
        check("repl live HEXPIRE", p.cmd("HEXPIRE", "rephash", "60", "FIELDS", "1", "f1"), [1])
        check("repl live HMSET", p.cmd("HMSET", "rephash", "f3", "v3"), "OK")
        check("repl live ZUNIONSTORE", p.cmd("ZUNIONSTORE", "repunion", "2", "repzset", "repz2"), 3)
        check("repl live ZDIFFSTORE", p.cmd("ZDIFFSTORE", "repdiff", "2", "repzset", "repz2"), 1)
        check("repl live ZREMRANGEBYSCORE", p.cmd("ZREMRANGEBYSCORE", "repzset", "1", "2"), 2)
        deadline = time.time() + 5
        streamed = False
        while time.time() < deadline:
            try:
                if (r.cmd("GET", "newkey") == "live" and
                        r.cmd("GET", "repstr") is None and
                        r.cmd("GET", "repcounter") == "1" and
                        r.cmd("ZCARD", "repzset") == 0 and
                        r.cmd("ZCARD", "repunion") == 3):
                    streamed = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("repl streamed writes arrived", streamed, True)
        check("repl streamed hll", r.cmd("PFCOUNT", "rephll"), 4)
        # The live XADD streamed too: the replica's top moved to 1000-3.
        check("repl streamed XADD top", r.cmd("XADD", "repstream", "1000-3", "f3", "v3"),
              ("error", "ERR The ID specified in XADD is equal or smaller than the target stream top item"))
        check("repl streamed zunionstore", r.cmd("ZSCORE", "repunion", "a"), "11.5")
        check("repl streamed zdiffstore", r.cmd("ZSCORE", "repdiff", "b"), "2")
        check("repl streamed list", r.cmd("LRANGE", "replist", "0", "-1"),
              ["front", "x", "y", "z"])
        check("repl streamed HEXPIRE", 55 <= r.cmd("HTTL", "rephash", "FIELDS", "1", "f1")[0] <= 60, True)
        check("repl streamed HMSET", r.cmd("HGETALL", "rephash"),
              ["f1", "v1", "f2", "v2", "f3", "v3"])
        # total_net_repl_input_bytes /
        # total_net_repl_output_bytes: the replication share
        # of the net byte counters, counted at the same
        # read/write sites for sockets that are replication
        # sockets at the moment of transfer. So far the
        # replica's PSYNC request was read on the primary
        # while it was still a normal client (primary repl
        # input 0), everything the primary wrote back since
        # -- +FULLRESYNC, the dump, the live stream -- is
        # its repl output and, byte for byte, the replica's
        # repl input, and the replica's only repl output is
        # the 12-byte PSYNC request itself (replies to
        # streamed commands are discarded, never written).
        def repl_net_counts(client):
            f = stats_fields(client.cmd("INFO", "stats"))
            return (f.get("total_net_repl_input_bytes"),
                    f.get("total_net_repl_output_bytes"))

        repl_p_in, repl_p_out = repl_net_counts(p)
        repl_r_in, repl_r_out = repl_net_counts(r)
        check("repl net primary handshake boundary",
              (repl_p_in, int(repl_p_out) > 0), ("0", True))
        check("repl net replica handshake boundary",
              (repl_r_in == repl_p_out, repl_r_out),
              (True, "12"))
        # unexpected_error_replies: the subset of the replica's
        # total_error_replies streamed from the primary. The
        # sync dump and live writes above all applied cleanly,
        # and the replica's own client errors (the XADD top and
        # HSET wrongtype checks) are expected, so it reads 0.
        # Diverge the replica with a local write, then have the
        # primary stream a command that succeeds there and
        # errors here: that one counts, in both counters.
        def repl_error_counts():
            f = stats_fields(r.cmd("INFO", "stats"))
            return (f.get("total_error_replies"),
                    f.get("unexpected_error_replies"))

        repl_total_before, repl_unexpected_before = \
            repl_error_counts()
        check("repl unexpected_error_replies starts zero",
              repl_unexpected_before, "0")
        check("repl divergent local SET",
              r.cmd("SET", "repdivergent", "hello"), "OK")
        check("repl divergent primary RPUSH",
              p.cmd("RPUSH", "repdivergent", "x"), 1)
        repl_counts = None
        deadline = time.time() + 5
        while time.time() < deadline:
            repl_counts = repl_error_counts()
            if repl_counts[1] == "1":
                break
            time.sleep(0.1)
        check("repl unexpected_error_replies streamed error",
              repl_counts,
              (str(int(repl_total_before) + 1), "1"))
        check("repl divergent key unchanged",
              r.cmd("GET", "repdivergent"), "hello")
        check("CONFIG RESETSTAT zeroes unexpected on replica",
              r.cmd("CONFIG", "RESETSTAT"), "OK")
        check("repl unexpected_error_replies zeroed by RESETSTAT",
              repl_error_counts(), ("0", "0"))
        # dump_payload_sanitizations: the RESTORE a client asks
        # the primary for counts there; the same RESTORE streamed
        # to the replica is validated whole the same way and
        # counts nothing there (Redis's sanitize-dump-payload
        # clients default). The replica's counter was zeroed by
        # the RESETSTAT above and no client has restored on it.
        def sanitizations_on(client):
            return stats_fields(client.cmd("INFO", "stats")).get(
                "dump_payload_sanitizations")

        check("repl SET dps source",
              p.cmd("SET", "dpsrepl:src", "hello"), "OK")
        dpsrepl_before = int(sanitizations_on(p))
        check("repl RESTORE on primary",
              p.cmd("RESTORE", "dpsrepl:dst", "0",
                    p.cmd("DUMP", "dpsrepl:src")), "OK")
        check("repl dump sanitizations count on primary",
              sanitizations_on(p), str(dpsrepl_before + 1))
        dpsrepl_arrived = None
        deadline = time.time() + 5
        while time.time() < deadline:
            dpsrepl_arrived = r.cmd("GET", "dpsrepl:dst")
            if dpsrepl_arrived == "hello":
                break
            time.sleep(0.1)
        check("repl streamed RESTORE arrived",
              dpsrepl_arrived, "hello")
        check("repl dump sanitizations streamed counts none",
              sanitizations_on(r), "0")
        # total_net_repl_input_bytes /
        # total_net_repl_output_bytes, exact accounting:
        # after RESETSTAT on both, normal client traffic on
        # either node moves neither counter, and one streamed
        # SET moves exactly its wire bytes: out of the
        # primary, into the replica, nothing back.
        check("CONFIG RESETSTAT repl net primary",
              p.cmd("CONFIG", "RESETSTAT"), "OK")
        check("CONFIG RESETSTAT repl net replica",
              r.cmd("CONFIG", "RESETSTAT"), "OK")
        check("repl net zeroed primary", repl_net_counts(p),
              ("0", "0"))
        check("repl net zeroed replica", repl_net_counts(r),
              ("0", "0"))
        check("repl net normal PING primary",
              p.cmd("PING"), "PONG")
        check("repl net normal PING replica",
              r.cmd("PING"), "PONG")
        check("repl net normal traffic primary",
              repl_net_counts(p), ("0", "0"))
        check("repl net normal traffic replica",
              repl_net_counts(r), ("0", "0"))
        repl_streamed = (b"*3\r\n$3\r\nSET\r\n$9\r\n"
                         b"replnet:k\r\n$1\r\nv\r\n")
        check("repl net SET", p.cmd("SET", "replnet:k", "v"),
              "OK")
        repl_arrived = None
        deadline = time.time() + 5
        while time.time() < deadline:
            repl_arrived = r.cmd("GET", "replnet:k")
            if repl_arrived == "v":
                break
            time.sleep(0.1)
        check("repl net streamed SET arrived", repl_arrived, "v")
        check("repl net primary after streamed SET",
              repl_net_counts(p),
              ("0", str(len(repl_streamed))))
        check("repl net replica after streamed SET",
              repl_net_counts(r),
              (str(len(repl_streamed)), "0"))
        # A second streamed write accumulates the same way,
        # and RESETSTAT zeroes each node independently.
        check("repl net SET again",
              p.cmd("SET", "replnet:k", "w"), "OK")
        repl_arrived = None
        deadline = time.time() + 5
        while time.time() < deadline:
            repl_arrived = r.cmd("GET", "replnet:k")
            if repl_arrived == "w":
                break
            time.sleep(0.1)
        check("repl net second SET arrived", repl_arrived, "w")
        check("repl net primary accumulates",
              repl_net_counts(p),
              ("0", str(2 * len(repl_streamed))))
        check("repl net replica accumulates",
              repl_net_counts(r),
              (str(2 * len(repl_streamed)), "0"))
        check("CONFIG RESETSTAT repl net primary again",
              p.cmd("CONFIG", "RESETSTAT"), "OK")
        check("repl net primary re-zeroed",
              repl_net_counts(p), ("0", "0"))
        check("repl net replica untouched by primary reset",
              repl_net_counts(r),
              (str(2 * len(repl_streamed)), "0"))
        check("CONFIG RESETSTAT repl net replica again",
              r.cmd("CONFIG", "RESETSTAT"), "OK")
        check("repl net replica re-zeroed",
              repl_net_counts(r), ("0", "0"))
        # instantaneous_input_repl_kbps /
        # instantaneous_output_repl_kbps: the repl byte
        # counters' rates, sampled on the same ring as the
        # total kbps pair and reported in the same
        # two-decimal kbps form, last in the field order.
        # They read 0.00 right after RESETSTAT (the window
        # is cleared with the counters), normal client
        # traffic alone leaves both at 0.00 while it moves
        # the totals, a burst of streamed writes is the
        # primary's output rate and the replica's input
        # rate (nothing comes back, so the other side of
        # each pair stays 0.00), RESETSTAT clears them, and
        # they decay to 0.00 once the samples age out of
        # the 1.6 s window on an idle pair.
        def repl_kbps(client):
            f = stats_fields(client.cmd("INFO", "stats"))
            return (float(f["instantaneous_input_repl_kbps"]),
                    float(f["instantaneous_output_repl_kbps"]))

        check("CONFIG RESETSTAT repl kbps primary",
              p.cmd("CONFIG", "RESETSTAT"), "OK")
        check("CONFIG RESETSTAT repl kbps replica",
              r.cmd("CONFIG", "RESETSTAT"), "OK")
        repl_kbps_raw = p.cmd("INFO", "stats")
        check("INFO stats repl kbps field order",
              [line.split(":")[0]
               for line in repl_kbps_raw.split("\r\n")
               if ":" in line and not line.startswith("#")][-19:],
              ["instantaneous_input_repl_kbps",
               "instantaneous_output_repl_kbps",
               "concurrent_connections_peak",
               "rdb_saves",
               "rdb_changes_since_last_save",
               "rdb_last_bgsave_time_sec",
               "rdb_current_bgsave_time_sec",
               "rdb_last_cow_size",
               "rdb_last_load_keys_expired",
               "rdb_last_load_keys_loaded",
               "aof_enabled",
               "aof_rewrite_in_progress",
               "aof_rewrite_scheduled",
               "aof_last_rewrite_time_sec",
               "aof_current_rewrite_time_sec",

               "aof_last_bgrewrite_status",
               "aof_last_write_status",
               "aof_last_cow_size",
               "aof_current_cow_size"])
        check("repl kbps zeroed primary",
              repl_kbps(p), (0.0, 0.0))
        check("repl kbps zeroed replica",
              repl_kbps(r), (0.0, 0.0))
        time.sleep(0.2)
        p.s.sendall(b"*1\r\n$4\r\nPING\r\n" * 100)
        check("repl kbps normal PING burst primary",
              [p._read_reply() for _ in range(100)],
              ["PONG"] * 100)
        r.s.sendall(b"*1\r\n$4\r\nPING\r\n" * 100)
        check("repl kbps normal PING burst replica",
              [r._read_reply() for _ in range(100)],
              ["PONG"] * 100)
        check("repl kbps normal traffic primary",
              repl_kbps(p), (0.0, 0.0))
        check("repl kbps normal traffic replica",
              repl_kbps(r), (0.0, 0.0))
        repl_kbps_value = "x" * 4096
        repl_kbps_streamed = (
            b"*3\r\n$3\r\nSET\r\n$10\r\nreplkbps:k\r\n"
            b"$4096\r\n" + repl_kbps_value.encode() + b"\r\n")
        for _ in range(20):
            p.cmd("SET", "replkbps:k", repl_kbps_value)
        repl_kbps_arrived = None
        deadline = time.time() + 5
        while time.time() < deadline:
            repl_kbps_arrived = repl_net_counts(r)[0]
            if repl_kbps_arrived == str(
                    20 * len(repl_kbps_streamed)):
                break
            time.sleep(0.05)
        check("repl kbps streamed burst arrived",
              repl_kbps_arrived,
              str(20 * len(repl_kbps_streamed)))
        repl_kbps_p = repl_kbps(p)
        check("repl kbps primary under streamed burst",
              (repl_kbps_p[0], repl_kbps_p[1] > 10.0),
              (0.0, True))
        repl_kbps_r = repl_kbps(r)
        check("repl kbps replica under streamed burst",
              (repl_kbps_r[0] > 10.0, repl_kbps_r[1]),
              (True, 0.0))
        check("CONFIG RESETSTAT clears repl kbps primary",
              p.cmd("CONFIG", "RESETSTAT"), "OK")
        check("CONFIG RESETSTAT clears repl kbps replica",
              r.cmd("CONFIG", "RESETSTAT"), "OK")
        check("repl kbps cleared primary",
              repl_kbps(p), (0.0, 0.0))
        check("repl kbps cleared replica",
              repl_kbps(r), (0.0, 0.0))
        time.sleep(0.2)
        for _ in range(10):
            p.cmd("SET", "replkbps:k", repl_kbps_value)
        repl_kbps_arrived = None
        deadline = time.time() + 5
        while time.time() < deadline:
            repl_kbps_arrived = repl_net_counts(r)[0]
            if repl_kbps_arrived == str(
                    10 * len(repl_kbps_streamed)):
                break
            time.sleep(0.05)
        check("repl kbps second burst arrived",
              repl_kbps_arrived,
              str(10 * len(repl_kbps_streamed)))
        check("repl kbps rises again primary",
              repl_kbps(p)[1] > 10.0, True)
        check("repl kbps rises again replica",
              repl_kbps(r)[0] > 10.0, True)
        time.sleep(1.75)
        check("repl kbps decays idle primary",
              repl_kbps(p), (0.0, 0.0))
        check("repl kbps decays idle replica",
              repl_kbps(r), (0.0, 0.0))
        check("CONFIG RESETSTAT after repl kbps primary",
              p.cmd("CONFIG", "RESETSTAT"), "OK")
        check("CONFIG RESETSTAT after repl kbps replica",
              r.cmd("CONFIG", "RESETSTAT"), "OK")
        # Replication offsets: the primary counts forwarded stream bytes,
        # the replica tracks the same position, and PSYNC answers
        # FULLRESYNC (no backlog yet) then a full sync.
        def info_field(info, name):
            for line in info.split("\r\n"):
                if line.startswith(name + ":"):
                    return line[len(name) + 1:]
            return None

        def resp_len(args):
            n = len(f"*{len(args)}\r\n".encode())
            for a in args:
                b = a if isinstance(a, bytes) else str(a).encode()
                n += len(f"${len(b)}\r\n".encode()) + len(b) + 2
            return n

        pinfo = p.cmd("INFO")
        replid = info_field(pinfo, "master_replid")
        check("repl INFO master_replid 40 hex",
              len(replid or "") == 40 and
              all(ch in "0123456789abcdef" for ch in replid), True)
        check("repl INFO backlog active", "repl_backlog_active:1" in pinfo, True)
        check("repl INFO backlog size", "repl_backlog_size:1048576" in pinfo, True)
        check("repl INFO backlog histlen",
              int(info_field(pinfo, "repl_backlog_histlen")) > 0, True)
        off_before = int(info_field(pinfo, "master_repl_offset"))
        check("repl offset SET", p.cmd("SET", "offkey", "offval"), "OK")
        off_after = int(info_field(p.cmd("INFO"), "master_repl_offset"))
        check("repl offset grows by command bytes", off_after - off_before,
              resp_len(["SET", "offkey", "offval"]))
        # The replica's slave offset catches up to the primary's.
        deadline = time.time() + 5
        caught_up = False
        while time.time() < deadline:
            rinfo = r.cmd("INFO")
            if (info_field(rinfo, "slave_repl_offset") == str(off_after) and
                    info_field(rinfo, "master_replid") == replid):
                caught_up = True
                break
            time.sleep(0.1)
        check("repl slave offset catches up", caught_up, True)
        check("repl INFO replica line",
              "replica0:ip=127.0.0.1,port=" in p.cmd("INFO") and
              f",offset={off_after}" in p.cmd("INFO"), True)
        # PSYNC with an unknown run id ("?") answers +FULLRESYNC with
        # the primary's run id and offset, then streams a full sync.
        ps = Client(PORT)
        ps.s.sendall(b"PSYNC ? -1\r\n")
        line = ps._read_line()
        check("psync fullresync line",
              line.startswith(b"+FULLRESYNC ") and replid.encode() in line, True)
        check("psync fullresync offset",
              line.decode().rsplit(" ", 1)[1] == str(off_after), True)
        dump = []
        while True:
            item = ps._read_reply()
            if item == "FULLSYNC OK":
                break
            dump.append(item)
        check("psync dump starts with FLUSHALL", dump[0], ["FLUSHALL"])
        check("psync dump has live key", ["SET", "newkey", "live"] in dump, True)
        check("psync dump has offset key", ["SET", "offkey", "offval"] in dump, True)
        ps.close()
        deadline = time.time() + 5
        back_to_one = False
        while time.time() < deadline:
            if "connected_replicas:1" in p.cmd("INFO"):
                back_to_one = True
                break
            time.sleep(0.1)
        check("repl INFO replicas back to 1", back_to_one, True)
        # Partial resync: a replica that drops and reconnects while its
        # offset is still in the primary's backlog resumes with
        # +CONTINUE and replays only the missed writes. No FLUSHALL
        # runs, so a key written directly to the replica survives —
        # that is what distinguishes a partial resync from a full one.
        # The drop is a clean shutdown: the shutdown persists the
        # replica's stream position, and the restart resumes from it.
        # (REPLICAOF NO ONE is promotion now, not a transient detach:
        # it forgets the stream position, so reattaching after one
        # full-syncs.)
        check("partial local write", r.cmd("SET", "localonly", "keepme"), "OK")
        check("partial local read", r.cmd("GET", "localonly"), "keepme")
        check("partial shutdown", r.cmd("SHUTDOWN"), "OK")
        r.close()
        replica.wait(timeout=5)
        replica = None
        check("partial missed SET 1", p.cmd("SET", "missed1", "one"), "OK")
        check("partial missed SET 2", p.cmd("SET", "missed2", "two"), "OK")
        off_missed = int(info_field(p.cmd("INFO"), "master_repl_offset"))
        replica = start_server(port=7778, data_dir=repl_replica_dir, fresh=False)
        r = Client(7778)
        check("partial reattach", r.cmd("REPLICAOF", "127.0.0.1", "7777"), "OK")
        deadline = time.time() + 5
        resumed = False
        while time.time() < deadline:
            try:
                if (r.cmd("GET", "missed1") == "one" and
                        r.cmd("GET", "missed2") == "two" and
                        r.cmd("GET", "localonly") == "keepme"):
                    resumed = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("partial resync replays missed writes", resumed, True)
        check("partial resync keeps local-only key",
              r.cmd("GET", "localonly"), "keepme")
        deadline = time.time() + 5
        caught_up = False
        while time.time() < deadline:
            if info_field(r.cmd("INFO"), "slave_repl_offset") == str(off_missed):
                caught_up = True
                break
            time.sleep(0.1)
        check("partial resync slave offset catches up", caught_up, True)
        # Detach: writes stop flowing, and the replica keeps its data.
        check("repl REPLICAOF NO ONE", r.cmd("REPLICAOF", "NO", "ONE"), "OK")
        check("repl INFO back to master", "role:master" in r.cmd("INFO"), True)
        check("repl after detach SET", p.cmd("SET", "afterdetach", "no"), "OK")
        time.sleep(0.3)
        check("repl after detach not streamed", r.cmd("GET", "afterdetach"), None)
        check("repl after detach keeps data", r.cmd("GET", "newkey"), "live")
        check("repl INFO replicas gone", "connected_replicas:0" in p.cmd("INFO"), True)
        r.cmd("SHUTDOWN")
        r.close()
        replica.wait(timeout=5)
        replica = None
        p.cmd("SHUTDOWN")
        p.close()
        primary.wait(timeout=5)
        primary = None
    finally:
        if replica is not None and replica.poll() is None:
            replica.terminate()
            replica.wait(timeout=5)
        if primary is not None and primary.poll() is None:
            primary.terminate()
            primary.wait(timeout=5)
    # Restart the replica: its AOF must rebuild the replicated data,
    # and the key written after the detach must stay absent.
    replica = start_server(port=7778, data_dir=repl_replica_dir, fresh=False)
    try:
        r = Client(7778)
        check("repl AOF reload GET", r.cmd("GET", "newkey"), "live")
        check("repl AOF reload list", r.cmd("LRANGE", "replist", "0", "-1"),
              ["front", "x", "y", "z"])
        check("repl AOF reload no detached key", r.cmd("GET", "afterdetach"), None)
        check("repl AOF reload hash", r.cmd("HGETALL", "rephash"),
              ["f1", "v1", "f2", "v2", "f3", "v3"])
        r.cmd("SHUTDOWN")
        r.close()
        replica.wait(timeout=5)
    finally:
        if replica.poll() is None:
            replica.terminate()
            replica.wait(timeout=5)

    # Backlog fallback: with a tiny backlog, a replica whose offset has
    # aged out of it gets a full resync instead — the FLUSHALL wipes a
    # key written directly to the replica, and the dump rebuilds the
    # whole dataset.
    fb_primary_dir = os.path.join(TMPDIR, "cinder-smoke-fallback-primary")
    fb_replica_dir = os.path.join(TMPDIR, "cinder-smoke-fallback-replica")
    fb_primary = start_server(["--repl-backlog-size", "128"],
                              port=7779, data_dir=fb_primary_dir)
    fb_replica = None
    try:
        fp = Client(7779)
        check("fallback INFO backlog size",
              "repl_backlog_size:128" in fp.cmd("INFO"), True)
        check("fallback SET base", fp.cmd("SET", "fbkey", "base"), "OK")
        fb_replica = start_server(port=7780, data_dir=fb_replica_dir)
        fr = Client(7780)
        check("fallback REPLICAOF", fr.cmd("REPLICAOF", "127.0.0.1", "7779"), "OK")
        deadline = time.time() + 5
        fb_synced = False
        while time.time() < deadline:
            try:
                if fr.cmd("GET", "fbkey") == "base":
                    fb_synced = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("fallback full sync arrived", fb_synced, True)
        check("fallback local write", fr.cmd("SET", "fblocal", "keepme"), "OK")
        check("fallback detach", fr.cmd("REPLICAOF", "NO", "ONE"), "OK")
        # Ten 70-byte SETs push the replica's offset out of the
        # 128-byte backlog.
        for i in range(10):
            fp.cmd("SET", f"pad{i}", "x" * 40)
        check("fallback reattach", fr.cmd("REPLICAOF", "127.0.0.1", "7779"), "OK")
        deadline = time.time() + 5
        fb_full = False
        while time.time() < deadline:
            try:
                if (fr.cmd("GET", "pad9") == "x" * 40 and
                        fr.cmd("GET", "fblocal") is None):
                    fb_full = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("fallback full resync replays all writes", fb_full, True)
        check("fallback local key wiped by full sync",
              fr.cmd("GET", "fblocal"), None)
        check("fallback base key present", fr.cmd("GET", "fbkey"), "base")
        fr.cmd("SHUTDOWN")
        fr.close()
        fb_replica.wait(timeout=5)
        fb_replica = None
        fp.cmd("SHUTDOWN")
        fp.close()
        fb_primary.wait(timeout=5)
        fb_primary = None
    finally:
        if fb_replica is not None and fb_replica.poll() is None:
            fb_replica.terminate()
            fb_replica.wait(timeout=5)
        if fb_primary is not None and fb_primary.poll() is None:
            fb_primary.terminate()
            fb_primary.wait(timeout=5)

    # Failover: REPLICAOF NO ONE promotes a replica to primary. The
    # promoted node keeps the data it replicated, accepts writes, and
    # reports role:master; the old primary's later writes stop flowing.
    # Promotion forgets the stream position, so reattaching to the old
    # primary full-syncs and wipes writes made while promoted.
    fo_primary_dir = os.path.join(TMPDIR, "cinder-smoke-failover-primary")
    fo_replica_dir = os.path.join(TMPDIR, "cinder-smoke-failover-replica")
    fo_primary = start_server(port=7781, data_dir=fo_primary_dir)
    fo_replica = None
    try:
        fp = Client(7781)
        check("failover SET", fp.cmd("SET", "fokey", "before"), "OK")
        check("failover HSET", fp.cmd("HSET", "fohash", "f1", "v1"), 1)
        fo_replica = start_server(port=7782, data_dir=fo_replica_dir)
        fr = Client(7782)
        check("failover REPLICAOF", fr.cmd("REPLICAOF", "127.0.0.1", "7781"), "OK")
        deadline = time.time() + 5
        fo_synced = False
        while time.time() < deadline:
            try:
                if fr.cmd("GET", "fokey") == "before":
                    fo_synced = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("failover full sync arrived", fo_synced, True)
        check("failover replica role", "role:replica" in fr.cmd("INFO"), True)
        check("failover promote", fr.cmd("REPLICAOF", "NO", "ONE"), "OK")
        check("failover INFO role master", "role:master" in fr.cmd("INFO"), True)
        check("failover INFO no master host",
              "master_host:" not in fr.cmd("INFO"), True)
        fo_replid = info_field(fr.cmd("INFO"), "master_replid")
        check("failover INFO master_replid 40 hex",
              len(fo_replid or "") == 40 and
              all(ch in "0123456789abcdef" for ch in fo_replid), True)
        check("failover keeps replicated data", fr.cmd("GET", "fokey"), "before")
        check("failover keeps replicated hash",
              fr.cmd("HGETALL", "fohash"), ["f1", "v1"])
        check("failover promoted accepts writes",
              fr.cmd("SET", "fowrite", "after"), "OK")
        check("failover promoted write readable",
              fr.cmd("GET", "fowrite"), "after")
        check("failover old primary write", fp.cmd("SET", "foafter", "no"), "OK")
        time.sleep(0.3)
        check("failover old writes stop flowing", fr.cmd("GET", "foafter"), None)
        check("failover promote again is OK", fr.cmd("REPLICAOF", "NO", "ONE"), "OK")
        check("failover still master", "role:master" in fr.cmd("INFO"), True)
        check("failover still has promoted write",
              fr.cmd("GET", "fowrite"), "after")
        # Reattaching after promotion full-syncs: the write made while
        # promoted is wiped and the old primary's writes come back.
        check("failover reattach", fr.cmd("REPLICAOF", "127.0.0.1", "7781"), "OK")
        deadline = time.time() + 5
        fo_resynced = False
        while time.time() < deadline:
            try:
                if (fr.cmd("GET", "foafter") == "no" and
                        fr.cmd("GET", "fowrite") is None):
                    fo_resynced = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("failover reattach full-syncs", fo_resynced, True)
        fr.cmd("SHUTDOWN")
        fr.close()
        fo_replica.wait(timeout=5)
        fo_replica = None
        fp.cmd("SHUTDOWN")
        fp.close()
        fo_primary.wait(timeout=5)
        fo_primary = None
    finally:
        if fo_replica is not None and fo_replica.poll() is None:
            fo_replica.terminate()
            fo_replica.wait(timeout=5)
        if fo_primary is not None and fo_primary.poll() is None:
            fo_primary.terminate()
            fo_primary.wait(timeout=5)

    # The replication backlog survives a clean primary restart: the
    # primary keeps its run id, offset and backlog, so a replica that
    # reattaches afterwards partial-resyncs (+CONTINUE) instead of
    # full-syncing — a key written directly to the replica survives.
    # A corrupt persisted backlog is ignored: the next start takes a
    # fresh run id and PSYNC with the old one full-syncs again.
    persist_primary_dir = os.path.expanduser("~/tmp/cinder-smoke-persist-primary")
    persist_replica_dir = os.path.expanduser("~/tmp/cinder-smoke-persist-replica")
    persist_primary = start_server(port=7783, data_dir=persist_primary_dir)
    persist_replica = None
    try:
        pp = Client(7783)
        check("persist SET base", pp.cmd("SET", "pkey", "pval"), "OK")
        pinfo = pp.cmd("INFO")
        replid = info_field(pinfo, "master_replid")
        persist_replica = start_server(port=7784, data_dir=persist_replica_dir)
        pr = Client(7784)
        check("persist REPLICAOF", pr.cmd("REPLICAOF", "127.0.0.1", "7783"), "OK")
        deadline = time.time() + 5
        synced = False
        while time.time() < deadline:
            try:
                if pr.cmd("GET", "pkey") == "pval":
                    synced = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("persist full sync arrived", synced, True)
        check("persist SET after sync", pp.cmd("SET", "pkey2", "v2"), "OK")
        off1 = int(info_field(pp.cmd("INFO"), "master_repl_offset"))
        check("persist primary SHUTDOWN", pp.cmd("SHUTDOWN"), "OK")
        pp.close()
        persist_primary.wait(timeout=5)
        persist_primary = None
        persist_primary = start_server(port=7783, data_dir=persist_primary_dir,
                                       fresh=False)
        pp = Client(7783)
        pinfo = pp.cmd("INFO")
        check("persist replid survives restart",
              info_field(pinfo, "master_replid"), replid)
        check("persist offset survives restart",
              int(info_field(pinfo, "master_repl_offset")), off1)
        check("persist backlog restored", "repl_backlog_restored:1" in pinfo, True)
        check("persist backlog histlen",
              int(info_field(pinfo, "repl_backlog_histlen")) > 0, True)
        check("persist data survives restart", pp.cmd("GET", "pkey2"), "v2")
        # A raw PSYNC naming the old run id and an offset still in the
        # restored backlog answers +CONTINUE and streams only the
        # missed bytes.
        check("persist replica local write",
              pr.cmd("SET", "localonly", "keepme"), "OK")
        check("persist missed SET", pp.cmd("SET", "missed", "m"), "OK")
        ps = Client(7783)
        ps.s.sendall(f"PSYNC {replid} {off1}\r\n".encode())
        line = ps._read_line()
        check("persist psync continue line",
              line, f"+CONTINUE {replid} {off1}".encode())
        check("persist psync missed bytes", ps._read_reply(), ["SET", "missed", "m"])
        ps.close()
        # The live replica reattaches and partial-resyncs: the missed
        # write arrives and its local-only key survives (a full sync
        # would FLUSHALL it away).
        check("persist replica SHUTDOWN", pr.cmd("SHUTDOWN"), "OK")
        pr.close()
        persist_replica.wait(timeout=5)
        persist_replica = None
        persist_replica = start_server(port=7784, data_dir=persist_replica_dir,
                                       fresh=False)
        pr = Client(7784)
        check("persist reattach", pr.cmd("REPLICAOF", "127.0.0.1", "7783"), "OK")
        deadline = time.time() + 5
        resumed = False
        while time.time() < deadline:
            try:
                if (pr.cmd("GET", "missed") == "m" and
                        pr.cmd("GET", "localonly") == "keepme"):
                    resumed = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("persist partial resync after restart", resumed, True)
        check("persist partial keeps local-only key",
              pr.cmd("GET", "localonly"), "keepme")
        # Corrupt the persisted backlog: the next restart forgets the
        # run id and a PSYNC with the old one full-syncs again.
        pr.cmd("SHUTDOWN")
        pr.close()
        persist_replica.wait(timeout=5)
        persist_replica = None
        pp.cmd("SHUTDOWN")
        pp.close()
        persist_primary.wait(timeout=5)
        persist_primary = None
        with open(os.path.join(persist_primary_dir, "repl-backlog"), "w") as f:
            f.write("garbage, not a backlog\n")
        persist_primary = start_server(port=7783, data_dir=persist_primary_dir,
                                       fresh=False)
        pp = Client(7783)
        pinfo = pp.cmd("INFO")
        check("corrupt backlog new replid",
              info_field(pinfo, "master_replid") != replid, True)
        check("corrupt backlog not restored",
              "repl_backlog_restored:0" in pinfo, True)
        ps = Client(7783)
        ps.s.sendall(f"PSYNC {replid} {off1}\r\n".encode())
        line = ps._read_line()
        check("corrupt backlog psync fullresync",
              line.startswith(b"+FULLRESYNC "), True)
        while True:
            if ps._read_reply() == "FULLSYNC OK":
                break
        ps.close()
        pp.cmd("SHUTDOWN")
        pp.close()
        persist_primary.wait(timeout=5)
        persist_primary = None
    finally:
        if persist_replica is not None and persist_replica.poll() is None:
            persist_replica.terminate()
            persist_replica.wait(timeout=5)
        if persist_primary is not None and persist_primary.poll() is None:
            persist_primary.terminate()
            persist_primary.wait(timeout=5)

    # AUTH / --requirepass: a protected server NOAUTHs everything
    # but AUTH, HELLO, QUIT, and RESET until AUTH succeeds; HELLO
    # can carry the AUTH; RESET drops it again. A replica reaches a
    # protected primary with --masterauth, and MIGRATE's forwarded
    # AUTH now lands on a protected destination.
    auth_srv = start_server(
        extra_args=["--requirepass", "s3cret"], port=7785,
        data_dir=os.path.join(TMPDIR, "cinder-smoke-auth"))
    auth_src = None
    try:
        a = Client(7785)
        noauth = ("error", "NOAUTH Authentication required.")
        wrongpass = ("error", "WRONGPASS invalid username-password "
                              "pair or user is disabled.")
        check("auth PING gated", a.cmd("PING"), noauth)
        check("auth GET gated", a.cmd("GET", "k"), noauth)
        check("auth SET gated", a.cmd("SET", "k", "v"), noauth)
        check("auth MULTI gated", a.cmd("MULTI"), noauth)
        check("auth COMMAND gated", a.cmd("COMMAND"), noauth)
        check("auth INFO gated", a.cmd("INFO"), noauth)
        check("auth unknown command gated",
              a.cmd("NOSUCHCMD"), noauth)
        check("auth CLIENT gated", a.cmd("CLIENT", "ID"), noauth)
        check("auth CLIENT KILL gated",
              a.cmd("CLIENT", "KILL", "TYPE", "normal"), noauth)
        check("auth CLIENT PAUSE gated",
              a.cmd("CLIENT", "PAUSE", "100"), noauth)
        check("auth CLIENT UNPAUSE gated",
              a.cmd("CLIENT", "UNPAUSE"), noauth)
        check("auth PSYNC gated", a.cmd("PSYNC", "?", "-1"), noauth)
        check("auth HELLO bare gated", a.cmd("HELLO"), noauth)
        check("auth HELLO 3 NOPROTO", a.cmd("HELLO", "3"),
              ("error", "NOPROTO sorry, this protocol version is "
                        "not supported"))
        check("auth HELLO bad protover", a.cmd("HELLO", "x"),
              ("error", "ERR Protocol version is not an integer or "
                        "out of range"))
        check("auth HELLO wrong pass",
              a.cmd("HELLO", "2", "AUTH", "default", "nope"), wrongpass)
        check("auth still gated after HELLO fail", a.cmd("PING"), noauth)
        check("auth AUTH wrong", a.cmd("AUTH", "nope"), wrongpass)
        check("auth AUTH default wrong",
              a.cmd("AUTH", "default", "nope"), wrongpass)
        check("auth AUTH unknown user", a.cmd("AUTH", "bob", "s3cret"),
              wrongpass)
        check("auth AUTH no arg", a.cmd("AUTH"),
              ("error", "ERR wrong number of arguments for 'auth' "
                        "command"))
        check("auth AUTH extra arg", a.cmd("AUTH", "a", "b", "c"),
              ("error", "ERR wrong number of arguments for 'auth' "
                        "command"))
        check("auth AUTH ok", a.cmd("AUTH", "s3cret"), "OK")
        check("auth PING after AUTH", a.cmd("PING"), "PONG")
        check("auth SET after AUTH", a.cmd("SET", "akey", "av"), "OK")
        check("auth GET after AUTH", a.cmd("GET", "akey"), "av")
        # rejected_calls: every NOAUTH refusal above counted per
        # command at the gate (bare HELLO included), a command
        # only ever refused still gets a line with calls=0, the
        # unknown name and AUTH itself get none, and a rejection
        # is not a dispatched call (ping calls=1 is the one after
        # AUTH, rejected=2 the two gated ones).
        rc = cmdstats(a.cmd("INFO", "commandstats"))
        check("INFO commandstats rejected_calls exact",
              {k: (v["calls"], v["rejected_calls"],
                   v["failed_calls"]) for k, v in rc.items()},
              {"ping": ("1", "2", "0"), "get": ("1", "1", "0"),
               "set": ("1", "1", "0"), "multi": ("0", "1", "0"),
               "command": ("0", "1", "0"), "info": ("0", "1", "0"),
               "client": ("0", "4", "0"), "psync": ("0", "1", "0"),
               "hello": ("0", "1", "0")})
        # total_error_replies keeps the dispatch boundary: the
        # NOAUTH / WRONGPASS / NOPROTO answers above are all
        # outside dispatch, and no dispatched command has
        # errored yet, so the total still reads 0.
        check("INFO stats total_error_replies outside dispatch",
              stats_fields(a.cmd("INFO", "stats")).get(
                  "total_error_replies"), "0")
        check("INFO stats unexpected_error_replies outside dispatch",
              stats_fields(a.cmd("INFO", "stats")).get(
                  "unexpected_error_replies"), "0")
        check("INFO commandstats rejected-only usec_per_call",
              rc["multi"]["usec_per_call"], "0.00")
        # RESETSTAT zeroes rejected_calls with the rest; a fresh
        # gated PING then restarts its line as rejected-only.
        check("CONFIG RESETSTAT zeroes rejected_calls",
              a.cmd("CONFIG", "RESETSTAT"), "OK")
        check("INFO commandstats after rejected reset",
              {k: (v["calls"], v["rejected_calls"]) for k, v in
               cmdstats(a.cmd("INFO", "commandstats")).items()},
              {"config": ("1", "0")})
        ar = Client(7785)
        check("auth PING gated after RESETSTAT",
              ar.cmd("PING"), noauth)
        ar.close()
        check("INFO commandstats rejected restarts",
              {k: (v["calls"], v["rejected_calls"]) for k, v in
               cmdstats(a.cmd("INFO", "commandstats")).items()},
              {"config": ("1", "0"), "info": ("1", "0"),
               "ping": ("0", "1")})
        check("auth INFO requirepass_enabled",
              "requirepass_enabled:1" in a.cmd("INFO"), True)
        cmds = a.cmd("COMMAND")
        check("auth COMMAND lists AUTH", "AUTH" in cmds, True)
        check("auth COMMAND lists HELLO", "HELLO" in cmds, True)
        # A second connection starts gated again; HELLO with AUTH
        # authenticates it and answers the handshake array.
        a2 = Client(7785)
        check("auth second client gated", a2.cmd("PING"), noauth)
        hello = a2.cmd("HELLO", "2", "AUTH", "default", "s3cret",
                       "SETNAME", "tester")
        fields = dict(zip(hello[::2], hello[1::2]))
        check("auth HELLO server", fields.get("server"), "cinder")
        check("auth HELLO proto", fields.get("proto"), 2)
        check("auth HELLO role", fields.get("role"), "master")
        check("auth HELLO modules", fields.get("modules"), [])
        check("auth PING after HELLO AUTH", a2.cmd("PING"), "PONG")
        # HELLO SETNAME stored the name CLIENT reads back, and the
        # HELLO id is the CLIENT ID.
        check("auth HELLO SETNAME stored",
              a2.cmd("CLIENT", "GETNAME"), "tester")
        check("auth HELLO id is CLIENT ID",
              a2.cmd("CLIENT", "ID"), fields.get("id"))
        check("auth HELLO bad SETNAME",
              a2.cmd("HELLO", "2", "SETNAME", "bad name"),
              ("error", "ERR Client names cannot contain spaces, "
                        "newlines or special characters."))
        check("auth GETNAME after bad HELLO SETNAME",
              a2.cmd("CLIENT", "GETNAME"), "tester")
        a2.close()
        # QUIT is allowed unauthenticated.
        aq = Client(7785)
        check("auth QUIT unauthenticated", aq.cmd("QUIT"), "OK")
        aq.close()
        # RESET drops the AUTH state; a failed re-AUTH does not.
        check("auth RESET", a.cmd("RESET"), "RESET")
        check("auth PING gated after RESET", a.cmd("PING"), noauth)
        check("auth AUTH default ok", a.cmd("AUTH", "default", "s3cret"),
              "OK")
        check("auth re-AUTH wrong", a.cmd("AUTH", "nope"), wrongpass)
        check("auth still in after failed re-AUTH", a.cmd("PING"), "PONG")
        # AUTH inside MULTI queues and runs at EXEC: the wrong one
        # is an error element and the rest of the queue still runs.
        check("auth MULTI", a.cmd("MULTI"), "OK")
        check("auth AUTH queued", a.cmd("AUTH", "nope"), "QUEUED")
        check("auth SET queued", a.cmd("SET", "authq", "1"), "QUEUED")
        check("auth EXEC queued AUTH", a.cmd("EXEC"), [wrongpass, "OK"])
        check("auth GET authq", a.cmd("GET", "authq"), "1")
        # MIGRATE into the protected destination: without AUTH the
        # destination's NOAUTH is the target error, with the right
        # AUTH (or AUTH2 default) the key moves.
        auth_src = start_server(
            port=7786, data_dir=os.path.join(TMPDIR, "cinder-smoke-authsrc"))
        s = Client(7786)
        check("auth src SET migkey", s.cmd("SET", "migkey", "mv"), "OK")
        check("auth MIGRATE no AUTH refused",
              s.cmd("MIGRATE", "127.0.0.1", "7785", "migkey", "0",
                    "5000"),
              ("error", "ERR Target instance replied with error: "
                        "NOAUTH Authentication required."))
        check("auth MIGRATE wrong AUTH refused",
              s.cmd("MIGRATE", "127.0.0.1", "7785", "migkey", "0",
                    "5000", "AUTH", "nope"),
              ("error", "ERR Target instance replied with error: "
                        "WRONGPASS invalid username-password pair "
                        "or user is disabled."))
        check("auth MIGRATE source kept", s.cmd("GET", "migkey"), "mv")
        check("auth MIGRATE with AUTH",
              s.cmd("MIGRATE", "127.0.0.1", "7785", "migkey", "0",
                    "5000", "AUTH", "s3cret"),
              "OK")
        check("auth MIGRATE dest value", a.cmd("GET", "migkey"), "mv")
        check("auth src SET migkey2", s.cmd("SET", "migkey2", "mv2"),
              "OK")
        check("auth MIGRATE with AUTH2 default",
              s.cmd("MIGRATE", "127.0.0.1", "7785", "migkey2", "0",
                    "5000", "AUTH2", "default", "s3cret"),
              "OK")
        check("auth MIGRATE AUTH2 dest value", a.cmd("GET", "migkey2"),
              "mv2")
        # The source has no password: AUTH is Redis's
        # no-password-configured error, AUTH default is nopass OK.
        check("auth AUTH no password configured", s.cmd("AUTH", "x"),
              ("error", "ERR AUTH <password> called without any "
                        "password configured for the default user. "
                        "Are you sure your configuration is correct?"))
        check("auth AUTH default nopass", s.cmd("AUTH", "default", "x"),
              "OK")
        check("auth INFO requirepass disabled",
              "requirepass_enabled:0" in s.cmd("INFO"), True)
        s.cmd("SHUTDOWN")
        s.close()
        auth_src.wait(timeout=5)
        auth_src = None
        # A replica with --masterauth syncs from the protected
        # primary; writes on the primary stream to it.
        auth_src = start_server(
            extra_args=["--masterauth", "s3cret"], port=7786,
            data_dir=os.path.join(TMPDIR, "cinder-smoke-authsrc"))
        r = Client(7786)
        check("auth replica REPLICAOF",
              r.cmd("REPLICAOF", "127.0.0.1", "7785"), "OK")
        deadline = time.time() + 5
        synced = False
        while time.time() < deadline:
            try:
                if r.cmd("GET", "migkey") == "mv":
                    synced = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("auth replica synced via masterauth", synced, True)
        check("auth primary SET streamed", a.cmd("SET", "streamed", "1"),
              "OK")
        deadline = time.time() + 5
        streamed = False
        while time.time() < deadline:
            try:
                if r.cmd("GET", "streamed") == "1":
                    streamed = True
                    break
            except (EOFError, OSError):
                pass
            time.sleep(0.1)
        check("auth replica got streamed write", streamed, True)
        rhello = r.cmd("HELLO")
        rfields = dict(zip(rhello[::2], rhello[1::2]))
        check("auth HELLO replica role", rfields.get("role"), "replica")
        r.cmd("SHUTDOWN")
        r.close()
        auth_src.wait(timeout=5)
        auth_src = None
        a.cmd("SHUTDOWN")
        a.close()
        auth_srv.wait(timeout=5)
        auth_srv = None
        # An empty --requirepass disables auth, as in Redis.
        empty_srv = start_server(
            extra_args=["--requirepass", ""], port=7787,
            data_dir=os.path.join(TMPDIR, "cinder-smoke-authempty"))
        try:
            e = Client(7787)
            check("auth empty requirepass PING", e.cmd("PING"), "PONG")
            check("auth empty requirepass INFO",
                  "requirepass_enabled:0" in e.cmd("INFO"), True)
            e.cmd("SHUTDOWN")
            e.close()
            empty_srv.wait(timeout=5)
        finally:
            if empty_srv.poll() is None:
                empty_srv.terminate()
                empty_srv.wait(timeout=5)
    finally:
        if auth_src is not None and auth_src.poll() is None:
            auth_src.terminate()
            auth_src.wait(timeout=5)
        if auth_srv is not None and auth_srv.poll() is None:
            auth_srv.terminate()
            auth_srv.wait(timeout=5)

    # Unknown policy is a startup error, not a silent default.
    bad = subprocess.run(
        [BIN, "--port", str(PORT), "--data-dir", os.path.join(TMPDIR, "cinder-smoke-bad"),
         "--aof-fsync", "bogus"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=10,
    )
    check("bad policy exits nonzero", bad.returncode != 0, True)
    check("bad policy message", "unknown AOF fsync policy" in bad.stdout, True)

    # A thread count outside 1..32 is a startup error too.
    bad_threads = subprocess.run(
        [BIN, "--port", str(PORT), "--data-dir", os.path.join(TMPDIR, "cinder-smoke-bad"),
         "--threads", "0"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=10,
    )
    check("bad threads exits nonzero", bad_threads.returncode != 0, True)
    check("bad threads message", "invalid thread count" in bad_threads.stdout, True)

    if FAILURES:
        print(f"\n{len(FAILURES)} failure(s)")
        sys.exit(1)
    print("\nall smoke tests passed")


if __name__ == "__main__":
    main()

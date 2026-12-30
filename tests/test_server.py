"""
End-to-end tests: each one talks RESP over TCP to a real server process.

Run with ``uv run -m unittest``.
"""

import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


class ReplyError(str):
    """An error reply, kept distinct from an ordinary string."""


class Client:
    """A minimal blocking RESP client."""

    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.reader = self.sock.makefile("rb")

    def send(self, *args):
        args = [a if isinstance(a, bytes) else str(a).encode() for a in args]
        self.sock.sendall(b"*%d\r\n" % len(args) + b"".join(
            b"$%d\r\n%s\r\n" % (len(a), a) for a in args))

    def read(self):
        line = self.reader.readline()
        if not line:
            raise ConnectionError("closed")
        kind, rest = line[:1], line[1:-2]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            return ReplyError(rest.decode())
        if kind == b":":
            return int(rest)
        if int(rest) < 0:
            return None
        if kind == b"*":
            return [self.read() for _ in range(int(rest))]
        data = self.reader.read(int(rest) + 2)
        assert data.endswith(b"\r\n"), f"bad bulk string framing: {data!r}"
        return data[:-2]

    def __call__(self, *args):
        self.send(*args)
        return self.read()

    def close(self):
        self.reader.close()
        self.sock.close()


class ServerTestCase(unittest.TestCase):
    def start(self, *args):
        with socket.socket() as s:
            s.bind(("127.0.0.1", 0))
            port = s.getsockname()[1]
        process = subprocess.Popen(
            [sys.executable, "-m", "app.main", "--port", str(port), *args], cwd=ROOT)
        self.addCleanup(self.stop, process)
        for _ in range(100):
            try:
                socket.create_connection(("127.0.0.1", port)).close()
                return port, process
            except OSError:
                time.sleep(0.05)
        self.fail("server did not start")

    @staticmethod
    def stop(process):
        process.kill()
        process.wait()

    def client(self, port):
        client = Client(port)
        self.addCleanup(client.close)
        return client

    def eventually(self, expected, fn):
        deadline = time.time() + 3
        while (actual := fn()) != expected and time.time() < deadline:
            time.sleep(0.02)
        self.assertEqual(actual, expected)


class CommandTests(ServerTestCase):
    def setUp(self):
        self.port, _ = self.start()
        self.c = self.client(self.port)

    def test_pipelined_commands_each_get_a_reply(self):
        self.c.sock.sendall(b"*1\r\n$4\r\nPING\r\n" * 3)
        self.assertEqual([self.c.read() for _ in range(3)], ["PONG"] * 3)

    def test_command_split_across_packets(self):
        self.c.sock.sendall(b"*2\r\n$4\r\nEC")
        time.sleep(0.05)
        self.c.sock.sendall(b"HO\r\n$2\r\nhi\r\n")
        self.assertEqual(self.c.read(), b"hi")

    def test_values_are_binary_safe(self):
        for value in (b"x" * 100_000, "héllo ☃".encode(), b"a\r\nb", b"$5", b"",
                      bytes(range(256))):
            self.assertEqual(self.c("SET", "k", value), "OK")
            self.assertEqual(self.c("GET", "k"), value)

    def test_malformed_input_is_rejected(self):
        self.c.sock.sendall(b"*1\r\n$abc\r\n")
        self.assertIn("Protocol error", self.c.read())

    def test_bad_arguments_do_not_drop_the_connection(self):
        self.assertIsInstance(self.c("SET", "k", "v", "EX", "abc"), ReplyError)
        self.assertIsInstance(self.c("XREAD", "STREAMS", "s", "abc"), ReplyError)
        self.c("XADD", "s", "1-1", "f", "v")
        self.assertIsInstance(self.c("XRANGE", "s", "abc", "+"), ReplyError)
        self.assertEqual(self.c("PING"), "PONG")

    def test_set_options(self):
        self.assertIsNone(self.c("SET", "k", "1", "XX"))
        self.assertEqual(self.c("SET", "k", "1", "NX"), "OK")
        self.assertIsNone(self.c("SET", "k", "2", "NX"))
        self.assertEqual(self.c("GET", "k"), b"1")
        self.assertIsInstance(self.c("SET", "k", "1", "WAT"), ReplyError)

    def test_expired_key_can_be_reused_with_another_type(self):
        self.c("SET", "k", "v", "PX", 20)
        time.sleep(0.05)
        self.assertEqual(self.c("RPUSH", "k", "a"), 1)

    def test_emptied_collections_are_deleted(self):
        self.c("RPUSH", "l", "a")
        self.c("LPOP", "l")
        self.c("ZADD", "z", 1, "a")
        self.c("ZREM", "z", "a")
        self.assertEqual((self.c("TYPE", "l"), self.c("TYPE", "z")), ("none", "none"))

    def test_negative_range_before_start_is_empty(self):
        self.c("RPUSH", "l", "a", "b")
        self.c("ZADD", "z", 1, "a")
        self.assertEqual(self.c("LRANGE", "l", 0, -100), [])
        self.assertEqual(self.c("ZRANGE", "z", 0, -100), [])
        self.assertEqual(self.c("LRANGE", "l", -1, -1), [b"b"])

    def test_keys_glob(self):
        for key in ("user:1", "user:2", "other", "a*b"):
            self.c("SET", key, "v")
        self.assertEqual(sorted(self.c("KEYS", "user:?")), [b"user:1", b"user:2"])
        self.assertEqual(self.c("KEYS", "user:[^1]"), [b"user:2"])
        self.assertEqual(self.c("KEYS", r"a\*b"), [b"a*b"])
        self.assertEqual(len(self.c("KEYS", "*")), 4)

    def test_sorted_set(self):
        self.assertEqual(self.c("ZADD", "z", 3, "c", 1, "a", 2.5, "b"), 3)
        self.assertEqual(self.c("ZRANGE", "z", 0, -1), [b"a", b"b", b"c"])
        self.assertEqual(self.c("ZADD", "z", 9, "a"), 0)
        self.assertEqual(self.c("ZRANGE", "z", 0, -1), [b"b", b"c", b"a"])
        self.assertEqual(self.c("ZRANK", "z", "a"), 2)
        self.assertEqual(self.c("ZSCORE", "z", "b"), b"2.5")
        self.assertEqual(self.c("ZSCORE", "z", "a"), b"9")
        self.assertEqual(self.c("ZREM", "z", "a", "b", "nope"), 2)

    def test_geo(self):
        self.assertEqual(self.c("GEOADD", "g", 13.361389, 38.115556, "Palermo",
                                15.087269, 37.502669, "Catania"), 2)
        self.assertEqual(self.c("GEODIST", "g", "Palermo", "Catania"), b"166274.1516")
        self.assertEqual(self.c("GEOSEARCH", "g", "FROMLONLAT", 15, 37,
                                "BYRADIUS", 100, "km"), [b"Catania"])

    def test_stream_ranges(self):
        for i in range(1, 6):
            self.c("XADD", "s", f"{i}-0", "n", i)
        ids = [e[0] for e in self.c("XRANGE", "s", "2", "4")]
        self.assertEqual(ids, [b"2-0", b"3-0", b"4-0"])
        self.assertEqual(len(self.c("XRANGE", "s", "-", "+")), 5)
        self.assertEqual(self.c("XREAD", "STREAMS", "s", "4-0"),
                         [[b"s", [[b"5-0", [b"n", b"5"]]]]])

    def test_pubsub(self):
        subscriber = self.client(self.port)
        self.assertEqual(subscriber("SUBSCRIBE", "ch"), [b"subscribe", b"ch", 1])
        self.assertEqual(self.c("PUBLISH", "ch", "é"), 1)
        self.assertEqual(subscriber.read(), [b"message", b"ch", "é".encode()])


class TransactionTests(ServerTestCase):
    def setUp(self):
        self.port, _ = self.start()
        self.c, self.other = self.client(self.port), self.client(self.port)

    def test_all_types_work_inside_multi(self):
        self.c("MULTI")
        for command in (("RPUSH", "l", "a"), ("LLEN", "l"), ("XADD", "s", "1-1", "f", "v"),
                        ("TYPE", "l"), ("KEYS", "l"), ("BLPOP", "none", 0)):
            self.assertEqual(self.c(*command), "QUEUED")
        self.assertEqual(self.c("EXEC"), [1, 1, b"1-1", "list", [b"l"], None])

    def test_exec_is_atomic(self):
        stop = threading.Event()
        seen = set()

        def observe():
            while not stop.is_set():
                seen.add(len(self.other("LRANGE", "l", 0, -1)) % 10)

        thread = threading.Thread(target=observe)
        thread.start()
        for _ in range(100):
            self.c("MULTI")
            for _ in range(10):
                self.c("RPUSH", "l", "x")
            self.c("EXEC")
        stop.set()
        thread.join()
        self.assertEqual(seen, {0})

    def test_watch_sees_every_kind_of_write(self):
        self.c("RPUSH", "l", "a", "b")
        for writer in (self.other, self.c):
            self.c("WATCH", "l")
            writer("LPOP", "l")
            self.c("MULTI")
            self.c("PING")
            self.assertIsNone(self.c("EXEC"))

    def test_nested_multi_is_an_error(self):
        self.c("MULTI")
        self.assertIsInstance(self.c("MULTI"), ReplyError)


class BlockingTests(ServerTestCase):
    def setUp(self):
        self.port, _ = self.start()
        self.c, self.waiter = self.client(self.port), self.client(self.port)

    def test_blpop_on_several_keys(self):
        self.waiter.send("BLPOP", "a", "b", 0)
        time.sleep(0.1)
        self.assertEqual(self.c("RPUSH", "b", "x"), 1)
        self.assertEqual(self.waiter.read(), [b"b", b"x"])
        self.assertEqual(self.c("TYPE", "b"), "none")

    def test_blpop_timeout(self):
        self.assertIsNone(self.waiter("BLPOP", "a", 0.05))
        self.assertEqual(self.c("RPUSH", "a", "x"), 1)
        self.assertEqual(self.c("LLEN", "a"), 1)

    def test_blpop_never_misses_a_push(self):
        for i in range(300):
            self.waiter.send("BLPOP", "q", 2)
            self.c("RPUSH", "q", i)
            self.assertEqual(self.waiter.read(), [b"q", str(i).encode()])

    def test_xread_block_new_entries_only(self):
        self.c("XADD", "s", "1-1", "f", "old")
        self.waiter.send("XREAD", "BLOCK", 0, "STREAMS", "s", "$")
        time.sleep(0.1)
        self.c("XADD", "s", "1-2", "f", "new")
        self.assertEqual(self.waiter.read(), [[b"s", [[b"1-2", [b"f", b"new"]]]]])


def write_every_type(c):
    c("SET", "str", "é")
    c("INCR", "n")
    c("RPUSH", "l", "a", "b", "c")
    c("LPOP", "l")
    c("BLPOP", "l", 0)
    c("ZADD", "z", 1, "m")
    c("XADD", "s", "*", "f", "v")
    c("MULTI")
    c("LPUSH", "tx", "1")
    c("EXEC")


def snapshot(c):
    return [c("GET", "str"), c("GET", "n"), c("LRANGE", "l", 0, -1),
            c("ZSCORE", "z", "m"), c("XRANGE", "s", "-", "+"), c("LRANGE", "tx", 0, -1)]


class PersistenceTests(ServerTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.args = ("--dir", tmp.name, "--appendonly", "yes")

    def test_aof_restores_every_type(self):
        port, process = self.start(*self.args)
        c = self.client(port)
        write_every_type(c)
        before = snapshot(c)
        self.assertEqual(before[:3], ["é".encode(), b"1", [b"c"]])
        self.stop(process)
        port, _ = self.start(*self.args)
        self.assertEqual(snapshot(self.client(port)), before)

    def test_restart_does_not_extend_expiry(self):
        port, process = self.start(*self.args)
        self.client(port)("SET", "k", "v", "PX", 300)
        self.stop(process)
        time.sleep(0.3)
        port, _ = self.start(*self.args)
        self.assertIsNone(self.client(port)("GET", "k"))

    def test_truncated_aof_tail_is_repaired(self):
        port, process = self.start(*self.args)
        self.client(port)("SET", "a", "1")
        self.stop(process)
        aof = self.dir / "appendonlydir" / "appendonly.aof.1.incr.aof"
        with aof.open("ab") as f:
            f.write(b"*3\r\n$3\r\nSET\r\n$1\r\nb")
        port, process = self.start(*self.args)
        self.client(port)("SET", "c", "3")
        self.stop(process)
        port, _ = self.start(*self.args)
        c = self.client(port)
        self.assertEqual([c("GET", k) for k in "abc"], [b"1", None, b"3"])

    def test_rdb_written_by_redis(self):
        # dump.rdb was produced by Redis 7.0.15 with SAVE.
        port, _ = self.start("--dir", str(ROOT / "tests"), "--dbfilename", "dump.rdb")
        c = self.client(port)
        self.assertEqual(c("GET", "short"), b"v")
        self.assertEqual(c("GET", "compressed"), b"ab" * 100)
        self.assertEqual(c("GET", "utf8"), "é".encode())
        self.assertEqual(c("GET", "number"), b"12345")


class ReplicationTests(ServerTestCase):
    def setUp(self):
        self.port, _ = self.start()
        self.master = self.client(self.port)

    def replica(self):
        port, _ = self.start("--replicaof", f"127.0.0.1 {self.port}")
        time.sleep(0.3)
        return self.client(port)

    def test_every_type_is_replicated(self):
        replica = self.replica()
        write_every_type(self.master)
        self.assertEqual(self.master("WAIT", 1, 2000), 1)
        self.assertEqual(snapshot(replica), snapshot(self.master))

    def test_element_taken_by_a_blocked_client_is_replicated(self):
        replica = self.replica()
        waiter = self.client(self.port)
        waiter.send("BLPOP", "q", 0)
        time.sleep(0.1)
        self.master("RPUSH", "q", "x", "y")
        waiter.read()
        self.eventually([b"y"], lambda: replica("LRANGE", "q", 0, -1))

    def test_snapshot_has_a_checksum_that_redis_accepts(self):
        # Real Redis exits if the last eight bytes are neither zero nor the right CRC-64.
        self.master.send("PSYNC", "?", "-1")
        self.assertTrue(self.master.read().startswith("FULLRESYNC"))
        self.assertEqual(self.master.reader.readline(), b"$18\r\n")
        self.assertEqual(self.master.reader.read(18), b"REDIS0009\xff" + bytes(8))

    def test_wait_counts_a_replica_that_joined_late(self):
        self.replica()
        self.master("SET", "a", "1")
        self.assertEqual(self.master("WAIT", 1, 2000), 1)
        self.replica()
        self.master("SET", "b", "2")
        self.assertEqual(self.master("WAIT", 2, 2000), 2)
        self.assertEqual(self.master("WAIT", 2, 2000), 2)


if __name__ == "__main__":
    unittest.main()

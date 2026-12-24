[![progress-banner](https://backend.codecrafters.io/progress/redis/16e07a72-0480-41f3-9e4b-1cd87d0e518e)](https://app.codecrafters.io/users/codecrafters-bot?r=2qF)

# redis-python

A Redis-compatible server written in Python using only the standard library. It speaks
the real Redis protocol, so `redis-cli` and ordinary Redis clients can talk to it. Built
for the CodeCrafters ["Build Your Own Redis"](https://codecrafters.io/challenges/redis)
challenge.

![A redis-cli session covering sorted sets, geo queries, replication and crash recovery](docs/demo.png)

## Run it

You need [uv](https://docs.astral.sh/uv/), which installs Python 3.14 if necessary.

```sh
./your_program.sh --port 6379
redis-cli -p 6379 SET hello world
```

To run a replica, or to keep data across restarts:

```sh
./your_program.sh --port 6380 --replicaof "127.0.0.1 6379"
./your_program.sh --dir ./data --appendonly yes
```

`--dbfilename`, `--appenddirname`, `--appendfilename` and `--appendfsync`
(`always`, `everysec` or `no`) work as they do in Redis.

## Supported commands

| Area | Commands |
| --- | --- |
| Strings | `SET` (`EX` `PX` `EXAT` `PXAT` `NX` `XX`), `GET`, `INCR`, `SETBIT`, `GETBIT` |
| Lists | `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `LPOP`, `BLPOP` |
| Sorted sets | `ZADD`, `ZRANK`, `ZRANGE`, `ZCARD`, `ZSCORE`, `ZREM` |
| Geospatial | `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH` (`FROMLONLAT` with `BYRADIUS`) |
| Streams | `XADD`, `XRANGE`, `XREAD` (with `BLOCK`) |
| Transactions | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Pub/sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |
| Replication | `REPLCONF`, `PSYNC`, `WAIT` |
| Server | `PING`, `ECHO`, `TYPE`, `KEYS`, `INFO`, `CONFIG GET`, `AUTH`, `ACL WHOAMI/GETUSER/SETUSER` |

## How it works

```mermaid
flowchart LR
    client[Client] --> server["server.py<br>one thread per connection"]
    server --> execution["execution.py<br>one command at a time"]
    execution --> handlers["commands.py, lists.py, streams.py"]
    handlers --> store[("state.py<br>data store")]
    execution -->|writes| aof["persistence.py<br>append-only file"]
    execution -->|writes| replicas["replication.py<br>replicas"]
```

- **Parsing:** `protocol.py` reads commands by byte length from a per-connection buffer, so
  pipelined, split and binary input all work.
- **Atomicity:** each connection has its own thread, but one lock is held for the whole of
  each command or `EXEC`.
- **Writes:** every write goes through `call_command` in `execution.py`, which logs it to
  the AOF, sends it to replicas and invalidates `WATCH`. Relative expiries and generated
  stream IDs are made absolute first, so a replay gives the same result.

## Tests

The tests start real server processes and talk to them over TCP:

```sh
uv run -m unittest
```

## Limitations

- A new replica starts empty. It receives writes made after it connects, not existing data.
- Replicas accept writes from clients, and do not reconnect if the master goes away.
- RDB files are read, not written, and only string values are supported.
- The AOF is never rewritten, so it grows with every write.

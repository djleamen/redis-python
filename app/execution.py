"""
The single path through which client commands reach the data store.

Running every command through :func:`call_command` guarantees that each write,
whatever its type and whether or not it came from a transaction, is recorded in
the AOF, sent to replicas, and invalidates ``WATCH``.
"""

from typing import List

from . import state
from .blocking import serve_blocked_list_clients, serve_blocked_stream_readers
from .commands import execute_command
from .persistence import append_to_aof
from .replication import propagate_to_replicas
from .utils import get_current_time_ms

WRITE_COMMANDS = {
    "SET", "INCR", "SETBIT", "ZADD", "ZREM", "GEOADD",
    "RPUSH", "LPUSH", "LPOP", "BLPOP", "XADD",
}
_NIL_RESPONSES = ("$-1\r\n", "*-1\r\n")


def _replayable(parts: List[str], response: str) -> List[str]:
    """
    Rewrite a write command so that replaying it later gives the same result.

    Relative expiries become absolute, generated stream IDs become explicit, and
    ``BLPOP`` becomes the ``LPOP`` it performed.
    """
    command = parts[0].upper()
    if command == "SET":
        rewritten = parts[:3]
        for i, option in enumerate(parts[3:], start=3):
            if option.upper() in ("EX", "PX"):
                unit = 1000 if option.upper() == "EX" else 1
                expires_at = get_current_time_ms() + int(parts[i + 1]) * unit
                return rewritten + ["PXAT", str(expires_at)]
            if option.upper() in ("EXAT", "PXAT"):
                return rewritten + parts[i:i + 2]
        return rewritten
    if command == "XADD":
        return parts[:2] + [response.split("\r\n")[1]] + parts[3:]
    if command == "BLPOP":
        popped_from = next(
            key for key in parts[1:-1]
            if response.startswith(f"*2\r\n${len(key)}\r\n{key}\r\n")
        )
        return ["LPOP", popped_from]
    return parts


def _record_write(parts: List[str]) -> None:
    propagate_to_replicas(parts)
    append_to_aof(parts)
    with state.watch_lock:
        for watcher in state.key_watchers.get(parts[1], ()):
            state.watch_dirty[watcher] = True


def serve_blocked(key: str) -> None:
    """Wake clients blocked on *key*, recording any elements they consume."""
    with state.data_store_lock:
        for _ in range(serve_blocked_list_clients(key)):
            _record_write(["LPOP", key])
        serve_blocked_stream_readers(key)


def call_command(parts: List[str], wake_blocked: bool = True) -> str:
    """
    Execute a command atomically together with its side effects.

    :param parts: Parsed RESP command tokens.
    :param wake_blocked: Serve clients blocked on the written key. A transaction
        passes ``False`` and does this once, after its last command.
    :returns: RESP-encoded response string.
    """
    with state.data_store_lock:
        response = execute_command(parts)
        if (
            parts[0].upper() in WRITE_COMMANDS
            and not response.startswith("-")
            and response not in _NIL_RESPONSES
        ):
            _record_write(_replayable(parts, response))
            if wake_blocked:
                serve_blocked(parts[1])
    return response

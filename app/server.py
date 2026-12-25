"""
Client connection handler and main server loop.
"""

import hashlib
import os
import re
import socket
import threading
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, List, Optional

from . import state
from .blocking import remove_blocked_client, remove_blocked_reader
from .execution import WRITE_COMMANDS, call_command, serve_blocked
from .lists import parse_blpop_timeout
from .models import BlockedClient, BlockedStreamReader
from .persistence import open_aof, replay_aof
from .protocol import WIRE_ENCODING, ProtocolError, try_parse_resp_command
from .pubsub import cmd_publish, cmd_subscribe, cmd_unsubscribe
from .rdb import load_rdb_file
from .replication import (
    build_fullresync_payload,
    connect_to_master,
    request_replica_acks,
)
from .streams import build_stream_resp, parse_xread, query_streams
from .utils import get_current_time_ms, parse_args

_WRONGPASS = "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
_NOT_IN_TRANSACTION = {"SUBSCRIBE", "UNSUBSCRIBE", "PSYNC", "REPLCONF", "WAIT"}
_SUBSCRIBED_ALLOWED = {
    "SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE",
    "PUNSUBSCRIBE", "PING", "QUIT", "RESET",
}


@dataclass
class _ClientCtx:
    client: socket.socket
    in_transaction: bool = False
    transaction_queue: List[List[str]] = field(default_factory=list)
    watched_keys: set = field(default_factory=set)
    is_replication_connection: bool = False
    is_subscribed_mode: bool = False
    is_authenticated: bool = field(
        default_factory=lambda: "nopass" in state.default_user_flags)


def _clear_watch_state(client: socket.socket, watched_keys: set) -> None:
    """
    Remove *client* from all key-watcher sets and clear its dirty flag.

    :param client: The client whose watch state should be removed.
    :param watched_keys: The set of keys this client is currently watching
        (will be cleared in-place).
    """
    with state.watch_lock:
        for key in watched_keys:
            watchers = state.key_watchers.get(key)
            if watchers:
                watchers.discard(client)
                if not watchers:
                    del state.key_watchers[key]
        state.watch_dirty.pop(client, None)
    watched_keys.clear()


def _handle_multi(ctx: "_ClientCtx") -> str:
    if ctx.in_transaction:
        return "-ERR MULTI calls can not be nested\r\n"
    ctx.in_transaction = True
    ctx.transaction_queue = []
    return "+OK\r\n"


def _handle_exec(ctx: "_ClientCtx") -> str:
    if not ctx.in_transaction:
        return "-ERR EXEC without MULTI\r\n"
    # Holding the lock throughout means no other client's command can run between
    # the WATCH check and the queued commands, or in the middle of them.
    with state.data_store_lock:
        if state.watch_dirty.get(ctx.client, False):
            response = "*-1\r\n"
        else:
            responses = [_run_queued(ctx, cmd) for cmd in ctx.transaction_queue]
            for key in {c[1]: None for c in ctx.transaction_queue
                        if len(c) > 1 and c[0].upper() in WRITE_COMMANDS}:
                serve_blocked(key)
            response = f"*{len(responses)}\r\n" + "".join(responses)
        ctx.in_transaction = False
        ctx.transaction_queue = []
        _clear_watch_state(ctx.client, ctx.watched_keys)
    return response


def _run_queued(ctx: "_ClientCtx", parts: List[str]) -> str:
    """Run one command of a transaction; blocking commands do not wait here."""
    command = parts[0].upper()
    if command == "UNWATCH" and not ctx.in_transaction:
        return "+OK\r\n"
    if command == "PUBLISH" and len(parts) >= 3:
        return cmd_publish(parts)
    if command in _NOT_IN_TRANSACTION:
        return f"-ERR {command} is not allowed in transactions\r\n"
    response = _dispatch_info_cmds(ctx, parts, command)
    if response is not None:
        return response
    return call_command(parts, wake_blocked=False)


def _handle_discard(ctx: "_ClientCtx") -> str:
    if not ctx.in_transaction:
        return "-ERR DISCARD without MULTI\r\n"
    ctx.in_transaction = False
    ctx.transaction_queue = []
    _clear_watch_state(ctx.client, ctx.watched_keys)
    return "+OK\r\n"


def _handle_watch(ctx: "_ClientCtx", parts: List[str]) -> str:
    if ctx.in_transaction:
        return "-ERR WATCH inside MULTI is not allowed\r\n"
    with state.watch_lock:
        for key in parts[1:]:
            state.key_watchers.setdefault(key, set()).add(ctx.client)
            ctx.watched_keys.add(key)
    return "+OK\r\n"


def _handle_auth(ctx: "_ClientCtx", parts: List[str]) -> str:
    username, password = parts[1], parts[2]
    if username != "default":
        return _WRONGPASS
    if "nopass" in state.default_user_flags:
        ctx.is_authenticated = True
        return "+OK\r\n"
    pw_hash = hashlib.sha256(password.encode(WIRE_ENCODING)).hexdigest()
    if pw_hash in state.default_user_passwords:
        ctx.is_authenticated = True
        return "+OK\r\n"
    return _WRONGPASS


def _handle_info(parts: List[str]) -> str:
    is_replica = state.master_host is not None
    role = "slave" if is_replica else "master"
    if len(parts) == 1 or parts[1].upper() == "REPLICATION":
        if is_replica:
            info = f"role:{role}"
        else:
            info = (
                f"role:{role}\r\n"
                f"master_replid:{state.REPLICATION_ID}\r\n"
                f"master_repl_offset:{state.master_offset}"
            )
        return f"${len(info)}\r\n{info}\r\n"
    return "$0\r\n\r\n"


def _handle_config_get(parts: List[str]) -> str:
    parameter = parts[2].lower()
    _config_map = {
        "dir": state.dir_path,
        "dbfilename": state.dbfilename,
        "appendonly": state.appendonly,
        "appenddirname": state.appenddirname,
        "appendfilename": state.appendfilename,
        "appendfsync": state.appendfsync,
    }
    value = _config_map.get(parameter)
    if value is not None:
        return (
            f"*2\r\n${len(parameter)}\r\n{parameter}\r\n"
            f"${len(value)}\r\n{value}\r\n"
        )
    return "*0\r\n"


def _compile_glob(pattern: str) -> Callable[[str], object]:
    """Compile a Redis glob (``*``, ``?``, ``[abc]``, ``[^a]``, ``\\x``) into a matcher."""
    regex = []
    i = 0
    while i < len(pattern):
        char = pattern[i]
        i += 1
        if char == "*":
            regex.append(".*")
        elif char == "?":
            regex.append(".")
        elif char == "[" and (end := pattern.find("]", i + 1)) != -1:
            negated = pattern[i] == "^"
            members = re.sub(r"([\\\[\]^&~|])", r"\\\1", pattern[i + negated:end])
            regex.append(f"[{'^' if negated else ''}{members}]")
            i = end + 1
        else:
            if char == "\\" and i < len(pattern):
                char = pattern[i]
                i += 1
            regex.append(re.escape(char))
    try:
        return re.compile("".join(regex), re.DOTALL).fullmatch
    except re.error:  # e.g. a reversed range such as [z-a]
        return pattern.__eq__


def _handle_keys(parts: List[str]) -> str:
    matches = _compile_glob(parts[1])
    with state.data_store_lock:
        matching = [
            k for k, v in state.data_store.items()
            if matches(k)
            and (v.expiry_ms is None or get_current_time_ms() < v.expiry_ms)
        ]
    response = f"*{len(matching)}\r\n"
    for k in matching:
        response += f"${len(k)}\r\n{k}\r\n"
    return response


def _handle_replconf(ctx: "_ClientCtx", parts: List[str]) -> str:
    if len(parts) >= 3 and parts[1].upper() == "ACK":
        try:
            ack_offset = int(parts[2])
            with state.replica_connections_lock:
                if ctx.client in state.replica_connections:
                    state.replica_ack_offsets[ctx.client] = ack_offset
                    state.replica_ack_received.notify_all()
        except ValueError:
            pass
        return ""
    return "+OK\r\n"


def _dispatch_transaction_cmds(
    ctx: "_ClientCtx", parts: List[str], command: str
) -> Optional[str]:
    if command == "MULTI":
        return _handle_multi(ctx)
    if command == "EXEC":
        return _handle_exec(ctx)
    if command == "DISCARD":
        return _handle_discard(ctx)
    if command == "WATCH" and len(parts) >= 2:
        return _handle_watch(ctx, parts)
    if command == "UNWATCH" and not ctx.in_transaction:
        _clear_watch_state(ctx.client, ctx.watched_keys)
        return "+OK\r\n"
    return None


def _dispatch_info_cmds(
    ctx: "_ClientCtx", parts: List[str], command: str
) -> Optional[str]:
    if command == "PING" and ctx.is_subscribed_mode:
        return "*2\r\n$4\r\npong\r\n$0\r\n\r\n"
    if command == "AUTH" and len(parts) >= 3:
        return _handle_auth(ctx, parts)
    if command == "INFO":
        return _handle_info(parts)
    if command == "CONFIG" and len(parts) >= 3 and parts[1].upper() == "GET":
        return _handle_config_get(parts)
    if command == "KEYS" and len(parts) >= 2:
        return _handle_keys(parts)
    return None


def _handle_psync(ctx: "_ClientCtx") -> str:
    # Under the lock so that no write falls between the sync and registration.
    with state.data_store_lock, state.replica_connections_lock:
        ctx.client.sendall(build_fullresync_payload())
        state.replica_connections.append(ctx.client)
        state.replica_ack_offsets[ctx.client] = state.master_offset
    ctx.is_replication_connection = True
    return ""


def _dispatch_connection_cmds(
    ctx: "_ClientCtx", parts: List[str], command: str
) -> Optional[str]:
    """Handle commands that depend on, or change, the state of the connection."""
    if command == "REPLCONF":
        return _handle_replconf(ctx, parts)
    if command == "PSYNC" and len(parts) >= 3:
        return _handle_psync(ctx)
    if command == "WAIT" and len(parts) >= 3:
        return _cmd_wait(parts)
    if command == "BLPOP" and len(parts) >= 3:
        return _blocking_blpop(parts)
    if command == "XREAD" and len(parts) >= 4:
        return _blocking_xread(parts)
    if command == "SUBSCRIBE" and len(parts) >= 2:
        cmd_subscribe(ctx.client, parts)
        ctx.is_subscribed_mode = True
        return ""
    if command == "UNSUBSCRIBE" and len(parts) >= 2:
        ctx.is_subscribed_mode = cmd_unsubscribe(ctx.client, parts)
        return ""
    if command == "PUBLISH" and len(parts) >= 3:
        return cmd_publish(parts)
    return None


def _blocking_blpop(parts: List[str]) -> str:
    """Pop from the first non-empty list, waiting for one if necessary."""
    # Checking the lists and joining the queue under one lock means a push
    # cannot slip in between the two and leave this client waiting.
    with state.data_store_lock:
        response = call_command(parts)
        if response != "*-1\r\n":
            return response
        blocked = BlockedClient(parts[1:-1], threading.Event(), [])
        for key in dict.fromkeys(blocked.keys):
            state.blocked_clients.setdefault(key, deque()).append(blocked)

    blocked.event.wait(parse_blpop_timeout(parts) or None)
    with state.data_store_lock:
        if not blocked.result:
            remove_blocked_client(blocked)
            return "*-1\r\n"
    key, element = blocked.result
    return f"*2\r\n${len(key)}\r\n{key}\r\n${len(element)}\r\n{element}\r\n"


def _blocking_xread(parts: List[str]) -> str:
    """Read stream entries, waiting for new ones when BLOCK is given."""
    with state.data_store_lock:
        parsed = parse_xread(parts)
        if isinstance(parsed, str):
            return parsed
        keys, ids, block_timeout = parsed
        results = query_streams(keys, ids)
        if results:
            return build_stream_resp(results)
        if block_timeout < 0:
            return "*-1\r\n"
        reader = BlockedStreamReader(keys, ids, threading.Event(), [])
        for key in dict.fromkeys(keys):
            state.blocked_stream_readers.setdefault(key, deque()).append(reader)

    reader.event.wait(block_timeout / 1000.0 or None)
    with state.data_store_lock:
        if not reader.result:
            remove_blocked_reader(reader)
            return "*-1\r\n"
    return build_stream_resp(reader.result[0])


def _dispatch_command(ctx: "_ClientCtx", parts: List[str]) -> str:
    """Route a single command to the appropriate handler; return RESP response."""
    command = parts[0].upper()
    result = _dispatch_transaction_cmds(ctx, parts, command)
    if result is not None:
        return result
    if ctx.in_transaction:
        ctx.transaction_queue.append(parts)
        return "+QUEUED\r\n"
    result = _dispatch_info_cmds(ctx, parts, command)
    if result is None:
        result = _dispatch_connection_cmds(ctx, parts, command)
    if result is None:
        result = call_command(parts)
    return result


def _process_command(ctx: "_ClientCtx", parts: List[str]) -> None:
    """Check that the client may run a command, then run it and send the reply."""
    command = parts[0].upper()
    if ctx.is_subscribed_mode and command not in _SUBSCRIBED_ALLOWED:
        ctx.client.sendall(
            f"-ERR Can't execute '{command.lower()}': only (P|S)SUBSCRIBE / "
            f"(P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed "
            f"in this context\r\n".encode(WIRE_ENCODING)
        )
        return
    if not ctx.is_authenticated and command not in {"AUTH", "HELLO", "QUIT", "RESET"}:
        ctx.client.sendall(b"-NOAUTH Authentication required.\r\n")
        return
    response = _dispatch_command(ctx, parts)
    if response and not ctx.is_replication_connection:
        ctx.client.sendall(response.encode(WIRE_ENCODING))


def _cleanup_client(client: socket.socket, ctx: "_ClientCtx") -> None:
    """Remove all server-side state associated with a disconnected client."""
    with state.replica_connections_lock:
        if client in state.replica_connections:
            state.replica_connections.remove(client)
        state.replica_ack_offsets.pop(client, None)

    with state.subscriptions_lock:
        if client in state.client_subscriptions:
            for channel in state.client_subscriptions[client]:
                if channel in state.channel_subscribers:
                    state.channel_subscribers[channel].discard(client)
                    if not state.channel_subscribers[channel]:
                        del state.channel_subscribers[channel]
            del state.client_subscriptions[client]

    _clear_watch_state(client, ctx.watched_keys)
    client.close()


def handle_client(client: socket.socket) -> None:
    """
    Manage the full lifecycle of a single client connection.

    :param client: Connected client socket.
    """
    ctx = _ClientCtx(client=client)

    buffer = bytearray()
    try:
        while chunk := client.recv(65536):
            buffer += chunk
            _process_buffer(ctx, buffer)
    except ProtocolError as exc:
        client.sendall(f"-ERR Protocol error: {exc}\r\n".encode(WIRE_ENCODING))
    except OSError:
        pass
    finally:
        _cleanup_client(client, ctx)


def _process_buffer(ctx: "_ClientCtx", buffer: bytearray) -> None:
    """
    Run every complete command in *buffer*, leaving any partial one in place.

    TCP is a byte stream: one ``recv`` may hold several commands, or only part
    of one.
    """
    offset = 0
    while True:
        parts, consumed = try_parse_resp_command(buffer, offset)
        if consumed == 0:
            break
        offset += consumed
        if parts:
            _process_command(ctx, parts)
    del buffer[:offset]


def _cmd_wait(parts: List[str]) -> str:
    """
    Handle the WAIT command, blocking until replicas acknowledge.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded integer count of replicas that acknowledged.
    """
    try:
        num_replicas = int(parts[1])
        timeout_ms = int(parts[2])
    except ValueError:
        return "-ERR value is not an integer or out of range\r\n"

    with state.replica_connections_lock:
        target_offset = state.last_write_offset

        def count_acked() -> int:
            return sum(o >= target_offset for o in state.replica_ack_offsets.values())

        if count_acked() < num_replicas:
            request_replica_acks()
            state.replica_ack_received.wait_for(
                lambda: count_acked() >= num_replicas,
                timeout=timeout_ms / 1000.0 if timeout_ms else None,
            )
        return f":{count_acked()}\r\n"


def _replay_aof_manifest(manifest_path: str, aof_dir: str) -> None:
    """Parse *manifest_path* and replay each AOF file listed in order."""
    with open(manifest_path, "r") as mf:
        for line in mf:
            line = line.strip()
            if not line:
                continue
            parts = line.split()
            # Format: file <filename> seq <n> type <t>
            if len(parts) >= 2 and parts[0] == "file":
                entry_path = os.path.join(aof_dir, parts[1])
                if os.path.exists(entry_path):
                    replay_aof(entry_path)


def _setup_aof(
    appendonly: str, dir_path: str, appenddirname: str, appendfilename: str
) -> None:
    """Initialise AOF persistence: create files/manifest or replay existing data."""
    if appendonly.lower() != "yes":
        return
    aof_dir = os.path.join(dir_path, appenddirname)
    os.makedirs(aof_dir, exist_ok=True)
    incr_aof = os.path.join(aof_dir, f"{appendfilename}.1.incr.aof")
    manifest_path = os.path.join(aof_dir, f"{appendfilename}.manifest")
    if os.path.exists(manifest_path):
        _replay_aof_manifest(manifest_path, aof_dir)
    else:
        if not os.path.exists(incr_aof):
            open(incr_aof, "ab").close()
        with open(manifest_path, "w") as mf:
            mf.write(f"file {appendfilename}.1.incr.aof seq 1 type i\n")
    open_aof(incr_aof)


def main() -> None:
    """
    Start the Redis server, load persisted data, and accept client connections.
    """
    port, master_host, master_port, dir_path, dbfilename, appendonly, appenddirname, appendfilename, appendfsync = parse_args()

    state.dir_path = dir_path
    state.dbfilename = dbfilename
    state.master_host = master_host
    state.appendonly = appendonly
    state.appenddirname = appenddirname
    state.appendfilename = appendfilename
    state.appendfsync = appendfsync

    load_rdb_file(os.path.join(dir_path, dbfilename))
    _setup_aof(appendonly, dir_path, appenddirname, appendfilename)

    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind(("0.0.0.0", port))
    server_socket.listen(128)

    if master_host is not None and master_port is not None:
        threading.Thread(
            target=connect_to_master,
            args=(master_host, master_port, port),
            daemon=True,
        ).start()

    while True:
        client, _ = server_socket.accept()
        client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        threading.Thread(target=handle_client, args=(client,), daemon=True).start()

"""
Master-replica replication: handshake, command propagation, and forwarding.
"""

import socket
import sys
from typing import List

from . import state
from .protocol import WIRE_ENCODING, encode_command, try_parse_resp_command

# A snapshot without keys. A checksum of 0 tells Redis not to verify it.
_EMPTY_RDB = b"REDIS0009\xff" + bytes(8)


def propagate_to_replicas(parts: List[str]) -> None:
    """
    Forward a write command to all connected replicas.

    Disconnected replicas are pruned from the registry. The master offset
    advances only while at least one replica is connected.

    :param parts: Command tokens to broadcast.
    """
    with state.replica_connections_lock:
        if state.replica_connections:
            _broadcast(state.replica_connections, encode_command(parts))
            state.last_write_offset = state.master_offset


def _broadcast(replicas: List[socket.socket], data: bytes) -> None:
    """Send *data* to replicas and advance the offset. Needs the connections lock."""
    for replica in list(replicas):
        try:
            replica.sendall(data)
        except OSError:
            if replica in state.replica_connections:
                state.replica_connections.remove(replica)
            state.replica_ack_offsets.pop(replica, None)
    state.master_offset += len(data)


def request_replica_acks() -> None:
    """
    Send ``REPLCONF GETACK *`` to every replica to request its current offset.

    The request is part of the replication stream, so it counts towards the
    offset on both sides.
    """
    with state.replica_connections_lock:
        _broadcast(state.replica_connections, encode_command(["REPLCONF", "GETACK", "*"]))


def build_fullresync_payload() -> bytes:
    """
    Build the ``+FULLRESYNC`` line followed by an empty RDB file payload.

    :returns: Byte string containing the ``+FULLRESYNC`` response and empty RDB dump.
    """
    fullresync = f"+FULLRESYNC {state.REPLICATION_ID} {state.master_offset}\r\n"
    rdb_header = f"${len(_EMPTY_RDB)}\r\n"
    return fullresync.encode("utf-8") + rdb_header.encode("utf-8") + _EMPTY_RDB


def process_replicated_command(
    parts: List[str], stream: socket.socket, command_length: int
) -> None:
    """
    Apply a single command received from the master to the local data store.

    Responds to ``REPLCONF GETACK`` with the current replica offset before
    updating it.

    :param parts: Parsed RESP command tokens.
    :param stream: Socket connection to the master, used for ``GETACK`` replies.
    :param command_length: Byte length of the raw command, used to advance the replica offset.
    """
    # Imported here because the execution layer itself propagates to replicas.
    from .execution import WRITE_COMMANDS, call_command

    command = parts[0].upper() if parts else ""
    if command == "REPLCONF" and len(parts) >= 3 and parts[1].upper() == "GETACK":
        stream.sendall(encode_command(["REPLCONF", "ACK", str(state.replica_offset)]))
    elif command in WRITE_COMMANDS:
        call_command(parts)

    state.replica_offset += command_length


def process_buffered_commands(buffer: bytearray, stream: socket.socket) -> None:
    """
    Apply all complete RESP commands in *buffer* and remove them from it.

    :param buffer: Unprocessed bytes received from the master.
    :param stream: Master socket passed through to :func:`process_replicated_command`.
    """
    processed = 0
    while True:
        parts, length = try_parse_resp_command(buffer, processed)
        if length == 0:
            break
        process_replicated_command(parts, stream, length)
        processed += length
    del buffer[:processed]


def _receive_more(sock: socket.socket, buffer: bytearray) -> None:
    chunk = sock.recv(65536)
    if not chunk:
        raise ConnectionError("master closed the connection")
    buffer += chunk


def _read_line(sock: socket.socket, buffer: bytearray) -> str:
    """Remove and return one CRLF-terminated line, receiving more data as needed."""
    while (end := buffer.find(b"\r\n")) == -1:
        _receive_more(sock, buffer)
    line = buffer[:end].decode(WIRE_ENCODING)
    del buffer[:end + 2]
    return line


def _do_handshake(sock: socket.socket, buffer: bytearray, port: int) -> None:
    """Perform the PING / REPLCONF / PSYNC handshake and discard the initial RDB."""
    for command in (
        ["PING"],
        ["REPLCONF", "listening-port", str(port)],
        ["REPLCONF", "capa", "psync2"],
        ["PSYNC", "?", "-1"],
    ):
        sock.sendall(encode_command(command))
        reply = _read_line(sock, buffer)
        if reply.startswith("-"):
            raise ConnectionError(f"master refused {command[0]}: {reply[1:]}")

    # reply is now "FULLRESYNC <replication id> <offset>"
    state.replica_offset = int(reply.split()[2])
    rdb_length = int(_read_line(sock, buffer)[1:])
    while len(buffer) < rdb_length:
        _receive_more(sock, buffer)
    del buffer[:rdb_length]


def connect_to_master(host: str, master_port: int, replica_port: int) -> None:
    """
    Connect to the master, complete the PSYNC handshake, and stream commands.

    Runs in a background daemon thread for the lifetime of the replica process.

    :param host: Hostname or IP address of the master.
    :param master_port: TCP port the master is listening on.
    :param replica_port: This replica's own listening port, announced during handshake.
    """
    buffer = bytearray()
    try:
        with socket.create_connection((host, master_port)) as sock:
            _do_handshake(sock, buffer, replica_port)
            while True:
                process_buffered_commands(buffer, sock)
                _receive_more(sock, buffer)
    except (OSError, ValueError) as exc:
        print(f"Replication from {host}:{master_port} stopped: {exc}", file=sys.stderr)

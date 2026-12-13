"""
Append-only file (AOF) persistence: write and replay commands.
"""

import os
from typing import List

from . import state
from .commands import execute_command
from .protocol import parse_resp_command_bytes


def append_to_aof(parts: List[str]) -> None:
    """
    Append a command to the AOF file in RESP format.

    Does nothing when AOF is not enabled (``state.aof_file_path`` is ``None``).

    :param parts: Parsed command tokens to persist.
    """
    if state.aof_file_path is None:
        return
    data = b"*%d\r\n" % len(parts)
    for part in parts:
        encoded = part.encode("utf-8")
        data += b"$%d\r\n%s\r\n" % (len(encoded), encoded)
    with open(state.aof_file_path, "ab") as f:
        f.write(data)
        if state.appendfsync.lower() == "always":
            f.flush()
            os.fsync(f.fileno())


def replay_aof(path: str) -> None:
    """
    Re-execute all commands stored in the AOF file to restore state on startup.

    :param path: Filesystem path to the AOF file.
    """
    try:
        with open(path, "rb") as f:
            raw = f.read()
    except OSError:
        return
    offset = 0
    while offset < len(raw):
        try:
            cmd_parts, consumed = parse_resp_command_bytes(raw[offset:])
        except UnicodeDecodeError:
            break
        if consumed == 0:
            break
        offset += consumed
        if cmd_parts:
            execute_command(cmd_parts)

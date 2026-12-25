"""
Append-only file (AOF) persistence: write and replay commands.
"""

import os
import threading
import time
from typing import BinaryIO, List, Optional

from . import state
from .commands import execute_command
from .protocol import ProtocolError, encode_command, try_parse_resp_command

_aof_file: Optional[BinaryIO] = None


def open_aof(path: str) -> None:
    """
    Open the AOF for appending and start the ``everysec`` fsync thread if needed.

    :param path: Filesystem path to the AOF file.
    """
    global _aof_file
    _aof_file = open(path, "ab")
    if state.appendfsync.lower() == "everysec":
        threading.Thread(target=_fsync_every_second, daemon=True).start()


def _fsync_every_second() -> None:
    while True:
        time.sleep(1)
        if _aof_file is not None:
            os.fsync(_aof_file.fileno())


def append_to_aof(parts: List[str]) -> None:
    """
    Append a command to the AOF file in RESP format.

    Does nothing when AOF is not enabled. The data is always handed to the
    operating system before returning; ``appendfsync`` decides when it is
    forced to disk.

    :param parts: Parsed command tokens to persist.
    """
    if _aof_file is None:
        return
    _aof_file.write(encode_command(parts))
    _aof_file.flush()
    if state.appendfsync.lower() == "always":
        os.fsync(_aof_file.fileno())


def replay_aof(path: str) -> None:
    """
    Re-execute all commands stored in the AOF file to restore state on startup.

    A command left incomplete by a crash is cut off the end of the file, so that
    commands appended later are not swallowed by it.

    :param path: Filesystem path to the AOF file.
    :raises ProtocolError: When the file is corrupt rather than merely truncated.
    """
    with open(path, "rb") as f:
        raw = f.read()
    offset = 0
    while offset < len(raw):
        try:
            parts, consumed = try_parse_resp_command(raw, offset)
        except ProtocolError as exc:
            raise ProtocolError(f"corrupt AOF {path} at byte {offset}: {exc}") from exc
        if consumed == 0:
            os.truncate(path, offset)
            break
        offset += consumed
        if parts:
            execute_command(parts)

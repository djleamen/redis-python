"""
Utilities for parsing the Redis Serialization Protocol (RESP).
"""

from typing import List, Optional, Tuple


def parse_resp_command_bytes(buf: bytes) -> Tuple[Optional[List[str]], int]:
    """
    Take one complete RESP command off the front of a client's byte buffer.

    Bulk strings are read by their declared byte length, so a value may hold
    ``\\r\\n`` or multi-byte UTF-8 and a command may arrive split across
    several ``recv`` calls or share one with the next command (pipelining).

    :param buf: Bytes received from the client and not yet consumed.
    :returns: ``(parts, consumed)``. ``consumed`` is ``0`` when the buffer does
        not yet hold a whole command. ``parts`` is ``None`` for input that is
        not a RESP array; that line is consumed and should be ignored.
    """
    if not buf:
        return None, 0
    header_end = buf.find(b"\r\n")
    if header_end == -1:
        return None, 0
    if buf[:1] != b"*":
        return None, header_end + 2
    try:
        count = int(buf[1:header_end])
    except ValueError:
        return None, header_end + 2
    pos = header_end + 2
    parts: List[str] = []
    for _ in range(count):
        length_end = buf.find(b"\r\n", pos)
        if length_end == -1:
            return None, 0
        if buf[pos:pos + 1] != b"$":
            return None, length_end + 2
        try:
            length = int(buf[pos + 1:length_end])
        except ValueError:
            return None, length_end + 2
        start = length_end + 2
        end = start + length
        if len(buf) < end + 2:
            return None, 0
        parts.append(buf[start:end].decode("utf-8"))
        pos = end + 2
    return parts, pos


def parse_stream_id(id_str: str, is_start: bool) -> Tuple[int, int]:
    """
    Parse a stream entry ID string into a ``(milliseconds, sequence)`` tuple.

    Special values:

    * ``"-"`` → the minimum boundary ``(0, 0)`` or the maximum when not a start.
    * ``"+"`` → the maximum boundary.

    For an ID with only a millisecond part the sequence defaults to ``0``
    (start boundary) or ``2**63 - 1`` (end boundary).

    :param id_str: Stream entry ID string, e.g. ``"1234567890-0"``, ``"-"``, or ``"+"``.
    :param is_start: When ``True``, treat a partial ID as the start of a range.
    :returns: ``(milliseconds, sequence)`` integer pair.
    """
    _MAX = 2**63 - 1

    if id_str == "-":
        return (0, 0) if is_start else (_MAX, _MAX)
    if id_str == "+":
        return (_MAX, _MAX)

    parts = id_str.split("-")
    millis = int(parts[0])
    if len(parts) == 1:
        seq = 0 if is_start else _MAX
    else:
        seq = int(parts[1])

    return millis, seq

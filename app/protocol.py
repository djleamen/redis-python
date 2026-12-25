"""
Utilities for parsing and encoding the Redis Serialization Protocol (RESP).

RESP lengths count *bytes*. Tokens are therefore decoded as Latin-1, which maps
every byte to exactly one character, so ``len(token)`` is always the byte length
and arbitrary binary data survives a round trip unchanged.
"""

from typing import List, Optional, Tuple

WIRE_ENCODING = "latin-1"
_CRLF = b"\r\n"
_MAX_BULK_LENGTH = 512 * 1024 * 1024
_MAX_ARRAY_LENGTH = 1024 * 1024


class ProtocolError(ValueError):
    """Raised when a buffer can never become a valid RESP command."""


def encode_command(parts: List[str]) -> bytes:
    """
    Encode command tokens as a RESP array of bulk strings.

    :param parts: Command tokens, as produced by :func:`try_parse_resp_command`.
    :returns: Bytes ready to be written to a socket or the AOF.
    """
    out = [f"*{len(parts)}\r\n"]
    for part in parts:
        out.append(f"${len(part)}\r\n{part}\r\n")
    return "".join(out).encode(WIRE_ENCODING)


def _read_header(
    data: bytes, offset: int, prefix: bytes, maximum: int
) -> Optional[Tuple[int, int]]:
    """Read ``<prefix><int>\\r\\n``; return ``(value, next_offset)`` or ``None`` if partial."""
    if offset >= len(data):
        return None
    if data[offset:offset + 1] != prefix:
        raise ProtocolError(f"expected '{prefix.decode()}'")
    end = data.find(_CRLF, offset)
    if end == -1:
        if len(data) - offset > 32:
            raise ProtocolError("invalid length")
        return None
    digits = bytes(data[offset + 1:end])
    if not digits.isdigit() or int(digits) > maximum:
        raise ProtocolError("invalid length")
    return int(digits), end + 2


def try_parse_resp_command(
    data: bytes, offset: int = 0
) -> Tuple[Optional[List[str]], int]:
    """
    Attempt to parse one complete RESP command starting at *offset*.

    :param data: Accumulated raw bytes.
    :param offset: Position in *data* at which the command starts.
    :returns: ``(parsed_parts, bytes_consumed)``, or ``(None, 0)`` when no
        complete command is available yet.
    :raises ProtocolError: When the data is malformed rather than incomplete.
    """
    header = _read_header(data, offset, b"*", _MAX_ARRAY_LENGTH)
    if header is None:
        return None, 0
    count, pos = header

    parts: List[str] = []
    for _ in range(count):
        header = _read_header(data, pos, b"$", _MAX_BULK_LENGTH)
        if header is None:
            return None, 0
        length, pos = header
        end = pos + length
        if len(data) < end + 2:
            return None, 0
        if data[end:end + 2] != _CRLF:
            raise ProtocolError("bulk string is not terminated by CRLF")
        parts.append(data[pos:end].decode(WIRE_ENCODING))
        pos = end + 2
    return parts, pos - offset


def parse_stream_id(id_str: str, is_start: bool) -> Tuple[int, int]:
    """
    Parse a stream entry ID string into a ``(milliseconds, sequence)`` tuple.

    ``"-"`` is the smallest possible ID and ``"+"`` the largest. For an ID with
    only a millisecond part the sequence defaults to ``0`` (start boundary) or
    ``2**63 - 1`` (end boundary).

    :param id_str: Stream entry ID string, e.g. ``"1234567890-0"``, ``"-"``, or ``"+"``.
    :param is_start: When ``True``, treat a partial ID as the start of a range.
    :returns: ``(milliseconds, sequence)`` integer pair.
    :raises ValueError: When *id_str* is not a valid stream ID.
    """
    _MAX = 2**63 - 1

    if id_str == "-":
        return (0, 0)
    if id_str == "+":
        return (_MAX, _MAX)

    millis, sep, seq = id_str.partition("-")
    if not sep:
        return int(millis), 0 if is_start else _MAX
    return int(millis), int(seq)

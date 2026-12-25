"""
Stream command implementations: XADD, XREAD, XRANGE.
"""

from bisect import bisect_left, bisect_right
from typing import List, Tuple

from . import state
from .models import StoredValue, StreamEntry
from .protocol import parse_stream_id
from .utils import get_current_time_ms

_WRONGTYPE = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"


def _encode_entries(entries: List[StreamEntry]) -> str:
    """Encode stream entries as a RESP array of ``[id, [field, value, ...]]``."""
    resp = [f"*{len(entries)}\r\n"]
    for entry in entries:
        resp.append(f"*2\r\n${len(entry.id)}\r\n{entry.id}\r\n")
        resp.append(f"*{len(entry.fields) * 2}\r\n")
        for fk, fv in entry.fields.items():
            resp.append(f"${len(fk)}\r\n{fk}\r\n${len(fv)}\r\n{fv}\r\n")
    return "".join(resp)


def _entry_id(entry: StreamEntry) -> Tuple[int, int]:
    """Return an entry's ID as a comparable pair, for use as a bisect key."""
    return parse_stream_id(entry.id, True)


def build_stream_resp(stream_results: List) -> str:
    """
    Encode a list of ``(key, entries)`` stream results into a RESP array.

    :param stream_results: List of ``(stream_key, entries)`` pairs to encode.
    :returns: RESP-encoded nested array string.
    """
    resp = [f"*{len(stream_results)}\r\n"]
    for key, entries in stream_results:
        resp.append(f"*2\r\n${len(key)}\r\n{key}\r\n{_encode_entries(entries)}")
    return "".join(resp)


def resolve_stream_id(key: str, id_str: str) -> str:
    """
    Resolve ``"$"`` to the last entry ID in a stream, or ``"0-0"`` for empty.

    :param key: Stream key to look up in the data store.
    :param id_str: Raw ID string from the client (e.g. ``"$"`` or ``"0-0"``).
    :returns: Resolved stream entry ID string.
    """
    if id_str != "$":
        return id_str
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored and stored.stream:
            return stored.stream[-1].id
    return "0-0"


_ERR_INVALID_ID = "-ERR Invalid stream ID specified as stream command argument\r\n"


def _resolve_full_auto_id(key: str) -> tuple:
    """Resolve a ``*`` entry ID to ``(millis_time, seq_num)``."""
    millis_time = get_current_time_ms()
    seq_num = 0
    with state.data_store_lock:
        stored = state.lookup(key)
        entries = stored.stream if stored else None
        if entries:
            last_ms, last_seq = map(int, entries[-1].id.split("-"))
            if millis_time == last_ms:
                seq_num = last_seq + 1
            elif millis_time <= last_ms:
                millis_time, seq_num = last_ms, last_seq + 1
    return millis_time, seq_num


def _resolve_partial_auto_seq(key: str, millis_time: int) -> int:
    """Resolve a ``ms-*`` entry ID to its sequence number."""
    with state.data_store_lock:
        stored = state.lookup(key)
        entries = stored.stream if stored else None
        if entries:
            last_ms, last_seq = map(int, entries[-1].id.split("-"))
            if millis_time == last_ms:
                return last_seq + 1
            return 1 if millis_time == 0 else 0
        return 1 if millis_time == 0 else 0


def _parse_xadd_id(key: str, entry_id: str):
    """
    Parse and resolve *entry_id* for XADD.

    :returns: ``(entry_id, millis_time, seq_num)`` on success, or an error
        string on failure.
    """
    if entry_id == "*":
        millis_time, seq_num = _resolve_full_auto_id(key)
        return f"{millis_time}-{seq_num}", millis_time, seq_num

    id_parts = entry_id.split("-")
    if len(id_parts) != 2:
        return _ERR_INVALID_ID
    try:
        millis_time = int(id_parts[0])
    except ValueError:
        return _ERR_INVALID_ID

    if id_parts[1] == "*":
        seq_num = _resolve_partial_auto_seq(key, millis_time)
        return f"{millis_time}-{seq_num}", millis_time, seq_num

    try:
        seq_num = int(id_parts[1])
    except ValueError:
        return _ERR_INVALID_ID

    return entry_id, millis_time, seq_num


def _append_stream_entry(
    key: str, entry_id: str, millis_time: int, seq_num: int, fields: dict
) -> str:
    """Validate entry ordering and insert into the stream. Returns RESP response."""
    with state.data_store_lock:
        stored = state.lookup(key)
        entries = stored.stream if stored else None
        if entries:
            last_ms, last_seq = map(int, entries[-1].id.split("-"))
            if millis_time < last_ms or (millis_time == last_ms and seq_num <= last_seq):
                return (
                    "-ERR The ID specified in XADD is equal or smaller than"
                    " the target stream top item\r\n"
                )

        entry = StreamEntry(entry_id, fields)
        if stored is None:
            state.data_store[key] = StoredValue(stream=[entry])
        elif stored.stream is not None:
            stored.stream.append(entry)
        else:
            return _WRONGTYPE

    return f"${len(entry_id)}\r\n{entry_id}\r\n"


def cmd_xadd(parts: List[str]) -> str:
    """
    Handle the XADD command: append an entry to a stream.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded entry ID string, or an error string.
    """
    key, entry_id = parts[1], parts[2]

    if (len(parts) - 3) % 2 != 0:
        return "-ERR wrong number of arguments for XADD\r\n"

    parsed = _parse_xadd_id(key, entry_id)
    if isinstance(parsed, str):
        return parsed
    entry_id, millis_time, seq_num = parsed

    if millis_time == 0 and seq_num == 0:
        return "-ERR The ID specified in XADD must be greater than 0-0\r\n"

    fields = {parts[i]: parts[i + 1] for i in range(3, len(parts), 2)}
    return _append_stream_entry(key, entry_id, millis_time, seq_num, fields)


_ERR_XREAD_ARGS = "-ERR wrong number of arguments for XREAD\r\n"


def _parse_xread_header(parts: List[str]):
    """
    Parse the BLOCK/STREAMS header of an XREAD command.

    :returns: ``(block_timeout, streams_index)`` on success, or an error string.
    """
    block_timeout = -1
    streams_index = 1

    if parts[1].upper() == "BLOCK":
        if len(parts) < 6:
            return _ERR_XREAD_ARGS
        try:
            block_timeout = int(parts[2])
            streams_index = 3
        except ValueError:
            return "-ERR timeout is not an integer or out of range\r\n"

    if parts[streams_index].upper() != "STREAMS":
        return _ERR_XREAD_ARGS

    args_after_streams = len(parts) - streams_index - 1
    if args_after_streams < 2 or args_after_streams % 2 != 0:
        return _ERR_XREAD_ARGS

    return block_timeout, streams_index


def query_streams(keys_list: List[str], ids: List[str]) -> list:
    """Query each stream for entries strictly after the given IDs."""
    results = []
    with state.data_store_lock:
        for key, start_id in zip(keys_list, ids):
            stored = state.lookup(key)
            if stored is None or stored.stream is None:
                continue
            after = parse_stream_id(start_id, True)
            matches = stored.stream[bisect_right(stored.stream, after, key=_entry_id):]
            if matches:
                results.append((key, matches))
    return results


def parse_xread(parts: List[str]):
    """
    Parse an XREAD command, resolving ``$`` to each stream's current last ID.

    :param parts: Parsed RESP command tokens.
    :returns: ``(keys, ids, block_timeout_ms)``, where the timeout is ``-1`` for a
        non-blocking read, or an error string.
    """
    parsed = _parse_xread_header(parts)
    if isinstance(parsed, str):
        return parsed
    block_timeout, streams_index = parsed

    args = parts[streams_index + 1:]
    keys_list = args[:len(args) // 2]
    ids = [resolve_stream_id(k, i) for k, i in zip(keys_list, args[len(args) // 2:])]
    try:
        for stream_id in ids:
            parse_stream_id(stream_id, True)
    except ValueError:
        return _ERR_INVALID_ID
    return keys_list, ids, block_timeout


def cmd_xread(parts: List[str]) -> str:
    """
    Handle the XREAD command without blocking.

    ``BLOCK`` is implemented by the server and, as in Redis, has no effect inside
    a transaction.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded nested array of stream results, or ``*-1`` if no data.
    """
    parsed = parse_xread(parts)
    if isinstance(parsed, str):
        return parsed
    results = query_streams(parsed[0], parsed[1])
    return build_stream_resp(results) if results else "*-1\r\n"


def cmd_xrange(parts: List[str]) -> str:
    """
    Handle the XRANGE command: return entries within an ID range.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded nested array of matching stream entries.
    """
    key, start_id, end_id = parts[1], parts[2], parts[3]
    try:
        start, end = parse_stream_id(start_id, True), parse_stream_id(end_id, False)
    except ValueError:
        return _ERR_INVALID_ID
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            return "*0\r\n"
        if stored.stream is None:
            return _WRONGTYPE
        first = bisect_left(stored.stream, start, key=_entry_id)
        last = bisect_right(stored.stream, end, key=_entry_id)
        return _encode_entries(stored.stream[first:last])

"""
Redis command execution.

``execute_command`` processes a parsed RESP command in isolation — without
per-connection state — and returns a RESP-encoded response string.  It is used
both for commands queued inside a ``MULTI`` transaction and for direct dispatch
from the client handler.
"""

import hashlib
import math
from typing import Dict, List, Optional

from . import state
from .geo import decode_geohash, encode_geohash, geodist_meters
from .lists import cmd_blpop, cmd_llen, cmd_lpop, cmd_lpush, cmd_lrange, cmd_rpush
from .models import SortedSet, StoredValue
from .protocol import WIRE_ENCODING
from .streams import cmd_xadd, cmd_xrange, cmd_xread
from .utils import get_current_time_ms


_WRONGTYPE = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
_ERR_SYNTAX = "-ERR syntax error\r\n"
_ERR_NOT_INT = "-ERR value is not an integer or out of range\r\n"

# SET option -> (unit in milliseconds, whether it is relative to now)
_EXPIRY_OPTIONS = {
    "EX": (1000, True), "PX": (1, True), "EXAT": (1000, False), "PXAT": (1, False),
}


def execute_command(parts: List[str]) -> str:
    """
    Execute a Redis command and return a RESP-encoded response string.

    This function is stateless with respect to the connection: it does not
    track authentication sessions, pub/sub subscriptions, or replication state.

    :param parts: Parsed RESP command tokens (e.g. ``["SET", "key", "value"]``).
    :returns: RESP-encoded response string.
    """
    if not parts:
        return "-ERR empty command\r\n"

    command = parts[0].upper()
    entry = _COMMAND_DISPATCH.get(command)
    if entry is None:
        return f"-ERR unknown command '{_printable(parts[0])}'\r\n"
    handler, min_parts = entry
    if len(parts) < min_parts:
        return f"-ERR wrong number of arguments for '{command.lower()}' command\r\n"
    return handler(parts)


def _printable(token: str) -> str:
    """Make a client-supplied token safe to embed in a one-line error reply."""
    return "".join(c if " " <= c <= "~" else "?" for c in token[:128])


def _cmd_set(parts: List[str]) -> str:
    """
    Handle the SET command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key, value = parts[1], parts[2]
    expiry_ms = None
    condition = None
    options = iter(parts[3:])
    for option in options:
        option = option.upper()
        if option in _EXPIRY_OPTIONS and expiry_ms is None:
            unit_ms, is_relative = _EXPIRY_OPTIONS[option]
            amount = next(options, None)
            if amount is None:
                return _ERR_SYNTAX
            try:
                expiry_ms = int(amount) * unit_ms
            except ValueError:
                return _ERR_NOT_INT
            if expiry_ms <= 0:
                return "-ERR invalid expire time in 'set' command\r\n"
            if is_relative:
                expiry_ms += get_current_time_ms()
        elif option in ("NX", "XX") and condition is None:
            condition = option
        else:
            return _ERR_SYNTAX
    with state.data_store_lock:
        if condition and (state.lookup(key) is None) != (condition == "NX"):
            return "$-1\r\n"
        state.data_store[key] = StoredValue(value=value, expiry_ms=expiry_ms)
    return "+OK\r\n"


def _cmd_get(parts: List[str]) -> str:
    """
    Handle the GET command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key = parts[1]
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            return "$-1\r\n"
        if stored.value is not None:
            return f"${len(stored.value)}\r\n{stored.value}\r\n"
        return _WRONGTYPE


def _cmd_incr(parts: List[str]) -> str:
    """
    Handle the INCR command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key = parts[1]
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            state.data_store[key] = StoredValue(value="1")
            return ":1\r\n"
        if stored.value is None:
            return _WRONGTYPE
        try:
            new_val = int(stored.value) + 1
            state.data_store[key] = StoredValue(
                value=str(new_val), expiry_ms=stored.expiry_ms
            )
            return f":{new_val}\r\n"
        except ValueError:
            return _ERR_NOT_INT


_MAX_BIT_OFFSET = 2**32 - 1
_BIT_OFFSET_ERR = "-ERR bit offset is not an integer or out of range\r\n"


def _parse_bit_offset(raw: str) -> Optional[int]:
    """Return the bit offset as an int, or None if it is invalid or out of range."""
    try:
        offset = int(raw)
    except ValueError:
        return None
    return offset if 0 <= offset <= _MAX_BIT_OFFSET else None


def _cmd_setbit(parts: List[str]) -> str:
    """
    Handle the SETBIT command.

    Bitmaps are stored as ordinary string values, one character per byte
    (code points 0-255). Offset 0 is the most significant bit of the first
    byte. The string grows with zero bytes when the offset is past its end.

    :param parts: Parsed RESP command tokens.
    :returns: RESP integer holding the bit's previous value.
    """
    key = parts[1]
    offset = _parse_bit_offset(parts[2])
    if offset is None:
        return _BIT_OFFSET_ERR
    if parts[3] not in ("0", "1"):
        return "-ERR bit is not an integer or out of range\r\n"
    bit = int(parts[3])

    with state.data_store_lock:
        stored = state.lookup(key)
        current = "" if stored is None else stored.value
        if current is None:
            return _WRONGTYPE

        data = bytearray(ord(c) & 0xFF for c in current)
        byte_index, bit_shift = offset // 8, 7 - (offset % 8)
        if byte_index >= len(data):
            data.extend(b"\x00" * (byte_index + 1 - len(data)))

        old_bit = (data[byte_index] >> bit_shift) & 1
        if bit:
            data[byte_index] |= 1 << bit_shift
        else:
            data[byte_index] &= ~(1 << bit_shift) & 0xFF

        state.data_store[key] = StoredValue(
            value=data.decode("latin-1"),
            expiry_ms=stored.expiry_ms if stored else None,
        )
    return f":{old_bit}\r\n"


def _cmd_getbit(parts: List[str]) -> str:
    """
    Handle the GETBIT command.

    A missing key, or an offset past the end of the string, reads as 0.

    :param parts: Parsed RESP command tokens.
    :returns: RESP integer holding the bit at the offset.
    """
    key = parts[1]
    offset = _parse_bit_offset(parts[2])
    if offset is None:
        return _BIT_OFFSET_ERR

    with state.data_store_lock:
        stored = state.lookup(key)
        current = "" if stored is None else stored.value
        if current is None:
            return _WRONGTYPE

    byte_index = offset // 8
    if byte_index >= len(current):
        return ":0\r\n"
    bit = (ord(current[byte_index]) >> (7 - offset % 8)) & 1
    return f":{bit}\r\n"


def _cmd_auth(parts: List[str]) -> str:
    """
    Handle the AUTH command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    username, password = parts[1], parts[2]
    if username != "default":
        return "-WRONGPASS invalid username-password pair or user is disabled.\r\n"
    if "nopass" in state.default_user_flags:
        return "+OK\r\n"
    pw_hash = hashlib.sha256(password.encode(WIRE_ENCODING)).hexdigest()
    if pw_hash in state.default_user_passwords:
        return "+OK\r\n"
    return "-WRONGPASS invalid username-password pair or user is disabled.\r\n"


_ERR_UNKNOWN_ACL_SUBCMD = "-ERR unknown ACL subcommand\r\n"


def _cmd_acl_setuser(parts: List[str]) -> str:
    if len(parts) < 3:
        return _ERR_UNKNOWN_ACL_SUBCMD
    if parts[2] != "default":
        return "-ERR unknown user\r\n"
    for rule in parts[3:]:
        if rule.startswith(">"):
            pw_hash = hashlib.sha256(rule[1:].encode(WIRE_ENCODING)).hexdigest()
            if pw_hash not in state.default_user_passwords:
                state.default_user_passwords.append(pw_hash)
            state.default_user_flags.discard("nopass")
    return "+OK\r\n"


def _cmd_acl_getuser(parts: List[str]) -> str:
    if len(parts) < 3:
        return _ERR_UNKNOWN_ACL_SUBCMD
    if parts[2] != "default":
        return "$-1\r\n"
    flags = list(state.default_user_flags)
    resp = ["*4\r\n", "$5\r\nflags\r\n", f"*{len(flags)}\r\n"]
    for flag in flags:
        resp.append(f"${len(flag)}\r\n{flag}\r\n")
    resp.append("$9\r\npasswords\r\n")
    resp.append(f"*{len(state.default_user_passwords)}\r\n")
    for pw in state.default_user_passwords:
        resp.append(f"${len(pw)}\r\n{pw}\r\n")
    return "".join(resp)


def _cmd_acl(parts: List[str]) -> str:
    """
    Handle the ACL command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    sub = parts[1].upper()
    _ACL_SUBCOMMANDS = {
        "WHOAMI": lambda _: "$7\r\ndefault\r\n",
        "SETUSER":  _cmd_acl_setuser,
        "GETUSER":  _cmd_acl_getuser,
    }
    handler = _ACL_SUBCOMMANDS.get(sub)
    if handler is None:
        return _ERR_UNKNOWN_ACL_SUBCMD
    return handler(parts)


def _add_to_sorted_set(key: str, scores: Dict[str, float]) -> str:
    """
    Insert or update sorted-set members, creating the set if needed.

    :param key: The sorted-set key in the data store.
    :param scores: Score of each member to insert or update.
    :returns: RESP-encoded count of newly added members, or an error.
    """
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            stored = state.data_store[key] = StoredValue(sorted_set=SortedSet())
        if stored.sorted_set is None:
            return _WRONGTYPE
        added = sum(stored.sorted_set.add(m, score) for m, score in scores.items())
    return f":{added}\r\n"


def _format_score(score: float) -> str:
    """Format a score as Redis does: without a fraction when it is integral."""
    if score.is_integer() and abs(score) < 1e17:
        return str(int(score))
    return repr(score)


def _cmd_zadd(parts: List[str]) -> str:
    """
    Handle the ZADD command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    if len(parts) % 2:
        return _ERR_SYNTAX
    try:
        scores = {parts[i + 1]: float(parts[i]) for i in range(2, len(parts), 2)}
    except ValueError:
        return "-ERR value is not a valid float\r\n"
    if any(math.isnan(score) for score in scores.values()):
        return "-ERR value is not a valid float\r\n"
    return _add_to_sorted_set(parts[1], scores)


def _cmd_zrank(parts: List[str]) -> str:
    """
    Handle the ZRANK command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key, member = parts[1], parts[2]
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            return "$-1\r\n"
        if stored.sorted_set is None:
            return _WRONGTYPE
        rank = stored.sorted_set.rank(member)
        return "$-1\r\n" if rank is None else f":{rank}\r\n"


def _cmd_zrange(parts: List[str]) -> str:
    """
    Handle the ZRANGE command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key = parts[1]
    try:
        start, stop = int(parts[2]), int(parts[3])
    except ValueError:
        return _ERR_NOT_INT
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            return "*0\r\n"
        if stored.sorted_set is None:
            return _WRONGTYPE
        count = len(stored.sorted_set)
        if start < 0:
            start = max(0, count + start)
        if stop < 0:
            stop = count + stop
        if start >= count or start > stop:
            return "*0\r\n"
        stop = min(stop, count - 1)
        result = stored.sorted_set.entries[start: stop + 1]
        resp = [f"*{len(result)}\r\n"]
        for _, member in result:
            resp.append(f"${len(member)}\r\n{member}\r\n")
        return "".join(resp)


def _cmd_zcard(parts: List[str]) -> str:
    """
    Handle the ZCARD command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key = parts[1]
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            return ":0\r\n"
        if stored.sorted_set is None:
            return _WRONGTYPE
        return f":{len(stored.sorted_set)}\r\n"


def _cmd_zscore(parts: List[str]) -> str:
    """
    Handle the ZSCORE command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key, member = parts[1], parts[2]
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            return "$-1\r\n"
        if stored.sorted_set is None:
            return _WRONGTYPE
        score = stored.sorted_set.scores.get(member)
        if score is None:
            return "$-1\r\n"
        s = _format_score(score)
        return f"${len(s)}\r\n{s}\r\n"


def _cmd_zrem(parts: List[str]) -> str:
    """
    Handle the ZREM command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key = parts[1]
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            return ":0\r\n"
        if stored.sorted_set is None:
            return _WRONGTYPE
        removed = sum(stored.sorted_set.remove(member) for member in parts[2:])
        if not stored.sorted_set:
            del state.data_store[key]
        return f":{removed}\r\n"


def _cmd_geoadd(parts: List[str]) -> str:
    """
    Handle the GEOADD command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    if len(parts) % 3 != 2:
        return _ERR_SYNTAX
    scores = {}
    for i in range(2, len(parts), 3):
        try:
            lon, lat = float(parts[i]), float(parts[i + 1])
        except ValueError:
            return "-ERR value is not a valid float\r\n"
        if not (-180.0 <= lon <= 180.0 and -85.05112878 <= lat <= 85.05112878):
            return f"-ERR invalid longitude,latitude pair {lon:.6f},{lat:.6f}\r\n"
        scores[parts[i + 2]] = float(encode_geohash(lon, lat))
    return _add_to_sorted_set(parts[1], scores)


def _cmd_geopos(parts: List[str]) -> str:
    """
    Handle the GEOPOS command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key = parts[1]
    resp = [f"*{len(parts) - 2}\r\n"]
    with state.data_store_lock:
        stored = state.lookup(key)
        ss = stored.sorted_set if stored else None
        for member in parts[2:]:
            score = ss.scores.get(member) if ss else None
            if score is not None:
                dec_lon, dec_lat = decode_geohash(int(score))
                lon_s = format(dec_lon, ".17g")
                lat_s = format(dec_lat, ".17g")
                resp.append(
                    f"*2\r\n${len(lon_s)}\r\n{lon_s}\r\n${len(lat_s)}\r\n{lat_s}\r\n"
                )
            else:
                resp.append("*-1\r\n")
    return "".join(resp)


def _cmd_geodist(parts: List[str]) -> str:
    """
    Handle the GEODIST command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key, m1, m2 = parts[1], parts[2], parts[3]
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None or stored.sorted_set is None:
            return "$-1\r\n"
        score1 = stored.sorted_set.scores.get(m1)
        score2 = stored.sorted_set.scores.get(m2)
    if score1 is None or score2 is None:
        return "$-1\r\n"
    lon1, lat1 = decode_geohash(int(score1))
    lon2, lat2 = decode_geohash(int(score2))
    dist = format(geodist_meters(lat1, lon1, lat2, lon2), ".4f")
    return f"${len(dist)}\r\n{dist}\r\n"


def _cmd_geosearch(parts: List[str]) -> str:
    """
    Handle the GEOSEARCH command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    if parts[2].upper() != "FROMLONLAT" or parts[5].upper() != "BYRADIUS":
        return "-ERR unsupported GEOSEARCH options\r\n"
    try:
        center_lon = float(parts[3])
        center_lat = float(parts[4])
        radius = float(parts[6])
    except ValueError:
        return "-ERR invalid arguments\r\n"

    unit_m = {"km": 1000.0, "mi": 1609.344,
              "ft": 0.3048}.get(parts[7].lower(), 1.0)
    radius_m = radius * unit_m
    key = parts[1]

    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None or stored.sorted_set is None:
            return "*0\r\n"
        matches = []
        for score, member in stored.sorted_set.entries:
            member_lon, member_lat = decode_geohash(int(score))
            if geodist_meters(center_lat, center_lon, member_lat, member_lon) <= radius_m:
                matches.append(member)

    resp = [f"*{len(matches)}\r\n"]
    for m in matches:
        resp.append(f"${len(m)}\r\n{m}\r\n")
    return "".join(resp)


def _cmd_ping(_parts: List[str]) -> str:
    return "+PONG\r\n"


def _cmd_echo(parts: List[str]) -> str:
    msg = parts[1]
    return f"${len(msg)}\r\n{msg}\r\n"


def _cmd_type(parts: List[str]) -> str:
    """
    Handle the TYPE command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP simple string naming the type of value held at the key.
    """
    with state.data_store_lock:
        stored = state.lookup(parts[1])
        if stored is None:
            return "+none\r\n"
        if stored.list_value is not None:
            return "+list\r\n"
        if stored.stream is not None:
            return "+stream\r\n"
        if stored.sorted_set is not None:
            return "+zset\r\n"
        return "+string\r\n"


_COMMAND_DISPATCH = {
    "PING":      (_cmd_ping,      1),
    "ECHO":      (_cmd_echo,      2),
    "SET":       (_cmd_set,       3),
    "GET":       (_cmd_get,       2),
    "INCR":      (_cmd_incr,      2),
    "SETBIT":    (_cmd_setbit,    4),
    "GETBIT":    (_cmd_getbit,    3),
    "ZADD":      (_cmd_zadd,      4),
    "ZRANK":     (_cmd_zrank,     3),
    "ZRANGE":    (_cmd_zrange,    4),
    "ZCARD":     (_cmd_zcard,     2),
    "ZSCORE":    (_cmd_zscore,    3),
    "ZREM":      (_cmd_zrem,      3),
    "GEOADD":    (_cmd_geoadd,    5),
    "GEOPOS":    (_cmd_geopos,    3),
    "GEODIST":   (_cmd_geodist,   4),
    "GEOSEARCH": (_cmd_geosearch, 8),
    "TYPE":      (_cmd_type,      2),
    "RPUSH":     (cmd_rpush,      3),
    "LPUSH":     (cmd_lpush,      3),
    "LRANGE":    (cmd_lrange,     4),
    "LLEN":      (cmd_llen,       2),
    "LPOP":      (cmd_lpop,       2),
    "BLPOP":     (cmd_blpop,      3),
    "XADD":      (cmd_xadd,       5),
    "XREAD":     (cmd_xread,      4),
    "XRANGE":    (cmd_xrange,     4),
    "AUTH":      (_cmd_auth,      3),
    "ACL":       (_cmd_acl,       2),
}

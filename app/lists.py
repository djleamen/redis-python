"""
List command implementations: RPUSH, LPUSH, LRANGE, LLEN, LPOP, BLPOP.
"""

import threading
from typing import List, Optional

from . import state
from .models import StoredValue

_WRONGTYPE = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
_ERR_NOT_INT = "-ERR value is not an integer or out of range\r\n"


def _encode_array(items: List[str]) -> str:
    return f"*{len(items)}\r\n" + "".join(f"${len(i)}\r\n{i}\r\n" for i in items)


def _pop_front(key: str, items: List[str], count: int) -> List[str]:
    """Remove up to *count* head elements, deleting the key once it is empty."""
    popped = items[:count]
    del items[:count]
    if not items:
        del state.data_store[key]
    return popped


def cmd_rpush(parts: List[str]) -> str:
    """
    Append elements to the tail of a list.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded integer length of the list after the push.
    """
    key, elements = parts[1], parts[2:]
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            lst = list(elements)
            state.data_store[key] = StoredValue(list_value=lst)
            resp = f":{len(lst)}\r\n"
        elif stored.list_value is None:
            return _WRONGTYPE
        else:
            stored.list_value.extend(elements)
            resp = f":{len(stored.list_value)}\r\n"
    return resp


def cmd_lpush(parts: List[str]) -> str:
    """
    Prepend elements to the head of a list.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded integer length of the list after the push.
    """
    key, elements = parts[1], parts[2:]
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            lst = list(reversed(elements))
            state.data_store[key] = StoredValue(list_value=lst)
            resp = f":{len(lst)}\r\n"
        elif stored.list_value is None:
            return _WRONGTYPE
        else:
            stored.list_value[:0] = reversed(elements)
            resp = f":{len(stored.list_value)}\r\n"
    return resp


def cmd_lrange(parts: List[str]) -> str:
    """
    Handle the LRANGE command.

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
        if stored.list_value is None:
            return _WRONGTYPE
        lst = stored.list_value
        length = len(lst)
        if start < 0:
            start = max(0, length + start)
        if stop < 0:
            stop = length + stop
        if start >= length or start > stop:
            return "*0\r\n"
        stop = min(stop, length - 1)
        items = lst[start: stop + 1]
        return _encode_array(items)


def cmd_llen(parts: List[str]) -> str:
    """
    Handle the LLEN command.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded response string.
    """
    key = parts[1]
    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            return ":0\r\n"
        if stored.list_value is None:
            return _WRONGTYPE
        return f":{len(stored.list_value)}\r\n"


def cmd_lpop(parts: List[str]) -> str:
    """
    Pop from the head of a list.

    :param parts: Parsed RESP command tokens.
    :returns: RESP-encoded element, or an array when a count is given.
    """
    key = parts[1]
    has_count = len(parts) >= 3
    try:
        count = int(parts[2]) if has_count else 1
    except ValueError:
        return _ERR_NOT_INT
    if count < 0:
        return "-ERR value is out of range, must be positive\r\n"

    with state.data_store_lock:
        stored = state.lookup(key)
        if stored is None:
            return "*-1\r\n" if has_count else "$-1\r\n"
        if stored.list_value is None:
            return _WRONGTYPE
        popped = _pop_front(key, stored.list_value, count)
    if has_count:
        return _encode_array(popped)
    return f"${len(popped[0])}\r\n{popped[0]}\r\n"


def parse_blpop_timeout(parts: List[str]) -> Optional[float]:
    """Return the BLPOP timeout in seconds, or ``None`` when it is invalid."""
    try:
        timeout = float(parts[-1])
    except ValueError:
        return None
    return timeout if 0 <= timeout <= threading.TIMEOUT_MAX else None


def cmd_blpop(parts: List[str]) -> str:
    """
    Handle the BLPOP command without blocking.

    Waiting is implemented by the server and, as in Redis, does not happen
    inside a transaction.

    :param parts: Parsed RESP command tokens: one or more keys, then a timeout.
    :returns: RESP-encoded ``[key, element]``, or ``*-1`` when every list is empty.
    """
    if parse_blpop_timeout(parts) is None:
        return "-ERR timeout is not a float or out of range\r\n"
    with state.data_store_lock:
        for key in parts[1:-1]:
            stored = state.lookup(key)
            if stored is None:
                continue
            if stored.list_value is None:
                return _WRONGTYPE
            return _encode_array([key, *_pop_front(key, stored.list_value, 1)])
    return "*-1\r\n"

"""
Helpers for serving clients blocked on list or stream operations.

Every function here must be called with ``state.data_store_lock`` held.
"""

from . import state
from .streams import query_streams


def serve_blocked_list_clients(key: str) -> int:
    """
    Hand elements of the list at *key* to clients blocked on it, oldest first.

    :param key: The list key that may have new elements.
    :returns: Number of elements popped, so the caller can replicate them.
    """
    served = 0
    waiting = state.blocked_clients.get(key)
    while waiting:
        stored = state.lookup(key)
        if stored is None or not stored.list_value:
            break
        blocked = waiting[0]
        remove_blocked_client(blocked)
        blocked.result.extend((key, stored.list_value.pop(0)))
        blocked.event.set()
        served += 1
        if not stored.list_value:
            del state.data_store[key]
    return served


def remove_blocked_client(blocked) -> None:
    """Remove *blocked* from the waiting queue of every key it is blocked on."""
    for key in set(blocked.keys):
        waiting = state.blocked_clients.get(key)
        if waiting and blocked in waiting:
            waiting.remove(blocked)
            if not waiting:
                del state.blocked_clients[key]


def serve_blocked_stream_readers(key: str) -> None:
    """
    Notify all ``XREAD BLOCK`` clients waiting on *key* that new entries exist.

    :param key: The stream key that may have new entries.
    """
    for reader in list(state.blocked_stream_readers.get(key, ())):
        results = query_streams(reader.keys, reader.ids)
        if results:
            remove_blocked_reader(reader)
            reader.result.append(results)
            reader.event.set()


def remove_blocked_reader(reader) -> None:
    """Remove *reader* from the waiting queue of every stream it is blocked on."""
    for key in set(reader.keys):
        waiting = state.blocked_stream_readers.get(key)
        if waiting and reader in waiting:
            waiting.remove(reader)
            if not waiting:
                del state.blocked_stream_readers[key]

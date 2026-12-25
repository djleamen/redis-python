"""
Data model definitions for the Redis server.
"""

import threading
from bisect import bisect_left, insort
from dataclasses import dataclass
from typing import Dict, List, Optional, Tuple


@dataclass
class StoredValue:
    """
    A value held in the key-value data store.

    Supports string, list, stream, and sorted-set types. ``expiry_ms`` is an
    absolute Unix timestamp in milliseconds; ``None`` means the key never expires.
    """

    value: Optional[str] = None
    list_value: Optional[List[str]] = None
    stream: Optional[List["StreamEntry"]] = None
    sorted_set: Optional["SortedSet"] = None
    expiry_ms: Optional[int] = None


@dataclass
class StreamEntry:
    """
    A single entry in a Redis stream.

    ``id`` uses the ``"<ms>-<seq>"`` format; ``fields`` holds the key-value payload.
    """

    id: str
    fields: Dict[str, str]


class SortedSet:
    """
    A Redis sorted set.

    ``scores`` gives O(1) score lookups; ``entries`` holds ``(score, member)``
    tuples in order, so ranks and insertion points are found by binary search.
    """

    def __init__(self) -> None:
        self.scores: Dict[str, float] = {}
        self.entries: List[Tuple[float, str]] = []

    def __len__(self) -> int:
        return len(self.entries)

    def add(self, member: str, score: float) -> bool:
        """Insert or update *member*; return ``True`` if it was newly added."""
        old_score = self.scores.get(member)
        if old_score == score:
            return False
        if old_score is not None:
            del self.entries[bisect_left(self.entries, (old_score, member))]
        self.scores[member] = score
        insort(self.entries, (score, member))
        return old_score is None

    def remove(self, member: str) -> bool:
        """Remove *member*; return ``True`` if it was present."""
        score = self.scores.pop(member, None)
        if score is None:
            return False
        del self.entries[bisect_left(self.entries, (score, member))]
        return True

    def rank(self, member: str) -> Optional[int]:
        """Return the zero-based position of *member*, or ``None`` if absent."""
        score = self.scores.get(member)
        return None if score is None else bisect_left(self.entries, (score, member))


@dataclass(eq=False)
class BlockedClient:
    """
    State for a client blocked on ``BLPOP`` waiting for a list element.

    ``result`` stays empty until the client is served ``[key, element]``.
    """

    keys: List[str]
    event: threading.Event
    result: List[str]


@dataclass(eq=False)
class BlockedStreamReader:
    """
    State for a client blocked on ``XREAD BLOCK`` waiting for new stream entries.
    """

    keys: List[str]
    ids: List[str]
    event: threading.Event
    result: List[List[Tuple[str, List[StreamEntry]]]]

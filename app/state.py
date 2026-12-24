"""
Shared mutable state for the Redis server.

Import this module and access attributes directly. Do *not* copy values into
local module globals, as mutations would not be reflected across modules.
"""

import socket
import threading
from collections import deque
from typing import Dict, List, Optional, Set

from .models import StoredValue
from .utils import get_current_time_ms

data_store: Dict[str, StoredValue] = {}

# Held for the whole of each command, or of each EXEC, so commands are atomic.
# Reentrant because the individual command handlers take it too. Also guards the
# two blocked-client registries below.
data_store_lock = threading.RLock()

blocked_clients: Dict[str, deque] = {}
blocked_stream_readers: Dict[str, deque] = {}

channel_subscribers: Dict[str, Set[socket.socket]] = {}
client_subscriptions: Dict[socket.socket, Set[str]] = {}
subscriptions_lock = threading.Lock()

replica_connections: List[socket.socket] = []
replica_connections_lock = threading.RLock()
replica_ack_offsets: Dict[socket.socket, int] = {}
replica_ack_received = threading.Condition(replica_connections_lock)

replica_offset: int = 0
master_offset: int = 0
last_write_offset: int = 0

REPLICATION_ID = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"

default_user_flags: Set[str] = {"nopass"}
default_user_passwords: List[str] = []

key_watchers: Dict[str, Set[socket.socket]] = {}
watch_dirty: Dict[socket.socket, bool] = {}
watch_lock = threading.Lock()

appendonly: str = "no"
appenddirname: str = "/tmp/redis-files"
appendfilename: str = "appendonly.aof"
appendfsync: str = "everysec"

dir_path: str = "/tmp/redis-files"
dbfilename: str = "dump.rdb"
master_host: Optional[str] = None


def lookup(key: str) -> Optional[StoredValue]:
    """
    Return the live value at *key*, deleting it first if it has expired.

    Must be called with ``data_store_lock`` held.

    :param key: The key to look up.
    :returns: The stored value, or ``None`` when missing or expired.
    """
    stored = data_store.get(key)
    if stored and stored.expiry_ms is not None and get_current_time_ms() >= stored.expiry_ms:
        del data_store[key]
        return None
    return stored

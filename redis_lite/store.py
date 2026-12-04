"""LRU key-value store with TTL.

Data structures
---------------
* ``dict``              key -> node          O(1) lookup
* doubly linked list    recency order        O(1) move-to-front / evict-tail
* min-heap              (expires_at, key)    find the next key that expires in O(log n)

Expiry strategy (same idea as real Redis)
-----------------------------------------
* Lazy expiry:   a key is checked when it is touched; if it is dead we delete it and
                 pretend it never existed. Cheap, but keys nobody reads would live forever.
* Active expiry: ``purge_expired()`` is called periodically by a background task and
                 removes dead keys even if nobody asks for them (frees memory).
"""
import heapq
import math
import time
from typing import Callable, Iterator, Optional, Tuple


class _Node:
    __slots__ = ("key", "value", "expires_at", "prev", "next")

    def __init__(self, key, value, expires_at=None):
        self.key = key
        self.value = value
        self.expires_at = expires_at  # absolute unix time, or None
        self.prev: Optional["_Node"] = None
        self.next: Optional["_Node"] = None


class LRUStore:
    def __init__(self, capacity: int = 1024, clock: Callable[[], float] = time.time):
        if capacity < 1:
            raise ValueError("capacity must be >= 1")
        self.capacity = capacity
        self._clock = clock
        self._map = {}
        # Sentinel nodes remove all the "is this the first/last node?" edge cases.
        self._head = _Node(None, None)  # head.next = most recently used
        self._tail = _Node(None, None)  # tail.prev = least recently used
        self._head.next = self._tail
        self._tail.prev = self._head
        self._heap = []
        self.evictions = 0
        self.expired = 0

    # ---- linked list helpers (all O(1)) -------------------------------------
    def _unlink(self, node: _Node) -> None:
        node.prev.next = node.next
        node.next.prev = node.prev

    def _push_front(self, node: _Node) -> None:
        node.prev = self._head
        node.next = self._head.next
        self._head.next.prev = node
        self._head.next = node

    def _touch(self, node: _Node) -> None:
        self._unlink(node)
        self._push_front(node)

    def _remove(self, node: _Node) -> None:
        self._unlink(node)
        del self._map[node.key]

    # ---- lazy expiry ----------------------------------------------------------
    def _live(self, key: str) -> Optional[_Node]:
        """Return the node if it exists and has not expired; delete it if it has."""
        node = self._map.get(key)
        if node is None:
            return None
        if node.expires_at is not None and node.expires_at <= self._clock():
            self._remove(node)
            self.expired += 1
            return None
        return node

    # ---- public API -------------------------------------------------------------
    def __len__(self) -> int:
        return len(self._map)

    def get(self, key: str) -> Optional[str]:
        node = self._live(key)
        if node is None:
            return None
        self._touch(node)
        return node.value

    def set(self, key: str, value: str, expires_at: Optional[float] = None) -> None:
        node = self._live(key)
        if node is not None:
            node.value = value
            node.expires_at = expires_at
            self._touch(node)
        else:
            node = _Node(key, value, expires_at)
            self._map[key] = node
            self._push_front(node)
            while len(self._map) > self.capacity:
                self._evict_lru()
        if expires_at is not None:
            heapq.heappush(self._heap, (expires_at, key))
            self._maybe_compact_heap()

    def delete(self, key: str) -> bool:
        node = self._live(key)
        if node is None:
            return False
        self._remove(node)
        return True

    def exists(self, key: str) -> bool:
        return self._live(key) is not None

    def set_expiry(self, key: str, expires_at: Optional[float]) -> bool:
        """Set (or clear, with None) the absolute expiry time of an existing key."""
        node = self._live(key)
        if node is None:
            return False
        node.expires_at = expires_at
        if expires_at is not None:
            heapq.heappush(self._heap, (expires_at, key))
            self._maybe_compact_heap()
        return True

    def get_expiry(self, key: str) -> Optional[float]:
        node = self._live(key)
        return node.expires_at if node else None

    def ttl(self, key: str) -> int:
        """Seconds left. -2 = no such key, -1 = key has no expiry (same as Redis)."""
        node = self._live(key)
        if node is None:
            return -2
        if node.expires_at is None:
            return -1
        return max(0, math.ceil(node.expires_at - self._clock()))

    # ---- active expiry ------------------------------------------------------------
    def purge_expired(self) -> int:
        """Remove every key whose time is up. Cost is proportional to keys removed."""
        now = self._clock()
        removed = 0
        while self._heap and self._heap[0][0] <= now:
            expires_at, key = heapq.heappop(self._heap)
            node = self._map.get(key)
            # The heap can hold stale entries (key was overwritten / deleted / re-expired),
            # so only delete if the node still carries exactly this expiry time.
            if node is not None and node.expires_at == expires_at:
                self._remove(node)
                self.expired += 1
                removed += 1
        return removed

    def _maybe_compact_heap(self) -> None:
        if len(self._heap) > 4 * len(self._map) + 100:
            self._heap = [(n.expires_at, n.key) for n in self._map.values() if n.expires_at is not None]
            heapq.heapify(self._heap)

    # ---- eviction ----------------------------------------------------------------
    def _evict_lru(self) -> None:
        victim = self._tail.prev
        self._remove(victim)
        self.evictions += 1

    # ---- introspection -------------------------------------------------------------
    def items_lru_first(self) -> Iterator[Tuple[str, str, Optional[float]]]:
        """Yield (key, value, expires_at) from least to most recently used."""
        node = self._tail.prev
        while node is not self._head:
            yield node.key, node.value, node.expires_at
            node = node.prev

    def keys_mru_first(self):
        node = self._head.next
        while node is not self._tail:
            yield node.key
            node = node.next

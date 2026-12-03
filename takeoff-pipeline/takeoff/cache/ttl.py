import threading
import time


class TTLCache(object):
    """Small time-bounded cache keyed by hashable values."""

    def __init__(self, ttl_s, clock=time.monotonic):
        self.ttl_s = float(ttl_s)
        self._clock = clock
        self._lock = threading.Lock()
        self._items = {}

    def _prune_locked(self, now):
        """Evict expired entries from the head of the insertion-ordered dict.

        Because ttl_s is constant and keys are moved to the tail on put(),
        items are ordered by expires_at, making eviction amortised O(1)."""
        while self._items:
            first_key = next(iter(self._items))
            expires_at, _ = self._items[first_key]
            if now < expires_at:
                break
            del self._items[first_key]

    def get(self, key):
        with self._lock:
            now = self._clock()
            item = self._items.get(key)
            if item is None:
                return None
            expires_at, value = item
            if now >= expires_at:
                del self._items[key]
                return None
            return value

    def put(self, key, value):
        with self._lock:
            now = self._clock()
            self._prune_locked(now)
            # Re-insert at the tail so insertion order stays sorted by expiry.
            self._items.pop(key, None)
            self._items[key] = (now + self.ttl_s, value)

    def invalidate(self, key):
        with self._lock:
            self._items.pop(key, None)

    def clear(self):
        with self._lock:
            self._items.clear()

    def __len__(self):
        with self._lock:
            now = self._clock()
            self._prune_locked(now)
            return len(self._items)

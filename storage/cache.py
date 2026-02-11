"""Fast in-memory cache with TTL support."""

import asyncio
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional, TypeVar

from utils.logger import get_logger

logger = get_logger("crypto_bot.cache")

T = TypeVar("T")


@dataclass
class CacheEntry:
    """A cached value with expiration."""

    value: Any
    expires_at: float  # Unix timestamp
    created_at: float


class FastCache:
    """
    High-performance in-memory cache with TTL support.

    Designed for sub-millisecond access times with automatic
    expiration of stale entries.
    """

    def __init__(self, default_ttl: float = 60.0, cleanup_interval: float = 30.0):
        """
        Initialize the cache.

        Args:
            default_ttl: Default time-to-live in seconds
            cleanup_interval: How often to clean expired entries (seconds)
        """
        self._cache: dict[str, CacheEntry] = {}
        self._default_ttl = default_ttl
        self._cleanup_interval = cleanup_interval
        self._cleanup_task: Optional[asyncio.Task] = None
        self._running = False
        self._stats = {
            "hits": 0,
            "misses": 0,
            "sets": 0,
            "evictions": 0,
        }

    def get(self, key: str) -> Optional[Any]:
        """
        Get a value from the cache.

        Args:
            key: Cache key

        Returns:
            Cached value or None if not found/expired
        """
        entry = self._cache.get(key)
        if entry is None:
            self._stats["misses"] += 1
            return None

        # Check expiration
        if time.time() > entry.expires_at:
            del self._cache[key]
            self._stats["misses"] += 1
            self._stats["evictions"] += 1
            return None

        self._stats["hits"] += 1
        return entry.value

    def set(
        self,
        key: str,
        value: Any,
        ttl: Optional[float] = None,
    ) -> None:
        """
        Set a value in the cache.

        Args:
            key: Cache key
            value: Value to cache
            ttl: Time-to-live in seconds (uses default if not specified)
        """
        if ttl is None:
            ttl = self._default_ttl

        now = time.time()
        self._cache[key] = CacheEntry(
            value=value,
            expires_at=now + ttl,
            created_at=now,
        )
        self._stats["sets"] += 1

    def delete(self, key: str) -> bool:
        """
        Delete a value from the cache.

        Args:
            key: Cache key

        Returns:
            True if key was deleted, False if not found
        """
        if key in self._cache:
            del self._cache[key]
            return True
        return False

    def exists(self, key: str) -> bool:
        """
        Check if a key exists and is not expired.

        Args:
            key: Cache key

        Returns:
            True if key exists and is valid
        """
        entry = self._cache.get(key)
        if entry is None:
            return False
        if time.time() > entry.expires_at:
            del self._cache[key]
            self._stats["evictions"] += 1
            return False
        return True

    def get_or_set(
        self,
        key: str,
        factory: Callable[[], T],
        ttl: Optional[float] = None,
    ) -> T:
        """
        Get a value or compute and cache it if missing.

        Args:
            key: Cache key
            factory: Function to compute value if missing
            ttl: Time-to-live in seconds

        Returns:
            Cached or computed value
        """
        value = self.get(key)
        if value is not None:
            return value

        value = factory()
        self.set(key, value, ttl)
        return value

    async def get_or_set_async(
        self,
        key: str,
        factory: Callable[[], Any],
        ttl: Optional[float] = None,
    ) -> Any:
        """
        Async version of get_or_set.

        Args:
            key: Cache key
            factory: Async function to compute value if missing
            ttl: Time-to-live in seconds

        Returns:
            Cached or computed value
        """
        value = self.get(key)
        if value is not None:
            return value

        if asyncio.iscoroutinefunction(factory):
            value = await factory()
        else:
            value = factory()

        self.set(key, value, ttl)
        return value

    def clear(self) -> int:
        """
        Clear all entries from the cache.

        Returns:
            Number of entries cleared
        """
        count = len(self._cache)
        self._cache.clear()
        return count

    def clear_prefix(self, prefix: str) -> int:
        """
        Clear all entries with keys starting with prefix.

        Args:
            prefix: Key prefix to match

        Returns:
            Number of entries cleared
        """
        keys_to_delete = [k for k in self._cache if k.startswith(prefix)]
        for key in keys_to_delete:
            del self._cache[key]
        return len(keys_to_delete)

    def _cleanup_expired(self) -> int:
        """Remove all expired entries."""
        now = time.time()
        expired_keys = [
            k for k, v in self._cache.items() if now > v.expires_at
        ]
        for key in expired_keys:
            del self._cache[key]
        self._stats["evictions"] += len(expired_keys)
        return len(expired_keys)

    async def _cleanup_loop(self) -> None:
        """Periodic cleanup of expired entries."""
        while self._running:
            try:
                await asyncio.sleep(self._cleanup_interval)
                removed = self._cleanup_expired()
                if removed > 0:
                    logger.debug(f"Cache cleanup removed {removed} expired entries")
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in cache cleanup: {e}")

    async def start(self) -> None:
        """Start the cache cleanup task."""
        if self._running:
            return
        self._running = True
        self._cleanup_task = asyncio.create_task(self._cleanup_loop())
        logger.debug("Cache cleanup task started")

    async def stop(self) -> None:
        """Stop the cache cleanup task."""
        self._running = False
        if self._cleanup_task:
            self._cleanup_task.cancel()
            try:
                await self._cleanup_task
            except asyncio.CancelledError:
                pass
            self._cleanup_task = None
        logger.debug("Cache cleanup task stopped")

    def get_stats(self) -> dict[str, Any]:
        """Get cache statistics."""
        total = self._stats["hits"] + self._stats["misses"]
        hit_rate = self._stats["hits"] / total if total > 0 else 0.0
        return {
            **self._stats,
            "size": len(self._cache),
            "hit_rate": hit_rate,
        }

    @property
    def size(self) -> int:
        """Get current cache size."""
        return len(self._cache)


# Global cache instance
_cache: Optional[FastCache] = None


def get_cache() -> FastCache:
    """Get the global cache instance."""
    global _cache
    if _cache is None:
        _cache = FastCache()
    return _cache


def init_cache(default_ttl: float = 60.0, cleanup_interval: float = 30.0) -> FastCache:
    """Initialize the global cache with custom settings."""
    global _cache
    _cache = FastCache(default_ttl=default_ttl, cleanup_interval=cleanup_interval)
    return _cache

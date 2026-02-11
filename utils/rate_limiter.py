"""Rate limiting utilities for API calls."""

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from threading import Lock
from typing import Optional


@dataclass
class RateLimiter:
    """
    Token bucket rate limiter for API calls.

    Supports both synchronous and asynchronous usage.
    """

    requests_per_second: float
    burst_size: int = 1
    _tokens: float = field(init=False)
    _last_update: float = field(init=False)
    _lock: Lock = field(default_factory=Lock, init=False)

    def __post_init__(self):
        self._tokens = float(self.burst_size)
        self._last_update = time.monotonic()

    def _refill(self) -> None:
        """Refill tokens based on elapsed time."""
        now = time.monotonic()
        elapsed = now - self._last_update
        self._tokens = min(
            self.burst_size,
            self._tokens + elapsed * self.requests_per_second,
        )
        self._last_update = now

    def acquire(self, timeout: Optional[float] = None) -> bool:
        """
        Acquire a token, blocking if necessary.

        Args:
            timeout: Maximum time to wait for a token (None = wait forever)

        Returns:
            True if token acquired, False if timeout exceeded
        """
        start_time = time.monotonic()

        with self._lock:
            while True:
                self._refill()

                if self._tokens >= 1:
                    self._tokens -= 1
                    return True

                # Calculate wait time
                wait_time = (1 - self._tokens) / self.requests_per_second

                # Check timeout
                if timeout is not None:
                    elapsed = time.monotonic() - start_time
                    if elapsed + wait_time > timeout:
                        return False

                # Release lock while sleeping
                self._lock.release()
                try:
                    time.sleep(min(wait_time, 0.1))  # Sleep in small increments
                finally:
                    self._lock.acquire()

    async def acquire_async(self, timeout: Optional[float] = None) -> bool:
        """
        Acquire a token asynchronously, yielding if necessary.

        Args:
            timeout: Maximum time to wait for a token (None = wait forever)

        Returns:
            True if token acquired, False if timeout exceeded
        """
        start_time = time.monotonic()

        while True:
            with self._lock:
                self._refill()

                if self._tokens >= 1:
                    self._tokens -= 1
                    return True

                # Calculate wait time
                wait_time = (1 - self._tokens) / self.requests_per_second

            # Check timeout
            if timeout is not None:
                elapsed = time.monotonic() - start_time
                if elapsed + wait_time > timeout:
                    return False

            # Yield control while waiting
            await asyncio.sleep(min(wait_time, 0.1))

    def try_acquire(self) -> bool:
        """
        Try to acquire a token without blocking.

        Returns:
            True if token acquired, False otherwise
        """
        with self._lock:
            self._refill()

            if self._tokens >= 1:
                self._tokens -= 1
                return True

            return False

    @property
    def available_tokens(self) -> float:
        """Get the current number of available tokens."""
        with self._lock:
            self._refill()
            return self._tokens


@dataclass
class SlidingWindowRateLimiter:
    """
    Sliding window rate limiter that tracks actual request timestamps.

    More accurate than token bucket for strict rate limits.
    """

    max_requests: int
    window_seconds: float
    _timestamps: deque = field(default_factory=deque, init=False)
    _lock: Lock = field(default_factory=Lock, init=False)

    def _cleanup(self) -> None:
        """Remove timestamps outside the current window."""
        cutoff = time.monotonic() - self.window_seconds
        while self._timestamps and self._timestamps[0] < cutoff:
            self._timestamps.popleft()

    def acquire(self, timeout: Optional[float] = None) -> bool:
        """
        Acquire permission to make a request, blocking if necessary.

        Args:
            timeout: Maximum time to wait (None = wait forever)

        Returns:
            True if acquired, False if timeout exceeded
        """
        start_time = time.monotonic()

        with self._lock:
            while True:
                self._cleanup()

                if len(self._timestamps) < self.max_requests:
                    self._timestamps.append(time.monotonic())
                    return True

                # Calculate wait time until oldest request expires
                oldest = self._timestamps[0]
                wait_time = (oldest + self.window_seconds) - time.monotonic()

                if wait_time <= 0:
                    continue

                # Check timeout
                if timeout is not None:
                    elapsed = time.monotonic() - start_time
                    if elapsed + wait_time > timeout:
                        return False

                # Release lock while sleeping
                self._lock.release()
                try:
                    time.sleep(min(wait_time, 0.1))
                finally:
                    self._lock.acquire()

    async def acquire_async(self, timeout: Optional[float] = None) -> bool:
        """
        Acquire permission asynchronously.

        Args:
            timeout: Maximum time to wait (None = wait forever)

        Returns:
            True if acquired, False if timeout exceeded
        """
        start_time = time.monotonic()

        while True:
            with self._lock:
                self._cleanup()

                if len(self._timestamps) < self.max_requests:
                    self._timestamps.append(time.monotonic())
                    return True

                # Calculate wait time
                oldest = self._timestamps[0]
                wait_time = (oldest + self.window_seconds) - time.monotonic()

            if wait_time <= 0:
                continue

            # Check timeout
            if timeout is not None:
                elapsed = time.monotonic() - start_time
                if elapsed + wait_time > timeout:
                    return False

            await asyncio.sleep(min(wait_time, 0.1))

    def try_acquire(self) -> bool:
        """
        Try to acquire without blocking.

        Returns:
            True if acquired, False otherwise
        """
        with self._lock:
            self._cleanup()

            if len(self._timestamps) < self.max_requests:
                self._timestamps.append(time.monotonic())
                return True

            return False

    @property
    def requests_in_window(self) -> int:
        """Get the number of requests in the current window."""
        with self._lock:
            self._cleanup()
            return len(self._timestamps)

    @property
    def available_requests(self) -> int:
        """Get the number of requests available in the current window."""
        with self._lock:
            self._cleanup()
            return self.max_requests - len(self._timestamps)

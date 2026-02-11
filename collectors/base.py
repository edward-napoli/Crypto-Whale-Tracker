"""Base collector interface for social media data collection."""

import re
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from utils.rate_limiter import RateLimiter


@dataclass
class MentionData:
    """Standardized mention data from any platform."""

    platform: str
    token_symbol: str
    content: str
    token_address: Optional[str] = None
    author: Optional[str] = None
    url: Optional[str] = None
    upvotes: int = 0
    comments: int = 0
    created_at: Optional[datetime] = None
    metadata: dict = field(default_factory=dict)


class BaseCollector(ABC):
    """
    Abstract base class for social media data collectors.

    All platform-specific collectors should inherit from this class.
    """

    # Common Solana token patterns
    # Matches token symbols like $SOL, $BONK, $WIF
    TOKEN_SYMBOL_PATTERN = re.compile(r"\$([A-Z]{2,10})\b", re.IGNORECASE)

    # Matches Solana addresses (base58, 32-44 characters)
    SOLANA_ADDRESS_PATTERN = re.compile(r"\b[1-9A-HJ-NP-Za-km-z]{32,44}\b")

    # Common memecoin-related keywords
    MEMECOIN_KEYWORDS = [
        "pump", "moon", "ape", "buy", "sell", "degen", "gem",
        "100x", "1000x", "rug", "rugpull", "scam", "legit",
        "bullish", "bearish", "fomo", "fud", "hodl", "diamond hands",
        "paper hands", "whale", "dip", "rip", "send it", "lfg",
    ]

    def __init__(
        self,
        rate_limiter: Optional[RateLimiter] = None,
        requests_per_second: float = 1.0,
    ):
        """
        Initialize the collector.

        Args:
            rate_limiter: Optional rate limiter instance
            requests_per_second: Rate limit if no limiter provided
        """
        self.rate_limiter = rate_limiter or RateLimiter(
            requests_per_second=requests_per_second,
            burst_size=5,
        )
        self._enabled = True

    @property
    @abstractmethod
    def platform_name(self) -> str:
        """Return the platform name (e.g., 'reddit', 'twitter')."""
        pass

    @abstractmethod
    async def collect(self) -> list[MentionData]:
        """
        Collect mentions from the platform.

        Returns:
            List of MentionData objects
        """
        pass

    @abstractmethod
    async def is_connected(self) -> bool:
        """
        Check if the collector is connected and authenticated.

        Returns:
            True if connected, False otherwise
        """
        pass

    def extract_token_symbols(self, text: str) -> list[str]:
        """
        Extract token symbols from text (e.g., $SOL, $BONK).

        Args:
            text: Text to search

        Returns:
            List of unique token symbols (uppercase, without $)
        """
        matches = self.TOKEN_SYMBOL_PATTERN.findall(text)
        return list(set(symbol.upper() for symbol in matches))

    def extract_solana_addresses(self, text: str) -> list[str]:
        """
        Extract potential Solana addresses from text.

        Args:
            text: Text to search

        Returns:
            List of potential addresses
        """
        return self.SOLANA_ADDRESS_PATTERN.findall(text)

    def contains_memecoin_keywords(self, text: str) -> bool:
        """
        Check if text contains memecoin-related keywords.

        Args:
            text: Text to check

        Returns:
            True if keywords found
        """
        text_lower = text.lower()
        return any(keyword in text_lower for keyword in self.MEMECOIN_KEYWORDS)

    def calculate_engagement_score(
        self,
        upvotes: int,
        comments: int,
        shares: int = 0,
    ) -> float:
        """
        Calculate an engagement score from metrics.

        Args:
            upvotes: Number of upvotes/likes
            comments: Number of comments/replies
            shares: Number of shares/retweets

        Returns:
            Engagement score (0-100)
        """
        # Weighted scoring
        score = (upvotes * 1) + (comments * 2) + (shares * 3)

        # Normalize to 0-100 scale (logarithmic)
        import math
        if score <= 0:
            return 0.0
        normalized = min(100, math.log10(score + 1) * 25)
        return round(normalized, 2)

    def enable(self) -> None:
        """Enable the collector."""
        self._enabled = True

    def disable(self) -> None:
        """Disable the collector."""
        self._enabled = False

    @property
    def is_enabled(self) -> bool:
        """Check if collector is enabled."""
        return self._enabled

    async def wait_for_rate_limit(self) -> bool:
        """
        Wait for rate limit to allow a request.

        Returns:
            True if request can proceed, False if disabled
        """
        if not self._enabled:
            return False
        return await self.rate_limiter.acquire_async()

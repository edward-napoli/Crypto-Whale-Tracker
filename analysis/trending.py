"""Trend detection and velocity tracking."""

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Optional

from config import get_settings
from utils.logger import get_logger

logger = get_logger("crypto_bot.trending")


@dataclass
class TrendResult:
    """Result of trend analysis for a token."""

    token_symbol: str
    mention_count: int  # Total mentions in window
    velocity: float  # Mentions per minute
    velocity_change: float  # Change vs baseline (-1 to +inf)
    is_spiking: bool  # True if velocity significantly above baseline
    spike_multiplier: float  # How many times above baseline
    engagement_score: float  # Combined upvotes/comments score
    first_seen: Optional[datetime] = None
    last_seen: Optional[datetime] = None


@dataclass
class MentionRecord:
    """Record of a mention for trend tracking."""

    timestamp: datetime
    upvotes: int = 0
    comments: int = 0
    engagement: float = 0.0


class TrendDetector:
    """
    Detects trending tokens based on mention velocity and engagement.

    Tracks mention frequency over time and detects sudden spikes
    that may indicate trading opportunities.
    """

    def __init__(
        self,
        velocity_window_minutes: int = 15,
        spike_multiplier: float = 3.0,
        min_mentions: int = 5,
        baseline_periods: int = 24,
    ):
        """
        Initialize the trend detector.

        Args:
            velocity_window_minutes: Window for calculating current velocity
            spike_multiplier: Multiplier vs baseline to consider a spike
            min_mentions: Minimum mentions to consider trending
            baseline_periods: Number of periods for baseline calculation
        """
        settings = get_settings()
        self.velocity_window = timedelta(
            minutes=velocity_window_minutes or settings.trending.velocity_window_minutes
        )
        self.spike_multiplier = spike_multiplier or settings.trending.spike_multiplier
        self.min_mentions = min_mentions or settings.trending.min_mentions
        self.baseline_periods = baseline_periods or settings.trending.baseline_periods

        # Token -> list of MentionRecords
        self._mentions: dict[str, list[MentionRecord]] = defaultdict(list)

        # Token -> list of historical velocities (for baseline)
        self._velocity_history: dict[str, list[float]] = defaultdict(list)

        # Token -> first seen timestamp
        self._first_seen: dict[str, datetime] = {}

    def add_mention(
        self,
        token_symbol: str,
        timestamp: Optional[datetime] = None,
        upvotes: int = 0,
        comments: int = 0,
    ) -> None:
        """
        Add a mention to tracking.

        Args:
            token_symbol: Token symbol
            timestamp: When the mention occurred
            upvotes: Number of upvotes/likes
            comments: Number of comments/replies
        """
        token = token_symbol.upper()
        ts = timestamp or datetime.now(timezone.utc)

        # Track first seen
        if token not in self._first_seen:
            self._first_seen[token] = ts

        # Calculate engagement score
        engagement = self._calculate_engagement(upvotes, comments)

        record = MentionRecord(
            timestamp=ts,
            upvotes=upvotes,
            comments=comments,
            engagement=engagement,
        )

        self._mentions[token].append(record)

        # Cleanup old mentions (keep last 24 hours)
        self._cleanup_old_mentions(token)

    def _calculate_engagement(self, upvotes: int, comments: int) -> float:
        """Calculate engagement score from metrics."""
        import math
        score = (upvotes * 1) + (comments * 2)
        if score <= 0:
            return 0.0
        return math.log10(score + 1) * 25

    def _cleanup_old_mentions(self, token: str, hours: int = 24) -> None:
        """Remove mentions older than specified hours."""
        cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
        self._mentions[token] = [
            m for m in self._mentions[token] if m.timestamp >= cutoff
        ]

    def get_current_velocity(self, token_symbol: str) -> float:
        """
        Get current mention velocity (mentions per minute).

        Args:
            token_symbol: Token symbol

        Returns:
            Mentions per minute in the current window
        """
        token = token_symbol.upper()
        now = datetime.now(timezone.utc)
        window_start = now - self.velocity_window

        mentions_in_window = [
            m for m in self._mentions.get(token, [])
            if m.timestamp >= window_start
        ]

        if not mentions_in_window:
            return 0.0

        window_minutes = self.velocity_window.total_seconds() / 60
        return len(mentions_in_window) / window_minutes

    def get_baseline_velocity(self, token_symbol: str) -> float:
        """
        Get baseline velocity from historical data.

        Args:
            token_symbol: Token symbol

        Returns:
            Average historical velocity
        """
        token = token_symbol.upper()
        history = self._velocity_history.get(token, [])

        if not history:
            # No history, use a small default
            return 0.1

        # Use median to avoid outlier effects
        sorted_history = sorted(history)
        mid = len(sorted_history) // 2
        if len(sorted_history) % 2 == 0:
            return (sorted_history[mid - 1] + sorted_history[mid]) / 2
        return sorted_history[mid]

    def update_baseline(self, token_symbol: str) -> None:
        """
        Update baseline velocity with current velocity.

        Call this periodically (e.g., every velocity window).
        """
        token = token_symbol.upper()
        current_velocity = self.get_current_velocity(token)

        self._velocity_history[token].append(current_velocity)

        # Keep only recent history
        if len(self._velocity_history[token]) > self.baseline_periods:
            self._velocity_history[token] = self._velocity_history[token][-self.baseline_periods:]

    def analyze(self, token_symbol: str) -> TrendResult:
        """
        Analyze trend for a token.

        Args:
            token_symbol: Token symbol

        Returns:
            TrendResult with trend metrics
        """
        token = token_symbol.upper()
        now = datetime.now(timezone.utc)
        window_start = now - self.velocity_window

        # Get mentions in current window
        all_mentions = self._mentions.get(token, [])
        window_mentions = [m for m in all_mentions if m.timestamp >= window_start]

        mention_count = len(window_mentions)
        current_velocity = self.get_current_velocity(token)
        baseline_velocity = self.get_baseline_velocity(token)

        # Calculate velocity change
        if baseline_velocity > 0:
            velocity_change = (current_velocity - baseline_velocity) / baseline_velocity
            spike_mult = current_velocity / baseline_velocity
        else:
            velocity_change = current_velocity if current_velocity > 0 else 0
            spike_mult = current_velocity / 0.1 if current_velocity > 0 else 0

        # Determine if spiking
        is_spiking = (
            mention_count >= self.min_mentions
            and spike_mult >= self.spike_multiplier
        )

        # Calculate total engagement
        total_engagement = sum(m.engagement for m in window_mentions)
        avg_engagement = total_engagement / mention_count if mention_count > 0 else 0

        # Get first and last seen
        first_seen = self._first_seen.get(token)
        last_seen = max((m.timestamp for m in all_mentions), default=None) if all_mentions else None

        return TrendResult(
            token_symbol=token,
            mention_count=mention_count,
            velocity=round(current_velocity, 3),
            velocity_change=round(velocity_change, 3),
            is_spiking=is_spiking,
            spike_multiplier=round(spike_mult, 2),
            engagement_score=round(avg_engagement, 2),
            first_seen=first_seen,
            last_seen=last_seen,
        )

    def get_trending_tokens(self, limit: int = 10) -> list[TrendResult]:
        """
        Get list of currently trending tokens.

        Args:
            limit: Maximum number of tokens to return

        Returns:
            List of TrendResult sorted by spike multiplier
        """
        results = []

        for token in self._mentions.keys():
            result = self.analyze(token)
            if result.mention_count >= self.min_mentions:
                results.append(result)

        # Sort by spike multiplier (descending)
        results.sort(key=lambda r: r.spike_multiplier, reverse=True)

        return results[:limit]

    def get_spiking_tokens(self) -> list[TrendResult]:
        """
        Get tokens currently experiencing a spike.

        Returns:
            List of TrendResult for spiking tokens
        """
        results = []

        for token in self._mentions.keys():
            result = self.analyze(token)
            if result.is_spiking:
                results.append(result)

        # Sort by spike multiplier (descending)
        results.sort(key=lambda r: r.spike_multiplier, reverse=True)

        return results

    def get_new_tokens(self, hours: int = 24) -> list[TrendResult]:
        """
        Get tokens first seen within the specified hours.

        Args:
            hours: Hours to look back

        Returns:
            List of TrendResult for new tokens
        """
        cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
        results = []

        for token, first_seen in self._first_seen.items():
            if first_seen >= cutoff:
                result = self.analyze(token)
                results.append(result)

        # Sort by first seen (newest first)
        results.sort(key=lambda r: r.first_seen or datetime.min, reverse=True)

        return results

    def clear_token(self, token_symbol: str) -> None:
        """Clear all data for a token."""
        token = token_symbol.upper()
        self._mentions.pop(token, None)
        self._velocity_history.pop(token, None)
        self._first_seen.pop(token, None)

    def clear_all(self) -> None:
        """Clear all tracking data."""
        self._mentions.clear()
        self._velocity_history.clear()
        self._first_seen.clear()

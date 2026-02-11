"""Data collectors for social media platforms."""

from .base import BaseCollector, MentionData
from .reddit import RedditCollector

__all__ = ["BaseCollector", "MentionData", "RedditCollector"]

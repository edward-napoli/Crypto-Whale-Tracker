"""Analysis modules for sentiment and trend detection."""

from .sentiment import SentimentAnalyzer, SentimentResult
from .trending import TrendDetector, TrendResult
from .signals import SignalGenerator, TradingSignal, SignalType

__all__ = [
    "SentimentAnalyzer",
    "SentimentResult",
    "TrendDetector",
    "TrendResult",
    "SignalGenerator",
    "TradingSignal",
    "SignalType",
]

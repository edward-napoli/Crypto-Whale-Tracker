"""Sentiment analysis engine using VADER and TextBlob."""

import re
from dataclasses import dataclass
from typing import Optional

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
from textblob import TextBlob

from config import get_settings
from utils.logger import get_logger

logger = get_logger("crypto_bot.sentiment")


@dataclass
class SentimentResult:
    """Result of sentiment analysis."""

    score: float  # -1 (negative) to +1 (positive)
    confidence: float  # 0 to 1
    positive: float  # Positive sentiment component
    negative: float  # Negative sentiment component
    neutral: float  # Neutral sentiment component
    analyzer: str  # Which analyzer was used


class SentimentAnalyzer:
    """
    Sentiment analysis engine for crypto social media content.

    Uses VADER (Valence Aware Dictionary for Sentiment Reasoning) as the primary
    analyzer, with TextBlob as a secondary option. VADER is particularly well-suited
    for social media text with slang, emojis, and informal language.
    """

    # Crypto-specific sentiment modifiers
    BULLISH_TERMS = {
        "moon": 2.0,
        "mooning": 2.0,
        "lfg": 1.5,
        "bullish": 1.5,
        "gem": 1.5,
        "100x": 2.0,
        "1000x": 2.0,
        "pump": 1.0,
        "pumping": 1.5,
        "diamond hands": 1.5,
        "hodl": 1.0,
        "buy": 0.5,
        "buying": 0.5,
        "bought": 0.5,
        "ape": 1.0,
        "aping": 1.5,
        "degen": 0.5,  # Context-dependent but usually positive in crypto
        "send it": 1.5,
        "rocket": 1.5,
        "lambo": 1.0,
        "early": 1.0,
        "undervalued": 1.0,
        "legit": 1.0,
    }

    BEARISH_TERMS = {
        "rug": -2.0,
        "rugpull": -2.5,
        "rugged": -2.5,
        "scam": -2.0,
        "dump": -1.5,
        "dumping": -1.5,
        "sell": -0.5,
        "selling": -0.5,
        "sold": -0.5,
        "bearish": -1.5,
        "fud": -1.0,
        "paper hands": -1.0,
        "rip": -1.5,
        "dead": -1.5,
        "dying": -1.5,
        "avoid": -1.5,
        "warning": -1.0,
        "honeypot": -2.0,
        "fake": -1.5,
        "copycat": -1.0,
    }

    def __init__(self, analyzer_type: str = "vader"):
        """
        Initialize the sentiment analyzer.

        Args:
            analyzer_type: Type of analyzer to use ('vader' or 'textblob')
        """
        settings = get_settings()
        self.analyzer_type = analyzer_type or settings.sentiment.analyzer
        self.positive_threshold = settings.sentiment.positive_threshold
        self.negative_threshold = settings.sentiment.negative_threshold
        self.min_confidence = settings.sentiment.min_confidence

        # Initialize VADER
        self._vader = SentimentIntensityAnalyzer()

        # Update VADER lexicon with crypto terms
        self._update_vader_lexicon()

    def _update_vader_lexicon(self) -> None:
        """Add crypto-specific terms to VADER's lexicon."""
        for term, score in self.BULLISH_TERMS.items():
            self._vader.lexicon[term] = score

        for term, score in self.BEARISH_TERMS.items():
            self._vader.lexicon[term] = score

    def _preprocess_text(self, text: str) -> str:
        """
        Preprocess text for sentiment analysis.

        Args:
            text: Raw text

        Returns:
            Cleaned text
        """
        # Convert to lowercase for consistency
        text = text.lower()

        # Remove URLs
        text = re.sub(r"http\S+|www\.\S+", "", text)

        # Remove Solana addresses (they don't carry sentiment)
        text = re.sub(r"\b[1-9A-HJ-NP-Za-km-z]{32,44}\b", "", text)

        # Keep emojis - VADER handles them well
        # Keep $SYMBOL format - important for context

        # Remove excessive whitespace
        text = re.sub(r"\s+", " ", text).strip()

        return text

    def analyze(self, text: str) -> SentimentResult:
        """
        Analyze sentiment of text.

        Args:
            text: Text to analyze

        Returns:
            SentimentResult with scores and confidence
        """
        cleaned_text = self._preprocess_text(text)

        if not cleaned_text:
            return SentimentResult(
                score=0.0,
                confidence=0.0,
                positive=0.0,
                negative=0.0,
                neutral=1.0,
                analyzer=self.analyzer_type,
            )

        if self.analyzer_type == "vader":
            return self._analyze_vader(cleaned_text)
        elif self.analyzer_type == "textblob":
            return self._analyze_textblob(cleaned_text)
        else:
            # Default to VADER
            return self._analyze_vader(cleaned_text)

    def _analyze_vader(self, text: str) -> SentimentResult:
        """
        Analyze sentiment using VADER.

        Args:
            text: Preprocessed text

        Returns:
            SentimentResult
        """
        scores = self._vader.polarity_scores(text)

        # VADER compound score is already -1 to 1
        compound = scores["compound"]

        # Calculate confidence based on how strong the sentiment is
        # and how much positive/negative content vs neutral
        sentiment_strength = abs(compound)
        content_ratio = scores["pos"] + scores["neg"]

        # Confidence is higher when:
        # 1. Sentiment is strongly positive or negative
        # 2. There's more sentiment-bearing content vs neutral
        confidence = min(1.0, (sentiment_strength + content_ratio) / 2)

        return SentimentResult(
            score=compound,
            confidence=round(confidence, 3),
            positive=scores["pos"],
            negative=scores["neg"],
            neutral=scores["neu"],
            analyzer="vader",
        )

    def _analyze_textblob(self, text: str) -> SentimentResult:
        """
        Analyze sentiment using TextBlob.

        Args:
            text: Preprocessed text

        Returns:
            SentimentResult
        """
        blob = TextBlob(text)

        # TextBlob polarity is -1 to 1
        polarity = blob.sentiment.polarity

        # TextBlob subjectivity is 0 to 1 (objective to subjective)
        # Use it as a proxy for confidence
        subjectivity = blob.sentiment.subjectivity

        # Estimate positive/negative/neutral
        if polarity > 0:
            positive = abs(polarity)
            negative = 0.0
        else:
            positive = 0.0
            negative = abs(polarity)

        neutral = 1.0 - positive - negative

        return SentimentResult(
            score=polarity,
            confidence=round(subjectivity, 3),
            positive=round(positive, 3),
            negative=round(negative, 3),
            neutral=round(max(0, neutral), 3),
            analyzer="textblob",
        )

    def analyze_multiple(self, texts: list[str]) -> SentimentResult:
        """
        Analyze multiple texts and return aggregate sentiment.

        Args:
            texts: List of texts to analyze

        Returns:
            Aggregated SentimentResult
        """
        if not texts:
            return SentimentResult(
                score=0.0,
                confidence=0.0,
                positive=0.0,
                negative=0.0,
                neutral=1.0,
                analyzer=self.analyzer_type,
            )

        results = [self.analyze(text) for text in texts]

        # Weight by confidence
        total_confidence = sum(r.confidence for r in results)
        if total_confidence == 0:
            # Equal weights if no confidence
            weights = [1.0 / len(results)] * len(results)
        else:
            weights = [r.confidence / total_confidence for r in results]

        # Weighted average
        avg_score = sum(r.score * w for r, w in zip(results, weights))
        avg_positive = sum(r.positive * w for r, w in zip(results, weights))
        avg_negative = sum(r.negative * w for r, w in zip(results, weights))
        avg_neutral = sum(r.neutral * w for r, w in zip(results, weights))
        avg_confidence = sum(r.confidence for r in results) / len(results)

        return SentimentResult(
            score=round(avg_score, 3),
            confidence=round(avg_confidence, 3),
            positive=round(avg_positive, 3),
            negative=round(avg_negative, 3),
            neutral=round(avg_neutral, 3),
            analyzer=self.analyzer_type,
        )

    def is_bullish(self, result: SentimentResult) -> bool:
        """Check if sentiment is bullish (positive above threshold)."""
        return (
            result.score >= self.positive_threshold
            and result.confidence >= self.min_confidence
        )

    def is_bearish(self, result: SentimentResult) -> bool:
        """Check if sentiment is bearish (negative below threshold)."""
        return (
            result.score <= self.negative_threshold
            and result.confidence >= self.min_confidence
        )

    def get_sentiment_label(self, result: SentimentResult) -> str:
        """
        Get a human-readable sentiment label.

        Args:
            result: SentimentResult

        Returns:
            Label string
        """
        if result.confidence < self.min_confidence:
            return "UNCERTAIN"

        if result.score >= 0.6:
            return "VERY_BULLISH"
        elif result.score >= self.positive_threshold:
            return "BULLISH"
        elif result.score <= -0.6:
            return "VERY_BEARISH"
        elif result.score <= self.negative_threshold:
            return "BEARISH"
        else:
            return "NEUTRAL"

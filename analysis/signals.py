"""Trading signal generation based on sentiment and trends."""

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Optional

from config import get_settings
from utils.logger import get_logger

from .sentiment import SentimentResult
from .trending import TrendResult

logger = get_logger("crypto_bot.signals")


class SignalType(Enum):
    """Type of trading signal."""

    BUY = "BUY"
    SELL = "SELL"
    HOLD = "HOLD"


@dataclass
class TradingSignal:
    """Generated trading signal."""

    token_symbol: str
    signal_type: SignalType
    strategy: str  # 'scalp' or 'swing'
    strength: float  # 0 to 100
    sentiment_score: float
    volume_score: float
    reasons: list[str] = field(default_factory=list)
    price: Optional[float] = None
    token_address: Optional[str] = None
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class SignalGenerator:
    """
    Generates trading signals based on sentiment and trend analysis.

    Combines sentiment scores with volume/velocity metrics to generate
    BUY, SELL, or HOLD signals for scalp and swing trading strategies.
    """

    def __init__(self):
        """Initialize the signal generator."""
        settings = get_settings()

        # Scalp settings
        self.scalp_sentiment_threshold = settings.trading.scalp.sentiment_threshold
        self.scalp_volume_spike = settings.trading.scalp.volume_spike_multiplier

        # Swing settings
        self.swing_sentiment_threshold = settings.trading.swing.sentiment_threshold
        self.swing_sustained_hours = settings.trading.swing.sustained_period_hours

        # Risk settings
        self.min_liquidity = settings.trading.risk.min_liquidity_sol
        self.min_signal_strength = settings.trading.risk.min_signal_strength
        self.max_buys_per_cycle = settings.trading.risk.max_buys_per_cycle
        self.min_signal_persistence = settings.trading.risk.min_signal_persistence
        self.signal_decay_exit_threshold = settings.trading.risk.signal_decay_exit_threshold

        # Track signal history for persistence check
        # {token_symbol: [list of recent signal strengths]}
        self._signal_history: dict[str, list[float]] = {}

    def record_signal_strength(self, token_symbol: str, strength: float) -> None:
        """
        Record a signal strength for persistence tracking.

        Args:
            token_symbol: Token symbol
            strength: Signal strength (0-100)
        """
        token = token_symbol.upper()
        if token not in self._signal_history:
            self._signal_history[token] = []

        self._signal_history[token].append(strength)

        # Keep only last N+2 entries (some buffer)
        max_history = self.min_signal_persistence + 2
        if len(self._signal_history[token]) > max_history:
            self._signal_history[token] = self._signal_history[token][-max_history:]

    def check_signal_persistence(self, token_symbol: str) -> tuple[bool, str]:
        """
        Check if a token has shown persistent strong signals.

        Args:
            token_symbol: Token symbol

        Returns:
            Tuple of (is_persistent, reason)
        """
        token = token_symbol.upper()
        history = self._signal_history.get(token, [])

        if len(history) < self.min_signal_persistence:
            return False, f"Need {self.min_signal_persistence} cycles, have {len(history)}"

        # Check if last N signals are all above threshold
        recent = history[-self.min_signal_persistence:]
        all_strong = all(s >= self.min_signal_strength for s in recent)

        if all_strong:
            avg_strength = sum(recent) / len(recent)
            return True, f"Signal persistent for {len(recent)} cycles (avg: {avg_strength:.1f})"
        else:
            weak_count = sum(1 for s in recent if s < self.min_signal_strength)
            return False, f"{weak_count}/{len(recent)} recent signals below threshold"

    def check_signal_decay(self, token_symbol: str, current_strength: float) -> tuple[bool, str]:
        """
        Check if a token's signal has decayed below exit threshold.

        Used to exit positions when sentiment is fading.

        Args:
            token_symbol: Token symbol
            current_strength: Current signal strength

        Returns:
            Tuple of (should_exit, reason)
        """
        if current_strength < self.signal_decay_exit_threshold:
            return True, f"Signal decayed to {current_strength:.1f} (threshold: {self.signal_decay_exit_threshold})"
        return False, ""

    def get_signal_strength(self, token_symbol: str) -> Optional[float]:
        """
        Get the most recent signal strength for a token.

        Args:
            token_symbol: Token symbol

        Returns:
            Most recent signal strength, or None if no history
        """
        token = token_symbol.upper()
        history = self._signal_history.get(token, [])
        return history[-1] if history else None

    def filter_signals(
        self,
        signals: list[TradingSignal],
        max_signals: Optional[int] = None,
        check_persistence: bool = True,
    ) -> list[TradingSignal]:
        """
        Filter and rank signals by quality.

        Args:
            signals: List of generated signals
            max_signals: Maximum signals to return (defaults to max_buys_per_cycle)
            check_persistence: Whether to require signal persistence

        Returns:
            Filtered and sorted list of top signals
        """
        if max_signals is None:
            max_signals = self.max_buys_per_cycle

        qualified = []
        for signal in signals:
            # Record the signal strength for tracking
            self.record_signal_strength(signal.token_symbol, signal.strength)

            # Filter by minimum strength
            if signal.strength < self.min_signal_strength:
                continue

            # Check persistence if required
            if check_persistence:
                is_persistent, reason = self.check_signal_persistence(signal.token_symbol)
                if not is_persistent:
                    logger.debug(f"Signal {signal.token_symbol} not persistent: {reason}")
                    continue

            qualified.append(signal)

        # Sort by strength descending
        qualified.sort(key=lambda s: s.strength, reverse=True)

        # Return top N
        return qualified[:max_signals]

    def generate_scalp_signal(
        self,
        token_symbol: str,
        sentiment: SentimentResult,
        trend: TrendResult,
        price: Optional[float] = None,
        token_address: Optional[str] = None,
    ) -> TradingSignal:
        """
        Generate a scalp trading signal.

        Scalp signals are for quick trades based on sudden sentiment/volume spikes.

        Args:
            token_symbol: Token symbol
            sentiment: Sentiment analysis result
            trend: Trend analysis result
            price: Current token price
            token_address: Token contract address

        Returns:
            TradingSignal
        """
        reasons = []
        strength = 0.0

        # Check sentiment
        sentiment_met = sentiment.score >= self.scalp_sentiment_threshold
        if sentiment_met:
            reasons.append(f"Strong sentiment: {sentiment.score:.2f}")
            strength += 30 * (sentiment.score / 1.0)  # Max 30 points

        # Check volume spike
        volume_met = trend.is_spiking and trend.spike_multiplier >= self.scalp_volume_spike
        if volume_met:
            reasons.append(f"Volume spike: {trend.spike_multiplier:.1f}x baseline")
            # Max 40 points, scaled by spike multiplier
            spike_score = min(40, (trend.spike_multiplier / self.scalp_volume_spike) * 20)
            strength += spike_score

        # Check engagement
        if trend.engagement_score > 50:
            reasons.append(f"High engagement: {trend.engagement_score:.0f}")
            strength += min(15, trend.engagement_score / 5)

        # Confidence bonus
        if sentiment.confidence > 0.7:
            reasons.append(f"High confidence: {sentiment.confidence:.0%}")
            strength += 15 * sentiment.confidence

        # Determine signal type (LIBERAL: sentiment OR volume spike triggers buy)
        if (sentiment_met or volume_met) and strength >= 30:
            signal_type = SignalType.BUY
            if not sentiment_met:
                reasons.append("Buy triggered by volume spike alone")
            if not volume_met:
                reasons.append("Buy triggered by sentiment alone")
        elif sentiment.score < 0 and trend.velocity_change < -0.5:
            signal_type = SignalType.SELL
            reasons.append("Negative sentiment with declining volume")
        else:
            signal_type = SignalType.HOLD
            if not sentiment_met:
                reasons.append(f"Sentiment below threshold ({self.scalp_sentiment_threshold})")
            if not volume_met:
                reasons.append(f"No volume spike (need {self.scalp_volume_spike}x)")

        return TradingSignal(
            token_symbol=token_symbol,
            signal_type=signal_type,
            strategy="scalp",
            strength=min(100, round(strength, 1)),
            sentiment_score=sentiment.score,
            volume_score=trend.spike_multiplier,
            reasons=reasons,
            price=price,
            token_address=token_address,
        )

    def generate_swing_signal(
        self,
        token_symbol: str,
        sentiment: SentimentResult,
        trend: TrendResult,
        sentiment_history: list[SentimentResult],
        price: Optional[float] = None,
        token_address: Optional[str] = None,
    ) -> TradingSignal:
        """
        Generate a swing trading signal.

        Swing signals are for longer holds based on sustained sentiment.

        Args:
            token_symbol: Token symbol
            sentiment: Current sentiment analysis result
            trend: Current trend analysis result
            sentiment_history: Historical sentiment (for sustained check)
            price: Current token price
            token_address: Token contract address

        Returns:
            TradingSignal
        """
        reasons = []
        strength = 0.0

        # Check current sentiment
        sentiment_met = sentiment.score >= self.swing_sentiment_threshold
        if sentiment_met:
            reasons.append(f"Positive sentiment: {sentiment.score:.2f}")
            strength += 25 * (sentiment.score / 1.0)

        # Check sustained sentiment
        if sentiment_history:
            positive_count = sum(
                1 for s in sentiment_history
                if s.score >= self.swing_sentiment_threshold
            )
            sustained_ratio = positive_count / len(sentiment_history)

            if sustained_ratio >= 0.7:
                reasons.append(f"Sustained sentiment: {sustained_ratio:.0%} positive")
                strength += 30 * sustained_ratio
            elif sustained_ratio < 0.3:
                reasons.append(f"Sentiment declining: only {sustained_ratio:.0%} positive")

        # Check trend stability
        if trend.mention_count >= 10:
            reasons.append(f"Good mention volume: {trend.mention_count}")
            strength += min(20, trend.mention_count / 2)

        # Check velocity trend (positive change is good)
        if trend.velocity_change > 0.2:
            reasons.append(f"Growing interest: +{trend.velocity_change:.0%}")
            strength += min(15, trend.velocity_change * 10)
        elif trend.velocity_change < -0.3:
            reasons.append(f"Declining interest: {trend.velocity_change:.0%}")

        # Engagement factor
        if trend.engagement_score > 30:
            strength += min(10, trend.engagement_score / 5)

        # Determine signal type (LIBERAL: lowered requirements)
        sustained_met = (
            len(sentiment_history) >= 2 and  # At least 2 data points (lowered from 4)
            sum(1 for s in sentiment_history if s.score >= self.swing_sentiment_threshold)
            / len(sentiment_history) >= 0.5  # 50% positive (lowered from 70%)
        )

        if (sentiment_met or sustained_met) and strength >= 30:
            signal_type = SignalType.BUY
        elif (
            sentiment.score < 0 and
            len(sentiment_history) >= 4 and
            sum(1 for s in sentiment_history if s.score < 0) / len(sentiment_history) >= 0.7
        ):
            signal_type = SignalType.SELL
            reasons.append("Sustained negative sentiment")
        else:
            signal_type = SignalType.HOLD
            if not sustained_met:
                reasons.append("Sentiment not sustained long enough")

        return TradingSignal(
            token_symbol=token_symbol,
            signal_type=signal_type,
            strategy="swing",
            strength=min(100, round(strength, 1)),
            sentiment_score=sentiment.score,
            volume_score=trend.velocity,
            reasons=reasons,
            price=price,
            token_address=token_address,
        )

    def should_take_profit(
        self,
        entry_price: float,
        current_price: float,
        strategy: str,
    ) -> tuple[bool, str]:
        """
        Check if a position should take profit.

        Args:
            entry_price: Position entry price
            current_price: Current market price
            strategy: 'scalp' or 'swing'

        Returns:
            Tuple of (should_sell, reason)
        """
        settings = get_settings()

        if strategy in ("scalp", "whale"):
            tp_percent = settings.trading.scalp.take_profit_percent
        else:
            tp_percent = settings.trading.swing.take_profit_percent

        profit_percent = ((current_price - entry_price) / entry_price) * 100

        if profit_percent >= tp_percent:
            return True, f"Take profit target reached: +{profit_percent:.1f}%"

        return False, ""

    def should_stop_loss(
        self,
        entry_price: float,
        current_price: float,
        strategy: str,
    ) -> tuple[bool, str]:
        """
        Check if a position should stop loss.

        Args:
            entry_price: Position entry price
            current_price: Current market price
            strategy: 'scalp', 'swing', or 'whale'

        Returns:
            Tuple of (should_sell, reason)
        """
        settings = get_settings()

        if strategy in ("scalp", "whale"):
            sl_percent = settings.trading.scalp.stop_loss_percent
        else:
            sl_percent = settings.trading.swing.stop_loss_percent

        loss_percent = ((entry_price - current_price) / entry_price) * 100

        if loss_percent >= sl_percent:
            return True, f"Stop loss triggered: -{loss_percent:.1f}%"

        return False, ""

    def should_exit_time(
        self,
        opened_at: datetime,
        strategy: str,
    ) -> tuple[bool, str]:
        """
        Check if a position should exit due to time limit.

        Args:
            opened_at: When position was opened
            strategy: 'scalp' or 'swing'

        Returns:
            Tuple of (should_sell, reason)
        """
        settings = get_settings()
        now = datetime.now(timezone.utc)

        if strategy in ("scalp", "whale"):
            max_minutes = settings.trading.scalp.max_hold_minutes
            held_minutes = (now - opened_at).total_seconds() / 60
            if held_minutes >= max_minutes:
                return True, f"Max hold time reached: {held_minutes:.0f} minutes"
        else:
            max_hours = settings.trading.swing.max_hold_hours
            held_hours = (now - opened_at).total_seconds() / 3600
            if held_hours >= max_hours:
                return True, f"Max hold time reached: {held_hours:.1f} hours"

        return False, ""

    def generate_whale_signal(
        self,
        token_symbol: str,
        token_address: str,
        sol_amount: float,
        wallet_address: str,
        wallet_alias: Optional[str] = None,
        wallet_win_rate: float = 0.0,
        wallet_total_pnl: float = 0.0,
        wallet_total_trades: int = 0,
        wallet_avg_win_multiplier: float = 1.0,
        price: Optional[float] = None,
        liquidity_usd: Optional[float] = None,
        volume_24h_usd: Optional[float] = None,
        price_change_24h: Optional[float] = None,
        convergence_wallet_count: int = 0,
        convergence_total_sol: float = 0.0,
        buy_ratio: Optional[float] = None,
        token_age_seconds: Optional[float] = None,
        dev_sold: bool = False,
        is_graduation: bool = False,
        sentiment: Optional[SentimentResult] = None,
        trend: Optional[TrendResult] = None,
    ) -> TradingSignal:
        """
        Generate a trading signal based on a whale/large wallet buy.

        Signal weight distribution (100 points total):
          - Wallet quality / win rate:    25 pts  (25%)
          - Multi-wallet convergence:     20 pts  (20%)
          - Liquidity depth:              15 pts  (15%)
          - Buy size:                     15 pts  (15%)
          - Token flow (buy/sell ratio):  10 pts  (10%)
          - Volume / momentum:            10 pts  (10%)
          - Social sentiment:              5 pts   (5%)

        Hard filters (instant reject):
          - Dev wallet has sold
          - Wallet win rate below minimum

        Args:
            token_symbol: Token symbol
            token_address: Token contract address
            sol_amount: Size of the whale buy in SOL
            wallet_address: Whale wallet address
            wallet_alias: Friendly name for the wallet
            wallet_win_rate: Wallet's historical win rate (0-1)
            wallet_total_pnl: Wallet's total P&L in SOL
            wallet_total_trades: Number of trades the wallet has made
            wallet_avg_win_multiplier: Average ROI multiplier on wins
            price: Current token price
            liquidity_usd: Token liquidity in USD (from DexScreener)
            volume_24h_usd: 24h trading volume in USD
            price_change_24h: 24h price change percentage
            convergence_wallet_count: Number of tracked wallets buying this token
            convergence_total_sol: Total SOL across converging wallets
            buy_ratio: Buy/sell pressure ratio (0-1, >0.5 = buy pressure)
            token_age_seconds: How old the token is
            dev_sold: Whether the dev/creator wallet has sold
            is_graduation: Whether this is a PumpFun graduation snipe
            sentiment: Optional social sentiment (minor ~5% weight)
            trend: Optional social trend data

        Returns:
            TradingSignal
        """
        settings = get_settings()
        whale_cfg = settings.trading.whale
        reasons = []
        strength = 0.0

        wallet_label = wallet_alias or f"{wallet_address[:8]}..."

        # === HARD FILTERS (instant reject) ===
        if dev_sold:
            reasons.append("REJECTED: Dev wallet has sold (rug risk)")
            return TradingSignal(
                token_symbol=token_symbol,
                signal_type=SignalType.HOLD,
                strategy="whale",
                strength=0.0,
                sentiment_score=sentiment.score if sentiment else 0.0,
                volume_score=sol_amount,
                reasons=reasons,
                price=price,
                token_address=token_address,
            )

        # === WALLET QUALITY (up to 25 points) ===
        wallet_pts = 0.0
        if wallet_win_rate >= 0.8:
            reasons.append(f"Elite wallet {wallet_label} (win rate: {wallet_win_rate:.0%})")
            wallet_pts = 25
        elif wallet_win_rate >= 0.7:
            reasons.append(f"Strong wallet {wallet_label} (win rate: {wallet_win_rate:.0%})")
            wallet_pts = 20
        elif wallet_win_rate >= 0.6:
            reasons.append(f"Good wallet {wallet_label} (win rate: {wallet_win_rate:.0%})")
            wallet_pts = 15
        elif wallet_win_rate >= whale_cfg.min_signal_win_rate:
            reasons.append(f"Tracked wallet {wallet_label} (win rate: {wallet_win_rate:.0%})")
            wallet_pts = 8

        # Win multiplier bonus: repeat winners with big avg wins score higher
        if wallet_avg_win_multiplier >= 3.0:
            reasons.append(f"High avg win: {wallet_avg_win_multiplier:.1f}x")
            wallet_pts = min(25, wallet_pts + 5)
        elif wallet_avg_win_multiplier >= 2.0:
            wallet_pts = min(25, wallet_pts + 3)

        strength += wallet_pts

        # === MULTI-WALLET CONVERGENCE (up to 20 points) ===
        if convergence_wallet_count >= 3:
            reasons.append(f"Strong convergence: {convergence_wallet_count} whales, {convergence_total_sol:.1f} SOL")
            strength += 20
        elif convergence_wallet_count >= 2:
            reasons.append(f"Convergence: {convergence_wallet_count} whales, {convergence_total_sol:.1f} SOL")
            strength += 14

        # === LIQUIDITY DEPTH (up to 15 points) ===
        if liquidity_usd is not None:
            if liquidity_usd >= 100_000:
                reasons.append(f"Deep liquidity: ${liquidity_usd:,.0f}")
                strength += 15
            elif liquidity_usd >= 50_000:
                reasons.append(f"Good liquidity: ${liquidity_usd:,.0f}")
                strength += 12
            elif liquidity_usd >= 10_000:
                reasons.append(f"Moderate liquidity: ${liquidity_usd:,.0f}")
                strength += 8
            elif liquidity_usd >= 1_000:
                reasons.append(f"Low liquidity: ${liquidity_usd:,.0f}")
                strength += 3
            else:
                reasons.append(f"Very low liquidity: ${liquidity_usd:,.0f} (risky)")
        else:
            reasons.append("Liquidity unknown")

        # === BUY SIZE (up to 15 points) ===
        size_ratio = sol_amount / whale_cfg.large_buy_threshold_sol
        if size_ratio >= 10.0:
            reasons.append(f"Massive buy: {sol_amount:.2f} SOL ({size_ratio:.0f}x threshold)")
            strength += 15
        elif size_ratio >= 5.0:
            reasons.append(f"Very large buy: {sol_amount:.2f} SOL ({size_ratio:.1f}x threshold)")
            strength += 12
        elif size_ratio >= 2.0:
            reasons.append(f"Large buy: {sol_amount:.2f} SOL ({size_ratio:.1f}x threshold)")
            strength += 9
        elif size_ratio >= 1.0:
            reasons.append(f"Notable buy: {sol_amount:.2f} SOL")
            strength += 5

        # === TOKEN FLOW — buy/sell pressure (up to 10 points) ===
        if buy_ratio is not None:
            if buy_ratio >= 0.8:
                reasons.append(f"Heavy buy pressure: {buy_ratio:.0%} buys")
                strength += 10
            elif buy_ratio >= 0.65:
                reasons.append(f"Buy pressure: {buy_ratio:.0%} buys")
                strength += 7
            elif buy_ratio >= 0.5:
                strength += 3
            elif buy_ratio < 0.35:
                reasons.append(f"Sell pressure: {buy_ratio:.0%} buys (caution)")
                # No points — sell pressure is a warning

        # === VOLUME / MOMENTUM (up to 10 points) ===
        if volume_24h_usd is not None:
            if volume_24h_usd >= 500_000:
                reasons.append(f"High volume: ${volume_24h_usd:,.0f} 24h")
                strength += 6
            elif volume_24h_usd >= 100_000:
                reasons.append(f"Good volume: ${volume_24h_usd:,.0f} 24h")
                strength += 4
            elif volume_24h_usd >= 10_000:
                strength += 2

        if price_change_24h is not None:
            if 0 < price_change_24h <= 50:
                reasons.append(f"Positive momentum: +{price_change_24h:.1f}% 24h")
                strength += 4
            elif price_change_24h > 50:
                reasons.append(f"Already pumped: +{price_change_24h:.1f}% 24h (caution)")
                strength += 1
            elif price_change_24h < -30:
                reasons.append(f"Dumping: {price_change_24h:.1f}% 24h (risky)")

        # === SOCIAL SENTIMENT (up to 5 points — minor confirmation) ===
        if sentiment and sentiment.score > 0.3:
            reasons.append(f"Sentiment +ve: {sentiment.score:.2f}")
            strength += min(4, 4 * sentiment.score)

        if trend and trend.is_spiking:
            reasons.append(f"Social spike: {trend.spike_multiplier:.1f}x")
            strength += min(1, trend.spike_multiplier * 0.5)

        # === BONUS: Graduation snipe ===
        if is_graduation:
            reasons.append("Graduation snipe (PumpFun -> Raydium)")
            strength += 8  # Bonus above the 100-pt scale

        # === BONUS: Very young token with whale interest ===
        if token_age_seconds is not None and token_age_seconds < 300:
            reasons.append(f"Very new token ({token_age_seconds:.0f}s old)")
            strength += 3  # Early entry bonus

        # === DECISION ===
        min_strength = settings.trading.risk.min_signal_strength
        min_win_rate_met = wallet_win_rate >= whale_cfg.min_signal_win_rate
        min_size_met = sol_amount >= whale_cfg.large_buy_threshold_sol
        has_convergence = convergence_wallet_count >= whale_cfg.convergence_min_wallets

        # --- High-conviction single whale bypass ---
        # Elite wallet + large buy can trade without convergence at a lower threshold
        high_conviction = (
            wallet_win_rate >= 0.75
            and sol_amount >= 2.0
            and strength >= 35
        )
        if high_conviction and not has_convergence:
            reasons.append(f"High-conviction single whale (WR={wallet_win_rate:.0%}, {sol_amount:.1f} SOL)")

        # --- Graduation bypass ---
        # Graduation signals don't need convergence — the migration event is the signal
        graduation_bypass = is_graduation and strength >= 30

        # BUY if: (standard path) OR (high-conviction whale) OR (graduation)
        # Standard path: win rate + size + score threshold (convergence is a booster, not a gate)
        if (min_win_rate_met and min_size_met and strength >= min_strength) or high_conviction or graduation_bypass:
            signal_type = SignalType.BUY
        else:
            signal_type = SignalType.HOLD
            if not min_win_rate_met:
                reasons.append(f"Wallet win rate below threshold ({whale_cfg.min_signal_win_rate:.0%})")
            if not min_size_met:
                reasons.append(f"Buy below size threshold ({whale_cfg.large_buy_threshold_sol} SOL)")
            if strength < min_strength:
                reasons.append(f"Signal strength {strength:.0f} below threshold ({min_strength:.0f})")

        return TradingSignal(
            token_symbol=token_symbol,
            signal_type=signal_type,
            strategy="whale",
            strength=min(100, round(strength, 1)),
            sentiment_score=sentiment.score if sentiment else 0.0,
            volume_score=sol_amount,
            reasons=reasons,
            price=price,
            token_address=token_address,
        )

    def generate_momentum_signal(
        self,
        token_symbol: str,
        token_address: str,
        unique_buyers: int,
        buy_volume_sol: float,
        total_volume_sol: float,
        buy_ratio: float,
        dev_sold: bool = False,
        token_age_seconds: Optional[float] = None,
        price_trajectory: Optional[dict] = None,
        pump_multiple: Optional[float] = None,
        min_threshold: float = 50.0,
    ) -> TradingSignal:
        """
        Generate a signal based on volume/momentum across many wallets.

        This is independent of whale tracking — it detects tokens with organic
        demand surges from many distinct buyers.

        Data-driven scoring (100-point scale, tuned from 12h live data):
        - Unique buyers:       up to 25 pts  (sweet spot: 15-49)
        - Buy volume:          up to 25 pts  (sweet spot: 10-50 SOL)
        - Buy ratio:           up to 20 pts  (75-90% is healthiest)
        - Volume velocity:     up to 15 pts  (buyers + volume together)
        - Token maturity:      up to 15 pts  (60-600s is ideal, <30s penalized)
        - Price trajectory:    -15 to +5 pts (falling = penalty, rising = bonus)

        Anti-rug filters:
        - Dev sold = instant reject
        - Token < 30s old with >20 SOL volume = reject (wash trading)
        - Token < 60s old with >40 SOL volume = reject (wash trading)
        - Price crashed >30% from peak = reject (dump in progress)
        """
        reasons = []
        strength = 0.0

        _reject = lambda: TradingSignal(
            token_symbol=token_symbol,
            signal_type=SignalType.HOLD,
            strategy="momentum",
            strength=0.0,
            sentiment_score=0.0,
            volume_score=buy_volume_sol,
            reasons=reasons,
            token_address=token_address,
        )

        # Hard filter: dev sold
        if dev_sold:
            reasons.append("REJECTED: Dev wallet has sold (rug risk)")
            return _reject()

        # Hard filter: wash trading detection (widened thresholds from v5)
        if token_age_seconds is not None:
            if token_age_seconds < 30 and buy_volume_sol > 20:
                reasons.append(
                    f"REJECTED: Suspected wash trading ({buy_volume_sol:.0f} SOL volume "
                    f"on {token_age_seconds:.0f}s old token)"
                )
                return _reject()
            if token_age_seconds < 60 and buy_volume_sol > 40:
                reasons.append(
                    f"REJECTED: Suspected wash trading ({buy_volume_sol:.0f} SOL volume "
                    f"on {token_age_seconds:.0f}s old token)"
                )
                return _reject()

        # Hard filter: price already crashing from peak (dump in progress)
        if price_trajectory is not None and price_trajectory["drop_from_peak_pct"] >= 30:
            reasons.append(
                f"REJECTED: Price crashed {price_trajectory['drop_from_peak_pct']:.0f}% "
                f"from peak (dump in progress)"
            )
            return _reject()

        # Hard filter: token already pumped too much (easy gains gone)
        if pump_multiple is not None and pump_multiple >= 10.0:
            reasons.append(
                f"REJECTED: Token already pumped {pump_multiple:.0f}x from creation (too late)"
            )
            return _reject()

        # === UNIQUE BUYERS (up to 25 pts) ===
        # Sweet spot: 15-49 buyers (100% win rate in backtest)
        # 50+ is too late (crowded, opportunity fading) — reduced from 18 to 12 pts
        if 15 <= unique_buyers < 50:
            reasons.append(f"Strong crowd interest: {unique_buyers} unique buyers")
            strength += 25
        elif unique_buyers >= 50:
            reasons.append(f"Very crowded: {unique_buyers} unique buyers (late entry risk)")
            strength += 12
        elif unique_buyers >= 12:
            reasons.append(f"Good crowd interest: {unique_buyers} unique buyers")
            strength += 14
        elif unique_buyers >= 8:
            reasons.append(f"Emerging interest: {unique_buyers} unique buyers")
            strength += 6

        # === BUY VOLUME (up to 25 pts) ===
        # Sweet spot: 10-50 SOL (83% win rate)
        # >50 SOL on new tokens is suspicious (wash trading signal)
        if 10.0 <= buy_volume_sol <= 50.0:
            if buy_volume_sol >= 20.0:
                reasons.append(f"High buy volume: {buy_volume_sol:.1f} SOL")
                strength += 25
            else:
                reasons.append(f"Good buy volume: {buy_volume_sol:.1f} SOL")
                strength += 20
        elif buy_volume_sol > 50.0:
            # Suspiciously high — could be wash trading
            if token_age_seconds is not None and token_age_seconds < 120:
                reasons.append(f"Suspicious volume: {buy_volume_sol:.1f} SOL on young token (wash risk)")
                strength += 8
            else:
                reasons.append(f"Very high volume: {buy_volume_sol:.1f} SOL")
                strength += 18
        elif buy_volume_sol >= 8.0:
            reasons.append(f"Moderate buy volume: {buy_volume_sol:.1f} SOL")
            strength += 14

        # === BUY RATIO (up to 20 pts) ===
        # Data shows 75-90% is the healthiest range
        # 100% buy ratio can indicate wash trading (no organic selling)
        if 0.80 <= buy_ratio < 0.95:
            reasons.append(f"Heavy buy pressure: {buy_ratio:.0%}")
            strength += 20
        elif buy_ratio >= 0.95:
            reasons.append(f"Near-total buy pressure: {buy_ratio:.0%} (possible wash)")
            strength += 14
        elif buy_ratio >= 0.75:
            reasons.append(f"Good buy pressure: {buy_ratio:.0%}")
            strength += 12
        elif buy_ratio >= 0.70:
            reasons.append(f"Moderate buy pressure: {buy_ratio:.0%}")
            strength += 8

        # === SELL PRESSURE PENALTY (up to -5 pts) ===
        sell_volume_sol = total_volume_sol - buy_volume_sol
        if sell_volume_sol > 5.0 and buy_ratio < 0.80:
            reasons.append(f"Notable sell pressure: {sell_volume_sol:.1f} SOL sells")
            strength -= 5

        # === VOLUME VELOCITY — many buys in short time (up to 15 pts) ===
        if unique_buyers >= 15 and buy_volume_sol >= 10.0:
            reasons.append("High velocity: many buyers + volume in short window")
            strength += 15
        elif unique_buyers >= 12 and buy_volume_sol >= 8.0:
            strength += 10
        elif unique_buyers >= 10:
            strength += 5

        # === TOKEN MATURITY (up to 15 pts) ===
        # Data-driven: 300-600s old tokens have 86% win rate, <30s have 25%
        if token_age_seconds is not None:
            if token_age_seconds < 30:
                # Very new = high rug risk. Penalize instead of reward.
                reasons.append(f"Very new token ({token_age_seconds:.0f}s old) — high rug risk")
                strength -= 10
            elif token_age_seconds < 60:
                reasons.append(f"Brand new token ({token_age_seconds:.0f}s old) — caution")
                strength -= 5  # Penalize — rug risk nearly as high as <30s
            elif 60 <= token_age_seconds < 300:
                reasons.append(f"Young token ({token_age_seconds:.0f}s old)")
                strength += 10
            elif 300 <= token_age_seconds < 600:
                reasons.append(f"Proven token ({token_age_seconds:.0f}s old, survived 5min)")
                strength += 15
            elif token_age_seconds < 1800:
                reasons.append(f"Established token ({token_age_seconds:.0f}s old)")
                strength += 8

        # === PRICE TRAJECTORY (penalty up to -15 pts, bonus up to +5 pts) ===
        if price_trajectory is not None:
            drop_pct = price_trajectory["drop_from_peak_pct"]
            trend = price_trajectory["price_trend"]
            if drop_pct >= 15:
                reasons.append(f"Price falling: -{drop_pct:.0f}% from peak (caution)")
                strength -= 15
            elif drop_pct >= 5:
                reasons.append(f"Price softening: -{drop_pct:.0f}% from peak")
                strength -= 8
            elif trend == "rising":
                reasons.append("Price still rising from recent trades")
                strength += 5

        # === PUMP MULTIPLE PENALTY (up to -10 pts) ===
        if pump_multiple is not None:
            if pump_multiple >= 5.0:
                reasons.append(f"Token already pumped {pump_multiple:.1f}x from creation (late entry)")
                strength -= 10
            elif pump_multiple >= 3.0:
                reasons.append(f"Token pumped {pump_multiple:.1f}x from creation")
                strength -= 5

        # === ALREADY PUMPED PENALTY (up to -10 pts) ===
        if token_age_seconds is not None and token_age_seconds > 0:
            volume_per_minute = buy_volume_sol / (token_age_seconds / 60)
            if volume_per_minute > 20.0 and token_age_seconds > 120:
                reasons.append(f"High volume velocity ({volume_per_minute:.0f} SOL/min) on older token — may be too late")
                strength -= 10
            elif volume_per_minute > 50.0:
                reasons.append(f"Extreme volume velocity ({volume_per_minute:.0f} SOL/min) — suspicious")
                strength -= 8

        # === DECISION ===
        if strength >= min_threshold:
            signal_type = SignalType.BUY
        else:
            signal_type = SignalType.HOLD
            reasons.append(f"Momentum score {strength:.0f} below threshold ({min_threshold:.0f})")

        return TradingSignal(
            token_symbol=token_symbol,
            signal_type=signal_type,
            strategy="momentum",
            strength=min(100, round(strength, 1)),
            sentiment_score=0.0,
            volume_score=buy_volume_sol,
            reasons=reasons,
            token_address=token_address,
        )

    def generate_exit_signal(
        self,
        token_symbol: str,
        entry_price: float,
        current_price: float,
        opened_at: datetime,
        strategy: str,
        current_sentiment: Optional[SentimentResult] = None,
    ) -> Optional[TradingSignal]:
        """
        Generate an exit signal for an existing position.

        Args:
            token_symbol: Token symbol
            entry_price: Position entry price
            current_price: Current market price
            opened_at: When position was opened
            strategy: 'scalp' or 'swing'
            current_sentiment: Current sentiment (optional)

        Returns:
            TradingSignal if should exit, None otherwise
        """
        reasons = []

        # Check take profit
        tp_hit, tp_reason = self.should_take_profit(entry_price, current_price, strategy)
        if tp_hit:
            reasons.append(tp_reason)

        # Check stop loss
        sl_hit, sl_reason = self.should_stop_loss(entry_price, current_price, strategy)
        if sl_hit:
            reasons.append(sl_reason)

        # Check time limit
        time_hit, time_reason = self.should_exit_time(opened_at, strategy)
        if time_hit:
            reasons.append(time_reason)

        # Check sentiment reversal
        if current_sentiment and current_sentiment.score < -0.3:
            reasons.append(f"Sentiment reversed: {current_sentiment.score:.2f}")

        if tp_hit or sl_hit or time_hit:
            profit_percent = ((current_price - entry_price) / entry_price) * 100
            return TradingSignal(
                token_symbol=token_symbol,
                signal_type=SignalType.SELL,
                strategy=strategy,
                strength=80 if tp_hit else 60,
                sentiment_score=current_sentiment.score if current_sentiment else 0,
                volume_score=0,
                reasons=reasons,
                price=current_price,
            )

        return None

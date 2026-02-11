#!/usr/bin/env python3
"""
Backtesting module for the Crypto Sentiment Trading Bot.

Simulates trading over historical data to test strategy performance.
"""

import argparse
import asyncio
import random
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass, field
from typing import Optional
import sys
from pathlib import Path

from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from rich.progress import Progress, SpinnerColumn, TextColumn, BarColumn

sys.path.insert(0, str(Path(__file__).parent))

from config import get_settings
from analysis import SentimentAnalyzer, TrendDetector, SignalGenerator, SignalType
from collectors.base import MentionData

console = Console(force_terminal=True, legacy_windows=False)


@dataclass
class BacktestTrade:
    """Record of a backtested trade."""
    token: str
    trade_type: str  # BUY or SELL
    price: float
    amount_sol: float
    amount_tokens: float
    timestamp: datetime
    strategy: str
    reason: str = ""


@dataclass
class BacktestPosition:
    """A position during backtesting."""
    token: str
    amount_tokens: float
    entry_price: float
    entry_sol: float
    entry_time: datetime
    strategy: str
    tp_price: float
    sl_price: float
    max_hold_until: datetime


@dataclass
class BacktestResult:
    """Results from a backtest run."""
    name: str
    start_balance: float
    end_balance: float
    total_trades: int
    winning_trades: int
    losing_trades: int
    total_profit: float
    total_loss: float
    max_drawdown: float
    best_trade: float
    worst_trade: float
    trades: list = field(default_factory=list)

    @property
    def net_pnl(self) -> float:
        return self.total_profit - self.total_loss

    @property
    def net_pnl_percent(self) -> float:
        return (self.net_pnl / self.start_balance) * 100 if self.start_balance > 0 else 0

    @property
    def win_rate(self) -> float:
        total = self.winning_trades + self.losing_trades
        return (self.winning_trades / total * 100) if total > 0 else 0


class MarketSimulator:
    """Simulates token price movements."""

    def __init__(self, volatility: float = 0.15):
        self.volatility = volatility
        self.prices: dict[str, float] = {}
        self.price_history: dict[str, list[tuple[datetime, float]]] = {}

    def get_initial_price(self, token: str) -> float:
        """Generate a random initial price for a token."""
        if token not in self.prices:
            # Random price between 0.0000001 and 0.001 SOL (typical memecoin range)
            self.prices[token] = random.uniform(0.0000001, 0.001)
            self.price_history[token] = []
        return self.prices[token]

    def simulate_price_movement(self, token: str, sentiment: float, hours: float = 1) -> float:
        """
        Simulate price movement based on sentiment and randomness.

        Args:
            token: Token symbol
            sentiment: Sentiment score (-1 to 1)
            hours: Hours of movement to simulate

        Returns:
            New price
        """
        if token not in self.prices:
            self.get_initial_price(token)

        current_price = self.prices[token]

        # Base random movement
        random_factor = random.gauss(0, self.volatility * (hours ** 0.5))

        # Sentiment influence (sentiment affects drift)
        sentiment_drift = sentiment * 0.05 * hours

        # Memecoin chaos factor (occasional big moves)
        if random.random() < 0.05:  # 5% chance of big move
            chaos = random.choice([-1, 1]) * random.uniform(0.2, 0.5)
        else:
            chaos = 0

        # Calculate new price
        change = random_factor + sentiment_drift + chaos
        new_price = current_price * (1 + change)

        # Ensure price doesn't go negative
        new_price = max(new_price, 0.00000001)

        self.prices[token] = new_price
        return new_price

    def get_price(self, token: str) -> float:
        """Get current price for a token."""
        if token not in self.prices:
            return self.get_initial_price(token)
        return self.prices[token]


class SyntheticDataGenerator:
    """Generates synthetic Reddit-like data for backtesting."""

    # Common memecoin tokens to simulate
    TOKENS = ["BONK", "WIF", "POPCAT", "MEW", "BOME", "SLERF", "MICHI", "GIGA",
              "PONKE", "MYRO", "SAMO", "COPE", "FOXY", "SHARK", "DUST"]

    # Sentiment templates
    BULLISH_TEMPLATES = [
        "Just aped into ${token}, this is going to moon! 🚀",
        "${token} looking bullish, great entry point here",
        "Diamond hands on ${token}, not selling until 100x",
        "Everyone sleeping on ${token}, this is a gem 💎",
        "${token} community is amazing, LFG!",
        "Bought more ${token} on this dip, easy money",
        "${token} chart looking ready for a breakout",
    ]

    BEARISH_TEMPLATES = [
        "${token} looks like a rugpull, be careful",
        "Sold all my ${token}, this is going to zero",
        "${token} devs are dumping, get out now",
        "Warning: ${token} is a scam, avoid!",
        "${token} is dead, move on to the next play",
    ]

    NEUTRAL_TEMPLATES = [
        "What do you guys think about ${token}?",
        "Anyone holding ${token} here?",
        "${token} price action is interesting",
        "Watching ${token} closely",
    ]

    def generate_mentions(
        self,
        start_time: datetime,
        end_time: datetime,
        mentions_per_hour: int = 20,
    ) -> list[MentionData]:
        """
        Generate synthetic mentions for backtesting.

        Args:
            start_time: Start of simulation period
            end_time: End of simulation period
            mentions_per_hour: Average mentions per hour

        Returns:
            List of synthetic MentionData
        """
        mentions = []
        current_time = start_time

        while current_time < end_time:
            # Generate mentions for this hour
            num_mentions = random.randint(
                int(mentions_per_hour * 0.5),
                int(mentions_per_hour * 1.5)
            )

            for _ in range(num_mentions):
                # Random token
                token = random.choice(self.TOKENS)

                # Random sentiment (slightly biased toward positive in crypto)
                sentiment_roll = random.random()
                if sentiment_roll < 0.5:  # 50% bullish
                    template = random.choice(self.BULLISH_TEMPLATES)
                    base_upvotes = random.randint(10, 500)
                elif sentiment_roll < 0.75:  # 25% neutral
                    template = random.choice(self.NEUTRAL_TEMPLATES)
                    base_upvotes = random.randint(5, 100)
                else:  # 25% bearish
                    template = random.choice(self.BEARISH_TEMPLATES)
                    base_upvotes = random.randint(5, 200)

                content = template.replace("${token}", token)

                # Random time within the hour
                mention_time = current_time + timedelta(
                    minutes=random.randint(0, 59),
                    seconds=random.randint(0, 59)
                )

                mention = MentionData(
                    platform="reddit",
                    token_symbol=token,
                    content=content,
                    author=f"user_{random.randint(1000, 9999)}",
                    url=f"https://reddit.com/r/memecoin/comments/{random.randint(100000, 999999)}",
                    upvotes=base_upvotes,
                    comments=random.randint(0, base_upvotes // 2),
                    created_at=mention_time,
                    metadata={"synthetic": True}
                )
                mentions.append(mention)

            current_time += timedelta(hours=1)

        # Sort by time
        mentions.sort(key=lambda m: m.created_at)
        return mentions


class Backtester:
    """Main backtesting engine."""

    def __init__(
        self,
        name: str = "default",
        initial_balance: float = 1.0,
        config_overrides: Optional[dict] = None,
    ):
        self.name = name
        self.initial_balance = initial_balance
        self.balance = initial_balance
        self.config_overrides = config_overrides or {}

        # Load settings with overrides
        self.settings = get_settings()
        self._apply_overrides()

        # Initialize components
        self.sentiment_analyzer = SentimentAnalyzer()
        self.trend_detector = TrendDetector(
            velocity_window_minutes=self.settings.trending.velocity_window_minutes,
            spike_multiplier=self.config_overrides.get('spike_multiplier', self.settings.trending.spike_multiplier),
            min_mentions=self.config_overrides.get('min_mentions', self.settings.trending.min_mentions),
        )
        self.signal_generator = SignalGenerator()
        self.market = MarketSimulator()

        # Override signal generator thresholds if specified
        if 'scalp_sentiment_threshold' in self.config_overrides:
            self.signal_generator.scalp_sentiment_threshold = self.config_overrides['scalp_sentiment_threshold']
        if 'scalp_volume_spike' in self.config_overrides:
            self.signal_generator.scalp_volume_spike = self.config_overrides['scalp_volume_spike']
        if 'swing_sentiment_threshold' in self.config_overrides:
            self.signal_generator.swing_sentiment_threshold = self.config_overrides['swing_sentiment_threshold']

        # State
        self.positions: dict[str, BacktestPosition] = {}
        self.trades: list[BacktestTrade] = []
        self.max_positions = self.config_overrides.get('max_positions', 3)
        self.position_size = self.config_overrides.get('position_size', 0.1)

        # Metrics
        self.peak_balance = initial_balance
        self.max_drawdown = 0.0

    def _apply_overrides(self):
        """Apply configuration overrides."""
        # Overrides are applied directly to components
        pass

    def _check_exits(self, current_time: datetime, token_sentiments: dict[str, float]):
        """Check positions for exit conditions."""
        positions_to_close = []

        for token, position in self.positions.items():
            current_price = self.market.get_price(token)

            # Check take profit
            if current_price >= position.tp_price:
                positions_to_close.append((token, "take_profit", current_price))
                continue

            # Check stop loss
            if current_price <= position.sl_price:
                positions_to_close.append((token, "stop_loss", current_price))
                continue

            # Check max hold time
            if current_time >= position.max_hold_until:
                positions_to_close.append((token, "max_hold_time", current_price))
                continue

        # Close positions
        for token, reason, price in positions_to_close:
            self._close_position(token, price, current_time, reason)

    def _close_position(self, token: str, price: float, timestamp: datetime, reason: str):
        """Close a position."""
        if token not in self.positions:
            return

        position = self.positions[token]

        # Calculate proceeds
        proceeds = position.amount_tokens * price
        fee = proceeds * 0.003  # 0.3% fee
        net_proceeds = proceeds - fee

        # Update balance
        self.balance += net_proceeds

        # Calculate P&L
        pnl = net_proceeds - position.entry_sol

        # Record trade
        trade = BacktestTrade(
            token=token,
            trade_type="SELL",
            price=price,
            amount_sol=net_proceeds,
            amount_tokens=position.amount_tokens,
            timestamp=timestamp,
            strategy=position.strategy,
            reason=reason,
        )
        self.trades.append(trade)

        # Remove position
        del self.positions[token]

        # Update drawdown tracking
        if self.balance > self.peak_balance:
            self.peak_balance = self.balance
        else:
            drawdown = (self.peak_balance - self.balance) / self.peak_balance
            self.max_drawdown = max(self.max_drawdown, drawdown)

    def _open_position(
        self,
        token: str,
        price: float,
        timestamp: datetime,
        strategy: str,
        sentiment: float,
    ) -> bool:
        """Open a new position."""
        # Check if we can open
        if len(self.positions) >= self.max_positions:
            return False
        if token in self.positions:
            return False
        if self.balance < self.position_size:
            return False

        # Calculate position
        amount_sol = self.position_size
        fee = amount_sol * 0.003
        effective_sol = amount_sol - fee
        tokens = effective_sol / price

        # Calculate TP/SL
        if strategy == "scalp":
            tp_pct = self.settings.trading.scalp.take_profit_percent / 100
            sl_pct = self.settings.trading.scalp.stop_loss_percent / 100
            max_hold = timedelta(minutes=self.settings.trading.scalp.max_hold_minutes)
        else:
            tp_pct = self.settings.trading.swing.take_profit_percent / 100
            sl_pct = self.settings.trading.swing.stop_loss_percent / 100
            max_hold = timedelta(hours=self.settings.trading.swing.max_hold_hours)

        # Create position
        position = BacktestPosition(
            token=token,
            amount_tokens=tokens,
            entry_price=price,
            entry_sol=amount_sol,
            entry_time=timestamp,
            strategy=strategy,
            tp_price=price * (1 + tp_pct),
            sl_price=price * (1 - sl_pct),
            max_hold_until=timestamp + max_hold,
        )

        # Update state
        self.balance -= amount_sol
        self.positions[token] = position

        # Record trade
        trade = BacktestTrade(
            token=token,
            trade_type="BUY",
            price=price,
            amount_sol=amount_sol,
            amount_tokens=tokens,
            timestamp=timestamp,
            strategy=strategy,
            reason=f"sentiment={sentiment:.2f}",
        )
        self.trades.append(trade)

        return True

    def run(
        self,
        mentions: list[MentionData],
        progress_callback=None,
    ) -> BacktestResult:
        """
        Run backtest on historical mentions.

        Args:
            mentions: List of historical mentions
            progress_callback: Optional callback for progress updates

        Returns:
            BacktestResult with performance metrics
        """
        if not mentions:
            return self._create_result()

        # Group mentions by hour
        mentions_by_hour: dict[datetime, list[MentionData]] = {}
        for mention in mentions:
            hour = mention.created_at.replace(minute=0, second=0, microsecond=0)
            if hour not in mentions_by_hour:
                mentions_by_hour[hour] = []
            mentions_by_hour[hour].append(mention)

        # Process each hour
        hours = sorted(mentions_by_hour.keys())
        total_hours = len(hours)

        for i, hour in enumerate(hours):
            hour_mentions = mentions_by_hour[hour]

            # Track mentions in trend detector
            token_mentions: dict[str, list[MentionData]] = {}
            for mention in hour_mentions:
                token = mention.token_symbol
                self.trend_detector.add_mention(
                    token,
                    mention.created_at,
                    mention.upvotes,
                    mention.comments,
                )
                if token not in token_mentions:
                    token_mentions[token] = []
                token_mentions[token].append(mention)

            # Analyze each token
            token_sentiments = {}
            for token, t_mentions in token_mentions.items():
                # Sentiment analysis
                texts = [m.content for m in t_mentions]
                sentiment = self.sentiment_analyzer.analyze_multiple(texts)
                token_sentiments[token] = sentiment.score

                # Simulate price movement based on sentiment
                self.market.simulate_price_movement(token, sentiment.score, hours=1)

                # Get trend
                trend = self.trend_detector.analyze(token)

                # Generate signals
                price = self.market.get_price(token)

                # Simplified signal logic for backtesting
                # Check if sentiment meets threshold
                scalp_threshold = self.config_overrides.get('scalp_sentiment_threshold', 0.6)
                swing_threshold = self.config_overrides.get('swing_sentiment_threshold', 0.4)
                volume_spike = self.config_overrides.get('scalp_volume_spike', 3.0)

                sentiment_ok_scalp = sentiment.score >= scalp_threshold
                sentiment_ok_swing = sentiment.score >= swing_threshold
                volume_ok = trend.spike_multiplier >= volume_spike or trend.mention_count >= 3

                # Liberal: either condition triggers
                # Conservative: both conditions required
                if 'liberal' in self.name.lower():
                    if sentiment_ok_scalp or volume_ok:
                        self._open_position(token, price, hour, "scalp", sentiment.score)
                    elif sentiment_ok_swing:
                        self._open_position(token, price, hour, "swing", sentiment.score)
                else:
                    # Conservative: need both sentiment AND volume
                    if sentiment_ok_scalp and volume_ok:
                        self._open_position(token, price, hour, "scalp", sentiment.score)
                    elif sentiment_ok_swing and volume_ok:
                        self._open_position(token, price, hour, "swing", sentiment.score)

            # Check exits
            self._check_exits(hour, token_sentiments)

            # Update baseline periodically
            if i % 4 == 0:  # Every 4 hours
                for token in token_mentions.keys():
                    self.trend_detector.update_baseline(token)

            # Progress callback
            if progress_callback:
                progress_callback(i + 1, total_hours)

        # Close any remaining positions at end
        end_time = hours[-1] + timedelta(hours=1)
        for token in list(self.positions.keys()):
            price = self.market.get_price(token)
            self._close_position(token, price, end_time, "backtest_end")

        return self._create_result()

    def _create_result(self) -> BacktestResult:
        """Create result summary."""
        winning = []
        losing = []

        # Pair up buys and sells
        buy_trades = [t for t in self.trades if t.trade_type == "BUY"]
        sell_trades = [t for t in self.trades if t.trade_type == "SELL"]

        for sell in sell_trades:
            # Find matching buy
            for buy in buy_trades:
                if buy.token == sell.token and buy.timestamp < sell.timestamp:
                    pnl = sell.amount_sol - buy.amount_sol
                    if pnl > 0:
                        winning.append(pnl)
                    else:
                        losing.append(abs(pnl))
                    break

        return BacktestResult(
            name=self.name,
            start_balance=self.initial_balance,
            end_balance=self.balance,
            total_trades=len(sell_trades),
            winning_trades=len(winning),
            losing_trades=len(losing),
            total_profit=sum(winning),
            total_loss=sum(losing),
            max_drawdown=self.max_drawdown * 100,
            best_trade=max(winning) if winning else 0,
            worst_trade=max(losing) if losing else 0,
            trades=self.trades,
        )


def print_results(results: list[BacktestResult]):
    """Print backtest results comparison."""

    # Summary table
    table = Table(title="Backtest Results Comparison")
    table.add_column("Metric", style="cyan")
    for r in results:
        table.add_column(r.name, style="green")

    metrics = [
        ("Start Balance", lambda r: f"{r.start_balance:.4f} SOL"),
        ("End Balance", lambda r: f"{r.end_balance:.4f} SOL"),
        ("Net P&L", lambda r: f"{r.net_pnl:+.4f} SOL ({r.net_pnl_percent:+.1f}%)"),
        ("Total Trades", lambda r: str(r.total_trades)),
        ("Win Rate", lambda r: f"{r.win_rate:.1f}%"),
        ("Winning Trades", lambda r: str(r.winning_trades)),
        ("Losing Trades", lambda r: str(r.losing_trades)),
        ("Total Profit", lambda r: f"+{r.total_profit:.4f} SOL"),
        ("Total Loss", lambda r: f"-{r.total_loss:.4f} SOL"),
        ("Max Drawdown", lambda r: f"{r.max_drawdown:.1f}%"),
        ("Best Trade", lambda r: f"+{r.best_trade:.4f} SOL"),
        ("Worst Trade", lambda r: f"-{r.worst_trade:.4f} SOL"),
    ]

    for metric_name, metric_fn in metrics:
        row = [metric_name]
        for r in results:
            row.append(metric_fn(r))
        table.add_row(*row)

    console.print(table)


async def main():
    parser = argparse.ArgumentParser(description="Backtest the trading bot")
    parser.add_argument("--days", type=int, default=7, help="Days to simulate")
    parser.add_argument("--balance", type=float, default=1.0, help="Starting balance in SOL")
    args = parser.parse_args()

    console.print(Panel(
        f"[bold cyan]Crypto Sentiment Bot - Backtester[/bold cyan]\n\n"
        f"Simulating {args.days} days of trading\n"
        f"Starting balance: {args.balance} SOL",
        title="Backtest"
    ))

    # Generate synthetic data
    console.print("\n[yellow]Generating synthetic market data...[/yellow]")
    generator = SyntheticDataGenerator()

    end_time = datetime.now(timezone.utc)
    start_time = end_time - timedelta(days=args.days)

    mentions = generator.generate_mentions(
        start_time=start_time,
        end_time=end_time,
        mentions_per_hour=30,
    )
    console.print(f"Generated {len(mentions)} synthetic mentions\n")

    # Run conservative backtest
    console.print("[bold blue]Running CONSERVATIVE backtest...[/bold blue]")
    conservative = Backtester(
        name="Conservative",
        initial_balance=args.balance,
        config_overrides={
            'scalp_sentiment_threshold': 0.6,
            'scalp_volume_spike': 3.0,
            'swing_sentiment_threshold': 0.4,
            'spike_multiplier': 3.0,
            'min_mentions': 5,
        }
    )

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
    ) as progress:
        task = progress.add_task("Conservative", total=100)
        def update_conservative(current, total):
            progress.update(task, completed=int(current/total*100))
        result_conservative = conservative.run(mentions, update_conservative)

    # Run liberal backtest
    console.print("\n[bold magenta]Running LIBERAL backtest...[/bold magenta]")
    liberal = Backtester(
        name="Liberal",
        initial_balance=args.balance,
        config_overrides={
            'scalp_sentiment_threshold': 0.1,
            'scalp_volume_spike': 1.2,
            'swing_sentiment_threshold': 0.05,
            'spike_multiplier': 1.2,
            'min_mentions': 2,
        }
    )

    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        TextColumn("[progress.percentage]{task.percentage:>3.0f}%"),
    ) as progress:
        task = progress.add_task("Liberal", total=100)
        def update_liberal(current, total):
            progress.update(task, completed=int(current/total*100))
        result_liberal = liberal.run(mentions, update_liberal)

    # Print results
    console.print("\n")
    print_results([result_conservative, result_liberal])

    # Winner
    console.print("\n")
    if result_conservative.net_pnl > result_liberal.net_pnl:
        winner = "Conservative"
        diff = result_conservative.net_pnl - result_liberal.net_pnl
    else:
        winner = "Liberal"
        diff = result_liberal.net_pnl - result_conservative.net_pnl

    console.print(Panel(
        f"[bold green]Winner: {winner}[/bold green]\n"
        f"Outperformed by: {diff:.4f} SOL",
        title="Result"
    ))

    console.print("\n[dim]Note: Results are based on synthetic data with simulated price movements.[/dim]")
    console.print("[dim]Real market conditions may produce very different results.[/dim]")


if __name__ == "__main__":
    asyncio.run(main())

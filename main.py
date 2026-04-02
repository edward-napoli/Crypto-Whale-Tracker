#!/usr/bin/env python3
"""
Crypto Whale Tracker Trading Bot - Main Entry Point

A trading bot that monitors large/profitable Solana wallets on-chain
and generates trading signals based on whale activity, with sentiment
analysis as a secondary confirmation metric.

Usage:
    python main.py              # Run the bot
    python main.py --paper      # Run in paper trading mode (default)
    python main.py --status     # Show current status
    python main.py --reset      # Reset paper trading state
"""

import argparse
import asyncio
import signal
import sys
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from rich.console import Console
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

# Add project root to path
sys.path.insert(0, str(Path(__file__).parent))

from config import get_settings, reload_settings
from utils.logger import setup_logger, get_logger, BotLogger
from storage.database import init_database, get_database
from collectors import RedditCollector, MentionData
from analysis import SentimentAnalyzer, TrendDetector, SignalGenerator, SignalType
from trading import PaperTrader, PumpFunClient
from core.event_bus import EventBus, EventType, Event, init_event_bus
from onchain import (
    SolanaWebSocket,
    TransactionParser,
    WhaleTracker,
    NewTokenDetector,
    GraduationInfo,
    MarketMetrics,
    PumpFunEvent,
    PumpFunEventType,
    RaydiumSwapEvent,
    PumpPortalWebSocket,
)
from onchain.new_token_detector import NewTokenInfo

console = Console(force_terminal=True, legacy_windows=False)


class WhaleTrackerBot:
    """
    Main bot orchestrator that coordinates all components.

    Primary strategy: Monitor large/profitable wallets on-chain and
    generate signals from their trades.

    Secondary: Use social sentiment as a confirmation metric.

    Flow:
    1. Stream on-chain transactions via WebSocket
    2. Parse PumpFun/Raydium trades, feed to whale tracker
    3. Generate signals when tracked whales buy tokens
    4. Optionally confirm with social sentiment
    5. Execute trades (paper or live)
    6. Monitor positions for exit
    """

    def __init__(self, mode: str = "paper"):
        """
        Initialize the bot.

        Args:
            mode: Trading mode ('paper' or 'live')
        """
        self.settings = get_settings()
        self.mode = mode
        self.running = False

        # Set up logging
        self.logger = BotLogger("crypto_bot")
        setup_logger(
            "crypto_bot",
            level=self.settings.logging.level,
            file_path=self.settings.logging.file_path if self.settings.logging.file_enabled else None,
            max_file_size_mb=self.settings.logging.max_file_size_mb,
            backup_count=self.settings.logging.backup_count,
        )

        # Initialize database
        self.db = init_database(
            db_path=self.settings.database.path,
            echo=self.settings.database.echo,
        )

        # Initialize event bus
        self.event_bus = init_event_bus(max_event_age_ms=2000.0)

        # Initialize core components
        self.pumpfun = PumpFunClient()
        self.signal_generator = SignalGenerator()

        # --- On-chain components (primary signal source) ---
        whale_cfg = self.settings.trading.whale
        self.tx_parser = TransactionParser(
            large_buy_threshold_sol=whale_cfg.large_buy_threshold_sol,
        )
        self.whale_tracker = WhaleTracker(
            event_bus=self.event_bus,
            db=self.db,
            initial_wallets=whale_cfg.initial_wallets if whale_cfg.initial_wallets else None,
            auto_discover=whale_cfg.auto_discover,
            min_win_rate=whale_cfg.min_win_rate,
            min_trades_for_score=whale_cfg.min_trades_for_score,
            discovery_profit_threshold=whale_cfg.discovery_profit_threshold,
        )
        self.new_token_detector = NewTokenDetector(event_bus=self.event_bus)
        self.market_metrics = MarketMetrics(
            flow_window_s=whale_cfg.flow_window_s,
            convergence_window_s=whale_cfg.convergence_window_s,
            convergence_min_wallets=whale_cfg.convergence_min_wallets,
            cluster_cooccurrence_window_s=whale_cfg.cluster_cooccurrence_window_s,
            cluster_min_cooccurrences=whale_cfg.cluster_min_cooccurrences,
        )
        self.solana_ws = SolanaWebSocket(
            ws_url=whale_cfg.ws_url,
            commitment=self.settings.solana.commitment,
        )

        # PumpPortal WebSocket (primary PumpFun data source)
        self.pumpportal_ws: Optional[PumpPortalWebSocket] = None
        if whale_cfg.pumpportal_enabled:
            self.pumpportal_ws = PumpPortalWebSocket(
                ws_url=whale_cfg.pumpportal_url,
            )
        self._pumpportal_connected = False

        # Queue for whale buy signals detected between cycles
        self._pending_whale_signals: list[dict] = []
        # Queue for graduation snipe signals
        self._pending_graduation_signals: list[dict] = []
        # Delay queue: token_address -> (signal, queued_timestamp, convergence_wallets)
        # Signals wait here for entry_delay_seconds before execution
        self._delayed_signals: dict[str, tuple] = {}

        # --- Sentiment components (secondary/confirmation) ---
        self.reddit = RedditCollector() if self.settings.reddit.enabled else None
        self.sentiment_analyzer = SentimentAnalyzer()
        self.trend_detector = TrendDetector()

        # Create a new trading session
        self._trading_session = self.db.create_session(initial_balance=1.0)
        self._session_id = self._trading_session.id
        self.logger.info(f"Created trading session #{self._session_id}")

        # Initialize trader
        if mode == "paper":
            self.trader = PaperTrader(
                initial_balance=1.0,  # Start with 1 SOL
                pumpfun_client=self.pumpfun,
                session_id=self._session_id,
            )
        else:
            # Live trading not fully implemented
            self.logger.warning("Live trading not fully implemented, using paper mode")
            self.trader = PaperTrader(initial_balance=1.0, pumpfun_client=self.pumpfun, session_id=self._session_id)

        # Reset: close any leftover positions from prior sessions
        self.trader.reset(initial_balance=1.0, session_id=self._session_id)

        # Track state
        self._last_collection = None
        self._cycle_count = 0
        self._ws_connected = False

        # Adaptive time-of-day: cached hourly win rates from DB
        self._hourly_stats: dict[int, dict] = {}
        self._hourly_stats_last_refresh: int = 0

        # Correlated exposure limit: recent entry timestamps
        self._recent_entry_times: deque = deque(maxlen=10)

        # Circuit breaker: pause momentum scanning after repeated emergency exits
        # Tracks timestamps of recent emergency exits (rug/dev sell/LP removal)
        self._recent_emergency_exits: deque = deque(maxlen=5)
        self._momentum_paused_until: float = 0.0

    async def start_onchain_monitoring(self) -> bool:
        """
        Connect to PumpPortal (primary) and optionally Solana WebSocket (secondary).

        PumpPortal provides pre-parsed PumpFun events (creates, trades, migrations)
        with <100ms latency, no auth needed. Solana WS is kept for Raydium-only
        monitoring if enabled.

        Returns:
            True if at least one data source connected successfully
        """
        if not self.settings.trading.whale.enabled:
            self.logger.info("Whale tracking disabled in config, skipping on-chain monitoring")
            return False

        whale_cfg = self.settings.trading.whale

        try:
            # Start event bus
            await self.event_bus.start()

            # Start whale tracker
            await self.whale_tracker.start()
            await self.new_token_detector.start()

            # Register graduation callback for snipe signals
            if whale_cfg.graduation_sniping_enabled:
                self.new_token_detector.on_graduation(self._handle_graduation)
                self.logger.info("Graduation sniping enabled")

            any_connected = False

            # === PRIMARY: PumpPortal WebSocket ===
            if self.pumpportal_ws:
                pp_connected = await self.pumpportal_ws.connect()
                if pp_connected:
                    self._pumpportal_connected = True
                    any_connected = True

                    # Subscribe to new token creations
                    await self.pumpportal_ws.subscribe_new_tokens(self._handle_pumpportal_create)

                    # Subscribe to migration/graduation events
                    await self.pumpportal_ws.subscribe_migration(self._handle_pumpportal_migration)

                    # Set trade callback so dynamically-subscribed tokens/wallets route trades
                    self.pumpportal_ws.set_trade_callback(self._handle_pumpportal_trade)

                    self.logger.info("PumpPortal connected (primary PumpFun data source)")
                else:
                    self.logger.warning("PumpPortal connection failed, will try Solana WS fallback")

            # === SECONDARY: Solana WebSocket (Raydium-only, or full fallback) ===
            if whale_cfg.solana_ws_enabled:
                ws_connected = await self.solana_ws.connect()
                if ws_connected:
                    self._ws_connected = True
                    any_connected = True

                    if self._pumpportal_connected:
                        # PumpPortal handles PumpFun — only subscribe Raydium here
                        await self.solana_ws.subscribe_program_logs(
                            SolanaWebSocket.RAYDIUM_AMM_PROGRAM,
                            self._handle_raydium_log,
                        )
                        self.logger.info("Solana WS connected (Raydium-only, secondary)")
                    else:
                        # Fallback: subscribe to both PumpFun and Raydium on Solana WS
                        await self.solana_ws.subscribe_program_logs(
                            SolanaWebSocket.PUMPFUN_PROGRAM,
                            self._handle_pumpfun_log,
                        )
                        self.logger.info("Subscribed to PumpFun program logs (fallback)")

                        await self.solana_ws.subscribe_program_logs(
                            SolanaWebSocket.RAYDIUM_AMM_PROGRAM,
                            self._handle_raydium_log,
                        )
                        self.logger.info("Subscribed to Raydium AMM logs")
                else:
                    self.logger.warning("Solana WebSocket connection failed")

            if any_connected:
                self.logger.info("On-chain monitoring started successfully")
            else:
                self.logger.warning("No on-chain data sources connected")

            return any_connected

        except Exception as e:
            self.logger.error(f"Failed to start on-chain monitoring: {e}")
            return False

    async def _handle_pumpfun_log(self, notification: dict) -> None:
        """Handle a PumpFun log notification from WebSocket."""
        events = self.tx_parser.parse_logs_notification(notification)

        for event in events:
            if not isinstance(event, PumpFunEvent):
                continue

            # Feed to new token detector for create events
            if event.is_create:
                await self.new_token_detector.handle_pumpfun_log(notification)
                # Register dev wallet and token creation time in market metrics
                if event.token_mint and event.user_wallet:
                    self.market_metrics.register_dev_wallet(event.token_mint, event.user_wallet)
                    self.market_metrics.register_token_creation(event.token_mint)

            # Check for graduation from PumpFun-side logs
            await self.new_token_detector.handle_pumpfun_graduation_log(event)

            # Feed buy/sell events to whale tracker + market metrics
            if (event.is_buy or event.is_sell) and event.user_wallet and event.sol_amount:
                token_mint = event.token_mint or ""

                await self.whale_tracker.handle_transaction(
                    wallet=event.user_wallet,
                    token_mint=token_mint,
                    is_buy=event.is_buy,
                    sol_amount=event.sol_amount,
                    token_amount=event.token_amount,
                    signature=event.signature,
                )

                # Feed to market metrics for flow tracking + cluster detection
                self.market_metrics.record_trade(
                    wallet=event.user_wallet,
                    token_mint=token_mint,
                    token_symbol=event.token_symbol or "",
                    is_buy=event.is_buy,
                    sol_amount=event.sol_amount,
                    token_amount=event.token_amount or 0.0,
                )

                # If this is a large buy from a tracked whale, queue a signal
                if event.is_buy and self.whale_tracker.is_tracked_wallet(event.user_wallet):
                    if self.tx_parser.is_large_buy(event):
                        wallet = self.whale_tracker.get_wallet(event.user_wallet)
                        self._pending_whale_signals.append({
                            "token_symbol": event.token_symbol or event.token_mint[:8] if event.token_mint else "UNKNOWN",
                            "token_address": token_mint,
                            "sol_amount": event.sol_amount,
                            "wallet_address": event.user_wallet,
                            "wallet_alias": wallet.alias if wallet else None,
                            "wallet_win_rate": wallet.score.win_rate if wallet else 0.0,
                            "wallet_total_pnl": wallet.score.total_pnl_sol if wallet else 0.0,
                            "wallet_total_trades": wallet.score.total_trades if wallet else 0,
                            "wallet_avg_win_multiplier": wallet.score.avg_win_multiplier if wallet else 1.0,
                        })
                        self.logger.info(
                            f"Whale buy queued: {wallet.alias or event.user_wallet[:8]}... "
                            f"bought {event.sol_amount:.2f} SOL of "
                            f"{event.token_symbol or event.token_mint[:8] if event.token_mint else '???'}"
                        )

    async def _handle_raydium_log(self, notification: dict) -> None:
        """Handle a Raydium AMM log notification from WebSocket."""
        # Check for graduation (PumpFun token appearing on Raydium)
        await self.new_token_detector.handle_raydium_log(notification)

        events = self.tx_parser.parse_logs_notification(notification)

        for event in events:
            if not isinstance(event, RaydiumSwapEvent):
                continue

            # Feed to whale tracker if we have wallet info
            if event.user_wallet and event.amount_in:
                token_mint = event.token_out_mint or ""
                sol_amount = event.amount_in if event.is_buy else (event.amount_out or 0)

                await self.whale_tracker.handle_transaction(
                    wallet=event.user_wallet,
                    token_mint=token_mint,
                    is_buy=event.is_buy,
                    sol_amount=sol_amount,
                    signature=event.signature,
                )

                # Feed to market metrics
                self.market_metrics.record_trade(
                    wallet=event.user_wallet,
                    token_mint=token_mint,
                    token_symbol="",
                    is_buy=event.is_buy,
                    sol_amount=sol_amount,
                )

    # ------------------------------------------------------------------
    # PumpPortal handlers (primary PumpFun data source)
    # ------------------------------------------------------------------

    async def _handle_pumpportal_create(self, data: dict) -> None:
        """Handle a PumpPortal token creation event."""
        mint = data.get("mint", "")
        if not mint:
            return

        # PumpPortal fields: mint, name, symbol, traderPublicKey, initialBuy, signature
        token_info = NewTokenInfo(
            mint_address=mint,
            name=data.get("name"),
            symbol=data.get("symbol"),
            creator_wallet=data.get("traderPublicKey"),
            initial_buy_sol=data.get("initialBuy"),  # Already in SOL
            signature=data.get("signature", ""),
            source="pumpportal",
        )

        # Register through new_token_detector (handles dedup, events, callbacks)
        accepted = await self.new_token_detector.process_create_from_info(token_info)

        if accepted:
            # Register dev wallet in market metrics
            if token_info.creator_wallet:
                self.market_metrics.register_dev_wallet(mint, token_info.creator_wallet)
            self.market_metrics.register_token_creation(mint)

            # Subscribe to trades on this new token
            if self.pumpportal_ws and self._pumpportal_connected:
                await self.pumpportal_ws.add_token_subscription(mint)

    @staticmethod
    def _get_progressive_trail_pct(peak_gain_pct: float) -> float | None:
        """Return the trailing stop % based on how much the position has peaked.

        Tight near entry (4% trail), looser for big runners (12% trail).
        Returns None if peak gain is too small to activate trailing stop.
        """
        if peak_gain_pct >= 30:
            return 12.0   # Let big winners breathe
        elif peak_gain_pct >= 15:
            return 7.0
        elif peak_gain_pct >= 5:
            return 4.0    # Aggressive capture for small gains
        return None       # <5% peak — don't trail, use SL/TP

    async def _check_realtime_exit(
        self, token_address: str, current_price: float, is_buy: bool
    ) -> None:
        """Real-time exit check fired directly from WebSocket trade events.

        Latency: <1ms for the hot path (token not held).
        Only performs a DB read when we actually hold the token (≤3 positions at a time).
        """
        # Fast gate: skip immediately if we don't hold this token
        if token_address not in self.trader._position_price_ticks:
            return

        position = self.db.get_position_by_address(token_address)
        if not position or not position.entry_price:
            return

        # Keep highest_price fresh for accurate trail calculation
        self.db.update_position_highest_price(position.token_symbol, current_price)

        # Use the freshest highest_price (may have just been updated above)
        highest = position.highest_price or position.entry_price
        if current_price > highest:
            highest = current_price

        exit_reason: str | None = None

        # 0. Hard stop: -12% from entry (same threshold as slow-cycle check)
        if position.entry_price > 0:
            _loss_pct = (position.entry_price - current_price) / position.entry_price * 100
            if _loss_pct >= 12.0:
                pnl_pct = (current_price - position.entry_price) / position.entry_price * 100
                exit_reason = f"RT hard stop: {pnl_pct:.1f}% from entry"

        # 1. Progressive trailing stop (mirrors paper.py logic, runs on every tick)
        if not exit_reason and highest > position.entry_price:
            peak_gain_pct = (highest - position.entry_price) / position.entry_price * 100
            trail_pct = self._get_progressive_trail_pct(peak_gain_pct)
            if trail_pct:
                trail_price = highest * (1 - trail_pct / 100)
                if current_price <= trail_price:
                    pnl_pct = (current_price - position.entry_price) / position.entry_price * 100
                    exit_reason = (
                        f"RT trailing stop: {pnl_pct:+.1f}% "
                        f"(peak +{peak_gain_pct:.1f}%, trail -{trail_pct:.0f}%)"
                    )

        # 2. Extreme sell pressure on a sell event (tighter than slow-cycle threshold)
        if not exit_reason and not is_buy:
            flow = self.market_metrics.get_token_flow(token_address)
            if flow.total_volume_sol > 0 and flow.buy_ratio < 0.05:
                exit_reason = (
                    f"RT sell pressure: {flow.buy_ratio:.0%} buy ratio"
                )

        if exit_reason:
            result = await self.trader.close_position(position.token_symbol, reason=exit_reason)
            if result.success:
                self.logger.trade(
                    "SELL (RT)", result.token_symbol, result.amount_sol, result.price or 0
                )
                self._recent_emergency_exits.append(time.time())

    async def _handle_pumpportal_trade(self, data: dict) -> None:
        """Handle a PumpPortal trade event (buy or sell)."""
        tx_type = data.get("txType", "")
        wallet = data.get("traderPublicKey", "")
        mint = data.get("mint", "")
        sol_amount = data.get("solAmount", 0.0)  # Already in SOL
        token_amount = data.get("tokenAmount", 0.0)
        signature = data.get("signature", "")

        if not wallet or not mint or not sol_amount:
            return

        is_buy = tx_type == "buy"

        # Derive real-time price and feed to paper trader for instant P&L
        if sol_amount > 0 and token_amount > 0:
            trade_price = sol_amount / token_amount
            self.trader.update_realtime_price(mint, trade_price)
            # Real-time exit check: triggers immediately on this price event, not next 250ms cycle
            if mint in self.trader._position_price_ticks:
                await self._check_realtime_exit(mint, trade_price, is_buy)

        # Feed to whale tracker
        await self.whale_tracker.handle_transaction(
            wallet=wallet,
            token_mint=mint,
            is_buy=is_buy,
            sol_amount=sol_amount,
            token_amount=token_amount,
            signature=signature,
        )

        # Feed to market metrics
        self.market_metrics.record_trade(
            wallet=wallet,
            token_mint=mint,
            token_symbol=data.get("symbol", ""),
            is_buy=is_buy,
            sol_amount=sol_amount,
            token_amount=token_amount,
        )

        # If this is a large buy from a tracked whale, queue a signal
        if is_buy and self.whale_tracker.is_tracked_wallet(wallet):
            whale_cfg = self.settings.trading.whale
            if sol_amount >= whale_cfg.large_buy_threshold_sol:
                tracked = self.whale_tracker.get_wallet(wallet)
                self._pending_whale_signals.append({
                    "token_symbol": data.get("symbol") or mint[:8],
                    "token_address": mint,
                    "sol_amount": sol_amount,
                    "wallet_address": wallet,
                    "wallet_alias": tracked.alias if tracked else None,
                    "wallet_win_rate": tracked.score.win_rate if tracked else 0.0,
                    "wallet_total_pnl": tracked.score.total_pnl_sol if tracked else 0.0,
                    "wallet_total_trades": tracked.score.total_trades if tracked else 0,
                    "wallet_avg_win_multiplier": tracked.score.avg_win_multiplier if tracked else 1.0,
                })
                self.logger.info(
                    f"Whale buy queued (PumpPortal): "
                    f"{tracked.alias if tracked else wallet[:8]}... "
                    f"bought {sol_amount:.2f} SOL of {data.get('symbol') or mint[:8]}"
                )

        # Auto-discover: subscribe to new wallet if it's making profitable trades
        if self.pumpportal_ws and self._pumpportal_connected:
            await self.pumpportal_ws.add_wallet_subscription(wallet)

    async def _handle_pumpportal_migration(self, data: dict) -> None:
        """Handle a PumpPortal migration/graduation event."""
        mint = data.get("mint", "")
        if not mint:
            return

        # Check if this is a known token
        token_info = self.new_token_detector.get_token_info(mint)

        grad_info = GraduationInfo(
            mint_address=mint,
            symbol=token_info.symbol if token_info else None,
            name=token_info.name if token_info else None,
            creator_wallet=token_info.creator_wallet if token_info else None,
            signature=data.get("signature", ""),
            token_age_seconds=token_info.age_seconds if token_info else None,
        )

        # Process through the graduation pipeline
        await self._handle_graduation(grad_info)

    async def _handle_graduation(self, grad_info: GraduationInfo) -> None:
        """Handle a PumpFun token graduation to Raydium."""
        whale_cfg = self.settings.trading.whale
        if not whale_cfg.graduation_sniping_enabled:
            return

        age_str = f"{grad_info.token_age_seconds:.0f}s" if grad_info.token_age_seconds is not None else "unknown"
        self.logger.info(
            f"Graduation detected: {grad_info.symbol or grad_info.mint_address[:8]} "
            f"(age: {age_str})"
        )

        self._pending_graduation_signals.append({
            "token_symbol": grad_info.symbol or grad_info.mint_address[:8],
            "token_address": grad_info.mint_address,
            "creator_wallet": grad_info.creator_wallet,
            "token_age_seconds": grad_info.token_age_seconds,
        })

    async def collect_mentions(self) -> list[MentionData]:
        """Collect mentions from all enabled platforms."""
        all_mentions = []

        if self.reddit and await self.reddit.is_connected():
            try:
                reddit_mentions = await self.reddit.collect()
                all_mentions.extend(reddit_mentions)
                self.logger.info(f"Collected {len(reddit_mentions)} Reddit mentions")
            except Exception as e:
                self.logger.error(f"Reddit collection failed: {e}")

        # Twitter and Discord collectors would go here when implemented

        return all_mentions

    def process_mentions(self, mentions: list[MentionData]) -> dict[str, list[MentionData]]:
        """
        Group mentions by token and store in database.

        Args:
            mentions: Raw mention data

        Returns:
            Dict mapping token symbols to their mentions
        """
        by_token: dict[str, list[MentionData]] = {}

        for mention in mentions:
            token = mention.token_symbol.upper()

            # Store in database
            self.db.add_mention(
                platform=mention.platform,
                token_symbol=token,
                content=mention.content,
                token_address=mention.token_address,
                author=mention.author,
                url=mention.url,
                upvotes=mention.upvotes,
                comments=mention.comments,
                created_at=mention.created_at,
                metadata=mention.metadata,
            )

            # Track for trend analysis
            self.trend_detector.add_mention(
                token_symbol=token,
                timestamp=mention.created_at,
                upvotes=mention.upvotes,
                comments=mention.comments,
            )

            # Group by token
            if token not in by_token:
                by_token[token] = []
            by_token[token].append(mention)

        return by_token

    async def analyze_and_generate_signals(
        self,
        token_mentions: dict[str, list[MentionData]],
    ) -> list:
        """
        Analyze sentiment and generate trading signals.

        Args:
            token_mentions: Dict of token -> mentions

        Returns:
            List of generated signals
        """
        signals = []
        strategy = self.settings.trading.strategy

        for token, mentions in token_mentions.items():
            if len(mentions) < self.settings.trending.min_mentions:
                continue

            # Analyze sentiment
            texts = [m.content for m in mentions]
            sentiment = self.sentiment_analyzer.analyze_multiple(texts)

            # Store sentiment
            self.db.add_sentiment(
                token_symbol=token,
                sentiment_score=sentiment.score,
                confidence=sentiment.confidence,
                mention_count=len(mentions),
            )

            # Get trend data
            trend = self.trend_detector.analyze(token)

            # Try to get token address and price
            token_address = None
            price = None

            # Check if any mention has an address
            for m in mentions:
                if m.token_address:
                    token_address = m.token_address
                    break
                if m.metadata and m.metadata.get("addresses_found"):
                    # Take first address found
                    token_address = m.metadata["addresses_found"][0]
                    break

            if token_address:
                price = await self.pumpfun.get_token_price(token_address)

            # Generate signals based on strategy
            if strategy in ["scalp", "both"]:
                scalp_signal = self.signal_generator.generate_scalp_signal(
                    token_symbol=token,
                    sentiment=sentiment,
                    trend=trend,
                    price=price,
                    token_address=token_address,
                )
                if scalp_signal.signal_type == SignalType.BUY:
                    signals.append(scalp_signal)
                    self.logger.signal(
                        "BUY (scalp)",
                        token,
                        scalp_signal.strength,
                        sentiment=sentiment.score,
                    )

            if strategy in ["swing", "both"]:
                # Get sentiment history for swing analysis
                sentiment_history = self.db.get_sentiment_history(token, hours=24)
                history_results = [
                    type(sentiment)(
                        score=s.sentiment_score,
                        confidence=s.confidence,
                        positive=0,
                        negative=0,
                        neutral=0,
                        analyzer="vader",
                    )
                    for s in sentiment_history
                ]

                swing_signal = self.signal_generator.generate_swing_signal(
                    token_symbol=token,
                    sentiment=sentiment,
                    trend=trend,
                    sentiment_history=history_results,
                    price=price,
                    token_address=token_address,
                )
                if swing_signal.signal_type == SignalType.BUY:
                    signals.append(swing_signal)
                    self.logger.signal(
                        "BUY (swing)",
                        token,
                        swing_signal.strength,
                        sentiment=sentiment.score,
                    )

        return signals

    async def execute_signals(self, signals: list) -> None:
        """Execute trading signals (filtered by quality)."""
        # Filter and rank signals — skip persistence for one-shot whale/momentum signals
        has_oneshot = any(s.strategy in ("whale", "momentum") for s in signals)
        filtered_signals = self.signal_generator.filter_signals(
            signals, check_persistence=not has_oneshot
        )

        if len(filtered_signals) < len(signals):
            self.logger.info(
                f"Filtered {len(signals)} signals down to {len(filtered_signals)} "
                f"(min strength: {self.signal_generator.min_signal_strength}, "
                f"max per cycle: {self.signal_generator.max_buys_per_cycle})"
            )

        # Reset the trader's cycle counter
        self.trader.reset_cycle_counter()

        for signal in filtered_signals:
            # Check if we can open position
            can_trade, reason = await self.trader.can_open_position(
                amount_sol=self.settings.trading.risk.max_position_size_sol,
                max_positions=self.settings.trading.risk.max_positions,
                max_position_size=self.settings.trading.risk.max_position_size_sol,
            )

            if not can_trade:
                self.logger.info(f"Cannot execute {signal.token_symbol}: {reason}")
                continue

            # Whale/momentum signals from PumpPortal are already on-chain verified —
            # skip DexScreener (new PumpFun tokens aren't listed there yet).
            if signal.strategy in ("whale", "momentum") and signal.token_address:
                self.logger.info(
                    f"Token {signal.token_symbol} on-chain verified ({signal.strategy} signal, "
                    f"address: {signal.token_address[:12]}...)"
                )
            else:
                # VERIFY TOKEN via DexScreener for non-whale signals
                verification = await self.pumpfun.verify_token(
                    signal.token_symbol,
                    signal.token_address
                )

                if not verification.is_valid:
                    self.logger.warning(
                        f"Token {signal.token_symbol} failed verification: {verification.reason}"
                    )
                    continue

                if not verification.is_solana:
                    self.logger.warning(
                        f"Token {signal.token_symbol} is not on Solana, skipping"
                    )
                    continue

                # Use verified address and log verification details
                signal.token_address = verification.address
                self.logger.info(
                    f"Token {signal.token_symbol} verified on {verification.dex} | "
                    f"Price: {verification.price_sol or 'N/A'} SOL | "
                    f"Liquidity: ${verification.liquidity_usd or 'N/A'}"
                )

                if not signal.token_address:
                    self.logger.warning(
                        f"Cannot trade {signal.token_symbol}: no token address found"
                    )
                    continue

            # Scale position size by signal strength
            risk_cfg = self.settings.trading.risk
            min_size = risk_cfg.min_position_size_sol
            max_size = risk_cfg.max_position_size_sol
            # Linear scale: min_size at strength 35, max_size at strength 85+
            strength_floor = 35.0
            strength_ceil = 85.0
            if signal.strength >= strength_ceil:
                position_size = max_size
            elif signal.strength <= strength_floor:
                position_size = min_size
            else:
                ratio = (signal.strength - strength_floor) / (strength_ceil - strength_floor)
                position_size = min_size + ratio * (max_size - min_size)

            # Momentum trades: cap size lower (lower confidence than whale signals)
            if signal.strategy == "momentum":
                if signal.strength < 75:
                    position_size = min_size  # Force minimum (0.05 SOL)
                else:
                    position_size = min(position_size, min_size + 0.02)  # Cap at 0.07 SOL

            # Adaptive sizing: reduce on losing streaks
            sizing_mult = self.trader.get_sizing_multiplier()
            if sizing_mult < 1.0:
                position_size = max(min_size, position_size * sizing_mult)
                self.logger.info(
                    f"Adaptive sizing: multiplier={sizing_mult:.1f}, "
                    f"size={position_size:.4f} SOL for {signal.token_symbol}"
                )

            # Correlated exposure limit: max 2 entries in 5 minutes
            now_exec = time.time()
            recent_entries = sum(1 for t in self._recent_entry_times if now_exec - t < 300)
            if recent_entries >= 2:
                self.logger.info(
                    f"Correlated exposure limit: {recent_entries} entries in last 5 min, "
                    f"skipping {signal.token_symbol}"
                )
                continue

            # Record signal before buy so we can link it to the position
            db_signal = self.db.add_signal(
                token_symbol=signal.token_symbol,
                signal_type=signal.signal_type.value,
                strategy=signal.strategy,
                strength=signal.strength,
                sentiment_score=signal.sentiment_score,
                volume_score=signal.volume_score,
                price_at_signal=signal.price,
                token_address=signal.token_address,
                reasons=signal.reasons,
            )

            # Execute buy with verified token
            result = await self.trader.buy(
                token_symbol=signal.token_symbol,
                token_address=signal.token_address,
                amount_sol=position_size,
                strategy=signal.strategy,
                signal_id=db_signal.id,
                signal_reasons=signal.reasons,
            )

            if result.success:
                self.logger.trade(
                    "BUY",
                    signal.token_symbol,
                    result.amount_sol,
                    result.price or 0,
                    strategy=signal.strategy,
                )
                self.db.mark_signal_executed(db_signal.id)
                self._recent_entry_times.append(time.time())
            else:
                self.logger.warning(
                    f"Trade failed for {signal.token_symbol}: {result.error}"
                )

    async def check_exits(self) -> None:
        """Check positions for exit conditions including emergency exits and signal decay."""
        whale_cfg = self.settings.trading.whale

        # Emergency exits: dev sell, LP removal, instant rug, stale positions (checked every cycle)
        positions = self.trader.db.get_all_positions()
        for position in positions:
            if not position.token_address:
                continue

            # Emergency: max-age forced exit for stale positions (>10 min with no price data)
            opened_at = position.opened_at
            if opened_at and opened_at.tzinfo is None:
                opened_at = opened_at.replace(tzinfo=timezone.utc)
            if opened_at:
                age_seconds = (datetime.now(timezone.utc) - opened_at).total_seconds()
                if age_seconds > 600:  # 10 minutes
                    test_price = await self.trader.get_token_price(position.token_address)
                    if test_price is None:
                        self.logger.warning(
                            f"EMERGENCY EXIT: Stale position {position.token_symbol} "
                            f"({age_seconds/60:.0f} min old, no price data)"
                        )
                        result = await self.trader.close_position(
                            position.token_symbol,
                            reason=f"Emergency: stale position ({age_seconds/60:.0f}min, no price)",
                        )
                        if result.success:
                            self.logger.trade(
                                "SELL (emergency)",
                                result.token_symbol,
                                result.amount_sol,
                                result.price or 0,
                            )
                        continue

            # Emergency: instant rug detection (price drops >30% from PEAK, not just entry)
            current_price = await self.trader.get_token_price(position.token_address)
            if current_price is not None and position.entry_price > 0:
                # Update highest_price tracking before rug check
                self.trader.db.update_position_highest_price(position.token_symbol, current_price)
                position = self.trader.db.get_position(position.token_symbol)
                if not position or not position.token_address:
                    continue

                # Use peak price (highest_price) as reference — catches pump-then-dump faster
                reference_price = max(position.highest_price or position.entry_price, position.entry_price)
                drop_from_peak = (reference_price - current_price) / reference_price
                drop_from_entry = (position.entry_price - current_price) / position.entry_price

                if drop_from_peak >= 0.20:
                    self.logger.warning(
                        f"EMERGENCY EXIT: Rug detected on {position.token_symbol} "
                        f"(price -{drop_from_peak:.0%} from peak, -{drop_from_entry:.0%} from entry)"
                    )
                    result = await self.trader.close_position(
                        position.token_symbol,
                        reason=f"Emergency: rug detected (price -{drop_from_peak:.0%} from peak)",
                    )
                    if result.success:
                        self.logger.trade(
                            "SELL (emergency)",
                            result.token_symbol,
                            result.amount_sol,
                            result.price or 0,
                        )
                        self._recent_emergency_exits.append(time.time())
                    continue

            # Emergency: dev wallet sold
            if whale_cfg.emergency_exit_on_dev_sell:
                if self.market_metrics.has_dev_sold(position.token_address):
                    self.logger.warning(
                        f"EMERGENCY EXIT: Dev wallet sold {position.token_symbol}"
                    )
                    result = await self.trader.close_position(
                        position.token_symbol,
                        reason="Emergency: dev wallet sold",
                    )
                    if result.success:
                        self.logger.trade(
                            "SELL (emergency)",
                            result.token_symbol,
                            result.amount_sol,
                            result.price or 0,
                        )
                        self._recent_emergency_exits.append(time.time())
                    continue

            # Emergency: sell pressure spike (proxy for LP removal detection)
            if whale_cfg.emergency_exit_on_lp_removal:
                flow = self.market_metrics.get_token_flow(position.token_address)
                if flow.total_volume_sol > 0 and flow.buy_ratio < 0.1:
                    self.logger.warning(
                        f"EMERGENCY EXIT: Extreme sell pressure on {position.token_symbol} "
                        f"(buy ratio: {flow.buy_ratio:.0%})"
                    )
                    result = await self.trader.close_position(
                        position.token_symbol,
                        reason="Emergency: extreme sell pressure / possible LP removal",
                    )
                    if result.success:
                        self.logger.trade(
                            "SELL (emergency)",
                            result.token_symbol,
                            result.amount_sol,
                            result.price or 0,
                        )
                        self._recent_emergency_exits.append(time.time())
                    continue

        # Standard exits (TP/SL/time/trailing stop)
        results = await self.trader.check_positions_for_exit()

        for result in results:
            if result.success:
                self.logger.trade(
                    "SELL",
                    result.token_symbol,
                    result.amount_sol,
                    result.price or 0,
                )

        # Signal decay exits
        await self.check_signal_decay_exits()

    async def check_signal_decay_exits(self) -> None:
        """Check if any owned positions should exit due to signal decay."""
        positions = self.trader.db.get_all_positions()

        for position in positions:
            # Get the current signal strength for this token
            current_strength = self.signal_generator.get_signal_strength(position.token_symbol)

            if current_strength is not None:
                should_exit, reason = self.signal_generator.check_signal_decay(
                    position.token_symbol, current_strength
                )

                if should_exit:
                    self.logger.warning(
                        f"Signal decay detected for {position.token_symbol}: {reason}"
                    )
                    result = await self.trader.close_position(
                        position.token_symbol,
                        reason=f"Signal decay: {reason}"
                    )
                    if result.success:
                        self.logger.trade(
                            "SELL",
                            result.token_symbol,
                            result.amount_sol,
                            result.price or 0,
                        )

    async def process_whale_signals(self) -> list:
        """
        Process queued whale buy signals and graduation signals into trading signals.

        This is the PRIMARY signal source (~95% of signal weight).
        Enriches each signal with on-chain metrics: convergence, token flow,
        dev wallet status, liquidity, volume, and social sentiment (~5%).

        Returns:
            List of generated trading signals
        """
        signals = []

        # --- Process graduation snipe signals ---
        if self._pending_graduation_signals:
            grad_pending = self._pending_graduation_signals.copy()
            self._pending_graduation_signals.clear()

            for grad_data in grad_pending:
                token = grad_data["token_symbol"].upper()
                token_address = grad_data["token_address"]

                # No DexScreener verification here — deferred to execute_signals
                dev_sold = self.market_metrics.has_dev_sold(token_address)

                signal = self.signal_generator.generate_whale_signal(
                    token_symbol=token,
                    token_address=token_address,
                    sol_amount=0.0,  # No specific buy amount for graduation
                    wallet_address="graduation",
                    wallet_win_rate=0.7,  # Graduation gets a baseline score
                    dev_sold=dev_sold,
                    is_graduation=True,
                    token_age_seconds=grad_data.get("token_age_seconds"),
                )

                if signal.signal_type == SignalType.BUY:
                    signals.append(signal)
                    self.logger.signal("BUY (graduation)", token, signal.strength)

        # --- Process whale buy signals ---
        if not self._pending_whale_signals:
            return signals

        self.logger.info(f">>> Processing {len(self._pending_whale_signals)} pending whale signals")
        pending = self._pending_whale_signals.copy()
        self._pending_whale_signals.clear()

        # Get tracked wallet addresses for convergence detection
        tracked_addresses = {w.address for w in self.whale_tracker.get_all_wallets()}

        # Build scalper exclusion set: wallets with avg hold time below threshold
        whale_cfg = self.settings.trading.whale
        min_hold = whale_cfg.convergence_min_hold_time_minutes
        scalper_wallets: set[str] = set()
        if min_hold > 0:
            for w in self.whale_tracker.get_all_wallets():
                if w.score.total_trades >= 3 and 0 < w.score.avg_hold_time_minutes < min_hold:
                    scalper_wallets.add(w.address)

        for whale_data in pending:
            token = whale_data["token_symbol"].upper()
            token_address = whale_data["token_address"]

            # NOTE: No DexScreener verification here — that happens in execute_signals.
            # Signal scoring uses only local on-chain data (fast, no HTTP).

            # --- Market metrics enrichment ---
            # Convergence: multiple whales buying same token
            convergence_wallet_count = 0
            convergence_total_sol = 0.0
            if token_address:
                convergence = self.market_metrics.get_convergence(
                    token_address, tracked_addresses,
                    excluded_wallets=scalper_wallets if scalper_wallets else None,
                )
                if convergence:
                    convergence_wallet_count = convergence.wallet_count
                    convergence_total_sol = convergence.total_sol

            # Token flow: buy/sell pressure ratio
            buy_ratio = None
            if token_address:
                flow = self.market_metrics.get_token_flow(token_address)
                if flow.total_volume_sol > 0:
                    buy_ratio = flow.buy_ratio

            # Dev wallet status
            dev_sold = self.market_metrics.has_dev_sold(token_address) if token_address else False

            # Token age
            token_age = self.market_metrics.get_token_age_seconds(token_address) if token_address else None

            # --- Social sentiment (minor, ~5% weight) ---
            sentiment = None
            trend = None

            sentiment_history = self.db.get_sentiment_history(token, hours=1)
            if sentiment_history:
                latest = sentiment_history[-1]
                from analysis.sentiment import SentimentResult
                sentiment = SentimentResult(
                    score=latest.sentiment_score,
                    confidence=latest.confidence,
                    positive=0,
                    negative=0,
                    neutral=0,
                    analyzer="vader",
                )

            trend = self.trend_detector.analyze(token)

            # --- Generate signal with full enriched data ---
            self.logger.info(
                f"Processing whale signal: {token} | wallet WR={whale_data.get('wallet_win_rate', 0):.0%} | "
                f"size={whale_data['sol_amount']:.2f} SOL | convergence={convergence_wallet_count} | "
                f"flow={buy_ratio}"
            )
            signal = self.signal_generator.generate_whale_signal(
                token_symbol=token,
                token_address=token_address,
                sol_amount=whale_data["sol_amount"],
                wallet_address=whale_data["wallet_address"],
                wallet_alias=whale_data.get("wallet_alias"),
                wallet_win_rate=whale_data.get("wallet_win_rate", 0.0),
                wallet_total_pnl=whale_data.get("wallet_total_pnl", 0.0),
                wallet_total_trades=whale_data.get("wallet_total_trades", 0),
                wallet_avg_win_multiplier=whale_data.get("wallet_avg_win_multiplier", 1.0),
                convergence_wallet_count=convergence_wallet_count,
                convergence_total_sol=convergence_total_sol,
                buy_ratio=buy_ratio,
                token_age_seconds=token_age,
                dev_sold=dev_sold,
                sentiment=sentiment,
                trend=trend,
            )

            self.logger.info(f"Signal result: {token} -> {signal.signal_type.value} (strength={signal.strength:.0f})")

            if signal.signal_type == SignalType.BUY:
                signals.append(signal)
                self.logger.signal(
                    "BUY (whale)",
                    token,
                    signal.strength,
                    sentiment=sentiment.score if sentiment else 0,
                )

        return signals

    async def run_fast_cycle(self) -> None:
        """
        Run a single fast cycle (millisecond-level).

        Processes queued whale signals and checks position exits.
        This is the hot path — no slow I/O like Reddit scraping.
        """
        self._cycle_count += 1

        try:
            all_signals = []
            whale_cfg = self.settings.trading.whale

            # === PRIMARY: Whale signals (DISABLED — 11% WR, -0.30 SOL in backtest) ===
            # Momentum scanner (below) is the active signal source.
            whale_signals: list = []

            if whale_signals:
                self.logger.info(f"Generated {len(whale_signals)} whale-based signals")

            # === SECONDARY: Momentum scanner (every 20 cycles = ~5s) ===
            # Data-driven thresholds: 15+ buyers, 80%+ buy ratio, 10+ SOL volume
            # The scoring function handles quality differentiation (75-90% ratio scores higher)
            momentum_signals = []
            if self._cycle_count % 20 == 0:
                # Circuit breaker: if 5 emergency exits occurred within the last 20 minutes,
                # the market is rug-heavy — pause momentum scanning for 15 minutes
                _now = time.time()
                if len(self._recent_emergency_exits) >= 5:
                    _oldest = self._recent_emergency_exits[0]
                    if _now - _oldest < 1200:  # all 5 within 20 min
                        if _now > self._momentum_paused_until:
                            self._momentum_paused_until = _now + 900  # pause 15 min
                            self.logger.warning(
                                f"CIRCUIT BREAKER: 5 emergency exits in "
                                f"{(_now - _oldest) / 60:.0f}min — pausing momentum for 15min"
                            )
                if _now < self._momentum_paused_until:
                    remaining = (self._momentum_paused_until - _now) / 60
                    self.logger.debug(f"Momentum paused by circuit breaker ({remaining:.0f}min remaining)")
                else:
                    # Adaptive time-of-day throttling: use actual win rates from DB
                    momentum_threshold = 65.0  # Raised from 50 — filters marginal signals
                    if whale_cfg.tod_throttling_enabled:
                        # Refresh hourly stats every 100 cycles (~25s)
                        if self._cycle_count - self._hourly_stats_last_refresh >= 100:
                            try:
                                self._hourly_stats = self.db.get_hourly_win_rates(hours_back=48)
                                self._hourly_stats_last_refresh = self._cycle_count
                            except Exception:
                                pass  # Keep stale cache on error
                        current_hour = datetime.now().hour
                        hour_data = self._hourly_stats.get(current_hour)
                        if hour_data and hour_data["total"] >= 5 and hour_data["win_rate"] < 0.35:
                            momentum_threshold = float(whale_cfg.tod_quiet_momentum_threshold)
                            self.logger.debug(
                                f"Adaptive ToD: hour {current_hour} WR={hour_data['win_rate']:.0%} "
                                f"({hour_data['total']} trades) → threshold raised to {momentum_threshold}"
                            )
                        elif current_hour in whale_cfg.tod_quiet_hours:
                            # Fallback to static quiet hours if not enough data
                            momentum_threshold = float(whale_cfg.tod_quiet_momentum_threshold)

                    momentum_tokens = self.market_metrics.get_momentum_tokens(
                        window_s=60,
                        min_unique_buyers=20,
                        min_buy_ratio=0.80,
                        min_volume_sol=10.0,
                    )
                    for mt in momentum_tokens[:1]:  # Top 1 momentum token per scan
                        token_age = self.market_metrics.get_token_age_seconds(mt["token_mint"])
                        # Hard gate: token must have ≥60s of trade history (one full scan window).
                        # Blocks brand-new tokens that rug before we can observe any signal.
                        # With a 20s entry delay, any token passing this will be ≥80s old at buy.
                        if token_age is not None and token_age < 60:
                            self.logger.debug(
                                f"Momentum skip {mt.get('token_symbol', mt['token_mint'][:8])}: "
                                f"age {token_age:.0f}s < 60s minimum"
                            )
                            continue
                        trajectory = self.market_metrics.get_price_trajectory(mt["token_mint"], window_s=30)
                        pump_mult = self.market_metrics.get_token_pump_multiple(mt["token_mint"])
                        sig = self.signal_generator.generate_momentum_signal(
                            token_symbol=mt["token_symbol"] or mt["token_mint"][:8],
                            token_address=mt["token_mint"],
                            unique_buyers=mt["unique_buyers"],
                            buy_volume_sol=mt["buy_volume_sol"],
                            total_volume_sol=mt["total_volume_sol"],
                            buy_ratio=mt["buy_ratio"],
                            dev_sold=False,  # Already filtered in get_momentum_tokens
                            token_age_seconds=token_age,
                            price_trajectory=trajectory,
                            pump_multiple=pump_mult,
                            min_threshold=momentum_threshold,
                        )
                        if sig.signal_type == SignalType.BUY:
                            momentum_signals.append(sig)
                            self.logger.info(
                                f"Momentum signal: {sig.token_symbol} "
                                f"(strength={sig.strength:.0f}, buyers={mt['unique_buyers']}, "
                                f"vol={mt['buy_volume_sol']:.1f} SOL, ratio={mt['buy_ratio']:.0%}, "
                                f"threshold={momentum_threshold:.0f})"
                            )

            # Combine all signal sources
            all_new_signals = whale_signals + momentum_signals

            # === Entry delay: queue new BUY signals, execute after delay ===
            now = time.time()
            tracked_addresses = {w.address for w in self.whale_tracker.get_all_wallets()}
            for sig in all_new_signals:
                if sig.signal_type == SignalType.BUY and sig.token_address:
                    # Capture which whales are converging on this token right now
                    convergence = self.market_metrics.get_convergence(sig.token_address, tracked_addresses)
                    convergence_wallets = convergence.wallets if convergence else []
                    # Per-strategy delay: whale acts fast, momentum filters quick rugs
                    if sig.strategy == "whale":
                        signal_delay = whale_cfg.whale_entry_delay_seconds
                    elif sig.strategy == "momentum":
                        signal_delay = whale_cfg.momentum_entry_delay_seconds
                    else:
                        signal_delay = whale_cfg.entry_delay_seconds

                    if signal_delay > 0:
                        if sig.token_address not in self._delayed_signals:
                            # Snapshot price at queue time for price-change validation at expiry
                            snapshot_price = await self.trader.get_token_price(sig.token_address)
                            self._delayed_signals[sig.token_address] = (sig, now, convergence_wallets, snapshot_price, signal_delay)
                            self.logger.info(
                                f"Signal queued for {signal_delay}s delay: "
                                f"{sig.token_symbol} (strength={sig.strength:.0f}, "
                                f"converging_wallets={len(convergence_wallets)}, "
                                f"price_snapshot={snapshot_price})"
                            )
                    else:
                        # No delay configured — execute immediately
                        all_signals.append(sig)

            # Check delayed signals that are ready to execute
            if self._delayed_signals:
                expired_keys = []
                for token_addr, (sig, queued_at, conv_wallets, snapshot_price, signal_delay) in self._delayed_signals.items():
                    elapsed = now - queued_at
                    if elapsed >= signal_delay:
                        # Re-check for rug indicators during delay period
                        if self.market_metrics.has_dev_sold(token_addr):
                            self.logger.warning(
                                f"Delayed signal DROPPED: {sig.token_symbol} — "
                                f"dev sold during {elapsed:.0f}s delay"
                            )
                            expired_keys.append(token_addr)
                            continue
                        flow = self.market_metrics.get_token_flow(token_addr)
                        if flow.total_volume_sol > 0 and flow.buy_ratio < 0.15:
                            self.logger.warning(
                                f"Delayed signal DROPPED: {sig.token_symbol} — "
                                f"sell pressure ({flow.buy_ratio:.0%}) during {elapsed:.0f}s delay"
                            )
                            expired_keys.append(token_addr)
                            continue
                        # Check if converging whales exited during delay
                        if conv_wallets:
                            sellers = self.market_metrics.get_wallets_that_sold(
                                token_addr, conv_wallets, since=queued_at
                            )
                            if len(sellers) >= max(1, len(conv_wallets) // 2):
                                self.logger.warning(
                                    f"Delayed signal DROPPED: {sig.token_symbol} — "
                                    f"{len(sellers)}/{len(conv_wallets)} converging whales "
                                    f"sold during {elapsed:.0f}s delay"
                                )
                                expired_keys.append(token_addr)
                                continue
                        # Price validation: skip if already pumped >15% or faded >15%
                        if snapshot_price and snapshot_price > 0:
                            current_price_check = await self.trader.get_token_price(token_addr)
                            if current_price_check and current_price_check > 0:
                                price_change = (current_price_check - snapshot_price) / snapshot_price
                                if price_change > 0.15:
                                    self.logger.warning(
                                        f"Delayed signal DROPPED: {sig.token_symbol} — "
                                        f"already pumped +{price_change:.0%} during {elapsed:.0f}s delay"
                                    )
                                    expired_keys.append(token_addr)
                                    continue
                                elif price_change < -0.15:
                                    self.logger.warning(
                                        f"Delayed signal DROPPED: {sig.token_symbol} — "
                                        f"price faded {price_change:.0%} during {elapsed:.0f}s delay"
                                    )
                                    expired_keys.append(token_addr)
                                    continue
                        self.logger.info(
                            f"Delayed signal READY: {sig.token_symbol} "
                            f"(waited {elapsed:.0f}s, strength={sig.strength:.0f})"
                        )
                        all_signals.append(sig)
                        expired_keys.append(token_addr)
                for key in expired_keys:
                    self._delayed_signals.pop(key, None)

            # === Execute signals ===
            if all_signals:
                await self.execute_signals(all_signals)

            # === Check existing positions for exits ===
            await self.check_exits()

            # === Periodic maintenance (on slow schedule) ===
            # Prune underperforming wallets
            if whale_cfg.enabled and self._cycle_count % whale_cfg.prune_interval_cycles == 0:
                removed = self.whale_tracker.prune_underperformers()
                if removed:
                    self.logger.info(f"Pruned {removed} underperforming tracked wallets")

            # Periodic whale data save (every ~5 minutes = 1200 cycles at 250ms)
            if whale_cfg.enabled and self._cycle_count % 1200 == 0:
                await asyncio.to_thread(self.whale_tracker.save_to_db)

            # === WebSocket liveness watchdog (every ~60s = 240 cycles) ===
            if self._cycle_count % 240 == 0 and self._cycle_count > 240:
                stale_threshold = 120  # 2 minutes without any message = dead
                if self.pumpportal_ws and self._pumpportal_connected:
                    pp_silent = self.pumpportal_ws.seconds_since_last_message()
                    if pp_silent > stale_threshold:
                        self.logger.warning(
                            f"WATCHDOG: PumpPortal silent for {pp_silent:.0f}s, forcing reconnect"
                        )
                        await self.pumpportal_ws.force_reconnect()

                if self._ws_connected:
                    ws_silent = self.solana_ws.seconds_since_last_message()
                    if ws_silent > stale_threshold:
                        self.logger.warning(
                            f"WATCHDOG: Solana WS silent for {ws_silent:.0f}s, forcing reconnect"
                        )
                        await self.solana_ws.force_reconnect()

        except Exception as e:
            self.logger.error(f"Fast cycle error: {e}")

    async def run_sentiment_cycle(self) -> None:
        """
        Run a slow sentiment collection cycle.

        Called periodically (every N fast cycles) to scrape social
        media and store sentiment data. Sentiment is a minor (~10%)
        confirmation signal, so this doesn't need to be fast.
        """
        try:
            mentions = await self.collect_mentions()

            if mentions:
                token_mentions = self.process_mentions(mentions)

                # Store sentiment for whale signal confirmation,
                # but don't generate standalone sentiment buy signals
                for token, token_mentions_list in token_mentions.items():
                    if len(token_mentions_list) < self.settings.trending.min_mentions:
                        continue

                    texts = [m.content for m in token_mentions_list]
                    sentiment = self.sentiment_analyzer.analyze_multiple(texts)

                    self.db.add_sentiment(
                        token_symbol=token,
                        sentiment_score=sentiment.score,
                        confidence=sentiment.confidence,
                        mention_count=len(token_mentions_list),
                    )

                    trend = self.trend_detector.analyze(token)

                self.logger.info(f"Sentiment cycle: processed {len(mentions)} mentions")

            # Update trend baselines
            for token in list(self.trend_detector._mentions.keys()):
                self.trend_detector.update_baseline(token)

        except Exception as e:
            self.logger.error(f"Sentiment cycle error: {e}")

        self._last_collection = datetime.now(timezone.utc)

    async def run(self) -> None:
        """Run the bot main loop at millisecond speed."""
        self.running = True
        whale_cfg = self.settings.trading.whale
        cycle_interval_s = whale_cfg.cycle_interval_ms / 1000.0
        sentiment_every_n = whale_cfg.sentiment_every_n_cycles

        # Clear signal grades for fresh session feedback loop
        self.db.clear_signal_grades()
        self.logger.info("Signal grades cleared for new session")

        self.logger.info(f"Starting bot in {self.mode} mode (session #{self._session_id})")
        self.logger.info(
            f"Fast cycle: {whale_cfg.cycle_interval_ms}ms | "
            f"Sentiment every {sentiment_every_n} cycles "
            f"(~{sentiment_every_n * whale_cfg.cycle_interval_ms / 1000:.0f}s)"
        )

        # Start on-chain monitoring (primary signal source)
        ws_ok = await self.start_onchain_monitoring()
        if ws_ok:
            self.logger.info("On-chain whale tracking active (primary signal source)")
        else:
            self.logger.warning("On-chain monitoring unavailable, falling back to sentiment-only mode")

        # Restore persisted whale data from previous sessions
        if whale_cfg.enabled:
            loaded = self.whale_tracker.load_from_db()
            self.logger.info(
                f"Restored whale data: {loaded['wallets']} wallets, "
                f"{loaded['candidates']} candidates, {loaded['trades']} trades"
            )

        # Show initial status
        await self.show_status()

        while self.running:
            await self.run_fast_cycle()

            # Run slow sentiment collection on schedule
            if self._cycle_count % sentiment_every_n == 0:
                await self.run_sentiment_cycle()

            # Sleep for the fast cycle interval
            await asyncio.sleep(cycle_interval_s)

    async def stop(self) -> None:
        """Stop the bot."""
        self.running = False
        self.logger.info("Bot stopping...")

        # Persist whale data before shutdown
        if self.settings.trading.whale.enabled:
            saved = self.whale_tracker.save_to_db()
            self.logger.info(
                f"Saved whale data on shutdown: {saved['wallets']} wallets, "
                f"{saved['candidates']} candidates, {saved['trades']} trades"
            )

        # Cleanup on-chain components
        if self._pumpportal_connected and self.pumpportal_ws:
            await self.pumpportal_ws.disconnect()
        if self._ws_connected:
            await self.solana_ws.disconnect()
        await self.whale_tracker.stop()
        await self.new_token_detector.stop()
        await self.event_bus.stop()

        # End the trading session
        if hasattr(self, '_session_id') and self._session_id:
            try:
                portfolio = await self.trader.get_portfolio()
                self.db.end_session(self._session_id, portfolio.total_value_sol)
                self.logger.info(f"Ended trading session #{self._session_id} (final: {portfolio.total_value_sol:.4f} SOL)")
            except Exception as e:
                self.logger.error(f"Failed to end session: {e}")

        # Cleanup trading
        await self.pumpfun.close()
        self.logger.info("Bot stopped")

    async def show_status(self) -> None:
        """Display current bot status."""
        portfolio = await self.trader.get_portfolio()

        # Create status table
        table = Table(title="Whale Tracker Bot Status")
        table.add_column("Metric", style="cyan")
        table.add_column("Value", style="green")

        whale_cfg = self.settings.trading.whale
        table.add_row("Mode", self.mode.upper())
        table.add_row("Cycle Interval", f"{whale_cfg.cycle_interval_ms}ms")
        table.add_row("Cycles Run", str(self._cycle_count))
        table.add_row("Last Sentiment", str(self._last_collection or "Never"))
        pp_status = "[green]Connected[/green]" if self._pumpportal_connected else "[red]Off[/red]"
        ws_status = "[green]Connected[/green]" if self._ws_connected else "[red]Off[/red]"
        table.add_row("PumpPortal", pp_status)
        table.add_row("Solana WS", ws_status)
        table.add_row("", "")
        table.add_row("Available SOL", f"{portfolio.available_sol:.4f}")
        table.add_row("Positions Value", f"{portfolio.positions_value_sol:.4f}")
        table.add_row("Total Value", f"{portfolio.total_value_sol:.4f}")
        table.add_row("Total P&L", f"{portfolio.total_pnl_sol:+.4f} ({portfolio.total_pnl_percent:+.1f}%)")
        table.add_row("Open Positions", str(portfolio.positions_count))

        console.print(table)

        # Show whale tracker stats
        if self.settings.trading.whale.enabled:
            whale_stats = self.whale_tracker.get_stats()
            metric_stats = self.market_metrics.get_stats()
            detector_stats = self.new_token_detector.get_stats()

            whale_table = Table(title="Whale Tracking & On-Chain Metrics")
            whale_table.add_column("Metric", style="cyan")
            whale_table.add_column("Value", style="magenta")

            whale_table.add_row("Tracked Wallets", str(whale_stats.get("tracked_wallets", 0)))
            whale_table.add_row("Candidate Wallets", str(whale_stats.get("candidate_wallets", 0)))
            whale_table.add_row("Whale Buys Seen", str(whale_stats.get("whale_buys", 0)))
            whale_table.add_row("Whale Sells Seen", str(whale_stats.get("whale_sells", 0)))
            whale_table.add_row("Wallets Discovered", str(whale_stats.get("wallets_discovered", 0)))
            whale_table.add_row("", "")
            whale_table.add_row("Trades Recorded", str(metric_stats.get("trades_recorded", 0)))
            whale_table.add_row("Tokens Tracked", str(metric_stats.get("tokens_tracked", 0)))
            whale_table.add_row("Wallet Clusters", str(metric_stats.get("active_clusters", 0)))
            whale_table.add_row("Dev Wallets Known", str(metric_stats.get("dev_wallets", 0)))
            whale_table.add_row("Convergence Events", str(metric_stats.get("convergence_events", 0)))
            whale_table.add_row("", "")
            whale_table.add_row("New Tokens Detected", str(detector_stats.get("tokens_detected", 0)))
            whale_table.add_row("Graduations Detected", str(detector_stats.get("graduations_detected", 0)))
            whale_table.add_row("Pending Whale Signals", str(len(self._pending_whale_signals)))
            whale_table.add_row("Pending Grad Signals", str(len(self._pending_graduation_signals)))
            whale_table.add_row("Delayed Signals (waiting)", str(len(self._delayed_signals)))

            # PumpPortal stats
            if self.pumpportal_ws:
                pp_stats = self.pumpportal_ws.get_stats()
                whale_table.add_row("", "")
                whale_table.add_row("PP Messages", str(pp_stats.get("messages_received", 0)))
                whale_table.add_row("PP Creates", str(pp_stats.get("creates_received", 0)))
                whale_table.add_row("PP Trades", str(pp_stats.get("trades_received", 0)))
                whale_table.add_row("PP Migrations", str(pp_stats.get("migrations_received", 0)))
                whale_table.add_row("PP Token Subs", str(pp_stats.get("subscribed_tokens", 0)))
                whale_table.add_row("PP Wallet Subs", str(pp_stats.get("subscribed_wallets", 0)))

            console.print(whale_table)

            # Show top tracked wallets
            top_wallets = self.whale_tracker.get_top_wallets(n=5)
            if top_wallets:
                wallet_table = Table(title="Top Tracked Wallets")
                wallet_table.add_column("Wallet")
                wallet_table.add_column("Win Rate")
                wallet_table.add_column("Trades")
                wallet_table.add_column("P&L (SOL)")
                wallet_table.add_column("Source")

                for w in top_wallets:
                    wallet_table.add_row(
                        w.alias or f"{w.address[:8]}...",
                        f"{w.score.win_rate:.0%}",
                        str(w.score.total_trades),
                        f"{w.score.total_pnl_sol:+.4f}",
                        w.reason,
                    )

                console.print(wallet_table)

        # Show positions
        if portfolio.positions:
            pos_table = Table(title="Open Positions")
            pos_table.add_column("Token")
            pos_table.add_column("Amount")
            pos_table.add_column("Entry")
            pos_table.add_column("Current")
            pos_table.add_column("P&L")
            pos_table.add_column("Strategy")

            for pos in portfolio.positions:
                pnl_str = f"{pos.unrealized_pnl_sol:+.4f}" if pos.unrealized_pnl_sol else "N/A"
                current_str = f"{pos.current_price:.8f}" if pos.current_price else "N/A"

                pos_table.add_row(
                    pos.token_symbol,
                    f"{pos.amount_tokens:.2f}",
                    f"{pos.entry_price:.8f}",
                    current_str,
                    pnl_str,
                    pos.strategy,
                )

            console.print(pos_table)

        # Show trending tokens (from sentiment, secondary)
        trending = self.trend_detector.get_trending_tokens(limit=5)
        if trending:
            trend_table = Table(title="Trending Tokens (Social)")
            trend_table.add_column("Token")
            trend_table.add_column("Mentions")
            trend_table.add_column("Velocity")
            trend_table.add_column("Spike")

            for t in trending:
                spike_str = f"{t.spike_multiplier:.1f}x" if t.is_spiking else "-"
                trend_table.add_row(
                    t.token_symbol,
                    str(t.mention_count),
                    f"{t.velocity:.2f}/min",
                    spike_str,
                )

            console.print(trend_table)


def handle_signal(signum, frame):
    """Handle shutdown signals."""
    console.print("\n[yellow]Received shutdown signal, stopping...[/yellow]")
    raise KeyboardInterrupt


async def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Crypto Whale Tracker Trading Bot",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--paper",
        action="store_true",
        default=True,
        help="Run in paper trading mode (default)",
    )
    parser.add_argument(
        "--live",
        action="store_true",
        help="Run in live trading mode (NOT RECOMMENDED)",
    )
    parser.add_argument(
        "--status",
        action="store_true",
        help="Show current status and exit",
    )
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Reset paper trading state",
    )
    parser.add_argument(
        "--config",
        type=str,
        help="Path to config file",
    )

    args = parser.parse_args()

    # Determine mode
    mode = "live" if args.live else "paper"

    if args.live:
        console.print(
            Panel(
                "[bold red]WARNING: Live trading is NOT fully implemented![/bold red]\n\n"
                "Live trading with real funds carries significant risk.\n"
                "You could lose all your money.\n\n"
                "The bot will run in paper mode for safety.",
                title="Risk Warning",
            )
        )
        mode = "paper"

    # Reload settings if custom config provided
    if args.config:
        reload_settings(Path(args.config))

    # Initialize bot
    bot = WhaleTrackerBot(mode=mode)

    if args.reset:
        bot.trader.reset()
        console.print("[green]Paper trading state reset![/green]")
        return

    if args.status:
        await bot.show_status()
        return

    # Set up signal handlers
    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    # Print startup banner
    whale_cfg = bot.settings.trading.whale
    console.print(
        Panel(
            "[bold cyan]Whale Tracker Trading Bot[/bold cyan]\n\n"
            f"Mode: [yellow]{mode.upper()}[/yellow]\n"
            f"Cycle: [yellow]{whale_cfg.cycle_interval_ms}ms[/yellow]\n"
            f"PumpPortal: [yellow]{'ON' if whale_cfg.pumpportal_enabled else 'OFF'}[/yellow] (primary) | "
            f"Solana WS: [yellow]{'ON' if whale_cfg.solana_ws_enabled else 'OFF'}[/yellow] (secondary)\n"
            "Signal weights: Wallet 25% + Convergence 20% + Liquidity 15% + Size 15%\n"
            "               + Flow 10% + Volume 10% + Sentiment 5%\n"
            f"Graduation sniping: [yellow]{'ON' if whale_cfg.graduation_sniping_enabled else 'OFF'}[/yellow]\n"
            f"Emergency exits: Dev sell [yellow]{'ON' if whale_cfg.emergency_exit_on_dev_sell else 'OFF'}[/yellow] | "
            f"LP removal [yellow]{'ON' if whale_cfg.emergency_exit_on_lp_removal else 'OFF'}[/yellow]\n\n"
            "Press Ctrl+C to stop",
            title="Starting",
        )
    )

    # Dashboard setup
    server = None
    if bot.settings.dashboard.enabled:
        try:
            import uvicorn
            from dashboard import create_dashboard_app, start_ws_push_loop

            dash_cfg = bot.settings.dashboard
            dash_app, data_collector = create_dashboard_app(bot, dash_cfg)
            await data_collector.start()

            uvi_config = uvicorn.Config(
                dash_app,
                host=dash_cfg.host,
                port=dash_cfg.port,
                log_level="warning",
            )
            server = uvicorn.Server(uvi_config)

            console.print(
                f"[bold cyan]Dashboard: http://{dash_cfg.host}:{dash_cfg.port}[/bold cyan]"
            )
        except ImportError:
            console.print(
                "[yellow]Dashboard disabled: install fastapi and uvicorn "
                "(pip install fastapi uvicorn[standard])[/yellow]"
            )
            server = None

    try:
        if server is not None:
            await asyncio.gather(
                bot.run(),
                server.serve(),
                start_ws_push_loop(data_collector, dash_cfg),
            )
        else:
            await bot.run()
    except KeyboardInterrupt:
        console.print("\n[yellow]Shutting down...[/yellow]")
    finally:
        if server is not None:
            server.should_exit = True
        await bot.stop()

    console.print("[green]Bot stopped successfully[/green]")


if __name__ == "__main__":
    asyncio.run(main())

"""Collects and caches bot state for the web dashboard."""

import asyncio
import json
import time
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

from core.event_bus import Event, EventType
from utils.logger import get_logger

if TYPE_CHECKING:
    from config.settings import DashboardConfig

logger = get_logger("crypto_bot.dashboard")


class DashboardDataCollector:
    """Bridge between bot internal state and dashboard API."""

    def __init__(self, bot: Any, config: "DashboardConfig"):
        self.bot = bot
        self.config = config
        self._recent_events: deque[dict] = deque(maxlen=config.max_event_buffer)
        self._new_token_feed: deque[dict] = deque(maxlen=config.max_new_token_feed)
        self._equity_history: deque[dict] = deque(maxlen=1000)
        # Metric snapshots for progress reports (1 per minute, 24h of data)
        self._metric_snapshots: deque[dict] = deque(maxlen=1440)
        self._last_snapshot_time: float = 0
        self._last_equity_save_time: float = 0

        # Load persistent equity history from database on startup
        self._load_persistent_equity()

    def _load_persistent_equity(self):
        """Load equity history from database to seed the in-memory deque."""
        try:
            snapshots = self.bot.db.get_equity_history(hours=24)
            for snap in snapshots:
                ts = snap.timestamp
                if ts and ts.tzinfo is None:
                    ts = ts.replace(tzinfo=timezone.utc)
                self._equity_history.append({
                    "time": ts.isoformat() if ts else datetime.now(timezone.utc).isoformat(),
                    "value": snap.portfolio_value,
                })
            if snapshots:
                logger.info(f"Loaded {len(snapshots)} equity snapshots from database")
        except Exception as e:
            logger.warning(f"Could not load equity history from DB: {e}")

    def _save_equity_to_db(self, portfolio: Any):
        """Persist equity snapshot to database (every 30s)."""
        now = time.time()
        if now - self._last_equity_save_time < 30.0:
            return
        self._last_equity_save_time = now
        try:
            self.bot.db.add_equity_snapshot(
                portfolio_value=portfolio.total_value_sol,
                available_sol=portfolio.available_sol,
                positions_value=portfolio.positions_value_sol,
                total_pnl=portfolio.total_pnl_sol,
            )
        except Exception as e:
            logger.warning(f"Could not save equity snapshot: {e}")

    async def start(self):
        """Subscribe to EventBus for real-time events."""
        self.bot.event_bus.subscribe_all(self._handle_event)
        logger.info("Dashboard data collector started")

    async def _handle_event(self, event: Event):
        """Capture events into feed buffers."""
        event_data = {
            "type": event.event_type.value,
            "data": self._sanitize(event.data),
            "timestamp": event.timestamp.isoformat(),
            "source": event.source,
        }
        self._recent_events.appendleft(event_data)

        if event.event_type == EventType.NEW_TOKEN_DETECTED:
            self._new_token_feed.appendleft(event_data)

    def _sanitize(self, data: dict) -> dict:
        """Strip non-JSON-serializable values from event data."""
        safe = {}
        for key, value in data.items():
            if isinstance(value, (str, int, float, bool, type(None))):
                safe[key] = value
            elif isinstance(value, datetime):
                safe[key] = value.isoformat()
            elif isinstance(value, dict):
                safe[key] = self._sanitize(value)
            elif isinstance(value, (list, tuple)):
                safe[key] = [
                    v for v in value
                    if isinstance(v, (str, int, float, bool, type(None)))
                ]
        return safe

    def _record_metric_snapshot(
        self, portfolio: Any, whale_stats: dict, market_stats: dict,
        token_stats: dict, event_stats: dict,
    ) -> None:
        """Record a periodic metric snapshot for progress reports (every 60s)."""
        now = time.time()
        if now - self._last_snapshot_time < 60.0:
            return
        self._last_snapshot_time = now
        self._metric_snapshots.append({
            "time_epoch": now,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "portfolio_value": portfolio.total_value_sol,
            "available_sol": portfolio.available_sol,
            "positions_count": portfolio.positions_count,
            "total_pnl_sol": portfolio.total_pnl_sol,
            "total_pnl_percent": portfolio.total_pnl_percent,
            "whale_buys": whale_stats.get("whale_buys", 0),
            "whale_sells": whale_stats.get("whale_sells", 0),
            "tracked_wallets": whale_stats.get("tracked_wallets", 0),
            "wallets_discovered": whale_stats.get("wallets_discovered", 0),
            "convergence_events": market_stats.get("convergence_events", 0),
            "tokens_detected": token_stats.get("tokens_detected", 0),
            "graduations_detected": token_stats.get("graduations_detected", 0),
            "clusters": market_stats.get("active_clusters", 0),
            "dev_wallets": market_stats.get("dev_wallets", 0),
        })

    def _find_past_snapshot(self, target_epoch: float) -> dict | None:
        """Find the metric snapshot closest to (but before) target_epoch."""
        best = None
        for snap in self._metric_snapshots:
            if snap["time_epoch"] <= target_epoch:
                best = snap
            else:
                break
        return best

    async def generate_report(self, interval_minutes: int) -> dict:
        """Generate a progress report comparing current state to N minutes ago."""
        now = time.time()
        now_dt = datetime.now(timezone.utc)
        period_start_dt = now_dt - timedelta(minutes=interval_minutes)
        target_epoch = now - (interval_minutes * 60)

        # Current state
        portfolio = await self.bot.trader.get_portfolio()
        whale_stats = self.bot.whale_tracker.get_stats()
        market_stats = self.bot.market_metrics.get_stats()
        token_stats = self.bot.new_token_detector.get_stats()

        # Past baseline
        past = self._find_past_snapshot(target_epoch)

        # Trades during this interval
        trades = await asyncio.to_thread(
            self.bot.db.get_trades, mode="paper", limit=200
        )
        cutoff = period_start_dt
        interval_trades = []
        for t in trades:
            if t.created_at:
                t_time = t.created_at
                if t_time.tzinfo is None:
                    t_time = t_time.replace(tzinfo=timezone.utc)
                if t_time >= cutoff:
                    interval_trades.append(t)

        buys = [t for t in interval_trades if t.trade_type == "BUY"]
        sells = [t for t in interval_trades if t.trade_type == "SELL"]

        # Compute deltas
        if past:
            value_change = portfolio.total_value_sol - past["portfolio_value"]
            pnl_change = portfolio.total_pnl_sol - past["total_pnl_sol"]
            whale_buys_delta = whale_stats.get("whale_buys", 0) - past["whale_buys"]
            whale_sells_delta = whale_stats.get("whale_sells", 0) - past["whale_sells"]
            wallets_delta = whale_stats.get("wallets_discovered", 0) - past["wallets_discovered"]
            convergence_delta = market_stats.get("convergence_events", 0) - past["convergence_events"]
            tokens_delta = token_stats.get("tokens_detected", 0) - past["tokens_detected"]
            grads_delta = token_stats.get("graduations_detected", 0) - past["graduations_detected"]
        else:
            value_change = 0.0
            pnl_change = 0.0
            whale_buys_delta = whale_stats.get("whale_buys", 0)
            whale_sells_delta = whale_stats.get("whale_sells", 0)
            wallets_delta = whale_stats.get("wallets_discovered", 0)
            convergence_delta = market_stats.get("convergence_events", 0)
            tokens_delta = token_stats.get("tokens_detected", 0)
            grads_delta = token_stats.get("graduations_detected", 0)

        # Interval label
        if interval_minutes >= 1440:
            interval_label = "Daily"
        elif interval_minutes >= 60:
            interval_label = f"{interval_minutes // 60}h"
        else:
            interval_label = f"{interval_minutes}min"

        # Build sections
        sections = {
            "portfolio": {
                "value": portfolio.total_value_sol,
                "value_change": round(value_change, 6),
                "pnl": portfolio.total_pnl_sol,
                "pnl_change": round(pnl_change, 6),
                "pnl_percent": portfolio.total_pnl_percent,
                "positions_count": portfolio.positions_count,
                "available_sol": portfolio.available_sol,
            },
            "trading": {
                "buys": len(buys),
                "sells": len(sells),
                "buy_details": [
                    f"{t.token_symbol} ({t.amount_sol:.4f} SOL)" for t in buys
                ],
                "sell_details": [
                    f"{t.token_symbol} ({t.amount_sol:.4f} SOL)" for t in sells
                ],
                "net_sol": round(
                    sum(t.amount_sol for t in sells) - sum(t.amount_sol for t in buys), 6
                ),
            },
            "whale": {
                "buys_delta": whale_buys_delta,
                "sells_delta": whale_sells_delta,
                "new_wallets": wallets_delta,
                "tracked_total": whale_stats.get("tracked_wallets", 0),
                "convergence_delta": convergence_delta,
            },
            "market": {
                "new_tokens": tokens_delta,
                "graduations": grads_delta,
                "clusters": market_stats.get("active_clusters", 0),
                "dev_wallets": market_stats.get("dev_wallets", 0),
            },
            "signals": {
                "delayed": len(self.bot._delayed_signals),
                "entry_delay_s": self.bot.settings.trading.whale.entry_delay_seconds,
            },
            "positions": [
                {
                    "symbol": p.token_symbol,
                    "entry_sol": p.entry_amount_sol,
                    "current_value": p.current_value_sol,
                    "pnl_sol": p.unrealized_pnl_sol,
                    "pnl_percent": p.unrealized_pnl_percent,
                }
                for p in portfolio.positions
            ],
        }

        summary = self._generate_summary(sections, past is not None)

        return {
            "timestamp": now_dt.isoformat(),
            "interval_minutes": interval_minutes,
            "interval_label": interval_label,
            "period_start": period_start_dt.isoformat(),
            "period_end": now_dt.isoformat(),
            "has_baseline": past is not None,
            "sections": sections,
            "summary": summary,
        }

    def _generate_summary(self, sections: dict, has_baseline: bool) -> str:
        """Generate a natural-language summary from report sections."""
        parts = []
        t = sections["trading"]
        w = sections["whale"]
        p = sections["portfolio"]
        m = sections["market"]

        # Trading activity
        if t["buys"] == 0 and t["sells"] == 0:
            parts.append("No trades executed this period")
        else:
            trade_parts = []
            if t["buys"] > 0:
                trade_parts.append(f"{t['buys']} buy{'s' if t['buys'] > 1 else ''}")
            if t["sells"] > 0:
                trade_parts.append(f"{t['sells']} sell{'s' if t['sells'] > 1 else ''}")
            parts.append(f"Trading: {', '.join(trade_parts)}")

        # Portfolio change
        if has_baseline and abs(p["value_change"]) > 0.0001:
            direction = "up" if p["value_change"] > 0 else "down"
            parts.append(f"Portfolio {direction} {abs(p['value_change']):.4f} SOL")

        # Convergence (most interesting signal)
        if w["convergence_delta"] > 0:
            parts.append(
                f"{w['convergence_delta']} convergence event{'s' if w['convergence_delta'] > 1 else ''} detected"
            )
        elif t["buys"] == 0:
            parts.append("No convergence signals - strict filters active")

        # Whale discovery
        if w["new_wallets"] > 0:
            parts.append(f"{w['new_wallets']} new wallet{'s' if w['new_wallets'] > 1 else ''} discovered")

        # Market activity
        if m["new_tokens"] > 0:
            parts.append(f"{m['new_tokens']} new tokens detected")
        if m["graduations"] > 0:
            parts.append(f"{m['graduations']} graduation{'s' if m['graduations'] > 1 else ''}")

        # Position status
        pos = sections["positions"]
        if pos:
            total_pnl = sum(x["pnl_sol"] for x in pos)
            pnl_word = "profit" if total_pnl >= 0 else "loss"
            parts.append(
                f"Holding {len(pos)} position{'s' if len(pos) > 1 else ''} ({abs(total_pnl):.4f} SOL {pnl_word})"
            )

        return ". ".join(parts) + "."

    def _serialize_portfolio(self, portfolio: Any) -> dict:
        """Serialize PortfolioSummary to JSON-safe dict."""
        positions = []
        for p in portfolio.positions:
            positions.append({
                "token_symbol": p.token_symbol,
                "token_address": p.token_address,
                "amount_tokens": p.amount_tokens,
                "entry_price": p.entry_price,
                "entry_amount_sol": p.entry_amount_sol,
                "current_price": p.current_price,
                "current_value_sol": p.current_value_sol,
                "unrealized_pnl_sol": p.unrealized_pnl_sol,
                "unrealized_pnl_percent": p.unrealized_pnl_percent,
                "strategy": p.strategy,
                "opened_at": p.opened_at.isoformat() if p.opened_at else None,
            })
        return {
            "total_value_sol": portfolio.total_value_sol,
            "available_sol": portfolio.available_sol,
            "positions_value_sol": portfolio.positions_value_sol,
            "positions_count": portfolio.positions_count,
            "total_pnl_sol": portfolio.total_pnl_sol,
            "total_pnl_percent": portfolio.total_pnl_percent,
            "positions": positions,
        }

    def _serialize_trade(self, trade: Any) -> dict:
        """Serialize a Trade ORM object."""
        return {
            "id": trade.id,
            "token_symbol": trade.token_symbol,
            "token_address": trade.token_address,
            "trade_type": trade.trade_type,
            "mode": trade.mode,
            "strategy": trade.strategy,
            "amount_sol": trade.amount_sol,
            "amount_tokens": trade.amount_tokens,
            "price": trade.price,
            "fee_sol": trade.fee_sol,
            "status": trade.status,
            "created_at": trade.created_at.isoformat() if trade.created_at else None,
        }

    def _serialize_wallet(self, wallet: Any) -> dict:
        """Serialize a TrackedWallet."""
        return {
            "address": wallet.address[:8] + "...",
            "alias": wallet.alias,
            "reason": wallet.reason,
            "win_rate": wallet.score.win_rate,
            "total_trades": wallet.score.total_trades,
            "total_pnl_sol": wallet.score.total_pnl_sol,
            "avg_win_multiplier": wallet.score.avg_win_multiplier,
            "best_trade_pnl": wallet.score.best_trade_pnl,
            "is_active": wallet.is_active,
        }

    def _serialize_perf(self, perf: Any) -> dict:
        """Serialize a Performance ORM object."""
        return {
            "date": perf.date.isoformat() if perf.date else None,
            "mode": perf.mode,
            "total_trades": perf.total_trades,
            "winning_trades": perf.winning_trades,
            "losing_trades": perf.losing_trades,
            "total_profit_sol": perf.total_profit_sol,
            "total_loss_sol": perf.total_loss_sol,
            "net_pnl_sol": perf.net_pnl_sol,
            "portfolio_value_sol": perf.portfolio_value_sol,
        }

    async def get_full_snapshot(self) -> dict:
        """Build complete dashboard state snapshot (called on page load)."""
        portfolio = await self.bot.trader.get_portfolio()
        trades = await asyncio.to_thread(
            self.bot.db.get_trades, mode="paper", limit=self.config.max_recent_trades
        )
        whale_stats = self.bot.whale_tracker.get_stats()
        top_wallets = self.bot.whale_tracker.get_top_wallets(n=10)
        market_stats = self.bot.market_metrics.get_stats()
        token_stats = self.bot.new_token_detector.get_stats()
        event_stats = self.bot.event_bus.get_stats()
        perf_history = await asyncio.to_thread(
            self.bot.db.get_performance, mode="paper", days=30
        )

        # Record equity point
        self._equity_history.append({
            "time": datetime.now(timezone.utc).isoformat(),
            "value": portfolio.total_value_sol,
        })

        return {
            "portfolio": self._serialize_portfolio(portfolio),
            "trades": [self._serialize_trade(t) for t in trades],
            "whale_stats": whale_stats,
            "top_wallets": [self._serialize_wallet(w) for w in top_wallets],
            "market_stats": market_stats,
            "token_stats": token_stats,
            "event_stats": event_stats,
            "performance_history": [self._serialize_perf(p) for p in perf_history],
            "equity_history": list(self._equity_history),
            "bot_state": {
                "cycle_count": self.bot._cycle_count,
                "pumpportal_connected": self.bot._pumpportal_connected,
                "ws_connected": self.bot._ws_connected,
                "mode": self.bot.mode,
                "cycle_interval_ms": self.bot.settings.trading.whale.cycle_interval_ms,
                "delayed_signals": len(self.bot._delayed_signals),
                "entry_delay_seconds": self.bot.settings.trading.whale.entry_delay_seconds,
            },
            "recent_events": list(self._recent_events),
            "new_token_feed": list(self._new_token_feed),
        }

    async def get_update_snapshot(self) -> dict:
        """Build lightweight snapshot for WebSocket push."""
        portfolio = await self.bot.trader.get_portfolio()
        whale_stats = self.bot.whale_tracker.get_stats()
        market_stats = self.bot.market_metrics.get_stats()
        token_stats = self.bot.new_token_detector.get_stats()
        event_stats = self.bot.event_bus.get_stats()

        # Record metric snapshot for progress reports (every 60s)
        self._record_metric_snapshot(portfolio, whale_stats, market_stats, token_stats, event_stats)

        # Record equity point
        self._equity_history.append({
            "time": datetime.now(timezone.utc).isoformat(),
            "value": portfolio.total_value_sol,
        })

        # Persist equity snapshot to database (every 30s)
        self._save_equity_to_db(portfolio)

        # Also grab latest trades for live updates
        trades = await asyncio.to_thread(
            self.bot.db.get_trades, mode="paper", limit=10
        )

        return {
            "portfolio": self._serialize_portfolio(portfolio),
            "trades": [self._serialize_trade(t) for t in trades],
            "whale_stats": whale_stats,
            "market_stats": market_stats,
            "token_stats": token_stats,
            "event_stats": event_stats,
            "bot_state": {
                "cycle_count": self.bot._cycle_count,
                "pumpportal_connected": self.bot._pumpportal_connected,
                "ws_connected": self.bot._ws_connected,
                "delayed_signals": len(self.bot._delayed_signals),
            },
            "recent_events": list(self._recent_events)[:20],
            "new_token_feed": list(self._new_token_feed)[:10],
            "equity_history": list(self._equity_history),
        }

    def _serialize_closed_trade(self, ct: Any) -> dict:
        """Serialize a ClosedTrade ORM object."""
        # Parse signal reasons from JSON
        reasons = []
        if ct.signal_reasons:
            try:
                reasons = json.loads(ct.signal_reasons)
            except (json.JSONDecodeError, TypeError):
                reasons = []

        # Build trading site URL
        token_addr = ct.token_address or ""
        if ct.platform == "raydium":
            trade_url = f"https://jup.ag/swap/SOL-{token_addr}" if token_addr else ""
        else:
            trade_url = f"https://pump.fun/coin/{token_addr}" if token_addr else ""

        return {
            "id": ct.id,
            "token_symbol": ct.token_symbol,
            "token_address": ct.token_address,
            "platform": ct.platform or "pumpfun",
            "trade_url": trade_url,
            "strategy": ct.strategy,
            "entry_price": ct.entry_price,
            "exit_price": ct.exit_price,
            "entry_amount_sol": ct.entry_amount_sol,
            "exit_amount_sol": ct.exit_amount_sol,
            "pnl_sol": ct.pnl_sol,
            "pnl_percent": ct.pnl_percent,
            "hold_time_seconds": ct.hold_time_seconds,
            "signal_reasons": reasons,
            "exit_reason": ct.exit_reason,
            "entry_time": ct.entry_time.isoformat() if ct.entry_time else None,
            "exit_time": ct.exit_time.isoformat() if ct.exit_time else None,
        }

    def get_closed_trades(self, limit: int = 50, offset: int = 0) -> list[dict]:
        """Get paginated closed trade history."""
        trades = self.bot.db.get_closed_trades(limit=limit, offset=offset)
        return [self._serialize_closed_trade(t) for t in trades]

    def get_closed_trades_count(self) -> int:
        """Get total number of closed trades."""
        return self.bot.db.get_closed_trades_count()

    def get_persistent_equity(self, hours: int = 24) -> list[dict]:
        """Get equity history from database."""
        snapshots = self.bot.db.get_equity_history(hours=hours)
        result = []
        for snap in snapshots:
            ts = snap.timestamp
            if ts and ts.tzinfo is None:
                ts = ts.replace(tzinfo=timezone.utc)
            result.append({
                "time": ts.isoformat() if ts else None,
                "value": snap.portfolio_value,
                "available_sol": snap.available_sol,
                "positions_value": snap.positions_value,
                "total_pnl": snap.total_pnl,
            })
        return result

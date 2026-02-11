"""Whale wallet tracker for following profitable traders."""

import asyncio
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any, Optional

from core.event_bus import EventBus, EventType, get_event_bus
from storage.cache import FastCache, get_cache
from utils.logger import get_logger

if TYPE_CHECKING:
    from storage.database import Database

logger = get_logger("crypto_bot.whale_tracker")


def _ensure_aware(dt: Optional[datetime]) -> Optional[datetime]:
    """Ensure a datetime is timezone-aware (SQLite returns naive datetimes)."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt


@dataclass
class WalletTrade:
    """A trade made by a tracked wallet."""

    wallet: str
    token_mint: str
    is_buy: bool
    sol_amount: float
    token_amount: Optional[float] = None
    signature: str = ""
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    pnl_sol: Optional[float] = None  # Set when trade is closed


@dataclass
class WalletScore:
    """Performance score for a tracked wallet."""

    wallet: str
    total_trades: int = 0
    winning_trades: int = 0
    total_pnl_sol: float = 0.0
    avg_hold_time_minutes: float = 0.0
    last_trade_at: Optional[datetime] = None
    # Win magnitude tracking (how big are the wins?)
    _win_pnls: list[float] = field(default_factory=list, repr=False)
    best_trade_pnl: float = 0.0

    @property
    def win_rate(self) -> float:
        """Calculate win rate (0-1)."""
        if self.total_trades == 0:
            return 0.0
        return self.winning_trades / self.total_trades

    @property
    def avg_win_multiplier(self) -> float:
        """Average ROI multiplier on winning trades (e.g. 2.5 = 2.5x avg return).

        Returns 1.0 (breakeven) if no winning trades recorded.
        """
        if not self._win_pnls:
            return 1.0
        avg_win = sum(self._win_pnls) / len(self._win_pnls)
        # Estimate multiplier based on avg win relative to a baseline position
        # If avg_win is 0.5 SOL on a ~1 SOL position, that's ~1.5x
        # We store raw PnL, so approximate assuming ~1 SOL avg position
        return 1.0 + avg_win

    @property
    def is_profitable(self) -> bool:
        """Check if wallet is overall profitable."""
        return self.total_pnl_sol > 0


@dataclass
class TrackedWallet:
    """A wallet being tracked."""

    address: str
    alias: Optional[str] = None
    reason: str = "manual"  # "manual", "auto_discovered", "known_whale"
    score: WalletScore = field(default_factory=lambda: WalletScore(wallet=""))
    added_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    is_active: bool = True

    def __post_init__(self):
        if not self.score.wallet:
            self.score = WalletScore(wallet=self.address)


class WhaleTracker:
    """
    Tracks profitable wallets and monitors their transactions.

    Features:
    - Maintain a list of wallets to track
    - Auto-discover profitable wallets
    - Monitor wallet transactions in real-time
    - Score wallets by performance
    - Emit WHALE_BUY/WHALE_SELL events
    """

    def __init__(
        self,
        event_bus: Optional[EventBus] = None,
        cache: Optional[FastCache] = None,
        db: Optional["Database"] = None,
        initial_wallets: Optional[list[str]] = None,
        auto_discover: bool = True,
        min_win_rate: float = 0.6,
        min_trades_for_score: int = 5,
        discovery_profit_threshold: float = 0.2,
    ):
        """
        Initialize the whale tracker.

        Args:
            event_bus: Event bus for publishing events
            cache: Cache for performance
            db: Database for persisting wallet data across restarts
            initial_wallets: List of wallet addresses to track initially
            auto_discover: Enable automatic discovery of profitable wallets
            min_win_rate: Minimum win rate to keep tracking a wallet
            min_trades_for_score: Minimum trades before scoring a wallet
            discovery_profit_threshold: Minimum profit to consider for discovery
        """
        self._event_bus = event_bus or get_event_bus()
        self._cache = cache or get_cache()
        self._db = db
        self._auto_discover = auto_discover
        self._min_win_rate = min_win_rate
        self._min_trades = min_trades_for_score
        self._discovery_threshold = discovery_profit_threshold

        # Tracked wallets
        self._wallets: dict[str, TrackedWallet] = {}

        # Recent trades for each wallet (for P&L calculation)
        self._wallet_trades: dict[str, list[WalletTrade]] = {}

        # Candidate wallets being evaluated for discovery
        self._candidates: dict[str, WalletScore] = {}

        self._running = False
        self._stats = {
            "whale_buys": 0,
            "whale_sells": 0,
            "wallets_discovered": 0,
            "wallets_removed": 0,
        }

        # Add initial wallets
        if initial_wallets:
            for wallet in initial_wallets:
                self.add_wallet(wallet, reason="initial")

    def add_wallet(
        self,
        address: str,
        alias: Optional[str] = None,
        reason: str = "manual",
    ) -> TrackedWallet:
        """
        Add a wallet to track.

        Args:
            address: Wallet public key
            alias: Optional friendly name
            reason: Why this wallet is being tracked

        Returns:
            TrackedWallet instance
        """
        if address in self._wallets:
            return self._wallets[address]

        wallet = TrackedWallet(
            address=address,
            alias=alias,
            reason=reason,
        )
        self._wallets[address] = wallet
        self._wallet_trades[address] = []

        logger.info(f"Added wallet to track: {alias or address[:8]}... ({reason})")
        return wallet

    def remove_wallet(self, address: str) -> bool:
        """
        Remove a wallet from tracking.

        Args:
            address: Wallet public key

        Returns:
            True if removed, False if not found
        """
        if address not in self._wallets:
            return False

        wallet = self._wallets.pop(address)
        self._wallet_trades.pop(address, None)
        self._stats["wallets_removed"] += 1

        logger.info(f"Removed wallet from tracking: {wallet.alias or address[:8]}...")
        return True

    def get_wallet(self, address: str) -> Optional[TrackedWallet]:
        """Get a tracked wallet by address."""
        return self._wallets.get(address)

    def get_all_wallets(self) -> list[TrackedWallet]:
        """Get all tracked wallets."""
        return list(self._wallets.values())

    def get_top_wallets(self, n: int = 10) -> list[TrackedWallet]:
        """
        Get top N wallets by performance.

        Args:
            n: Number of wallets to return

        Returns:
            List of top performing wallets
        """
        scored = [
            w for w in self._wallets.values()
            if w.score.total_trades >= self._min_trades
        ]
        scored.sort(key=lambda w: (w.score.win_rate, w.score.total_pnl_sol), reverse=True)
        return scored[:n]

    def is_tracked_wallet(self, address: str) -> bool:
        """Check if a wallet is being tracked."""
        return address in self._wallets

    async def start(self) -> None:
        """Start the whale tracker."""
        self._running = True
        logger.info(f"Whale tracker started with {len(self._wallets)} wallets")

    async def stop(self) -> None:
        """Stop the whale tracker."""
        self._running = False
        logger.info("Whale tracker stopped")

    async def handle_transaction(
        self,
        wallet: str,
        token_mint: str,
        is_buy: bool,
        sol_amount: float,
        token_amount: Optional[float] = None,
        signature: str = "",
    ) -> None:
        """
        Handle a transaction from a wallet.

        Called when we detect a transaction from any wallet.
        If the wallet is tracked, emit whale events.
        If auto-discovery is enabled, evaluate non-tracked wallets.

        Args:
            wallet: Wallet address
            token_mint: Token being traded
            is_buy: True for buy, False for sell
            sol_amount: Amount in SOL
            token_amount: Amount of tokens (if known)
            signature: Transaction signature
        """
        if not self._running:
            return

        trade = WalletTrade(
            wallet=wallet,
            token_mint=token_mint,
            is_buy=is_buy,
            sol_amount=sol_amount,
            token_amount=token_amount,
            signature=signature,
        )

        # Handle tracked wallets
        if wallet in self._wallets:
            await self._handle_whale_trade(trade)

        # Handle auto-discovery
        elif self._auto_discover:
            await self._evaluate_candidate(trade)

    async def _handle_whale_trade(self, trade: WalletTrade) -> None:
        """Handle a trade from a tracked wallet."""
        wallet = self._wallets[trade.wallet]

        # Record trade
        if trade.wallet not in self._wallet_trades:
            self._wallet_trades[trade.wallet] = []
        self._wallet_trades[trade.wallet].append(trade)

        # Keep only recent trades (last 100)
        if len(self._wallet_trades[trade.wallet]) > 100:
            self._wallet_trades[trade.wallet] = self._wallet_trades[trade.wallet][-100:]

        # Update score
        wallet.score.total_trades += 1
        wallet.score.last_trade_at = trade.timestamp

        # Emit event
        event_type = EventType.WHALE_BUY if trade.is_buy else EventType.WHALE_SELL

        if trade.is_buy:
            self._stats["whale_buys"] += 1
        else:
            self._stats["whale_sells"] += 1

        await self._event_bus.publish_new(
            event_type,
            data={
                "wallet": trade.wallet,
                "wallet_alias": wallet.alias,
                "token_mint": trade.token_mint,
                "sol_amount": trade.sol_amount,
                "token_amount": trade.token_amount,
                "signature": trade.signature,
                "wallet_score": {
                    "win_rate": wallet.score.win_rate,
                    "total_pnl": wallet.score.total_pnl_sol,
                    "total_trades": wallet.score.total_trades,
                },
            },
            source="whale_tracker",
        )

        logger.info(
            f"Whale {'buy' if trade.is_buy else 'sell'}: "
            f"{wallet.alias or trade.wallet[:8]}... "
            f"{trade.sol_amount:.2f} SOL on {trade.token_mint[:8]}..."
        )

    async def _evaluate_candidate(self, trade: WalletTrade) -> None:
        """Evaluate a non-tracked wallet for potential auto-discovery."""
        wallet = trade.wallet

        # Initialize candidate score if needed
        if wallet not in self._candidates:
            self._candidates[wallet] = WalletScore(wallet=wallet)

        score = self._candidates[wallet]
        score.total_trades += 1
        score.last_trade_at = trade.timestamp

        # Simple heuristic: if we see profitable sells, track the wallet
        if not trade.is_buy and trade.sol_amount >= self._discovery_threshold:
            score.winning_trades += 1
            score.total_pnl_sol += trade.sol_amount * 0.1  # Estimate 10% profit

        # Check if wallet qualifies for tracking
        if score.total_trades >= self._min_trades and score.win_rate >= self._min_win_rate:
            tracked = self.add_wallet(wallet, reason="auto_discovered")
            # Transfer candidate score to tracked wallet (preserves win rate/PnL)
            tracked.score = score
            self._stats["wallets_discovered"] += 1

            # Remove from candidates
            del self._candidates[wallet]

            logger.info(
                f"Auto-discovered whale wallet: {wallet[:8]}... "
                f"(win rate: {score.win_rate:.0%}, trades: {score.total_trades})"
            )

        # Clean up old candidates (keep only last 1000)
        if len(self._candidates) > 1000:
            # Sort by last trade time and remove oldest
            sorted_candidates = sorted(
                self._candidates.items(),
                key=lambda x: x[1].last_trade_at or datetime.min.replace(tzinfo=timezone.utc),
            )
            for wallet_addr, _ in sorted_candidates[:500]:
                del self._candidates[wallet_addr]

    async def update_wallet_pnl(
        self,
        wallet: str,
        token_mint: str,
        pnl_sol: float,
    ) -> None:
        """
        Update P&L for a wallet's trade.

        Call this when a position is closed to update the wallet's score.

        Args:
            wallet: Wallet address
            token_mint: Token that was traded
            pnl_sol: Profit/loss in SOL
        """
        if wallet not in self._wallets:
            return

        tracked = self._wallets[wallet]
        tracked.score.total_pnl_sol += pnl_sol

        if pnl_sol > 0:
            tracked.score.winning_trades += 1
            tracked.score._win_pnls.append(pnl_sol)
            # Keep only last 50 wins to bound memory
            if len(tracked.score._win_pnls) > 50:
                tracked.score._win_pnls = tracked.score._win_pnls[-50:]
            if pnl_sol > tracked.score.best_trade_pnl:
                tracked.score.best_trade_pnl = pnl_sol

        logger.debug(
            f"Updated P&L for {tracked.alias or wallet[:8]}...: "
            f"{pnl_sol:+.4f} SOL (total: {tracked.score.total_pnl_sol:+.4f}, "
            f"avg_win_mult: {tracked.score.avg_win_multiplier:.2f}x)"
        )

    def prune_underperformers(self) -> int:
        """
        Remove wallets that are underperforming.

        Returns:
            Number of wallets removed
        """
        removed = 0
        to_remove = []

        for address, wallet in self._wallets.items():
            # Skip recently added wallets
            if wallet.score.total_trades < self._min_trades:
                continue

            # Skip manual/known whales
            if wallet.reason in ("manual", "known_whale"):
                continue

            # Remove if below threshold
            if wallet.score.win_rate < self._min_win_rate:
                to_remove.append(address)

        for address in to_remove:
            self.remove_wallet(address)
            removed += 1

        if removed > 0:
            logger.info(f"Pruned {removed} underperforming wallets")

        return removed

    def get_stats(self) -> dict[str, Any]:
        """Get tracker statistics."""
        return {
            **self._stats,
            "tracked_wallets": len(self._wallets),
            "candidate_wallets": len(self._candidates),
        }

    # ── Persistence ────────────────────────────────────────────────

    def save_to_db(self) -> dict[str, int]:
        """Persist all in-memory wallet data to the database."""
        if not self._db:
            return {"wallets": 0, "candidates": 0, "trades": 0}

        # Serialize promoted wallets
        wallet_dicts = []
        for addr, tw in self._wallets.items():
            wallet_dicts.append({
                "address": addr,
                "alias": tw.alias,
                "reason": tw.reason,
                "is_active": tw.is_active,
                "is_candidate": False,
                "total_trades": tw.score.total_trades,
                "winning_trades": tw.score.winning_trades,
                "total_pnl_sol": tw.score.total_pnl_sol,
                "avg_hold_time_minutes": tw.score.avg_hold_time_minutes,
                "last_trade_at": tw.score.last_trade_at,
                "best_trade_pnl": tw.score.best_trade_pnl,
                "win_pnls": tw.score._win_pnls,
                "added_at": tw.added_at,
            })

        # Serialize candidates
        candidate_dicts = []
        for addr, score in self._candidates.items():
            candidate_dicts.append({
                "address": addr,
                "alias": None,
                "reason": "candidate",
                "is_active": True,
                "is_candidate": True,
                "total_trades": score.total_trades,
                "winning_trades": score.winning_trades,
                "total_pnl_sol": score.total_pnl_sol,
                "avg_hold_time_minutes": score.avg_hold_time_minutes,
                "last_trade_at": score.last_trade_at,
                "best_trade_pnl": score.best_trade_pnl,
                "win_pnls": score._win_pnls,
                "added_at": None,
            })

        self._db.save_tracked_wallets(wallet_dicts + candidate_dicts)

        # Serialize trades
        trade_dicts = []
        for addr, trades in self._wallet_trades.items():
            for t in trades:
                trade_dicts.append({
                    "wallet_address": t.wallet,
                    "token_mint": t.token_mint,
                    "is_buy": t.is_buy,
                    "sol_amount": t.sol_amount,
                    "token_amount": t.token_amount,
                    "signature": t.signature,
                    "timestamp": t.timestamp,
                    "pnl_sol": t.pnl_sol,
                })

        trade_count = self._db.save_wallet_trades(trade_dicts)

        result = {
            "wallets": len(wallet_dicts),
            "candidates": len(candidate_dicts),
            "trades": trade_count,
        }
        logger.info(
            f"Saved whale data: {result['wallets']} wallets, "
            f"{result['candidates']} candidates, {result['trades']} new trades"
        )
        return result

    def load_from_db(self) -> dict[str, int]:
        """Load persisted wallet data from database into in-memory dicts."""
        if not self._db:
            return {"wallets": 0, "candidates": 0, "trades": 0}

        # Load promoted wallets
        wallet_rows = self._db.load_tracked_wallets(is_candidate=False)
        for row in wallet_rows:
            win_pnls = json.loads(row.win_pnls_json) if row.win_pnls_json else []
            score = WalletScore(
                wallet=row.address,
                total_trades=row.total_trades,
                winning_trades=row.winning_trades,
                total_pnl_sol=row.total_pnl_sol,
                avg_hold_time_minutes=row.avg_hold_time_minutes,
                last_trade_at=_ensure_aware(row.last_trade_at),
                best_trade_pnl=row.best_trade_pnl,
                _win_pnls=win_pnls,
            )
            tw = TrackedWallet(
                address=row.address,
                alias=row.alias,
                reason=row.reason,
                score=score,
                added_at=_ensure_aware(row.added_at) or datetime.now(timezone.utc),
                is_active=row.is_active,
            )
            self._wallets[row.address] = tw
            if row.address not in self._wallet_trades:
                self._wallet_trades[row.address] = []

        # Load candidates
        candidate_rows = self._db.load_tracked_wallets(is_candidate=True)
        for row in candidate_rows:
            win_pnls = json.loads(row.win_pnls_json) if row.win_pnls_json else []
            score = WalletScore(
                wallet=row.address,
                total_trades=row.total_trades,
                winning_trades=row.winning_trades,
                total_pnl_sol=row.total_pnl_sol,
                avg_hold_time_minutes=row.avg_hold_time_minutes,
                last_trade_at=_ensure_aware(row.last_trade_at),
                best_trade_pnl=row.best_trade_pnl,
                _win_pnls=win_pnls,
            )
            self._candidates[row.address] = score

        # Load trades
        trade_count = 0
        all_trades = self._db.load_all_wallet_trades()
        for addr, trade_rows in all_trades.items():
            trade_list = []
            for row in trade_rows:
                trade_list.append(WalletTrade(
                    wallet=row.wallet_address,
                    token_mint=row.token_mint,
                    is_buy=row.is_buy,
                    sol_amount=row.sol_amount,
                    token_amount=row.token_amount,
                    signature=row.signature,
                    timestamp=_ensure_aware(row.timestamp) or datetime.now(timezone.utc),
                    pnl_sol=row.pnl_sol,
                ))
                trade_count += 1
            self._wallet_trades[addr] = trade_list

        # Restore discovered count from loaded data
        self._stats["wallets_discovered"] = sum(
            1 for w in self._wallets.values() if w.reason == "auto_discovered"
        )

        logger.info(
            f"Loaded whale data: {len(wallet_rows)} wallets, "
            f"{len(candidate_rows)} candidates, {trade_count} trades"
        )
        return {
            "wallets": len(wallet_rows),
            "candidates": len(candidate_rows),
            "trades": trade_count,
        }

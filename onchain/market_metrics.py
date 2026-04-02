"""Real-time on-chain market metrics aggregation.

Tracks per-token and per-wallet metrics from the live transaction stream:
- Token flow (buy/sell pressure ratio)
- Multi-wallet convergence (multiple whales buying same token)
- Dev wallet registry (creator addresses for each token)
- Token age tracking
- Wallet cluster detection (co-occurrence analysis)
"""

import time
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Optional

from utils.logger import get_logger

logger = get_logger("crypto_bot.market_metrics")


@dataclass
class TokenFlow:
    """Buy/sell pressure snapshot for a token."""

    token_mint: str
    buy_volume_sol: float = 0.0
    sell_volume_sol: float = 0.0
    buy_count: int = 0
    sell_count: int = 0

    @property
    def total_volume_sol(self) -> float:
        return self.buy_volume_sol + self.sell_volume_sol

    @property
    def buy_ratio(self) -> float:
        """Ratio of buy volume to total volume (0-1). >0.5 = buy pressure."""
        if self.total_volume_sol == 0:
            return 0.5
        return self.buy_volume_sol / self.total_volume_sol

    @property
    def net_flow_sol(self) -> float:
        """Net flow: positive = net buying, negative = net selling."""
        return self.buy_volume_sol - self.sell_volume_sol


@dataclass
class ConvergenceEvent:
    """Multiple wallets buying the same token within a time window."""

    token_mint: str
    token_symbol: str
    wallets: list[str]
    total_sol: float
    first_buy_at: datetime
    last_buy_at: datetime

    @property
    def wallet_count(self) -> int:
        return len(self.wallets)


@dataclass
class _TradeRecord:
    """Internal: a single trade in the sliding window."""

    wallet: str
    token_mint: str
    token_symbol: str
    is_buy: bool
    sol_amount: float
    token_amount: float  # needed for price derivation (sol/token)
    timestamp: float  # time.time() for fast comparison


class MarketMetrics:
    """
    Aggregates real-time on-chain metrics from the transaction stream.

    Fed by the main bot's WebSocket handlers on every parsed trade.
    Queried by the signal generator for scoring factors.
    """

    def __init__(
        self,
        flow_window_s: int = 300,
        convergence_window_s: int = 300,
        convergence_min_wallets: int = 2,
        cluster_cooccurrence_window_s: int = 60,
        cluster_min_cooccurrences: int = 3,
    ):
        self._flow_window = flow_window_s
        self._convergence_window = convergence_window_s
        self._convergence_min_wallets = convergence_min_wallets
        self._cluster_window = cluster_cooccurrence_window_s
        self._cluster_min_cooccurrences = cluster_min_cooccurrences

        # --- Token flow (buy/sell pressure) ---
        # {token_mint: deque of _TradeRecord}
        self._trades: dict[str, deque[_TradeRecord]] = defaultdict(deque)

        # --- Dev wallet registry ---
        # {token_mint: creator_wallet_address}
        self._dev_wallets: dict[str, str] = {}

        # --- Token creation times ---
        # {token_mint: unix timestamp}
        self._token_created_at: dict[str, float] = {}

        # --- Wallet co-occurrence for cluster detection ---
        # {(wallet_a, wallet_b): count} where wallet_a < wallet_b (sorted)
        self._cooccurrences: dict[tuple[str, str], int] = defaultdict(int)
        # Clusters: list of sets of wallet addresses
        self._clusters: list[set[str]] = []
        # Reverse lookup: {wallet: cluster_index}
        self._wallet_to_cluster: dict[str, int] = {}
        # Recent buys for co-occurrence detection: {token_mint: [(wallet, timestamp)]}
        self._recent_buys_for_clustering: dict[str, list[tuple[str, float]]] = defaultdict(list)

        self._stats = {
            "trades_recorded": 0,
            "dev_wallets_tracked": 0,
            "convergence_events": 0,
            "clusters_formed": 0,
        }

    # ------------------------------------------------------------------
    # Public API: record data
    # ------------------------------------------------------------------

    def record_trade(
        self,
        wallet: str,
        token_mint: str,
        token_symbol: str,
        is_buy: bool,
        sol_amount: float,
        token_amount: float = 0.0,
    ) -> None:
        """Record a trade into all tracking windows."""
        now = time.time()
        record = _TradeRecord(
            wallet=wallet,
            token_mint=token_mint,
            token_symbol=token_symbol,
            is_buy=is_buy,
            sol_amount=sol_amount,
            token_amount=token_amount,
            timestamp=now,
        )

        # Token flow
        self._trades[token_mint].append(record)
        self._stats["trades_recorded"] += 1

        # Cluster co-occurrence (only for buys)
        if is_buy:
            self._update_cooccurrences(wallet, token_mint, now)

    def register_dev_wallet(self, token_mint: str, creator_wallet: str) -> None:
        """Register the creator/dev wallet for a token."""
        if token_mint and creator_wallet:
            self._dev_wallets[token_mint] = creator_wallet
            self._stats["dev_wallets_tracked"] = len(self._dev_wallets)
            logger.debug(f"Dev wallet registered: {creator_wallet[:8]}... for {token_mint[:8]}...")

    def register_token_creation(self, token_mint: str, created_at: Optional[float] = None) -> None:
        """Register when a token was created."""
        self._token_created_at[token_mint] = created_at or time.time()

    # ------------------------------------------------------------------
    # Public API: query metrics
    # ------------------------------------------------------------------

    def get_token_flow(self, token_mint: str) -> TokenFlow:
        """Get buy/sell pressure for a token over the flow window."""
        self._prune_old_trades(token_mint)
        flow = TokenFlow(token_mint=token_mint)

        for trade in self._trades.get(token_mint, []):
            if trade.is_buy:
                flow.buy_volume_sol += trade.sol_amount
                flow.buy_count += 1
            else:
                flow.sell_volume_sol += trade.sol_amount
                flow.sell_count += 1

        return flow

    def get_convergence(
        self,
        token_mint: str,
        tracked_wallets: set[str],
        excluded_wallets: Optional[set[str]] = None,
    ) -> Optional[ConvergenceEvent]:
        """
        Check if multiple tracked wallets bought the same token recently.

        Args:
            token_mint: Token to check
            tracked_wallets: Set of currently tracked whale wallet addresses
            excluded_wallets: Wallets to exclude (e.g. scalpers with low hold times)

        Returns:
            ConvergenceEvent if convergence detected, None otherwise
        """
        self._prune_old_trades(token_mint)
        now = time.time()
        cutoff = now - self._convergence_window

        # Collect unique tracked wallets that bought within the window
        wallet_buys: dict[str, tuple[float, float]] = {}  # wallet -> (sol_total, earliest_ts)
        symbol = ""

        for trade in self._trades.get(token_mint, []):
            if not trade.is_buy or trade.timestamp < cutoff:
                continue

            # Must be a tracked whale (not just any wallet)
            effective_wallet = self._resolve_cluster_representative(trade.wallet)
            if effective_wallet not in tracked_wallets and trade.wallet not in tracked_wallets:
                continue

            # Skip excluded wallets (e.g. scalpers)
            if excluded_wallets and (trade.wallet in excluded_wallets or effective_wallet in excluded_wallets):
                continue

            key = effective_wallet
            if key not in wallet_buys:
                wallet_buys[key] = (0.0, trade.timestamp)
            prev_sol, prev_ts = wallet_buys[key]
            wallet_buys[key] = (prev_sol + trade.sol_amount, min(prev_ts, trade.timestamp))
            symbol = trade.token_symbol or symbol

        if len(wallet_buys) < self._convergence_min_wallets:
            return None

        wallets = list(wallet_buys.keys())
        total_sol = sum(s for s, _ in wallet_buys.values())
        timestamps = [ts for _, ts in wallet_buys.values()]

        self._stats["convergence_events"] += 1

        return ConvergenceEvent(
            token_mint=token_mint,
            token_symbol=symbol,
            wallets=wallets,
            total_sol=total_sol,
            first_buy_at=datetime.fromtimestamp(min(timestamps), tz=timezone.utc),
            last_buy_at=datetime.fromtimestamp(max(timestamps), tz=timezone.utc),
        )

    def is_dev_wallet(self, token_mint: str, wallet: str) -> bool:
        """Check if a wallet is the dev/creator of a token."""
        return self._dev_wallets.get(token_mint) == wallet

    def get_dev_wallet(self, token_mint: str) -> Optional[str]:
        """Get the dev wallet for a token."""
        return self._dev_wallets.get(token_mint)

    def has_dev_sold(self, token_mint: str) -> bool:
        """Check if the dev wallet has sold any of this token."""
        dev = self._dev_wallets.get(token_mint)
        if not dev:
            return False

        for trade in self._trades.get(token_mint, []):
            if trade.wallet == dev and not trade.is_buy:
                return True

        return False

    def get_wallets_that_sold(self, token_mint: str, wallet_addresses: list[str], since: float = 0.0) -> list[str]:
        """
        Check which of the given wallets have sold this token since a timestamp.

        Args:
            token_mint: Token to check
            wallet_addresses: Wallets to check
            since: Only count sells after this unix timestamp (0 = all time)

        Returns:
            List of wallet addresses that have sold
        """
        if not wallet_addresses:
            return []

        check_set = set(wallet_addresses)
        sellers = set()

        for trade in self._trades.get(token_mint, []):
            if not trade.is_buy and trade.wallet in check_set and trade.timestamp >= since:
                sellers.add(trade.wallet)

        return list(sellers)

    def get_token_age_seconds(self, token_mint: str) -> Optional[float]:
        """Get how old a token is in seconds."""
        created = self._token_created_at.get(token_mint)
        if created is None:
            return None
        return time.time() - created

    def get_price_trajectory(self, token_mint: str, window_s: int = 30) -> Optional[dict]:
        """Compute price trajectory from recent trade data.

        Returns dict with peak_price, current_price, drop_from_peak_pct,
        price_trend ('rising'/'falling'/'stable'), sample_count.
        Returns None if insufficient data (<3 trades with price info).
        """
        self._prune_old_trades(token_mint)
        now = time.time()
        cutoff = now - window_s

        prices = []
        for trade in self._trades.get(token_mint, []):
            if trade.timestamp < cutoff:
                continue
            if trade.sol_amount > 0 and trade.token_amount > 0:
                implied_price = trade.sol_amount / trade.token_amount
                prices.append((trade.timestamp, implied_price))

        if len(prices) < 3:
            return None

        prices.sort(key=lambda x: x[0])
        peak_price = max(p for _, p in prices)
        current_price = prices[-1][1]

        drop_from_peak_pct = ((peak_price - current_price) / peak_price) * 100 if peak_price > 0 else 0

        # Trend: compare first half avg to second half avg
        mid = len(prices) // 2
        first_half_avg = sum(p for _, p in prices[:mid]) / mid if mid > 0 else current_price
        second_half_avg = sum(p for _, p in prices[mid:]) / (len(prices) - mid)

        if second_half_avg > first_half_avg * 1.05:
            trend = "rising"
        elif second_half_avg < first_half_avg * 0.95:
            trend = "falling"
        else:
            trend = "stable"

        return {
            "peak_price": peak_price,
            "current_price": current_price,
            "drop_from_peak_pct": drop_from_peak_pct,
            "price_trend": trend,
            "sample_count": len(prices),
        }

    def get_token_pump_multiple(self, token_mint: str) -> Optional[float]:
        """Get how much a token has pumped from its first observed price.

        Returns the ratio current_price / first_price (e.g. 5.0 = 5x pump).
        Returns None if fewer than 2 price-bearing trades exist.
        """
        trades = self._trades.get(token_mint)
        if not trades:
            return None

        # Collect all trades with valid price data (sol > 0 and token > 0)
        first_price = None
        last_price = None
        for trade in trades:
            if trade.sol_amount > 0 and trade.token_amount > 0:
                price = trade.sol_amount / trade.token_amount
                if first_price is None:
                    first_price = price
                last_price = price

        if first_price is None or last_price is None or first_price <= 0:
            return None

        return last_price / first_price

    def get_wallet_cluster(self, wallet: str) -> Optional[set[str]]:
        """Get the cluster a wallet belongs to (if any)."""
        idx = self._wallet_to_cluster.get(wallet)
        if idx is not None and idx < len(self._clusters):
            return self._clusters[idx]
        return None

    def is_same_cluster(self, wallet_a: str, wallet_b: str) -> bool:
        """Check if two wallets are in the same cluster."""
        idx_a = self._wallet_to_cluster.get(wallet_a)
        idx_b = self._wallet_to_cluster.get(wallet_b)
        if idx_a is None or idx_b is None:
            return False
        return idx_a == idx_b

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _prune_old_trades(self, token_mint: str) -> None:
        """Remove trades older than the flow window."""
        cutoff = time.time() - self._flow_window
        trades = self._trades.get(token_mint)
        if not trades:
            return
        while trades and trades[0].timestamp < cutoff:
            trades.popleft()

    def _update_cooccurrences(self, wallet: str, token_mint: str, now: float) -> None:
        """Update wallet co-occurrence data for cluster detection."""
        cutoff = now - self._cluster_window
        recent = self._recent_buys_for_clustering[token_mint]

        # Prune old entries
        self._recent_buys_for_clustering[token_mint] = [
            (w, ts) for w, ts in recent if ts >= cutoff
        ]
        recent = self._recent_buys_for_clustering[token_mint]

        # Record co-occurrences with other wallets that bought this token recently
        for other_wallet, _ in recent:
            if other_wallet == wallet:
                continue
            pair = tuple(sorted([wallet, other_wallet]))
            self._cooccurrences[pair] += 1

            # Check if this pair should form/join a cluster
            if self._cooccurrences[pair] >= self._cluster_min_cooccurrences:
                self._merge_into_cluster(wallet, other_wallet)

        # Add this buy to the recent list
        recent.append((wallet, now))

    def _merge_into_cluster(self, wallet_a: str, wallet_b: str) -> None:
        """Merge two wallets into the same cluster."""
        idx_a = self._wallet_to_cluster.get(wallet_a)
        idx_b = self._wallet_to_cluster.get(wallet_b)

        if idx_a is not None and idx_b is not None:
            if idx_a == idx_b:
                return  # Already in same cluster
            # Merge smaller into larger
            if len(self._clusters[idx_a]) < len(self._clusters[idx_b]):
                idx_a, idx_b = idx_b, idx_a
            for w in self._clusters[idx_b]:
                self._clusters[idx_a].add(w)
                self._wallet_to_cluster[w] = idx_a
            self._clusters[idx_b] = set()  # Empty the merged cluster
        elif idx_a is not None:
            self._clusters[idx_a].add(wallet_b)
            self._wallet_to_cluster[wallet_b] = idx_a
        elif idx_b is not None:
            self._clusters[idx_b].add(wallet_a)
            self._wallet_to_cluster[wallet_a] = idx_b
        else:
            # New cluster
            new_idx = len(self._clusters)
            self._clusters.append({wallet_a, wallet_b})
            self._wallet_to_cluster[wallet_a] = new_idx
            self._wallet_to_cluster[wallet_b] = new_idx
            self._stats["clusters_formed"] += 1
            logger.info(
                f"New wallet cluster formed: {wallet_a[:8]}... + {wallet_b[:8]}... "
                f"(total clusters: {self._stats['clusters_formed']})"
            )

    def _resolve_cluster_representative(self, wallet: str) -> str:
        """
        If a wallet is in a cluster, return a canonical representative.

        Used in convergence detection to avoid double-counting wallets
        in the same cluster as independent convergence signals.
        """
        idx = self._wallet_to_cluster.get(wallet)
        if idx is not None and idx < len(self._clusters) and self._clusters[idx]:
            return min(self._clusters[idx])  # Deterministic: smallest address
        return wallet

    def get_momentum_tokens(
        self,
        window_s: int = 60,
        min_unique_buyers: int = 5,
        min_buy_ratio: float = 0.70,
        min_volume_sol: float = 3.0,
    ) -> list[dict]:
        """
        Find tokens with sudden buy-side momentum across many wallets.

        This is independent of tracked whale wallets — it looks at ALL wallets
        trading a token to detect organic demand surges.

        Args:
            window_s: Lookback window in seconds (default 60s)
            min_unique_buyers: Minimum distinct buyer wallets
            min_buy_ratio: Minimum ratio of buy volume to total volume
            min_volume_sol: Minimum total volume in SOL

        Returns:
            List of dicts with token info sorted by buy volume descending
        """
        now = time.time()
        cutoff = now - window_s
        results = []

        for token_mint, trades in self._trades.items():
            buyers: set[str] = set()
            buy_vol = 0.0
            sell_vol = 0.0
            buy_count = 0
            sell_count = 0
            symbol = ""

            for trade in trades:
                if trade.timestamp < cutoff:
                    continue
                if trade.is_buy:
                    buyers.add(trade.wallet)
                    buy_vol += trade.sol_amount
                    buy_count += 1
                else:
                    sell_vol += trade.sol_amount
                    sell_count += 1
                symbol = trade.token_symbol or symbol

            total_vol = buy_vol + sell_vol
            if total_vol < min_volume_sol:
                continue
            if len(buyers) < min_unique_buyers:
                continue

            buy_ratio = buy_vol / total_vol if total_vol > 0 else 0
            if buy_ratio < min_buy_ratio:
                continue

            # Skip if dev has sold (rug risk)
            if self.has_dev_sold(token_mint):
                continue

            results.append({
                "token_mint": token_mint,
                "token_symbol": symbol,
                "unique_buyers": len(buyers),
                "buy_volume_sol": buy_vol,
                "sell_volume_sol": sell_vol,
                "total_volume_sol": total_vol,
                "buy_ratio": buy_ratio,
                "buy_count": buy_count,
                "sell_count": sell_count,
            })

        results.sort(key=lambda x: x["buy_volume_sol"], reverse=True)
        return results

    def get_stats(self) -> dict[str, Any]:
        """Get metrics statistics."""
        active_clusters = sum(1 for c in self._clusters if c)
        return {
            **self._stats,
            "tokens_tracked": len(self._trades),
            "active_clusters": active_clusters,
            "dev_wallets": len(self._dev_wallets),
        }

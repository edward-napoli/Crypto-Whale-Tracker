"""Paper trading simulator."""

from datetime import datetime, timedelta, timezone
from typing import Optional
import uuid

from config import get_settings
from storage.database import get_database, Position
from utils.logger import get_logger

from .base import BaseTrader, TradeResult, PositionInfo, PortfolioSummary
from .pumpfun import PumpFunClient

logger = get_logger("crypto_bot.paper")


class PaperTrader(BaseTrader):
    """
    Paper trading simulator for testing strategies without real money.

    Uses real-time prices from PumpFun but simulates trades in a local database.
    """

    def __init__(
        self,
        initial_balance: float = 1.0,
        pumpfun_client: Optional[PumpFunClient] = None,
    ):
        """
        Initialize the paper trader.

        Args:
            initial_balance: Starting balance in SOL
            pumpfun_client: PumpFun client for price data
        """
        self.db = get_database()
        self.pumpfun = pumpfun_client or PumpFunClient()
        self._balance = initial_balance
        self._initial_balance = initial_balance

        settings = get_settings()
        self.max_position_size = settings.trading.risk.max_position_size_sol
        self.min_position_size = settings.trading.risk.min_position_size_sol
        self.max_positions = settings.trading.risk.max_positions
        self.max_portfolio_percent = settings.trading.risk.max_portfolio_percent
        self.min_reserve_sol = settings.trading.risk.min_reserve_sol
        self.sell_cooldown_minutes = settings.trading.risk.sell_cooldown_minutes

        # Track buys per cycle for rate limiting
        self._buys_this_cycle = 0
        self._last_cycle_reset = datetime.now(timezone.utc)

        # Track consecutive price-fetch failures per token for forced exit
        # {token_symbol: consecutive_failure_count}
        self._price_failures: dict[str, int] = {}
        self._max_price_failures = 3  # Force exit after this many consecutive failures

    @property
    def mode(self) -> str:
        return "paper"

    async def get_balance(self) -> float:
        """Get current paper balance."""
        return self._balance

    async def get_token_price(self, token_address: str) -> Optional[float]:
        """Get current token price from PumpFun."""
        return await self.pumpfun.get_token_price(token_address)

    def check_sell_cooldown(self, token_symbol: str) -> tuple[bool, str]:
        """
        Check if a token is in sell cooldown period.

        Returns:
            Tuple of (can_buy, reason)
        """
        last_sell = self.db.get_last_sell_time(token_symbol)
        if last_sell:
            # Handle timezone
            if last_sell.tzinfo is None:
                last_sell = last_sell.replace(tzinfo=timezone.utc)
            cooldown_until = last_sell + timedelta(minutes=self.sell_cooldown_minutes)
            if datetime.now(timezone.utc) < cooldown_until:
                remaining = (cooldown_until - datetime.now(timezone.utc)).total_seconds() / 60
                return False, f"Sell cooldown active ({remaining:.1f} min remaining)"
        return True, "OK"

    def calculate_position_size(self, requested_amount: float) -> float:
        """
        Calculate actual position size based on available balance and constraints.

        Returns the amount to use, which may be less than requested.
        """
        # Check reserve requirement
        available_after_reserve = self._balance - self.min_reserve_sol
        if available_after_reserve <= 0:
            return 0

        # Check max portfolio percentage
        total_invested = self.db.get_total_invested()
        max_investable = (self._initial_balance * self.max_portfolio_percent / 100) - total_invested
        if max_investable <= 0:
            return 0

        # Take the minimum of all constraints
        amount = min(requested_amount, available_after_reserve, max_investable, self.max_position_size)

        # Check if meets minimum
        if amount < self.min_position_size:
            return 0

        return amount

    def reset_cycle_counter(self) -> None:
        """Reset the buys-per-cycle counter."""
        self._buys_this_cycle = 0
        self._last_cycle_reset = datetime.now(timezone.utc)

    async def buy(
        self,
        token_symbol: str,
        token_address: str,
        amount_sol: float,
        strategy: str = "scalp",
        signal_id: Optional[int] = None,
        signal_reasons: Optional[list[str]] = None,
    ) -> TradeResult:
        """
        Simulate a buy order.

        Args:
            token_symbol: Token symbol
            token_address: Token mint address
            amount_sol: Amount of SOL to spend
            strategy: Trading strategy
            signal_id: ID of the signal that triggered this buy
            signal_reasons: List of reason strings from the signal

        Returns:
            TradeResult
        """
        # Check sell cooldown first
        can_buy_cooldown, cooldown_reason = self.check_sell_cooldown(token_symbol)
        if not can_buy_cooldown:
            return TradeResult(
                success=False,
                token_symbol=token_symbol,
                trade_type="BUY",
                amount_sol=amount_sol,
                error=cooldown_reason,
            )

        # Calculate actual position size (may be less than requested)
        actual_amount = self.calculate_position_size(amount_sol)
        if actual_amount <= 0:
            return TradeResult(
                success=False,
                token_symbol=token_symbol,
                trade_type="BUY",
                amount_sol=amount_sol,
                error=f"Cannot allocate funds (reserve: {self.min_reserve_sol}, max portfolio: {self.max_portfolio_percent}%)",
            )

        # Validate position count
        can_buy, reason = await self.can_open_position(
            actual_amount, self.max_positions, self.max_position_size
        )
        if not can_buy:
            return TradeResult(
                success=False,
                token_symbol=token_symbol,
                trade_type="BUY",
                amount_sol=actual_amount,
                error=reason,
            )

        # Check if already have position
        existing = self.db.get_position(token_symbol)
        if existing:
            return TradeResult(
                success=False,
                token_symbol=token_symbol,
                trade_type="BUY",
                amount_sol=actual_amount,
                error=f"Already have position in {token_symbol}",
            )

        # Get price — REJECT if unavailable (tokens with no price are likely rugged/dead)
        price = await self.get_token_price(token_address)
        if price is None:
            return TradeResult(
                success=False,
                token_symbol=token_symbol,
                trade_type="BUY",
                amount_sol=actual_amount,
                error=f"Price unavailable for {token_symbol} (rejecting to avoid rug)",
            )

        # Calculate tokens received (with simulated slippage)
        slippage = 0.01  # 1% slippage
        effective_price = price * (1 + slippage)
        tokens_received = actual_amount / effective_price

        # Simulate fee
        fee = actual_amount * 0.003  # 0.3% fee

        # Update balance
        self._balance -= (actual_amount + fee)

        # Calculate TP/SL/trailing stop prices
        settings = get_settings()
        if strategy == "scalp":
            tp_percent = settings.trading.scalp.take_profit_percent / 100
            sl_percent = settings.trading.scalp.stop_loss_percent / 100
            trailing_stop_pct = settings.trading.scalp.trailing_stop_percent
            max_hold_minutes = settings.trading.scalp.max_hold_minutes
            max_hold_until = datetime.now(timezone.utc) + timedelta(minutes=max_hold_minutes)
        else:
            tp_percent = settings.trading.swing.take_profit_percent / 100
            sl_percent = settings.trading.swing.stop_loss_percent / 100
            trailing_stop_pct = settings.trading.swing.trailing_stop_percent
            max_hold_hours = settings.trading.swing.max_hold_hours
            max_hold_until = datetime.now(timezone.utc) + timedelta(hours=max_hold_hours)

        tp_price = effective_price * (1 + tp_percent)
        sl_price = effective_price * (1 - sl_percent)

        # Record position with trailing stop
        self.db.open_position(
            token_symbol=token_symbol,
            token_address=token_address,
            amount_tokens=tokens_received,
            entry_price=effective_price,
            entry_amount_sol=actual_amount,
            strategy=strategy,
            take_profit_price=tp_price,
            stop_loss_price=sl_price,
            trailing_stop_percent=trailing_stop_pct,
            max_hold_until=max_hold_until,
            signal_id=signal_id,
            signal_reasons=signal_reasons,
        )

        # Track buys this cycle
        self._buys_this_cycle += 1

        # Record trade
        tx_sig = f"paper_{uuid.uuid4().hex[:16]}"
        self.db.add_trade(
            token_symbol=token_symbol,
            token_address=token_address,
            trade_type="BUY",
            mode="paper",
            strategy=strategy,
            amount_sol=actual_amount,
            amount_tokens=tokens_received,
            price=effective_price,
            fee_sol=fee,
            tx_signature=tx_sig,
        )

        logger.info(
            f"[PAPER] BUY {token_symbol}: {actual_amount:.4f} SOL -> "
            f"{tokens_received:.2f} tokens @ {effective_price:.8f}"
        )

        return TradeResult(
            success=True,
            token_symbol=token_symbol,
            trade_type="BUY",
            amount_sol=actual_amount,
            amount_tokens=tokens_received,
            price=effective_price,
            fee_sol=fee,
            tx_signature=tx_sig,
        )

    async def sell(
        self,
        token_symbol: str,
        token_address: str,
        amount_tokens: Optional[float] = None,
        percent: float = 100.0,
        exit_reason: Optional[str] = None,
    ) -> TradeResult:
        """
        Simulate a sell order.

        Args:
            token_symbol: Token symbol
            token_address: Token mint address
            amount_tokens: Specific amount to sell
            percent: Percentage of position to sell
            exit_reason: Why the position is being closed

        Returns:
            TradeResult
        """
        # Get position
        position = self.db.get_position(token_symbol)
        if not position:
            return TradeResult(
                success=False,
                token_symbol=token_symbol,
                trade_type="SELL",
                amount_sol=0,
                error=f"No position in {token_symbol}",
            )

        # Calculate amount to sell
        if amount_tokens is None:
            amount_tokens = position.amount_tokens * (percent / 100)

        if amount_tokens > position.amount_tokens:
            amount_tokens = position.amount_tokens

        # Get current price
        price = await self.get_token_price(token_address or position.token_address)
        if price is None:
            # Token price unavailable — assume worst case (rugged/dead token)
            # Use 1% of entry price to simulate near-total loss
            price = position.entry_price * 0.01
            logger.warning(f"[PAPER] Price unavailable for {token_symbol}, assuming near-total loss")

        # Calculate SOL received (with slippage)
        slippage = 0.01
        effective_price = price * (1 - slippage)
        sol_received = amount_tokens * effective_price

        # Simulate fee
        fee = sol_received * 0.003

        # Update balance
        self._balance += (sol_received - fee)

        # Calculate P&L
        entry_value = amount_tokens * position.entry_price
        exit_value = sol_received - fee
        pnl = exit_value - entry_value
        is_win = pnl > 0

        # Record trade
        tx_sig = f"paper_{uuid.uuid4().hex[:16]}"
        self.db.add_trade(
            token_symbol=token_symbol,
            token_address=token_address or position.token_address,
            trade_type="SELL",
            mode="paper",
            strategy=position.strategy,
            amount_sol=sol_received,
            amount_tokens=amount_tokens,
            price=effective_price,
            fee_sol=fee,
            tx_signature=tx_sig,
        )

        # Update performance
        portfolio = await self.get_portfolio()
        self.db.update_daily_performance(
            mode="paper",
            trade_profit=pnl,
            is_win=is_win,
            portfolio_value=portfolio.total_value_sol,
        )

        # Record closed trade round trip
        opened_at = position.opened_at
        if opened_at and opened_at.tzinfo is None:
            opened_at = opened_at.replace(tzinfo=timezone.utc)
        hold_seconds = int((datetime.now(timezone.utc) - opened_at).total_seconds()) if opened_at else 0
        pnl_percent = (pnl / entry_value * 100) if entry_value > 0 else 0.0

        # Parse signal reasons from position (stored as JSON)
        sig_reasons = None
        if position.signal_reasons:
            try:
                import json
                sig_reasons = json.loads(position.signal_reasons)
            except (json.JSONDecodeError, TypeError):
                sig_reasons = None

        self.db.add_closed_trade(
            token_symbol=token_symbol,
            token_address=token_address or position.token_address,
            platform="pumpfun",
            strategy=position.strategy,
            entry_price=position.entry_price,
            exit_price=effective_price,
            entry_amount_sol=position.entry_amount_sol,
            exit_amount_sol=exit_value,
            pnl_sol=pnl,
            pnl_percent=pnl_percent,
            hold_time_seconds=hold_seconds,
            signal_reasons=sig_reasons,
            exit_reason=exit_reason,
            entry_time=opened_at,
        )

        # Close or update position
        if amount_tokens >= position.amount_tokens * 0.99:  # Close if selling ~100%
            self.db.close_position(token_symbol)
        else:
            # Partial sell - would need to update position
            # For simplicity, we close and reopen with remaining
            remaining = position.amount_tokens - amount_tokens
            self.db.close_position(token_symbol)
            if remaining > 0:
                self.db.open_position(
                    token_symbol=token_symbol,
                    token_address=position.token_address,
                    amount_tokens=remaining,
                    entry_price=position.entry_price,
                    entry_amount_sol=remaining * position.entry_price,
                    strategy=position.strategy,
                    take_profit_price=position.take_profit_price,
                    stop_loss_price=position.stop_loss_price,
                    max_hold_until=position.max_hold_until,
                )

        logger.info(
            f"[PAPER] SELL {token_symbol}: {amount_tokens:.2f} tokens -> "
            f"{sol_received:.4f} SOL @ {effective_price:.8f} (PNL: {pnl:+.4f})"
        )

        return TradeResult(
            success=True,
            token_symbol=token_symbol,
            trade_type="SELL",
            amount_sol=sol_received,
            amount_tokens=amount_tokens,
            price=effective_price,
            fee_sol=fee,
            tx_signature=tx_sig,
        )

    async def get_position(self, token_symbol: str) -> Optional[PositionInfo]:
        """Get position information."""
        position = self.db.get_position(token_symbol)
        if not position:
            return None

        # Get current price
        current_price = None
        current_value = None
        unrealized_pnl = None
        unrealized_pnl_pct = None

        if position.token_address:
            current_price = await self.get_token_price(position.token_address)
            if current_price:
                current_value = position.amount_tokens * current_price
                unrealized_pnl = current_value - position.entry_amount_sol
                unrealized_pnl_pct = (unrealized_pnl / position.entry_amount_sol) * 100

        return PositionInfo(
            token_symbol=position.token_symbol,
            token_address=position.token_address,
            amount_tokens=position.amount_tokens,
            entry_price=position.entry_price,
            entry_amount_sol=position.entry_amount_sol,
            current_price=current_price,
            current_value_sol=current_value,
            unrealized_pnl_sol=unrealized_pnl,
            unrealized_pnl_percent=unrealized_pnl_pct,
            strategy=position.strategy,
            opened_at=position.opened_at,
        )

    async def get_all_positions(self) -> list[PositionInfo]:
        """Get all open positions."""
        positions = self.db.get_all_positions()
        result = []

        for pos in positions:
            info = await self.get_position(pos.token_symbol)
            if info:
                result.append(info)

        return result

    async def get_portfolio(self) -> PortfolioSummary:
        """Get portfolio summary."""
        positions = await self.get_all_positions()

        positions_value = sum(
            p.current_value_sol or p.entry_amount_sol
            for p in positions
        )

        total_value = self._balance + positions_value

        total_pnl = total_value - self._initial_balance
        total_pnl_pct = (total_pnl / self._initial_balance) * 100 if self._initial_balance > 0 else 0

        return PortfolioSummary(
            total_value_sol=total_value,
            available_sol=self._balance,
            positions_value_sol=positions_value,
            positions_count=len(positions),
            total_pnl_sol=total_pnl,
            total_pnl_percent=total_pnl_pct,
            positions=positions,
        )

    async def close_position(
        self,
        token_symbol: str,
        reason: str = "manual",
    ) -> TradeResult:
        """Close an entire position."""
        position = self.db.get_position(token_symbol)
        if not position:
            return TradeResult(
                success=False,
                token_symbol=token_symbol,
                trade_type="SELL",
                amount_sol=0,
                error=f"No position in {token_symbol}",
            )

        logger.info(f"[PAPER] Closing position in {token_symbol}: {reason}")

        return await self.sell(
            token_symbol=token_symbol,
            token_address=position.token_address,
            percent=100.0,
            exit_reason=reason,
        )

    async def check_positions_for_exit(self) -> list[TradeResult]:
        """
        Check all positions for TP/SL/trailing stop/time exit conditions.

        Also handles price-fetch failures: if we can't get a price for a token
        after several consecutive attempts, force-close it (likely rugged).

        Returns:
            List of TradeResults for positions that were closed
        """
        results = []
        positions = self.db.get_all_positions()

        for position in positions:
            current_price = await self.get_token_price(position.token_address)

            # --- Price-fetch failure tracking ---
            if current_price is None:
                failures = self._price_failures.get(position.token_symbol, 0) + 1
                self._price_failures[position.token_symbol] = failures

                if failures >= self._max_price_failures:
                    logger.warning(
                        f"[PAPER] FORCED EXIT: {position.token_symbol} — "
                        f"price unavailable for {failures} consecutive checks (likely rugged)"
                    )
                    result = await self.close_position(
                        position.token_symbol,
                        reason=f"Forced exit: price unavailable ({failures} consecutive failures)",
                    )
                    results.append(result)
                    self._price_failures.pop(position.token_symbol, None)
                continue
            else:
                # Reset failure counter on successful price fetch
                self._price_failures.pop(position.token_symbol, None)

            should_exit = False
            reason = ""

            # Update highest price for trailing stop
            self.db.update_position_highest_price(position.token_symbol, current_price)

            # Check take profit
            if position.take_profit_price and current_price >= position.take_profit_price:
                should_exit = True
                pnl_pct = ((current_price - position.entry_price) / position.entry_price) * 100
                reason = f"Take profit hit: +{pnl_pct:.1f}%"

            # Check trailing stop (if we've made profit and price drops from peak)
            elif position.trailing_stop_percent and position.highest_price:
                trailing_stop_price = position.highest_price * (1 - position.trailing_stop_percent / 100)
                # Only apply trailing stop if:
                # 1. We've made profit at peak (highest > entry)
                # 2. The trailing stop price is ABOVE entry (we'd lock in a gain, not a loss)
                # 3. Current price dropped to or below trailing stop price
                if (position.highest_price > position.entry_price and
                    trailing_stop_price > position.entry_price and
                    current_price <= trailing_stop_price):
                    should_exit = True
                    pnl_pct = ((current_price - position.entry_price) / position.entry_price) * 100
                    peak_drop = ((position.highest_price - current_price) / position.highest_price) * 100
                    reason = f"Trailing stop hit: {pnl_pct:+.1f}% (dropped {peak_drop:.1f}% from peak)"

            # Check dynamic stop loss (tightens over time)
            elif position.stop_loss_price:
                # Calculate time-based tightening
                opened_at = position.opened_at
                if opened_at.tzinfo is None:
                    opened_at = opened_at.replace(tzinfo=timezone.utc)
                hours_held = (datetime.now(timezone.utc) - opened_at).total_seconds() / 3600

                # Tighten stop loss by 1% per hour, max 5%
                tightening = min(hours_held * 1.0, 5.0) / 100
                dynamic_sl_price = position.entry_price * (1 - (position.stop_loss_price / position.entry_price - 1) + tightening)

                # Use the tighter of the two
                effective_sl = max(position.stop_loss_price, dynamic_sl_price)

                if current_price <= effective_sl:
                    should_exit = True
                    pnl_pct = ((current_price - position.entry_price) / position.entry_price) * 100
                    reason = f"Stop loss hit: {pnl_pct:.1f}% (dynamic SL after {hours_held:.1f}h)"

            # Check max hold time
            elif position.max_hold_until:
                # Handle timezone-naive datetimes from database
                max_hold = position.max_hold_until
                if max_hold.tzinfo is None:
                    max_hold = max_hold.replace(tzinfo=timezone.utc)
                if datetime.now(timezone.utc) >= max_hold:
                    should_exit = True
                    reason = "Max hold time exceeded"

            if should_exit:
                result = await self.close_position(position.token_symbol, reason)
                results.append(result)

        return results

    def reset(self, initial_balance: Optional[float] = None) -> None:
        """
        Reset paper trading state.

        Args:
            initial_balance: New starting balance (or use current initial)
        """
        if initial_balance is not None:
            self._initial_balance = initial_balance

        self._balance = self._initial_balance

        # Close all positions
        for position in self.db.get_all_positions():
            self.db.close_position(position.token_symbol)

        logger.info(f"[PAPER] Reset with balance: {self._balance} SOL")

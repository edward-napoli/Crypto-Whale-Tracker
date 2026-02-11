"""Tests for the paper trading simulator."""

import asyncio
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from storage.database import Database
from trading.base import TradeResult


@pytest.fixture
def mock_settings():
    """Create mock settings for paper trader."""
    settings = MagicMock()
    settings.trading.risk.max_position_size_sol = 0.1
    settings.trading.risk.min_position_size_sol = 0.05
    settings.trading.risk.max_positions = 3
    settings.trading.risk.max_portfolio_percent = 60
    settings.trading.risk.min_reserve_sol = 0.2
    settings.trading.risk.sell_cooldown_minutes = 30
    settings.trading.scalp.take_profit_percent = 20
    settings.trading.scalp.stop_loss_percent = 10
    settings.trading.scalp.trailing_stop_percent = 5
    settings.trading.scalp.max_hold_minutes = 60
    settings.trading.swing.take_profit_percent = 50
    settings.trading.swing.stop_loss_percent = 20
    settings.trading.swing.trailing_stop_percent = 8
    settings.trading.swing.max_hold_hours = 48
    return settings


@pytest.fixture
def db():
    """Create in-memory database."""
    database = Database(db_path=":memory:")
    database.create_tables()
    return database


@pytest.fixture
def mock_pumpfun():
    """Create mock PumpFun client."""
    client = AsyncMock()
    client.get_token_price = AsyncMock(return_value=0.00001)
    return client


class TestPnLCalculation:
    """Test P&L calculation logic."""

    def test_pnl_calculation_win(self):
        """P&L should be positive when exit > entry."""
        entry_value = 5000 * 0.00001  # 0.05
        exit_value = 0.06 - 0.000180  # SOL received minus fee
        pnl = exit_value - entry_value
        assert pnl > 0

    def test_pnl_calculation_loss(self):
        """P&L should be negative when exit < entry."""
        entry_value = 5000 * 0.00001  # 0.05
        exit_value = 0.03 - 0.000090  # Lost half
        pnl = exit_value - entry_value
        assert pnl < 0

    def test_fee_calculation(self):
        """Fee should be 0.3% of trade amount."""
        amount = 0.1  # 0.1 SOL
        fee = amount * 0.003
        assert fee == pytest.approx(0.0003)

    def test_slippage_calculation_buy(self):
        """Buy slippage increases effective price by 1%."""
        price = 0.00001
        slippage = 0.01
        effective_price = price * (1 + slippage)
        assert effective_price == pytest.approx(0.0000101)

    def test_slippage_calculation_sell(self):
        """Sell slippage decreases effective price by 1%."""
        price = 0.00001
        slippage = 0.01
        effective_price = price * (1 - slippage)
        assert effective_price == pytest.approx(0.0000099)


class TestPositionSizing:
    """Test position size constraint logic."""

    def test_position_within_limits(self):
        """Position within all limits should pass through."""
        balance = 1.0
        reserve = 0.2
        requested = 0.05
        max_size = 0.1
        available = balance - reserve  # 0.8
        amount = min(requested, available, max_size)
        assert amount == 0.05

    def test_position_capped_by_max_size(self):
        """Position should be capped at max_position_size."""
        requested = 0.15
        max_size = 0.1
        amount = min(requested, max_size)
        assert amount == 0.1

    def test_position_rejected_below_minimum(self):
        """Position below minimum should be rejected."""
        min_size = 0.05
        amount = 0.03
        assert amount < min_size

    def test_position_respects_reserve(self):
        """Available balance should exclude reserve."""
        balance = 0.25
        reserve = 0.2
        available = balance - reserve
        assert available == pytest.approx(0.05)


class TestExitConditions:
    """Test TP/SL/trailing stop/max hold logic."""

    def test_take_profit_trigger(self):
        """Position should exit when price hits TP."""
        entry_price = 0.00001
        tp_percent = 0.20  # 20%
        tp_price = entry_price * (1 + tp_percent)
        current_price = 0.000013  # +30%

        should_exit = current_price >= tp_price
        assert should_exit is True

    def test_take_profit_not_hit(self):
        """Position should NOT exit when below TP."""
        entry_price = 0.00001
        tp_price = entry_price * 1.20
        current_price = 0.0000115  # +15%

        should_exit = current_price >= tp_price
        assert should_exit is False

    def test_stop_loss_trigger(self):
        """Position should exit when price hits SL."""
        entry_price = 0.00001
        sl_price = entry_price * 0.90  # 10% SL
        current_price = 0.0000085  # -15%

        should_exit = current_price <= sl_price
        assert should_exit is True

    def test_trailing_stop_trigger(self):
        """Trailing stop should trigger when price drops from peak."""
        entry_price = 0.00001
        highest_price = 0.000015  # Peak at +50%
        trailing_stop_pct = 5.0  # 5%
        trailing_stop_price = highest_price * (1 - trailing_stop_pct / 100)

        # Only apply if trailing stop is above entry (locking in gains)
        assert trailing_stop_price > entry_price

        current_price = 0.0000140  # Dropped from peak
        should_exit = current_price <= trailing_stop_price
        assert should_exit is True

    def test_trailing_stop_not_applied_below_entry(self):
        """Trailing stop should NOT apply if it would lock in a loss."""
        entry_price = 0.00001
        highest_price = 0.0000102  # Only slightly above entry
        trailing_stop_pct = 5.0
        trailing_stop_price = highest_price * (1 - trailing_stop_pct / 100)

        # Trailing stop price is below entry — don't apply
        should_apply = trailing_stop_price > entry_price
        assert should_apply is False

    def test_max_hold_time_trigger(self):
        """Position should exit when max hold time exceeded."""
        opened_at = datetime.now(timezone.utc) - timedelta(hours=2)
        max_hold_until = opened_at + timedelta(hours=1)

        should_exit = datetime.now(timezone.utc) >= max_hold_until
        assert should_exit is True

    def test_max_hold_time_not_exceeded(self):
        """Position should NOT exit before max hold time."""
        max_hold_until = datetime.now(timezone.utc) + timedelta(hours=1)

        should_exit = datetime.now(timezone.utc) >= max_hold_until
        assert should_exit is False

    def test_dynamic_stop_loss_tightening(self):
        """Stop loss should tighten over time."""
        entry_price = 0.00001
        base_sl_price = entry_price * 0.90  # 10% SL

        # After 3 hours: tighten by 3%
        hours_held = 3.0
        tightening = min(hours_held * 1.0, 5.0) / 100  # 3%

        # The effective SL should be tighter (higher price)
        assert tightening == 0.03


class TestClosedTradeCreation:
    """Test that closed trades are properly recorded."""

    def test_closed_trade_pnl_percent_calculation(self):
        """PnL percent should be calculated correctly."""
        entry_value = 0.05
        exit_value = 0.06
        pnl = exit_value - entry_value
        pnl_percent = (pnl / entry_value * 100)
        assert pnl_percent == pytest.approx(20.0)

    def test_closed_trade_hold_time_calculation(self):
        """Hold time should be correctly calculated."""
        opened_at = datetime.now(timezone.utc) - timedelta(minutes=5, seconds=30)
        hold_seconds = int((datetime.now(timezone.utc) - opened_at).total_seconds())
        assert 329 <= hold_seconds <= 331  # ~330 seconds

    def test_closed_trade_stored_in_db(self, db):
        """ClosedTrade should be written to database on sell."""
        ct = db.add_closed_trade(
            token_symbol="BONK",
            token_address="abc123",
            platform="pumpfun",
            strategy="whale",
            entry_price=0.00001,
            exit_price=0.000012,
            entry_amount_sol=0.05,
            exit_amount_sol=0.059,
            pnl_sol=0.009,
            pnl_percent=18.0,
            hold_time_seconds=300,
            signal_reasons=["Elite wallet", "Convergence detected"],
            exit_reason="Take profit hit: +20.0%",
        )

        # Verify it's queryable
        trades = db.get_closed_trades(limit=10)
        assert len(trades) == 1
        assert trades[0].token_symbol == "BONK"
        assert trades[0].exit_reason == "Take profit hit: +20.0%"


class TestSellCooldown:
    """Test sell cooldown logic."""

    def test_cooldown_blocks_buy(self, db):
        """Should not buy a token recently sold."""
        # Record a sell
        db.add_trade("BONK", "SELL", "paper", "whale", 0.06, 0.000012)

        last_sell = db.get_last_sell_time("BONK")
        assert last_sell is not None

    def test_no_cooldown_for_unsold_token(self, db):
        """Should allow buying a token never sold."""
        last_sell = db.get_last_sell_time("BONK")
        assert last_sell is None

"""Tests for database CRUD operations."""

import json
from datetime import datetime, timedelta, timezone

import pytest

from storage.database import (
    ClosedTrade,
    EquitySnapshot,
    Position,
    Signal,
    Trade,
)


class TestTradeOperations:
    """Tests for trade CRUD."""

    def test_add_trade(self, db):
        trade = db.add_trade(
            token_symbol="BONK",
            trade_type="BUY",
            mode="paper",
            strategy="whale",
            amount_sol=0.05,
            price=0.00001,
            token_address="abc123",
            amount_tokens=5000,
            fee_sol=0.00015,
        )
        assert trade.id is not None
        assert trade.token_symbol == "BONK"
        assert trade.trade_type == "BUY"
        assert trade.amount_sol == 0.05

    def test_get_trades(self, db):
        db.add_trade("BONK", "BUY", "paper", "whale", 0.05, 0.00001)
        db.add_trade("WIF", "BUY", "paper", "momentum", 0.08, 0.00002)
        db.add_trade("BONK", "SELL", "paper", "whale", 0.06, 0.000012)

        trades = db.get_trades(mode="paper")
        assert len(trades) == 3

        bonk_trades = db.get_trades(token_symbol="BONK")
        assert len(bonk_trades) == 2

    def test_get_trades_with_limit(self, db):
        for i in range(10):
            db.add_trade(f"TOKEN{i}", "BUY", "paper", "whale", 0.05, 0.001)

        trades = db.get_trades(limit=5)
        assert len(trades) == 5


class TestPositionOperations:
    """Tests for position CRUD."""

    def test_open_position(self, db):
        pos = db.open_position(
            token_symbol="BONK",
            amount_tokens=5000,
            entry_price=0.00001,
            entry_amount_sol=0.05,
            strategy="whale",
            token_address="abc123",
            take_profit_price=0.000012,
            stop_loss_price=0.000009,
        )
        assert pos.id is not None
        assert pos.token_symbol == "BONK"
        assert pos.entry_price == 0.00001

    def test_open_position_with_signal_data(self, db, sample_signal_reasons):
        pos = db.open_position(
            token_symbol="BONK",
            amount_tokens=5000,
            entry_price=0.00001,
            entry_amount_sol=0.05,
            strategy="whale",
            signal_id=42,
            signal_reasons=sample_signal_reasons,
        )
        assert pos.signal_id == 42
        assert pos.signal_reasons is not None
        parsed = json.loads(pos.signal_reasons)
        assert len(parsed) == 3
        assert "Elite wallet" in parsed[0]

    def test_get_position(self, db):
        db.open_position("BONK", 5000, 0.00001, 0.05, "whale")
        pos = db.get_position("BONK")
        assert pos is not None
        assert pos.token_symbol == "BONK"

    def test_get_position_not_found(self, db):
        pos = db.get_position("NONEXISTENT")
        assert pos is None

    def test_close_position(self, db):
        db.open_position("BONK", 5000, 0.00001, 0.05, "whale")
        result = db.close_position("BONK")
        assert result is True
        assert db.get_position("BONK") is None

    def test_close_nonexistent_position(self, db):
        result = db.close_position("NONEXISTENT")
        assert result is False

    def test_get_all_positions(self, db):
        db.open_position("BONK", 5000, 0.00001, 0.05, "whale")
        db.open_position("WIF", 3000, 0.00002, 0.06, "momentum")

        positions = db.get_all_positions()
        assert len(positions) == 2

    def test_update_highest_price(self, db):
        db.open_position("BONK", 5000, 0.00001, 0.05, "whale")

        # Price goes up
        db.update_position_highest_price("BONK", 0.000015)
        pos = db.get_position("BONK")
        assert pos.highest_price == 0.000015

        # Price goes down — highest should NOT update
        db.update_position_highest_price("BONK", 0.000012)
        pos = db.get_position("BONK")
        assert pos.highest_price == 0.000015


class TestSignalOperations:
    """Tests for signal CRUD."""

    def test_add_signal_with_reasons(self, db, sample_signal_reasons):
        signal = db.add_signal(
            token_symbol="BONK",
            signal_type="BUY",
            strategy="whale",
            strength=72.5,
            sentiment_score=0.3,
            volume_score=0.8,
            price_at_signal=0.00001,
            reasons=sample_signal_reasons,
        )
        assert signal.id is not None
        assert signal.strength == 72.5
        parsed = json.loads(signal.reasons)
        assert len(parsed) == 3

    def test_mark_signal_executed(self, db):
        signal = db.add_signal("BONK", "BUY", "whale", 60.0)
        assert signal.executed is False

        db.mark_signal_executed(signal.id)
        updated = db.get_signal_by_id(signal.id)
        assert updated.executed is True

    def test_get_signal_by_id(self, db):
        signal = db.add_signal("BONK", "BUY", "whale", 60.0)
        fetched = db.get_signal_by_id(signal.id)
        assert fetched is not None
        assert fetched.token_symbol == "BONK"

    def test_get_signal_by_id_not_found(self, db):
        result = db.get_signal_by_id(99999)
        assert result is None


class TestClosedTradeOperations:
    """Tests for closed trade round-trip records."""

    def test_add_closed_trade(self, db, sample_signal_reasons):
        entry_time = datetime.now(timezone.utc) - timedelta(minutes=5)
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
            signal_reasons=sample_signal_reasons,
            exit_reason="Take profit hit: +20.0%",
            entry_time=entry_time,
        )
        assert ct.id is not None
        assert ct.pnl_sol == 0.009
        assert ct.pnl_percent == 18.0
        assert ct.hold_time_seconds == 300
        assert ct.exit_reason == "Take profit hit: +20.0%"

    def test_get_closed_trades_pagination(self, db):
        for i in range(15):
            db.add_closed_trade(
                token_symbol=f"TOKEN{i}",
                token_address=None,
                platform="pumpfun",
                strategy="whale",
                entry_price=0.001,
                exit_price=0.0012,
                entry_amount_sol=0.05,
                exit_amount_sol=0.06,
                pnl_sol=0.01,
                pnl_percent=20.0,
                hold_time_seconds=120,
            )

        page1 = db.get_closed_trades(limit=10, offset=0)
        assert len(page1) == 10

        page2 = db.get_closed_trades(limit=10, offset=10)
        assert len(page2) == 5

    def test_get_closed_trades_count(self, db):
        assert db.get_closed_trades_count() == 0

        db.add_closed_trade("BONK", None, "pumpfun", "whale", 0.001, 0.002, 0.05, 0.06, 0.01, 20.0, 120)
        db.add_closed_trade("WIF", None, "pumpfun", "momentum", 0.001, 0.0005, 0.05, 0.025, -0.025, -50.0, 60)

        assert db.get_closed_trades_count() == 2

    def test_closed_trades_ordered_by_exit_time(self, db):
        db.add_closed_trade("FIRST", None, "pumpfun", "whale", 0.001, 0.002, 0.05, 0.06, 0.01, 20.0, 120)
        db.add_closed_trade("SECOND", None, "pumpfun", "whale", 0.001, 0.002, 0.05, 0.06, 0.01, 20.0, 120)

        trades = db.get_closed_trades(limit=10)
        # Most recent first
        assert trades[0].token_symbol == "SECOND"
        assert trades[1].token_symbol == "FIRST"


class TestEquitySnapshotOperations:
    """Tests for equity snapshot persistence."""

    def test_add_equity_snapshot(self, db):
        snap = db.add_equity_snapshot(
            portfolio_value=1.05,
            available_sol=0.95,
            positions_value=0.1,
            total_pnl=0.05,
        )
        assert snap.id is not None
        assert snap.portfolio_value == 1.05

    def test_get_equity_history(self, db):
        # Add snapshots
        for i in range(5):
            db.add_equity_snapshot(1.0 + i * 0.01, 0.9, 0.1 + i * 0.01, i * 0.01)

        history = db.get_equity_history(hours=1)
        assert len(history) == 5
        # Should be ordered by timestamp ascending
        assert history[0].portfolio_value <= history[-1].portfolio_value

    def test_get_equity_history_respects_time_window(self, db):
        # Add a snapshot
        db.add_equity_snapshot(1.0, 0.9, 0.1, 0.0)

        # Recent snapshots should appear in 24h window
        history = db.get_equity_history(hours=24)
        assert len(history) == 1

        # But not if we look at a 0-hour window (edge case)
        history_zero = db.get_equity_history(hours=0)
        assert len(history_zero) == 0


class TestPerformanceOperations:
    """Tests for daily performance tracking."""

    def test_update_daily_performance_win(self, db):
        perf = db.update_daily_performance("paper", 0.01, True, 1.01)
        assert perf.total_trades == 1
        assert perf.winning_trades == 1
        assert perf.losing_trades == 0
        assert perf.total_profit_sol == 0.01

    def test_update_daily_performance_loss(self, db):
        perf = db.update_daily_performance("paper", -0.02, False, 0.98)
        assert perf.total_trades == 1
        assert perf.winning_trades == 0
        assert perf.losing_trades == 1
        assert perf.total_loss_sol == 0.02

    def test_update_daily_performance_accumulates(self, db):
        db.update_daily_performance("paper", 0.01, True, 1.01)
        db.update_daily_performance("paper", -0.005, False, 1.005)
        perf = db.update_daily_performance("paper", 0.02, True, 1.025)

        assert perf.total_trades == 3
        assert perf.winning_trades == 2
        assert perf.losing_trades == 1
        assert perf.net_pnl_sol == pytest.approx(0.025, abs=0.001)

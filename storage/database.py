"""Database management for the crypto sentiment trading bot."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

from sqlalchemy import (
    Boolean,
    Column,
    DateTime,
    Float,
    Index,
    Integer,
    String,
    Text,
    create_engine,
    func,
)
from sqlalchemy.orm import Session, declarative_base, sessionmaker

Base = declarative_base()


class Mention(Base):
    """Social media mention of a token."""

    __tablename__ = "mentions"

    id = Column(Integer, primary_key=True, autoincrement=True)
    platform = Column(String(50), nullable=False)  # reddit, twitter, discord
    token_symbol = Column(String(20), nullable=False)
    token_address = Column(String(100))
    content = Column(Text, nullable=False)
    author = Column(String(100))
    url = Column(String(500))
    upvotes = Column(Integer, default=0)
    comments = Column(Integer, default=0)
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    collected_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    metadata_json = Column(Text)  # Store additional platform-specific data

    __table_args__ = (
        Index("idx_mentions_token_time", "token_symbol", "created_at"),
        Index("idx_mentions_platform_time", "platform", "created_at"),
    )


class SentimentScore(Base):
    """Calculated sentiment for a token at a point in time."""

    __tablename__ = "sentiment_scores"

    id = Column(Integer, primary_key=True, autoincrement=True)
    token_symbol = Column(String(20), nullable=False)
    token_address = Column(String(100))
    sentiment_score = Column(Float, nullable=False)  # -1 to 1
    confidence = Column(Float, nullable=False)  # 0 to 1
    mention_count = Column(Integer, default=0)
    analyzer = Column(String(50), default="vader")
    calculated_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

    __table_args__ = (
        Index("idx_sentiment_token_time", "token_symbol", "calculated_at"),
    )


class Signal(Base):
    """Trading signal generated from analysis."""

    __tablename__ = "signals"

    id = Column(Integer, primary_key=True, autoincrement=True)
    token_symbol = Column(String(20), nullable=False)
    token_address = Column(String(100))
    signal_type = Column(String(20), nullable=False)  # BUY, SELL, HOLD
    strategy = Column(String(20), nullable=False)  # scalp, swing
    strength = Column(Float, nullable=False)  # 0 to 100
    sentiment_score = Column(Float)
    volume_score = Column(Float)
    price_at_signal = Column(Float)
    reasons = Column(Text)  # JSON array of reasons
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    executed = Column(Boolean, default=False)

    __table_args__ = (
        Index("idx_signals_token_time", "token_symbol", "created_at"),
        Index("idx_signals_type_time", "signal_type", "created_at"),
    )


class Trade(Base):
    """Executed trade (paper or live)."""

    __tablename__ = "trades"

    id = Column(Integer, primary_key=True, autoincrement=True)
    token_symbol = Column(String(20), nullable=False)
    token_address = Column(String(100))
    trade_type = Column(String(10), nullable=False)  # BUY, SELL
    mode = Column(String(10), nullable=False)  # paper, live
    strategy = Column(String(20), nullable=False)  # scalp, swing
    amount_sol = Column(Float, nullable=False)
    amount_tokens = Column(Float)
    price = Column(Float, nullable=False)
    fee_sol = Column(Float, default=0)
    signal_id = Column(Integer)
    tx_signature = Column(String(200))  # Solana transaction signature
    status = Column(String(20), default="completed")  # pending, completed, failed
    created_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))

    __table_args__ = (
        Index("idx_trades_token_time", "token_symbol", "created_at"),
        Index("idx_trades_mode_time", "mode", "created_at"),
    )


class Position(Base):
    """Current token holdings."""

    __tablename__ = "positions"

    id = Column(Integer, primary_key=True, autoincrement=True)
    token_symbol = Column(String(20), nullable=False, unique=True)
    token_address = Column(String(100))
    amount_tokens = Column(Float, nullable=False)
    entry_price = Column(Float, nullable=False)
    entry_amount_sol = Column(Float, nullable=False)
    strategy = Column(String(20), nullable=False)
    take_profit_price = Column(Float)
    stop_loss_price = Column(Float)
    trailing_stop_percent = Column(Float)  # Trailing stop percentage
    highest_price = Column(Float)  # Track highest price for trailing stop
    max_hold_until = Column(DateTime)
    signal_id = Column(Integer)  # FK to signals table
    signal_reasons = Column(Text)  # JSON array of entry reasons
    opened_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    updated_at = Column(DateTime, default=lambda: datetime.now(timezone.utc), onupdate=lambda: datetime.now(timezone.utc))


class ClosedTrade(Base):
    """Complete buy-to-sell round trip record."""

    __tablename__ = "closed_trades"

    id = Column(Integer, primary_key=True, autoincrement=True)
    token_symbol = Column(String(20), nullable=False)
    token_address = Column(String(100))
    platform = Column(String(20), default="pumpfun")  # pumpfun, raydium
    strategy = Column(String(20), nullable=False)
    entry_price = Column(Float, nullable=False)
    exit_price = Column(Float, nullable=False)
    entry_amount_sol = Column(Float, nullable=False)
    exit_amount_sol = Column(Float, nullable=False)
    pnl_sol = Column(Float, nullable=False)
    pnl_percent = Column(Float, nullable=False)
    hold_time_seconds = Column(Integer, nullable=False)
    signal_reasons = Column(Text)  # JSON array of entry reason strings
    exit_reason = Column(String(200))
    entry_time = Column(DateTime, nullable=False)
    exit_time = Column(DateTime, default=lambda: datetime.now(timezone.utc))

    __table_args__ = (
        Index("idx_closed_trades_exit_time", "exit_time"),
        Index("idx_closed_trades_token", "token_symbol"),
    )


class EquitySnapshot(Base):
    """Persistent portfolio value snapshot."""

    __tablename__ = "equity_snapshots"

    id = Column(Integer, primary_key=True, autoincrement=True)
    timestamp = Column(DateTime, nullable=False, default=lambda: datetime.now(timezone.utc))
    portfolio_value = Column(Float, nullable=False)
    available_sol = Column(Float, nullable=False)
    positions_value = Column(Float, default=0.0)
    total_pnl = Column(Float, default=0.0)

    __table_args__ = (
        Index("idx_equity_timestamp", "timestamp"),
    )


class Performance(Base):
    """Daily performance tracking."""

    __tablename__ = "performance"

    id = Column(Integer, primary_key=True, autoincrement=True)
    date = Column(DateTime, nullable=False, unique=True)
    mode = Column(String(10), nullable=False)  # paper, live
    total_trades = Column(Integer, default=0)
    winning_trades = Column(Integer, default=0)
    losing_trades = Column(Integer, default=0)
    total_profit_sol = Column(Float, default=0)
    total_loss_sol = Column(Float, default=0)
    net_pnl_sol = Column(Float, default=0)
    portfolio_value_sol = Column(Float, default=0)


class TrackedWalletRow(Base):
    """Persisted whale wallet (tracked or candidate) with performance score."""

    __tablename__ = "tracked_wallets"

    id = Column(Integer, primary_key=True, autoincrement=True)
    address = Column(String(100), nullable=False, unique=True)
    alias = Column(String(100))
    reason = Column(String(50), default="auto_discovered")
    is_active = Column(Boolean, default=True)
    is_candidate = Column(Boolean, default=False)

    # WalletScore fields
    total_trades = Column(Integer, default=0)
    winning_trades = Column(Integer, default=0)
    total_pnl_sol = Column(Float, default=0.0)
    avg_hold_time_minutes = Column(Float, default=0.0)
    last_trade_at = Column(DateTime)
    best_trade_pnl = Column(Float, default=0.0)
    win_pnls_json = Column(Text)  # JSON array of floats

    added_at = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    updated_at = Column(
        DateTime,
        default=lambda: datetime.now(timezone.utc),
        onupdate=lambda: datetime.now(timezone.utc),
    )

    __table_args__ = (
        Index("idx_tracked_wallets_candidate", "is_candidate"),
        Index("idx_tracked_wallets_active", "is_active"),
    )


class WalletTradeRow(Base):
    """Persisted trade made by a tracked/candidate wallet."""

    __tablename__ = "wallet_trades"

    id = Column(Integer, primary_key=True, autoincrement=True)
    wallet_address = Column(String(100), nullable=False)
    token_mint = Column(String(100), nullable=False)
    is_buy = Column(Boolean, nullable=False)
    sol_amount = Column(Float, nullable=False)
    token_amount = Column(Float)
    signature = Column(String(200), default="")
    timestamp = Column(DateTime, default=lambda: datetime.now(timezone.utc))
    pnl_sol = Column(Float)

    __table_args__ = (
        Index("idx_wallet_trades_wallet", "wallet_address"),
        Index("idx_wallet_trades_wallet_time", "wallet_address", "timestamp"),
    )


class Database:
    """Database manager for the trading bot."""

    def __init__(self, db_path: str = "data/trading_bot.db", echo: bool = False):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self.engine = create_engine(
            f"sqlite:///{self.db_path}",
            echo=echo,
            connect_args={"check_same_thread": False},
        )
        self.SessionLocal = sessionmaker(bind=self.engine)

    def create_tables(self) -> None:
        """Create all database tables."""
        Base.metadata.create_all(self.engine)

    def get_session(self) -> Session:
        """Get a new database session."""
        return self.SessionLocal()

    # Mention operations
    def add_mention(
        self,
        platform: str,
        token_symbol: str,
        content: str,
        token_address: Optional[str] = None,
        author: Optional[str] = None,
        url: Optional[str] = None,
        upvotes: int = 0,
        comments: int = 0,
        created_at: Optional[datetime] = None,
        metadata: Optional[dict] = None,
    ) -> Mention:
        """Add a new mention to the database."""
        with self.get_session() as session:
            mention = Mention(
                platform=platform,
                token_symbol=token_symbol.upper(),
                token_address=token_address,
                content=content,
                author=author,
                url=url,
                upvotes=upvotes,
                comments=comments,
                created_at=created_at or datetime.now(timezone.utc),
                metadata_json=json.dumps(metadata) if metadata else None,
            )
            session.add(mention)
            session.commit()
            session.refresh(mention)
            return mention

    def get_mentions(
        self,
        token_symbol: Optional[str] = None,
        platform: Optional[str] = None,
        since: Optional[datetime] = None,
        limit: int = 100,
    ) -> list[Mention]:
        """Get mentions with optional filters."""
        with self.get_session() as session:
            query = session.query(Mention)

            if token_symbol:
                query = query.filter(Mention.token_symbol == token_symbol.upper())
            if platform:
                query = query.filter(Mention.platform == platform)
            if since:
                query = query.filter(Mention.created_at >= since)

            return query.order_by(Mention.created_at.desc()).limit(limit).all()

    def get_mention_count(
        self,
        token_symbol: str,
        since: Optional[datetime] = None,
    ) -> int:
        """Get count of mentions for a token."""
        with self.get_session() as session:
            query = session.query(func.count(Mention.id)).filter(
                Mention.token_symbol == token_symbol.upper()
            )
            if since:
                query = query.filter(Mention.created_at >= since)
            return query.scalar() or 0

    # Sentiment operations
    def add_sentiment(
        self,
        token_symbol: str,
        sentiment_score: float,
        confidence: float,
        mention_count: int = 0,
        token_address: Optional[str] = None,
        analyzer: str = "vader",
    ) -> SentimentScore:
        """Add a sentiment score."""
        with self.get_session() as session:
            sentiment = SentimentScore(
                token_symbol=token_symbol.upper(),
                token_address=token_address,
                sentiment_score=sentiment_score,
                confidence=confidence,
                mention_count=mention_count,
                analyzer=analyzer,
            )
            session.add(sentiment)
            session.commit()
            session.refresh(sentiment)
            return sentiment

    def get_latest_sentiment(self, token_symbol: str) -> Optional[SentimentScore]:
        """Get the most recent sentiment score for a token."""
        with self.get_session() as session:
            return (
                session.query(SentimentScore)
                .filter(SentimentScore.token_symbol == token_symbol.upper())
                .order_by(SentimentScore.calculated_at.desc())
                .first()
            )

    def get_sentiment_history(
        self,
        token_symbol: str,
        hours: int = 24,
    ) -> list[SentimentScore]:
        """Get sentiment history for a token."""
        since = datetime.now(timezone.utc) - timedelta(hours=hours)
        with self.get_session() as session:
            return (
                session.query(SentimentScore)
                .filter(
                    SentimentScore.token_symbol == token_symbol.upper(),
                    SentimentScore.calculated_at >= since,
                )
                .order_by(SentimentScore.calculated_at.asc())
                .all()
            )

    # Signal operations
    def add_signal(
        self,
        token_symbol: str,
        signal_type: str,
        strategy: str,
        strength: float,
        sentiment_score: Optional[float] = None,
        volume_score: Optional[float] = None,
        price_at_signal: Optional[float] = None,
        token_address: Optional[str] = None,
        reasons: Optional[list[str]] = None,
    ) -> Signal:
        """Add a trading signal."""
        with self.get_session() as session:
            signal = Signal(
                token_symbol=token_symbol.upper(),
                token_address=token_address,
                signal_type=signal_type.upper(),
                strategy=strategy,
                strength=strength,
                sentiment_score=sentiment_score,
                volume_score=volume_score,
                price_at_signal=price_at_signal,
                reasons=json.dumps(reasons) if reasons else None,
            )
            session.add(signal)
            session.commit()
            session.refresh(signal)
            return signal

    def get_pending_signals(self, strategy: Optional[str] = None) -> list[Signal]:
        """Get unexecuted signals."""
        with self.get_session() as session:
            query = session.query(Signal).filter(Signal.executed == False)
            if strategy:
                query = query.filter(Signal.strategy == strategy)
            return query.order_by(Signal.created_at.desc()).all()

    def mark_signal_executed(self, signal_id: int) -> None:
        """Mark a signal as executed."""
        with self.get_session() as session:
            signal = session.query(Signal).filter(Signal.id == signal_id).first()
            if signal:
                signal.executed = True
                session.commit()

    # Trade operations
    def add_trade(
        self,
        token_symbol: str,
        trade_type: str,
        mode: str,
        strategy: str,
        amount_sol: float,
        price: float,
        token_address: Optional[str] = None,
        amount_tokens: Optional[float] = None,
        fee_sol: float = 0,
        signal_id: Optional[int] = None,
        tx_signature: Optional[str] = None,
    ) -> Trade:
        """Record a trade."""
        with self.get_session() as session:
            trade = Trade(
                token_symbol=token_symbol.upper(),
                token_address=token_address,
                trade_type=trade_type.upper(),
                mode=mode,
                strategy=strategy,
                amount_sol=amount_sol,
                amount_tokens=amount_tokens,
                price=price,
                fee_sol=fee_sol,
                signal_id=signal_id,
                tx_signature=tx_signature,
            )
            session.add(trade)
            session.commit()
            session.refresh(trade)
            return trade

    def get_trades(
        self,
        mode: Optional[str] = None,
        token_symbol: Optional[str] = None,
        since: Optional[datetime] = None,
        limit: int = 100,
    ) -> list[Trade]:
        """Get trade history."""
        with self.get_session() as session:
            query = session.query(Trade)

            if mode:
                query = query.filter(Trade.mode == mode)
            if token_symbol:
                query = query.filter(Trade.token_symbol == token_symbol.upper())
            if since:
                query = query.filter(Trade.created_at >= since)

            return query.order_by(Trade.created_at.desc()).limit(limit).all()

    # Position operations
    def open_position(
        self,
        token_symbol: str,
        amount_tokens: float,
        entry_price: float,
        entry_amount_sol: float,
        strategy: str,
        token_address: Optional[str] = None,
        take_profit_price: Optional[float] = None,
        stop_loss_price: Optional[float] = None,
        trailing_stop_percent: Optional[float] = None,
        max_hold_until: Optional[datetime] = None,
        signal_id: Optional[int] = None,
        signal_reasons: Optional[list[str]] = None,
    ) -> Position:
        """Open a new position."""
        with self.get_session() as session:
            position = Position(
                token_symbol=token_symbol.upper(),
                token_address=token_address,
                amount_tokens=amount_tokens,
                entry_price=entry_price,
                entry_amount_sol=entry_amount_sol,
                strategy=strategy,
                take_profit_price=take_profit_price,
                stop_loss_price=stop_loss_price,
                trailing_stop_percent=trailing_stop_percent,
                highest_price=entry_price,  # Initialize to entry price
                max_hold_until=max_hold_until,
                signal_id=signal_id,
                signal_reasons=json.dumps(signal_reasons) if signal_reasons else None,
            )
            session.add(position)
            session.commit()
            session.refresh(position)
            return position

    def get_position(self, token_symbol: str) -> Optional[Position]:
        """Get current position for a token."""
        with self.get_session() as session:
            return (
                session.query(Position)
                .filter(Position.token_symbol == token_symbol.upper())
                .first()
            )

    def get_all_positions(self) -> list[Position]:
        """Get all open positions."""
        with self.get_session() as session:
            return session.query(Position).all()

    def close_position(self, token_symbol: str) -> bool:
        """Close a position."""
        with self.get_session() as session:
            position = (
                session.query(Position)
                .filter(Position.token_symbol == token_symbol.upper())
                .first()
            )
            if position:
                session.delete(position)
                session.commit()
                return True
            return False

    def update_position_highest_price(self, token_symbol: str, current_price: float) -> bool:
        """Update the highest price for a position (for trailing stop)."""
        with self.get_session() as session:
            position = (
                session.query(Position)
                .filter(Position.token_symbol == token_symbol.upper())
                .first()
            )
            if position:
                if position.highest_price is None or current_price > position.highest_price:
                    position.highest_price = current_price
                    session.commit()
                    return True
            return False

    def get_last_sell_time(self, token_symbol: str) -> Optional[datetime]:
        """Get the last time a token was sold (for sell cooldown)."""
        with self.get_session() as session:
            trade = (
                session.query(Trade)
                .filter(
                    Trade.token_symbol == token_symbol.upper(),
                    Trade.trade_type == "SELL"
                )
                .order_by(Trade.created_at.desc())
                .first()
            )
            return trade.created_at if trade else None

    def get_total_invested(self) -> float:
        """Get total SOL currently invested in positions."""
        with self.get_session() as session:
            result = session.query(func.sum(Position.entry_amount_sol)).scalar()
            return result or 0.0

    # Performance operations
    def update_daily_performance(
        self,
        mode: str,
        trade_profit: float,
        is_win: bool,
        portfolio_value: float,
    ) -> Performance:
        """Update daily performance metrics."""
        today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

        with self.get_session() as session:
            perf = (
                session.query(Performance)
                .filter(Performance.date == today, Performance.mode == mode)
                .first()
            )

            if not perf:
                perf = Performance(
                    date=today,
                    mode=mode,
                    total_trades=0,
                    winning_trades=0,
                    losing_trades=0,
                    total_profit_sol=0.0,
                    total_loss_sol=0.0,
                    net_pnl_sol=0.0,
                    portfolio_value_sol=0.0,
                )
                session.add(perf)

            perf.total_trades += 1
            if is_win:
                perf.winning_trades += 1
                perf.total_profit_sol += trade_profit
            else:
                perf.losing_trades += 1
                perf.total_loss_sol += abs(trade_profit)

            perf.net_pnl_sol = perf.total_profit_sol - perf.total_loss_sol
            perf.portfolio_value_sol = portfolio_value

            session.commit()
            session.refresh(perf)
            return perf

    def get_performance(
        self,
        mode: str = "paper",
        days: int = 30,
    ) -> list[Performance]:
        """Get performance history."""
        since = datetime.now(timezone.utc) - timedelta(days=days)
        with self.get_session() as session:
            return (
                session.query(Performance)
                .filter(Performance.mode == mode, Performance.date >= since)
                .order_by(Performance.date.asc())
                .all()
            )

    def get_daily_pnl(self, mode: str = "paper") -> float:
        """Get today's P&L."""
        today = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)
        with self.get_session() as session:
            perf = (
                session.query(Performance)
                .filter(Performance.date == today, Performance.mode == mode)
                .first()
            )
            return perf.net_pnl_sol if perf else 0.0

    # Whale tracker persistence operations

    def save_tracked_wallets(self, wallets: list[dict]) -> int:
        """Upsert tracked/candidate wallets. Returns count saved."""
        with self.get_session() as session:
            count = 0
            for w in wallets:
                existing = (
                    session.query(TrackedWalletRow)
                    .filter(TrackedWalletRow.address == w["address"])
                    .first()
                )
                if existing:
                    existing.alias = w.get("alias")
                    existing.reason = w.get("reason", existing.reason)
                    existing.is_active = w.get("is_active", True)
                    existing.is_candidate = w.get("is_candidate", False)
                    existing.total_trades = w["total_trades"]
                    existing.winning_trades = w["winning_trades"]
                    existing.total_pnl_sol = w["total_pnl_sol"]
                    existing.avg_hold_time_minutes = w["avg_hold_time_minutes"]
                    existing.last_trade_at = w.get("last_trade_at")
                    existing.best_trade_pnl = w["best_trade_pnl"]
                    existing.win_pnls_json = json.dumps(w.get("win_pnls", []))
                else:
                    row = TrackedWalletRow(
                        address=w["address"],
                        alias=w.get("alias"),
                        reason=w.get("reason", "auto_discovered"),
                        is_active=w.get("is_active", True),
                        is_candidate=w.get("is_candidate", False),
                        total_trades=w["total_trades"],
                        winning_trades=w["winning_trades"],
                        total_pnl_sol=w["total_pnl_sol"],
                        avg_hold_time_minutes=w["avg_hold_time_minutes"],
                        last_trade_at=w.get("last_trade_at"),
                        best_trade_pnl=w["best_trade_pnl"],
                        win_pnls_json=json.dumps(w.get("win_pnls", [])),
                        added_at=w.get("added_at", datetime.now(timezone.utc)),
                    )
                    session.add(row)
                count += 1
            session.commit()
            return count

    def load_tracked_wallets(self, is_candidate: bool = False) -> list:
        """Load wallets by type (promoted or candidates)."""
        with self.get_session() as session:
            return (
                session.query(TrackedWalletRow)
                .filter(TrackedWalletRow.is_candidate == is_candidate)
                .all()
            )

    def save_wallet_trades(self, trades: list[dict]) -> int:
        """Bulk insert wallet trades, skipping duplicate signatures. Returns count inserted."""
        with self.get_session() as session:
            count = 0
            for t in trades:
                sig = t.get("signature", "")
                if sig:
                    exists = (
                        session.query(WalletTradeRow.id)
                        .filter(WalletTradeRow.signature == sig)
                        .first()
                    )
                    if exists:
                        continue
                row = WalletTradeRow(
                    wallet_address=t["wallet_address"],
                    token_mint=t["token_mint"],
                    is_buy=t["is_buy"],
                    sol_amount=t["sol_amount"],
                    token_amount=t.get("token_amount"),
                    signature=sig,
                    timestamp=t.get("timestamp", datetime.now(timezone.utc)),
                    pnl_sol=t.get("pnl_sol"),
                )
                session.add(row)
                count += 1
            session.commit()
            return count

    def load_all_wallet_trades(self) -> dict:
        """Load all trades grouped by wallet address (max 100 per wallet)."""
        with self.get_session() as session:
            all_trades = (
                session.query(WalletTradeRow)
                .order_by(WalletTradeRow.wallet_address, WalletTradeRow.timestamp.desc())
                .all()
            )
            grouped: dict[str, list] = {}
            for trade in all_trades:
                addr = trade.wallet_address
                if addr not in grouped:
                    grouped[addr] = []
                if len(grouped[addr]) < 100:
                    grouped[addr].append(trade)
            return grouped

    def delete_wallet(self, address: str) -> bool:
        """Remove a wallet and its trades from the database."""
        with self.get_session() as session:
            wallet = (
                session.query(TrackedWalletRow)
                .filter(TrackedWalletRow.address == address)
                .first()
            )
            if wallet:
                session.delete(wallet)
                session.query(WalletTradeRow).filter(
                    WalletTradeRow.wallet_address == address
                ).delete()
                session.commit()
                return True
            return False

    # Closed trade operations

    def add_closed_trade(
        self,
        token_symbol: str,
        token_address: Optional[str],
        platform: str,
        strategy: str,
        entry_price: float,
        exit_price: float,
        entry_amount_sol: float,
        exit_amount_sol: float,
        pnl_sol: float,
        pnl_percent: float,
        hold_time_seconds: int,
        signal_reasons: Optional[list[str]] = None,
        exit_reason: Optional[str] = None,
        entry_time: Optional[datetime] = None,
    ) -> ClosedTrade:
        """Record a completed trade round trip."""
        with self.get_session() as session:
            closed = ClosedTrade(
                token_symbol=token_symbol.upper(),
                token_address=token_address,
                platform=platform,
                strategy=strategy,
                entry_price=entry_price,
                exit_price=exit_price,
                entry_amount_sol=entry_amount_sol,
                exit_amount_sol=exit_amount_sol,
                pnl_sol=pnl_sol,
                pnl_percent=pnl_percent,
                hold_time_seconds=hold_time_seconds,
                signal_reasons=json.dumps(signal_reasons) if signal_reasons else None,
                exit_reason=exit_reason,
                entry_time=entry_time or datetime.now(timezone.utc),
            )
            session.add(closed)
            session.commit()
            session.refresh(closed)
            return closed

    def get_closed_trades(
        self,
        limit: int = 50,
        offset: int = 0,
    ) -> list[ClosedTrade]:
        """Get paginated closed trade history (most recent first)."""
        with self.get_session() as session:
            return (
                session.query(ClosedTrade)
                .order_by(ClosedTrade.exit_time.desc())
                .offset(offset)
                .limit(limit)
                .all()
            )

    def get_closed_trades_count(self) -> int:
        """Get total number of closed trades."""
        with self.get_session() as session:
            return session.query(ClosedTrade).count()

    # Equity snapshot operations

    def add_equity_snapshot(
        self,
        portfolio_value: float,
        available_sol: float,
        positions_value: float = 0.0,
        total_pnl: float = 0.0,
    ) -> EquitySnapshot:
        """Record a portfolio value snapshot."""
        with self.get_session() as session:
            snap = EquitySnapshot(
                portfolio_value=portfolio_value,
                available_sol=available_sol,
                positions_value=positions_value,
                total_pnl=total_pnl,
            )
            session.add(snap)
            session.commit()
            session.refresh(snap)
            return snap

    def get_equity_history(self, hours: int = 24) -> list[EquitySnapshot]:
        """Get equity snapshots for the last N hours."""
        since = datetime.now(timezone.utc) - timedelta(hours=hours)
        with self.get_session() as session:
            return (
                session.query(EquitySnapshot)
                .filter(EquitySnapshot.timestamp >= since)
                .order_by(EquitySnapshot.timestamp.asc())
                .all()
            )

    def get_signal_by_id(self, signal_id: int) -> Optional[Signal]:
        """Fetch a signal by ID."""
        with self.get_session() as session:
            return session.query(Signal).filter(Signal.id == signal_id).first()


# Global database instance
_database: Optional[Database] = None


def _migrate_database(engine) -> None:
    """Add new columns to existing tables if they don't exist."""
    from sqlalchemy import inspect, text

    inspector = inspect(engine)

    # Check positions table for new columns
    if "positions" in inspector.get_table_names():
        columns = [col["name"] for col in inspector.get_columns("positions")]

        with engine.connect() as conn:
            if "trailing_stop_percent" not in columns:
                conn.execute(text("ALTER TABLE positions ADD COLUMN trailing_stop_percent FLOAT"))
                conn.commit()

            if "highest_price" not in columns:
                conn.execute(text("ALTER TABLE positions ADD COLUMN highest_price FLOAT"))
                conn.commit()

            if "signal_id" not in columns:
                conn.execute(text("ALTER TABLE positions ADD COLUMN signal_id INTEGER"))
                conn.commit()

            if "signal_reasons" not in columns:
                conn.execute(text("ALTER TABLE positions ADD COLUMN signal_reasons TEXT"))
                conn.commit()


def init_database(db_path: str = "data/trading_bot.db", echo: bool = False) -> Database:
    """Initialize the global database instance."""
    global _database
    _database = Database(db_path, echo)
    _database.create_tables()
    _migrate_database(_database.engine)
    return _database


def get_database() -> Database:
    """Get the global database instance."""
    global _database
    if _database is None:
        _database = init_database()
    return _database

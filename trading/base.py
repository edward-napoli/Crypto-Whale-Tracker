"""Base trading interface."""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Optional


@dataclass
class TradeResult:
    """Result of a trade execution."""

    success: bool
    token_symbol: str
    trade_type: str  # 'BUY' or 'SELL'
    amount_sol: float
    amount_tokens: Optional[float] = None
    price: Optional[float] = None
    fee_sol: float = 0.0
    tx_signature: Optional[str] = None
    error: Optional[str] = None
    executed_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class PositionInfo:
    """Information about a current position."""

    token_symbol: str
    token_address: Optional[str]
    amount_tokens: float
    entry_price: float
    entry_amount_sol: float
    current_price: Optional[float] = None
    current_value_sol: Optional[float] = None
    unrealized_pnl_sol: Optional[float] = None
    unrealized_pnl_percent: Optional[float] = None
    strategy: str = "scalp"
    opened_at: Optional[datetime] = None


@dataclass
class PortfolioSummary:
    """Summary of portfolio state."""

    total_value_sol: float
    available_sol: float
    positions_value_sol: float
    positions_count: int
    total_pnl_sol: float
    total_pnl_percent: float
    positions: list[PositionInfo] = field(default_factory=list)


class BaseTrader(ABC):
    """
    Abstract base class for trading implementations.

    Defines the interface that both paper and live traders must implement.
    """

    @property
    @abstractmethod
    def mode(self) -> str:
        """Return the trading mode ('paper' or 'live')."""
        pass

    @abstractmethod
    async def get_balance(self) -> float:
        """
        Get current SOL balance.

        Returns:
            Balance in SOL
        """
        pass

    @abstractmethod
    async def get_token_price(self, token_address: str) -> Optional[float]:
        """
        Get current price of a token in SOL.

        Args:
            token_address: Token mint address

        Returns:
            Price in SOL or None if unavailable
        """
        pass

    @abstractmethod
    async def buy(
        self,
        token_symbol: str,
        token_address: str,
        amount_sol: float,
        strategy: str = "scalp",
    ) -> TradeResult:
        """
        Execute a buy order.

        Args:
            token_symbol: Token symbol
            token_address: Token mint address
            amount_sol: Amount of SOL to spend
            strategy: Trading strategy ('scalp' or 'swing')

        Returns:
            TradeResult with execution details
        """
        pass

    @abstractmethod
    async def sell(
        self,
        token_symbol: str,
        token_address: str,
        amount_tokens: Optional[float] = None,
        percent: float = 100.0,
    ) -> TradeResult:
        """
        Execute a sell order.

        Args:
            token_symbol: Token symbol
            token_address: Token mint address
            amount_tokens: Specific amount to sell (optional)
            percent: Percentage of position to sell (default 100%)

        Returns:
            TradeResult with execution details
        """
        pass

    @abstractmethod
    async def get_position(self, token_symbol: str) -> Optional[PositionInfo]:
        """
        Get information about a position.

        Args:
            token_symbol: Token symbol

        Returns:
            PositionInfo or None if no position
        """
        pass

    @abstractmethod
    async def get_all_positions(self) -> list[PositionInfo]:
        """
        Get all open positions.

        Returns:
            List of PositionInfo
        """
        pass

    @abstractmethod
    async def get_portfolio(self) -> PortfolioSummary:
        """
        Get portfolio summary.

        Returns:
            PortfolioSummary with all positions and totals
        """
        pass

    @abstractmethod
    async def close_position(
        self,
        token_symbol: str,
        reason: str = "manual",
    ) -> TradeResult:
        """
        Close an entire position.

        Args:
            token_symbol: Token symbol
            reason: Reason for closing

        Returns:
            TradeResult with execution details
        """
        pass

    async def can_open_position(
        self,
        amount_sol: float,
        max_positions: int = 3,
        max_position_size: float = 0.1,
    ) -> tuple[bool, str]:
        """
        Check if a new position can be opened.

        Args:
            amount_sol: Proposed position size
            max_positions: Maximum allowed positions
            max_position_size: Maximum position size in SOL

        Returns:
            Tuple of (can_open, reason)
        """
        # Check position count
        positions = await self.get_all_positions()
        if len(positions) >= max_positions:
            return False, f"Maximum positions ({max_positions}) reached"

        # Check position size
        if amount_sol > max_position_size:
            return False, f"Position size exceeds maximum ({max_position_size} SOL)"

        # Check balance
        balance = await self.get_balance()
        if amount_sol > balance:
            return False, f"Insufficient balance ({balance:.4f} SOL available)"

        return True, "OK"

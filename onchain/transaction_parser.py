"""Transaction parser for Solana on-chain events."""

import base64
import struct
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional

from utils.logger import get_logger

logger = get_logger("crypto_bot.tx_parser")


class PumpFunEventType(Enum):
    """Types of PumpFun events."""

    CREATE = "create"
    BUY = "buy"
    SELL = "sell"
    UNKNOWN = "unknown"


@dataclass
class PumpFunEvent:
    """A parsed PumpFun event."""

    event_type: PumpFunEventType
    signature: str
    token_mint: Optional[str] = None
    token_name: Optional[str] = None
    token_symbol: Optional[str] = None
    user_wallet: Optional[str] = None
    sol_amount: Optional[float] = None
    token_amount: Optional[float] = None
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    raw_data: Optional[dict] = None

    @property
    def is_buy(self) -> bool:
        return self.event_type == PumpFunEventType.BUY

    @property
    def is_sell(self) -> bool:
        return self.event_type == PumpFunEventType.SELL

    @property
    def is_create(self) -> bool:
        return self.event_type == PumpFunEventType.CREATE


@dataclass
class RaydiumSwapEvent:
    """A parsed Raydium swap event."""

    signature: str
    user_wallet: Optional[str] = None
    token_in_mint: Optional[str] = None
    token_out_mint: Optional[str] = None
    amount_in: Optional[float] = None
    amount_out: Optional[float] = None
    is_buy: bool = False  # True if swapping SOL for token
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    raw_data: Optional[dict] = None


class TransactionParser:
    """
    Parser for Solana transactions from PumpFun and Raydium.

    Extracts buy, sell, and create events from transaction logs
    received via WebSocket subscriptions.
    """

    # PumpFun instruction discriminators (first 8 bytes of instruction data)
    PUMPFUN_CREATE_DISCRIMINATOR = bytes([24, 30, 200, 40, 5, 28, 7, 119])
    PUMPFUN_BUY_DISCRIMINATOR = bytes([102, 6, 61, 18, 1, 218, 235, 234])
    PUMPFUN_SELL_DISCRIMINATOR = bytes([51, 230, 133, 164, 1, 127, 131, 173])

    # Common token mints
    SOL_MINT = "So11111111111111111111111111111111111111112"
    WSOL_MINT = "So11111111111111111111111111111111111111112"

    def __init__(self, large_buy_threshold_sol: float = 1.0):
        """
        Initialize the transaction parser.

        Args:
            large_buy_threshold_sol: Threshold for "large" buys in SOL
        """
        self._large_buy_threshold = large_buy_threshold_sol
        self._stats = {
            "pumpfun_creates": 0,
            "pumpfun_buys": 0,
            "pumpfun_sells": 0,
            "raydium_swaps": 0,
            "parse_errors": 0,
        }

    def parse_logs_notification(
        self,
        notification: dict[str, Any],
    ) -> list[PumpFunEvent | RaydiumSwapEvent]:
        """
        Parse a logs notification from WebSocket.

        Args:
            notification: Raw notification from logsSubscribe

        Returns:
            List of parsed events (may be empty)
        """
        events = []

        try:
            value = notification.get("value", {})
            signature = value.get("signature", "")
            logs = value.get("logs", [])
            err = value.get("err")

            # Skip failed transactions
            if err is not None:
                return events

            # Check for PumpFun events
            pumpfun_event = self._parse_pumpfun_logs(signature, logs)
            if pumpfun_event:
                events.append(pumpfun_event)
                self._update_stats(pumpfun_event)

            # Check for Raydium events
            raydium_event = self._parse_raydium_logs(signature, logs)
            if raydium_event:
                events.append(raydium_event)
                self._stats["raydium_swaps"] += 1

        except Exception as e:
            logger.error(f"Error parsing logs notification: {e}", exc_info=True)
            self._stats["parse_errors"] += 1

        return events

    def _parse_pumpfun_logs(
        self,
        signature: str,
        logs: list[str],
    ) -> Optional[PumpFunEvent]:
        """Parse PumpFun-specific transaction logs."""
        event_type = PumpFunEventType.UNKNOWN
        token_mint = None
        user_wallet = None
        sol_amount = None
        token_amount = None
        token_name = None
        token_symbol = None

        for log in logs:
            log_lower = log.lower()

            # Detect event type from logs
            if "instruction: create" in log_lower or "program log: create" in log_lower:
                event_type = PumpFunEventType.CREATE
            elif "instruction: buy" in log_lower or "program log: buy" in log_lower:
                event_type = PumpFunEventType.BUY
            elif "instruction: sell" in log_lower or "program log: sell" in log_lower:
                event_type = PumpFunEventType.SELL

            # Extract token mint from logs (PumpFun logs often contain mint address)
            if "mint:" in log_lower:
                parts = log.split("mint:")
                if len(parts) > 1:
                    token_mint = parts[1].strip().split()[0]

            # Extract amounts (PumpFun logs format varies)
            if "sol_amount:" in log_lower or "lamports:" in log_lower:
                try:
                    if "sol_amount:" in log_lower:
                        amount_str = log.split("sol_amount:")[1].strip().split()[0]
                        sol_amount = float(amount_str) / 1e9  # Convert lamports to SOL
                    elif "lamports:" in log_lower:
                        amount_str = log.split("lamports:")[1].strip().split()[0]
                        sol_amount = float(amount_str) / 1e9
                except (ValueError, IndexError):
                    pass

            if "token_amount:" in log_lower:
                try:
                    amount_str = log.split("token_amount:")[1].strip().split()[0]
                    token_amount = float(amount_str)
                except (ValueError, IndexError):
                    pass

            # Extract name and symbol for create events
            if "name:" in log_lower:
                try:
                    token_name = log.split("name:")[1].strip().split(",")[0].strip()
                except IndexError:
                    pass

            if "symbol:" in log_lower:
                try:
                    token_symbol = log.split("symbol:")[1].strip().split(",")[0].strip()
                except IndexError:
                    pass

        if event_type == PumpFunEventType.UNKNOWN:
            return None

        return PumpFunEvent(
            event_type=event_type,
            signature=signature,
            token_mint=token_mint,
            token_name=token_name,
            token_symbol=token_symbol,
            user_wallet=user_wallet,
            sol_amount=sol_amount,
            token_amount=token_amount,
            raw_data={"logs": logs},
        )

    def _parse_raydium_logs(
        self,
        signature: str,
        logs: list[str],
    ) -> Optional[RaydiumSwapEvent]:
        """Parse Raydium AMM swap logs."""
        is_swap = False
        amount_in = None
        amount_out = None

        for log in logs:
            log_lower = log.lower()

            # Detect swap instruction
            if "swap" in log_lower and "raydium" in log_lower:
                is_swap = True

            # Raydium logs are base64 encoded, harder to parse directly
            # We mainly detect that a swap occurred

        if not is_swap:
            return None

        return RaydiumSwapEvent(
            signature=signature,
            amount_in=amount_in,
            amount_out=amount_out,
            raw_data={"logs": logs},
        )

    def _update_stats(self, event: PumpFunEvent) -> None:
        """Update statistics for a PumpFun event."""
        if event.event_type == PumpFunEventType.CREATE:
            self._stats["pumpfun_creates"] += 1
        elif event.event_type == PumpFunEventType.BUY:
            self._stats["pumpfun_buys"] += 1
        elif event.event_type == PumpFunEventType.SELL:
            self._stats["pumpfun_sells"] += 1

    def is_large_buy(self, event: PumpFunEvent | RaydiumSwapEvent) -> bool:
        """
        Check if an event represents a large buy.

        Args:
            event: Parsed event

        Returns:
            True if this is a buy above the threshold
        """
        if isinstance(event, PumpFunEvent):
            if not event.is_buy:
                return False
            if event.sol_amount is None:
                return False
            return event.sol_amount >= self._large_buy_threshold

        elif isinstance(event, RaydiumSwapEvent):
            if not event.is_buy:
                return False
            if event.amount_in is None:
                return False
            return event.amount_in >= self._large_buy_threshold

        return False

    def is_large_sell(self, event: PumpFunEvent | RaydiumSwapEvent) -> bool:
        """
        Check if an event represents a large sell.

        Args:
            event: Parsed event

        Returns:
            True if this is a sell above the threshold
        """
        if isinstance(event, PumpFunEvent):
            if not event.is_sell:
                return False
            if event.sol_amount is None:
                return False
            return event.sol_amount >= self._large_buy_threshold

        return False

    async def fetch_transaction_details(
        self,
        signature: str,
        rpc_url: str = "https://api.mainnet-beta.solana.com",
    ) -> Optional[dict[str, Any]]:
        """
        Fetch full transaction details from RPC.

        Args:
            signature: Transaction signature
            rpc_url: Solana RPC URL

        Returns:
            Transaction details or None if not found
        """
        import aiohttp

        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTransaction",
            "params": [
                signature,
                {
                    "encoding": "jsonParsed",
                    "maxSupportedTransactionVersion": 0,
                },
            ],
        }

        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(
                    rpc_url,
                    json=payload,
                    headers={"Content-Type": "application/json"},
                ) as response:
                    if response.status == 200:
                        data = await response.json()
                        return data.get("result")
                    else:
                        logger.error(f"RPC error fetching tx: {response.status}")
                        return None
        except Exception as e:
            logger.error(f"Error fetching transaction {signature}: {e}")
            return None

    def parse_transaction_details(
        self,
        tx_data: dict[str, Any],
    ) -> Optional[PumpFunEvent | RaydiumSwapEvent]:
        """
        Parse full transaction details (from getTransaction RPC).

        This provides more detailed info than log parsing alone.

        Args:
            tx_data: Transaction data from getTransaction

        Returns:
            Parsed event or None
        """
        if not tx_data:
            return None

        try:
            meta = tx_data.get("meta", {})
            transaction = tx_data.get("transaction", {})
            message = transaction.get("message", {})

            # Get accounts involved
            account_keys = message.get("accountKeys", [])

            # Get instructions
            instructions = message.get("instructions", [])

            # Look for PumpFun or Raydium program invocations
            for ix in instructions:
                program_id = ix.get("programId", "")

                # PumpFun
                if program_id == "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P":
                    return self._parse_pumpfun_instruction(ix, account_keys, meta)

                # Raydium AMM
                if program_id == "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8":
                    return self._parse_raydium_instruction(ix, account_keys, meta)

        except Exception as e:
            logger.error(f"Error parsing transaction details: {e}", exc_info=True)
            self._stats["parse_errors"] += 1

        return None

    def _parse_pumpfun_instruction(
        self,
        instruction: dict[str, Any],
        account_keys: list[Any],
        meta: dict[str, Any],
    ) -> Optional[PumpFunEvent]:
        """Parse a PumpFun instruction from full tx data."""
        # This would decode the instruction data to determine buy/sell/create
        # For now, return a basic event
        return None  # Placeholder - full implementation requires instruction decoding

    def _parse_raydium_instruction(
        self,
        instruction: dict[str, Any],
        account_keys: list[Any],
        meta: dict[str, Any],
    ) -> Optional[RaydiumSwapEvent]:
        """Parse a Raydium instruction from full tx data."""
        # This would decode the instruction data
        return None  # Placeholder - full implementation requires instruction decoding

    def get_stats(self) -> dict[str, int]:
        """Get parser statistics."""
        return self._stats.copy()

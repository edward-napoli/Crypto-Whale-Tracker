"""New token detector for PumpFun launches and graduation events."""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Coroutine, Optional

from core.event_bus import Event, EventBus, EventType, get_event_bus
from storage.cache import FastCache, get_cache
from utils.logger import get_logger

from .transaction_parser import PumpFunEvent, PumpFunEventType, TransactionParser

logger = get_logger("crypto_bot.new_token_detector")

# Callback type for new token events
NewTokenCallback = Callable[["NewTokenInfo"], Coroutine[Any, Any, None]]
# Callback type for graduation events
GraduationCallback = Callable[["GraduationInfo"], Coroutine[Any, Any, None]]


@dataclass
class NewTokenInfo:
    """Information about a newly detected token."""

    mint_address: str
    name: Optional[str] = None
    symbol: Optional[str] = None
    creator_wallet: Optional[str] = None
    initial_buy_sol: Optional[float] = None
    signature: str = ""
    detected_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    source: str = "websocket"  # "websocket" or "webhook"

    @property
    def age_seconds(self) -> float:
        """Get age of detection in seconds."""
        now = datetime.now(timezone.utc)
        return (now - self.detected_at).total_seconds()


@dataclass
class GraduationInfo:
    """Information about a PumpFun token graduating to Raydium."""

    mint_address: str
    symbol: Optional[str] = None
    name: Optional[str] = None
    creator_wallet: Optional[str] = None
    signature: str = ""
    detected_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    token_age_seconds: Optional[float] = None


class NewTokenDetector:
    """
    Detects new token launches on PumpFun.

    Monitors PumpFun program for "create" instructions and emits
    NEW_TOKEN_DETECTED events when new tokens are launched.

    Can also receive webhook data from external PumpFun API.
    """

    def __init__(
        self,
        event_bus: Optional[EventBus] = None,
        cache: Optional[FastCache] = None,
        min_initial_buy_sol: float = 0.0,
        dedupe_window_seconds: float = 60.0,
    ):
        """
        Initialize the new token detector.

        Args:
            event_bus: Event bus for publishing events
            cache: Cache for deduplication
            min_initial_buy_sol: Minimum initial buy to consider (filter small launches)
            dedupe_window_seconds: Window to dedupe duplicate detections
        """
        self._event_bus = event_bus or get_event_bus()
        self._cache = cache or get_cache()
        self._min_initial_buy = min_initial_buy_sol
        self._dedupe_window = dedupe_window_seconds
        self._parser = TransactionParser()

        self._callbacks: list[NewTokenCallback] = []
        self._graduation_callbacks: list[GraduationCallback] = []
        self._running = False

        # Track known PumpFun tokens for graduation detection
        # {mint_address: NewTokenInfo}
        self._known_tokens: dict[str, NewTokenInfo] = {}

        self._stats = {
            "tokens_detected": 0,
            "tokens_filtered": 0,
            "duplicates_skipped": 0,
            "webhook_events": 0,
            "graduations_detected": 0,
        }

    def on_new_token(self, callback: NewTokenCallback) -> None:
        """
        Register a callback for new token events.

        Args:
            callback: Async function called when new token is detected
        """
        self._callbacks.append(callback)

    def on_graduation(self, callback: GraduationCallback) -> None:
        """
        Register a callback for graduation events.

        Args:
            callback: Async function called when a PumpFun token graduates to Raydium
        """
        self._graduation_callbacks.append(callback)

    async def start(self) -> None:
        """Start the detector (no-op, detection happens via callbacks)."""
        self._running = True
        logger.info("New token detector started")

    async def stop(self) -> None:
        """Stop the detector."""
        self._running = False
        logger.info("New token detector stopped")

    async def handle_pumpfun_log(self, notification: dict[str, Any]) -> None:
        """
        Handle a PumpFun log notification from WebSocket.

        This is called by the Solana WebSocket client when it receives
        logs from the PumpFun program.

        Args:
            notification: Raw log notification
        """
        if not self._running:
            return

        events = self._parser.parse_logs_notification(notification)

        for event in events:
            if isinstance(event, PumpFunEvent) and event.is_create:
                await self._process_create_event(event)

    async def process_create_from_info(self, token_info: NewTokenInfo) -> bool:
        """
        Process a pre-built NewTokenInfo directly (bypasses log parsing).

        Used by PumpPortal handler which provides pre-parsed token creation data.

        Args:
            token_info: Pre-built token info from PumpPortal or other source

        Returns:
            True if the token was accepted (not filtered/duplicate)
        """
        if not token_info.mint_address:
            return False

        # Dedupe
        cache_key = f"new_token:{token_info.mint_address}"
        if self._cache.exists(cache_key):
            self._stats["duplicates_skipped"] += 1
            return False

        self._cache.set(cache_key, True, ttl=self._dedupe_window)

        # Apply filters
        if token_info.initial_buy_sol and token_info.initial_buy_sol < self._min_initial_buy:
            self._stats["tokens_filtered"] += 1
            return False

        return await self._register_and_notify(token_info)

    async def _process_create_event(self, event: PumpFunEvent) -> None:
        """Process a PumpFun create event from Solana WS logs."""
        if not event.token_mint:
            logger.debug("Create event missing token mint, skipping")
            return

        # Check for duplicates
        cache_key = f"new_token:{event.token_mint}"
        if self._cache.exists(cache_key):
            self._stats["duplicates_skipped"] += 1
            return

        # Mark as seen
        self._cache.set(cache_key, True, ttl=self._dedupe_window)

        # Apply filters
        if event.sol_amount and event.sol_amount < self._min_initial_buy:
            self._stats["tokens_filtered"] += 1
            logger.debug(
                f"Filtered token {event.token_mint}: "
                f"initial buy {event.sol_amount} SOL < {self._min_initial_buy}"
            )
            return

        # Create token info
        token_info = NewTokenInfo(
            mint_address=event.token_mint,
            name=event.token_name,
            symbol=event.token_symbol,
            creator_wallet=event.user_wallet,
            initial_buy_sol=event.sol_amount,
            signature=event.signature,
            source="websocket",
        )

        await self._register_and_notify(token_info)

    async def _register_and_notify(self, token_info: NewTokenInfo) -> bool:
        """Register a new token and notify callbacks/event bus."""
        self._stats["tokens_detected"] += 1

        # Track for graduation detection
        self._known_tokens[token_info.mint_address] = token_info

        # Limit memory: keep only last 5000 tokens
        if len(self._known_tokens) > 5000:
            oldest_keys = list(self._known_tokens.keys())[:2500]
            for k in oldest_keys:
                del self._known_tokens[k]

        # Sanitize symbol for logging (PumpFun tokens may contain emojis)
        display_name = (token_info.symbol or token_info.mint_address[:8]).encode("ascii", "replace").decode()
        logger.info(f"New token detected: {display_name} ({token_info.mint_address})")

        # Publish event
        await self._event_bus.publish_new(
            EventType.NEW_TOKEN_DETECTED,
            data={
                "token_info": token_info,
                "mint_address": token_info.mint_address,
                "symbol": token_info.symbol,
                "name": token_info.name,
            },
            source="new_token_detector",
        )

        # Call registered callbacks
        await self._notify_callbacks(token_info)
        return True

    async def _notify_callbacks(self, token_info: NewTokenInfo) -> None:
        """Notify all registered callbacks."""
        for callback in self._callbacks:
            try:
                await callback(token_info)
            except Exception as e:
                logger.error(f"Error in new token callback: {e}", exc_info=True)

    async def process_pumpfun_webhook(self, data: dict[str, Any]) -> Optional[NewTokenInfo]:
        """
        Process a webhook event from PumpFun API.

        This method is a hook for the user's PumpFun API connection.
        The expected data format should include token details.

        Args:
            data: Webhook payload from PumpFun API

        Returns:
            NewTokenInfo if valid, None otherwise
        """
        self._stats["webhook_events"] += 1

        try:
            # Expected fields (adjust based on actual PumpFun API format)
            mint_address = data.get("mint") or data.get("token_address") or data.get("address")
            if not mint_address:
                logger.warning("Webhook missing mint address")
                return None

            # Check for duplicates
            cache_key = f"new_token:{mint_address}"
            if self._cache.exists(cache_key):
                self._stats["duplicates_skipped"] += 1
                return None

            self._cache.set(cache_key, True, ttl=self._dedupe_window)

            token_info = NewTokenInfo(
                mint_address=mint_address,
                name=data.get("name"),
                symbol=data.get("symbol"),
                creator_wallet=data.get("creator") or data.get("deployer"),
                initial_buy_sol=data.get("initial_buy") or data.get("sol_amount"),
                signature=data.get("signature", ""),
                source="webhook",
            )

            self._stats["tokens_detected"] += 1
            logger.info(
                f"New token from webhook: {token_info.symbol or token_info.mint_address[:8]}"
            )

            # Publish event
            await self._event_bus.publish_new(
                EventType.NEW_TOKEN_DETECTED,
                data={
                    "token_info": token_info,
                    "mint_address": token_info.mint_address,
                    "symbol": token_info.symbol,
                    "name": token_info.name,
                },
                source="pumpfun_webhook",
            )

            await self._notify_callbacks(token_info)
            return token_info

        except Exception as e:
            logger.error(f"Error processing PumpFun webhook: {e}", exc_info=True)
            return None

    async def check_token_tradeable(
        self,
        mint_address: str,
        rpc_url: str = "https://api.mainnet-beta.solana.com",
    ) -> bool:
        """
        Check if a token is tradeable on PumpFun.

        Args:
            mint_address: Token mint address
            rpc_url: Solana RPC URL

        Returns:
            True if token appears tradeable
        """
        import aiohttp

        # Check if token account exists
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getAccountInfo",
            "params": [
                mint_address,
                {"encoding": "jsonParsed"},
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
                        result = data.get("result")
                        return result is not None and result.get("value") is not None
                    return False
        except Exception as e:
            logger.error(f"Error checking token {mint_address}: {e}")
            return False

    async def handle_raydium_log(self, notification: dict[str, Any]) -> None:
        """
        Handle a Raydium log notification to detect token graduations.

        When a PumpFun token's bonding curve completes, liquidity migrates
        to Raydium. We detect this by looking for Raydium pool initialization
        logs that reference a token mint we've previously seen created on PumpFun.

        Args:
            notification: Raw log notification from Raydium program
        """
        if not self._running:
            return

        try:
            value = notification.get("value", {})
            logs = value.get("logs", [])
            signature = value.get("signature", "")
            err = value.get("err")

            if err is not None:
                return

            # Look for pool initialization (graduation indicator)
            is_init = False
            for log in logs:
                log_lower = log.lower()
                if "initialize" in log_lower or "init_pool" in log_lower or "create_pool" in log_lower:
                    is_init = True
                    break

            if not is_init:
                return

            # Check if any known PumpFun token mint appears in the logs
            for log in logs:
                for mint_address, token_info in self._known_tokens.items():
                    if mint_address in log:
                        await self._process_graduation(token_info, signature)
                        return

        except Exception as e:
            logger.error(f"Error handling Raydium log for graduation: {e}", exc_info=True)

    async def handle_pumpfun_graduation_log(self, event: PumpFunEvent) -> None:
        """
        Detect graduation from PumpFun-side logs (bonding curve completion).

        Some PumpFun implementations emit a "complete" or "withdraw" log
        when the bonding curve is filled and liquidity migrates.

        Args:
            event: Parsed PumpFun event
        """
        if not self._running or not event.token_mint:
            return

        # Check if this token is known and the event indicates completion
        if event.raw_data:
            logs = event.raw_data.get("logs", [])
            for log in logs:
                log_lower = log.lower()
                if "complete" in log_lower or "withdraw" in log_lower or "migrate" in log_lower:
                    token_info = self._known_tokens.get(event.token_mint)
                    if token_info:
                        await self._process_graduation(token_info, event.signature)
                        return

    async def _process_graduation(self, token_info: NewTokenInfo, signature: str) -> None:
        """Process a detected graduation event."""
        cache_key = f"graduation:{token_info.mint_address}"
        if self._cache.exists(cache_key):
            return  # Already processed

        self._cache.set(cache_key, True, ttl=300)  # 5 min dedupe
        self._stats["graduations_detected"] += 1

        grad_info = GraduationInfo(
            mint_address=token_info.mint_address,
            symbol=token_info.symbol,
            name=token_info.name,
            creator_wallet=token_info.creator_wallet,
            signature=signature,
            token_age_seconds=token_info.age_seconds,
        )

        logger.info(
            f"Token graduated: {grad_info.symbol or grad_info.mint_address[:8]} "
            f"(age: {grad_info.token_age_seconds:.0f}s)"
        )

        # Publish event
        await self._event_bus.publish_new(
            EventType.TOKEN_GRADUATED,
            data={
                "graduation_info": grad_info,
                "mint_address": grad_info.mint_address,
                "symbol": grad_info.symbol,
                "creator_wallet": grad_info.creator_wallet,
                "token_age_seconds": grad_info.token_age_seconds,
            },
            source="new_token_detector",
        )

        # Notify callbacks
        for callback in self._graduation_callbacks:
            try:
                await callback(grad_info)
            except Exception as e:
                logger.error(f"Error in graduation callback: {e}", exc_info=True)

    def is_known_token(self, mint_address: str) -> bool:
        """Check if a token mint is a known PumpFun token."""
        return mint_address in self._known_tokens

    def get_token_info(self, mint_address: str) -> Optional[NewTokenInfo]:
        """Get stored info for a known PumpFun token."""
        return self._known_tokens.get(mint_address)

    def get_stats(self) -> dict[str, int]:
        """Get detector statistics."""
        return {**self._stats, "known_tokens_tracked": len(self._known_tokens)}

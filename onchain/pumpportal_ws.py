"""PumpPortal WebSocket client for real-time PumpFun event streaming.

Connects to wss://pumpportal.fun/api/data to receive pre-parsed
PumpFun events (token creations, trades, migrations) without needing
to parse raw Solana program logs.

Free tier, no authentication required.
"""

import asyncio
import json
import time
from typing import Any, Callable, Coroutine, Optional

from utils.logger import get_logger

logger = get_logger("crypto_bot.pumpportal_ws")

# Callback: receives a parsed JSON dict from PumpPortal
PumpPortalCallback = Callable[[dict[str, Any]], Coroutine[Any, Any, None]]

# PumpPortal limits
MAX_KEYS_PER_SUB = 5000
MAX_SUBS_PER_SEC = 200


class PumpPortalWebSocket:
    """
    WebSocket client for the PumpPortal API.

    Provides pre-parsed PumpFun events (token creates, buys, sells, migrations)
    without needing to parse raw Solana program logs.

    Subscription types:
    - subscribeNewToken: all new token creations
    - subscribeTokenTrade: trades on specific token mints
    - subscribeAccountTrade: trades by specific wallet addresses
    - subscribeMigration: graduation events (PumpFun -> Raydium)
    """

    DEFAULT_URL = "wss://pumpportal.fun/api/data"

    def __init__(
        self,
        ws_url: str = DEFAULT_URL,
        max_reconnect_attempts: int = 10,
        reconnect_delay: float = 1.0,
    ):
        self._ws_url = ws_url
        self._max_reconnect_attempts = max_reconnect_attempts
        self._reconnect_delay = reconnect_delay

        self._websocket = None
        self._connected = False
        self._running = False
        self._receive_task: Optional[asyncio.Task] = None
        self._reconnect_attempts = 0

        # Callbacks by event type
        self._on_create: Optional[PumpPortalCallback] = None
        self._on_trade: Optional[PumpPortalCallback] = None
        self._on_migration: Optional[PumpPortalCallback] = None

        # Track subscribed keys for restore after reconnect
        self._subscribed_token_keys: set[str] = set()
        self._subscribed_wallet_keys: set[str] = set()
        self._subscribed_new_tokens = False
        self._subscribed_migration = False

        # Liveness tracking
        self._last_message_time: float = 0.0  # time.time() of last received message

        self._stats = {
            "messages_received": 0,
            "creates_received": 0,
            "trades_received": 0,
            "migrations_received": 0,
            "reconnections": 0,
            "errors": 0,
        }

    @property
    def connected(self) -> bool:
        return self._connected and self._websocket is not None

    async def connect(self) -> bool:
        """Connect to PumpPortal WebSocket."""
        try:
            import websockets

            logger.info(f"Connecting to PumpPortal: {self._ws_url}")
            self._websocket = await websockets.connect(
                self._ws_url,
                ping_interval=30,
                ping_timeout=10,
                close_timeout=5,
            )
            self._connected = True
            self._running = True
            self._reconnect_attempts = 0

            self._receive_task = asyncio.create_task(self._receive_loop())

            logger.info("PumpPortal WebSocket connected successfully")
            return True

        except Exception as e:
            logger.error(f"Failed to connect to PumpPortal: {e}")
            self._connected = False
            return False

    async def disconnect(self) -> None:
        """Disconnect from PumpPortal."""
        self._running = False
        self._connected = False

        if self._receive_task:
            self._receive_task.cancel()
            try:
                await self._receive_task
            except asyncio.CancelledError:
                pass
            self._receive_task = None

        if self._websocket:
            await self._websocket.close()
            self._websocket = None

        logger.info("PumpPortal WebSocket disconnected")

    def seconds_since_last_message(self) -> float:
        """How many seconds since we last received any message."""
        if self._last_message_time == 0:
            return 0.0  # Never connected yet
        return time.time() - self._last_message_time

    async def force_reconnect(self) -> None:
        """Force disconnect and reconnect (called by external watchdog)."""
        logger.warning("PumpPortal force reconnect triggered by watchdog")
        self._connected = False
        if self._receive_task:
            self._receive_task.cancel()
            try:
                await self._receive_task
            except asyncio.CancelledError:
                pass
            self._receive_task = None
        if self._websocket:
            try:
                await self._websocket.close()
            except Exception:
                pass
            self._websocket = None
        self._reconnect_attempts = 0
        self._running = True
        asyncio.create_task(self._reconnect())

    # ------------------------------------------------------------------
    # Subscription methods
    # ------------------------------------------------------------------

    async def subscribe_new_tokens(self, callback: PumpPortalCallback) -> None:
        """Subscribe to all new token creation events."""
        self._on_create = callback
        await self._send_sub({"method": "subscribeNewToken"})
        self._subscribed_new_tokens = True
        logger.info("Subscribed to PumpPortal new token creations")

    async def subscribe_migration(self, callback: PumpPortalCallback) -> None:
        """Subscribe to token migration/graduation events."""
        self._on_migration = callback
        await self._send_sub({"method": "subscribeMigration"})
        self._subscribed_migration = True
        logger.info("Subscribed to PumpPortal migration events")

    async def subscribe_token_trades(
        self, token_mints: list[str], callback: PumpPortalCallback
    ) -> None:
        """Subscribe to trades on specific tokens."""
        self._on_trade = callback
        # Batch to respect MAX_KEYS_PER_SUB
        for i in range(0, len(token_mints), MAX_KEYS_PER_SUB):
            batch = token_mints[i : i + MAX_KEYS_PER_SUB]
            await self._send_sub({"method": "subscribeTokenTrade", "keys": batch})
            self._subscribed_token_keys.update(batch)
        logger.info(f"Subscribed to trades on {len(token_mints)} tokens")

    async def subscribe_account_trades(
        self, wallet_addresses: list[str], callback: PumpPortalCallback
    ) -> None:
        """Subscribe to trades by specific wallets."""
        self._on_trade = callback
        for i in range(0, len(wallet_addresses), MAX_KEYS_PER_SUB):
            batch = wallet_addresses[i : i + MAX_KEYS_PER_SUB]
            await self._send_sub({"method": "subscribeAccountTrade", "keys": batch})
            self._subscribed_wallet_keys.update(batch)
        logger.info(f"Subscribed to trades from {len(wallet_addresses)} wallets")

    def set_trade_callback(self, callback: PumpPortalCallback) -> None:
        """Set the trade callback (for dynamically-subscribed token/wallet trades)."""
        self._on_trade = callback

    async def add_token_subscription(self, token_mint: str) -> None:
        """Dynamically subscribe to trades on a single new token."""
        if token_mint in self._subscribed_token_keys:
            return
        if not self._connected:
            return
        await self._send_sub({"method": "subscribeTokenTrade", "keys": [token_mint]})
        self._subscribed_token_keys.add(token_mint)

    async def add_wallet_subscription(self, wallet_address: str) -> None:
        """Dynamically subscribe to trades from a newly discovered wallet."""
        if wallet_address in self._subscribed_wallet_keys:
            return
        if not self._connected:
            return
        await self._send_sub(
            {"method": "subscribeAccountTrade", "keys": [wallet_address]}
        )
        self._subscribed_wallet_keys.add(wallet_address)
        logger.debug(f"Added wallet subscription: {wallet_address[:8]}...")

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    async def _send_sub(self, payload: dict) -> None:
        """Send a subscription message to PumpPortal."""
        if not self._connected or not self._websocket:
            raise ConnectionError("PumpPortal not connected")
        await self._websocket.send(json.dumps(payload))

    async def _receive_loop(self) -> None:
        """Main receive loop — routes messages by txType."""
        logger.debug("PumpPortal receive loop started")

        try:
            async for message in self._websocket:
                self._stats["messages_received"] += 1
                self._last_message_time = time.time()

                try:
                    data = json.loads(message)
                    await self._dispatch(data)
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse PumpPortal message: {e}")
                except Exception as e:
                    logger.error(
                        f"Error handling PumpPortal message: {e}", exc_info=True
                    )
                    self._stats["errors"] += 1

        except asyncio.CancelledError:
            logger.debug("PumpPortal receive loop cancelled")
        except Exception as e:
            logger.error(f"PumpPortal receive loop error: {e}")
            self._connected = False
            if self._running:
                asyncio.create_task(self._reconnect())

    async def _dispatch(self, data: dict[str, Any]) -> None:
        """Route a received message to the appropriate callback."""
        tx_type = data.get("txType")

        if tx_type == "create":
            self._stats["creates_received"] += 1
            if self._on_create:
                await self._on_create(data)

        elif tx_type in ("buy", "sell"):
            self._stats["trades_received"] += 1
            if self._on_trade:
                await self._on_trade(data)

        # Migration events may use different field names
        elif tx_type == "migration" or "pool" in data:
            self._stats["migrations_received"] += 1
            if self._on_migration:
                await self._on_migration(data)

        # Ignore unknown message types (e.g. subscription confirmations)

    async def _reconnect(self) -> None:
        """Attempt to reconnect with exponential backoff (retries indefinitely)."""
        if not self._running:
            return

        self._reconnect_attempts += 1
        self._stats["reconnections"] += 1

        # Cap backoff at 60 seconds, retry indefinitely
        delay = min(60.0, self._reconnect_delay * (2 ** (min(self._reconnect_attempts, 6) - 1)))
        logger.info(
            f"PumpPortal reconnecting in {delay:.1f}s "
            f"(attempt {self._reconnect_attempts})"
        )

        await asyncio.sleep(delay)

        try:
            if await self.connect():
                await self._restore_subscriptions()
            elif self._running:
                # connect() returned False, schedule another retry
                asyncio.create_task(self._reconnect())
        except Exception as e:
            logger.error(f"PumpPortal reconnect failed: {e}")
            if self._running:
                asyncio.create_task(self._reconnect())

    async def _restore_subscriptions(self) -> None:
        """Re-subscribe to everything after reconnect."""
        try:
            if self._subscribed_new_tokens and self._on_create:
                await self._send_sub({"method": "subscribeNewToken"})
                logger.info("Restored: subscribeNewToken")

            if self._subscribed_migration and self._on_migration:
                await self._send_sub({"method": "subscribeMigration"})
                logger.info("Restored: subscribeMigration")

            if self._subscribed_token_keys:
                keys = list(self._subscribed_token_keys)
                for i in range(0, len(keys), MAX_KEYS_PER_SUB):
                    batch = keys[i : i + MAX_KEYS_PER_SUB]
                    await self._send_sub(
                        {"method": "subscribeTokenTrade", "keys": batch}
                    )
                logger.info(f"Restored: {len(keys)} token trade subscriptions")

            if self._subscribed_wallet_keys:
                keys = list(self._subscribed_wallet_keys)
                for i in range(0, len(keys), MAX_KEYS_PER_SUB):
                    batch = keys[i : i + MAX_KEYS_PER_SUB]
                    await self._send_sub(
                        {"method": "subscribeAccountTrade", "keys": batch}
                    )
                logger.info(f"Restored: {len(keys)} wallet trade subscriptions")

        except Exception as e:
            logger.error(f"Failed to restore PumpPortal subscriptions: {e}")

    def get_stats(self) -> dict[str, Any]:
        """Get connection and message statistics."""
        return {
            **self._stats,
            "connected": self._connected,
            "subscribed_tokens": len(self._subscribed_token_keys),
            "subscribed_wallets": len(self._subscribed_wallet_keys),
        }

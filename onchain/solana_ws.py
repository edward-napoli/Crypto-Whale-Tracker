"""Solana WebSocket client for real-time on-chain monitoring."""

import asyncio
import json
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Coroutine, Optional

from utils.logger import get_logger

logger = get_logger("crypto_bot.solana_ws")

# Type for subscription callbacks
SubscriptionCallback = Callable[[dict[str, Any]], Coroutine[Any, Any, None]]


@dataclass
class Subscription:
    """A WebSocket subscription."""

    subscription_id: int
    method: str  # logsSubscribe, accountSubscribe, etc.
    params: list[Any]
    callback: SubscriptionCallback
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class SolanaWebSocket:
    """
    Solana WebSocket client for real-time data streaming.

    Connects to Solana RPC WebSocket and allows subscribing to:
    - Program logs (logsSubscribe)
    - Account changes (accountSubscribe)
    - Slot updates (slotSubscribe)

    Features auto-reconnect and subscription restoration.
    """

    # Known program IDs
    PUMPFUN_PROGRAM = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
    RAYDIUM_AMM_PROGRAM = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"

    def __init__(
        self,
        ws_url: str = "wss://api.mainnet-beta.solana.com",
        commitment: str = "confirmed",
        max_reconnect_attempts: int = 10,
        reconnect_delay: float = 1.0,
    ):
        """
        Initialize the WebSocket client.

        Args:
            ws_url: Solana WebSocket RPC URL
            commitment: Commitment level (processed, confirmed, finalized)
            max_reconnect_attempts: Max reconnection attempts before giving up
            reconnect_delay: Initial delay between reconnection attempts (doubles each time)
        """
        self._ws_url = ws_url
        self._commitment = commitment
        self._max_reconnect_attempts = max_reconnect_attempts
        self._reconnect_delay = reconnect_delay

        self._websocket = None
        self._connected = False
        self._running = False
        self._receive_task: Optional[asyncio.Task] = None
        self._heartbeat_task: Optional[asyncio.Task] = None

        # Subscription management
        self._subscriptions: dict[int, Subscription] = {}
        self._pending_requests: dict[int, asyncio.Future] = {}
        self._request_id = 0
        self._reconnect_attempts = 0

        # Liveness tracking
        self._last_message_time: float = 0.0

        # Stats
        self._stats = {
            "messages_received": 0,
            "reconnections": 0,
            "errors": 0,
        }

    @property
    def connected(self) -> bool:
        """Check if WebSocket is connected."""
        return self._connected and self._websocket is not None

    def _next_request_id(self) -> int:
        """Get next request ID."""
        self._request_id += 1
        return self._request_id

    async def connect(self) -> bool:
        """
        Connect to the WebSocket server.

        Returns:
            True if connected successfully
        """
        try:
            import websockets

            logger.info(f"Connecting to Solana WebSocket: {self._ws_url}")
            self._websocket = await websockets.connect(
                self._ws_url,
                ping_interval=30,
                ping_timeout=10,
                close_timeout=5,
            )
            self._connected = True
            self._running = True
            self._reconnect_attempts = 0

            # Start receive loop
            self._receive_task = asyncio.create_task(self._receive_loop())

            # Start heartbeat
            self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

            logger.info("Solana WebSocket connected successfully")
            return True

        except Exception as e:
            logger.error(f"Failed to connect to Solana WebSocket: {e}")
            self._connected = False
            return False

    async def disconnect(self) -> None:
        """Disconnect from the WebSocket server."""
        self._running = False
        self._connected = False

        # Cancel tasks
        if self._receive_task:
            self._receive_task.cancel()
            try:
                await self._receive_task
            except asyncio.CancelledError:
                pass
            self._receive_task = None

        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
            self._heartbeat_task = None

        # Close WebSocket
        if self._websocket:
            await self._websocket.close()
            self._websocket = None

        logger.info("Solana WebSocket disconnected")

    def seconds_since_last_message(self) -> float:
        """How many seconds since we last received any message."""
        if self._last_message_time == 0:
            return 0.0
        return time.time() - self._last_message_time

    async def force_reconnect(self) -> None:
        """Force disconnect and reconnect (called by external watchdog)."""
        logger.warning("Solana WS force reconnect triggered by watchdog")
        self._connected = False
        if self._receive_task:
            self._receive_task.cancel()
            try:
                await self._receive_task
            except asyncio.CancelledError:
                pass
            self._receive_task = None
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            try:
                await self._heartbeat_task
            except asyncio.CancelledError:
                pass
            self._heartbeat_task = None
        if self._websocket:
            try:
                await self._websocket.close()
            except Exception:
                pass
            self._websocket = None
        self._reconnect_attempts = 0
        self._running = True
        asyncio.create_task(self._reconnect())

    async def _send(self, method: str, params: list[Any]) -> dict[str, Any]:
        """
        Send a JSON-RPC request and wait for response.

        Args:
            method: RPC method name
            params: Method parameters

        Returns:
            Response result
        """
        if not self._connected:
            raise ConnectionError("WebSocket not connected")

        request_id = self._next_request_id()
        request = {
            "jsonrpc": "2.0",
            "id": request_id,
            "method": method,
            "params": params,
        }

        # Create future for response
        future = asyncio.get_event_loop().create_future()
        self._pending_requests[request_id] = future

        try:
            await self._websocket.send(json.dumps(request))
            # Wait for response with timeout
            result = await asyncio.wait_for(future, timeout=30.0)
            return result
        except asyncio.TimeoutError:
            logger.error(f"Request {method} timed out")
            raise
        finally:
            self._pending_requests.pop(request_id, None)

    async def _receive_loop(self) -> None:
        """Main receive loop for WebSocket messages."""
        logger.debug("WebSocket receive loop started")

        try:
            async for message in self._websocket:
                self._stats["messages_received"] += 1
                self._last_message_time = time.time()

                try:
                    data = json.loads(message)
                    await self._handle_message(data)
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse WebSocket message: {e}")
                except Exception as e:
                    logger.error(f"Error handling WebSocket message: {e}", exc_info=True)
                    self._stats["errors"] += 1

        except asyncio.CancelledError:
            logger.debug("WebSocket receive loop cancelled")
        except Exception as e:
            logger.error(f"WebSocket receive loop error: {e}")
            self._connected = False
            if self._running:
                asyncio.create_task(self._reconnect())

    async def _handle_message(self, data: dict[str, Any]) -> None:
        """Handle a received WebSocket message."""
        # Check if this is a response to a request
        if "id" in data and data["id"] in self._pending_requests:
            future = self._pending_requests[data["id"]]
            if "error" in data:
                future.set_exception(Exception(data["error"]))
            else:
                future.set_result(data.get("result"))
            return

        # Check if this is a subscription notification
        if data.get("method") == "logsNotification":
            await self._handle_logs_notification(data)
        elif data.get("method") == "accountNotification":
            await self._handle_account_notification(data)
        elif data.get("method") == "slotNotification":
            await self._handle_slot_notification(data)

    async def _handle_logs_notification(self, data: dict[str, Any]) -> None:
        """Handle a logs subscription notification."""
        params = data.get("params", {})
        subscription_id = params.get("subscription")
        result = params.get("result", {})

        if subscription_id in self._subscriptions:
            subscription = self._subscriptions[subscription_id]
            try:
                await subscription.callback(result)
            except Exception as e:
                logger.error(f"Error in logs callback: {e}", exc_info=True)

    async def _handle_account_notification(self, data: dict[str, Any]) -> None:
        """Handle an account subscription notification."""
        params = data.get("params", {})
        subscription_id = params.get("subscription")
        result = params.get("result", {})

        if subscription_id in self._subscriptions:
            subscription = self._subscriptions[subscription_id]
            try:
                await subscription.callback(result)
            except Exception as e:
                logger.error(f"Error in account callback: {e}", exc_info=True)

    async def _handle_slot_notification(self, data: dict[str, Any]) -> None:
        """Handle a slot subscription notification."""
        params = data.get("params", {})
        subscription_id = params.get("subscription")
        result = params.get("result", {})

        if subscription_id in self._subscriptions:
            subscription = self._subscriptions[subscription_id]
            try:
                await subscription.callback(result)
            except Exception as e:
                logger.error(f"Error in slot callback: {e}", exc_info=True)

    async def _heartbeat_loop(self) -> None:
        """Send periodic pings to keep connection alive."""
        while self._running:
            try:
                await asyncio.sleep(30)
                if self._connected and self._websocket:
                    # The websockets library handles ping/pong automatically
                    # This is just to verify connection is still alive
                    pass
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Heartbeat error: {e}")

    async def _reconnect(self) -> None:
        """Attempt to reconnect to the WebSocket server (retries indefinitely)."""
        if not self._running:
            return

        self._reconnect_attempts += 1
        self._stats["reconnections"] += 1

        # Cap backoff at 60 seconds, retry indefinitely
        delay = min(60.0, self._reconnect_delay * (2 ** (min(self._reconnect_attempts, 6) - 1)))
        logger.info(
            f"Attempting reconnection in {delay:.1f}s "
            f"(attempt {self._reconnect_attempts})"
        )

        await asyncio.sleep(delay)

        try:
            if await self.connect():
                await self._restore_subscriptions()
            elif self._running:
                asyncio.create_task(self._reconnect())
        except Exception as e:
            logger.error(f"Solana WS reconnect failed: {e}")
            if self._running:
                asyncio.create_task(self._reconnect())

    async def _restore_subscriptions(self) -> None:
        """Restore all subscriptions after reconnection."""
        old_subscriptions = list(self._subscriptions.values())
        self._subscriptions.clear()

        for sub in old_subscriptions:
            try:
                if sub.method == "logsSubscribe":
                    await self._send(sub.method, sub.params)
                    logger.info(f"Restored subscription: {sub.method}")
            except Exception as e:
                logger.error(f"Failed to restore subscription: {e}")

    async def subscribe_program_logs(
        self,
        program_id: str,
        callback: SubscriptionCallback,
    ) -> int:
        """
        Subscribe to logs from a specific program.

        Args:
            program_id: Solana program ID to monitor
            callback: Async function called for each log entry

        Returns:
            Subscription ID
        """
        params = [
            {"mentions": [program_id]},
            {"commitment": self._commitment},
        ]

        result = await self._send("logsSubscribe", params)
        subscription_id = result

        self._subscriptions[subscription_id] = Subscription(
            subscription_id=subscription_id,
            method="logsSubscribe",
            params=params,
            callback=callback,
        )

        logger.info(f"Subscribed to program logs: {program_id} (sub_id: {subscription_id})")
        return subscription_id

    async def subscribe_account(
        self,
        pubkey: str,
        callback: SubscriptionCallback,
    ) -> int:
        """
        Subscribe to account changes.

        Args:
            pubkey: Account public key to monitor
            callback: Async function called for each change

        Returns:
            Subscription ID
        """
        params = [
            pubkey,
            {"commitment": self._commitment, "encoding": "jsonParsed"},
        ]

        result = await self._send("accountSubscribe", params)
        subscription_id = result

        self._subscriptions[subscription_id] = Subscription(
            subscription_id=subscription_id,
            method="accountSubscribe",
            params=params,
            callback=callback,
        )

        logger.info(f"Subscribed to account: {pubkey} (sub_id: {subscription_id})")
        return subscription_id

    async def unsubscribe(self, subscription_id: int) -> bool:
        """
        Unsubscribe from a subscription.

        Args:
            subscription_id: Subscription to cancel

        Returns:
            True if unsubscribed successfully
        """
        if subscription_id not in self._subscriptions:
            return False

        subscription = self._subscriptions[subscription_id]

        # Determine unsubscribe method
        if subscription.method == "logsSubscribe":
            method = "logsUnsubscribe"
        elif subscription.method == "accountSubscribe":
            method = "accountUnsubscribe"
        else:
            method = subscription.method.replace("Subscribe", "Unsubscribe")

        try:
            await self._send(method, [subscription_id])
            del self._subscriptions[subscription_id]
            logger.info(f"Unsubscribed: {subscription_id}")
            return True
        except Exception as e:
            logger.error(f"Failed to unsubscribe: {e}")
            return False

    def get_stats(self) -> dict[str, Any]:
        """Get WebSocket statistics."""
        return {
            **self._stats,
            "connected": self._connected,
            "active_subscriptions": len(self._subscriptions),
            "pending_requests": len(self._pending_requests),
        }


# Global instance
_solana_ws: Optional[SolanaWebSocket] = None


def get_solana_ws() -> SolanaWebSocket:
    """Get the global SolanaWebSocket instance."""
    global _solana_ws
    if _solana_ws is None:
        _solana_ws = SolanaWebSocket()
    return _solana_ws


def init_solana_ws(
    ws_url: str = "wss://api.mainnet-beta.solana.com",
    commitment: str = "confirmed",
) -> SolanaWebSocket:
    """Initialize the global SolanaWebSocket with custom settings."""
    global _solana_ws
    _solana_ws = SolanaWebSocket(ws_url=ws_url, commitment=commitment)
    return _solana_ws

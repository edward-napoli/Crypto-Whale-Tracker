"""Event bus for decoupled pub/sub architecture."""

import asyncio
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Coroutine, Optional

from utils.logger import get_logger

logger = get_logger("crypto_bot.event_bus")


class EventType(Enum):
    """Types of events in the system."""

    # On-chain events
    NEW_TOKEN_DETECTED = "new_token"
    TOKEN_GRADUATED = "token_graduated"
    WHALE_BUY = "whale_buy"
    WHALE_SELL = "whale_sell"
    WHALE_CONVERGENCE = "whale_convergence"
    DEV_SELL = "dev_sell"
    LIQUIDITY_ADDED = "liquidity_added"
    LIQUIDITY_REMOVED = "liquidity_removed"
    LARGE_BUY = "large_buy"
    LARGE_SELL = "large_sell"

    # Sentiment events
    SENTIMENT_SPIKE = "sentiment_spike"
    SENTIMENT_DROP = "sentiment_drop"

    # Signal events
    SIGNAL_GENERATED = "signal_generated"
    SIGNAL_EXPIRED = "signal_expired"

    # Trading events
    TRADE_EXECUTED = "trade_executed"
    POSITION_OPENED = "position_opened"
    POSITION_CLOSED = "position_closed"

    # System events
    WEBSOCKET_CONNECTED = "ws_connected"
    WEBSOCKET_DISCONNECTED = "ws_disconnected"
    ERROR = "error"


@dataclass
class Event:
    """An event in the system."""

    event_type: EventType
    data: dict[str, Any]
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    source: str = "unknown"
    event_id: Optional[str] = None

    def __post_init__(self):
        if self.event_id is None:
            self.event_id = f"{self.event_type.value}_{self.timestamp.timestamp()}"

    @property
    def age_ms(self) -> float:
        """Get age of event in milliseconds."""
        now = datetime.now(timezone.utc)
        return (now - self.timestamp).total_seconds() * 1000


# Type for event handlers
EventHandler = Callable[[Event], Coroutine[Any, Any, None]]


class EventBus:
    """
    Asynchronous event bus for pub/sub communication.

    Allows components to publish events and subscribe to event types
    without direct coupling between publishers and subscribers.
    """

    def __init__(self, max_event_age_ms: float = 500.0):
        """
        Initialize the event bus.

        Args:
            max_event_age_ms: Maximum age of events to process (older events are dropped)
        """
        self._subscribers: dict[EventType, list[EventHandler]] = {}
        self._all_subscribers: list[EventHandler] = []  # Subscribe to all events
        self._max_event_age_ms = max_event_age_ms
        self._event_queue: asyncio.Queue[Event] = asyncio.Queue()
        self._running = False
        self._processor_task: Optional[asyncio.Task] = None
        self._stats = {
            "events_published": 0,
            "events_processed": 0,
            "events_dropped": 0,
            "errors": 0,
        }

    def subscribe(self, event_type: EventType, handler: EventHandler) -> None:
        """
        Subscribe to a specific event type.

        Args:
            event_type: Type of event to subscribe to
            handler: Async function to call when event is published
        """
        if event_type not in self._subscribers:
            self._subscribers[event_type] = []
        self._subscribers[event_type].append(handler)
        logger.debug(f"Handler subscribed to {event_type.value}")

    def subscribe_all(self, handler: EventHandler) -> None:
        """
        Subscribe to all events.

        Args:
            handler: Async function to call for every event
        """
        self._all_subscribers.append(handler)
        logger.debug("Handler subscribed to all events")

    def unsubscribe(self, event_type: EventType, handler: EventHandler) -> bool:
        """
        Unsubscribe from an event type.

        Args:
            event_type: Type of event to unsubscribe from
            handler: Handler to remove

        Returns:
            True if handler was removed, False if not found
        """
        if event_type in self._subscribers:
            try:
                self._subscribers[event_type].remove(handler)
                return True
            except ValueError:
                return False
        return False

    async def publish(self, event: Event) -> None:
        """
        Publish an event to all subscribers.

        Args:
            event: Event to publish
        """
        self._stats["events_published"] += 1
        await self._event_queue.put(event)

    async def publish_new(
        self,
        event_type: EventType,
        data: dict[str, Any],
        source: str = "unknown",
    ) -> Event:
        """
        Create and publish a new event.

        Args:
            event_type: Type of event
            data: Event data
            source: Source of the event

        Returns:
            The created event
        """
        event = Event(event_type=event_type, data=data, source=source)
        await self.publish(event)
        return event

    async def _process_event(self, event: Event) -> None:
        """Process a single event by calling all relevant handlers."""
        # Check if event is too old
        if event.age_ms > self._max_event_age_ms:
            self._stats["events_dropped"] += 1
            logger.debug(
                f"Dropped stale event {event.event_type.value} "
                f"(age: {event.age_ms:.1f}ms)"
            )
            return

        self._stats["events_processed"] += 1

        # Get handlers for this event type
        handlers = self._subscribers.get(event.event_type, []) + self._all_subscribers

        if not handlers:
            return

        # Call all handlers concurrently
        tasks = [self._safe_call(handler, event) for handler in handlers]
        await asyncio.gather(*tasks)

    async def _safe_call(self, handler: EventHandler, event: Event) -> None:
        """Safely call a handler, catching any exceptions."""
        try:
            await handler(event)
        except Exception as e:
            self._stats["errors"] += 1
            logger.error(
                f"Error in event handler for {event.event_type.value}: {e}",
                exc_info=True,
            )

    async def _process_loop(self) -> None:
        """Main event processing loop."""
        logger.info("Event bus processor started")
        while self._running:
            try:
                # Wait for event with timeout
                try:
                    event = await asyncio.wait_for(
                        self._event_queue.get(),
                        timeout=1.0,
                    )
                    await self._process_event(event)
                except asyncio.TimeoutError:
                    continue
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Error in event processing loop: {e}", exc_info=True)
                await asyncio.sleep(0.1)

        logger.info("Event bus processor stopped")

    async def start(self) -> None:
        """Start the event processor."""
        if self._running:
            return

        self._running = True
        self._processor_task = asyncio.create_task(self._process_loop())
        logger.info("Event bus started")

    async def stop(self) -> None:
        """Stop the event processor."""
        self._running = False
        if self._processor_task:
            self._processor_task.cancel()
            try:
                await self._processor_task
            except asyncio.CancelledError:
                pass
            self._processor_task = None
        logger.info("Event bus stopped")

    def get_stats(self) -> dict[str, int]:
        """Get event bus statistics."""
        return self._stats.copy()

    @property
    def queue_size(self) -> int:
        """Get current queue size."""
        return self._event_queue.qsize()


# Global event bus instance
_event_bus: Optional[EventBus] = None


def get_event_bus() -> EventBus:
    """Get the global event bus instance."""
    global _event_bus
    if _event_bus is None:
        _event_bus = EventBus()
    return _event_bus


def init_event_bus(max_event_age_ms: float = 500.0) -> EventBus:
    """Initialize the global event bus with custom settings."""
    global _event_bus
    _event_bus = EventBus(max_event_age_ms=max_event_age_ms)
    return _event_bus

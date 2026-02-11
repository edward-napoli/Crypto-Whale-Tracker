"""FastAPI web dashboard application."""

import asyncio
from pathlib import Path
from typing import Any

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse

from config.settings import DashboardConfig
from dashboard.data_collector import DashboardDataCollector
from utils.logger import get_logger

logger = get_logger("crypto_bot.dashboard")

STATIC_DIR = Path(__file__).parent / "static"


class ConnectionManager:
    """Manages active WebSocket connections."""

    def __init__(self):
        self.active: list[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active.append(websocket)
        logger.info(f"Dashboard client connected ({len(self.active)} total)")

    def disconnect(self, websocket: WebSocket):
        self.active.remove(websocket)
        logger.info(f"Dashboard client disconnected ({len(self.active)} total)")

    async def broadcast(self, message: dict):
        dead = []
        for ws in self.active:
            try:
                await ws.send_json(message)
            except Exception:
                dead.append(ws)
        for ws in dead:
            self.active.remove(ws)


_manager = ConnectionManager()
_collector: DashboardDataCollector | None = None
_config: DashboardConfig | None = None

app = FastAPI(title="Whale Tracker Dashboard", docs_url=None, redoc_url=None)


@app.get("/")
async def serve_index():
    return FileResponse(STATIC_DIR / "index.html", media_type="text/html")


@app.get("/api/snapshot")
async def get_snapshot():
    if _collector is None:
        return JSONResponse({"error": "Not initialized"}, status_code=503)
    try:
        data = await _collector.get_full_snapshot()
        return JSONResponse(data)
    except Exception as e:
        logger.error(f"Snapshot error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/report")
async def get_report(interval: int = 15):
    if _collector is None:
        return JSONResponse({"error": "Not initialized"}, status_code=503)
    if interval not in (15, 30, 60, 1440):
        return JSONResponse({"error": "Invalid interval. Use 15, 30, 60, or 1440."}, status_code=400)
    try:
        report = await _collector.generate_report(interval)
        return JSONResponse(report)
    except Exception as e:
        logger.error(f"Report error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/trade-history")
async def get_trade_history(page: int = 1, per_page: int = 50):
    """Paginated closed trade history."""
    if _collector is None:
        return JSONResponse({"error": "Not initialized"}, status_code=503)
    try:
        offset = (page - 1) * per_page
        trades = _collector.get_closed_trades(limit=per_page, offset=offset)
        total = _collector.get_closed_trades_count()
        return JSONResponse({
            "trades": trades,
            "total": total,
            "page": page,
            "per_page": per_page,
            "total_pages": (total + per_page - 1) // per_page if per_page > 0 else 0,
        })
    except Exception as e:
        logger.error(f"Trade history error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.get("/api/equity-history")
async def get_equity_history(hours: int = 24):
    """Persistent equity history from database."""
    if _collector is None:
        return JSONResponse({"error": "Not initialized"}, status_code=503)
    try:
        history = _collector.get_persistent_equity(hours=hours)
        return JSONResponse({"history": history})
    except Exception as e:
        logger.error(f"Equity history error: {e}")
        return JSONResponse({"error": str(e)}, status_code=500)


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await _manager.connect(websocket)
    try:
        while True:
            # Keep connection alive; client doesn't send data
            await websocket.receive_text()
    except WebSocketDisconnect:
        _manager.disconnect(websocket)
    except Exception:
        _manager.disconnect(websocket)


def create_dashboard_app(
    bot: Any, config: DashboardConfig
) -> tuple[FastAPI, DashboardDataCollector]:
    """Create and wire the dashboard app to a bot instance."""
    global _collector, _config
    _config = config
    _collector = DashboardDataCollector(bot, config)
    return app, _collector


async def start_ws_push_loop(
    collector: DashboardDataCollector, config: DashboardConfig
):
    """Periodically push state updates to all WebSocket clients."""
    interval = config.ws_push_interval_ms / 1000.0
    while True:
        if _manager.active:
            try:
                snapshot = await collector.get_update_snapshot()
                await _manager.broadcast({"type": "state_update", "data": snapshot})
            except Exception as e:
                logger.error(f"WS push error: {e}")
        await asyncio.sleep(interval)

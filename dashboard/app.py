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
async def get_trade_history(
    page: int = 1,
    per_page: int = 50,
    strategy: str = "",
    result: str = "",
    all_sessions: bool = False,
    view_session_id: int = 0,
):
    """Paginated closed trade history with optional filters.

    view_session_id: if non-zero, show trades for that specific session.
    all_sessions: if true, ignore session filter entirely.
    Otherwise: current session only.
    """
    if _collector is None:
        return JSONResponse({"error": "Not initialized"}, status_code=503)
    try:
        offset = (page - 1) * per_page
        strat_filter = strategy if strategy else None
        result_filter = result if result in ("win", "loss") else None

        # Resolve which session to scope to
        if all_sessions:
            sid = None
        elif view_session_id:
            sid = view_session_id
        else:
            sid = _collector._session_id

        if strat_filter or result_filter:
            trades_raw = _collector.bot.db.get_closed_trades_filtered(
                limit=per_page, offset=offset,
                strategy=strat_filter, result_filter=result_filter,
                session_id=sid,
            )
            total = _collector.bot.db.get_closed_trades_count_filtered(
                strategy=strat_filter, result_filter=result_filter,
                session_id=sid,
            )
            trades = [_collector._serialize_closed_trade(t) for t in trades_raw]
        else:
            trades_raw = _collector.bot.db.get_closed_trades(
                limit=per_page, offset=offset, session_id=sid
            )
            trades = [_collector._serialize_closed_trade(t) for t in trades_raw]
            total = _collector.bot.db.get_closed_trades_count(session_id=sid)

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


@app.get("/api/analytics")
async def get_analytics(session_id: int = 0):
    """Get comprehensive analytics data. session_id=0 means current session."""
    if _collector is None:
        return JSONResponse({"error": "Not initialized"}, status_code=503)
    try:
        sid = session_id if session_id else None
        analytics = await asyncio.to_thread(_collector.get_analytics, sid)
        return JSONResponse(analytics)
    except Exception as e:
        logger.error(f"Analytics error: {e}")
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


@app.get("/api/sessions")
async def get_sessions():
    """Get all trading sessions."""
    if _collector is None:
        return JSONResponse({"error": "Not initialized"}, status_code=503)
    try:
        sessions = _collector.bot.db.get_all_sessions()
        return JSONResponse({
            "sessions": [
                {
                    "id": s.id,
                    "started_at": s.started_at.isoformat() if s.started_at else None,
                    "ended_at": s.ended_at.isoformat() if s.ended_at else None,
                    "initial_balance": s.initial_balance,
                    "final_balance": s.final_balance,
                }
                for s in sessions
            ],
            "current_session_id": _collector._session_id,
        })
    except Exception as e:
        logger.error(f"Sessions error: {e}")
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
    """Push updates at two frequencies: fast price-only (500ms) + full snapshot (2s)."""
    fast_interval = 0.5  # 500ms for real-time price updates
    full_interval = config.ws_push_interval_ms / 1000.0  # Full snapshot rate
    slow_every = max(1, int(full_interval / fast_interval))  # Full snapshot every N fast cycles
    cycle = 0

    while True:
        if _manager.active:
            try:
                cycle += 1
                if cycle % slow_every == 0:
                    # Full snapshot (includes DB queries, equity, trades, stats)
                    snapshot = await collector.get_update_snapshot()
                    await _manager.broadcast({"type": "state_update", "data": snapshot})
                else:
                    # Lightweight price-only update (no DB queries)
                    price_data = collector.get_price_update()
                    if price_data["positions"]:
                        await _manager.broadcast({"type": "price_update", "data": price_data})
            except Exception as e:
                logger.error(f"WS push error: {e}")
        await asyncio.sleep(fast_interval)

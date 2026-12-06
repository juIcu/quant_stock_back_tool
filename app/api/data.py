"""数据刷新 / 定时任务状态接口。

POST /api/data/refresh      手动触发增量抓取（后台线程执行，立即返回）
GET  /api/data/task-status  查看调度器状态、抓取进度、上次更新时间
"""
from __future__ import annotations

import threading

from fastapi import APIRouter
from sqlalchemy import text

from ..config import settings
from ..database import engine
from ..schemas import RefreshRequest
from ..services import task_state
from ..services.scheduler import scheduler_status
from ..services.tasks import run_refresh_pipeline
from ..utils import json_safe

router = APIRouter(prefix="/data", tags=["数据"])


def ok(data=None, message: str = "ok") -> dict:
    return {"code": 0, "message": message, "data": json_safe(data)}


def _db_stats() -> dict:
    with engine.connect() as conn:
        total_bars = conn.execute(text("SELECT COUNT(*) FROM kline_daily")).scalar() or 0
        total_symbols = conn.execute(text("SELECT COUNT(DISTINCT symbol) FROM kline_daily")).scalar() or 0
        latest = conn.execute(text("SELECT MAX(trade_date) FROM kline_daily")).scalar()
    return {
        "total_bars": int(total_bars),
        "total_symbols": int(total_symbols),
        "latest_trade_date": str(latest) if latest else None,
    }


@router.post("/refresh", summary="手动刷新行情（增量抓取 + 自动重算选股）")
def refresh(req: RefreshRequest):
    state = task_state.snapshot()
    if state["running"]:
        return ok(state, "已有刷新任务正在执行，请等待完成")

    # 后台线程执行，接口立即返回；前端通过 /api/data/task-status 轮询进度
    thread = threading.Thread(
        target=run_refresh_pipeline,
        kwargs={
            "trigger": "manual",
            "full": req.full,
            "max_symbols": req.max_symbols or int(settings.get("crawler.max_symbols", 0) or 0) or None,
            "recompute": req.recompute,
        },
        daemon=True,
        name="market-refresh",
    )
    thread.start()
    return ok({
        "accepted": True,
        "message": "刷新任务已启动，请通过 task-status 查看进度",
        "state": task_state.snapshot(),
    })


@router.get("/task-status", summary="获取定时任务状态与刷新进度")
def task_status():
    return ok({
        "state": task_state.snapshot(),
        "scheduler": scheduler_status(),
        "database": _db_stats(),
    })

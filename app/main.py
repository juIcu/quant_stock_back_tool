"""FastAPI 主入口。

启动时：建表 → 启动 APScheduler → 提供服务；
关闭时：停止调度器（服务关闭后不会再有定时爬虫，符合需求约束）。
"""
from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from .api import backtest, data, stock, strategy
from .config import BASE_DIR, settings
from .database import init_db
from .services.boards import ensure_boards_async
from .services.scheduler import shutdown_scheduler, start_scheduler


def _setup_logging() -> None:
    level = getattr(logging, str(settings.get("logging.level", "INFO")).upper(), logging.INFO)
    log_file = Path(settings.get("logging.file", "data/app.log"))
    if not log_file.is_absolute():
        log_file = BASE_DIR / log_file
    log_file.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        handlers=[logging.StreamHandler(), logging.FileHandler(log_file, encoding="utf-8")],
    )


@asynccontextmanager
async def lifespan(app: FastAPI):  # noqa: ARG001
    _setup_logging()
    init_db()
    start_scheduler()
    # 板块/赛道数据过期时后台补齐（不阻塞启动，失败也不影响服务）
    ensure_boards_async()
    yield
    shutdown_scheduler()


app = FastAPI(
    title=settings.get("app.title", "量化选股工具 API"),
    version=settings.get("app.version", "1.0.0"),
    description="自用 A 股 / ETF 选股分析平台（只读分析，不含任何实盘交易能力）",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.get("app.cors_origins", ["*"]),
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

app.include_router(strategy.router, prefix="/api")
app.include_router(stock.router, prefix="/api")
app.include_router(backtest.router, prefix="/api")
app.include_router(data.router, prefix="/api")


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception):  # noqa: ARG001
    logging.getLogger("app").exception("未处理异常: %s", exc)
    return JSONResponse(status_code=500, content={"code": 500, "message": f"服务内部错误: {exc}", "data": None})


@app.get("/api/health", tags=["系统"], summary="健康检查")
def health():
    return {"code": 0, "message": "ok", "data": {"status": "healthy"}}

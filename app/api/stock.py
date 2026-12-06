"""选股执行 + 标的详情接口。"""
from __future__ import annotations

import json
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import text
from sqlalchemy.orm import Session

from ..config import settings
from ..database import get_db
from ..models import DailyPickResult, KlineDaily, StockInfo, StrategyConfig
from ..schemas import FilterRequest, SearchRequest, model_to_dict
from ..services.backtester import run_backtest
from ..services.indicators import (
    build_signals, calc_score, calc_trend, compute_indicators, score_to_level,
)
from ..services.screener import screening_service
from ..utils import json_safe

router = APIRouter(prefix="/stock", tags=["选股"])


def ok(data=None, message: str = "ok") -> dict:
    return {"code": 0, "message": message, "data": json_safe(data)}


def _series(df: pd.DataFrame, column: str, digits: int = 3) -> List[Optional[float]]:
    """把指标列转成 ECharts 可直接用的数组（NaN → null）。"""
    if column not in df.columns:
        return [None] * len(df)
    values = []
    for value in df[column].tolist():
        try:
            number = float(value)
            values.append(round(number, digits) if np.isfinite(number) else None)
        except (TypeError, ValueError):
            values.append(None)
    return values


# ---------------------------------------------------------------------------
# 执行选股
# ---------------------------------------------------------------------------
@router.post("/filter", summary="执行选股，返回 TOP 榜单")
def filter_stocks(req: FilterRequest, db: Session = Depends(get_db)):
    conditions = [model_to_dict(c) for c in (req.conditions or [])]
    logic = req.logic or "AND"
    trend_params = req.trend_params or {}
    weights: Dict[str, float] = {}
    strategy_id = -1
    strategy_name = "临时筛选"

    if req.strategy_id:
        strategy = db.get(StrategyConfig, req.strategy_id)
        if strategy is None:
            raise HTTPException(status_code=404, detail="选股方案不存在")
        conditions = json.loads(strategy.conditions or "[]")
        logic = strategy.logic
        trend_params = json.loads(strategy.trend_params or "{}") or trend_params
        weights = json.loads(strategy.weights or "{}") or {}
        strategy_id = strategy.id
        strategy_name = strategy.name
    elif not conditions:
        # 无条件的全市场评分：落库到固定的 universe 策略 ID
        strategy_id = int(settings.get("screener.universe_strategy_id", 0))
        strategy_name = "全市场评分"

    try:
        result = screening_service.run(
            conditions=conditions,
            logic=logic,
            trend_params=trend_params,
            weights=weights,
            asset_types=req.asset_types or ["stock", "etf"],
            limit=req.limit,
            max_symbols=req.max_symbols,
            strategy_id=strategy_id,
            strategy_name=strategy_name,
            persist=req.persist,
        )
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=f"选股失败: {exc}") from exc

    return ok(result)


# ---------------------------------------------------------------------------
# 搜索标的（代码 / 名称）并返回评分
# ---------------------------------------------------------------------------
@router.post("/search", summary="按代码或名称搜索个股/ETF，并按当前策略返回评分")
def search_stocks(req: SearchRequest, db: Session = Depends(get_db)):
    kw = req.keyword.strip()
    if not kw:
        raise HTTPException(status_code=400, detail="请输入代码或名称")

    # 兼容 "sh510300" / "510300.SH" 等写法：代码匹配只取数字部分
    code_kw = "".join(ch for ch in kw if ch.isdigit()) or kw

    def _escape(value: str) -> str:
        # LIKE 特殊字符转义，避免用户输入 % / _ 影响匹配范围
        return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")

    sql = text("""
        SELECT symbol, MAX(name) AS name, MAX(asset_type) AS asset_type
        FROM kline_daily
        WHERE symbol LIKE :code_prefix ESCAPE '\\' OR name LIKE :name_contains ESCAPE '\\'
        GROUP BY symbol
        ORDER BY CASE
                     WHEN symbol = :code_exact THEN 0
                     WHEN symbol LIKE :code_prefix ESCAPE '\\' THEN 1
                     ELSE 2
                 END,
                 symbol
        LIMIT :limit
    """)
    rows = db.execute(sql, {
        "code_exact": code_kw,
        "code_prefix": f"{_escape(code_kw)}%",
        "name_contains": f"%{_escape(kw)}%",
        "limit": req.limit,
    }).fetchall()

    candidates = [{"symbol": row[0], "name": row[1], "asset_type": row[2]} for row in rows]
    symbols = [item["symbol"] for item in candidates]
    if not symbols:
        is_code = code_kw.isdigit() and len(code_kw) == 6
        return ok({
            "keyword": kw, "total": 0, "candidates": [], "items": [],
            "trade_date": None,
            "message": (
                "该代码尚未入库（可能不在 ETF 标的池），请点击【手动刷新行情数据】后再搜索"
                if is_code else "未找到匹配的代码或名称"
            ),
        })

    # 与"执行选股"共用同一套条件 / 权重 / 趋势参数，保证同一标的评分一致
    conditions = [model_to_dict(c) for c in (req.conditions or [])]
    logic = req.logic or "AND"
    trend_params = req.trend_params or {}
    weights: Dict[str, float] = {}
    strategy_id = -1
    strategy_name = "搜索结果"
    if req.strategy_id:
        strategy = db.get(StrategyConfig, req.strategy_id)
        if strategy is None:
            raise HTTPException(status_code=404, detail="选股方案不存在")
        conditions = json.loads(strategy.conditions or "[]")
        logic = strategy.logic
        trend_params = json.loads(strategy.trend_params or "{}") or trend_params
        weights = json.loads(strategy.weights or "{}") or {}
        strategy_id = strategy.id
        strategy_name = strategy.name

    # 搜索不落库、不按成交额过滤；即使不满足筛选条件也返回评分
    result = screening_service.run(
        conditions=conditions,
        logic=logic,
        trend_params=trend_params,
        weights=weights,
        asset_types=req.asset_types or ["stock", "etf"],
        limit=len(symbols),
        symbols=symbols,
        strategy_id=strategy_id,
        strategy_name=strategy_name,
        persist=False,
        keep_unmatched=True,
    )
    items = result.get("items", [])
    return ok({
        "keyword": kw,
        "total": len(symbols),
        "candidates": candidates,
        "items": items,
        "trade_date": result.get("trade_date"),
        "message": result.get("message") if not items else None,
    })


# ---------------------------------------------------------------------------
# 标的详情
# ---------------------------------------------------------------------------
@router.get("/detail", summary="获取单标的K线、指标、信号与回测指标")
def stock_detail(
    symbol: str = Query(..., description="标的代码"),
    asset_type: str = Query("stock", description="stock / etf"),
    days: int = Query(300, ge=60, le=2000, description="K线展示根数"),
    fast: int = Query(5, ge=2, le=120, description="信号快均线"),
    slow: int = Query(20, ge=3, le=250, description="信号慢均线"),
    start_date: Optional[str] = Query(None, description="回测起始日 YYYY-MM-DD"),
    end_date: Optional[str] = Query(None, description="回测结束日 YYYY-MM-DD"),
    db: Session = Depends(get_db),
):
    rows = (
        db.query(KlineDaily)
        .filter(KlineDaily.symbol == symbol)
        .order_by(KlineDaily.trade_date.desc())
        .limit(days)
        .all()
    )
    if not rows:
        raise HTTPException(status_code=404, detail="本地行情库暂无该标的，请先刷新行情数据")
    rows.reverse()

    df = pd.DataFrame([{
        "trade_date": r.trade_date,
        "open": r.open, "high": r.high, "low": r.low, "close": r.close,
        "volume": r.volume, "amount": r.amount, "turnover_rate": r.turnover_rate,
        "amplitude": r.amplitude, "pct_chg": r.pct_chg,
    } for r in rows])
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    df = df.set_index("trade_date").sort_index()

    indicators = compute_indicators(df)
    ma_windows = settings.get("indicator.ma_windows", [5, 10, 20, 60])

    # 趋势 / 评分优先复用当天"全市场评分"结果，保证与列表页一致
    snapshot = (
        db.query(DailyPickResult)
        .filter(
            DailyPickResult.symbol == symbol,
            DailyPickResult.strategy_id == int(settings.get("screener.universe_strategy_id", 0)),
        )
        .order_by(DailyPickResult.trade_date.desc())
        .first()
    )
    trend = snapshot.trend if snapshot else calc_trend(indicators)
    if snapshot:
        score, level = float(snapshot.score or 0), snapshot.level
        core_metrics = json.loads(snapshot.core_metrics or "{}")
    else:
        score, core_metrics = calc_score(indicators, 0, 0, trend)
        level = score_to_level(score)

    info = db.get(StockInfo, symbol)
    fundamental = info.to_dict() if info else {}

    # 回测（默认参数；区间默认与图表一致）
    backtest_result: Dict[str, Any]
    try:
        backtest_result = run_backtest(
            df, symbol=symbol, asset_type=asset_type,
            start_date=start_date, end_date=end_date,
            strategy_type="ma_cross", params={"fast": fast, "slow": slow},
        )
    except Exception as exc:  # noqa: BLE001 - 数据不足等情况不阻塞详情展示
        backtest_result = {"error": str(exc)}

    signals = build_signals(indicators, fast=fast, slow=slow)
    if start_date:
        signals = [s for s in signals if s["date"] >= start_date]

    payload = {
        "symbol": symbol,
        "name": rows[-1].name,
        "asset_type": asset_type,
        "dates": [d.strftime("%Y-%m-%d") for d in indicators.index],
        # ECharts candlestick 数据顺序：[open, close, low, high]
        "kline": [
            [round(float(o), 3), round(float(c), 3), round(float(l), 3), round(float(h), 3)]
            for o, c, l, h in zip(
                indicators["open"], indicators["close"], indicators["low"], indicators["high"]
            )
        ],
        "volume": _series(indicators, "volume", 0),
        "pct_chg": _series(indicators, "pct_chg", 2),
        "ma": {f"ma{w}": _series(indicators, f"ma{w}") for w in ma_windows},
        "macd": {
            "diff": _series(indicators, "macd_diff", 4),
            "dea": _series(indicators, "macd_signal", 4),
            "hist": _series(indicators, "macd_hist", 4),
        },
        "rsi": _series(indicators, "rsi", 2),
        "trend": trend,
        "score": score,
        "level": level,
        "core_metrics": core_metrics,
        "fundamental": fundamental,
        "signals": signals,
        "backtest": backtest_result,
        "params": {"fast": fast, "slow": slow, "days": days},
    }
    return ok(payload)

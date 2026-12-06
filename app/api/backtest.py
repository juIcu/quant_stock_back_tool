"""回测接口：调用 vectorbt，只返回数值结果，不生成任何图表。"""
from __future__ import annotations

import pandas as pd
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.orm import Session

from ..database import get_db
from ..models import KlineDaily
from ..schemas import BacktestRequest
from ..services.backtester import run_backtest
from ..utils import json_safe

router = APIRouter(prefix="/backtest", tags=["回测"])


@router.post("/run", summary="运行 vectorbt 回测")
def backtest(req: BacktestRequest, db: Session = Depends(get_db)):
    query = db.query(KlineDaily).filter(KlineDaily.symbol == req.symbol)
    rows = query.filter(KlineDaily.asset_type == req.asset_type).order_by(KlineDaily.trade_date).all()
    if not rows:
        # 前端传错 asset_type 时兜底：按代码查，并用库里真实的类型决定是否收印花税
        rows = query.order_by(KlineDaily.trade_date).all()
        if rows:
            req.asset_type = rows[-1].asset_type
    if len(rows) < 30:
        raise HTTPException(status_code=404, detail="本地行情库数据不足，请先刷新行情数据")

    df = pd.DataFrame([{
        "trade_date": r.trade_date,
        "open": r.open, "high": r.high, "low": r.low, "close": r.close,
        "volume": r.volume, "amount": r.amount,
        "turnover_rate": r.turnover_rate, "amplitude": r.amplitude, "pct_chg": r.pct_chg,
    } for r in rows])
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    df = df.set_index("trade_date").sort_index()

    try:
        result = run_backtest(
            df,
            symbol=req.symbol,
            asset_type=req.asset_type,
            start_date=req.start_date,
            end_date=req.end_date,
            init_cash=req.init_cash,
            commission=req.commission,
            slippage=req.slippage,
            stamp_duty=req.stamp_duty,
            strategy_type=req.strategy_type,
            params=req.params,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:  # noqa: BLE001
        raise HTTPException(status_code=500, detail=f"回测失败: {exc}") from exc

    return {"code": 0, "message": "ok", "data": json_safe(result)}

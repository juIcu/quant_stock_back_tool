"""vectorbt 回测封装。

硬性约束落实：
1. **不产生任何图表**：只返回净值曲线 / 回撤曲线 / 交易记录的原始数值（JSON）；
2. **无未来函数**：所有信号由 T 日收盘数据生成，``shift(1)`` 后以 T+1 日**开盘价**成交；
3. **前复权**：K线本身就是入库存好的前复权数据；
4. **费用区分**：佣金/过户费双边，印花税仅股票卖出收取（ETF 自动忽略）。
"""
from __future__ import annotations

import math
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
import vectorbt as vbt

from ..config import settings
from .indicators import compute_indicators, ensure_ma


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        number = float(value)
        if not np.isfinite(number):
            return default
        return number
    except (TypeError, ValueError):
        return default


def _downsample(series: pd.Series, max_points: int) -> pd.Series:
    """等距抽样，避免把上万点塞给前端 ECharts。"""
    if len(series) <= max_points:
        return series
    step = math.ceil(len(series) / max_points)
    sampled = series.iloc[::step]
    if sampled.index[-1] != series.index[-1]:
        sampled = pd.concat([sampled, series.iloc[[-1]]])
    return sampled


def _build_signals(df: pd.DataFrame, strategy_type: str, params: Dict[str, Any]) -> tuple:
    """返回 (entries, exits)，均为"收盘确认"信号，未做 shift。"""
    close = df["close"].astype(float)

    if strategy_type == "macd_cross":
        cfg = dict(settings.get("backtest.macd_cross", {}))
        cfg.update(params or {})
        macd = vbt.MACD.run(
            close,
            fast_window=int(cfg.get("fast", 12)),
            slow_window=int(cfg.get("slow", 26)),
            signal_window=int(cfg.get("signal", 9)),
        )
        diff, signal_line = macd.macd, macd.signal
        entries = (diff > signal_line) & (diff.shift(1) <= signal_line.shift(1))
        exits = (diff < signal_line) & (diff.shift(1) >= signal_line.shift(1))
        return entries, exits

    # 默认：双均线金叉 / 死叉
    cfg = dict(settings.get("backtest.ma_cross", {}))
    cfg.update(params or {})
    fast = int(cfg.get("fast", 5))
    slow = int(cfg.get("slow", 20))
    ma_fast = ensure_ma(df, fast)
    ma_slow = ensure_ma(df, slow)
    entries = (ma_fast > ma_slow) & (ma_fast.shift(1) <= ma_slow.shift(1))
    exits = (ma_fast < ma_slow) & (ma_fast.shift(1) >= ma_slow.shift(1))
    return entries, exits


def _extract_trades(portfolio) -> List[Dict[str, Any]]:
    """把 vectorbt 交易记录转成纯 Python 列表。

    兼容 vectorbt 1.x（返回 DataFrame）与旧版（返回 numpy recarray）。
    """
    records = getattr(portfolio.trades, "records", None)
    if records is None or len(records) == 0:
        return []

    if hasattr(records, "columns"):  # DataFrame
        items = records.to_dict("records")
    else:                            # numpy structured array
        names = records.dtype.names or ()
        items = [{name: record[name] for name in names} for record in records]

    trades: List[Dict[str, Any]] = []
    for data in items:
        trades.append({
            "entry_idx": int(_safe_float(data.get("entry_idx"), -1)),
            "exit_idx": int(_safe_float(data.get("exit_idx"), -1)),
            "size": _safe_float(data.get("size")),
            "entry_price": _safe_float(data.get("entry_price")),
            "exit_price": _safe_float(data.get("exit_price")),
            "pnl": _safe_float(data.get("pnl")),
            "return": _safe_float(data.get("return")),
            "status": int(_safe_float(data.get("status"), 1)),
        })
    return trades


def run_backtest(
    df: pd.DataFrame,
    symbol: str = "",
    asset_type: str = "stock",
    start_date: Optional[str] = None,
    end_date: Optional[str] = None,
    init_cash: Optional[float] = None,
    commission: Optional[float] = None,
    slippage: Optional[float] = None,
    stamp_duty: Optional[float] = None,
    strategy_type: str = "ma_cross",
    params: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """执行回测并返回可直接 JSON 序列化的结果。"""
    if df is None or len(df) < 30:
        raise ValueError("历史数据不足，无法回测（至少需要 30 根K线）")

    bt_cfg = settings.get("backtest", {})
    init_cash = float(init_cash if init_cash is not None else bt_cfg.get("init_cash", 100000))
    commission = float(commission if commission is not None else bt_cfg.get("commission", 0.0003))
    slippage = float(slippage if slippage is not None else bt_cfg.get("slippage", 0.001))
    transfer_fee = float(bt_cfg.get("transfer_fee", 0.00001))
    # ETF 不收印花税，即使前端传了值也强制置零
    duty = 0.0 if asset_type == "etf" else float(
        stamp_duty if stamp_duty is not None else bt_cfg.get("stamp_duty", 0.001)
    )
    max_points = int(bt_cfg.get("max_points", 1500))

    # 1) 指标在完整历史上计算，避免窗口边界失真
    data = compute_indicators(df)
    entries, exits = _build_signals(data, strategy_type, params or {})

    # 2) 时间区间切片
    mask = pd.Series(True, index=data.index)
    if start_date:
        mask &= data.index >= pd.to_datetime(start_date)
    if end_date:
        mask &= data.index <= pd.to_datetime(end_date)
    data = data[mask]
    if len(data) < 30:
        raise ValueError("所选区间内K线不足 30 根，请放宽起止日期")

    # 3) 关键：信号 T 日收盘确认 → T+1 日成交，彻底规避未来函数
    entries = entries[mask].shift(1).fillna(False).astype(bool)
    exits = exits[mask].shift(1).fillna(False).astype(bool)

    close = data["close"].astype(float)
    # 以次日开盘价成交；开盘价缺失时退化为收盘价
    open_price = data["open"].astype(float).where(lambda s: s > 0, close)

    buy_fee = commission + (transfer_fee if asset_type == "stock" else 0.0)
    # size=np.inf 表示每次信号都以全部可用资金满仓进出
    portfolio = vbt.Portfolio.from_signals(
        close=close,
        entries=entries,
        exits=exits,
        price=open_price,
        size=np.inf,
        fees=buy_fee,
        slippage=slippage,
        init_cash=init_cash,
        freq="1D",
        direction="longonly",
    )

    raw_trades = _extract_trades(portfolio)
    index = data.index

    # 4) 净值曲线（并处理股票卖出印花税）
    equity = portfolio.value().astype(float)
    duty_series = pd.Series(0.0, index=index)
    for trade in raw_trades:
        exit_idx = trade["exit_idx"]
        if 0 <= exit_idx < len(index):
            duty_series.iloc[exit_idx] += trade["exit_price"] * trade["size"] * duty
    if duty > 0:
        equity = equity - duty_series.cumsum()

    # 5) 指标计算（全部基于调整后的净值，保证口径一致）
    final_value = float(equity.iloc[-1])
    total_return = final_value / init_cash - 1
    days = max((index[-1] - index[0]).days, 1)
    annualized = (final_value / init_cash) ** (365.0 / days) - 1 if final_value > 0 else -1.0
    running_max = equity.cummax()
    drawdown = equity / running_max - 1
    max_drawdown = float(drawdown.min())
    daily_returns = equity.pct_change().dropna()
    if len(daily_returns) > 1 and daily_returns.std() > 0:
        sharpe = float(daily_returns.mean() / daily_returns.std() * np.sqrt(252))
    else:
        sharpe = 0.0

    # 6) 交易记录（扣掉印花税后的真实盈亏）
    trade_records: List[Dict[str, Any]] = []
    wins = 0
    closed = 0
    for trade in raw_trades:
        entry_idx, exit_idx = trade["entry_idx"], trade["exit_idx"]
        entry_date = index[entry_idx].strftime("%Y-%m-%d") if 0 <= entry_idx < len(index) else None
        exit_date = index[exit_idx].strftime("%Y-%m-%d") if 0 <= exit_idx < len(index) else None
        pnl = trade["pnl"]
        if duty > 0 and trade["exit_price"] and trade["size"]:
            pnl -= trade["exit_price"] * trade["size"] * duty
        cost = (trade["entry_price"] or 0) * (trade["size"] or 0)
        trade_return = pnl / cost if cost else 0.0
        is_closed = trade["status"] == 1
        if is_closed:
            closed += 1
            if pnl > 0:
                wins += 1
        trade_records.append({
            "entry_date": entry_date,
            "exit_date": exit_date,
            "entry_price": round(trade["entry_price"], 3),
            "exit_price": round(trade["exit_price"], 3) if trade["exit_price"] else None,
            "size": round(trade["size"], 2),
            "pnl": round(pnl, 2),
            "return": round(trade_return * 100, 2),
            "status": "已平仓" if is_closed else "持仓中",
        })

    win_rate = wins / closed if closed else 0.0

    # 7) 曲线抽样返回
    equity_sampled = _downsample(equity, max_points)
    drawdown_sampled = _downsample(drawdown, max_points)
    equity_curve = [
        {"date": idx.strftime("%Y-%m-%d"), "value": round(float(value), 2)}
        for idx, value in equity_sampled.items()
    ]
    drawdown_curve = [
        {"date": idx.strftime("%Y-%m-%d"), "value": round(float(value) * 100, 2)}
        for idx, value in drawdown_sampled.items()
    ]

    return {
        "symbol": symbol,
        "asset_type": asset_type,
        "strategy_type": strategy_type,
        "start_date": index[0].strftime("%Y-%m-%d"),
        "end_date": index[-1].strftime("%Y-%m-%d"),
        "init_cash": round(init_cash, 2),
        "final_value": round(final_value, 2),
        "total_return": round(total_return * 100, 2),
        "annualized_return": round(annualized * 100, 2),
        "max_drawdown": round(max_drawdown * 100, 2),
        "sharpe": round(sharpe, 3),
        "win_rate": round(win_rate * 100, 2),
        "trade_count": len(trade_records),
        "closed_trade_count": closed,
        "fees": {
            "commission": commission,
            "slippage": slippage,
            "stamp_duty": duty,
            "transfer_fee": transfer_fee if asset_type == "stock" else 0.0,
        },
        "equity_curve": equity_curve,
        "drawdown_curve": drawdown_curve,
        "trades": trade_records,
    }

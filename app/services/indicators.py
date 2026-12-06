"""指标计算 / 趋势判定 / 背离检测 / 信号打分。

说明：
- 指标用 vectorbt 的 vbt.MA / vbt.MACD / vbt.RSI / vbt.ATR 计算，保证与回测内核一致；
- 所有判定只使用"当前及历史"数据（rolling / shift 正向），不会引入未来函数；
- 所有阈值、权重均从 config.yaml 读取，本文件不写死任何业务参数。
"""
from __future__ import annotations

from typing import Any, Dict, Optional, Tuple

import numpy as np
import pandas as pd
import vectorbt as vbt

from ..config import settings

# 基本面字段（来自 stock_info 表，不在K线里）
FUNDAMENTAL_FIELDS = {"pe_ttm", "pb", "roe", "revenue_yoy", "net_profit_yoy"}

# 技术面字段（来自指标计算结果）
TECHNICAL_FIELDS = {
    "close", "open", "high", "low", "volume", "amount",
    "turnover_rate", "amplitude", "pct_chg", "pct_chg_n", "momentum",
    "ma5", "ma10", "ma20", "ma60",
    "macd_diff", "macd_signal", "macd_hist", "rsi", "atr",
}


# ---------------------------------------------------------------------------
# 指标计算
# ---------------------------------------------------------------------------
def compute_indicators(df: pd.DataFrame, indicator_cfg: Optional[Dict[str, Any]] = None) -> pd.DataFrame:
    """在行情 DataFrame 上追加指标列。

    入参 df 必须包含：open/high/low/close/volume，索引为交易日（升序）。
    """
    cfg = indicator_cfg or settings.get("indicator", {})
    out = df.copy()
    close = out["close"].astype(float)

    # 均线
    for window in cfg.get("ma_windows", [5, 10, 20, 60]):
        window = int(window)
        out[f"ma{window}"] = vbt.MA.run(close, window=window).ma

    # MACD（DIF / DEA / MACD柱），vectorbt 1.x 参数名为 fast_window/slow_window/signal_window
    macd_cfg = cfg.get("macd", {}) or {}
    macd = vbt.MACD.run(
        close,
        fast_window=int(macd_cfg.get("fast", 12)),
        slow_window=int(macd_cfg.get("slow", 26)),
        signal_window=int(macd_cfg.get("signal", 9)),
    )
    out["macd_diff"] = macd.macd
    out["macd_signal"] = macd.signal
    # 国内软件习惯：MACD 柱 = 2 × (DIF - DEA)
    out["macd_hist"] = (macd.macd - macd.signal) * 2

    # RSI
    rsi_cfg = cfg.get("rsi", {}) or {}
    out["rsi"] = vbt.RSI.run(close, window=int(rsi_cfg.get("window", 14))).rsi

    # ATR
    atr_cfg = cfg.get("atr", {}) or {}
    out["atr"] = vbt.ATR.run(
        out["high"], out["low"], close, window=int(atr_cfg.get("window", 14))
    ).atr

    # N 日涨跌幅 / 动量（默认 20 日，条件里可自定义 n，评估时会按需现算）
    out["pct_chg_n"] = close.pct_change(20) * 100
    out["momentum"] = close / close.shift(20) - 1

    return out


def ensure_ma(df: pd.DataFrame, window: int) -> pd.Series:
    """取均线序列，不存在则现算（趋势参数可能不在绘制均线列表里）。"""
    col = f"ma{int(window)}"
    if col in df.columns:
        return df[col]
    return vbt.MA.run(df["close"].astype(float), window=int(window)).ma


def price_series(df: pd.DataFrame) -> pd.Series:
    return df["close"].astype(float)


# ---------------------------------------------------------------------------
# 趋势判定
# ---------------------------------------------------------------------------
def calc_trend(df: pd.DataFrame, trend_cfg: Optional[Dict[str, Any]] = None) -> str:
    """返回：上升趋势 / 震荡 / 下降趋势。

    规则（参数可配置）：
    - 短 > 中 > 长              → 上升趋势
    - 短 < 中 < 长              → 下降趋势
    - 相邻均线间距 / 收盘价 < 容差 → 震荡（均线缠绕）
    - 其余多空交织              → 震荡
    """
    cfg = trend_cfg or settings.get("trend", {})
    short_w = int(cfg.get("short_ma", 5))
    medium_w = int(cfg.get("medium_ma", 20))
    long_w = int(cfg.get("long_ma", 60))
    tol = float(cfg.get("tangle_tolerance", 0.012))

    if len(df) < long_w + 1:
        return "震荡"

    last = df.iloc[-1]
    close = float(last["close"])
    short_ma = float(ensure_ma(df, short_w).iloc[-1])
    medium_ma = float(ensure_ma(df, medium_w).iloc[-1])
    long_ma = float(ensure_ma(df, long_w).iloc[-1])
    if not all(np.isfinite([short_ma, medium_ma, long_ma])) or close <= 0:
        return "震荡"

    gaps = [abs(short_ma - medium_ma), abs(medium_ma - long_ma)]
    tangle = max(gaps) / close < tol

    if tangle:
        return "震荡"
    if short_ma > medium_ma > long_ma:
        return "上升趋势"
    if short_ma < medium_ma < long_ma:
        return "下降趋势"
    return "震荡"


# ---------------------------------------------------------------------------
# MACD 背离检测
# ---------------------------------------------------------------------------
def detect_divergence(df: pd.DataFrame, div_cfg: Optional[Dict[str, Any]] = None) -> int:
    """简单 MACD 背离检测。

    返回：1 底背离（看多）、-1 顶背离（看空）、0 无明显背离。
    只使用最后 window 根K线，且要求最后一个拐点足够新，避免用陈旧信号。
    """
    cfg = div_cfg or settings.get("score.divergence", {})
    window = int(cfg.get("window", 60))
    recent_bars = int(cfg.get("recent_bars", 12))

    if "macd_hist" not in df.columns or len(df) < 20:
        return 0

    sub = df.tail(window)
    close = sub["close"].to_numpy(dtype=float)
    macd = sub["macd_hist"].to_numpy(dtype=float)
    n = len(close)
    if n < 10:
        return 0

    lows = [i for i in range(1, n - 1) if close[i] <= close[i - 1] and close[i] <= close[i + 1]]
    highs = [i for i in range(1, n - 1) if close[i] >= close[i - 1] and close[i] >= close[i + 1]]

    # 底背离：价格创新低，MACD 柱不创新低
    if len(lows) >= 2:
        i1, i2 = lows[-2], lows[-1]
        if (n - 1 - i2) <= recent_bars and i2 - i1 >= 3 \
                and close[i2] < close[i1] and macd[i2] > macd[i1]:
            return 1

    # 顶背离：价格创新高，MACD 柱不创新高
    if len(highs) >= 2:
        i1, i2 = highs[-2], highs[-1]
        if (n - 1 - i2) <= recent_bars and i2 - i1 >= 3 \
                and close[i2] > close[i1] and macd[i2] < macd[i1]:
            return -1

    return 0


# ---------------------------------------------------------------------------
# 选股条件评估
# ---------------------------------------------------------------------------
def _safe_float(value: Any) -> Optional[float]:
    try:
        if value is None:
            return None
        value = float(value)
        if not np.isfinite(value):
            return None
        return value
    except (TypeError, ValueError):
        return None


def condition_field_value(
    df: pd.DataFrame, field: str, params: Optional[Dict[str, Any]] = None,
    fundamental: Optional[Dict[str, Any]] = None,
) -> Optional[float]:
    """取出某个条件字段在"最后一根K线"上的值；缺失返回 None。"""
    params = params or {}
    fundamental = fundamental or {}
    last = df.iloc[-1]

    if field in FUNDAMENTAL_FIELDS:
        return _safe_float(fundamental.get(field))

    if field == "pct_chg_n":
        n = int(params.get("n", 20))
        if len(df) <= n:
            return None
        base = _safe_float(df["close"].iloc[-1 - n])
        cur = _safe_float(last["close"])
        if not base:
            return None
        return (cur / base - 1) * 100

    if field == "momentum":
        n = int(params.get("n", 20))
        if len(df) <= n:
            return None
        base = _safe_float(df["close"].iloc[-1 - n])
        cur = _safe_float(last["close"])
        if not base:
            return None
        return cur / base - 1

    if field in df.columns:
        return _safe_float(last[field])

    return None


def describe_condition(cond: Dict[str, Any]) -> str:
    """把条件渲染成可读文案，便于前端"核心指标 / 命中条件"展示。"""
    field = cond.get("field", "")
    op = cond.get("op", "gt")
    value = cond.get("value")
    value2 = cond.get("value2")
    target = cond.get("target")
    params = cond.get("params") or {}
    label = {
        "pct_chg_n": f"{int(params.get('n', 20))}日涨跌幅(%)",
        "momentum": f"{int(params.get('n', 20))}日动量",
        "pe_ttm": "PE(TTM)",
        "revenue_yoy": "营收增速(%)",
        "macd_diff": "MACD-DIF",
        "macd_signal": "MACD-DEA",
        "macd_hist": "MACD柱",
        "turnover_rate": "换手率(%)",
    }.get(field, field.upper())
    op_text = {
        "gt": ">", "gte": "≥", "lt": "<", "lte": "≤",
        "above": "高于", "below": "低于",
    }.get(op, op)
    if op == "between":
        return f"{label} ∈ [{value}, {value2}]"
    if op in ("above", "below"):
        return f"{label} {op_text} {str(target or '').upper()}"
    return f"{label} {op_text} {value}"


def evaluate_condition(
    df: pd.DataFrame, cond: Dict[str, Any], fundamental: Optional[Dict[str, Any]] = None,
) -> Optional[bool]:
    """评估单个条件，返回 True/False；数据缺失返回 None（由调用方按"不命中"处理）。"""
    field = cond.get("field")
    op = cond.get("op", "gt")
    params = cond.get("params") or {}

    current = condition_field_value(df, field, params, fundamental)
    if current is None:
        return None

    if op in ("above", "below"):
        target = cond.get("target") or "ma20"
        target_value = condition_field_value(df, target, params, fundamental)
        if target_value is None:
            return None
        return bool(current > target_value) if op == "above" else bool(current < target_value)

    value = _safe_float(cond.get("value"))
    value2 = _safe_float(cond.get("value2"))

    if op == "between":
        if value is None or value2 is None:
            return None
        low, high = min(value, value2), max(value, value2)
        return bool(low <= current <= high)

    if value is None:
        return None
    if op in ("gt", ">"):
        return bool(current > value)
    if op in ("gte", ">="):
        return bool(current >= value)
    if op in ("lt", "<"):
        return bool(current < value)
    if op in ("lte", "<="):
        return bool(current <= value)
    return None


def combine_conditions(results: list, logic: str) -> bool:
    """多条件且/或组合。None（数据缺失）按"不命中"处理 —— 即无数据自动跳过该标的。"""
    flags = [bool(r) for r in results]
    if not flags:
        return True
    return all(flags) if str(logic).upper() == "AND" else any(flags)


# ---------------------------------------------------------------------------
# 信号打分
# ---------------------------------------------------------------------------
def _clamp(value: float, low: float = 0.0, high: float = 100.0) -> float:
    return float(max(low, min(high, value)))


def score_to_level(score: float, thresholds: Optional[Dict[str, float]] = None) -> str:
    th = thresholds or settings.get("score.level_thresholds", {})
    if score >= float(th.get("S", 80)):
        return "S"
    if score >= float(th.get("A", 60)):
        return "A"
    if score >= float(th.get("B", 40)):
        return "B"
    return "C"


def calc_score(
    df: pd.DataFrame,
    matched_count: int,
    total_count: int,
    trend: str,
    weights: Optional[Dict[str, float]] = None,
) -> Tuple[float, Dict[str, float]]:
    """综合打分，返回 (总分, 各分项得分明细)。"""
    score_cfg = settings.get("score", {})
    weight_cfg = dict(score_cfg.get("weights", {}))
    weight_cfg.update({k: v for k, v in (weights or {}).items() if v is not None})
    total_weight = sum(weight_cfg.values()) or 1.0

    # 1) 匹配度：命中条件占比
    match_score = 100.0 * matched_count / total_count if total_count > 0 else 50.0

    # 2) 价格位置：当前收盘价在 N 日高低区间中的相对位置
    pos_cfg = score_cfg.get("price_position", {})
    pos_window = int(pos_cfg.get("window", 60))
    ideal_low = float(pos_cfg.get("ideal_low", 0.5))
    ideal_high = float(pos_cfg.get("ideal_high", 0.9))
    penalty = float(pos_cfg.get("penalty", 180))
    sub = df.tail(pos_window)
    high_n = float(sub["high"].max()) if len(sub) else 0.0
    low_n = float(sub["low"].min()) if len(sub) else 0.0
    close = float(df["close"].iloc[-1])
    if high_n > low_n:
        position = (close - low_n) / (high_n - low_n)
        position = float(max(0.0, min(1.0, position)))
        if position < ideal_low:
            position_score = _clamp(100 - (ideal_low - position) * penalty)
        elif position > ideal_high:
            position_score = _clamp(100 - (position - ideal_high) * penalty)
        else:
            position_score = 100.0
    else:
        position = 0.5
        position_score = 50.0

    # 3) 量能：短周期均量 / 长周期均量
    vol_cfg = score_cfg.get("volume", {})
    short_w = int(vol_cfg.get("short_window", 5))
    long_w = int(vol_cfg.get("long_window", 20))
    vol_base = float(vol_cfg.get("base", 55))
    vol_gain = float(vol_cfg.get("gain", 90))
    volume = df["volume"].astype(float)
    if len(volume) >= long_w and volume.tail(long_w).mean() > 0:
        volume_ratio = float(volume.tail(short_w).mean() / volume.tail(long_w).mean())
        volume_score = _clamp(vol_base + (volume_ratio - 1) * vol_gain)
    else:
        volume_ratio = 1.0
        volume_score = vol_base

    # 4) 背离
    div_cfg = score_cfg.get("divergence", {})
    divergence = detect_divergence(df, div_cfg)
    div_base = float(div_cfg.get("base", 50))
    div_gain = float(div_cfg.get("gain", 40))
    divergence_score = _clamp(div_base + divergence * div_gain)

    # 5) 趋势
    trend_score_cfg = score_cfg.get("trend_score", {})
    trend_score = float({
        "上升趋势": trend_score_cfg.get("up", 100),
        "震荡": trend_score_cfg.get("sideways", 55),
        "下降趋势": trend_score_cfg.get("down", 15),
    }.get(trend, trend_score_cfg.get("sideways", 55)))

    details = {
        "match": round(match_score, 2),
        "price_position": round(position_score, 2),
        "volume": round(volume_score, 2),
        "divergence": round(divergence_score, 2),
        "trend": round(trend_score, 2),
    }
    total = sum(details[key] * weight_cfg.get(key, 0.0) for key in details) / total_weight
    return round(_clamp(total), 2), details


# ---------------------------------------------------------------------------
# 买卖信号（用于详情页 K 线打点 / 历史信号记录）
# ---------------------------------------------------------------------------
def build_signals(
    df: pd.DataFrame, fast: int = 5, slow: int = 20,
) -> list:
    """基于双均线金叉/死叉生成信号。

    信号在"交叉当根K线收盘确认"后记录，不做任何 shift(-1) 的提前标记。
    """
    if len(df) < slow + 2:
        return []

    ma_fast = ensure_ma(df, fast)
    ma_slow = ensure_ma(df, slow)
    cross_up = (ma_fast > ma_slow) & (ma_fast.shift(1) <= ma_slow.shift(1))
    cross_down = (ma_fast < ma_slow) & (ma_fast.shift(1) >= ma_slow.shift(1))

    signals = []
    for idx in df.index[cross_up.fillna(False).to_numpy()]:
        row = df.loc[idx]
        signals.append({
            "date": idx.strftime("%Y-%m-%d"),
            "type": "B",
            "type_text": "买入",
            "price": round(float(row["close"]), 3),
            "reason": f"MA{fast} 上穿 MA{slow}",
        })
    for idx in df.index[cross_down.fillna(False).to_numpy()]:
        row = df.loc[idx]
        signals.append({
            "date": idx.strftime("%Y-%m-%d"),
            "type": "S",
            "type_text": "卖出",
            "price": round(float(row["close"]), 3),
            "reason": f"MA{fast} 下穿 MA{slow}",
        })
    signals.sort(key=lambda item: item["date"])
    return signals

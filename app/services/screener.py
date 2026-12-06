"""选股 / 趋势 / 打分主流程。

流程：
全市场标的池 → 分批读取本地K线 → vectorbt 计算指标 → 条件匹配
→ 趋势判定 → 综合打分 → 分等级 → 排序 → 落库（每日选股结果）

性能说明：
- 只读本地 SQLite，不联网；
- 先用 SQL 聚合按"日均成交额"过滤标的池，再分批加载K线，避免一次性占用过多内存。
"""
from __future__ import annotations

import json
import threading
from datetime import date, timedelta
from typing import Any, Callable, Dict, List, Optional

import pandas as pd
from sqlalchemy import bindparam, text

from ..config import settings
from ..database import engine
from ..models import DailyPickResult, StrategyConfig
from ..utils import json_safe
from .indicators import (
    build_signals, calc_score, calc_trend, combine_conditions, compute_indicators,
    describe_condition, evaluate_condition, score_to_level,
)

ProgressCb = Optional[Callable[[int, int, str], None]]

_BAR_COLUMNS = (
    "symbol, name, asset_type, trade_date, open, high, low, close, pre_close, "
    "volume, amount, amplitude, pct_chg, turnover_rate"
)


class _IndicatorCache:
    """同一交易日内的指标缓存（避免一次刷新里重复计算全市场指标）。

    一次刷新会两次遍历全市场：后台"重算全市场评分" + 刷新完成后前端再筛一次，
    两次的指标计算结果完全一致。这里按 (交易日, 代码) 缓存：
    - 只保留最近 cache_bars 根K线（打分/信号/条件最多回溯 160~260 根）；
    - 数值列转 float32 省内存（约 150MB / 6000 只）；
    - 交易日变化（有新K线入库）自动整体失效。
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._market_date: Optional[date] = None
        self._data: Dict[str, pd.DataFrame] = {}
        self._hits = 0
        self._misses = 0

    @property
    def enabled(self) -> bool:
        return bool(settings.get("screener.cache_enabled", True))

    def get(self, symbol: str, market_date: Optional[date]) -> Optional[pd.DataFrame]:
        if not self.enabled or market_date is None:
            return None
        with self._lock:
            if market_date != self._market_date:
                self._misses += 1
                return None
            df = self._data.get(symbol)
            if df is None:
                self._misses += 1
                return None
            self._hits += 1
            return df

    def put(self, symbol: str, market_date: Optional[date],
            indicators: pd.DataFrame) -> None:
        if not self.enabled or market_date is None or indicators.empty:
            return
        keep = max(80, int(settings.get("screener.cache_bars", 260)))
        trimmed = indicators.iloc[-keep:].copy()
        numeric_cols = trimmed.select_dtypes(include="number").columns
        trimmed[numeric_cols] = trimmed[numeric_cols].astype("float32")
        with self._lock:
            if market_date != self._market_date:
                self._market_date = market_date
                self._data.clear()
            self._data[symbol] = trimmed

    def clear(self) -> None:
        with self._lock:
            self._data.clear()
            self._market_date = None

    def stats(self) -> Dict[str, int]:
        with self._lock:
            return {"hits": self._hits, "misses": self._misses,
                    "size": len(self._data)}


indicator_cache = _IndicatorCache()


class ScreeningService:
    """选股服务（无状态，可被 API 线程 / 定时任务复用）。"""

    # ------------------------------------------------------------------
    # 基础加载
    # ------------------------------------------------------------------
    def latest_trade_date(self) -> Optional[date]:
        sql = text("SELECT MAX(trade_date) AS d FROM kline_daily")
        with engine.connect() as conn:
            row = conn.execute(sql).fetchone()
        if row and row[0]:
            return pd.to_datetime(row[0]).date()
        return None

    def load_universe(self, asset_types: List[str], max_symbols: Optional[int] = None,
                      symbols: Optional[List[str]] = None) -> List[Dict[str, Any]]:
        """按日均成交额过滤出需要计算的标的池。

        指定 ``symbols`` 时只计算这些标的（用于前端搜索）：
        不按成交额过滤（小众标的/ETF 也要能看到评分），但仍要求有足够K线。
        """
        latest = self.latest_trade_date()
        if latest is None:
            return []
        lookback_days = int(settings.get("indicator.lookback_bars", 260))
        start = latest - timedelta(days=int(lookback_days * 1.7))
        min_bars = int(settings.get("screener.min_bars", 80))
        min_amount = float(settings.get("screener.min_avg_amount", 0) or 0)

        wanted: List[str] = [str(s).strip() for s in (symbols or []) if str(s).strip()]
        if symbols is not None and not wanted:
            return []

        if wanted:
            sql = text(f"""
                SELECT symbol,
                       MAX(name)       AS name,
                       MAX(asset_type) AS asset_type,
                       COUNT(*)        AS bar_count,
                       AVG(amount)     AS avg_amount,
                       MAX(trade_date) AS last_date
                FROM kline_daily
                WHERE trade_date >= :start AND symbol IN :symbols
                GROUP BY symbol
            """).bindparams(bindparam("symbols", expanding=True))
            params: Dict[str, Any] = {"start": start.strftime("%Y-%m-%d"), "symbols": wanted}
        else:
            sql = text(f"""
                SELECT symbol,
                       MAX(name)       AS name,
                       MAX(asset_type) AS asset_type,
                       COUNT(*)        AS bar_count,
                       AVG(amount)     AS avg_amount,
                       MAX(trade_date) AS last_date
                FROM kline_daily
                WHERE trade_date >= :start
                GROUP BY symbol
            """)
            params = {"start": start.strftime("%Y-%m-%d")}

        with engine.connect() as conn:
            df = pd.read_sql(sql, conn, params=params)
        if df.empty:
            return []

        df = df[df["bar_count"] >= min_bars]
        df = df[df["asset_type"].isin(asset_types)]
        if not wanted and min_amount > 0:
            df = df[df["avg_amount"].fillna(0) >= min_amount]
        if wanted:
            # 保持搜索词的原始顺序（代码精确命中排前面）
            order = {symbol: index for index, symbol in enumerate(wanted)}
            df = df.assign(_order=df["symbol"].map(order)).sort_values("_order")
        else:
            df = df.sort_values("avg_amount", ascending=False)
        if max_symbols and int(max_symbols) > 0:
            df = df.head(int(max_symbols))
        return df.drop(columns=["_order"], errors="ignore").to_dict(orient="records")

    def load_fundamentals(self) -> Dict[str, Dict[str, Any]]:
        with engine.connect() as conn:
            df = pd.read_sql(
                text("SELECT symbol, pe_ttm, pb, roe, revenue_yoy, net_profit_yoy FROM stock_info"),
                conn,
            )
        if df.empty:
            return {}
        # pandas 会把 SQL 的 NULL 读成 NaN，这里统一转成 None，避免 NaN 进入 JSON
        records = df.astype(object).where(pd.notna(df), None)
        return {row["symbol"]: row.to_dict() for _, row in records.iterrows()}

    def load_bars(self, symbols: List[str]) -> Dict[str, pd.DataFrame]:
        """批量读取K线，返回 {symbol: DataFrame(index=交易日, 升序)}。"""
        latest = self.latest_trade_date()
        lookback_days = int(settings.get("indicator.lookback_bars", 260))
        start = (latest - timedelta(days=int(lookback_days * 1.7))).strftime("%Y-%m-%d")
        # SQLAlchemy 的 expanding 参数写法（IN 列表长度不固定）
        sql = text(f"""
            SELECT {_BAR_COLUMNS}
            FROM kline_daily
            WHERE symbol IN :symbols AND trade_date >= :start
            ORDER BY symbol, trade_date
        """).bindparams(bindparam("symbols", expanding=True))

        with engine.connect() as conn:
            df = pd.read_sql(sql, conn, params={"symbols": symbols, "start": start})

        result: Dict[str, pd.DataFrame] = {}
        if df.empty:
            return result
        df["trade_date"] = pd.to_datetime(df["trade_date"])
        for symbol, group in df.groupby("symbol"):
            group = group.sort_values("trade_date").set_index("trade_date")
            for col in ("open", "high", "low", "close", "volume", "amount",
                        "turnover_rate", "amplitude", "pct_chg", "pre_close"):
                if col in group.columns:
                    group[col] = pd.to_numeric(group[col], errors="coerce")
            group = group.dropna(subset=["close"])
            if not group.empty:
                result[symbol] = group
        return result

    # ------------------------------------------------------------------
    # 单标的评估
    # ------------------------------------------------------------------
    def evaluate_symbol(
        self,
        indicators: pd.DataFrame,
        conditions: List[Dict[str, Any]],
        logic: str,
        trend_params: Dict[str, Any],
        weights: Dict[str, float],
        fundamental: Dict[str, Any],
    ) -> Dict[str, Any]:
        """基于已算好的指标评估单个标的（指标可能来自缓存）。"""
        last = indicators.iloc[-1]

        condition_results = [evaluate_condition(indicators, cond, fundamental) for cond in conditions]
        matched = combine_conditions(condition_results, logic)
        matched_count = sum(1 for flag in condition_results if flag)

        trend = calc_trend(indicators, trend_params)
        score, detail = calc_score(indicators, matched_count, len(conditions), trend, weights)
        level = score_to_level(score)

        # 最近一次均线信号日期（表格"最近均线信号"列：最近一次 MA5/MA20 金叉或死叉）
        signals = build_signals(indicators.tail(160))
        signal_date = signals[-1]["date"] if signals else None

        close = float(last["close"])
        ma20 = last.get("ma20")
        high_60 = float(indicators["high"].tail(60).max())
        low_60 = float(indicators["low"].tail(60).min())
        volume = indicators["volume"].astype(float)
        volume_ratio = float(volume.tail(5).mean() / volume.tail(20).mean()) \
            if len(volume) >= 20 and volume.tail(20).mean() > 0 else 1.0

        core_metrics = {
            "rsi": round(float(last["rsi"]), 2) if pd.notna(last.get("rsi")) else None,
            "turnover_rate": round(float(last["turnover_rate"]), 2)
            if pd.notna(last.get("turnover_rate")) else None,
            "volume_ratio": round(volume_ratio, 2),
            "ma20_gap": round((close / float(ma20) - 1) * 100, 2) if pd.notna(ma20) and ma20 else None,
            "position_60": round((close - low_60) / (high_60 - low_60), 3) if high_60 > low_60 else None,
            "pe_ttm": fundamental.get("pe_ttm"),
            "pb": fundamental.get("pb"),
            "roe": fundamental.get("roe"),
            "revenue_yoy": fundamental.get("revenue_yoy"),
            "score_detail": detail,
        }
        # NaN / Inf 会让 JSON 序列化直接 500，这里统一转 None
        core_metrics = json_safe(core_metrics)

        parts = []
        if core_metrics["rsi"] is not None:
            parts.append(f"RSI {core_metrics['rsi']}")
        parts.append(f"量比 {core_metrics['volume_ratio']}")
        if core_metrics["ma20_gap"] is not None:
            parts.append(f"距MA20 {core_metrics['ma20_gap']:+.2f}%")
        if core_metrics["pe_ttm"] is not None:
            parts.append(f"PE {core_metrics['pe_ttm']:.1f}")
        if core_metrics["roe"] is not None:
            parts.append(f"ROE {core_metrics['roe']:.1f}%")

        return {
            "symbol": str(last.get("symbol", "")),
            "name": str(last.get("name", "")),
            "asset_type": str(last.get("asset_type", "stock")),
            "trade_date": indicators.index[-1].strftime("%Y-%m-%d"),
            "close": round(close, 3),
            "pct_chg": round(float(last["pct_chg"]), 2) if pd.notna(last.get("pct_chg")) else None,
            "trend": trend,
            "score": score,
            "level": level,
            "matched_count": matched_count,
            "total_count": len(conditions),
            "matched": bool(matched),
            "matched_conditions": [describe_condition(c) for c, flag in zip(conditions, condition_results) if flag],
            "core_metrics": core_metrics,
            "core_text": " | ".join(parts),
            "signal_date": signal_date,
        }

    # ------------------------------------------------------------------
    # 执行选股
    # ------------------------------------------------------------------
    def run(
        self,
        conditions: List[Dict[str, Any]],
        logic: str = "AND",
        trend_params: Optional[Dict[str, Any]] = None,
        weights: Optional[Dict[str, float]] = None,
        asset_types: Optional[List[str]] = None,
        limit: int = 20,
        max_symbols: Optional[int] = None,
        strategy_id: int = -1,
        strategy_name: str = "临时筛选",
        persist: bool = True,
        progress_cb: ProgressCb = None,
        symbols: Optional[List[str]] = None,
        keep_unmatched: bool = False,
    ) -> Dict[str, Any]:
        asset_types = asset_types or ["stock", "etf"]
        trend_params = trend_params or {}
        weights = weights or {}
        conditions = conditions or []

        universe = self.load_universe(asset_types, max_symbols, symbols)
        if not universe:
            return {
                "trade_date": None, "strategy_id": strategy_id, "strategy_name": strategy_name,
                "total_evaluated": 0, "total_matched": 0, "items": [],
                "message": (
                    "本地行情库暂无该标的或K线不足，请先刷新行情数据"
                    if symbols is not None
                    else "行情库为空或标的池为空，请先点击【手动刷新行情数据】"
                ),
            }

        fundamentals = self.load_fundamentals()
        latest = self.latest_trade_date()
        market_date = latest
        total = len(universe)
        matched_items: List[Dict[str, Any]] = []

        batch_size = 300
        min_bars = int(settings.get("screener.min_bars", 80))
        for offset in range(0, total, batch_size):
            batch = universe[offset:offset + batch_size]
            # 先查缓存：命中就直接评估，连K线都不用从库里再读一遍
            indicators_map: Dict[str, pd.DataFrame] = {}
            missing: List[str] = []
            for item in batch:
                cached = indicator_cache.get(item["symbol"], market_date)
                if cached is not None:
                    indicators_map[item["symbol"]] = cached
                else:
                    missing.append(item["symbol"])
            bars_map = self.load_bars(missing) if missing else {}

            for item in batch:
                symbol = item["symbol"]
                indicators = indicators_map.get(symbol)
                if indicators is None:
                    bars = bars_map.get(symbol)
                    if bars is None or len(bars) < min_bars:
                        continue
                    indicators = compute_indicators(bars)
                    indicator_cache.put(symbol, market_date, indicators)
                try:
                    result = self.evaluate_symbol(
                        indicators, conditions, logic, trend_params, weights,
                        fundamentals.get(symbol, {}),
                    )
                except Exception as exc:  # noqa: BLE001 - 单标的计算异常不影响整体
                    print(f"[screener] {symbol} 计算失败: {exc}")
                    continue
                if conditions and not result["matched"] and not keep_unmatched:
                    continue
                matched_items.append(result)
            if progress_cb:
                progress_cb(min(offset + batch_size, total), total, f"已计算 {min(offset + batch_size, total)}/{total}")

        matched_items.sort(key=lambda x: x["score"], reverse=True)
        top_items = matched_items[:int(limit)]

        if persist and market_date is not None:
            self._persist(market_date, strategy_id, strategy_name, matched_items)

        # 给最终展示的 TOP 列表补充板块 / 赛道（只查少量标的，开销可忽略）
        self.attach_boards(top_items)

        return {
            "trade_date": market_date.strftime("%Y-%m-%d") if market_date else None,
            "strategy_id": strategy_id,
            "strategy_name": strategy_name,
            "logic": logic,
            "total_evaluated": total,
            "total_matched": len(matched_items),
            "items": top_items,
        }

    def attach_boards(self, items: List[Dict[str, Any]]) -> None:
        """补充 board（行业）/ concepts（概念赛道）/ board_text（展示文本）。"""
        if not items:
            return
        try:
            from .boards import board_service

            board_service.annotate_items(items)
        except Exception as exc:  # noqa: BLE001 - 板块数据失败不影响选股结果
            print(f"[screener] 板块数据附加失败: {exc}")
            for item in items:
                item.setdefault("board", "")
                item.setdefault("concepts", [])
                item.setdefault("board_text", "—")

    def _persist(self, market_date: date, strategy_id: int, strategy_name: str,
                 items: List[Dict[str, Any]]) -> None:
        from ..database import session_scope

        with session_scope() as db:
            db.query(DailyPickResult).filter(
                DailyPickResult.trade_date == market_date,
                DailyPickResult.strategy_id == strategy_id,
            ).delete(synchronize_session=False)
            rows = []
            for item in items:
                rows.append({
                    "trade_date": market_date,
                    "strategy_id": strategy_id,
                    "strategy_name": strategy_name,
                    "symbol": item["symbol"],
                    "name": item["name"],
                    "asset_type": item["asset_type"],
                    "close": item["close"],
                    "trend": item["trend"],
                    "score": item["score"],
                    "level": item["level"],
                    "matched_count": item["matched_count"],
                    "total_count": item["total_count"],
                    "core_metrics": json.dumps(item["core_metrics"], ensure_ascii=False),
                    "signal_date": pd.to_datetime(item["signal_date"]).date() if item["signal_date"] else None,
                })
            for start in range(0, len(rows), 500):
                db.bulk_insert_mappings(DailyPickResult, rows[start:start + 500])

    # ------------------------------------------------------------------
    # 全市场重算（手动刷新 / 定时任务完成后调用）
    # ------------------------------------------------------------------
    def recompute_all(self, progress_cb: ProgressCb = None) -> Dict[str, Any]:
        from ..database import session_scope

        settings.reload()
        universe_id = int(settings.get("screener.universe_strategy_id", 0))
        summary: Dict[str, Any] = {"universe": {}, "strategies": []}
        # 新行情刚入库，先清掉旧缓存，保证第一遍计算用的是最新K线
        indicator_cache.clear()

        # 1) 全市场评分快照（无筛选条件，只算分数/趋势/等级）
        if progress_cb:
            progress_cb(0, 1, "正在重算全市场评分")
        universe_result = self.run(
            conditions=[], logic="AND", strategy_id=universe_id,
            strategy_name="全市场评分", limit=5000, persist=True,
        )
        # 只保留统计信息：完整 items（最多 5000 条）会写进 task_state 并每次轮询返回，太重
        summary["universe"] = {
            "trade_date": universe_result.get("trade_date"),
            "total_evaluated": universe_result.get("total_evaluated"),
            "total_matched": universe_result.get("total_matched"),
        }
        if progress_cb:
            progress_cb(1, 1, "全市场评分完成")

        # 2) 逐个已保存策略重算
        with session_scope() as db:
            strategies = db.query(StrategyConfig).order_by(StrategyConfig.id).all()
            strategy_payloads = [
                {
                    "id": s.id,
                    "name": s.name,
                    "logic": s.logic,
                    "conditions": json.loads(s.conditions or "[]"),
                    "trend_params": json.loads(s.trend_params or "{}"),
                    "weights": json.loads(s.weights or "{}"),
                }
                for s in strategies
            ]

        for payload in strategy_payloads:
            result = self.run(
                conditions=payload["conditions"],
                logic=payload["logic"],
                trend_params=payload["trend_params"],
                weights=payload["weights"],
                strategy_id=payload["id"],
                strategy_name=payload["name"],
                limit=2000,
                persist=True,
            )
            summary["strategies"].append({
                "id": payload["id"], "name": payload["name"],
                "matched": result["total_matched"],
            })

        return summary


screening_service = ScreeningService()

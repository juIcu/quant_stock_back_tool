"""akshare 增量行情爬虫。

设计要点：
1. **只做数据搬运**：把全市场日线（前复权）落到 SQLite，不做任何指标计算；
2. **增量**：按 (symbol, trade_date) 唯一索引 + INSERT ... ON CONFLICT DO NOTHING，
   只追加库里缺失的K线，重复抓取不会产生重复行；
3. **多数据源 + 熔断**：日线按 config 里的优先级依次使用 腾讯 / 东方财富 / 新浪
   （可选 baostock），某个源连续失败达到阈值就熔断切到下一个，避免整夜空耗；
4. **并发**：线程池并发抓取（默认 4 线程），网络请求并行、数据库写入仍串行；
5. **可中断**：通过 progress_cb 回报进度给 task_state，前端可轮询；
   中途失败不会丢数据，下次运行自动从已有最新K线续跑。

注意：首次运行是"全量回补"（从 history_start 开始），会比较慢，属于正常现象。
"""
from __future__ import annotations

import json
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from typing import Any, Callable, Dict, List, Optional, Tuple

import akshare as ak
import pandas as pd
from sqlalchemy import delete, func
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from ..config import DATA_DIR, settings
from ..database import session_scope
from ..models import KlineDaily, StockInfo

ProgressCb = Optional[Callable[[int, int, str], None]]

_CALENDAR_FILE = DATA_DIR / "trade_calendar.json"


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------
def _pick_col(df: pd.DataFrame, *candidates: str) -> Optional[str]:
    """在 DataFrame 里按候选列名找到实际列名（akshare 列名偶有变动）。"""
    columns = {str(c).strip(): c for c in df.columns}
    for name in candidates:
        if name in columns:
            return columns[name]
    return None


def _to_number(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if pd.isna(number):
        return None
    return number


def _to_date(value: Any) -> Optional[date]:
    if value is None:
        return None
    try:
        ts = pd.to_datetime(value)
        if pd.isna(ts):
            return None
        return ts.date()
    except Exception:  # noqa: BLE001
        return None


def _normalize_code(value: Any) -> str:
    """把各种代码写法统一成 6 位数字。

    - 东方财富：'600000'
    - 新浪：'sh600000' / 'sz000001' / 'bj920000'
    - 兜底：'600000.SH'
    """
    text = str(value).strip().lower()
    for prefix in ("sh", "sz", "bj"):
        if text.startswith(prefix):
            text = text[len(prefix):]
            break
    text = text.split(".")[0]
    digits = "".join(ch for ch in text if ch.isdigit())
    if not digits:
        return ""
    return digits.zfill(6)[-6:]


def _sina_symbol(symbol: str) -> str:
    """把 6 位数字代码转成新浪接口要求的带市场前缀写法。"""
    symbol = str(symbol).strip()
    if symbol.startswith("92"):  # 北交所新代码段 920xxx
        return f"bj{symbol}"
    if symbol.startswith(("5", "6", "9")):
        return f"sh{symbol}"
    if symbol.startswith(("4", "8")):
        return f"bj{symbol}"
    return f"sz{symbol}"


# 判断异常是否属于"网络/限流"类问题：只有这类问题才值得整体切换数据源
_NETWORK_ERROR_HINTS = (
    "限流", "断开", "timeout", "timed out", "connection", "remote disconnected",
    "max retries", "proxy", "ssl", "httpconnectionpool",
)


def _is_network_error(exc: Exception) -> bool:
    text = f"{type(exc).__name__} {exc}".lower()
    return any(hint in text for hint in _NETWORK_ERROR_HINTS)


class SourcesExhausted(RuntimeError):
    """所有数据源都被限流/不可用时抛出，用于中止整个任务（已入库数据保留）。"""


class AkShareCrawler:
    """全市场（A股 + ETF）日线增量爬虫。"""

    def __init__(self) -> None:
        self.cfg = settings.get("crawler", {})
        # 数据源熔断状态（多个抓取线程共享，需加锁）
        self._lock = threading.Lock()
        self._source_pos: Dict[str, int] = {"stock": 0, "etf": 0}
        self._fail_streak: Dict[str, int] = {"stock": 0, "etf": 0}
        # baostock 需要登录，且不支持并发调用
        self._baostock_lock = threading.Lock()
        self._baostock_logged_in = False

    def _reset_source_state(self) -> None:
        with self._lock:
            self._source_pos = {"stock": 0, "etf": 0}
            self._fail_streak = {"stock": 0, "etf": 0}
        self._baostock_logged_in = False

    # ------------------------------------------------------------------
    # 交易日历
    # ------------------------------------------------------------------
    def trade_calendar(self) -> List[date]:
        """获取交易日历，本地缓存 7 天。失败则返回空列表（调用方退化处理）。"""
        if _CALENDAR_FILE.exists():
            try:
                with open(_CALENDAR_FILE, "r", encoding="utf-8") as fp:
                    cached = json.load(fp)
                fetched_at = datetime.strptime(cached.get("fetched_at", "1970-01-01"), "%Y-%m-%d")
                if (datetime.now() - fetched_at).days <= 7 and cached.get("dates"):
                    return [datetime.strptime(d, "%Y-%m-%d").date() for d in cached["dates"]]
            except Exception:  # noqa: BLE001
                pass
        try:
            df = ak.tool_trade_date_hist_sina()
            col = _pick_col(df, "trade_date", "日期")
            dates = sorted({_to_date(v) for v in df[col].tolist() if _to_date(v)})
            if dates:
                with open(_CALENDAR_FILE, "w", encoding="utf-8") as fp:
                    json.dump({
                        "fetched_at": datetime.now().strftime("%Y-%m-%d"),
                        "dates": [d.strftime("%Y-%m-%d") for d in dates],
                    }, fp)
                return dates
        except Exception:  # noqa: BLE001 - 日历接口挂了不能影响主流程
            pass
        return []

    def is_trade_day(self, day: Optional[date] = None) -> bool:
        day = day or date.today()
        if not settings.get("scheduler.use_trade_calendar", True):
            return day.weekday() < 5
        calendar = self.trade_calendar()
        if calendar:
            return day in set(calendar)
        return day.weekday() < 5

    # ------------------------------------------------------------------
    # 重试包装
    # ------------------------------------------------------------------
    def _call(self, func: Callable, *args, desc: str = "", **kwargs) -> Any:
        retry_times = int(self.cfg.get("retry_times", 3))
        backoff = float(self.cfg.get("retry_backoff", 2.0))
        last_error: Optional[Exception] = None
        for attempt in range(retry_times + 1):
            try:
                return func(*args, **kwargs)
            except Exception as exc:  # noqa: BLE001 - akshare 抛出的异常类型不固定
                last_error = exc
                if attempt >= retry_times:
                    break
                wait = backoff ** (attempt + 1)
                print(f"[crawler] {desc} 第 {attempt + 1} 次失败: {exc}，{wait:.1f}s 后重试")
                time.sleep(wait)
        raise RuntimeError(f"{desc} 失败: {last_error}")

    # ------------------------------------------------------------------
    # 标的池（快照同样支持多数据源）
    # ------------------------------------------------------------------
    def _stock_spot(self, source: str) -> Optional[pd.DataFrame]:
        """按数据源抓 A股快照。tx=腾讯，em=东方财富，sina=新浪。"""
        if source == "tx":
            return self._call(ak.stock_zh_a_spot_tx, desc="A股实时快照(腾讯)")
        if source == "em":
            return self._call(ak.stock_zh_a_spot_em, desc="A股实时快照(东方财富)")
        if source == "sina":
            return self._call(ak.stock_zh_a_spot, desc="A股实时快照(新浪)")
        raise RuntimeError(f"未知的A股快照数据源: {source}")

    def _etf_spot(self, source: str) -> Optional[pd.DataFrame]:
        """按数据源抓 ETF 快照。腾讯没有 ETF 快照接口，只有 em / sina。"""
        if source == "em":
            return self._call(ak.fund_etf_spot_em, desc="ETF实时快照(东方财富)")
        if source == "sina":
            return self._call(ak.fund_etf_category_sina, symbol="ETF基金",
                              desc="ETF实时快照(新浪)")
        raise RuntimeError(f"未知的ETF快照数据源: {source}")

    def _parse_stock_spot(self, spot: Optional[pd.DataFrame],
                          source: str) -> List[Dict[str, Any]]:
        """把不同数据源的A股快照统一成内部结构。"""
        items: List[Dict[str, Any]] = []
        if spot is None or spot.empty:
            return items

        if source == "tx":
            # 腾讯列名：code / name / zxj(最新价) / pe_ttm / pn(市净率) / zsz(总市值，单位亿元)
            for _, row in spot.iterrows():
                symbol = _normalize_code(row.get("code"))
                if not symbol:
                    continue
                mv = _to_number(row.get("zsz"))
                items.append({
                    "symbol": symbol,
                    "name": str(row.get("name", "")).strip(),
                    "asset_type": "stock",
                    "price": _to_number(row.get("zxj")),
                    "pe_ttm": _to_number(row.get("pe_ttm")),
                    "pb": _to_number(row.get("pn")),
                    "total_mv": mv * 1e8 if mv is not None else None,
                })
            return items

        code_col = _pick_col(spot, "代码", "symbol")
        name_col = _pick_col(spot, "名称", "name")
        if not code_col or not name_col:
            print(f"[crawler] {source} A股快照缺少代码/名称列")
            return items
        price_col = _pick_col(spot, "最新价")
        pe_col = _pick_col(spot, "市盈率-动态", "市盈率(TTM)", "市盈率")
        pb_col = _pick_col(spot, "市净率")
        mv_col = _pick_col(spot, "总市值")
        for _, row in spot.iterrows():
            symbol = _normalize_code(row[code_col])
            if not symbol:
                continue
            items.append({
                "symbol": symbol,
                "name": str(row[name_col]).strip(),
                "asset_type": "stock",
                "price": _to_number(row[price_col]) if price_col else None,
                "pe_ttm": _to_number(row[pe_col]) if pe_col else None,
                "pb": _to_number(row[pb_col]) if pb_col else None,
                "total_mv": _to_number(row[mv_col]) if mv_col else None,
            })
        return items

    def _parse_etf_spot(self, spot: Optional[pd.DataFrame],
                        source: str) -> List[Dict[str, Any]]:
        items: List[Dict[str, Any]] = []
        if spot is None or spot.empty:
            return items
        code_col = _pick_col(spot, "代码", "基金代码")
        name_col = _pick_col(spot, "名称", "基金简称")
        if not code_col or not name_col:
            print(f"[crawler] {source} ETF快照缺少代码/名称列")
            return items
        price_col = _pick_col(spot, "最新价", "现价")
        mv_col = _pick_col(spot, "总市值", "流通市值")
        for _, row in spot.iterrows():
            symbol = _normalize_code(row[code_col])
            if not symbol:
                continue
            items.append({
                "symbol": symbol,
                "name": str(row[name_col]).strip(),
                "asset_type": "etf",
                "price": _to_number(row[price_col]) if price_col else None,
                "pe_ttm": None,
                "pb": None,
                "total_mv": _to_number(row[mv_col]) if mv_col else None,
            })
        return items

    def fetch_universe(self) -> List[Dict[str, Any]]:
        """抓取全市场标的快照（代码 / 名称 / 最新价 / PE / PB / 市值）。

        按 config 的 stock_spot_sources / etf_spot_sources 顺序尝试，
        任一源成功即用；全部失败返回空列表，由 run_incremental 退化为读数据库。
        """
        universe: Dict[str, Dict[str, Any]] = {}

        if self.cfg.get("include_stock", True):
            for source in self.cfg.get("stock_spot_sources", ["tx", "em", "sina"]):
                try:
                    items = self._parse_stock_spot(self._stock_spot(source), source)
                except Exception as exc:  # noqa: BLE001
                    print(f"[crawler] A股快照数据源 {source} 不可用: {exc}")
                    continue
                if items:
                    print(f"[crawler] A股快照来源 {source}，{len(items)} 只")
                    for item in items:
                        universe[item["symbol"]] = item
                    break

        if self.cfg.get("include_etf", True):
            for source in self.cfg.get("etf_spot_sources", ["em", "sina"]):
                try:
                    items = self._parse_etf_spot(self._etf_spot(source), source)
                except Exception as exc:  # noqa: BLE001
                    print(f"[crawler] ETF快照数据源 {source} 不可用: {exc}")
                    continue
                if items:
                    print(f"[crawler] ETF快照来源 {source}，{len(items)} 只")
                    for item in items:
                        universe.setdefault(item["symbol"], item)
                    break

        return self._filter_universe(list(universe.values()))

    def universe_from_db(self) -> List[Dict[str, Any]]:
        """退路：用数据库里已入库的标的池，保证行情源挂掉时仍能做增量更新。"""
        with session_scope() as db:
            rows = db.query(StockInfo).all()
            return [{
                "symbol": row.symbol,
                "name": row.name,
                "asset_type": row.asset_type,
                "price": row.price,
                "pe_ttm": row.pe_ttm,
                "pb": row.pb,
                "total_mv": row.total_mv,
            } for row in rows]


    def _filter_universe(self, items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """剔除 ST、退市、北交所、低价股（低价过滤只对股票生效，ETF 允许低于 1 元）。"""
        exclude_st = self.cfg.get("exclude_st", True)
        exclude_bj = self.cfg.get("exclude_bj", True)
        min_price = float(self.cfg.get("min_price", 1.0))
        result = []
        for item in items:
            name = item.get("name") or ""
            symbol = item["symbol"]
            if exclude_st and ("ST" in name.upper() or "退" in name):
                continue
            if exclude_bj and symbol.startswith(("4", "8", "92")):
                continue
            price = item.get("price")
            if item.get("asset_type") != "etf" and price is not None and price < min_price:
                continue
            if not symbol.isdigit():
                continue
            result.append(item)
        result.sort(key=lambda x: x["symbol"])
        max_symbols = int(self.cfg.get("max_symbols", 0) or 0)
        if max_symbols > 0:
            result = result[:max_symbols]
        return result

    # ------------------------------------------------------------------
    # 基本面（季度频，一次请求覆盖全市场）
    # ------------------------------------------------------------------
    def fetch_fundamental(self) -> Dict[str, Dict[str, float]]:
        """用业绩报表接口一次性拿到全市场 ROE / 营收增速。失败返回空字典。"""
        if not self.cfg.get("fetch_fundamental", True):
            return {}

        today = date.today()
        candidates = []
        quarter_ends = [
            (today.year, 12, 31), (today.year, 9, 30),
            (today.year, 6, 30), (today.year, 3, 31),
            (today.year - 1, 12, 31), (today.year - 1, 9, 30),
        ]
        for year, month, day in quarter_ends:
            q = date(year, month, day)
            if q <= today:
                candidates.append(q.strftime("%Y%m%d"))

        for report_date in candidates:
            try:
                df = ak.stock_yjbb_em(date=report_date)
            except Exception:  # noqa: BLE001
                continue
            if df is None or df.empty:
                continue
            code_col = _pick_col(df, "股票代码", "代码")
            roe_col = _pick_col(df, "净资产收益率")
            rev_col = _pick_col(df, "营业收入-同比增长", "营业总收入-同比增长")
            profit_col = _pick_col(df, "净利润-同比增长")
            result: Dict[str, Dict[str, float]] = {}
            for _, row in df.iterrows():
                symbol = str(row[code_col]).strip().zfill(6)
                result[symbol] = {
                    "roe": _to_number(row[roe_col]) if roe_col else None,
                    "revenue_yoy": _to_number(row[rev_col]) if rev_col else None,
                    "net_profit_yoy": _to_number(row[profit_col]) if profit_col else None,
                }
            print(f"[crawler] 基本面数据日期 {report_date}，覆盖 {len(result)} 只标的")
            return result

        print("[crawler] 基本面接口全部失败，本次跳过基本面字段")
        return {}

    def _save_stock_info(self, universe: List[Dict[str, Any]],
                         fundamental: Dict[str, Dict[str, float]]) -> None:
        rows = []
        for item in universe:
            extra = fundamental.get(item["symbol"], {})
            rows.append({
                "symbol": item["symbol"],
                "name": item["name"],
                "asset_type": item["asset_type"],
                "price": item.get("price"),
                "pe_ttm": item.get("pe_ttm"),
                "pb": item.get("pb"),
                "total_mv": item.get("total_mv"),
                "roe": extra.get("roe"),
                "revenue_yoy": extra.get("revenue_yoy"),
                "net_profit_yoy": extra.get("net_profit_yoy"),
                "updated_at": datetime.now(),
            })
        if not rows:
            return
        with session_scope() as db:
            for chunk in self._chunks(rows, 500):
                stmt = sqlite_insert(StockInfo).values(chunk)
                stmt = stmt.on_conflict_do_update(
                    index_elements=["symbol"],
                    set_={
                        "name": stmt.excluded.name,
                        "asset_type": stmt.excluded.asset_type,
                        "price": stmt.excluded.price,
                        "pe_ttm": stmt.excluded.pe_ttm,
                        "pb": stmt.excluded.pb,
                        "total_mv": stmt.excluded.total_mv,
                        # 基本面字段本次没取到（None）时保留旧值
                        "roe": func.coalesce(stmt.excluded.roe, StockInfo.roe),
                        "revenue_yoy": func.coalesce(stmt.excluded.revenue_yoy, StockInfo.revenue_yoy),
                        "net_profit_yoy": func.coalesce(stmt.excluded.net_profit_yoy, StockInfo.net_profit_yoy),
                        "updated_at": stmt.excluded.updated_at,
                    },
                )
                db.execute(stmt)

    # ------------------------------------------------------------------
    # 日线（多数据源 + 熔断切换）
    # ------------------------------------------------------------------
    @staticmethod
    def _chunks(items: List[Any], size: int) -> List[List[Any]]:
        return [items[i:i + size] for i in range(0, len(items), size)]

    def _source_list(self, kind: str) -> List[str]:
        if kind == "etf":
            return list(self.cfg.get("etf_history_sources", ["em", "sina"]))
        return list(self.cfg.get("stock_history_sources", ["tx", "em", "sina"]))

    def current_hist_source(self, asset_type: str) -> Optional[str]:
        """当前正在使用的日线数据源（全部熔断时返回 None）。"""
        kind = "etf" if asset_type == "etf" else "stock"
        sources = self._source_list(kind)
        with self._lock:
            index = self._source_pos.get(kind, 0)
        return sources[index] if index < len(sources) else None

    def fetch_hist(self, symbol: str, asset_type: str, start: str,
                   end: str) -> Tuple[pd.DataFrame, str]:
        """抓取单标的日线（强制前复权 qfq），返回 (DataFrame, 实际数据源)。

        数据源按配置优先级尝试；某个源连续失败达到阈值即熔断切下一个，
        全部熔断抛 SourcesExhausted（外层中止任务，已入库数据保留）。
        """
        kind = "etf" if asset_type == "etf" else "stock"
        sources = self._source_list(kind)
        threshold = max(1, int(self.cfg.get("max_consecutive_failures", 8)))

        while True:
            with self._lock:
                index = self._source_pos.get(kind, 0)
            if index >= len(sources):
                raise SourcesExhausted(
                    f"{'ETF' if kind == 'etf' else '股票'}日线数据源全部不可用"
                    f"（{' → '.join(sources)}），已入库数据保留，可稍后重试续跑"
                )
            source = sources[index]
            try:
                df = self._fetch_hist_from(source, symbol, asset_type, start, end)
                with self._lock:
                    self._fail_streak[kind] = 0
                return df, source
            except Exception as exc:  # noqa: BLE001
                # 单标的数据问题（如退市无数据）不该触发切源
                if not _is_network_error(exc):
                    raise
                switched = False
                with self._lock:
                    self._fail_streak[kind] = self._fail_streak.get(kind, 0) + 1
                    if self._fail_streak[kind] >= threshold:
                        self._source_pos[kind] = index + 1
                        self._fail_streak[kind] = 0
                        switched = True
                if not switched:
                    raise
                nxt = sources[index + 1] if index + 1 < len(sources) else "无"
                print(f"[crawler] {kind} 日线源 {source} 连续失败 {threshold} 次，"
                      f"熔断并切换到 {nxt}")
                # 用新数据源重试当前标的
                continue

    def _fetch_hist_from(self, source: str, symbol: str, asset_type: str,
                         start: str, end: str) -> pd.DataFrame:
        """按指定数据源抓日线（统一为前复权 + 中文列名，供 _hist_to_rows 解析）。"""
        if source == "tx":
            df = self._call(ak.stock_zh_a_hist_tx, symbol=_sina_symbol(symbol),
                            start_date=start, end_date=end, adjust="qfq",
                            desc=f"{symbol} 日线(腾讯)")
            return self._normalize_tx(df)
        if source == "em":
            if asset_type == "etf":
                return self._call(ak.fund_etf_hist_em, symbol=symbol, period="daily",
                                  start_date=start, end_date=end, adjust="qfq",
                                  desc=f"ETF {symbol} 日线(东方财富)")
            return self._call(ak.stock_zh_a_hist, symbol=symbol, period="daily",
                              start_date=start, end_date=end, adjust="qfq",
                              desc=f"{symbol} 日线(东方财富)")
        if source == "sina":
            if asset_type == "etf":
                df = self._call(ak.fund_etf_hist_sina, symbol=_sina_symbol(symbol),
                                desc=f"ETF {symbol} 日线(新浪)")
                return self._slice_by_date(df, start, end)
            return self._call(ak.stock_zh_a_daily, symbol=_sina_symbol(symbol),
                              start_date=start, end_date=end, adjust="qfq",
                              desc=f"{symbol} 日线(新浪)")
        if source == "baostock":
            return self._fetch_baostock(symbol, start, end)
        raise RuntimeError(f"未知的日线数据源: {source}")

    @staticmethod
    def _normalize_tx(df: pd.DataFrame) -> pd.DataFrame:
        """腾讯日线转成与东方财富一致的中文列。

        腾讯返回：date/open/close/high/low/volume/turnover/amount，
        其中 volume 单位是"股"（东财是"手"），turnover 是小数比例（东财是百分数）。
        """
        if df is None or df.empty:
            return df
        df = df.rename(columns={
            "date": "日期", "open": "开盘", "close": "收盘", "high": "最高",
            "low": "最低", "volume": "成交量", "amount": "成交额",
        })
        if "成交量" in df.columns:
            df["成交量"] = pd.to_numeric(df["成交量"], errors="coerce") / 100
        if "turnover" in df.columns:
            df["换手率"] = pd.to_numeric(df["turnover"], errors="coerce") * 100
        return df

    @staticmethod
    def _baostock_code(symbol: str) -> str:
        """baostock 的代码格式是 sh.600000 / sz.000001。"""
        prefix = _sina_symbol(symbol)[:2]
        return f"{prefix}.{symbol}"

    def _fetch_baostock(self, symbol: str, start: str, end: str) -> pd.DataFrame:
        """baostock 免费源：无 token、无限流，但只能串行调用，因此加锁。"""
        try:
            import baostock as bs  # 延迟导入：未安装也不影响其他数据源
        except ImportError as exc:  # pragma: no cover
            raise RuntimeError("未安装 baostock，无法使用该数据源") from exc

        def fmt(value: str) -> str:
            return f"{value[:4]}-{value[4:6]}-{value[6:]}"

        fields = ("date,open,high,low,close,preclose,volume,amount,"
                  "turn,pctChg,tradestatus")
        with self._baostock_lock:
            if not self._baostock_logged_in:
                login = bs.login()
                if login.error_code != "0":
                    raise RuntimeError(f"baostock 登录失败: {login.error_msg}")
                self._baostock_logged_in = True
            rs = bs.query_history_k_data_plus(
                self._baostock_code(symbol), fields,
                start_date=fmt(start), end_date=fmt(end),
                frequency="d", adjustflag="2",  # 2 = 前复权
            )
            if rs.error_code != "0":
                raise RuntimeError(f"baostock {symbol} 查询失败: {rs.error_msg}")
            rows = []
            while rs.next():
                rows.append(rs.get_row_data())

        df = pd.DataFrame(rows, columns=rs.fields)
        if df.empty:
            return df
        df = df[df["tradestatus"] == "1"]  # 只要正常交易状态
        df = df.rename(columns={
            "date": "日期", "open": "开盘", "high": "最高", "low": "最低",
            "close": "收盘", "volume": "成交量", "amount": "成交额",
            "turn": "换手率", "pctChg": "涨跌幅",
        })
        for col in ("开盘", "最高", "最低", "收盘", "成交量", "成交额", "换手率", "涨跌幅"):
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")
        df["成交量"] = df["成交量"] / 100  # 股 → 手
        return df

    def baostock_logout(self) -> None:
        if not self._baostock_logged_in:
            return
        try:
            import baostock as bs
            bs.logout()
        except Exception:  # noqa: BLE001
            pass
        self._baostock_logged_in = False


    @staticmethod
    def _slice_by_date(df: pd.DataFrame, start: str, end: str) -> pd.DataFrame:
        """把新浪返回的全量历史裁剪到 [start, end] 区间。"""
        if df is None or df.empty:
            return df
        date_col = _pick_col(df, "日期", "date")
        if not date_col:
            return df
        dates = pd.to_datetime(df[date_col], errors="coerce")
        mask = dates.notna()
        start_dt = pd.to_datetime(start, format="%Y%m%d", errors="coerce")
        end_dt = pd.to_datetime(end, format="%Y%m%d", errors="coerce")
        if not pd.isna(start_dt):
            mask &= dates >= start_dt
        if not pd.isna(end_dt):
            mask &= dates <= end_dt
        return df[mask]


    def _hist_to_rows(self, df: pd.DataFrame, symbol: str, name: str,
                      asset_type: str) -> List[Dict[str, Any]]:
        if df is None or df.empty:
            return []

        date_col = _pick_col(df, "日期", "date")
        open_col = _pick_col(df, "开盘", "open")
        close_col = _pick_col(df, "收盘", "close")
        high_col = _pick_col(df, "最高", "high")
        low_col = _pick_col(df, "最低", "low")
        volume_col = _pick_col(df, "成交量", "volume")
        amount_col = _pick_col(df, "成交额", "amount")
        amplitude_col = _pick_col(df, "振幅")
        pct_col = _pick_col(df, "涨跌幅")
        change_col = _pick_col(df, "涨跌额")
        turnover_col = _pick_col(df, "换手率", "turnover")
        # 新浪日线的 turnover 是小数比例（0.0075 表示 0.75%），统一换成百分数
        turnover_is_ratio = turnover_col is not None and str(turnover_col).strip().lower() == "turnover"

        rows: List[Dict[str, Any]] = []
        for _, row in df.iterrows():
            trade_date = _to_date(row[date_col])
            close = _to_number(row[close_col])
            if trade_date is None or close is None:
                continue
            open_ = _to_number(row[open_col]) if open_col else None
            high = _to_number(row[high_col]) if high_col else None
            low = _to_number(row[low_col]) if low_col else None
            change = _to_number(row[change_col]) if change_col else None
            pct_chg = _to_number(row[pct_col]) if pct_col else None
            pre_close = None
            if change is not None:
                pre_close = close - change
            elif pct_chg not in (None, -100):
                pre_close = close / (1 + pct_chg / 100)
            amplitude = _to_number(row[amplitude_col]) if amplitude_col else None
            if amplitude is None and pre_close and high is not None and low is not None:
                amplitude = (high - low) / pre_close * 100
            turnover = _to_number(row[turnover_col]) if turnover_col else None
            if turnover is not None and turnover_is_ratio:
                turnover = turnover * 100

            rows.append({
                "symbol": symbol,
                "name": name,
                "asset_type": asset_type,
                "trade_date": trade_date,
                "open": open_ if open_ is not None else close,
                "high": high if high is not None else close,
                "low": low if low is not None else close,
                "close": close,
                "pre_close": pre_close,
                "volume": _to_number(row[volume_col]) if volume_col else None,
                "amount": _to_number(row[amount_col]) if amount_col else None,
                "amplitude": amplitude,
                "pct_chg": pct_chg,
                "change": change,
                "turnover_rate": turnover,
                "updated_at": datetime.now(),
            })

        # 新浪接口不含涨跌额/涨跌幅/振幅，用上一根K线收盘价补齐
        prev_close: Optional[float] = None
        for row in rows:
            if row["pre_close"] is None and prev_close:
                row["pre_close"] = prev_close
                row["change"] = row["close"] - prev_close
                row["pct_chg"] = (row["close"] / prev_close - 1) * 100
                if row["amplitude"] is None and row["high"] is not None and row["low"] is not None:
                    row["amplitude"] = (row["high"] - row["low"]) / prev_close * 100
            prev_close = row["close"]
        return rows

    def _last_trade_dates(self, symbols: List[str]) -> Dict[str, date]:
        """查询每个标的已入库的最新交易日，用于计算增量起点。"""
        result: Dict[str, date] = {}
        with session_scope() as db:
            for chunk in self._chunks(symbols, 800):
                rows = (
                    db.query(KlineDaily.symbol, func.max(KlineDaily.trade_date))
                    .filter(KlineDaily.symbol.in_(chunk))
                    .group_by(KlineDaily.symbol)
                    .all()
                )
                for symbol, last_date in rows:
                    if last_date:
                        result[symbol] = last_date
        return result

    def _save_bars(self, rows: List[Dict[str, Any]], replace_symbol: bool = False) -> int:
        if not rows:
            return 0
        inserted = 0
        with session_scope() as db:
            if replace_symbol:
                # 全量模式：先清空该标的，保证前复权价格历史一致
                db.execute(delete(KlineDaily).where(KlineDaily.symbol == rows[0]["symbol"]))
            for chunk in self._chunks(rows, 500):
                stmt = sqlite_insert(KlineDaily).values(chunk)
                stmt = stmt.on_conflict_do_nothing(index_elements=["symbol", "trade_date"])
                res = db.execute(stmt)
                inserted += res.rowcount or 0
        return inserted

    # ------------------------------------------------------------------
    # 主流程
    # ------------------------------------------------------------------
    def _fetch_one(self, item: Dict[str, Any], start: str, end: str,
                   history_start: str) -> Tuple[List[Dict[str, Any]], bool]:
        """抓一个标的并转成入库行，返回 (rows, 是否需要整段替换)。"""
        df, source = self.fetch_hist(item["symbol"], item["asset_type"], start, end)
        # baostock 复权基准与其他源不同，切过去必须整段重拉并覆盖，避免价格断层
        replace = source == "baostock"
        if replace and start != history_start:
            df, source = self.fetch_hist(item["symbol"], item["asset_type"],
                                         history_start, end)
            replace = source == "baostock"
        rows = self._hist_to_rows(df, item["symbol"], item["name"], item["asset_type"])
        return rows, replace

    def run_incremental(self, full: bool = False, max_symbols: Optional[int] = None,
                        progress_cb: ProgressCb = None) -> Dict[str, Any]:
        """增量抓取全市场日线并入库。

        - 多数据源熔断：某个源连续失败达到阈值即切换，全部失败才中止（数据保留）
        - 并发抓取：网络请求在线程池内并行，数据库写入仍在主线程串行
        - 断点续跑：按每只标的库里最新的交易日算增量起点，中途失败下次自动续跑

        返回统计信息，供 /api/data/refresh 与定时任务记录。
        """
        settings.reload()
        self.cfg = settings.get("crawler", {})
        self._reset_source_state()
        started = time.time()

        universe = self.fetch_universe()
        if not universe and self.cfg.get("fallback_db_universe", True):
            universe = self.universe_from_db()
            if universe:
                print(f"[crawler] 实时快照不可用，改用数据库中已有的 {len(universe)} 只标的继续增量")
        if max_symbols:
            universe = universe[:int(max_symbols)]
        total = len(universe)
        if progress_cb:
            progress_cb(0, total, f"标的池 {total} 只，准备抓取")
        if total == 0:
            raise RuntimeError(
                "标的池为空：所有快照数据源均不可用，数据库里也没有标的。"
                "若为 IP 被限流，请等待 5~40 分钟后再次点击【手动刷新行情数据】，"
                "等待期间不要重复调用行情接口，否则会延长限流。"
            )

        fundamental = self.fetch_fundamental()
        self._save_stock_info(universe, fundamental)

        last_dates = {} if full else self._last_trade_dates([item["symbol"] for item in universe])
        history_start = str(self.cfg.get("history_start", "20200101"))
        end_date = date.today().strftime("%Y%m%d")
        workers = max(1, int(self.cfg.get("max_workers", 4)))
        batch_size = max(workers, int(self.cfg.get("batch_size", 30)))
        pause_min = float(self.cfg.get("delay_min", 0.5))
        pause_max = float(self.cfg.get("delay_max", 1.2))

        fetched_symbols = 0
        new_rows = 0
        skipped = 0
        failed: List[str] = []
        processed = 0

        try:
            with ThreadPoolExecutor(max_workers=workers,
                                    thread_name_prefix="crawl") as pool:
                for batch_index, batch in enumerate(self._chunks(universe, batch_size)):
                    futures = {}
                    for item in batch:
                        last_date = last_dates.get(item["symbol"])
                        if last_date:
                            start_date = (last_date + timedelta(days=1)).strftime("%Y%m%d")
                        else:
                            start_date = history_start
                        # 已经是最新（或周末/节假日没有新K线）→ 跳过，避免无效请求
                        if start_date > end_date:
                            skipped += 1
                            processed += 1
                            continue
                        # baostock 复权基准与其他源不同，切过去必须整段重拉，避免价格断层
                        if self.current_hist_source(item["asset_type"]) == "baostock":
                            start_date = history_start
                        futures[pool.submit(self._fetch_one, item, start_date,
                                            end_date, history_start)] = item

                    for future in as_completed(futures):
                        item = futures[future]
                        processed += 1
                        try:
                            rows, replace = future.result()
                        except SourcesExhausted:
                            raise
                        except Exception as exc:  # noqa: BLE001 - 单标的失败不影响整体
                            failed.append(item["symbol"])
                            print(f"[crawler] {item['symbol']} 抓取失败: {exc}")
                            continue
                        if rows:
                            new_rows += self._save_bars(
                                rows, replace_symbol=(full or replace)
                            )
                        fetched_symbols += 1

                    if progress_cb:
                        progress_cb(processed, total,
                                    f"已处理 {processed}/{total}，新增K线 {new_rows} 条，"
                                    f"失败 {len(failed)} 只")
                    # 批次之间稍微歇一下，降低被限流的概率
                    if pause_max > 0 and processed < total:
                        time.sleep(random.uniform(pause_min, pause_max))
        finally:
            self.baostock_logout()

        summary = {
            "universe": total,
            "fetched_symbols": fetched_symbols,
            "skipped_symbols": skipped,
            "failed_symbols": len(failed),
            "failed_list": failed[:50],
            "new_rows": new_rows,
            "workers": workers,
            "fundamental_symbols": len(fundamental),
            "elapsed_seconds": round(time.time() - started, 1),
            "mode": "full" if full else "incremental",
        }
        print(f"[crawler] 完成: {summary}")
        return summary

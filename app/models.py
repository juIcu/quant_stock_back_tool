"""SQLite 数据表模型。

核心三张表：
1. kline_daily         行情K线表（股票 + ETF 共用，靠 asset_type 区分）
2. strategy_config     选股策略配置表
3. daily_pick_result   每日选股结果记录表

辅助表：
4. stock_info          标的基础信息 + 最新基本面快照（PE/PB/ROE/营收增速）
   —— 基本面数据更新频率低（季度），单独存放避免污染日线表。
5. board_member        板块 / 赛道成分表（行业板块 + 概念板块）
   —— 由 app/services/boards.py 定期刷新，给列表补充"属于哪个板块/赛道"。

约束说明：
- kline_daily 上建立 (symbol, trade_date) 唯一索引，配合 INSERT OR IGNORE
  实现"只新增缺失K线，不重复存储"的增量写入语义。
"""
from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import (
    Column, Date, DateTime, Float, Index, Integer, String, Text, UniqueConstraint,
)

from .database import Base


class KlineDaily(Base):
    """日线行情表（前复权）。"""

    __tablename__ = "kline_daily"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(16), nullable=False, comment="标的代码，如 600000 / 510300")
    name = Column(String(64), nullable=False, default="", comment="标的名称")
    asset_type = Column(String(8), nullable=False, default="stock", comment="stock / etf")
    trade_date = Column(Date, nullable=False, comment="交易日")

    open = Column(Float, nullable=False)
    high = Column(Float, nullable=False)
    low = Column(Float, nullable=False)
    close = Column(Float, nullable=False)
    pre_close = Column(Float, comment="昨收")
    volume = Column(Float, comment="成交量（手）")
    amount = Column(Float, comment="成交额（元）")
    amplitude = Column(Float, comment="振幅 %")
    pct_chg = Column(Float, comment="涨跌幅 %")
    change = Column(Float, comment="涨跌额")
    turnover_rate = Column(Float, comment="换手率 %")

    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now)

    __table_args__ = (
        UniqueConstraint("symbol", "trade_date", name="uq_kline_symbol_date"),
        Index("idx_kline_date", "trade_date"),
        Index("idx_kline_symbol", "symbol"),
    )

    def to_dict(self) -> dict:
        return {
            "symbol": self.symbol,
            "name": self.name,
            "asset_type": self.asset_type,
            "date": self.trade_date.strftime("%Y-%m-%d") if self.trade_date else None,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "pre_close": self.pre_close,
            "volume": self.volume,
            "amount": self.amount,
            "amplitude": self.amplitude,
            "pct_chg": self.pct_chg,
            "change": self.change,
            "turnover_rate": self.turnover_rate,
        }


class StockInfo(Base):
    """标的基础信息 + 最新基本面快照。"""

    __tablename__ = "stock_info"

    symbol = Column(String(16), primary_key=True)
    name = Column(String(64), nullable=False, default="")
    asset_type = Column(String(8), nullable=False, default="stock")
    industry = Column(String(64))

    price = Column(Float, comment="最新价")
    pe_ttm = Column(Float, comment="市盈率（东财动态PE，近似TTM）")
    pb = Column(Float, comment="市净率")
    roe = Column(Float, comment="净资产收益率 %")
    revenue_yoy = Column(Float, comment="营业收入同比增长 %")
    net_profit_yoy = Column(Float, comment="净利润同比增长 %")
    total_mv = Column(Float, comment="总市值（元）")

    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now)

    __table_args__ = (Index("idx_stock_info_type", "asset_type"),)

    def to_dict(self) -> dict:
        return {
            "symbol": self.symbol,
            "name": self.name,
            "asset_type": self.asset_type,
            "industry": self.industry,
            "price": self.price,
            "pe_ttm": self.pe_ttm,
            "pb": self.pb,
            "roe": self.roe,
            "revenue_yoy": self.revenue_yoy,
            "net_profit_yoy": self.net_profit_yoy,
            "total_mv": self.total_mv,
        }


class StrategyConfig(Base):
    """选股策略配置表。conditions / trend_params / weights 均为 JSON 文本。"""

    __tablename__ = "strategy_config"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(64), nullable=False, unique=True)
    description = Column(String(255), default="")
    logic = Column(String(8), nullable=False, default="AND", comment="AND / OR")
    conditions = Column(Text, nullable=False, default="[]", comment="条件数组 JSON")
    trend_params = Column(Text, default="{}", comment="趋势参数 JSON")
    weights = Column(Text, default="{}", comment="打分权重覆盖 JSON（可空）")
    created_at = Column(DateTime, default=datetime.now)
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now)

    def to_dict(self) -> dict:
        import json
        return {
            "id": self.id,
            "name": self.name,
            "description": self.description,
            "logic": self.logic,
            "conditions": json.loads(self.conditions or "[]"),
            "trend_params": json.loads(self.trend_params or "{}"),
            "weights": json.loads(self.weights or "{}"),
            "created_at": self.created_at.strftime("%Y-%m-%d %H:%M:%S") if self.created_at else None,
            "updated_at": self.updated_at.strftime("%Y-%m-%d %H:%M:%S") if self.updated_at else None,
        }


class DailyPickResult(Base):
    """每日选股结果记录表。

    strategy_id = 0 用于保存"全市场评分快照"（不带筛选条件，只算分数），
    这样详情页 / 手动刷新都能复用同一套打分结果。
    """

    __tablename__ = "daily_pick_result"

    id = Column(Integer, primary_key=True, autoincrement=True)
    trade_date = Column(Date, nullable=False)
    strategy_id = Column(Integer, nullable=False, default=0)
    strategy_name = Column(String(64), default="")
    symbol = Column(String(16), nullable=False)
    name = Column(String(64), default="")
    asset_type = Column(String(8), default="stock")
    close = Column(Float)
    trend = Column(String(16), comment="上升趋势 / 震荡 / 下降趋势")
    score = Column(Float, comment="综合得分 0~100")
    level = Column(String(2), comment="S / A / B / C")
    matched_count = Column(Integer, default=0)
    total_count = Column(Integer, default=0)
    core_metrics = Column(Text, comment="核心指标 JSON")
    signal_date = Column(Date, comment="最近一次买卖信号日期")
    created_at = Column(DateTime, default=datetime.now)

    __table_args__ = (
        UniqueConstraint("trade_date", "strategy_id", "symbol", name="uq_pick_date_strategy_symbol"),
        Index("idx_pick_strategy_date", "strategy_id", "trade_date"),
    )

    def to_dict(self) -> dict:
        import json
        return {
            "id": self.id,
            "trade_date": self.trade_date.strftime("%Y-%m-%d") if isinstance(self.trade_date, (date, datetime)) else self.trade_date,
            "strategy_id": self.strategy_id,
            "strategy_name": self.strategy_name,
            "symbol": self.symbol,
            "name": self.name,
            "asset_type": self.asset_type,
            "close": self.close,
            "trend": self.trend,
            "score": round(self.score, 2) if self.score is not None else None,
            "level": self.level,
            "matched_count": self.matched_count,
            "total_count": self.total_count,
            "core_metrics": json.loads(self.core_metrics or "{}"),
            "signal_date": self.signal_date.strftime("%Y-%m-%d") if self.signal_date else None,
        }


class BoardMember(Base):
    """板块 / 赛道成分表。

    一个标的可能同时属于 1 个行业板块（industry）和多个概念板块（concept），
    例如：百济神州 → 行业「生物制药」+ 概念「创新药 / 免疫治疗」。
    数据由 app/services/boards.py 采集并整表替换；采集失败不影响选股主流程。
    """

    __tablename__ = "board_member"

    id = Column(Integer, primary_key=True, autoincrement=True)
    symbol = Column(String(16), nullable=False, comment="6 位标的代码")
    board_type = Column(String(16), nullable=False, default="industry", comment="industry / concept")
    board_name = Column(String(64), nullable=False, comment="板块名称，如 半导体 / 创新药")
    source = Column(String(16), default="", comment="数据源：eastmoney / sina")
    updated_at = Column(DateTime, default=datetime.now, onupdate=datetime.now)

    __table_args__ = (
        UniqueConstraint("symbol", "board_type", "board_name", name="uq_board_symbol_type_name"),
        Index("idx_board_symbol", "symbol"),
    )

    def to_dict(self) -> dict:
        return {
            "symbol": self.symbol,
            "board_type": self.board_type,
            "board_name": self.board_name,
            "source": self.source,
            "updated_at": self.updated_at.strftime("%Y-%m-%d %H:%M:%S") if self.updated_at else None,
        }

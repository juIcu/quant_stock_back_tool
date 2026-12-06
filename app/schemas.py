"""Pydantic 请求 / 响应模型（兼容 pydantic v1 与 v2 的通用写法）。"""
from __future__ import annotations

from typing import Any, Dict, List, Optional

from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# 选股条件
# ---------------------------------------------------------------------------
# field 支持：
#   技术面 close / ma5 / ma10 / ma20 / ma60 / macd_diff / macd_signal / macd_hist
#          rsi / atr / turnover_rate / amplitude / pct_chg / pct_chg_n / momentum
#   基本面 pe_ttm / pb / roe / revenue_yoy
# op 支持：gt / gte / lt / lte / between / above / below
#   above / below 为"字段比较"：field 相对 target 字段（如 close above ma20）
class Condition(BaseModel):
    field: str = Field(..., description="指标字段")
    op: str = Field("gt", description="比较符：gt/gte/lt/lte/between/above/below")
    value: Optional[float] = None
    value2: Optional[float] = None
    target: Optional[str] = Field(None, description="above/below 时的对比字段")
    params: Dict[str, Any] = Field(default_factory=dict, description="如 {'n': 20} 窗口参数")


class StrategySaveRequest(BaseModel):
    id: Optional[int] = None
    name: str
    description: str = ""
    logic: str = "AND"
    conditions: List[Condition] = Field(default_factory=list)
    trend_params: Dict[str, Any] = Field(default_factory=dict)
    weights: Dict[str, float] = Field(default_factory=dict)


class FilterRequest(BaseModel):
    strategy_id: Optional[int] = Field(None, description="按已保存方案执行；为空则用 conditions")
    logic: Optional[str] = None
    conditions: Optional[List[Condition]] = None
    trend_params: Optional[Dict[str, Any]] = None
    asset_types: List[str] = Field(default_factory=lambda: ["stock", "etf"])
    limit: int = Field(20, description="返回 TOP N，建议 10 / 20")
    max_symbols: Optional[int] = Field(None, description="调试用：限制参与计算的标的数量")
    persist: bool = Field(True, description="是否把结果落库到 daily_pick_result")


class SearchRequest(BaseModel):
    """搜索标的：评分规则与当前选股方案保持一致（同一套条件/权重/趋势参数）。"""
    keyword: str = Field(..., min_length=1, description="股票/ETF 代码或名称")
    limit: int = Field(20, ge=1, le=100, description="最多匹配多少个标的")
    strategy_id: Optional[int] = Field(None, description="按已保存方案评分；为空则用 conditions")
    logic: Optional[str] = None
    conditions: Optional[List[Condition]] = None
    trend_params: Optional[Dict[str, Any]] = None
    asset_types: List[str] = Field(default_factory=lambda: ["stock", "etf"])


class BacktestRequest(BaseModel):
    symbol: str
    asset_type: str = "stock"
    start_date: Optional[str] = Field(None, description="YYYY-MM-DD")
    end_date: Optional[str] = Field(None, description="YYYY-MM-DD")
    init_cash: Optional[float] = None
    commission: Optional[float] = None
    slippage: Optional[float] = None
    stamp_duty: Optional[float] = Field(None, description="仅股票生效，ETF 自动忽略")
    strategy_type: str = Field("ma_cross", description="ma_cross / macd_cross")
    params: Dict[str, Any] = Field(default_factory=dict)


class RefreshRequest(BaseModel):
    full: bool = Field(False, description="True 表示忽略已入库数据，重新从 history_start 拉取")
    max_symbols: Optional[int] = None
    recompute: bool = Field(True, description="抓取完成后是否自动重算全市场评分")


def model_to_dict(model: BaseModel) -> Dict[str, Any]:
    """兼容 pydantic v1 (.dict) 与 v2 (.model_dump)。"""
    if hasattr(model, "model_dump"):
        return model.model_dump()
    return model.dict()

"""通用工具：JSON 安全化。

背景：pandas 读 SQL 时会把 NULL 变成 NaN，NaN/Inf 直接进 JSON 会让
FastAPI 的 json.dumps(allow_nan=False) 抛 ValueError，接口返回 500。
所有对外返回的数据都应先过一遍 json_safe。
"""
from __future__ import annotations

import math
from datetime import date, datetime
from typing import Any

import numpy as np
import pandas as pd


def json_safe(value: Any) -> Any:
    """递归地把 NaN / Inf / numpy 类型 / 日期 转成可 JSON 序列化的值。"""
    if value is None:
        return None
    if isinstance(value, dict):
        return {str(key): json_safe(val) for key, val in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [json_safe(item) for item in value]
    if isinstance(value, np.ndarray):
        return json_safe(value.tolist())
    if isinstance(value, (pd.Timestamp, pd.Timedelta)):
        return None if pd.isna(value) else str(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, (float, np.floating)):
        number = float(value)
        return None if (math.isnan(number) or math.isinf(number)) else number
    if isinstance(value, (int, np.integer)):
        return int(value)
    return value

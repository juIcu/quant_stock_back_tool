"""配置加载器。

设计原则：
1. 所有可调参数放在 config.yaml，代码内只通过 ``settings.get("a.b.c", default)`` 读取；
2. 支持运行时 reload（手动刷新行情前会 reload 一次，方便改完权重立即生效）；
3. 提供 ``deep_get`` 工具，避免到处写 try/except。
"""
from __future__ import annotations

import copy
import os
import threading
from pathlib import Path
from typing import Any, Dict

import yaml

# tool-back 根目录
BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(parents=True, exist_ok=True)

CONFIG_FILE = Path(os.getenv("QUANT_CONFIG", str(BASE_DIR / "config.yaml")))

# yaml 缺失或读取失败时的兜底配置（保证服务能起来）
_DEFAULT_CONFIG: Dict[str, Any] = {
    "app": {"title": "量化选股工具 API", "version": "1.0.0", "host": "127.0.0.1",
            "port": 8000, "cors_origins": ["*"]},
    "database": {"path": "data/quant.db", "timeout": 30},
    "crawler": {"enabled": True, "batch_size": 30, "delay_min": 0.8, "delay_max": 2.0,
                "retry_times": 3, "retry_backoff": 2.0, "history_start": "20200101",
                "include_stock": True, "include_etf": True, "max_symbols": 0,
                "exclude_st": True, "exclude_bj": True, "min_price": 1.0,
                "fetch_fundamental": True},
    "scheduler": {"enabled": True, "hour": 15, "minute": 30, "timezone": "Asia/Shanghai",
                  "misfire_grace_time": 3600, "use_trade_calendar": True},
    "indicator": {"ma_windows": [5, 10, 20, 60],
                  "macd": {"fast": 12, "slow": 26, "signal": 9},
                  "rsi": {"window": 14}, "atr": {"window": 14}, "lookback_bars": 260},
    "trend": {"short_ma": 5, "medium_ma": 20, "long_ma": 60, "tangle_tolerance": 0.012},
    "score": {
        "weights": {"match": 0.30, "price_position": 0.20, "volume": 0.15,
                    "divergence": 0.15, "trend": 0.20},
        "level_thresholds": {"S": 80, "A": 60, "B": 40},
        "price_position": {"window": 60, "ideal_low": 0.50, "ideal_high": 0.90, "penalty": 180},
        "volume": {"short_window": 5, "long_window": 20, "base": 55, "gain": 90},
        "divergence": {"window": 60, "base": 50, "gain": 40},
        "trend_score": {"up": 100, "sideways": 55, "down": 15},
    },
    "screener": {"min_bars": 80, "min_avg_amount": 20000000, "universe_strategy_id": 0},
    "backtest": {"init_cash": 100000, "commission": 0.0003, "slippage": 0.001,
                 "stamp_duty": 0.001, "transfer_fee": 0.00001,
                 "default_strategy": "ma_cross",
                 "ma_cross": {"fast": 5, "slow": 20},
                 "macd_cross": {"fast": 12, "slow": 26, "signal": 9},
                 "max_points": 1500},
    "logging": {"level": "INFO", "file": "data/app.log"},
}


def deep_get(data: Dict[str, Any], path: str, default: Any = None) -> Any:
    """按 ``a.b.c`` 路径读取嵌套字典。"""
    node: Any = data
    for key in path.split("."):
        if not isinstance(node, dict) or key not in node:
            return default
        node = node[key]
    return node


def deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """递归合并，override 覆盖 base（不修改入参）。"""
    result = copy.deepcopy(base)
    for key, value in (override or {}).items():
        if isinstance(value, dict) and isinstance(result.get(key), dict):
            result[key] = deep_merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


class Settings:
    """线程安全的配置单例。"""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._data: Dict[str, Any] = copy.deepcopy(_DEFAULT_CONFIG)
        self.reload()

    def reload(self) -> None:
        with self._lock:
            loaded: Dict[str, Any] = {}
            if CONFIG_FILE.exists():
                try:
                    with open(CONFIG_FILE, "r", encoding="utf-8") as fp:
                        loaded = yaml.safe_load(fp) or {}
                except Exception as exc:  # noqa: BLE001 - 配置文件损坏不应导致服务崩
                    print(f"[config] 读取 {CONFIG_FILE} 失败，使用默认配置: {exc}")
            self._data = deep_merge(_DEFAULT_CONFIG, loaded)

    @property
    def data(self) -> Dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._data)

    def get(self, path: str, default: Any = None) -> Any:
        with self._lock:
            return deep_get(self._data, path, default)

    # ------------------------------------------------------------------
    # 常用派生路径
    # ------------------------------------------------------------------
    @property
    def db_path(self) -> Path:
        raw = self.get("database.path", "data/quant.db")
        path = Path(raw)
        if not path.is_absolute():
            path = BASE_DIR / path
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    @property
    def db_url(self) -> str:
        return f"sqlite:///{self.db_path.as_posix()}"

    @property
    def sqlite_timeout(self) -> float:
        return float(self.get("database.timeout", 30))


settings = Settings()

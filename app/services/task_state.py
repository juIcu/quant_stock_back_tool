"""后台任务状态（爬虫 / 全市场重算）的全局共享状态。

- 线程安全：APScheduler 线程、手动刷新线程、FastAPI 请求线程都会读写；
- 落盘：把上次更新时间写到 data/task_state.json，服务重启后仍能展示。
"""
from __future__ import annotations

import json
import threading
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional

from ..config import DATA_DIR
from ..utils import json_safe

_STATE_FILE: Path = DATA_DIR / "task_state.json"
_LOCK = threading.RLock()

_STATE: Dict[str, Any] = {
    "running": False,
    "phase": "idle",          # idle / crawling / screening / done / error
    "progress": 0,
    "total": 0,
    "message": "",
    "started_at": None,
    "finished_at": None,
    "last_update": None,      # 最近一次行情库更新完成时间
    "last_error": None,
    "trigger": None,          # manual / scheduler
    "summary": {},
}


def _now() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _load() -> None:
    if not _STATE_FILE.exists():
        return
    try:
        with open(_STATE_FILE, "r", encoding="utf-8") as fp:
            saved = json.load(fp)
        if isinstance(saved, dict):
            for key in ("last_update", "last_error", "finished_at", "summary"):
                if key in saved:
                    _STATE[key] = saved[key]
    except Exception:  # noqa: BLE001 - 状态文件损坏不影响主流程
        pass


def _save() -> None:
    try:
        payload = {
            "last_update": _STATE["last_update"],
            "last_error": _STATE["last_error"],
            "finished_at": _STATE["finished_at"],
            "summary": json_safe(_STATE["summary"]),
        }
        with open(_STATE_FILE, "w", encoding="utf-8") as fp:
            # allow_nan=False：一旦还有 NaN 就当场暴露，而不是写出非法 JSON
            json.dump(payload, fp, ensure_ascii=False, indent=2, allow_nan=False)
    except Exception:  # noqa: BLE001
        pass


_load()


def is_running() -> bool:
    with _LOCK:
        return bool(_STATE["running"])


def snapshot() -> Dict[str, Any]:
    with _LOCK:
        # 这里再兜一次：历史上落盘的 summary 可能含 NaN
        return json_safe(dict(_STATE))


def start(trigger: str = "manual", phase: str = "crawling", total: int = 0, message: str = "") -> bool:
    """尝试开始任务；已有任务在跑则返回 False。"""
    with _LOCK:
        if _STATE["running"]:
            return False
        _STATE.update({
            "running": True,
            "phase": phase,
            "progress": 0,
            "total": total,
            "message": message,
            "started_at": _now(),
            "finished_at": None,
            "last_error": None,
            "trigger": trigger,
            "summary": {},
        })
        return True


def update(progress: Optional[int] = None, total: Optional[int] = None,
           message: Optional[str] = None, phase: Optional[str] = None) -> None:
    with _LOCK:
        if progress is not None:
            _STATE["progress"] = int(progress)
        if total is not None:
            _STATE["total"] = int(total)
        if message is not None:
            _STATE["message"] = message
        if phase is not None:
            _STATE["phase"] = phase


def finish(summary: Optional[Dict[str, Any]] = None, mark_update: bool = True) -> None:
    with _LOCK:
        _STATE.update({
            "running": False,
            "phase": "done",
            "progress": 100,
            "finished_at": _now(),
            "message": "更新完成",
            "summary": json_safe(summary or {}),
        })
        if mark_update:
            _STATE["last_update"] = _STATE["finished_at"]
        _save()


def fail(error: str) -> None:
    with _LOCK:
        _STATE.update({
            "running": False,
            "phase": "error",
            "finished_at": _now(),
            "last_error": str(error)[:1000],
            "message": "任务失败",
        })
        _save()

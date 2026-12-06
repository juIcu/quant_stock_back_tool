"""后台任务编排：增量抓取 → 重新计算全市场信号分数。

手动刷新接口与 APScheduler 定时任务共用这一条流水线，
保证两条路径的行为完全一致（也避免两套逻辑漂移）。
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict, Optional

from . import task_state
from .crawler import AkShareCrawler
from .screener import screening_service


def run_refresh_pipeline(
    trigger: str = "manual",
    full: bool = False,
    max_symbols: Optional[int] = None,
    recompute: bool = True,
) -> Dict[str, Any]:
    """执行一次完整刷新。已有任务在跑时直接返回 busy。"""
    if not task_state.start(trigger=trigger, phase="crawling", message="正在获取全市场标的池"):
        return {"accepted": False, "message": "已有刷新任务正在执行，请稍后再试", "state": task_state.snapshot()}

    try:
        crawler = AkShareCrawler()

        def crawl_progress(done: int, total: int, message: str) -> None:
            # 抓取阶段占进度 0~70%
            percent = int(done / total * 70) if total else 0
            task_state.update(progress=percent, total=total, message=message, phase="crawling")

        summary = crawler.run_incremental(full=full, max_symbols=max_symbols, progress_cb=crawl_progress)
        summary["crawled_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # 板块 / 赛道数据（行业 + 概念）属于低频快照，默认 7 天刷新一次；
        # 采集失败只影响列表的"板块/赛道"列，不阻断选股主流程。
        try:
            from .boards import board_service

            task_state.update(phase="screening", progress=70, message="正在更新板块/赛道数据")
            summary["boards"] = board_service.refresh()
        except Exception as exc:  # noqa: BLE001
            summary["boards"] = {"error": str(exc)}
            print(f"[tasks] 板块数据更新失败: {exc}")

        if recompute:
            task_state.update(phase="screening", progress=70, message="行情更新完成，正在重算全市场信号分数")

            def screen_progress(done: int, total: int, message: str) -> None:
                # 选股阶段占进度 70~99%
                percent = 70 + int(done / total * 29) if total else 99
                task_state.update(progress=percent, message=message, phase="screening")

            summary["recompute"] = screening_service.recompute_all(progress_cb=screen_progress)

        task_state.finish(summary)
        return {"accepted": True, **summary}
    except Exception as exc:  # noqa: BLE001 - 后台任务必须兜住所有异常
        task_state.fail(str(exc))
        print(f"[tasks] 刷新任务失败: {exc}")
        return {"accepted": False, "message": str(exc)}

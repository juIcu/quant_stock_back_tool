"""APScheduler 定时任务。

定时任务只在 FastAPI 服务运行时存在：
- 服务启动时创建 BackgroundScheduler；
- 服务停止时 shutdown；
- 服务没启动 / 已关闭 → 不会自动爬数据（符合需求约束）。

触发规则：每周一至周五 15:30（Asia/Shanghai），并额外做一次交易日校验，
避免节假日空跑（akshare 交易日历不可用时退化为"工作日"判断）。
"""
from __future__ import annotations

from typing import Any, Dict, Optional

from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger

from ..config import settings
from .crawler import AkShareCrawler
from .tasks import run_refresh_pipeline

_scheduler: Optional[BackgroundScheduler] = None
JOB_ID = "daily_market_update"


def _daily_job() -> None:
    """交易日收盘后的定时任务。"""
    try:
        crawler = AkShareCrawler()
        if not crawler.is_trade_day():
            print("[scheduler] 今天不是交易日，跳过定时更新")
            return
        print("[scheduler] 开始执行收盘后增量更新")
        run_refresh_pipeline(trigger="scheduler")
    except Exception as exc:  # noqa: BLE001 - 定时任务异常不能把调度器打挂
        print(f"[scheduler] 定时任务执行失败: {exc}")


def start_scheduler() -> None:
    global _scheduler
    if _scheduler is not None:
        return
    if not settings.get("scheduler.enabled", True):
        print("[scheduler] 配置已关闭定时任务")
        return

    hour = int(settings.get("scheduler.hour", 15))
    minute = int(settings.get("scheduler.minute", 30))
    timezone = settings.get("scheduler.timezone", "Asia/Shanghai")

    _scheduler = BackgroundScheduler(timezone=timezone)
    trigger = CronTrigger(day_of_week="mon-fri", hour=hour, minute=minute, timezone=timezone)
    _scheduler.add_job(
        _daily_job,
        trigger=trigger,
        id=JOB_ID,
        name="交易日收盘后增量更新行情 + 重算选股信号",
        max_instances=1,
        coalesce=True,
        misfire_grace_time=int(settings.get("scheduler.misfire_grace_time", 3600)),
    )
    _scheduler.start()
    print(f"[scheduler] 已启动：每个交易日 {hour:02d}:{minute:02d} ({timezone}) 执行增量更新")


def shutdown_scheduler() -> None:
    global _scheduler
    if _scheduler is not None:
        try:
            _scheduler.shutdown(wait=False)
            print("[scheduler] 已停止")
        except Exception as exc:  # noqa: BLE001
            print(f"[scheduler] 停止失败: {exc}")
        _scheduler = None


def scheduler_status() -> Dict[str, Any]:
    """给 /api/data/task-status 用的调度器状态。"""
    if _scheduler is None:
        return {
            "running": False,
            "jobs": [],
            "config": {
                "enabled": settings.get("scheduler.enabled", True),
                "hour": settings.get("scheduler.hour", 15),
                "minute": settings.get("scheduler.minute", 30),
                "timezone": settings.get("scheduler.timezone", "Asia/Shanghai"),
            },
        }

    jobs = []
    for job in _scheduler.get_jobs():
        next_run = getattr(job, "next_run_time", None)
        jobs.append({
            "id": job.id,
            "name": job.name,
            "next_run_time": next_run.strftime("%Y-%m-%d %H:%M:%S") if next_run else None,
        })
    return {
        "running": _scheduler.running,
        "jobs": jobs,
        "config": {
            "hour": settings.get("scheduler.hour", 15),
            "minute": settings.get("scheduler.minute", 30),
            "timezone": settings.get("scheduler.timezone", "Asia/Shanghai"),
        },
    }

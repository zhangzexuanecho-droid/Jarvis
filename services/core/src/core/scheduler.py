"""Scheduled P1 digest delivery."""

from typing import Protocol, cast
from zoneinfo import ZoneInfo

from apscheduler.schedulers.asyncio import AsyncIOScheduler as _AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from core.service import CoreService

SGT = ZoneInfo("Asia/Singapore")
P1_FLUSH_HOURS = "8,11,14,17,20,23"


class Scheduler(Protocol):
    """Scheduler operations required by the core lifespan."""

    def add_job(self, func: object, trigger: object, **kwargs: object) -> object: ...

    def start(self) -> None: ...

    def shutdown(self, wait: bool = True) -> None: ...


def create_scheduler(service: CoreService) -> Scheduler:
    """Create the SGT scheduler for the required three-hour P1 digest windows."""

    scheduler = cast(Scheduler, _AsyncIOScheduler(timezone=SGT))
    scheduler.add_job(
        service.flush_p1_batch,
        CronTrigger(hour=P1_FLUSH_HOURS, minute=0, timezone=SGT),
        id="flush-p1-batch",
        replace_existing=True,
        coalesce=True,
        max_instances=1,
    )
    return scheduler

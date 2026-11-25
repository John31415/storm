from __future__ import annotations

from storm.application.interfaces.executor import Executor
from storm.domain.worker import WorkerInfo, WorkerStatus


class WorkerService:
    def __init__(self, executor: Executor) -> None:
        self._executor = executor

    def list(self, status: WorkerStatus | None = None) -> list[WorkerInfo]:
        workers = self._executor.list_workers()
        if status is not None:
            workers = [w for w in workers if w.status == status]
        return workers

from __future__ import annotations

from storm.application.interfaces.worker_directory import WorkerDirectory
from storm.domain.worker import WorkerInfo, WorkerStatus


class WorkerService:
    def __init__(self, directory: WorkerDirectory) -> None:
        self._directory = directory

    def list(self, status: WorkerStatus | None = None) -> list[WorkerInfo]:
        workers = self._directory.list_workers()
        if status is not None:
            workers = [w for w in workers if w.status == status]
        return workers

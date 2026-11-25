from __future__ import annotations

from dataclasses import dataclass
from enum import Enum


class WorkerStatus(str, Enum):
    ALIVE = "ALIVE"
    DEAD = "DEAD"


@dataclass(frozen=True)
class WorkerInfo:
    hostname: str
    status: WorkerStatus
    cpus_total: float

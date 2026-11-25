from pydantic import BaseModel

from storm.domain.worker import WorkerInfo


class WorkerResponse(BaseModel):
    hostname: str
    status: str
    cpus_total: float

    @classmethod
    def from_entity(cls, worker: WorkerInfo) -> "WorkerResponse":
        return cls(
            hostname=worker.hostname,
            status=worker.status.value,
            cpus_total=worker.cpus_total,
        )

from fastapi import APIRouter, Depends, Request

from storm.api.schemas.workers import WorkerResponse
from storm.application.services.worker_service import WorkerService
from storm.domain.worker import WorkerStatus

router = APIRouter(prefix="/workers", tags=["workers"])


def get_worker_service(request: Request) -> WorkerService:
    return request.app.state.worker_service


@router.get("", response_model=list[WorkerResponse])
def list_workers(
    status: WorkerStatus | None = None,
    service: WorkerService = Depends(get_worker_service),
):
    return [WorkerResponse.from_entity(w) for w in service.list(status)]

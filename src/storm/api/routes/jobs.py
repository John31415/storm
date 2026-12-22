from fastapi import APIRouter, Depends, Header, Request

from storm.api.schemas.jobs import JobCreate, JobResponse
from storm.application.services.job_service import JobService

router = APIRouter(prefix="/jobs", tags=["jobs"])


def get_job_service(request: Request) -> JobService:
    return request.app.state.job_service


@router.post("", status_code=201, response_model=JobResponse)
def create_job(
    body: JobCreate,
    service: JobService = Depends(get_job_service),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    job = service.create_job(
        body.dataset_id, body.algorithm, body.target, body.params, idempotency_key
    )
    return JobResponse.from_entity(job)


@router.get("", response_model=list[JobResponse])
def list_jobs(service: JobService = Depends(get_job_service)):
    return [JobResponse.from_entity(j) for j in service.list_jobs()]


@router.get("/{job_id}", response_model=JobResponse)
def get_job(job_id: str, service: JobService = Depends(get_job_service)):
    return JobResponse.from_entity(service.get_job(job_id))

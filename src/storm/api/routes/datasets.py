from fastapi import APIRouter, Depends, Request

from storm.api.schemas.datasets import DatasetCreate, DatasetResponse
from storm.application.services.dataset_service import DatasetService

router = APIRouter(prefix="/datasets", tags=["datasets"])


def get_dataset_service(request: Request) -> DatasetService:
    return request.app.state.dataset_service


@router.post("", status_code=201, response_model=DatasetResponse)
def register_dataset(
    body: DatasetCreate, service: DatasetService = Depends(get_dataset_service)
):
    return DatasetResponse.from_entity(service.register(body.name, body.path))


@router.get("", response_model=list[DatasetResponse])
def list_datasets(service: DatasetService = Depends(get_dataset_service)):
    return [DatasetResponse.from_entity(d) for d in service.list()]


@router.get("/{dataset_id}", response_model=DatasetResponse)
def get_dataset(
    dataset_id: str, service: DatasetService = Depends(get_dataset_service)
):
    return DatasetResponse.from_entity(service.get(dataset_id))

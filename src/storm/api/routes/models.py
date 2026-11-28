from fastapi import APIRouter, Depends, Request

from storm.api.schemas.models import ModelResponse
from storm.application.services.model_service import ModelService
from storm.application.services.deployment_service import DeploymentService

router = APIRouter(prefix="/models", tags=["models"])


def get_model_service(request: Request) -> ModelService:
    return request.app.state.model_service


def get_deployment_service(request: Request) -> DeploymentService:
    return request.app.state.deployment_service


@router.get("", response_model=list[ModelResponse])
def list_models(
    name: str | None = None, service: ModelService = Depends(get_model_service)
):
    return [ModelResponse.from_view(view) for view in service.list(name)]


@router.get("/{model_id}", response_model=ModelResponse)
def get_model(model_id: str, service: ModelService = Depends(get_model_service)):
    return ModelResponse.from_view(service.get(model_id))


@router.post("/{model_id}/deploy", response_model=ModelResponse)
def deploy_model(
    model_id: str,
    deployments: DeploymentService = Depends(get_deployment_service),
    models: ModelService = Depends(get_model_service),
):
    return ModelResponse.from_view(models.describe(deployments.deploy(model_id)))

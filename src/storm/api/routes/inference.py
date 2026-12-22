from fastapi import APIRouter, Depends, Request, Response

from storm.api.schemas.inference import InferenceRequest, InferenceResponse
from storm.application.services.inference_service import InferenceService

from storm.api.schemas.inference import InferenceStatsResponse
from storm.application.services.inference_stats_service import InferenceStatsService

router = APIRouter(prefix="/inference", tags=["inference"])


def get_inference_service(request: Request) -> InferenceService:
    return request.app.state.inference_service


def get_stats_service(request: Request) -> InferenceStatsService:
    return request.app.state.inference_stats_service


@router.get(
    "/stats", response_model=InferenceStatsResponse, response_model_by_alias=True
)
def inference_stats(
    response: Response, service: InferenceStatsService = Depends(get_stats_service)
):
    body, missing = service.stats_with_missing()
    if missing:  # cabecera aditiva: el cuerpo conserva el formato v1
        response.headers["X-Storm-Stats-Missing"] = ",".join(missing)
    return body


@router.post("/{model_id}", response_model=InferenceResponse)
def predict(
    model_id: str,
    body: InferenceRequest,
    service: InferenceService = Depends(get_inference_service),
):
    return service.predict(model_id, body.features)

from fastapi import APIRouter, Depends, Request

from storm.api.schemas.inference import InferenceRequest, InferenceResponse
from storm.application.services.inference_service import InferenceService

router = APIRouter(prefix="/inference", tags=["inference"])


def get_inference_service(request: Request) -> InferenceService:
    return request.app.state.inference_service


@router.post("/{model_id}", response_model=InferenceResponse)
def predict(
    model_id: str,
    body: InferenceRequest,
    service: InferenceService = Depends(get_inference_service),
):
    return service.predict(model_id, body.features)

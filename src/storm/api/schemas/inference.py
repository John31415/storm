from pydantic import BaseModel


class InferenceRequest(BaseModel):
    features: dict[str, float]


class InferenceResponse(BaseModel):
    model_id: str
    prediction: float

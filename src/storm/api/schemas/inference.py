from pydantic import BaseModel, ConfigDict, Field


class InferenceRequest(BaseModel):
    features: dict[str, float | str]


class InferenceResponse(BaseModel):
    model_id: str
    prediction: float | int | str


class StatsSummary(BaseModel):
    total: int
    errors: int
    avg_latency_ms: float | None
    p95_latency_ms: float | None


class ModelStats(StatsSummary):
    model_id: str


class InferenceStatsResponse(BaseModel):
    global_: StatsSummary = Field(alias="global")
    by_model: list[ModelStats]

    model_config = ConfigDict(populate_by_name=True)

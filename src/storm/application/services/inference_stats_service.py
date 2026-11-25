from __future__ import annotations

import math
from typing import Any

from storm.application.interfaces.inference_log_repository import (
    InferenceLogRepository,
)
from storm.domain.inference_log import InferenceLog


def _summary(logs: list[InferenceLog]) -> dict[str, Any]:
    if not logs:
        return {"total": 0, "errors": 0, "avg_latency_ms": None, "p95_latency_ms": None}
    latencies = sorted(log.latency_ms for log in logs)
    rank = math.ceil(0.95 * len(latencies))  # rango más cercano, 1-indexado
    return {
        "total": len(logs),
        "errors": sum(1 for log in logs if not log.success),
        "avg_latency_ms": sum(latencies) / len(latencies),
        "p95_latency_ms": latencies[rank - 1],
    }


class InferenceStatsService:
    def __init__(self, logs: InferenceLogRepository) -> None:
        self._logs = logs

    def stats(self) -> dict[str, Any]:
        # Límite de Fase 1: lee todos los logs; no escala a millones.
        logs = self._logs.list()
        by_model: dict[str, list[InferenceLog]] = {}
        for log in logs:
            by_model.setdefault(log.model_id, []).append(log)
        return {
            "global": _summary(logs),
            "by_model": [
                {"model_id": model_id, **_summary(items)}
                for model_id, items in sorted(by_model.items())
            ],
        }

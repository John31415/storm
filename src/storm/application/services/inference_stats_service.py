from __future__ import annotations

import math
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any

from storm.application.interfaces.inference_log_repository import (
    InferenceLogRepository,
)
from storm.domain.inference_log import InferenceLog


@dataclass(frozen=True)
class Sample:
    """Una fila mínima de log de inferencia: lo único que `_summary` necesita.

    Un p95 NO se puede componer a partir de p95 por nodo, así que los nodos intercambian filas.
    """

    model_id: str
    latency_ms: float
    success: bool


class PeerSampleSource(ABC):
    @abstractmethod
    def fetch(self) -> tuple[list[Sample], list[str]]:
        """Filas locales de los demás nodos y los `node_id` que no respondieron."""


def _summary(logs: list[Any]) -> dict[str, Any]:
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
    """Estadísticas de inferencia. Con `peers`, agrega los logs de todos los nodos.

    Consistencia eventual declarada: un nodo caído no aporta sus filas (se informa en
    `missing`) y vuelven a contar cuando regresa (su SQLite está en su volumen). Con un solo
    nodo el resultado es idéntico al de la v1.
    """

    def __init__(
        self, logs: InferenceLogRepository, peers: PeerSampleSource | None = None
    ) -> None:
        self._logs = logs
        self._peers = peers

    def local_samples(self) -> list[Sample]:
        # Límite de Fase 1: lee todos los logs; no escala a millones.
        return [Sample(l.model_id, l.latency_ms, l.success) for l in self._logs.list()]

    def stats(self) -> dict[str, Any]:
        return self.stats_with_missing()[0]

    def stats_with_missing(self) -> tuple[dict[str, Any], list[str]]:
        samples = self.local_samples()
        missing: list[str] = []
        if self._peers is not None:
            remote, missing = self._peers.fetch()
            samples = samples + remote
        by_model: dict[str, list[Sample]] = {}
        for sample in samples:
            by_model.setdefault(sample.model_id, []).append(sample)
        body = {
            "global": _summary(samples),
            "by_model": [
                {"model_id": model_id, **_summary(items)}
                for model_id, items in sorted(by_model.items())
            ],
        }
        return body, sorted(missing)

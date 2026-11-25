from __future__ import annotations

import logging
import time
from typing import Any

from storm.application.interfaces.inference_log_repository import (
    InferenceLogRepository,
)
from storm.application.services.deployment_service import DeploymentService
from storm.domain.inference_log import InferenceLog

_logger = logging.getLogger(__name__)


class InvalidFeatures(ValueError):
    """Faltan features, sobran, o no son válidas."""


class InferenceFailed(Exception):
    """La predicción falló."""


class InferenceService:
    def __init__(
        self, deployments: DeploymentService, logs: InferenceLogRepository
    ) -> None:
        self._deployments = deployments
        self._logs = logs

    def predict(
        self, model_id: str, features: dict[str, float | str]
    ) -> dict[str, Any]:
        # ModelNotFound / ModelNotDeployed salen aquí y NO se registran.
        started = time.perf_counter()
        model, loaded = self._deployments.get_loaded(model_id)
        try:
            expected = set(loaded.features)
            given = set(features)
            if given != expected:
                missing = sorted(expected - given)
                extra = sorted(given - expected)
                raise InvalidFeatures(f"faltan: {missing}; sobran: {extra}")
            for name, value in features.items():
                is_text = isinstance(value, str)
                if loaded.numeric and is_text:
                    raise InvalidFeatures(f"'{name}' debe ser numérica")
                if not loaded.numeric and not is_text:
                    raise InvalidFeatures(f"'{name}' debe ser texto")
            try:
                prediction = loaded.predict(features)
            except Exception as error:
                raise InferenceFailed(str(error)) from error
            if isinstance(prediction, float) and prediction != prediction:  # NaN
                raise InferenceFailed("la predicción no es un número")
        except (InvalidFeatures, InferenceFailed):
            self._record(model.id, started, success=False)
            raise
        self._record(model.id, started, success=True)
        return {"model_id": model.id, "prediction": prediction}

    def _record(self, model_id: str, started: float, success: bool) -> None:
        latency_ms = (time.perf_counter() - started) * 1000
        try:
            self._logs.add(
                InferenceLog(model_id=model_id, latency_ms=latency_ms, success=success)
            )
        except Exception:
            # Límite de Fase 1: un fallo del log no tumba la inferencia.
            _logger.exception("No se pudo registrar el log de inferencia")

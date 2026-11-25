from __future__ import annotations

from abc import ABC, abstractmethod

from storm.domain.inference_log import InferenceLog


class InferenceLogRepository(ABC):
    @abstractmethod
    def add(self, log: InferenceLog) -> None: ...

    @abstractmethod
    def list(self) -> list[InferenceLog]:
        """Todos los registros, del más antiguo al más reciente."""

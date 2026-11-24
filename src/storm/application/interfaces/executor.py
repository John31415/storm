from abc import ABC, abstractmethod
from typing import Any, Callable


class Executor(ABC):
    """Abstracción del mecanismo de ejecución distribuida."""

    @abstractmethod
    def connect(self) -> None:
        """Establece la conexión con el sistema de ejecución."""
        pass

    @abstractmethod
    def submit(
        self,
        function: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Envía una tarea para su ejecución."""
        pass

    @abstractmethod
    def get_result(self, task_ref: Any) -> Any:
        """Obtiene el resultado de una tarea."""
        pass

    @abstractmethod
    def disconnect(self) -> None:
        """Cierra la conexión con el sistema de ejecución."""
        pass

from abc import ABC, abstractmethod
from enum import Enum
from typing import Any
from storm.domain.worker import WorkerInfo


class ExecutionStatus(str, Enum):
    """Estado de una ejecución desde el punto de vista del executor.

    PENDING no existe aquí: es un estado del dominio (Job) que vive en la BD
    antes de enviar la tarea.
    """

    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"


class UnknownExecution(KeyError):
    """El execution_id no corresponde a ninguna ejecución conocida."""


class ExecutionNotFinished(Exception):
    """Se pidió el resultado de una ejecución que sigue en curso."""


class ExecutionFailed(Exception):
    """La ejecución terminó con error. El mensaje describe la causa."""


class Executor(ABC):
    """Abstracción del mecanismo de ejecución distribuida.

    Contrato independiente de Ray: recibe un nombre de tarea y un payload
    serializable en JSON, y devuelve un identificador de ejecución propio.
    """

    @abstractmethod
    def connect(self) -> None:
        """Establece la conexión con el sistema de ejecución."""

    @abstractmethod
    def submit(self, task_name: str, payload: dict[str, Any]) -> str:
        """Envía una tarea y devuelve un execution_id. No bloquea."""

    @abstractmethod
    def get_status(self, execution_id: str) -> ExecutionStatus:
        """Consulta el estado de una ejecución. No bloquea."""

    @abstractmethod
    def get_result(self, execution_id: str) -> dict[str, Any]:
        """Devuelve los metadatos de una ejecución exitosa.

        Lanza ExecutionNotFinished si sigue en curso y ExecutionFailed si falló.
        """

    @abstractmethod
    def list_workers(self) -> list[WorkerInfo]:
        """Workers conocidos (vivos y caídos), sin el nodo coordinador."""

    @abstractmethod
    def disconnect(self) -> None:
        """Cierra la conexión con el sistema de ejecución."""

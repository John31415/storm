from abc import ABC, abstractmethod

from storm.domain.worker import WorkerInfo


class WorkerDirectory(ABC):
    """Vista de los workers del clúster (sustituye a Executor.list_workers).

    La fuente real es la membresía de `meta`; la API solo la consulta.
    """

    @abstractmethod
    def list_workers(self) -> list[WorkerInfo]:
        """Workers conocidos (vivos y caídos aún no retirados)."""

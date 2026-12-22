from abc import ABC, abstractmethod

from storm.domain.job import Job, JobStatus


class JobAlreadyExists(Exception):
    """Ya existe un job con ese id."""


class JobRepository(ABC):
    @abstractmethod
    def add(self, job: Job) -> Job | None:
        """Persiste un job nuevo. Lanza JobAlreadyExists si el id ya existe.

        Devuelve el job tal como quedó guardado si la fuente de verdad lo modifica
        (p. ej. `created_at` lo fija `meta`); None si es el mismo objeto."""

    @abstractmethod
    def get(self, job_id: str) -> Job | None: ...

    @abstractmethod
    def list(self) -> list[Job]:
        """Devuelve todos los jobs, del más antiguo al más reciente."""

    @abstractmethod
    def update_if_status(self, job: Job, expected_status: JobStatus) -> bool:
        """Compare-and-set: guarda `job` solo si el estado actual en BD es
        `expected_status`. Devuelve False si el job no existe o si otro
        componente ya cambió su estado."""

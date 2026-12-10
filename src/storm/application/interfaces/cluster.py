from __future__ import annotations

from dataclasses import dataclass

from storm.application.interfaces.artifact_store import ArtifactStore
from storm.application.interfaces.dataset_repository import DatasetRepository
from storm.application.interfaces.job_repository import JobRepository
from storm.application.interfaces.model_repository import ModelRepository
from storm.application.interfaces.worker_directory import WorkerDirectory


class ClusterUnavailable(Exception):
    """El clúster no pudo aceptar la operación (sin líder, sin quórum, red).

    Una operación que lanza esto NO tuvo efecto: el cliente puede reintentarla.
    """


@dataclass(frozen=True)
class ClusterPorts:
    """Todo lo que la API necesita del clúster, detrás de interfaces.

    Hoy lo implementa FakeCluster (en memoria); en el Bloque 5, clientes HTTP
    de `meta` y `store`. Es el único punto de composición que cambia.
    """

    datasets: DatasetRepository
    jobs: JobRepository
    models: ModelRepository
    artifacts: ArtifactStore
    workers: WorkerDirectory

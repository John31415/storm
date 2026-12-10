"""Backends contra los que corren los tests de contrato de repositorios.

Un mismo test se ejecuta contra SQLite (la referencia de la Fase 1) y contra
FakeCluster (la semántica que `meta` debe reproducir). Si una prueba pasa en
uno y falla en el otro, el FakeCluster (o el contrato) está mal.
"""

from types import SimpleNamespace

BACKENDS = ["sqlite", "fake"]


def make_backend(kind: str) -> SimpleNamespace:
    if kind == "fake":
        from storm.infrastructure.cluster.fake_cluster import FakeCluster

        cluster = FakeCluster()
        return SimpleNamespace(
            jobs=cluster.jobs, models=cluster.models, datasets=cluster.datasets
        )
    from storm.infrastructure.storage.database import (
        create_session_factory,
        create_sqlite_engine,
    )
    from storm.infrastructure.storage.sqlite_dataset_repository import (
        SqliteDatasetRepository,
    )
    from storm.infrastructure.storage.sqlite_job_repository import SqliteJobRepository
    from storm.infrastructure.storage.sqlite_model_repository import (
        SqliteModelRepository,
    )

    factory = create_session_factory(create_sqlite_engine("sqlite://"))
    return SimpleNamespace(
        jobs=SqliteJobRepository(factory),
        models=SqliteModelRepository(factory),
        datasets=SqliteDatasetRepository(factory),
    )

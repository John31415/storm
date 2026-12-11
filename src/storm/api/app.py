import os

from fastapi import FastAPI

from storm.api.errors import register_error_handlers
from storm.api.routes import datasets as datasets_routes
from storm.api.routes import inference as inference_routes
from storm.api.routes import jobs as jobs_routes
from storm.api.routes import models as models_routes
from storm.api.routes import workers as workers_routes
from storm.api.settings import Settings
from storm.application.interfaces.cluster import ClusterPorts
from storm.application.services.dataset_service import DatasetService
from storm.application.services.deployment_service import DeploymentService
from storm.application.services.inference_service import InferenceService
from storm.application.services.inference_stats_service import InferenceStatsService
from storm.application.services.job_service import JobService
from storm.application.services.model_service import ModelService
from storm.application.services.worker_service import WorkerService
from storm.infrastructure.storage.database import (
    create_session_factory,
    create_sqlite_engine,
)
from storm.infrastructure.storage.sqlite_inference_log_repository import (
    SqliteInferenceLogRepository,
)
from storm.serving.joblib_loader import JoblibModelLoader


def create_app(
    settings: Settings | None = None, cluster: ClusterPorts | None = None
) -> FastAPI:
    """Raíz de composición: único sitio que conoce las implementaciones concretas.

    El estado distribuido (datasets, jobs, modelos, artefactos, workers) llega
    por `cluster`. Los tests inyectan `FakeCluster().ports()`; el Bloque 5
    construirá aquí los clientes HTTP de `meta` y `store` a partir de `settings`.
    Los logs de inferencia siguen siendo locales a cada nodo (SQLite).
    """
    settings = settings or Settings.from_env()
    if cluster is None:
        raise RuntimeError(
            "No hay clúster configurado: el cliente HTTP de meta llega en el "
            "Bloque 5. Inyecta un ClusterPorts (p. ej. FakeCluster().ports())."
        )

    session_factory = create_session_factory(
        create_sqlite_engine(settings.database_url)
    )
    datasets = DatasetService(cluster.datasets, settings.datasets_root)

    app = FastAPI(title="STORM")
    node_id = os.environ.get("STORM_NODE_ID", "")

    # Sondeo de vida del proceso (lo usa `storm-nodeinit healthcheck`). No forma parte
    # del contrato v1: queda fuera del OpenAPI. Solo prueba que el proceso atiende HTTP.
    @app.get("/healthz", include_in_schema=False)
    def healthz() -> dict[str, str]:
        return {"status": "ok", "component": "api", "node_id": node_id}

    app.state.dataset_service = datasets
    app.state.model_service = ModelService(cluster.models, cluster.jobs)
    app.state.job_service = JobService(cluster.jobs, datasets)
    deployment_service = DeploymentService(
        cluster.models, JoblibModelLoader(cluster.artifacts)
    )
    app.state.deployment_service = deployment_service
    inference_logs = SqliteInferenceLogRepository(session_factory)
    app.state.inference_service = InferenceService(deployment_service, inference_logs)
    app.state.inference_stats_service = InferenceStatsService(inference_logs)
    app.state.worker_service = WorkerService(cluster.workers)
    register_error_handlers(app)
    app.include_router(datasets_routes.router)
    app.include_router(jobs_routes.router)
    app.include_router(models_routes.router)
    app.include_router(inference_routes.router)
    app.include_router(workers_routes.router)
    return app

import os

from fastapi import FastAPI

from storm.api.errors import register_error_handlers
from storm.api.routes import datasets as datasets_routes
from storm.api.routes import internal as internal_routes
from storm.api.routes import inference as inference_routes
from storm.api.routes import jobs as jobs_routes
from storm.api.routes import models as models_routes
from storm.api.routes import workers as workers_routes
from storm.api.settings import Settings
from storm.serving.warmup import start_preload
from storm.application.interfaces.cluster import ClusterPorts
from storm.application.services.dataset_service import DatasetService
from storm.application.services.deployment_service import DeploymentService
from storm.application.services.inference_service import InferenceService
from storm.application.services.inference_stats_service import InferenceStatsService
from storm.application.services.job_service import JobService
from storm.application.services.model_service import ModelService
from storm.application.services.worker_service import WorkerService
from storm.infrastructure.cluster.meta_client import parse_peers
from storm.infrastructure.cluster.peer_stats import HttpPeerSamples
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
    por `cluster`. Los tests inyectan `FakeCluster().ports()`; en producción
    `create_node_app` lo construye con `build_cluster(settings)` (clientes HTTP).
    Los logs de inferencia siguen siendo locales a cada nodo (SQLite).
    """
    settings = settings or Settings.from_env()
    if cluster is None:
        raise RuntimeError(
            "No hay clúster configurado: inyecta un ClusterPorts "
            "(build_cluster(settings) en producción, FakeCluster().ports() en tests)."
        )

    session_factory = create_session_factory(
        create_sqlite_engine(settings.database_url)
    )
    datasets = DatasetService(
        cluster.datasets,
        settings.datasets_source or settings.datasets_root,
        cluster.dataset_blobs,
    )

    app = FastAPI(title="STORM")
    node_id = settings.node_id or os.environ.get("STORM_NODE_ID", "")

    # Sondeo de vida del proceso (lo usa `storm-nodeinit healthcheck`). No forma parte
    # del contrato v1: queda fuera del OpenAPI. Solo prueba que el proceso atiende HTTP.
    @app.get("/healthz", include_in_schema=False)
    def healthz() -> dict[str, str]:
        return {"status": "ok", "component": "api", "node_id": node_id}

    app.state.dataset_service = datasets
    app.state.model_service = ModelService(cluster.models, cluster.jobs)
    app.state.job_service = JobService(cluster.jobs, datasets)
    deployment_service = DeploymentService(
        cluster.models,
        JoblibModelLoader(cluster.artifacts),
        active_ttl_s=settings.active_ttl_ms / 1000,
        stale_max_s=settings.active_stale_max_ms / 1000,
    )
    app.state.deployment_service = deployment_service
    inference_logs = SqliteInferenceLogRepository(session_factory)
    app.state.inference_service = InferenceService(deployment_service, inference_logs)
    peers = None
    if settings.api_peers and settings.token_node:
        others = [p for p in parse_peers(settings.api_peers, node_id) if p.node_id != node_id]
        peers = HttpPeerSamples(
            others, settings.token_node, settings.stats_peer_timeout_ms / 1000
        )
    app.state.token_node = settings.token_node
    app.state.preload_thread = start_preload() if settings.preload_ml else None
    app.state.node_id = node_id
    app.state.inference_stats_service = InferenceStatsService(inference_logs, peers)
    app.state.worker_service = WorkerService(cluster.workers)
    register_error_handlers(app)
    app.include_router(datasets_routes.router)
    app.include_router(jobs_routes.router)
    app.include_router(models_routes.router)
    app.include_router(inference_routes.router)
    app.include_router(workers_routes.router)
    app.include_router(internal_routes.router)
    return app

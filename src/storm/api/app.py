from contextlib import asynccontextmanager

from fastapi import FastAPI

from storm.api.errors import register_error_handlers
from storm.api.routes import datasets as datasets_routes
from storm.api.routes import jobs as jobs_routes
from storm.api.settings import Settings
from storm.api.routes import models as models_routes
from storm.application.services.model_service import ModelService
from storm.application.interfaces.executor import Executor
from storm.application.services.dataset_service import DatasetService
from storm.application.services.job_service import JobService
from storm.infrastructure.storage.database import (
    create_session_factory,
    create_sqlite_engine,
)
from storm.infrastructure.storage.sqlite_dataset_repository import (
    SqliteDatasetRepository,
)
from storm.infrastructure.storage.sqlite_job_repository import SqliteJobRepository
from storm.infrastructure.storage.sqlite_model_repository import SqliteModelRepository
from storm.application.services.deployment_service import DeploymentService
from storm.infrastructure.storage.filesystem_artifact_store import (
    FilesystemArtifactStore,
)
from storm.serving.joblib_loader import JoblibModelLoader
from storm.api.routes import inference as inference_routes
from storm.application.services.inference_service import InferenceService
from storm.infrastructure.storage.sqlite_inference_log_repository import (
    SqliteInferenceLogRepository,
)
from storm.application.services.inference_stats_service import InferenceStatsService
from storm.api.routes import workers as workers_routes
from storm.application.services.worker_service import WorkerService


def create_app(
    settings: Settings | None = None, executor: Executor | None = None
) -> FastAPI:
    """Raíz de composición: único sitio que conoce las implementaciones concretas.

    Si no se inyecta un executor, se crea un RayExecutor y se conecta en el lifespan.
    """
    settings = settings or Settings.from_env()

    if executor is None:
        # Import diferido: los tests con executor inyectado no cargan Ray.
        from storm.infrastructure.execution.ray_executor import RayExecutor

        executor = RayExecutor(settings.ray_address, settings.ray_dashboard_address)
        owns_executor = True
    else:
        owns_executor = False

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if owns_executor:
            executor.connect()
        try:
            yield
        finally:
            if owns_executor:
                executor.disconnect()

    session_factory = create_session_factory(
        create_sqlite_engine(settings.database_url)
    )
    datasets = DatasetService(
        SqliteDatasetRepository(session_factory), settings.datasets_root
    )

    app = FastAPI(title="STORM", lifespan=lifespan)
    app.state.dataset_service = datasets
    model_repo = SqliteModelRepository(session_factory)
    job_repo = SqliteJobRepository(session_factory)
    app.state.model_service = ModelService(model_repo, job_repo)
    app.state.job_service = JobService(job_repo, model_repo, datasets, executor)
    deployment_service = DeploymentService(
        model_repo,
        JoblibModelLoader(FilesystemArtifactStore(settings.artifacts_root)),
    )
    app.state.deployment_service = deployment_service
    inference_logs = SqliteInferenceLogRepository(session_factory)
    app.state.inference_service = InferenceService(deployment_service, inference_logs)
    app.state.inference_stats_service = InferenceStatsService(inference_logs)
    app.state.worker_service = WorkerService(executor)
    register_error_handlers(app)
    app.include_router(datasets_routes.router)
    app.include_router(jobs_routes.router)
    app.include_router(models_routes.router)
    app.include_router(inference_routes.router)
    app.include_router(workers_routes.router)
    return app

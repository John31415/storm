from fastapi import FastAPI

from storm.api.errors import register_error_handlers
from storm.api.routes import datasets
from storm.api.settings import Settings
from storm.application.services.dataset_service import DatasetService
from storm.infrastructure.storage.database import (
    create_session_factory,
    create_sqlite_engine,
)
from storm.infrastructure.storage.sqlite_dataset_repository import (
    SqliteDatasetRepository,
)


def create_app(settings: Settings | None = None) -> FastAPI:
    """Raíz de composición: único sitio que conoce las implementaciones concretas."""
    settings = settings or Settings.from_env()

    engine = create_sqlite_engine(settings.database_url)
    session_factory = create_session_factory(engine)

    app = FastAPI(title="STORM")
    app.state.dataset_service = DatasetService(
        SqliteDatasetRepository(session_factory), settings.datasets_root
    )
    register_error_handlers(app)
    app.include_router(datasets.router)
    return app

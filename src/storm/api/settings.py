import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = "sqlite:///storm.db"  # solo logs de inferencia (local por nodo)
    datasets_root: str = "datasets"
    artifacts_root: str = "artifacts"
    # Bloque 5: endpoints de `meta` (lista separada por comas) y token de rol client.
    meta_endpoints: tuple[str, ...] = ()
    token_client: str | None = None

    @classmethod
    def from_env(cls) -> "Settings":
        endpoints = os.environ.get("STORM_META_ENDPOINTS", "")
        return cls(
            database_url=os.environ.get("STORM_DATABASE_URL", cls.database_url),
            datasets_root=os.environ.get("STORM_DATASETS_ROOT", cls.datasets_root),
            artifacts_root=os.environ.get("STORM_ARTIFACTS_ROOT", cls.artifacts_root),
            meta_endpoints=tuple(e.strip() for e in endpoints.split(",") if e.strip()),
            token_client=os.environ.get("STORM_TOKEN_CLIENT") or None,
        )

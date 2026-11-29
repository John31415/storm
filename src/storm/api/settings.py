import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = "sqlite:///storm.db"
    datasets_root: str = "datasets"
    ray_address: str | None = None  # None = Ray local
    artifacts_root: str = "artifacts"
    ray_dashboard_address: str | None = None

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=os.environ.get("STORM_DATABASE_URL", cls.database_url),
            datasets_root=os.environ.get("STORM_DATASETS_ROOT", cls.datasets_root),
            ray_address=os.environ.get("STORM_RAY_ADDRESS") or None,
            artifacts_root=os.environ.get("STORM_ARTIFACTS_ROOT", cls.artifacts_root),
            ray_dashboard_address=os.environ.get("STORM_RAY_DASHBOARD_ADDRESS") or None,
        )

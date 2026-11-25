import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_url: str = "sqlite:///storm.db"
    datasets_root: str = "datasets"

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            database_url=os.environ.get("STORM_DATABASE_URL", cls.database_url),
            datasets_root=os.environ.get("STORM_DATASETS_ROOT", cls.datasets_root),
        )

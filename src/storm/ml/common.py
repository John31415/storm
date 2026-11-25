from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class TrainingResult:
    bundle: dict[str, Any]  # lo que se persiste: {"model", "features", "target", ...}
    metrics: dict[str, Any]  # solo tipos nativos de Python (JSON-serializable)

import os
import tempfile
from pathlib import Path
from typing import Any

import joblib
import pandas as pd

from storm.infrastructure.execution.task_registry import register_task
from storm.infrastructure.storage.filesystem_artifact_store import (
    FilesystemArtifactStore,
)
from storm.ml.linear_regression import train_linear_regression

import socket

from storm.ml.tfidf_logreg import train_tfidf_logreg
from storm.ml.kmeans import train_kmeans
from storm.ml.mlp import train_mlp


def _datasets_root() -> Path:
    return Path(os.environ.get("STORM_DATASETS_ROOT", "datasets")).resolve()


def _artifacts_root() -> Path:
    return Path(os.environ.get("STORM_ARTIFACTS_ROOT", "artifacts"))


def _load_dataset(relative_path: str) -> pd.DataFrame:
    root = _datasets_root()
    path = (root / relative_path).resolve()
    if not path.is_relative_to(root):
        raise ValueError(f"Ruta fuera de la raíz de datasets: {relative_path}")
    if not path.is_file():
        raise FileNotFoundError(relative_path)
    if path.suffix.lower() == ".jsonl":
        return pd.read_json(path, lines=True)
    return pd.read_csv(path)


def _train_and_persist(payload: dict[str, Any], trainer) -> dict[str, Any]:
    """Carga, entrena, persiste el artefacto y devuelve solo metadatos."""
    df = _load_dataset(payload["dataset_path"])
    result = trainer(df, payload.get("target"), payload.get("params", {}))

    key = f"models/{payload['job_id']}/model.joblib"
    store = FilesystemArtifactStore(_artifacts_root())
    with tempfile.TemporaryDirectory() as tmp:
        local = Path(tmp) / "model.joblib"
        joblib.dump(result.bundle, local)
        store.save(key, local)

    metrics = {**result.metrics, "worker": socket.gethostname()}
    return {"artifact_key": key, "metrics": metrics}


@register_task("linear_regression")
def linear_regression_task(payload: dict[str, Any]) -> dict[str, Any]:
    return _train_and_persist(payload, train_linear_regression)


@register_task("tfidf_logreg")
def tfidf_logreg_task(payload: dict[str, Any]) -> dict[str, Any]:
    return _train_and_persist(payload, train_tfidf_logreg)


@register_task("kmeans")
def kmeans_task(payload: dict[str, Any]) -> dict[str, Any]:
    return _train_and_persist(payload, train_kmeans)


@register_task("mlp")
def mlp_task(payload: dict[str, Any]) -> dict[str, Any]:
    return _train_and_persist(payload, train_mlp)

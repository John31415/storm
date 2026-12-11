"""Entrenamiento puro, sin E/S de artefactos ni de red.

Es lo único que comparten el runner del worker (Fase 2) y las tareas de la
Fase 1: carga un dataset bajo una raíz y despacha al entrenador por nombre.
"""
from __future__ import annotations

from pathlib import Path
from typing import Any, Callable

import pandas as pd

from storm.ml.kmeans import train_kmeans
from storm.ml.linear_regression import train_linear_regression
from storm.ml.mlp import train_mlp
from storm.ml.tfidf_logreg import train_tfidf_logreg

# Lista cerrada: el nombre llega por la red, nunca se ejecuta código arbitrario.
TRAINERS: dict[str, Callable[[pd.DataFrame, str | None, dict[str, Any]], Any]] = {
    "linear_regression": train_linear_regression,
    "tfidf_logreg": train_tfidf_logreg,
    "kmeans": train_kmeans,
    "mlp": train_mlp,
}


def load_dataset(root: Path, relative_path: str) -> pd.DataFrame:
    """Carga un CSV/JSONL bajo `root`. Rechaza rutas que salgan de la raíz."""
    root = Path(root).resolve()
    path = (root / relative_path).resolve()
    if not path.is_relative_to(root):
        raise ValueError(f"Ruta fuera de la raíz de datasets: {relative_path}")
    if not path.is_file():
        raise FileNotFoundError(relative_path)
    if path.suffix.lower() == ".jsonl":
        return pd.read_json(path, lines=True)
    return pd.read_csv(path)

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import pandas as pd
from sklearn.linear_model import LinearRegression
from sklearn.metrics import mean_absolute_error, mean_squared_error, r2_score
from sklearn.model_selection import train_test_split

_ALLOWED_PARAMS = {"test_size", "random_state"}
_MIN_ROWS = 10


@dataclass(frozen=True)
class TrainingResult:
    bundle: dict[str, Any]  # {"model", "features", "target"}: lo que se persiste
    metrics: dict[str, Any]  # solo tipos nativos de Python (JSON-serializable)


def train_linear_regression(
    df: pd.DataFrame, target: str, params: dict[str, Any]
) -> TrainingResult:
    unknown = set(params) - _ALLOWED_PARAMS
    if unknown:
        raise ValueError(f"Parámetros no soportados: {sorted(unknown)}")
    test_size = float(params.get("test_size", 0.2))
    if not 0 < test_size < 1:
        raise ValueError("test_size debe estar entre 0 y 1")
    random_state = int(params.get("random_state", 42))

    if target not in df.columns:
        raise ValueError(f"La columna objetivo no existe: {target}")

    # Convertir a numérico; lo que no sea convertible queda como NaN.
    numeric = df.apply(pd.to_numeric, errors="coerce").dropna(axis=1, how="all")
    if target not in numeric.columns:
        raise ValueError(f"La columna objetivo no es numérica: {target}")
    features = [column for column in numeric.columns if column != target]
    if not features:
        raise ValueError("No hay columnas numéricas para usar como características")

    clean = numeric[features + [target]].dropna()
    if len(clean) < _MIN_ROWS:
        raise ValueError(f"Filas utilizables insuficientes: {len(clean)}")

    X_train, X_test, y_train, y_test = train_test_split(
        clean[features], clean[target], test_size=test_size, random_state=random_state
    )
    model = LinearRegression().fit(X_train, y_train)
    predictions = model.predict(X_test)

    metrics = {
        "r2": float(r2_score(y_test, predictions)),
        "rmse": float(mean_squared_error(y_test, predictions) ** 0.5),
        "mae": float(mean_absolute_error(y_test, predictions)),
        "n_train": int(len(X_train)),
        "n_test": int(len(X_test)),
        "rows_dropped": int(len(df) - len(clean)),
        "features": [str(column) for column in features],
    }
    bundle = {"model": model, "features": metrics["features"], "target": target}
    return TrainingResult(bundle=bundle, metrics=metrics)

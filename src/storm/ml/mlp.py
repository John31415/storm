from __future__ import annotations

from typing import Any

import pandas as pd
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from sklearn.neural_network import MLPClassifier
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import MinMaxScaler

from storm.ml.common import TrainingResult

_ALLOWED_PARAMS = {"test_size", "random_state", "hidden_layer_size", "max_iter"}
_MIN_ROWS = 20


def train_mlp(
    df: pd.DataFrame, target: str | None, params: dict[str, Any]
) -> TrainingResult:
    if not target:
        raise ValueError("mlp requiere columna objetivo (target)")
    unknown = set(params) - _ALLOWED_PARAMS
    if unknown:
        raise ValueError(f"Parámetros no soportados: {sorted(unknown)}")
    test_size = float(params.get("test_size", 0.2))
    if not 0 < test_size < 1:
        raise ValueError("test_size debe estar entre 0 y 1")
    random_state = int(params.get("random_state", 42))
    hidden = int(params.get("hidden_layer_size", 64))
    if not 1 <= hidden <= 1024:
        raise ValueError("hidden_layer_size debe estar entre 1 y 1024")
    max_iter = int(params.get("max_iter", 50))
    if max_iter < 1:
        raise ValueError("max_iter debe ser >= 1")

    if target not in df.columns:
        raise ValueError(f"La columna objetivo no existe: {target}")
    features = [c for c in df.columns if c != target]
    if not features:
        raise ValueError("No hay columnas de características")

    numeric = df.apply(pd.to_numeric, errors="coerce")
    clean = numeric.dropna()
    if len(clean) < _MIN_ROWS:
        raise ValueError(f"Filas utilizables insuficientes: {len(clean)}")
    y = clean[target].astype(int)
    if y.nunique() < 2:
        raise ValueError("Se necesitan al menos 2 clases")
    X = clean[features]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=test_size, random_state=random_state, stratify=y
    )
    model = Pipeline(
        [
            ("scale", MinMaxScaler()),
            (
                "mlp",
                MLPClassifier(
                    hidden_layer_sizes=(hidden,),
                    max_iter=max_iter,
                    random_state=random_state,
                ),
            ),
        ]
    )
    model.fit(X_train, y_train)
    predictions = model.predict(X_test)

    metrics = {
        "accuracy": float(accuracy_score(y_test, predictions)),
        "f1_macro": float(f1_score(y_test, predictions, average="macro")),
        "n_train": int(len(X_train)),
        "n_test": int(len(X_test)),
        "rows_dropped": int(len(df) - len(clean)),
        "n_classes": int(y.nunique()),
        "n_features": int(len(features)),
        "n_iter": int(model.named_steps["mlp"].n_iter_),
    }
    bundle = {"model": model, "features": [str(f) for f in features], "target": target}
    return TrainingResult(bundle=bundle, metrics=metrics)

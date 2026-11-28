from __future__ import annotations

from math import ceil
from typing import Any

import pandas as pd
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from sklearn.neural_network import MLPClassifier
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import MinMaxScaler

from storm.ml.common import TrainingResult
from storm.domain.job import Algorithm
from storm.domain.job_params import validate_params

_MIN_ROWS = 20


def train_mlp(
    df: pd.DataFrame, target: str | None, params: dict[str, Any]
) -> TrainingResult:
    if not target:
        raise ValueError("mlp requiere columna objetivo (target)")

    valid = validate_params(Algorithm.MLP, params)
    test_size = valid.get("test_size", 0.2)
    random_state = valid.get("random_state", 42)
    hidden = valid.get("hidden_layer_size", 128)
    max_iter = valid.get("max_iter", 100)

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
        X,
        y,
        test_size=test_size,
        random_state=random_state,
        stratify=y,
    )

    # Activar early stopping únicamente cuando la partición
    # interna de validación puede realizarse de forma estratificada.
    validation_size = ceil(0.1 * len(y_train))
    n_classes = y_train.nunique()

    early_stopping = (
        y_train.value_counts().min() >= 2
        and validation_size >= n_classes
        and len(y_train) - validation_size >= n_classes
    )

    model = Pipeline(
        [
            ("scale", MinMaxScaler()),
            (
                "mlp",
                MLPClassifier(
                    hidden_layer_sizes=(hidden,),
                    activation="relu",
                    solver="adam",
                    batch_size=128,
                    learning_rate_init=0.001,
                    max_iter=max_iter,
                    early_stopping=early_stopping,
                    n_iter_no_change=10,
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

    bundle = {
        "model": model,
        "features": [str(f) for f in features],
        "target": target,
    }

    return TrainingResult(bundle=bundle, metrics=metrics)

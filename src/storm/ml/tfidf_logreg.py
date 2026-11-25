from __future__ import annotations

from typing import Any

import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import accuracy_score, f1_score
from sklearn.model_selection import train_test_split
from sklearn.pipeline import Pipeline

from storm.ml.linear_regression import TrainingResult

_ALLOWED_PARAMS = {"test_size", "random_state", "max_features", "max_iter"}
_TEXT_COLUMNS = ("title", "description")
_MIN_ROWS = 20


def train_tfidf_logreg(
    df: pd.DataFrame, target: str, params: dict[str, Any]
) -> TrainingResult:
    unknown = set(params) - _ALLOWED_PARAMS
    if unknown:
        raise ValueError(f"Parámetros no soportados: {sorted(unknown)}")
    test_size = float(params.get("test_size", 0.2))
    if not 0 < test_size < 1:
        raise ValueError("test_size debe estar entre 0 y 1")
    random_state = int(params.get("random_state", 42))
    max_features = int(params.get("max_features", 20000))
    if max_features < 100:
        raise ValueError("max_features debe ser >= 100")
    max_iter = int(params.get("max_iter", 200))
    if max_iter < 1:
        raise ValueError("max_iter debe ser >= 1")

    for column in (*_TEXT_COLUMNS, target):
        if column not in df.columns:
            raise ValueError(f"Falta la columna: {column}")

    clean = df[[*_TEXT_COLUMNS, target]].dropna()
    if len(clean) < _MIN_ROWS:
        raise ValueError(f"Filas utilizables insuficientes: {len(clean)}")
    text = clean["title"].astype(str) + " " + clean["description"].astype(str)
    y = clean[target]
    if y.nunique() < 2:
        raise ValueError("Se necesitan al menos 2 clases")

    X_train, X_test, y_train, y_test = train_test_split(
        text, y, test_size=test_size, random_state=random_state, stratify=y
    )
    model = Pipeline(
        [
            ("tfidf", TfidfVectorizer(max_features=max_features)),
            ("logreg", LogisticRegression(max_iter=max_iter)),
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
    }
    bundle = {
        "model": model,
        "features": ["text"],
        "target": target,
        "classes": [
            int(c) if str(c).lstrip("-").isdigit() else str(c) for c in model.classes_
        ],
    }
    return TrainingResult(bundle=bundle, metrics=metrics)

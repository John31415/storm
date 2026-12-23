"""Precarga de las librerías de ML al arrancar el `api` (Bloque 5, cambio POSTERIOR a la medida).

Medido en el clúster real (docs/EXPERIMENTOS_BLOQUE_5.md, A3): el primer `deploy` o la primera
inferencia de un proceso `api` tarda 6,6-7,7 s porque `joblib.load` importa scikit-learn y los módulos
de `storm.ml` al des-serializar; la segunda vez, 33 ms. Tras caer un `api`, los clientes saltan a otro
nodo, así que ese coste caería justo en el peor momento. Se paga en un hilo de fondo al arrancar.

Límite declarado: una petición que llegue antes de que acabe la precarga paga lo que falte. Se desactiva
con STORM_API_PRELOAD_ML=0 (para repetir la medida «en frío»).
"""

from __future__ import annotations

import importlib
import json
import logging
import threading
import time

_log = logging.getLogger("storm.warmup")

# Lo que hace falta para des-serializar un modelo de cualquiera de los cuatro algoritmos.
MODULES = (
    "numpy",
    "pandas",
    "joblib",
    "sklearn.linear_model",
    "sklearn.cluster",
    "sklearn.pipeline",
    "sklearn.preprocessing",
    "sklearn.feature_extraction.text",
    "sklearn.metrics",
    "storm.ml.common",
    "storm.ml.linear_regression",
    "storm.ml.kmeans",
    "storm.ml.mlp",
    "storm.ml.tfidf_logreg",
)


def preload_ml_libraries(modules: tuple[str, ...] = MODULES) -> float:
    """Importa los módulos; un fallo se registra y no impide seguir. Devuelve los segundos."""
    t0 = time.perf_counter()
    failed: list[str] = []
    for name in modules:
        try:
            importlib.import_module(name)
        except Exception as error:  # noqa: BLE001 - la precarga nunca debe tumbar el servicio
            failed.append(f"{name}: {type(error).__name__}")
    seconds = time.perf_counter() - t0
    _log.info(json.dumps({"event": "ml_preload_done", "seconds": round(seconds, 3), "failed": failed}))
    return seconds


def start_preload() -> threading.Thread:
    thread = threading.Thread(target=preload_ml_libraries, name="ml-preload", daemon=True)
    thread.start()
    return thread

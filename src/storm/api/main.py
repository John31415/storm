"""Fábrica de la API de un nodo: `uvicorn storm.api.main:create_node_app --factory`.

Elige de dónde sale el estado distribuido con STORM_API_BACKEND:

  cluster  (por defecto) clientes HTTP de `meta` y `store`. NO implementado hasta el
           Bloque 5: falla al arrancar con un mensaje claro en vez de simular.
  fake     FakeCluster en memoria. SOLO andamiaje del Bloque 1, para que el nodo
           arranque y responda /healthz. Cada nodo tendría su propio estado aislado:
           no es un sistema distribuido, y el compose lo declara explícitamente.
"""
from __future__ import annotations

import os

from fastapi import FastAPI

from storm.api.app import create_app
from storm.api.settings import Settings


def create_node_app() -> FastAPI:
    settings = Settings.from_env()
    backend = os.environ.get("STORM_API_BACKEND", "cluster")
    if backend == "fake":
        from storm.infrastructure.cluster.fake_cluster import FakeCluster
        from storm.infrastructure.storage.filesystem_artifact_store import (
            FilesystemArtifactStore,
        )

        cluster = FakeCluster(artifacts=FilesystemArtifactStore(settings.artifacts_root))
        return create_app(settings, cluster.ports())
    if backend == "cluster":
        raise RuntimeError(
            "STORM_API_BACKEND=cluster: el cliente HTTP de meta/store llega en el "
            "Bloque 5. Usa STORM_API_BACKEND=fake solo para pruebas de infraestructura."
        )
    raise RuntimeError(f"STORM_API_BACKEND inválido: {backend!r} (cluster|fake)")

"""Fábrica de la API de un nodo: `uvicorn storm.api.main:create_node_app --factory`.

STORM_API_BACKEND:

  cluster  (por defecto) clientes HTTP de `meta` y `store` (docs/API_REMOTA.md). Falla al
           arrancar, con un mensaje claro, si falta configuración: nunca simula.
  fake     FakeCluster en memoria. SOLO para pruebas: cada nodo tendría su propio estado
           aislado y no sería un sistema distribuido. Exige STORM_ALLOW_FAKE_BACKEND=1
           para que no pueda llegar a producción por error.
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
        if os.environ.get("STORM_ALLOW_FAKE_BACKEND") != "1":
            raise RuntimeError(
                "STORM_API_BACKEND=fake es solo para pruebas: requiere "
                "STORM_ALLOW_FAKE_BACKEND=1"
            )
        from storm.infrastructure.cluster.fake_cluster import FakeCluster
        from storm.infrastructure.storage.filesystem_artifact_store import (
            FilesystemArtifactStore,
        )

        cluster = FakeCluster(artifacts=FilesystemArtifactStore(settings.artifacts_root))
        return create_app(settings, cluster.ports())
    if backend == "cluster":
        from storm.infrastructure.cluster.remote_cluster import build_cluster

        return create_app(settings, build_cluster(settings))
    raise RuntimeError(f"STORM_API_BACKEND inválido: {backend!r} (cluster|fake)")

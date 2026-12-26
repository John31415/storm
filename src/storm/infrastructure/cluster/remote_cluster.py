"""Montaje del clúster real para el `api` de un nodo (docs/API_REMOTA.md §10)."""

from __future__ import annotations

from pathlib import Path

from storm.api.settings import Settings
from storm.application.interfaces.cluster import ClusterPorts
from storm.infrastructure.cluster.meta_client import MetaClient, parse_peers
from storm.infrastructure.cluster.remote import (
    RemoteDatasetRepository,
    RemoteJobRepository,
    RemoteModelRepository,
    RemoteWorkerDirectory,
)
from storm.infrastructure.cluster.remote_artifacts import (
    RemoteArtifactStore,
    ReplicaDatasetBlobStore,
)
from storm.infrastructure.cluster.replica_client import ReplicaClient, parse_store_peers


class ClusterConfigError(RuntimeError):
    """Falta o es inválida la configuración del clúster: el nodo no debe arrancar."""


def build_cluster(settings: Settings) -> ClusterPorts:
    spec = settings.meta_peers or ",".join(settings.meta_endpoints)
    if not spec:
        raise ClusterConfigError("falta STORM_META_PEERS (o STORM_META_ENDPOINTS)")
    if not settings.store_peers:
        raise ClusterConfigError("falta STORM_STORE_PEERS")
    if not settings.token_client:
        raise ClusterConfigError("falta STORM_TOKEN_CLIENT")
    try:
        store_peers = parse_store_peers(settings.store_peers)
        replicas = ReplicaClient(
            settings.node_id,
            store_peers,
            settings.token_client,
            rf=settings.store_rf,
            transfer_s=settings.store_transfer_ms / 1000,
            deadline_s=settings.store_deadline_ms / 1000,
            retry_s=settings.store_retry_ms / 1000,
        )
    except ValueError as error:
        raise ClusterConfigError(str(error)) from error
    meta = MetaClient(
        parse_peers(spec, settings.node_id),
        settings.token_client,
        attempt_timeout_s=settings.meta_timeout_ms / 1000,
        deadline_s=settings.meta_deadline_ms / 1000,
        max_waiters=settings.meta_max_waiters,
    )
    cache = Path(settings.artifact_cache or settings.artifacts_root) / "api-cache"
    return ClusterPorts(
        datasets=RemoteDatasetRepository(meta),
        jobs=RemoteJobRepository(meta),
        models=RemoteModelRepository(meta),
        artifacts=RemoteArtifactStore(replicas, cache),
        workers=RemoteWorkerDirectory(meta),
        dataset_blobs=ReplicaDatasetBlobStore(replicas),
    )

import os
from dataclasses import dataclass


def _int_env(name: str, default: int) -> int:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{name} debe ser un entero, no {raw!r}") from None
    if value < 0:
        raise ValueError(f"{name} no puede ser negativo")
    return value


@dataclass(frozen=True)
class Settings:
    database_url: str = "sqlite:///storm.db"  # solo logs de inferencia (local por nodo)
    datasets_root: str = "datasets"
    artifacts_root: str = "artifacts"
    # Bloque 5: endpoints de `meta` (lista separada por comas) y token de rol client.
    meta_endpoints: tuple[str, ...] = ()
    token_client: str | None = None
    # --- clúster real (docs/API_REMOTA.md §10) ---------------------------------
    node_id: str = ""
    meta_peers: str = ""  # "n1=n1:7001,..." (formato de peers_for); prioridad sobre meta_endpoints
    store_peers: str = ""  # "n1=n1:7002,..."
    api_peers: str = ""  # "n1=n1:8000,..." para las estadísticas agregadas
    token_node: str | None = None  # canal api<->api (solo lectura)
    datasets_source: str = ""  # de dónde LEE el api el fichero a registrar; "" => datasets_root
    artifact_cache: str = ""  # caché local de artefactos descargados; "" => artifacts_root
    meta_timeout_ms: int = 1000
    meta_deadline_ms: int = 5000
    meta_max_waiters: int = 16  # peticiones que pueden esperar a `meta` sin quórum a la vez
    store_rf: int = 3
    store_transfer_ms: int = 60000
    store_deadline_ms: int = 30000
    store_retry_ms: int = 500
    # Lectura del puntero «modelo activo» (API_REMOTA §6). 0 = ReadIndex en cada inferencia.
    active_ttl_ms: int = 0
    active_stale_max_ms: int = 0
    stats_peer_timeout_ms: int = 1000
    # Precarga de scikit-learn en un hilo de fondo al arrancar (False en tests: no hace falta).
    preload_ml: bool = False

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ.get
        endpoints = env("STORM_META_ENDPOINTS", "")
        return cls(
            database_url=env("STORM_DATABASE_URL", cls.database_url),
            datasets_root=env("STORM_DATASETS_ROOT", cls.datasets_root),
            artifacts_root=env("STORM_ARTIFACTS_ROOT", cls.artifacts_root),
            meta_endpoints=tuple(e.strip() for e in endpoints.split(",") if e.strip()),
            token_client=env("STORM_TOKEN_CLIENT") or None,
            node_id=env("STORM_NODE_ID", ""),
            meta_peers=env("STORM_META_PEERS", ""),
            store_peers=env("STORM_STORE_PEERS", ""),
            api_peers=env("STORM_API_PEERS", ""),
            token_node=env("STORM_TOKEN_NODE") or None,
            datasets_source=env("STORM_API_DATASETS_SOURCE", ""),
            artifact_cache=env("STORM_API_ARTIFACT_CACHE", ""),
            meta_timeout_ms=_int_env("STORM_API_META_TIMEOUT_MS", 1000),
            meta_deadline_ms=_int_env("STORM_API_META_DEADLINE_MS", 5000),
            meta_max_waiters=_int_env("STORM_API_META_MAX_WAITERS", 16),
            store_rf=_int_env("STORM_STORE_RF", 3),
            store_transfer_ms=_int_env("STORM_STORE_TRANSFER_TIMEOUT_MS", 60000),
            store_deadline_ms=_int_env("STORM_STORE_UPLOAD_DEADLINE_MS", 30000),
            store_retry_ms=_int_env("STORM_STORE_RETRY_MS", 500),
            active_ttl_ms=_int_env("STORM_API_ACTIVE_TTL_MS", 1000),
            active_stale_max_ms=_int_env("STORM_API_ACTIVE_STALE_MAX_MS", 30000),
            stats_peer_timeout_ms=_int_env("STORM_API_STATS_PEER_TIMEOUT_MS", 1000),
            preload_ml=env("STORM_API_PRELOAD_ML", "1").strip().lower() not in ("0", "false", "no", ""),
        )

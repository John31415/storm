"""Rutas entre nodos (PROTOCOLO §13). Fuera del contrato v1 y del OpenAPI."""

import hmac

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter(prefix="/internal", include_in_schema=False)


def _authorized(request: Request) -> bool:
    expected = request.app.state.token_node
    presented = request.headers.get("authorization", "").removeprefix("Bearer ").strip()
    return bool(expected) and hmac.compare_digest(presented.encode(), expected.encode())


@router.get("/inference/samples")
def inference_samples(request: Request):
    if not request.app.state.token_node:
        # Sin token de nodo configurado el canal no existe (no hay agregación posible).
        return JSONResponse(status_code=404, content={"error": "http_error", "detail": "Not Found"})
    if not _authorized(request):
        return JSONResponse(
            status_code=401,
            content={"error": "unauthenticated", "detail": "token de nodo ausente o inválido"},
        )
    samples = request.app.state.inference_stats_service.local_samples()
    return {
        "node_id": request.app.state.node_id,
        "samples": [[s.model_id, s.latency_ms, s.success] for s in samples],
    }

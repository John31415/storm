from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from storm.application.interfaces.cluster import ClusterUnavailable
from storm.application.interfaces.dataset_blobs import DatasetUploadFailed
from storm.application.interfaces.dataset_repository import DatasetAlreadyExists
from storm.application.services.dataset_service import (
    DatasetFileNotFound,
    DatasetNotFound,
    InvalidDatasetPath,
    UnsupportedDatasetFormat,
)

from storm.application.services.job_service import (
    AlgorithmNotAvailable,
    IdempotencyKeyConflict,
    InvalidJobParams,
    JobNotFound,
    SubmissionFailed,
)

from storm.application.interfaces.model_repository import ModelNotFound

from storm.application.interfaces.model_loader import ArtifactUnavailable
from storm.application.services.deployment_service import ModelNotDeployed

from storm.application.services.inference_service import (
    InferenceFailed,
    InvalidFeatures,
)

# Error de dominio -> (código HTTP, código de error estable del contrato)
_DOMAIN_ERRORS: dict[type[Exception], tuple[int, str]] = {
    DatasetAlreadyExists: (409, "dataset_already_exists"),
    DatasetNotFound: (404, "dataset_not_found"),
    DatasetFileNotFound: (404, "dataset_file_not_found"),
    InvalidDatasetPath: (422, "invalid_dataset_path"),
    UnsupportedDatasetFormat: (422, "unsupported_dataset_format"),
    JobNotFound: (404, "job_not_found"),
    AlgorithmNotAvailable: (422, "algorithm_not_available"),
    InvalidJobParams: (422, "invalid_job_params"),
    ModelNotFound: (404, "model_not_found"),
    ArtifactUnavailable: (503, "model_artifact_unavailable"),
    ModelNotDeployed: (409, "model_not_deployed"),
    InvalidFeatures: (422, "invalid_features"),
    InferenceFailed: (500, "inference_failed"),
    # Bloque 5 (aditivos, docs/API_REMOTA.md §9). ClusterUnavailable cubre también a
    # MetaUnavailable y ClusterRejected; el detalle dice si el resultado es desconocido.
    ClusterUnavailable: (503, "cluster_unavailable"),
    DatasetUploadFailed: (503, "dataset_upload_failed"),
    IdempotencyKeyConflict: (409, "idempotency_key_conflict"),
}


def _body(status: int, code: str, detail: str) -> JSONResponse:
    return JSONResponse(status_code=status, content={"error": code, "detail": detail})


def _domain_handler(status: int, code: str):
    async def handler(request: Request, exc: Exception) -> JSONResponse:
        return _body(status, code, str(exc))

    return handler


async def _validation_handler(request: Request, exc: RequestValidationError):
    detail = "; ".join(
        f"{'.'.join(str(part) for part in err['loc'])}: {err['msg']}"
        for err in exc.errors()
    )
    return _body(422, "validation_error", detail)


async def _http_handler(request: Request, exc: StarletteHTTPException):
    return _body(exc.status_code, "http_error", str(exc.detail))


async def _submission_failed_handler(request: Request, exc: SubmissionFailed):
    return JSONResponse(
        status_code=503,
        content={
            "error": "submission_failed",
            "detail": str(exc),
            "job_id": exc.job_id,
        },
    )


def register_error_handlers(app: FastAPI) -> None:
    for exc_type, (status, code) in _DOMAIN_ERRORS.items():
        app.add_exception_handler(exc_type, _domain_handler(status, code))
    app.add_exception_handler(RequestValidationError, _validation_handler)
    app.add_exception_handler(StarletteHTTPException, _http_handler)
    app.add_exception_handler(SubmissionFailed, _submission_failed_handler)

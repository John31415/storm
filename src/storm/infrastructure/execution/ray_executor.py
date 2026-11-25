import uuid
from typing import Any

import ray
from ray.exceptions import RayError

from storm.application.interfaces.executor import (
    ExecutionFailed,
    ExecutionNotFinished,
    ExecutionStatus,
    Executor,
    UnknownExecution,
)
from storm.infrastructure.execution.task_registry import get_task

import storm.infrastructure.execution.training_tasks  # noqa: F401  (registra las tareas)


@ray.remote(max_retries=0)
def _run_task(task_name: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Se ejecuta en el worker: resuelve el nombre a función y la invoca."""
    return get_task(task_name)(payload)


class RayExecutor(Executor):
    """Implementación de Executor utilizando Ray.

    Limitación (Fase 1): el mapeo execution_id -> ObjectRef vive en memoria.
    Si el proceso de la API se reinicia, se pierde la correspondencia.
    """

    def __init__(self, address: str | None = None) -> None:
        self._address = address  # None = clúster local; "auto" = clúster existente
        self._connected = False
        self._refs: dict[str, Any] = {}

    def connect(self) -> None:
        if not self._connected:
            ray.init(address=self._address)
            self._connected = True

    def submit(self, task_name: str, payload: dict[str, Any]) -> str:
        self._require_connected()
        execution_id = str(uuid.uuid4())
        self._refs[execution_id] = _run_task.remote(task_name, payload)
        return execution_id

    def get_status(self, execution_id: str) -> ExecutionStatus:
        return self._poll(execution_id)[0]

    def get_result(self, execution_id: str) -> dict[str, Any]:
        status, value = self._poll(execution_id)
        if status == ExecutionStatus.RUNNING:
            raise ExecutionNotFinished(execution_id)
        if status == ExecutionStatus.FAILED:
            raise ExecutionFailed(value)
        return value

    def disconnect(self) -> None:
        if self._connected:
            ray.shutdown()
            self._connected = False
            self._refs.clear()

    def _require_connected(self) -> None:
        if not self._connected:
            raise RuntimeError("Executor is not connected")

    def _poll(self, execution_id: str) -> tuple[ExecutionStatus, Any]:
        self._require_connected()
        try:
            ref = self._refs[execution_id]
        except KeyError:
            raise UnknownExecution(execution_id) from None

        ready, _ = ray.wait([ref], timeout=0)
        if not ready:
            return ExecutionStatus.RUNNING, None
        try:
            return ExecutionStatus.SUCCEEDED, ray.get(ref)
        except RayError as error:
            return ExecutionStatus.FAILED, str(error)

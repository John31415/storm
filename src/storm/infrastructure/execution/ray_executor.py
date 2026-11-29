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

from storm.domain.worker import WorkerInfo, WorkerStatus

import logging

from ray.util.state import list_tasks

_logger = logging.getLogger(__name__)


@ray.remote(max_retries=0)
def _run_task(task_name: str, payload: dict[str, Any]) -> dict[str, Any]:
    """Se ejecuta en el worker: resuelve el nombre a función y la invoca."""
    return get_task(task_name)(payload)


class RayExecutor(Executor):
    """Implementación de Executor utilizando Ray.

    Limitación (Fase 1): el mapeo execution_id -> ObjectRef vive en memoria.
    Si el proceso de la API se reinicia, se pierde la correspondencia.
    """

    def __init__(
        self, address: str | None = None, dashboard_address: str | None = None
    ) -> None:
        self._address = address
        self._dashboard_address = dashboard_address  # ej. "http://storm-head:8265"
        self._connected = False
        self._refs: dict[str, Any] = {}

    def connect(self) -> None:
        if not self._connected:
            ray.init(address=self._address)
            self._connected = True

    def submit(self, task_name: str, payload: dict[str, Any]) -> str:
        self._require_connected()
        execution_id = str(uuid.uuid4())
        self._refs[execution_id] = _run_task.options(name=execution_id).remote(
            task_name, payload
        )
        return execution_id

    def get_status(self, execution_id: str) -> ExecutionStatus:
        return self._poll(execution_id)[0]

    def get_result(self, execution_id: str) -> dict[str, Any]:
        status, value = self._poll(execution_id)
        if status in (ExecutionStatus.QUEUED, ExecutionStatus.RUNNING):
            raise ExecutionNotFinished(execution_id)
        if status == ExecutionStatus.FAILED:
            raise ExecutionFailed(value)
        return value

    def list_workers(self) -> list[WorkerInfo]:
        self._require_connected()
        workers = []
        for node in ray.nodes():
            alive = bool(node.get("Alive"))
            cpus = float(node.get("Resources", {}).get("CPU", 0.0))
            if alive and cpus == 0:
                continue  # el head: coordina, no ejecuta
            workers.append(
                WorkerInfo(
                    hostname=node["NodeManagerHostname"],
                    status=WorkerStatus.ALIVE if alive else WorkerStatus.DEAD,
                    cpus_total=cpus,
                )
            )
        return workers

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
            return self._queue_state(execution_id), None
        try:
            return ExecutionStatus.SUCCEEDED, ray.get(ref)
        except RayError as error:
            return ExecutionStatus.FAILED, str(error)

    def _queue_state(self, execution_id: str) -> ExecutionStatus:
        """Distingue encolada de ejecutándose para una tarea no terminada.

        Solo se afirma RUNNING con evidencia (Ray ya asignó un nodo), porque
        PENDING -> RUNNING no se puede deshacer en el dominio.
        """
        if self._dashboard_address is None:
            return ExecutionStatus.RUNNING
        try:
            records = list_tasks(
                address=self._dashboard_address,
                filters=[("name", "=", execution_id)],
                limit=10,
                timeout=5,
            )
        except Exception:
            _logger.warning("No se pudo consultar el estado de Ray", exc_info=True)
            return ExecutionStatus.QUEUED
        if any(record.node_id for record in records):
            return ExecutionStatus.RUNNING
        return ExecutionStatus.QUEUED

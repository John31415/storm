from typing import Any, Callable
import ray
from storm.application.interfaces.executor import Executor


class RayExecutor(Executor):
    """Implementación de Executor utilizando Ray."""

    def __init__(self, address: str = "auto") -> None:
        self._address = address
        self._connected = False

    def connect(self) -> None:
        """Conecta con el clúster Ray."""
        if not self._connected:
            ray.init(address=self._address)
            self._connected = True

    def submit(
        self,
        function: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Envía una función al clúster para su ejecución."""
        if not self._connected:
            raise RuntimeError("Executor is not connected")

        remote_function = ray.remote(function)
        return remote_function.remote(*args, **kwargs)

    def get_result(self, task_ref: Any) -> Any:
        """Espera y devuelve el resultado de una tarea."""
        if not self._connected:
            raise RuntimeError("Executor is not connected")

        return ray.get(task_ref)

    def disconnect(self) -> None:
        """Desconecta el cliente del clúster Ray."""
        if self._connected:
            ray.shutdown()
            self._connected = False

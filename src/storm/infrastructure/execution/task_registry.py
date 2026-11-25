import socket
from typing import Any, Callable

TaskFunction = Callable[[dict[str, Any]], dict[str, Any]]

_REGISTRY: dict[str, TaskFunction] = {}


class UnknownTask(KeyError):
    """El nombre de tarea no está registrado."""


def register_task(name: str) -> Callable[[TaskFunction], TaskFunction]:
    def decorator(function: TaskFunction) -> TaskFunction:
        if name in _REGISTRY:
            raise ValueError(f"Tarea ya registrada: {name}")
        _REGISTRY[name] = function
        return function

    return decorator


def get_task(name: str) -> TaskFunction:
    # Carga diferida de las tareas reales: evita depender del orden de imports
    # en cada proceso worker (y el import circular con training_tasks).
    import storm.infrastructure.execution.training_tasks  # noqa: F401

    try:
        return _REGISTRY[name]
    except KeyError:
        raise UnknownTask(f"Tarea desconocida: {name}") from None


@register_task("ping")
def ping(payload: dict[str, Any]) -> dict[str, Any]:
    """Tarea trivial de diagnóstico: informa qué host la ejecutó."""
    return {"worker": socket.gethostname(), "echo": payload}

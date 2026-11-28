from __future__ import annotations

from typing import Any, Callable

from storm.domain.job import Algorithm

_MAX_SEED = 2**32 - 1
_Rule = Callable[[str, Any], Any]


class InvalidParams(ValueError):
    """Los parámetros de entrenamiento no son válidos."""


def _integer(minimum: int, maximum: int) -> _Rule:
    def check(name: str, value: Any) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise InvalidParams(f"{name} debe ser un entero")
        if not minimum <= value <= maximum:
            raise InvalidParams(f"{name} debe estar entre {minimum} y {maximum}")
        return value

    return check


def _fraction(name: str, value: Any) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise InvalidParams(f"{name} debe ser un número")
    if not 0 < value < 1:  # también rechaza NaN
        raise InvalidParams(f"{name} debe estar entre 0 y 1 (sin incluirlos)")
    return float(value)


def _column_names(name: str, value: Any) -> list[str]:
    if (
        not isinstance(value, list)
        or not value
        or not all(isinstance(item, str) and item.strip() for item in value)
    ):
        raise InvalidParams(f"{name} debe ser una lista no vacía de nombres de columna")
    return list(value)


_TEST_SIZE = _fraction
_SEED = _integer(0, _MAX_SEED)

_RULES: dict[Algorithm, dict[str, _Rule]] = {
    Algorithm.LINEAR_REGRESSION: {
        "test_size": _TEST_SIZE,
        "random_state": _SEED,
    },
    Algorithm.TFIDF_LOGREG: {
        "test_size": _TEST_SIZE,
        "random_state": _SEED,
        "max_features": _integer(100, 200_000),
        "max_iter": _integer(1, 2000),
    },
    Algorithm.KMEANS: {
        "n_clusters": _integer(2, 50),
        "n_init": _integer(1, 100),
        "random_state": _SEED,
        "features": _column_names,
    },
    Algorithm.MLP: {
        "test_size": _TEST_SIZE,
        "random_state": _SEED,
        "hidden_layer_size": _integer(1, 1024),
        "max_iter": _integer(1, 2000),
    },
}


def validate_params(algorithm: Algorithm, params: Any) -> dict[str, Any]:
    """Valida los parámetros de un algoritmo y devuelve solo los recibidos, ya tipados.

    No rellena valores por defecto: eso lo hace cada entrenador.
    Lanza InvalidParams con todos los problemas encontrados.
    """
    if not isinstance(params, dict):
        raise InvalidParams("params debe ser un objeto")
    rules = _RULES[algorithm]
    errors: list[str] = []
    valid: dict[str, Any] = {}

    unknown = sorted(str(key) for key in params if key not in rules)
    if unknown:
        errors.append(
            f"parámetros no soportados: {unknown}; permitidos: {sorted(rules)}"
        )
    for key, value in params.items():
        if key in rules:
            try:
                valid[key] = rules[key](key, value)
            except InvalidParams as error:
                errors.append(str(error))

    if errors:
        raise InvalidParams("; ".join(errors))
    return valid

"""Runner de entrenamiento: `python -m storm.worker.run` (PROTOCOLO §7).

Contrato con el agente Go:
  stdin   un objeto JSON {job_id, attempt, algorithm, params, dataset_path, output_dir}
          (`params` incluye `target`, tal como lo guarda el Job).
  stdout  UNA sola línea JSON:
            {"ok":true,"metrics":{...},"artifact_file":"model.joblib"}
            {"ok":false,"error_code":"training_error|dataset_unavailable|runner_crashed","error":"..."}
  stderr  logs (una línea JSON por evento) y trazas; no se interpretan.
  salida  0  si respondió ok true/false en formato válido;
          2  si la petición viola el protocolo (el agente informa runner_crashed);
          otro (p. ej. 1 por excepción no controlada, o muerte por señal) => runner_crashed.

El runner NO conoce `store` ni `meta`: lee el dataset de STORM_DATASETS_ROOT y
deja el modelo en `output_dir`. Subirlo y confirmarlo es cosa del agente.
Si el agente pierde la lease, mata este proceso (SIGKILL); por eso el modelo se
escribe a un temporal y se publica con un rename atómico: nunca queda un
`model.joblib` a medias.
"""
from __future__ import annotations

import json
import os
import sys
import traceback
from pathlib import Path
from typing import Any, Mapping, TextIO

import joblib

from storm.domain.job import Algorithm
from storm.domain.job_params import InvalidParams, validate_params
from storm.worker.trainer import TRAINERS, load_dataset

EXIT_OK = 0
EXIT_PROTOCOL = 2
ARTIFACT_FILE = "model.joblib"


class ProtocolError(Exception):
    """La petición del agente no cumple PROTOCOLO §7."""


def _log(event: str, **fields: Any) -> None:
    print(json.dumps({"event": event, "component": "runner", **fields}), file=sys.stderr, flush=True)


def _jsonable(value: Any) -> Any:
    # numpy.int64, numpy.float32... no son serializables por defecto
    return value.item() if hasattr(value, "item") else str(value)


def _emit(out: TextIO, payload: dict[str, Any]) -> None:
    out.write(json.dumps(payload, separators=(",", ":"), ensure_ascii=False, default=_jsonable) + "\n")
    out.flush()


def _failure(code: str, message: str) -> dict[str, Any]:
    return {"ok": False, "error_code": code, "error": message}


def parse_request(raw: str) -> dict[str, Any]:
    try:
        req = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ProtocolError(f"stdin no es JSON: {error}") from None
    if not isinstance(req, dict):
        raise ProtocolError("stdin debe ser un objeto JSON")

    def text(key: str) -> str:
        value = req.get(key)
        if not isinstance(value, str) or not value.strip():
            raise ProtocolError(f"{key} debe ser una cadena no vacía")
        return value

    text("job_id"), text("dataset_path"), text("output_dir")
    attempt = req.get("attempt")
    if isinstance(attempt, bool) or not isinstance(attempt, int) or attempt < 1:
        raise ProtocolError("attempt debe ser un entero >= 1")
    algorithm = text("algorithm")
    if algorithm not in TRAINERS:
        raise ProtocolError(f"algoritmo desconocido: {algorithm}")
    params = req.get("params")
    if not isinstance(params, dict):
        raise ProtocolError("params debe ser un objeto")
    target = params.get("target")
    if target is not None and not isinstance(target, str):
        raise ProtocolError("params.target debe ser una cadena")
    extra = {k: v for k, v in params.items() if k != "target"}
    try:
        validate_params(Algorithm(algorithm), extra)
    except InvalidParams as error:
        raise ProtocolError(f"params inválidos: {error}") from None
    return {**req, "_target": target, "_extra": extra}


def execute(req: dict[str, Any], datasets_root: Path) -> dict[str, Any]:
    ids = {"job_id": req["job_id"], "attempt": req["attempt"]}
    _log("runner_start", algorithm=req["algorithm"], **ids)
    try:
        df = load_dataset(datasets_root, req["dataset_path"])
    except (FileNotFoundError, ValueError) as error:  # incluye errores de parseo de pandas
        _log("dataset_unavailable", error=str(error), **ids)
        return _failure("dataset_unavailable", f"{type(error).__name__}: {error}")
    try:
        result = TRAINERS[req["algorithm"]](df, req["_target"], req["_extra"])
    except Exception as error:  # noqa: BLE001 — cualquier fallo del algoritmo es training_error
        traceback.print_exc(file=sys.stderr)
        _log("training_error", error=str(error), **ids)
        return _failure("training_error", f"{type(error).__name__}: {error}")
    out = Path(req["output_dir"])
    try:
        out.mkdir(parents=True, exist_ok=True)
        tmp = out / f".{ARTIFACT_FILE}.tmp"
        joblib.dump(result.bundle, tmp)
        os.replace(tmp, out / ARTIFACT_FILE)
    except OSError as error:
        _log("model_write_failed", error=str(error), **ids)
        return _failure("training_error", f"no se pudo escribir el modelo: {error}")
    _log("runner_done", **ids)
    return {"ok": True, "metrics": dict(result.metrics), "artifact_file": ARTIFACT_FILE}


def main(
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    env: Mapping[str, str] | None = None,
) -> int:
    stdin = stdin or sys.stdin
    out = stdout or sys.stdout
    env = os.environ if env is None else env
    try:
        req = parse_request(stdin.read())
    except ProtocolError as error:
        _log("protocol_error", error=str(error))
        _emit(out, _failure("runner_crashed", str(error)))
        return EXIT_PROTOCOL
    # stdout es SOLO para la línea de resultado: lo que imprima una librería va a stderr.
    saved, sys.stdout = sys.stdout, sys.stderr
    try:
        result = execute(req, Path(env.get("STORM_DATASETS_ROOT", "datasets")).resolve())
    finally:
        sys.stdout = saved
    _emit(out, result)
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())

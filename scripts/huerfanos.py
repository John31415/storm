"""Artefactos huerfanos de STORM (solo lectura).

Para cada directorio de artifacts/models sin modelo en la BD, compara:
  - cuando se escribio el artefacto (mtime de model.joblib)
  - cuando la BD marco el job como FAILED (finished_at, en UTC)

delta = artefacto - marcado_FAILED
  delta < 0 : el artefacto ya existia cuando el job se declaro perdido
              (el trabajo termino antes y nadie lo sincronizo)
  delta > 0 : el artefacto se escribio DESPUES de declarar el job perdido
              (la tarea siguio ejecutandose tras perderse la ejecucion)

Uso (desde la raiz del repo): python3 huerfanos.py
"""

import os
import sqlite3
from datetime import datetime, timezone

DB = "data/storm.db"
ROOT = "artifacts/models"


def utc(text):
    return datetime.fromisoformat(text).replace(tzinfo=timezone.utc)


conn = sqlite3.connect("file:" + DB + "?mode=ro", uri=True)
models = {r[0] for r in conn.execute("select job_id from models")}
orphans = sorted(set(os.listdir(ROOT)) - models)

print(f"{len(orphans)} directorios sin modelo\n")
print(
    f"{'job':9} {'creado (UTC)':26} {'artefacto (UTC)':26} {'FAILED (UTC)':26} delta_s"
)
for d in orphans:
    path = os.path.join(ROOT, d, "model.joblib")
    mtime = (
        datetime.fromtimestamp(os.stat(path).st_mtime, timezone.utc)
        if os.path.exists(path)
        else None
    )
    created, failed = conn.execute(
        "select created_at, finished_at from jobs where id=?", (d,)
    ).fetchone()
    delta = (mtime - utc(failed)).total_seconds() if (mtime and failed) else None
    print(
        f"{d[:8]:9} {created[:26]:26} "
        f"{(mtime.strftime('%Y-%m-%d %H:%M:%S.%f') if mtime else '-'):26} "
        f"{(failed or '-')[:26]:26} "
        f"{('%+.1f' % delta) if delta is not None else '-'}"
    )

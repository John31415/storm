#!/usr/bin/env python3
"""Alinea el FakeCluster de Python con la máquina de estados de Go (RAFT.md §9, filas ★).

Uso, desde la raíz del repo:  python3 scripts/align_fake_cluster.py
Cada cambio exige que el patrón exista EXACTAMENTE una vez; si no, aborta sin tocar nada.
NO se ha podido ejecutar contra tu repo (no tengo el árbol Python): corre después
`pytest tests/unit/test_fake_cluster.py -q` y revisa `git diff`.
"""

import pathlib
import sys

FAKE = pathlib.Path("src/storm/infrastructure/cluster/fake_cluster.py")
TESTS = pathlib.Path("tests/unit/test_fake_cluster.py")

EDITS = [
    # 1. attempt < 1 nunca es válido (fencing)
    (
        "        if attempt != job.attempt:\n            raise StaleAttempt(",
        "        if attempt < 1 or attempt != job.attempt:\n            raise StaleAttempt(",
    ),
    # 2. assign con from_attempt opcional: compare-and-set e idempotente
    (
        '    def assign(self, job_id: str, worker: str = "w1") -> Job:\n'
        "        with self._lock:\n"
        "            assigned = self._job(job_id).assign(worker)\n",
        "    def assign(\n"
        '        self, job_id: str, worker: str = "w1", from_attempt: int | None = None\n'
        "    ) -> Job:\n"
        "        with self._lock:\n"
        "            job = self._job(job_id)\n"
        "            if from_attempt is not None and job.status in (\n"
        "                JobStatus.PENDING,\n"
        "                JobStatus.RUNNING,\n"
        "            ):\n"
        "                if job.attempt == from_attempt + 1 and job.worker == worker:\n"
        "                    return _copy(job)  # reintento de esta misma asignación\n"
        "                if job.attempt != from_attempt:\n"
        "                    raise StaleAttempt(\n"
        '                        f"{job_id}: from_attempt {from_attempt}, actual {job.attempt}"\n'
        "                    )\n"
        "            assigned = job.assign(worker)\n",
    ),
    # 3. fail idempotente (un worker que perdió la respuesta, F8)
    (
        "            if job.status in (JobStatus.SUCCEEDED, JobStatus.FAILED):\n"
        "                raise JobAlreadyTerminal(job_id)\n"
        "            failed = job.fail(error, at, error_code)",
        "            if job.status == JobStatus.FAILED and job.error_code == error_code:\n"
        "                return _copy(job)  # idempotente\n"
        "            if job.status in (JobStatus.SUCCEEDED, JobStatus.FAILED):\n"
        "                raise JobAlreadyTerminal(job_id)\n"
        "            failed = job.fail(error, at, error_code)",
    ),
    # 4. create_job idempotente por id (D2)
    (
        "            if job.id in self._c._jobs:\n                raise JobAlreadyExists(job.id)\n",
        "            existing = self._c._jobs.get(job.id)\n"
        "            if existing is not None:\n"
        "                same = (existing.dataset_id, existing.algorithm, existing.params) == (\n"
        "                    job.dataset_id,\n"
        "                    job.algorithm,\n"
        "                    job.params,\n"
        "                )\n"
        "                if same:\n"
        "                    return  # mismo id y cuerpo: el mismo job\n"
        "                raise JobAlreadyExists(job.id)  # job_id_conflict\n",
    ),
    # 5. create_dataset idempotente por id y cuerpo (PROTOCOLO §4.1)
    (
        "            taken = dataset.id in self._c._datasets or any(",
        "            prev = self._c._datasets.get(dataset.id)\n"
        "            if prev is not None and (\n"
        "                prev.name, prev.path, prev.format, prev.size_bytes\n"
        "            ) == (dataset.name, dataset.path, dataset.format, dataset.size_bytes):\n"
        "                return  # mismo id y cuerpo: el mismo dataset\n"
        "            taken = dataset.id in self._c._datasets or any(",
    ),
]

NEW_TESTS = """

# --- Alineación con la máquina de estados de Go (RAFT.md §9, filas ★) -----------


def test_attempt_zero_is_never_valid(cluster):
    job = submit(cluster)
    with pytest.raises(StaleAttempt):
        cluster.report_started(job.id, 0)
    assert cluster.jobs.get(job.id).status is JobStatus.PENDING


def test_failure_report_is_idempotent_for_same_attempt_and_code(cluster):
    job = submit(cluster)
    cluster.run(job.id)
    first = cluster.report_failed(job.id, 1, "x", JobErrorCode.RUNNER_CRASHED, at=T)
    again = cluster.report_failed(job.id, 1, "x", JobErrorCode.RUNNER_CRASHED)
    assert again.finished_at == first.finished_at
    with pytest.raises(JobAlreadyTerminal):
        cluster.report_failed(job.id, 1, "x", JobErrorCode.TRAINING_ERROR)


def test_assign_with_from_attempt_is_idempotent_and_compare_and_set(cluster):
    job = submit(cluster)
    assert cluster.assign(job.id, "n1", from_attempt=0).attempt == 1
    assert cluster.assign(job.id, "n1", from_attempt=0).attempt == 1  # reintento
    with pytest.raises(StaleAttempt):
        cluster.assign(job.id, "n2", from_attempt=0)  # perdió la carrera
    assert cluster.assign(job.id, "n2", from_attempt=1).attempt == 2


def test_create_job_is_idempotent_by_id_and_conflicts_on_different_body(cluster):
    from storm.application.interfaces.job_repository import JobAlreadyExists

    job = submit(cluster)
    cluster.jobs.add(job)  # mismo id y cuerpo: no-op
    assert len(cluster.jobs.list()) == 1
    other = Job(id=job.id, dataset_id="d-1", algorithm=Algorithm.MLP)
    with pytest.raises(JobAlreadyExists):
        cluster.jobs.add(other)


def test_create_dataset_is_idempotent_by_id_and_body(cluster):
    from storm.application.interfaces.dataset_repository import DatasetAlreadyExists

    cluster.datasets.add(Dataset("auto-mpg", "mpg.csv", DatasetFormat.CSV, 8, id="d-1"))
    assert len(cluster.datasets.list()) == 1
    with pytest.raises(DatasetAlreadyExists):
        cluster.datasets.add(Dataset("auto-mpg", "otro.csv", DatasetFormat.CSV, 8, id="d-1"))
    with pytest.raises(DatasetAlreadyExists):
        cluster.datasets.add(Dataset("auto-mpg", "mpg.csv", DatasetFormat.CSV, 8, id="d-2"))
"""


def main() -> int:
    src = FAKE.read_text()
    for i, (old, _) in enumerate(EDITS, 1):
        if src.count(old) != 1:
            print(
                f"cambio {i}: el patrón aparece {src.count(old)} veces (debía ser 1). No se tocó nada."
            )
            return 1
    for old, new in EDITS:
        src = src.replace(old, new)
    tests = TESTS.read_text()
    if "test_attempt_zero_is_never_valid" in tests:
        print("los tests nuevos ya están; solo se aplicó fake_cluster.py")
    else:
        TESTS.write_text(tests.rstrip("\\n") + "\\n" + NEW_TESTS)
    FAKE.write_text(src)
    print(
        "hecho: ahora ejecuta  pytest tests/unit/test_fake_cluster.py -q  y revisa git diff"
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())

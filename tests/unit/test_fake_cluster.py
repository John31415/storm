"""Semántica de `meta` que el FakeCluster simula y el Go real debe cumplir.

Estos tests son la especificación ejecutable de PROTOCOLO §5 (commit atómico,
fencing por attempt, idempotencia). El Bloque 2 los reutilizará contra Go.
"""

from datetime import datetime, timezone

import pytest

from storm.application.interfaces.cluster import ClusterUnavailable
from storm.domain.dataset import Dataset, DatasetFormat
from storm.domain.job import (
    Algorithm,
    InvalidJobTransition,
    Job,
    JobErrorCode,
    JobStatus,
)
from storm.infrastructure.cluster.fake_cluster import (
    FakeCluster,
    JobAlreadyTerminal,
    StaleAttempt,
)

T = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)


@pytest.fixture
def cluster():
    c = FakeCluster()
    c.datasets.add(Dataset("auto-mpg", "mpg.csv", DatasetFormat.CSV, 8, id="d-1"))
    return c


def submit(cluster) -> Job:
    job = Job(dataset_id="d-1", algorithm=Algorithm.LINEAR_REGRESSION)
    cluster.jobs.add(job)
    return job


def test_commit_marks_job_and_creates_active_model_together(cluster):
    job = submit(cluster)
    cluster.run(job.id)
    done = cluster.report_commit(
        job.id, 1, "models/j/1/model.joblib", {"r2": 0.9}, at=T
    )
    model = cluster.models.get(done.model_id)
    assert done.status is JobStatus.SUCCEEDED and done.finished_at == T
    assert (model.name, model.version, model.is_active) == (
        "auto-mpg-linear_regression",
        1,
        True,
    )
    assert model.artifact_path == "models/j/1/model.joblib"
    assert model.job_id == job.id


def test_commit_is_idempotent_for_same_attempt_and_artifact(cluster):
    job = submit(cluster)
    cluster.run(job.id)
    first = cluster.report_commit(job.id, 1, "k", {"r2": 0.9})
    again = cluster.report_commit(job.id, 1, "k", {"r2": 0.9})
    assert again.model_id == first.model_id
    assert len(cluster.models.list()) == 1


def test_commit_with_different_artifact_after_success_is_rejected(cluster):
    job = submit(cluster)
    cluster.run(job.id)
    cluster.report_commit(job.id, 1, "k1", {})
    with pytest.raises(JobAlreadyTerminal):
        cluster.report_commit(job.id, 1, "k2", {})
    assert len(cluster.models.list()) == 1


def test_stale_attempt_cannot_commit_and_leaves_no_model(cluster):
    job = submit(cluster)
    cluster.run(job.id, worker="n1")  # attempt 1
    cluster.assign(job.id, worker="n2")  # lease perdida: attempt 2
    with pytest.raises(StaleAttempt):
        cluster.report_commit(job.id, 1, "models/j/1/model.joblib", {})
    assert cluster.models.list() == []
    assert cluster.jobs.get(job.id).status is JobStatus.RUNNING


def test_stale_attempt_cannot_fail_the_current_one(cluster):
    job = submit(cluster)
    cluster.run(job.id, worker="n1")
    cluster.assign(job.id, worker="n2")
    with pytest.raises(StaleAttempt):
        cluster.report_failed(job.id, 1, "x", JobErrorCode.TRAINING_ERROR)
    assert cluster.jobs.get(job.id).status is JobStatus.RUNNING


def test_reassigned_running_job_stays_running_and_keeps_first_start(cluster):
    job = submit(cluster)
    cluster.assign(job.id, worker="n1")
    cluster.report_started(job.id, 1, at=T)
    cluster.assign(job.id, worker="n2")
    again = cluster.report_started(
        job.id, 2, at=datetime(2026, 12, 11, tzinfo=timezone.utc)
    )
    assert (again.status, again.attempt, again.worker) == (JobStatus.RUNNING, 2, "n2")
    assert again.started_at == T


def test_current_attempt_commit_after_reassignment_wins(cluster):
    job = submit(cluster)
    cluster.run(job.id, worker="n1")
    cluster.assign(job.id, worker="n2")
    done = cluster.report_commit(job.id, 2, "models/j/2/model.joblib", {})
    assert done.status is JobStatus.SUCCEEDED and done.worker == "n2"


def test_failure_records_code_and_blocks_later_commit(cluster):
    job = submit(cluster)
    cluster.run(job.id)
    failed = cluster.report_failed(
        job.id, 1, "sin datos", JobErrorCode.TRAINING_ERROR, at=T
    )
    assert (failed.status, failed.error_code, failed.finished_at) == (
        JobStatus.FAILED,
        JobErrorCode.TRAINING_ERROR,
        T,
    )
    with pytest.raises(JobAlreadyTerminal):
        cluster.report_commit(job.id, 1, "k", {})
    assert cluster.models.list() == []


def test_commit_before_start_is_an_invalid_transition(cluster):
    job = submit(cluster)
    cluster.assign(job.id)
    with pytest.raises(InvalidJobTransition):
        cluster.report_commit(job.id, 1, "k", {})
    assert cluster.models.list() == []


def test_two_jobs_of_same_dataset_version_models_and_activate_the_last(cluster):
    a, b = submit(cluster), submit(cluster)
    cluster.finish(a.id, key="ka")
    done_b = cluster.finish(b.id, key="kb")
    versions = [
        m.version for m in cluster.models.list_by_name("auto-mpg-linear_regression")
    ]
    assert versions == [1, 2]
    assert cluster.models.get_active("auto-mpg-linear_regression").id == done_b.model_id


def test_add_job_when_cluster_unavailable_has_no_effect(cluster):
    cluster.available = False
    with pytest.raises(ClusterUnavailable):
        submit(cluster)
    cluster.available = True
    assert cluster.jobs.list() == []


def test_returned_entities_are_copies(cluster):
    job = submit(cluster)
    cluster.finish(job.id, key="k", r2=0.5)
    model = cluster.models.list()[0]
    model.metrics["r2"] = 99
    assert cluster.models.list()[0].metrics["r2"] == 0.5
\n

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

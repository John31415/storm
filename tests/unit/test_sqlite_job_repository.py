from datetime import datetime, timezone

import pytest

from storm.application.interfaces.job_repository import JobAlreadyExists
from storm.domain.job import Algorithm, Job, JobStatus
from storm.infrastructure.storage.database import (
    create_session_factory,
    create_sqlite_engine,
)
from storm.infrastructure.storage.sqlite_job_repository import SqliteJobRepository


@pytest.fixture
def repo():
    engine = create_sqlite_engine("sqlite://")
    return SqliteJobRepository(create_session_factory(engine))


def make(**kw) -> Job:
    defaults = dict(dataset_id="ds-1", algorithm=Algorithm.LINEAR_REGRESSION)
    return Job(**{**defaults, **kw})


def test_roundtrip_pending_job(repo):
    job = make(params={"test_size": 0.2})
    repo.add(job)
    assert repo.get(job.id) == job


def test_roundtrip_succeeded_job_with_json_fields(repo):
    job = make(params={"k": 3}).start().succeed("m-1", {"r2": 0.8, "folds": [1, 2]})
    repo.add(job)
    stored = repo.get(job.id)
    assert stored == job
    assert stored.metrics == {"r2": 0.8, "folds": [1, 2]}
    assert stored.finished_at.tzinfo is not None


def test_get_missing_returns_none(repo):
    assert repo.get("nope") is None


def test_duplicate_id_rejected(repo):
    job = make()
    repo.add(job)
    with pytest.raises(JobAlreadyExists):
        repo.add(make(id=job.id))


def test_list_is_ordered_by_creation(repo):
    older = make(created_at=datetime(2026, 1, 1, tzinfo=timezone.utc))
    newer = make(created_at=datetime(2026, 1, 2, tzinfo=timezone.utc))
    repo.add(newer)
    repo.add(older)
    assert [j.id for j in repo.list()] == [older.id, newer.id]


def test_update_if_status_applies_transition(repo):
    job = make()
    repo.add(job)
    running = job.start()
    assert repo.update_if_status(running, JobStatus.PENDING) is True
    assert repo.get(job.id) == running


def test_competing_updates_only_one_wins(repo):
    job = make()
    repo.add(job)
    running = job.start()
    assert repo.update_if_status(running, JobStatus.PENDING) is True

    done = running.succeed("m-1", {"r2": 0.9})
    failed = running.fail("boom")
    assert repo.update_if_status(done, JobStatus.RUNNING) is True
    assert repo.update_if_status(failed, JobStatus.RUNNING) is False

    stored = repo.get(job.id)
    assert stored.status == JobStatus.SUCCEEDED
    assert stored.error is None


def test_update_unknown_job_returns_false(repo):
    assert repo.update_if_status(make().start(), JobStatus.PENDING) is False


def test_roundtrip_keeps_execution_id(repo):
    job = make().with_execution("exec-1")
    repo.add(job)
    assert repo.get(job.id).execution_id == "exec-1"


def test_update_if_status_persists_execution_id(repo):
    job = make()
    repo.add(job)
    linked = job.with_execution("exec-1")
    assert repo.update_if_status(linked, JobStatus.PENDING) is True
    assert repo.get(job.id).execution_id == "exec-1"

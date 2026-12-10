from datetime import datetime, timezone

import pytest

from storm.domain.job import (
    Algorithm,
    InvalidJobTransition,
    Job,
    JobErrorCode,
    JobStatus,
)

T = datetime(2026, 12, 10, 12, 0, tzinfo=timezone.utc)


def new_job() -> Job:
    return Job(dataset_id="d-1", algorithm=Algorithm.MLP)


def test_new_fields_have_neutral_defaults():
    job = new_job()
    assert (job.attempt, job.worker, job.error_code) == (0, None, None)


def test_job_has_no_execution_id():
    assert not hasattr(new_job(), "execution_id")


def test_start_uses_the_given_instant():
    assert new_job().start(at=T).started_at == T


def test_succeed_uses_the_given_instant():
    done = new_job().start(at=T).succeed("m-1", {"r2": 0.8}, at=T)
    assert done.finished_at == T


def test_fail_records_instant_and_stable_code():
    failed = new_job().fail("x", at=T, error_code=JobErrorCode.WORKER_LOST)
    assert failed.finished_at == T
    assert failed.error_code is JobErrorCode.WORKER_LOST


def test_assign_increments_attempt_and_keeps_status():
    job = new_job().assign("n1")
    assert (job.attempt, job.worker, job.status) == (1, "n1", JobStatus.PENDING)


def test_reassign_running_job_keeps_running_and_first_started_at():
    running = new_job().assign("n1").start(at=T)
    again = running.assign("n2")
    assert (again.attempt, again.worker) == (2, "n2")
    assert again.status is JobStatus.RUNNING
    assert again.started_at == T


@pytest.mark.parametrize(
    "terminal",
    [
        lambda: new_job().start().succeed("m", {}),
        lambda: new_job().fail("x"),
    ],
)
def test_terminal_job_cannot_be_assigned(terminal):
    with pytest.raises(InvalidJobTransition):
        terminal().assign("n1")

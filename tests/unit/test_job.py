import pytest

from storm.domain.job import Algorithm, InvalidJobTransition, Job, JobStatus


def new_job() -> Job:
    return Job(dataset_id="ds-1", algorithm=Algorithm.LINEAR_REGRESSION)


def test_new_job_is_pending():
    job = new_job()
    assert job.status == JobStatus.PENDING
    assert job.started_at is None and job.model_id is None


def test_ids_are_unique():
    assert new_job().id != new_job().id


def test_happy_path_succeeds():
    job = new_job().start().succeed(model_id="m-1", metrics={"r2": 0.8})
    assert job.status == JobStatus.SUCCEEDED
    assert job.model_id == "m-1"
    assert job.started_at is not None and job.finished_at is not None


def test_running_job_can_fail():
    job = new_job().start().fail("boom")
    assert job.status == JobStatus.FAILED
    assert job.error == "boom"


def test_transitions_do_not_mutate_original():
    job = new_job()
    job.start()
    assert job.status == JobStatus.PENDING


@pytest.mark.parametrize(
    "build",
    [
        lambda: new_job().succeed("m", {}),  # PENDING -> SUCCEEDED
        lambda: new_job().start().start(),  # RUNNING -> RUNNING
        lambda: new_job().start().succeed("m", {}).start(),  # SUCCEEDED -> RUNNING
        lambda: new_job().start().fail("x").start(),  # FAILED -> RUNNING
    ],
)
def test_invalid_transitions_raise(build):
    with pytest.raises(InvalidJobTransition):
        build()


def test_with_execution_keeps_job_pending():
    job = new_job().with_execution("exec-1")
    assert job.status == JobStatus.PENDING
    assert job.execution_id == "exec-1"


def test_execution_id_survives_transitions():
    job = new_job().with_execution("exec-1").start().succeed("m-1", {})
    assert job.execution_id == "exec-1"


def test_with_execution_only_once_and_only_when_pending():
    with pytest.raises(InvalidJobTransition):
        new_job().with_execution("a").with_execution("b")
    with pytest.raises(InvalidJobTransition):
        new_job().start().with_execution("a")


def test_pending_job_can_fail_directly():
    job = new_job().fail("no se pudo enviar")
    assert job.status == JobStatus.FAILED
    assert job.error == "no se pudo enviar"
    assert job.started_at is None

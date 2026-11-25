import time

import pytest

from storm.application.interfaces.executor import (
    ExecutionFailed,
    ExecutionNotFinished,
    ExecutionStatus,
    UnknownExecution,
)
from storm.infrastructure.execution.ray_executor import RayExecutor


@pytest.fixture(scope="module")
def executor():
    ex = RayExecutor()  # Ray local, sin Docker
    ex.connect()
    yield ex
    ex.disconnect()


def wait_until_done(executor, execution_id, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        status = executor.get_status(execution_id)
        if status != ExecutionStatus.RUNNING:
            return status
        time.sleep(0.2)
    raise TimeoutError(execution_id)


def test_submit_before_connect_fails():
    with pytest.raises(RuntimeError):
        RayExecutor().submit("ping", {})


def test_ping_succeeds(executor):
    execution_id = executor.submit("ping", {"x": 1})
    assert wait_until_done(executor, execution_id) == ExecutionStatus.SUCCEEDED
    result = executor.get_result(execution_id)
    assert result["echo"] == {"x": 1}
    assert result["worker"]


def test_unknown_task_ends_failed(executor):
    execution_id = executor.submit("no_such_task", {})
    assert wait_until_done(executor, execution_id) == ExecutionStatus.FAILED
    with pytest.raises(ExecutionFailed):
        executor.get_result(execution_id)


def test_unknown_execution_id(executor):
    with pytest.raises(UnknownExecution):
        executor.get_status("does-not-exist")


def test_list_workers_excludes_nothing_alive_with_cpus(executor):
    workers = executor.list_workers()
    assert workers
    assert all(w.cpus_total > 0 for w in workers if w.status.value == "ALIVE")

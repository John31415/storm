import pytest

from storm.infrastructure.execution.task_registry import (
    UnknownTask,
    get_task,
    register_task,
)


def test_ping_is_registered():
    assert get_task("ping")({"a": 1})["echo"] == {"a": 1}


def test_unknown_task_raises():
    with pytest.raises(UnknownTask):
        get_task("nope")


def test_duplicate_registration_rejected():
    with pytest.raises(ValueError):
        register_task("ping")(lambda payload: payload)

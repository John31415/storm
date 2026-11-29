from types import SimpleNamespace

from storm.application.interfaces.executor import ExecutionStatus
from storm.infrastructure.execution import ray_executor
from storm.infrastructure.execution.ray_executor import RayExecutor

DASHBOARD = "http://storm-head:8265"


def test_without_dashboard_keeps_previous_behaviour():
    assert RayExecutor()._queue_state("x") == ExecutionStatus.RUNNING


def test_node_assigned_means_running(monkeypatch):
    monkeypatch.setattr(
        ray_executor, "list_tasks", lambda **kw: [SimpleNamespace(node_id="n1")]
    )
    assert (
        RayExecutor(dashboard_address=DASHBOARD)._queue_state("x")
        == ExecutionStatus.RUNNING
    )


def test_task_without_node_is_queued(monkeypatch):
    monkeypatch.setattr(
        ray_executor, "list_tasks", lambda **kw: [SimpleNamespace(node_id=None)]
    )
    assert (
        RayExecutor(dashboard_address=DASHBOARD)._queue_state("x")
        == ExecutionStatus.QUEUED
    )


def test_unreported_task_is_queued(monkeypatch):
    monkeypatch.setattr(ray_executor, "list_tasks", lambda **kw: [])
    assert (
        RayExecutor(dashboard_address=DASHBOARD)._queue_state("x")
        == ExecutionStatus.QUEUED
    )


def test_dashboard_failure_never_claims_running(monkeypatch):
    def boom(**kw):
        raise RuntimeError("dashboard caído")

    monkeypatch.setattr(ray_executor, "list_tasks", boom)
    assert (
        RayExecutor(dashboard_address=DASHBOARD)._queue_state("x")
        == ExecutionStatus.QUEUED
    )


def test_query_filters_by_execution_id(monkeypatch):
    seen = {}

    def capture(**kw):
        seen.update(kw)
        return []

    monkeypatch.setattr(ray_executor, "list_tasks", capture)
    RayExecutor(dashboard_address=DASHBOARD)._queue_state("abc")
    assert seen["address"] == DASHBOARD
    assert seen["filters"] == [("name", "=", "abc")]

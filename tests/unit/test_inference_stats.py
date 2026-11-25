import pytest

from storm.application.services.inference_stats_service import InferenceStatsService
from storm.domain.inference_log import InferenceLog


class FakeLogs:
    def __init__(self, logs):
        self._logs = logs

    def add(self, log): ...

    def list(self):
        return self._logs


def log(model, ms, ok=True):
    return InferenceLog(model_id=model, latency_ms=ms, success=ok)


def test_empty_stats_use_null():
    s = InferenceStatsService(FakeLogs([])).stats()
    assert s["global"] == {
        "total": 0,
        "errors": 0,
        "avg_latency_ms": None,
        "p95_latency_ms": None,
    }
    assert s["by_model"] == []


def test_avg_errors_and_total():
    s = InferenceStatsService(
        FakeLogs([log("m1", 10), log("m1", 30, ok=False)])
    ).stats()
    assert s["global"]["total"] == 2
    assert s["global"]["errors"] == 1
    assert s["global"]["avg_latency_ms"] == pytest.approx(20.0)


def test_p95_nearest_rank():
    logs = [log("m1", float(i)) for i in range(1, 21)]  # 1..20
    s = InferenceStatsService(FakeLogs(logs)).stats()
    assert s["global"]["p95_latency_ms"] == 19.0  # ceil(0.95*20)=19


def test_p95_single_value():
    s = InferenceStatsService(FakeLogs([log("m1", 7.0)])).stats()
    assert s["global"]["p95_latency_ms"] == 7.0


def test_grouped_by_model():
    s = InferenceStatsService(
        FakeLogs([log("b", 10), log("a", 20), log("a", 40, ok=False)])
    ).stats()
    assert [m["model_id"] for m in s["by_model"]] == ["a", "b"]
    assert s["by_model"][0]["total"] == 2
    assert s["by_model"][0]["errors"] == 1
    assert s["by_model"][1]["avg_latency_ms"] == pytest.approx(10.0)

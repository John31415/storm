"""Precarga de librerías de ML al arrancar el api (cambio posterior a la medida de A3)."""

import sys

from fastapi.testclient import TestClient

from storm.api.app import create_app
from storm.api.settings import Settings
from storm.infrastructure.cluster.fake_cluster import FakeCluster
from storm.serving import warmup


def test_preload_imports_every_module_the_loader_may_need():
    seconds = warmup.preload_ml_libraries()
    assert seconds >= 0
    for name in warmup.MODULES:
        assert name in sys.modules, name


def test_a_failing_import_is_reported_and_does_not_stop_the_rest(caplog):
    caplog.set_level("INFO", logger="storm.warmup")
    seconds = warmup.preload_ml_libraries(("json", "modulo_que_no_existe_xyz", "os"))
    assert seconds >= 0
    assert "modulo_que_no_existe_xyz" in caplog.text and "ModuleNotFoundError" in caplog.text


def test_preload_covers_every_algorithm_module():
    from storm.domain.job import Algorithm

    for algo in Algorithm:
        assert f"storm.ml.{algo.value}" in warmup.MODULES, algo


def test_app_starts_the_preload_thread_only_when_enabled(tmp_path):
    def app(enabled):
        return create_app(
            Settings(database_url="sqlite://", datasets_root=str(tmp_path), preload_ml=enabled),
            FakeCluster().ports(),
        )

    off = app(False)
    assert off.state.preload_thread is None
    on = app(True)
    on.state.preload_thread.join(timeout=60)
    assert not on.state.preload_thread.is_alive()
    assert TestClient(on).get("/healthz").status_code == 200  # no bloquea el servicio


def test_settings_default_is_enabled_in_production_and_off_in_code(monkeypatch):
    monkeypatch.delenv("STORM_API_PRELOAD_ML", raising=False)
    assert Settings().preload_ml is False  # los tests no pagan la precarga
    assert Settings.from_env().preload_ml is True
    for off in ("0", "false", "no", ""):
        monkeypatch.setenv("STORM_API_PRELOAD_ML", off)
        assert Settings.from_env().preload_ml is False, off
    monkeypatch.setenv("STORM_API_PRELOAD_ML", "1")
    assert Settings.from_env().preload_ml is True

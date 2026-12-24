import io
import json
import os
import subprocess
import sys
from types import SimpleNamespace

import joblib
import numpy as np
import pandas as pd
import pytest

from storm.worker import run
from storm.worker.trainer import TRAINERS, load_dataset


@pytest.fixture
def env(tmp_path):
    datasets = tmp_path / "datasets"
    datasets.mkdir()
    pd.DataFrame(
        {
            "x1": range(40),
            "x2": [v % 7 for v in range(40)],
            "y": [2 * v + (v % 7) for v in range(40)],
            "name": ["car"] * 40,
        }
    ).to_csv(datasets / "toy.csv", index=False)
    return tmp_path, {"STORM_DATASETS_ROOT": str(datasets)}


def request(tmp_path, **kw):
    base = {
        "job_id": "j-1",
        "attempt": 1,
        "algorithm": "linear_regression",
        "params": {"target": "y"},
        "dataset_path": "toy.csv",
        "output_dir": str(tmp_path / "out"),
    }
    return {**base, **kw}


def call(req, env_vars):
    raw = req if isinstance(req, str) else json.dumps(req)
    out = io.StringIO()
    code = run.main(io.StringIO(raw), out, env_vars)
    lines = out.getvalue().splitlines()
    assert len(lines) == 1, f"stdout debe ser UNA línea, fue: {out.getvalue()!r}"
    return code, json.loads(lines[0])


def test_success_writes_a_loadable_model_and_reports_metrics(env):
    tmp, e = env
    code, res = call(request(tmp), e)
    assert code == 0 and res["ok"] is True
    assert res["artifact_file"] == "model.joblib"
    assert "r2" in res["metrics"] and "worker" not in res["metrics"]
    bundle = joblib.load(tmp / "out" / "model.joblib")
    assert bundle["features"] == ["x1", "x2"]
    pred = bundle["model"].predict(pd.DataFrame([[10, 3]], columns=bundle["features"]))
    assert pred[0] == pytest.approx(23.0)


def test_no_temporary_file_is_left_behind(env):
    tmp, e = env
    call(request(tmp), e)
    assert [p.name for p in (tmp / "out").iterdir()] == ["model.joblib"]


@pytest.mark.parametrize("path", ["nope.csv", "../toy.csv"])
def test_unreadable_dataset_is_dataset_unavailable_and_leaves_no_model(env, path):
    tmp, e = env
    code, res = call(request(tmp, dataset_path=path), e)
    assert code == 0 and res["ok"] is False
    assert res["error_code"] == "dataset_unavailable"
    assert not (tmp / "out" / "model.joblib").exists()


def test_unparseable_dataset_is_dataset_unavailable(env):
    tmp, e = env
    (tmp / "datasets" / "vacio.csv").write_text("")
    _, res = call(request(tmp, dataset_path="vacio.csv"), e)
    assert res["error_code"] == "dataset_unavailable"


def test_trainer_exception_is_training_error_without_polluting_stdout(env, monkeypatch, capsys):
    tmp, e = env

    def boom(df, target, params):
        print("ruido de una librería")
        raise RuntimeError("no converge")

    monkeypatch.setitem(TRAINERS, "linear_regression", boom)
    code, res = call(request(tmp), e)
    assert code == 0 and res["ok"] is False and res["error_code"] == "training_error"
    assert "no converge" in res["error"]
    assert not (tmp / "out" / "model.joblib").exists()
    captured = capsys.readouterr()
    assert "ruido de una librería" in captured.err
    assert "ruido" not in captured.out


def test_library_prints_during_a_successful_run_go_to_stderr(env, monkeypatch, capsys):
    tmp, e = env

    def chatty(df, target, params):
        print("época 1/100")
        return SimpleNamespace(bundle={"m": 1}, metrics={"n": np.int64(7), "loss": np.float32(0.5)})

    monkeypatch.setitem(TRAINERS, "linear_regression", chatty)
    code, res = call(request(tmp), e)
    assert code == 0 and res["metrics"] == {"n": 7, "loss": 0.5}
    assert "época" not in capsys.readouterr().out


@pytest.mark.parametrize(
    "mutation",
    [
        {"algorithm": "no_existe"},
        {"attempt": 0},
        {"attempt": True},
        {"job_id": ""},
        {"params": []},
        {"params": {"target": 5}},
        {"params": {"target": "y", "max_iter": 10}},  # no permitido en linear_regression
        {"output_dir": None},
    ],
)
def test_protocol_violations_exit_2_with_runner_crashed(env, mutation):
    tmp, e = env
    code, res = call(request(tmp, **mutation), e)
    assert code == 2 and res == {"ok": False, "error_code": "runner_crashed", "error": res["error"]}


@pytest.mark.parametrize("raw", ["", "no es json", "[1,2]"])
def test_garbage_stdin_exits_2(env, raw):
    _, e = env
    code, res = call(raw, e)
    assert code == 2 and res["error_code"] == "runner_crashed"


def test_load_dataset_rejects_escape_and_reads_jsonl(tmp_path):
    (tmp_path / "a.jsonl").write_text('{"x":1}\n{"x":2}\n')
    assert len(load_dataset(tmp_path, "a.jsonl")) == 2
    with pytest.raises(ValueError):
        load_dataset(tmp_path, "../x.csv")


def test_real_subprocess_speaks_the_protocol(env):
    tmp, e = env
    proc = subprocess.run(
        [sys.executable, "-m", "storm.worker.run"],
        input=json.dumps(request(tmp)),
        capture_output=True,
        text=True,
        env={**os.environ, **e},
        timeout=120,
    )
    assert proc.returncode == 0, proc.stderr
    lines = proc.stdout.splitlines()
    assert len(lines) == 1 and json.loads(lines[0])["ok"] is True
    events = [json.loads(l)["event"] for l in proc.stderr.splitlines() if l.startswith("{")]
    assert events == ["runner_start", "runner_done"]
    assert (tmp / "out" / "model.joblib").is_file()


def test_real_subprocess_with_garbage_exits_2(env):
    _, e = env
    proc = subprocess.run(
        [sys.executable, "-m", "storm.worker.run"],
        input="basura", capture_output=True, text=True, env={**os.environ, **e}, timeout=60,
    )
    assert proc.returncode == 2
    assert json.loads(proc.stdout)["error_code"] == "runner_crashed"


# --- los otros tres algoritmos, por el camino REAL (runner) --------------------------------------
# Antes solo se probaban a través de `training_tasks` (código heredado de Ray, retirado en el Bloque 5).


def test_tfidf_logreg_trains_through_the_runner_and_the_model_predicts(env):
    tmp, e = env
    pd.DataFrame(
        {
            "title": ["stocks market", "football match"] * 20,
            "description": ["oil shares profit", "goal team coach"] * 20,
            "label": [1, 2] * 20,
        }
    ).to_csv(tmp / "datasets" / "news.csv", index=False)
    code, res = call(request(tmp, algorithm="tfidf_logreg", dataset_path="news.csv",
                             params={"target": "label"}), e)
    assert code == 0 and res["ok"] is True, res
    assert res["metrics"]["accuracy"] == 1.0
    bundle = joblib.load(tmp / "out" / res["artifact_file"])
    assert bundle["model"] is not None and bundle["features"]


def test_kmeans_trains_through_the_runner(env):
    tmp, e = env
    pd.DataFrame({"x": [0.0, 0.1, 10.0, 10.1] * 10, "y": [0.0, 0.2, 10.0, 10.2] * 10}).to_csv(
        tmp / "datasets" / "pts.csv", index=False
    )
    code, res = call(request(tmp, algorithm="kmeans", dataset_path="pts.csv",
                             params={"features": ["x", "y"], "n_clusters": 2}), e)
    assert code == 0 and res["ok"] is True, res
    assert res["metrics"]["n_clusters"] == 2
    assert (tmp / "out" / res["artifact_file"]).is_file()


def test_mlp_trains_through_the_runner(env):
    import warnings

    tmp, e = env
    rows = [[i % 2, *([200 if i % 2 == 0 else 0] * 4 + [0 if i % 2 == 0 else 200] * 4)] for i in range(60)]
    pd.DataFrame(rows, columns=["label", *[f"pixel{i}" for i in range(8)]]).to_csv(
        tmp / "datasets" / "digits.csv", index=False
    )
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        code, res = call(request(tmp, algorithm="mlp", dataset_path="digits.csv",
                                 params={"target": "label", "hidden_layer_size": 8, "max_iter": 100}), e)
    assert code == 0 and res["ok"] is True, res
    assert res["metrics"]["n_classes"] == 2
    assert (tmp / "out" / res["artifact_file"]).is_file()

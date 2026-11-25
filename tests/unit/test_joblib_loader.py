import joblib
import pandas as pd
import pytest
from sklearn.linear_model import LinearRegression

from storm.application.interfaces.model_loader import ArtifactUnavailable
from storm.infrastructure.storage.filesystem_artifact_store import (
    FilesystemArtifactStore,
)
from storm.serving.joblib_loader import JoblibModelLoader

KEY = "models/j-1/model.joblib"


@pytest.fixture
def setup(tmp_path):
    root = tmp_path / "artifacts"
    store = FilesystemArtifactStore(root)
    return root, JoblibModelLoader(store)


def write_bundle(root):
    X = pd.DataFrame({"a": [1.0, 2.0, 3.0, 4.0], "b": [0.0, 1.0, 0.0, 1.0]})
    model = LinearRegression().fit(X, [2 * a + b for a, b in zip(X["a"], X["b"])])
    path = root / KEY
    path.parent.mkdir(parents=True)
    joblib.dump({"model": model, "features": ["a", "b"], "target": "y"}, path)


def test_loads_and_predicts(setup):
    root, loader = setup
    write_bundle(root)
    loaded = loader.load(KEY)
    assert loaded.features == ["a", "b"]
    assert loaded.predict({"b": 1.0, "a": 5.0}) == pytest.approx(11.0)


def test_missing_artifact_is_unavailable(setup):
    _, loader = setup
    with pytest.raises(ArtifactUnavailable):
        loader.load(KEY)


def test_corrupt_artifact_is_unavailable(setup):
    root, loader = setup
    path = root / KEY
    path.parent.mkdir(parents=True)
    path.write_bytes(b"no es un joblib")
    with pytest.raises(ArtifactUnavailable):
        loader.load(KEY)


def test_loader_numeric_flag(setup):
    root, loader = setup
    write_bundle(root)
    assert loader.load(KEY).numeric is True

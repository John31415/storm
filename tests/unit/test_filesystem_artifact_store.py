import pytest

from storm.application.interfaces.artifact_store import (
    ArtifactAlreadyExists,
    ArtifactNotFound,
    InvalidArtifactKey,
)
from storm.infrastructure.storage.filesystem_artifact_store import (
    FilesystemArtifactStore,
)

KEY = "models/j-1/model.joblib"


@pytest.fixture
def store(tmp_path):
    return FilesystemArtifactStore(tmp_path / "artifacts")


@pytest.fixture
def source(tmp_path):
    path = tmp_path / "local.joblib"
    path.write_bytes(b"model-v1")
    return path


def leftovers(store):
    return list(store._root.rglob(".tmp-*"))


def test_save_returns_key_and_stores_content(store, source):
    assert store.save(KEY, source) == KEY
    assert store.open_local(KEY).read_bytes() == b"model-v1"


def test_open_local_returns_readable_path(store, source):
    store.save(KEY, source)
    path = store.open_local(KEY)
    assert path.is_file() and path.name == "model.joblib"


def test_exists(store, source):
    assert store.exists(KEY) is False
    store.save(KEY, source)
    assert store.exists(KEY) is True


def test_save_does_not_overwrite(store, source, tmp_path):
    store.save(KEY, source)
    other = tmp_path / "other.joblib"
    other.write_bytes(b"model-v2")
    with pytest.raises(ArtifactAlreadyExists):
        store.save(KEY, other)
    assert store.open_local(KEY).read_bytes() == b"model-v1"


def test_no_temp_files_after_success(store, source):
    store.save(KEY, source)
    assert leftovers(store) == []


def test_no_temp_files_after_rejected_duplicate(store, source):
    store.save(KEY, source)
    with pytest.raises(ArtifactAlreadyExists):
        store.save(KEY, source)
    assert leftovers(store) == []


def test_missing_source_raises(store, tmp_path):
    with pytest.raises(FileNotFoundError):
        store.save(KEY, tmp_path / "no-existe.joblib")
    assert store.exists(KEY) is False


@pytest.mark.parametrize("bad", ["", "/etc/passwd", "../escape", "a/../../x"])
def test_invalid_keys_rejected(store, source, bad):
    with pytest.raises(InvalidArtifactKey):
        store.save(bad, source)


def test_open_local_missing_raises(store):
    with pytest.raises(ArtifactNotFound):
        store.open_local(KEY)

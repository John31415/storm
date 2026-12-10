import pytest

from storm.application.interfaces.model_repository import (
    ModelAlreadyExists,
    ModelNotFound,
)
from storm.infrastructure.storage.database import (
    create_session_factory,
    create_sqlite_engine,
)
from storm.infrastructure.storage.sqlite_model_repository import (
    SqliteModelRepository,
)


@pytest.fixture
def repo():
    engine = create_sqlite_engine("sqlite://")
    return SqliteModelRepository(create_session_factory(engine))


def create(repo, name="mpg", job_id="j-1", **kw):
    return repo.create(
        name=name,
        job_id=job_id,
        artifact_path=f"/a/{job_id}.joblib",
        metrics=kw.get("metrics", {"r2": 0.8}),
    )


def test_first_version_is_1_and_active(repo):
    m = create(repo)
    assert m.version == 1 and m.is_active is True
    assert repo.get(m.id) == m


def test_roundtrip_keeps_json_and_timezone(repo):
    m = create(repo, metrics={"r2": 0.8, "folds": [1, 2]})
    stored = repo.get(m.id)
    assert stored.metrics == {"r2": 0.8, "folds": [1, 2]}
    assert stored.created_at.tzinfo is not None


def test_versions_are_consecutive_per_name(repo):
    v1 = create(repo, "mpg", "j-1")
    v2 = create(repo, "mpg", "j-2")
    other = create(repo, "digits", "j-3")
    assert (v1.version, v2.version, other.version) == (1, 2, 1)


def test_new_version_replaces_active_but_keeps_history(repo):
    v1 = create(repo, "mpg", "j-1")
    v2 = create(repo, "mpg", "j-2")
    assert repo.get_active("mpg").id == v2.id
    assert repo.get(v1.id).is_active is False
    assert [m.version for m in repo.list_by_name("mpg")] == [1, 2]


def test_only_one_active_per_name_but_one_per_each_name(repo):
    create(repo, "mpg", "j-1")
    create(repo, "mpg", "j-2")
    create(repo, "digits", "j-3")
    actives = [m for m in repo.list() if m.is_active]
    assert sorted(m.name for m in actives) == ["digits", "mpg"]


def test_set_active_rollback(repo):
    v1 = create(repo, "mpg", "j-1")
    create(repo, "mpg", "j-2")
    restored = repo.set_active("mpg", v1.id)
    assert restored.is_active is True
    assert repo.get_active("mpg").id == v1.id
    assert sum(m.is_active for m in repo.list_by_name("mpg")) == 1


def test_set_active_unknown_model(repo):
    with pytest.raises(ModelNotFound):
        repo.set_active("mpg", "nope")


def test_set_active_wrong_name(repo):
    m = create(repo, "mpg", "j-1")
    with pytest.raises(ModelNotFound):
        repo.set_active("digits", m.id)


def test_same_job_cannot_create_two_models(repo):
    create(repo, "mpg", "j-1")
    with pytest.raises(ModelAlreadyExists):
        create(repo, "mpg", "j-1")


def test_get_active_missing_returns_none(repo):
    assert repo.get_active("nada") is None
    assert repo.get("nope") is None


def test_get_by_job_id(repo):
    m = create(repo, "mpg", "j-1")
    assert repo.get_by_job_id("j-1") == m
    assert repo.get_by_job_id("otro") is None

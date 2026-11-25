import pytest

from storm.application.interfaces.dataset_repository import DatasetAlreadyExists
from storm.domain.dataset import Dataset, DatasetFormat
from storm.infrastructure.storage.database import (
    create_session_factory,
    create_sqlite_engine,
)
from storm.infrastructure.storage.sqlite_dataset_repository import (
    SqliteDatasetRepository,
)


@pytest.fixture
def repo():
    engine = create_sqlite_engine("sqlite://")
    return SqliteDatasetRepository(create_session_factory(engine))


def make(name="auto-mpg", **kw) -> Dataset:
    defaults = dict(path=f"/data/{name}.csv", format=DatasetFormat.CSV, size_bytes=100)
    return Dataset(name=name, **{**defaults, **kw})


def test_roundtrip_preserves_entity(repo):
    ds = make()
    repo.add(ds)
    assert repo.get(ds.id) == ds


def test_roundtrip_keeps_utc_timezone(repo):
    ds = make()
    repo.add(ds)
    assert repo.get(ds.id).created_at.tzinfo is not None


def test_get_missing_returns_none(repo):
    assert repo.get("nope") is None
    assert repo.get_by_name("nope") is None


def test_get_by_name(repo):
    ds = make("spotify", format=DatasetFormat.JSONL)
    repo.add(ds)
    assert repo.get_by_name("spotify") == ds


def test_duplicate_name_rejected(repo):
    repo.add(make("x"))
    with pytest.raises(DatasetAlreadyExists):
        repo.add(make("x"))


def test_list_is_ordered_by_creation(repo):
    first, second = make("a"), make("b")
    repo.add(second)
    repo.add(first)
    assert [d.name for d in repo.list()] == ["a", "b"]

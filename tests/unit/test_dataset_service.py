import pytest

from storm.application.interfaces.dataset_repository import DatasetAlreadyExists
from storm.application.services.dataset_service import (
    DatasetFileNotFound,
    DatasetNotFound,
    DatasetService,
    InvalidDatasetPath,
    UnsupportedDatasetFormat,
)
from storm.domain.dataset import DatasetFormat
from storm.infrastructure.storage.database import (
    create_session_factory,
    create_sqlite_engine,
)
from storm.infrastructure.storage.sqlite_dataset_repository import (
    SqliteDatasetRepository,
)


@pytest.fixture
def root(tmp_path):
    path = tmp_path / "datasets"
    (path / "auto-mpg").mkdir(parents=True)
    return path


@pytest.fixture
def service(root):
    engine = create_sqlite_engine("sqlite://")
    repo = SqliteDatasetRepository(create_session_factory(engine))
    return DatasetService(repo, root)


def write(root, relative, content=b"a,b\n1,2\n"):
    path = root / relative
    path.write_bytes(content)
    return path


def test_register_csv_stores_size_and_relative_path(service, root):
    file = write(root, "auto-mpg/auto-mpg.csv")
    ds = service.register("auto-mpg", "auto-mpg/auto-mpg.csv")
    assert ds.format == DatasetFormat.CSV
    assert ds.path == "auto-mpg/auto-mpg.csv"
    assert ds.size_bytes == file.stat().st_size
    assert service.get(ds.id) == ds


def test_register_jsonl_format(service, root):
    write(root, "news.jsonl", b'{"a": 1}\n')
    assert service.register("news", "news.jsonl").format == DatasetFormat.JSONL


def test_extension_is_case_insensitive(service, root):
    write(root, "DATA.CSV")
    assert service.register("data", "DATA.CSV").format == DatasetFormat.CSV


def test_unsupported_extension(service, root):
    write(root, "notes.txt")
    with pytest.raises(UnsupportedDatasetFormat):
        service.register("notes", "notes.txt")


def test_missing_file(service):
    with pytest.raises(DatasetFileNotFound):
        service.register("x", "no-existe.csv")


def test_directory_is_not_a_dataset(service, root):
    (root / "dir.csv").mkdir()
    with pytest.raises(DatasetFileNotFound):
        service.register("x", "dir.csv")


@pytest.mark.parametrize("bad", ["", "/etc/passwd", "../x.csv", "a/../../x.csv"])
def test_invalid_paths_rejected(service, bad):
    with pytest.raises(InvalidDatasetPath):
        service.register("x", bad)


def test_symlink_escaping_root_rejected(service, root, tmp_path):
    outside = tmp_path / "outside.csv"
    outside.write_bytes(b"secret\n")
    (root / "link.csv").symlink_to(outside)
    with pytest.raises(InvalidDatasetPath):
        service.register("link", "link.csv")


def test_duplicate_name_rejected(service, root):
    write(root, "a.csv")
    write(root, "b.csv")
    service.register("same", "a.csv")
    with pytest.raises(DatasetAlreadyExists):
        service.register("same", "b.csv")
    assert len(service.list()) == 1


def test_get_missing_raises(service):
    with pytest.raises(DatasetNotFound):
        service.get("nope")


def test_list_returns_registered(service, root):
    write(root, "a.csv")
    write(root, "b.csv")
    service.register("a", "a.csv")
    service.register("b", "b.csv")
    assert {d.name for d in service.list()} == {"a", "b"}


def test_empty_name_rejected_and_nothing_persisted(service, root):
    write(root, "a.csv")
    with pytest.raises(ValueError):
        service.register("  ", "a.csv")
    assert service.list() == []

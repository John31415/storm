import pytest

from storm.domain.dataset import Dataset, DatasetFormat


def test_valid_dataset():
    ds = Dataset(
        name="auto-mpg",
        path="/data/auto-mpg.csv",
        format=DatasetFormat.CSV,
        size_bytes=1000,
    )
    assert ds.id and ds.created_at


def test_empty_name_rejected():
    with pytest.raises(ValueError):
        Dataset(name="  ", path="/x", format=DatasetFormat.CSV, size_bytes=1)


def test_negative_size_rejected():
    with pytest.raises(ValueError):
        Dataset(name="x", path="/x", format=DatasetFormat.CSV, size_bytes=-1)

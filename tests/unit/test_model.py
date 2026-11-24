import pytest

from storm.domain.model import Model


def new_model(**kw) -> Model:
    defaults = dict(name="mpg", version=1, job_id="j-1", artifact_path="/a/m.joblib")
    return Model(**{**defaults, **kw})


def test_new_model_is_inactive():
    assert new_model().is_active is False


def test_activate_returns_copy():
    m = new_model()
    active = m.activate()
    assert active.is_active is True
    assert m.is_active is False


def test_deactivate():
    assert new_model().activate().deactivate().is_active is False


def test_invalid_version_rejected():
    with pytest.raises(ValueError):
        new_model(version=0)


def test_empty_name_rejected():
    with pytest.raises(ValueError):
        new_model(name="")

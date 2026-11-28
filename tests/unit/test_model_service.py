import pytest

from storm.application.interfaces.model_repository import ModelNotFound
from storm.application.services.model_service import ModelService
from storm.domain.job import Algorithm, Job
from storm.infrastructure.storage.database import (
    create_session_factory,
    create_sqlite_engine,
)
from storm.infrastructure.storage.sqlite_job_repository import SqliteJobRepository
from storm.infrastructure.storage.sqlite_model_repository import SqliteModelRepository


@pytest.fixture
def repos():
    factory = create_session_factory(create_sqlite_engine("sqlite://"))
    return SqliteModelRepository(factory), SqliteJobRepository(factory)


def test_algorithm_comes_from_the_origin_job(repos):
    models, jobs = repos
    job = Job(dataset_id="d", algorithm=Algorithm.KMEANS)
    jobs.add(job)
    models.create("spotify-kmeans", job.id, "models/x/model.joblib", {})
    [view] = ModelService(models, jobs).list()
    assert view.algorithm == Algorithm.KMEANS
    assert view.model.name == "spotify-kmeans"


def test_missing_origin_job_gives_none(repos):
    models, jobs = repos
    models.create("huérfano", "ghost-job", "models/x/model.joblib", {})
    [view] = ModelService(models, jobs).list()
    assert view.algorithm is None


def test_get_describes_one_model(repos):
    models, jobs = repos
    job = Job(dataset_id="d", algorithm=Algorithm.MLP)
    jobs.add(job)
    model = models.create("digits-mlp", job.id, "models/x/model.joblib", {})
    assert ModelService(models, jobs).get(model.id).algorithm == Algorithm.MLP


def test_get_unknown_model_raises(repos):
    models, jobs = repos
    with pytest.raises(ModelNotFound):
        ModelService(models, jobs).get("nope")


def test_list_filters_by_name(repos):
    models, jobs = repos
    first = Job(dataset_id="d", algorithm=Algorithm.MLP)
    second = Job(dataset_id="d", algorithm=Algorithm.KMEANS)
    jobs.add(first)
    jobs.add(second)
    models.create("a", first.id, "models/1/model.joblib", {})
    models.create("b", second.id, "models/2/model.joblib", {})
    views = ModelService(models, jobs).list("b")
    assert [v.model.name for v in views] == ["b"]

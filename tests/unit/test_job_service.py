import pytest

from storm.application.services.dataset_service import DatasetNotFound, DatasetService
from storm.application.services.job_service import (
    AlgorithmNotAvailable,
    InvalidJobParams,
    JobNotFound,
    JobService,
    SubmissionFailed,
)
from storm.domain.job import JobErrorCode, JobStatus
from storm.infrastructure.cluster.fake_cluster import FakeCluster


@pytest.fixture
def env(tmp_path):
    root = tmp_path / "datasets"
    root.mkdir()
    (root / "mpg.csv").write_bytes(b"a,b\n1,2\n")
    cluster = FakeCluster()
    datasets = DatasetService(cluster.datasets, root)
    dataset = datasets.register("auto-mpg", "mpg.csv")
    service = JobService(cluster.jobs, datasets)
    return service, cluster, dataset


def create(env, **kw):
    service, _, dataset = env
    args = dict(dataset_id=dataset.id, algorithm="linear_regression", target="mpg")
    return service.create_job(**{**args, **kw})


def test_create_persists_pending_job_in_the_cluster(env):
    _, cluster, _ = env
    job = create(env)
    assert job.status == JobStatus.PENDING
    assert (job.attempt, job.worker, job.error_code) == (0, None, None)
    assert cluster.jobs.get(job.id) == job


def test_stored_params_include_target(env):
    job = create(env, params={"test_size": 0.3})
    assert job.params == {"target": "mpg", "test_size": 0.3}


def test_unknown_dataset(env):
    service, *_ = env
    with pytest.raises(DatasetNotFound):
        service.create_job("nope", "linear_regression", "mpg")


def test_unavailable_algorithm(env):
    with pytest.raises(AlgorithmNotAvailable):
        create(env, algorithm="no_existe")


def test_blank_target_or_target_in_params_rejected(env):
    with pytest.raises(InvalidJobParams):
        create(env, target="  ")
    with pytest.raises(InvalidJobParams):
        create(env, params={"target": "x"})


def test_no_job_persisted_when_validation_fails(env):
    service, *_ = env
    with pytest.raises(AlgorithmNotAvailable):
        create(env, algorithm="no_existe")
    assert service.list_jobs() == []


def test_get_unknown_job(env):
    service, *_ = env
    with pytest.raises(JobNotFound):
        service.get_job("nope")


def test_reading_a_job_never_changes_it(env):
    service, *_ = env
    job = create(env)
    assert service.get_job(job.id) == service.get_job(job.id) == job


def test_job_shows_what_the_cluster_reports(env):
    service, cluster, _ = env
    job = create(env)
    cluster.run(job.id, worker="n3")
    running = service.get_job(job.id)
    assert (running.status, running.attempt, running.worker) == (
        JobStatus.RUNNING,
        1,
        "n3",
    )
    cluster.finish(job.id, key="models/j/1/model.joblib", r2=0.9)
    done = service.get_job(job.id)
    assert done.status == JobStatus.SUCCEEDED and done.metrics == {"r2": 0.9}
    assert cluster.models.get(done.model_id).job_id == job.id


def test_failed_job_exposes_text_and_stable_code(env):
    service, cluster, _ = env
    job = create(env)
    cluster.fail(job.id, "sin datos", JobErrorCode.DATASET_UNAVAILABLE)
    failed = service.get_job(job.id)
    assert failed.status == JobStatus.FAILED
    assert failed.error == "sin datos"
    assert failed.error_code is JobErrorCode.DATASET_UNAVAILABLE
    assert cluster.models.list() == []


def test_list_jobs_in_creation_order_and_models_are_versioned(env):
    service, cluster, _ = env
    first, second = create(env), create(env)
    cluster.finish(first.id)
    cluster.finish(second.id, key="models/k2/model.joblib")
    assert [j.id for j in service.list_jobs()] == [first.id, second.id]
    assert sorted(m.version for m in cluster.models.list()) == [1, 2]
    assert cluster.models.get_active("auto-mpg-linear_regression").job_id == second.id


def test_cluster_unavailable_raises_submission_failed_and_creates_no_job(env):
    service, cluster, _ = env
    cluster.available = False
    with pytest.raises(SubmissionFailed) as info:
        create(env)
    assert info.value.job_id
    cluster.available = True
    assert service.list_jobs() == []


def test_kmeans_without_target_is_accepted(env):
    assert create(env, algorithm="kmeans", target=None).params == {}


def test_kmeans_with_target_is_rejected(env):
    with pytest.raises(InvalidJobParams):
        create(env, algorithm="kmeans", target="x")


def test_regression_without_target_is_rejected(env):
    with pytest.raises(InvalidJobParams):
        create(env, target=None)


def test_mlp_requires_target(env):
    with pytest.raises(InvalidJobParams):
        create(env, algorithm="mlp", target=None)
    assert create(env, algorithm="mlp", target="label").params["target"] == "label"


@pytest.mark.parametrize(
    "params", [{"max_iter": 0}, {"alpha": 1}, {"test_size": "0.3"}]
)
def test_invalid_params_rejected_before_reaching_the_cluster(env, params):
    service, *_ = env
    with pytest.raises(InvalidJobParams):
        create(env, algorithm="mlp", target="label", params=params)
    assert service.list_jobs() == []

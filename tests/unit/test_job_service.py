import pytest

from storm.application.interfaces.executor import (
    ExecutionFailed,
    ExecutionNotFinished,
    ExecutionStatus,
    Executor,
    UnknownExecution,
)
from storm.application.services.dataset_service import DatasetNotFound, DatasetService
from storm.application.services.job_service import (
    AlgorithmNotAvailable,
    InvalidJobParams,
    JobNotFound,
    JobService,
    SubmissionFailed,
)
from storm.domain.job import JobStatus
from storm.infrastructure.storage.database import (
    create_session_factory,
    create_sqlite_engine,
)
from storm.infrastructure.storage.sqlite_dataset_repository import (
    SqliteDatasetRepository,
)
from storm.infrastructure.storage.sqlite_job_repository import SqliteJobRepository
from storm.infrastructure.storage.sqlite_model_repository import SqliteModelRepository
from fakes import FakeExecutor


@pytest.fixture
def env(tmp_path):
    root = tmp_path / "datasets"
    root.mkdir()
    (root / "mpg.csv").write_bytes(b"a,b\n1,2\n")
    factory = create_session_factory(create_sqlite_engine("sqlite://"))
    datasets = DatasetService(SqliteDatasetRepository(factory), root)
    dataset = datasets.register("auto-mpg", "mpg.csv")
    executor = FakeExecutor()
    models = SqliteModelRepository(factory)
    service = JobService(SqliteJobRepository(factory), models, datasets, executor)
    return service, executor, models, dataset


def create(env, **kw):
    service, _, _, dataset = env
    args = dict(dataset_id=dataset.id, algorithm="linear_regression", target="mpg")
    return service.create_job(**{**args, **kw})


def test_create_persists_pending_job_with_execution(env):
    service, executor, _, _ = env
    job = create(env)
    assert job.status == JobStatus.PENDING
    assert job.execution_id == "exec-1"
    assert len(executor.submitted) == 1


def test_payload_sent_to_executor(env):
    _, executor, _, _ = env
    job = create(env, params={"test_size": 0.3})
    task, payload = executor.submitted[0]
    assert task == "linear_regression"
    assert payload == {
        "job_id": job.id,
        "dataset_path": "mpg.csv",
        "target": "mpg",
        "params": {"test_size": 0.3},
    }
    assert job.params == {"target": "mpg", "test_size": 0.3}


def test_unknown_dataset(env):
    service, *_ = env
    with pytest.raises(DatasetNotFound):
        service.create_job("nope", "linear_regression", "mpg")


@pytest.mark.parametrize("algorithm", ["no_existe"])
def test_unavailable_algorithm(env, algorithm):
    with pytest.raises(AlgorithmNotAvailable):
        create(env, algorithm=algorithm)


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


def test_running_execution_moves_job_to_running(env):
    service, *_ = env
    job = create(env)
    assert service.get_job(job.id).status == JobStatus.RUNNING


def test_succeeded_execution_creates_model_and_marks_job(env):
    service, executor, models, _ = env
    job = create(env)
    executor.finish("exec-1", key="models/j/model.joblib", r2=0.9)
    done = service.get_job(job.id)
    assert done.status == JobStatus.SUCCEEDED
    assert done.metrics == {"r2": 0.9}
    model = models.get(done.model_id)
    assert model.name == "auto-mpg-linear_regression"
    assert model.artifact_path == "models/j/model.joblib"
    assert model.job_id == job.id and model.is_active


def test_failed_execution_marks_job_failed(env):
    service, executor, models, _ = env
    job = create(env)
    executor.fail("exec-1", "sin datos")
    failed = service.get_job(job.id)
    assert failed.status == JobStatus.FAILED
    assert "sin datos" in failed.error
    assert models.list() == []


def test_repeated_sync_does_not_duplicate_model(env):
    service, executor, models, _ = env
    job = create(env)
    executor.finish("exec-1")
    first = service.get_job(job.id)
    second = service.get_job(job.id)
    assert first.model_id == second.model_id
    assert len(models.list()) == 1


def test_terminal_jobs_are_not_polled_again(env):
    service, executor, *_ = env
    job = create(env)
    executor.finish("exec-1")
    service.get_job(job.id)
    polls = executor.polls
    service.get_job(job.id)
    assert executor.polls == polls


def test_recovers_model_created_before_job_was_marked(env):
    service, executor, models, _ = env
    job = create(env)
    service.get_job(job.id)  # RUNNING
    orphan = models.create(
        "auto-mpg-linear_regression", job.id, "models/j/m.joblib", {"r2": 0.8}
    )
    executor.finish("exec-1")
    done = service.get_job(job.id)
    assert done.status == JobStatus.SUCCEEDED
    assert done.model_id == orphan.id
    assert len(models.list()) == 1


def test_lost_execution_marks_job_failed(env):
    service, executor, *_ = env
    job = create(env)
    del executor.statuses["exec-1"]
    lost = service.get_job(job.id)
    assert lost.status == JobStatus.FAILED
    assert "perdida" in lost.error


def test_list_jobs_syncs_and_versions_models(env):
    service, executor, models, _ = env
    first, second = create(env), create(env)
    executor.finish("exec-1")
    executor.finish("exec-2")
    jobs = service.list_jobs()
    assert {j.status for j in jobs} == {JobStatus.SUCCEEDED}
    versions = sorted(m.version for m in models.list())
    assert versions == [1, 2]
    assert models.get_active("auto-mpg-linear_regression").job_id == second.id


def test_submit_failure_marks_job_failed_and_raises(env):
    service, executor, models, _ = env

    def boom(task_name, payload):
        raise RuntimeError("ray caído")

    executor.submit = boom
    with pytest.raises(SubmissionFailed) as info:
        create(env)
    [job] = service.list_jobs()
    assert info.value.job_id == job.id
    assert job.status == JobStatus.FAILED
    assert "ray caído" in job.error
    assert job.execution_id is None
    assert models.list() == []


def test_kmeans_without_target_is_accepted(env):
    job = create(env, algorithm="kmeans", target=None)
    _, executor, _, _ = env
    assert executor.submitted[0][1]["target"] is None
    assert job.params == {}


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


def test_error_text_is_stripped_of_ansi_codes(env):
    service, executor, *_ = env
    job = create(env)
    executor.fail("exec-1", "\x1b[36mray::_run_task()\x1b[39m falló")
    failed = service.get_job(job.id)
    assert failed.error == "ray::_run_task() falló"


@pytest.mark.parametrize(
    "params", [{"max_iter": 0}, {"alpha": 1}, {"test_size": "0.3"}]
)
def test_invalid_params_rejected_before_persisting_or_submitting(env, params):
    service, executor, _, _ = env
    with pytest.raises(InvalidJobParams):
        create(env, algorithm="mlp", target="label", params=params)
    assert service.list_jobs() == []
    assert executor.submitted == []


def test_queued_execution_keeps_job_pending(env):
    service, executor, *_ = env
    job = create(env)
    executor.statuses["exec-1"] = ExecutionStatus.QUEUED
    assert service.get_job(job.id).status == JobStatus.PENDING
    executor.statuses["exec-1"] = ExecutionStatus.RUNNING
    assert service.get_job(job.id).status == JobStatus.RUNNING


def test_running_job_does_not_regress_when_executor_says_queued(env):
    service, executor, *_ = env
    job = create(env)
    assert service.get_job(job.id).status == JobStatus.RUNNING
    executor.statuses["exec-1"] = ExecutionStatus.QUEUED
    assert service.get_job(job.id).status == JobStatus.RUNNING


def test_queued_job_can_finish_without_passing_through_running(env):
    service, executor, *_ = env
    job = create(env)
    executor.statuses["exec-1"] = ExecutionStatus.QUEUED
    assert service.get_job(job.id).status == JobStatus.PENDING
    executor.finish("exec-1")
    assert service.get_job(job.id).status == JobStatus.SUCCEEDED

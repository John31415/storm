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


class FakeExecutor(Executor):
    def __init__(self):
        self.submitted = []
        self.statuses = {}
        self.results = {}
        self.polls = 0

    def connect(self): ...
    def disconnect(self): ...

    def submit(self, task_name, payload):
        execution_id = f"exec-{len(self.submitted) + 1}"
        self.submitted.append((task_name, payload))
        self.statuses[execution_id] = ExecutionStatus.RUNNING
        return execution_id

    def get_status(self, execution_id):
        self.polls += 1
        if execution_id not in self.statuses:
            raise UnknownExecution(execution_id)
        return self.statuses[execution_id]

    def get_result(self, execution_id):
        status = self.statuses[execution_id]
        if status == ExecutionStatus.RUNNING:
            raise ExecutionNotFinished(execution_id)
        if status == ExecutionStatus.FAILED:
            raise ExecutionFailed(self.results[execution_id])
        return self.results[execution_id]

    def finish(self, execution_id, key="models/x/model.joblib", r2=0.8):
        self.statuses[execution_id] = ExecutionStatus.SUCCEEDED
        self.results[execution_id] = {"artifact_key": key, "metrics": {"r2": r2}}

    def fail(self, execution_id, message="boom"):
        self.statuses[execution_id] = ExecutionStatus.FAILED
        self.results[execution_id] = message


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


@pytest.mark.parametrize("algorithm", ["kmeans", "no_existe"])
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
        create(env, algorithm="kmeans")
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
    with pytest.raises(SubmissionFailed):
        create(env)
    [job] = service.list_jobs()
    assert job.status == JobStatus.FAILED
    assert "ray caído" in job.error
    assert job.execution_id is None
    assert models.list() == []

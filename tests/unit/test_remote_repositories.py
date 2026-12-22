from datetime import timezone

import pytest

from fake_meta import FakeMeta
from storm.application.interfaces.cluster import ClusterUnavailable
from storm.application.interfaces.dataset_repository import DatasetAlreadyExists
from storm.application.interfaces.job_repository import JobAlreadyExists
from storm.application.interfaces.model_repository import ModelNotFound
from storm.application.services.job_service import JobService, SubmissionFailed
from storm.domain.dataset import Dataset, DatasetFormat
from storm.domain.job import Algorithm, Job, JobStatus
from storm.domain.worker import WorkerStatus
from storm.infrastructure.cluster.meta_client import MetaClient, parse_peers
from storm.infrastructure.cluster.remote import (
    ClusterRejected,
    NotSupportedByCluster,
    RemoteDatasetRepository,
    RemoteJobRepository,
    RemoteModelRepository,
    RemoteWorkerDirectory,
    UnexpectedClusterError,
    parse_time,
)


@pytest.fixture
def meta():
    m = FakeMeta(n=3)
    yield m
    m.close()


@pytest.fixture
def mc(meta):
    return MetaClient(
        parse_peers(meta.peers(), "n0"), "tok",
        attempt_timeout_s=0.3, deadline_s=1.0, pause_s=0.02,
    )


def ds(name="iris", **kw) -> Dataset:
    return Dataset(name=name, path=f"{name}.csv", format=DatasetFormat.CSV, size_bytes=5, **kw)


def test_parse_time_accepts_go_nanoseconds():
    t = parse_time("2026-12-20T10:00:00.123456789Z")
    assert t.tzinfo is not None and t.utcoffset() == timezone.utc.utcoffset(None)
    assert t.microsecond == 123456
    assert parse_time(None) is None


def test_job_add_returns_what_meta_stored_and_get_roundtrips(meta, mc):
    datasets = RemoteDatasetRepository(mc)
    d = ds()
    datasets.add(d)
    jobs = RemoteJobRepository(mc)
    job = Job(dataset_id=d.id, algorithm=Algorithm.MLP, params={"target": "y"})
    stored = jobs.add(job)
    assert stored.id == job.id and stored.status == JobStatus.PENDING
    assert stored.created_at.microsecond == 123456  # la hora la pone meta
    assert jobs.get(job.id).params == {"target": "y"}
    assert [j.id for j in jobs.list()] == [job.id]
    assert jobs.get("no-existe") is None


def test_job_add_conflict_maps_to_JobAlreadyExists(meta, mc):
    datasets, jobs = RemoteDatasetRepository(mc), RemoteJobRepository(mc)
    d = ds()
    datasets.add(d)
    job = Job(dataset_id=d.id, algorithm=Algorithm.MLP, params={"target": "y"})
    jobs.add(job)
    other = Job(id=job.id, dataset_id=d.id, algorithm=Algorithm.KMEANS)
    with pytest.raises(JobAlreadyExists):
        jobs.add(other)


def test_unknown_dataset_is_a_bug_not_a_user_error(meta, mc):
    with pytest.raises(UnexpectedClusterError):
        RemoteJobRepository(mc).add(Job(dataset_id="x", algorithm=Algorithm.MLP))


def test_queue_full_through_JobService_is_submission_failed_and_creates_nothing(meta, mc):
    datasets = RemoteDatasetRepository(mc)
    d = ds()
    datasets.add(d)
    meta.queue_max = 0

    class Svc:  # DatasetService mínimo: solo `get`
        def get(self, _id):
            return d

    service = JobService(RemoteJobRepository(mc), Svc())  # type: ignore[arg-type]
    with pytest.raises(SubmissionFailed) as e:
        service.create_job(d.id, "kmeans")
    assert isinstance(e.value.__cause__, ClusterRejected)
    assert e.value.job_id and meta.jobs == {}


def test_unknown_outcome_through_JobService_keeps_job_id_and_job_may_exist(meta, mc):
    datasets = RemoteDatasetRepository(mc)
    d = ds()
    datasets.add(d)

    class Svc:
        def get(self, _id):
            return d

    tight = MetaClient(parse_peers(meta.peers(), "n0"), "tok", deadline_s=0.3, pause_s=0.02)
    service = JobService(RemoteJobRepository(tight), Svc())  # type: ignore[arg-type]
    meta.no_quorum_after_apply = 10_000  # aplica SIEMPRE y nunca contesta bien
    with pytest.raises(SubmissionFailed) as e:
        service.create_job(d.id, "kmeans")
    assert "desconocido" in str(e.value)
    assert e.value.job_id in meta.jobs  # el job existe: GET /jobs/{job_id} lo resuelve


def test_job_state_transitions_are_not_supported(mc):
    with pytest.raises(NotSupportedByCluster):
        RemoteJobRepository(mc).update_if_status(Job(dataset_id="d", algorithm=Algorithm.MLP), JobStatus.PENDING)
    with pytest.raises(NotSupportedByCluster):
        RemoteModelRepository(mc).create("n", "j", "p", {})


def test_models_read_and_artifact_is_parsed(meta, mc):
    m1 = meta.add_model("iris-mlp", 1, "j1", active=False)
    m2 = meta.add_model("iris-mlp", 2, "j2", active=True)
    meta.add_model("other", 1, "j3", active=True)
    models = RemoteModelRepository(mc)
    got = models.get(m2)
    assert got.algorithm == "mlp" and got.is_active
    assert got.artifact.checksum == "sha256:" + "ab" * 32
    assert got.artifact.replicas == ("n1", "n2", "n3")
    assert [m.version for m in models.list_by_name("iris-mlp")] == [1, 2]
    assert models.get_active("iris-mlp").id == m2
    assert models.get_by_job_id("j1").id == m1
    assert models.get("nope") is None


def test_set_active_switches_exactly_one(meta, mc):
    m1 = meta.add_model("iris-mlp", 1, "j1", active=True)
    m2 = meta.add_model("iris-mlp", 2, "j2", active=False)
    models = RemoteModelRepository(mc)
    models.set_active("iris-mlp", m2)
    assert [m.id for m in models.list_by_name("iris-mlp") if m.is_active] == [m2]
    models.set_active("iris-mlp", m2)  # idempotente
    models.set_active("iris-mlp", m1)  # rollback
    assert models.get_active("iris-mlp").id == m1


def test_set_active_with_wrong_name_does_not_touch_meta_state(meta, mc):
    m1 = meta.add_model("iris-mlp", 1, "j1", active=False)
    models = RemoteModelRepository(mc)
    with pytest.raises(ModelNotFound):
        models.set_active("otro-nombre", m1)
    assert meta.count("POST", "/v1/models") == 0  # ni siquiera se llamó a activate
    with pytest.raises(ModelNotFound):
        models.set_active("iris-mlp", "no-existe")


def test_dataset_registration_with_replicas_and_duplicates(meta, mc):
    repo = RemoteDatasetRepository(mc)
    d = ds(checksum="sha256:" + "cd" * 32, blob_key="datasets/x/data", replicas=("n1", "n2", "n3"))
    stored = repo.add(d)
    assert stored.replicas == ("n1", "n2", "n3") and stored.blob_key == "datasets/x/data"
    assert repo.get(d.id).checksum == d.checksum
    assert repo.get_by_name("iris").id == d.id
    with pytest.raises(DatasetAlreadyExists):
        repo.add(ds("iris"))  # mismo nombre, otro id
    assert repo.get("nope") is None


def test_dataset_with_too_few_replicas_is_rejected_by_meta(mc):
    repo = RemoteDatasetRepository(mc)
    bad = ds("x", checksum="sha256:" + "cd" * 32, blob_key="datasets/y/data", replicas=("n1", "n2"))
    with pytest.raises(UnexpectedClusterError):  # 422 insufficient_replicas: defecto del api
        repo.add(bad)


def test_dataset_retry_after_lost_response_is_idempotent(meta, mc):
    repo = RemoteDatasetRepository(mc)
    d = ds()
    meta.no_quorum_after_apply = 1
    repo.add(d)  # el primer intento aplica y pierde la respuesta; el segundo ve 200
    assert len(meta.datasets) == 1


def test_workers_follow_v1_shape(mc):
    (w,) = RemoteWorkerDirectory(mc).list_workers()
    assert (w.hostname, w.status, w.cpus_total) == ("n1", WorkerStatus.ALIVE, 2.0)


def test_unreachable_cluster_raises_ClusterUnavailable(meta):
    for i in range(3):
        meta.stop(i)
    c = MetaClient(parse_peers("n0=127.0.0.1:1", "n0"), "tok", deadline_s=0.2, pause_s=0.02)
    with pytest.raises(ClusterUnavailable):
        RemoteJobRepository(c).list()

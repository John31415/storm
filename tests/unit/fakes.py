from storm.application.interfaces.executor import (
    ExecutionFailed,
    ExecutionNotFinished,
    ExecutionStatus,
    Executor,
    UnknownExecution,
)
from storm.domain.worker import WorkerInfo, WorkerStatus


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
        if status in (ExecutionStatus.RUNNING, ExecutionStatus.QUEUED):
            raise ExecutionNotFinished(execution_id)
        if status == ExecutionStatus.FAILED:
            raise ExecutionFailed(self.results[execution_id])
        return self.results[execution_id]

    def list_workers(self):
        return [
            WorkerInfo("w1", WorkerStatus.ALIVE, 2.0),
            WorkerInfo("w1", WorkerStatus.DEAD, 0.0),
        ]

    def finish(self, execution_id, key="models/x/model.joblib", r2=0.8):
        self.statuses[execution_id] = ExecutionStatus.SUCCEEDED
        self.results[execution_id] = {"artifact_key": key, "metrics": {"r2": r2}}

    def fail(self, execution_id, message="boom"):
        self.statuses[execution_id] = ExecutionStatus.FAILED
        self.results[execution_id] = message

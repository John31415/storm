import socket
from storm.infrastructure.execution.ray_executor import RayExecutor


def identify_worker():
    return socket.gethostname()


def test_ray_executor_distributes_tasks():
    executor = RayExecutor(address="auto")

    try:
        executor.connect()

        task_refs = [executor.submit(identify_worker) for _ in range(8)]

        results = [executor.get_result(task_ref) for task_ref in task_refs]

        workers = set(results)

        assert "storm-worker-1" in workers
        assert "storm-worker-2" in workers

    finally:
        executor.disconnect()

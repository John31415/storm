"""H6-9: sin quórum, solo un número acotado de peticiones puede quedarse esperando a `meta`."""

import threading

import pytest

from storm.infrastructure.cluster.meta_client import Endpoint, MetaClient, MetaUnavailable

NOT_LEADER = (503, {"error": "not_leader"})


class Scripted(MetaClient):
    """MetaClient con la red sustituida: `answer(ep)` devuelve (status, body) o lanza."""

    def __init__(self, answer, **kwargs):
        super().__init__([Endpoint(f"n{i}", f"n{i}:1") for i in range(1, 6)], "t", **kwargs)
        self.answer = answer
        self.calls: list[str] = []

    def _send(self, ep, method, path, payload, rid, timeout):
        self.calls.append(path)
        return self.answer(ep)


class Parked:
    """`sleep` que retiene a quien espera hasta `release`."""

    def __init__(self):
        self.gate = threading.Event()
        self.sleeping = threading.Semaphore(0)
        self.now = 0.0

    def sleep(self, _s):
        self.sleeping.release()
        assert self.gate.wait(5), "nadie liberó la espera"
        self.now += 10  # al despertar, el plazo ha vencido

    def clock(self):
        return self.now


def fail(client, path):
    with pytest.raises(MetaUnavailable) as error:
        client.get(path)
    return error.value


def test_requests_beyond_the_limit_give_up_after_one_round():
    parked = Parked()
    client = Scripted(lambda ep: NOT_LEADER, max_waiters=2,
                      sleep=parked.sleep, monotonic=parked.clock)
    waiters = [threading.Thread(target=fail, args=(client, f"/w{i}"), daemon=True) for i in range(2)]
    for t in waiters:
        t.start()
    assert parked.sleeping.acquire(timeout=2) and parked.sleeping.acquire(timeout=2)
    third = threading.Thread(target=fail, args=(client, "/extra"), daemon=True)
    third.start()
    third.join(2)
    stuck = third.is_alive()
    parked.gate.set()
    for t in [*waiters, third]:
        t.join(5)
    assert not stuck, "la tercera petición se quedó esperando"
    assert client.calls.count("/extra") == 5  # probó los 5 endpoints una vez, y nada más


def test_the_slot_is_released_after_giving_up():
    now = [0.0]
    client = Scripted(lambda ep: NOT_LEADER, max_waiters=1, monotonic=lambda: now[0],
                      sleep=lambda _s: now.__setitem__(0, now[0] + 1))
    fail(client, "/a")
    fail(client, "/b")
    assert client.calls.count("/b") > 5  # tuvo hueco: /a lo devolvió


def test_hung_endpoints_count_against_the_limit_after_one_attempt():
    now = [0.0]

    def hang(ep):
        now[0] += 1.0
        raise TimeoutError("colgado")

    client = Scripted(hang, max_waiters=1, monotonic=lambda: now[0], sleep=lambda _s: None)
    assert client._waiters.acquire(blocking=False)  # el único hueco ya está ocupado
    fail(client, "/a")
    assert client.calls == ["/a"]


def test_a_healthy_answer_in_the_first_round_needs_no_slot():
    client = Scripted(lambda ep: (200, {}) if ep.node_id == "n4" else NOT_LEADER, max_waiters=1)
    assert client._waiters.acquire(blocking=False)
    assert client.get("/a")[0] == 200


def test_giving_up_early_does_not_claim_an_unknown_outcome():
    def refused(ep):
        raise ConnectionRefusedError("x")

    client = Scripted(refused, max_waiters=1)
    assert client._waiters.acquire(blocking=False)
    with pytest.raises(MetaUnavailable) as error:
        client.post("/v1/jobs", {})
    assert error.value.outcome_unknown is False

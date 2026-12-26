"""El instrumento del Bloque 6 se prueba antes de usarlo."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "experiments"))

import b6_experiments as E  # noqa: E402

ALL = {1, 2, 3, 4, 5}
SPLIT = [{1, 2}, {3, 4, 5}]


def view(groups):
    return {n: {m: any(n in g and m in g for g in groups) for m in ALL} for n in ALL}


def test_reach_matrix_must_match_the_groups_exactly():
    assert E.matches_groups(view(SPLIT), SPLIT)
    assert E.matches_groups(view([ALL]), [ALL])


def test_reach_verifier_positive_controls():
    assert not E.matches_groups(view([ALL]), SPLIT)  # la partición no se aplicó
    assert not E.matches_groups(view(SPLIT), [ALL])  # el heal no reparó
    isolated = view(SPLIT)
    isolated[1][1] = False  # el nodo no se alcanza a sí mismo (lo que hacía F5)
    assert not E.matches_groups(isolated, SPLIT)
    assert not E.matches_groups({}, SPLIT)


def test_judge_uses_the_committed_ranges():
    E.VERDICTS.clear()
    assert E.judge("C6.1", 1) == "OK"
    assert E.judge("C6.1", 0) == "FUERA"
    assert E.judge("C6.1", None) == "NO EVALUABLE"
    E.VERDICTS.clear()


def test_log_parser_reads_json_events_and_skips_noise():
    text = "\n".join([
        "ruido de arranque",
        '{"ts":"2026-12-26T00:00:01.5Z","msg":"became_leader","term":3}',
        '{"time":"2026-12-26T00:00:02.000000123-04:00","event":"job_assigned","msg":"x","attempt":2}',
        '{"msg":"sin instante"}',
        "[1, 2]",
    ])
    evs = E.parse_log_lines(text)
    assert [e["name"] for e in evs] == ["became_leader", "job_assigned"]
    assert E.first(evs, "job_assigned", attempt=2) and not E.first(evs, "job_assigned", attempt=1)


def ev(ms, name, **kw):
    return {"ms": ms, "name": name, **kw}


def test_leaderless_gap():
    deposed = ev(100, "became_follower", **{"from": "leader"})
    assert E.leaderless_gap_ms([ev(50, "became_leader")]) == 0
    assert E.leaderless_gap_ms([ev(90, "became_follower", **{"from": "candidate"})]) == 0
    assert E.leaderless_gap_ms([ev(50, "became_leader"), deposed, ev(700, "became_leader")]) == 600
    assert E.leaderless_gap_ms([deposed]) is None


def test_caught_up_needs_all_five_at_the_target():
    ok = [{"last_applied": 7}] * 5
    assert E.caught_up(7, ok)
    assert not E.caught_up(8, ok)
    assert not E.caught_up(7, ok[:4])
    assert not E.caught_up(7, ok[:4] + [None])

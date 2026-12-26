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

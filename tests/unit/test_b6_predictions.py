"""Las predicciones del Bloque 6 que usa el arnés son EXACTAMENTE las del documento."""

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "experiments"))

from b6_pred import PRED  # noqa: E402

ROW = re.compile(r"^\| ([A-Z][A-Z0-9]*\.\d+) \| (-?[\d.]+) \| (-?[\d.]+) \|", re.M)


def doc_ranges() -> dict[str, tuple[float, float]]:
    text = (ROOT / "docs" / "experimentos" / "particion.md").read_text(encoding="utf-8")
    rows = ROW.findall(text)
    assert len(rows) == len({r[0] for r in rows}), "id repetido en el documento"
    return {pid: (float(lo), float(hi)) for pid, lo, hi in rows}


def test_ids_and_ranges_match_the_prediction_document():
    assert doc_ranges() == {pid: (float(lo), float(hi)) for pid, (lo, hi, _) in PRED.items()}


def test_every_range_is_well_formed():
    assert all(lo <= hi for lo, hi, _ in PRED.values())

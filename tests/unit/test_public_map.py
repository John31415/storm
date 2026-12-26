"""Todo lo que docs/PRUEBAS.md dice que prueba algo existe de verdad."""

import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REF = re.compile(r"`((?:internal|tests)/[\w/]+\.(?:go|py))(?:::(\w+))?`")


def missing(text: str, root: Path) -> list[str]:
    out = []
    for path, name in REF.findall(text):
        file = root / path
        if not file.is_file():
            out.append(path)
        elif name:
            keyword = "func" if path.endswith(".go") else "def"
            if f"{keyword} {name}(" not in file.read_text(encoding="utf-8"):
                out.append(f"{path}::{name}")
    return out


def test_every_referenced_test_exists():
    text = (ROOT / "docs" / "PRUEBAS.md").read_text(encoding="utf-8")
    assert len(REF.findall(text)) >= 20
    assert missing(text, ROOT) == []


def test_the_checker_catches_a_broken_reference():
    assert missing("`internal/nada_test.go`", ROOT) == ["internal/nada_test.go"]
    ref = "tests/unit/test_public_map.py::test_que_no_existe"
    assert missing(f"`{ref}`", ROOT) == [ref]

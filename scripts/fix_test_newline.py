#!/usr/bin/env python3
"""Repara tests/unit/test_fake_cluster.py tras el fallo de align_fake_cluster.py v1.

La v1 escribió un '\\n' literal (barra invertida + n) como línea suelta antes de los
tests nuevos, lo que da SyntaxError. Este script elimina esas líneas y comprueba que el
fichero vuelve a ser Python válido. Es idempotente.

Uso, desde la raíz del repo:  python3 scripts/fix_test_newline.py
"""
import ast
import pathlib
import sys

TESTS = pathlib.Path("tests/unit/test_fake_cluster.py")
lines = TESTS.read_text().split("\n")
kept = [l for l in lines if l.strip() != "\\n"]
removed = len(lines) - len(kept)
text = "\n".join(kept)
try:
    ast.parse(text)
except SyntaxError as e:
    print(f"el fichero sigue sin ser válido tras quitar {removed} línea(s): {e}")
    sys.exit(1)
TESTS.write_text(text)
print(f"hecho: {removed} línea(s) '\\n' eliminadas; el fichero es Python válido")
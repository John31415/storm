#!/usr/bin/env python3
"""Prepara docker-compose.yml para medir `meta` (entregable 7 del Bloque 2).

  1. Publica el puerto 7001 de `meta` de cada nodo como 900N en el host (n1 -> 9001 ... n5 -> 9005).
  2. Deja pasar al contenedor los temporizadores de Raft (STORM_META_*_MS) desde el entorno o
     .env; si no están definidos llegan vacíos y `meta` usa los valores por defecto.

Uso, desde la raíz del repo:  python3 scripts/patch_compose_meta.py   (idempotente)
Cada cambio exige el número esperado de coincidencias; si no, aborta sin tocar nada.
"""
import pathlib
import re
import sys

p = pathlib.Path("docker-compose.yml")
s = p.read_text()
if "STORM_META_HEARTBEAT_MS" in s:
    print("ya estaba aplicado; no se cambia nada")
    sys.exit(0)

env_lines = "".join(f"  STORM_META_{k}_MS: ${{STORM_META_{k}_MS:-}}\n" for k in
                    ["HEARTBEAT", "ELECTION_MIN", "ELECTION_MAX", "RPC_TIMEOUT", "PROPOSE_TIMEOUT", "READ_TIMEOUT"])
s, n_env = re.subn(r"(?m)^(  STORM_DATA_DIR: /data\n)", lambda m: m.group(1) + env_lines, s)
s, n_ports = re.subn(r'(?m)^(\s+)(- "800(\d):8000".*\n)',
                     lambda m: m.group(0) + f'{m.group(1)}- "900{m.group(3)}:7001"                  # meta del nodo n{m.group(3)} (diagnóstico y experimentos)\n', s)
if n_env != 1 or n_ports != 5:
    sys.exit(f"patrones inesperados (STORM_DATA_DIR: {n_env} de 1; puertos: {n_ports} de 5). No se tocó nada.")
p.write_text(s)
print("hecho: puertos 9001-9005 -> meta:7001 y variables STORM_META_*_MS. Revisa con: git diff docker-compose.yml")
print("Después:  docker compose config -q && bash scripts/cluster_up.sh")

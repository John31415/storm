"""F6 solo toca el primer grupo. Se ejecuta el script real con un `docker` falso que anota."""

import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts" / "experiments"))

import b6_experiments as E  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
FAKE = """#!/usr/bin/env bash
echo "$*" >> "$FAKE_LOG"
if [ "$1" = inspect ]; then echo "id-${@: -1}"; fi
"""


def test_only_the_first_group_changes_network(tmp_path):
    fake = tmp_path / "docker"
    fake.write_text(FAKE)
    fake.chmod(0o755)
    log = tmp_path / "calls"
    env = {**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}", "FAKE_LOG": str(log)}
    r = subprocess.run(["bash", "scripts/faults/f6_partition.sh", "n1,n2", "n3,n4,n5"],
                       cwd=ROOT, env=env, capture_output=True, text=True, timeout=30)
    assert r.returncode == 0, r.stderr
    moves = [c for c in log.read_text().splitlines()
             if c.startswith(("network connect", "network disconnect"))]
    assert len(moves) == 4  # conectar y desconectar n1 y n2
    assert all("storm-n1-" in c or "storm-n2-" in c for c in moves), moves


def test_majority_disruption_control():
    evs = [{"name": "self_lease_expired", "ctr": 1}, {"name": "self_lease_expired", "ctr": 4},
           {"name": "runner_killed", "ctr": 4}]
    assert E.majority_disruptions(evs, {3, 4, 5}) == 1
    assert E.majority_disruptions(evs, {3, 5}) == 0

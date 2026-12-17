import json
import os
import subprocess
import sys
from pathlib import Path

import pytest
from fl_stream.generate import build
from fl_stream.spec import load_spec, rules_json, seconds

ROOT = Path(__file__).parents[1]
CONTRACT = ROOT / "contracts" / "stream" / "product_events.yaml"


def test_spec_exports_rules_for_the_spark_job():
    spec = load_spec(CONTRACT)
    rules = json.loads(rules_json(spec))
    assert rules["key"] == "event_id"
    assert rules["dimensions"] == ["event_name", "platform"]
    assert {f["name"] for f in rules["fields"]} == set(spec.contract.columns)
    assert seconds("10 minutes") == 600 and spec.window_seconds == 60


def test_truth_accounts_for_every_line_sent():
    spec = load_spec(CONTRACT)
    t = build(spec, 4000, 0.02, 1)
    sent = sum(len(p) for p in t.phases)
    assert sent == t.planted["events_sent"]
    assert sent == len(t.events) + sum(t.dead_letter.values()) + t.planted["duplicates"]
    assert sum(n for n, _ in t.windows.values()) == t.main_events
    assert t.dead_letter[("", "parse_error")] == t.planted["malformed"]
    assert all(line.startswith("\t{not json") or "\t{" in line for p in t.phases for line in p)


def test_truth_is_deterministic():
    spec = load_spec(CONTRACT)
    assert build(spec, 2000, 0.02, 3).phases == build(spec, 2000, 0.02, 3).phases


@pytest.mark.skipif(
    not os.environ.get("FL_STREAM_INTEGRATION"), reason="needs Kafka, Postgres, Java and built jars"
)
def test_stream_prove_passes(tmp_path):
    p = subprocess.run(
        [sys.executable, "-m", "fl_stream.cli", "prove", "--rows", "10000", "--out", str(tmp_path)],
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    assert p.returncode == 0, p.stdout + p.stderr

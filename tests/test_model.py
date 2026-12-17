import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest
from fl_model.expected import fct_sessions
from fl_model.prove import same
from fl_model.simulate import Scenario, simulate

ROOT = Path(__file__).parents[1]


def test_simulation_is_deterministic():
    a, b = simulate(Scenario(users=200, seed=4)), simulate(Scenario(users=200, seed=4))
    pd.testing.assert_frame_equal(a.events, b.events)


def test_batches_cover_every_row_with_planted_late_and_duplicate_rows():
    w = simulate(Scenario(users=500, seed=2))
    both = pd.concat([w.batches[1]["events"], w.batches[2]["events"]])
    assert set(both.event_id) == set(w.events.event_id)
    assert both.event_id.duplicated().sum() > 0
    assert len(w.batches[2]["users"]) == len(w.users) > len(w.batches[1]["users"])


def test_session_rule_splits_only_after_more_than_thirty_minutes():
    t = datetime(2026, 1, 5, 9)
    e = pd.DataFrame(
        {
            "event_id": ["a", "b", "c"],
            "user_id": [1, 1, 1],
            "platform": ["web"] * 3,
            "event_time": [t, t + pd.Timedelta(seconds=1800), t + pd.Timedelta(seconds=3601)],
        }
    )
    s = fct_sessions(e)
    assert list(s.events) == [2, 1]


def test_float_comparison_ignores_last_digit_noise():
    assert same((0.0020515,), (0.002051500000000001,))
    assert not same((0.0020515,), (0.0020516,))


@pytest.mark.skipif(not os.environ.get("FL_MODEL_INTEGRATION"), reason="runs the full dbt proof")
def test_model_prove_passes(tmp_path):
    p = subprocess.run(
        [sys.executable, "-m", "fl_model.cli", "prove", "--users", "10000", "--out", str(tmp_path)],
        capture_output=True,
        text=True,
        cwd=ROOT,
    )
    assert p.returncode == 0, p.stdout + p.stderr

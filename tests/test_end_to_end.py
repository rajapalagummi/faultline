import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).parents[1]


@pytest.mark.skipif(not os.environ.get("FL_INTEGRATION"), reason="needs Postgres, MongoDB and Azurite")
def test_prove_passes(tmp_path):
    p = subprocess.run(
        [
            sys.executable,
            "-m",
            "fl_ingest.cli",
            "prove",
            "--contracts",
            str(ROOT / "contracts" / "product"),
            "--rows",
            "5000",
            "--out",
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
    )
    assert p.returncode == 0, p.stdout + p.stderr

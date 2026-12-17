import random
from pathlib import Path

import pytest
from faultline_core.chaos import inject
from faultline_core.contract import load, load_dir
from faultline_core.generate import generate
from fl_ingest.validate import check

PACK = Path(__file__).parents[1] / "contracts" / "product"


def test_pack_loads_parents_first():
    names = [c.name for c in load_dir(PACK)]
    assert names[0] == "users"
    assert set(names) == {"users", "events", "agent_interactions"}


def test_bad_contract_is_rejected(tmp_path):
    bad = tmp_path / "x.yaml"
    bad.write_text("name: x\nsource: {kind: mongo, location: x}\nkey: id\nfields:\n  id: {type: uuid}\n")
    with pytest.raises(ValueError, match="unknown type uuid.*need a cursor"):
        load(bad)


def test_generation_is_deterministic():
    c = load(PACK / "users.yaml")
    assert generate(c, 50, random.Random(1), {}) == generate(c, 50, random.Random(1), {})


@pytest.mark.parametrize("typed", [True, False])
def test_every_planted_fault_is_detected_and_clean_rows_pass(typed):
    users = load(PACK / "users.yaml")
    c = load(PACK / "agent_interactions.yaml")
    rng = random.Random(3)
    refs = {"users.user_id": [r["user_id"] for r in generate(users, 20, rng, {})]}
    rows, labels = inject(c, generate(c, 2000, rng, refs), rng, 0.1, typed=typed, duplicates=True)
    for r, label in zip(rows, labels, strict=True):
        _, reason = check(c, r)
        if label is None or label.startswith("orphan"):
            assert reason is None
        else:
            assert reason == label
    assert sum(1 for x in labels if x) >= 200

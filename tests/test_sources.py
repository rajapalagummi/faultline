from datetime import UTC, datetime
from pathlib import Path

import mongomock
import pytest
from faultline_core.contract import load
from fl_ingest import sources
from fl_ingest.config import settings
from fl_ingest.warehouse import proc_ddl

PACK = Path(__file__).parents[1] / "contracts" / "product"


def doc(i: int, ts: datetime) -> dict:
    return {
        "interaction_id": f"agt_{i:010d}",
        "user_id": 1,
        "feature": "chat",
        "model": "small",
        "latency_ms": 10,
        "tokens_in": 5,
        "tokens_out": 5,
        "cost_usd": 0.1,
        "rating": None,
        "success": True,
        "created_at": ts,
        "updated_at": ts,
    }


def test_mongo_keyset_pages_through_cursor_ties_exactly_once(monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(sources, "MongoClient", mongomock.MongoClient)
    c = load(PACK / "agent_interactions.yaml")
    src = sources.MongoSource(settings(), c)
    same = datetime(2026, 2, 1, tzinfo=UTC)
    src.write([doc(i, same if i % 2 else datetime(2026, 1, i + 1, tzinfo=UTC)) for i in range(25)])
    stored = src.coll.find_one({"interaction_id": "agt_0000000003"}) or {}
    assert stored["usage"]["tokens_in"] == 5
    seen = [str(r["interaction_id"]) for b in src.batches(None, 4) for r in b.rows]
    assert sorted(seen) == sorted(f"agt_{i:010d}" for i in range(25))
    assert len(seen) == len(set(seen))


def test_merge_procedure_dedupes_guards_cursor_and_quarantines_orphans():
    sql = proc_ddl(load(PACK / "agent_interactions.yaml"))
    assert "row_number() over (partition by interaction_id order by updated_at desc)" in sql
    assert "when matched and s.updated_at >= t.updated_at" in sql
    assert "'orphan:user_id'" in sql
    assert "exception when others" in sql

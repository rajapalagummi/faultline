import json
import os
import subprocess
import sys
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import psycopg
from faultline_core.contract import Contract

from fl_ingest.config import Settings
from fl_ingest.seed import Truth, late_updates, seed
from fl_ingest.sources import PostgresSource, source
from fl_ingest.sqltext import q
from fl_ingest.validate import coerce


def cli(args: list[str], crash: str | None = None) -> tuple[int, dict[str, Any]]:
    env = os.environ | ({"FL_CRASH": crash} if crash else {})
    p = subprocess.run(
        [sys.executable, "-m", "fl_ingest.cli", *args], env=env, capture_output=True, text=True
    )
    lines = [line for line in p.stdout.splitlines() if line.startswith("{")]
    return p.returncode, json.loads(lines[-1]) if lines else {"stderr": p.stderr[-2000:]}


def norm(c: Contract, r: dict[str, Any]) -> tuple[object, ...]:
    out: list[object] = []
    for f in c.fields:
        v = r.get(f.name)
        if v is not None:
            v = coerce(f, v)
            if isinstance(v, datetime):
                v = v.astimezone(UTC).isoformat()
            elif isinstance(v, float):
                v = round(v, 4)
        out.append(v)
    return tuple(out)


def verify(s: Settings, contracts: list[Contract], truth: Truth) -> dict[str, Any]:
    report: dict[str, Any] = {}
    with psycopg.connect(s.warehouse_dsn) as conn:
        for c in contracts:
            cur = conn.execute(q(f"select {', '.join(c.columns)} from raw.{c.name}"))
            actual = {str(r[0]): norm(c, dict(zip(c.columns, r, strict=True))) for r in cur}
            expected = {str(k): norm(c, v) for k, v in truth.expected[c.name].items()}
            dupes = conn.execute(q(f"select count(*) - count(distinct {c.key}) from raw.{c.name}")).fetchone()
            quarantined = Counter(
                (k, reason)
                for k, reason in conn.execute(
                    "select record_key, reason from fl.quarantine where dataset = %s", (c.name,)
                )
            )
            planted = truth.quarantine[c.name]
            report[c.name] = {
                "expected_rows": len(expected),
                "loaded_rows": len(actual),
                "missing_rows": len(expected.keys() - actual.keys()),
                "unexpected_rows": len(actual.keys() - expected.keys()),
                "value_mismatches": sum(
                    1 for k in expected.keys() & actual.keys() if expected[k] != actual[k]
                ),
                "duplicate_keys": dupes[0] if dupes else -1,
                "duplicates_planted": truth.duplicates[c.name],
                "faults_planted": sum(planted.values()),
                "faults_caught": sum((planted & quarantined).values()),
                "faults_missed": sum((planted - quarantined).values()),
                "false_quarantines": sum((quarantined - planted).values()),
                "faults_by_kind": dict(Counter(reason.split(":")[0] for _, reason in planted.elements())),
            }
    return report


def reset_warehouse(s: Settings) -> None:
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        conn.execute("drop schema if exists raw cascade; drop schema if exists stg cascade")
        conn.execute("drop schema if exists fl cascade")


def drift_halts(s: Settings, contracts: list[Contract], base: list[str]) -> dict[str, Any]:
    c = next(c for c in contracts if c.kind == "postgres")
    src = source(s, c)
    assert isinstance(src, PostgresSource)
    victim = next(f.name for f in c.fields if f.name not in (c.key, c.cursor))
    with psycopg.connect(s.warehouse_dsn) as conn:
        before = conn.execute(q(f"select count(*) from raw.{c.name}")).fetchone()
        src.conn.execute(q(f"alter table {c.location} rename column {victim} to {victim}_v2"))
        code, _ = cli([*base, "--dataset", c.name])
        src.conn.execute(q(f"alter table {c.location} rename column {victim}_v2 to {victim}"))
        after = conn.execute(q(f"select count(*) from raw.{c.name}")).fetchone()
        logged = conn.execute(
            "select count(*) from fl.load_audit where dataset = %s and status = 'DRIFT'", (c.name,)
        ).fetchone()
    return {
        "renamed_column": victim,
        "exit_code": code,
        "rows_before": before[0] if before else -1,
        "rows_after": after[0] if after else -1,
        "drift_logged": bool(logged and logged[0]),
    }


def prove(
    s: Settings, contracts: list[Contract], contracts_dir: Path, rows: int, rate: float, seed_value: int
) -> dict:
    started = time.perf_counter()
    reset_warehouse(s)
    truth = seed(s, contracts, rows, rate, seed_value)
    size = max(rows // 40, 500)
    base = ["run", "--contracts", str(contracts_dir), "--batch-size", str(size)]
    names = [c.name for c in contracts]
    copy_target = next((c.name for c in contracts if c.kind == "blob"), names[-1])
    commit_target = next((c.name for c in contracts if c.kind == "mongo"), names[-1])
    cli(["init", "--contracts", str(contracts_dir)])
    plan = sorted(
        [(copy_target, 3, "copy"), (commit_target, 2, "commit"), (copy_target, 2, "merge")],
        key=lambda p: names.index(p[0]),
    )
    crashes = {stage: cli(base, crash=f"{t}:{n}:{stage}")[0] for t, n, stage in plan}
    recovery, recovery_summary = cli(base)
    rerun, rerun_summary = cli(base)
    updates = late_updates(s, contracts, truth, max(rows // 1000, 20), seed_value)
    late, late_summary = cli(base)
    report = verify(s, contracts, truth)
    drift = drift_halts(s, contracts, base)
    rerun_rows = sum(d["rows_in"] for d in rerun_summary.get("datasets", []))
    checks = {
        "crash_mid_copy_killed": crashes["copy"] == 137,
        "crash_before_commit_killed": crashes["commit"] == 137,
        "crash_after_merge_killed": crashes["merge"] == 137,
        "recovery_run_succeeded": recovery == 0,
        "rerun_loaded_nothing_new": rerun == 0 and rerun_rows == 0,
        "late_updates_applied": late == 0,
        "no_missing_rows": all(r["missing_rows"] == 0 for r in report.values()),
        "no_unexpected_rows": all(r["unexpected_rows"] == 0 for r in report.values()),
        "no_value_mismatches": all(r["value_mismatches"] == 0 for r in report.values()),
        "no_duplicate_keys": all(r["duplicate_keys"] == 0 for r in report.values()),
        "every_fault_quarantined": all(r["faults_missed"] == 0 for r in report.values()),
        "no_false_quarantines": all(r["false_quarantines"] == 0 for r in report.values()),
        "drift_halted_load": drift["exit_code"] == 2 and drift["rows_before"] == drift["rows_after"],
        "drift_logged": drift["drift_logged"],
    }
    return {
        "rows": rows,
        "fault_rate": rate,
        "seed": seed_value,
        "batch_size": size,
        "passed": all(checks.values()),
        "checks": checks,
        "datasets": report,
        "late_updates": updates,
        "runs": {
            "recovery": recovery_summary,
            "rerun": rerun_summary,
            "late": late_summary,
        },
        "drift": drift,
        "seconds": round(time.perf_counter() - started, 1),
    }

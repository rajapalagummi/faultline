import json
import math
import os
import subprocess
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from fl_model import expected
from fl_model.simulate import CUTOFF, DAYS, START, Scenario, World, simulate
from fl_model.warehouse import Target, bytes_scanned, execute, load, query, reset

CHECKS: dict[str, tuple[str, list[str]]] = {
    "fct_sessions": (
        "session_id",
        ["user_id", "session_number", "platform", "started_at", "ended_at", "events", "duration_seconds"],
    ),
    "dim_users": (
        "user_id",
        ["email", "platform", "app_version", "country", "plan", "signup_at", "updated_at", "variant"],
    ),
    "mart_funnel": ("signup_date,platform", ["signed_up", "onboarded", "activated", "converted"]),
    "mart_retention": (
        "cohort_week,platform,app_version,week_number",
        ["cohort_users", "active_users", "retention"],
    ),
    "mart_experiment": (
        "experiment",
        [
            "control_users",
            "control_converted",
            "treatment_users",
            "treatment_converted",
            "control_rate",
            "treatment_rate",
            "lift",
            "std_error",
            "z_score",
            "ci_low",
            "ci_high",
            "srm_chi_square",
        ],
    ),
    "mart_agent_daily": (
        "created_date,model,feature",
        ["interactions", "success_rate", "cost_usd", "cost_per_interaction", "latency_p50", "latency_p95"],
    ),
    "dim_users_history": ("user_id,valid_from", ["plan", "valid_to", "is_current"]),
}


def norm(v: Any) -> Any:
    if v is None or (not isinstance(v, str) and pd.isna(v)):
        return None
    if isinstance(v, pd.Timestamp):
        return (v.tz_convert("UTC").tz_localize(None) if v.tzinfo else v).isoformat()
    if hasattr(v, "isoformat"):
        return pd.Timestamp(v).isoformat()
    if isinstance(v, bool):
        return v
    if isinstance(v, float) or hasattr(v, "dtype"):
        f = float(v)
        return int(f) if f.is_integer() else f
    return v


def same(x: tuple, y: tuple) -> bool:
    return all(
        math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-12)
        if isinstance(a, float) or isinstance(b, float)
        else a == b
        for a, b in zip(x, y, strict=True)
    )


def compare(exp: pd.DataFrame, act: pd.DataFrame, keys: list[str], cols: list[str]) -> dict[str, int]:
    def index(df: pd.DataFrame) -> dict[tuple, tuple]:
        return {tuple(norm(r[k]) for k in keys): tuple(norm(r[c]) for c in cols) for _, r in df.iterrows()}

    e, a = index(exp), index(act)
    return {
        "expected": len(e),
        "actual": len(a),
        "missing": len(e.keys() - a.keys()),
        "unexpected": len(a.keys() - e.keys()),
        "mismatched": sum(1 for k in e.keys() & a.keys() if not same(e[k], a[k])),
    }


def dbt(t: Target, *args: str) -> dict[str, Any]:
    project = Path(os.environ.get("FL_DBT_DIR", "dbt")).resolve()
    env = os.environ | {"FL_DUCKDB_PATH": str(t.duckdb_path.resolve()), "FL_BQ_RAW_DATASET": t.raw}
    p = subprocess.run(
        ["dbt", *args, "--project-dir", str(project), "--profiles-dir", str(project), "--target", t.kind],
        capture_output=True,
        text=True,
        env=env,
        cwd=project,
    )
    results = json.loads((project / "target" / "run_results.json").read_text())["results"]
    statuses: dict[str, int] = {}
    for r in results:
        statuses[r["status"]] = statuses.get(r["status"], 0) + 1
    failed = [r["unique_id"] for r in results if r["status"] in ("error", "fail")]
    return {"exit_code": p.returncode, "statuses": statuses, "failed": failed}


def incremental_matches_full_refresh(t: Target) -> dict[str, dict[str, int]]:
    out = {}
    minus = "except distinct" if t.kind == "bigquery" else "except"
    cols = {
        "fct_events": "event_id, user_id, event_name, platform, app_version, event_time, event_date",
        "fct_agent_interactions": "interaction_id, user_id, feature, model, latency_ms, tokens_in, "
        "tokens_out, cost_usd, success, rating, created_at, created_date",
    }
    for name, c in cols.items():
        execute(
            t, f"create or replace table {t.table(name + '_incremental')} as select {c} from {t.table(name)}"
        )
    dbt(t, "run", "--full-refresh", "--select", "fct_events", "fct_agent_interactions")
    for name, c in cols.items():
        inc, full = t.table(name + "_incremental"), t.table(name)
        sql = (
            f"select (select count(*) from (select {c} from {inc} {minus} select {c} from {full}) x)"
            f" as only_incremental,"
            f" (select count(*) from (select {c} from {full} {minus} select {c} from {inc}) y) as only_full,"
            f" (select count(*) from {inc}) as rows_incremental"
        )
        out[name] = {k: int(v) for k, v in query(t, sql).iloc[0].items()}
        execute(t, f"drop table {inc}")
    return out


def planted(t: Target, w: World) -> dict[str, Any]:
    sc = w.scenario
    exp = query(t, f"select * from {t.table('mart_experiment')}").iloc[0]
    rows = query(
        t,
        f"select app_version, sum(active_users) as active, sum(cohort_users) as cohort "
        f"from {t.table('mart_retention')} "
        f"where platform = 'android' and week_number = 1 and cohort_week <= 6 group by app_version",
    ).to_dict("records")
    released = [r for r in rows if r["app_version"] == sc.release_version]
    previous = [r for r in rows if r["app_version"] != sc.release_version]
    new = float(sum(r["active"] for r in released)) / float(sum(r["cohort"] for r in released))
    old = float(sum(r["active"] for r in previous)) / float(sum(r["cohort"] for r in previous))
    agent = query(t, f"select * from {t.table('mart_agent_daily')}")
    agent["day"] = (pd.to_datetime(agent.created_date) - pd.Timestamp(START)).dt.days
    large = agent[agent.model == "large"]
    lat_before = float(large[large.day < sc.latency_day].latency_p95.median())
    lat_after = float(large[large.day >= sc.latency_day].latency_p95.median())
    code = agent[agent.feature == "code"]
    before, after = code[code.day < sc.cost_day], code[code.day >= sc.cost_day]
    cost_ratio = float(
        (after.cost_usd.sum() / after.interactions.sum())
        / (before.cost_usd.sum() / before.interactions.sum())
    )
    return {
        "experiment": {
            "planted_lift": sc.lift,
            "measured_lift": round(float(exp.lift), 4),
            "ci": [round(float(exp.ci_low), 4), round(float(exp.ci_high), 4)],
            "z_score": round(float(exp.z_score), 2),
            "srm_chi_square": round(float(exp.srm_chi_square), 3),
        },
        "release_retention": {
            "planted_relative_drop": sc.retention_drop,
            "week1_new_version": round(new, 4),
            "week1_previous_versions": round(old, 4),
            "measured_relative_drop": round(1 - new / old, 4),
        },
        "latency_regression": {
            "planted_factor": sc.latency_factor,
            "median_daily_p95_before": round(lat_before, 1),
            "median_daily_p95_after": round(lat_after, 1),
            "measured_factor": round(lat_after / lat_before, 3),
        },
        "cost_spike": {"planted_factor": sc.cost_factor, "measured_factor": round(cost_ratio, 3)},
    }


def partition_savings(t: Target) -> dict[str, int] | None:
    if t.kind != "bigquery":
        return None
    day = (START + timedelta(days=50)).date().isoformat()
    return {
        "partitioned_bytes": bytes_scanned(
            t, f"select count(*) from {t.table('fct_events')} where event_date = '{day}'"
        ),
        "unpartitioned_bytes": bytes_scanned(
            t, f"select count(*) from {t.table('events', t.raw)} where cast(event_time as date) = '{day}'"
        ),
    }


def prove(t: Target, sc: Scenario) -> dict[str, Any]:
    started = time.perf_counter()
    w = simulate(sc)
    reset(t)
    load(t, w.batches[1], START + timedelta(days=CUTOFF))
    first = dbt(t, "build")
    load(t, w.batches[2], START + timedelta(days=DAYS))
    second = dbt(t, "build")
    marts = {
        "fct_sessions": expected.fct_sessions(w.events),
        "dim_users": expected.dim_users(w),
        "mart_funnel": expected.mart_funnel(w),
        "mart_retention": expected.mart_retention(w),
        "mart_experiment": expected.mart_experiment(w),
        "mart_agent_daily": expected.mart_agent_daily(w),
        "dim_users_history": expected.dim_users_history(w),
    }
    exactness = {
        name: compare(marts[name], query(t, f"select * from {t.table(name)}"), keys.split(","), cols)
        for name, (keys, cols) in CHECKS.items()
    }
    for name, key in (("fct_events", "event_id"), ("fct_agent_interactions", "interaction_id")):
        truth = w.events if name == "fct_events" else w.interactions
        cols = [c for c in truth.columns if c != key]
        exactness[name] = compare(truth, query(t, f"select * from {t.table(name)}"), [key], cols)
    refresh = incremental_matches_full_refresh(t)
    found = planted(t, w)
    sc_ = w.scenario
    checks = {
        "first_build_passed": first["exit_code"] == 0,
        "incremental_build_passed": second["exit_code"] == 0,
        "every_table_matches_independent_calculation": all(
            r["missing"] == 0 and r["unexpected"] == 0 and r["mismatched"] == 0 for r in exactness.values()
        ),
        "incremental_equals_full_refresh": all(
            r["only_incremental"] == 0 and r["only_full"] == 0 for r in refresh.values()
        ),
        "experiment_lift_detected": found["experiment"]["z_score"] > 1.96
        and found["experiment"]["ci"][0] <= sc_.lift <= found["experiment"]["ci"][1],
        "release_retention_drop_detected": found["release_retention"]["measured_relative_drop"]
        >= sc_.retention_drop / 2,
        "latency_regression_detected": found["latency_regression"]["measured_factor"]
        >= 1 + (sc_.latency_factor - 1) / 2,
        "cost_spike_detected": found["cost_spike"]["measured_factor"] >= 1 + (sc_.cost_factor - 1) / 2,
    }
    return {
        "target": t.kind,
        "users": sc.users,
        "seed": sc.seed,
        "passed": all(checks.values()),
        "checks": checks,
        "volumes": {
            "events": len(w.events),
            "agent_interactions": len(w.interactions),
            "batch_2_late_or_duplicate_events": int(
                len(w.batches[2]["events"]) - (w.events.event_time >= expected.cutoff_ts()).sum()
            ),
        },
        "builds": {"first": first, "incremental": second},
        "exactness": exactness,
        "incremental_vs_full_refresh": refresh,
        "planted_truths": found,
        "partition_pruning": partition_savings(t),
        "seconds": round(time.perf_counter() - started, 1),
    }

import shutil
import statistics
import subprocess
import time
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic
from faultline_core.generate import Row

from fl_stream import db
from fl_stream.config import Settings
from fl_stream.generate import StreamTruth, build
from fl_stream.runner import kill, produce, progress, start_job
from fl_stream.spec import StreamSpec


class StreamStalled(Exception):
    pass


def create_topics(s: Settings, topic: str, partitions: int) -> None:
    admin = AdminClient({"bootstrap.servers": s.bootstrap})
    futures = admin.create_topics([NewTopic(t, partitions, 1) for t in (topic, f"{topic}-dlq")])
    for f in futures.values():
        f.result(30)


def wait_for(check: Callable[[], bool], job: Any, timeout: float, what: str) -> None:
    deadline = time.monotonic() + timeout
    while not check():
        if job.poll() is not None:
            raise StreamStalled(f"stream job exited with {job.returncode} while waiting for {what}")
        if time.monotonic() > deadline:
            raise StreamStalled(f"timed out waiting for {what}")
        time.sleep(0.5)


def norm(spec: StreamSpec, r: dict[str, Any] | Row) -> tuple[object, ...]:
    out: list[object] = []
    for f in spec.contract.fields:
        v = r.get(f.name)
        if isinstance(v, str) and f.type == "timestamp":
            v = datetime.fromisoformat(v)
        if isinstance(v, datetime):
            v = v.astimezone(UTC).isoformat()
        elif isinstance(v, float):
            v = round(v, 4)
        out.append(v)
    return tuple(out)


def verify(s: Settings, spec: StreamSpec, truth: StreamTruth, topic: str, phase2_start: datetime) -> dict:
    c = spec.contract
    rows = db.fetch(s.warehouse_dsn, f"select {', '.join(c.columns)} from stream.{c.name}")
    actual = {str(r[0]): norm(spec, dict(zip(c.columns, r, strict=True))) for r in rows}
    expected = {k: norm(spec, v) for k, v in truth.events.items()}
    dead = Counter(
        (k or "", reason)
        for k, reason in db.fetch(
            s.warehouse_dsn, f"select record_key, reason from stream.{c.name}_dead_letter"
        )
    )
    dims = ", ".join(spec.dimensions)
    windows: dict[tuple[str, ...], tuple[int, float]] = {
        (r[0].astimezone(UTC).isoformat(), *(str(x) for x in r[1:-2])): (r[-2], float(r[-1]))
        for r in db.fetch(
            s.warehouse_dsn,
            f"select window_start, {dims}, events, {spec.measure}_total from stream.{c.name}_windows",
        )
    }
    latency = db.fetch(
        s.warehouse_dsn,
        f"select extract(epoch from ingested_at - kafka_ts) * 1000 from stream.{c.name} where kafka_ts >= %s",
        (phase2_start,),
    )
    ms = sorted(float(r[0]) for r in latency)
    runs = progress(s, topic)
    windowed = [p for p in runs if p["name"].endswith("_windows")]
    evented = [p for p in runs if p["name"].endswith("_events") and p["numInputRows"] > 0]
    dropped = sum(
        op.get("numRowsDroppedByWatermark", 0) for p in windowed for op in p.get("stateOperators", [])
    )
    return {
        "expected_events": len(expected),
        "loaded_events": len(actual),
        "missing_events": len(expected.keys() - actual.keys()),
        "unexpected_events": len(actual.keys() - expected.keys()),
        "value_mismatches": sum(1 for k in expected.keys() & actual.keys() if expected[k] != actual[k]),
        "dead_letter_expected": sum(truth.dead_letter.values()),
        "dead_letter_loaded": sum(dead.values()),
        "dead_letter_missing": sum((truth.dead_letter - dead).values()),
        "dead_letter_extra": sum((dead - truth.dead_letter).values()),
        "windows_expected": len(truth.windows),
        "windows_loaded": len(windows),
        "windows_wrong": sum(1 for k, v in truth.windows.items() if windows.get(k) != v),
        "windows_unexpected": len(windows.keys() - truth.windows.keys()),
        "dropped_by_watermark": dropped,
        "latency_ms_p50": round(statistics.median(ms), 1) if ms else None,
        "latency_ms_p95": round(ms[int(len(ms) * 0.95) - 1], 1) if ms else None,
        "spark_rows_per_second": round(statistics.mean(p["processedRowsPerSecond"] for p in evented), 1)
        if evented
        else None,
    }


def prove(
    s: Settings, spec: StreamSpec, rows: int, rate: float, seed_value: int, restart_broker: str | None
) -> dict[str, Any]:
    started = time.perf_counter()
    topic = f"{spec.topic}-prove-{int(time.time())}"
    shutil.rmtree(s.work, ignore_errors=True)
    s.work.mkdir(parents=True)
    db.reset(s.warehouse_dsn)
    db.init(s.warehouse_dsn, spec)
    create_topics(s, topic, 6)
    truth = build(spec, rows, rate, seed_value)
    max_offsets = max(rows // 20, 1000)
    log = s.work / "job.log"

    def count() -> dict[str, int]:
        return db.counts(s.warehouse_dsn, spec)

    job = start_job(s, spec, topic, max_offsets, log)
    produced = [produce(s, topic, truth.phases[0], "phase1")]
    wait_for(lambda: count()["events"] >= truth.main_events * 0.15, job, 600, "first batches")
    at_crash = count()["events"]
    crash_code = kill(job)
    job = start_job(s, spec, topic, max_offsets, log)
    if restart_broker:
        subprocess.run(restart_broker, shell=True, check=True)
    phase2_start = datetime.now(UTC)
    produced.append(produce(s, topic, truth.phases[1], "phase2"))
    try:
        wait_for(
            lambda: (
                (n := count())["events"] >= truth.main_events and n["dead_letter"] >= truth.main_dead_letter
            ),
            job,
            900,
            "phase 1 and 2 to land",
        )
        produced.append(produce(s, topic, truth.phases[2], "phase3"))
        wait_for(
            lambda: (n := count())["events"] >= len(truth.events) and n["windows"] >= len(truth.windows),
            job,
            600,
            "late events and window close",
        )
        time.sleep(5)
        stalled = None
    except StreamStalled as e:
        stalled = str(e)
    kill(job)
    report = verify(s, spec, truth, topic, phase2_start)
    checks = {
        "producer_no_failures": all(not p.get("failed") for p in produced),
        "job_killed_mid_stream": crash_code == -9 and 0 < at_crash < truth.main_events,
        "stream_finished": stalled is None,
        "no_missing_events": report["missing_events"] == 0,
        "no_unexpected_events": report["unexpected_events"] == 0,
        "no_value_mismatches": report["value_mismatches"] == 0,
        "dead_letter_exactly_once": report["dead_letter_missing"] == 0 and report["dead_letter_extra"] == 0,
        "windows_exact": report["windows_wrong"] == 0 and report["windows_unexpected"] == 0,
        "too_late_dropped": report["dropped_by_watermark"] == truth.planted["too_late"],
    }
    return {
        "rows": rows,
        "fault_rate": rate,
        "seed": seed_value,
        "topic": topic,
        "passed": all(checks.values()),
        "checks": checks,
        "planted": truth.planted,
        "events_at_crash": at_crash,
        "broker_restarted": bool(restart_broker),
        "stalled": stalled,
        "report": report,
        "producer": produced,
        "seconds": round(time.perf_counter() - started, 1),
    }

import json
import random
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta

from faultline_core.chaos import inject
from faultline_core.generate import EPOCH, Row, generate, row

from fl_stream.spec import StreamSpec


@dataclass
class StreamTruth:
    phases: list[list[str]] = field(default_factory=list)
    events: dict[str, Row] = field(default_factory=dict)
    main_events: int = 0
    main_dead_letter: int = 0
    dead_letter: Counter[tuple[str, str]] = field(default_factory=Counter)
    windows: dict[tuple[str, ...], tuple[int, float]] = field(default_factory=dict)
    planted: dict[str, int] = field(default_factory=dict)


def iso(v: object) -> object:
    return v.isoformat() if isinstance(v, datetime) else v


def line(spec: StreamSpec, r: Row) -> str:
    k = r.get(spec.partition_key)
    return f"{'' if k is None else k}\t{json.dumps(r, default=iso)}"


def window_key(spec: StreamSpec, r: Row) -> tuple[str, ...]:
    t = r[spec.event_time]
    assert isinstance(t, datetime)
    w = spec.window_seconds
    start = EPOCH + timedelta(seconds=(int((t - EPOCH).total_seconds()) // w) * w)
    return (start.isoformat(), *(str(r[d]) for d in spec.dimensions))


def build(spec: StreamSpec, rows: int, rate: float, seed_value: int) -> StreamTruth:
    c = spec.contract
    rng = random.Random(seed_value)
    clean = generate(c, rows, rng, {})
    clock = 0
    for r in clean:
        clock += rng.randint(1, 3)
        r[spec.event_time] = EPOCH + timedelta(seconds=clock)
    out, labels = inject(c, clean, rng, rate, typed=False, duplicates=False)
    valid = [i for i, label in enumerate(labels) if label is None]
    late = rng.sample(valid, int(rows * rate))
    for i in late:
        t = out[i][spec.event_time]
        assert isinstance(t, datetime)
        out[i][spec.event_time] = t - timedelta(seconds=rng.randint(120, 300))
    stream: list[tuple[str, Row | None, str | None]] = [
        (line(spec, r), r, lb) for r, lb in zip(out, labels, strict=True)
    ]
    for i in sorted(rng.sample(valid, int(rows * rate)), reverse=True):
        stream.insert(min(i + rng.randint(1, 50), len(stream)), (line(spec, out[i]), out[i], None))
    malformed = int(rows * rate / 4)
    for _ in range(malformed):
        stream.insert(
            rng.randrange(len(stream)), (f"\t{{not json {rng.randrange(10**6)}", None, "parse_error")
        )
    truth = StreamTruth()
    for _, r, label in stream:
        if label:
            truth.dead_letter[(str(r[c.key]) if r else "", label)] += 1
        elif r is not None:
            truth.events[str(r[c.key])] = r
    for r in truth.events.values():
        k = window_key(spec, r)
        n, total = truth.windows.get(k, (0, 0.0))
        m = r[spec.measure]
        truth.windows[k] = (n + 1, total + (float(m) if isinstance(m, int | float) else 0.0))
    truth.main_events = len(truth.events)
    truth.main_dead_letter = sum(truth.dead_letter.values())
    too_late = []
    for i in range(max(int(rows * rate / 4), 1)):
        r = row(c, rows + i, rng, {})
        r[c.key] = f"{c.name[:3]}_late_{i:08d}"
        r[spec.event_time] = EPOCH + timedelta(seconds=rng.randint(1, max(clock // 10, 2)))
        too_late.append(r)
    flush = row(c, rows + len(too_late), rng, {})
    flush[c.key] = f"{c.name[:3]}_flush"
    flush[spec.event_time] = EPOCH + timedelta(seconds=clock + 3600)
    for r in [*too_late, flush]:
        truth.events[str(r[c.key])] = r
    lines = [s for s, _, _ in stream]
    half = len(lines) // 2
    truth.phases = [lines[:half], lines[half:], [line(spec, r) for r in [*too_late, flush]]]
    truth.planted = {
        "events_sent": sum(len(p) for p in truth.phases),
        "duplicates": int(rows * rate),
        "late_within_watermark": len(late),
        "too_late": len(too_late),
        "malformed": malformed,
        "invalid_values": sum(1 for lb in labels if lb),
    }
    return truth

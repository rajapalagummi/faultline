import json
from dataclasses import dataclass
from pathlib import Path

import yaml
from faultline_core.contract import Contract, load

UNITS = {"second": 1, "minute": 60, "hour": 3600}


@dataclass(frozen=True)
class StreamSpec:
    contract: Contract
    event_time: str
    partition_key: str
    watermark: str
    window: str
    dimensions: tuple[str, ...]
    measure: str

    @property
    def topic(self) -> str:
        return self.contract.location

    @property
    def window_seconds(self) -> int:
        return seconds(self.window)


def seconds(text: str) -> int:
    n, unit = text.split()
    return int(n) * UNITS[unit.rstrip("s")]


def load_spec(path: Path) -> StreamSpec:
    c = load(path)
    raw = yaml.safe_load(path.read_text())["stream"]
    spec = StreamSpec(
        contract=c,
        event_time=raw["event_time"],
        partition_key=raw["partition_key"],
        watermark=raw["watermark"],
        window=raw["window"],
        dimensions=tuple(raw["dimensions"]),
        measure=raw["measure"],
    )
    named = [spec.event_time, spec.partition_key, spec.measure, *spec.dimensions]
    missing = [n for n in named if n not in c.columns]
    if c.kind != "kafka" or missing or c.field(spec.event_time).type != "timestamp":
        raise ValueError(
            f"{path.name}: needs a kafka source, a timestamp event_time and known fields {missing}"
        )
    seconds(spec.watermark)
    return spec


def rules_json(spec: StreamSpec) -> str:
    c = spec.contract
    return json.dumps(
        {
            "name": c.name,
            "key": c.key,
            "event_time": spec.event_time,
            "watermark": spec.watermark,
            "window": spec.window,
            "dimensions": list(spec.dimensions),
            "measure": spec.measure,
            "fields": [
                {
                    "name": f.name,
                    "type": f.type,
                    "nullable": f.nullable,
                    "allowed": list(f.allowed) if f.allowed else None,
                    "min": f.min,
                    "max": f.max,
                }
                for f in c.fields
            ],
        },
        indent=2,
    )

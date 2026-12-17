import json
from datetime import UTC, datetime

from faultline_core.contract import Contract, Field
from faultline_core.generate import Row

Rejected = tuple[str, str, str]


def coerce(f: Field, v: object) -> object:
    match f.type:
        case "int":
            if isinstance(v, bool) or not isinstance(v, int | str):
                raise ValueError
            return int(v)
        case "float":
            if isinstance(v, bool) or not isinstance(v, int | float | str):
                raise ValueError
            return float(v)
        case "bool":
            if not isinstance(v, bool):
                raise ValueError
            return v
        case "timestamp":
            d = v if isinstance(v, datetime) else datetime.fromisoformat(v) if isinstance(v, str) else None
            if d is None:
                raise ValueError
            return d if d.tzinfo else d.replace(tzinfo=UTC)
    if not isinstance(v, str):
        raise ValueError
    return v


def check(c: Contract, r: Row) -> tuple[tuple[object, ...] | None, str | None]:
    out: list[object] = []
    for f in c.fields:
        v = r.get(f.name)
        if v is None:
            if not f.nullable:
                return None, f"null_required:{f.name}"
            out.append(None)
            continue
        try:
            v = coerce(f, v)
        except ValueError:
            return None, f"bad_type:{f.name}"
        if f.allowed is not None and v not in f.allowed:
            return None, f"out_of_range:{f.name}"
        if isinstance(v, int | float) and (
            (f.min is not None and v < f.min) or (f.max is not None and v > f.max)
        ):
            return None, f"out_of_range:{f.name}"
        out.append(v)
    return tuple(out), None


def payload(r: Row) -> str:
    return json.dumps(r, default=str)


def partition(c: Contract, rows: list[Row]) -> tuple[list[tuple[object, ...]], list[Rejected]]:
    good: list[tuple[object, ...]] = []
    bad: list[Rejected] = []
    for r in rows:
        clean, reason = check(c, r)
        if clean is None:
            bad.append((str(r.get(c.key)), reason or "", payload(r)))
        else:
            good.append(clean)
    return good, bad

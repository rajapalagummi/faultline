import random

from faultline_core.contract import Contract, Field
from faultline_core.generate import Row

FAULTS = ("null_required", "out_of_range", "bad_type", "orphan")


def candidates(c: Contract, typed: bool) -> dict[str, list[Field]]:
    open_fields = [f for f in c.fields if f.name not in (c.key, c.cursor)]
    return {
        "null_required": [f for f in open_fields if not f.nullable],
        "out_of_range": [
            f for f in open_fields if not f.ref and (f.allowed or f.min is not None or f.max is not None)
        ],
        "bad_type": [] if typed else [f for f in open_fields if not f.ref],
        "orphan": [f for f in open_fields if f.ref],
    }


def broken(kind: str, f: Field) -> object:
    match kind:
        case "null_required":
            return None
        case "orphan":
            return -1 if f.type == "int" else "missing_parent"
        case "bad_type":
            return 12345 if f.type == "str" else "not_a_number"
    if f.allowed:
        return "zz_invalid" if f.type == "str" else -999999
    if f.min is not None:
        return int(f.min) - 1 if f.type == "int" else f.min - 1
    return int(f.max or 0) + 1 if f.type == "int" else (f.max or 0) + 1


def inject(
    c: Contract, rows: list[Row], rng: random.Random, rate: float, typed: bool, duplicates: bool
) -> tuple[list[Row], list[str | None]]:
    out = [dict(r) for r in rows]
    labels: list[str | None] = [None] * len(out)
    pools = candidates(c, typed)
    kinds = [k for k in FAULTS if pools[k]]
    for i in rng.sample(range(len(out)), int(len(out) * rate)):
        kind = rng.choice(kinds)
        f = rng.choice(pools[kind])
        out[i][f.name] = broken(kind, f)
        labels[i] = f"{kind}:{f.name}"
    if duplicates:
        for i in rng.sample(range(len(rows)), int(len(rows) * rate)):
            out.append(dict(out[i]))
            labels.append(labels[i])
        order = list(range(len(out)))
        rng.shuffle(order)
        out = [out[i] for i in order]
        labels = [labels[i] for i in order]
    return out, labels

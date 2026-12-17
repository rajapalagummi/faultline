import random
from datetime import UTC, datetime, timedelta

from faultline_core.contract import Contract, Field

EPOCH = datetime(2026, 1, 1, tzinfo=UTC)
WINDOW_SECONDS = 90 * 86400

Row = dict[str, object]


def value(f: Field, rng: random.Random, refs: dict[str, list[object]]) -> object:
    if f.nullable and rng.random() < 0.05:
        return None
    if f.ref:
        return rng.choice(refs[f.ref])
    if f.allowed:
        return rng.choice(f.allowed)
    lo = f.min if f.min is not None else 0
    hi = f.max if f.max is not None else 1000
    match f.type:
        case "int":
            return rng.randint(int(lo), int(hi))
        case "float":
            return round(rng.uniform(lo, hi), 4)
        case "bool":
            return rng.random() < 0.5
        case "timestamp":
            return EPOCH + timedelta(seconds=rng.randrange(WINDOW_SECONDS))
        case _:
            return f"{f.name}_{rng.randrange(10**8):08d}"


def key_value(c: Contract, i: int) -> object:
    return i + 1 if c.field(c.key).type == "int" else f"{c.name[:3]}_{i + 1:010d}"


def row(c: Contract, i: int, rng: random.Random, refs: dict[str, list[object]]) -> Row:
    r = {f.name: value(f, rng, refs) for f in c.fields}
    r[c.key] = key_value(c, i)
    return r


def generate(c: Contract, n: int, rng: random.Random, refs: dict[str, list[object]]) -> list[Row]:
    return [row(c, i, rng, refs) for i in range(n)]

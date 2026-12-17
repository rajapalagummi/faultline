import random
from collections import Counter
from dataclasses import dataclass, field
from datetime import timedelta

from faultline_core.chaos import inject
from faultline_core.contract import Contract
from faultline_core.generate import EPOCH, Row, generate, value

from fl_ingest.config import Settings
from fl_ingest.sources import BlobSource, MongoSource, PostgresSource, nest, source


@dataclass
class Truth:
    expected: dict[str, dict[object, Row]] = field(default_factory=dict)
    quarantine: dict[str, Counter[tuple[str, str]]] = field(default_factory=dict)
    refs: dict[str, list[object]] = field(default_factory=dict)
    duplicates: dict[str, int] = field(default_factory=dict)


def size(kind: str, rows: int) -> int:
    return {"postgres": max(rows // 20, 100), "blob": rows, "mongo": max(rows // 4, 100)}[kind]


def write_blob(src: BlobSource, c: Contract, out: list[Row], labels: list[str | None], files: int) -> None:
    per = max(len(out) // files, 1)
    chunks = [list(range(i, min(i + per, len(out)))) for i in range(0, len(out), per)]
    victim = next(f for f in c.fields if not f.nullable and f.name not in (c.key, c.cursor) and not f.path)
    docs = [nest(c, r) for r in out]
    for j in chunks[len(chunks) // 2]:
        docs[j][f"{victim.name}_v2"] = docs[j].pop(victim.name)
        labels[j] = f"drift:{victim.name}"
    src.write_files([[docs[j] for j in chunk] for chunk in chunks])


def seed(
    s: Settings, contracts: list[Contract], rows: int, rate: float, seed_value: int, files: int = 20
) -> Truth:
    rng = random.Random(seed_value)
    truth = Truth()
    for c in contracts:
        src = source(s, c)
        src.reset()
        clean = generate(c, size(c.kind, rows), rng, truth.refs)
        out, labels = inject(c, clean, rng, rate, typed=c.kind == "postgres", duplicates=c.kind != "postgres")
        if isinstance(src, BlobSource):
            write_blob(src, c, out, labels, files)
        else:
            src.write(out)
        truth.expected[c.name] = {r[c.key]: r for r, label in zip(out, labels, strict=True) if label is None}
        truth.quarantine[c.name] = Counter(
            (str(r[c.key]), label) for r, label in zip(out, labels, strict=True) if label
        )
        truth.duplicates[c.name] = len(out) - len(clean)
        truth.refs[f"{c.name}.{c.key}"] = list(truth.expected[c.name])
    return truth


def late_updates(s: Settings, contracts: list[Contract], truth: Truth, count: int, seed_value: int) -> int:
    rng = random.Random(seed_value + 1)
    applied = 0
    for c in contracts:
        if c.cursor is None:
            continue
        src = source(s, c)
        assert isinstance(src, PostgresSource | MongoSource)
        clean_keys = sorted(truth.expected[c.name], key=str)
        faulted_keys = sorted({k for k, _ in truth.quarantine[c.name]} - {str(k) for k in clean_keys})
        targets = [(k, False) for k in rng.sample(clean_keys, min(count, len(clean_keys)))]
        targets += [(k, True) for k in faulted_keys[: max(count // 5, 1)]]
        for i, (k, fix) in enumerate(targets):
            key = int(str(k)) if c.field(c.key).type == "int" else k
            values = {
                f.name: value(f, rng, truth.refs)
                for f in c.fields
                if f.name not in (c.key, c.cursor) and (fix or not f.ref)
            }
            values[c.cursor] = EPOCH + timedelta(days=200, seconds=i)
            src.update(key, values)
            if fix:
                truth.expected[c.name][key] = {c.key: key, **values}
            else:
                truth.expected[c.name][key].update(values)
            applied += 1
    return applied

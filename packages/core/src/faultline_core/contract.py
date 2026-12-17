import re
from dataclasses import dataclass
from pathlib import Path

import yaml

TYPES = ("int", "float", "str", "bool", "timestamp")
KINDS = ("postgres", "mongo", "blob", "kafka")
IDENT = re.compile(r"^[a-z_][a-z0-9_]*$")


@dataclass(frozen=True)
class Field:
    name: str
    type: str
    nullable: bool = False
    allowed: tuple[object, ...] | None = None
    min: float | None = None
    max: float | None = None
    path: str | None = None
    ref: str | None = None

    @property
    def ref_table(self) -> str:
        return (self.ref or "").split(".")[0]

    @property
    def ref_column(self) -> str:
        return (self.ref or ".").split(".")[1]


@dataclass(frozen=True)
class Contract:
    name: str
    kind: str
    location: str
    key: str
    cursor: str | None
    fields: tuple[Field, ...]

    @property
    def columns(self) -> list[str]:
        return [f.name for f in self.fields]

    def field(self, name: str) -> Field:
        return next(f for f in self.fields if f.name == name)


def load(path: Path) -> Contract:
    raw = yaml.safe_load(path.read_text())
    fields = []
    for name, spec in raw["fields"].items():
        spec = dict(spec)
        if "allowed" in spec:
            spec["allowed"] = tuple(spec["allowed"])
        fields.append(Field(name=name, **spec))
    c = Contract(
        name=raw["name"],
        kind=raw["source"]["kind"],
        location=raw["source"]["location"],
        key=raw["key"],
        cursor=raw.get("cursor"),
        fields=tuple(fields),
    )
    problems = [f"bad identifier {n}" for n in [c.name, *c.columns] if not IDENT.match(n)]
    problems += [f"unknown type {f.type} on {f.name}" for f in c.fields if f.type not in TYPES]
    problems += [f"bad ref {f.ref} on {f.name}" for f in c.fields if f.ref and f.ref.count(".") != 1]
    if c.kind not in KINDS:
        problems.append(f"unknown source kind {c.kind}")
    if c.key not in c.columns:
        problems.append(f"key {c.key} is not a field")
    if c.cursor is not None and c.cursor not in c.columns:
        problems.append(f"cursor {c.cursor} is not a field")
    if c.kind in ("postgres", "mongo") and c.cursor is None:
        problems.append(f"{c.kind} sources need a cursor")
    if problems:
        raise ValueError(f"{path.name}: {'; '.join(problems)}")
    return c


def load_dir(directory: Path) -> list[Contract]:
    pending = {c.name: c for c in map(load, sorted(directory.glob("*.yaml")))}
    ordered: list[Contract] = []
    while pending:
        ready = [c for c in pending.values() if all(f.ref_table not in pending for f in c.fields if f.ref)]
        if not ready:
            raise ValueError(f"circular refs between {sorted(pending)}")
        for c in ready:
            ordered.append(pending.pop(c.name))
    return ordered

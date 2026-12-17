import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import psycopg
from azure.storage.blob import ContainerClient
from faultline_core.contract import Contract
from faultline_core.generate import Row
from pymongo import MongoClient

from fl_ingest.config import Settings
from fl_ingest.sqltext import q

PG_TYPES = {
    "int": "bigint",
    "float": "double precision",
    "str": "text",
    "bool": "boolean",
    "timestamp": "timestamptz",
}


class DriftError(Exception):
    pass


@dataclass
class Batch:
    rows: list[Row]
    marker: str
    state: dict[str, Any]
    drift: str | None = None


def path_of(c: Contract, name: str) -> str:
    return c.field(name).path or name


def nest(c: Contract, r: Row) -> dict[str, Any]:
    doc: dict[str, Any] = {}
    for f in c.fields:
        parts = (f.path or f.name).split(".")
        target = doc
        for p in parts[:-1]:
            target = target.setdefault(p, {})
        target[parts[-1]] = r[f.name]
    return doc


def flatten(c: Contract, doc: dict[str, Any]) -> Row:
    out: Row = {}
    for f in c.fields:
        v: Any = doc
        for p in (f.path or f.name).split("."):
            v = v.get(p) if isinstance(v, dict) else None
        out[f.name] = v
    return out


def iso(v: object) -> object:
    return v.isoformat() if isinstance(v, datetime) else v


class PostgresSource:
    def __init__(self, s: Settings, c: Contract):
        self.c = c
        self.conn = psycopg.connect(s.source_dsn, autocommit=True)
        self.schema, self.table = c.location.split(".")

    def check_drift(self) -> None:
        found = {
            r[0]
            for r in self.conn.execute(
                "select column_name from information_schema.columns "
                "where table_schema = %s and table_name = %s",
                (self.schema, self.table),
            )
        }
        missing = sorted(set(self.c.columns) - found)
        if missing:
            raise DriftError(f"drift:missing_columns:{','.join(missing)}")

    def batches(self, wm: dict[str, Any] | None, size: int) -> Iterator[Batch]:
        c = self.c
        cols = ", ".join(c.columns)
        while True:
            where = f"where ({c.cursor}, {c.key}) > (%s::timestamptz, %s)" if wm else ""
            params = (wm["cursor"], wm["key"]) if wm else ()
            cur = self.conn.execute(
                q(f"select {cols} from {c.location} {where} order by {c.cursor}, {c.key} limit {size}"),
                params,
            )
            rows = [dict(zip(c.columns, r, strict=True)) for r in cur]
            if not rows:
                return
            last = rows[-1]
            new = {"cursor": iso(last[c.cursor or ""]), "key": last[c.key]}
            yield Batch(rows, json.dumps(wm), new)
            wm = new

    def write(self, rows: list[Row]) -> None:
        c = self.c
        defs = ", ".join(f"{f.name} {PG_TYPES[f.type]}" for f in c.fields)
        self.conn.execute(q(f"create schema if not exists {self.schema}"))
        self.conn.execute(q(f"create table if not exists {c.location} ({defs}, primary key ({c.key}))"))
        with self.conn.cursor().copy(q(f"copy {c.location} ({', '.join(c.columns)}) from stdin")) as cp:
            for r in rows:
                cp.write_row([r[n] for n in c.columns])

    def update(self, key: object, values: Row) -> None:
        sets = ", ".join(f"{n} = %s" for n in values)
        self.conn.execute(
            q(f"update {self.c.location} set {sets} where {self.c.key} = %s"), (*values.values(), key)
        )

    def reset(self) -> None:
        self.conn.execute(q(f"drop table if exists {self.c.location}"))


class MongoSource:
    def __init__(self, s: Settings, c: Contract):
        self.c = c
        self.coll = MongoClient(s.mongo_uri, tz_aware=True)[s.mongo_db][c.location]

    def check_drift(self) -> None:
        return None

    def batches(self, wm: dict[str, Any] | None, size: int) -> Iterator[Batch]:
        c = self.c
        cp, kp = path_of(c, c.cursor or ""), path_of(c, c.key)
        while True:
            query: dict[str, Any] = {}
            if wm:
                ts = datetime.fromisoformat(wm["cursor"])
                query = {"$or": [{cp: {"$gt": ts}}, {cp: ts, kp: {"$gt": wm["key"]}}]}
            docs = list(self.coll.find(query, {"_id": 0}).sort([(cp, 1), (kp, 1)]).limit(size))
            if not docs:
                return
            rows = [flatten(c, d) for d in docs]
            last = rows[-1]
            new = {"cursor": iso(last[c.cursor or ""]), "key": last[c.key]}
            yield Batch(rows, json.dumps(wm), new)
            wm = new

    def write(self, rows: list[Row]) -> None:
        docs = [nest(self.c, r) for r in rows]
        for i in range(0, len(docs), 10000):
            self.coll.insert_many(docs[i : i + 10000])
        self.coll.create_index([(path_of(self.c, self.c.cursor or ""), 1), (path_of(self.c, self.c.key), 1)])

    def update(self, key: object, values: Row) -> None:
        self.coll.update_many(
            {path_of(self.c, self.c.key): key}, {"$set": {path_of(self.c, n): v for n, v in values.items()}}
        )

    def reset(self) -> None:
        self.coll.drop()


class BlobSource:
    def __init__(self, s: Settings, c: Contract):
        self.c = c
        self.container = ContainerClient.from_connection_string(s.blob_conn, s.blob_container)

    def check_drift(self) -> None:
        return None

    def batches(self, done: set[str]) -> Iterator[Batch]:
        c = self.c
        for b in sorted(self.container.list_blobs(name_starts_with=c.location), key=lambda b: b.name):
            if b.name in done:
                continue
            text = self.container.download_blob(b.name).readall().decode()
            docs = [json.loads(line) for line in text.splitlines() if line]
            roots = {(f.path or f.name).split(".")[0] for f in c.fields if not f.nullable}
            missing = sorted(roots - set(docs[0])) if docs else []
            drift = f"drift:{missing[0]}" if missing else None
            yield Batch([flatten(c, d) for d in docs], b.name, {"blob": b.name, "etag": b.etag}, drift)

    def write_files(self, files: list[list[dict[str, Any]]]) -> None:
        if not self.container.exists():
            self.container.create_container()
        for i, docs in enumerate(files):
            body = "\n".join(json.dumps(d, default=iso) for d in docs)
            self.container.upload_blob(f"{self.c.location}part-{i:05d}.jsonl", body, overwrite=True)

    def reset(self) -> None:
        if self.container.exists():
            for b in self.container.list_blobs(name_starts_with=self.c.location):
                self.container.delete_blob(b.name)


def source(s: Settings, c: Contract) -> PostgresSource | MongoSource | BlobSource:
    return {"postgres": PostgresSource, "mongo": MongoSource, "blob": BlobSource}[c.kind](s, c)

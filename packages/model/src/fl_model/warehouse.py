import importlib
import os
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import duckdb
import pandas as pd

TIMESTAMPS = ("signup_at", "updated_at", "event_time", "created_at", "assigned_at", "_loaded_at")


@dataclass(frozen=True)
class Target:
    kind: str
    duckdb_path: Path
    project: str
    raw: str
    dataset: str

    def table(self, name: str, schema: str | None = None) -> str:
        s = schema or self.dataset
        return f"`{self.project}.{s}.{name}`" if self.kind == "bigquery" else f"{s}.{name}"


def target(kind: str) -> Target:
    env = os.environ.get
    return Target(
        kind=kind,
        duckdb_path=Path(env("FL_DUCKDB_PATH", ".fl-model/warehouse.duckdb")),
        project=env("FL_BQ_PROJECT", ""),
        raw=env("FL_BQ_RAW_DATASET", "raw") if kind == "bigquery" else "raw",
        dataset=env("FL_BQ_DATASET", "faultline") if kind == "bigquery" else "main",
    )


def bigquery() -> Any:
    return importlib.import_module("google.cloud.bigquery")


def bq() -> Any:
    return bigquery().Client(project=os.environ["FL_BQ_PROJECT"])


def reset(t: Target) -> None:
    if t.kind == "duckdb":
        t.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        t.duckdb_path.unlink(missing_ok=True)
        return
    client = bq()
    for ds in (t.raw, t.dataset):
        client.delete_dataset(f"{t.project}.{ds}", delete_contents=True, not_found_ok=True)
        client.create_dataset(f"{t.project}.{ds}")


def load(t: Target, frames: dict[str, pd.DataFrame], loaded_at: datetime) -> None:
    for name, df in frames.items():
        df = df.assign(_loaded_at=loaded_at)
        replace = name == "users"
        if t.kind == "duckdb":
            with duckdb.connect(str(t.duckdb_path)) as con:
                con.execute("create schema if not exists raw")
                con.register("frame", df)
                exists = con.execute(
                    "select count(*) from information_schema.tables "
                    "where table_schema = 'raw' and table_name = ?",
                    [name],
                ).fetchone()
                if replace or not (exists and exists[0]):
                    con.execute(f"create or replace table raw.{name} as select * from frame")
                else:
                    con.execute(f"insert into raw.{name} select * from frame")
            continue
        aware = df.copy()
        for c in TIMESTAMPS:
            if c in aware:
                aware[c] = pd.to_datetime(aware[c]).dt.tz_localize("UTC")
        disposition = "WRITE_TRUNCATE" if replace else "WRITE_APPEND"
        bq().load_table_from_dataframe(
            aware,
            f"{t.project}.{t.raw}.{name}",
            job_config=bigquery().LoadJobConfig(write_disposition=disposition),
        ).result()


def query(t: Target, sql: str) -> pd.DataFrame:
    if t.kind == "duckdb":
        with duckdb.connect(str(t.duckdb_path), read_only=True) as con:
            return con.execute(sql).df()
    return bq().query(sql).to_dataframe()


def execute(t: Target, sql: str) -> int:
    if t.kind == "duckdb":
        with duckdb.connect(str(t.duckdb_path)) as con:
            con.execute(sql)
        return 0
    job = bq().query(sql)
    job.result()
    return int(job.total_bytes_processed or 0)


def bytes_scanned(t: Target, sql: str) -> int:
    job = bq().query(sql, job_config=bigquery().QueryJobConfig(dry_run=True, use_query_cache=False))
    return int(job.total_bytes_processed or 0)

import hashlib
import json
import os
import time
from typing import Any

import psycopg
from faultline_core.contract import Contract

from fl_ingest.config import Settings
from fl_ingest.sources import PG_TYPES, Batch, BlobSource, DriftError, source
from fl_ingest.sqltext import q
from fl_ingest.validate import partition

BOOTSTRAP = """
create schema if not exists fl;
create schema if not exists stg;
create schema if not exists raw;
create table if not exists fl.load_audit (
    batch_id text primary key,
    dataset text not null,
    marker text,
    status text not null,
    rows_in bigint default 0,
    rows_loaded bigint default 0,
    rows_quarantined bigint default 0,
    attempts int default 1,
    error text,
    finished_at timestamptz default now()
);
create table if not exists fl.watermark (
    dataset text primary key,
    value jsonb not null,
    updated_at timestamptz default now()
);
create table if not exists fl.file_manifest (
    dataset text,
    blob_name text,
    etag text,
    batch_id text,
    loaded_at timestamptz default now(),
    primary key (dataset, blob_name)
);
create table if not exists fl.quarantine (
    id bigserial primary key,
    batch_id text not null,
    dataset text not null,
    record_key text,
    reason text not null,
    payload jsonb,
    quarantined_at timestamptz default now()
);
create index if not exists quarantine_batch on fl.quarantine (batch_id);
"""

ORPHAN = """
    insert into fl.quarantine (batch_id, dataset, record_key, reason, payload)
    select p_batch_id, '{name}', s.{key}::text, 'orphan:{field}', to_jsonb(s) - '_batch_id'
    from stg.{name} s
    where s._batch_id = p_batch_id and s.{field} is not null
      and not exists (select 1 from raw.{ref_table} p where p.{ref_column} = s.{field});
    get diagnostics n = row_count;
    p_quarantined := p_quarantined + n;
    delete from stg.{name} s
    where s._batch_id = p_batch_id and s.{field} is not null
      and not exists (select 1 from raw.{ref_table} p where p.{ref_column} = s.{field});
"""

PROC = """
create or replace procedure fl.merge_{name}(
    p_batch_id text,
    inout p_status text default null,
    inout p_loaded bigint default 0,
    inout p_quarantined bigint default 0
)
language plpgsql as $$
declare
    n bigint;
begin
    p_quarantined := 0;
{orphans}
    with ranked as (
        select {cols}, row_number() over (partition by {key} order by {order}) as rn
        from stg.{name}
        where _batch_id = p_batch_id
    )
    merge into raw.{name} t
    using (select {cols} from ranked where rn = 1) s
    on t.{key} = s.{key}
    when matched{guard} then
        update set {sets}, _batch_id = p_batch_id, _loaded_at = now()
    when not matched then
        insert ({cols}, _batch_id) values ({source_cols}, p_batch_id);
    get diagnostics p_loaded = row_count;
    delete from stg.{name} where _batch_id = p_batch_id;
    p_status := 'SUCCESS';
exception when others then
    p_status := 'FAILED: ' || sqlerrm;
    p_loaded := 0;
    p_quarantined := 0;
end
$$;
"""


class LoadFailed(Exception):
    pass


def table_ddl(c: Contract) -> str:
    defs = ", ".join(f"{f.name} {PG_TYPES[f.type]}" for f in c.fields)
    return (
        f"create table if not exists raw.{c.name} ({defs}, _batch_id text, "
        f"_loaded_at timestamptz default now(), primary key ({c.key}));\n"
        f"create unlogged table if not exists stg.{c.name} ({defs}, _batch_id text);\n"
        f"create index if not exists {c.name}_batch on stg.{c.name} (_batch_id);"
    )


def proc_ddl(c: Contract) -> str:
    orphans = "".join(
        ORPHAN.format(name=c.name, key=c.key, field=f.name, ref_table=f.ref_table, ref_column=f.ref_column)
        for f in c.fields
        if f.ref
    )
    return PROC.format(
        name=c.name,
        key=c.key,
        cols=", ".join(c.columns),
        source_cols=", ".join(f"s.{n}" for n in c.columns),
        sets=", ".join(f"{n} = s.{n}" for n in c.columns if n != c.key),
        order=f"{c.cursor} desc" if c.cursor else c.key,
        guard=f" and s.{c.cursor} >= t.{c.cursor}" if c.cursor else "",
        orphans=orphans,
    )


def init(s: Settings, contracts: list[Contract]) -> None:
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        conn.execute(BOOTSTRAP)
        for c in contracts:
            conn.execute(q(table_ddl(c)))
            conn.execute(q(proc_ddl(c)))


def batch_id(c: Contract, marker: str) -> str:
    return hashlib.sha1(f"{c.name}|{marker}".encode()).hexdigest()[:16]


def crash_point() -> tuple[str, int, str] | None:
    raw = os.environ.get("FL_CRASH")
    if not raw:
        return None
    name, n, stage = raw.split(":")
    return name, int(n), stage


def audit(
    conn: psycopg.Connection,
    bid: str,
    c: Contract,
    marker: str,
    status: str,
    counts: tuple[int, ...],
    err: str | None,
) -> None:
    conn.execute(
        """
        insert into fl.load_audit
            (batch_id, dataset, marker, status, rows_in, rows_loaded, rows_quarantined, error)
        values (%s, %s, %s, %s, %s, %s, %s, %s)
        on conflict (batch_id) do update set
            status = excluded.status, rows_in = excluded.rows_in, rows_loaded = excluded.rows_loaded,
            rows_quarantined = excluded.rows_quarantined, error = excluded.error,
            attempts = fl.load_audit.attempts + 1, finished_at = now()
        """,
        (bid, c.name, marker, status, *counts, err),
    )


def load_batch(conn: psycopg.Connection, c: Contract, b: Batch, n: int) -> tuple[int, int, int]:
    bid = batch_id(c, b.marker)
    if b.drift:
        good, bad = [], [(str(r.get(c.key)), b.drift, json.dumps(r, default=str)) for r in b.rows]
    else:
        good, bad = partition(c, b.rows)
    crash = crash_point()
    counts = (len(b.rows), 0, len(bad))
    try:
        with conn.transaction():
            conn.execute("delete from fl.quarantine where batch_id = %s", (bid,))
            conn.execute(q(f"delete from stg.{c.name} where _batch_id = %s"), (bid,))
            with conn.cursor().copy(
                q(f"copy stg.{c.name} ({', '.join(c.columns)}, _batch_id) from stdin")
            ) as cp:
                for i, row in enumerate(good):
                    if crash == (c.name, n, "copy") and i == len(good) // 2:
                        os._exit(137)
                    cp.write_row((*row, bid))
            with conn.cursor().copy(
                "copy fl.quarantine (batch_id, dataset, record_key, reason, payload) from stdin"
            ) as cp:
                for key, reason, body in bad:
                    cp.write_row((bid, c.name, key, reason, body))
            status, loaded, orphans = conn.execute(
                q(f"call fl.merge_{c.name}(%s, null, null, null)"), (bid,)
            ).fetchone() or ("FAILED: no result", 0, 0)
            if status != "SUCCESS":
                raise LoadFailed(status)
            if crash == (c.name, n, "merge"):
                os._exit(137)
            if c.kind == "blob":
                conn.execute(
                    "insert into fl.file_manifest (dataset, blob_name, etag, batch_id) "
                    "values (%s, %s, %s, %s)",
                    (c.name, b.state["blob"], b.state["etag"], bid),
                )
            else:
                conn.execute(
                    """
                    insert into fl.watermark (dataset, value) values (%s, %s)
                    on conflict (dataset) do update set value = excluded.value, updated_at = now()
                    """,
                    (c.name, json.dumps(b.state)),
                )
            if crash == (c.name, n, "commit"):
                os._exit(137)
            counts = (len(b.rows), loaded, len(bad) + orphans)
            audit(conn, bid, c, b.marker, "DRIFT" if b.drift else "SUCCESS", counts, b.drift)
    except LoadFailed as e:
        audit(conn, bid, c, b.marker, "FAILED", (len(b.rows), 0, 0), str(e))
        raise
    return counts


def run_dataset(s: Settings, c: Contract, size: int) -> dict[str, Any]:
    src = source(s, c)
    start = time.perf_counter()
    totals = [0, 0, 0]
    batches = 0
    with psycopg.connect(s.warehouse_dsn, autocommit=True) as conn:
        try:
            src.check_drift()
        except DriftError as e:
            audit(conn, batch_id(c, "drift-check"), c, "drift-check", "DRIFT", (0, 0, 0), str(e))
            raise
        if isinstance(src, BlobSource):
            done = {
                r[0]
                for r in conn.execute("select blob_name from fl.file_manifest where dataset = %s", (c.name,))
            }
            stream = src.batches(done)
        else:
            row = conn.execute("select value from fl.watermark where dataset = %s", (c.name,)).fetchone()
            stream = src.batches(row[0] if row else None, size)
        for b in stream:
            batches += 1
            for i, v in enumerate(load_batch(conn, c, b, batches)):
                totals[i] += v
    seconds = time.perf_counter() - start
    return {
        "dataset": c.name,
        "batches": batches,
        "rows_in": totals[0],
        "rows_loaded": totals[1],
        "rows_quarantined": totals[2],
        "seconds": round(seconds, 2),
        "rows_per_second": round(totals[0] / seconds) if seconds else 0,
    }


def status(s: Settings) -> list[tuple[Any, ...]]:
    with psycopg.connect(s.warehouse_dsn) as conn:
        return conn.execute(
            """
            select dataset, status, count(*), sum(rows_in), sum(rows_loaded), sum(rows_quarantined),
                   max(finished_at)
            from fl.load_audit group by dataset, status order by dataset, status
            """
        ).fetchall()

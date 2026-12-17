from typing import Any, LiteralString, cast

import psycopg

from fl_stream.spec import StreamSpec

PG_TYPES = {
    "int": "bigint",
    "float": "double precision",
    "str": "text",
    "bool": "boolean",
    "timestamp": "timestamptz",
}


def q(text: str) -> LiteralString:
    return cast(LiteralString, text)


def ddl(spec: StreamSpec) -> str:
    c = spec.contract
    defs = ", ".join(f"{f.name} {PG_TYPES[f.type]}" for f in c.fields)
    dims = ", ".join(f"{d} text" for d in spec.dimensions)
    return f"""
    create schema if not exists stream;
    create table if not exists stream.batch_commits (
        query text, batch_id bigint, committed_at timestamptz default clock_timestamp(),
        primary key (query, batch_id)
    );
    create table if not exists stream.{c.name} (
        {defs}, kafka_partition int, kafka_offset bigint, kafka_ts timestamptz,
        ingested_at timestamptz default clock_timestamp(), primary key ({c.key})
    );
    create table if not exists stream.{c.name}_dead_letter (
        id bigserial primary key, record_key text, reason text not null, payload text,
        kafka_partition int, kafka_offset bigint, ingested_at timestamptz default clock_timestamp()
    );
    create table if not exists stream.{c.name}_windows (
        window_start timestamptz, window_end timestamptz, {dims}, events bigint,
        {spec.measure}_total double precision, updated_at timestamptz default clock_timestamp(),
        primary key (window_start, {", ".join(spec.dimensions)})
    );
    """


def init(dsn: str, spec: StreamSpec) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(q(ddl(spec)))


def reset(dsn: str) -> None:
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("drop schema if exists stream cascade")


def counts(dsn: str, spec: StreamSpec) -> dict[str, int]:
    n = spec.contract.name
    with psycopg.connect(dsn) as conn:
        row = conn.execute(
            q(
                f"select (select count(*) from stream.{n}), (select count(*) from stream.{n}_dead_letter), "
                f"(select count(*) from stream.{n}_windows), (select count(*) from stream.batch_commits)"
            )
        ).fetchone()
    events, dead, windows, commits = row or (0, 0, 0, 0)
    return {"events": events, "dead_letter": dead, "windows": windows, "batch_commits": commits}


def fetch(dsn: str, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    with psycopg.connect(dsn) as conn:
        return conn.execute(q(sql), params).fetchall()

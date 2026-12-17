# faultline

Contract-driven data engineering tools that are built to survive crashes, reruns, duplicates, bad rows, late data and schema drift, and that prove it on every run against planted ground truth.

**faultline** is, a set of five standalone data engineering tools that an umbrella CLI can activate together:

| # | Tool | Level | Status |
|---|------|-------|--------|
| 1 | `fl-ingest`: reliable batch ingestion | Beginner | **Released** |
| 2 | `fl-stream`: product event streaming (Kafka, Spark Structured Streaming in Scala) | Intermediate | **Released** |
| 3 | `fl-model`: dimensional models and metric layer (dbt, BigQuery) | Advanced | **Released** |
| 4 | `fl-lake`: medallion lakehouse (Databricks, Delta Lake, PySpark) | Expert | Planned |
| 5 | `fl-guard`: quality, lineage and observability control plane | Staff | Planned |

# fl-ingest

Batch ingestion from PostgreSQL, MongoDB and Azure Blob Storage into a PostgreSQL warehouse.

## What it guarantees

| Guarantee | How it is enforced |
|-----------|--------------------|
| A crash never leaves a partial load | Each batch (COPY to staging, quarantine, MERGE, watermark) runs in one transaction |
| A rerun never duplicates rows | Batch IDs are deterministic, so a rerun replaces its own batch; MERGE upserts on the business key; files are tracked in a manifest |
| No row is skipped at cursor boundaries | Incremental reads page on the pair (cursor, key), not the cursor alone |
| Bad rows never reach the warehouse silently | Every row is checked against its contract; failures land in `fl.quarantine` with the reason and full payload |
| Rows without a parent are caught | Stored procedures quarantine orphaned foreign keys in SQL before the MERGE |
| Older data never overwrites newer data | MERGE only updates when the incoming cursor is newer |
| Schema drift stops the load | A missing source column halts the dataset with exit code 2 and an audit record; a file with a renamed field is quarantined whole |
| Failures are recorded, not lost | Stored procedures catch errors and return them; every batch outcome is written to `fl.load_audit` |

## How it proves it

`fl-ingest prove` builds a known-truth scenario and checks the warehouse against it:

1. Generates users (Postgres), product events (JSON Lines files in Azure Blob) and AI agent interactions (nested MongoDB documents) from the contracts.
2. Plants faults with a ground-truth label on each one: missing required values, out-of-range values, wrong types, orphaned foreign keys, duplicates, and one file with a renamed field.
3. Kills the loader three times: in the middle of a COPY, after the MERGE, and just before commit.
4. Recovers, then reruns to confirm nothing new loads.
5. Applies late updates upstream, including fixes to rows that were quarantined earlier, and loads again.
6. Renames a source column and confirms the load halts without touching the warehouse.
7. Compares every warehouse row, value by value, and every quarantine entry against the ground truth, then writes `results/proof_<rows>.json`.

| Check | Meaning |
|-------|---------|
| `no_missing_rows`, `no_unexpected_rows` | The warehouse holds exactly the clean keys |
| `no_value_mismatches` | Every column equals its expected value, including late updates |
| `no_duplicate_keys` | Planted duplicates and crash reruns produced one row per key |
| `every_fault_quarantined`, `no_false_quarantines` | Each planted fault is caught once with the right reason, and nothing clean is rejected |
| `drift_halted_load`, `drift_logged` | Schema drift stopped the load and was recorded |

## Results

Measured by `fl-ingest prove --rows 100000` ([results/proof_100000.json](results/proof_100000.json)): 132,500 source records, 3 crash points, 240 late upstream updates. Every check passed.

| Dataset | Source | Rows loaded | Faults planted | Caught | False rejects | Duplicates planted |
|---------|--------|-------------|----------------|--------|---------------|--------------------|
| users | PostgreSQL | 4,920 | 100 | 100 | 0 | 0 |
| agent_interactions | MongoDB | 24,520 | 508 | 508 | 0 | 500 |
| events | Azure Blob | 93,201 | 7,034 (5,100 from one drifted file) | 7,034 | 0 | 2,000 |

The recovery run loaded 86,700 event rows in 1.2 seconds (72,373 rows/s) on a MacBook with PostgreSQL in Docker. Renaming a source column stopped the load with exit code 2 and left the warehouse unchanged.

## Architecture

```mermaid
flowchart LR
    PG[(Postgres app.users)] --> X[extract: keyset on cursor, key]
    MG[(MongoDB agent_interactions)] --> X
    BL[(Azure Blob events/*.jsonl)] --> F[extract: unprocessed files]
    X --> V[validate against contract]
    F --> V
    V -->|good rows, COPY| S[stg tables]
    V -->|bad rows, COPY| Q[fl.quarantine]
    S --> P[fl.merge_* procedures: orphan check, dedupe, MERGE]
    P --> R[raw tables]
    P --> Q
    P --> A[fl.load_audit, fl.watermark, fl.file_manifest]
```

## Contracts

One YAML file per dataset. Swap the files to point the tool at a different domain.

```yaml
name: agent_interactions
source: {kind: mongo, location: agent_interactions}
key: interaction_id
cursor: updated_at
fields:
  interaction_id: {type: str}
  user_id: {type: int, ref: users.user_id}
  feature: {type: str, allowed: [chat, summarize, code, search]}
  latency_ms: {type: int, min: 0, max: 120000, path: metrics.latency_ms}
  cost_usd: {type: float, min: 0, max: 50, path: usage.cost_usd}
  rating: {type: int, nullable: true, allowed: [-1, 1]}
  updated_at: {type: timestamp}
```

## Quickstart

```bash
docker compose up -d postgres mongo azurite
uv sync
uv run fl-ingest prove --rows 100000
uv run fl-ingest seed --rows 100000
uv run fl-ingest init
uv run fl-ingest run
uv run fl-ingest status
```

| Command | Purpose |
|---------|---------|
| `init` | Create the schemas, tables and stored procedures from the contracts |
| `run [--dataset NAME]` | Load everything new, parents first |
| `seed` | Fill the sources with generated data and planted faults |
| `prove` | Run the full crash and fault scenario and write the proof file |
| `status` | Summarize `fl.load_audit` |

Exit codes: 0 success, 2 schema drift, 3 load failure, 137 a planted crash.

## Orchestration and shipping

- **Airflow:** `dags/fl_ingest_dag.py` builds one task per contract and wires the parent tables first, hourly, with retries. Start it with `docker compose --profile airflow up -d` and open http://localhost:8080. The admin password is printed in the container logs.
- **CI:** every push runs ruff, pyright, the unit tests, the full `prove` scenario against real Postgres, MongoDB and Azurite, and uploads the proof file.
- **Release:** pushing a `v*` tag builds the `fl-ingest` image, pushes it to GitHub Container Registry, and creates a GitHub release.

## Design decisions

- **One transaction plus deterministic batch IDs.** With the transaction removed, the crash checks still pass because each rerun replaces its own batch. The transaction keeps the warehouse, quarantine, watermark and audit consistent at every moment, not only after a rerun.
- **Orphan checks run in SQL, not Python,** so they scale with the warehouse instead of loading parent keys into memory.
- **Additive drift is allowed; missing columns halt.** A new upstream column is ignored, but a missing column would load nulls, so the load stops.
- **Generated SQL uses only identifiers validated against `^[a-z_][a-z0-9_]*$`** when the contract loads.

## Limitations

- A child row that arrives before its parent is quarantined as an orphan; there is no replay command yet.
- MySQL sources and an SSIS package (which needs Windows) are planned.
- Kubernetes deployment comes with the umbrella tool.
- Throughput is single-node PostgreSQL. Scale-out belongs to `fl-lake`.

## AI-assisted development

Built with Claude Code. Every generated module was checked by:

- **Type checking and linting:** pyright and ruff. Linting caught a variable that shadowed the SQL helper in the verifier.
- **Unit tests:** including a property test that every planted fault is caught with exactly its labeled reason.
- **Mutation tests on the proof itself:** disabling the allowed-values check made `prove` fail on `no_unexpected_rows` and `every_fault_quarantined`, confirming the proof detects real defects.

# fl-stream

Product events flow from an idempotent Java producer through Kafka into a Spark Structured Streaming job written in Scala. The job lands every valid event once, routes bad records to a dead-letter table and topic, and keeps exact one-minute counts per event and platform, deduplicated and watermarked.

```mermaid
flowchart LR
    P[Java producer: acks=all, idempotent, keyed by user] --> K[(Kafka topic, 6 partitions)]
    K --> Q1[Scala query 1: parse and validate against contract]
    Q1 -->|valid| E[(stream.product_events)]
    Q1 -->|invalid| D[(stream.product_events_dead_letter)]
    Q1 -->|invalid| DT[(Kafka dead-letter topic)]
    K --> Q2[Scala query 2: watermark, dedupe, 1-minute windows]
    Q2 --> W[(stream.product_events_windows)]
    E & D & W --- C[(stream.batch_commits)]
```

## What it guarantees

| Guarantee | How it is enforced |
|-----------|--------------------|
| Each micro-batch lands exactly once, even after a crash | Kafka offsets live in Spark checkpoints; each sink claims its batch ID in `stream.batch_commits` inside the same Postgres transaction as the data, so a replayed batch is skipped |
| Duplicates never inflate counts | `dropDuplicatesWithinWatermark` on the event key before aggregation, plus a primary key on the events table |
| Late events within the watermark are counted in the right minute | Event-time windows with a 10-minute watermark |
| Events later than the watermark are dropped and reported, not silently mixed in | Spark drops them; the proof checks that the reported drops equal the planted ones |
| Bad records are never lost | Malformed JSON, missing values, wrong types and out-of-range values go to the dead-letter table with the exact reason, and to a dead-letter topic |
| No data is lost when the producer retries | `enable.idempotence=true` and `acks=all` |

## How it proves it

`fl-stream prove` plants duplicates, events up to 5 minutes late, events hours late, malformed JSON and invalid values, then:

1. Produces the first half and kills the Spark job with SIGKILL partway through.
2. Restarts it from its checkpoint (optionally restarting the Kafka broker too with `--restart-broker "docker compose restart kafka"`) and produces the second half.
3. Produces the too-late events and a final event that closes every open window.
4. Compares every landed event, every dead-letter reason and every window count and total against the ground truth, and records latency and throughput in `results/stream_proof_<rows>.json`.

The validation and window logic in `StreamJob.scala` was also checked on Spark 4.0 against 20,000 generated events using a file source in place of Kafka. All 19,701 valid events, all 500 dead-letter reasons and all 11,396 windows matched the planted truth, and all 100 too-late events were reported as dropped.

## Results

Measured by `fl-stream prove --rows 50000 --restart-broker "docker compose restart kafka"` ([results/stream_proof_50000.json](results/stream_proof_50000.json)). The Spark job was killed with SIGKILL after landing 9,538 events, and the Kafka broker was restarted when the job came back. Every check passed.

| Measure | Planted / expected | Landed |
|---------|--------------------|--------|
| Events sent | 51,501 | |
| Valid unique events | 49,251 | 49,251 (0 missing, 0 extra, 0 value mismatches) |
| Duplicates | 1,000 | 0 counted twice |
| Late events within the watermark | 1,000 | all counted in the right minute |
| Events later than the watermark | 250 | 250 dropped and reported |
| Dead-letter rows (malformed or invalid) | 1,250 | 1,250 with exact reasons |
| One-minute windows | 28,427 | 28,427 exact counts and totals |

The Java producer sent each 25,625-event phase at 18,504 to 28,782 events/s with 0 failures. Latency in this run (median 61 s) measures backlog after the crash and broker restart under a cap of 2,500 events per 2-second trigger, not steady-state speed.

## Running it

```bash
brew install openjdk@17 maven
docker compose up -d postgres kafka
mvn -q -f jvm/pom.xml package
uv sync
uv run fl-stream prove --rows 50000
uv run fl-stream init
uv run fl-stream run
```

## Limitations

- The dead-letter topic is at-least-once; the dead-letter table is exactly-once.
- Each micro-batch is collected to the driver before the Postgres write, so `--max-offsets` bounds batch size; scale-out writes belong to `fl-lake`.
- Runs on local Spark (`local[2]`).

# fl-model

A dbt project that turns raw product data into a star schema and product metrics, with the same SQL running on DuckDB and BigQuery. A product simulator plants known business effects, and the proof checks that every table is exactly right and that the marts surface every effect.

```mermaid
flowchart LR
    R[(raw: users, events, agent_interactions, experiment_assignments)] --> S[staging views]
    R --> SN[users_snapshot: SCD Type 2]
    S --> F[fct_events, fct_agent_interactions: incremental, partitioned, clustered]
    F --> SE[fct_sessions]
    SN --> D[dim_users, dim_users_history]
    F & D --> M[mart_funnel, mart_retention, mart_experiment, mart_agent_daily]
```

| Layer | Models |
|-------|--------|
| Facts | `fct_events` and `fct_agent_interactions` (incremental on load time, deduplicated; partitioned by date and clustered on BigQuery), `fct_sessions` (new session after more than 30 minutes idle) |
| Dimensions | `dim_users`, `dim_users_history` (SCD Type 2 from a dbt snapshot), `dim_date` |
| Marts | Signup funnel, weekly retention cohorts by platform and app version, experiment readout with lift, 95% interval and sample-ratio check, daily agent quality (success rate, exact p50 and p95 latency, cost per interaction) |
| Tests | 17 dbt tests: keys, accepted values, relationships, funnel ordering, sample-ratio mismatch |

Each mart's assumptions are written in `dbt/models/schema.yml` and show up in `dbt docs`.

## How it proves it

`fl-model prove` simulates a product with an AI assistant and plants four effects: a +3.0 point A/B conversion lift, a 40% drop in daily return rate for one Android release, a 1.6x latency slowdown on the large model, and a 2x cost increase on the code feature. Then it:

1. Loads the first 6 weeks, takes a snapshot and builds everything.
2. Loads the last 2 weeks with late events, duplicate events and changed user plans, then builds incrementally.
3. Rebuilds every table independently in pandas and compares it row by row with the warehouse.
4. Rebuilds the incremental facts from scratch and checks they equal the incremental result.
5. Reads the four planted effects back out of the marts.

Deliberately broken SQL fails the proof. Removing deduplication, changing the session gap to 10 minutes, and using `>=` instead of `>` at exactly 30 minutes were each caught.

## Results

Measured on DuckDB with `fl-model prove --users 10000` ([results/model_proof_duckdb_10000.json](results/model_proof_duckdb_10000.json)). Every check passed, and all 17 dbt tests passed on both builds.

| Table | Rows | Matches independent rebuild |
|-------|------|-----------------------------|
| fct_events | 421,915 | yes |
| fct_agent_interactions | 117,162 | yes |
| fct_sessions | 78,238 | yes |
| dim_users / dim_users_history | 10,000 / 10,142 | yes |
| mart_funnel / mart_retention / mart_agent_daily | 196 / 140 / 672 | yes |
| mart_experiment | 1 | yes |

| Planted effect | Planted | Found in marts |
|----------------|---------|----------------|
| A/B conversion lift | +3.0 points | +3.24 points, 95% interval 1.95 to 4.53, z = 4.93 |
| Android release retention drop | 40% lower daily return | 28% lower week-1 retention (0.598 vs 0.829) |
| Large-model latency | 1.6x | 1.58x median daily p95 |
| Code-feature cost | 2.0x | 2.01x cost per interaction |

The incremental build absorbed 5,913 late or duplicate events and still equals a full rebuild.

## Running it

```bash
uv sync
uv run fl-model prove --users 10000
```

On BigQuery (the GCP free trial covers it):

```bash
gcloud auth application-default login
uv pip install "dbt-bigquery>=1.9" "google-cloud-bigquery[pandas]>=3.25"
export FL_BQ_PROJECT=your-project-id
uv run fl-model prove --target bigquery --users 10000
```

The BigQuery run also reports bytes scanned for a one-day query against the partitioned fact table versus the raw table.

## Limitations

- The BigQuery target has not been run yet; the DuckDB results above are the verified ones.
- Week-1 retention captures the planted daily drop only partly, because a user counts as retained after one active day.
- Plan changes between two loads collapse into one SCD2 version, as with any snapshot-based history.

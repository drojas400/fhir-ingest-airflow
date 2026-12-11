# FHIR Ingest with Apache Airflow

[![CI/CD](https://github.com/drojas400/fhir-ingest-airflow/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/drojas400/fhir-ingest-airflow/actions/workflows/ci.yml)

Incremental, idempotent ingestion of FHIR R4 `Patient` and `Observation` resources
from the public [HAPI FHIR](https://hapi.fhir.org/baseR4) test server into PostgreSQL,
orchestrated with Apache Airflow 3, with an audit trail and data-quality checks.

It runs hourly on a small shared VPS next to production websites, so it is also an
exercise in operating a pipeline under tight resource and safety constraints.

## Architecture

```mermaid
flowchart LR
    HAPI["HAPI FHIR R4<br/>public server"] -->|"paged search<br/>_lastUpdated >= watermark"| EX["extract_*"]
    EX -->|"upsert page + advance watermark<br/>(one transaction per page)"| RAW[("raw.fhir_resource<br/>jsonb")]
    RAW -->|"anti-join: rows missing<br/>or stale in core"| LC["load_core_*"]
    LC -->|"typed upsert"| CORE[("core.patient<br/>core.observation")]
    CORE --> QC["quality_checks"]
    QC --> QT[("audit.quality_check")]
    EX & LC & QC --> PR[("audit.pipeline_run")]
```

DAG `fhir_ingest` (hourly): `extract_patient → load_core_patient`,
`extract_observation → load_core_observation`, then `quality_checks`.

## Data model

| Schema | Table | Purpose |
|---|---|---|
| `raw` | `fhir_resource` | Full resource JSON per `(resource_type, resource_id)`. Allows reprocessing without calling the API again. |
| `core` | `patient`, `observation` | Typed, query-friendly columns. All timestamps normalized to UTC (`timestamptz`). |
| `audit` | `watermark` | Highest source `lastUpdated` already landed, per resource. |
| `audit` | `pipeline_run` | One row per task attempt: status, timing, error, full stats (`jsonb`). |
| `audit` | `quality_check` | Every check result: value, threshold, severity, pass/fail. |

No foreign keys or `CHECK` constraints on purpose: the source is a public test server
with inconsistent data. Quality is **measured** by checks, not enforced on load, so a
single bad record never blocks a batch.

## Key design decisions

- **Idempotent upserts.** `INSERT ... ON CONFLICT DO UPDATE ... WHERE excluded.last_updated > t.last_updated`.
  Re-running never duplicates rows and an older version never overwrites a newer one.
- **Raw first, data never through XCom.** Tasks exchange only small stats; data stays in Postgres.
- **Self-healing transform.** `load_core` processes raw rows that are missing or stale in core
  (anti-join on `last_updated`), so a run that failed halfway is completed by the next one.
- **Source-driven watermark.** The window comes from the last record actually loaded, not from the
  scheduler clock: failed or paused runs are caught up automatically. Results are sorted oldest-first
  and the watermark is advanced in the same transaction as each page, so progress is never lost.
- **Overlap only near the head of the stream.** A 5-minute overlap covers late commits for recent
  data; during backfill it is disabled because it only re-reads the same records (see incidents below).
- **Stall guard.** If a run consumes all its pages without moving the watermark, it fails explicitly
  (`AirflowFailException`, no pointless retries) with a message explaining how to recover.
- **Retries at two levels.** HTTP: `urllib3.Retry` with exponential backoff on connection errors,
  `429` and `5xx`, honouring `Retry-After`. Task: Airflow retries with exponential backoff.
- **Gentle with a shared public server.** Page size and a per-run page cap; initial load limited to
  the last 30 days and completed gradually across hourly runs.
- **Quality checks with severities.** Critical checks fail the run; warnings are recorded only,
  because dirty source data is not a pipeline failure.

| Check | Severity | Rule |
|---|---|---|
| `reconciliation_pending_rows` | critical | raw rows not reflected in core ≤ rows rejected this run |
| `freshness_lag_hours` | critical | watermark lag ≤ 3 h, unless the extract is still catching up |
| `observation_missing_subject_pct` | warning | ≤ 40 % |
| `observation_orphan_patient_pct` | warning | ≤ 50 % |
| `patient_missing_birth_date_pct` | warning | ≤ 50 % |
| `patient_test_data_pct` | warning | ≤ 50 % |

## Evidence from real runs (2026-11-05)

- **Idempotency.** First run: 150 fetched / 150 inserted per resource. Identical re-run:
  150 fetched, **0 inserted, 0 updated, 150 unchanged**, and `load_core` found **0 pending** rows.
- **Incremental continuation.** After the initial load, the next run started exactly at
  `watermark − 5 min`; the overlapping rows (1 Patient, 60 Observations) were absorbed as unchanged.
- **Completeness.** For a fully processed window, the source reported **2,896** Observations and
  raw contained **2,896**.
- **Quality snapshot.** 63.24 % of patients without birth date (warning raised, run not failed),
  9.17 % synthetic test records, 1.7 % observations without subject, 1.8 % with a patient not loaded.

## Incidents found while building it

1. **Driver mismatch.** `PostgresHook.get_conn()` (postgres provider 7.x) returned a non-psycopg2
   connection, and `psycopg2.extras.execute_values` failed on the first page. The failure happened
   before the commit, so nothing was written. Fix: open an explicit psycopg2 connection using only
   the credentials of the Airflow connection.
2. **Watermark stall on a bulk upload.** Someone had uploaded ~2,000 patients within three minutes.
   With a 5-minute overlap, the next run re-read the same 2,000 records (2,000 fetched, 0 inserted)
   and the stall guard failed it explicitly instead of looping silently every hour. Fix: apply the
   overlap only when the watermark is less than one hour old. The following run advanced the Patient
   watermark by 5.5 days with only 4 unchanged rows.
3. **Timestamp ties.** 863 Observations shared the exact same `lastUpdated` (one bulk transaction),
   and a run ended in the middle of that block. Because the next run uses `>= watermark`, it re-read
   the block and completed it; source and target counts were verified to match.

4. **Integer zeros stored as NULL.** Unit tests added for `transform.py` showed that `valueInteger: 0`
   was mapped to `value_numeric = NULL`: `_to_number(a) or _to_number(b)` treats `0` as falsy.
   Fixed with explicit `is None` checks. A raw-vs-core reconciliation query found 194 affected
   Observations, all "Pain severity 0-10" scores of 0 ("no pain"); the bug had biased the average
   pain score upward from 3.43 to 3.57. They were backfilled from `raw.fhir_resource.payload`
   (CSV backup, dry run with `ROLLBACK`, idempotent `UPDATE ... WHERE value_numeric IS NULL`),
   without re-calling the API.

## Running it

Requirements: Docker Engine with the Compose plugin, ~2 GB of free RAM.

```bash
cp .env.example .env            # fill in the secrets (commands inside the file)
chmod 600 .env
mkdir -p logs plugins config
docker compose up airflow-init  # migrates the metadata DB and creates the admin user
docker compose up -d

# FHIR database, role and schemas (inside the same Postgres container)
FHIR_DB_PASSWORD=$(grep '^FHIR_DB_PASSWORD=' .env | cut -d= -f2)
docker compose exec -T postgres psql -U airflow -d airflow -v ON_ERROR_STOP=1 -v pw="$FHIR_DB_PASSWORD" <<'SQL'
CREATE ROLE fhir_etl LOGIN PASSWORD :'pw' NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE DATABASE fhir OWNER fhir_etl;
REVOKE ALL ON DATABASE fhir FROM PUBLIC;
SQL
docker compose exec -T postgres psql -U fhir_etl -d fhir -c 'CREATE SCHEMA raw; CREATE SCHEMA core; CREATE SCHEMA audit;'
for f in sql/*.sql; do docker compose exec -T postgres psql -U fhir_etl -d fhir -v ON_ERROR_STOP=1 -1 < "$f"; done
tests/                    # DAG integrity tests (pytest)
.github/workflows/ci.yml  # CI/CD pipeline
ruff.toml                 # lint rules
requirements-dev.txt      # dev/test dependencies (pinned via Airflow constraints)
```

The UI listens on `127.0.0.1:8090` only. Unpause `fhir_ingest` and trigger a run.

## Deployment notes

It was built on a 2 vCPU / 3.7 GiB VPS shared with production websites, which explains the limits below.
Since December 2026 it runs on a dedicated data server (6 vCPU / 12 GB) alongside a Spark cluster;
the same lightweight stack is kept as-is.

- **LocalExecutor**, no Celery/Redis/worker/triggerer; one task at a time.
- **Per-container memory limits** (API 640 MiB, scheduler 768 MiB, DAG processor 384 MiB,
  Postgres 256 MiB). Measured idle footprint: ~680 MiB in total.
- **No public ports.** The UI is bound to localhost and published through **Cloudflare Tunnel**,
  protected by **Cloudflare Access** (one-time PIN, single allowed email). No firewall or reverse-proxy
  changes were needed.
- Docker daemon defaults: log rotation and `"ip": "127.0.0.1"`, so a port published without an
  explicit IP can never bypass the host firewall.

## CI/CD

Every push and pull request runs a GitHub Actions pipeline ([`ci.yml`](.github/workflows/ci.yml)):

1. **Lint** with `ruff` (pycodestyle, pyflakes, import sorting).
2. **DAG integrity tests** with `pytest`: the DAG folder imports with no errors, `fhir_ingest` is loaded, and its task set matches exactly what is expected.
   Plus 38 parametrized unit tests for `fhir_lib/transform.py` (pure FHIR JSON -> row mapping, edge cases included).
   The test environment is pinned to production (Airflow 3.3.1, Python 3.13) using Airflow's official constraints file.
3. **Deploy** (only on `main`, only if 1–2 pass): the runner connects to the server over SSH and runs a fail-safe deploy script
   (branch and clean-tree checks, `git merge --ff-only`, lock, log). Airflow picks up DAG changes from the mounted `dags/` folder.

Security choices:
- Secrets live in a GitHub **Environment** (`production`) restricted to the `main` branch.
- The deploy key is dedicated and **restricted** on the server (`restrict` + forced command): it can only run the deploy script, with no shell.
- The server's host key is pinned (`StrictHostKeyChecking=yes`).

## Project structure

dags/
├── fhir_ingest.py # DAG: orchestration only
└── fhir_lib/
├── client.py # retrying HTTP session + Bundle ‘next’ paging
├── transform.py # pure functions: FHIR JSON -> rows (no I/O)
├── db.py # idempotent upserts, watermark
├── audit.py # per-attempt audit trail
└── quality.py # data-quality checks
sql/ # schema (idempotent DDL)
scripts/explore_fhir.py # read-only exploration of the API used to design the schema
docker-compose.yaml # lightweight Airflow 3 stack

## Limitations and next steps

- Add a deterministic tie-breaker to the sort (`_sort=_lastUpdated,_id`) and a source-vs-target
  count check as an automated quality check (today it was verified manually).
- Validate the Cloudflare Access JWT in the tunnel as a second layer of protection.
- Only `Patient` and `Observation`; components (e.g. blood pressure) are kept as `jsonb`, and units
  are stored as received (no conversion).

# YottaFlex Data Quality Management System

A local data-quality platform for managing dataset schemas and rules, ingesting CSV
or JSON records, running deterministic transformations and validations, quarantining
rejected records, and reviewing immutable run reports.

## Architecture and technology

- **API:** FastAPI and Pydantic request/response validation.
- **Persistence:** SQLite with foreign keys, explicit transactions, immutable schema
  and rule snapshots, run-state triggers, reconciliation guards, and controlled
  atomic publication.
- **Execution:** one in-process background worker per database; all run inputs,
  snapshots, progress, attempts, outputs, findings, and publication history are
  persisted in SQLite.
- **Frontend:** static HTML, CSS, and vanilla JavaScript served by FastAPI.
- **Supported rule types:** completeness, uniqueness, referential integrity, range,
  freshness, and a bounded custom-rule DSL. Custom rules do not execute Python,
  SQL, or other user-supplied code.

The worker snapshots each dataset's active schema and each enabled immutable rule
version when a run is submitted. It transforms source values, validates the
transformed records, records every applicable finding, quarantines blocking or
untransformable rows, reconciles counts, then publishes only successful,
reconciled results. Multi-dataset publication is atomic.

## Folder structure

```text
backend/
  app/
    api/routes/       FastAPI dataset, rule, run, upload, quarantine, and report APIs
    core/             Settings and logging
    database/         SQLite schema, migrations, transactions, and publication
    ingestion/        Strict CSV parser
    pipeline/         Persistent run worker
    quarantine/       Record outcome classification
    reconciliation/   Input/output count accounting
    schemas/          Pydantic API and schema/rule documents
    services/         Dataset, rule, run, quarantine, and reporting operations
    transformation/   Deterministic schema-based record transformation
    validation/       Six-rule validation engine and custom DSL
  tests/
    api/              Manual ASGI API and workflow tests
    integration/      SQLite migration, trigger, and publication tests
    unit/             Schema, transformation, and validation tests
frontend/
  index.html
  css/styles.css
  js/app.js
data/                 Local database directory (ignored by Git)
```

## Setup and startup

Requirements: Python 3.11 or later and PowerShell on Windows.

From the project root:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
python -m uvicorn app.main:app --app-dir backend --reload
```

Open <http://127.0.0.1:8000/> for the dashboard, <http://127.0.0.1:8000/health>
for the health endpoint, and <http://127.0.0.1:8000/docs> for interactive API
documentation.

The application initializes `data/dqm.sqlite3` at startup. `DQM_DATABASE_PATH`
can select another database, but the resolved path must remain inside the project's
`data` directory. `DQM_LOG_LEVEL` accepts `DEBUG`, `INFO`, `WARNING`, `ERROR`, or
`CRITICAL`. Run one application process; the worker queue is process-local, while
run state and restart recovery are persisted.

## Database design and integrity

SQLite schema version 8 contains dataset/schema identities, rule identities and
immutable versions, active pointers, run attempts, run participants, source files,
staged/finalized records, rule selections/results, violations, processing errors,
quarantine payloads, reconciliation rows, metrics, and publication history.

Database connections enable foreign keys. Writes use explicit transactions.
Database triggers enforce immutable historical versions and records, valid run-state
transitions, reconciled success, and controlled publication. Failed or
unreconciled runs do not replace published results.

## API endpoints

Successful dataset/rule creation returns `201`; reads and updates return `200`.
Run submission returns `202` while accepted for background execution and `200` for
an idempotent replay. Validation errors use `422`, missing resources use `404`,
and conflicts use `409`. API errors have the shape:

```json
{"error":{"code":"VALIDATION_ERROR","message":"Request data is invalid."}}
```

### Datasets and schemas

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/datasets` | Create a dataset |
| GET | `/api/datasets` | List datasets with active schema summaries |
| GET | `/api/datasets/{dataset_id}` | Retrieve a dataset |
| PATCH | `/api/datasets/{dataset_id}` | Update its description only |
| POST | `/api/datasets/{dataset_id}/schemas` | Create and activate a schema version |
| GET | `/api/datasets/{dataset_id}/schemas` | List schema versions |
| GET | `/api/datasets/{dataset_id}/schemas/{version}` | Retrieve a schema version |
| POST | `/api/datasets/{dataset_id}/schemas/{version}/activate` | Activate a historical schema |

Schema documents contain `format_version`, `columns`, `primary_key`, and
`business_keys`. Logical column types are `string`, `integer`, `number`, `boolean`,
`date`, and `datetime`. A schema version is immutable. Primary and business keys
automatically synchronize to system-managed uniqueness rules.

### Rules

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/datasets/{dataset_id}/rules` | Create a rule identity |
| GET | `/api/datasets/{dataset_id}/rules` | List dataset rules |
| GET | `/api/rules/{rule_id}` | Retrieve a rule |
| PATCH | `/api/rules/{rule_id}` | Update its description only |
| POST | `/api/rules/{rule_id}/versions` | Validate, create, and activate a rule version |
| GET | `/api/rules/{rule_id}/versions` | List immutable rule versions |
| GET | `/api/rules/{rule_id}/versions/{version}` | Retrieve a rule version |
| POST | `/api/rules/{rule_id}/versions/{version}/activate` | Activate a historical version |

Each version carries severity (`info`, `warning`, or `error`), enabled state,
blocking behavior, optional reference dataset, and a configuration snapshot. Rule
configuration is validated against active schemas, including complete-key and
uniqueness proofs for referential integrity.

### CSV ingestion and pipeline runs

| Method | Path | Purpose |
|---|---|---|
| POST | `/api/datasets/{dataset_id}/uploads` | Upload one CSV and enqueue a run |
| POST | `/api/runs` | Submit one or more inline JSON dataset inputs |
| GET | `/api/runs` | List runs (`limit`, `offset`) |
| GET | `/api/runs/{run_id}` | Retrieve run and participant progress |
| GET | `/api/runs/{run_id}/status` | Poll persisted status and progress |
| POST | `/api/runs/{run_id}/cancel` | Cancel a queued or running run |

CSV uploads are limited to 10 MiB, must be UTF-8, and require unique non-empty
headers. Malformed rows, duplicate headers, invalid encoding, empty byte streams,
and path-like filenames are rejected. Header-only files are accepted as
zero-record batches. Uploaded contents are parsed in memory; no client-supplied
path is opened or persisted.

`POST /api/runs` accepts `datasets[]`, each with `dataset_id` and `source_files[]`;
each source file has a `name` and `records[]`, and each record has a `payload`.
An optional `Idempotency-Key` header makes identical submissions safe to replay.
Reusing a key with a different request returns `409`.

Example request:

```json
{
  "datasets": [{
    "dataset_id": "replace-with-dataset-id",
    "source_files": [{
      "name": "customers.json",
      "records": [
        {"payload": {"customer_id": 42, "email": "user@example.test"}}
      ]
    }]
  }]
}
```

### Quarantine and reporting

| Method | Path | Purpose |
|---|---|---|
| GET | `/api/runs/{run_id}/quarantine` | Paginated quarantined records |
| GET | `/api/runs/{run_id}/quarantine/{record_id}` | Original/transformed payload and findings |
| GET | `/api/datasets/{dataset_id}/quarantine` | Dataset quarantine, optionally filtered by `run_id` |
| GET | `/api/overview` | Exact workspace totals, severity totals, and recent runs |
| GET | `/api/runs/{run_id}/metrics` | Counts, quality percentage, severity/rule totals, durations |
| GET | `/api/runs/{run_id}/results` | Immutable rule results and paginated violations |
| GET | `/api/runs/{run_id}/reconciliation` | Reconciled inputs, outputs, and exclusions |
| GET | `/api/datasets/{dataset_id}/quality-summary` | Dataset totals, trends, and severity summary |
| GET | `/api/datasets/{dataset_id}/history` | Paginated run and publication history; optional `status` |
| GET | `/api/datasets/{dataset_id}/rules/{rule_id}/history` | Historical results by rule version |

List/report endpoints support bounded `limit` and `offset` pagination where
applicable. Historical reports use stored rule-version snapshots and results; they
are not recomputed using current rule versions. A zero-record run reports a
zero-percent quality rate instead of dividing by zero.

## Customers and Orders demo workflow

Use the dashboard or API to:

1. Create a **Customers** dataset with `customer_id` (required integer primary
   key), `email` (string business key), and an optional timezone-aware `created_at`.
2. Create an **Orders** dataset with required `order_id` (integer primary key),
   `customer_id` (integer), `order_date` (date), `amount` (number), and
   `created_at` (datetime).
3. Add completeness and uniqueness rules; add a referential-integrity rule from
   `Orders.customer_id` to `Customers.customer_id`; add range, freshness, and
   custom DSL rules for the other checks.
4. Upload CSVs from the dashboard or using PowerShell:

```powershell
$customers = Invoke-RestMethod -Uri "http://127.0.0.1:8000/api/datasets/$customerId/uploads" `
  -Method Post -Form @{ file = Get-Item ".\customers.csv" }
$orders = Invoke-RestMethod -Uri "http://127.0.0.1:8000/api/datasets/$ordersId/uploads" `
  -Method Post -Form @{ file = Get-Item ".\orders.csv" }
```

5. Poll `/api/runs/{run_id}/status` until the run is terminal.
6. Inspect `/metrics`, `/results`, `/reconciliation`, and `/quarantine` for each
   run. Orders referring to customers require either a successful customer
   publication or participation in the same multi-dataset run.

Assumptions: CSV fields arrive as text and are converted using the active schema;
empty strings remain strings (they are not implicitly treated as null); datetime
values must be timezone-aware ISO-8601 strings and are normalized to UTC. The CSV
upload endpoint accepts one dataset per request. Multi-dataset runs are available
through the JSON run API.

## Frontend dashboard

The responsive vanilla-JavaScript dashboard includes overview metrics, dataset and
schema management, rule and version management, CSV upload, inline pipeline
submission, status polling/cancellation, run history, quality reports, quarantine
lists, and violation details. It reads live API data and includes loading, empty,
and error states; it does not ship hardcoded sample metrics.

## Tests and checks

Run the focused reporting/CSV workflow tests:

```powershell
.\.venv\Scripts\python.exe -m pytest backend\tests\api\test_reporting_ingestion.py -v
```

Run the complete backend suite:

```powershell
.\.venv\Scripts\python.exe -m pytest backend\tests -v
```

The integration tests verify SQLite `PRAGMA integrity_check` and
`PRAGMA foreign_key_check`. The `.gitignore` excludes virtual environments,
Python/test caches, local databases, secrets, logs, temporary uploads, and
generated output. Do not commit local database files or upload contents.

## Limitations

- One in-process worker is intended for local/single-process use; distributed job
  queues and multi-process worker coordination are not included.
- CSV files are parsed in memory with a 10 MiB limit and are not retained as raw
  file blobs; source row payloads and source file metadata are retained for run
  traceability.
- Run input is supplied inline or through the single-dataset CSV upload endpoint;
  external object storage and streaming ingestion are not implemented.

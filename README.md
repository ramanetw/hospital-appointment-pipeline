# Hospital Appointment Analysis — End-to-End Data Pipeline

A containerised data-engineering pipeline that **streams** hospital appointment records over a
WebSocket, **ingests** them every 15 minutes, **validates and transforms** them into a relational
PostgreSQL model, and **serves** them through a live, filterable dashboard.

![Architecture](docs/architecture.png)

| Lifecycle stage | Implementation | Code |
|---|---|---|
| 1. Generation | Two static datasets packaged in a Docker image and replayed as a real-time WebSocket stream | `producer/server.py` |
| 2. Ingestion | Prefect flow every 15 min, resumable offsets, retries with back-off, timeouts, defensive PII filter | `pipeline/pipeline/ingest.py`, `flow.py` |
| 3. Transformation | JSON flattening, cleaning, Pandera validation + quarantine, idempotent SQL upserts, incremental rolling-window aggregates | `pipeline/pipeline/transform.py`, `schemas.py`, `sql/` |
| 4. Serving | Streamlit + Plotly dashboard, 6 interactive filters, auto-refresh; pipeline/DQ/lineage monitoring tab | `dashboard/app.py` |

---

## 1. Data sources

| Channel | Dataset | Rows | Period | Real / synthetic |
|---|---|---|---|---|
| `clinic` | Outpatient clinic appointments — 3 related files (`appointments.csv`, `slots.csv`, `patients.csv`) | 111,488 appointments, 36,697 patients, 104,360 slots | 2015-01-01 → 2024-12-24 | **Synthetic** |
| `kaggle` | [Medical Appointment No Shows](https://www.kaggle.com/datasets/joniarroba/noshowappointments) (`KaggleV2-May-2016.csv`) | 110,527 appointments, 62,299 patients | 2016-04-29 → 2016-06-08 | Real, anonymised (Vitória, Brazil) |

### Dataset sources and licences

- **Clinic:** [Medical Appointment Scheduling System](https://www.kaggle.com/datasets/carogonzalezgaltier/medical-appointment-scheduling-system) — [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- **Kaggle:** [Medical Appointment No Shows](https://www.kaggle.com/datasets/joniarroba/noshowappointments) — [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/).

Both datasets are used for non-commercial academic purposes.

The two sources are **not mixed blindly**: each row keeps its `source_id`, IDs are prefixed
(`C-…` / `K-…`) and codes are harmonised (`Female → F`, `did not attend → no_show`,
Kaggle `No-show = Yes → no_show`). The dashboard can filter by source.

## 2. How to run

Requirements: Docker + Docker Compose.

```bash
cp .env.example .env          # then change POSTGRES_PASSWORD
docker compose up -d --build
```

| Service | URL | Purpose |
|---|---|---|
| Dashboard | http://localhost:8501 | Live charts and filters |
| Prefect UI | http://localhost:4200 | Flow / task runs, retries, schedule |
| Producer | ws://localhost:8765/clinic · http://localhost:8765/stats | WebSocket stream |
| PostgreSQL | localhost:5432 | Database (`psql -h localhost -U hospital hospital`) |

Useful commands:

```bash
docker compose logs -f pipeline                                # watch the runs
docker compose exec pipeline python -m pipeline.flow once      # trigger one run now
docker compose exec postgres psql -U hospital hospital         # SQL shell
docker compose down          # stop (data is kept in volumes)
docker compose down -v       # stop and delete all data (fresh start)
```

**Live-demo mode** (data appears faster): in `.env` set `SCHEDULE_CRON=*/1 * * * *` and
`EMIT_RATE_PER_SEC=20`, then `docker compose up -d`.

Unit tests (no database needed):

```bash
pip install pytest pandas==3.0.5 pandera==0.36.0 psycopg[binary] websockets
pytest -q tests/
```

## 3. Stage 1 — Generation & source containerisation

* The CSV files are copied **into** the producer image (`producer/Dockerfile`).
* Every appointment becomes up to two events: `appointment_booked` (at the booking date, status
  `scheduled`) and `appointment_outcome` (at the appointment time, final status). Events are sorted
  by time, so the stream replays the clinic's history in order and each event has a fixed **offset**.
* **Replay clock:** `INITIAL_BACKLOG` events are available at start-up and `EMIT_RATE_PER_SEC` new
  events become available every second (default 2/s ≈ 1,800 per 15 minutes). The clock start is
  persisted in a volume, so restarting the container does not rewind the stream.
* **Protocol:** `ws://producer:8765/<channel>?from=<offset>&limit=<n>` → JSON messages
  `{"type":"event","offset":…,"event":{…nested…}}` then `{"type":"end","next_offset":…}`.
* **Privacy:** the `name` column of `patients.csv` is dropped when the file is read, so personal
  names never leave the producer container.
* **Fair-use limits:** `MAX_BATCH` (max events per request; larger requests get a `RATE_LIMIT` error),
  `SEND_RATE_PER_SEC` (throttle), `MAX_CONNECTIONS`.

## 4. Stage 2 — Ingestion & orchestration

* Prefect deployment `every-15-minutes` (cron `SCHEDULE_CRON`).
* DAG per run: `ensure_schema → ingest[channel] → transform[channel] → quality_checks[channel]`.
* `ingest` reads its last offset from `ops.ingestion_state`, receives at most `BATCH_LIMIT` events and
  commits **events + new offset in one transaction every `FLUSH_EVERY` events** (no loss, no duplicates
  after a crash). Landing is idempotent (`event_id` primary key, `ON CONFLICT DO NOTHING`).
* Connect/receive timeouts; **3 retries with back-off 10 s / 30 s / 60 s**; a PostgreSQL advisory lock
  stops two runs from ingesting the same channel at the same time.
* Patient names (PII) are already dropped by the producer; the ingestion keeps a second, defensive
  filter so they can never be stored.
* All settings come from environment variables (`.env`) — nothing is hard-coded.

## 5. Stage 3 — Transformation, validation & historical update

1. Flatten nested JSON with `pandas.json_normalize`.
2. Clean & harmonise types and codes; derive `lead_days`.
3. Validate with **Pandera** (`schemas.py`): invalid rows go to `ops.quarantine` with the failed
   checks; suspicious-but-possible values are logged as warnings in `ops.dq_results`. If more than
   `MAX_INVALID_RATIO` of a batch is invalid the run fails (alert).
4. Bulk-load valid rows with `COPY` into a staging table and run the SQL merges
   (`sql/10_upsert_clinic.sql`, `sql/11_upsert_kaggle.sql`):
   dimensions first (insurers, neighbourhoods → surrogate keys = FK normalisation; patients; slots),
   then the appointment fact — **newest event wins** (`ON CONFLICT … WHERE EXCLUDED.last_event_at >= …`),
   then the append-only status history.
5. Refresh `mart.daily_kpis` **only for the affected days** (+6 following days) with a
   7-day `RANGE` window (`sql/21_refresh_daily_kpis.sql`).

Steps 3-5 run in one transaction per chunk. Replaying the whole stream a second time was tested and
leaves the database byte-for-byte identical (idempotency).

## 6. Stage 4 — Serving

Dashboard (`dashboard/app.py`, refresh every `REFRESH_SECONDS`):

* KPIs: appointments, attended, no-shows, cancelled, no-show rate, average waiting time.
* Charts: appointments per month, status pie, rolling 7-day no-show rate, busiest weekdays, busiest
  hours, no-show by lead time, by age group & sex, SMS reminder, top neighbourhoods.
* **Filters:** data source, date range, sex, age group, weekday, status.
* Monitoring tab: stream offsets, pipeline/task runs, data-quality results, quarantine, column lineage.

## 7. Database

![ER diagram](docs/er_diagram.png)

Schemas: `raw` (landing JSONB) → `core` (7 related tables) → `mart` (aggregates and views) and `ops`
(state, runs, lineage, data quality). DDL: `sql/00_schema.sql`.

## 8. Repository layout

```
producer/      Stage 1  WebSocket replay server + Dockerfile
pipeline/      Stages 2-3  Prefect flow, ingestion, transformation, Pandera schemas + Dockerfile
sql/           DDL, upserts, marts, incremental window refresh
dashboard/     Stage 4  Streamlit app + Dockerfile
data/          the packaged datasets
tests/         unit tests (pytest)
docs/          architecture, ER diagram, data-quality report, screenshots, team templates
```

## 9. Open-source tools

Python 3.12, pandas, Pandera, websockets, psycopg 3, Prefect 3 (Apache-2.0), PostgreSQL 16,
Streamlit (Apache-2.0), Plotly (MIT), Docker / Docker Compose, pytest, Mermaid (diagrams), Git.

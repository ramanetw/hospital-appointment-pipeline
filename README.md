# Hospital Appointment Analysis — End-to-End Data Pipeline

**Group 10 — Umm Al-Qura University**

A containerised data engineering pipeline that streams hospital appointment records over a WebSocket, ingests them every 15 minutes, validates and transforms them into a relational PostgreSQL model, and serves them through a live, filterable dashboard.

The project replays historical datasets to simulate real-time streaming. It is not connected to a live hospital system.

## System Architecture

```mermaid
flowchart TD
    A[Clinic and Kaggle CSV Datasets] --> B[Docker Producer]
    B -->|WebSocket| C[Python Ingestion]
    P[Prefect Orchestration] --> C
    C --> D[PostgreSQL Raw Schema]
    D --> E[Cleaning and Pandera Validation]
    E --> F[Core Relational Tables]
    E --> G[Quarantine and Quality Logs]
    F --> H[Analytical Data Mart]
    H --> I[Streamlit Dashboard]
    G --> I
```

| Lifecycle stage | Implementation | Code |
|---|---|---|
| 1. Generation | Static datasets packaged in Docker and replayed through WebSocket | `producer/server.py` |
| 2. Ingestion | Prefect scheduling every 15 minutes, persistent offsets, retries and privacy filtering | `pipeline/pipeline/ingest.py`, `flow.py` |
| 3. Transformation | JSON flattening, cleaning, Pandera validation, quarantine, SQL upserts and incremental aggregates | `pipeline/pipeline/transform.py`, `schemas.py`, `sql/` |
| 4. Serving | Streamlit and Plotly dashboard, interactive filters, automatic refresh and monitoring | `dashboard/app.py` |

---

## 1. Data Sources

| Channel | Dataset | Rows | Period | Real / synthetic |
|---|---|---|---|---|
| clinic | Outpatient clinic appointments | 111,488 appointments, 36,697 patients, 104,360 slots | 2015-01-01 to 2024-12-24 | Synthetic |
| kaggle | Medical Appointment No Shows | 110,527 appointments, 62,299 patients | 2016-04-29 to 2016-06-08 | Real, anonymised |

### Dataset Sources and Licences

- **Clinic:** [Medical Appointment Scheduling System](https://www.kaggle.com/datasets/carogonzalezgaltier/medical-appointment-scheduling-system) — [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).
- **Kaggle:** [Medical Appointment No Shows](https://www.kaggle.com/datasets/joniarroba/noshowappointments) — [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/).

Both datasets are used for non-commercial academic purposes.

Each record retains its source identifier. IDs are prefixed with C- or K- to prevent collisions. Gender and appointment status codes are normalised, and the dashboard supports filtering by source.

### Data Preparation

The CSV datasets are not included in the GitHub repository. Download both datasets from the Kaggle links above before building the Docker containers.

Clone the repository:

```bash
git clone https://github.com/ramanetw/hospital-appointment-pipeline.git
cd hospital-appointment-pipeline
```

Create the required directories:

```bash
mkdir -p data/clinic data/kaggle
```

Extract the downloaded datasets and organise the files exactly as follows:

```text
data/
├── clinic/
│   ├── appointments.csv
│   ├── patients.csv
│   └── slots.csv
└── kaggle/
    └── KaggleV2-May-2016.csv
```

The original filenames must be preserved because the producer depends on these paths.

The Producer Dockerfile copies the data directory into the container during the image build.

---

## 2. How to Run

### Requirements

- Docker Desktop or Docker Engine
- Docker Compose
- Git
- The four CSV files described above

Make sure Docker is running before executing the following commands.

### Environment Configuration

For a new installation:

```bash
cp .env.example .env
```

Open `.env` and replace the example `POSTGRES_PASSWORD` with a secure local password before starting the project.

Do not commit the actual `.env` file to GitHub.

### Start the Project

```bash
docker compose config --quiet
docker compose up -d --build
docker compose ps
```

The system consists of five services:

- PostgreSQL
- Producer
- Prefect Server
- Pipeline
- Dashboard

### Service Access

| Service | URL | Purpose |
|---|---|---|
| Dashboard | http://localhost:8501 | Interactive charts and filters |
| Prefect UI | http://localhost:4200 | Flow runs, tasks and scheduling |
| Producer Health | http://localhost:8765/health | Producer health verification |
| Producer Statistics | http://localhost:8765/stats | Stream statistics |
| PostgreSQL | localhost:5432 | Relational database |

### Useful Commands

View pipeline logs:

```bash
docker compose logs -f pipeline
```

Trigger a pipeline run manually:

```bash
docker compose exec pipeline prefect deployment run 'hospital-appointments-pipeline/every-15-minutes' --watch
```

Access PostgreSQL:

```bash
docker compose exec postgres psql -U hospital hospital
```

Stop the services without deleting stored data:

```bash
docker compose down
```

Do not use `docker compose down -v` unless you intentionally want to delete the stored database and replay state.

### Security Configuration

All published Docker ports are restricted to localhost (127.0.0.1):

| Service | Port |
|---|---|
| PostgreSQL | 5432 |
| Producer | 8765 |
| Prefect Server | 4200 |
| Dashboard | 8501 |

This prevents direct access through external network interfaces while preserving internal communication between Docker containers.

Patient names are removed by the producer, and a second defensive privacy filter is applied during ingestion.

The system is intended for local academic use and is not configured as a production healthcare deployment.

### Live Demo Mode

For faster replay, the following values can be configured in `.env`:

```text
SCHEDULE_CRON=*/1 * * * *
EMIT_RATE_PER_SEC=20
```

Apply the updated configuration:

```bash
docker compose up -d
```

The replay clock and ingestion offsets are persistent. Restarting existing containers does not reset previously processed events.

Use a separate Docker Compose project with fresh volumes for a new replay demonstration, after stopping services that occupy the same ports.

### Unit Tests

Using Python 3.12 in a local virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r pipeline/requirements.txt pytest
python -m pytest -q tests/
```

---

## 3. Stage 1 — Generation and Source Containerisation

- The CSV files are packaged inside the producer Docker image.
- Each appointment generates up to two events: `appointment_booked` and `appointment_outcome`.
- Events are sorted chronologically and assigned fixed offsets.
- The initial backlog is 2,000 events per channel.
- The default replay rate is two events per second per channel, approximately 1,800 events every 15 minutes.
- The replay clock is stored in a persistent volume.
- Patient names are removed before events are streamed.
- Fair-use limits are controlled through `MAX_BATCH`, `SEND_RATE_PER_SEC` and `MAX_CONNECTIONS`.

### WebSocket Protocol

Internal endpoint:

```text
ws://producer:8765/<channel>?from=<offset>&limit=<n>
```

Supported channels:

- clinic
- kaggle

The producer returns JSON event messages followed by an end message containing the next offset.

---

## 4. Stage 2 — Ingestion and Orchestration

- Python retrieves new appointment events from the WebSocket producer.
- Prefect schedules pipeline execution every 15 minutes.
- Persistent checkpoints are maintained in `ops.ingestion_state`.
- Events and updated offsets are committed in the same transaction.
- Duplicate events are prevented using the event ID primary key and `ON CONFLICT DO NOTHING`.
- Connection and receive timeouts are configured.
- Three retries are supported with back-off delays of 10, 30 and 60 seconds.
- PostgreSQL advisory locks prevent simultaneous ingestion of the same channel.
- A defensive privacy filter removes patient-name fields.
- Runtime settings are configurable through environment variables.

Pipeline execution order:

```text
ensure_schema
    -> ingest[channel]
    -> transform[channel]
    -> quality_checks[channel]
```

---

## 5. Stage 3 — Transformation, Validation and Historical Update

1. Flatten nested JSON using `pandas.json_normalize`.
2. Clean and normalise data types and appointment status codes.
3. Validate records using Pandera schemas.
4. Send invalid records to `ops.quarantine`.
5. Record data-quality warnings in `ops.dq_results`.
6. Normalise foreign-key relationships.
7. Load valid records using SQL upserts.
8. Preserve historical appointment status information.
9. Incrementally refresh affected daily KPIs and rolling seven-day aggregates.

Main SQL files:

- `sql/10_upsert_clinic.sql`
- `sql/11_upsert_kaggle.sql`
- `sql/21_refresh_daily_kpis.sql`

Idempotent loading prevents duplicate business records when events are processed again.

---

## 6. Stage 4 — Data Serving

The Streamlit dashboard connects to PostgreSQL and automatically refreshes according to `REFRESH_SECONDS`.

### Key Performance Indicators

- Total appointments
- Attended appointments
- No-show appointments
- Cancelled appointments
- No-show rate
- Average waiting time

### Visualisations

- Monthly appointment distribution
- Appointment status distribution
- Rolling seven-day no-show rate
- Busiest weekdays and hours
- No-show analysis by lead time
- Age group and gender analysis
- SMS reminder analysis
- Neighbourhood analysis

### Interactive Filters

- Data source
- Date range
- Gender
- Age group
- Weekday
- Appointment status

### Pipeline Monitoring

The monitoring tab provides:

- Stream offsets
- Pipeline and task runs
- Data-quality results
- Quarantined records
- Column-level data lineage

---

## 7. Database Architecture

The system uses PostgreSQL 16 with four database schemas:

| Schema | Purpose |
|---|---|
| raw | Original JSONB event storage |
| core | Seven related relational tables |
| mart | Analytical views and aggregated KPIs |
| ops | Ingestion state, monitoring, lineage, quality results and quarantine |

The database contains 13 foreign-key relationships across its schemas, including nine core and mart relationships and four additional operational relationships.

The complete database schema is available in:

[`sql/00_schema.sql`](sql/00_schema.sql)

The main ER diagram and supplementary operational ER diagram are documented in the engineering report.

---

## 8. Repository Layout

```text
producer/      WebSocket producer and Dockerfile
pipeline/      Prefect ingestion and transformation
sql/           Database schema, upserts and aggregates
dashboard/     Streamlit application and Dockerfile
data/          CSV datasets prepared locally
tests/         Unit tests
docs/          Project documentation and team records
.env.example   Environment configuration template
.gitignore     Git exclusions
.dockerignore  Docker build exclusions
docker-compose.yml
README.md
```

The `data/` directory and actual `.env` file must be prepared locally and are not included in the repository.

---

## 9. Open-Source Tools

- Python 3.12
- pandas
- Pandera
- websockets
- psycopg 3
- Prefect 3
- PostgreSQL 16
- Streamlit
- Plotly
- Docker and Docker Compose
- pytest
- Mermaid
- Git

---

## 10. Team Contributions

| Team Member | Main Responsibility |
|---|---|
| Noorah Mohammed Bakhil | Step 1: Data generation and producer |
| Remas Hasan Faraj | Step 2: Database design and ER modelling |
| Rama Bandar Al-Mutairfi | Step 3: Automated ingestion and orchestration |
| Remas Atef Ajeemi | Steps 4 and 5: Transformation, validation and dashboard |

Leadership rotated according to project stages.

Rama and Remas Ajeemi took additional responsibility for project coordination and integration.

Rama also contributed to system verification, Docker security improvements, database troubleshooting, supplementary ER modelling, GitHub updates and final report review.

Detailed contribution records and review evidence are documented in the engineering report.

---

## 11. Final System Verification

Local verification performed on 12 December 2026 confirmed:

- Successful startup of all five Docker services.
- Localhost restrictions on published ports.
- Successful database connectivity.
- Successful dashboard access.
- Successful completion of all seven Prefect tasks.
- Preservation of existing database records.

The historical event streams had already been consumed at the time of this verification. The final run therefore confirmed successful pipeline execution rather than ingestion of additional events.

---

## Academic Purpose

This project was developed by Group 10 at Umm Al-Qura University for educational and non-commercial purposes.

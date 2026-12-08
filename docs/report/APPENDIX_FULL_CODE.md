# Appendix - Complete Source Code

## Group 10 - Hospital Appointment Pipeline

This appendix contains the tracked source code, SQL scripts, container definitions, dependencies and automated tests.

## File Index

1. `dashboard/Dockerfile`

2. `dashboard/app.py`

3. `dashboard/requirements.txt`

4. `docker-compose.yml`

5. `pipeline/Dockerfile`

6. `pipeline/pipeline/__init__.py`

7. `pipeline/pipeline/config.py`

8. `pipeline/pipeline/db.py`

9. `pipeline/pipeline/flow.py`

10. `pipeline/pipeline/ingest.py`

11. `pipeline/pipeline/schemas.py`

12. `pipeline/pipeline/tracking.py`

13. `pipeline/pipeline/transform.py`

14. `pipeline/requirements.txt`

15. `producer/Dockerfile`

16. `producer/requirements.txt`

17. `producer/server.py`

18. `sql/00_schema.sql`

19. `sql/00_schema_stage2_review.sql`

20. `sql/10_upsert_clinic.sql`

21. `sql/11_upsert_kaggle.sql`

22. `sql/20_marts.sql`

23. `sql/21_refresh_daily_kpis.sql`

24. `sql/check_step2.sql`

25. `tests/test_producer.py`

26. `tests/test_transform.py`

## A.1 - dashboard/Dockerfile

```dockerfile
# Stage 4: live interactive dashboard
FROM python:3.12-slim
WORKDIR /app
COPY dashboard/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY dashboard/app.py .
ENV PYTHONUNBUFFERED=1
EXPOSE 8501
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501", "--server.headless=true", "--browser.gatherUsageStats=false", "--client.toolbarMode=minimal"]

```

## A.2 - dashboard/app.py

```python
"""
Stage 4 - Data Serving: interactive live dashboard (Streamlit + Plotly)
=======================================================================
Reads the serving views of PostgreSQL (mart.*, core.*, ops.*) and refreshes
itself automatically every REFRESH_SECONDS, so new data ingested by the
pipeline appears without reloading the page.

Interactive filters: data source, appointment date range, sex, age group,
weekday and appointment status.
"""

from __future__ import annotations

import os
from datetime import date

import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st

REFRESH_SECONDS = int(os.getenv("REFRESH_SECONDS", "30"))
DSN = (f"host={os.getenv('POSTGRES_HOST', 'localhost')} port={os.getenv('POSTGRES_PORT', '5432')} "
       f"dbname={os.getenv('POSTGRES_DB', 'hospital')} user={os.getenv('POSTGRES_USER', 'hospital')} "
       f"password={os.getenv('POSTGRES_PASSWORD', 'hospital')}")

STATUS_COLORS = {"attended": "#2a9d8f", "no_show": "#e76f51", "cancelled": "#8d99ae",
                 "scheduled": "#e9c46a", "unknown": "#6c757d"}
WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
AGE_GROUPS = ["0-17", "18-34", "35-49", "50-64", "65+"]
STATUSES = list(STATUS_COLORS)
LEAD_ORDER = ["0 (same day)", "1-7", "8-14", "15-30", "31+"]

st.set_page_config(page_title="Hospital Appointments - Live", page_icon="🏥", layout="wide")


def query(sql: str, params: dict | None = None) -> pd.DataFrame:
    with psycopg.connect(DSN, connect_timeout=5) as conn:
        cur = conn.execute(sql, params or {})
        cols = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def build_where(f: dict) -> tuple[str, dict]:
    clauses = ["source = ANY(%(sources)s)", "appointment_date BETWEEN %(d_from)s AND %(d_to)s",
               "sex = ANY(%(sexes)s)", "age_group = ANY(%(ages)s)", "weekday = ANY(%(days)s)",
               "status = ANY(%(statuses)s)"]
    return " AND ".join(clauses), f


# ----------------------------------------------------------------------------- sidebar filters
st.sidebar.title("🔎 Filters")
try:
    bounds = query("SELECT source, MIN(appointment_date) lo, MAX(appointment_date) hi "
                   "FROM mart.v_appointments GROUP BY source ORDER BY source")
except Exception as exc:          # database not ready yet
    st.warning(f"Waiting for the database / first pipeline run ... ({exc})")
    st.stop()

if bounds.empty:
    st.info("No data yet - the pipeline has not ingested any appointment. The page refreshes automatically.")
    st.stop()

sources = st.sidebar.multiselect(
    "Data source", bounds["source"].tolist(), default=bounds["source"].tolist(),
    help="clinic = synthetic outpatient clinic (2015-2024); kaggle = real appointments, Vitoria/Brazil (2016)")
sel = bounds[bounds["source"].isin(sources)] if sources else bounds
lo, hi = sel["lo"].min(), sel["hi"].max()
date_range = st.sidebar.date_input("Appointment date range", value=(lo, hi), min_value=lo, max_value=hi)
d_from, d_to = (date_range if isinstance(date_range, (list, tuple)) and len(date_range) == 2 else (lo, hi))
sexes = st.sidebar.multiselect("Sex", ["F", "M"], default=["F", "M"])
ages = st.sidebar.multiselect("Age group", AGE_GROUPS, default=AGE_GROUPS)
days = st.sidebar.multiselect("Weekday", WEEKDAYS, default=WEEKDAYS)
statuses = st.sidebar.multiselect("Status", STATUSES, default=STATUSES)
st.sidebar.caption(f"Auto-refresh every {REFRESH_SECONDS}s")

filters = {"sources": sources or bounds["source"].tolist(), "d_from": d_from, "d_to": d_to,
           "sexes": sexes or ["F", "M"], "ages": ages or AGE_GROUPS, "days": days or WEEKDAYS,
           "statuses": statuses or STATUSES}
WHERE, P = build_where(filters)


def no_show_rate(df: pd.DataFrame) -> pd.Series:
    decided = (df["attended"] + df["no_show"]).astype(float)
    return (df["no_show"].astype(float) / decided.where(decided > 0) * 100).round(1)


AGG = """COUNT(*) AS appointments,
         COUNT(*) FILTER (WHERE status = 'attended')  AS attended,
         COUNT(*) FILTER (WHERE status = 'no_show')   AS no_show,
         COUNT(*) FILTER (WHERE status = 'cancelled') AS cancelled"""


@st.fragment(run_every=REFRESH_SECONDS)
def live_dashboard() -> None:
    st.title("🏥 Hospital Appointment Analysis — Live")

    tab_overview, tab_patterns, tab_pipeline = st.tabs(["Overview", "Patterns", "Pipeline & data quality"])

    with tab_overview:
        k = query(f"SELECT {AGG}, ROUND(AVG(lead_days), 1) AS avg_lead, ROUND(AVG(wait_min), 1) AS avg_wait "
                  f"FROM mart.v_appointments WHERE {WHERE}", P).iloc[0]
        decided = (k.attended or 0) + (k.no_show or 0)
        c = st.columns(6)
        c[0].metric("Appointments", f"{k.appointments:,}")
        c[1].metric("Attended", f"{k.attended:,}")
        c[2].metric("No-shows", f"{k.no_show:,}")
        c[3].metric("Cancelled", f"{k.cancelled:,}")
        c[4].metric("No-show rate", f"{(k.no_show / decided * 100):.1f}%" if decided else "–")
        c[5].metric("Avg. waiting in clinic", f"{k.avg_wait} min" if pd.notna(k.avg_wait) else "–")

        left, right = st.columns([2, 1])
        with left:
            trend = query(f"SELECT month, source, {AGG} FROM mart.v_appointments WHERE {WHERE} "
                          f"GROUP BY month, source ORDER BY month", P)
            if not trend.empty:
                trend["no_show_rate_%"] = no_show_rate(trend)
                fig = px.bar(trend, x="month", y="appointments", color="source", facet_row="source",
                             title="Appointments per month (one panel per source)")
                fig.update_xaxes(matches=None, showticklabels=True)
                fig.update_yaxes(matches=None)
                fig.update_layout(height=520)
                st.plotly_chart(fig, use_container_width=True)
        with right:
            pie = query(f"SELECT status, COUNT(*) n FROM mart.v_appointments WHERE {WHERE} GROUP BY status", P)
            fig = px.pie(pie, names="status", values="n", hole=0.45, title="Appointment status",
                         color="status", color_discrete_map=STATUS_COLORS)
            st.plotly_chart(fig, use_container_width=True)

        roll = query("""SELECT k.day, d.code AS source, k.total_appointments, k.no_show_rate * 100 AS no_show_rate,
                               k.rolling_7d_no_show_rate * 100 AS rolling_7d
                        FROM mart.daily_kpis k JOIN core.data_sources d USING (source_id)
                        WHERE d.code = ANY(%(sources)s) AND k.day BETWEEN %(d_from)s AND %(d_to)s
                        ORDER BY k.day""", P)
        if not roll.empty:
            fig = px.line(roll, x="day", y="rolling_7d", color="source",
                          title="Rolling 7-day no-show rate (%) — incremental mart.daily_kpis",
                          labels={"rolling_7d": "no-show rate %"}, facet_row="source")
            fig.update_xaxes(matches=None, showticklabels=True)
            fig.update_layout(height=560)
            st.plotly_chart(fig, use_container_width=True)
            st.caption("This chart uses the pre-aggregated mart table, so only the source and date filters apply.")

    with tab_patterns:
        a, b = st.columns(2)
        with a:
            wd = query(f"SELECT weekday, weekday_num, {AGG} FROM mart.v_appointments WHERE {WHERE} "
                       f"GROUP BY weekday, weekday_num ORDER BY weekday_num", P)
            if not wd.empty:
                wd["no_show_rate_%"] = no_show_rate(wd)
                fig = px.bar(wd, x="weekday", y="appointments", color="no_show_rate_%",
                             color_continuous_scale="OrRd", title="Busiest days (colour = no-show rate %)")
                st.plotly_chart(fig, use_container_width=True)
        with b:
            hr = query(f"SELECT appointment_hour, {AGG} FROM mart.v_appointments WHERE {WHERE} "
                       f"AND appointment_hour IS NOT NULL GROUP BY appointment_hour ORDER BY 1", P)
            if not hr.empty:
                hr["no_show_rate_%"] = no_show_rate(hr)
                fig = px.bar(hr, x="appointment_hour", y="appointments", color="no_show_rate_%",
                             color_continuous_scale="OrRd",
                             title="Busiest hours (clinic source only — Kaggle has no time)")
                st.plotly_chart(fig, use_container_width=True)

        a, b = st.columns(2)
        with a:
            ld = query(f"SELECT lead_bucket, {AGG} FROM mart.v_appointments WHERE {WHERE} GROUP BY lead_bucket", P)
            if not ld.empty:
                ld["no_show_rate_%"] = no_show_rate(ld)
                ld["lead_bucket"] = pd.Categorical(ld["lead_bucket"], LEAD_ORDER, ordered=True)
                fig = px.bar(ld.sort_values("lead_bucket"), x="lead_bucket", y="no_show_rate_%",
                             title="No-show rate by waiting time before the appointment (days)",
                             labels={"lead_bucket": "days between booking and appointment"})
                st.plotly_chart(fig, use_container_width=True)
        with b:
            ag = query(f"SELECT age_group, sex, {AGG} FROM mart.v_appointments WHERE {WHERE} "
                       f"GROUP BY age_group, sex", P)
            if not ag.empty:
                ag["no_show_rate_%"] = no_show_rate(ag)
                fig = px.bar(ag, x="age_group", y="no_show_rate_%", color="sex", barmode="group",
                             category_orders={"age_group": AGE_GROUPS}, title="No-show rate by age group and sex")
                st.plotly_chart(fig, use_container_width=True)

        a, b = st.columns(2)
        with a:
            sms = query(f"SELECT CASE WHEN sms_received THEN 'SMS received' ELSE 'No SMS' END AS sms, {AGG} "
                        f"FROM mart.v_appointments WHERE {WHERE} AND sms_received IS NOT NULL GROUP BY 1", P)
            if not sms.empty:
                sms["no_show_rate_%"] = no_show_rate(sms)
                fig = px.bar(sms, x="sms", y="no_show_rate_%", title="SMS reminder vs. no-show rate (Kaggle)")
                st.plotly_chart(fig, use_container_width=True)
                st.caption("Note: SMS was mostly sent for appointments booked far in advance, which also have "
                           "higher no-show rates — correlation, not causation.")
        with b:
            nb = query(f"SELECT neighbourhood, {AGG} FROM mart.v_appointments WHERE {WHERE} "
                       f"AND neighbourhood IS NOT NULL GROUP BY neighbourhood HAVING COUNT(*) >= 200", P)
            if not nb.empty:
                nb["no_show_rate_%"] = no_show_rate(nb)
                fig = px.bar(nb.nlargest(10, "no_show_rate_%"), x="no_show_rate_%", y="neighbourhood",
                             orientation="h", title="Top-10 neighbourhoods by no-show rate (≥200 appts, Kaggle)")
                fig.update_yaxes(autorange="reversed")
                st.plotly_chart(fig, use_container_width=True)

    with tab_pipeline:
        st.subheader("Stream progress")
        st.dataframe(query("SELECT channel, next_offset, updated_at FROM ops.ingestion_state ORDER BY channel"),
                     hide_index=True, use_container_width=True)
        st.subheader("Latest pipeline runs")
        st.dataframe(query("""SELECT r.started_at, r.status, ROUND(EXTRACT(EPOCH FROM r.finished_at - r.started_at)::numeric, 1) AS seconds,
                                     t.task_name, t.status AS task_status, t.rows_in, t.rows_out, t.error
                              FROM ops.pipeline_runs r JOIN ops.task_runs t USING (run_id)
                              ORDER BY r.started_at DESC, t.task_run_id LIMIT 30"""),
                     hide_index=True, use_container_width=True)
        a, b = st.columns(2)
        with a:
            st.subheader("Data-quality checks (all runs)")
            st.dataframe(query("""SELECT channel, check_name, column_name, severity, SUM(failed_rows) AS failed_rows
                                  FROM ops.dq_results GROUP BY 1, 2, 3, 4 ORDER BY severity, failed_rows DESC"""),
                         hide_index=True, use_container_width=True)
        with b:
            st.subheader("Quarantined events")
            st.dataframe(query("SELECT event_id, reasons, quarantined_at FROM ops.quarantine ORDER BY quarantined_at DESC LIMIT 50"),
                         hide_index=True, use_container_width=True)
        st.subheader("Column-level lineage (latest run)")
        st.dataframe(query("""SELECT task_name, input_dataset, output_dataset, column_mapping, rows_written
                              FROM ops.lineage WHERE run_id = (SELECT run_id FROM ops.pipeline_runs
                                                               ORDER BY started_at DESC LIMIT 1)"""),
                     hide_index=True, use_container_width=True)

    st.caption(f"Last refreshed: {pd.Timestamp.now(tz='UTC'):%Y-%m-%d %H:%M:%S} UTC")


live_dashboard()

```

## A.3 - dashboard/requirements.txt

```text
pandas==3.0.5
psycopg[binary]==3.3.9
streamlit==1.67.0
plotly==7.2.0

```

## A.4 - docker-compose.yml

```yaml
# End-to-end pipeline:  producer (WebSocket) -> pipeline (Prefect) -> PostgreSQL -> dashboard
# Start everything:     docker compose up -d --build
name: hospital-appointments

x-db-env: &db-env
  POSTGRES_HOST: postgres
  POSTGRES_PORT: "5432"
  POSTGRES_DB: ${POSTGRES_DB}
  POSTGRES_USER: ${POSTGRES_USER}
  POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}

services:
  postgres:
    image: postgres:16-alpine
    environment:
      POSTGRES_DB: ${POSTGRES_DB}
      POSTGRES_USER: ${POSTGRES_USER}
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
    ports: ["5432:5432"]
    volumes: [pgdata:/var/lib/postgresql/data]
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U $${POSTGRES_USER} -d $${POSTGRES_DB}"]
      interval: 5s
      retries: 20

  producer:
    build: {context: ., dockerfile: producer/Dockerfile}
    environment:
      INITIAL_BACKLOG: ${INITIAL_BACKLOG}
      EMIT_RATE_PER_SEC: ${EMIT_RATE_PER_SEC}
      MAX_BATCH: ${MAX_BATCH}
      SEND_RATE_PER_SEC: ${SEND_RATE_PER_SEC}
      MAX_CONNECTIONS: ${MAX_CONNECTIONS}
    ports: ["8765:8765"]
    volumes: [producer_state:/state]

  prefect-server:
    build: {context: ., dockerfile: pipeline/Dockerfile}
    command: ["prefect", "server", "start", "--host", "0.0.0.0", "--port", "4200"]
    environment:
      PREFECT_HOME: /prefect
      PREFECT_SERVER_ANALYTICS_ENABLED: "false"
    ports: ["4200:4200"]
    volumes: [prefect_data:/prefect]
    healthcheck:
      test: ["CMD", "python", "-c", "import urllib.request; urllib.request.urlopen('http://localhost:4200/api/health', timeout=2)"]
      interval: 5s
      retries: 30

  pipeline:
    build: {context: ., dockerfile: pipeline/Dockerfile}
    environment:
      <<: *db-env
      PREFECT_API_URL: http://prefect-server:4200/api
      PRODUCER_URL: ws://producer:8765
      SCHEDULE_CRON: ${SCHEDULE_CRON}
      BATCH_LIMIT: ${BATCH_LIMIT}
      FLUSH_EVERY: ${FLUSH_EVERY}
      WS_OPEN_TIMEOUT: ${WS_OPEN_TIMEOUT}
      WS_RECV_TIMEOUT: ${WS_RECV_TIMEOUT}
      TASK_RETRIES: ${TASK_RETRIES}
      RETRY_DELAYS: ${RETRY_DELAYS}
      MAX_INVALID_RATIO: ${MAX_INVALID_RATIO}
    depends_on:
      postgres: {condition: service_healthy}
      producer: {condition: service_healthy}
      prefect-server: {condition: service_healthy}
    restart: unless-stopped

  dashboard:
    build: {context: ., dockerfile: dashboard/Dockerfile}
    environment:
      <<: *db-env
      REFRESH_SECONDS: ${REFRESH_SECONDS}
    ports: ["8501:8501"]
    depends_on:
      postgres: {condition: service_healthy}

volumes:
  pgdata:
  producer_state:
  prefect_data:

```

## A.5 - pipeline/Dockerfile

```dockerfile
# Stages 2 + 3: ingestion, transformation and orchestration (Prefect).
# The same image also runs the Prefect server (see docker-compose.yml).
FROM python:3.12-slim
WORKDIR /app
COPY pipeline/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY pipeline/pipeline/ /app/pipeline/
COPY sql/ /app/sql/
ENV SQL_DIR=/app/sql PYTHONUNBUFFERED=1 PREFECT_SERVER_ANALYTICS_ENABLED=false
CMD ["python", "-m", "pipeline.flow", "serve"]

```

## A.6 - pipeline/pipeline/__init__.py

```python

```

## A.7 - pipeline/pipeline/config.py

```python
"""All configuration comes from environment variables (nothing is hard-coded).
See .env.example for the full list and default values."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


@dataclass(frozen=True)
class Settings:
    # Database
    pg_host: str = field(default_factory=lambda: _env("POSTGRES_HOST", "localhost"))
    pg_port: int = field(default_factory=lambda: int(_env("POSTGRES_PORT", "5432")))
    pg_db: str = field(default_factory=lambda: _env("POSTGRES_DB", "hospital"))
    pg_user: str = field(default_factory=lambda: _env("POSTGRES_USER", "hospital"))
    pg_password: str = field(default_factory=lambda: _env("POSTGRES_PASSWORD", "hospital"))

    # Stream source
    producer_url: str = field(default_factory=lambda: _env("PRODUCER_URL", "ws://localhost:8765"))
    channels: tuple[str, ...] = field(
        default_factory=lambda: tuple(c.strip() for c in _env("STREAM_CHANNELS", "clinic,kaggle").split(",")))
    batch_limit: int = field(default_factory=lambda: int(_env("BATCH_LIMIT", "2000")))
    flush_every: int = field(default_factory=lambda: int(_env("FLUSH_EVERY", "500")))
    ws_open_timeout: float = field(default_factory=lambda: float(_env("WS_OPEN_TIMEOUT", "10")))
    ws_recv_timeout: float = field(default_factory=lambda: float(_env("WS_RECV_TIMEOUT", "30")))

    # Orchestration
    schedule_cron: str = field(default_factory=lambda: _env("SCHEDULE_CRON", "*/15 * * * *"))
    task_retries: int = field(default_factory=lambda: int(_env("TASK_RETRIES", "3")))
    retry_delays: tuple[int, ...] = field(
        default_factory=lambda: tuple(int(x) for x in _env("RETRY_DELAYS", "10,30,60").split(",")))

    # Data quality
    max_invalid_ratio: float = field(default_factory=lambda: float(_env("MAX_INVALID_RATIO", "0.05")))
    transform_chunk: int = field(default_factory=lambda: int(_env("TRANSFORM_CHUNK", "50000")))

    sql_dir: Path = field(default_factory=lambda: Path(_env("SQL_DIR", str(Path(__file__).resolve().parents[2] / "sql"))))

    @property
    def dsn(self) -> str:
        return (f"host={self.pg_host} port={self.pg_port} dbname={self.pg_db} "
                f"user={self.pg_user} password={self.pg_password}")


settings = Settings()

```

## A.8 - pipeline/pipeline/db.py

```python
"""Small PostgreSQL helpers (psycopg 3)."""

from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator

import pandas as pd
import psycopg

from .config import settings


@contextmanager
def connect() -> Iterator[psycopg.Connection]:
    conn = psycopg.connect(settings.dsn, connect_timeout=10)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def read_sql(name: str) -> str:
    return (settings.sql_dir / name).read_text(encoding="utf-8")


def run_sql_file(conn: psycopg.Connection, name: str, params: dict | None = None) -> None:
    sql = read_sql(name)
    with conn.cursor() as cur:
        if params is None:
            cur.execute(sql)            # may contain several statements
        else:
            cur.execute(sql, params)


def copy_to_temp_table(conn: psycopg.Connection, table: str, df: pd.DataFrame) -> int:
    """Bulk-load a DataFrame into a TEXT-typed temporary table with COPY (fast,
    no row-by-row INSERTs).  Casting to the final types happens in SQL."""
    cols = list(df.columns)
    col_defs = ", ".join(f'"{c}" TEXT' for c in cols)
    with conn.cursor() as cur:
        cur.execute(f"DROP TABLE IF EXISTS {table}")
        cur.execute(f"CREATE TEMP TABLE {table} ({col_defs}) ON COMMIT DROP")
        col_list = ", ".join(f'"{c}"' for c in cols)
        values = df.astype(object).where(df.notna(), None).itertuples(index=False, name=None)
        with cur.copy(f"COPY {table} ({col_list}) FROM STDIN") as copy:
            for row in values:
                copy.write_row(tuple(None if v is None else str(v) for v in row))
    return len(df)

```

## A.9 - pipeline/pipeline/flow.py

```python
"""
Orchestration (Prefect 3)
=========================
DAG of one run (every 15 minutes by default, SCHEDULE_CRON):

    ensure_schema
         |
    ingest[clinic] ---> transform[clinic] ---> quality_checks[clinic]
    ingest[kaggle] ---> transform[kaggle] ---> quality_checks[kaggle]

* Task dependencies: a transform only starts after its ingest succeeded.
* Retries with back-off on network-facing tasks (TASK_RETRIES / RETRY_DELAYS).
* Every run is tracked twice: in the Prefect UI (http://localhost:4200) and in
  the ops.* tables (job, task, dataset/column lineage, data quality).

Usage
-----
    python -m pipeline.flow serve   # long-running, scheduled (used in Docker)
    python -m pipeline.flow once    # run one pipeline cycle now (demo / debugging)
"""

from __future__ import annotations

import logging
import sys
import uuid

from prefect import flow, task
from prefect.logging import get_run_logger

from . import tracking
from .config import settings
from .db import connect, run_sql_file
from .ingest import ingest_channel
from .transform import history_checks, transform_channel

logging.basicConfig(level=logging.INFO, format="%(asctime)s [pipeline] %(levelname)s %(message)s")


@task(name="ensure_schema", retries=settings.task_retries, retry_delay_seconds=list(settings.retry_delays))
def ensure_schema() -> None:
    with connect() as conn:
        run_sql_file(conn, "00_schema.sql")
        run_sql_file(conn, "20_marts.sql")


@task(name="ingest", retries=settings.task_retries, retry_delay_seconds=list(settings.retry_delays),
      task_run_name="ingest[{channel}]")
def ingest(channel: str, run_id: uuid.UUID) -> dict:
    with tracking.track_task(run_id, f"ingest_{channel}") as rec:
        res = ingest_channel(channel, run_id)
        rec.rows_in, rec.rows_out = res["received"], res["inserted"]
    with connect() as conn:
        tracking.record_lineage(conn, run_id, f"ingest_{channel}", f"ws://producer/{channel}", "raw.events",
                                {"payload": "event (nested JSON; PII already removed by the producer, re-checked here)",
                                 "stream_offset": "message.offset"},
                                "websocket pull + idempotent insert", res["inserted"])
    return res


# No automatic retry: each chunk is atomic, and retrying after a DataQualityError
# would hide the alert (the bad rows are already quarantined).
@task(name="transform", retries=0, task_run_name="transform[{channel}]")
def transform(channel: str, run_id: uuid.UUID, ingest_result: dict) -> dict:
    with tracking.track_task(run_id, f"transform_{channel}") as rec:
        res = transform_channel(channel, run_id)
        rec.rows_in, rec.rows_out = res["read"], res["valid"]
    return res


@task(name="quality_checks", task_run_name="quality_checks[{channel}]")
def quality_checks(channel: str, run_id: uuid.UUID, transform_result: dict) -> dict:
    with tracking.track_task(run_id, f"quality_checks_{channel}"):
        return history_checks(channel, run_id)


@flow(name="hospital-appointments-pipeline", log_prints=True)
def hospital_pipeline() -> dict:
    logger = get_run_logger()
    ensure_schema()
    run_id = tracking.start_run("hospital-appointments-pipeline")
    summary: dict = {}
    status = "success"
    try:
        for channel in settings.channels:
            ing = ingest.submit(channel, run_id)
            trf = transform.submit(channel, run_id, ing)          # depends on ingest
            dq = quality_checks.submit(channel, run_id, trf)      # depends on transform
            summary[channel] = {"ingest": ing, "transform": trf, "quality": dq}
        summary = {c: {k: f.result() for k, f in parts.items()} for c, parts in summary.items()}
        logger.info("run summary: %s", summary)
        return summary
    except Exception as exc:
        status = "failed"
        summary = {"error": f"{type(exc).__name__}: {exc}"}
        raise
    finally:
        tracking.finish_run(run_id, status, summary)


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "once"
    if mode == "serve":
        hospital_pipeline.serve(name="every-15-minutes", cron=settings.schedule_cron)
    else:
        hospital_pipeline()

```

## A.10 - pipeline/pipeline/ingest.py

```python
"""
Stage 2 - Automated Data Ingestion
==================================
Reads the next batch of events of one channel from the WebSocket producer and
lands them unchanged (except PII removal) in ``raw.events``.

Reliability features
--------------------
* Resume from a persisted offset (``ops.ingestion_state``): the stream position
  survives crashes and restarts.
* Progressive checkpoints: every FLUSH_EVERY events the received rows *and* the
  new offset are committed in ONE transaction, so a network failure in the
  middle of a batch never loses or duplicates data.
* Idempotent landing: ``event_id`` is the primary key and the insert uses
  ``ON CONFLICT DO NOTHING``.
* Timeouts on connect and on every receive; retries with back-off are handled
  by the Prefect task wrapper (see flow.py).
* Fair use: the request ``limit`` never exceeds BATCH_LIMIT, which must be
  <= the producer's MAX_BATCH.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid

from websockets.asyncio.client import connect as ws_connect

from .config import settings
from .db import connect

log = logging.getLogger(__name__)

# Defence in depth: the producer already drops patient names (PII) at the source;
# this filter guarantees they are never stored even if an upstream change re-adds them.
PII_FIELDS = {("appointment", "patient", "name")}

INSERT_RAW = """
INSERT INTO raw.events (event_id, channel, stream_offset, event_type, event_time, payload, run_id)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""


class ProducerError(RuntimeError):
    """The producer answered with an error message (e.g. RATE_LIMIT)."""


def strip_pii(event: dict) -> dict:
    for path in PII_FIELDS:
        node = event
        for key in path[:-1]:
            node = node.get(key) or {}
        node.pop(path[-1], None)
    return event


def get_offset(conn, channel: str) -> int:
    conn.execute("INSERT INTO ops.ingestion_state (channel) VALUES (%s) ON CONFLICT DO NOTHING", (channel,))
    return conn.execute("SELECT next_offset FROM ops.ingestion_state WHERE channel = %s",
                        (channel,)).fetchone()[0]


def flush(conn, channel: str, rows: list[tuple], next_offset: int) -> int:
    """Write a chunk of events and advance the checkpoint atomically."""
    inserted = 0
    with conn.transaction():
        if rows:
            with conn.cursor() as cur:
                cur.executemany(INSERT_RAW, rows)
                inserted = max(cur.rowcount, 0)
        conn.execute("UPDATE ops.ingestion_state SET next_offset = %s, updated_at = now() WHERE channel = %s",
                     (next_offset, channel))
    return inserted


async def _ingest(channel: str, run_id: uuid.UUID) -> dict:
    with connect() as conn:
        conn.autocommit = True
        # Only one ingestion per channel at a time (a late, retrying run and the
        # next scheduled run must not read the same stream range concurrently).
        if not conn.execute("SELECT pg_try_advisory_lock(hashtext(%s))", (f"ingest:{channel}",)).fetchone()[0]:
            log.warning("ingest[%s] skipped: another run holds the lock", channel)
            return {"channel": channel, "skipped": True, "received": 0, "inserted": 0}
        start = get_offset(conn, channel)
        url = f"{settings.producer_url}/{channel}?from={start}&limit={settings.batch_limit}"
        received, inserted, next_offset = 0, 0, start
        buffer: list[tuple] = []
        end_msg: dict = {}

        async with ws_connect(url, open_timeout=settings.ws_open_timeout,
                              close_timeout=5, max_size=2**20) as ws:
            while True:
                msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=settings.ws_recv_timeout))
                if msg["type"] == "error":
                    raise ProducerError(f"{msg['code']}: {msg['message']}")
                if msg["type"] == "end":
                    end_msg = msg
                    break
                ev = strip_pii(msg["event"])
                buffer.append((ev["event_id"], channel, msg["offset"], ev["event_type"], ev["event_time"],
                               json.dumps(ev), run_id))
                received += 1
                next_offset = msg["offset"] + 1
                if len(buffer) >= settings.flush_every:
                    inserted += flush(conn, channel, buffer, next_offset)
                    buffer.clear()

        if buffer or end_msg:
            inserted += flush(conn, channel, buffer, end_msg.get("next_offset", next_offset))

    result = {"channel": channel, "from_offset": start, "received": received, "inserted": inserted,
              "next_offset": end_msg.get("next_offset", next_offset),
              "available": end_msg.get("available"), "total": end_msg.get("total")}
    log.info("ingested %s", result)
    return result


def ingest_channel(channel: str, run_id: uuid.UUID) -> dict:
    return asyncio.run(_ingest(channel, run_id))

```

## A.11 - pipeline/pipeline/schemas.py

```python
"""
Pandera validation schemas (data contracts) for the two event channels.

* HARD checks are enforced by Pandera.  Rows that fail are moved to
  ``ops.quarantine`` with the list of failed checks and never reach the
  core tables or the dashboard.
* SOFT checks (``SOFT_CHECKS``) describe suspicious but possible values.  They
  are counted and logged in ``ops.dq_results`` as warnings; the rows are kept.
"""

from __future__ import annotations

import pandas as pd
import pandera.pandas as pa
from pandera.pandas import Check, Column, DataFrameSchema

TS_UTC = "datetime64[us, UTC]"
DATE = "datetime64[us]"
TIME_RE = r"^\d{2}:\d{2}:\d{2}$"
STATUSES = ["scheduled", "attended", "no_show", "cancelled", "unknown"]
EVENT_TYPES = ["appointment_booked", "appointment_outcome"]


def _ok_when(condition: pd.Series) -> pd.Series:
    return condition.fillna(False).astype(bool)


# --------------------------------------------------------------------------- #
# Clinic channel
# --------------------------------------------------------------------------- #
clinic_schema = DataFrameSchema(
    name="clinic_event",
    columns={
        "event_id": Column(str, Check.str_matches(r"^clinic-\d{7}-(booked|outcome)$"), unique=True),
        "event_type": Column(str, Check.isin(EVENT_TYPES)),
        "event_time": Column(TS_UTC),
        "source_appointment_id": Column(str, Check.str_matches(r"^\d{7}$")),
        "source_patient_id": Column(str, Check.str_matches(r"^\d{5}$")),
        "source_slot_id": Column(str, Check.str_matches(r"^\d{7}$")),
        "scheduled_at": Column(DATE),
        "appointment_date": Column(DATE),
        "appointment_time": Column(str, Check.str_matches(TIME_RE)),
        "scheduling_interval": Column("Int64", Check.ge(0)),
        "lead_days": Column("Int64", Check.ge(0)),
        "status": Column(str, Check.isin(STATUSES)),
        "sex": Column(str, Check.isin(["F", "M"])),
        "birth_date": Column(DATE),
        "age": Column("Int64", Check.in_range(0, 110)),
        "insurance": Column(str, nullable=True),
        "is_available": Column("boolean", nullable=True),
        "check_in_time": Column(str, Check.str_matches(TIME_RE), nullable=True),
        "start_time": Column(str, Check.str_matches(TIME_RE), nullable=True),
        "end_time": Column(str, Check.str_matches(TIME_RE), nullable=True),
        "duration_min": Column(float, Check.in_range(0, 240), nullable=True),
        "wait_min": Column(float, Check.ge(0), nullable=True),
    },
    checks=[
        Check(lambda df: _ok_when(df["status"] != "attended") | df["check_in_time"].notna(),
              name="attended_must_have_check_in", element_wise=False),
        Check(lambda df: _ok_when(df["status"] == "attended") | df["check_in_time"].isna(),
              name="only_attended_has_visit_times", element_wise=False),
        Check(lambda df: df["lead_days"] == df["scheduling_interval"],
              name="lead_days_matches_scheduling_interval"),
        Check(lambda df: df["birth_date"] <= df["appointment_date"], name="born_before_appointment"),
        Check(lambda df: ((df["appointment_date"] - df["birth_date"]).dt.days // 365.25 - df["age"]).abs() <= 1,
              name="age_consistent_with_birth_date"),
    ],
    strict=True,
    coerce=False,
)

# --------------------------------------------------------------------------- #
# Kaggle channel
# --------------------------------------------------------------------------- #
_flag = Column("Int64", Check.isin([0, 1]))

kaggle_schema = DataFrameSchema(
    name="kaggle_event",
    columns={
        "event_id": Column(str, Check.str_matches(r"^kaggle-\d+-(booked|outcome)$"), unique=True),
        "event_type": Column(str, Check.isin(EVENT_TYPES)),
        "event_time": Column(TS_UTC),
        "source_appointment_id": Column(str, Check.str_matches(r"^\d+$")),
        "source_patient_id": Column(str, Check.str_matches(r"^\d+$")),
        "scheduled_at": Column(TS_UTC),
        "appointment_date": Column(DATE),
        "lead_days": Column("Int64", Check.ge(0)),
        "status": Column(str, Check.isin(STATUSES)),
        "sex": Column(str, Check.isin(["F", "M"])),
        "age": Column("Int64", Check.in_range(0, 110)),
        "scholarship": _flag,
        "hypertension": _flag,
        "diabetes": _flag,
        "alcoholism": _flag,
        "sms_received": _flag,
        "handicap_level": Column("Int64", Check.in_range(0, 4)),
        "neighbourhood": Column(str, Check.str_length(min_value=1)),
    },
    checks=[
        Check(lambda df: (df["event_type"] == "appointment_booked") | (df["status"] != "scheduled"),
              name="outcome_event_has_final_status"),
    ],
    strict=True,
    coerce=False,
)

# --------------------------------------------------------------------------- #
# Soft checks: name -> (column, function returning a boolean "suspicious" mask)
# --------------------------------------------------------------------------- #
SOFT_CHECKS = {
    "clinic": {
        "waiting_time_over_3_hours": ("wait_min", lambda df: df["wait_min"] > 180),
        "status_unknown": ("status", lambda df: df["status"] == "unknown"),
        "insurance_missing": ("insurance", lambda df: df["insurance"].isna()),
    },
    "kaggle": {
        "age_over_100": ("age", lambda df: df["age"].between(101, 110)),
        "handicap_not_binary": ("handicap_level", lambda df: df["handicap_level"] > 1),
        "appointment_time_not_recorded": ("appointment_date", lambda df: df["_time_missing"]),
        "appointment_on_weekend": ("appointment_date", lambda df: df["appointment_date"].dt.dayofweek >= 5),
    },
}

SCHEMAS = {"clinic": clinic_schema, "kaggle": kaggle_schema}

```

## A.12 - pipeline/pipeline/tracking.py

```python
"""Job, task, lineage and data-quality tracking stored in the ``ops`` schema.

Prefect already tracks flow/task runs in its own UI; these tables keep the same
information next to the data so it can be queried with SQL and shown on the
dashboard (dataset- and column-level lineage is not available in Prefect OSS).
"""

from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from typing import Iterator

from .db import connect


def start_run(flow_name: str) -> uuid.UUID:
    run_id = uuid.uuid4()
    with connect() as conn:
        conn.execute("INSERT INTO ops.pipeline_runs (run_id, flow_name) VALUES (%s, %s)", (run_id, flow_name))
    return run_id


def finish_run(run_id: uuid.UUID, status: str, details: dict | None = None) -> None:
    with connect() as conn:
        conn.execute(
            "UPDATE ops.pipeline_runs SET finished_at = now(), status = %s, details = %s WHERE run_id = %s",
            (status, json.dumps(details or {}, default=str), run_id))


class TaskRecorder:
    def __init__(self) -> None:
        self.rows_in = 0
        self.rows_out = 0


@contextmanager
def track_task(run_id: uuid.UUID, task_name: str) -> Iterator[TaskRecorder]:
    rec = TaskRecorder()
    with connect() as conn:
        task_run_id = conn.execute(
            "INSERT INTO ops.task_runs (run_id, task_name) VALUES (%s, %s) RETURNING task_run_id",
            (run_id, task_name)).fetchone()[0]
    try:
        yield rec
    except Exception as exc:
        with connect() as conn:
            conn.execute(
                "UPDATE ops.task_runs SET finished_at = now(), status = 'failed', rows_in = %s, "
                "rows_out = %s, error = %s WHERE task_run_id = %s",
                (rec.rows_in, rec.rows_out, f"{type(exc).__name__}: {exc}"[:2000], task_run_id))
        raise
    with connect() as conn:
        conn.execute(
            "UPDATE ops.task_runs SET finished_at = now(), status = 'success', rows_in = %s, rows_out = %s "
            "WHERE task_run_id = %s", (rec.rows_in, rec.rows_out, task_run_id))


def record_lineage(conn, run_id, task_name: str, input_dataset: str, output_dataset: str,
                   column_mapping: dict[str, str], transformation: str, rows_written: int) -> None:
    conn.execute(
        "INSERT INTO ops.lineage (run_id, task_name, input_dataset, output_dataset, column_mapping, "
        "transformation, rows_written) VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (run_id, task_name, input_dataset, output_dataset, json.dumps(column_mapping), transformation,
         rows_written))


def record_dq(conn, run_id, channel: str, check_name: str, column: str | None, severity: str,
              failed_rows: int, checked_rows: int, sample: list | None = None) -> None:
    conn.execute(
        "INSERT INTO ops.dq_results (run_id, channel, check_name, column_name, severity, failed_rows, "
        "checked_rows, sample) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        (run_id, channel, check_name, column, severity, failed_rows, checked_rows,
         json.dumps(sample or [], default=str)))

```

## A.13 - pipeline/pipeline/transform.py

```python
"""
Stage 3 - Transformation, Validation & Historical State Update
==============================================================
For every channel, unprocessed rows of ``raw.events`` are:

1. **Flattened**   nested JSON -> flat columns with ``pandas.json_normalize``
2. **Cleaned**     types cast, codes harmonised (Female -> F, "did not attend" ->
                   no_show, Kaggle's inverted "No-show = Yes" -> no_show ...),
                   derived columns computed (lead_days)
3. **Validated**   with Pandera (schemas.py).  Failing rows -> ops.quarantine,
                   soft-check counts -> ops.dq_results
4. **Merged**      COPY into a temp staging table, then the SQL upserts in
                   sql/1x_upsert_*.sql update dimensions (FK normalisation) and the
                   appointment fact *idempotently* (newest event wins)
5. **Aggregated**  mart.daily_kpis is refreshed only for the affected date range
                   (rolling 7-day window, sql/21_refresh_daily_kpis.sql)

Steps 3-5 of one chunk run in a single database transaction, so a failure
leaves no partial state and the chunk is simply re-processed on the next run.
"""

from __future__ import annotations

import json
import logging
import uuid

import pandas as pd
import pandera.pandas as pa

from .config import settings
from .db import connect, copy_to_temp_table, run_sql_file
from .schemas import SCHEMAS, SOFT_CHECKS
from .tracking import record_dq, record_lineage

log = logging.getLogger(__name__)

SOURCE_IDS = {"clinic": 1, "kaggle": 2}


class DataQualityError(RuntimeError):
    """Raised when the share of invalid rows exceeds MAX_INVALID_RATIO."""


# --------------------------------------------------------------------------- #
# 1 + 2: flatten and clean
# --------------------------------------------------------------------------- #
def _int(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce").astype("Int64")


def _date(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, errors="coerce", format="%Y-%m-%d").astype("datetime64[us]")


def _ts(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, errors="coerce", utc=True, format="ISO8601").astype("datetime64[us, UTC]")


def _text(s: pd.Series) -> pd.Series:
    return s.astype("str").where(s.notna(), None).astype("str")


def flatten(payloads: list[dict]) -> pd.DataFrame:
    flat = pd.json_normalize(payloads, sep=".")
    return flat


def prepare_clinic(flat: pd.DataFrame) -> pd.DataFrame:
    col = lambda name: flat[name] if name in flat.columns else pd.Series([None] * len(flat), index=flat.index)
    sex_map = {"Female": "F", "Male": "M"}
    status_map = {"attended": "attended", "did not attend": "no_show", "cancelled": "cancelled",
                  "unknown": "unknown", "scheduled": "scheduled"}
    df = pd.DataFrame({
        "event_id": _text(col("event_id")),
        "event_type": _text(col("event_type")),
        "event_time": _ts(col("event_time")),
        "source_appointment_id": _text(col("appointment.appointment_id")),
        "source_patient_id": _text(col("appointment.patient.patient_id")),
        "source_slot_id": _text(col("appointment.slot.slot_id")),
        "scheduled_at": _date(col("appointment.scheduling_date")),
        "appointment_date": _date(col("appointment.slot.appointment_date")),
        "appointment_time": _text(col("appointment.slot.appointment_time")),
        "scheduling_interval": _int(col("appointment.scheduling_interval")),
        "status": _text(col("appointment.status").map(status_map)),
        "sex": _text(col("appointment.patient.sex").map(sex_map)),
        "birth_date": _date(col("appointment.patient.dob")),
        "age": _int(col("appointment.patient.age")),
        "insurance": _text(col("appointment.patient.insurance").str.strip()),
        "is_available": col("appointment.slot.is_available").map({"True": True, "False": False}).astype("boolean"),
        "check_in_time": _text(col("appointment.visit.check_in_time")),
        "start_time": _text(col("appointment.visit.start_time")),
        "end_time": _text(col("appointment.visit.end_time")),
        "duration_min": pd.to_numeric(col("appointment.visit.appointment_duration"), errors="coerce").astype(float),
        "wait_min": pd.to_numeric(col("appointment.visit.waiting_time"), errors="coerce").astype(float),
    })
    df["lead_days"] = (df["appointment_date"] - df["scheduled_at"]).dt.days.astype("Int64")
    return df


def prepare_kaggle(flat: pd.DataFrame) -> pd.DataFrame:
    col = lambda name: flat[name] if name in flat.columns else pd.Series([None] * len(flat), index=flat.index)
    appt_day_raw = col("appointment.appointment_day").astype("str")
    outcome = col("outcome.no_show")
    # Kaggle semantics are inverted: "No-show = Yes" means the patient did NOT come.
    status = pd.Series("scheduled", index=flat.index, dtype="str")
    status[outcome == "Yes"] = "no_show"
    status[outcome == "No"] = "attended"
    status[(col("event_type") == "appointment_outcome") & outcome.isna()] = None
    scheduled_at = _ts(col("appointment.scheduled_day"))
    appointment_date = pd.to_datetime(appt_day_raw.str[:10], errors="coerce", format="%Y-%m-%d").astype("datetime64[us]")
    df = pd.DataFrame({
        "event_id": _text(col("event_id")),
        "event_type": _text(col("event_type")),
        "event_time": _ts(col("event_time")),
        "source_appointment_id": _text(col("appointment.appointment_id")),
        "source_patient_id": _text(col("patient.patient_id")),
        "scheduled_at": scheduled_at,
        "appointment_date": appointment_date,
        "status": status,
        "sex": _text(col("patient.gender").str.upper().str.strip()),
        "age": _int(col("patient.age")),
        "scholarship": _int(col("patient.scholarship")),
        "hypertension": _int(col("patient.conditions.hipertension")),
        "diabetes": _int(col("patient.conditions.diabetes")),
        "alcoholism": _int(col("patient.conditions.alcoholism")),
        "sms_received": _int(col("appointment.sms_received")),
        "handicap_level": _int(col("patient.conditions.handcap")),
        "neighbourhood": _text(col("location.neighbourhood").str.strip().str.upper()),
    })
    # Lead time in whole days between the booking date and the appointment date
    df["lead_days"] = (df["appointment_date"] - df["scheduled_at"].dt.tz_localize(None).dt.normalize()).dt.days.astype("Int64")
    # Helper used by a soft check only (dropped before validation)
    df["_time_missing"] = appt_day_raw.str.endswith("T00:00:00Z")
    return df


PREPARERS = {"clinic": prepare_clinic, "kaggle": prepare_kaggle}

LINEAGE = {
    "clinic": {
        "core.appointments": {
            "appointment_id": "'C-' || appointment.appointment_id",
            "scheduled_at": "appointment.scheduling_date",
            "appointment_date": "appointment.slot.appointment_date",
            "appointment_time": "appointment.slot.appointment_time",
            "lead_days": "appointment_date - scheduling_date",
            "status": "map(appointment.status: 'did not attend' -> 'no_show')",
            "wait_min": "appointment.visit.waiting_time",
            "duration_min": "appointment.visit.appointment_duration",
            "age_at_appointment": "appointment.patient.age",
        },
        "core.patients": {
            "patient_id": "'C-' || appointment.patient.patient_id",
            "sex": "map(appointment.patient.sex: Female->F, Male->M)",
            "birth_date": "appointment.patient.dob",
            "insurer_id": "lookup(core.insurers, appointment.patient.insurance)",
            "(dropped)": "patients.csv.name  -- PII dropped by the producer (never emitted)",
        },
        "core.slots": {
            "slot_id": "'C-' || appointment.slot.slot_id",
            "slot_date": "appointment.slot.appointment_date",
            "slot_time": "appointment.slot.appointment_time",
            "is_available": "appointment.slot.is_available",
        },
    },
    "kaggle": {
        "core.appointments": {
            "appointment_id": "'K-' || appointment.appointment_id",
            "scheduled_at": "appointment.scheduled_day",
            "appointment_date": "date(appointment.appointment_day)",
            "lead_days": "date(appointment_day) - date(scheduled_day)",
            "status": "outcome.no_show: Yes->'no_show', No->'attended', none->'scheduled'",
            "sms_received": "appointment.sms_received",
            "age_at_appointment": "patient.age",
            "neighbourhood_id": "lookup(core.neighbourhoods, location.neighbourhood)",
        },
        "core.patients": {
            "patient_id": "'K-' || patient.patient_id",
            "sex": "patient.gender",
            "hypertension": "patient.conditions.hipertension",
            "handicap_level": "patient.conditions.handcap",
        },
    },
}


# --------------------------------------------------------------------------- #
# 3: validate
# --------------------------------------------------------------------------- #
def validate(channel: str, df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, list[str]], pd.DataFrame]:
    """Returns (valid_rows, {event_id: [failed checks]}, failure_cases)."""
    schema = SCHEMAS[channel]
    data = df.drop(columns=[c for c in df.columns if c.startswith("_")])
    try:
        return schema.validate(data, lazy=True), {}, pd.DataFrame()
    except pa.errors.SchemaErrors as err:
        fc = err.failure_cases
        row_level = fc[fc["index"].notna()]
        if len(row_level) < len(fc):
            # A structural problem (missing column, wrong dtype ...) cannot be
            # quarantined row by row: fail loudly.
            raise
        reasons: dict[str, list[str]] = {}
        for idx, grp in row_level.groupby("index"):
            event_id = data.at[int(idx), "event_id"]
            reasons[event_id] = sorted({f"{c or 'dataframe'}: {chk}" for c, chk in zip(grp["column"], grp["check"])})
        bad_idx = row_level["index"].astype(int).unique()
        valid = data.drop(index=bad_idx)
        schema.validate(valid, lazy=True)          # the remaining rows must now pass
        return valid, reasons, row_level


# --------------------------------------------------------------------------- #
# 4 + 5: merge one chunk
# --------------------------------------------------------------------------- #
def _to_copy_frame(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for c in out.columns:
        if str(out[c].dtype).startswith("datetime64[us, UTC]"):
            out[c] = out[c].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        elif str(out[c].dtype).startswith("datetime64"):
            out[c] = out[c].dt.strftime("%Y-%m-%d")
    return out


def transform_chunk(channel: str, run_id: uuid.UUID) -> dict | None:
    with connect() as conn:
        # transaction-level lock: released automatically at commit/rollback
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"transform:{channel}",))
        rows = conn.execute(
            "SELECT event_id, payload FROM raw.events WHERE channel = %s AND processed_at IS NULL "
            "ORDER BY stream_offset LIMIT %s", (channel, settings.transform_chunk)).fetchall()
        if not rows:
            return None
        payloads = [r[1] for r in rows]
        df = PREPARERS[channel](flatten(payloads))
        valid, reasons, failures = validate(channel, df)

        # soft checks -> warnings
        for name, (column, fn) in SOFT_CHECKS[channel].items():
            mask = fn(df).fillna(False).astype(bool)
            if mask.any():
                record_dq(conn, run_id, channel, name, column, "warning", int(mask.sum()), len(df),
                          df.loc[mask, "event_id"].head(5).tolist())
        # hard checks -> errors (grouped by check)
        if len(failures):
            for (column, check), grp in failures.groupby(["column", "check"], dropna=False):
                ids = [df.at[int(i), "event_id"] for i in grp["index"].unique()[:5]]
                record_dq(conn, run_id, channel, str(check), None if pd.isna(column) else str(column), "error",
                          int(grp["index"].nunique()), len(df), ids)
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO ops.quarantine (event_id, channel, run_id, reasons) VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (event_id) DO UPDATE SET reasons = EXCLUDED.reasons, run_id = EXCLUDED.run_id",
                    [(eid, channel, run_id, json.dumps(r)) for eid, r in reasons.items()])

        stg = f"stg_{channel}"
        copy_to_temp_table(conn, stg, _to_copy_frame(valid))
        run_sql_file(conn, f"{10 + list(SOURCE_IDS).index(channel)}_upsert_{channel}.sql")

        # incremental rolling-window aggregate for the affected days only
        if len(valid):
            run_sql_file(conn, "21_refresh_daily_kpis.sql", {
                "source_id": SOURCE_IDS[channel],
                "from_day": valid["appointment_date"].min().date(),
                "to_day": valid["appointment_date"].max().date(),
            })

        conn.execute("UPDATE raw.events SET processed_at = now() WHERE event_id = ANY(%s)",
                     ([r[0] for r in rows],))
        for output, mapping in LINEAGE[channel].items():
            record_lineage(conn, run_id, f"transform_{channel}", f"raw.events[channel={channel}]", output,
                           mapping, "json_normalize -> clean -> pandera -> upsert", len(valid))
        record_lineage(conn, run_id, f"transform_{channel}", "core.appointments", "mart.daily_kpis",
                       {"no_show_rate": "no_show / (attended + no_show)",
                        "rolling_7d_no_show_rate": "7-day RANGE window over daily counts"},
                       "incremental window aggregation", len(valid))

    result = {"channel": channel, "read": len(rows), "valid": len(valid), "quarantined": len(reasons)}
    log.info("transformed %s", result)
    return result


def transform_channel(channel: str, run_id: uuid.UUID) -> dict:
    totals = {"channel": channel, "read": 0, "valid": 0, "quarantined": 0, "chunks": 0}
    while (res := transform_chunk(channel, run_id)) is not None:
        for k in ("read", "valid", "quarantined"):
            totals[k] += res[k]
        totals["chunks"] += 1
    if totals["read"] and totals["quarantined"] / totals["read"] > settings.max_invalid_ratio:
        raise DataQualityError(
            f"{channel}: {totals['quarantined']}/{totals['read']} rows invalid "
            f"(> MAX_INVALID_RATIO={settings.max_invalid_ratio}); see ops.quarantine")
    return totals


# --------------------------------------------------------------------------- #
# Cross-batch quality checks that need the whole history (run in SQL)
# --------------------------------------------------------------------------- #
HISTORY_CHECKS = {
    "clinic": {
        "slot_double_booked": ("slot_id", """
            SELECT slot_id FROM core.appointments
            WHERE source_id = 1 AND status IN ('attended', 'no_show', 'unknown')
            GROUP BY slot_id HAVING COUNT(*) > 1"""),
    },
    "kaggle": {
        "possible_duplicate_booking": ("appointment_id", """
            SELECT MIN(a.appointment_id) FROM core.appointments a
            WHERE a.source_id = 2
            GROUP BY a.patient_id, a.scheduled_at, a.appointment_date
            HAVING COUNT(*) > 1"""),
    },
}


def history_checks(channel: str, run_id: uuid.UUID) -> dict:
    out = {}
    with connect() as conn:
        total = conn.execute("SELECT COUNT(*) FROM core.appointments WHERE source_id = %s",
                             (SOURCE_IDS[channel],)).fetchone()[0]
        for name, (column, sql) in HISTORY_CHECKS[channel].items():
            ids = [r[0] for r in conn.execute(sql).fetchall()]
            out[name] = len(ids)
            if ids:
                record_dq(conn, run_id, channel, name, column, "warning", len(ids), total, ids[:5])
    return out

```

## A.14 - pipeline/requirements.txt

```text
pandas==3.0.5
pandera==0.36.0
psycopg[binary]==3.3.9
websockets==17.4
prefect==3.9.5

```

## A.15 - producer/Dockerfile

```dockerfile
# Stage 1: the static datasets are packaged INSIDE this image and replayed
# as a real-time WebSocket stream (see server.py).
FROM python:3.12-slim
WORKDIR /app
COPY producer/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY producer/server.py .
COPY data/ /data/
ENV DATA_DIR=/data STATE_DIR=/state PYTHONUNBUFFERED=1
EXPOSE 8765
HEALTHCHECK --interval=10s --timeout=3s --start-period=60s --retries=10 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8765/health', timeout=2)"
CMD ["python", "server.py"]

```

## A.16 - producer/requirements.txt

```text
pandas==3.0.5
websockets==17.4

```

## A.17 - producer/server.py

```python
"""
Stage 1 - Data Generation & Source Containerization
====================================================
WebSocket producer that replays two static appointment datasets as a
real-time event stream.

Data generation mechanics
-------------------------
* Every appointment in the source CSVs becomes up to TWO events:
    1. ``appointment_booked``   - emitted at the time the booking was made
                                  (status = "scheduled").
    2. ``appointment_outcome``  - emitted at the time of the visit, carrying the
                                  final status (attended / no-show / cancelled ...).
* Events of each channel are sorted by event_time, so the stream replays the
  history of the clinic in chronological order and every event has a stable,
  deterministic ``offset`` (its position in the stream).
* A replay clock makes data "appear" over time: when the producer starts,
  INITIAL_BACKLOG events are available, and EMIT_RATE_PER_SEC new events become
  available every second.  The clock start time is persisted in STATE_DIR so a
  container restart does not rewind the stream.

Protocol (pull with resume)
---------------------------
    ws://<host>:8765/<channel>?from=<offset>&limit=<n>

The server sends every available event with offset >= ``from`` (at most
``limit`` events, capped at MAX_BATCH) as JSON messages:

    {"type": "event", "channel": "...", "offset": 42, "event": {...nested JSON...}}

and finishes with

    {"type": "end", "channel": "...", "next_offset": 1042, "available": 5000, "total": 220000}

Privacy (data minimisation)
---------------------------
The clinic file ``patients.csv`` contains a ``name`` column.  Direct personal
identifiers listed in PII_COLUMNS are dropped as soon as the file is read, so
they are never placed in an event and never leave this container.  The
ingestion layer (Stage 2) keeps a second, defensive filter.

Fair-use / rate limits (configurable through environment variables)
-------------------------------------------------------------------
* MAX_BATCH            - maximum events per request (larger requests are rejected
                         with an ``error`` message and close code 1008).
* SEND_RATE_PER_SEC    - throttle on messages per second per connection.
* MAX_CONNECTIONS      - maximum concurrent connections.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
from http import HTTPStatus
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pandas as pd
from websockets.asyncio.server import ServerConnection, serve
from websockets.http11 import Request, Response

logging.basicConfig(level=logging.INFO, format="%(asctime)s [producer] %(levelname)s %(message)s")
log = logging.getLogger("producer")

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
STATE_DIR = Path(os.getenv("STATE_DIR", "/state"))
HOST = os.getenv("PRODUCER_HOST", "0.0.0.0")
PORT = int(os.getenv("PRODUCER_PORT", "8765"))
INITIAL_BACKLOG = int(os.getenv("INITIAL_BACKLOG", "2000"))
EMIT_RATE_PER_SEC = float(os.getenv("EMIT_RATE_PER_SEC", "2"))
MAX_BATCH = int(os.getenv("MAX_BATCH", "5000"))
SEND_RATE_PER_SEC = float(os.getenv("SEND_RATE_PER_SEC", "2000"))
MAX_CONNECTIONS = int(os.getenv("MAX_CONNECTIONS", "10"))

# Direct personal identifiers that must never be emitted by the stream.
PII_COLUMNS = ["name"]


def _clean(value):
    """Convert pandas missing values to JSON null and keep everything else as text,
    exactly like the raw CSV (type casting is the job of the ETL stage)."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return None
    return value


# --------------------------------------------------------------------------- #
# Channel 1: synthetic outpatient clinic (appointments + slots + patients)
# --------------------------------------------------------------------------- #
def build_clinic_events(folder: Path) -> list[dict]:
    appts = pd.read_csv(folder / "appointments.csv", dtype=str, keep_default_na=False, na_values=[""])
    slots = pd.read_csv(folder / "slots.csv", dtype=str, keep_default_na=False, na_values=[""])
    patients = pd.read_csv(folder / "patients.csv", dtype=str, keep_default_na=False, na_values=[""])
    removed = [c for c in PII_COLUMNS if c in patients.columns]
    patients = patients.drop(columns=removed)          # data minimisation at the source
    if removed:
        log.info("dropped personal-data columns from patients.csv: %s", removed)

    df = appts.merge(
        slots.rename(columns={"appointment_date": "slot_date", "appointment_time": "slot_time"}),
        on="slot_id", how="left",
    ).merge(
        patients.rename(columns={"sex": "patient_sex"}), on="patient_id", how="left",
    )

    events: list[dict] = []
    for r in df.to_dict("records"):
        r = {k: _clean(v) for k, v in r.items()}
        snapshot = {
            "appointment_id": r["appointment_id"],
            "scheduling_date": r["scheduling_date"],
            "scheduling_interval": r["scheduling_interval"],
            "slot": {
                "slot_id": r["slot_id"],
                "appointment_date": r["appointment_date"],
                "appointment_time": r["appointment_time"],
                "is_available": r["is_available"],
            },
            "patient": {
                "patient_id": r["patient_id"],
                "sex": r["sex"],
                "dob": r["dob"],
                "insurance": r["insurance"],
                "age": r["age"],
                "age_group": r["age_group"],
            },
        }
        events.append({
            "event_id": f"clinic-{r['appointment_id']}-booked",
            "event_type": "appointment_booked",
            "event_time": f"{r['scheduling_date']}T00:00:00Z",
            "source": "clinic",
            "appointment": {**snapshot, "status": "scheduled", "visit": None},
        })
        if r["status"] != "scheduled":
            events.append({
                "event_id": f"clinic-{r['appointment_id']}-outcome",
                "event_type": "appointment_outcome",
                "event_time": f"{r['appointment_date']}T{r['appointment_time']}Z",
                "source": "clinic",
                "appointment": {
                    **snapshot,
                    "status": r["status"],
                    "visit": {
                        "check_in_time": r["check_in_time"],
                        "start_time": r["start_time"],
                        "end_time": r["end_time"],
                        "appointment_duration": r["appointment_duration"],
                        "waiting_time": r["waiting_time"],
                    },
                },
            })
    return events


# --------------------------------------------------------------------------- #
# Channel 2: Kaggle "Medical Appointment No Shows" (Vitoria, Brazil, 2016)
# --------------------------------------------------------------------------- #
def build_kaggle_events(csv_path: Path) -> list[dict]:
    df = pd.read_csv(csv_path, dtype=str, keep_default_na=False, na_values=[""])
    events: list[dict] = []
    for r in df.to_dict("records"):
        r = {k: _clean(v) for k, v in r.items()}
        base = {
            "appointment": {
                "appointment_id": r["AppointmentID"],
                "scheduled_day": r["ScheduledDay"],
                "appointment_day": r["AppointmentDay"],
                "sms_received": r["SMS_received"],
            },
            "patient": {
                "patient_id": r["PatientId"],
                "gender": r["Gender"],
                "age": r["Age"],
                "scholarship": r["Scholarship"],
                "conditions": {
                    "hipertension": r["Hipertension"],
                    "diabetes": r["Diabetes"],
                    "alcoholism": r["Alcoholism"],
                    "handcap": r["Handcap"],
                },
            },
            "location": {"neighbourhood": r["Neighbourhood"]},
        }
        events.append({
            "event_id": f"kaggle-{r['AppointmentID']}-booked",
            "event_type": "appointment_booked",
            "event_time": r["ScheduledDay"],
            "source": "kaggle",
            **base,
            "outcome": None,
        })
        # The visit outcome is only known at the end of the appointment day.
        events.append({
            "event_id": f"kaggle-{r['AppointmentID']}-outcome",
            "event_type": "appointment_outcome",
            "event_time": r["AppointmentDay"].replace("T00:00:00Z", "T23:59:59Z"),
            "source": "kaggle",
            **base,
            "outcome": {"no_show": r["No-show"]},
        })
    return events


def sort_events(events: list[dict]) -> list[dict]:
    # Deterministic order: by time, booked before outcome, then by id.
    events.sort(key=lambda e: (e["event_time"], e["event_type"] != "appointment_booked", e["event_id"]))
    return events


# --------------------------------------------------------------------------- #
# Replay clock (persisted, so restarts do not rewind the stream)
# --------------------------------------------------------------------------- #
def load_clock_start() -> float:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    f = STATE_DIR / "clock.json"
    if f.exists():
        return json.loads(f.read_text())["started_at"]
    started = time.time()
    f.write_text(json.dumps({"started_at": started}))
    return started


CHANNELS: dict[str, list[dict]] = {}
CLOCK_START = 0.0
ACTIVE = 0


def available(channel: str) -> int:
    grown = int((time.time() - CLOCK_START) * EMIT_RATE_PER_SEC)
    return min(len(CHANNELS[channel]), INITIAL_BACKLOG + grown)


def health(connection: ServerConnection, request: Request) -> Response | None:
    """Plain HTTP endpoints used by Docker health checks and for monitoring."""
    path = urlparse(request.path).path
    if path == "/health":
        return connection.respond(HTTPStatus.OK, "ok\n")
    if path == "/stats":
        body = {c: {"total": len(e), "available": available(c)} for c, e in CHANNELS.items()}
        return connection.respond(HTTPStatus.OK, json.dumps(body) + "\n")
    return None


async def handler(ws: ServerConnection) -> None:
    global ACTIVE
    url = urlparse(ws.request.path)
    channel = url.path.strip("/")
    params = parse_qs(url.query)

    async def fail(code: str, message: str) -> None:
        await ws.send(json.dumps({"type": "error", "code": code, "message": message}))
        await ws.close(code=1008, reason=code)

    if channel not in CHANNELS:
        return await fail("UNKNOWN_CHANNEL", f"channel must be one of {sorted(CHANNELS)}")
    try:
        start = int(params.get("from", ["0"])[0])
        limit = int(params.get("limit", [str(MAX_BATCH)])[0])
    except ValueError:
        return await fail("BAD_REQUEST", "'from' and 'limit' must be integers")
    if start < 0 or limit <= 0:
        return await fail("BAD_REQUEST", "'from' must be >= 0 and 'limit' > 0")
    if limit > MAX_BATCH:
        return await fail("RATE_LIMIT", f"limit {limit} exceeds MAX_BATCH={MAX_BATCH}")
    if ACTIVE >= MAX_CONNECTIONS:
        return await fail("RATE_LIMIT", "too many concurrent connections")

    ACTIVE += 1
    try:
        events = CHANNELS[channel]
        end = min(available(channel), start + limit)
        sent = 0
        delay = 1.0 / SEND_RATE_PER_SEC if SEND_RATE_PER_SEC > 0 else 0
        for offset in range(start, end):
            await ws.send(json.dumps({"type": "event", "channel": channel, "offset": offset,
                                      "event": events[offset]}))
            sent += 1
            if delay:
                await asyncio.sleep(delay)
        await ws.send(json.dumps({"type": "end", "channel": channel, "next_offset": max(start, end),
                                  "available": available(channel), "total": len(events)}))
        log.info("channel=%s from=%s sent=%s", channel, start, sent)
    finally:
        ACTIVE -= 1


async def main() -> None:
    global CLOCK_START
    t0 = time.time()
    CHANNELS["clinic"] = sort_events(build_clinic_events(DATA_DIR / "clinic"))
    CHANNELS["kaggle"] = sort_events(build_kaggle_events(DATA_DIR / "kaggle" / "KaggleV2-May-2016.csv"))
    CLOCK_START = load_clock_start()
    log.info("loaded %s in %.1fs; listening on ws://%s:%s",
             {c: len(e) for c, e in CHANNELS.items()}, time.time() - t0, HOST, PORT)
    async with serve(handler, HOST, PORT, process_request=health, max_size=2**20,
                     ping_interval=20, ping_timeout=20) as server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())

```

## A.18 - sql/00_schema.sql

```sql
-- =====================================================================
-- Stage: Storage architecture (PostgreSQL)
-- Layers:  raw  -> core (3NF relational model) -> mart (serving)
--          ops  (pipeline state, run tracking, lineage, data quality)
-- The script is idempotent: it can be executed on every pipeline run.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS ops;

-- ---------------------------------------------------------------------
-- RAW layer: every event exactly as received (nested JSON in JSONB)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.events (
    event_id       TEXT PRIMARY KEY,                 -- deterministic id => idempotent landing
    channel        TEXT        NOT NULL,
    stream_offset  BIGINT      NOT NULL,
    event_type     TEXT        NOT NULL,
    event_time     TIMESTAMPTZ NOT NULL,
    payload        JSONB       NOT NULL,
    run_id         UUID,
    ingested_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at   TIMESTAMPTZ,                      -- NULL = not yet transformed
    UNIQUE (channel, stream_offset)
);
CREATE INDEX IF NOT EXISTS ix_raw_events_unprocessed
    ON raw.events (channel, stream_offset) WHERE processed_at IS NULL;

-- ---------------------------------------------------------------------
-- CORE layer: normalised relational model (see docs/er_diagram.md)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS core.data_sources (
    source_id     SMALLINT PRIMARY KEY,
    code          TEXT UNIQUE NOT NULL,
    name          TEXT NOT NULL,
    url           TEXT,
    license       TEXT,
    country       TEXT,
    period        TEXT,
    is_synthetic  BOOLEAN NOT NULL
);

INSERT INTO core.data_sources VALUES
  (1, 'clinic', 'Outpatient clinic appointments (synthetic, 3 related files)',
      'https://www.kaggle.com/datasets/carogonzalezgaltier/medical-appointment-scheduling-system', 'CC BY 4.0', 'Not specified',
      '2015-01-01 .. 2024-12-24', TRUE),
  (2, 'kaggle', 'Medical Appointment No Shows (Kaggle, KaggleV2-May-2016)',
      'https://www.kaggle.com/datasets/joniarroba/noshowappointments', 'CC BY-NC-SA 4.0',
      'Brazil (Vitoria, ES)', '2016-04-29 .. 2016-06-08', FALSE)
ON CONFLICT (source_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS core.insurers (
    insurer_id  SERIAL PRIMARY KEY,
    name        TEXT UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS core.neighbourhoods (
    neighbourhood_id  SERIAL PRIMARY KEY,
    name              TEXT UNIQUE NOT NULL,
    city              TEXT NOT NULL DEFAULT 'Vitoria'
);

CREATE TABLE IF NOT EXISTS core.patients (
    patient_id         TEXT PRIMARY KEY,            -- 'C-08285' / 'K-29872499824296'
    source_id          SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    source_patient_id  TEXT NOT NULL,
    sex                CHAR(1) NOT NULL CHECK (sex IN ('F','M')),
    birth_date         DATE,
    insurer_id         INT REFERENCES core.insurers(insurer_id),
    scholarship        BOOLEAN,
    hypertension       BOOLEAN,
    diabetes           BOOLEAN,
    alcoholism         BOOLEAN,
    handicap_level     SMALLINT CHECK (handicap_level BETWEEN 0 AND 4),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_id, source_patient_id)
);

CREATE TABLE IF NOT EXISTS core.slots (
    slot_id         TEXT PRIMARY KEY,               -- 'C-0000001'
    source_id       SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    source_slot_id  TEXT NOT NULL,
    slot_date       DATE NOT NULL,
    slot_time       TIME NOT NULL,
    is_available    BOOLEAN,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS core.appointments (
    appointment_id         TEXT PRIMARY KEY,        -- 'C-0000138' / 'K-5642903'
    source_id              SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    source_appointment_id  TEXT NOT NULL,
    patient_id             TEXT NOT NULL REFERENCES core.patients(patient_id),
    slot_id                TEXT REFERENCES core.slots(slot_id),
    neighbourhood_id       INT  REFERENCES core.neighbourhoods(neighbourhood_id),
    scheduled_at           TIMESTAMPTZ NOT NULL,
    appointment_date       DATE NOT NULL,
    appointment_time       TIME,                    -- NULL for Kaggle (time not recorded)
    lead_days              INT NOT NULL CHECK (lead_days >= 0),
    age_at_appointment     SMALLINT CHECK (age_at_appointment BETWEEN 0 AND 110),
    sms_received           BOOLEAN,
    status                 TEXT NOT NULL CHECK (status IN ('scheduled','attended','no_show','cancelled','unknown')),
    check_in_time          TIME,
    start_time             TIME,
    end_time               TIME,
    duration_min           NUMERIC(6,1),
    wait_min               NUMERIC(6,1),
    last_event_id          TEXT NOT NULL,
    last_event_at          TIMESTAMPTZ NOT NULL,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_id, source_appointment_id)
);
CREATE INDEX IF NOT EXISTS ix_appt_date    ON core.appointments (source_id, appointment_date);
CREATE INDEX IF NOT EXISTS ix_appt_patient ON core.appointments (patient_id);
CREATE INDEX IF NOT EXISTS ix_appt_slot    ON core.appointments (slot_id);

CREATE TABLE IF NOT EXISTS core.appointment_status_history (
    event_id        TEXT PRIMARY KEY,
    appointment_id  TEXT NOT NULL REFERENCES core.appointments(appointment_id),
    status          TEXT NOT NULL,
    event_time      TIMESTAMPTZ NOT NULL,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_hist_appt ON core.appointment_status_history (appointment_id, event_time);

-- ---------------------------------------------------------------------
-- MART layer: incremental aggregate table (refreshed by the pipeline)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.daily_kpis (
    source_id                SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    day                      DATE NOT NULL,
    total_appointments       INT NOT NULL,
    attended                 INT NOT NULL,
    no_show                  INT NOT NULL,
    cancelled                INT NOT NULL,
    other_status             INT NOT NULL,
    no_show_rate             NUMERIC(6,4),
    rolling_7d_no_show_rate  NUMERIC(6,4),
    rolling_7d_appointments  INT,
    refreshed_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, day)
);

-- ---------------------------------------------------------------------
-- OPS layer: stream state, job tracking, lineage, data quality
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ops.ingestion_state (
    channel      TEXT PRIMARY KEY,
    next_offset  BIGINT NOT NULL DEFAULT 0,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id       UUID PRIMARY KEY,
    flow_name    TEXT NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    status       TEXT NOT NULL DEFAULT 'running',
    details      JSONB
);

CREATE TABLE IF NOT EXISTS ops.task_runs (
    task_run_id  BIGSERIAL PRIMARY KEY,
    run_id       UUID NOT NULL REFERENCES ops.pipeline_runs(run_id),
    task_name    TEXT NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    status       TEXT NOT NULL DEFAULT 'running',
    rows_in      BIGINT,
    rows_out     BIGINT,
    error        TEXT
);

CREATE TABLE IF NOT EXISTS ops.lineage (
    lineage_id      BIGSERIAL PRIMARY KEY,
    run_id          UUID NOT NULL REFERENCES ops.pipeline_runs(run_id),
    task_name       TEXT NOT NULL,
    input_dataset   TEXT NOT NULL,
    output_dataset  TEXT NOT NULL,
    column_mapping  JSONB,            -- {"output_column": "input expression"}
    transformation  TEXT,
    rows_written    BIGINT,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.dq_results (
    dq_id         BIGSERIAL PRIMARY KEY,
    run_id        UUID REFERENCES ops.pipeline_runs(run_id),
    channel       TEXT NOT NULL,
    check_name    TEXT NOT NULL,
    column_name   TEXT,
    severity      TEXT NOT NULL CHECK (severity IN ('error','warning')),
    failed_rows   INT NOT NULL,
    checked_rows  INT NOT NULL,
    sample        JSONB,
    checked_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.quarantine (
    event_id        TEXT PRIMARY KEY REFERENCES raw.events(event_id),
    channel         TEXT NOT NULL,
    run_id          UUID,
    reasons         JSONB NOT NULL,
    quarantined_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

```

## A.19 - sql/00_schema_stage2_review.sql

```sql
-- =====================================================================
-- Stage: Storage architecture (PostgreSQL)
-- Layers:  raw  -> core (3NF relational model) -> mart (serving)
--          ops  (pipeline state, run tracking, lineage, data quality)
-- The script is idempotent: it can be executed on every pipeline run.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS ops;

-- ---------------------------------------------------------------------
-- RAW layer: every event exactly as received (nested JSON in JSONB)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.events (
    event_id       TEXT PRIMARY KEY,                 -- deterministic id => idempotent landing
    channel        TEXT        NOT NULL,
    stream_offset  BIGINT      NOT NULL,
    event_type     TEXT        NOT NULL,
    event_time     TIMESTAMPTZ NOT NULL,
    payload        JSONB       NOT NULL,
    run_id         UUID,
    ingested_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at   TIMESTAMPTZ,                      -- NULL = not yet transformed
    UNIQUE (channel, stream_offset)
);
CREATE INDEX IF NOT EXISTS ix_raw_events_unprocessed
    ON raw.events (channel, stream_offset) WHERE processed_at IS NULL;

-- ---------------------------------------------------------------------
-- CORE layer: normalised relational model (see docs/er_diagram.md)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS core.data_sources (
    source_id     SMALLINT PRIMARY KEY,
    code          TEXT UNIQUE NOT NULL,
    name          TEXT NOT NULL,
    url           TEXT,
    license       TEXT,
    country       TEXT,
    period        TEXT,
    is_synthetic  BOOLEAN NOT NULL
);

INSERT INTO core.data_sources VALUES
  (1, 'clinic', 'Outpatient clinic appointments (synthetic, 3 related files)',
      'TODO: add the download URL of archive_5', 'TODO: check the dataset licence', 'Not specified',
      '2015-01-01 .. 2024-12-24', TRUE),
  (2, 'kaggle', 'Medical Appointment No Shows (Kaggle, KaggleV2-May-2016)',
      'https://www.kaggle.com/datasets/joniarroba/noshowappointments', 'TODO: check the dataset licence on Kaggle',
      'Brazil (Vitoria, ES)', '2016-04-29 .. 2016-06-08', FALSE)
ON CONFLICT (source_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS core.insurers (
    insurer_id  SERIAL PRIMARY KEY,
    name        TEXT UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS core.neighbourhoods (
    neighbourhood_id  SERIAL PRIMARY KEY,
    name              TEXT UNIQUE NOT NULL,
    city              TEXT NOT NULL DEFAULT 'Vitoria'
);

CREATE TABLE IF NOT EXISTS core.patients (
    patient_id         TEXT PRIMARY KEY,            -- 'C-08285' / 'K-29872499824296'
    source_id          SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    source_patient_id  TEXT NOT NULL,
    sex                CHAR(1) NOT NULL CHECK (sex IN ('F','M')),
    birth_date         DATE,
    insurer_id         INT REFERENCES core.insurers(insurer_id),
    scholarship        BOOLEAN,
    hypertension       BOOLEAN,
    diabetes           BOOLEAN,
    alcoholism         BOOLEAN,
    handicap_level     SMALLINT CHECK (handicap_level BETWEEN 0 AND 4),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_id, source_patient_id)
);

CREATE TABLE IF NOT EXISTS core.slots (
    slot_id         TEXT PRIMARY KEY,               -- 'C-0000001'
    source_id       SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    source_slot_id  TEXT NOT NULL,
    slot_date       DATE NOT NULL,
    slot_time       TIME NOT NULL,
    is_available    BOOLEAN,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT uq_slots_source_slot UNIQUE (source_id, source_slot_id)
);

CREATE TABLE IF NOT EXISTS core.appointments (
    appointment_id         TEXT PRIMARY KEY,        -- 'C-0000138' / 'K-5642903'
    source_id              SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    source_appointment_id  TEXT NOT NULL,
    patient_id             TEXT NOT NULL REFERENCES core.patients(patient_id),
    slot_id                TEXT REFERENCES core.slots(slot_id),
    neighbourhood_id       INT  REFERENCES core.neighbourhoods(neighbourhood_id),
    scheduled_at           TIMESTAMPTZ NOT NULL,
    appointment_date       DATE NOT NULL,
    appointment_time       TIME,                    -- NULL for Kaggle (time not recorded)
    lead_days              INT NOT NULL CHECK (lead_days >= 0),
    age_at_appointment     SMALLINT CHECK (age_at_appointment BETWEEN 0 AND 110),
    sms_received           BOOLEAN,
    status                 TEXT NOT NULL CHECK (status IN ('scheduled','attended','no_show','cancelled','unknown')),
    check_in_time          TIME,
    start_time             TIME,
    end_time               TIME,
    duration_min           NUMERIC(6,1) CONSTRAINT ck_appointments_duration_nonnegative CHECK (duration_min IS NULL OR duration_min >= 0),
    wait_min               NUMERIC(6,1) CONSTRAINT ck_appointments_wait_nonnegative CHECK (wait_min IS NULL OR wait_min >= 0),
    last_event_id          TEXT NOT NULL,
    last_event_at          TIMESTAMPTZ NOT NULL,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_id, source_appointment_id)
);
CREATE INDEX IF NOT EXISTS ix_appt_date    ON core.appointments (source_id, appointment_date);
CREATE INDEX IF NOT EXISTS ix_appt_patient ON core.appointments (patient_id);
CREATE INDEX IF NOT EXISTS ix_appt_slot    ON core.appointments (slot_id);

CREATE TABLE IF NOT EXISTS core.appointment_status_history (
    event_id        TEXT PRIMARY KEY,
    appointment_id  TEXT NOT NULL REFERENCES core.appointments(appointment_id),
    status          TEXT NOT NULL CONSTRAINT ck_history_status CHECK (status IN ('scheduled','attended','no_show','cancelled','unknown')),
    event_time      TIMESTAMPTZ NOT NULL,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_hist_appt ON core.appointment_status_history (appointment_id, event_time);

-- Idempotent constraint upgrades for databases created by an earlier version
-- of this schema. Named constraints above are created automatically on a
-- fresh database; these guards add them when the tables already existed.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_slots_source_slot'
                   AND conrelid = 'core.slots'::regclass) THEN
        ALTER TABLE core.slots
            ADD CONSTRAINT uq_slots_source_slot UNIQUE (source_id, source_slot_id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ck_appointments_duration_nonnegative'
                   AND conrelid = 'core.appointments'::regclass) THEN
        ALTER TABLE core.appointments
            ADD CONSTRAINT ck_appointments_duration_nonnegative
            CHECK (duration_min IS NULL OR duration_min >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ck_appointments_wait_nonnegative'
                   AND conrelid = 'core.appointments'::regclass) THEN
        ALTER TABLE core.appointments
            ADD CONSTRAINT ck_appointments_wait_nonnegative
            CHECK (wait_min IS NULL OR wait_min >= 0);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ck_history_status'
                   AND conrelid = 'core.appointment_status_history'::regclass) THEN
        ALTER TABLE core.appointment_status_history
            ADD CONSTRAINT ck_history_status
            CHECK (status IN ('scheduled','attended','no_show','cancelled','unknown'));
    END IF;
END $$;

-- ---------------------------------------------------------------------
-- MART layer: incremental aggregate table (refreshed by the pipeline)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.daily_kpis (
    source_id                SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    day                      DATE NOT NULL,
    total_appointments       INT NOT NULL,
    attended                 INT NOT NULL,
    no_show                  INT NOT NULL,
    cancelled                INT NOT NULL,
    other_status             INT NOT NULL,
    no_show_rate             NUMERIC(6,4),
    rolling_7d_no_show_rate  NUMERIC(6,4),
    rolling_7d_appointments  INT,
    refreshed_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, day)
);

-- ---------------------------------------------------------------------
-- OPS layer: stream state, job tracking, lineage, data quality
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ops.ingestion_state (
    channel      TEXT PRIMARY KEY,
    next_offset  BIGINT NOT NULL DEFAULT 0,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id       UUID PRIMARY KEY,
    flow_name    TEXT NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    status       TEXT NOT NULL DEFAULT 'running',
    details      JSONB
);

CREATE TABLE IF NOT EXISTS ops.task_runs (
    task_run_id  BIGSERIAL PRIMARY KEY,
    run_id       UUID NOT NULL REFERENCES ops.pipeline_runs(run_id),
    task_name    TEXT NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    status       TEXT NOT NULL DEFAULT 'running',
    rows_in      BIGINT,
    rows_out     BIGINT,
    error        TEXT
);

CREATE TABLE IF NOT EXISTS ops.lineage (
    lineage_id      BIGSERIAL PRIMARY KEY,
    run_id          UUID NOT NULL REFERENCES ops.pipeline_runs(run_id),
    task_name       TEXT NOT NULL,
    input_dataset   TEXT NOT NULL,
    output_dataset  TEXT NOT NULL,
    column_mapping  JSONB,            -- {"output_column": "input expression"}
    transformation  TEXT,
    rows_written    BIGINT,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.dq_results (
    dq_id         BIGSERIAL PRIMARY KEY,
    run_id        UUID REFERENCES ops.pipeline_runs(run_id),
    channel       TEXT NOT NULL,
    check_name    TEXT NOT NULL,
    column_name   TEXT,
    severity      TEXT NOT NULL CHECK (severity IN ('error','warning')),
    failed_rows   INT NOT NULL,
    checked_rows  INT NOT NULL,
    sample        JSONB,
    checked_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.quarantine (
    event_id        TEXT PRIMARY KEY REFERENCES raw.events(event_id),
    channel         TEXT NOT NULL,
    run_id          UUID,
    reasons         JSONB NOT NULL,
    quarantined_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

```

## A.20 - sql/10_upsert_clinic.sql

```sql
-- =====================================================================
-- Stage 3: idempotent merge of a validated CLINIC batch into the core model.
-- Input : temp table stg_clinic (one row per validated event, already typed
--         as text by Python).  Running the same batch twice changes nothing.
-- =====================================================================

-- 1) Dimension: insurers (foreign-key normalisation of a free-text column)
INSERT INTO core.insurers (name)
SELECT DISTINCT insurance FROM stg_clinic WHERE insurance IS NOT NULL
ON CONFLICT (name) DO NOTHING;

-- 2) Dimension: patients (latest snapshot per patient wins)
INSERT INTO core.patients AS p (patient_id, source_id, source_patient_id, sex, birth_date, insurer_id)
SELECT DISTINCT ON (s.source_patient_id)
       'C-' || s.source_patient_id, 1, s.source_patient_id, s.sex, s.birth_date::date, i.insurer_id
FROM   stg_clinic s
LEFT JOIN core.insurers i ON i.name = s.insurance
ORDER BY s.source_patient_id, s.event_time::timestamptz DESC
ON CONFLICT (patient_id) DO UPDATE
   SET sex = EXCLUDED.sex, birth_date = EXCLUDED.birth_date, insurer_id = EXCLUDED.insurer_id,
       updated_at = now()
 WHERE (p.sex, p.birth_date, p.insurer_id)
       IS DISTINCT FROM (EXCLUDED.sex, EXCLUDED.birth_date, EXCLUDED.insurer_id);

-- 3) Dimension: slots
INSERT INTO core.slots AS sl (slot_id, source_id, source_slot_id, slot_date, slot_time, is_available)
SELECT DISTINCT ON (s.source_slot_id)
       'C-' || s.source_slot_id, 1, s.source_slot_id, s.appointment_date::date,
       s.appointment_time::time, s.is_available::boolean
FROM   stg_clinic s
ORDER BY s.source_slot_id, s.event_time::timestamptz DESC
ON CONFLICT (slot_id) DO UPDATE
   SET is_available = EXCLUDED.is_available, updated_at = now()
 WHERE sl.is_available IS DISTINCT FROM EXCLUDED.is_available;

-- 4) Fact: appointments - newest event per appointment, and only if it is
--    newer than what is already stored (protects against late / replayed events)
INSERT INTO core.appointments AS a (
       appointment_id, source_id, source_appointment_id, patient_id, slot_id,
       scheduled_at, appointment_date, appointment_time, lead_days, age_at_appointment,
       status, check_in_time, start_time, end_time, duration_min, wait_min,
       last_event_id, last_event_at)
SELECT DISTINCT ON (s.source_appointment_id)
       'C-' || s.source_appointment_id, 1, s.source_appointment_id,
       'C-' || s.source_patient_id, 'C-' || s.source_slot_id,
       s.scheduled_at::timestamptz, s.appointment_date::date, s.appointment_time::time,
       s.lead_days::int, s.age::smallint,
       s.status, s.check_in_time::time, s.start_time::time, s.end_time::time,
       s.duration_min::numeric, s.wait_min::numeric,
       s.event_id, s.event_time::timestamptz
FROM   stg_clinic s
ORDER BY s.source_appointment_id, s.event_time::timestamptz DESC,
         (s.event_type = 'appointment_outcome') DESC
ON CONFLICT (appointment_id) DO UPDATE
   SET status = EXCLUDED.status, check_in_time = EXCLUDED.check_in_time,
       start_time = EXCLUDED.start_time, end_time = EXCLUDED.end_time,
       duration_min = EXCLUDED.duration_min, wait_min = EXCLUDED.wait_min,
       slot_id = EXCLUDED.slot_id, appointment_date = EXCLUDED.appointment_date,
       appointment_time = EXCLUDED.appointment_time,
       last_event_id = EXCLUDED.last_event_id, last_event_at = EXCLUDED.last_event_at,
       updated_at = now()
 WHERE EXCLUDED.last_event_at >= a.last_event_at
   AND EXCLUDED.last_event_id <> a.last_event_id;

-- 5) Status history (append-only, idempotent on event_id)
INSERT INTO core.appointment_status_history (event_id, appointment_id, status, event_time)
SELECT s.event_id, 'C-' || s.source_appointment_id, s.status, s.event_time::timestamptz
FROM   stg_clinic s
ON CONFLICT (event_id) DO NOTHING;

```

## A.21 - sql/11_upsert_kaggle.sql

```sql
-- =====================================================================
-- Stage 3: idempotent merge of a validated KAGGLE batch into the core model.
-- Input : temp table stg_kaggle (one row per validated event).
-- =====================================================================

-- 1) Dimension: neighbourhoods (free text -> surrogate key)
INSERT INTO core.neighbourhoods (name)
SELECT DISTINCT neighbourhood FROM stg_kaggle
ON CONFLICT (name) DO NOTHING;

-- 2) Dimension: patients (latest snapshot of conditions wins)
INSERT INTO core.patients AS p (patient_id, source_id, source_patient_id, sex, scholarship,
                                hypertension, diabetes, alcoholism, handicap_level)
SELECT DISTINCT ON (s.source_patient_id)
       'K-' || s.source_patient_id, 2, s.source_patient_id, s.sex, s.scholarship::boolean,
       s.hypertension::boolean, s.diabetes::boolean, s.alcoholism::boolean, s.handicap_level::smallint
FROM   stg_kaggle s
ORDER BY s.source_patient_id, s.event_time::timestamptz DESC
ON CONFLICT (patient_id) DO UPDATE
   SET sex = EXCLUDED.sex, scholarship = EXCLUDED.scholarship,
       hypertension = EXCLUDED.hypertension, diabetes = EXCLUDED.diabetes,
       alcoholism = EXCLUDED.alcoholism, handicap_level = EXCLUDED.handicap_level,
       updated_at = now()
 WHERE (p.sex, p.scholarship, p.hypertension, p.diabetes, p.alcoholism, p.handicap_level)
       IS DISTINCT FROM
       (EXCLUDED.sex, EXCLUDED.scholarship, EXCLUDED.hypertension, EXCLUDED.diabetes,
        EXCLUDED.alcoholism, EXCLUDED.handicap_level);

-- 3) Fact: appointments (newest event wins, never overwritten by an older one)
INSERT INTO core.appointments AS a (
       appointment_id, source_id, source_appointment_id, patient_id, neighbourhood_id,
       scheduled_at, appointment_date, lead_days, age_at_appointment, sms_received,
       status, last_event_id, last_event_at)
SELECT DISTINCT ON (s.source_appointment_id)
       'K-' || s.source_appointment_id, 2, s.source_appointment_id,
       'K-' || s.source_patient_id, n.neighbourhood_id,
       s.scheduled_at::timestamptz, s.appointment_date::date, s.lead_days::int,
       s.age::smallint, s.sms_received::boolean,
       s.status, s.event_id, s.event_time::timestamptz
FROM   stg_kaggle s
JOIN   core.neighbourhoods n ON n.name = s.neighbourhood
ORDER BY s.source_appointment_id, s.event_time::timestamptz DESC,
         (s.event_type = 'appointment_outcome') DESC
ON CONFLICT (appointment_id) DO UPDATE
   SET status = EXCLUDED.status, sms_received = EXCLUDED.sms_received,
       neighbourhood_id = EXCLUDED.neighbourhood_id,
       last_event_id = EXCLUDED.last_event_id, last_event_at = EXCLUDED.last_event_at,
       updated_at = now()
 WHERE EXCLUDED.last_event_at >= a.last_event_at
   AND EXCLUDED.last_event_id <> a.last_event_id;

-- 4) Status history
INSERT INTO core.appointment_status_history (event_id, appointment_id, status, event_time)
SELECT s.event_id, 'K-' || s.source_appointment_id, s.status, s.event_time::timestamptz
FROM   stg_kaggle s
ON CONFLICT (event_id) DO NOTHING;

```

## A.22 - sql/20_marts.sql

```sql
-- =====================================================================
-- Stage 4 (serving): analytical views used by the dashboard.
-- Views are always up to date because they read the core tables directly.
-- =====================================================================

-- One enriched, harmonised row per appointment (joins every dimension)
CREATE OR REPLACE VIEW mart.v_appointments AS
SELECT a.appointment_id,
       ds.code                              AS source,
       ds.is_synthetic,
       a.appointment_date,
       EXTRACT(ISODOW FROM a.appointment_date)::int AS weekday_num,
       TRIM(TO_CHAR(a.appointment_date, 'Day'))      AS weekday,
       DATE_TRUNC('month', a.appointment_date)::date AS month,
       EXTRACT(HOUR FROM a.appointment_time)::int    AS appointment_hour,
       a.scheduled_at,
       a.lead_days,
       CASE WHEN a.lead_days = 0  THEN '0 (same day)'
            WHEN a.lead_days <= 7  THEN '1-7'
            WHEN a.lead_days <= 14 THEN '8-14'
            WHEN a.lead_days <= 30 THEN '15-30'
            ELSE '31+' END                  AS lead_bucket,
       p.sex,
       a.age_at_appointment                 AS age,
       CASE WHEN a.age_at_appointment < 18 THEN '0-17'
            WHEN a.age_at_appointment < 35 THEN '18-34'
            WHEN a.age_at_appointment < 50 THEN '35-49'
            WHEN a.age_at_appointment < 65 THEN '50-64'
            ELSE '65+' END                  AS age_group,
       a.status,
       (a.status = 'no_show')               AS is_no_show,
       (a.status = 'cancelled')             AS is_cancelled,
       (a.status IN ('attended','no_show')) AS is_decided,
       a.sms_received,
       a.wait_min,
       a.duration_min,
       n.name                               AS neighbourhood,
       i.name                               AS insurer,
       p.hypertension, p.diabetes, p.alcoholism, p.scholarship
FROM   core.appointments a
JOIN   core.data_sources ds ON ds.source_id = a.source_id
JOIN   core.patients p      ON p.patient_id = a.patient_id
LEFT JOIN core.neighbourhoods n ON n.neighbourhood_id = a.neighbourhood_id
LEFT JOIN core.insurers i       ON i.insurer_id = p.insurer_id;

-- Patients with a history of no-shows (window function over each patient's timeline)
CREATE OR REPLACE VIEW mart.v_patient_history AS
SELECT appointment_id, patient_id, appointment_date, status,
       COUNT(*) FILTER (WHERE status = 'no_show')
            OVER w_prev                    AS previous_no_shows,
       COUNT(*) OVER w_prev                AS previous_appointments,
       ROW_NUMBER() OVER (PARTITION BY patient_id ORDER BY appointment_date, appointment_id)
                                           AS visit_number
FROM   core.appointments
WINDOW w_prev AS (PARTITION BY patient_id ORDER BY appointment_date, appointment_id
                  ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING);

```

## A.23 - sql/21_refresh_daily_kpis.sql

```sql
-- =====================================================================
-- Stage 3/4: incremental rolling-window refresh of mart.daily_kpis.
-- Only the days touched by the current batch are recomputed:
--   * the affected days themselves (their counts changed), and
--   * the 6 following days (their 7-day rolling window contains an affected day).
-- Parameters: %(source_id)s, %(from_day)s, %(to_day)s
-- =====================================================================
WITH daily AS (
    SELECT source_id,
           appointment_date AS day,
           COUNT(*)                                      AS total_appointments,
           COUNT(*) FILTER (WHERE status = 'attended')   AS attended,
           COUNT(*) FILTER (WHERE status = 'no_show')    AS no_show,
           COUNT(*) FILTER (WHERE status = 'cancelled')  AS cancelled,
           COUNT(*) FILTER (WHERE status IN ('scheduled','unknown')) AS other_status
    FROM   core.appointments
    WHERE  source_id = %(source_id)s
      AND  appointment_date BETWEEN %(from_day)s::date - 6 AND %(to_day)s::date + 6
    GROUP  BY source_id, appointment_date
),
windowed AS (
    SELECT d.*,
           ROUND(no_show::numeric / NULLIF(attended + no_show, 0), 4) AS no_show_rate,
           ROUND(SUM(no_show) OVER w::numeric
                 / NULLIF(SUM(attended + no_show) OVER w, 0), 4)      AS rolling_7d_no_show_rate,
           SUM(total_appointments) OVER w                             AS rolling_7d_appointments
    FROM   daily d
    WINDOW w AS (PARTITION BY source_id ORDER BY day
                 RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW)
)
INSERT INTO mart.daily_kpis AS k (source_id, day, total_appointments, attended, no_show, cancelled,
                                  other_status, no_show_rate, rolling_7d_no_show_rate,
                                  rolling_7d_appointments, refreshed_at)
SELECT source_id, day, total_appointments, attended, no_show, cancelled, other_status,
       no_show_rate, rolling_7d_no_show_rate, rolling_7d_appointments, now()
FROM   windowed
WHERE  day BETWEEN %(from_day)s::date AND %(to_day)s::date + 6
ON CONFLICT (source_id, day) DO UPDATE
   SET total_appointments = EXCLUDED.total_appointments, attended = EXCLUDED.attended,
       no_show = EXCLUDED.no_show, cancelled = EXCLUDED.cancelled,
       other_status = EXCLUDED.other_status, no_show_rate = EXCLUDED.no_show_rate,
       rolling_7d_no_show_rate = EXCLUDED.rolling_7d_no_show_rate,
       rolling_7d_appointments = EXCLUDED.rolling_7d_appointments,
       refreshed_at = now();

```

## A.24 - sql/check_step2.sql

```sql
-- =====================================================================
-- Step 2 verification script (evidence for the report / live demo)
-- Run:  docker compose exec -T postgres psql -U hospital hospital < sql/check_step2.sql
-- =====================================================================

\echo '--- 1) Tables of the relational model (schema core) ---'
SELECT table_name
FROM   information_schema.tables
WHERE  table_schema = 'core' AND table_type = 'BASE TABLE'
ORDER  BY table_name;

\echo '--- 2) Foreign keys: which column points to which table ---'
SELECT tc.table_schema || '.' || tc.table_name AS child_table,
       kcu.column_name AS fk_column,
       ccu.table_schema || '.' || ccu.table_name AS parent_table,
       ccu.column_name AS parent_column
FROM   information_schema.table_constraints tc
JOIN   information_schema.key_column_usage kcu
       ON kcu.constraint_name = tc.constraint_name AND kcu.table_schema = tc.table_schema
JOIN   information_schema.constraint_column_usage ccu
       ON ccu.constraint_name = tc.constraint_name AND ccu.constraint_schema = tc.table_schema
WHERE  tc.constraint_type = 'FOREIGN KEY' AND tc.table_schema IN ('core', 'mart')
ORDER  BY child_table, fk_column;

\echo '--- 3) Test: a valid patient + appointment is accepted ---'
BEGIN;
INSERT INTO core.patients (patient_id, source_id, source_patient_id, sex)
VALUES ('TEST-1', 2, 'TEST-1', 'F');
INSERT INTO core.appointments (appointment_id, source_id, source_appointment_id, patient_id,
                               scheduled_at, appointment_date, lead_days, status,
                               last_event_id, last_event_at)
VALUES ('TEST-A1', 2, 'TEST-A1', 'TEST-1', now(), current_date, 0, 'scheduled', 'test', now());
SELECT a.appointment_id, p.patient_id, d.code AS source
FROM   core.appointments a
JOIN   core.patients p      ON p.patient_id = a.patient_id
JOIN   core.data_sources d  ON d.source_id = a.source_id
WHERE  a.appointment_id = 'TEST-A1';
ROLLBACK;

\echo '--- 4) Test: an appointment for a patient that does NOT exist must be rejected ---'
\set ON_ERROR_STOP off
INSERT INTO core.appointments (appointment_id, source_id, source_appointment_id, patient_id,
                               scheduled_at, appointment_date, lead_days, status,
                               last_event_id, last_event_at)
VALUES ('TEST-A2', 2, 'TEST-A2', 'NO-SUCH-PATIENT', now(), current_date, 0, 'scheduled', 'test', now());

\echo '--- 5) Test: a CHECK constraint rejects an invalid value (sex = X) ---'
INSERT INTO core.patients (patient_id, source_id, source_patient_id, sex)
VALUES ('TEST-2', 2, 'TEST-2', 'X');

```

## A.25 - tests/test_producer.py

```python
"""Unit and integration tests for Stage 1 (producer/server.py).

What is tested
--------------
* Event generation  - two events per appointment, ids, nested JSON, no PII,
                      Kaggle outcome time, chronological ordering.
* Replay clock      - INITIAL_BACKLOG, EMIT_RATE_PER_SEC, cap at the total,
                      persistence of the clock across restarts.
* WebSocket protocol- a real server on a free local port: normal batch, resume
                      from an offset, RATE_LIMIT, UNKNOWN_CHANNEL, BAD_REQUEST,
                      too many connections, /health and /stats.
* Real datasets     - exact event counts and no personal names in 444k events
                      (skipped automatically if data/ is missing).

Run:  pip install pytest pandas websockets  &&  pytest -q tests/test_producer.py
"""

import asyncio
import json
import sys
import time
import urllib.request
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "producer"))

import server  # noqa: E402
from websockets.asyncio.client import connect  # noqa: E402
from websockets.asyncio.server import serve  # noqa: E402
from websockets.exceptions import ConnectionClosed  # noqa: E402


# --------------------------------------------------------------------------- fixtures
@pytest.fixture
def clinic_dir(tmp_path):
    """A tiny clinic dataset with the same columns as the real files."""
    (tmp_path / "appointments.csv").write_text(
        "appointment_id,slot_id,scheduling_date,appointment_date,appointment_time,scheduling_interval,"
        "status,check_in_time,appointment_duration,start_time,end_time,waiting_time,patient_id,sex,age,age_group\n"
        "0000002,0000002,2015-01-01,2015-01-03,09:00:00,2,attended,08:55:00,10.0,09:01:00,09:11:00,6.0,00001,Female,30,30-34\n"
        "0000001,0000001,2015-01-01,2015-01-02,08:00:00,1,did not attend,,,,,,00002,Male,40,40-44\n"
        "0000003,0000003,2015-01-02,2015-01-10,10:00:00,8,scheduled,,,,,,00001,Female,30,30-34\n")
    (tmp_path / "slots.csv").write_text(
        "slot_id,appointment_date,appointment_time,is_available\n"
        "0000001,2015-01-02,08:00:00,False\n0000002,2015-01-03,09:00:00,False\n0000003,2015-01-10,10:00:00,False\n")
    (tmp_path / "patients.csv").write_text(
        "patient_id,name,sex,dob,insurance\n"
        "00001,Jane Example,Female,1984-05-01,Insurer A\n00002,John Example,Male,1974-03-02,Insurer B\n")
    return tmp_path


@pytest.fixture
def kaggle_csv(tmp_path):
    p = tmp_path / "kaggle.csv"
    p.write_text(
        "PatientId,AppointmentID,Gender,ScheduledDay,AppointmentDay,Age,Neighbourhood,Scholarship,"
        "Hipertension,Diabetes,Alcoholism,Handcap,SMS_received,No-show\n"
        "29872499824296,5642903,F,2016-04-29T18:38:08Z,2016-04-29T00:00:00Z,62,JARDIM DA PENHA,0,1,0,0,0,0,No\n"
        "558997776694438,5642503,M,2016-04-27T16:08:27Z,2016-05-02T00:00:00Z,56,JARDIM DA PENHA,0,0,0,0,0,1,Yes\n")
    return p


@pytest.fixture
def channels(clinic_dir, kaggle_csv, monkeypatch):
    """Load the tiny datasets into the server and open the replay clock fully."""
    monkeypatch.setattr(server, "CHANNELS", {
        "clinic": server.sort_events(server.build_clinic_events(clinic_dir)),
        "kaggle": server.sort_events(server.build_kaggle_events(kaggle_csv)),
    })
    monkeypatch.setattr(server, "CLOCK_START", time.time())
    monkeypatch.setattr(server, "INITIAL_BACKLOG", 1_000)
    monkeypatch.setattr(server, "SEND_RATE_PER_SEC", 0)      # no throttling in tests
    monkeypatch.setattr(server, "ACTIVE", 0)
    return server.CHANNELS


# --------------------------------------------------------------------------- event generation
def test_two_events_per_appointment_except_still_scheduled(clinic_dir):
    events = server.build_clinic_events(clinic_dir)
    ids = sorted(e["event_id"] for e in events)
    assert ids == ["clinic-0000001-booked", "clinic-0000001-outcome",
                   "clinic-0000002-booked", "clinic-0000002-outcome",
                   "clinic-0000003-booked"]          # 0000003 is still 'scheduled': no outcome yet


def test_clinic_join_and_nested_structure(clinic_dir):
    ev = {e["event_id"]: e for e in server.build_clinic_events(clinic_dir)}
    out = ev["clinic-0000002-outcome"]["appointment"]
    assert out["slot"] == {"slot_id": "0000002", "appointment_date": "2015-01-03",
                           "appointment_time": "09:00:00", "is_available": "False"}
    assert out["patient"]["dob"] == "1984-05-01" and out["patient"]["insurance"] == "Insurer A"
    assert out["status"] == "attended" and out["visit"]["check_in_time"] == "08:55:00"
    booked = ev["clinic-0000002-booked"]["appointment"]
    assert booked["status"] == "scheduled" and booked["visit"] is None
    assert ev["clinic-0000002-booked"]["event_time"] == "2015-01-01T00:00:00Z"
    assert ev["clinic-0000002-outcome"]["event_time"] == "2015-01-03T09:00:00Z"


def test_missing_values_become_json_null(clinic_dir):
    ev = {e["event_id"]: e for e in server.build_clinic_events(clinic_dir)}
    visit = ev["clinic-0000001-outcome"]["appointment"]["visit"]
    assert visit["check_in_time"] is None and visit["waiting_time"] is None
    json.dumps(ev["clinic-0000001-outcome"], allow_nan=False)   # valid JSON, no NaN


def test_personal_names_are_never_emitted(clinic_dir):
    for e in server.build_clinic_events(clinic_dir):
        assert "name" not in e["appointment"]["patient"]
        assert "Example" not in json.dumps(e)


def test_kaggle_events(kaggle_csv):
    ev = {e["event_id"]: e for e in server.build_kaggle_events(kaggle_csv)}
    assert len(ev) == 4
    out = ev["kaggle-5642503-outcome"]
    assert out["event_time"] == "2016-05-02T23:59:59Z"            # end of the appointment day
    assert out["outcome"] == {"no_show": "Yes"}
    assert out["patient"]["conditions"]["hipertension"] == "0"
    assert ev["kaggle-5642503-booked"]["outcome"] is None
    assert ev["kaggle-5642503-booked"]["event_time"] == "2016-04-27T16:08:27Z"


def test_events_are_sorted_chronologically(clinic_dir, kaggle_csv):
    for events in (server.sort_events(server.build_clinic_events(clinic_dir)),
                   server.sort_events(server.build_kaggle_events(kaggle_csv))):
        times = [e["event_time"] for e in events]
        assert times == sorted(times)
    clinic = server.sort_events(server.build_clinic_events(clinic_dir))
    assert [e["event_id"] for e in clinic][:2] == ["clinic-0000001-booked", "clinic-0000002-booked"]


def test_same_timestamp_booked_comes_before_outcome():
    a = {"event_id": "x-1-outcome", "event_type": "appointment_outcome", "event_time": "2016-01-01T00:00:00Z"}
    b = {"event_id": "x-1-booked", "event_type": "appointment_booked", "event_time": "2016-01-01T00:00:00Z"}
    assert [e["event_id"] for e in server.sort_events([a, b])] == ["x-1-booked", "x-1-outcome"]


def test_ordering_is_deterministic(clinic_dir):
    first = [e["event_id"] for e in server.sort_events(server.build_clinic_events(clinic_dir))]
    second = [e["event_id"] for e in server.sort_events(server.build_clinic_events(clinic_dir))]
    assert first == second            # same offsets after every restart


# --------------------------------------------------------------------------- replay clock
def test_available_grows_with_time_and_is_capped(monkeypatch):
    monkeypatch.setattr(server, "CHANNELS", {"c": list(range(100))})
    monkeypatch.setattr(server, "INITIAL_BACKLOG", 10)
    monkeypatch.setattr(server, "EMIT_RATE_PER_SEC", 2)
    monkeypatch.setattr(server, "CLOCK_START", time.time() - 5)      # 5 s ago
    assert server.available("c") in (20, 21)                          # 10 + 5 s * 2/s
    monkeypatch.setattr(server, "CLOCK_START", time.time() - 10_000)
    assert server.available("c") == 100                               # never more than the total


def test_clock_start_survives_restart(tmp_path, monkeypatch):
    monkeypatch.setattr(server, "STATE_DIR", tmp_path / "state")
    first = server.load_clock_start()
    time.sleep(0.01)
    assert server.load_clock_start() == first                         # read back, not reset
    assert json.loads((tmp_path / "state" / "clock.json").read_text())["started_at"] == first


# --------------------------------------------------------------------------- WebSocket protocol
async def _with_server(coro):
    async with serve(server.handler, "127.0.0.1", 0, process_request=server.health) as srv:
        port = srv.sockets[0].getsockname()[1]
        return await coro(port)


async def _collect(port, path):
    msgs = []
    async with connect(f"ws://127.0.0.1:{port}{path}") as ws:
        try:
            async for raw in ws:
                msgs.append(json.loads(raw))
        except ConnectionClosed:
            pass
    return msgs


def test_stream_batch_and_end_message(channels):
    msgs = asyncio.run(_with_server(lambda port: _collect(port, "/clinic?from=0&limit=3")))
    assert [m["type"] for m in msgs] == ["event", "event", "event", "end"]
    assert [m["offset"] for m in msgs[:3]] == [0, 1, 2]
    assert msgs[-1] == {"type": "end", "channel": "clinic", "next_offset": 3, "available": 5, "total": 5}


def test_resume_from_offset(channels):
    msgs = asyncio.run(_with_server(lambda port: _collect(port, "/clinic?from=3&limit=100")))
    events = [m for m in msgs if m["type"] == "event"]
    assert [m["offset"] for m in events] == [3, 4]
    assert msgs[-1]["next_offset"] == 5


def test_offset_beyond_available_returns_no_events(channels, monkeypatch):
    monkeypatch.setattr(server, "INITIAL_BACKLOG", 2)
    monkeypatch.setattr(server, "EMIT_RATE_PER_SEC", 0)
    msgs = asyncio.run(_with_server(lambda port: _collect(port, "/clinic?from=4&limit=10")))
    assert msgs == [{"type": "end", "channel": "clinic", "next_offset": 4, "available": 2, "total": 5}]


@pytest.mark.parametrize("path, code", [
    ("/clinic?from=0&limit=999999", "RATE_LIMIT"),
    ("/unknown?from=0&limit=1", "UNKNOWN_CHANNEL"),
    ("/clinic?from=abc&limit=1", "BAD_REQUEST"),
    ("/clinic?from=-1&limit=1", "BAD_REQUEST"),
    ("/clinic?from=0&limit=0", "BAD_REQUEST"),
])
def test_error_responses(channels, path, code):
    async def run(port):
        async with connect(f"ws://127.0.0.1:{port}{path}") as ws:
            msg = json.loads(await ws.recv())
            with pytest.raises(ConnectionClosed):
                await ws.recv()
            return msg, ws.close_code
    msg, close_code = asyncio.run(_with_server(run))
    assert msg["type"] == "error" and msg["code"] == code
    assert close_code == 1008                                          # policy violation


def test_too_many_connections_is_rejected(channels, monkeypatch):
    monkeypatch.setattr(server, "MAX_CONNECTIONS", 1)
    monkeypatch.setattr(server, "ACTIVE", 1)                           # one connection already busy
    msgs = asyncio.run(_with_server(lambda port: _collect(port, "/clinic?from=0&limit=1")))
    assert msgs[0]["code"] == "RATE_LIMIT" and "connections" in msgs[0]["message"]


def test_health_and_stats_endpoints(channels):
    def get(port, path):
        with urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=5) as r:
            return r.status, r.read().decode()

    async def run(port):
        loop = asyncio.get_running_loop()
        return (await loop.run_in_executor(None, get, port, "/health"),
                await loop.run_in_executor(None, get, port, "/stats"))
    (h_status, h_body), (s_status, s_body) = asyncio.run(_with_server(run))
    assert h_status == 200 and h_body.strip() == "ok"
    assert s_status == 200 and json.loads(s_body) == {"clinic": {"total": 5, "available": 5},
                                                      "kaggle": {"total": 4, "available": 4}}


# --------------------------------------------------------------------------- real datasets
DATA = ROOT / "data"


@pytest.mark.skipif(not (DATA / "clinic" / "appointments.csv").exists(), reason="datasets not present")
def test_real_datasets_event_counts_and_privacy():
    clinic = server.sort_events(server.build_clinic_events(DATA / "clinic"))
    kaggle = server.sort_events(server.build_kaggle_events(DATA / "kaggle" / "KaggleV2-May-2016.csv"))
    # 111,488 bookings + 111,347 outcomes (141 appointments are still 'scheduled')
    assert len(clinic) == 222_835
    # 110,527 bookings + 110,527 outcomes
    assert len(kaggle) == 221_054
    assert len({e["event_id"] for e in clinic}) == len(clinic)
    assert len({e["event_id"] for e in kaggle}) == len(kaggle)
    assert all("name" not in e["appointment"]["patient"] for e in clinic)
    for events in (clinic, kaggle):
        times = [e["event_time"] for e in events]
        assert times == sorted(times)

```

## A.26 - tests/test_transform.py

```python
"""Unit tests for flattening, cleaning and Pandera validation (no database needed).

Run:  pip install pytest pandas pandera  &&  pytest -q tests/
"""

import copy
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline"))

from pipeline.transform import flatten, prepare_clinic, prepare_kaggle, validate  # noqa: E402

KAGGLE_OK = {
    "event_id": "kaggle-5642903-outcome", "event_type": "appointment_outcome",
    "event_time": "2016-04-29T23:59:59Z", "source": "kaggle",
    "appointment": {"appointment_id": "5642903", "scheduled_day": "2016-04-29T18:38:08Z",
                    "appointment_day": "2016-04-29T00:00:00Z", "sms_received": "0"},
    "patient": {"patient_id": "29872499824296", "gender": "F", "age": "62", "scholarship": "0",
                "conditions": {"hipertension": "1", "diabetes": "0", "alcoholism": "0", "handcap": "0"}},
    "location": {"neighbourhood": "JARDIM DA PENHA"},
    "outcome": {"no_show": "No"},
}

CLINIC_OK = {
    "event_id": "clinic-0000021-outcome", "event_type": "appointment_outcome",
    "event_time": "2015-01-01T13:45:00Z", "source": "clinic",
    "appointment": {
        "appointment_id": "0000021", "scheduling_date": "2014-12-17", "scheduling_interval": "15",
        "slot": {"slot_id": "0000024", "appointment_date": "2015-01-01", "appointment_time": "13:45:00",
                 "is_available": "False"},
        "patient": {"patient_id": "06472", "sex": "Male", "dob": "1937-06-01", "insurance": "CurativeWhale",
                    "age": "77", "age_group": "75-79"},
        "status": "attended",
        "visit": {"check_in_time": "13:36:45", "start_time": "13:37:57", "end_time": "13:43:09",
                  "appointment_duration": "5.2", "waiting_time": "1.2"},
    },
}


def _kaggle(**patch):
    ev = copy.deepcopy(KAGGLE_OK)
    for path, value in patch.items():
        node = ev
        keys = path.split("__")
        for k in keys[:-1]:
            node = node[k]
        node[keys[-1]] = value
    return ev


def run(channel, events):
    prep = prepare_kaggle if channel == "kaggle" else prepare_clinic
    return validate(channel, prep(flatten(events)))


def test_flatten_nested_json():
    flat = flatten([KAGGLE_OK])
    assert "patient.conditions.hipertension" in flat.columns
    assert "location.neighbourhood" in flat.columns


def test_valid_rows_pass():
    valid, reasons, _ = run("kaggle", [KAGGLE_OK])
    assert len(valid) == 1 and reasons == {}
    valid, reasons, _ = run("clinic", [CLINIC_OK])
    assert len(valid) == 1 and reasons == {}


def test_kaggle_inverted_no_show_semantics():
    df = prepare_kaggle(flatten([_kaggle(outcome__no_show="Yes"), KAGGLE_OK]))
    assert df["status"].tolist() == ["no_show", "attended"]


def test_negative_age_is_quarantined():
    bad = _kaggle(event_id="kaggle-1-outcome", patient__age="-1")
    valid, reasons, _ = run("kaggle", [KAGGLE_OK, bad])
    assert len(valid) == 1
    assert any("age" in r for r in reasons["kaggle-1-outcome"])


def test_scientific_notation_patient_id_is_quarantined():
    bad = _kaggle(event_id="kaggle-2-outcome", patient__patient_id="14172416655E-5")
    valid, reasons, _ = run("kaggle", [KAGGLE_OK, bad])
    assert "kaggle-2-outcome" in reasons and len(valid) == 1


def test_appointment_before_booking_is_quarantined():
    bad = _kaggle(event_id="kaggle-3-outcome", appointment__appointment_day="2016-04-28T00:00:00Z")
    valid, reasons, _ = run("kaggle", [KAGGLE_OK, bad])
    assert any("lead_days" in r for r in reasons["kaggle-3-outcome"])


def test_clinic_attended_without_check_in_is_quarantined():
    bad = copy.deepcopy(CLINIC_OK)
    bad["event_id"] = "clinic-0000022-outcome"
    bad["appointment"]["visit"]["check_in_time"] = None
    valid, reasons, _ = run("clinic", [CLINIC_OK, bad])
    assert any("attended_must_have_check_in" in r for r in reasons["clinic-0000022-outcome"])


def test_clinic_codes_are_harmonised():
    ev = copy.deepcopy(CLINIC_OK)
    ev["appointment"]["status"] = "did not attend"
    ev["appointment"]["visit"] = None
    df = prepare_clinic(flatten([ev]))
    assert df.loc[0, "status"] == "no_show" and df.loc[0, "sex"] == "M"

```

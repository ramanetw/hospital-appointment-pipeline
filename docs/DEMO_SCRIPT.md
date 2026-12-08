# 15-Minute Presentation & Live Demo Script

## Group 10 - Hospital Appointment Pipeline

## 1. Safe demo preparation

Prepare approximately 30 minutes before the presentation.

Use an isolated Docker Compose project to protect the
original database, producer state and Prefect history.

```bash
# Stop the original environment without deleting data
docker compose stop

# Stop the previous rehearsal environment
docker compose -p hospital-demo stop

# Create a fresh, isolated presentation environment
SCHEDULE_CRON='*/1 * * * *' EMIT_RATE_PER_SEC=20 \
docker compose -p hospital-presentation up -d --build

# Verify all services
docker compose -p hospital-presentation ps -a
```

The presentation project name must be unused before
the presentation to ensure a fresh replay.

The production schedule remains every 15 minutes.
The one-minute schedule is used only for the live demo.

Never delete the original project volumes.

## 2. Browser tabs

- Dashboard: http://localhost:8501
- Prefect: http://localhost:4200
- Producer statistics: http://localhost:8765/stats
- Terminal for PostgreSQL verification

Check that the producer has remaining events and that
scheduled pipeline runs are completing successfully.

## 3. Presentation timeline

| Time | Speaker | Content |
|---|---|---|
| 0:00-1:30 | Nora Mohammed Bakhil | Problem, objectives and research questions |
| 1:30-3:30 | Nora Mohammed Bakhil | Data sources, provenance, architecture and WebSocket producer |
| 3:30-5:30 | Remas Hassan Faraj | Relational database, ER diagram, schemas and foreign keys |
| 5:30-7:30 | Rama Bandar Al-Mutairfi | Prefect scheduling, ingestion, offsets and checkpoints |
| 7:30-9:30 | Rama Bandar Al-Mutairfi | Failure recovery, retry evidence and duplicate prevention |
| 9:30-11:30 | Remas Atef Ajeemi | Transformation, Pandera, quarantine, upserts and rolling KPIs |
| 11:30-14:00 | Remas Atef Ajeemi | Dashboard filters, live updates, monitoring and findings |
| 14:00-15:00 | All members | Limitations, future work and questions |

## 4. Live producer demonstration

Open http://localhost:8765/stats twice.

Show that the available event count increases while
the total dataset size remains fixed.

Explain that historical datasets are replayed as
simulated live event streams.

## 5. Database and ingestion verification

Show the ER diagram and relational database tables.

```bash
docker compose -p hospital-presentation exec postgres \
psql -U hospital -d hospital -c '\dt core.*'
```

Show ingestion offsets before and after a scheduled run.

```bash
docker compose -p hospital-presentation exec postgres \
psql -U hospital -d hospital -c \
'SELECT channel, next_offset FROM ops.ingestion_state;'
```

Open Prefect and show completed scheduled runs.

## 6. Idempotency verification

Check for duplicate raw events.

```bash
docker compose -p hospital-presentation exec postgres \
psql -U hospital -d hospital -c \
'SELECT COUNT(*) AS total_events,
COUNT(DISTINCT event_id) AS unique_events,
COUNT(*) - COUNT(DISTINCT event_id) AS duplicates
FROM raw.events;'
```

Expected result: duplicates = 0.

Demonstrate duplicate insertion protection using a
transaction that is rolled back.

```bash
docker compose -p hospital-presentation exec postgres \
psql -U hospital -d hospital -c \
'BEGIN;
INSERT INTO raw.events
(event_id, channel, stream_offset, event_type,
event_time, payload, run_id)
SELECT event_id, channel, stream_offset, event_type,
event_time, payload, run_id
FROM raw.events LIMIT 1
ON CONFLICT (event_id) DO NOTHING;
ROLLBACK;'
```

Expected result with a populated raw table:
INSERT 0 0

This demonstrates database-level duplicate protection.

## 7. Optional failure and recovery demonstration

Record the current ingestion offsets.

```bash
docker compose -p hospital-presentation stop producer
```

Wait until a scheduled ingestion task reports a retry
in Prefect, then immediately restart the producer.

```bash
docker compose -p hospital-presentation start producer
```

Show the recovered task or subsequent successful run.

Verify event continuity.

```bash
docker compose -p hospital-presentation exec postgres \
psql -U hospital -d hospital -c \
'SELECT channel,
COUNT(*) AS total_events,
MIN(stream_offset) AS first_offset,
MAX(stream_offset) AS last_offset,
MAX(stream_offset)-MIN(stream_offset)+1
-COUNT(DISTINCT stream_offset) AS missing_offsets,
COUNT(*)-COUNT(DISTINCT event_id) AS duplicates
FROM raw.events GROUP BY channel;'
```

Expected results:
- first_offset = 0
- missing_offsets = 0
- duplicates = 0

If presentation time is limited, use the screenshots
and logs from the successful rehearsal instead.

## 8. Transformation and data quality

Explain JSON flattening, cleaning, Pandera validation,
quarantine handling and SQL upserts.

Show quarantine records if available.

```bash
docker compose -p hospital-presentation exec postgres \
psql -U hospital -d hospital -c \
'SELECT * FROM ops.quarantine LIMIT 5;'
```

If no invalid events have arrived yet, use the
previously captured quarantine evidence.

Show historical status changes and explain how
the current appointment record is updated.

Show rolling seven-day KPI calculations.

## 9. Dashboard demonstration

- Record the current appointment count.
- Change the Data Source filter.
- Change the Sex or Age Group filter.
- Explain how the KPIs and charts respond.
- Reset the filters.
- Wait for a completed ingestion run and dashboard refresh.
- Show the updated appointment count.
- Open the Patterns and Pipeline & Data Quality tabs.

Discuss behavioural findings using the real Kaggle
dataset separately from the synthetic clinic dataset.

## 10. Verified rehearsal evidence

The technical rehearsal completed successfully:

- Five Docker services running.
- 29 automated tests passed.
- Live WebSocket replay and scheduled ingestion.
- Dashboard counts increased as events arrived.
- Historical status updates across separate batches.
- Automatic retry and recovery after producer outage.
- No missing offsets or duplicate events in the
  inspected recovery dataset.
- Rolling seven-day KPI calculations verified.

## 11. Questions to prepare

- Why use WebSocket replay and offsets?
- How does ingestion prevent duplicate events?
- What happens if the producer becomes unavailable?
- Why separate raw, core, mart and ops schemas?
- Why are source identifiers stored as TEXT?
- How are historical status changes preserved?
- What does the rolling seven-day window calculate?
- What is the difference between quarantine and warnings?
- Why distinguish real and synthetic datasets?
- Why does the SMS association not establish causation?

## 12. Restore the original environment

After the presentation:

```bash
docker compose -p hospital-presentation stop
docker compose up -d
docker compose ps -a
```

The original project volumes remain preserved.
Do not use volume deletion commands.


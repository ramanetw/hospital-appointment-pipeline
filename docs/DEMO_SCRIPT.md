# 15-Minute Presentation & Live Demo Script

## Before the presentation (30 min earlier)

```bash
# .env:  SCHEDULE_CRON=*/1 * * * *   EMIT_RATE_PER_SEC=20
docker compose down -v          # fresh start
docker compose up -d --build
```
Open 4 browser tabs: Dashboard :8501 · Prefect :4200 · http://localhost:8765/stats · a terminal with `psql`.
After ~20 minutes the database holds enough data to show charts, and new data keeps arriving.

## Timeline (all members present)

| Time | Speaker | Content |
|---|---|---|
| 0:00-1:30 | Member A | Problem: missed appointments cost hospitals time and money; objective and questions |
| 1:30-3:30 | Member A | Data sources and provenance (real vs synthetic), architecture diagram |
| 3:30-5:30 | Member B | **Stage 1 live:** show `producer/server.py` event design, open `/stats` twice — `available` grows |
| 5:30-7:30 | Member B | **Stage 2 live:** Prefect UI — runs every minute, a task with retries; show `ops.ingestion_state` offset increasing |
| 7:30-9:30 | Member C | ER diagram; **Stage 3:** nested JSON → flat table; Pandera rules; quarantine table (`SELECT * FROM ops.quarantine LIMIT 5`) |
| 9:30-10:30 | Member C | Idempotency: run `docker compose exec pipeline python -m pipeline.flow once` twice → no duplicates |
| 10:30-13:00 | Member D | **Stage 4 live:** dashboard — change the filters (source, dates, age group); show the counts rising after the next run; monitoring tab |
| 13:00-14:00 | Member D | Key findings (lead time, age, SMS confounding) and recommendations |
| 14:00-15:00 | All | Limitations, future work, questions |

## Live "wow" moments

1. **Failure & recovery:** `docker compose stop producer` → Prefect shows *Retry 1/3 in 10 s* →
   `docker compose start producer` → next run resumes from the saved offset with no gap.
2. **Bad data:** show a quarantined Kaggle row with patient ID `14172416655E-5` or age `-1`.
3. **Live update:** note the "Appointments" KPI, wait for the next minute, it increases by itself.

## Questions to prepare (everyone must be able to answer)

* Why WebSocket pull with offsets instead of pushing everything at once?
* What makes the ingestion idempotent? What happens if the network fails in the middle of a batch?
* Why separate `raw`, `core`, `mart`, `ops` schemas?
* Why are IDs stored as TEXT? Why prefix `C-` / `K-`?
* How does the upsert avoid overwriting a newer status with an older event?
* What does the rolling 7-day window compute and why recompute only the affected days?
* Difference between quarantine (hard checks) and warnings (soft checks)?
* Why is the synthetic clinic data not used for behavioural conclusions?
* Is the SMS result causal? (No — lead-time confounding.)

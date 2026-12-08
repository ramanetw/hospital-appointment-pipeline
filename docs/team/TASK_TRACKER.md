# Task Tracker & Contribution Matrix

Keep this file (or a GitHub Project board with the same columns) up to date. Each task must have
the member who **created** it, the member who **implemented** it and a **different** member who
**reviewed** it.

## Task tracker

| ID | Task | Stage | Created by | Assignee | Reviewer | Planned | Done | Status | PR / commit |
|---|---|---|---|---|---|---|---|---|---|
| T01 | Choose datasets, document provenance | 1 | | | | | | | |
| T02 | Producer: build events from clinic CSVs | 1 | | | | | | | |
| T03 | Producer: build events from Kaggle CSV | 1 | | | | | | | |
| T04 | Producer: replay clock, rate limits, health endpoint | 1 | | | | | | | |
| T05 | Producer Dockerfile | 1 | | | | | | | |
| T06 | Database schema (raw/core/mart/ops) | 2 | | | | | | | |
| T07 | ER diagram | 2 | | | | | | | |
| T08 | Ingestion: offsets, checkpoints, PII removal | 2 | | | | | | | |
| T09 | Prefect flow, schedule, retries | 2 | | | | | | | |
| T10 | JSON flattening + cleaning | 3 | | | | | | | |
| T11 | Pandera schemas + quarantine | 3 | | | | | | | |
| T12 | SQL upserts (clinic, kaggle) | 3 | | | | | | | |
| T13 | Incremental rolling-window KPI refresh | 3 | | | | | | | |
| T14 | Run tracking + lineage tables | 3 | | | | | | | |
| T15 | Unit tests | 3 | | | | | | | |
| T16 | Dashboard: KPIs + charts | 4 | | | | | | | |
| T17 | Dashboard: filters + auto-refresh | 4 | | | | | | | |
| T18 | Dashboard: pipeline / DQ monitoring tab | 4 | | | | | | | |
| T19 | Docker Compose for the whole system | 4 | | | | | | | |
| T20 | Data quality & provenance report | 6 | | | | | | | |
| T21 | Engineering report + appendix | 6 | | | | | | | |
| T22 | Slides + demo rehearsal | 7 | | | | | | | |

## Contribution matrix (fill at the end)

| Member | Tasks created | Tasks implemented | Reviews done | Roles led | Commits | Milestones met |
|---|---|---|---|---|---|---|
| <A> | | | | R1, R2, R3, R4 | | / 7 |
| <B> | | | | R1, R2, R3, R4 | | / 7 |
| <C> | | | | R1, R2, R3, R4 | | / 7 |
| <D> | | | | R1, R2, R3, R4 | | / 7 |

Tip: `git shortlog -sne` prints commits per member for this table.

# Task Tracker & Contribution Matrix

Keep this file (or a GitHub Project board with the same columns) up to date. Each task must have
the member who **created** it, the member who **implemented** it and a **different** member who
**reviewed** it.

## Task tracker

| ID | Task | Stage | Created by | Assignee | Reviewer | Planned | Done | Status | PR / commit |
|---|---|---|---|---|---|---|---|---|---|
| T01 | Choose datasets, document provenance | 1 | To confirm | Nora Mohammed Bakhil | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T02 | Producer: build events from clinic CSVs | 1 | To confirm | Nora Mohammed Bakhil | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T03 | Producer: build events from Kaggle CSV | 1 | To confirm | Nora Mohammed Bakhil | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T04 | Producer: replay clock, rate limits, health endpoint | 1 | To confirm | Nora Mohammed Bakhil | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T05 | Producer Dockerfile | 1 | To confirm | Nora Mohammed Bakhil | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T06 | Database schema (raw/core/mart/ops) | 2 | To confirm | Remas Hassan Faraj | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T07 | ER diagram | 2 | To confirm | Remas Hassan Faraj | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T08 | Ingestion: offsets, checkpoints, PII removal | 2 | To confirm | Rama Bandar Al-Mutairfi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T09 | Prefect flow, schedule, retries | 2 | To confirm | Rama Bandar Al-Mutairfi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T10 | JSON flattening + cleaning | 3 | To confirm | Remas Atef Ajeemi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T11 | Pandera schemas + quarantine | 3 | To confirm | Remas Atef Ajeemi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T12 | SQL upserts (clinic, kaggle) | 3 | To confirm | Remas Atef Ajeemi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T13 | Incremental rolling-window KPI refresh | 3 | To confirm | Remas Atef Ajeemi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T14 | Run tracking + lineage tables | 3 | To confirm | Remas Atef Ajeemi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T15 | Unit tests | 3 | To confirm | Remas Atef Ajeemi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T16 | Dashboard: KPIs + charts | 4 | To confirm | Remas Atef Ajeemi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T17 | Dashboard: filters + auto-refresh | 4 | To confirm | Remas Atef Ajeemi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T18 | Dashboard: pipeline / DQ monitoring tab | 4 | To confirm | Remas Atef Ajeemi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T19 | Docker Compose for the whole system | 4 | To confirm | Remas Atef Ajeemi | Pending confirmation | To confirm | To confirm | Completed | b066cb5 (team baseline) |
| T20 | Data quality & provenance report | 6 | To confirm | All members | Pending confirmation | To confirm | To confirm | Under review | Pending |
| T21 | Engineering report + appendix | 6 | To confirm | All members | Pending confirmation | To confirm | To confirm | Under review | Pending |
| T22 | Slides + demo rehearsal | 7 | To confirm | All members | Pending confirmation | To confirm | To confirm | In preparation | Pending |

## Contribution matrix

| Member | Tasks created | Assigned implementation tasks | Reviews done | Roles led | Git commits | Milestones met |
|---|---|---|---|---|---|---|
| Nora Mohammed Bakhil | To confirm | T01-T05 | Pending confirmation | R1 - Data Generation | 0 | To confirm |
| Remas Hassan Faraj | To confirm | T06-T07 | Pending confirmation | R2 - Storage and Modelling | 0 | To confirm |
| Rama Bandar Al-Mutairfi | To confirm | T08-T09 | Pending confirmation | R1/R4 - Ingestion and Orchestration | 1 (team baseline) | To confirm |
| Remas Atef Ajeemi | To confirm | T10-T19 | Pending confirmation | R3/R4 - Transformation and Serving | 0 | To confirm |

### Shared contributions

- System integration and collaborative coordination.
- T20: Data quality and provenance documentation.
- T21: Engineering report and appendix.
- T22: Presentation and demo preparation.

### Additional verified contributions

Rama Bandar Al-Mutairfi:

- End-to-end technical verification.
- Automated testing: 29 tests passed.
- Failure and recovery verification.
- Historical update and data integrity verification.
- Dataset licence documentation updates.
- GitHub repository setup and baseline upload.
- Team documentation updates.

### Evidence and contribution notes

The team initially collaborated through WhatsApp
and direct component file exchange.

GitHub version control was introduced on 8 December 2026.

Commit b066cb5 represents the integrated team baseline.
Git commit counts do not represent the full development
contributions made before repository creation.

Individual task creation, review records, milestone
participation and subsequent commits will be updated
after team confirmation.

Git verification command:

    git shortlog -sne --all

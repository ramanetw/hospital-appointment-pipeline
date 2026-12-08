# Team Leadership & Collaboration Log

## Group 10 — Hospital Appointment Pipeline

- Project start: 22 November 2026
- First integrated execution: 24 November 2026
- Final submission: 12 December 2026
- Communication platform: WhatsApp

## 1. Leadership approach

The team adopted a collaborative leadership approach
combining individual component ownership with shared
responsibility for system integration, technical decisions,
documentation, and final project delivery.

Each member was responsible for coordinating her assigned
component and contributing to the integrated pipeline.

## 2. Leadership responsibilities

| Member | Leadership responsibility | Assigned tasks |
|---|---|---|
| Nora Mohammed Bakhil | Data generation and WebSocket producer | T01-T05 |
| Remas Hassan Faraj | Database architecture and relational modelling | T06-T07 |
| Rama Bandar Al-Mutairfi | Data ingestion and pipeline orchestration | T08-T09 |
| Remas Atef Ajeemi | Transformation, data quality and dashboard | T10-T19 |
| All members | Integration, reporting and presentation | T20-T22 |

## 3. Project activity log

| Date | Activity | Outcome | Status |
|---|---|---|---|
| 22 Nov 2026 | Project initiation and component ownership | Project responsibilities established | Completed |
| 24 Nov 2026 | First integrated pipeline execution | Components integrated into one system | Completed |
| 8 Dec 2026 | End-to-end technical verification | Five technical requirements verified | Completed |
| 8 Dec 2026 | Automated unit testing | 29 tests passed | Completed |
| 8 Dec 2026 | Failure and recovery testing | Automatic retry and offset recovery verified | Completed |
| 8 Dec 2026 | Historical update and integrity testing | Status history, rolling KPIs and duplicate prevention verified | Completed |
| 8 Dec 2026 | Dataset provenance and licence review | Source URLs and licences documented | Completed |
| 8 Dec 2026 | GitHub repository setup | Integrated team baseline uploaded | Completed |
| 8-11 Dec 2026 | Cross-component reviews | Individual reviews and contributions | Planned |
| 8-11 Dec 2026 | Final documentation and report review | Submission readiness | Planned |
| 12 Dec 2026 | Final submission | Complete project delivery | Planned |

## 4. Technical verification evidence

The final technical verification was conducted by
Rama Bandar Al-Mutairfi.

Verified results include:

- Five Docker services running successfully.
- WebSocket replay from two static datasets.
- PostgreSQL relational schema and foreign keys.
- Scheduled Prefect ingestion and automatic retries.
- Pandera validation and quarantine handling.
- SQL upserts and historical status updates.
- Incremental seven-day rolling KPI calculations.
- Interactive dashboard filters and live updates.
- 29 automated tests passed.
- Recovery test confirmed no missing offsets or
  duplicate events in the inspected data.

## 5. Final cross-component review plan

| Reviewer | Component to review | Status | Evidence |
|---|---|---|---|
| Nora Mohammed Bakhil | Dashboard and visualisation | Planned | Pending |
| Remas Hassan Faraj | Ingestion and orchestration | Planned | Pending |
| Rama Bandar Al-Mutairfi | Database and ER diagram | Planned | Pending |
| Remas Atef Ajeemi | Data generation and producer | Planned | Pending |

Review dates, findings and GitHub references will be
recorded after each review is performed.

## 6. Collaboration and version control

During initial development, the team communicated through
WhatsApp and exchanged component files directly.

On 8 December 2026, a private GitHub repository was
established to centralise the integrated project and
support final collaborative reviews.

Initial baseline commit: b066cb5

The baseline represents the integrated team project,
rather than separate historical member commits.

## 7. Leadership reflection

Component ownership enabled parallel development and
clear technical responsibilities. Shared integration
connected the individual components into a complete
data engineering pipeline.

Formal weekly role rotation was not recorded during
initial development. Cross-component reviews are planned
to strengthen shared technical understanding and
collaborative leadership before submission.

## 8. Team confirmation

| Member | Confirmation |
|---|---|
| Nora Mohammed Bakhil | Pending |
| Remas Hassan Faraj | Pending |
| Rama Bandar Al-Mutairfi | Pending |
| Remas Atef Ajeemi | Pending |


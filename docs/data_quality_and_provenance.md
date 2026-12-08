# Data Quality & Provenance Report

All numbers below were measured by the pipeline itself (`ops.dq_results`, `ops.quarantine`)
after streaming the complete datasets (443,889 events).

## 1. Provenance

| Item | `clinic` channel | `kaggle` channel |
|---|---|---|
| Origin | Public dataset of a simulated outpatient clinic (archive_5: `appointments.csv`, `slots.csv`, `patients.csv`) | Kaggle "Medical Appointment No Shows" — public clinics of Vitória (ES), Brazil |
| Real or synthetic | **Synthetic**: invented names (Faker-style) and fictional insurers (e.g. "Vitalynx Orbit") | Real, anonymised |
| Period | 2015-01-01 → 2024-12-24 (10 years) | 2016-04-29 → 2016-06-08 (6 weeks of appointment dates; bookings from 2015-11-10) |
| Size | 111,488 appointments · 36,697 patients · 104,360 slots | 110,527 appointments · 62,299 patients · 81 neighbourhoods |
| Source URL | [Medical Appointment Scheduling System](https://www.kaggle.com/datasets/carogonzalezgaltier/medical-appointment-scheduling-system) | [Medical Appointment No Shows](https://www.kaggle.com/datasets/joniarroba/noshowappointments) |
| Licence | [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) | [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/) |
| Update frequency | Static snapshot → replayed by our producer at `EMIT_RATE_PER_SEC` | Static snapshot (2016) → replayed |
| Personal data | Contains patient **names** → dropped by the producer when the file is read (never emitted, never stored); the ingestion layer re-checks | Pseudonymised IDs only |

**Consequences for the analysis**
* The synthetic clinic data shows **almost no behavioural signal** (no-show rate ≈ 7 % for every
  weekday, age group and lead time). It is useful for engineering (cancellations, slots, times,
  waiting times) but conclusions about patient behaviour must come from the real Kaggle data.
* The two sources come from different countries and years, so they are **never merged into one
  statistic**: every row keeps `source_id` and the dashboard can filter by source.

## 2. Anomalies found in the real source data

| # | Anomaly | Source | Rows | Detection | Handling |
|---|---|---|---|---|---|
| 1 | **Patient ID corrupted into scientific notation** (e.g. `14172416655E-5`) — a float conversion done by an earlier export | kaggle | 5 appointments (10 events) | Pandera `str_matches('^\d+$')` | Quarantined |
| 2 | **Impossible ages**: `-1` (1 appointment) and `115` (5 appointments, 2 patients) | kaggle | 6 appointments (12 events) | Pandera `in_range(0, 110)` | Quarantined |
| 3 | **Appointment before the booking date** (negative lead time) | kaggle | 5 appointments (10 events) | Pandera `lead_days >= 0` | Quarantined |
| 4 | **Appointment time not recorded** — every `AppointmentDay` is `00:00:00`, so "busiest hours" cannot be studied with this source | kaggle | 100 % | Soft check `appointment_time_not_recorded` | Kept; `appointment_time` = NULL; hours analysed with the clinic source only |
| 5 | **`Handcap` is not binary** (values 0–4, the data dictionary says True/False) | kaggle | 199 appointments, 108 patients | Soft check `handicap_not_binary` | Kept as `handicap_level` 0–4 |
| 6 | **Possible duplicate bookings**: same patient, same booking timestamp and same appointment day under different appointment IDs | kaggle | 1,274 groups | SQL history check | Kept and flagged (could be several services on the same visit) |
| 7 | **Inverted label semantics**: `No-show = "Yes"` means the patient did *not* come | kaggle | all | Documentation | Mapped explicitly to `no_show` / `attended` |
| 8 | Misspelled column names (`Hipertension`, `Handcap`) | kaggle | — | Schema mapping | Renamed in the ETL |
| 9 | Appointments on Saturday (clinics normally closed) | kaggle | 39 appointments | Soft check | Kept, flagged |
| 10 | Very long waiting time in the clinic (> 3 h, max 297 min) | clinic | 779 | Soft check `waiting_time_over_3_hours` | Kept, flagged as outlier |
| 11 | Status `unknown` | clinic | 446 | Soft check `status_unknown` | Kept, shown separately |
| 12 | **Cancellation time not recorded** — a cancelled appointment only gets its status on the appointment day, so the freed slot may look double-booked in the meantime | clinic | up to 14 slots at a time during streaming; 0 at the end | SQL check `slot_double_booked` | Rule counts only final statuses; limitation documented |
| 13 | Patient and slot IDs with leading zeros (`08285`) | clinic | all | Kept as TEXT (an integer type would corrupt them) | — |

## 3. Validation method

* **Data contracts:** two Pandera `DataFrameSchema`s (`pipeline/pipeline/schemas.py`) with column
  types, regex patterns, value ranges, allowed codes and **cross-column rules** (attended ⇒ check-in
  time present; non-attended ⇒ no visit times; age consistent with date of birth; lead days equal to
  the scheduling interval; born before the appointment).
* **Lazy validation:** all failures of a batch are collected at once; failing rows go to
  `ops.quarantine` with the exact failed checks; valid rows continue.
* **Runtime exception:** if more than `MAX_INVALID_RATIO` (5 %) of a batch is invalid, the run raises
  `DataQualityError` and is marked *failed* in Prefect and in `ops.pipeline_runs`.
* **Database constraints** are a second line of defence (CHECK, NOT NULL, UNIQUE, FOREIGN KEY).
* **Unit tests** (`tests/test_transform.py`) feed known bad records into the pipeline and assert they
  are quarantined.

## 4. Key findings (real Kaggle data)

| Question | Result |
|---|---|
| Overall no-show rate | **20.2 %** (clinic synthetic data: 7.1 %; clinic cancellations: 16.4 %) |
| Lead time (days between booking and visit) | Same day **4.6 %** → 1-7 days 24.1 % → 8-14 days 30.5 % → 31+ days **33.0 %** — the strongest pattern |
| Age | Highest in 18-34 (**24.0 %**), lowest in 65+ (**15.5 %**) |
| Busiest days | Wednesday (25,864) and Tuesday (25,638); Thursday is the quietest weekday (17,244) |
| Weekday no-show | Friday highest (21.2 %), Thursday lowest (19.3 %) |
| SMS reminder | 27.6 % with SMS vs 16.7 % without — SMS was sent mainly for appointments booked far ahead, so this is **confounded by lead time** (correlation, not causation) |
| Busiest hours (clinic) | 09:00, 11:00 and 16:00 (≈ 11,200 appointments each) |

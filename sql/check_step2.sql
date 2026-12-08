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

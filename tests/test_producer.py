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

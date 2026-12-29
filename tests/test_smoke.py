"""
tests/test_smoke.py — сквозной smoke-тест на mock_driver (без железа).

Проверяет критерии приёмки ТЗ:
  * каталог плагинов и JSON Schema доступны через REST;
  * полный цикл start -> evt.snapshot -> evt.finished на mock-канале;
  * verdict PASS при нулевых потерях, FAIL при drop_rate > 0;
  * отчёт сохранён, экспорт JSON/CSV работает;
  * WebSocket раздаёт события IPC v1 в JSON ({type: "evt.*"});
  * сериализация dataclass-сообщений domain.ipc.to_dict корректна.

spawn-процесс движка требует __main__-защиту (multiprocessing spawn).
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from fastapi.testclient import TestClient  # noqa: E402

from api.main import create_app  # noqa: E402


@pytest.fixture(scope="module")
def client(tmp_path_factory):
    reports = tmp_path_factory.mktemp("reports")
    app = create_app(reports_dir=reports)
    with TestClient(app) as c:  # lifespan: загрузка плагинов + shutdown контроллера
        yield c


def _wait_phase(client: TestClient, phase: str, timeout_s: float = 25.0) -> dict:
    deadline = time.monotonic() + timeout_s
    last: dict = {}
    while time.monotonic() < deadline:
        last = client.get("/api/status").json()
        if last["phase"] == phase:
            return last
        time.sleep(0.2)
    pytest.fail(f"фаза {phase!r} не достигнута за {timeout_s} с, статус: {last}")


# --------------------------------------------------------------------------- #
# Каталог / плагины
# --------------------------------------------------------------------------- #
def test_plugins_catalog_has_mock_with_schema(client: TestClient) -> None:
    body = client.get("/api/plugins").json()
    ids = [p["plugin_id"] for p in body["plugins"]]
    assert "mock" in ids, f"mock-плагин не обнаружен: {ids}"
    mock = next(p for p in body["plugins"] if p["plugin_id"] == "mock")
    schema = mock["config_schema"]
    assert "properties" in schema
    for key in ("latency_ms", "drop_rate", "corrupt_rate"):
        assert key in schema["properties"], f"в схеме нет поля {key}"
    # плоская схема для Vanilla JS: без неразрешённых $ref
    assert "$ref" not in json.dumps(schema)
    assert isinstance(mock["required_capabilities"], list)


def test_status_shape(client: TestClient) -> None:
    st = client.get("/api/status").json()
    assert st["phase"] in {"IDLE", "STARTING", "RUNNING", "STOPPING", "CRASHED"}
    assert st["proto_version"] == 1
    assert st["engine_alive"] is False  # до первого старта


# --------------------------------------------------------------------------- #
# Полный прогон на mock: PASS
# --------------------------------------------------------------------------- #
def test_run_loopback_pass_and_export(client: TestClient) -> None:
    resp = client.post(
        "/api/test/start",
        json={
            "plugin_id": "mock",
            "config": {"latency_ms": 1.0, "drop_rate": 0.0, "corrupt_rate": 0.0},
            "test": {"mode": "loopback", "packet_size": 64, "count": 200,
                     "duration": 0, "timeout_ms": 1000, "pattern": "prbs"},
        },
    )
    assert resp.status_code == 200, resp.text
    run_id = resp.json()["run_id"]

    finished = _wait_phase(client, "IDLE")
    assert finished["last_report_run_id"] == run_id
    assert finished["last_verdict"] == "PASS", finished

    # JSON-экспорт
    rep = client.get(f"/api/export/{run_id}?format=json")
    assert rep.status_code == 200
    report = rep.json()
    metrics = report["metrics"]
    assert metrics["tx_packets"] >= 200 or metrics["rx_packets"] > 0
    assert metrics["loss_pct"] == pytest.approx(0.0, abs=0.5)
    assert metrics["rtt_avg_ms"] is not None and metrics["rtt_avg_ms"] > 0
    assert report["meta"]["test"]["mode"] == "loopback"

    # CSV-экспорт
    csv_resp = client.get(f"/api/export/{run_id}?format=csv")
    assert csv_resp.status_code == 200
    assert "text/csv" in csv_resp.headers["content-type"]
    lines = csv_resp.text.splitlines()
    assert lines[0].startswith("# summary")
    assert len(lines) > 2

    # индекс отчётов
    idx = client.get("/api/reports").json()
    assert any(e["run_id"] == run_id for e in idx)


# --------------------------------------------------------------------------- #
# Дефектный канал -> FAIL
# --------------------------------------------------------------------------- #
def test_run_with_drops_fails(client: TestClient) -> None:
    resp = client.post(
        "/api/test/start",
        json={
            "plugin_id": "mock",
            "config": {"latency_ms": 0.5, "drop_rate": 0.3, "corrupt_rate": 0.0},
            "test": {"mode": "echo", "packet_size": 32, "count": 100,
                     "duration": 0, "timeout_ms": 500, "pattern": "aa55"},
        },
    )
    assert resp.status_code == 200, resp.text
    run_id = resp.json()["run_id"]

    st = _wait_phase(client, "IDLE", timeout_s=40.0)
    assert st["last_report_run_id"] == run_id
    assert st["last_verdict"] == "FAIL", st

    report = client.get(f"/api/export/{run_id}?format=json").json()
    assert report["metrics"]["timeouts"] > 0
    assert report["metrics"]["verdict_reasons"]


# --------------------------------------------------------------------------- #
# Остановка и сброс
# --------------------------------------------------------------------------- #
def test_stop_and_reset(client: TestClient) -> None:
    resp = client.post(
        "/api/test/start",
        json={
            "plugin_id": "mock",
            "config": {},
            "test": {"mode": "stream", "packet_size": 128, "count": 0,
                     "duration": 600, "timeout_ms": 1000, "pattern": "zeros"},
        },
    )
    assert resp.status_code == 200, resp.text
    _wait_phase(client, "RUNNING", timeout_s=15.0)

    assert client.post("/api/test/stop").status_code == 200
    _wait_phase(client, "IDLE", timeout_s=20.0)

    assert client.post("/api/test/reset").status_code == 200
    st = client.get("/api/status").json()
    assert st["phase"] == "IDLE"
    assert st["engine_alive"] is False


# --------------------------------------------------------------------------- #
# Валидация ошибок API
# --------------------------------------------------------------------------- #
def test_validation_errors(client: TestClient) -> None:
    bad = client.post("/api/test/start", json={"plugin_id": "nosuch", "test": {"mode": "loopback"}})
    assert bad.status_code in (400, 409, 422)
    bad2 = client.post(
        "/api/test/start",
        json={"plugin_id": "mock", "test": {"mode": "wat", "packet_size": 64}},
    )
    assert bad2.status_code == 422
    missing = client.post("/api/test/start", json={"test": {"mode": "loopback"}})
    assert missing.status_code == 422
    assert client.get("/api/export/no-such-run").status_code == 404


# --------------------------------------------------------------------------- #
# WebSocket телеметрия
# --------------------------------------------------------------------------- #
def test_ws_stream_delivers_events(client: TestClient) -> None:
    resp = client.post(
        "/api/test/start",
        json={
            "plugin_id": "mock",
            "config": {"latency_ms": 1.0},
            "test": {"mode": "loopback", "packet_size": 64, "count": 300,
                     "duration": 0, "timeout_ms": 1000, "pattern": "prbs"},
        },
    )
    assert resp.status_code == 200, resp.text

    seen_types: set[str] = set()
    snap_seen = 0
    with client.websocket_connect("/ws/telemetry") as ws:
        hello = ws.receive_json()
        assert hello["type"] == "hello"
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            try:
                msg = ws.receive_json()
            except Exception:  # закрытие соединения после завершения прогона
                break
            t = msg.get("type")
            if not t:
                continue
            seen_types.add(t)
            if t == "evt.snapshot":
                snap_seen += 1
                assert "tx_packets" in msg["metrics"]
            if t == "evt.finished":
                assert msg["report"]["metrics"]["verdict"] in {"PASS", "FAIL"}
                break
        assert "evt.state" in seen_types, seen_types
        assert snap_seen >= 1, f"снапшотов нет: {seen_types}"
        assert "evt.finished" in seen_types, seen_types


# --------------------------------------------------------------------------- #
# Статика: главная страница и ассеты автономного веб-интерфейса
# --------------------------------------------------------------------------- #
def test_index_page_served(client: TestClient) -> None:
    resp = client.get("/")
    assert resp.status_code == 200, resp.status_code
    assert "text/html" in resp.headers["content-type"]
    body = resp.text
    # разметка static/index.html
    assert "<!DOCTYPE html>" in body
    assert "Wired Interface Tester" in body
    assert 'id="plugin-select"' in body


def test_static_assets_served(client: TestClient) -> None:
    css = client.get("/static/style.css")
    assert css.status_code == 200, css.status_code
    assert "text/css" in css.headers["content-type"]
    assert len(css.text.strip()) > 0

    js = client.get("/static/app.js")
    assert js.status_code == 200, js.status_code
    assert len(js.text.strip()) > 0
    # app.js должен обращаться к контрактам API/WS
    assert "/api/plugins" in js.text
    assert "/ws/telemetry" in js.text


# --------------------------------------------------------------------------- #
# Сериализация IPC (исправление замечания review)
# --------------------------------------------------------------------------- #
def test_ipc_to_dict_serialization() -> None:
    from domain.ipc import EvtFinished, FinishReason, to_dict

    evt = EvtFinished(msg_id=7, ts_ns=8, run_id="r1", reason=FinishReason.COMPLETED,
                      report={"metrics": {"verdict": "PASS"}, "meta": {}})
    d = to_dict(evt)
    assert d["type"] == "evt.finished"
    assert d["reason"] == FinishReason.COMPLETED  # StrEnum -> JSON-safe строка
    assert d["report"]["metrics"]["verdict"] == "PASS"
    json.dumps(d)  # не должно упасть: это и был баг с model_dump у dataclass

import logging

import httpx
import pytest

from conftest import AUTH, KEY, T0, base_request, make_settings
from sss.adapters import FixtureAdapter, HttpAdapter
from sss.api import create_app
from sss.auth import ApiKeyAuthenticator
from sss.clock import FakeClock
from sss.config import Settings
from sss.errors import AdapterError, AdapterTransientError
from sss.logging_setup import RedactFilter
from sss.models import ScanExecutionRequest
from sss.publisher import HttpPublisher, MemoryPublisher

pytestmark = pytest.mark.security


def test_api_keys_must_be_long_enough_and_configured():
    with pytest.raises(ValueError):
        ApiKeyAuthenticator({"a": "short"})
    with pytest.raises(ValueError):
        ApiKeyAuthenticator.from_setting("")
    with pytest.raises(ValueError):
        ApiKeyAuthenticator.from_setting("no-colon-here")
    a = ApiKeyAuthenticator.from_setting("p1:abcdefghijklmnop,p2:key:with:colons:1234567")
    assert a.authenticate("abcdefghijklmnop") == "p1" and a.authenticate("key:with:colons:1234567") == "p2"
    assert a.authenticate("abcdefghijklmnoq") is None and a.authenticate("") is None and a.authenticate(None) is None


def test_service_refuses_to_start_without_keys(tmp_path):
    with pytest.raises(ValueError):
        create_app(Settings(db_path=str(tmp_path / "x.db")), start_engine=False)


def test_settings_validation():
    for bad in (dict(max_concurrent_scans=0), dict(adapter="ssh"), dict(tick_interval=0), dict(publisher="smtp")):
        with pytest.raises(ValueError):
            Settings(**bad).validate()


def test_redaction_filter_scrubs_bearer_tokens_and_known_secrets():
    f = RedactFilter(["topsecretvalue"])
    rec = logging.LogRecord("x", logging.INFO, "", 1, "auth Bearer abc.DEF-123 and topsecretvalue", (), None)
    f.filter(rec)
    assert "abc.DEF" not in rec.getMessage() and "topsecretvalue" not in rec.getMessage() and "[REDACTED]" in rec.getMessage()


@pytest.fixture
async def client(tmp_path):
    app = create_app(make_settings(tmp_path), adapter=FixtureAdapter(), publisher=MemoryPublisher(), clock=FakeClock(T0), start_engine=False)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t", headers=AUTH) as c:
            c.app = app
            yield c


async def test_sql_injection_strings_are_inert(client):
    evil = "x'); DROP TABLE schedules;--"
    r = await client.post("/v1/schedules", json=base_request(request_id=evil))
    assert r.status_code == 201
    sid = r.json()["schedule_id"]
    assert (await client.get(f"/v1/schedules/{sid}")).status_code == 200
    assert (await client.get("/v1/schedules/x'%20OR%20'1'='1")).status_code == 404
    assert (await client.get("/v1/runs", params={"status": "COMPLETED' OR '1'='1"})).status_code == 422
    assert (await client.get("/v1/runs", params={"cursor": "1 OR 1=1"})).status_code == 422
    assert (await client.get("/v1/schedules")).json()["items"][0]["schedule_id"] == sid


@pytest.mark.parametrize("root", ["../../etc/passwd", "/etc/shadow", "C:\\Windows\\System32", "ROOT-001/../ROOT-002", "ROOT-001;rm -rf /",
                                  "$(whoami)", "ROOT 001", "ROOT-001\x00"])
async def test_raw_paths_and_shell_metacharacters_never_reach_the_registry(client, root):
    r = await client.post("/v1/schedules", json=base_request(root_ids=[root]))
    assert r.status_code == 422 and (await client.get("/v1/schedules")).json()["items"] == []


async def test_errors_do_not_leak_internals(client):
    r = await client.post("/v1/schedules", json=base_request(host_id="HOST-001", root_ids=["ROOT-999"]))
    assert r.status_code == 404 and "Traceback" not in r.text and "sqlite" not in r.text.lower()
    assert set(r.json()) == {"error"}


async def test_unhandled_exception_returns_generic_500(client):
    def boom(*a, **k):
        raise RuntimeError("secret internal detail /var/lib/x")
    client.app.state.c.service.list_schedules = boom
    transport = httpx.ASGITransport(app=client.app, raise_app_exceptions=False)  # observe the 500 the app really sends
    async with httpx.AsyncClient(transport=transport, base_url="http://t", headers=AUTH) as c2:
        r = await c2.get("/v1/schedules")
    assert r.status_code == 500 and "secret internal detail" not in r.text and r.json()["error"]["code"] == "INTERNAL_ERROR"


async def test_secrets_never_appear_in_logs_or_responses(client, caplog):
    caplog.set_level(logging.DEBUG)
    r = await client.post("/v1/schedules", json=base_request())
    await client.get("/v1/schedules", headers={"Authorization": "Bearer wrong-key-wrong-key-1"})
    await client.get("/ready")
    text = caplog.text + r.text
    assert KEY not in text and "wrong-key-wrong-key-1" not in text


async def test_response_does_not_expose_other_principals_data(client):
    await client.post("/v1/schedules", json=base_request(root_ids=["ROOT-003"]))
    alice = {"Authorization": "Bearer alice-secret-key-123456"}
    r = await client.get("/v1/runs", headers=alice)
    assert r.json()["items"] == []


# ------------------------------------------------------------ transport security
def test_remote_adapter_and_publisher_require_tls():
    with pytest.raises(ValueError):
        HttpAdapter("http://adapter.example.com")
    with pytest.raises(ValueError):
        HttpPublisher("http://downstream.example.com/hook")
    HttpAdapter("https://adapter.example.com")
    HttpAdapter("http://127.0.0.1:9000")  # loopback allowed for local development


def _req():
    return ScanExecutionRequest(run_id="RUN-1", attempt=1, schedule_id="S", schedule_revision=1, host_id="H", root_ids=["R"],
                                baseline_id="B", scheduled_at="2026-12-15T10:00:00Z", timeout_seconds=10)


def _adapter(handler):
    c = httpx.AsyncClient(transport=httpx.MockTransport(handler), base_url="https://adapter.test", headers={"Authorization": "Bearer t"})
    return HttpAdapter("https://adapter.test", client=c)


async def test_http_adapter_maps_errors_and_validates_payloads():
    ok = {"run_id": "RUN-1", "attempt": 1, "status": "COMPLETED", "counts": {"checked": 1, "unchanged": 1, "changed": 0, "errors": 0},
          "change_event_ids": [], "issues": [], "coverage_complete": True}
    assert (await _adapter(lambda r: httpx.Response(200, json=ok)).scan(_req())).status == "COMPLETED"
    with pytest.raises(AdapterTransientError):
        await _adapter(lambda r: httpx.Response(503)).scan(_req())
    with pytest.raises(AdapterTransientError):
        await _adapter(lambda r: httpx.Response(429)).scan(_req())
    with pytest.raises(AdapterError) as e:
        await _adapter(lambda r: httpx.Response(403)).scan(_req())
    assert not isinstance(e.value, AdapterTransientError)

    def down(_):
        raise httpx.ConnectError("refused")
    with pytest.raises(AdapterTransientError):
        await _adapter(down).scan(_req())
    with pytest.raises(Exception):  # schema violation from a misbehaving adapter is rejected, not trusted
        await _adapter(lambda r: httpx.Response(200, json={**ok, "surprise": 1})).scan(_req())
    assert await _adapter(lambda r: httpx.Response(200, json={"stopped": True})).cancel("RUN-1") is True
    assert await _adapter(lambda r: httpx.Response(200, json={"stopped": False})).cancel("RUN-1") is False
    assert await _adapter(lambda r: httpx.Response(500)).cancel("RUN-1") is False  # unconfirmed is never "cancelled"


async def test_http_adapter_sends_bearer_and_scoped_request_only():
    seen = {}

    def handler(request):
        seen["auth"], seen["body"] = request.headers.get("authorization"), request.content.decode()
        return httpx.Response(200, json={"state": "UNKNOWN"})
    await _adapter(handler).status("RUN-1")
    assert seen["auth"] == "Bearer t"
    ad = _adapter(lambda r: seen.update(body=r.content.decode()) or httpx.Response(500))
    with pytest.raises(AdapterTransientError):
        await ad.scan(_req())
    assert "path" not in seen["body"].lower() and set(__import__("json").loads(seen["body"])) == {
        "run_id", "attempt", "schedule_id", "schedule_revision", "host_id", "root_ids", "baseline_id", "scheduled_at", "timeout_seconds"}


async def test_http_publisher_sends_idempotency_key_and_raises_on_error():
    seen = {}

    def handler(request):
        seen["key"] = request.headers.get("idempotency-key")
        return httpx.Response(500 if seen.get("fail") else 204)
    pub = HttpPublisher("https://down.test/hook", client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
    await pub.publish({"x": 1}, "RUN-9")
    assert seen["key"] == "RUN-9"
    seen["fail"] = True
    with pytest.raises(RuntimeError):
        await pub.publish({"x": 1}, "RUN-9")

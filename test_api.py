"""HTTP-level integration tests against the real ASGI app (fake clock, manual ticks)."""
import asyncio
import json

import httpx
import pytest
import pytest_asyncio

from conftest import AUTH, FIX, KEY, T0, base_request, make_settings
from sss.adapters import Behavior, FixtureAdapter
from sss.api import create_app
from sss.clock import FakeClock
from sss.publisher import MemoryPublisher

pytestmark = pytest.mark.integration


class Api:
    def __init__(self, client, app, clock, adapter, publisher):
        self.http, self.app, self.clock, self.adapter, self.pub = client, app, clock, adapter, publisher

    @property
    def engine(self):
        return self.app.state.c.engine

    async def tick(self):
        await self.engine.tick()
        await self.engine.drain()
        await self.engine.tick()


@pytest_asyncio.fixture
async def api(tmp_path):
    clock, adapter, pub = FakeClock(T0), FixtureAdapter(), MemoryPublisher()
    app = create_app(make_settings(tmp_path), adapter=adapter, publisher=pub, clock=clock, start_engine=False)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://t", headers=AUTH) as c:
            yield Api(c, app, clock, adapter, pub)
        await adapter.aclose()


async def test_health_and_ready_need_no_auth(api):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="http://t") as c:
        assert (await c.get("/health")).json() == {"status": "ok"}
        r = await c.get("/ready")
        assert r.status_code == 503 and r.json()["checks"]["scheduler"] is False  # engine not started in this fixture


async def test_create_schedule_201_then_200_on_replay_then_409(api):
    r = await api.http.post("/v1/schedules", json=base_request())
    assert r.status_code == 201
    body = r.json()
    assert set(body) == {"schema_version", "schedule_id", "revision", "enabled", "next_run_at", "created_at"}
    assert body["next_run_at"] == "2026-12-15T10:00:00Z" and body["created_at"] == "2026-12-15T09:55:00Z"
    r2 = await api.http.post("/v1/schedules", json=base_request())
    assert r2.status_code == 200 and r2.json()["schedule_id"] == body["schedule_id"]
    r3 = await api.http.post("/v1/schedules", json=base_request(max_attempts=3))
    assert r3.status_code == 409 and r3.json()["error"]["code"] == "IDEMPOTENCY_CONFLICT"


@pytest.mark.parametrize("mutate,status", [
    (lambda d: d.update(extra=1), 422),
    (lambda d: d.pop("baseline_id"), 422),
    (lambda d: d.update(root_ids=["/etc/shadow"]), 422),
    (lambda d: d["trigger"].update(interval_seconds=59), 422),
    (lambda d: d.update(host_id="HOST-999"), 404),
    (lambda d: d.update(baseline_id="BL-404"), 404),
    (lambda d: d.update(baseline_id="BL-DRAFT"), 403),
])
async def test_invalid_and_unauthorized_requests_are_rejected_and_nothing_dispatched(api, mutate, status):
    d = base_request()
    mutate(d)
    r = await api.http.post("/v1/schedules", json=d)
    assert r.status_code == status
    await api.tick()
    assert api.adapter.calls == [] and (await api.http.get("/v1/schedules")).json()["items"] == []


async def test_malformed_json_and_wrong_types_are_422_without_echo(api):
    r = await api.http.post("/v1/schedules", content=b"{not json", headers={"content-type": "application/json"})
    assert r.status_code == 422
    secret = "SuperSecretValue123"
    r = await api.http.post("/v1/schedules", json=base_request(timeout_seconds=secret))
    assert r.status_code == 422 and secret not in r.text


async def test_auth_required_on_every_v1_route(api):
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=api.app), base_url="http://t") as c:
        for method, path in [("POST", "/v1/schedules"), ("GET", "/v1/schedules"), ("GET", "/v1/schedules/X"),
                             ("PATCH", "/v1/schedules/X"), ("POST", "/v1/schedules/X/runs"), ("GET", "/v1/runs"),
                             ("GET", "/v1/runs/X"), ("POST", "/v1/runs/X/cancel")]:
            r = await c.request(method, path)
            assert r.status_code == 401 and r.headers["www-authenticate"] == "Bearer", (method, path)
        r = await c.get("/v1/runs", headers={"Authorization": "Bearer wrong-wrong-wrong-key"})
        assert r.status_code == 401


async def test_full_lifecycle_over_http(api):
    sid = (await api.http.post("/v1/schedules", json=base_request())).json()["schedule_id"]
    got = (await api.http.get(f"/v1/schedules/{sid}")).json()
    assert got["host_id"] == "HOST-001" and got["trigger"]["start_at"] == "2026-12-15T10:00:00Z"
    api.clock.set(api.clock.now().replace(hour=10, minute=0, second=1))
    await api.tick()
    runs = (await api.http.get("/v1/runs", params={"schedule_id": sid})).json()["items"]
    assert len(runs) == 1
    run = (await api.http.get(f"/v1/runs/{runs[0]['run_id']}")).json()
    assert run["status"] == "COMPLETED" and run["counts"]["checked"] == 120 and run["coverage_complete"] is True
    assert run["scheduled_at"] == "2026-12-15T10:00:00Z" and len(run["change_event_ids"]) == 2
    assert set(run) == {"schema_version", "run_id", "schedule_id", "schedule_revision", "host_id", "root_ids", "baseline_id", "status",
                        "scheduled_at", "started_at", "finished_at", "attempts", "counts", "change_event_ids", "issues", "coverage_complete"}
    assert len(api.pub.delivered) == 1


async def test_patch_flow_and_revision_conflict(api):
    sid = (await api.http.post("/v1/schedules", json=base_request())).json()["schedule_id"]
    r = await api.http.patch(f"/v1/schedules/{sid}", json={"revision": 1, "enabled": False})
    assert r.status_code == 200 and r.json()["enabled"] is False and r.json()["next_run_at"] is None and r.json()["revision"] == 2
    assert (await api.http.patch(f"/v1/schedules/{sid}", json={"revision": 1, "enabled": True})).status_code == 409
    assert (await api.http.patch(f"/v1/schedules/{sid}", json={"revision": 2})).status_code == 422
    assert (await api.http.patch(f"/v1/schedules/{sid}", json={"revision": 2, "host_id": "HOST-002"})).status_code == 422
    assert (await api.http.patch("/v1/schedules/NOPE", json={"revision": 1, "enabled": True})).status_code == 404


async def test_manual_run_202_idempotency_header_and_body(api):
    sid = (await api.http.post("/v1/schedules", json=base_request())).json()["schedule_id"]
    r = await api.http.post(f"/v1/schedules/{sid}/runs", headers={**AUTH, "Idempotency-Key": "K1"})
    assert r.status_code == 202 and r.json()["status"] == "QUEUED"
    r2 = await api.http.post(f"/v1/schedules/{sid}/runs", json={"request_id": "K1"})
    assert r2.status_code == 202 and r2.json()["run_id"] == r.json()["run_id"]
    assert (await api.http.post(f"/v1/schedules/{sid}/runs")).status_code == 422  # key required
    assert (await api.http.post(f"/v1/schedules/{sid}/runs", json={"request_id": "A"}, headers={**AUTH, "Idempotency-Key": "B"})).status_code == 422
    await api.tick()
    assert (await api.http.get(f"/v1/runs/{r.json()['run_id']}")).json()["status"] == "COMPLETED"


async def test_cancel_endpoint_for_queued_run(api):
    sid = (await api.http.post("/v1/schedules", json=base_request())).json()["schedule_id"]
    rid = (await api.http.post(f"/v1/schedules/{sid}/runs", headers={**AUTH, "Idempotency-Key": "K"})).json()["run_id"]
    r = await api.http.post(f"/v1/runs/{rid}/cancel")
    assert r.status_code == 202 and r.json()["status"] == "CANCELLED"


async def test_tenant_isolation_between_principals(api):
    sid = (await api.http.post("/v1/schedules", json=base_request(root_ids=["ROOT-003"]))).json()["schedule_id"]
    alice = {"Authorization": "Bearer alice-secret-key-123456"}
    assert (await api.http.get(f"/v1/schedules/{sid}", headers=alice)).status_code == 403
    assert (await api.http.get("/v1/schedules", headers=alice)).json()["items"] == []
    assert (await api.http.post(f"/v1/schedules/{sid}/runs", headers={**alice, "Idempotency-Key": "z"})).status_code == 403
    bob = {"Authorization": "Bearer bob-secret-key-1234567"}
    assert (await api.http.post("/v1/schedules", json=base_request(), headers=bob)).status_code == 403


async def test_oversized_body_is_rejected(api):
    big = base_request(request_id="x" * 70000)
    r = await api.http.post("/v1/schedules", content=json.dumps(big), headers={"content-type": "application/json"})
    assert r.status_code == 413


async def test_unknown_route_and_method(api):
    assert (await api.http.get("/v1/nothing")).status_code == 404
    assert (await api.http.delete("/v1/schedules")).status_code == 405


async def test_openapi_is_published(api):
    spec = (await api.http.get("/openapi.json")).json()
    assert {"/v1/schedules", "/v1/schedules/{schedule_id}", "/v1/schedules/{schedule_id}/runs", "/v1/runs", "/v1/runs/{run_id}",
            "/health", "/ready"} <= set(spec["paths"])


async def test_live_engine_end_to_end_with_real_clock(tmp_path):
    """Real scheduler loop, real clock: manual trigger is dispatched promptly and result is published."""
    pub = MemoryPublisher()
    s = make_settings(tmp_path, tick_interval=0.05, timeout_scale=1.0)
    app = create_app(s, adapter=FixtureAdapter(default=Behavior(delay=0.02)), publisher=pub)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t", headers=AUTH) as c:
            sid = (await c.post("/v1/schedules", json=base_request(enabled=False))).json()["schedule_id"]
            rid = (await c.post(f"/v1/schedules/{sid}/runs", headers={**AUTH, "Idempotency-Key": "live"})).json()["run_id"]
            for _ in range(100):
                st = (await c.get(f"/v1/runs/{rid}")).json()["status"]
                if st == "COMPLETED":
                    break
                await asyncio.sleep(0.05)
            assert st == "COMPLETED"
            for _ in range(60):
                if pub.delivered:
                    break
                await asyncio.sleep(0.05)
            assert [d[0] for d in pub.delivered] == [rid]
            assert (await c.get("/ready")).status_code == 200

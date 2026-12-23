import asyncio

import pytest

from conftest import base_request
from sss.errors import Conflict, Forbidden, NotFound, Unprocessable
from sss.models import ManualRunRequest, SchedulePatchRequest, ScanScheduleRequest


def req(**over):
    return ScanScheduleRequest.model_validate(base_request(**over))


async def test_create_returns_spec_response(stack):
    out, created = await stack.service.create_schedule("demo", req())
    assert created
    d = out.model_dump()
    assert set(d) == {"schema_version", "schedule_id", "revision", "enabled", "next_run_at", "created_at"}
    assert d["revision"] == 1 and d["enabled"] is True
    assert d["next_run_at"] == "2026-12-15T10:00:00Z" and d["created_at"] == "2026-12-15T09:55:00Z"  # spec example


async def test_disabled_schedule_has_null_next_run(stack):
    out, _ = await stack.service.create_schedule("demo", req(enabled=False))
    assert out.next_run_at is None
    stack.at(11)
    await stack.pump()
    assert stack.runs() == []  # disabled => never dispatched


async def test_next_run_is_next_grid_slot_when_start_is_in_the_past(stack):
    stack.at(10, 20)
    out, _ = await stack.service.create_schedule("demo", req())
    assert out.next_run_at == "2026-12-15T11:00:00Z"


async def test_identical_replay_returns_original_200_semantics(stack):
    a, c1 = await stack.service.create_schedule("demo", req())
    b, c2 = await stack.service.create_schedule("demo", req(root_ids=["ROOT-001"]))
    assert c1 is True and c2 is False and a.schedule_id == b.schedule_id
    assert len(stack.repo.list_schedules(None, 10)) == 1


async def test_conflicting_reuse_is_409(stack):
    await stack.service.create_schedule("demo", req())
    with pytest.raises(Conflict) as e:
        await stack.service.create_schedule("demo", req(max_attempts=3))
    assert e.value.status_code == 409 and e.value.code == "IDEMPOTENCY_CONFLICT"


async def test_replay_equivalence_ignores_root_order_and_utc_spelling(stack):
    r1 = base_request(root_ids=["ROOT-001", "ROOT-002"])
    r2 = base_request(root_ids=["ROOT-002", "ROOT-001"])
    r2["trigger"]["start_at"] = "2026-12-15T10:00:00+00:00"
    a, _ = await stack.service.create_schedule("demo", ScanScheduleRequest.model_validate(r1))
    b, created = await stack.service.create_schedule("demo", ScanScheduleRequest.model_validate(r2))
    assert not created and a.schedule_id == b.schedule_id


async def test_idempotency_key_is_per_principal(stack):
    a, _ = await stack.service.create_schedule("demo", req())
    b, created = await stack.service.create_schedule("alice", req())
    assert created and a.schedule_id != b.schedule_id


async def test_concurrent_identical_requests_create_one_schedule(stack):
    results = await asyncio.gather(*[stack.service.create_schedule("demo", req()) for _ in range(8)])
    assert len({r[0].schedule_id for r in results}) == 1
    assert sum(1 for r in results if r[1]) == 1


@pytest.mark.parametrize("over,exc,code", [
    (dict(host_id="HOST-999"), NotFound, "HOST_NOT_FOUND"),
    (dict(root_ids=["ROOT-999"]), NotFound, "ROOT_NOT_FOUND"),
    (dict(root_ids=["ROOT-101"]), NotFound, "ROOT_NOT_FOUND"),          # root exists, but on another host
    (dict(baseline_id="BL-404"), NotFound, "BASELINE_NOT_FOUND"),
    (dict(baseline_id="BL-DRAFT"), Forbidden, "SCOPE_INCOMPATIBLE"),     # not approved
    (dict(baseline_id="BL-002"), Forbidden, "SCOPE_INCOMPATIBLE"),       # approved for another host
    (dict(root_ids=["ROOT-001", "ROOT-003"], baseline_id="BL-DRAFT"), Forbidden, "SCOPE_INCOMPATIBLE"),
])
async def test_scope_is_validated_against_registry(stack, over, exc, code):
    with pytest.raises(exc) as e:
        await stack.service.create_schedule("demo", req(**over))
    assert e.value.code == code
    assert stack.repo.list_schedules(None, 10) == []  # nothing persisted, nothing dispatchable


async def test_unauthorized_principal_is_forbidden(stack):
    with pytest.raises(Forbidden):
        await stack.service.create_schedule("alice", req(host_id="HOST-002", root_ids=["ROOT-101"], baseline_id="BL-002"))
    with pytest.raises(Forbidden):
        await stack.service.create_schedule("alice", req(root_ids=["ROOT-003"]))  # alice lacks ROOT-003
    with pytest.raises(Forbidden):
        await stack.service.create_schedule("nobody", req())


async def test_get_and_list_respect_authorization(stack):
    mine, _ = await stack.service.create_schedule("demo", req(request_id="a", root_ids=["ROOT-003"]))
    ok, _ = await stack.service.create_schedule("demo", req(request_id="b", root_ids=["ROOT-001"]))
    with pytest.raises(Forbidden):
        await stack.service.get_schedule("alice", mine.schedule_id)
    with pytest.raises(NotFound):
        await stack.service.get_schedule("alice", "SCH-NOPE")
    listed = await stack.service.list_schedules("alice", 50, None)
    assert [i.schedule_id for i in listed.items] == [ok.schedule_id]
    assert len((await stack.service.list_schedules("demo", 50, None)).items) == 2


async def test_pagination_cursor(stack):
    for i in range(5):
        await stack.service.create_schedule("demo", req(request_id=f"r{i}"))
    p1 = await stack.service.list_schedules("demo", 2, None)
    p2 = await stack.service.list_schedules("demo", 2, p1.next_cursor)
    p3 = await stack.service.list_schedules("demo", 2, p2.next_cursor)
    ids = [i.schedule_id for p in (p1, p2, p3) for i in p.items]
    assert len(ids) == 5 and len(set(ids)) == 5
    with pytest.raises(Unprocessable):
        await stack.service.list_schedules("demo", 2, "abc")


async def test_patch_requires_matching_revision_and_bumps_it(stack):
    s, _ = await stack.service.create_schedule("demo", req())
    v = await stack.service.patch_schedule("demo", s.schedule_id, SchedulePatchRequest(revision=1, timeout_seconds=120))
    assert v.revision == 2 and v.timeout_seconds == 120
    with pytest.raises(Conflict) as e:
        await stack.service.patch_schedule("demo", s.schedule_id, SchedulePatchRequest(revision=1, timeout_seconds=60))
    assert e.value.code == "REVISION_CONFLICT"


async def test_noop_patch_does_not_bump_revision(stack):
    s, _ = await stack.service.create_schedule("demo", req())
    v = await stack.service.patch_schedule("demo", s.schedule_id, SchedulePatchRequest(revision=1, timeout_seconds=300))
    assert v.revision == 1


async def test_patch_is_authorized(stack):
    s, _ = await stack.service.create_schedule("demo", req(root_ids=["ROOT-003"]))
    with pytest.raises(Forbidden):
        await stack.service.patch_schedule("alice", s.schedule_id, SchedulePatchRequest(revision=1, enabled=False))


async def test_disable_then_enable_recomputes_due_time_without_replaying_gap(stack):
    s, _ = await stack.service.create_schedule("demo", req())
    v = await stack.service.patch_schedule("demo", s.schedule_id, SchedulePatchRequest(revision=1, enabled=False))
    assert v.enabled is False and v.next_run_at is None
    stack.at(13, 20)  # three slots pass while disabled
    await stack.pump()
    assert stack.runs() == []
    v = await stack.service.patch_schedule("demo", s.schedule_id, SchedulePatchRequest(revision=2, enabled=True))
    assert v.next_run_at == "2026-12-15T14:00:00Z" and v.revision == 3


async def test_trigger_change_reanchors_schedule(stack):
    s, _ = await stack.service.create_schedule("demo", req())
    v = await stack.service.patch_schedule("demo", s.schedule_id, SchedulePatchRequest.model_validate(
        {"revision": 1, "trigger": {"kind": "INTERVAL", "interval_seconds": 600, "start_at": "2026-12-15T09:00:00Z"}}))
    assert v.next_run_at == "2026-12-15T10:00:00Z" and v.trigger["interval_seconds"] == 600


async def test_disabling_cancels_queued_runs(stack):
    s, _ = await stack.service.create_schedule("demo", req())
    stack.at(10, 0, 1)
    stack.repo.materialize_due(stack.clock.now(), 30, 100, 100)  # queued, not yet dispatched
    await stack.service.patch_schedule("demo", s.schedule_id, SchedulePatchRequest(revision=1, enabled=False))
    (run,) = stack.runs()
    assert run["status"] == "CANCELLED"


async def test_manual_trigger_idempotency_and_isolation(stack):
    s, _ = await stack.service.create_schedule("demo", req())
    a, c1 = await stack.service.trigger_manual("demo", s.schedule_id, "M-1")
    b, c2 = await stack.service.trigger_manual("demo", s.schedule_id, "M-1")
    c, c3 = await stack.service.trigger_manual("demo", s.schedule_id, "M-2")
    assert (c1, c2, c3) == (True, False, True) and a.run_id == b.run_id != c.run_id
    assert a.status.value == "QUEUED" and a.scheduled_at == "2026-12-15T09:55:00Z"  # server-assigned
    other, _ = await stack.service.create_schedule("demo", req(request_id="other"))
    with pytest.raises(Conflict):
        await stack.service.trigger_manual("demo", other.schedule_id, "M-1")


async def test_manual_trigger_needs_key_and_authorization(stack):
    s, _ = await stack.service.create_schedule("demo", req(root_ids=["ROOT-003"]))
    with pytest.raises(Unprocessable):
        await stack.service.trigger_manual("demo", s.schedule_id, None)
    with pytest.raises(Forbidden):
        await stack.service.trigger_manual("alice", s.schedule_id, "K")
    with pytest.raises(NotFound):
        await stack.service.trigger_manual("demo", "SCH-NOPE", "K")


async def test_concurrent_manual_triggers_make_one_run(stack):
    s, _ = await stack.service.create_schedule("demo", req())
    res = await asyncio.gather(*[stack.service.trigger_manual("demo", s.schedule_id, "SAME") for _ in range(10)])
    assert len({r[0].run_id for r in res}) == 1 and sum(1 for r in res if r[1]) == 1


async def test_manual_trigger_queue_full_is_503(make_stack):
    st = make_stack(max_queue_size=1)
    s = await st.create()
    await st.service.trigger_manual("demo", s.schedule_id, "A")
    from sss.errors import ServiceUnavailable
    with pytest.raises(ServiceUnavailable):
        await st.service.trigger_manual("demo", s.schedule_id, "B")


async def test_list_runs_filters_and_validates_status(stack):
    s = await stack.create()
    await stack.service.trigger_manual("demo", s.schedule_id, "A")
    assert len((await stack.service.list_runs("demo", 10, None, s.schedule_id, "QUEUED")).items) == 1
    assert (await stack.service.list_runs("demo", 10, None, s.schedule_id, "COMPLETED")).items == []
    with pytest.raises(Unprocessable):
        await stack.service.list_runs("demo", 10, None, None, "BOGUS")
    with pytest.raises(NotFound):
        await stack.service.get_run("demo", "RUN-NOPE")

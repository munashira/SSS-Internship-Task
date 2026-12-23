"""Dispatch, retries, timeouts, overlap, recovery, misfires and outbox behaviour (fake clock, fixture adapter)."""
import asyncio
import json

import pytest

from conftest import Stack
from sss.adapters import Behavior, FixtureAdapter
from sss.models import SchedulePatchRequest


def run_of(st, i=0):
    rows = st.runs()
    rows.sort(key=lambda r: r["seq"])
    return rows[i]


def issues(row):
    return {i["code"] for i in json.loads(row["issues_json"])}


async def due(st, **over):
    s = await st.create(**over)
    st.at(10, 0, 1)
    return s


# ------------------------------------------------------------------ outcomes
async def test_completed_run_matches_spec_example_shape(stack):
    await due(stack)
    await stack.pump()
    r = run_of(stack)
    assert r["status"] == "COMPLETED" and r["attempts"] == 1
    assert json.loads(r["counts_json"]) == {"checked": 120, "unchanged": 118, "changed": 2, "errors": 0}
    assert len(json.loads(r["change_event_ids_json"])) == 2 and r["coverage_complete"] == 1
    out = (await stack.service.get_run("demo", r["run_id"])).model_dump(mode="json")
    assert out["scheduled_at"] == "2026-12-15T10:00:00Z" and out["started_at"] == "2026-12-15T10:00:01Z"
    assert out["schedule_revision"] == 1 and out["issues"] == []


async def test_next_run_stays_on_the_grid_after_a_run(stack):
    s = await due(stack)
    await stack.pump()
    assert (await stack.service.get_schedule("demo", s.schedule_id)).next_run_at == "2026-12-15T11:00:00Z"


async def test_run_captures_schedule_revision_at_dispatch(stack):
    s = await stack.create()
    await stack.service.patch_schedule("demo", s.schedule_id, SchedulePatchRequest(revision=1, max_attempts=3))
    stack.at(10, 0, 1)
    await stack.pump()
    assert run_of(stack)["schedule_revision"] == 2


async def test_partial_result_has_incomplete_coverage(make_stack):
    st = make_stack(adapter=FixtureAdapter(script=[Behavior(kind="partial", checked=75, changed=1, errors=3)]))
    await due(st)
    await st.pump()
    r = run_of(st)
    assert r["status"] == "PARTIAL" and r["coverage_complete"] == 0
    assert "ROOT_ACCESS_DENIED" in issues(r) and json.loads(r["counts_json"])["errors"] == 3


async def test_failed_run_has_null_counts_and_no_events(make_stack):
    st = make_stack(adapter=FixtureAdapter(script=[Behavior(kind="fail", issue_code="DISK_ERROR")]))
    await due(st)
    await st.pump()
    r = run_of(st)
    assert r["status"] == "FAILED" and r["counts_json"] is None and json.loads(r["change_event_ids_json"]) == []
    assert r["attempts"] == 1  # non-retryable: no second attempt


async def test_invalid_adapter_result_is_never_reported_as_success(make_stack):
    st = make_stack(adapter=FixtureAdapter(script=[Behavior(kind="invalid")]))
    await due(st)
    await st.pump()
    r = run_of(st)
    assert r["status"] == "FAILED" and "ADAPTER_RESULT_INVALID" in issues(r) and r["counts_json"] is None


async def test_adapter_fatal_error_fails_without_retry(make_stack):
    st = make_stack(adapter=FixtureAdapter(script=[Behavior(kind="raise_fatal")]))
    await due(st)
    await st.pump()
    r = run_of(st)
    assert r["status"] == "FAILED" and r["attempts"] == 1 and "ADAPTER_REJECTED" in issues(r)


# ------------------------------------------------------------------- retries
async def test_transient_failure_retries_with_same_run_id_and_incrementing_attempt(make_stack):
    ad = FixtureAdapter(script=[Behavior(kind="fail", retryable=True, issue_code="IO_BUSY"), Behavior(kind="complete")])
    st = make_stack(adapter=ad)
    await due(st)
    await st.pump()
    r = run_of(st)
    assert r["status"] == "COMPLETED" and r["attempts"] == 2
    assert [(c.run_id, c.attempt) for c in ad.calls] == [(r["run_id"], 1), (r["run_id"], 2)]
    assert len(st.runs()) == 1


async def test_retries_are_bounded_by_max_attempts(make_stack):
    ad = FixtureAdapter(default=Behavior(kind="fail", retryable=True, issue_code="IO_BUSY"))
    st = make_stack(adapter=ad)
    await due(st, max_attempts=3)
    await st.pump()
    r = run_of(st)
    assert r["status"] == "FAILED" and r["attempts"] == 3 and len(ad.calls) == 3
    assert {"IO_BUSY", "RETRIES_EXHAUSTED"} <= issues(r)


async def test_max_attempts_one_means_no_retry(make_stack):
    ad = FixtureAdapter(default=Behavior(kind="fail", retryable=True, issue_code="IO_BUSY"))
    st = make_stack(adapter=ad)
    await due(st, max_attempts=1)
    await st.pump()
    assert len(ad.calls) == 1 and run_of(st)["status"] == "FAILED"


async def test_backoff_is_exponential_and_capped(make_stack):
    ad = FixtureAdapter(default=Behavior(kind="fail", retryable=True))
    st = make_stack(adapter=ad, retry_backoff_base=5.0, retry_backoff_max=7.0)
    await due(st, max_attempts=3)
    before = st.clock.now()
    await st.engine.tick(); await st.engine.drain()
    assert (st.clock.now() - before).total_seconds() == 5.0 + 7.0  # 5s, then min(10, cap 7)


async def test_transient_adapter_exception_is_retried_then_locks_reconciled(make_stack):
    ad = FixtureAdapter(script=[Behavior(kind="raise_transient"), Behavior(kind="raise_transient")])
    st = make_stack(adapter=ad)
    await due(st)
    await st.pump()
    r = run_of(st)
    assert r["status"] == "FAILED" and r["attempts"] == 2 and "ADAPTER_UNAVAILABLE" in issues(r)
    assert st.db.one("SELECT COUNT(*) n FROM root_locks")["n"] == 0  # adapter confirmed idle => lock released by reconcile


# ------------------------------------------------------------------ timeouts
async def test_timeout_yields_timed_out_with_null_counts(make_stack):
    st = make_stack(adapter=FixtureAdapter(script=[Behavior(kind="hang")]))
    await due(st, max_attempts=1, timeout_seconds=10)
    await st.pump()
    r = run_of(st)
    assert r["status"] == "TIMED_OUT" and r["counts_json"] is None and "ATTEMPT_TIMEOUT" in issues(r)
    assert st.db.one("SELECT COUNT(*) n FROM root_locks")["n"] == 0


async def test_timeout_is_retried_when_adapter_confirms_stop(make_stack):
    st = make_stack(adapter=FixtureAdapter(script=[Behavior(kind="hang"), Behavior(kind="complete")]))
    await due(st, max_attempts=2, timeout_seconds=10)
    await st.pump()
    r = run_of(st)
    assert r["status"] == "COMPLETED" and r["attempts"] == 2


async def test_unconfirmed_stop_keeps_root_locked_until_adapter_confirms(make_stack):
    ad = FixtureAdapter(script=[Behavior(kind="hang", cancel_confirms=False)])
    st = make_stack(adapter=ad)
    s1 = await due(st, max_attempts=3, request_id="A", timeout_seconds=10)
    await st.pump()
    r = run_of(st)
    assert r["status"] == "TIMED_OUT" and r["attempts"] == 1 and "CANCEL_UNCONFIRMED" in issues(r)  # no retry on top of a live scan
    assert st.db.one("SELECT COUNT(*) n FROM root_locks")["n"] == 1
    # a different schedule on the same root must not start an overlapping scan
    await st.create(request_id="B", root_ids=["ROOT-001-ALIAS"])
    (await st.service.trigger_manual("demo", s1.schedule_id, "M"))
    await st.pump()
    assert {x["status"] for x in st.runs() if x["trigger_kind"] == "MANUAL"} == {"SKIPPED"}
    ad.set_cancel_confirms(r["run_id"], True)  # adapter finally confirms it stopped
    await st.pump()
    assert st.db.one("SELECT COUNT(*) n FROM root_locks")["n"] == 0


# ------------------------------------------------------------ overlap / dedupe
async def test_overlapping_roots_via_alias_are_skipped_not_scanned_twice(make_stack):
    ad = FixtureAdapter(default=Behavior(delay=0.05))
    st = make_stack(adapter=ad)
    await st.create(request_id="A", root_ids=["ROOT-001"])
    await st.create(request_id="B", root_ids=["ROOT-001-ALIAS"])  # same canonical path => same lock
    st.at(10, 0, 1)
    await st.pump()
    statuses = sorted(r["status"] for r in st.runs())
    assert statuses == ["COMPLETED", "SKIPPED"] and len(ad.executions) == 1
    skipped = [r for r in st.runs() if r["status"] == "SKIPPED"][0]
    assert "ROOT_OVERLAP" in issues(skipped) and skipped["counts_json"] is None


async def test_windows_aliases_with_case_and_separators_share_a_lock(make_stack):
    ad = FixtureAdapter(default=Behavior(delay=0.05))
    st = make_stack(adapter=ad)
    base = dict(host_id="HOST-002", baseline_id="BL-002")
    await st.create(request_id="A", root_ids=["ROOT-101"], **base)
    await st.create(request_id="B", root_ids=["ROOT-101-ALIAS"], **base)
    st.at(10, 0, 1)
    await st.pump()
    assert sorted(r["status"] for r in st.runs()) == ["COMPLETED", "SKIPPED"]


async def test_run_still_in_progress_when_next_slot_arrives_is_skipped(make_stack):
    ad = FixtureAdapter(script=[Behavior(kind="hang")])
    st = make_stack(adapter=ad, timeout_scale=1.0)
    await st.create(timeout_seconds=3600)
    st.at(10, 0, 1)
    await st.engine.tick()
    await asyncio.sleep(0.02)  # scan 1 is running
    st.at(11, 0, 1)
    await st.engine.tick()
    rows = sorted(st.runs(), key=lambda r: r["seq"])
    assert [r["status"] for r in rows] == ["RUNNING", "SKIPPED"] and len(ad.executions) == 1


async def test_concurrency_is_bounded(make_stack):
    ad = FixtureAdapter(default=Behavior(delay=0.05))
    st = make_stack(adapter=ad, max_concurrent_scans=1)
    for i, root in enumerate(["ROOT-001", "ROOT-002", "ROOT-003"]):
        await st.create(request_id=f"R{i}", root_ids=[root])
    st.at(10, 0, 1)
    await st.pump(4)
    assert ad.max_concurrent_seen == 1 and sorted(r["status"] for r in st.runs()) == ["COMPLETED"] * 3


async def test_same_slot_never_creates_two_runs(stack):
    s = await due(stack)
    row = stack.repo.get_schedule(s.schedule_id)
    stack.repo.materialize_due(stack.clock.now(), 30, 100, 100)
    stack.db.query("SELECT 1")
    with stack.db.tx() as c:  # simulate a crash that lost the next_run_at update
        c.execute("UPDATE schedules SET next_run_at=? WHERE schedule_id=?", (row["next_run_at"], s.schedule_id))
    stack.repo.materialize_due(stack.clock.now(), 30, 100, 100)
    assert len(stack.runs()) == 1


async def test_backpressure_leaves_slots_untouched_when_queue_full(make_stack):
    st = make_stack(max_queue_size=2)
    for i, root in enumerate(["ROOT-001", "ROOT-002", "ROOT-003"]):
        await st.create(request_id=f"R{i}", root_ids=[root])
    st.at(10, 0, 1)
    st.repo.materialize_due(st.clock.now(), 30, 2, 100)
    assert st.repo.queue_depth() == 2
    pending = st.db.query("SELECT * FROM schedules WHERE next_run_at <= ?", ("2026-12-15T10:00:01.000000Z",))
    assert len(pending) == 1  # one schedule still waiting for capacity


async def test_scope_revoked_after_creation_blocks_dispatch(stack):
    await due(stack)
    stack.registry._baselines["BL-001"]["approved"] = False  # baseline withdrawn in the registry
    await stack.pump()
    r = run_of(stack)
    assert r["status"] == "FAILED" and "SCOPE_NO_LONGER_VALID" in issues(r) and stack.adapter.calls == []


# ------------------------------------------------------------------ misfires
async def test_restart_with_run_once_runs_exactly_one_catch_up(make_stack, tmp_path):
    db = str(tmp_path / "shared.db")
    a = make_stack(db_path=db)
    await a.create(misfire_policy="RUN_ONCE")
    await a.aclose()
    ad = FixtureAdapter()
    b = make_stack(db_path=db, adapter=ad, clock=a.clock)
    b.at(12, 30)
    await b.pump()
    rows = b.runs()
    assert len(rows) == 1 and rows[0]["status"] == "COMPLETED" and rows[0]["scheduled_at"].startswith("2026-12-15T12:00:00")
    assert "MISFIRE_COALESCED" in issues(rows[0])
    assert b.repo.get_schedule(rows[0]["schedule_id"])["next_run_at"].startswith("2026-12-15T13:00:00")
    await b.pump()
    assert len(b.runs()) == 1  # deterministic: not replayed again


async def test_restart_with_skip_runs_nothing_and_records_one_skip(make_stack, tmp_path):
    db = str(tmp_path / "shared2.db")
    a = make_stack(db_path=db)
    await a.create(misfire_policy="SKIP")
    await a.aclose()
    ad = FixtureAdapter()
    b = make_stack(db_path=db, adapter=ad, clock=a.clock)
    b.at(12, 30)
    await b.pump()
    (r,) = b.runs()
    assert r["status"] == "SKIPPED" and "MISFIRE_SKIPPED" in issues(r) and ad.calls == []
    assert b.repo.get_schedule(r["schedule_id"])["next_run_at"].startswith("2026-12-15T13:00:00")


async def test_skip_still_runs_the_slot_that_is_on_time(make_stack):
    st = make_stack()
    await st.create(misfire_policy="SKIP")
    st.at(12, 0, 5)
    await st.pump()
    assert sorted(r["status"] for r in st.runs()) == ["COMPLETED", "SKIPPED"]


# ------------------------------------------------------------------ recovery
async def _crash_midflight(make_stack, tmp_path, name, adapter, **settings):
    db = str(tmp_path / name)
    a = make_stack(db_path=db, adapter=adapter, **settings)
    await a.create(**{k: v for k, v in settings.items() if k == "max_attempts"})
    a.at(10, 0, 1)
    await a.engine.tick()  # claims + starts executing
    await asyncio.sleep(0.02)
    await a.engine.stop()  # "process dies": run stays RUNNING, lock held
    rid = run_of(a)["run_id"]
    assert run_of(a)["status"] == "RUNNING"
    return db, a, rid


async def test_recovery_collects_result_the_adapter_finished_while_we_were_down(make_stack, tmp_path):
    ad = FixtureAdapter(default=Behavior(delay=0.05))
    db, a, rid = await _crash_midflight(make_stack, tmp_path, "c1.db", ad)
    await asyncio.sleep(0.15)  # adapter finishes on its own
    b = make_stack(db_path=db, adapter=ad, clock=a.clock)
    await b.engine.tick()
    assert run_of(b)["status"] == "RUNNING"  # lease not yet expired: nobody steals a live run
    b.clock.advance(31)
    await b.pump()
    r = run_of(b)
    assert r["status"] == "COMPLETED" and r["run_id"] == rid and len(ad.executions) == 1  # no duplicate execution


async def test_recovery_requeues_when_adapter_lost_the_run(make_stack, tmp_path):
    ad1 = FixtureAdapter(default=Behavior(delay=5))
    db, a, rid = await _crash_midflight(make_stack, tmp_path, "c2.db", ad1, max_attempts=2)
    ad2 = FixtureAdapter()  # fresh adapter has no memory of the run
    b = make_stack(db_path=db, adapter=ad2, clock=a.clock)
    b.clock.advance(31)
    await b.pump(2)
    r = run_of(b)
    assert r["status"] == "COMPLETED" and r["run_id"] == rid and r["attempts"] == 2
    assert [(c.run_id, c.attempt) for c in ad2.calls] == [(rid, 2)]
    assert len(b.runs()) == 1


async def test_recovery_fails_run_when_lost_and_no_attempts_left(make_stack, tmp_path):
    ad1 = FixtureAdapter(default=Behavior(delay=5))
    db, a, rid = await _crash_midflight(make_stack, tmp_path, "c3.db", ad1, max_attempts=1)
    b = make_stack(db_path=db, adapter=FixtureAdapter(), clock=a.clock)
    b.clock.advance(31)
    await b.pump()
    r = run_of(b)
    assert r["status"] == "FAILED" and "RUN_LOST" in issues(r) and b.adapter.calls == []


async def test_recovery_leaves_in_deadline_run_alone_and_extends_lease(make_stack, tmp_path):
    ad = FixtureAdapter(default=Behavior(kind="hang"))
    db, a, rid = await _crash_midflight(make_stack, tmp_path, "c4.db", ad, timeout_scale=1.0)
    b = make_stack(db_path=db, adapter=ad, clock=a.clock, timeout_scale=1.0)
    b.clock.advance(31)  # lease expired, but the 300 s deadline has not
    await b.engine.tick()
    r = run_of(b)
    assert r["status"] == "RUNNING" and r["lease_expires_at"] > "2026-12-15T10:00:31"
    b.clock.advance(400)  # now beyond the deadline: stop must be confirmed before closing
    await b.pump()
    assert run_of(b)["status"] == "TIMED_OUT"


async def test_reconcile_never_guesses_when_adapter_is_unreachable(make_stack, tmp_path):
    ad = FixtureAdapter(default=Behavior(kind="hang"))
    db, a, rid = await _crash_midflight(make_stack, tmp_path, "c5.db", ad, timeout_scale=1.0)

    class Down(FixtureAdapter):
        async def status(self, run_id):
            raise ConnectionError("down")

    b = make_stack(db_path=db, adapter=Down(), clock=a.clock, timeout_scale=1.0)
    b.clock.advance(31)
    await b.engine.tick()
    r = run_of(b)
    assert r["status"] == "RUNNING"  # state unknown => stays RUNNING, lock kept
    assert b.db.one("SELECT COUNT(*) n FROM root_locks")["n"] == 1


# -------------------------------------------------------------- cancellation
async def test_cancel_queued_run(stack):
    s = await stack.create()
    acc, _ = await stack.service.trigger_manual("demo", s.schedule_id, "K")
    out, how = await stack.service.cancel_run("demo", acc.run_id)
    assert how == "cancelled" and out.status.value == "CANCELLED"
    await stack.pump()
    assert stack.adapter.calls == []


async def test_cancel_running_run_requires_adapter_confirmation(make_stack):
    ad = FixtureAdapter(script=[Behavior(kind="hang")])
    st = make_stack(adapter=ad, timeout_scale=1.0)
    s = await st.create(timeout_seconds=3600)
    acc, _ = await st.service.trigger_manual("demo", s.schedule_id, "K")
    await st.engine.tick()
    await asyncio.sleep(0.02)
    _, how = await st.service.cancel_run("demo", acc.run_id)
    assert how == "requested"
    await st.engine.drain()
    r = run_of(st)
    assert r["status"] == "CANCELLED" and r["counts_json"] is None


async def test_cancel_not_claimed_when_adapter_cannot_confirm(make_stack):
    ad = FixtureAdapter(script=[Behavior(kind="hang", cancel_confirms=False)])
    st = make_stack(adapter=ad, timeout_scale=0.05)
    s = await st.create(timeout_seconds=10)
    acc, _ = await st.service.trigger_manual("demo", s.schedule_id, "K")
    await st.engine.tick()
    await asyncio.sleep(0.02)
    await st.service.cancel_run("demo", acc.run_id)
    await asyncio.sleep(0.05)
    assert run_of(st)["status"] == "RUNNING"  # "Do not claim cancellation if execution remains unconfirmed"
    await st.engine.drain()
    assert run_of(st)["status"] == "TIMED_OUT"


# -------------------------------------------------------------------- outbox
async def test_result_is_persisted_before_notification_and_outbox_is_durable(stack):
    stack.publisher.fail_next = 100  # downstream is down
    await due(stack)
    await stack.pump()
    r = run_of(stack)
    assert r["status"] == "COMPLETED" and stack.publisher.delivered == []
    assert stack.repo.outbox_stats() == {"pending": 1, "delivered": 0}


async def test_outbox_retries_with_backoff_and_stable_run_id(stack):
    stack.publisher.fail_next = 2
    await due(stack)
    await stack.pump()
    for _ in range(6):
        stack.clock.advance(10)
        await stack.engine.tick()
    assert stack.repo.outbox_stats() == {"pending": 0, "delivered": 1}
    (delivery_id, payload), = stack.publisher.delivered
    assert delivery_id == run_of(stack)["run_id"] == payload["run"]["run_id"]
    assert payload["event_type"] == "SCAN_RUN_FINISHED" and "change_event_ids" in payload["run"]
    assert len(stack.adapter.executions) == 1  # delivery retries never re-run the scan


async def test_backoff_delays_the_next_delivery_attempt(stack):
    stack.publisher.fail_next = 1
    await due(stack)
    await stack.pump()
    await stack.engine.tick()
    assert stack.publisher.delivered == []  # still inside backoff window
    stack.clock.advance(2.5)
    await stack.engine.tick()
    assert len(stack.publisher.delivered) == 1


async def test_outbox_survives_restart(make_stack, tmp_path):
    db = str(tmp_path / "ob.db")
    a = make_stack(db_path=db)
    a.publisher.fail_next = 100
    await a.create()
    a.at(10, 0, 1)
    await a.pump()
    await a.aclose()
    b = make_stack(db_path=db, clock=a.clock)
    b.clock.advance(5)  # past the backoff window recorded before the "crash"
    await b.engine.tick()
    assert len(b.publisher.delivered) == 1 and len(b.adapter.executions) == 0


async def test_every_terminal_status_is_published_once(make_stack):
    st = make_stack(adapter=FixtureAdapter(script=[Behavior(kind="fail")]))
    s = await due(st)
    await st.pump()
    await st.service.trigger_manual("demo", s.schedule_id, "x")
    await st.service.cancel_run("demo", (await st.service.list_runs("demo", 5, None, None, "QUEUED")).items[0].run_id)
    await st.pump()
    ids = [d[0] for d in st.publisher.delivered]
    assert len(ids) == len(set(ids)) == 2


# ---------------------------------------------------------------- audit trail
async def test_every_state_transition_and_schedule_change_is_persisted(make_stack):
    st = make_stack(adapter=FixtureAdapter(script=[Behavior(kind="fail", retryable=True, issue_code="IO_BUSY"), Behavior()]))
    s = await st.create()
    await st.service.patch_schedule("demo", s.schedule_id, SchedulePatchRequest(revision=1, timeout_seconds=120))
    st.at(10, 0, 1)
    await st.pump()
    sev = [(e["event"], e["revision"], e["principal"]) for e in st.repo.schedule_events(s.schedule_id)]
    assert sev == [("CREATED", 1, "demo"), ("UPDATED", 2, "demo")]
    assert st.repo.schedule_events(s.schedule_id)[0]["request_id"] == "REQ-SSS-001"
    rid = run_of(st)["run_id"]
    ev = [(e["event"], e["from_status"], e["to_status"], e["detail"]) for e in st.repo.run_events(rid)]
    assert ev[0][:3] == ("CREATED", None, "QUEUED") and ev[1][:3] == ("CLAIMED", "QUEUED", "RUNNING")
    assert [e[3] for e in ev if e[0] == "ATTEMPT_STARTED"] == ["attempt=1", "attempt=2"]
    assert ev[-1][:3] == ("FINISHED", "RUNNING", "COMPLETED")


async def test_error_codes_are_in_the_audit_trail(make_stack):
    st = make_stack(adapter=FixtureAdapter(script=[Behavior(kind="fail", issue_code="DISK_ERROR")]))
    await due(st)
    await st.pump()
    last = st.repo.run_events(run_of(st)["run_id"])[-1]
    assert last["to_status"] == "FAILED" and "DISK_ERROR" in last["detail"]

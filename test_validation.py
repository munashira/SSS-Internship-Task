"""Adapter results are untrusted: every inconsistent shape must be refused (no false success)."""
import pytest

from sss.models import AdapterResult, Counts, ScanExecutionRequest
from sss.validation import check_semantics, coerce_result

REQ = ScanExecutionRequest(run_id="RUN-1", attempt=2, schedule_id="S", schedule_revision=1, host_id="H", root_ids=["R1", "R2"],
                           baseline_id="B", scheduled_at="2026-12-15T10:00:00Z", timeout_seconds=60)
GOOD = Counts(checked=3, unchanged=2, changed=1, errors=0)
ISSUE = {"code": "ROOT_ACCESS_DENIED", "message": "m", "root_id": "R1", "retryable": False}


def res(**kw):
    base = dict(run_id="RUN-1", attempt=2, status="COMPLETED", counts=GOOD, change_event_ids=["E1"], issues=[], coverage_complete=True)
    base.update(kw)
    return AdapterResult(**base)


def problems(r):
    out, structural = coerce_result(r)
    assert out is not None and not structural
    return check_semantics(out, REQ)


def test_valid_results_pass():
    assert problems(res()) == []
    assert problems(res(status="PARTIAL", coverage_complete=False, issues=[ISSUE])) == []
    assert problems(res(status="FAILED", counts=None, change_event_ids=[], coverage_complete=False, issues=[ISSUE])) == []


@pytest.mark.parametrize("kw,fragment", [
    (dict(run_id="RUN-OTHER"), "run_id"),
    (dict(attempt=1), "attempt"),
    (dict(change_event_ids=["E1", "E1"]), "unique"),
    (dict(change_event_ids=[""]), "unique"),
    (dict(issues=[{**ISSUE, "root_id": "R-OUTSIDE"}]), "outside"),
    (dict(counts=None), "COMPLETED requires counts"),
    (dict(counts=Counts(checked=1, unchanged=1, changed=0, errors=2)), "errors"),
    (dict(coverage_complete=False), "coverage_complete=true"),
    (dict(status="PARTIAL", counts=None, coverage_complete=False, issues=[ISSUE]), "PARTIAL requires counts"),
    (dict(status="PARTIAL", coverage_complete=True, issues=[ISSUE]), "PARTIAL requires coverage_complete=false"),
    (dict(status="PARTIAL", coverage_complete=False, issues=[]), "at least one issue"),
    (dict(status="FAILED", coverage_complete=False, issues=[ISSUE]), "must not carry counts"),
    (dict(status="FAILED", counts=None, change_event_ids=["E1"], coverage_complete=False, issues=[ISSUE]), "must not carry counts"),
    (dict(status="FAILED", counts=None, change_event_ids=[], coverage_complete=True, issues=[ISSUE]), "cannot have complete coverage"),
    (dict(status="FAILED", counts=None, change_event_ids=[], coverage_complete=False, issues=[]), "requires at least one issue"),
])
def test_inconsistent_results_are_rejected(kw, fragment):
    assert any(fragment in p for p in problems(res(**kw))), problems(res(**kw))


def test_structural_garbage_is_rejected():
    bogus = AdapterResult.model_construct(run_id="RUN-1", attempt=2, status="COMPLETED",
                                          counts=Counts.model_construct(checked=9, unchanged=1, changed=1, errors=0),
                                          change_event_ids=[], issues=[], coverage_complete=True)
    out, errs = coerce_result(bogus)
    assert out is None and errs


def test_overlong_adapter_messages_are_truncated_not_trusted():
    from sss.models import Issue
    raw = AdapterResult.model_construct(run_id="RUN-1", attempt=2, status="PARTIAL", counts=GOOD, change_event_ids=[],
                                        coverage_complete=False,
                                        issues=[Issue.model_construct(code="X", message="x" * 5000, root_id="R1", retryable=False)])
    out, errs = coerce_result(raw)
    assert not errs and len(out.issues[0].message) == 500

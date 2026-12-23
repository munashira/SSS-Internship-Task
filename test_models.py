import copy

import pytest
from pydantic import ValidationError

from conftest import base_request
from sss.models import Counts, SchedulePatchRequest, ScanScheduleRequest


def ok(**over):
    return ScanScheduleRequest.model_validate(base_request(**over))


def bad(**over):
    with pytest.raises(ValidationError):
        ScanScheduleRequest.model_validate(base_request(**over))


def test_spec_example_is_valid():
    r = ok()
    assert r.trigger.interval_seconds == 3600 and r.max_attempts == 2


@pytest.mark.parametrize("key", ["schema_version", "request_id", "host_id", "root_ids", "baseline_id", "trigger", "enabled",
                                 "timeout_seconds", "misfire_policy", "max_attempts"])
def test_every_key_is_required(key):
    d = base_request()
    d.pop(key)
    with pytest.raises(ValidationError):
        ScanScheduleRequest.model_validate(d)


def test_unknown_keys_are_rejected_top_level_and_nested():
    bad(extra="x")
    d = base_request()
    d["trigger"]["cron"] = "* * * * *"
    with pytest.raises(ValidationError):
        ScanScheduleRequest.model_validate(d)


def test_schema_version_must_be_1_0():
    bad(schema_version="2.0")
    bad(schema_version=1.0)


@pytest.mark.parametrize("rid", ["", "   ", " lead", "trail ", "a\nb"])
def test_request_id_must_be_non_empty_clean(rid):
    bad(request_id=rid)


@pytest.mark.parametrize("field,value", [("host_id", "/etc"), ("host_id", ""), ("baseline_id", "../BL"), ("baseline_id", "a b")])
def test_ids_reject_paths_and_spaces(field, value):
    bad(**{field: value})


@pytest.mark.parametrize("roots", [[], ["ROOT-001", "ROOT-001"], ["/etc/passwd"], ["C:\\Windows"], ["..\\x"], ["ROOT-001", ""], "ROOT-001"])
def test_root_ids_rules(roots):
    bad(root_ids=roots)


@pytest.mark.parametrize("secs,valid", [(59, False), (60, True), (604800, True), (604801, False), (0, False), (-5, False),
                                        ("3600", False), (60.0, False), (True, False)])
def test_interval_bounds_and_types(secs, valid):
    d = base_request()
    d["trigger"]["interval_seconds"] = secs
    if valid:
        ScanScheduleRequest.model_validate(d)
    else:
        with pytest.raises(ValidationError):
            ScanScheduleRequest.model_validate(d)


@pytest.mark.parametrize("secs,valid", [(9, False), (10, True), (3600, True), (3601, False)])
def test_timeout_bounds(secs, valid):
    (ok if valid else bad)(timeout_seconds=secs)


@pytest.mark.parametrize("n,valid", [(0, False), (1, True), (3, True), (4, False)])
def test_max_attempts_bounds(n, valid):
    (ok if valid else bad)(max_attempts=n)


@pytest.mark.parametrize("v", ["REPLAY", "skip", "", None, 1])
def test_misfire_policy_enum(v):
    bad(misfire_policy=v)


@pytest.mark.parametrize("v", ["true", 1, 0, "yes", None])
def test_enabled_must_be_real_boolean(v):
    bad(enabled=v)


def test_kind_must_be_interval():
    d = base_request()
    d["trigger"]["kind"] = "CRON"
    with pytest.raises(ValidationError):
        ScanScheduleRequest.model_validate(d)


@pytest.mark.parametrize("ts", ["2026-12-15T10:00:00", "2026-12-15T10:00:00+02:00", "2026-12-15 10:00:00Z", "yesterday",
                                "2026-13-15T10:00:00Z", "2026-12-15T10:00:00.5Z", 1765792800, ""])
def test_start_at_must_be_utc_rfc3339(ts):
    d = base_request()
    d["trigger"]["start_at"] = ts
    with pytest.raises(ValidationError):
        ScanScheduleRequest.model_validate(d)


@pytest.mark.parametrize("ts", ["2026-12-15T10:00:00Z", "2026-12-15T10:00:00+00:00", "2026-12-15T10:00:00.000Z"])
def test_start_at_utc_forms_accepted(ts):
    d = base_request()
    d["trigger"]["start_at"] = ts
    assert ScanScheduleRequest.model_validate(d).trigger.start_at.utcoffset().total_seconds() == 0


def test_counts_arithmetic_enforced():
    Counts(checked=3, unchanged=1, changed=2, errors=9)
    with pytest.raises(ValidationError):
        Counts(checked=5, unchanged=1, changed=1, errors=0)
    with pytest.raises(ValidationError):
        Counts(checked=-1, unchanged=-2, changed=1, errors=0)


def test_patch_requires_a_change_and_revision():
    with pytest.raises(ValidationError):
        SchedulePatchRequest.model_validate({"revision": 1})
    with pytest.raises(ValidationError):
        SchedulePatchRequest.model_validate({"enabled": False})
    with pytest.raises(ValidationError):
        SchedulePatchRequest.model_validate({"revision": 1, "host_id": "HOST-002"})  # scope is immutable
    assert SchedulePatchRequest.model_validate({"revision": 1, "enabled": False}).enabled is False


def test_published_examples_are_valid_requests():
    """Swagger pre-fills its request boxes from these examples; they must actually work."""
    from sss.models import _SCHEDULE_EXAMPLE
    ScanScheduleRequest.model_validate(_SCHEDULE_EXAMPLE)
    assert ScanScheduleRequest.model_json_schema()["examples"] == [_SCHEDULE_EXAMPLE]
    SchedulePatchRequest.model_validate(SchedulePatchRequest.model_json_schema()["examples"][0])

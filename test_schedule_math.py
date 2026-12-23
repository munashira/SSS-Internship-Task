from datetime import datetime, timedelta

import pytest

from sss.schedule_math import first_slot_after, first_slot_at_or_after, plan_due
from sss.timeutil import UTC

S = datetime(2026, 12, 15, 10, 0, 0, tzinfo=UTC)
H = 3600


def t(h, m=0, s=0):
    return datetime(2026, 12, 15, h, m, s, tzinfo=UTC)


def test_before_start_first_slot_is_start():
    assert first_slot_at_or_after(S, H, t(9, 55)) == S


def test_exact_slot_is_eligible():
    assert first_slot_at_or_after(S, H, t(11)) == t(11)


def test_next_slot_is_anchored_to_start_not_to_now():
    assert first_slot_at_or_after(S, H, t(10, 20)) == t(11)
    assert first_slot_at_or_after(S, 900, t(10, 20)) == t(10, 30)


def test_first_slot_after_is_strict():
    assert first_slot_after(S, H, t(11)) == t(12)
    assert first_slot_after(S, H, t(9)) == S


@pytest.mark.parametrize("policy", ["SKIP", "RUN_ONCE"])
def test_on_time_single_slot_runs(policy):
    p = plan_due(S, H, t(10, 0, 2), 30, policy)
    assert p.run_slot == S and p.skipped_slot is None and p.missed_count == 0 and p.next_run_at == t(11)


def test_skip_policy_drops_late_slot():
    p = plan_due(S, H, t(10, 5), 30, "SKIP")
    assert p.run_slot is None and p.skipped_slot == S and p.next_run_at == t(11)


def test_run_once_runs_late_slot_once():
    p = plan_due(S, H, t(10, 5), 30, "RUN_ONCE")
    assert p.run_slot == S and p.skipped_slot is None


def test_many_missed_slots_are_bounded_run_once():
    p = plan_due(S, H, t(12, 30), 30, "RUN_ONCE")
    assert p.run_slot == t(12) and p.missed_count == 2 and p.next_run_at == t(13)


def test_many_missed_slots_are_bounded_skip():
    p = plan_due(S, H, t(12, 30), 30, "SKIP")
    assert p.run_slot is None and p.skipped_slot == t(12) and p.missed_count == 3 and p.next_run_at == t(13)


def test_skip_with_latest_on_time_runs_latest_and_records_miss():
    p = plan_due(S, H, t(12, 0, 5), 30, "SKIP")
    assert p.run_slot == t(12) and p.skipped_slot == t(11) and p.missed_count == 2


def test_week_of_downtime_is_constant_work():
    now = S + timedelta(days=7, seconds=10)
    p = plan_due(S, 60, now, 30, "RUN_ONCE")
    assert p.missed_count == 7 * 24 * 60 and p.next_run_at > now

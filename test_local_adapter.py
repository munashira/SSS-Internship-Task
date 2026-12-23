"""Read-only local adapter against real temp files (synthetic content)."""
import asyncio
import hashlib
import os
import sys
import time

import pytest

from sss.adapters import LocalReadOnlyAdapter
from sss.models import ScanExecutionRequest


def sha(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def req(run="RUN-L1", attempt=1, roots=("ROOT-A",), baseline="BL-L"):
    return ScanExecutionRequest(run_id=run, attempt=attempt, schedule_id="SCH-1", schedule_revision=1, host_id="H", root_ids=list(roots),
                                baseline_id=baseline, scheduled_at="2026-12-15T10:00:00Z", timeout_seconds=60)


@pytest.fixture
def tree(tmp_path):
    root = tmp_path / "rootA"
    (root / "sub").mkdir(parents=True)
    files = {"a.txt": b"alpha", "b.txt": b"bravo", "sub/c.txt": b"charlie"}
    for rel, data in files.items():
        (root / rel).write_bytes(data)
    baseline = {rel: sha(data) for rel, data in files.items()}
    return root, baseline


def adapter_for(root, baseline):
    return LocalReadOnlyAdapter({"ROOT-A": str(root)}, {"BL-L": {"ROOT-A": baseline}})


def snapshot(root):
    out = {}
    for dp, _, fns in os.walk(root):
        for f in fns:
            p = os.path.join(dp, f)
            st = os.stat(p)
            out[p] = (st.st_mtime_ns, st.st_size, open(p, "rb").read())
    return out


async def test_unchanged_tree_completes_with_no_events(tree):
    root, base = tree
    r = await adapter_for(root, base).scan(req())
    assert r.status == "COMPLETED" and r.counts.model_dump() == {"checked": 3, "unchanged": 3, "changed": 0, "errors": 0}
    assert r.change_event_ids == [] and r.coverage_complete


async def test_modified_new_and_missing_files_are_all_changes(tree):
    root, base = tree
    (root / "a.txt").write_bytes(b"ALPHA!")       # modified
    (root / "new.txt").write_bytes(b"fresh")      # new file, not in baseline
    (root / "b.txt").unlink()                     # baseline entry missing
    r = await adapter_for(root, base).scan(req())
    assert r.status == "COMPLETED"
    assert r.counts.model_dump() == {"checked": 4, "unchanged": 1, "changed": 3, "errors": 0}  # checked = unchanged + changed
    assert len(r.change_event_ids) == 3 == len(set(r.change_event_ids))


async def test_scan_never_modifies_monitored_files(tree):
    root, base = tree
    before = snapshot(root)
    await adapter_for(root, base).scan(req())
    assert snapshot(root) == before


async def test_event_ids_are_deterministic_for_a_run(tree):
    root, base = tree
    (root / "a.txt").write_bytes(b"x")
    r1 = await adapter_for(root, base).scan(req())
    r2 = await adapter_for(root, base).scan(req())
    r3 = await adapter_for(root, base).scan(req(run="RUN-OTHER"))
    assert r1.change_event_ids == r2.change_event_ids != r3.change_event_ids


async def test_duplicate_delivery_of_same_attempt_runs_once(tree):
    root, base = tree
    ad = adapter_for(root, base)
    a, b = await asyncio.gather(ad.scan(req()), ad.scan(req()))
    assert a == b and ad.executions == [("RUN-L1", 1)] and len(ad.calls) == 2
    again = await ad.scan(req())
    assert again == a and len(ad.executions) == 1
    assert (await ad.status("RUN-L1")).state.value == "FINISHED"
    assert (await ad.status("RUN-NONE")).state.value == "UNKNOWN"


@pytest.mark.skipif(sys.platform == "win32", reason="symlink creation needs privileges on Windows")
async def test_symlink_escape_is_not_followed_and_marks_partial(tree, tmp_path):
    root, base = tree
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.txt").write_bytes(b"do not read")
    os.symlink(outside, root / "escape")
    os.symlink(outside / "secret.txt", root / "link.txt")
    r = await adapter_for(root, base).scan(req())
    assert r.status == "PARTIAL" and not r.coverage_complete
    assert [i.code for i in r.issues] == ["SYMLINK_SKIPPED"] and r.counts.checked == 3  # nothing outside was evaluated


async def test_missing_root_directory_is_failed_without_counts(tree, tmp_path):
    _, base = tree
    r = await adapter_for(tmp_path / "gone", base).scan(req())
    assert r.status == "FAILED" and r.counts is None and r.issues[0].code == "ROOT_NOT_FOUND"


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="needs POSIX permissions and a non-root user")
async def test_unreadable_file_gives_partial_with_error_count(tree):
    root, base = tree
    os.chmod(root / "b.txt", 0)
    try:
        r = await adapter_for(root, base).scan(req())
    finally:
        os.chmod(root / "b.txt", 0o644)
    assert r.status == "PARTIAL" and r.counts.errors == 1 and not r.coverage_complete


async def test_partial_when_one_root_fails_but_other_is_evaluated(tree):
    root, base = tree
    ad = LocalReadOnlyAdapter({"ROOT-A": str(root)}, {"BL-L": {"ROOT-A": base}})
    r = await ad.scan(req(roots=("ROOT-A", "ROOT-B")))
    assert r.status == "PARTIAL" and r.counts.checked == 3
    assert r.issues[0].code == "ROOT_NOT_CONFIGURED" and r.issues[0].root_id == "ROOT-B"


async def test_unknown_baseline_fails(tree):
    root, base = tree
    r = await adapter_for(root, base).scan(req(baseline="BL-NOPE"))
    assert r.status == "FAILED" and r.issues[0].code == "BASELINE_UNAVAILABLE"


async def test_cancel_stops_a_long_scan_and_confirms(tmp_path):
    root = tmp_path / "big"
    root.mkdir()
    for i in range(300):
        (root / f"f{i}.bin").write_bytes(os.urandom(200_000))
    ad = LocalReadOnlyAdapter({"ROOT-A": str(root)}, {"BL-L": {"ROOT-A": {}}})
    task = asyncio.create_task(ad.scan(req()))
    await asyncio.sleep(0.02)
    t0 = time.monotonic()
    assert await ad.cancel("RUN-L1") is True
    assert time.monotonic() - t0 < 5
    with pytest.raises(asyncio.CancelledError):
        await task
    assert (await ad.status("RUN-L1")).state.value == "UNKNOWN"


async def test_end_to_end_with_service(tree, make_stack):
    """The real service driving the real read-only adapter."""
    from conftest import base_request
    root, base = tree
    (root / "a.txt").write_bytes(b"tampered")
    ad = LocalReadOnlyAdapter({"ROOT-001": str(root)}, {"BL-001": {"ROOT-001": base}})
    st = make_stack(adapter=ad)
    s = await st.create()
    await st.service.trigger_manual("demo", s.schedule_id, "E2E")
    await st.pump()
    (run,) = st.runs()
    assert run["status"] == "COMPLETED" and '"changed": 1' in run["counts_json"]

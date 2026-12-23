import json

import jsonschema
import pytest

from conftest import FIX
from sss.models import ScanRunResult, ScanScheduleRequest

ROOT = FIX.parent.parent


def schema(name):
    return json.loads((ROOT / "schemas" / f"{name}.schema.json").read_text())


@pytest.mark.parametrize("f", ["request_hourly_linux.json", "request_windows.json"])
def test_request_fixtures_validate_against_schema_and_model(f):
    data = json.loads((FIX / f).read_text())
    jsonschema.validate(data, schema("ScanScheduleRequest"))
    ScanScheduleRequest.model_validate(data)


@pytest.mark.parametrize("f", ["expected_run_completed.json", "expected_run_partial.json"])
def test_output_fixtures_validate(f):
    data = json.loads((FIX / f).read_text())
    jsonschema.validate(data, schema("ScanRunResult"))
    ScanRunResult.model_validate(data)


def test_schema_rejects_what_the_model_rejects():
    d = json.loads((FIX / "request_hourly_linux.json").read_text())
    d["unknown"] = 1
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(d, schema("ScanScheduleRequest"))
    d = json.loads((FIX / "request_hourly_linux.json").read_text())
    d["trigger"]["interval_seconds"] = 30
    with pytest.raises(jsonschema.ValidationError):
        jsonschema.validate(d, schema("ScanScheduleRequest"))


async def test_every_terminal_run_validates_against_published_schema(make_stack):
    from sss.adapters import Behavior, FixtureAdapter
    st = make_stack(adapter=FixtureAdapter(script=[Behavior(), Behavior(kind="partial"), Behavior(kind="fail"), Behavior(kind="hang")]))
    for i in range(4):
        s = await st.create(request_id=f"S{i}", root_ids=[["ROOT-001", "ROOT-002", "ROOT-003", "ROOT-001-ALIAS"][i]], timeout_seconds=10, max_attempts=1)
        await st.service.trigger_manual("demo", s.schedule_id, f"M{i}")
    await st.pump(6)
    items = (await st.service.list_runs("demo", 50, None, None, None)).items
    assert {i.status.value for i in items} >= {"COMPLETED", "PARTIAL", "FAILED"}
    for it in items:
        jsonschema.validate(json.loads(it.model_dump_json()), schema("ScanRunResult"))


def test_openapi_is_in_sync_with_code():
    import subprocess, sys
    before = (ROOT / "openapi.json").read_text()
    subprocess.run([sys.executable, str(ROOT / "scripts" / "export_schemas.py")], check=True, capture_output=True)
    assert (ROOT / "openapi.json").read_text() == before, "run scripts/export_schemas.py and commit the result"

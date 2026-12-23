from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import pytest
import pytest_asyncio

from sss.adapters import FixtureAdapter
from sss.api import Container, create_app
from sss.auth import ApiKeyAuthenticator
from sss.clock import FakeClock
from sss.config import Settings
from sss.db import Database
from sss.engine import Engine
from sss.publisher import MemoryPublisher
from sss.registry import StaticRegistry
from sss.repo import Repo
from sss.service import Service
from sss.timeutil import UTC

FIX = Path(__file__).resolve().parent.parent / "fixtures" / "synthetic"
T0 = datetime(2026, 12, 15, 9, 55, 0, tzinfo=UTC)
KEY = "demo-api-key-change-me"
AUTH = {"Authorization": f"Bearer {KEY}"}


def base_request(**over) -> dict:
    req = json.loads((FIX / "request_hourly_linux.json").read_text())
    req.update(over)
    return req


def make_settings(tmp_path, **over) -> Settings:
    s = Settings(db_path=str(tmp_path / "sss.db"), registry_path=str(FIX / "registry.json"), api_keys=f"demo:{KEY},alice:alice-secret-key-123456,bob:bob-secret-key-1234567",
                 tick_interval=0.05, retry_backoff_base=2.0, lease_seconds=30.0, timeout_scale=0.02)
    for k, v in over.items():
        setattr(s, k, v)
    return s


class Stack:
    """In-process service stack with a fake clock (no HTTP, no background loops)."""

    def __init__(self, tmp_path, adapter=None, db_path=None, clock=None, **settings):
        self.settings = make_settings(tmp_path, **settings)
        if db_path:
            self.settings.db_path = db_path
        self.clock = clock or FakeClock(T0)
        self.db = Database(self.settings.db_path)
        self.db.migrate()
        self.repo = Repo(self.db)
        self.registry = StaticRegistry.from_file(self.settings.registry_path)
        self.adapter = adapter if adapter is not None else FixtureAdapter()
        self.publisher = MemoryPublisher()
        self.engine = Engine(self.repo, self.registry, self.adapter, self.publisher, self.clock, self.settings)
        self.service = Service(self.repo, self.registry, self.engine, self.clock, self.settings)

    async def pump(self, n: int = 1):
        for _ in range(n):
            await self.engine.tick()
            await self.engine.drain()
        await self.engine.tick()

    def runs(self):
        return self.repo.list_runs(None, 500, None, None)

    async def aclose(self):
        await self.engine.stop()
        aclose = getattr(self.adapter, "aclose", None)
        if aclose:
            await aclose()
        try:
            self.db.close()
        except Exception:
            pass

    async def create(self, principal="demo", **over):
        """Create a schedule through the service (validated like the API)."""
        from sss.models import ScanScheduleRequest

        out, _ = await self.service.create_schedule(principal, ScanScheduleRequest.model_validate(base_request(**over)))
        return out

    def at(self, hh, mm=0, ss=0, day=15):
        self.clock.set(datetime(2026, 12, day, hh, mm, ss, tzinfo=UTC))


@pytest_asyncio.fixture
async def stack(tmp_path):
    s = Stack(tmp_path)
    yield s
    await s.aclose()


@pytest_asyncio.fixture
async def make_stack(tmp_path):
    made = []

    def _make(**kw):
        s = Stack(tmp_path, **kw)
        made.append(s)
        return s

    yield _make
    for s in made:
        await s.aclose()

"""Shared fixtures for all tests."""
from __future__ import annotations
import asyncio
import pytest
from pathlib import Path

from src.core.event_log import EventLog
from src.core.runtime import SessionRuntime
from src.adapters.fake import FakeModelAdapter


@pytest.fixture
async def db(tmp_path: Path) -> EventLog:
    log = EventLog(str(tmp_path / "test.db"))
    await log.init()
    return log


@pytest.fixture
def fast_adapter() -> FakeModelAdapter:
    """Fast fake model: 10ms per word — keeps tests snappy."""
    return FakeModelAdapter(word_delay=0.01)


@pytest.fixture
def slow_adapter() -> FakeModelAdapter:
    """Slow fake model: 200ms per word — useful for barge-in timing tests."""
    return FakeModelAdapter(word_delay=0.2)


async def make_runtime(
    session_id: str,
    db: EventLog,
    adapter: FakeModelAdapter,
    captured_events: list | None = None,
) -> SessionRuntime:
    events = captured_events if captured_events is not None else []

    async def capture(e: dict) -> None:
        events.append(e)

    rt = SessionRuntime(session_id, db, adapter, capture)
    await rt.start(recover=False)
    return rt


async def events_of(captured: list, event_type: str) -> list[dict]:
    return [e for e in captured if e["event_type"] == event_type]

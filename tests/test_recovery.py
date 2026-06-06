"""§10.1 — Session reconstructed from persisted events after simulated restart."""
import asyncio
import pytest
from pathlib import Path

from src.core.event_log import EventLog
from src.core.runtime import SessionRuntime
from src.core.events import EventType
from src.adapters.fake import FakeModelAdapter
from .conftest import make_runtime, events_of


@pytest.mark.asyncio
async def test_session_reconstructed_after_restart(tmp_path: Path):
    """Fold event log → session state matches pre-restart state."""
    db_path = str(tmp_path / "recover.db")
    log = EventLog(db_path)
    await log.init()
    adapter = FakeModelAdapter(word_delay=0.01)
    sid = "s-recover-1"

    # ── Phase 1: run a conversation ──────────────────────────
    captured1 = []
    async def cap1(e): captured1.append(e)
    rt1 = SessionRuntime(sid, log, adapter, cap1)
    await rt1.start(recover=False)

    await rt1.send_user_message("Hi there!")
    await rt1.wait_until_idle()
    await rt1.send_user_message("What are your hours?")
    await rt1.wait_until_idle()

    committed_before = len(rt1.state.committed_messages)
    await rt1.close()

    # ── Phase 2: simulate restart — load from disk ───────────
    log2 = EventLog(db_path)
    await log2.init()
    adapter2 = FakeModelAdapter(word_delay=0.01)

    captured2 = []
    async def cap2(e): captured2.append(e)
    rt2 = SessionRuntime(sid, log2, adapter2, cap2)
    await rt2.start(recover=True)

    # State should be fully reconstructed
    assert rt2.state.active_generation_id is None
    assert len(rt2.state.committed_messages) == committed_before

    # Messages content preserved
    user_msgs = [m for m in rt2.state.committed_messages if m.role == "user"]
    assert len(user_msgs) == 2
    assert user_msgs[0].text == "Hi there!"
    assert user_msgs[1].text == "What are your hours?"


@pytest.mark.asyncio
async def test_orphaned_generation_reconciled_on_recovery(tmp_path: Path):
    """
    A generation started but never completed (crash) must be reconciled to
    cancelled(reason=crash_recovery) on recovery.
    """
    db_path = str(tmp_path / "orphan.db")
    log = EventLog(db_path)
    await log.init()
    adapter = FakeModelAdapter(word_delay=0.01)
    sid = "s-recover-2"

    # ── Phase 1: start a generation, then crash (don't await completion) ─
    captured1 = []
    async def cap1(e): captured1.append(e)
    rt1 = SessionRuntime(sid, log, adapter, cap1)
    await rt1.start(recover=False)

    await rt1.send_user_message("Tell me about your services")

    # Let a few deltas emit then simulate a hard stop (don't await idle)
    await asyncio.sleep(0.1)

    # Force-cancel the consumer to simulate process crash
    if rt1._consumer_task:
        rt1._consumer_task.cancel()
        try:
            await rt1._consumer_task
        except (asyncio.CancelledError, Exception):
            pass

    # ── Phase 2: recover ─────────────────────────────────────
    log2 = EventLog(db_path)
    await log2.init()
    adapter2 = FakeModelAdapter(word_delay=0.01)

    captured2 = []
    async def cap2(e): captured2.append(e)
    rt2 = SessionRuntime(sid, log2, adapter2, cap2)
    await rt2.start(recover=True)

    # No active generation after recovery
    assert rt2.state.active_generation_id is None

    # A cancellation event with crash_recovery reason should have been appended
    cancelled_events = await events_of(captured2, EventType.AGENT_GENERATION_CANCELLED.value)
    crash_recoveries = [e for e in cancelled_events if e["payload"]["reason"] == "crash_recovery"]
    assert len(crash_recoveries) >= 1

    # SESSION_RESUMED event emitted
    resumed = await events_of(captured2, EventType.SESSION_RESUMED.value)
    assert len(resumed) == 1


@pytest.mark.asyncio
async def test_session_resumed_event_carries_history(tmp_path: Path):
    """SESSION_RESUMED payload includes history for UI reconstruction."""
    db_path = str(tmp_path / "history.db")
    log = EventLog(db_path)
    await log.init()
    adapter = FakeModelAdapter(word_delay=0.01)
    sid = "s-recover-3"

    rt1 = SessionRuntime(sid, log, adapter)
    await rt1.start(recover=False)
    await rt1.send_user_message("Hello!")
    await rt1.wait_until_idle()
    await rt1.close()

    # Recover
    log2 = EventLog(db_path)
    await log2.init()
    captured2 = []
    async def cap2(e): captured2.append(e)
    rt2 = SessionRuntime(sid, log2, adapter, cap2)
    await rt2.start(recover=True)

    resumed = await events_of(captured2, EventType.SESSION_RESUMED.value)
    assert len(resumed) == 1
    assert "history" in resumed[0]["payload"]
    assert resumed[0]["payload"]["message_count"] >= 2  # at least user + assistant

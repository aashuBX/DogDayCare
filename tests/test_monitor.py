"""§10.1 — Monitor is non-blocking and stale results are guarded."""
import asyncio
import pytest
from .conftest import make_runtime, events_of
from src.core.events import EventType
from src.monitor.policy import MONITOR_DELAY_SECONDS


@pytest.mark.asyncio
async def test_monitor_does_not_block_streaming(db, fast_adapter):
    """
    First speech_delta must arrive BEFORE monitor_completed.
    Monitor sleeps ~1.5s; fake model emits first word in ~10ms.
    """
    captured = []
    rt = await make_runtime("s-mon-1", db, fast_adapter, captured)

    await rt.send_user_message("What are your hours?")

    # Wait just long enough for the first delta (fast model = 10ms/word)
    await asyncio.sleep(0.1)

    # Check that we have at least one delta before any monitor result
    deltas = await events_of(captured, EventType.AGENT_SPEECH_DELTA.value)
    monitor_done = await events_of(captured, EventType.MONITOR_COMPLETED.value)

    assert len(deltas) >= 1, "no deltas received before monitor check"
    assert len(monitor_done) == 0, "monitor completed before first delta — it's blocking!"

    # Now wait for everything to finish
    await rt.wait_until_idle(timeout=MONITOR_DELAY_SECONDS + 3)


@pytest.mark.asyncio
async def test_stale_monitor_result_is_not_applied(db, fast_adapter):
    """
    Monitor dispatched at turn N. New user message arrives at turn N+1 before
    monitor returns. Stale result must NOT mutate session state.
    """
    captured = []
    rt = await make_runtime("s-mon-2", db, fast_adapter, captured)

    # Turn 1 — monitor is dispatched but slow
    await rt.send_user_message("Hello, tell me about your services")
    await rt.wait_until_idle(timeout=2.0)  # fast model done, monitor still sleeping

    # Turn 2 — advance the conversation before the monitor from turn 1 returns
    await rt.send_user_message("What are your hours?")

    # Wait for monitor from turn 1 to fire
    await asyncio.sleep(MONITOR_DELAY_SECONDS + 0.5)
    await rt.wait_until_idle(timeout=MONITOR_DELAY_SECONDS + 3)

    monitor_events = await events_of(captured, EventType.MONITOR_COMPLETED.value)
    stale_results = [e for e in monitor_events if e["payload"].get("stale")]

    # At least one monitor result should be marked stale
    assert len(stale_results) >= 1, "no stale monitor result detected"


@pytest.mark.asyncio
async def test_needs_adjustment_injects_correction(db, fast_adapter):
    """Monitor detects policy violation → correction message committed."""
    captured = []
    rt = await make_runtime("s-mon-3", db, fast_adapter, captured)

    await rt.send_user_message("Can you board my cat?")
    await asyncio.sleep(MONITOR_DELAY_SECONDS + 0.5)
    await rt.wait_until_idle(timeout=MONITOR_DELAY_SECONDS + 3)

    monitor_msgs = await events_of(captured, EventType.MONITOR_MESSAGE.value)
    assert len(monitor_msgs) >= 1, "no monitor correction injected for cat question"
    assert "dog" in monitor_msgs[0]["payload"]["text"].lower()


@pytest.mark.asyncio
async def test_monitor_failure_does_not_crash_session(db, fast_adapter):
    """If monitor raises, the session continues and an ERROR status is logged."""
    from unittest.mock import patch, AsyncMock

    captured = []
    rt = await make_runtime("s-mon-4", db, fast_adapter, captured)

    with patch("src.monitor.policy.check_policy", side_effect=RuntimeError("monitor boom")):
        await rt.send_user_message("Hello")
        await asyncio.sleep(MONITOR_DELAY_SECONDS + 0.5)
        await rt.wait_until_idle(timeout=MONITOR_DELAY_SECONDS + 3)

    # Session should still be alive
    assert rt.state.status == "active"

    monitor_events = await events_of(captured, EventType.MONITOR_COMPLETED.value)
    error_results = [e for e in monitor_events if e["payload"].get("status") == "ERROR"]
    assert len(error_results) >= 1

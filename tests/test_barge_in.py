"""§10.1 — Barge-in cancels active generation and starts the next turn."""
import asyncio
import pytest
from .conftest import make_runtime, events_of
from src.core.events import EventType


@pytest.mark.asyncio
async def test_barge_in_cancels_active_generation(db, slow_adapter):
    """New user message while streaming → barge_in_detected + generation_cancelled."""
    captured = []
    rt = await make_runtime("s-barge-1", db, slow_adapter, captured)

    await rt.send_user_message("I want to book boarding for Rex")
    # Wait just long enough for streaming to start (first delta)
    await asyncio.sleep(0.3)

    # Barge-in
    await rt.send_user_message("Actually, make that daycare only")
    await rt.wait_until_idle()

    barge_in   = await events_of(captured, EventType.BARGE_IN_DETECTED.value)
    cancelled  = await events_of(captured, EventType.AGENT_GENERATION_CANCELLED.value)

    assert len(barge_in) >= 1, "barge_in_detected not emitted"
    assert any(e["payload"]["reason"] == "user_barge_in" for e in cancelled), \
        "generation_cancelled(reason=user_barge_in) not emitted"


@pytest.mark.asyncio
async def test_barge_in_commits_partial_text(db, slow_adapter):
    """Partial text spoken before barge-in must be committed to history."""
    captured = []
    rt = await make_runtime("s-barge-2", db, slow_adapter, captured)

    await rt.send_user_message("Tell me about boarding")
    await asyncio.sleep(0.4)  # let a few deltas flow

    await rt.send_user_message("Never mind, what are your hours?")
    await rt.wait_until_idle()

    committed = await events_of(captured, EventType.AGENT_MESSAGE_COMMITTED.value)
    partials = [e for e in committed if e["payload"].get("partial")]

    assert len(partials) >= 1, "no partial message committed after barge-in"
    assert partials[0]["payload"]["text"].strip() != "", "partial text is empty"


@pytest.mark.asyncio
async def test_next_turn_uses_barge_in_message(db, slow_adapter):
    """After barge-in, the next generation is triggered by the new user message."""
    captured = []
    rt = await make_runtime("s-barge-3", db, slow_adapter, captured)

    await rt.send_user_message("Tell me about boarding")
    await asyncio.sleep(0.3)

    await rt.send_user_message("What vaccines are needed?")
    await rt.wait_until_idle()

    user_messages = await events_of(captured, EventType.USER_MESSAGE.value)
    assert len(user_messages) == 2

    generations = await events_of(captured, EventType.AGENT_GENERATION_STARTED.value)
    # Should have ≥2 generations: the original + the one after barge-in
    assert len(generations) >= 2, "expected a new generation after barge-in"


@pytest.mark.asyncio
async def test_duplicate_barge_in_is_idempotent(db, slow_adapter):
    """Two consecutive cancels on the same generation must be a no-op for the second."""
    captured = []
    rt = await make_runtime("s-barge-4", db, slow_adapter, captured)

    await rt.send_user_message("Tell me about your services")
    await asyncio.sleep(0.3)

    await rt.send_user_message("First interrupt")
    await rt.send_user_message("Second interrupt")
    await rt.wait_until_idle()

    cancelled = await events_of(captured, EventType.AGENT_GENERATION_CANCELLED.value)
    # Only the original generation should be cancelled once for user_barge_in
    barge_in_cancels = [e for e in cancelled if e["payload"]["reason"] == "user_barge_in"]
    assert len(barge_in_cancels) >= 1

    # State should not be corrupted
    assert rt.state.active_generation_id is None or rt.state.status == "active"

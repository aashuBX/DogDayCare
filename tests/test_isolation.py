"""§10.2 — Two concurrent sessions must not interfere with each other."""
import asyncio
import pytest
from .conftest import make_runtime, events_of
from src.core.events import EventType


@pytest.mark.asyncio
async def test_two_sessions_do_not_share_state(db, fast_adapter):
    """Each session has its own state — messages in A don't appear in B."""
    cap_a, cap_b = [], []
    rt_a = await make_runtime("s-iso-a", db, fast_adapter, cap_a)
    rt_b = await make_runtime("s-iso-b", db, fast_adapter, cap_b)

    await rt_a.send_user_message("Session A question")
    await rt_b.send_user_message("Session B question")

    await rt_a.wait_until_idle()
    await rt_b.wait_until_idle()

    # A's committed messages have A's text, not B's
    a_user_msgs = [m for m in rt_a.state.committed_messages if m.role == "user"]
    b_user_msgs = [m for m in rt_b.state.committed_messages if m.role == "user"]

    assert all("Session A" in m.text for m in a_user_msgs)
    assert all("Session B" in m.text for m in b_user_msgs)


@pytest.mark.asyncio
async def test_barge_in_a_does_not_cancel_generation_b(db, slow_adapter):
    """Cancelling A's active generation must not affect B."""
    cap_a, cap_b = [], []
    rt_a = await make_runtime("s-iso2-a", db, slow_adapter, cap_a)
    rt_b = await make_runtime("s-iso2-b", db, slow_adapter, cap_b)

    await rt_a.send_user_message("Tell me about your services")
    await rt_b.send_user_message("Tell me about your services")

    # Let both start streaming
    await asyncio.sleep(0.3)

    gen_b_before = rt_b.state.active_generation_id

    # Barge-in on A only
    await rt_a.send_user_message("Barge into A!")
    await asyncio.sleep(0.1)

    # B should still have an active generation
    # (might have finished naturally, but should not be None due to A's cancellation)
    # We check that B received no BARGE_IN_DETECTED event
    b_barge = await events_of(cap_b, EventType.BARGE_IN_DETECTED.value)
    assert len(b_barge) == 0, "B received a barge-in event — sessions are sharing state!"

    await rt_a.wait_until_idle()
    await rt_b.wait_until_idle()


@pytest.mark.asyncio
async def test_sessions_have_separate_event_logs(db, fast_adapter):
    """Events from session A must not appear in session B's loaded log."""
    rt_a = await make_runtime("s-iso3-a", db, fast_adapter)
    rt_b = await make_runtime("s-iso3-b", db, fast_adapter)

    await rt_a.send_user_message("A's message")
    await rt_b.send_user_message("B's message")

    await rt_a.wait_until_idle()
    await rt_b.wait_until_idle()

    events_a = await db.load("s-iso3-a")
    events_b = await db.load("s-iso3-b")

    session_ids_a = {e.session_id for e in events_a}
    session_ids_b = {e.session_id for e in events_b}

    assert session_ids_a == {"s-iso3-a"}, "A's log contains events from another session"
    assert session_ids_b == {"s-iso3-b"}, "B's log contains events from another session"

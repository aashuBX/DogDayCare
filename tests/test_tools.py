"""§10.1 — Tool call and result flow through the same event queue."""
import pytest
from .conftest import make_runtime, events_of
from src.core.events import EventType


@pytest.mark.asyncio
async def test_tool_call_and_result_in_event_log(db, fast_adapter):
    """Hours question triggers tool call → result → model uses result in context."""
    captured = []
    rt = await make_runtime("s-tool-1", db, fast_adapter, captured)

    await rt.send_user_message("What are your hours?")
    await rt.wait_until_idle()

    tool_calls   = await events_of(captured, EventType.TOOL_CALL_REQUESTED.value)
    tool_results = await events_of(captured, EventType.TOOL_RESULT_RECEIVED.value)
    deltas       = await events_of(captured, EventType.AGENT_SPEECH_DELTA.value)

    assert len(tool_calls) == 1,   "expected one tool_call_requested event"
    assert len(tool_results) == 1, "expected one tool_result_received event"
    assert len(deltas) >= 1,       "model should stream after tool result"

    # Tool result seq must come before first delta (tool result is in context)
    assert tool_results[0]["seq"] < deltas[0]["seq"]


@pytest.mark.asyncio
async def test_tool_call_payload(db, fast_adapter):
    """Tool call carries the correct input topic."""
    captured = []
    rt = await make_runtime("s-tool-2", db, fast_adapter, captured)

    await rt.send_user_message("When do you open?")
    await rt.wait_until_idle()

    tool_calls = await events_of(captured, EventType.TOOL_CALL_REQUESTED.value)
    assert tool_calls[0]["payload"]["tool"] == "lookup_policy"
    assert tool_calls[0]["payload"]["input"]["topic"] == "hours"


@pytest.mark.asyncio
async def test_vaccine_triggers_tool(db, fast_adapter):
    """Vaccine question triggers lookup_policy with topic=vaccines."""
    captured = []
    rt = await make_runtime("s-tool-3", db, fast_adapter, captured)

    await rt.send_user_message("What vaccines are required?")
    await rt.wait_until_idle()

    tool_calls = await events_of(captured, EventType.TOOL_CALL_REQUESTED.value)
    assert any(
        c["payload"]["input"]["topic"] == "vaccines" for c in tool_calls
    ), "vaccines topic not triggered"


@pytest.mark.asyncio
async def test_tool_result_in_committed_messages(db, fast_adapter):
    """Tool result is committed to session history so it appears in LLM context."""
    captured = []
    rt = await make_runtime("s-tool-4", db, fast_adapter, captured)

    await rt.send_user_message("What are your hours?")
    await rt.wait_until_idle()

    tool_msgs = [m for m in rt.state.committed_messages if m.role == "tool"]
    assert len(tool_msgs) == 1
    assert "7 AM" in tool_msgs[0].text

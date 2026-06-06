"""§10.1 — Streaming response emits multiple deltas before completion."""
import pytest
from .conftest import make_runtime, events_of
from src.core.events import EventType


@pytest.mark.asyncio
async def test_streaming_emits_multiple_deltas_before_completion(db, fast_adapter):
    captured = []
    rt = await make_runtime("s-stream-1", db, fast_adapter, captured)

    await rt.send_user_message("Hello there!")
    await rt.wait_until_idle()

    deltas = await events_of(captured, EventType.AGENT_SPEECH_DELTA.value)
    completed = await events_of(captured, EventType.AGENT_SPEECH_COMPLETED.value)
    committed = await events_of(captured, EventType.AGENT_MESSAGE_COMMITTED.value)

    assert len(deltas) >= 3, f"expected ≥3 deltas, got {len(deltas)}"
    assert len(completed) == 1
    assert len(committed) == 1

    # All deltas arrive before speech_completed
    delta_seqs = [e["seq"] for e in deltas]
    completed_seq = completed[0]["seq"]
    assert all(s < completed_seq for s in delta_seqs)


@pytest.mark.asyncio
async def test_deltas_have_incrementing_indices(db, fast_adapter):
    captured = []
    rt = await make_runtime("s-stream-2", db, fast_adapter, captured)

    await rt.send_user_message("What are your hours?")
    await rt.wait_until_idle()

    deltas = await events_of(captured, EventType.AGENT_SPEECH_DELTA.value)
    indices = [e["payload"]["delta_index"] for e in deltas]
    assert indices == list(range(len(indices))), "delta indices should be sequential"


@pytest.mark.asyncio
async def test_committed_text_equals_concatenated_deltas(db, fast_adapter):
    captured = []
    rt = await make_runtime("s-stream-3", db, fast_adapter, captured)

    await rt.send_user_message("Hello")
    await rt.wait_until_idle()

    deltas = await events_of(captured, EventType.AGENT_SPEECH_DELTA.value)
    committed = await events_of(captured, EventType.AGENT_MESSAGE_COMMITTED.value)

    joined = " ".join(e["payload"]["text"].strip() for e in deltas)
    committed_text = committed[0]["payload"]["text"]

    assert committed_text.strip() == joined.strip()

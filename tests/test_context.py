"""§10.1 — LLM context projection is intentional, not a raw event dump."""
import pytest
from .conftest import make_runtime
from src.core.context import build_llm_context
from src.core.events import EventType


@pytest.mark.asyncio
async def test_llm_context_excludes_debug_events(db, fast_adapter):
    """Monitor events, speech deltas, and lifecycle events must NOT be in LLM context."""
    captured = []
    rt = await make_runtime("s-ctx-1", db, fast_adapter, captured)

    await rt.send_user_message("Hello there!")
    await rt.wait_until_idle()

    context = build_llm_context(rt.state)
    all_content = " ".join(m["content"] for m in context)

    # These strings should never appear in the LLM-facing context
    forbidden = [
        "speech_delta", "generation_started", "barge_in",
        "monitor_completed", "monitor_started", "session_started",
        "delta_index",
    ]
    for term in forbidden:
        assert term not in all_content, f"'{term}' leaked into LLM context"


@pytest.mark.asyncio
async def test_llm_context_has_system_prompt(db, fast_adapter):
    rt = await make_runtime("s-ctx-2", db, fast_adapter)
    context = build_llm_context(rt.state)

    assert context[0]["role"] == "system"
    assert "Tony" in context[0]["content"]
    assert "Rabies and Distemper" in context[0]["content"]


@pytest.mark.asyncio
async def test_llm_context_includes_user_and_assistant_messages(db, fast_adapter):
    rt = await make_runtime("s-ctx-3", db, fast_adapter)
    await rt.send_user_message("Hi, I want to book daycare for Max")
    await rt.wait_until_idle()

    context = build_llm_context(rt.state)
    roles = [m["role"] for m in context]

    assert "system" in roles
    assert "user" in roles
    assert "assistant" in roles


@pytest.mark.asyncio
async def test_partial_message_labeled_in_llm_context(db, fast_adapter):
    """Partial (interrupted) assistant message must be labeled in LLM context."""
    import asyncio
    from src.adapters.fake import FakeModelAdapter
    slow = FakeModelAdapter(word_delay=0.2)
    captured = []
    rt = await make_runtime("s-ctx-4", db, slow, captured)

    await rt.send_user_message("Tell me about boarding options")
    await asyncio.sleep(0.3)  # let a few words stream

    await rt.send_user_message("Actually what are your hours?")
    await rt.wait_until_idle()

    context = build_llm_context(rt.state)
    partial_entries = [m for m in context if "interrupted" in m.get("content", "").lower()]
    assert len(partial_entries) >= 1, "partial message not labeled in LLM context"


@pytest.mark.asyncio
async def test_tool_result_in_llm_context(db, fast_adapter):
    """Tool results must appear in LLM context (so the model can use them)."""
    rt = await make_runtime("s-ctx-5", db, fast_adapter)
    await rt.send_user_message("What are your hours?")
    await rt.wait_until_idle()

    context = build_llm_context(rt.state)
    tool_entries = [m for m in context if "Policy lookup" in m.get("content", "")]
    assert len(tool_entries) >= 1, "tool result not in LLM context"

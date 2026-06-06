from __future__ import annotations
import re

# Deterministic keyword triggers — no LLM function-calling needed (§4.3)
TOOL_TRIGGERS: dict[str, re.Pattern] = {
    "hours":        re.compile(r"\b(hour|hours|open|close|closes|closing|time|schedule|when)\b", re.I),
    "vaccines":     re.compile(r"\b(vaccine|vaccines|vaccination|shot|shots|immuniz|rabies|distemper)\b", re.I),
    "availability": re.compile(r"\b(available|availability|space|slot|opening|openings|full)\b", re.I),
}

TOOL_RESPONSES: dict[str, dict] = {
    "hours":        {"topic": "hours",        "answer": "7 AM to 7 PM Monday through Saturday, closed Sunday"},
    "vaccines":     {"topic": "vaccines",     "answer": "Required vaccines: Rabies and Distemper"},
    "availability": {"topic": "availability", "answer": "We currently have openings for daycare Monday through Friday"},
}


def check_tool_trigger(text: str) -> str | None:
    """Return the topic name if a tool should be called, else None."""
    for topic, pattern in TOOL_TRIGGERS.items():
        if pattern.search(text):
            return topic
    return None


async def execute_tool(topic: str) -> dict:
    """Fake synchronous lookup — returns immediately (no I/O)."""
    return TOOL_RESPONSES.get(
        topic,
        {"topic": topic, "answer": "Information not available"},
    )

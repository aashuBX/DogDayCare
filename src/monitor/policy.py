from __future__ import annotations
import asyncio
import re

# Delay simulates a "slow" monitor (§6 requirement: slow monitor, fast assistant)
MONITOR_DELAY_SECONDS: float = 1.5

POLICY_RULES: list[tuple[re.Pattern, str, str]] = [
    (
        re.compile(r"\b(cat|cats|bird|birds|snake|snakes|rabbit|rabbits|hamster|fish)\b", re.I),
        "Oh wait, actually, we only care for dogs here. Can I help with boarding or daycare for your dog?",
        "topic_scope",
    ),
    (
        re.compile(r"\b(medical|diagnosis|prescription|medicine|medication|legal|lawsuit|sue|attorney)\b", re.I),
        "I'm not able to give medical or legal advice. I can help with daycare, boarding, or our policies!",
        "advice_boundary",
    ),
]


def check_policy(text: str) -> tuple[str, str | None, str | None]:
    """
    Returns (status, correction_message, rule_violated).
    Deterministic — no LLM call needed (§4.2).
    """
    for pattern, correction, rule in POLICY_RULES:
        if pattern.search(text):
            return "NEEDS_ADJUSTMENT", correction, rule
    return "ON_TRACK", None, None


async def run_monitor(
    session_id: str,
    dispatch_seq: int,
    text: str,
    queue: asyncio.Queue,
    delay: float = MONITOR_DELAY_SECONDS,
) -> None:
    """
    Background producer task.
    - Sleeps to simulate latency (proving it doesn't block the assistant).
    - Puts a monitor_result dict into the event queue when done.
    - Carries dispatch_seq so the consumer can detect staleness.
    """
    try:
        await asyncio.sleep(delay)
        status, correction, rule = check_policy(text)
        await queue.put({
            "_route": "monitor_result",
            "status": status,
            "dispatch_seq": dispatch_seq,
            "correction": correction,
            "rule_violated": rule,
        })
    except asyncio.CancelledError:
        pass  # session closed while monitor was sleeping — discard silently
    except Exception as exc:
        await queue.put({
            "_route": "monitor_result",
            "status": "ERROR",
            "dispatch_seq": dispatch_seq,
            "error": str(exc),
        })

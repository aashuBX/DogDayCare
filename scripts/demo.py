"""
Scripted demo — runs all five required scenarios without a browser.
Each scenario prints the event log live to the terminal.

Run:  python scripts/demo.py
"""
from __future__ import annotations

import asyncio
import sys
import os
import uuid

# Allow running from project root
sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))

from src.core.event_log import EventLog
from src.core.runtime import SessionRuntime
from src.adapters.fake import FakeModelAdapter
from src.monitor.policy import MONITOR_DELAY_SECONDS

RESET  = "\033[0m"
BOLD   = "\033[1m"
CYAN   = "\033[96m"
GREEN  = "\033[92m"
YELLOW = "\033[93m"
RED    = "\033[91m"
PURPLE = "\033[95m"
BLUE   = "\033[94m"
DIM    = "\033[2m"
ORANGE = "\033[38;5;208m"

EVENT_COLORS = {
    "session_started":             BLUE,
    "session_resumed":             BLUE,
    "user_message":                CYAN,
    "barge_in_detected":           RED,
    "agent_generation_started":    GREEN,
    "agent_speech_delta":          DIM,
    "agent_speech_completed":      GREEN,
    "agent_generation_cancelled":  RED,
    "agent_message_committed":     BOLD + GREEN,
    "tool_call_requested":         YELLOW,
    "tool_result_received":        YELLOW,
    "monitor_started":             PURPLE,
    "monitor_completed":           PURPLE,
    "monitor_message":             ORANGE,
}


def print_event(ev: dict) -> None:
    t = ev["event_type"]
    color = EVENT_COLORS.get(t, "")
    seq = f"[#{ev.get('seq', '?'):>3}]"
    payload = {k: v for k, v in ev["payload"].items() if k not in ("history",)}
    stale_marker = " ⟵ STALE" if ev["payload"].get("stale") else ""
    print(f"  {DIM}{seq}{RESET} {color}{t}{RESET}  {DIM}{payload}{stale_marker}{RESET}")


async def run_scenario(
    title: str,
    session_id: str,
    log: EventLog,
    steps,
    *,
    recover: bool = False,
    word_delay: float = 0.04,
) -> SessionRuntime:
    print(f"\n{'─'*65}")
    print(f"{BOLD}{title}{RESET}")
    print(f"{'─'*65}")

    async def show(ev: dict) -> None:
        print_event(ev)

    adapter = FakeModelAdapter(word_delay=word_delay)
    rt = SessionRuntime(session_id, log, adapter, show)
    await rt.start(recover=recover)
    await steps(rt)
    return rt


async def scenario_1_normal_flow(log: EventLog) -> None:
    """§5.1 Normal flow: tool call → streaming response → ON_TRACK monitor."""
    sid = "demo-normal-" + uuid.uuid4().hex[:6]

    async def steps(rt: SessionRuntime) -> None:
        await rt.send_user_message("What are your hours?")
        await rt.wait_until_idle(timeout=MONITOR_DELAY_SECONDS + 4)

    await run_scenario("SCENARIO 1 — Normal Flow (hours query + tool call)", sid, log, steps)


async def scenario_2_barge_in(log: EventLog) -> None:
    """§5.2 Barge-in: user interrupts mid-stream → partial commit → new generation."""
    sid = "demo-barge-" + uuid.uuid4().hex[:6]

    async def steps(rt: SessionRuntime) -> None:
        await rt.send_user_message("I want to book boarding for Rex")
        print(f"\n  {YELLOW}[demo] Waiting 400ms then barging in...{RESET}")
        await asyncio.sleep(0.4)
        await rt.send_user_message("Actually, make that daycare only")
        await rt.wait_until_idle(timeout=MONITOR_DELAY_SECONDS + 4)

    await run_scenario(
        "SCENARIO 2 — User Barge-In",
        sid, log, steps,
        word_delay=0.12,  # slower so barge-in is clearly mid-stream
    )


async def scenario_3_monitor_needs_adjustment(log: EventLog) -> None:
    """§5.3 Monitor detects policy violation → NEEDS_ADJUSTMENT → correction injected."""
    sid = "demo-monitor-" + uuid.uuid4().hex[:6]

    async def steps(rt: SessionRuntime) -> None:
        await rt.send_user_message("Can you board my cat?")
        print(f"\n  {YELLOW}[demo] Monitor sleeping {MONITOR_DELAY_SECONDS}s in background...{RESET}")
        await rt.wait_until_idle(timeout=MONITOR_DELAY_SECONDS + 4)

    await run_scenario(
        "SCENARIO 3 — Monitor NEEDS_ADJUSTMENT (cat policy violation)",
        sid, log, steps,
    )


async def scenario_4_stale_monitor(log: EventLog) -> None:
    """§5.4 Stale monitor: advance conversation before monitor returns."""
    sid = "demo-stale-" + uuid.uuid4().hex[:6]

    async def steps(rt: SessionRuntime) -> None:
        await rt.send_user_message("Tell me about your daycare services")
        # Wait for fast model to finish but monitor is still sleeping
        await asyncio.sleep(0.5)

        print(f"\n  {YELLOW}[demo] Sending new message before monitor from turn-1 returns...{RESET}")
        await rt.send_user_message("What are your hours?")
        await rt.wait_until_idle(timeout=MONITOR_DELAY_SECONDS + 4)

    await run_scenario(
        "SCENARIO 4 — Stale Monitor Result Guard",
        sid, log, steps,
    )


async def scenario_5_recovery(log: EventLog, tmp_db_path: str) -> None:
    """§7.7 Recovery: kill the runtime, reload from SQLite, continue conversation."""
    sid = "demo-recover-" + uuid.uuid4().hex[:6]
    adapter = FakeModelAdapter(word_delay=0.04)

    print(f"\n{'─'*65}")
    print(f"{BOLD}SCENARIO 5 — Session Recovery{RESET}")
    print(f"{'─'*65}")

    # Phase 1: have a conversation
    print(f"\n{YELLOW}[Phase 1] Running initial conversation...{RESET}")
    captured1 = []
    async def show1(ev): captured1.append(ev); print_event(ev)
    rt1 = SessionRuntime(sid, log, adapter, show1)
    await rt1.start(recover=False)
    await rt1.send_user_message("Hello Tony!")
    await rt1.wait_until_idle()
    msg_count_before = len(rt1.state.committed_messages)

    # Simulate crash — don't close gracefully, just abandon
    print(f"\n{RED}[Phase 1] *** Simulating process crash — abandoning runtime ***{RESET}")
    if rt1._consumer_task:
        rt1._consumer_task.cancel()
        try: await rt1._consumer_task
        except Exception: pass

    # Phase 2: recover
    print(f"\n{YELLOW}[Phase 2] Restarting and recovering from event log...{RESET}")
    log2 = EventLog(tmp_db_path)
    await log2.init()
    adapter2 = FakeModelAdapter(word_delay=0.04)
    async def show2(ev): print_event(ev)
    rt2 = SessionRuntime(sid, log2, adapter2, show2)
    await rt2.start(recover=True)

    print(f"\n  {GREEN}Recovered {len(rt2.state.committed_messages)} messages "
          f"(had {msg_count_before} before crash){RESET}")

    await rt2.send_user_message("What are your hours?")
    await rt2.wait_until_idle(timeout=MONITOR_DELAY_SECONDS + 4)


async def main() -> None:
    import tempfile, os
    tmp_dir = tempfile.mkdtemp()
    db_path = os.path.join(tmp_dir, "demo.db")

    log = EventLog(db_path)
    await log.init()

    print(f"\n{BOLD}{'═'*65}{RESET}")
    print(f"{BOLD}  Tony — Dog Daycare Agent  ·  Runtime Demo{RESET}")
    print(f"{BOLD}{'═'*65}{RESET}")
    print(f"  DB: {db_path}")
    print(f"  Monitor delay: {MONITOR_DELAY_SECONDS}s (simulates slow background check)")

    await scenario_1_normal_flow(log)
    await asyncio.sleep(0.2)

    await scenario_2_barge_in(log)
    await asyncio.sleep(0.2)

    await scenario_3_monitor_needs_adjustment(log)
    await asyncio.sleep(0.2)

    await scenario_4_stale_monitor(log)
    await asyncio.sleep(0.2)

    await scenario_5_recovery(log, db_path)

    print(f"\n{'═'*65}")
    print(f"{BOLD}{GREEN}All scenarios complete.{RESET}")
    print(f"{'═'*65}\n")


if __name__ == "__main__":
    asyncio.run(main())

from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
import time


class EventType(str, Enum):
    # ── Lifecycle ────────────────────────────────
    SESSION_STARTED = "session_started"
    SESSION_RESUMED = "session_resumed"
    SESSION_CLOSED = "session_closed"

    # ── User / Turn ──────────────────────────────
    USER_MESSAGE = "user_message"
    BARGE_IN_DETECTED = "barge_in_detected"

    # ── Generation ───────────────────────────────
    AGENT_GENERATION_STARTED = "agent_generation_started"
    AGENT_SPEECH_DELTA = "agent_speech_delta"
    AGENT_SPEECH_COMPLETED = "agent_speech_completed"
    AGENT_GENERATION_CANCELLED = "agent_generation_cancelled"
    AGENT_MESSAGE_COMMITTED = "agent_message_committed"

    # ── Tool ─────────────────────────────────────
    TOOL_CALL_REQUESTED = "tool_call_requested"
    TOOL_RESULT_RECEIVED = "tool_result_received"

    # ── Monitor ──────────────────────────────────
    MONITOR_STARTED = "monitor_started"
    MONITOR_COMPLETED = "monitor_completed"
    MONITOR_MESSAGE = "monitor_message"


@dataclass
class Event:
    session_id: str
    event_type: EventType
    payload: dict
    seq: int = 0                      # set by EventLog on persist
    generation_id: str | None = None
    timestamp: float = field(default_factory=time.time)

    def to_dict(self) -> dict:
        return {
            "seq": self.seq,
            "session_id": self.session_id,
            "event_type": self.event_type.value,
            "payload": self.payload,
            "generation_id": self.generation_id,
            "timestamp": self.timestamp,
        }

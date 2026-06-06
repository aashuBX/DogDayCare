from __future__ import annotations
from dataclasses import dataclass, field
import asyncio
from .events import Event, EventType


@dataclass
class CommittedMessage:
    role: str            # "user" | "assistant" | "tool"
    text: str
    partial: bool = False
    tool_name: str | None = None
    tool_result: dict | None = None
    generation_id: str | None = None

    def to_dict(self) -> dict:
        return {
            "role": self.role,
            "text": self.text,
            "partial": self.partial,
            "tool_name": self.tool_name,
            "tool_result": self.tool_result,
            "generation_id": self.generation_id,
        }


@dataclass
class SessionState:
    session_id: str
    status: str = "active"

    # Turn / generation tracking
    current_turn_seq: int = 0
    active_generation_id: str | None = None

    # Conversation history (source for LLM context)
    committed_messages: list[CommittedMessage] = field(default_factory=list)

    # In-flight delta accumulator — rebuilt from events on recovery
    speech_buffer: dict[str, list[str]] = field(default_factory=dict)

    # Monitor fencing
    monitor_fence_seq: int = 0

    # Ephemeral: asyncio task handles — NOT persisted, NOT part of fold
    running_tasks: dict[str, asyncio.Task] = field(default_factory=dict)


def initial_state(session_id: str) -> SessionState:
    return SessionState(session_id=session_id)


def apply(state: SessionState, event: Event) -> SessionState:
    """
    Pure reducer used for session recovery (replay of the event log).
    Updates only durable state — no I/O, no task spawning.
    running_tasks is intentionally excluded (it is ephemeral).
    """
    match event.event_type:

        case EventType.USER_MESSAGE:
            state.current_turn_seq = event.seq
            state.committed_messages.append(
                CommittedMessage(role="user", text=event.payload["text"])
            )

        case EventType.AGENT_GENERATION_STARTED:
            gen_id = event.payload["generation_id"]
            state.active_generation_id = gen_id
            state.speech_buffer[gen_id] = []

        case EventType.AGENT_SPEECH_DELTA:
            gen_id = event.payload["generation_id"]
            if gen_id == state.active_generation_id:
                state.speech_buffer.setdefault(gen_id, []).append(event.payload["text"])

        case EventType.AGENT_GENERATION_CANCELLED:
            gen_id = event.payload["generation_id"]
            if state.active_generation_id == gen_id:
                state.active_generation_id = None

        case EventType.AGENT_MESSAGE_COMMITTED:
            gen_id = event.payload.get("generation_id")
            state.committed_messages.append(
                CommittedMessage(
                    role="assistant",
                    text=event.payload["text"],
                    partial=event.payload.get("partial", False),
                    generation_id=gen_id,
                )
            )
            if gen_id:
                state.speech_buffer.pop(gen_id, None)
                # Clear active pointer if this generation just completed naturally
                if state.active_generation_id == gen_id:
                    state.active_generation_id = None

        case EventType.TOOL_RESULT_RECEIVED:
            state.committed_messages.append(
                CommittedMessage(
                    role="tool",
                    text=event.payload["result"]["answer"],
                    tool_name=event.payload["tool"],
                    tool_result=event.payload["result"],
                )
            )

        case EventType.MONITOR_MESSAGE:
            state.committed_messages.append(
                CommittedMessage(role="assistant", text=event.payload["text"])
            )

        case EventType.SESSION_CLOSED:
            state.status = "closed"

        # Informational / lifecycle events — no state change needed
        case (
            EventType.SESSION_STARTED
            | EventType.SESSION_RESUMED
            | EventType.BARGE_IN_DETECTED
            | EventType.AGENT_SPEECH_COMPLETED
            | EventType.TOOL_CALL_REQUESTED
            | EventType.MONITOR_STARTED
            | EventType.MONITOR_COMPLETED
        ):
            pass

    return state

"""
SessionRuntime — the heart of the framework.

Architecture:
  - All concurrent actors (user input, model stream, tool, monitor) are PRODUCERS.
    They put typed dicts into self.queue.
  - ONE consumer loop reads the queue serially and is the only writer to self.state.
  - This eliminates all data races without any locks.

Event flow:
  producer.put(msg) → asyncio.Queue → _consume_loop → _handle_* → append to EventLog
                                                                  → update SessionState
                                                                  → push to WebSocket
                                                                  → spawn side-effect tasks
"""
from __future__ import annotations

import asyncio
import uuid
import time
from typing import Callable, Awaitable

from .events import Event, EventType
from .event_log import EventLog
from .session_state import SessionState, CommittedMessage, initial_state, apply
from .context import build_llm_context
from ..tools.registry import check_tool_trigger, execute_tool
from ..monitor.policy import run_monitor
from ..adapters.base import ModelAdapter


WsSend = Callable[[dict], Awaitable[None]]


class SessionRuntime:
    def __init__(
        self,
        session_id: str,
        event_log: EventLog,
        model_adapter: ModelAdapter,
        ws_send: WsSend | None = None,
    ):
        self.session_id = session_id
        self.event_log = event_log
        self.model_adapter = model_adapter
        self.ws_send: WsSend = ws_send or _noop_send

        self.queue: asyncio.Queue = asyncio.Queue()
        self.state: SessionState = initial_state(session_id)
        self._consumer_task: asyncio.Task | None = None
        self._monitor_tasks: dict[str, asyncio.Task] = {}  # gen_id → task

    # ──────────────────────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────────────────────

    async def start(self, recover: bool = False) -> None:
        """Bootstrap the session then start the consumer loop."""
        if recover:
            await self._recover()
        else:
            await self.event_log.create_session(self.session_id)
            await self._persist_and_notify(EventType.SESSION_STARTED, {"session_id": self.session_id})

        self._consumer_task = asyncio.create_task(
            self._consume_loop(), name=f"consumer-{self.session_id[:8]}"
        )

    async def send_user_message(self, text: str) -> None:
        """Enqueue a user message. Thread-safe (asyncio-safe)."""
        await self.queue.put({"_route": "user_message", "text": text})

    async def close(self) -> None:
        """Gracefully shut down: drain queue, cancel tasks."""
        await self.queue.put({"_route": "close"})
        if self._consumer_task:
            try:
                await asyncio.wait_for(self._consumer_task, timeout=5.0)
            except asyncio.TimeoutError:
                self._consumer_task.cancel()

    async def wait_until_idle(self, timeout: float = 10.0) -> None:
        """
        Used in tests. Returns when no active generation and queue is drained.
        """
        deadline = asyncio.get_event_loop().time() + timeout
        while asyncio.get_event_loop().time() < deadline:
            queue_empty = self.queue.empty()
            no_active = self.state.active_generation_id is None
            no_running = not any(
                not t.done() for t in self.state.running_tasks.values()
            )
            if queue_empty and no_active and no_running:
                # Give one more async tick to let final persists land
                await asyncio.sleep(0.05)
                if self.queue.empty():
                    return
            await asyncio.sleep(0.05)
        raise TimeoutError(f"wait_until_idle timed out after {timeout}s")

    # ──────────────────────────────────────────────────────────
    # Consumer loop  (single writer — no locks needed)
    # ──────────────────────────────────────────────────────────

    async def _consume_loop(self) -> None:
        try:
            await self._consume_loop_inner()
        except asyncio.CancelledError:
            pass  # graceful task cancellation (e.g. simulated crash in tests/demo)

    async def _consume_loop_inner(self) -> None:
        while True:
            msg = await self.queue.get()
            try:
                route = msg.get("_route")

                if route == "close":
                    await self._persist_and_notify(EventType.SESSION_CLOSED, {})
                    self.state.status = "closed"
                    self._cancel_all_tasks()
                    break

                elif route == "user_message":
                    await self._handle_user_message(msg)

                elif route == "speech_delta":
                    await self._handle_speech_delta(msg)

                elif route == "speech_completed":
                    await self._handle_speech_completed(msg)

                elif route == "speech_error":
                    await self._handle_speech_error(msg)

                elif route == "tool_result":
                    await self._handle_tool_result(msg)

                elif route == "monitor_result":
                    await self._handle_monitor_result(msg)

            except Exception as exc:
                print(f"[runtime:{self.session_id[:8]}] unhandled error in {msg.get('_route')}: {exc}")
            finally:
                self.queue.task_done()

    # ──────────────────────────────────────────────────────────
    # Event handlers  (all run serially inside the consumer)
    # ──────────────────────────────────────────────────────────

    async def _handle_user_message(self, msg: dict) -> None:
        text = msg["text"]

        # ── Barge-in: cancel any active generation ────────────
        if self.state.active_generation_id:
            gen_id = self.state.active_generation_id
            spoken = "".join(self.state.speech_buffer.get(gen_id, []))

            # Layer 1 — promptness: cancel the asyncio task
            task = self.state.running_tasks.pop(gen_id, None)
            if task and not task.done():
                task.cancel()

            # Layer 2 — correctness: clear active pointer so stale deltas are dropped
            self.state.active_generation_id = None
            self.state.speech_buffer.pop(gen_id, None)

            await self._persist_and_notify(EventType.BARGE_IN_DETECTED, {
                "interrupted_gen_id": gen_id,
            })
            await self._persist_and_notify(
                EventType.AGENT_GENERATION_CANCELLED,
                {"generation_id": gen_id, "reason": "user_barge_in", "spoken_so_far": spoken},
                generation_id=gen_id,
            )
            if spoken:
                self.state.committed_messages.append(
                    CommittedMessage(role="assistant", text=spoken, partial=True, generation_id=gen_id)
                )
                await self._persist_and_notify(
                    EventType.AGENT_MESSAGE_COMMITTED,
                    {"generation_id": gen_id, "text": spoken, "partial": True},
                    generation_id=gen_id,
                )

        # ── Commit user turn ──────────────────────────────────
        event = await self._persist_and_notify(EventType.USER_MESSAGE, {"text": text})
        self.state.current_turn_seq = event.seq
        self.state.committed_messages.append(CommittedMessage(role="user", text=text))

        # ── Trigger tool or go straight to generation ─────────
        topic = check_tool_trigger(text)
        if topic:
            await self._dispatch_tool(topic)
        else:
            await self._start_generation()

    async def _handle_speech_delta(self, msg: dict) -> None:
        gen_id = msg["generation_id"]
        text = msg["text"]

        # Correctness guard: drop stale deltas from cancelled generation
        if gen_id != self.state.active_generation_id:
            return

        self.state.speech_buffer.setdefault(gen_id, []).append(text)
        await self._persist_and_notify(
            EventType.AGENT_SPEECH_DELTA,
            {
                "generation_id": gen_id,
                "text": text,
                "delta_index": len(self.state.speech_buffer[gen_id]) - 1,
            },
            generation_id=gen_id,
        )

    async def _handle_speech_completed(self, msg: dict) -> None:
        gen_id = msg["generation_id"]

        if gen_id != self.state.active_generation_id:
            return  # stale completion from a cancelled task

        full_text = "".join(self.state.speech_buffer.get(gen_id, []))

        await self._persist_and_notify(
            EventType.AGENT_SPEECH_COMPLETED,
            {"generation_id": gen_id, "full_text": full_text},
            generation_id=gen_id,
        )

        self.state.committed_messages.append(
            CommittedMessage(role="assistant", text=full_text, generation_id=gen_id)
        )
        await self._persist_and_notify(
            EventType.AGENT_MESSAGE_COMMITTED,
            {"generation_id": gen_id, "text": full_text, "partial": False},
            generation_id=gen_id,
        )

        self.state.active_generation_id = None
        self.state.speech_buffer.pop(gen_id, None)
        self.state.running_tasks.pop(gen_id, None)

    async def _handle_speech_error(self, msg: dict) -> None:
        gen_id = msg.get("generation_id", "")
        if gen_id == self.state.active_generation_id:
            spoken = "".join(self.state.speech_buffer.get(gen_id, []))
            self.state.active_generation_id = None
            self.state.speech_buffer.pop(gen_id, None)
            self.state.running_tasks.pop(gen_id, None)
            if spoken:
                self.state.committed_messages.append(
                    CommittedMessage(role="assistant", text=spoken, partial=True, generation_id=gen_id)
                )
            print(f"[runtime] model error: {msg.get('error')}")

    async def _handle_tool_result(self, msg: dict) -> None:
        call_id = msg["call_id"]
        result = msg["result"]
        topic = msg["topic"]

        await self._persist_and_notify(EventType.TOOL_RESULT_RECEIVED, {
            "call_id": call_id,
            "tool": "lookup_policy",
            "result": result,
        })
        self.state.committed_messages.append(
            CommittedMessage(
                role="tool",
                text=result["answer"],
                tool_name="lookup_policy",
                tool_result=result,
            )
        )
        # Now that context has the tool result, start generation
        await self._start_generation()

    async def _handle_monitor_result(self, msg: dict) -> None:
        dispatch_seq = msg["dispatch_seq"]
        status = msg["status"]

        if status == "ERROR":
            await self._persist_and_notify(EventType.MONITOR_COMPLETED, {
                "status": "ERROR",
                "dispatch_seq": dispatch_seq,
                "stale": False,
                "error": msg.get("error"),
            })
            return

        # ── Stale guard (fencing token) ───────────────────────
        # If the conversation has advanced past the turn this monitor observed,
        # the result is stale — log it but do NOT mutate session state.
        is_stale = dispatch_seq < self.state.current_turn_seq

        await self._persist_and_notify(EventType.MONITOR_COMPLETED, {
            "status": status,
            "dispatch_seq": dispatch_seq,
            "stale": is_stale,
            "rule_violated": msg.get("rule_violated"),
        })

        if is_stale or status != "NEEDS_ADJUSTMENT":
            return

        correction = msg.get("correction")
        if not correction:
            return

        # ── Stretch: monitor can interrupt active speech ──────
        if self.state.active_generation_id:
            gen_id = self.state.active_generation_id
            spoken = "".join(self.state.speech_buffer.get(gen_id, []))
            task = self.state.running_tasks.pop(gen_id, None)
            if task and not task.done():
                task.cancel()
            self.state.active_generation_id = None
            self.state.speech_buffer.pop(gen_id, None)

            await self._persist_and_notify(
                EventType.AGENT_GENERATION_CANCELLED,
                {"generation_id": gen_id, "reason": "monitor_correction", "spoken_so_far": spoken},
                generation_id=gen_id,
            )
            if spoken:
                self.state.committed_messages.append(
                    CommittedMessage(role="assistant", text=spoken, partial=True, generation_id=gen_id)
                )
                await self._persist_and_notify(
                    EventType.AGENT_MESSAGE_COMMITTED,
                    {"generation_id": gen_id, "text": spoken, "partial": True},
                    generation_id=gen_id,
                )

        # Inject correction as a committed assistant message
        await self._persist_and_notify(EventType.MONITOR_MESSAGE, {
            "text": correction,
            "rule_violated": msg.get("rule_violated"),
        })
        self.state.committed_messages.append(
            CommittedMessage(role="assistant", text=correction)
        )

    # ──────────────────────────────────────────────────────────
    # Task spawning  (producers — write only to queue)
    # ──────────────────────────────────────────────────────────

    async def _dispatch_tool(self, topic: str) -> None:
        call_id = uuid.uuid4().hex[:8]
        await self._persist_and_notify(EventType.TOOL_CALL_REQUESTED, {
            "call_id": call_id,
            "tool": "lookup_policy",
            "input": {"topic": topic},
        })

        async def _run() -> None:
            result = await execute_tool(topic)
            await self.queue.put({
                "_route": "tool_result",
                "call_id": call_id,
                "topic": topic,
                "result": result,
            })

        asyncio.create_task(_run(), name=f"tool-{call_id}")

    async def _start_generation(self) -> None:
        gen_id = f"g-{uuid.uuid4().hex[:8]}"
        context = build_llm_context(self.state)
        dispatch_seq = self.state.current_turn_seq

        await self._persist_and_notify(
            EventType.AGENT_GENERATION_STARTED,
            {"generation_id": gen_id, "model": type(self.model_adapter).__name__},
            generation_id=gen_id,
        )

        self.state.active_generation_id = gen_id
        self.state.speech_buffer[gen_id] = []

        # ── Spawn model stream task (producer) ────────────────
        stream_task = asyncio.create_task(
            self._stream_model(gen_id, context),
            name=f"stream-{gen_id[:8]}",
        )
        self.state.running_tasks[gen_id] = stream_task

        # ── Spawn monitor task concurrently ───────────────────
        # Does NOT block streaming — it's a separate asyncio task
        monitor_task = asyncio.create_task(
            run_monitor(
                session_id=self.session_id,
                dispatch_seq=dispatch_seq,
                text=self._last_user_text(),
                queue=self.queue,
            ),
            name=f"monitor-{gen_id[:8]}",
        )
        self._monitor_tasks[gen_id] = monitor_task

        await self._persist_and_notify(EventType.MONITOR_STARTED, {
            "dispatch_seq": dispatch_seq,
            "monitor_id": gen_id,
        })

    async def _stream_model(self, gen_id: str, context: list[dict]) -> None:
        """Producer: yields speech_delta events into the queue."""
        try:
            async for chunk in self.model_adapter.stream(context):
                await self.queue.put({
                    "_route": "speech_delta",
                    "generation_id": gen_id,
                    "text": chunk,
                })
            await self.queue.put({"_route": "speech_completed", "generation_id": gen_id})
        except asyncio.CancelledError:
            # Barge-in cancelled this task — consumer already handled the state cleanup
            pass
        except Exception as exc:
            await self.queue.put({
                "_route": "speech_error",
                "generation_id": gen_id,
                "error": str(exc),
            })

    # ──────────────────────────────────────────────────────────
    # Recovery
    # ──────────────────────────────────────────────────────────

    async def _recover(self) -> None:
        """
        Replay the event log to reconstruct SessionState.
        Reconcile any orphaned generation (process crashed mid-stream).
        """
        events = await self.event_log.load(self.session_id)

        # Pure fold — no I/O, no side effects
        for event in events:
            self.state = apply(self.state, event)

        # Reconcile orphaned generation
        if self.state.active_generation_id:
            gen_id = self.state.active_generation_id
            spoken = "".join(self.state.speech_buffer.get(gen_id, []))

            self.state.active_generation_id = None
            self.state.speech_buffer.pop(gen_id, None)

            await self._persist_and_notify(
                EventType.AGENT_GENERATION_CANCELLED,
                {"generation_id": gen_id, "reason": "crash_recovery", "spoken_so_far": spoken},
                generation_id=gen_id,
            )
            if spoken:
                self.state.committed_messages.append(
                    CommittedMessage(role="assistant", text=spoken, partial=True, generation_id=gen_id)
                )
                await self._persist_and_notify(
                    EventType.AGENT_MESSAGE_COMMITTED,
                    {"generation_id": gen_id, "text": spoken, "partial": True},
                    generation_id=gen_id,
                )

        history_snapshot = [m.to_dict() for m in self.state.committed_messages]
        await self._persist_and_notify(EventType.SESSION_RESUMED, {
            "session_id": self.session_id,
            "recovered_from_seq": events[-1].seq if events else 0,
            "message_count": len(self.state.committed_messages),
            "history": history_snapshot,
        })

    # ──────────────────────────────────────────────────────────
    # Helpers
    # ──────────────────────────────────────────────────────────

    async def _persist_and_notify(
        self,
        event_type: EventType,
        payload: dict,
        generation_id: str | None = None,
    ) -> Event:
        event = Event(
            session_id=self.session_id,
            event_type=event_type,
            payload=payload,
            generation_id=generation_id,
        )
        event = await self.event_log.append(event)
        try:
            await self.ws_send(event.to_dict())
        except Exception:
            pass  # client disconnected — don't crash the runtime
        return event

    def _last_user_text(self) -> str:
        for msg in reversed(self.state.committed_messages):
            if msg.role == "user":
                return msg.text
        return ""

    def _cancel_all_tasks(self) -> None:
        for task in list(self.state.running_tasks.values()):
            if not task.done():
                task.cancel()
        for task in list(self._monitor_tasks.values()):
            if not task.done():
                task.cancel()
        self.state.running_tasks.clear()
        self._monitor_tasks.clear()


async def _noop_send(event: dict) -> None:
    pass
